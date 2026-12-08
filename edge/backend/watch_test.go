package backend

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"engine-link/edge/internal/fakecore"

	"enginedj-eaas/library"
)

// script answers /changes from a list of steps and records each since.
type script struct {
	mu     sync.Mutex
	steps  []step
	sinces []int64
	parked chan struct{} // closed when the script ran out (the edge is now polling past the end)
}

type step struct {
	answer fakecore.Changes
	status int
}

func newScript(steps ...step) *script {
	return &script{steps: steps, parked: make(chan struct{})}
}

func (s *script) answer(since int64) (fakecore.Changes, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sinces = append(s.sinces, since)
	if len(s.steps) == 0 {
		select {
		case <-s.parked:
		default:
			close(s.parked)
		}
		return fakecore.Changes{Seq: since}, http.StatusServiceUnavailable
	}
	st := s.steps[0]
	s.steps = s.steps[1:]
	return st.answer, st.status
}

func (s *script) seen() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sinces)
}

func collect(t *testing.T, ch <-chan library.Change, n int) []library.Change {
	t.Helper()
	var out []library.Change
	timeout := time.After(5 * time.Second)
	for len(out) < n {
		select {
		case c, ok := <-ch:
			if !ok {
				t.Fatalf("channel closed after %v", out)
			}
			out = append(out, c)
		case <-timeout:
			t.Fatalf("got %d changes, want %d: %+v", len(out), n, out)
		}
	}
	return out
}

func TestWatchMapsChangesAndCoreRestarts(t *testing.T) {
	core, b := setup(t, rawWatch(Options{WatchMinInterval: time.Millisecond, WatchMinBackoff: time.Millisecond}))
	s := newScript(
		step{answer: fakecore.Changes{Seq: 10}}, // since=0: the current seq only
		step{answer: fakecore.Changes{Seq: 12, Changes: []fakecore.Change{
			{Kind: "content", PlaylistIDs: []string{"17", "0"}},
			{Kind: "tracks", Numbers: []int64{5, 6}},
			{Kind: "mystery"},
		}}},
		step{answer: fakecore.Changes{Seq: 3}}, // seq went down: the core restarted
		step{answer: fakecore.Changes{Seq: 4, Changes: []fakecore.Change{{Kind: "hierarchy"}}}},
	)
	core.SetChangesScript(s.answer)
	if _, err := b.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := b.Watch(ctx)
	got := collect(t, ch, 4)

	if got[0].Kind != library.ContentChanged || !slices.Equal(got[0].PlaylistIDs, []string{"17", "0"}) {
		t.Errorf("content: %+v", got[0])
	}
	want := []library.TrackID{{Number: 5, Database: uuid}, {Number: 6, Database: uuid}}
	if got[1].Kind != library.TracksChanged || !slices.Equal(got[1].TrackIDs, want) {
		t.Errorf("tracks: %+v", got[1])
	}
	if got[2].Kind != library.HierarchyChanged {
		t.Errorf("restart: %+v", got[2])
	}
	if got[3].Kind != library.HierarchyChanged {
		t.Errorf("hierarchy: %+v", got[3])
	}
	<-s.parked
	if sinces := s.seen(); !slices.Equal(sinces[:5], []int64{0, 10, 12, 3, 4}) {
		t.Errorf("polled since %v, want 0 10 12 3 4 ...", sinces)
	}
	// The restart refreshed the library identity.
	if n := core.Count("/info"); n != 2 {
		t.Errorf("%d /info calls, want 2 (startup + restart)", n)
	}
	cancel()
	select {
	case _, ok := <-ch:
		for ok {
			_, ok = <-ch
		}
	case <-time.After(3 * time.Second):
		t.Fatal("channel not closed after ctx ended")
	}
}

func TestWatchBacksOffOnErrors(t *testing.T) {
	core, b := setup(t, rawWatch(Options{WatchMinBackoff: 50 * time.Millisecond, WatchMaxBackoff: 200 * time.Millisecond, WatchMinInterval: time.Millisecond}))
	s := newScript(
		step{status: http.StatusInternalServerError},
		step{status: http.StatusInternalServerError},
		step{status: http.StatusInternalServerError},
		step{answer: fakecore.Changes{Seq: 7}},
		step{answer: fakecore.Changes{Seq: 8, Changes: []fakecore.Change{{Kind: "content", PlaylistIDs: []string{"1"}}}}},
	)
	core.SetChangesScript(s.answer)
	b.Refresh(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	began := time.Now()
	got := collect(t, b.Watch(ctx), 1)
	if got[0].Kind != library.ContentChanged || got[0].PlaylistIDs[0] != "1" {
		t.Fatalf("%+v", got)
	}
	// Three failures waited about 25-50, 50-100 and 100-200 ms.
	if took := time.Since(began); took < 150*time.Millisecond || took > 2*time.Second {
		t.Fatalf("recovered after %v", took)
	}
	if sinces := s.seen(); !slices.Equal(sinces[:5], []int64{0, 0, 0, 0, 7}) {
		t.Fatalf("polled since %v", sinces)
	}
}

func TestWatchStopsOnCancelDuringLongPoll(t *testing.T) {
	core, b := setup(t, rawWatch(Options{WatchMinInterval: 10 * time.Millisecond}))
	core.SetChangesHold(time.Minute)
	core.Push(fakecore.Change{Kind: "hierarchy"}) // seq 1: since=1 is then held
	b.Refresh(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	ch := b.Watch(ctx)
	time.Sleep(300 * time.Millisecond)
	if reqs := core.Requests(); reqs[len(reqs)-1].Query != "since=1" {
		t.Fatalf("not holding since=1: %+v", reqs[len(reqs)-1])
	}
	began := time.Now()
	cancel()
	for range ch {
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("watch ended %v after cancel", took)
	}
}

func TestWatchDoesNotSpin(t *testing.T) {
	core, b := setup(t, rawWatch(Options{WatchMinInterval: 300 * time.Millisecond}))
	// A core whose seq stays 0 answers since=0 at once, every time.
	b.Refresh(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.Watch(ctx)
	time.Sleep(time.Second)
	cancel()
	if n := core.Count("/changes"); n > 5 {
		t.Fatalf("%d polls in 1 s with a 300 ms minimum interval", n)
	}
}

func TestWatchSequenceZero(t *testing.T) {
	core, b := setup(t, rawWatch(Options{WatchMinInterval: 50 * time.Millisecond}))
	core.SetChangesHold(5 * time.Second)
	b.Refresh(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := b.Watch(ctx)
	time.Sleep(150 * time.Millisecond) // polling since=0 at seq 0
	core.Push(fakecore.Change{Kind: "content", PlaylistIDs: []string{"5"}})
	if got := collect(t, ch, 1); got[0].Kind != library.HierarchyChanged {
		t.Fatalf("leaving seq 0: %+v", got)
	}
	time.Sleep(100 * time.Millisecond) // now holding since=1
	core.Push(fakecore.Change{Kind: "content", PlaylistIDs: []string{"6"}})
	if got := collect(t, ch, 1); got[0].Kind != library.ContentChanged || got[0].PlaylistIDs[0] != "6" {
		t.Fatalf("after: %+v", got)
	}
}

func TestWatchFeedEndToEnd(t *testing.T) {
	core, b := setup(t, rawWatch(Options{WatchMinInterval: 10 * time.Millisecond}))
	core.SetChangesHold(5 * time.Second)
	core.Push() // seq 1, so that since=1 is a held poll
	b.Refresh(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := b.Watch(ctx)
	time.Sleep(300 * time.Millisecond) // the edge is now holding since=1
	core.Push(fakecore.Change{Kind: "tracks", Numbers: []int64{42}})
	got := collect(t, ch, 1)
	if got[0].Kind != library.TracksChanged || got[0].TrackIDs[0] != (library.TrackID{Number: 42, Database: uuid}) {
		t.Fatalf("%+v", got)
	}
	core.Restart(0)
	got = collect(t, ch, 1)
	if got[0].Kind != library.HierarchyChanged {
		t.Fatalf("after restart: %+v", got)
	}
}

// rawWatch turns off the HierarchyChanged rate limit and follow-up, so a
// test sees the core's changes one for one.
func rawWatch(o Options) Options {
	o.HierarchyMinInterval, o.HierarchyFollowUp = -1, -1
	return o
}

func TestWatchRateLimitsHierarchyAndFollowsItWithContent(t *testing.T) {
	_, b := setup(t, Options{HierarchyMinInterval: 300 * time.Millisecond, HierarchyFollowUp: 100 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	in := make(chan library.Change)
	out := make(chan library.Change, 64)
	go b.shape(ctx, in, out)

	type seen struct {
		c  library.Change
		at time.Duration
	}
	start := time.Now()
	var got []seen
	var mu sync.Mutex
	done := make(chan struct{})
	go func() {
		defer close(done)
		for c := range out {
			mu.Lock()
			got = append(got, seen{c, time.Since(start)})
			mu.Unlock()
		}
	}()
	hierarchy := library.Change{Kind: library.HierarchyChanged}
	in <- hierarchy // sent at once
	in <- hierarchy // a burst: merged into one, sent at 300 ms
	in <- hierarchy
	in <- library.Change{Kind: library.ContentChanged, PlaylistIDs: []string{"7"}} // never held
	time.Sleep(700 * time.Millisecond)
	close(in)
	<-done

	mu.Lock()
	defer mu.Unlock()
	var kinds []string
	for _, s := range got {
		switch {
		case s.c.Kind == library.HierarchyChanged:
			kinds = append(kinds, "H")
		case s.c.Kind == library.ContentChanged && len(s.c.PlaylistIDs) == 0:
			kinds = append(kinds, "C*")
		default:
			kinds = append(kinds, "C")
		}
	}
	// H at 0, C(7) at once, C* at 100 ms, H at 300 ms, C* at 400 ms.
	if want := []string{"H", "C", "C*", "H", "C*"}; !slices.Equal(kinds, want) {
		t.Fatalf("got %v, want %v", kinds, want)
	}
	if at := got[3].at; at < 280*time.Millisecond {
		t.Errorf("second HierarchyChanged after %v, want >= 300 ms", at)
	}
	if gap := got[4].at - got[3].at; gap < 90*time.Millisecond {
		t.Errorf("follow-up %v after the HierarchyChanged, want 100 ms", gap)
	}
}
