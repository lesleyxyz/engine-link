package e2e

import (
	"bytes"
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"engine-link/edge/internal/playerwrite"

	"enginedj-eaas/client"
	enginelibraryv1 "enginedj-eaas/gen/enginelibrary/v1"
)

const otherDevice = "0c1d2e3f-4a5b-4c6d-8e7f-8091a2b3c4d5"

// collect gathers a device's events until stop is called.
func collect(t *testing.T, c *client.Client) (stop func() []*enginelibraryv1.Event) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	events, _, err := c.Events(ctx, "")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got []*enginelibraryv1.Event
	done := make(chan struct{})
	go func() {
		defer close(done)
		for e := range events {
			mu.Lock()
			got = append(got, e)
			mu.Unlock()
		}
	}()
	return func() []*enginelibraryv1.Event {
		cancel()
		<-done
		mu.Lock()
		defer mu.Unlock()
		return got
	}
}

func perfEvents(events []*enginelibraryv1.Event) []*enginelibraryv1.TrackPerformanceData {
	var out []*enginelibraryv1.TrackPerformanceData
	for _, e := range events {
		out = append(out, e.GetTrackPerformanceDataChanged().GetTrackPerformanceData()...)
	}
	return out
}

// TestWriteBack: a player's analysis pairs and cue edit go to the core
// through library.Writer (with the media token its GetTrack got), the next
// GetTrack on any player serves them, the other player is told by the
// server, and nothing is echoed back to the writer.
func TestWriteBack(t *testing.T) {
	h := startWith(t, true)
	ctx := context.Background()
	id := "4182 " + libUUID
	other, err := client.Dial(h.grpcAddr, client.Options{DeviceID: otherDevice, DeviceName: "Prime 4+"})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	stopWriter, stopOther := collect(t, h.c), collect(t, other)
	time.Sleep(300 * time.Millisecond) // both streams registered

	first, err := h.c.Track(ctx, "", id)
	if err != nil {
		t.Fatal(err)
	}
	if pd := first.GetPerformanceData(); len(pd.GetBeatGrid()) > 0 || len(pd.GetQuickCues()) > 0 {
		t.Fatalf("performance data before any write: %v", pd)
	}

	provisional := playerwrite.Pass{Placeholder: true, Key: 0, Seconds: 412, CueSample: -1, LoopIn: -1}
	real := playerwrite.Pass{BPM: 132, Key: 3, Seconds: 412, CueSample: 661500, LoopIn: 882000, LoopOut: 970200}
	for _, e := range []*enginelibraryv1.Event{
		provisional.Performance(id), provisional.Metadata(id), real.Performance(id), real.Metadata(id),
	} {
		if _, err := h.c.PutEvents(ctx, "", e); err != nil {
			t.Fatal(err)
		}
	}

	rec := h.core.Performance(4182)
	if rec == nil || rec.Writes != 4 {
		t.Fatalf("the core got %+v, want 4 writes", rec)
	}
	if rec.Write["token"] != h.hitToken || rec.Analysis["token"] != h.hitToken {
		t.Errorf("writes carry tokens %v / %v, want the GetTrack's %q", rec.Write["token"], rec.Analysis["token"], h.hitToken)
	}
	decoded, _ := rec.Write["decoded"].(map[string]any)
	if decoded["cues_set"] != 1.0 || decoded["loops_set"] != 1.0 || math.Abs(decoded["grid_bpm"].(float64)-132) > 0.01 {
		t.Errorf("decoded summary %v", decoded)
	}
	if rec.Analysis["bpm"] != 132.0 || rec.Analysis["key"] != 3.0 {
		t.Errorf("analysis %v", rec.Analysis)
	}

	// Reload on the writer and a load on the other player: everything back.
	for name, c := range map[string]*client.Client{"writer": h.c, "other": other} {
		resp, err := c.Track(ctx, "", id)
		if err != nil {
			t.Fatal(name, err)
		}
		pd := resp.GetPerformanceData()
		if !bytes.Equal(pd.GetBeatGrid(), real.Grid()) || !bytes.Equal(pd.GetOverviewWaveform(), real.Overview()) ||
			!bytes.Equal(pd.GetOverviewWaveformRgb(), real.Overview()) {
			t.Errorf("%s: grid/overview not served back (%d, %d bytes)", name, len(pd.GetBeatGrid()), len(pd.GetOverviewWaveform()))
		}
		if cue := pd.GetQuickCues()[0]; cue.GetPosition() != 661500 || cue.GetName() != "Drop" || len(pd.GetQuickCues()) != 1 {
			t.Errorf("%s: cues %v", name, pd.GetQuickCues())
		}
		if loop := pd.GetLoops()[2]; loop.GetLoopIn() != 882000 || loop.GetLoopOut() != 970200 || len(pd.GetLoops()) != 1 {
			t.Errorf("%s: loops %v", name, pd.GetLoops())
		}
		if pd.GetBpm() != 132 || pd.GetMainCue().GetPosition() != playerwrite.SampleRate/10 {
			t.Errorf("%s: bpm %v, main cue %v", name, pd.GetBpm(), pd.GetMainCue())
		}
	}

	time.Sleep(500 * time.Millisecond)
	writerEvents, otherEvents := stopWriter(), stopOther()
	if got := perfEvents(writerEvents); len(got) != 0 {
		t.Errorf("the writer got %d performance event(s) back: an echo", len(got))
	}
	got := perfEvents(otherEvents)
	if len(got) == 0 {
		t.Fatal("the other player was not told about the writes")
	}
	last := got[len(got)-1]
	if last.GetId() != id || last.GetQuickCues()[0].GetPosition() != 661500 || !bytes.Equal(last.GetBeatGrid(), real.Grid()) {
		t.Errorf("the other player's last event: %v", last)
	}
}
