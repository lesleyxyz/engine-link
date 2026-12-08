package backend

import (
	"context"
	"math/rand/v2"
	"time"

	"engine-link/edge/bridge"

	"enginedj-eaas/library"
)

// Watch long-polls GET /changes and delivers the core's changes until ctx
// ends; the channel is then closed. The first poll (since=0) only learns
// the current sequence number: players get a full resync when their event
// stream opens. When the sequence number goes down the core has restarted:
// players get one HierarchyChanged (they reload the tree and the list on
// screen) and polling continues from the new number. While the core is at
// sequence 0 the edge can only poll since=0, which never lists changes, so
// a move away from 0 is also answered with one HierarchyChanged (a core
// should start its sequence at 1). Failed polls are retried with
// exponential backoff.
//
// HierarchyChanged is rate limited (Options.HierarchyMinInterval: a burst
// becomes one, sent when the interval has passed) and followed by a
// ContentChanged for every list (no ids) Options.HierarchyFollowUp later,
// so a list the SC LIVE 4 left empty after its tree reload is fetched
// again.
func (b *Backend) Watch(ctx context.Context) <-chan library.Change {
	raw := make(chan library.Change, 64)
	go b.watch(ctx, raw)
	if b.opts.HierarchyMinInterval < 0 && b.opts.HierarchyFollowUp < 0 {
		return raw
	}
	out := make(chan library.Change, 64)
	go b.shape(ctx, raw, out)
	return out
}

// shape forwards in to out, rate limiting HierarchyChanged and following
// each with a ContentChanged for every list. It closes out when in closes
// or ctx ends.
func (b *Backend) shape(ctx context.Context, in <-chan library.Change, out chan<- library.Change) {
	defer close(out)
	gap, follow := b.opts.HierarchyMinInterval, b.opts.HierarchyFollowUp
	send := func(c library.Change) bool {
		select {
		case out <- c:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var (
		last             time.Time // when the last HierarchyChanged went out
		held, followUp   *time.Timer
		heldC, followUpC <-chan time.Time
	)
	stop := func(t *time.Timer) {
		if t != nil {
			t.Stop()
		}
	}
	defer func() { stop(held); stop(followUp) }()
	hierarchy := func() bool {
		last = time.Now()
		if !send(library.Change{Kind: library.HierarchyChanged}) {
			return false
		}
		if follow >= 0 {
			stop(followUp)
			followUp = time.NewTimer(follow)
			followUpC = followUp.C
		}
		return true
	}
	for {
		select {
		case c, ok := <-in:
			if !ok {
				return
			}
			if c.Kind != library.HierarchyChanged {
				if !send(c) {
					return
				}
				continue
			}
			if heldC != nil {
				continue // merged into the one already waiting
			}
			wait := gap - time.Since(last)
			if last.IsZero() || wait <= 0 {
				if !hierarchy() {
					return
				}
				continue
			}
			held = time.NewTimer(wait)
			heldC = held.C
		case <-heldC:
			heldC = nil
			if !hierarchy() {
				return
			}
		case <-followUpC:
			followUpC = nil
			if !send(library.Change{Kind: library.ContentChanged}) {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

func (b *Backend) watch(ctx context.Context, out chan<- library.Change) {
	defer close(out)
	send := func(c library.Change) bool {
		select {
		case out <- c:
			return true
		case <-ctx.Done():
			return false
		}
	}
	var (
		seq      int64 = -1 // unknown until the first answer
		backoff        = b.opts.WatchMinBackoff
		failures       = 0
	)
	for ctx.Err() == nil {
		began := time.Now()
		since := max(seq, 0)
		resp, err := b.core.Changes(ctx, since)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			if failures == 1 {
				b.log.Warn("change feed unavailable; retrying", "err", err)
			} else {
				b.log.Debug("change feed still unavailable", "failures", failures, "err", err)
			}
			if !sleep(ctx, jitter(backoff)) {
				return
			}
			backoff = min(backoff*2, b.opts.WatchMaxBackoff)
			continue
		}
		if failures > 0 {
			b.log.Info("change feed restored", "after_failures", failures)
		}
		failures, backoff = 0, b.opts.WatchMinBackoff

		idle := false
		switch {
		case seq < 0:
			seq = resp.Seq // since=0: the current number, no changes
		case resp.Seq < seq:
			b.log.Info("the core restarted; asking players to reload", "old_seq", seq, "new_seq", resp.Seq)
			if _, err := b.Refresh(ctx); err != nil && ctx.Err() == nil {
				b.log.Warn("could not refresh the library identity after a core restart", "err", err)
			}
			seq = resp.Seq
			if !send(library.Change{Kind: library.HierarchyChanged}) {
				return
			}
		case since == 0 && resp.Seq > 0:
			// The core was at seq 0, where a poll can only ask for the
			// current number (since=0 never reports changes): whatever
			// happened up to resp.Seq is unknown, so players reload.
			b.log.Debug("changes at sequence 0 cannot be listed; asking players to reload", "new_seq", resp.Seq)
			seq = resp.Seq
			if !send(library.Change{Kind: library.HierarchyChanged}) {
				return
			}
		default:
			seq = resp.Seq
			db, _ := b.cachedInfo()
			for _, c := range resp.Changes {
				change, ok := b.toChange(db.ID, c)
				if ok && !send(change) {
					return
				}
			}
			idle = len(resp.Changes) == 0
		}
		// A poll that came back at once without news (a core that does not
		// hold the long poll, or a sequence at 0) must not spin.
		if idle {
			if wait := b.opts.WatchMinInterval - time.Since(began); wait > 0 && !sleep(ctx, wait) {
				return
			}
		}
	}
}

// toChange maps a bridge change onto library.Change.
func (b *Backend) toChange(db string, c bridge.Change) (library.Change, bool) {
	switch c.Kind {
	case bridge.KindHierarchy:
		return library.Change{Kind: library.HierarchyChanged}, true
	case bridge.KindContent:
		return library.Change{Kind: library.ContentChanged, PlaylistIDs: c.PlaylistIDs}, true
	case bridge.KindTracks:
		if len(c.Numbers) == 0 || db == "" {
			return library.Change{}, false
		}
		ids := make([]library.TrackID, len(c.Numbers))
		for i, n := range c.Numbers {
			ids[i] = library.TrackID{Number: n, Database: db}
		}
		return library.Change{Kind: library.TracksChanged, TrackIDs: ids}, true
	}
	b.log.Debug("ignoring an unknown change kind", "kind", c.Kind)
	return library.Change{}, false
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// jitter spreads a delay over [d/2, d].
func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	return d/2 + rand.N(d/2+1)
}
