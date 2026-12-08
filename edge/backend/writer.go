package backend

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"engine-link/edge/bridge"

	"enginedj-eaas/library"
	"enginedj-eaas/perfdata"
)

// Player write-back (BACKEND-GUIDE section 4, PROTOCOL sections 11, 15 and
// 16.6). After analysing a track the player sends its beat grid, waveforms,
// cues, loops and the analysed BPM/key through PutEvents; the server hands
// them to library.Writer, which forwards them to the core (PUT /perf/<n>,
// PUT /analysis/<n>). The core stores them for the audio the player was
// served and applies Engine DJ's replacement rules plus the placeholder
// guards (hub/core/performance.py); PerformanceData serves them back on the
// next load, on any player.
//
// Echo rule: nothing here touches the Watch channel. The server tells the
// other players about a write itself (re-reading Track and PerformanceData),
// and the core only refreshes the lists showing the track.

const (
	maxLoadEntries = 4096
	loadTTL        = 12 * time.Hour   // a track stays on a deck for a set
	servedTTL      = 30 * time.Second // from /track to the same GetTrack's PerformanceData
	retryAttempts  = 4
	retryFirst     = time.Second
)

// WriteBack is the Backend with library.Writer: serve it instead of the bare
// Backend when write-back is on (HUB_EDGE_WRITE_BACK). Every other
// capability is the Backend's own.
type WriteBack struct{ *Backend }

var _ library.Writer = WriteBack{}

// loadKey is one player's load of one track. Players reconnect with new
// ports, so the player is its IP.
type loadKey struct {
	host   string
	number int64
}

func sameDB(a, b string) bool { return strings.EqualFold(a, b) }

func keyFor(peer string, number int64) loadKey {
	host, _, err := net.SplitHostPort(peer)
	if err != nil {
		host = peer
	}
	return loadKey{host: host, number: number}
}

// servedPerf is the performance object of a /track get_track answer; known
// says the core answered the field (nil then means "none").
type servedPerf struct {
	perf  *bridge.Performance
	known bool
}

// rememberLoad notes the media token a player's GetTrack got (writes from
// that player go to that audio) and the performance data the core inlined.
func (b *Backend) rememberLoad(peer string, number int64, token string, bt *bridge.Track) {
	key := keyFor(peer, number)
	b.loaded.put(key, token, loadTTL)
	b.served.put(key, servedPerf{perf: bt.Performance, known: bt.PerformanceKnown}, servedTTL)
}

// PerformanceData returns what players wrote back for a track's audio.
//
// On a player's GetTrack it never fails and never returns blobs the
// server's checks would refuse: on any doubt it returns nil, so the track
// loads and the player analyses it. It uses the record the core put in that
// GetTrack's /track answer, else asks GET /perf/<n> with what is left of the
// player's deadline.
//
// For the server's re-reads after a write (to tell the other players) it
// asks the core for the writing player's audio, and returns an error when
// the core cannot answer or has nothing: the server then sends nothing
// rather than an empty record that would wipe the other players' cues.
func (b *Backend) PerformanceData(ctx context.Context, id library.TrackID) (*library.PerformanceData, error) {
	caller, _ := library.CallerFrom(ctx)
	onLoad := caller.Method == "GetTrack"
	none := library.ErrNotFound
	if onLoad {
		none = nil
	}
	if !b.opts.WriteBack {
		return nil, none
	}
	if info, ok := b.cachedInfo(); !ok || !sameDB(id.Database, info.ID) {
		return nil, none
	}
	key := keyFor(caller.Peer, id.Number)
	if onLoad {
		if s, ok := b.served.get(key); ok && s.known {
			b.served.delete(key)
			return b.validated(id, s.perf), nil
		}
		token, _ := b.loaded.get(key)
		p, err := b.core.Performance(ctx, id.Number, token)
		if err != nil {
			if ctx.Err() == nil {
				b.log.Warn("GetTrack: no performance data (the core did not answer); the player analyses the track",
					"track", id.Number, "peer", caller.Peer, "err", err)
			}
			return nil, nil
		}
		return b.validated(id, p), nil
	}
	token, _ := b.loaded.get(key)
	p, err := b.core.Performance(ctx, id.Number, token)
	if err != nil {
		return nil, b.fail(ctx, "performance", err)
	}
	if pd := b.validated(id, p); pd != nil {
		return pd, nil
	}
	return nil, library.ErrNotFound
}

// validated converts a core record, dropping what Engine would refuse
// (server checkPerformanceBlobs, PROTOCOL 11): cues and loops must decode
// to exactly eight slots; the beat grid and overview are served together
// and only when both decode to real data; the RGB overview only with them.
func (b *Backend) validated(id library.TrackID, p *bridge.Performance) *library.PerformanceData {
	if p == nil {
		return nil
	}
	out := &library.PerformanceData{}
	var dropped []string
	if len(p.BeatGrid) > 0 || len(p.Overview) > 0 {
		g, gerr := perfdata.DecodeBeatGrid(p.BeatGrid)
		w, werr := perfdata.DecodeOverviewWaveform(p.Overview)
		if gerr == nil && werr == nil && g.SampleRate > 0 && w != nil && len(w.Entries) > 0 {
			out.BeatGrid, out.OverviewWaveform = p.BeatGrid, p.Overview
			if len(p.OverviewRGB) > 0 {
				if rgb, err := perfdata.DecodeOverviewWaveform(p.OverviewRGB); err == nil && rgb != nil {
					out.OverviewWaveformRGB = p.OverviewRGB
				} else {
					dropped = append(dropped, "overview_rgb")
				}
			}
		} else {
			dropped = append(dropped, "beat_grid+overview")
		}
	}
	if len(p.QuickCues) > 0 {
		if q, err := perfdata.DecodeQuickCues(p.QuickCues); err == nil && len(q.Cues) == 8 {
			out.QuickCues = p.QuickCues
		} else {
			dropped = append(dropped, "quick_cues")
		}
	}
	if len(p.Loops) > 0 {
		if l, err := perfdata.DecodeLoops(p.Loops); err == nil && len(l) == 8 {
			out.Loops, out.ActiveOnLoadLoops = p.Loops, p.ActiveOnLoadLoops
		} else {
			dropped = append(dropped, "loops")
		}
	}
	if p.BPM != nil && *p.BPM > 0 && !math.IsInf(*p.BPM, 0) && !math.IsNaN(*p.BPM) {
		v := *p.BPM
		out.BPM = &v
	}
	if len(dropped) > 0 {
		b.log.Warn("stored performance data does not decode; not served", "track", id.Number, "dropped", dropped)
	}
	if out.BeatGrid == nil && out.QuickCues == nil && out.Loops == nil && out.BPM == nil {
		return nil
	}
	return out
}

// UpdateTrackAnalysis forwards a player's analysed tempo and key (PUT
// /analysis/<n>). The core holds it back while that audio's analysis is
// still the provisional placeholder.
func (w WriteBack) UpdateTrackAnalysis(ctx context.Context, id library.TrackID, u library.AnalysisUpdate) error {
	if err := w.ours(ctx, id); err != nil {
		return err
	}
	caller, _ := library.CallerFrom(ctx)
	token, _ := w.loaded.get(keyFor(caller.Peer, id.Number))
	body := bridge.AnalysisWrite{Token: token, Peer: caller.Peer}
	if u.BPM != nil && *u.BPM > 0 && !math.IsInf(*u.BPM, 0) && !math.IsNaN(*u.BPM) {
		v := *u.BPM
		body.BPM = &v
	}
	if u.Key != nil {
		k := int(*u.Key)
		if *u.Key == library.UnnamedKey {
			k = -1 // the player wrote "-1": no key
		}
		body.Key = &k
	}
	return w.deliver(ctx, "analysis", id, func(ctx context.Context) error {
		res, err := w.core.PutAnalysis(ctx, id.Number, body)
		if err == nil {
			w.log.Debug("player analysis", "track", id.Number, "peer", caller.Peer, "bpm", fmtPtr(body.BPM),
				"key", fmtPtr(body.Key), "committed", res.Committed, "audio", res.AudioID)
		}
		return err
	})
}

// UpdatePerformanceData forwards a player's beat grid, waveforms, cues and
// loops (PUT /perf/<n>), blobs as received, with what they decode to.
func (w WriteBack) UpdatePerformanceData(ctx context.Context, id library.TrackID, u library.PerformanceUpdate) error {
	if err := w.ours(ctx, id); err != nil {
		return err
	}
	caller, _ := library.CallerFrom(ctx)
	token, _ := w.loaded.get(keyFor(caller.Peer, id.Number))
	body := bridge.PerfWrite{
		Token: token, Peer: caller.Peer,
		BeatGrid: u.BeatGrid, Overview: u.OverviewWaveform, OverviewRGB: u.OverviewWaveformRGB,
		QuickCues: u.QuickCues, Loops: u.Loops, ActiveOnLoadLoops: u.ActiveOnLoadLoops,
		Decoded: summarize(u),
	}
	return w.deliver(ctx, "performance", id, func(ctx context.Context) error {
		res, err := w.core.PutPerformance(ctx, id.Number, body)
		if err == nil {
			w.log.Debug("player write-back", "track", id.Number, "peer", caller.Peer, "applied", res.Applied,
				"complete", res.Complete, "cues", body.Decoded.CuesSet, "loops", body.Decoded.LoopsSet, "audio", res.AudioID)
		}
		return err
	})
}

// ours rejects track ids of other databases without asking the core.
func (w WriteBack) ours(ctx context.Context, id library.TrackID) error {
	db, err := w.database(ctx)
	if err != nil {
		return err
	}
	if !sameDB(id.Database, db) {
		return library.ErrNotFound
	}
	return nil
}

// summarize decodes what the core keeps next to the blobs.
func summarize(u library.PerformanceUpdate) bridge.PerfSummary {
	var s bridge.PerfSummary
	if g, err := perfdata.DecodeBeatGrid(u.BeatGrid); err == nil {
		s.SampleRate, s.SampleCount = finite(g.SampleRate), finite(g.SampleCount)
		s.GridBPM = gridBPM(g)
	}
	if q, err := perfdata.DecodeQuickCues(u.QuickCues); err == nil {
		for _, c := range q.Cues {
			if c.IsSet() {
				s.CuesSet++
			}
		}
		s.MainCueManual = q.MainCueAdjusted
	}
	if loops, err := perfdata.DecodeLoops(u.Loops); err == nil {
		for _, l := range loops {
			if l.IsSet() {
				s.LoopsSet++
			}
		}
	}
	s.CuesSet, s.LoopsSet = min(s.CuesSet, 8), min(s.LoopsSet, 8)
	return s
}

// gridBPM is the tempo between the first and last marker of the adjusted
// grid (else the analysed one); 0 when it cannot tell.
func gridBPM(g *perfdata.BeatGrid) float64 {
	markers := g.Adjusted
	if len(markers) < 2 {
		markers = g.Default
	}
	if len(markers) < 2 || g.SampleRate <= 0 {
		return 0
	}
	first, last := markers[0], markers[len(markers)-1]
	beats, samples := float64(last.BeatIndex-first.BeatIndex), last.SampleOffset-first.SampleOffset
	if beats <= 0 || samples <= 0 {
		return 0
	}
	return finite(beats * g.SampleRate * 60 / samples)
}

func finite(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

func fmtPtr[T any](p *T) string {
	if p == nil {
		return "-"
	}
	return fmt.Sprint(*p)
}

// ---------------------------------------------------------------- delivery

// writeQueue keeps writes the core missed for a background retry: the
// newest write per track and kind wins, so an old retry never overwrites
// a newer edit.
type writeQueue struct {
	mu     sync.Mutex
	seq    uint64
	latest map[writeKey]uint64
}

type writeKey struct {
	kind   string
	number int64
}

func (q *writeQueue) next(k writeKey) uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.latest == nil {
		q.latest = map[writeKey]uint64{}
	}
	q.seq++
	q.latest[k] = q.seq
	return q.seq
}

func (q *writeQueue) current(k writeKey, seq uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.latest[k] == seq
}

func (q *writeQueue) done(k writeKey, seq uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.latest[k] == seq {
		delete(q.latest, k)
	}
}

// deliver sends a write within the player's PutEvents deadline. An unknown
// track is ErrNotFound ("Could not locate track"), a refused body an error
// ("Data error"); a write the core missed (timeout, restart, 5xx) is kept
// and retried in the background, and the player is told it was stored:
// losing the DJ's cue edit is worse than a late one.
func (b *Backend) deliver(ctx context.Context, kind string, id library.TrackID, send func(context.Context) error) error {
	k := writeKey{kind, id.Number}
	seq := b.writes.next(k)
	err := send(ctx)
	switch {
	case err == nil:
		b.writes.done(k, seq)
		return nil
	case errors.Is(err, bridge.ErrNotFound):
		b.writes.done(k, seq)
		return fmt.Errorf("%w (%v)", library.ErrNotFound, err)
	case errors.Is(err, bridge.ErrBadRequest), errors.Is(err, bridge.ErrUnauthorized):
		b.writes.done(k, seq)
		b.log.Error("write-back refused by the core", "kind", kind, "track", id.Number, "err", err)
		return err
	}
	b.log.Warn("write-back: the core missed a write; retrying in the background", "kind", kind, "track", id.Number, "err", err)
	go b.retry(context.WithoutCancel(ctx), k, seq, send)
	return nil
}

func (b *Backend) retry(ctx context.Context, k writeKey, seq uint64, send func(context.Context) error) {
	delay := retryFirst
	for attempt := 1; attempt <= retryAttempts; attempt++ {
		time.Sleep(delay)
		if !b.writes.current(k, seq) {
			return // a newer write of this track went out since
		}
		err := send(ctx)
		if err == nil {
			b.writes.done(k, seq)
			b.log.Info("write-back delivered on retry", "kind", k.kind, "track", k.number, "attempt", attempt)
			return
		}
		if errors.Is(err, bridge.ErrNotFound) || errors.Is(err, bridge.ErrBadRequest) {
			break
		}
		delay *= 2
	}
	b.writes.done(k, seq)
	b.log.Log(ctx, slog.LevelError, "write-back lost: the core did not take it", "kind", k.kind, "track", k.number)
}
