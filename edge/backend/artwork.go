package backend

import (
	"context"
	"errors"
	"sync"
	"time"

	"engine-link/edge/bridge"

	"enginedj-eaas/library"
)

// Artwork returns a list thumbnail by artwork id. The server calls it for
// rows the core sent without artwork_b64 (only the first artwork_rows rows
// of a list carry it). Thumbnails are cached by id; ids the core does not
// have are remembered for a while (one still being made only for
// artNotReadyTTL); and one player request may spend at
// most ArtworkRequestBudget waiting for the core, so a long list never
// stalls on per-row fetches.
func (b *Backend) Artwork(ctx context.Context, artworkID string) ([]byte, error) {
	if artworkID == "" {
		return nil, library.ErrNotFound
	}
	if data, ok := b.art.get(artworkID); ok {
		return data, nil
	}
	if _, missed := b.artMiss.get(artworkID); missed {
		return nil, library.ErrNotFound
	}
	budget := b.artworkBudget(ctx)
	left := budget.remaining()
	if left <= 0 {
		budget.noteExhausted(b, ctx)
		return nil, library.ErrNotFound
	}
	began := time.Now()
	data, err := b.core.Artwork(bridge.WithCap(ctx, left), artworkID)
	budget.spend(time.Since(began))
	switch {
	case err == nil && len(data) > 0:
		b.art.put(artworkID, data, 0)
		return data, nil
	case err == nil || errors.Is(err, bridge.ErrNotFound):
		b.artMiss.put(artworkID, struct{}{}, artMissTTL)
		return nil, library.ErrNotFound
	case errors.Is(err, bridge.ErrNotReady):
		// Still being made: no miss. The core refreshes the list once it lands.
		b.artMiss.put(artworkID, struct{}{}, artNotReadyTTL)
		return nil, library.ErrNotFound
	case ctx.Err() != nil:
		return nil, ctx.Err()
	default:
		b.artMiss.put(artworkID, struct{}{}, artErrorTTL)
		b.log.Debug("artwork unavailable", "artwork", artworkID, "err", err)
		return nil, err
	}
}

// artBudget is the artwork wait time left to one player request.
type artBudget struct {
	mu     sync.Mutex
	left   time.Duration
	logged bool
}

func (a *artBudget) remaining() time.Duration {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.left
}

func (a *artBudget) spend(d time.Duration) {
	a.mu.Lock()
	a.left -= d
	a.mu.Unlock()
}

func (a *artBudget) noteExhausted(b *Backend, ctx context.Context) {
	a.mu.Lock()
	first := !a.logged
	a.logged = true
	a.mu.Unlock()
	if first {
		caller, _ := library.CallerFrom(ctx)
		b.log.Debug("artwork budget of this request spent; remaining rows go without artwork",
			"rpc", caller.Method, "peer", caller.Peer, "budget", b.opts.ArtworkRequestBudget)
	}
}

// artworkBudget returns the budget of the player request ctx belongs to.
// The server makes every Artwork call of one GetTracks/SearchTracks stream
// with that stream's context, so the request is keyed by its Done channel
// (shared by the contexts derived from it with values) and forgotten when
// the request ends.
func (b *Backend) artworkBudget(ctx context.Context) *artBudget {
	done := ctx.Done()
	if done == nil {
		return &artBudget{left: b.opts.ArtworkRequestBudget}
	}
	if v, ok := b.budgets.Load(done); ok {
		return v.(*artBudget)
	}
	v, loaded := b.budgets.LoadOrStore(done, &artBudget{left: b.opts.ArtworkRequestBudget})
	if !loaded {
		context.AfterFunc(ctx, func() { b.budgets.Delete(done) })
	}
	return v.(*artBudget)
}
