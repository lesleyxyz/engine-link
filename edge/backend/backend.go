// Package backend publishes the hub core to Engine players: a
// library.Library whose every answer comes from the core over the bridge
// API (docs/bridge-api.md). It implements the optional capabilities that
// let the enginedj-eaas server hand whole requests to the core:
// library.TrackLister (one /list per GetTracks), library.Searcher (one
// /search per SearchTracks), library.FilterProvider (one /filters per
// GetSearchFilters), library.LoadObserver (/loading) and library.Watcher
// (the /changes long poll). Wrapped in WriteBack it is also a
// library.Writer: what players write back is kept by the core and served
// from PerformanceData (writer.go).
//
// The backend keeps only what the bridge cannot answer cheaply: the
// library identity, each media token's size from the last GetTrack, and
// list thumbnails by artwork id. Track lists and metadata are never cached:
// players re-query after change events and must see current data.
package backend

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"engine-link/edge/bridge"

	"enginedj-eaas/library"
)

// Compile-time checks of the capabilities the server detects.
var (
	_ library.Library        = (*Backend)(nil)
	_ library.TrackLister    = (*Backend)(nil)
	_ library.Searcher       = (*Backend)(nil)
	_ library.FilterProvider = (*Backend)(nil)
	_ library.LoadObserver   = (*Backend)(nil)
	_ library.Watcher        = (*Backend)(nil)
)

// Options tune a Backend; zero values take the defaults.
type Options struct {
	Logger *slog.Logger

	// ArtworkCacheBytes bounds the thumbnails kept by artwork id (32 MiB).
	ArtworkCacheBytes int64
	// ArtworkRequestBudget is the total time one player request (a
	// GetTracks or SearchTracks stream) may spend fetching thumbnails the
	// core did not inline (1.5 s); rows after that go without artwork.
	ArtworkRequestBudget time.Duration

	// MediaIdleTimeout fails a media read that waits longer than this for
	// the core (60 s).
	MediaIdleTimeout time.Duration
	// MediaResumes is how often an interrupted media stream is resumed
	// with a new Range request before the read fails (3).
	MediaResumes int

	// WatchMinBackoff and WatchMaxBackoff bound the delay between failed
	// /changes polls (250 ms, 10 s). WatchMinInterval is the shortest time
	// between two polls that brought no change (1 s), so a core that does
	// not hold the long poll is not hammered.
	WatchMinBackoff, WatchMaxBackoff, WatchMinInterval time.Duration

	// HierarchyMinInterval is the shortest time between two HierarchyChanged
	// sent to players (1 s): more within it are merged into one, sent when
	// it has passed. Each makes every player reload the whole tree and the
	// list on screen. Negative: no limit.
	HierarchyMinInterval time.Duration
	// HierarchyFollowUp is how long after a HierarchyChanged players also
	// get a ContentChanged for every list (700 ms): after a tree reload the
	// SC LIVE 4 sometimes leaves the list on screen empty (BACKEND-GUIDE
	// section 6). Negative: none.
	HierarchyFollowUp time.Duration

	// WriteBack serves what players wrote back (PerformanceData); serve the
	// backend wrapped in WriteBack so the server also gets a library.Writer
	// (writer.go).
	WriteBack bool
}

const (
	sizeTTL        = 24 * time.Hour
	artMissTTL     = 10 * time.Minute // the core has no such artwork
	artNotReadyTTL = 3 * time.Second  // the core is still making it (503 not_ready)
	artErrorTTL    = 30 * time.Second // the core failed to answer in time
	maxSizeEntries = 8192
	maxArtEntries  = 20000
)

func (o Options) withDefaults() Options {
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.ArtworkCacheBytes <= 0 {
		o.ArtworkCacheBytes = 32 << 20
	}
	if o.ArtworkRequestBudget <= 0 {
		o.ArtworkRequestBudget = 1500 * time.Millisecond
	}
	if o.MediaIdleTimeout <= 0 {
		o.MediaIdleTimeout = 60 * time.Second
	}
	if o.MediaResumes <= 0 {
		o.MediaResumes = 3
	}
	if o.WatchMinBackoff <= 0 {
		o.WatchMinBackoff = 250 * time.Millisecond
	}
	if o.WatchMaxBackoff <= 0 {
		o.WatchMaxBackoff = 10 * time.Second
	}
	if o.WatchMinInterval <= 0 {
		o.WatchMinInterval = time.Second
	}
	if o.HierarchyMinInterval == 0 {
		o.HierarchyMinInterval = time.Second
	}
	if o.HierarchyFollowUp == 0 {
		o.HierarchyFollowUp = 700 * time.Millisecond
	}
	return o
}

// Backend is the library.Library the edge serves. It is safe for
// concurrent use.
type Backend struct {
	core *bridge.Client
	log  *slog.Logger
	opts Options

	mu   sync.RWMutex
	info *library.Info // nil until /info answered

	sizes   *lru[string, int64]    // media token -> size from the last /track
	art     *lru[string, []byte]   // artwork id -> thumbnail
	artMiss *lru[string, struct{}] // artwork ids not to ask for again (expiring)
	budgets sync.Map               // a player request's Done channel -> *artBudget

	loaded *lru[loadKey, string]     // (player, number) -> media token of its last GetTrack
	served *lru[loadKey, servedPerf] // the performance data that GetTrack's /track carried
	writes writeQueue                // retries of write-backs the core missed (writer.go)
}

// New returns a backend over core. Call Refresh (or let the first call do
// it) to learn the library identity.
func New(core *bridge.Client, opts Options) *Backend {
	opts = opts.withDefaults()
	return &Backend{
		core:    core,
		log:     opts.Logger,
		opts:    opts,
		sizes:   newLRU[string, int64](maxSizeEntries, 0, nil),
		art:     newLRU[string](maxArtEntries, opts.ArtworkCacheBytes, func(b []byte) int64 { return int64(len(b)) }),
		artMiss: newLRU[string, struct{}](maxArtEntries, 0, nil),
		loaded:  newLRU[loadKey, string](maxLoadEntries, 0, nil),
		served:  newLRU[loadKey, servedPerf](maxLoadEntries, 0, nil),
	}
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ErrInvalidLibraryUUID: GET /info answered a library_uuid that is not a
// UUID, so Engine could not parse the track ids built from it.
var ErrInvalidLibraryUUID = errors.New("backend: the core's library_uuid is not a UUID")

// Refresh asks the core for its identity (GET /info) and caches it.
func (b *Backend) Refresh(ctx context.Context) (library.Info, error) {
	in, err := b.core.Info(ctx)
	if err != nil {
		return library.Info{}, err
	}
	id := strings.ToLower(strings.TrimSpace(in.LibraryUUID))
	if !uuidPattern.MatchString(id) {
		return library.Info{}, fmt.Errorf("%w: %q", ErrInvalidLibraryUUID, in.LibraryUUID)
	}
	info := library.Info{ID: id, Name: in.Name}
	b.mu.Lock()
	old := b.info
	b.info = &info
	b.mu.Unlock()
	if old != nil && old.ID != info.ID {
		b.log.Warn("the core's library uuid changed; players will not find tracks by their old ids",
			"old", old.ID, "new", info.ID)
	}
	return info, nil
}

func (b *Backend) cachedInfo() (library.Info, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.info == nil {
		return library.Info{}, false
	}
	return *b.info, true
}

// Info returns the cached library identity, asking the core if unknown.
func (b *Backend) Info(ctx context.Context) (library.Info, error) {
	if info, ok := b.cachedInfo(); ok {
		return info, nil
	}
	info, err := b.Refresh(ctx)
	if err != nil {
		return library.Info{}, b.fail(ctx, "info", err)
	}
	return info, nil
}

// database is the UUID every TrackID carries.
func (b *Backend) database(ctx context.Context) (string, error) {
	info, err := b.Info(ctx)
	return info.ID, err
}

// Playlists returns the core's tree (GET /playlists); every node is a
// plain playlist, there are no smartlists.
func (b *Backend) Playlists(ctx context.Context) ([]*library.Playlist, error) {
	lists, err := b.core.Playlists(ctx)
	if err != nil {
		return nil, b.fail(ctx, "playlists", err)
	}
	return convertPlaylists(lists), nil
}

// Tracks returns the collection (POST /list with id ""). The server does
// not call it: TrackLister, Searcher and FilterProvider answer instead.
func (b *Backend) Tracks(ctx context.Context) ([]*library.Track, error) {
	return b.list(ctx, "")
}

// PlaylistTracks returns a playlist's track ids in list order.
func (b *Backend) PlaylistTracks(ctx context.Context, playlistID string) ([]library.TrackID, error) {
	tracks, err := b.list(ctx, collectionID(playlistID))
	if err != nil {
		return nil, err
	}
	ids := make([]library.TrackID, len(tracks))
	for i, t := range tracks {
		ids[i] = t.ID
	}
	return ids, nil
}

// SmartlistTracks: the core has no smartlists.
func (b *Backend) SmartlistTracks(context.Context, string) ([]library.TrackID, error) {
	return nil, library.ErrNotFound
}

// ListTracks answers a whole GetTracks with one POST /list.
func (b *Backend) ListTracks(ctx context.Context, listType library.ListType, id string) ([]*library.Track, error) {
	if listType == library.SmartList {
		return nil, library.ErrNotFound
	}
	return b.list(ctx, collectionID(id))
}

func (b *Backend) list(ctx context.Context, id string) ([]*library.Track, error) {
	db, err := b.database(ctx)
	if err != nil {
		return nil, err
	}
	tracks, err := b.core.List(ctx, id)
	if errors.Is(err, bridge.ErrNotFound) {
		return nil, nil // an unknown playlist is empty, as in Engine DJ
	}
	if err != nil {
		return nil, b.fail(ctx, "list", err)
	}
	return b.convertTracks(db, tracks), nil
}

// collectionID maps Engine's collection ids ("" and "0") onto the bridge's "".
func collectionID(id string) string {
	if id == "0" {
		return ""
	}
	return id
}

// Track looks a track up (POST /track). When the server calls it for a
// player's GetTrack, the purpose is get_track and the core resolves audio;
// a track without audio is then ErrNotFound, which players show as "Could
// not locate track" (the core has already queued its acquisition).
func (b *Backend) Track(ctx context.Context, id library.TrackID) (*library.Track, error) {
	db, err := b.database(ctx)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(id.Database, db) {
		return nil, library.ErrNotFound
	}
	purpose := bridge.PurposeLookup
	caller, _ := library.CallerFrom(ctx)
	if caller.Method == "GetTrack" {
		purpose = bridge.PurposeGetTrack
	}
	bt, err := b.core.Track(ctx, id.Number, purpose)
	if err != nil {
		return nil, b.fail(ctx, "track", err)
	}
	t := b.convertTrack(db, &bt)
	t.ID = id
	if purpose != bridge.PurposeGetTrack {
		return t, nil
	}
	if bt.Media == nil {
		b.log.Info("GetTrack: no audio yet; the core has queued the track", "track", id.Number, "title", t.Title, "peer", caller.Peer)
		return nil, library.ErrNotFound
	}
	token, ok := parseMediaPath(bt.Media.Path)
	if !ok {
		b.log.Error("GetTrack: the core answered a media path outside C:/hub/<token>.<ext>", "track", id.Number, "path", bt.Media.Path)
		return nil, library.ErrNotFound
	}
	if bt.Media.Size > 0 {
		b.sizes.put(token, bt.Media.Size, sizeTTL)
	} else {
		b.sizes.delete(token) // OpenMedia probes the size
	}
	b.rememberLoad(caller.Peer, id.Number, token, &bt)
	t.Media = library.Media{Path: bt.Media.Path, Size: bt.Media.Size}
	return t, nil
}

// SearchTracks answers a SearchTracks with one POST /search; the core's
// order is the display order.
func (b *Backend) SearchTracks(ctx context.Context, q library.SearchQuery) ([]*library.Track, error) {
	db, err := b.database(ctx)
	if err != nil {
		return nil, err
	}
	tracks, err := b.core.Search(ctx, toQuery(q))
	if err != nil {
		return nil, b.fail(ctx, "search", err)
	}
	return b.convertTracks(db, tracks), nil
}

// SearchFilters answers GetSearchFilters with one POST /filters, rendered
// as Engine DJ does: keys as Camelot names in Camelot order, BPMs as
// integers in numeric order, "" for unknown values. It never fails: an
// error would make the player show the whole search as one
// (BACKEND-GUIDE section 3), so a failed /filters answers empty lists.
func (b *Backend) SearchFilters(ctx context.Context, q library.SearchQuery) (library.FilterOptions, error) {
	f, err := b.core.Filters(ctx, toQuery(q))
	if err != nil {
		if ctx.Err() == nil {
			caller, _ := library.CallerFrom(ctx)
			b.log.Warn("bridge call failed; answering empty search filters", "op", "filters", "rpc", caller.Method, "peer", caller.Peer, "err", err)
		}
		return library.FilterOptions{}, nil
	}
	return library.FilterOptions{
		Genres:  texts(f.Genres),
		Artists: texts(f.Artists),
		Albums:  texts(f.Albums),
		BPMs:    filterBPMs(f.BPMs),
		Keys:    filterKeys(f.Keys),
	}, nil
}

// TrackLoading tells the core a player loaded a track (POST /loading).
func (b *Backend) TrackLoading(ctx context.Context, id library.TrackID) {
	if info, ok := b.cachedInfo(); ok && !strings.EqualFold(id.Database, info.ID) {
		return
	}
	caller, _ := library.CallerFrom(ctx)
	if err := b.core.Loading(ctx, id.Number, caller.Peer); err != nil && ctx.Err() == nil {
		b.log.Warn("could not report a deck load to the core", "track", id.Number, "peer", caller.Peer, "err", err)
	}
}

// fail maps a bridge error for the server (404 -> library.ErrNotFound)
// and logs what is not the player's own doing.
func (b *Backend) fail(ctx context.Context, op string, err error) error {
	if errors.Is(err, bridge.ErrNotFound) {
		return fmt.Errorf("%w (%v)", library.ErrNotFound, err)
	}
	if ctx.Err() != nil {
		return err // the player gave up
	}
	caller, _ := library.CallerFrom(ctx)
	level := slog.LevelWarn
	if errors.Is(err, bridge.ErrCore) || errors.Is(err, bridge.ErrUnauthorized) || errors.Is(err, bridge.ErrBadRequest) {
		level = slog.LevelError
	}
	b.log.Log(ctx, level, "bridge call failed", "op", op, "rpc", caller.Method, "peer", caller.Peer, "err", err)
	return err
}
