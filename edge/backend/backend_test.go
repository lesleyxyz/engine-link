package backend

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"engine-link/edge/bridge"
	"engine-link/edge/internal/fakecore"

	"enginedj-eaas/library"
)

const (
	token = "s3cret-token"
	uuid  = "5fe8f859-5b7b-4884-a459-ee28e0a8afef"
)

func testLogger(t *testing.T) *slog.Logger {
	if testing.Verbose() {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}

// setup starts a fake core and a backend over it.
func setup(t *testing.T, opts Options) (*fakecore.Core, *Backend) {
	t.Helper()
	core := fakecore.New(token, uuid)
	core.SetChangesHold(2 * time.Second)
	url := core.Start()
	t.Cleanup(core.Close)
	c, err := bridge.New(url, token, bridge.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if opts.Logger == nil {
		opts.Logger = testLogger(t)
	}
	return core, New(c, opts)
}

func caller(method string) context.Context {
	return library.WithCaller(context.Background(), library.Caller{Peer: "192.168.1.246:51234", Method: method})
}

func TestTrackMapping(t *testing.T) {
	core, b := setup(t, Options{})
	art := []byte("\xff\xd8thumb")
	core.AddTrack(fakecore.Track{
		Number: 4182, Title: "[BP] Shine On (Extended Mix)", Artist: "Artist A, Artist B", Album: "Shine On EP",
		Genre: "Melodic House & Techno", Comment: "c", Label: "Anjunadeep", Composer: "Comp", Remixer: "Rmx",
		Filename: "f.flac", Key: 1, Rating: 80, Year: 2025, Length: 412, BPM: fakecore.F64(122.4),
		DateAdded: fakecore.Str("2026-10-24T18:01:02Z"),
	}, art, nil, "")
	core.AddTrack(fakecore.Track{Number: 5, Title: "bad \xff utf8", Key: -1, Rating: 150, Year: -3, Length: -1}, nil, nil, "")
	core.AddTrack(fakecore.Track{Number: 6, Title: "odd key", Key: 24, BPM: fakecore.F64(0)}, nil, nil, "")
	core.SetList("17", []int64{4182, 5, 6})

	tracks, err := b.ListTracks(context.Background(), library.PlayList, "17")
	if err != nil {
		t.Fatal(err)
	}
	if len(tracks) != 3 {
		t.Fatalf("%d tracks", len(tracks))
	}
	got := tracks[0]
	want := library.Track{
		ID:    library.TrackID{Number: 4182, Database: uuid},
		Title: "[BP] Shine On (Extended Mix)", Artist: "Artist A, Artist B", Album: "Shine On EP",
		Genre: "Melodic House & Techno", Comment: "c", Label: "Anjunadeep", Composer: "Comp", Remixer: "Rmx",
		Filename: "f.flac", Key: 1, Rating: 80, Year: 2025, Length: 412,
		DateAdded: time.Date(2026, 10, 24, 18, 1, 2, 0, time.UTC), ArtworkID: "art-4182",
	}
	if got.ID != want.ID || got.Title != want.Title || got.Artist != want.Artist || got.Album != want.Album ||
		got.Genre != want.Genre || got.Comment != want.Comment || got.Label != want.Label || got.Composer != want.Composer ||
		got.Remixer != want.Remixer || got.Filename != want.Filename || got.Key != want.Key || got.Rating != want.Rating ||
		got.Year != want.Year || got.Length != want.Length || !got.DateAdded.Equal(want.DateAdded) || got.ArtworkID != want.ArtworkID {
		t.Fatalf("got  %+v\nwant %+v", *got, want)
	}
	if got.BPM == nil || *got.BPM != 122.4 || !bytes.Equal(got.Artwork, art) || got.Media != (library.Media{}) {
		t.Fatalf("bpm %v artwork %q media %+v", got.BPM, got.Artwork, got.Media)
	}
	if r, ok := got.RoundedBPM(); !ok || r != 122 {
		t.Fatalf("rounded bpm %d", r)
	}
	odd := tracks[1]
	if odd.Key != library.NoKey || odd.Rating != 100 || odd.Year != 0 || odd.Length != 0 || odd.BPM != nil ||
		!odd.DateAdded.IsZero() || odd.Artwork != nil || odd.ArtworkID != "" || odd.Title != "bad \uFFFD utf8" {
		t.Fatalf("defaults %+v", *odd)
	}
	if tracks[2].Key != library.NoKey || tracks[2].BPM != nil {
		t.Fatalf("out of range key / zero bpm: %+v", *tracks[2])
	}
}

func TestListsAndPlaylists(t *testing.T) {
	core, b := setup(t, Options{})
	for n := int64(1); n <= 3; n++ {
		core.AddTrack(fakecore.Track{Number: n, Title: "t", Key: -1}, nil, nil, "")
	}
	core.SetList("", []int64{1, 2, 3})
	core.SetList("17", []int64{3, 1})
	core.SetPlaylists([]fakecore.Playlist{{ID: "1", Title: "Search History"}, {ID: "17", Title: "Mine", Children: []fakecore.Playlist{{ID: "18", Title: "Sub"}}}})
	ctx := context.Background()

	lists, err := b.Playlists(ctx)
	if err != nil || len(lists) != 2 || lists[1].ID != "17" || lists[1].Type != library.PlayList || len(lists[1].Children) != 1 || lists[1].Children[0].Title != "Sub" {
		t.Fatalf("%+v %v", lists, err)
	}
	for _, id := range []string{"", "0"} {
		tracks, err := b.ListTracks(ctx, library.PlayList, id)
		if err != nil || len(tracks) != 3 {
			t.Fatalf("collection %q: %d %v", id, len(tracks), err)
		}
	}
	all, err := b.Tracks(ctx)
	if err != nil || len(all) != 3 {
		t.Fatalf("Tracks: %d %v", len(all), err)
	}
	ids, err := b.PlaylistTracks(ctx, "17")
	if err != nil || len(ids) != 2 || ids[0] != (library.TrackID{Number: 3, Database: uuid}) {
		t.Fatalf("PlaylistTracks %v %v", ids, err)
	}
	if tracks, err := b.ListTracks(ctx, library.PlayList, "999"); err != nil || len(tracks) != 0 {
		t.Fatalf("unknown playlist: %v %v", tracks, err)
	}
	core.Reset()
	if _, err := b.ListTracks(ctx, library.SmartList, "17"); !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("smartlist: %v", err)
	}
	if _, err := b.SmartlistTracks(ctx, "x"); !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("SmartlistTracks: %v", err)
	}
	if core.Count("/") != 0 {
		t.Fatal("smartlists reached the core")
	}
	// The collection is asked for with id "" whatever Engine called it.
	b.ListTracks(ctx, library.PlayList, "0")
	if reqs := core.Requests(); len(reqs) != 1 || string(reqs[0].Body) != `{"id":""}` {
		t.Fatalf("collection request %+v", reqs)
	}
}

func TestTrackPurpose(t *testing.T) {
	core, b := setup(t, Options{})
	audio := []byte("RIFF....WAVE")
	e := core.AddTrack(fakecore.Track{Number: 4182, Title: "hit", Key: 3}, nil, audio, "wav")
	core.AddTrack(fakecore.Track{Number: 4183, Title: "miss", Key: -1}, nil, nil, "")
	id := library.TrackID{Number: 4182, Database: uuid}

	purposes := func() []string {
		var out []string
		for _, r := range core.Requests() {
			if r.Path == "/track" {
				out = append(out, string(r.Body))
			}
		}
		core.Reset()
		return out
	}

	tr, err := b.Track(caller("GetTrack"), id)
	if err != nil {
		t.Fatal(err)
	}
	if tr.Media.Path != "C:/hub/"+e.Token+".wav" || tr.Media.Size != int64(len(audio)) || tr.Title != "hit" || tr.ID != id {
		t.Fatalf("%+v", tr)
	}
	if got := purposes(); len(got) != 1 || got[0] != `{"number":4182,"purpose":"get_track"}` {
		t.Fatalf("GetTrack sent %q", got)
	}
	for _, ctx := range []context.Context{context.Background(), caller("SearchTracks"), caller("HTTP"), caller("PutEvents")} {
		tr, err := b.Track(ctx, id)
		if err != nil || tr.Media != (library.Media{}) {
			t.Fatalf("lookup: %+v %v", tr, err)
		}
		if got := purposes(); len(got) != 1 || got[0] != `{"number":4182,"purpose":"lookup"}` {
			t.Fatalf("lookup sent %q", got)
		}
	}
	// No audio: Engine's "Could not locate track".
	if _, err := b.Track(caller("GetTrack"), library.TrackID{Number: 4183, Database: uuid}); !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("miss: %v", err)
	}
	if _, err := b.Track(context.Background(), library.TrackID{Number: 1, Database: uuid}); !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("unknown number: %v", err)
	}
	core.Reset()
	if _, err := b.Track(caller("GetTrack"), library.TrackID{Number: 4182, Database: "00000000-0000-0000-0000-000000000000"}); !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("foreign database: %v", err)
	}
	if core.Count("/track") != 0 {
		t.Fatal("a foreign track id reached the core")
	}
	// Without write-back there is none: nothing on a load, and ErrNotFound for
	// the server's re-reads, so it never sends other players an empty record.
	if p, err := b.PerformanceData(caller("GetTrack"), id); p != nil || err != nil {
		t.Fatalf("performance data on a load %v %v", p, err)
	}
	if p, err := b.PerformanceData(context.Background(), id); p != nil || !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("performance data %v %v", p, err)
	}
}

func TestSearchMapping(t *testing.T) {
	core, b := setup(t, Options{})
	core.AddTrack(fakecore.Track{Number: 2, Title: "second", Key: -1}, nil, nil, "")
	core.AddTrack(fakecore.Track{Number: 1, Title: "first", Key: -1}, nil, nil, "")
	core.SetSearch(func(fakecore.Query) []int64 { return []int64{2, 1} })
	q := library.SearchQuery{
		Text:    "daft punk",
		Fields:  []library.Column{library.ColumnTitle, library.ColumnArtist},
		Filters: []library.Filter{{Column: library.ColumnKey, Values: []string{"1", "9a", "", "Am"}}, {Column: library.ColumnBPM, Values: []string{"128"}}},
		Sorts:   []library.Sort{{Column: library.ColumnDateAdded}, {Column: library.ColumnTitle, Descending: true}},
	}
	tracks, err := b.SearchTracks(caller("SearchTracks"), q)
	if err != nil || len(tracks) != 2 || tracks[0].Title != "second" {
		t.Fatalf("%v %v", tracks, err)
	}
	// Key filters reach the core as key indexes, whatever form the player
	// used ("9a" is a Camelot name, "" an unknown key, "Am" no key at all).
	want := `{"text":"daft punk","fields":["title","artist"],"filters":[{"column":"key","values":["1","3","-1","Am"]},{"column":"bpm","values":["128"]}],"sorts":[{"column":"date_added","desc":false},{"column":"title","desc":true}]}`
	if body := bodyOf(t, core, "/search"); body != want {
		t.Fatalf("body %s\nwant %s", body, want)
	}
}

func TestSearchFilters(t *testing.T) {
	core, b := setup(t, Options{})
	core.SetFilters(map[string]any{
		"genres": []any{"House", ""}, "artists": []any{"A"}, "albums": []any{},
		"bpms": []any{128, 120, nil, "124", 119.6}, "keys": []any{3, 1, -1, "5", 1, 99},
	})
	got, err := b.SearchFilters(caller("GetSearchFilters"), library.SearchQuery{Text: "x", Fields: []library.Column{library.ColumnTitle}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got.Genres, "|") != "House|" || strings.Join(got.Artists, "|") != "A" || len(got.Albums) != 0 ||
		strings.Join(got.BPMs, "|") != "120|124|128" || strings.Join(got.Keys, "|") != "|8A|9A|10A" {
		t.Fatalf("%+v", got)
	}
	if body := bodyOf(t, core, "/filters"); body != `{"text":"x","fields":["title"],"filters":[],"sorts":[]}` {
		t.Fatalf("body %s", body)
	}
}

func TestSearchFiltersNeverFail(t *testing.T) {
	core, b := setup(t, Options{})
	q := library.SearchQuery{Text: "x", Fields: []library.Column{library.ColumnTitle}}
	for _, status := range []int{500, 404, 401, 400} {
		core.ForceStatus("/filters", status)
		got, err := b.SearchFilters(caller("GetSearchFilters"), q)
		if err != nil {
			t.Fatalf("HTTP %d: %v", status, err)
		}
		if len(got.Genres)+len(got.Artists)+len(got.Albums)+len(got.BPMs)+len(got.Keys) != 0 {
			t.Fatalf("HTTP %d: %+v", status, got)
		}
	}
	core.Close() // unreachable core
	if _, err := b.SearchFilters(caller("GetSearchFilters"), q); err != nil {
		t.Fatalf("unreachable core: %v", err)
	}
	ctx, cancel := context.WithCancel(caller("GetSearchFilters"))
	cancel() // the player gave up
	if _, err := b.SearchFilters(ctx, q); err != nil {
		t.Fatalf("cancelled: %v", err)
	}
}

// bodyOf returns the body of the only recorded request to path.
func bodyOf(t *testing.T, core *fakecore.Core, path string) string {
	t.Helper()
	var bodies []string
	for _, r := range core.Requests() {
		if r.Path == path {
			bodies = append(bodies, string(r.Body))
		}
	}
	if len(bodies) != 1 {
		t.Fatalf("%d requests to %s, want 1", len(bodies), path)
	}
	return bodies[0]
}

func TestArtwork(t *testing.T) {
	core, b := setup(t, Options{ArtworkRequestBudget: 500 * time.Millisecond})
	core.SetArtworkRows(1)
	for n := int64(1); n <= 4; n++ {
		core.AddTrack(fakecore.Track{Number: n, Title: "t", Key: -1}, []byte{byte(n), 0xd8}, nil, "")
	}
	core.SetList("a", []int64{1, 2, 3})
	core.SetList("b", []int64{4, 1})
	ctx := context.Background()

	tracks, _ := b.ListTracks(ctx, library.PlayList, "a")
	if !bytes.Equal(tracks[0].Artwork, []byte{1, 0xd8}) || tracks[1].Artwork != nil || tracks[1].ArtworkID != "art-2" {
		t.Fatalf("rows %+v / %+v", tracks[0], tracks[1])
	}
	// Inline artwork is remembered: track 1 is row 2 of list b, without artwork_b64.
	tracks, _ = b.ListTracks(ctx, library.PlayList, "b")
	if !bytes.Equal(tracks[1].Artwork, []byte{1, 0xd8}) {
		t.Fatalf("cached inline artwork missing: %+v", tracks[1])
	}
	core.Reset()
	// Per-row fetches are cached.
	for range 2 {
		if art, err := b.Artwork(ctx, "art-2"); err != nil || !bytes.Equal(art, []byte{2, 0xd8}) {
			t.Fatalf("%q %v", art, err)
		}
	}
	if n := core.Count("/artwork/"); n != 1 {
		t.Fatalf("%d /artwork calls, want 1", n)
	}
	// Unknown ids are remembered too.
	for range 2 {
		if _, err := b.Artwork(ctx, "art-404"); !errors.Is(err, library.ErrNotFound) {
			t.Fatal(err)
		}
	}
	if n := core.Count("/artwork/"); n != 2 {
		t.Fatalf("%d /artwork calls, want 2", n)
	}

	// One request may spend ArtworkRequestBudget (500 ms) waiting.
	core.Reset()
	core.Delay("/artwork/", 300*time.Millisecond)
	stream, cancel := context.WithCancel(caller("GetTracks"))
	began := time.Now()
	for _, id := range []string{"art-3", "nope-1", "nope-2", "nope-3", "nope-4"} {
		b.Artwork(stream, id)
	}
	if n := core.Count("/artwork/"); n != 2 {
		t.Fatalf("%d /artwork calls within one request, want 2 (300 ms each, 500 ms budget)", n)
	}
	if took := time.Since(began); took > 900*time.Millisecond {
		t.Fatalf("five rows took %v", took)
	}
	cancel()
	// A new request has a new budget.
	b.art.delete("art-3")
	stream2, cancel2 := context.WithCancel(caller("GetTracks"))
	defer cancel2()
	if _, err := b.Artwork(stream2, "art-3"); err != nil {
		t.Fatal(err)
	}
	if n := core.Count("/artwork/"); n != 3 {
		t.Fatalf("%d /artwork calls, want 3", n)
	}
	// Budgets of finished requests are forgotten.
	time.Sleep(50 * time.Millisecond)
	n := 0
	b.budgets.Range(func(any, any) bool { n++; return true })
	if n != 1 {
		t.Fatalf("%d live budgets, want 1", n)
	}
}

func TestLoading(t *testing.T) {
	core, b := setup(t, Options{})
	if _, err := b.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.TrackLoading(context.WithoutCancel(caller("GetTrack")), library.TrackID{Number: 4182, Database: uuid})
	b.TrackLoading(caller("GetTrack"), library.TrackID{Number: 1, Database: "00000000-0000-0000-0000-000000000000"})
	var bodies []string
	for _, r := range core.Requests() {
		if r.Path == "/loading" {
			bodies = append(bodies, string(r.Body))
		}
	}
	if len(bodies) != 1 || bodies[0] != `{"number":4182,"peer":"192.168.1.246:51234"}` {
		t.Fatalf("%q", bodies)
	}
}

func TestInfo(t *testing.T) {
	core, b := setup(t, Options{})
	for range 3 {
		info, err := b.Info(context.Background())
		if err != nil || info.ID != uuid || info.Name != "Fake Hub" {
			t.Fatalf("%+v %v", info, err)
		}
	}
	if n := core.Count("/info"); n != 1 {
		t.Fatalf("%d /info calls, want 1 (cached)", n)
	}
	core.SetIdentity("not-a-uuid", "Fake Hub")
	if _, err := b.Refresh(context.Background()); !errors.Is(err, ErrInvalidLibraryUUID) {
		t.Fatal(err)
	}
	core.SetIdentity(strings.ToUpper(uuid), "Fake Hub")
	if info, err := b.Refresh(context.Background()); err != nil || info.ID != uuid {
		t.Fatalf("upper-case uuid: %+v %v", info, err)
	}
}

func TestBridgeFailures(t *testing.T) {
	core, b := setup(t, Options{})
	b.Refresh(context.Background())
	core.ForceStatus("/list", 500)
	if _, err := b.ListTracks(caller("GetTracks"), library.PlayList, "1"); !errors.Is(err, bridge.ErrCore) {
		t.Fatalf("500: %v", err)
	}
	core.ForceStatus("/track", 404)
	if _, err := b.Track(caller("GetTrack"), library.TrackID{Number: 1, Database: uuid}); !errors.Is(err, library.ErrNotFound) {
		t.Fatalf("404: %v", err)
	}
	// A player deadline too close for a bridge call fails at once.
	ctx, cancel := context.WithTimeout(caller("GetTrack"), 100*time.Millisecond)
	defer cancel()
	if _, err := b.Playlists(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("no budget: %v", err)
	}
}

func TestArtworkNotReadyIsNoMiss(t *testing.T) {
	core, b := setup(t, Options{})
	core.SetArtworkRows(0)
	core.AddTrack(fakecore.Track{Number: 1, Title: "t", Key: -1}, []byte{1, 0xd8}, nil, "")
	ctx := context.Background()
	later := func() time.Time { return time.Now().Add(artNotReadyTTL + time.Second) }

	// Still being made: no artwork now, but asked again soon.
	core.SetArtworkNotReady("art-1", true)
	if _, err := b.Artwork(ctx, "art-1"); !errors.Is(err, library.ErrNotFound) {
		t.Fatal(err)
	}
	core.SetArtworkNotReady("art-1", false)
	b.artMiss.now = later
	if art, err := b.Artwork(ctx, "art-1"); err != nil || !bytes.Equal(art, []byte{1, 0xd8}) {
		t.Fatalf("%q %v", art, err)
	}
	// A real miss (404) is remembered well past that.
	b.artMiss.now = time.Now
	if _, err := b.Artwork(ctx, "art-404"); !errors.Is(err, library.ErrNotFound) {
		t.Fatal(err)
	}
	b.artMiss.now = later
	if _, err := b.Artwork(ctx, "art-404"); !errors.Is(err, library.ErrNotFound) {
		t.Fatal(err)
	}
	if n := core.Count("/artwork/"); n != 3 {
		t.Fatalf("%d /artwork calls, want 3", n)
	}
}
