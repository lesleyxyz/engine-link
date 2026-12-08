package bridge_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"engine-link/edge/bridge"
	"engine-link/edge/internal/fakecore"
)

const (
	token = "s3cret-token"
	uuid  = "5fe8f859-5b7b-4884-a459-ee28e0a8afef"
)

// docTrack is the BridgeTrack example of docs/bridge-api.md, verbatim.
const docTrack = `{
  "number": 4182,
  "title": "[BP] Shine On (Extended Mix)",
  "artist": "Artist A, Artist B",
  "album": "Shine On EP",
  "genre": "Melodic House & Techno",
  "comment": "",
  "label": "Anjunadeep",
  "composer": "",
  "remixer": "",
  "filename": "",
  "key": 1,
  "rating": 0,
  "year": 2025,
  "length": 412,
  "bpm": 122.0,
  "date_added": "2026-10-24T18:01:02Z",
  "artwork_b64": "/9j/4AAQ...",
  "artwork_id": "a91c03",
  "media": {"path": "C:/hub/Qm9ZxP0d1A2b3C4d5E6f7g.flac", "size": 41234567}
}`

func TestDocTrackPayload(t *testing.T) {
	var tr bridge.Track
	if err := json.Unmarshal([]byte(docTrack), &tr); err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 10, 24, 18, 1, 2, 0, time.UTC)
	switch {
	case tr.Number != 4182, tr.Title != "[BP] Shine On (Extended Mix)", tr.Artist != "Artist A, Artist B",
		tr.Album != "Shine On EP", tr.Genre != "Melodic House & Techno", tr.Label != "Anjunadeep",
		tr.Key != 1, tr.Rating != 0, tr.Year != 2025, tr.Length != 412:
		t.Fatalf("scalars: %+v", tr)
	case tr.BPM == nil || *tr.BPM != 122:
		t.Fatalf("bpm %v", tr.BPM)
	case !tr.DateAdded.Equal(want):
		t.Fatalf("date_added %v, want %v", tr.DateAdded, want)
	case tr.ArtworkID != "a91c03":
		t.Fatalf("artwork_id %q", tr.ArtworkID)
	case tr.Artwork != nil:
		t.Fatalf("the doc's elided artwork %q is not base64; want it dropped, got %d bytes", "/9j/4AAQ...", len(tr.Artwork))
	case tr.Media == nil || tr.Media.Path != "C:/hub/Qm9ZxP0d1A2b3C4d5E6f7g.flac" || tr.Media.Size != 41234567:
		t.Fatalf("media %+v", tr.Media)
	}

	jpeg := []byte{0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 'J', 'F', 'I', 'F'}
	withArt := strings.Replace(docTrack, `"/9j/4AAQ..."`, `"/9j/4AAQSkZJRg=="`, 1)
	if err := json.Unmarshal([]byte(withArt), &tr); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(tr.Artwork, jpeg) {
		t.Fatalf("artwork % x, want % x", tr.Artwork, jpeg)
	}
}

func TestLenientDecoding(t *testing.T) {
	var tr bridge.Track
	in := `{"number": "77", "title": null, "key": null, "rating": 79.6, "year": "2024", "length": 412.4,
		"bpm": null, "date_added": "", "artwork_b64": null, "artwork_id": null, "media": null}`
	if err := json.Unmarshal([]byte(in), &tr); err != nil {
		t.Fatal(err)
	}
	if tr.Number != 77 || tr.Title != "" || tr.Key != -1 || tr.Rating != 80 || tr.Year != 2024 || tr.Length != 412 ||
		tr.BPM != nil || !tr.DateAdded.IsZero() || tr.Artwork != nil || tr.ArtworkID != "" || tr.Media != nil {
		t.Fatalf("%+v", tr)
	}
	// A missing key is unknown too, and URL-safe unpadded base64 decodes.
	if err := json.Unmarshal([]byte(`{"number": 1, "artwork_b64": "_9j_4AAQSkZJRg", "date_added": "2026-10-24 18:01:02"}`), &tr); err != nil {
		t.Fatal(err)
	}
	if tr.Key != -1 || len(tr.Artwork) != 10 || !tr.DateAdded.Equal(time.Date(2026, 10, 24, 18, 1, 2, 0, time.UTC)) {
		t.Fatalf("%+v", tr)
	}
	if err := json.Unmarshal([]byte(`{"number": 2, "date_added": 1761328862}`), &tr); err != nil {
		t.Fatal(err)
	}
	if tr.DateAdded.Unix() != 1761328862 {
		t.Fatalf("unix date %v", tr.DateAdded)
	}

	var p bridge.Playlist
	if err := json.Unmarshal([]byte(`{"id": 17, "title": "Search History", "children": [{"id": "18", "title": "x", "children": null}]}`), &p); err != nil {
		t.Fatal(err)
	}
	if p.ID != "17" || len(p.Children) != 1 || p.Children[0].ID != "18" {
		t.Fatalf("%+v", p)
	}

	var f bridge.Filters
	if err := json.Unmarshal([]byte(`{"genres": ["House", null], "artists": [], "albums": null, "bpms": [120, "128", 99.5, null], "keys": [1, "3", -1]}`), &f); err != nil {
		t.Fatal(err)
	}
	if strings.Join(f.Genres, "|") != "House|" || len(f.Artists) != 0 || f.Albums != nil ||
		strings.Join(f.BPMs, "|") != "120|128|99.5|" || strings.Join(f.Keys, "|") != "1|3|-1" {
		t.Fatalf("%+v", f)
	}

	var c bridge.Changes
	if err := json.Unmarshal([]byte(`{"seq": 912, "changes": [{"kind": "content", "playlist_ids": [17, "0"]}, {"kind": "tracks", "numbers": [4182, "5"]}]}`), &c); err != nil {
		t.Fatal(err)
	}
	if c.Seq != 912 || len(c.Changes) != 2 || strings.Join(c.Changes[0].PlaylistIDs, ",") != "17,0" ||
		len(c.Changes[1].Numbers) != 2 || c.Changes[1].Numbers[1] != 5 {
		t.Fatalf("%+v", c)
	}
}

func newCore(t *testing.T) (*fakecore.Core, *bridge.Client) {
	t.Helper()
	core := fakecore.New(token, uuid)
	core.SetChangesHold(2 * time.Second)
	url := core.Start()
	t.Cleanup(core.Close)
	c, err := bridge.New(url, token, bridge.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return core, c
}

func TestEndpoints(t *testing.T) {
	core, c := newCore(t)
	ctx := t.Context()
	art := []byte("jpeg-bytes")
	core.AddTrack(fakecore.Track{Number: 4182, Title: "Shine On", Artist: "A", Key: 1, BPM: fakecore.F64(122), DateAdded: fakecore.Str("2026-10-24T18:01:02Z")}, art, []byte("audio"), "flac")
	core.AddTrack(fakecore.Track{Number: 7, Title: "Other", Key: -1}, nil, nil, "")
	core.SetList("", []int64{4182, 7})
	core.SetList("17", []int64{7, 4182})
	core.SetPlaylists([]fakecore.Playlist{{ID: "1", Title: "Search History"}, {ID: "17", Title: "Mine", Children: []fakecore.Playlist{{ID: "18", Title: "Sub"}}}})
	core.SetFilters(map[string]any{"genres": []string{"House"}, "artists": []string{}, "albums": []string{}, "bpms": []int{122}, "keys": []int{1}})

	info, err := c.Info(ctx)
	if err != nil || info.LibraryUUID != uuid || info.Name != "Fake Hub" {
		t.Fatalf("info %+v %v", info, err)
	}
	lists, err := c.Playlists(ctx)
	if err != nil || len(lists) != 2 || lists[1].ID != "17" || len(lists[1].Children) != 1 {
		t.Fatalf("playlists %+v %v", lists, err)
	}
	tracks, err := c.List(ctx, "17")
	if err != nil || len(tracks) != 2 || tracks[0].Number != 7 || tracks[1].Number != 4182 {
		t.Fatalf("list %+v %v", tracks, err)
	}
	if !bytes.Equal(tracks[1].Artwork, art) || tracks[1].ArtworkID != "art-4182" || tracks[0].Key != -1 {
		t.Fatalf("list rows %+v", tracks)
	}
	if tracks, err := c.List(ctx, "nope"); err != nil || len(tracks) != 0 {
		t.Fatalf("unknown list %+v %v", tracks, err)
	}
	found, err := c.Search(ctx, bridge.Query{Text: "shine", Fields: []string{bridge.ColumnTitle}})
	if err != nil || len(found) != 1 || found[0].Number != 4182 {
		t.Fatalf("search %+v %v", found, err)
	}
	filters, err := c.Filters(ctx, bridge.Query{Text: "shine"})
	if err != nil || strings.Join(filters.Genres, ",") != "House" || strings.Join(filters.Keys, ",") != "1" || strings.Join(filters.BPMs, ",") != "122" {
		t.Fatalf("filters %+v %v", filters, err)
	}
	got, err := c.Track(ctx, 4182, bridge.PurposeGetTrack)
	if err != nil || got.Media == nil || got.Media.Size != 5 || !strings.HasPrefix(got.Media.Path, "C:/hub/") {
		t.Fatalf("get_track %+v %v", got, err)
	}
	got, err = c.Track(ctx, 4182, bridge.PurposeLookup)
	if err != nil || got.Media != nil || got.Title != "Shine On" {
		t.Fatalf("lookup %+v %v", got, err)
	}
	if _, err := c.Track(ctx, 99, bridge.PurposeLookup); !errors.Is(err, bridge.ErrNotFound) {
		t.Fatalf("unknown track: %v", err)
	}
	if err := c.Loading(ctx, 4182, "192.168.1.246:51234"); err != nil {
		t.Fatal(err)
	}
	if data, err := c.Artwork(ctx, "art-4182"); err != nil || !bytes.Equal(data, art) {
		t.Fatalf("artwork %q %v", data, err)
	}
	if _, err := c.Artwork(ctx, "art-404"); !errors.Is(err, bridge.ErrNotFound) {
		t.Fatalf("unknown artwork: %v", err)
	}
	ch, err := c.Changes(ctx, 0)
	if err != nil || ch.Seq != 0 || len(ch.Changes) != 0 {
		t.Fatalf("changes %+v %v", ch, err)
	}
	health, err := c.Health(ctx)
	if err != nil || !bytes.Contains(health, []byte(`"status":"ok"`)) {
		t.Fatalf("health %s %v", health, err)
	}

	// Every call was authenticated and carried a budget; bodies match the doc.
	for _, r := range core.Requests() {
		if r.Auth != "Bearer "+token {
			t.Errorf("%s %s: Authorization %q", r.Method, r.Path, r.Auth)
		}
		if ms, err := strconv.Atoi(r.Budget); err != nil || ms <= 0 {
			t.Errorf("%s %s: X-Hub-Budget-Ms %q", r.Method, r.Path, r.Budget)
		}
		switch r.Path {
		case "/search", "/filters":
			if r.Path == "/filters" && string(r.Body) != `{"text":"shine","fields":[],"filters":[],"sorts":[]}` {
				t.Errorf("filters body %s", r.Body)
			}
		case "/track":
			if !bytes.Contains(r.Body, []byte(`"purpose":"`)) || !bytes.Contains(r.Body, []byte(`"number":`)) {
				t.Errorf("track body %s", r.Body)
			}
		case "/loading":
			if string(r.Body) != `{"number":4182,"peer":"192.168.1.246:51234"}` {
				t.Errorf("loading body %s", r.Body)
			}
		case "/changes":
			if r.Query != "since=0" {
				t.Errorf("changes query %q", r.Query)
			}
		}
	}
}

// budgetServer records X-Hub-Budget-Ms and answers {} after delay.
func budgetServer(t *testing.T, delay time.Duration) (*bridge.Client, *atomic.Int64, *atomic.Int32) {
	t.Helper()
	var budget atomic.Int64
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		ms, _ := strconv.ParseInt(r.Header.Get(bridge.BudgetHeader), 10, 64)
		budget.Store(ms)
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, `{"library_uuid":"`+uuid+`"}`)
	}))
	t.Cleanup(srv.Close)
	c, err := bridge.New(srv.URL, token, bridge.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return c, &budget, &calls
}

func TestBudgetHeader(t *testing.T) {
	c, budget, calls := budgetServer(t, 0)

	// No deadline: the endpoint's cap.
	if _, err := c.Info(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, want := budget.Load(), bridge.DefaultCaps().Info.Milliseconds(); got != want {
		t.Errorf("no deadline: budget %d ms, want the cap %d", got, want)
	}
	// A player deadline 2 s away: 2 s minus the 500 ms margin.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.Info(ctx); err != nil {
		t.Fatal(err)
	}
	if got := budget.Load(); got < 1400 || got > 1500 {
		t.Errorf("2 s deadline: budget %d ms, want about 1500", got)
	}
	// WithCap hands out an exact slice.
	if _, err := c.Info(bridge.WithCap(context.Background(), 700*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if got := budget.Load(); got != 700 {
		t.Errorf("WithCap: budget %d ms, want 700", got)
	}
	// Too close to the deadline: nothing is sent.
	before := calls.Load()
	ctx, cancel = context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := c.Info(ctx)
	if !errors.Is(err, bridge.ErrNoBudget) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("300 ms before the deadline: %v", err)
	}
	if calls.Load() != before {
		t.Error("a call without budget reached the core")
	}
}

func TestTimeoutIsBudgetPlusGrace(t *testing.T) {
	c, _, _ := budgetServer(t, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err := c.Info(ctx) // budget 1000 ms, HTTP timeout 1250 ms
	took := time.Since(began)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	if took < 1150*time.Millisecond || took > 1450*time.Millisecond {
		t.Fatalf("gave up after %v, want about 1.25 s (budget 1 s + 250 ms)", took)
	}
}

func TestStatusErrors(t *testing.T) {
	for code, want := range map[int]error{
		400: bridge.ErrBadRequest, 401: bridge.ErrUnauthorized, 404: bridge.ErrNotFound,
		500: bridge.ErrCore, 503: bridge.ErrCore, 418: bridge.ErrStatus,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "nope", code)
		}))
		c, _ := bridge.New(srv.URL, token, bridge.Options{})
		_, err := c.Playlists(context.Background())
		var se *bridge.StatusError
		if !errors.Is(err, want) || !errors.As(err, &se) || se.Code != code || se.Path != "/playlists" || se.Body != "nope" {
			t.Errorf("%d: %v", code, err)
		}
		srv.Close()
	}
	// The real core's answer to a wrong token.
	core := fakecore.New(token, uuid)
	defer core.Close()
	c, _ := bridge.New(core.Start(), "wrong", bridge.Options{})
	if _, err := c.Info(context.Background()); !errors.Is(err, bridge.ErrUnauthorized) {
		t.Errorf("wrong token: %v", err)
	}
}

func TestNewBaseURL(t *testing.T) {
	for in, want := range map[string]string{
		"http://127.0.0.1:53817":             "http://127.0.0.1:53817/bridge/v1",
		"http://127.0.0.1:53817/":            "http://127.0.0.1:53817/bridge/v1",
		"http://127.0.0.1:53817/bridge/v1":   "http://127.0.0.1:53817/bridge/v1",
		" http://127.0.0.1:53817/bridge/v1/": "http://127.0.0.1:53817/bridge/v1",
	} {
		c, err := bridge.New(in, token, bridge.Options{})
		if err != nil || c.BaseURL() != want {
			t.Errorf("%q: %v %v", in, c, err)
		}
	}
	for _, bad := range []string{"", "127.0.0.1:53817", "ftp://127.0.0.1/", "http://", "http://h/?q=1"} {
		if _, err := bridge.New(bad, token, bridge.Options{}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestMediaStream(t *testing.T) {
	core, c := newCore(t)
	audio := bytes.Repeat([]byte("0123456789abcdef"), 1000)
	e := core.AddTrack(fakecore.Track{Number: 1, Title: "x"}, nil, audio, "mp3")
	ctx := t.Context()

	s, err := c.Media(ctx, e.Token, 100, 199, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(s)
	s.Close()
	if err != nil || s.Status != 206 || s.Start != 100 || s.End != 199 || s.Total != int64(len(audio)) || !bytes.Equal(got, audio[100:200]) {
		t.Fatalf("ranged: status %d %d-%d/%d, %d bytes, %v", s.Status, s.Start, s.End, s.Total, len(got), err)
	}
	s, err = c.Media(ctx, e.Token, 15000, -1, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(s)
	s.Close()
	if !bytes.Equal(got, audio[15000:]) {
		t.Fatalf("open-ended range: %d bytes", len(got))
	}
	reqs := core.Requests()
	if reqs[0].Range != "bytes=100-199" || reqs[1].Range != "bytes=15000-" {
		t.Fatalf("ranges %q %q", reqs[0].Range, reqs[1].Range)
	}
	if _, err := c.Media(ctx, "unknown-token", 0, -1, 0); !errors.Is(err, bridge.ErrNotFound) {
		t.Fatalf("unknown token: %v", err)
	}

	// A stalled stream fails with ErrIdle.
	core.SetMedia(fakecore.MediaOptions{Stall: true})
	s, err = c.Media(ctx, e.Token, 0, -1, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	_, err = s.Read(make([]byte, 10))
	s.Close()
	if !errors.Is(err, bridge.ErrIdle) || time.Since(began) > 2*time.Second {
		t.Fatalf("stall: %v after %v", err, time.Since(began))
	}
}

func TestMediaHeaderTimeout(t *testing.T) {
	core := fakecore.New(token, uuid)
	defer core.Close()
	url := core.Start()
	c, _ := bridge.New(url, token, bridge.Options{Caps: bridge.Caps{Media: 300 * time.Millisecond}})
	e := core.AddTrack(fakecore.Track{Number: 1}, nil, []byte("abc"), "")
	core.Delay("/media/", 3*time.Second)
	began := time.Now()
	_, err := c.Media(context.Background(), e.Token, 0, -1, 0)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(began) > 1500*time.Millisecond {
		t.Fatalf("%v after %v", err, time.Since(began))
	}
}
