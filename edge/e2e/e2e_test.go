// Package e2e runs the enginedj-eaas server with the bridge backend over a
// fake core and drives it with the enginedj-eaas client the way an Engine
// OS player does. Everything listens on 127.0.0.1 ports chosen by the
// system; discovery is off.
package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"engine-link/edge/backend"
	"engine-link/edge/bridge"
	"engine-link/edge/internal/fakecore"

	"enginedj-eaas/client"
	enginelibraryv1 "enginedj-eaas/gen/enginelibrary/v1"
	"enginedj-eaas/library"
	"enginedj-eaas/server"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	token    = "e2e-bridge-token"
	libUUID  = "5fe8f859-5b7b-4884-a459-ee28e0a8afef"
	deviceID = "557a0d7b-98b3-467c-81b3-51d50587c196" // what the SC LIVE 4 sends
)

type harness struct {
	core     *fakecore.Core
	lib      *backend.Backend
	srv      *server.Server
	c        *client.Client
	httpBase string
	audio    []byte
	hitToken string
	grpcAddr string
}

func logger() *slog.Logger {
	if testing.Verbose() {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}

func start(t *testing.T) *harness { t.Helper(); return startWith(t, false) }

// startWith starts the harness; writeBack serves the backend as hub-edge
// does with HUB_EDGE_WRITE_BACK=1 (a library.Writer).
func startWith(t *testing.T, writeBack bool) *harness {
	t.Helper()
	core := fakecore.New(token, libUUID)
	core.SetChangesHold(3 * time.Second)
	core.Push() // a real core's sequence starts above 0
	url := core.Start()
	t.Cleanup(core.Close)

	var big []int64
	for i := 1; i <= 60; i++ {
		n := int64(1000 + i)
		core.AddTrack(fakecore.Track{
			Number: n, Title: fmt.Sprintf("Track %02d", i), Artist: "Various", Genre: "House",
			Key: (i - 1) % 24, BPM: fakecore.F64(float64(118 + i%10)), Rating: 20 * (i % 6), Year: 2020 + i%5, Length: 180 + i,
			DateAdded: fakecore.Str(time.Date(2026, 10, 1, 12, 0, i, 0, time.UTC).Format(time.RFC3339)),
		}, []byte(fmt.Sprintf("jpeg-%d", n)), nil, "")
		big = append(big, n)
	}
	r := rand.New(rand.NewPCG(7, 8))
	audio := make([]byte, 333_333)
	for i := range audio {
		audio[i] = byte(r.Uint32())
	}
	hit := core.AddTrack(fakecore.Track{
		Number: 4182, Title: "[BP] Shine On (Extended Mix)", Artist: "Artist A, Artist B", Album: "Shine On EP",
		Genre: "Melodic House & Techno", Label: "Anjunadeep", Key: 1, Year: 2025, Length: 412, BPM: fakecore.F64(122),
		DateAdded: fakecore.Str("2026-10-24T18:01:02Z"),
	}, []byte("jpeg-4182"), audio, "flac")
	core.AddTrack(fakecore.Track{Number: 4183, Title: "Shine Later (Not Acquired)", Artist: "Artist C", Key: -1}, nil, nil, "")
	core.SetList("17", big)
	core.SetList("", append(slices.Clone(big), 4182, 4183))
	core.SetList("2", []int64{4183})
	core.SetPlaylists([]fakecore.Playlist{
		{ID: "1", Title: "Search History", Children: []fakecore.Playlist{{ID: "11", Title: "shine"}}},
		{ID: "2", Title: "Wanted"},
		{ID: "17", Title: "Beatport Top 60"},
	})
	core.SetFilters(map[string]any{
		"genres": []any{"", "Melodic House & Techno"}, "artists": []any{"Artist A, Artist B", "Artist C"},
		"albums": []any{"", "Shine On EP"}, "bpms": []any{nil, 122}, "keys": []any{-1, 1},
	})

	bc, err := bridge.New(url, token, bridge.Options{})
	if err != nil {
		t.Fatal(err)
	}
	lib := backend.New(bc, backend.Options{Logger: logger(), WriteBack: writeBack})
	if _, err := lib.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	var players library.Library = lib
	if writeBack {
		players = backend.WriteBack{Backend: lib}
	}
	srv, err := server.New(server.Config{
		Library: players, Name: "Hub E2E", DiscoveryPort: -1, Logger: logger(),
		ID:     [16]byte{0x6d, 0x2a, 0x9b, 0x1e, 0x0e, 0xaa, 0x4c, 0x0b, 0x9e, 0x5a, 0x50, 0xbe, 0, 0, 0xea, 0xa5},
		Compat: server.Compat{BlankUnknownKey: true, ReplaceDuplicateDeviceStreams: true, FixPlayerFilters: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	grpcLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- srv.ServeListeners(ctx, grpcLn, httpLn) }()
	<-srv.Ready()
	c, err := client.Dial(grpcLn.Addr().String(), client.Options{
		DeviceID: deviceID, DeviceName: "SC LIVE 4", HTTPPort: httpLn.Addr().(*net.TCPAddr).Port,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c.Close()
		cancel()
		select {
		case <-served:
		case <-time.After(10 * time.Second):
			t.Error("server did not stop")
		}
	})
	return &harness{core: core, lib: lib, srv: srv, c: c, httpBase: "http://" + httpLn.Addr().String(), audio: audio, hitToken: hit.Token,
		grpcAddr: grpcLn.Addr().String()}
}

// calls counts the bridge requests per endpoint since the last Reset,
// leaving out the change feed's long poll.
func calls(core *fakecore.Core) map[string]int {
	out := map[string]int{}
	for _, r := range core.Requests() {
		path := r.Path
		if i := strings.Index(path[1:], "/"); i >= 0 {
			path = path[:i+2]
		}
		if path != "/changes" {
			out[path]++
		}
	}
	return out
}

func expectCalls(t *testing.T, core *fakecore.Core, want map[string]int) {
	t.Helper()
	got := calls(core)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("bridge calls %v, want %v", got, want)
	}
	core.Reset()
}

func requireStatus(t *testing.T, err error, code codes.Code, msg string) {
	t.Helper()
	st, _ := status.FromError(err)
	if st.Code() != code || st.Message() != msg {
		t.Fatalf("status %v %q, want %v %q", st.Code(), st.Message(), code, msg)
	}
}

func TestPlayerSession(t *testing.T) {
	h := start(t)
	ctx := t.Context()
	h.core.Reset()

	t.Run("GetLibrary", func(t *testing.T) {
		lists, err := h.c.Playlists(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		var titles []string
		for _, p := range lists {
			titles = append(titles, p.Id+":"+p.Title)
			if p.ListType != enginelibraryv1.ListType_LIST_TYPE_PLAY {
				t.Errorf("%s: list type %v", p.Title, p.ListType)
			}
		}
		if strings.Join(titles, ",") != "1:Search History,2:Wanted,17:Beatport Top 60" || len(lists[0].Playlists) != 1 || lists[0].Playlists[0].Title != "shine" {
			t.Fatalf("tree %v", lists)
		}
		// The player may also name the library by its uuid.
		if _, err := h.c.Playlists(ctx, libUUID); err != nil {
			t.Fatal(err)
		}
		expectCalls(t, h.core, map[string]int{"/playlists": 2})
	})

	t.Run("GetTracks pages", func(t *testing.T) {
		for round := 1; round <= 2; round++ {
			stream, err := h.c.Library.GetTracks(ctx, client.PlaylistRequest(&enginelibraryv1.PlaylistMetadata{Id: "17", ListType: enginelibraryv1.ListType_LIST_TYPE_PLAY}))
			if err != nil {
				t.Fatal(err)
			}
			var pages []int
			var rows []*enginelibraryv1.ListTrack
			for {
				msg, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				pages = append(pages, len(msg.Tracks))
				rows = append(rows, msg.Tracks...)
			}
			if !slices.Equal(pages, []int{25, 25, 10}) {
				t.Fatalf("pages %v, want 25 25 10", pages)
			}
			for i, row := range rows {
				n := 1001 + i
				md := row.GetMetadata()
				if md.GetTitle() != fmt.Sprintf("Track %02d", i+1) || md.GetId() != fmt.Sprintf("%d %s", n, libUUID) {
					t.Fatalf("row %d: %v", i, md)
				}
				if want := library.Key(i % 24).Camelot(); md.GetKey() != want {
					t.Fatalf("row %d key %q, want %q", i, md.GetKey(), want)
				}
				if got := string(row.GetPreviewArtwork()); got != fmt.Sprintf("jpeg-%d", n) {
					t.Fatalf("row %d artwork %q", i, got)
				}
			}
			first := rows[0].GetMetadata()
			if first.GetBpm() != 119 || first.GetRating() != 20 || first.GetLengthSeconds() != 181 || first.GetDateAdded().AsTime().Unix() != time.Date(2026, 10, 1, 12, 0, 1, 0, time.UTC).Unix() {
				t.Fatalf("first row %v", first)
			}
			// One /list per GetTracks; rows 51-60 came without artwork_b64
			// and are fetched once, then cached.
			want := map[string]int{"/list": 1}
			if round == 1 {
				want["/artwork/"] = 10
			}
			expectCalls(t, h.core, want)
		}
	})

	t.Run("collection", func(t *testing.T) {
		rows, err := h.c.Tracks(ctx, client.CollectionRequest())
		if err != nil || len(rows) != 62 {
			t.Fatalf("%d rows, %v", len(rows), err)
		}
		// DATE_ADDED ascending, unknown dates first (Engine DJ's NULLS FIRST).
		if rows[0].GetMetadata().GetTitle() != "Shine Later (Not Acquired)" || rows[61].GetMetadata().GetTitle() != "[BP] Shine On (Extended Mix)" {
			t.Fatalf("order: first %q last %q", rows[0].GetMetadata().GetTitle(), rows[61].GetMetadata().GetTitle())
		}
		if rows[0].GetMetadata().GetKey() != "" || rows[0].GetMetadata().Bpm != nil {
			t.Fatalf("unknown key/bpm: %v", rows[0].GetMetadata())
		}
		for _, r := range h.core.Requests() {
			if r.Path == "/list" && string(r.Body) != `{"id":""}` {
				t.Fatalf("collection asked as %s", r.Body)
			}
		}
		// Rows 51-60 have cached thumbnails from the playlist; 4182 is row
		// 61 (no artwork_b64) and is fetched once.
		expectCalls(t, h.core, map[string]int{"/list": 1, "/artwork/": 1})
	})

	t.Run("SearchTracks", func(t *testing.T) {
		query := "shine"
		rows, err := h.c.Search(ctx, &enginelibraryv1.SearchTracksRequest{
			Query: &query, PageSize: 25,
			QueryFields: []enginelibraryv1.SearchQueryField{enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_TITLE, enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_ARTIST},
			Sort:        []*enginelibraryv1.Sort{{Field: enginelibraryv1.SortField_SORT_FIELD_DATE_ADDED, Direction: enginelibraryv1.SortDirection_SORT_DIRECTION_ASC}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var titles []string
		for _, r := range rows {
			titles = append(titles, r.GetMetadata().GetTitle())
		}
		// The core's order is the display order.
		if strings.Join(titles, "|") != "[BP] Shine On (Extended Mix)|Shine Later (Not Acquired)" {
			t.Fatalf("results %q", titles)
		}
		if string(rows[0].GetPreviewArtwork()) != "jpeg-4182" {
			t.Fatalf("artwork %q", rows[0].GetPreviewArtwork())
		}
		var body string
		for _, r := range h.core.Requests() {
			if r.Path == "/search" {
				body = string(r.Body)
			}
		}
		if body != `{"text":"shine","fields":["title","artist"],"filters":[],"sorts":[{"column":"date_added","desc":false}]}` {
			t.Fatalf("search body %s", body)
		}
		expectCalls(t, h.core, map[string]int{"/search": 1})
	})

	t.Run("GetSearchFilters", func(t *testing.T) {
		query := "shine"
		resp, err := h.c.Library.GetSearchFilters(ctx, &enginelibraryv1.GetSearchFiltersRequest{
			Query: &query, QueryFields: []enginelibraryv1.SearchQueryField{enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_TITLE, enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_ARTIST},
		})
		if err != nil {
			t.Fatal(err)
		}
		values := func(in []*enginelibraryv1.SearchFilterValue) string {
			var out []string
			for _, v := range in {
				out = append(out, v.GetValue())
			}
			return strings.Join(out, "|")
		}
		f := resp.GetSearchFilters()
		if values(f.GetGenres()) != "|Melodic House & Techno" || values(f.GetArtists()) != "Artist A, Artist B|Artist C" ||
			values(f.GetAlbums()) != "|Shine On EP" || values(f.GetBpms()) != "122" || values(f.GetKeys()) != "|8A" {
			t.Fatalf("filters %v", f)
		}
		expectCalls(t, h.core, map[string]int{"/filters": 1})
	})

	t.Run("player key filters", func(t *testing.T) {
		// Players send back the Camelot names GetSearchFilters listed.
		keyFilter := []*enginelibraryv1.SearchFilter{{Field: enginelibraryv1.SearchFilterField_SEARCH_FILTER_FIELD_KEY, Value: []string{"8A"}}}
		query := "shine"
		if _, err := h.c.Search(ctx, &enginelibraryv1.SearchTracksRequest{
			Query: &query, PageSize: 25, Filters: keyFilter,
			QueryFields: []enginelibraryv1.SearchQueryField{enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_TITLE},
		}); err != nil {
			t.Fatal(err)
		}
		var body string
		for _, r := range h.core.Requests() {
			if r.Path == "/search" {
				body = string(r.Body)
			}
		}
		if !strings.Contains(body, `"filters":[{"column":"key","values":["1"]}]`) {
			t.Fatalf("search body %s", body)
		}
		// GetTracks filters are applied by the server over the core's list:
		// rows 2, 26 and 50 of the playlist have key 1 (8A).
		req := client.PlaylistRequest(&enginelibraryv1.PlaylistMetadata{Id: "17", ListType: enginelibraryv1.ListType_LIST_TYPE_PLAY})
		req.Filters = keyFilter
		rows, err := h.c.Tracks(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		var titles []string
		for _, r := range rows {
			titles = append(titles, r.GetMetadata().GetTitle())
		}
		if strings.Join(titles, "|") != "Track 02|Track 26|Track 50" {
			t.Fatalf("8A rows %q", titles)
		}
		expectCalls(t, h.core, map[string]int{"/search": 1, "/list": 1})
	})

	t.Run("GetTrack hit and download", func(t *testing.T) {
		id := fmt.Sprintf("4182 %s", libUUID)
		resp, err := h.c.Track(ctx, "", id)
		if err != nil {
			t.Fatal(err)
		}
		url := resp.GetBlob().GetUrl()
		wantURL := "<C:/hub/" + h.hitToken + ".flac>"
		if url.GetUrl() != wantURL || url.GetFileSize() != uint32(len(h.audio)) {
			t.Fatalf("blob %v, want %s (%d bytes)", url, wantURL, len(h.audio))
		}
		md := resp.GetMetadata()
		if md.GetId() != id || md.GetTitle() != "[BP] Shine On (Extended Mix)" || md.GetKey() != "8A" || md.GetBpm() != 122 || md.GetLabel() != "Anjunadeep" {
			t.Fatalf("metadata %v", md)
		}
		// The deck load reaches the core.
		var loading string
		for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline) && loading == ""; time.Sleep(20 * time.Millisecond) {
			for _, r := range h.core.Requests() {
				if r.Path == "/loading" {
					loading = string(r.Body)
				}
			}
		}
		if !strings.HasPrefix(loading, `{"number":4182,"peer":"127.0.0.1:`) {
			t.Fatalf("loading %q", loading)
		}
		var trackBody string
		for _, r := range h.core.Requests() {
			if r.Path == "/track" {
				trackBody = string(r.Body)
			}
		}
		if trackBody != `{"number":4182,"purpose":"get_track"}` {
			t.Fatalf("track body %s", trackBody)
		}
		// GetTrack's own file check made no /media request.
		expectCalls(t, h.core, map[string]int{"/track": 1, "/loading": 1})

		var buf bytes.Buffer
		n, err := h.c.Download(ctx, url.GetUrl(), &buf)
		if err != nil || n != int64(len(h.audio)) || !bytes.Equal(buf.Bytes(), h.audio) {
			t.Fatalf("download: %d bytes, %v, equal %v", n, err, bytes.Equal(buf.Bytes(), h.audio))
		}
		expectCalls(t, h.core, map[string]int{"/media/": 1})

		// A ranged download goes through the server's Seek.
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, h.httpBase+client.DownloadPath(url.GetUrl()), nil)
		req.Header.Set("Range", "bytes=100000-100999")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		part, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != http.StatusPartialContent || !bytes.Equal(part, h.audio[100_000:101_000]) ||
			res.Header.Get("Content-Range") != "bytes 100000-100999/"+strconv.Itoa(len(h.audio)) {
			t.Fatalf("range: %s %q, %d bytes", res.Status, res.Header.Get("Content-Range"), len(part))
		}
		h.core.Reset()
	})

	t.Run("GetTrack miss", func(t *testing.T) {
		_, err := h.c.Track(ctx, "", fmt.Sprintf("4183 %s", libUUID))
		requireStatus(t, err, codes.Aborted, "Could not locate track")
		_, err = h.c.Track(ctx, "", fmt.Sprintf("999999 %s", libUUID))
		requireStatus(t, err, codes.Aborted, "Could not locate track")
		_, err = h.c.Track(ctx, "", "not a track id")
		requireStatus(t, err, codes.Aborted, "Track id error")
		expectCalls(t, h.core, map[string]int{"/track": 2})
	})

	t.Run("downloads outside the hub", func(t *testing.T) {
		get := func(path string) int {
			res, err := http.Get(h.httpBase + client.DownloadPath(path))
			if err != nil {
				t.Fatal(err)
			}
			res.Body.Close()
			return res.StatusCode
		}
		if code := get("<C:/hub/unknown-token-1.mp3>"); code != http.StatusNotFound {
			t.Errorf("unknown token: %d", code)
		}
		for _, p := range []string{"<C:/Windows/win.ini>", "<C:/hub/../x.mp3>", "<C:/hub/" + h.hitToken + ".exe>"} {
			if code := get(p); code != http.StatusForbidden {
				t.Errorf("%s: %d, want 403", p, code)
			}
		}
		expectCalls(t, h.core, map[string]int{"/media/": 1})
	})

	t.Run("EventStream", func(t *testing.T) {
		evCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		events, errs, err := h.c.Events(evCtx, "")
		if err != nil {
			t.Fatal(err)
		}
		next := func() *enginelibraryv1.Event {
			t.Helper()
			select {
			case e, ok := <-events:
				if !ok {
					t.Fatalf("stream ended: %v", <-errs)
				}
				return e
			case <-time.After(5 * time.Second):
				t.Fatal("no event")
			}
			return nil
		}
		// Every stream opens with the resync pair.
		if next().GetPlaylistHierarchyChanged() == nil || next().GetPlaylistsContentChanged() == nil {
			t.Fatal("stream-start pair missing")
		}
		h.core.Push(fakecore.Change{Kind: "content", PlaylistIDs: []string{"17"}})
		if e := next().GetPlaylistsContentChanged(); e == nil || !slices.Equal(e.GetPlaylistId(), []string{"17"}) {
			t.Fatalf("content event %v", e)
		}
		h.core.Push(fakecore.Change{Kind: "tracks", Numbers: []int64{4182}})
		e := next().GetTrackMetadataChanged()
		if e == nil || len(e.GetTrackMetadata()) != 1 || e.GetTrackMetadata()[0].GetTitle() != "[BP] Shine On (Extended Mix)" ||
			e.GetTrackMetadata()[0].GetId() != fmt.Sprintf("4182 %s", libUUID) {
			t.Fatalf("track event %v", e)
		}
		h.core.Push(fakecore.Change{Kind: "hierarchy"})
		if next().GetPlaylistHierarchyChanged() == nil {
			t.Fatal("hierarchy event missing")
		}
		// ~0.7 s later: refresh whatever list is on screen (an empty set).
		if e := next().GetPlaylistsContentChanged(); e == nil || len(e.GetPlaylistId()) != 0 {
			t.Fatalf("follow-up content event %v", e)
		}
		// A restarted core: one hierarchy change (at most one per second).
		h.core.Restart(0)
		if next().GetPlaylistHierarchyChanged() == nil {
			t.Fatal("restart did not resync the player")
		}
		var lookups []string
		for _, r := range h.core.Requests() {
			if r.Path == "/track" {
				lookups = append(lookups, string(r.Body))
			}
		}
		if len(lookups) != 1 || lookups[0] != `{"number":4182,"purpose":"lookup"}` {
			t.Fatalf("pushing the changed track looked it up as %q", lookups)
		}
	})
}

// TestSlowCoreAnswersBeforePlayerDeadline checks the budget: with a core
// that never answers GetTrack in time, the player gets the edge's error
// before its own 5 s deadline instead of DEADLINE_EXCEEDED.
func TestSlowCoreAnswersBeforePlayerDeadline(t *testing.T) {
	h := start(t)
	h.core.Delay("/track", 20*time.Second)
	began := time.Now()
	_, err := h.c.Track(t.Context(), "", fmt.Sprintf("4182 %s", libUUID)) // client deadline: 5 s
	took := time.Since(began)
	if code := status.Code(err); code != codes.Aborted {
		t.Fatalf("%v after %v, want ABORTED before the deadline", err, took)
	}
	if took > 4750*time.Millisecond {
		t.Fatalf("answered after %v", took)
	}
	budget := ""
	for _, r := range h.core.Requests() {
		if r.Path == "/track" {
			budget = r.Budget
		}
	}
	if ms, _ := strconv.Atoi(budget); ms < 3900 || ms > 4000 {
		t.Fatalf("X-Hub-Budget-Ms %q, want the 4 s GetTrack cap", budget)
	}
}
