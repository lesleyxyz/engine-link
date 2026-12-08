// Command hub-probe is a player emulator for end-to-end tests of the hub. It
// talks to hub-edge (or any EAAS library host) through enginedj-eaas's
// client package the way an Engine OS player does, checks what comes back
// and prints a report.
//
//	hub-probe -grpc 127.0.0.1:PORT -http 127.0.0.1:PORT [-json]
//	          [-search Q] [-playlist ID|/Title/Path] [-expect-top a,b]
//	          [-play-number N] [-miss-number N | -miss-prefix P]
//	          [-events 10s [-wait-event content]] [-checks a,b,...]
//	          [-search-repeat N [-search-queries q1,q2,...]] [-scroll-repeat N]
//	          [-write-number N] [-perf-number N]
//
// The checks, in this order (-checks picks some; trust and the playlist
// tree are always fetched):
//
//	trust        CreateTrust is granted
//	library      GetLibrary lists several top-level entries, among them
//	             every -expect-top title, all of them play lists
//	collection   GetTracks of the collection, page_size 25: every page but
//	             the last holds 25 rows, ids are "<number> <library uuid>"
//	playlist     the same for -playlist (default: the first leaf holding
//	             more than one page, else the fullest leaf read)
//	search       SearchTracks -search returns rows, paged like GetTracks
//	filters      GetSearchFilters -search answers
//	play         GetTrack of -play-number (default: the first collection
//	             row) returns a blob; downloading it yields file_size bytes
//	             (sha256 reported) and a ranged request the matching slice
//	miss         GetTrack of -miss-number (or the first row whose title
//	             starts with -miss-prefix) fails with "Could not locate track"
//	events       (-events) an EventStream held open from the start delivers
//	             the -wait-event kind within the timeout; GetLibrary is read
//	             again afterwards (library_after)
//	search-load  (-search-repeat) back-to-back SearchTracks, each in time
//	scroll-load  (-scroll-repeat) the playlist read again and again, fast
//	write        (-write-number) GetTrack and download, then the PutEvents an
//	             SC LIVE 4 sends after analysing (a provisional pair: 120
//	             BPM, empty waveforms; then the real pair with a hot cue and
//	             a loop); a second GetTrack serves the real pair's data
//	perf         (-perf-number) GetTrack serves stored performance data (a
//	             beat grid, waveforms, cues); reported for comparison
//
// Every unary call and stream runs under -timeout (5 s: what Engine OS
// allows), downloads under -download-timeout. Exit status: 0 when every
// check passed, 1 when one failed, 2 on usage errors.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"engine-link/edge/internal/playerwrite"

	"enginedj-eaas/client"
	enginelibraryv1 "enginedj-eaas/gen/enginelibrary/v1"

	"google.golang.org/grpc/status"
)

const (
	pageSize       = client.DefaultPageSize
	couldNotLocate = "Could not locate track"
	autoPickReads  = 20 // leaves read at most to pick a playlist
)

var defaultChecks = []string{"trust", "library", "collection", "playlist", "search", "filters", "play", "miss"}

type options struct {
	grpcAddr, httpAddr     string
	deviceID, deviceName   string
	search                 string
	playlist               string
	expectTop              []string
	minCollection          int
	minSearch              int
	playNumber, missNumber int64
	missPrefix             string
	events                 time.Duration
	waitEvent              string
	checks                 map[string]bool
	searchRepeat           int
	searchQueries          []string
	scrollRepeat           int
	writeNumber            int64
	perfNumber             int64
	timeout                time.Duration
	downloadTimeout        time.Duration
	jsonOut                bool
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	opts, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintln(stderr, "hub-probe:", err)
		return 2
	}
	p, err := newProbe(opts)
	if err != nil {
		fmt.Fprintln(stderr, "hub-probe:", err)
		return 2
	}
	defer p.close()
	rep := p.run(context.Background())
	if opts.jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		enc.SetEscapeHTML(false)
		if err := enc.Encode(rep); err != nil {
			fmt.Fprintln(stderr, "hub-probe:", err)
			return 1
		}
	} else {
		writeText(stdout, rep)
	}
	if !rep.OK {
		return 1
	}
	return 0
}

func parseFlags(args []string, stderr io.Writer) (options, error) {
	fs := flag.NewFlagSet("hub-probe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o options
	var expectTop, checks, queries string
	fs.StringVar(&o.grpcAddr, "grpc", "", "library host gRPC address, host:port (required)")
	fs.StringVar(&o.httpAddr, "http", "", "library host HTTP address, host:port (required)")
	fs.StringVar(&o.deviceID, "device-id", "", "this player's UUID (random if empty)")
	fs.StringVar(&o.deviceName, "device-name", "hub-probe", "name sent with the trust request")
	fs.StringVar(&o.search, "search", "tone", "SearchTracks / GetSearchFilters query")
	fs.StringVar(&o.playlist, "playlist", "", "playlist to page: an id, or /Title/Path through the tree (default: auto)")
	fs.StringVar(&expectTop, "expect-top", "Search History,Wanted", "comma-separated top-level titles GetLibrary must list")
	fs.IntVar(&o.minCollection, "min-collection", 1, "rows the collection must hold at least")
	fs.IntVar(&o.minSearch, "min-search", 1, "rows the search must return at least")
	fs.Int64Var(&o.playNumber, "play-number", 0, "wire number of a playable track (default: the first collection row)")
	fs.Int64Var(&o.missNumber, "miss-number", 0, "wire number of a track without audio")
	fs.StringVar(&o.missPrefix, "miss-prefix", "", "else: the first search, playlist or collection row whose title starts with this")
	fs.DurationVar(&o.events, "events", 0, "hold an EventStream open and wait this long for events (0: off)")
	fs.StringVar(&o.waitEvent, "wait-event", "", "event kind to wait for: content (with playlist ids), hierarchy, tracks or any")
	fs.StringVar(&checks, "checks", strings.Join(defaultChecks, ","), "comma-separated checks to run")
	fs.IntVar(&o.searchRepeat, "search-repeat", 0, "back-to-back SearchTracks calls (search-load)")
	fs.StringVar(&queries, "search-queries", "", "comma-separated queries for search-load (default: -search)")
	fs.IntVar(&o.scrollRepeat, "scroll-repeat", 0, "times to read the playlist back to back (scroll-load)")
	fs.Int64Var(&o.writeNumber, "write-number", 0, "wire number of a playable track to write analysis and cues back for (write)")
	fs.Int64Var(&o.perfNumber, "perf-number", 0, "wire number of a track whose stored performance data GetTrack must serve (perf)")
	fs.DurationVar(&o.timeout, "timeout", client.DefaultCallTimeout, "deadline of every call and stream")
	fs.DurationVar(&o.downloadTimeout, "download-timeout", 30*time.Second, "deadline of a download")
	fs.BoolVar(&o.jsonOut, "json", false, "print the report as JSON")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments: %q", fs.Args())
	}
	if o.grpcAddr == "" || o.httpAddr == "" {
		return o, errors.New("-grpc and -http are required")
	}
	for _, addr := range []string{o.grpcAddr, o.httpAddr} {
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return o, fmt.Errorf("%q is not host:port", addr)
		}
	}
	if o.timeout <= 0 || o.downloadTimeout <= 0 {
		return o, errors.New("timeouts must be positive")
	}
	switch o.waitEvent {
	case "", "content", "hierarchy", "tracks", "any":
	default:
		return o, fmt.Errorf("-wait-event %q: want content, hierarchy, tracks or any", o.waitEvent)
	}
	if o.waitEvent != "" && o.events <= 0 {
		return o, errors.New("-wait-event needs -events")
	}
	o.expectTop = splitList(expectTop)
	o.searchQueries = splitList(queries)
	o.checks = map[string]bool{}
	for _, name := range splitList(checks) {
		if !slices.Contains(defaultChecks, name) && !slices.Contains([]string{"events", "search-load", "scroll-load", "write", "perf"}, name) {
			return o, fmt.Errorf("unknown check %q", name)
		}
		o.checks[name] = true
	}
	if o.events > 0 {
		o.checks["events"] = true
	}
	if o.searchRepeat > 0 {
		o.checks["search-load"] = true
	}
	if o.scrollRepeat > 0 {
		o.checks["scroll-load"] = true
	}
	if o.writeNumber > 0 {
		o.checks["write"] = true
	}
	if o.perfNumber > 0 {
		o.checks["perf"] = true
	}
	if (o.checks["write"] && o.writeNumber <= 0) || (o.checks["perf"] && o.perfNumber <= 0) {
		return o, errors.New("the write and perf checks need -write-number / -perf-number")
	}
	if o.deviceID == "" {
		o.deviceID = randomUUID()
	}
	return o, nil
}

func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// The report
// ---------------------------------------------------------------------------

type checkResult struct {
	Name    string  `json:"name"`
	OK      bool    `json:"ok"`
	Skipped bool    `json:"skipped,omitempty"`
	Ms      float64 `json:"ms"`
	Detail  string  `json:"detail,omitempty"`
}

type trackRow struct {
	ID     string `json:"id"`
	Number int64  `json:"number"`
	Title  string `json:"title"`
	Artist string `json:"artist,omitempty"`
}

type playlistNode struct {
	ID         string         `json:"id"`
	Title      string         `json:"title"`
	TrackCount uint32         `json:"track_count"`
	Smart      bool           `json:"smart,omitempty"`
	Children   []playlistNode `json:"children,omitempty"`
}

type listReport struct {
	ID          string     `json:"id,omitempty"`
	Title       string     `json:"title,omitempty"`
	Query       string     `json:"query,omitempty"`
	Rows        int        `json:"rows"`
	Pages       []int      `json:"pages"`
	Ms          float64    `json:"ms"`
	FirstPageMs float64    `json:"first_page_ms"`
	MaxGapMs    float64    `json:"max_gap_ms"`
	Error       string     `json:"error,omitempty"`
	Tracks      []trackRow `json:"tracks,omitempty"`
}

type filtersReport struct {
	Genres  []string `json:"genres"`
	Artists []string `json:"artists"`
	Albums  []string `json:"albums"`
	BPMs    []string `json:"bpms"`
	Keys    []string `json:"keys"`
}

type rangeReport struct {
	Start        int64  `json:"start"`
	End          int64  `json:"end"`
	Status       int    `json:"status"`
	ContentRange string `json:"content_range"`
	Bytes        int    `json:"bytes"`
	Match        bool   `json:"match"`
}

type playReport struct {
	TrackID    string       `json:"track_id"`
	Title      string       `json:"title,omitempty"`
	URL        string       `json:"url,omitempty"`
	FileSize   uint32       `json:"file_size"`
	Downloaded int64        `json:"downloaded"`
	SHA256     string       `json:"sha256,omitempty"`
	GetTrackMs float64      `json:"get_track_ms"`
	DownloadMs float64      `json:"download_ms"`
	Range      *rangeReport `json:"range,omitempty"`
}

type missReport struct {
	TrackID string  `json:"track_id"`
	Title   string  `json:"title,omitempty"`
	Code    string  `json:"code"`
	Message string  `json:"message"`
	Ms      float64 `json:"ms"`
}

type eventRow struct {
	Ms          float64  `json:"ms"` // since the stream was opened
	Kind        string   `json:"kind"`
	PlaylistIDs []string `json:"playlist_ids,omitempty"`
	TrackIDs    []string `json:"track_ids,omitempty"`
}

type report struct {
	OK          bool           `json:"ok"`
	GRPC        string         `json:"grpc"`
	HTTP        string         `json:"http"`
	DeviceID    string         `json:"device_id"`
	LibraryUUID string         `json:"library_uuid,omitempty"`
	Checks      []checkResult  `json:"checks"`
	Library     []playlistNode `json:"library,omitempty"`
	Collection  *listReport    `json:"collection,omitempty"`
	Playlist    *listReport    `json:"playlist,omitempty"`
	Search      *listReport    `json:"search,omitempty"`
	Filters     *filtersReport `json:"filters,omitempty"`
	Play        *playReport    `json:"play,omitempty"`
	Miss        *missReport    `json:"miss,omitempty"`
	Events      []eventRow     `json:"events,omitempty"`
	StreamEnd   string         `json:"stream_end,omitempty"`
	// LibraryAfter is GetLibrary once the events were collected.
	LibraryAfter []playlistNode `json:"library_after,omitempty"`
	SearchLoad   []listReport   `json:"search_load,omitempty"`
	ScrollLoad   []listReport   `json:"scroll_load,omitempty"`
	Write        *writeReport   `json:"write,omitempty"`
	Perf         *perfReport    `json:"perf,omitempty"`
}

func writeText(w io.Writer, rep *report) {
	for _, c := range rep.Checks {
		state := "ok"
		switch {
		case c.Skipped:
			state = "skip"
		case !c.OK:
			state = "FAIL"
		}
		fmt.Fprintf(w, "%-4s %-12s %9.1f ms  %s\n", state, c.Name, c.Ms, c.Detail)
	}
	if rep.OK {
		fmt.Fprintln(w, "all checks passed")
	} else {
		fmt.Fprintln(w, "some checks failed")
	}
}

// ---------------------------------------------------------------------------
// The probe
// ---------------------------------------------------------------------------

type probe struct {
	o    options
	c    *client.Client
	http *http.Client
	rep  report

	collectionRows []trackRow
	playlistRows   []trackRow
	searchRows     []trackRow
	playlistMeta   *enginelibraryv1.PlaylistMetadata

	evMu      sync.Mutex
	events    []eventRow
	streamEnd string
	evNotify  chan struct{}
	evCancel  context.CancelFunc
	evDone    chan struct{}
	evStarted time.Time
}

func newProbe(o options) (*probe, error) {
	_, port, _ := net.SplitHostPort(o.httpAddr)
	httpPort, err := strconv.Atoi(port)
	if err != nil {
		return nil, fmt.Errorf("-http %q: bad port", o.httpAddr)
	}
	c, err := client.Dial(o.grpcAddr, client.Options{
		DeviceID: o.deviceID, DeviceName: o.deviceName, HTTPPort: httpPort, CallTimeout: o.timeout,
	})
	if err != nil {
		return nil, err
	}
	return &probe{
		o: o,
		c: c,
		// Like the client's own: no proxy, no gzip (players send neither).
		http: &http.Client{Transport: &http.Transport{DisableCompression: true, Proxy: nil}},
		rep:  report{GRPC: o.grpcAddr, HTTP: o.httpAddr, DeviceID: o.deviceID},
	}, nil
}

func (p *probe) close() {
	if p.evCancel != nil {
		p.evCancel()
		<-p.evDone
	}
	p.c.Close()
}

func (p *probe) want(name string) bool { return p.o.checks[name] }

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// record runs fn as the named check and appends its result.
func (p *probe) record(name string, fn func() (detail string, err error)) bool {
	start := time.Now()
	detail, err := fn()
	res := checkResult{Name: name, OK: err == nil, Ms: ms(time.Since(start)), Detail: detail}
	if errors.Is(err, errSkipped) {
		res.OK, res.Skipped = true, true
	} else if err != nil {
		res.Detail = err.Error()
		if detail != "" {
			res.Detail = detail + ": " + err.Error()
		}
	}
	p.rep.Checks = append(p.rep.Checks, res)
	return res.OK
}

var errSkipped = errors.New("skipped")

func (p *probe) run(ctx context.Context) *report {
	if p.want("events") {
		p.startEvents(ctx)
	}
	p.record("trust", func() (string, error) { return p.trust(ctx) })
	p.record("library", func() (string, error) { return p.library(ctx) })
	if p.want("collection") || (p.want("play") && p.o.playNumber == 0) {
		p.record("collection", func() (string, error) { return p.collection(ctx) })
	}
	if p.want("playlist") || p.want("scroll-load") {
		p.record("playlist", func() (string, error) { return p.playlistCheck(ctx) })
	}
	if p.want("search") || (p.want("filters") && p.o.search != "") {
		p.record("search", func() (string, error) { return p.searchCheck(ctx) })
	}
	if p.want("filters") {
		p.record("filters", func() (string, error) { return p.filters(ctx) })
	}
	if p.want("play") {
		p.record("play", func() (string, error) { return p.play(ctx) })
	}
	if p.want("miss") {
		p.record("miss", func() (string, error) { return p.miss(ctx) })
	}
	if p.want("search-load") {
		p.record("search-load", func() (string, error) { return p.searchLoad(ctx) })
	}
	if p.want("scroll-load") {
		p.record("scroll-load", func() (string, error) { return p.scrollLoad(ctx) })
	}
	if p.want("write") {
		p.record("write", func() (string, error) { return p.writeCheck(ctx) })
	}
	if p.want("perf") {
		p.record("perf", func() (string, error) { return p.perfCheck(ctx) })
	}
	if p.want("events") {
		p.record("events", func() (string, error) { return p.finishEvents(ctx) })
	}
	p.rep.OK = true
	for _, c := range p.rep.Checks {
		if !c.OK {
			p.rep.OK = false
		}
	}
	return &p.rep
}

func (p *probe) trust(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, p.o.timeout)
	defer cancel()
	out, err := p.c.RequestTrust(ctx)
	if err != nil {
		return "", err
	}
	if !out.Granted {
		return "", fmt.Errorf("not granted: %+v", out)
	}
	return "granted", nil
}

func (p *probe) library(ctx context.Context) (string, error) {
	lists, err := p.c.Playlists(ctx, "")
	if err != nil {
		return "", err
	}
	p.rep.Library = convertTree(lists)
	var titles []string
	for _, l := range lists {
		titles = append(titles, l.GetTitle())
	}
	detail := fmt.Sprintf("%d top-level entries: %s", len(lists), strings.Join(titles, ", "))
	if len(lists) < 3 {
		return detail, errors.New("fewer than 3 top-level entries")
	}
	for _, want := range p.o.expectTop {
		if !slices.Contains(titles, want) {
			return detail, fmt.Errorf("no top-level %q", want)
		}
	}
	var bad []string
	walk(lists, func(m *enginelibraryv1.PlaylistMetadata, _ []string) {
		if m.GetListType() != enginelibraryv1.ListType_LIST_TYPE_PLAY {
			bad = append(bad, m.GetTitle())
		}
	})
	if len(bad) > 0 {
		return detail, fmt.Errorf("not play lists: %q", bad)
	}
	return detail, nil
}

func convertTree(lists []*enginelibraryv1.PlaylistMetadata) []playlistNode {
	out := make([]playlistNode, 0, len(lists))
	for _, l := range lists {
		out = append(out, playlistNode{
			ID: l.GetId(), Title: l.GetTitle(), TrackCount: l.GetTrackCount(),
			Smart:    l.GetListType() == enginelibraryv1.ListType_LIST_TYPE_SMART,
			Children: convertTree(l.GetPlaylists()),
		})
	}
	return out
}

// walk visits every playlist in pre-order with the titles of its parents.
func walk(lists []*enginelibraryv1.PlaylistMetadata, fn func(*enginelibraryv1.PlaylistMetadata, []string)) {
	var visit func([]*enginelibraryv1.PlaylistMetadata, []string)
	visit = func(ls []*enginelibraryv1.PlaylistMetadata, path []string) {
		for _, l := range ls {
			fn(l, path)
			visit(l.GetPlaylists(), append(slices.Clone(path), l.GetTitle()))
		}
	}
	visit(lists, nil)
}

// ---------------------------------------------------------------------------
// Lists: GetTracks and SearchTracks
// ---------------------------------------------------------------------------

// readPages reads a paged stream to its end, timing the first page and the
// largest gap between two pages.
func readPages(recv func() ([]*enginelibraryv1.ListTrack, error), start time.Time) (*listReport, []*enginelibraryv1.ListTrack, error) {
	rep := &listReport{Pages: []int{}}
	var rows []*enginelibraryv1.ListTrack
	last := start
	for {
		page, err := recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			rep.Ms = ms(time.Since(start))
			rep.Rows = len(rows)
			return rep, rows, err
		}
		now := time.Now()
		if len(rep.Pages) == 0 {
			rep.FirstPageMs = ms(now.Sub(start))
		} else if gap := ms(now.Sub(last)); gap > rep.MaxGapMs {
			rep.MaxGapMs = gap
		}
		last = now
		rep.Pages = append(rep.Pages, len(page))
		rows = append(rows, page...)
	}
	rep.Ms = ms(time.Since(start))
	rep.Rows = len(rows)
	return rep, rows, nil
}

func (p *probe) getTracks(ctx context.Context, req *enginelibraryv1.GetTracksRequest) (*listReport, []*enginelibraryv1.ListTrack, error) {
	ctx, cancel := context.WithTimeout(ctx, p.o.timeout)
	defer cancel()
	start := time.Now()
	stream, err := p.c.Library.GetTracks(ctx, req)
	if err != nil {
		return &listReport{Pages: []int{}, Ms: ms(time.Since(start))}, nil, err
	}
	return readPages(func() ([]*enginelibraryv1.ListTrack, error) {
		msg, err := stream.Recv()
		return msg.GetTracks(), err
	}, start)
}

func (p *probe) searchTracks(ctx context.Context, query string) (*listReport, []*enginelibraryv1.ListTrack, error) {
	ctx, cancel := context.WithTimeout(ctx, p.o.timeout)
	defer cancel()
	start := time.Now()
	// What the SC LIVE 4 sends: title and artist, date added ascending.
	stream, err := p.c.Library.SearchTracks(ctx, &enginelibraryv1.SearchTracksRequest{
		Query: &query, PageSize: pageSize,
		QueryFields: []enginelibraryv1.SearchQueryField{
			enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_TITLE,
			enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_ARTIST,
		},
		Sort: []*enginelibraryv1.Sort{{Field: enginelibraryv1.SortField_SORT_FIELD_DATE_ADDED, Direction: enginelibraryv1.SortDirection_SORT_DIRECTION_ASC}},
	})
	if err != nil {
		return &listReport{Pages: []int{}, Ms: ms(time.Since(start))}, nil, err
	}
	rep, rows, err := readPages(func() ([]*enginelibraryv1.ListTrack, error) {
		msg, err := stream.Recv()
		return msg.GetTracks(), err
	}, start)
	rep.Query = query
	return rep, rows, err
}

// checkPages reports whether pages are what a paged list of rows looks
// like: full pages, then one partial (or full) last page; none for no rows.
func checkPages(pages []int, rows int) error {
	want := (rows + pageSize - 1) / pageSize
	if rows == 0 && (len(pages) == 0 || slices.Equal(pages, []int{0})) {
		return nil
	}
	if len(pages) != want {
		return fmt.Errorf("%d rows in %d pages %v, want %d pages of %d", rows, len(pages), pages, want, pageSize)
	}
	for i, n := range pages {
		if i < len(pages)-1 && n != pageSize || n <= 0 || n > pageSize {
			return fmt.Errorf("pages %v: page %d holds %d rows", pages, i+1, n)
		}
	}
	return nil
}

// rowsOf converts list rows and checks their ids: "<number> <uuid>", one
// uuid for the whole library, no row twice.
func (p *probe) rowsOf(list []*enginelibraryv1.ListTrack) ([]trackRow, error) {
	out := make([]trackRow, 0, len(list))
	seen := map[string]bool{}
	for i, lt := range list {
		md := lt.GetMetadata()
		number, uuid, err := parseTrackID(md.GetId())
		if err != nil {
			return out, fmt.Errorf("row %d: %w", i+1, err)
		}
		if p.rep.LibraryUUID == "" {
			p.rep.LibraryUUID = uuid
		} else if uuid != p.rep.LibraryUUID {
			return out, fmt.Errorf("row %d: library uuid %q, earlier rows %q", i+1, uuid, p.rep.LibraryUUID)
		}
		if seen[md.GetId()] {
			return out, fmt.Errorf("row %d: track %q listed twice", i+1, md.GetId())
		}
		seen[md.GetId()] = true
		out = append(out, trackRow{ID: md.GetId(), Number: number, Title: md.GetTitle(), Artist: md.GetArtist()})
	}
	return out, nil
}

func parseTrackID(id string) (int64, string, error) {
	num, uuid, ok := strings.Cut(id, " ")
	n, err := strconv.ParseInt(num, 10, 64)
	if !ok || err != nil || n <= 0 || len(uuid) != 36 {
		return 0, "", fmt.Errorf("track id %q is not \"<number> <uuid>\"", id)
	}
	return n, uuid, nil
}

func (p *probe) collection(ctx context.Context) (string, error) {
	req := client.CollectionRequest()
	rep, list, err := p.getTracks(ctx, req)
	p.rep.Collection = rep
	if err != nil {
		return "", err
	}
	rows, err := p.rowsOf(list)
	rep.Tracks, p.collectionRows = rows, rows
	detail := fmt.Sprintf("%d rows in pages %v", rep.Rows, rep.Pages)
	if err != nil {
		return detail, err
	}
	if err := checkPages(rep.Pages, rep.Rows); err != nil {
		return detail, err
	}
	if rep.Rows < p.o.minCollection {
		return detail, fmt.Errorf("fewer than %d rows", p.o.minCollection)
	}
	return detail, nil
}

// pickPlaylist finds -playlist: an id or a /Title/Path. Without one it
// browses like a player: the first leaf holding more than one page (read in
// tree order, at most autoPickReads of them; Engine DJ's track_count is
// always 0, so the rows decide), else the fullest leaf read.
func (p *probe) pickPlaylist(ctx context.Context) (*enginelibraryv1.PlaylistMetadata, error) {
	lists, err := p.c.Playlists(ctx, "")
	if err != nil {
		return nil, err
	}
	want := p.o.playlist
	var found *enginelibraryv1.PlaylistMetadata
	var leaves []*enginelibraryv1.PlaylistMetadata
	walk(lists, func(m *enginelibraryv1.PlaylistMetadata, path []string) {
		switch {
		case found != nil:
		case strings.HasPrefix(want, "/"):
			if "/"+strings.Join(append(slices.Clone(path), m.GetTitle()), "/") == want {
				found = m
			}
		case want != "":
			if m.GetId() == want {
				found = m
			}
		case len(m.GetPlaylists()) == 0:
			leaves = append(leaves, m)
		}
	})
	if found != nil {
		return found, nil
	}
	if want != "" && !strings.HasPrefix(want, "/") {
		// An id the tree does not list (any more): players still ask for it.
		return &enginelibraryv1.PlaylistMetadata{Id: want, ListType: enginelibraryv1.ListType_LIST_TYPE_PLAY}, nil
	}
	if want != "" {
		return nil, fmt.Errorf("no playlist %q in the tree", want)
	}
	var fullest *enginelibraryv1.PlaylistMetadata
	most := -1
	for i, leaf := range leaves {
		if i == autoPickReads {
			break
		}
		rep, _, err := p.getTracks(ctx, client.PlaylistRequest(leaf))
		if err != nil {
			continue
		}
		if rep.Rows > pageSize {
			return leaf, nil
		}
		if rep.Rows > most {
			fullest, most = leaf, rep.Rows
		}
	}
	if fullest == nil {
		return nil, errors.New("no playlist to page in the tree")
	}
	return fullest, nil
}

func (p *probe) playlistCheck(ctx context.Context) (string, error) {
	meta, err := p.pickPlaylist(ctx)
	if err != nil {
		return "", err
	}
	p.playlistMeta = meta
	rep, list, err := p.getTracks(ctx, client.PlaylistRequest(meta))
	rep.ID, rep.Title = meta.GetId(), meta.GetTitle()
	p.rep.Playlist = rep
	if err != nil {
		return "", err
	}
	rows, err := p.rowsOf(list)
	rep.Tracks, p.playlistRows = rows, rows
	detail := fmt.Sprintf("%q (%s): %d rows in pages %v", meta.GetTitle(), meta.GetId(), rep.Rows, rep.Pages)
	if err != nil {
		return detail, err
	}
	return detail, checkPages(rep.Pages, rep.Rows)
}

func (p *probe) searchCheck(ctx context.Context) (string, error) {
	if p.o.search == "" {
		return "no -search", errSkipped
	}
	rep, list, err := p.searchTracks(ctx, p.o.search)
	p.rep.Search = rep
	if err != nil {
		return "", err
	}
	rows, err := p.rowsOf(list)
	rep.Tracks, p.searchRows = rows, rows
	detail := fmt.Sprintf("%q: %d rows in pages %v", p.o.search, rep.Rows, rep.Pages)
	if err != nil {
		return detail, err
	}
	if err := checkPages(rep.Pages, rep.Rows); err != nil {
		return detail, err
	}
	if rep.Rows < p.o.minSearch {
		return detail, fmt.Errorf("fewer than %d rows", p.o.minSearch)
	}
	return detail, nil
}

func (p *probe) filters(ctx context.Context) (string, error) {
	if p.o.search == "" {
		return "no -search", errSkipped
	}
	ctx, cancel := context.WithTimeout(ctx, p.o.timeout)
	defer cancel()
	query := p.o.search
	resp, err := p.c.Library.GetSearchFilters(ctx, &enginelibraryv1.GetSearchFiltersRequest{
		Query: &query,
		QueryFields: []enginelibraryv1.SearchQueryField{
			enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_TITLE,
			enginelibraryv1.SearchQueryField_SEARCH_QUERY_FIELD_ARTIST,
		},
	})
	if err != nil {
		return "", err
	}
	values := func(in []*enginelibraryv1.SearchFilterValue) []string {
		out := []string{}
		for _, v := range in {
			out = append(out, v.GetValue())
		}
		return out
	}
	f := resp.GetSearchFilters()
	p.rep.Filters = &filtersReport{
		Genres: values(f.GetGenres()), Artists: values(f.GetArtists()), Albums: values(f.GetAlbums()),
		BPMs: values(f.GetBpms()), Keys: values(f.GetKeys()),
	}
	r := p.rep.Filters
	return fmt.Sprintf("%d genres, %d artists, %d albums, %d bpms, %d keys",
		len(r.Genres), len(r.Artists), len(r.Albums), len(r.BPMs), len(r.Keys)), nil
}

// ---------------------------------------------------------------------------
// GetTrack and downloads
// ---------------------------------------------------------------------------

// ensureUUID learns the library uuid track ids carry from the collection
// when no list has been read yet.
func (p *probe) ensureUUID(ctx context.Context) error {
	if p.rep.LibraryUUID != "" {
		return nil
	}
	_, list, err := p.getTracks(ctx, client.CollectionRequest())
	if err != nil {
		return fmt.Errorf("reading the collection for the library uuid: %w", err)
	}
	if len(list) == 0 {
		return errors.New("the collection is empty: no row tells the library uuid")
	}
	_, uuid, err := parseTrackID(list[0].GetMetadata().GetId())
	if err != nil {
		return err
	}
	p.rep.LibraryUUID = uuid
	return nil
}

func (p *probe) trackID(number int64) string {
	return fmt.Sprintf("%d %s", number, p.rep.LibraryUUID)
}

func (p *probe) play(ctx context.Context) (string, error) {
	var id string
	switch {
	case p.o.playNumber > 0:
		if err := p.ensureUUID(ctx); err != nil {
			return "", err
		}
		id = p.trackID(p.o.playNumber)
	case len(p.collectionRows) > 0:
		id = p.collectionRows[0].ID
	default:
		return "", errors.New("no playable track: the collection is empty")
	}
	rep := &playReport{TrackID: id}
	p.rep.Play = rep
	start := time.Now()
	resp, err := p.c.Track(ctx, "", id)
	rep.GetTrackMs = ms(time.Since(start))
	if err != nil {
		return id, err
	}
	rep.Title = resp.GetMetadata().GetTitle()
	if resp.GetMetadata().GetId() != id {
		return id, fmt.Errorf("GetTrack answered for %q", resp.GetMetadata().GetId())
	}
	blob := resp.GetBlob().GetUrl()
	if blob == nil || blob.GetUrl() == "" || blob.GetFileSize() == 0 {
		return id, fmt.Errorf("no usable blob: %v", resp.GetBlob())
	}
	rep.URL, rep.FileSize = blob.GetUrl(), blob.GetFileSize()

	dctx, cancel := context.WithTimeout(ctx, p.o.downloadTimeout)
	defer cancel()
	var body bytes.Buffer
	hash := sha256.New()
	start = time.Now()
	n, err := p.c.Download(dctx, blob.GetUrl(), io.MultiWriter(&body, hash))
	rep.DownloadMs = ms(time.Since(start))
	rep.Downloaded = n
	if err != nil {
		return id, err
	}
	rep.SHA256 = hex.EncodeToString(hash.Sum(nil))
	detail := fmt.Sprintf("%q: %d bytes, sha256 %s", rep.Title, n, rep.SHA256[:12])
	if n != int64(blob.GetFileSize()) {
		return detail, fmt.Errorf("downloaded %d bytes, file_size %d", n, blob.GetFileSize())
	}
	rng, err := p.rangeGet(dctx, blob.GetUrl(), body.Bytes())
	rep.Range = rng
	if err != nil {
		return detail, fmt.Errorf("ranged download: %w", err)
	}
	return detail, nil
}

// rangeGet asks for a slice from the middle of the file, as a seeking
// player does, and compares it with the full download.
func (p *probe) rangeGet(ctx context.Context, blobURL string, full []byte) (*rangeReport, error) {
	size := int64(len(full))
	start := size / 3
	end := min(start+999, size-1)
	rep := &rangeReport{Start: start, End: end}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+p.o.httpAddr+client.DownloadPath(blobURL), nil)
	if err != nil {
		return rep, err
	}
	req.Header.Set("Accept", "*/*")
	req.Header.Set("User-Agent", client.EngineOSUserAgent)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	res, err := p.http.Do(req)
	if err != nil {
		return rep, err
	}
	defer res.Body.Close()
	part, err := io.ReadAll(res.Body)
	rep.Status, rep.ContentRange, rep.Bytes = res.StatusCode, res.Header.Get("Content-Range"), len(part)
	if err != nil {
		return rep, err
	}
	rep.Match = bytes.Equal(part, full[start:end+1])
	wantRange := fmt.Sprintf("bytes %d-%d/%d", start, end, size)
	if res.StatusCode != http.StatusPartialContent || rep.ContentRange != wantRange || !rep.Match {
		return rep, fmt.Errorf("%s, Content-Range %q (want %q), %d bytes, match %v",
			res.Status, rep.ContentRange, wantRange, len(part), rep.Match)
	}
	return rep, nil
}

func (p *probe) miss(ctx context.Context) (string, error) {
	var id, title string
	switch {
	case p.o.missNumber > 0:
		if err := p.ensureUUID(ctx); err != nil {
			return "", err
		}
		id = p.trackID(p.o.missNumber)
	case p.o.missPrefix != "":
		for _, rows := range [][]trackRow{p.searchRows, p.playlistRows, p.collectionRows} {
			for _, r := range rows {
				if id == "" && strings.HasPrefix(r.Title, p.o.missPrefix) {
					id, title = r.ID, r.Title
				}
			}
		}
		if id == "" {
			return "", fmt.Errorf("no row titled %q...", p.o.missPrefix)
		}
	default:
		return "no -miss-number or -miss-prefix", errSkipped
	}
	rep := &missReport{TrackID: id, Title: title}
	p.rep.Miss = rep
	start := time.Now()
	_, err := p.c.Track(ctx, "", id)
	rep.Ms = ms(time.Since(start))
	if err == nil {
		return id, errors.New("GetTrack succeeded")
	}
	st, _ := status.FromError(err)
	rep.Code, rep.Message = st.Code().String(), st.Message()
	detail := fmt.Sprintf("%s: %s %q", id, rep.Code, rep.Message)
	if rep.Message != couldNotLocate {
		return detail, fmt.Errorf("want %q", couldNotLocate)
	}
	return detail, nil
}

// ---------------------------------------------------------------------------
// Load
// ---------------------------------------------------------------------------

func (p *probe) searchLoad(ctx context.Context) (string, error) {
	queries := p.o.searchQueries
	if len(queries) == 0 {
		queries = []string{p.o.search}
	}
	var failed []string
	var worst float64
	for i := range p.o.searchRepeat {
		q := queries[i%len(queries)]
		rep, list, err := p.searchTracks(ctx, q)
		if err == nil {
			rows, idErr := p.rowsOf(list)
			rep.Tracks, err = rows, idErr
		}
		if err == nil {
			err = checkPages(rep.Pages, rep.Rows)
		}
		if err != nil {
			rep.Error = err.Error()
			failed = append(failed, fmt.Sprintf("%q: %v", q, err))
		}
		worst = max(worst, rep.Ms)
		p.rep.SearchLoad = append(p.rep.SearchLoad, *rep)
	}
	detail := fmt.Sprintf("%d searches, slowest %.0f ms", p.o.searchRepeat, worst)
	if len(failed) > 0 {
		return detail, fmt.Errorf("%d failed: %s", len(failed), strings.Join(failed, "; "))
	}
	return detail, nil
}

func (p *probe) scrollLoad(ctx context.Context) (string, error) {
	if p.playlistMeta == nil {
		return "", errors.New("no playlist")
	}
	var failed []string
	var worst, worstGap float64
	for i := range p.o.scrollRepeat {
		rep, list, err := p.getTracks(ctx, client.PlaylistRequest(p.playlistMeta))
		rep.ID = p.playlistMeta.GetId()
		if err == nil {
			err = checkPages(rep.Pages, rep.Rows)
		}
		if err == nil && rep.Rows != len(p.playlistRows) {
			err = fmt.Errorf("%d rows, the first read had %d", rep.Rows, len(p.playlistRows))
		}
		if err == nil {
			for j, lt := range list {
				if lt.GetMetadata().GetId() != p.playlistRows[j].ID {
					err = fmt.Errorf("row %d is %q, the first read had %q", j+1, lt.GetMetadata().GetId(), p.playlistRows[j].ID)
					break
				}
			}
		}
		if err != nil {
			rep.Error = err.Error()
			failed = append(failed, fmt.Sprintf("read %d: %v", i+1, err))
		}
		worst, worstGap = max(worst, rep.Ms), max(worstGap, rep.MaxGapMs)
		p.rep.ScrollLoad = append(p.rep.ScrollLoad, *rep)
	}
	detail := fmt.Sprintf("%d reads of %d rows, slowest %.0f ms, largest page gap %.0f ms",
		p.o.scrollRepeat, len(p.playlistRows), worst, worstGap)
	if len(failed) > 0 {
		return detail, fmt.Errorf("%d failed: %s", len(failed), strings.Join(failed, "; "))
	}
	return detail, nil
}

// ---------------------------------------------------------------------------
// EventStream
// ---------------------------------------------------------------------------

func (p *probe) startEvents(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	p.evCancel = cancel
	p.evDone = make(chan struct{})
	p.evNotify = make(chan struct{}, 1)
	p.evStarted = time.Now()
	events, errs, err := p.c.Events(ctx, "")
	if err != nil {
		p.streamEnd = err.Error()
		close(p.evDone)
		return
	}
	go func() {
		defer close(p.evDone)
		for e := range events {
			row := eventRow{Ms: ms(time.Since(p.evStarted))}
			switch {
			case e.GetPlaylistHierarchyChanged() != nil:
				row.Kind = "hierarchy"
			case e.GetPlaylistsContentChanged() != nil:
				row.Kind = "content"
				row.PlaylistIDs = e.GetPlaylistsContentChanged().GetPlaylistId()
			case e.GetTrackMetadataChanged() != nil:
				row.Kind = "tracks"
				for _, md := range e.GetTrackMetadataChanged().GetTrackMetadata() {
					row.TrackIDs = append(row.TrackIDs, md.GetId())
				}
			case e.GetTrackPerformanceDataChanged() != nil:
				row.Kind = "performance"
			default:
				row.Kind = "unknown"
			}
			p.evMu.Lock()
			p.events = append(p.events, row)
			p.evMu.Unlock()
			select {
			case p.evNotify <- struct{}{}:
			default:
			}
		}
		end := <-errs
		p.evMu.Lock()
		if end != nil {
			p.streamEnd = end.Error()
		}
		p.evMu.Unlock()
	}()
}

// matched reports whether the events so far include the -wait-event kind.
// Every stream opens with a resync pair (a hierarchy change and a content
// change naming no playlist), which never counts.
func matched(kind string, events []eventRow) bool {
	hierarchies := 0
	for i, e := range events {
		if e.Kind == "hierarchy" {
			hierarchies++
		}
		switch kind {
		case "content":
			if e.Kind == "content" && len(e.PlaylistIDs) > 0 {
				return true
			}
		case "hierarchy":
			if e.Kind == "hierarchy" && hierarchies > 1 {
				return true
			}
		case "tracks":
			if e.Kind == "tracks" {
				return true
			}
		case "any":
			if i >= 2 {
				return true
			}
		}
	}
	return false
}

func (p *probe) finishEvents(ctx context.Context) (string, error) {
	deadline := time.NewTimer(time.Until(p.evStarted.Add(p.o.events)))
	defer deadline.Stop()
	snapshot := func() []eventRow {
		p.evMu.Lock()
		defer p.evMu.Unlock()
		return slices.Clone(p.events)
	}
	wait := p.o.waitEvent
waiting:
	for wait == "" || !matched(wait, snapshot()) {
		select {
		case <-p.evNotify:
		case <-p.evDone:
			break waiting
		case <-deadline.C:
			break waiting
		case <-ctx.Done():
			break waiting
		}
	}
	events := snapshot()
	p.rep.Events = events
	p.evMu.Lock()
	p.rep.StreamEnd = p.streamEnd
	p.evMu.Unlock()
	if lists, err := p.c.Playlists(ctx, ""); err == nil {
		p.rep.LibraryAfter = convertTree(lists)
	}
	var kinds []string
	for _, e := range events {
		kinds = append(kinds, e.Kind)
	}
	detail := fmt.Sprintf("%d events: %s", len(events), strings.Join(kinds, ", "))
	if len(events) == 0 {
		return detail, fmt.Errorf("no events (stream: %s)", p.rep.StreamEnd)
	}
	if wait != "" && !matched(wait, events) {
		return detail, fmt.Errorf("no %s event within %v", wait, p.o.events)
	}
	return detail, nil
}

func randomUUID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// ---------------------------------------------------------------------------
// Write-back
// ---------------------------------------------------------------------------

// perfReport summarises the performance data of a GetTrack.
type perfReport struct {
	TrackID       string             `json:"track_id"`
	BeatGridBytes int                `json:"beat_grid_bytes"`
	BeatGridSHA   string             `json:"beat_grid_sha256,omitempty"`
	OverviewBytes int                `json:"overview_bytes"`
	RGBBytes      int                `json:"overview_rgb_bytes"`
	Cues          map[string]float64 `json:"cues,omitempty"`  // slot -> position (samples)
	Loops         map[string]float64 `json:"loops,omitempty"` // slot -> loop in
	MainCue       *float64           `json:"main_cue,omitempty"`
	BPM           *float64           `json:"bpm,omitempty"`
	Ms            float64            `json:"ms"`
}

type writeReport struct {
	TrackID   string      `json:"track_id"`
	Before    *perfReport `json:"before"`
	WritesMs  []float64   `json:"writes_ms"`
	After     *perfReport `json:"after"`
	GridSHA   string      `json:"written_grid_sha256"`
	CueSample float64     `json:"cue_sample"`
}

func sha(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// loadPerf runs a GetTrack and summarises its performance data.
func (p *probe) loadPerf(ctx context.Context, id string) (*perfReport, *enginelibraryv1.GetTrackResponse, error) {
	start := time.Now()
	resp, err := p.c.Track(ctx, "", id)
	rep := &perfReport{TrackID: id, Ms: ms(time.Since(start))}
	if err != nil {
		return rep, nil, err
	}
	pd := resp.GetPerformanceData()
	rep.BeatGridBytes, rep.BeatGridSHA = len(pd.GetBeatGrid()), sha(pd.GetBeatGrid())
	rep.OverviewBytes, rep.RGBBytes = len(pd.GetOverviewWaveform()), len(pd.GetOverviewWaveformRgb())
	for slot, c := range pd.GetQuickCues() {
		if rep.Cues == nil {
			rep.Cues = map[string]float64{}
		}
		rep.Cues[strconv.Itoa(int(slot))] = c.GetPosition()
	}
	for slot, l := range pd.GetLoops() {
		if rep.Loops == nil {
			rep.Loops = map[string]float64{}
		}
		rep.Loops[strconv.Itoa(int(slot))] = l.GetLoopIn()
	}
	if pd.MainCue != nil {
		v := pd.GetMainCue().GetPosition()
		rep.MainCue = &v
	}
	rep.BPM = pd.Bpm
	return rep, resp, nil
}

// writeCheck plays a deck that loads a track, analyses it and sets a hot
// cue and a loop, then reloads it.
func (p *probe) writeCheck(ctx context.Context) (string, error) {
	if err := p.ensureUUID(ctx); err != nil {
		return "", err
	}
	id := p.trackID(p.o.writeNumber)
	rep := &writeReport{TrackID: id}
	p.rep.Write = rep
	before, resp, err := p.loadPerf(ctx, id)
	rep.Before = before
	if err != nil {
		return id, err
	}
	// Players download the whole file before they analyse it.
	dctx, cancel := context.WithTimeout(ctx, p.o.downloadTimeout)
	n, err := p.c.Download(dctx, resp.GetBlob().GetUrl().GetUrl(), io.Discard)
	cancel()
	if err != nil {
		return id, fmt.Errorf("download: %w", err)
	}
	seconds := max(float64(resp.GetMetadata().GetLengthSeconds()), 30)
	provisional := playerwrite.Pass{Placeholder: true, Seconds: seconds, CueSample: -1, LoopIn: -1}
	real := playerwrite.Pass{BPM: 132, Key: 3, Seconds: seconds, CueSample: 3 * playerwrite.SampleRate,
		LoopIn: 5 * playerwrite.SampleRate, LoopOut: 7 * playerwrite.SampleRate}
	rep.GridSHA, rep.CueSample = sha(real.Grid()), real.CueSample
	for _, e := range []*enginelibraryv1.Event{
		provisional.Performance(id), provisional.Metadata(id), real.Performance(id), real.Metadata(id),
	} {
		start := time.Now()
		_, err := p.c.PutEvents(ctx, "", e)
		rep.WritesMs = append(rep.WritesMs, ms(time.Since(start)))
		if err != nil {
			return id, fmt.Errorf("PutEvents: %w", err)
		}
	}
	after, _, err := p.loadPerf(ctx, id)
	rep.After = after
	if err != nil {
		return id, err
	}
	detail := fmt.Sprintf("%d bytes downloaded, 4 writes, reload: grid %d B, %d cue(s)", n, after.BeatGridBytes, len(after.Cues))
	if after.BeatGridSHA != rep.GridSHA || after.OverviewBytes == 0 || after.Cues["0"] != real.CueSample || after.Loops["2"] != real.LoopIn {
		return detail, errors.New("the reload does not serve what was written")
	}
	return detail, nil
}

// perfCheck loads a track whose performance data must be stored.
func (p *probe) perfCheck(ctx context.Context) (string, error) {
	if err := p.ensureUUID(ctx); err != nil {
		return "", err
	}
	rep, _, err := p.loadPerf(ctx, p.trackID(p.o.perfNumber))
	p.rep.Perf = rep
	if err != nil {
		return rep.TrackID, err
	}
	detail := fmt.Sprintf("grid %d B, overview %d B, %d cue(s), %d loop(s)", rep.BeatGridBytes, rep.OverviewBytes, len(rep.Cues), len(rep.Loops))
	if rep.BeatGridBytes == 0 || rep.OverviewBytes == 0 {
		return detail, errors.New("no stored performance data served")
	}
	return detail, nil
}
