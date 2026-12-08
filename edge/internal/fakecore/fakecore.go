// Package fakecore is an in-memory hub core serving the bridge API
// (docs/bridge-api.md) over HTTP for tests. Its JSON is written with its
// own wire types, independent of package bridge, so tests check the client
// against the documented payloads rather than against itself.
package fakecore

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Wire types, exactly as in docs/bridge-api.md.

// Track is a BridgeTrack.
type Track struct {
	Number     int64    `json:"number"`
	Title      string   `json:"title"`
	Artist     string   `json:"artist"`
	Album      string   `json:"album"`
	Genre      string   `json:"genre"`
	Comment    string   `json:"comment"`
	Label      string   `json:"label"`
	Composer   string   `json:"composer"`
	Remixer    string   `json:"remixer"`
	Filename   string   `json:"filename"`
	Key        int      `json:"key"`
	Rating     int      `json:"rating"`
	Year       int      `json:"year"`
	Length     int      `json:"length"`
	BPM        *float64 `json:"bpm"`
	DateAdded  *string  `json:"date_added"`
	ArtworkB64 *string  `json:"artwork_b64"`
	ArtworkID  *string  `json:"artwork_id"`
	Media      *Media   `json:"media"`
}

// Media is BridgeTrack.media.
type Media struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

// Playlist is a BridgePlaylist.
type Playlist struct {
	ID       string     `json:"id"`
	Title    string     `json:"title"`
	Children []Playlist `json:"children"`
}

// Query is the /search and /filters body.
type Query struct {
	Text    string   `json:"text"`
	Fields  []string `json:"fields"`
	Filters []struct {
		Column string   `json:"column"`
		Values []string `json:"values"`
	} `json:"filters"`
	Sorts []struct {
		Column string `json:"column"`
		Desc   bool   `json:"desc"`
	} `json:"sorts"`
}

// Change is one /changes entry.
type Change struct {
	Kind        string   `json:"kind"`
	PlaylistIDs []string `json:"playlist_ids,omitempty"`
	Numbers     []int64  `json:"numbers,omitempty"`
}

// Changes is the /changes answer.
type Changes struct {
	Seq     int64    `json:"seq"`
	Changes []Change `json:"changes"`
}

// Request is what the core recorded about one call.
type Request struct {
	Method string
	Path   string // without /bridge/v1
	Query  string
	Auth   string
	Budget string // X-Hub-Budget-Ms
	Range  string
	Body   []byte
	At     time.Time
}

// Entry is a track the core knows.
type Entry struct {
	Track
	Art   []byte // thumbnail; inline on the first ArtworkRows rows, else via /artwork
	Audio []byte // nil: no audio (GetTrack answers media null)
	Token string // media token
	Ext   string
}

// MediaOptions shape /media answers.
type MediaOptions struct {
	Chunk       int           // bytes per write when streaming progressively (0: all at once)
	Delay       time.Duration // pause after each chunk
	AbortAt     int64         // the first AbortRuns answers break after this many body bytes (0: before the first)
	AbortRuns   int           // how many answers break (0: none)
	Stall       bool          // send the headers, then nothing until the client leaves
	IgnoreRange bool          // answer 200 with the whole file regardless of Range
}

// Core is the fake. Configure it before or after Start: the setters take
// the mutex the handlers hold.
type Core struct {
	token string

	mu          sync.Mutex
	uuid        string
	name        string
	artworkRows int                              // rows of a list carrying artwork_b64 (default 50)
	hold        time.Duration                    // long-poll bound (default 25 s)
	script      func(since int64) (Changes, int) // answers /changes instead of the feed
	playlists   []Playlist
	lists       map[string][]int64 // "" = collection
	entries     map[int64]*Entry
	byToken     map[string]*Entry
	artwork     map[string][]byte
	filters     map[string]any
	searchFn    func(Query) []int64
	media       MediaOptions
	aborted     int
	seq         int64
	feed        []feedEntry
	wake        chan struct{}
	requests    []Request
	statusFor   map[string]int  // path prefix -> forced status
	notReady    map[string]bool // artwork ids answered 503 not_ready
	delayFor    map[string]time.Duration
	done        chan struct{}
	closeOnce   sync.Once
	server      *httptest.Server
	perf        map[int64]*PerfRecord // write-back, by track number
}

type feedEntry struct {
	seq     int64
	changes []Change
}

// New returns an unstarted core.
func New(token, uuid string) *Core {
	return &Core{
		token: token, uuid: uuid, name: "Fake Hub", artworkRows: 50, hold: 25 * time.Second,
		lists: map[string][]int64{}, entries: map[int64]*Entry{}, byToken: map[string]*Entry{},
		artwork: map[string][]byte{}, wake: make(chan struct{}), statusFor: map[string]int{}, notReady: map[string]bool{},
		delayFor: map[string]time.Duration{}, done: make(chan struct{}),
		perf: map[int64]*PerfRecord{},
	}
}

// PerfRecord is what the fake keeps of a track's write-back: the last PUT
// /perf body and PUT /analysis body, served back as they came (no rules).
type PerfRecord struct {
	Write    map[string]any // the last PUT /perf body
	Analysis map[string]any // the last PUT /analysis body
	Writes   int
}

// Performance returns a copy of the write-back kept for number (nil: none).
func (c *Core) Performance(number int64) *PerfRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r := c.perf[number]; r != nil {
		cp := *r
		return &cp
	}
	return nil
}

// performance renders a BridgePerformance for number, or nil.
func (c *Core) performance(number int64) any {
	r := c.perf[number]
	if r == nil || r.Write == nil {
		return nil
	}
	out := map[string]any{"version": r.Writes, "complete": true, "active_on_load_loops": r.Write["active_on_load_loops"], "bpm": nil, "key": nil}
	for _, f := range []string{"beat_grid_b64", "overview_b64", "overview_rgb_b64", "quick_cues_b64", "loops_b64"} {
		out[f] = r.Write[f]
	}
	if r.Analysis != nil {
		out["bpm"], out["key"] = r.Analysis["bpm"], r.Analysis["key"]
	}
	return out
}

// SetIdentity sets GET /info's library_uuid and name.
func (c *Core) SetIdentity(uuid, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.uuid, c.name = uuid, name
}

// SetArtworkRows sets how many rows of a list or search carry artwork_b64.
func (c *Core) SetArtworkRows(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.artworkRows = n
}

// SetChangesHold bounds how long /changes holds a poll without news.
func (c *Core) SetChangesHold(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hold = d
}

// SetChangesScript makes fn answer /changes (with an HTTP status; 0 = 200)
// instead of the feed; nil restores the feed.
func (c *Core) SetChangesScript(fn func(since int64) (Changes, int)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.script = fn
}

// Start serves the core on 127.0.0.1 and returns its base URL.
func (c *Core) Start() string {
	c.server = httptest.NewServer(http.HandlerFunc(c.serve))
	return c.server.URL
}

// URL is the base URL (HUB_BRIDGE_URL).
func (c *Core) URL() string { return c.server.URL }

// Close stops the core, ending held long polls.
func (c *Core) Close() {
	c.closeOnce.Do(func() { close(c.done) })
	if c.server != nil {
		c.server.CloseClientConnections()
		c.server.Close()
	}
}

// ---------------------------------------------------------------- configuration

// AddTrack stores a track. With art, artwork_id is "art-<number>"; with
// audio, the media token is derived from the number.
func (c *Core) AddTrack(t Track, art, audio []byte, ext string) *Entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := &Entry{Track: t, Art: art, Audio: audio, Ext: ext}
	if art != nil {
		id := fmt.Sprintf("art-%d", t.Number)
		e.ArtworkID = &id
		c.artwork[id] = art
	}
	if e.Ext == "" {
		e.Ext = "flac"
	}
	e.Token = fmt.Sprintf("tok_%08d-Qm9Zx", t.Number)
	c.entries[t.Number] = e
	c.byToken[e.Token] = e
	return e
}

// SetAudio replaces a track's audio (nil: none).
func (c *Core) SetAudio(number int64, audio []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[number].Audio = audio
}

// SetPlaylists sets the tree.
func (c *Core) SetPlaylists(p []Playlist) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.playlists = p
}

// SetList sets a list's members in order ("" = collection).
func (c *Core) SetList(id string, numbers []int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lists[id] = numbers
}

// SetFilters sets the raw /filters answer.
func (c *Core) SetFilters(f map[string]any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.filters = f
}

// SetSearch replaces the search (default: title or artist contains the
// text, case-insensitively, in collection order).
func (c *Core) SetSearch(fn func(Query) []int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.searchFn = fn
}

// SetMedia shapes /media answers.
func (c *Core) SetMedia(o MediaOptions) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.media, c.aborted = o, 0
}

// ForceStatus makes every path starting with prefix answer status (0 clears).
func (c *Core) ForceStatus(prefix string, status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if status == 0 {
		delete(c.statusFor, prefix)
	} else {
		c.statusFor[prefix] = status
	}
}

// SetArtworkNotReady makes /artwork/<id> answer 503 not_ready (the core is
// still making the thumbnail) while on is set.
func (c *Core) SetArtworkNotReady(id string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.notReady[id] = on
}

// Delay makes every path starting with prefix wait d before answering.
func (c *Core) Delay(prefix string, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.delayFor[prefix] = d
}

// Push appends one batch of changes to the feed (one new seq).
func (c *Core) Push(changes ...Change) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	c.feed = append(c.feed, feedEntry{seq: c.seq, changes: changes})
	close(c.wake)
	c.wake = make(chan struct{})
	return c.seq
}

// Restart simulates a core restart: the feed starts over at seq.
func (c *Core) Restart(seq int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq, c.feed = seq, nil
	close(c.wake)
	c.wake = make(chan struct{})
}

// Seq returns the current sequence number.
func (c *Core) Seq() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.seq
}

// Requests returns the recorded calls.
func (c *Core) Requests() []Request {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Request(nil), c.requests...)
}

// Count returns how many calls had a path starting with prefix.
func (c *Core) Count(prefix string) int {
	n := 0
	for _, r := range c.Requests() {
		if strings.HasPrefix(r.Path, prefix) {
			n++
		}
	}
	return n
}

// Reset forgets the recorded calls.
func (c *Core) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = nil
}

// ---------------------------------------------------------------- serving

func (c *Core) serve(w http.ResponseWriter, r *http.Request) {
	path, ok := strings.CutPrefix(r.URL.Path, "/bridge/v1")
	if !ok {
		writeError(w, http.StatusNotFound, "not a bridge path")
		return
	}
	body, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	c.requests = append(c.requests, Request{
		Method: r.Method, Path: path, Query: r.URL.RawQuery, Auth: r.Header.Get("Authorization"),
		Budget: r.Header.Get("X-Hub-Budget-Ms"), Range: r.Header.Get("Range"), Body: body, At: time.Now(),
	})
	var forced int
	var delay time.Duration
	for prefix, status := range c.statusFor {
		if strings.HasPrefix(path, prefix) {
			forced = status
		}
	}
	for prefix, d := range c.delayFor {
		if strings.HasPrefix(path, prefix) {
			delay = d
		}
	}
	c.mu.Unlock()

	if r.Header.Get("Authorization") != "Bearer "+c.token {
		writeError(w, http.StatusUnauthorized, "bad token")
		return
	}
	if ms, err := strconv.Atoi(r.Header.Get("X-Hub-Budget-Ms")); err != nil || ms <= 0 {
		writeError(w, http.StatusBadRequest, "X-Hub-Budget-Ms missing or invalid")
		return
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		case <-c.done:
			return
		}
	}
	if forced != 0 {
		writeError(w, forced, "forced")
		return
	}
	route := func(method, want string) bool {
		if path != want && !(strings.HasSuffix(want, "/") && strings.HasPrefix(path, want)) {
			return false
		}
		if r.Method != method {
			writeError(w, http.StatusMethodNotAllowed, "method")
			return false
		}
		return true
	}
	switch {
	case path == "/info":
		if route(http.MethodGet, "/info") {
			c.mu.Lock()
			id, name := c.uuid, c.name
			c.mu.Unlock()
			writeJSON(w, map[string]string{"library_uuid": id, "name": name, "version": "0.0-test"})
		}
	case path == "/playlists":
		if route(http.MethodGet, "/playlists") {
			c.mu.Lock()
			p := c.playlists
			c.mu.Unlock()
			if p == nil {
				p = []Playlist{}
			}
			writeJSON(w, map[string]any{"playlists": p})
		}
	case path == "/list":
		if route(http.MethodPost, "/list") {
			var in struct {
				ID *string `json:"id"`
			}
			if json.Unmarshal(body, &in) != nil || in.ID == nil {
				writeError(w, http.StatusBadRequest, "body")
				return
			}
			c.mu.Lock()
			out := c.render(c.lists[*in.ID])
			c.mu.Unlock()
			writeJSON(w, map[string]any{"tracks": out})
		}
	case path == "/search" || path == "/filters":
		if route(http.MethodPost, path) {
			var q Query
			if json.Unmarshal(body, &q) != nil || q.Fields == nil || q.Filters == nil || q.Sorts == nil {
				writeError(w, http.StatusBadRequest, "body")
				return
			}
			c.mu.Lock()
			defer c.mu.Unlock()
			if path == "/filters" {
				f := c.filters
				if f == nil {
					f = map[string]any{"genres": []string{}, "artists": []string{}, "albums": []string{}, "bpms": []int{}, "keys": []int{}}
				}
				writeJSON(w, f)
				return
			}
			search := c.searchFn
			if search == nil {
				search = c.defaultSearch
			}
			writeJSON(w, map[string]any{"tracks": c.render(search(q))})
		}
	case path == "/track":
		if route(http.MethodPost, "/track") {
			var in struct {
				Number  *int64 `json:"number"`
				Purpose string `json:"purpose"`
			}
			if json.Unmarshal(body, &in) != nil || in.Number == nil || (in.Purpose != "get_track" && in.Purpose != "lookup") {
				writeError(w, http.StatusBadRequest, "body")
				return
			}
			c.mu.Lock()
			e := c.entries[*in.Number]
			var t Track
			if e != nil {
				t = c.row(e, false)
				if in.Purpose == "get_track" && e.Audio != nil {
					t.Media = &Media{Path: "C:/hub/" + e.Token + "." + e.Ext, Size: int64(len(e.Audio))}
				}
			}
			var perf any
			if e != nil && t.Media != nil {
				perf = c.performance(*in.Number)
			}
			c.mu.Unlock()
			if e == nil {
				writeError(w, http.StatusNotFound, "unknown track")
				return
			}
			if t.Media != nil {
				writeJSON(w, map[string]any{"track": t, "performance": perf})
				return
			}
			writeJSON(w, map[string]any{"track": t})
		}
	case path == "/loading":
		if route(http.MethodPost, "/loading") {
			var in struct {
				Number *int64  `json:"number"`
				Peer   *string `json:"peer"`
			}
			if json.Unmarshal(body, &in) != nil || in.Number == nil || in.Peer == nil {
				writeError(w, http.StatusBadRequest, "body")
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	case strings.HasPrefix(path, "/media/"):
		if route(http.MethodGet, "/media/") {
			c.serveMedia(w, r, strings.TrimPrefix(path, "/media/"))
		}
	case strings.HasPrefix(path, "/artwork/"):
		if route(http.MethodGet, "/artwork/") {
			c.mu.Lock()
			id := strings.TrimPrefix(path, "/artwork/")
			art, ok := c.artwork[id]
			pending := c.notReady[id]
			c.mu.Unlock()
			if pending {
				w.Header().Set("Retry-After", "2")
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				json.NewEncoder(w).Encode(map[string]string{"error": "artwork not ready yet", "code": "not_ready"})
				return
			}
			if !ok {
				writeError(w, http.StatusNotFound, "unknown artwork")
				return
			}
			w.Header().Set("Content-Type", "image/jpeg")
			w.Write(art)
		}
	case strings.HasPrefix(path, "/perf/") || strings.HasPrefix(path, "/analysis/"):
		prefix := "/perf/"
		if strings.HasPrefix(path, "/analysis/") {
			prefix = "/analysis/"
		}
		number, err := strconv.ParseInt(strings.TrimPrefix(path, prefix), 10, 64)
		c.mu.Lock()
		e := c.entries[number]
		c.mu.Unlock()
		if err != nil || e == nil {
			writeError(w, http.StatusNotFound, "unknown track")
			return
		}
		if r.Method == http.MethodGet && prefix == "/perf/" {
			c.mu.Lock()
			perf := c.performance(number)
			c.mu.Unlock()
			writeJSON(w, map[string]any{"performance": perf})
			return
		}
		var in map[string]any
		if r.Method != http.MethodPut || json.Unmarshal(body, &in) != nil {
			writeError(w, http.StatusBadRequest, "body")
			return
		}
		c.mu.Lock()
		rec := c.perf[number]
		if rec == nil {
			rec = &PerfRecord{}
			c.perf[number] = rec
		}
		rec.Writes++
		if prefix == "/perf/" {
			rec.Write = in
		} else {
			rec.Analysis = in
		}
		version := rec.Writes
		c.mu.Unlock()
		if prefix == "/perf/" {
			writeJSON(w, map[string]any{"audio_id": "sha256:fake", "version": version, "complete": true, "applied": "analysis"})
		} else {
			writeJSON(w, map[string]any{"audio_id": "sha256:fake", "version": version, "committed": true, "changed": true})
		}
	case path == "/changes":
		if route(http.MethodGet, "/changes") {
			c.serveChanges(w, r)
		}
	case path == "/health":
		if route(http.MethodGet, "/health") {
			writeJSON(w, map[string]any{"status": "ok", "providers": map[string]string{"local": "ok"}})
		}
	default:
		writeError(w, http.StatusNotFound, "unknown endpoint")
	}
}

// render returns rows for numbers: the first ArtworkRows rows carry
// artwork_b64, media is always null in lists.
func (c *Core) render(numbers []int64) []Track {
	out := []Track{}
	for i, n := range numbers {
		if e := c.entries[n]; e != nil {
			out = append(out, c.row(e, i < c.artworkRows))
		}
	}
	return out
}

func (c *Core) row(e *Entry, inlineArt bool) Track {
	t := e.Track
	t.Media = nil
	t.ArtworkB64 = nil
	if inlineArt && e.Art != nil {
		s := base64.StdEncoding.EncodeToString(e.Art)
		t.ArtworkB64 = &s
	}
	return t
}

func (c *Core) defaultSearch(q Query) []int64 {
	var out []int64
	text := strings.ToLower(q.Text)
	for _, n := range c.lists[""] {
		e := c.entries[n]
		if e != nil && (strings.Contains(strings.ToLower(e.Title), text) || strings.Contains(strings.ToLower(e.Artist), text)) {
			out = append(out, n)
		}
	}
	return out
}

func (c *Core) serveMedia(w http.ResponseWriter, r *http.Request, token string) {
	c.mu.Lock()
	e := c.byToken[token]
	var data []byte
	if e != nil {
		data = e.Audio
	}
	opts := c.media
	abort := c.aborted < opts.AbortRuns
	if abort {
		c.aborted++
	}
	c.mu.Unlock()
	if data == nil {
		writeError(w, http.StatusNotFound, "unknown token")
		return
	}
	size := int64(len(data))
	start, end := int64(0), size-1
	status := http.StatusOK
	if spec := r.Header.Get("Range"); spec != "" && !opts.IgnoreRange {
		s, e, ok := parseRange(spec, size)
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			writeError(w, http.StatusRequestedRangeNotSatisfiable, "range")
			return
		}
		start, end, status = s, e, http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	w.WriteHeader(status)
	if opts.Stall {
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-c.done:
		}
		return
	}
	body := data[start : end+1]
	if abort && int64(len(body)) > opts.AbortAt {
		w.Write(body[:opts.AbortAt])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		panic(http.ErrAbortHandler) // the client sees the connection end early
	}
	chunk := opts.Chunk
	if chunk <= 0 {
		chunk = len(body)
	}
	for len(body) > 0 {
		n := min(chunk, len(body))
		if _, err := w.Write(body[:n]); err != nil {
			return
		}
		body = body[n:]
		if opts.Delay > 0 {
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-time.After(opts.Delay):
			case <-r.Context().Done():
				return
			}
		}
	}
}

func (c *Core) serveChanges(w http.ResponseWriter, r *http.Request) {
	since, err := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	if err != nil || since < 0 {
		writeError(w, http.StatusBadRequest, "since")
		return
	}
	c.mu.Lock()
	script := c.script
	hold := c.hold
	c.mu.Unlock()
	if script != nil {
		answer, status := script(since)
		if status == 0 {
			status = http.StatusOK
		}
		if status != http.StatusOK {
			writeError(w, status, "scripted")
			return
		}
		if answer.Changes == nil {
			answer.Changes = []Change{}
		}
		writeJSON(w, answer)
		return
	}
	deadline := time.After(hold)
	for {
		c.mu.Lock()
		seq, wake := c.seq, c.wake
		var out []Change
		if since > 0 && since < seq {
			for _, f := range c.feed {
				if f.seq > since {
					out = append(out, f.changes...)
				}
			}
		}
		c.mu.Unlock()
		// since=0 answers at once; so does a since beyond seq (a restarted core).
		if since == 0 || since != seq || len(out) > 0 {
			if out == nil {
				out = []Change{}
			}
			writeJSON(w, Changes{Seq: seq, Changes: out})
			return
		}
		select {
		case <-wake:
		case <-deadline:
			writeJSON(w, Changes{Seq: seq, Changes: []Change{}})
			return
		case <-r.Context().Done():
			return
		case <-c.done:
			return
		}
	}
}

func parseRange(spec string, size int64) (int64, int64, bool) {
	spec, ok := strings.CutPrefix(spec, "bytes=")
	if !ok || strings.Contains(spec, ",") {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok || a == "" {
		return 0, 0, false
	}
	start, err := strconv.ParseInt(a, 10, 64)
	if err != nil || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if b != "" {
		if end, err = strconv.ParseInt(b, 10, 64); err != nil || end < start {
			return 0, 0, false
		}
		end = min(end, size-1)
	}
	return start, end, true
}

func writeJSON(w http.ResponseWriter, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// Str returns a pointer to s (for optional wire fields).
func Str(s string) *string { return &s }

// F64 returns a pointer to v.
func F64(v float64) *float64 { return &v }
