// Package bridge is a typed client for the hub core's edge bridge API
// (docs/bridge-api.md, v1): JSON over HTTP/1.1 on loopback, plus the
// /media byte streams.
//
// Every request carries "Authorization: Bearer <token>" and
// X-Hub-Budget-Ms, the time the edge can still wait: the endpoint's cap,
// cut to end Margin before the caller's context deadline (a player's gRPC
// deadline). The HTTP timeout of a call is its budget plus Grace (250 ms),
// so the edge gives up in time to answer the player itself.
package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Protocol constants.
const (
	APIPrefix    = "/bridge/v1"
	BudgetHeader = "X-Hub-Budget-Ms"

	// DefaultMargin is kept free before the caller's deadline: the budget
	// ends Margin before it and the HTTP timeout (budget + Grace) still
	// Margin-Grace before it, leaving time to answer the player.
	DefaultMargin = 500 * time.Millisecond
	// DefaultGrace is added to the budget for the HTTP timeout.
	DefaultGrace = 250 * time.Millisecond

	minBudget       = 20 * time.Millisecond
	maxJSONBytes    = 64 << 20
	maxArtworkBytes = 8 << 20
	maxErrorBody    = 512
)

// Purpose of a POST /track call.
type Purpose string

const (
	// PurposeGetTrack is the GetTrack moment: the core resolves audio.
	PurposeGetTrack Purpose = "get_track"
	// PurposeLookup asks for metadata only and never resolves.
	PurposeLookup Purpose = "lookup"
)

// Caps bound each endpoint's budget when the caller's deadline is further
// away or absent (player streams carry no deadline).
type Caps struct {
	Info, Playlists, List, Search, Filters time.Duration
	GetTrack, Lookup, Loading, Artwork     time.Duration
	// Media bounds the wait for the response headers of /media; the body
	// streams for as long as the caller reads it.
	Media time.Duration
	// Changes covers the long poll (the core holds it up to 25 s).
	Changes time.Duration
	Health  time.Duration
	// PerfWrite bounds PUT /perf and /analysis (a player's PutEvents has
	// 5 s for the write and the server's re-reads), PerfRead GET /perf.
	PerfWrite, PerfRead time.Duration
}

// DefaultCaps returns the caps used for zero fields of Options.Caps.
func DefaultCaps() Caps {
	return Caps{
		Info:      3 * time.Second,
		Playlists: 4 * time.Second,
		List:      4 * time.Second,
		Search:    4 * time.Second,
		Filters:   4 * time.Second,
		GetTrack:  4 * time.Second, // players cancel GetTrack after 5 s
		Lookup:    3 * time.Second,
		Loading:   2 * time.Second,
		Artwork:   time.Second,
		Media:     10 * time.Second,
		Changes:   30 * time.Second,
		Health:    2 * time.Second,
		PerfWrite: 1500 * time.Millisecond,
		PerfRead:  time.Second,
	}
}

func (c Caps) withDefaults() Caps {
	d := DefaultCaps()
	for _, f := range []struct{ v, def *time.Duration }{
		{&c.Info, &d.Info}, {&c.Playlists, &d.Playlists}, {&c.List, &d.List}, {&c.Search, &d.Search},
		{&c.Filters, &d.Filters}, {&c.GetTrack, &d.GetTrack}, {&c.Lookup, &d.Lookup}, {&c.Loading, &d.Loading},
		{&c.Artwork, &d.Artwork}, {&c.Media, &d.Media}, {&c.Changes, &d.Changes}, {&c.Health, &d.Health},
		{&c.PerfWrite, &d.PerfWrite}, {&c.PerfRead, &d.PerfRead},
	} {
		if *f.v <= 0 {
			*f.v = *f.def
		}
	}
	return c
}

// Options tune a Client; the zero value is the contract's behaviour.
type Options struct {
	Margin    time.Duration     // default DefaultMargin
	Grace     time.Duration     // default DefaultGrace
	Caps      Caps              // zero fields default to DefaultCaps
	Transport http.RoundTripper // default NewTransport()
	UserAgent string            // default "hub-edge"
}

// Client talks to one core. It is safe for concurrent use.
type Client struct {
	base   string // ".../bridge/v1"
	token  string
	margin time.Duration
	grace  time.Duration
	caps   Caps
	http   *http.Client
	ua     string
}

// New returns a client for the core at baseURL (HUB_BRIDGE_URL, e.g.
// "http://127.0.0.1:53817"; a trailing "/bridge/v1" is accepted).
func New(baseURL, token string, opts Options) (*Client, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("bridge: invalid base URL %q", baseURL)
	}
	path := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(path, APIPrefix) {
		path += APIPrefix
	}
	u.Path, u.RawPath = path, ""
	c := &Client{
		base:   u.String(),
		token:  token,
		margin: opts.Margin,
		grace:  opts.Grace,
		caps:   opts.Caps.withDefaults(),
		ua:     opts.UserAgent,
	}
	if c.margin <= 0 {
		c.margin = DefaultMargin
	}
	if c.grace <= 0 {
		c.grace = DefaultGrace
	}
	if c.ua == "" {
		c.ua = "hub-edge"
	}
	rt := opts.Transport
	if rt == nil {
		rt = NewTransport()
	}
	c.http = &http.Client{Transport: rt, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return c, nil
}

// NewTransport returns the HTTP transport for the loopback bridge: never
// proxied (the environment may set HTTP(S)_PROXY), HTTP/1.1, keep-alive.
func NewTransport() *http.Transport {
	return &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     60 * time.Second,
		ForceAttemptHTTP2:   false,
	}
}

// BaseURL returns the API root (".../bridge/v1").
func (c *Client) BaseURL() string { return c.base }

// Caps returns the effective per-endpoint caps.
func (c *Client) Caps() Caps { return c.caps }

type capKey struct{}

// WithCap returns ctx carrying an extra cap: calls made with it get at
// most d, whatever the endpoint's own cap. Unlike a context deadline it is
// not reduced by the margin, so a caller can hand out an exact time slice.
func WithCap(ctx context.Context, d time.Duration) context.Context {
	if prev, ok := ctx.Value(capKey{}).(time.Duration); ok && prev < d {
		d = prev
	}
	return context.WithValue(ctx, capKey{}, d)
}

// Budget is the time a call capped at limit may take: limit (and any
// WithCap cap), cut to end the margin before ctx's deadline. It fails with
// ErrNoBudget when less than a few milliseconds remain.
func (c *Client) Budget(ctx context.Context, limit time.Duration) (time.Duration, error) {
	b := limit
	if extra, ok := ctx.Value(capKey{}).(time.Duration); ok && extra < b {
		b = extra
	}
	if dl, ok := ctx.Deadline(); ok {
		if left := time.Until(dl) - c.margin; left < b {
			b = left
		}
	}
	if b < minBudget {
		return 0, ErrNoBudget
	}
	return b, nil
}

// ---------------------------------------------------------------- endpoints

// Info calls GET /info.
func (c *Client) Info(ctx context.Context) (Info, error) {
	var out Info
	err := c.call(ctx, http.MethodGet, "/info", c.caps.Info, nil, &out)
	return out, err
}

// Playlists calls GET /playlists: the tree in display order.
func (c *Client) Playlists(ctx context.Context) ([]Playlist, error) {
	var out struct {
		Playlists []Playlist `json:"playlists"`
	}
	err := c.call(ctx, http.MethodGet, "/playlists", c.caps.Playlists, nil, &out)
	return out.Playlists, err
}

// List calls POST /list: a playlist's tracks in list order ("" = the
// collection).
func (c *Client) List(ctx context.Context, playlistID string) ([]Track, error) {
	var out struct {
		Tracks []Track `json:"tracks"`
	}
	err := c.call(ctx, http.MethodPost, "/list", c.caps.List, map[string]string{"id": playlistID}, &out)
	return out.Tracks, err
}

// Search calls POST /search: results in display order.
func (c *Client) Search(ctx context.Context, q Query) ([]Track, error) {
	var out struct {
		Tracks []Track `json:"tracks"`
	}
	err := c.call(ctx, http.MethodPost, "/search", c.caps.Search, q.normalized(), &out)
	return out.Tracks, err
}

// Filters calls POST /filters: the filter values matching q.
func (c *Client) Filters(ctx context.Context, q Query) (Filters, error) {
	var out Filters
	err := c.call(ctx, http.MethodPost, "/filters", c.caps.Filters, q.normalized(), &out)
	return out, err
}

// Track calls POST /track. Unknown numbers fail with ErrNotFound.
func (c *Client) Track(ctx context.Context, number int64, purpose Purpose) (Track, error) {
	limit := c.caps.Lookup
	if purpose == PurposeGetTrack {
		limit = c.caps.GetTrack
	}
	var out struct {
		Track *Track `json:"track"`
		// What players wrote back for the audio in media (get_track only).
		Performance json.RawMessage `json:"performance"`
	}
	in := struct {
		Number  int64   `json:"number"`
		Purpose Purpose `json:"purpose"`
	}{number, purpose}
	if err := c.call(ctx, http.MethodPost, "/track", limit, in, &out); err != nil {
		return Track{}, err
	}
	if out.Track == nil {
		return Track{}, fmt.Errorf("bridge: POST /track: answer without a track")
	}
	if len(out.Performance) > 0 {
		out.Track.PerformanceKnown = true
		var p *Performance
		if json.Unmarshal(out.Performance, &p) == nil {
			out.Track.Performance = p
		}
	}
	return *out.Track, nil
}

// Loading calls POST /loading: a player loaded the track onto a deck.
func (c *Client) Loading(ctx context.Context, number int64, peer string) error {
	in := struct {
		Number int64  `json:"number"`
		Peer   string `json:"peer"`
	}{number, peer}
	return c.call(ctx, http.MethodPost, "/loading", c.caps.Loading, in, nil)
}

// Artwork calls GET /artwork/<id> and returns the image bytes.
func (c *Client) Artwork(ctx context.Context, artworkID string) ([]byte, error) {
	if artworkID == "" {
		return nil, &StatusError{Method: http.MethodGet, Path: "/artwork/", Code: http.StatusNotFound}
	}
	resp, cancel, err := c.send(ctx, http.MethodGet, "/artwork/"+url.PathEscape(artworkID), c.caps.Artwork, nil)
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxArtworkBytes+1))
	if err != nil {
		return nil, fmt.Errorf("bridge: GET /artwork: %w", err)
	}
	if len(data) > maxArtworkBytes {
		return nil, fmt.Errorf("bridge: GET /artwork: image larger than %d bytes", maxArtworkBytes)
	}
	return data, nil
}

// Changes calls GET /changes?since=<seq>, a long poll the core holds up to
// 25 s; it answers an empty list on timeout.
func (c *Client) Changes(ctx context.Context, since int64) (Changes, error) {
	var out Changes
	err := c.call(ctx, http.MethodGet, "/changes?since="+strconv.FormatInt(since, 10), c.caps.Changes, nil, &out)
	return out, err
}

// Health calls GET /health and returns the core's health JSON verbatim.
func (c *Client) Health(ctx context.Context) (json.RawMessage, error) {
	var out json.RawMessage
	err := c.call(ctx, http.MethodGet, "/health", c.caps.Health, nil, &out)
	return out, err
}

// ---------------------------------------------------------------- media

// MediaStream is an open GET /media/<token> answer. Its body may arrive
// slowly: for an acquisition in progress the core streams bytes as they
// arrive. Close it to release the connection.
type MediaStream struct {
	Status int   // 200 or 206
	Start  int64 // offset of the first body byte
	End    int64 // offset of the last body byte; -1 when unknown
	Total  int64 // size of the whole media; -1 when unknown

	body   io.ReadCloser
	cancel context.CancelFunc
	idle   time.Duration
	timer  *time.Timer
	fired  atomic.Bool
}

// Media opens GET /media/<token> with "Range: bytes=start-end" (end < 0
// asks for everything from start). The wait for the answer's headers is
// bounded by the Media budget; once they arrive, the body streams under
// ctx for as long as it is read, and a read that waits longer than idle
// (when > 0) for the core fails with ErrIdle. A 206 answer must start at
// start; a 200 answer starts at 0 (the core ignored the range).
func (c *Client) Media(ctx context.Context, token string, start, end int64, idle time.Duration) (*MediaStream, error) {
	path := "/media/" + url.PathEscape(token)
	if start < 0 || (end >= 0 && end < start) {
		return nil, fmt.Errorf("bridge: GET %s: invalid range %d-%d", path, start, end)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	budget, err := c.Budget(ctx, c.caps.Media)
	if err != nil {
		return nil, fmt.Errorf("bridge: GET %s: %w", path, err)
	}
	streamCtx, cancel := context.WithCancel(ctx)
	headerTimer := time.AfterFunc(budget+c.grace, cancel)
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, c.base+path, nil)
	if err != nil {
		headerTimer.Stop()
		cancel()
		return nil, fmt.Errorf("bridge: GET %s: %w", path, err)
	}
	c.decorate(req, budget)
	rng := "bytes=" + strconv.FormatInt(start, 10) + "-"
	if end >= 0 {
		rng += strconv.FormatInt(end, 10)
	}
	req.Header.Set("Range", rng)
	resp, err := c.http.Do(req)
	if !headerTimer.Stop() {
		if err == nil {
			resp.Body.Close()
		}
		cancel()
		return nil, fmt.Errorf("bridge: GET %s: no answer within %v: %w", path, budget+c.grace, context.DeadlineExceeded)
	}
	if err != nil {
		cancel()
		return nil, fmt.Errorf("bridge: GET %s: %w", path, err)
	}
	s := &MediaStream{Status: resp.StatusCode, End: -1, Total: -1, body: resp.Body, cancel: cancel, idle: idle}
	fail := func(err error) (*MediaStream, error) {
		resp.Body.Close()
		cancel()
		return nil, err
	}
	switch resp.StatusCode {
	case http.StatusPartialContent:
		first, last, total, ok := parseContentRange(resp.Header.Get("Content-Range"))
		if !ok {
			return fail(fmt.Errorf("bridge: GET %s: 206 with Content-Range %q", path, resp.Header.Get("Content-Range")))
		}
		if first != start {
			return fail(fmt.Errorf("bridge: GET %s: asked for %s, got Content-Range %q", path, rng, resp.Header.Get("Content-Range")))
		}
		s.Start, s.End, s.Total = first, last, total
	case http.StatusOK:
		s.Start = 0
		if resp.ContentLength >= 0 {
			s.Total = resp.ContentLength
			s.End = resp.ContentLength - 1
		}
	default:
		return fail(statusError(http.MethodGet, path, resp))
	}
	if idle > 0 {
		s.timer = time.AfterFunc(time.Hour, func() {
			s.fired.Store(true)
			cancel()
		})
		s.timer.Stop()
	}
	return s, nil
}

// Read reads body bytes. The idle timer only runs while waiting for the
// core, never while the caller is busy elsewhere.
func (s *MediaStream) Read(p []byte) (int, error) {
	if s.timer != nil {
		s.timer.Reset(s.idle)
	}
	n, err := s.body.Read(p)
	if s.timer != nil {
		s.timer.Stop()
	}
	if err != nil && !errors.Is(err, io.EOF) && s.fired.Load() {
		err = fmt.Errorf("%w (no data for %v): %v", ErrIdle, s.idle, err)
	}
	return n, err
}

// Close releases the stream.
func (s *MediaStream) Close() error {
	if s.timer != nil {
		s.timer.Stop()
	}
	s.cancel()
	return s.body.Close()
}

// parseContentRange parses "bytes first-last/total" (total may be "*").
func parseContentRange(v string) (first, last, total int64, ok bool) {
	rest, found := strings.CutPrefix(strings.TrimSpace(v), "bytes ")
	if !found {
		return 0, 0, 0, false
	}
	span, size, found := strings.Cut(strings.TrimSpace(rest), "/")
	if !found {
		return 0, 0, 0, false
	}
	a, b, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, 0, false
	}
	var err error
	if first, err = strconv.ParseInt(a, 10, 64); err != nil || first < 0 {
		return 0, 0, 0, false
	}
	if last, err = strconv.ParseInt(b, 10, 64); err != nil || last < first {
		return 0, 0, 0, false
	}
	total = -1
	if size != "*" {
		if total, err = strconv.ParseInt(size, 10, 64); err != nil || total <= last {
			return 0, 0, 0, false
		}
	}
	return first, last, total, true
}

// ---------------------------------------------------------------- plumbing

func (q Query) normalized() Query {
	if q.Fields == nil {
		q.Fields = []string{}
	}
	filters := make([]Filter, len(q.Filters))
	for i, f := range q.Filters {
		if f.Values == nil {
			f.Values = []string{}
		}
		filters[i] = f
	}
	q.Filters = filters
	if q.Sorts == nil {
		q.Sorts = []Sort{}
	}
	return q
}

func (c *Client) decorate(req *http.Request, budget time.Duration) {
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set(BudgetHeader, strconv.FormatInt(budget.Milliseconds(), 10))
	req.Header.Set("User-Agent", c.ua)
}

// call sends a JSON request and decodes a JSON answer into out (when not nil).
func (c *Client) call(ctx context.Context, method, path string, limit time.Duration, in, out any) error {
	resp, cancel, err := c.send(ctx, method, path, limit, in)
	if err != nil {
		return err
	}
	defer cancel()
	defer resp.Body.Close()
	if out == nil {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxJSONBytes)).Decode(out); err != nil {
		return fmt.Errorf("bridge: %s %s: decoding the answer: %w", method, path, err)
	}
	return nil
}

// send performs a request under the endpoint's budget and returns a
// successful (2xx) response; the caller closes its body and calls cancel.
func (c *Client) send(ctx context.Context, method, path string, limit time.Duration, in any) (*http.Response, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("bridge: %s %s: %w", method, path, err)
	}
	budget, err := c.Budget(ctx, limit)
	if err != nil {
		return nil, nil, fmt.Errorf("bridge: %s %s: %w", method, path, err)
	}
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return nil, nil, fmt.Errorf("bridge: %s %s: encoding the request: %w", method, path, err)
		}
		body = bytes.NewReader(data)
	}
	callCtx, cancel := context.WithTimeout(ctx, budget+c.grace)
	req, err := http.NewRequestWithContext(callCtx, method, c.base+path, body)
	if err != nil {
		cancel()
		return nil, nil, fmt.Errorf("bridge: %s %s: %w", method, path, err)
	}
	c.decorate(req, budget)
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
		// Every bridge POST is safe to repeat (lookups, and /loading is a
		// notification). A zero-length idempotency key is not sent but
		// lets the transport retry a request that met a keep-alive
		// connection the core had just closed.
		req.Header["X-Idempotency-Key"] = nil
	}
	resp, err := c.http.Do(req)
	if err != nil {
		cancel()
		return nil, nil, fmt.Errorf("bridge: %s %s: %w", method, trimQuery(path), err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		err := statusError(method, trimQuery(path), resp)
		resp.Body.Close()
		cancel()
		return nil, nil, err
	}
	return resp, cancel, nil
}

func statusError(method, path string, resp *http.Response) error {
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	retry, _ := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After")))
	return &StatusError{Method: method, Path: path, Code: resp.StatusCode, Body: strings.TrimSpace(strings.ToValidUTF8(string(snippet), "?")), RetryAfter: max(retry, 0)}
}

func trimQuery(path string) string {
	p, _, _ := strings.Cut(path, "?")
	return p
}
