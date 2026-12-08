package bridge

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"
)

// Info is GET /info.
type Info struct {
	// LibraryUUID is the database UUID: the second half of every Engine
	// track id ("<number> <uuid>").
	LibraryUUID string `json:"library_uuid"`
	Name        string `json:"name"`
	Version     string `json:"version"`
}

// Playlist is a BridgePlaylist: a node of the tree, children in display order.
type Playlist struct {
	ID       string
	Title    string
	Children []Playlist
}

// UnmarshalJSON accepts the id as a string (the contract) or a number.
func (p *Playlist) UnmarshalJSON(b []byte) error {
	var w struct {
		ID       flexString `json:"id"`
		Title    string     `json:"title"`
		Children []Playlist `json:"children"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*p = Playlist{ID: string(w.ID), Title: w.Title, Children: w.Children}
	return nil
}

// Media locates a track's audio on the core: Path is "C:/hub/<token>.<ext>",
// Size the exact byte count.
type Media struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

// UnmarshalJSON accepts the size as an integer, a float or a numeric string.
func (m *Media) UnmarshalJSON(b []byte) error {
	var w struct {
		Path string `json:"path"`
		Size number `json:"size"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*m = Media{Path: w.Path, Size: w.Size.int64Or(0)}
	return nil
}

// Track is a BridgeTrack. Decoding is lenient so that one odd value never
// fails a whole list: numbers may arrive as floats or numeric strings,
// unparseable dates become the zero time and undecodable artwork is dropped.
type Track struct {
	Number   int64
	Title    string
	Artist   string
	Album    string
	Genre    string
	Comment  string
	Label    string
	Composer string
	Remixer  string
	Filename string
	// Key is Engine's key index 0-23 (Camelot order, 0 = 8B), -1 when unknown.
	Key int
	// Rating is 0-100, 20 per star.
	Rating int
	Year   int
	// Length is in seconds.
	Length int
	// BPM is nil when unknown.
	BPM *float64
	// DateAdded is the zero time when unknown.
	DateAdded time.Time
	// Artwork is the decoded artwork_b64 thumbnail (JPEG), nil when absent.
	Artwork []byte
	// ArtworkID is the handle for GET /artwork/<id>; "" when there is none.
	ArtworkID string
	// Media is set only in /track answers with purpose get_track when audio
	// is available.
	Media *Media
	// Performance is what players wrote back for exactly that audio (get_track
	// answers of a core with write-back; nil: none). PerformanceKnown says the
	// core answered the field at all, so a nil Performance means "none".
	Performance      *Performance
	PerformanceKnown bool
}

// UnmarshalJSON implements the lenient decoding described on Track.
func (t *Track) UnmarshalJSON(b []byte) error {
	var w struct {
		Number     number     `json:"number"`
		Title      string     `json:"title"`
		Artist     string     `json:"artist"`
		Album      string     `json:"album"`
		Genre      string     `json:"genre"`
		Comment    string     `json:"comment"`
		Label      string     `json:"label"`
		Composer   string     `json:"composer"`
		Remixer    string     `json:"remixer"`
		Filename   string     `json:"filename"`
		Key        number     `json:"key"`
		Rating     number     `json:"rating"`
		Year       number     `json:"year"`
		Length     number     `json:"length"`
		BPM        number     `json:"bpm"`
		DateAdded  flexTime   `json:"date_added"`
		ArtworkB64 *string    `json:"artwork_b64"`
		ArtworkID  flexString `json:"artwork_id"`
		Media      *Media     `json:"media"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*t = Track{
		Number:    w.Number.int64Or(0),
		Title:     w.Title,
		Artist:    w.Artist,
		Album:     w.Album,
		Genre:     w.Genre,
		Comment:   w.Comment,
		Label:     w.Label,
		Composer:  w.Composer,
		Remixer:   w.Remixer,
		Filename:  w.Filename,
		Key:       int(w.Key.int64Or(-1)),
		Rating:    int(w.Rating.int64Or(0)),
		Year:      int(w.Year.int64Or(0)),
		Length:    int(w.Length.int64Or(0)),
		DateAdded: time.Time(w.DateAdded),
		ArtworkID: string(w.ArtworkID),
		Media:     w.Media,
	}
	if w.BPM.set && !math.IsNaN(w.BPM.v) && !math.IsInf(w.BPM.v, 0) {
		bpm := w.BPM.v
		t.BPM = &bpm
	}
	if w.ArtworkB64 != nil {
		t.Artwork = decodeBase64(*w.ArtworkB64)
	}
	return nil
}

// Column names used by /search, /filters and sorts.
const (
	ColumnTitle         = "title"
	ColumnArtist        = "artist"
	ColumnAlbum         = "album"
	ColumnLength        = "length"
	ColumnKey           = "key"
	ColumnComment       = "comment"
	ColumnBPM           = "bpm"
	ColumnGenre         = "genre"
	ColumnLabel         = "label"
	ColumnYear          = "year"
	ColumnDateAdded     = "date_added"
	ColumnFilename      = "filename"
	ColumnRating        = "rating"
	ColumnComposer      = "composer"
	ColumnRemixer       = "remixer"
	ColumnPlaylistOrder = "playlist_order"
)

// Query is the body of POST /search and POST /filters.
type Query struct {
	Text    string   `json:"text"`
	Fields  []string `json:"fields"`
	Filters []Filter `json:"filters"`
	Sorts   []Sort   `json:"sorts"`
}

// Filter restricts a column to a set of values (OR within, AND across).
type Filter struct {
	Column string   `json:"column"`
	Values []string `json:"values"`
}

// Sort is one ORDER BY term.
type Sort struct {
	Column string `json:"column"`
	Desc   bool   `json:"desc"`
}

// Filters is the POST /filters answer. BPMs and Keys hold decimal strings
// (rounded BPMs, key indexes; "" for unknown) whether the core sent numbers
// or strings.
type Filters struct {
	Genres  []string
	Artists []string
	Albums  []string
	BPMs    []string
	Keys    []string
}

// UnmarshalJSON accepts every list entry as a string, a number or null ("").
func (f *Filters) UnmarshalJSON(b []byte) error {
	var w struct {
		Genres  []flexString `json:"genres"`
		Artists []flexString `json:"artists"`
		Albums  []flexString `json:"albums"`
		BPMs    []flexString `json:"bpms"`
		Keys    []flexString `json:"keys"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	conv := func(in []flexString) []string {
		if in == nil {
			return nil
		}
		out := make([]string, len(in))
		for i, s := range in {
			out[i] = string(s)
		}
		return out
	}
	*f = Filters{Genres: conv(w.Genres), Artists: conv(w.Artists), Albums: conv(w.Albums), BPMs: conv(w.BPMs), Keys: conv(w.Keys)}
	return nil
}

// Change kinds of GET /changes.
const (
	KindHierarchy = "hierarchy"
	KindContent   = "content"
	KindTracks    = "tracks"
)

// Changes is the GET /changes answer.
type Changes struct {
	Seq     int64
	Changes []Change
}

// UnmarshalJSON accepts seq as any JSON number or numeric string.
func (c *Changes) UnmarshalJSON(b []byte) error {
	var w struct {
		Seq     number   `json:"seq"`
		Changes []Change `json:"changes"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*c = Changes{Seq: w.Seq.int64Or(0), Changes: w.Changes}
	return nil
}

// Change is one entry of a Changes answer.
type Change struct {
	Kind        string
	PlaylistIDs []string
	Numbers     []int64
}

// UnmarshalJSON accepts playlist ids as strings or numbers.
func (c *Change) UnmarshalJSON(b []byte) error {
	var w struct {
		Kind        string       `json:"kind"`
		PlaylistIDs []flexString `json:"playlist_ids"`
		Numbers     []number     `json:"numbers"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*c = Change{Kind: w.Kind}
	for _, id := range w.PlaylistIDs {
		c.PlaylistIDs = append(c.PlaylistIDs, string(id))
	}
	for _, n := range w.Numbers {
		if n.set {
			c.Numbers = append(c.Numbers, n.int64Or(0))
		}
	}
	return nil
}

// ---------------------------------------------------------------- lenient scalars

// number is a JSON number that may also arrive as a numeric string; null
// and "" leave it unset.
type number struct {
	v   float64
	i   int64
	int bool // i holds the exact value
	set bool
}

func (n *number) UnmarshalJSON(b []byte) error {
	s := string(bytes.TrimSpace(b))
	if s == "null" {
		*n = number{}
		return nil
	}
	if strings.HasPrefix(s, `"`) {
		var str string
		if err := json.Unmarshal(b, &str); err != nil {
			return err
		}
		s = strings.TrimSpace(str)
		if s == "" {
			*n = number{}
			return nil
		}
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		*n = number{v: float64(i), i: i, int: true, set: true}
		return nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		// Not a number at all (e.g. "abc"): treat as unknown rather than
		// failing the whole answer.
		*n = number{}
		return nil
	}
	*n = number{v: f, set: true}
	return nil
}

// int64Or returns the value rounded to an integer, or def when unset or
// out of range.
func (n number) int64Or(def int64) int64 {
	switch {
	case !n.set:
		return def
	case n.int:
		return n.i
	case math.IsNaN(n.v) || n.v > math.MaxInt64 || n.v < math.MinInt64:
		return def
	}
	return int64(math.Round(n.v))
}

// flexString is a JSON string that may also arrive as a number (rendered
// in decimal) or null ("").
type flexString string

func (s *flexString) UnmarshalJSON(b []byte) error {
	t := bytes.TrimSpace(b)
	switch {
	case bytes.Equal(t, []byte("null")):
		*s = ""
	case len(t) > 0 && t[0] == '"':
		var str string
		if err := json.Unmarshal(t, &str); err != nil {
			return err
		}
		*s = flexString(str)
	default:
		var n number
		if err := n.UnmarshalJSON(t); err != nil || !n.set {
			*s = flexString(t)
			return nil
		}
		if n.int {
			*s = flexString(strconv.FormatInt(n.i, 10))
		} else {
			*s = flexString(strconv.FormatFloat(n.v, 'f', -1, 64))
		}
	}
	return nil
}

// flexTime is an RFC 3339 timestamp; null, "" and anything unparseable
// decode to the zero time. Naive timestamps are taken as UTC; numbers are
// Unix seconds (or milliseconds when implausibly large for seconds).
type flexTime time.Time

var naiveLayouts = []string{"2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999", "2006-01-02"}

func (t *flexTime) UnmarshalJSON(b []byte) error {
	*t = flexTime{}
	s := bytes.TrimSpace(b)
	if bytes.Equal(s, []byte("null")) {
		return nil
	}
	if len(s) > 0 && s[0] != '"' {
		var n number
		if err := n.UnmarshalJSON(s); err == nil && n.set && n.v > 0 {
			sec := n.v
			if sec > 1e11 { // milliseconds
				sec /= 1000
			}
			whole, frac := math.Modf(sec)
			*t = flexTime(time.Unix(int64(whole), int64(frac*1e9)).UTC())
		}
		return nil
	}
	var str string
	if err := json.Unmarshal(s, &str); err != nil {
		return nil
	}
	str = strings.TrimSpace(str)
	if str == "" {
		return nil
	}
	if v, err := time.Parse(time.RFC3339Nano, str); err == nil {
		*t = flexTime(v)
		return nil
	}
	for _, layout := range naiveLayouts {
		if v, err := time.ParseInLocation(layout, str, time.UTC); err == nil {
			*t = flexTime(v)
			return nil
		}
	}
	return nil
}

// decodeBase64 decodes standard or URL-safe base64, padded or not, and
// tolerates a data: URI prefix and embedded whitespace. It returns nil when
// the text is not base64.
func decodeBase64(s string) []byte {
	s = strings.TrimSpace(s)
	if i := strings.Index(s, ";base64,"); strings.HasPrefix(s, "data:") && i >= 0 {
		s = s[i+len(";base64,"):]
	}
	if strings.ContainsAny(s, " \t\r\n") {
		s = strings.Join(strings.Fields(s), "")
	}
	if s == "" {
		return nil
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if out, err := enc.DecodeString(s); err == nil {
			return out
		}
	}
	return nil
}
