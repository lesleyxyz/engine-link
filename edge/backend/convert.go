package backend

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"engine-link/edge/bridge"

	"enginedj-eaas/library"
)

func convertPlaylists(in []bridge.Playlist) []*library.Playlist {
	out := make([]*library.Playlist, 0, len(in))
	for _, p := range in {
		out = append(out, &library.Playlist{
			ID:       p.ID,
			Title:    text(p.Title),
			Type:     library.PlayList,
			Children: convertPlaylists(p.Children),
		})
	}
	return out
}

func (b *Backend) convertTracks(db string, in []bridge.Track) []*library.Track {
	out := make([]*library.Track, 0, len(in))
	for i := range in {
		out = append(out, b.convertTrack(db, &in[i]))
	}
	return out
}

// convertTrack maps a BridgeTrack onto Engine's model. Inline artwork is
// remembered by artwork id, so a later list or search that carries only the
// id gets the thumbnail without asking the core.
func (b *Backend) convertTrack(db string, bt *bridge.Track) *library.Track {
	t := &library.Track{
		ID:        library.TrackID{Number: bt.Number, Database: db},
		Title:     text(bt.Title),
		Artist:    text(bt.Artist),
		Album:     text(bt.Album),
		Genre:     text(bt.Genre),
		Comment:   text(bt.Comment),
		Label:     text(bt.Label),
		Composer:  text(bt.Composer),
		Remixer:   text(bt.Remixer),
		Filename:  text(bt.Filename),
		Key:       toKey(bt.Key),
		Rating:    min(max(bt.Rating, 0), 100),
		Year:      max(bt.Year, 0),
		Length:    max(bt.Length, 0),
		BPM:       toBPM(bt.BPM),
		DateAdded: bt.DateAdded,
		ArtworkID: bt.ArtworkID,
	}
	switch {
	case len(bt.Artwork) > 0:
		t.Artwork = bt.Artwork
		if bt.ArtworkID != "" {
			b.art.put(bt.ArtworkID, bt.Artwork, 0)
			b.artMiss.delete(bt.ArtworkID)
		}
	case bt.ArtworkID != "":
		if data, ok := b.art.get(bt.ArtworkID); ok {
			t.Artwork = data
		}
	}
	return t
}

// toKey maps the bridge key index; anything outside 0-23 is unknown.
func toKey(k int) library.Key {
	if k < 0 || k > 23 {
		return library.NoKey
	}
	return library.Key(k)
}

func toBPM(v *float64) *float64 {
	if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) || *v <= 0 {
		return nil
	}
	bpm := *v
	return &bpm
}

// text makes a string safe for protobuf (which rejects invalid UTF-8 and
// would fail the whole page); the core promises valid UTF-8 anyway.
func text(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "�")
}

func texts(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = text(s)
	}
	return out
}

// columnNames maps library columns onto the bridge's column names.
var columnNames = map[library.Column]string{
	library.ColumnTitle:         bridge.ColumnTitle,
	library.ColumnArtist:        bridge.ColumnArtist,
	library.ColumnAlbum:         bridge.ColumnAlbum,
	library.ColumnBPM:           bridge.ColumnBPM,
	library.ColumnGenre:         bridge.ColumnGenre,
	library.ColumnComment:       bridge.ColumnComment,
	library.ColumnLabel:         bridge.ColumnLabel,
	library.ColumnLength:        bridge.ColumnLength,
	library.ColumnKey:           bridge.ColumnKey,
	library.ColumnRating:        bridge.ColumnRating,
	library.ColumnYear:          bridge.ColumnYear,
	library.ColumnPlaylistOrder: bridge.ColumnPlaylistOrder,
	library.ColumnDateAdded:     bridge.ColumnDateAdded,
	library.ColumnFilename:      bridge.ColumnFilename,
}

// toQuery renders a SearchQuery for /search and /filters. Key filter
// values always reach the core as decimal key indexes ("-1" for unknown),
// the bridge's key format, even when a player sent the Camelot names
// GetSearchFilters listed; other values pass through (BPMs as rounded
// integers, text exactly, "" for an empty field).
func toQuery(q library.SearchQuery) bridge.Query {
	out := bridge.Query{Text: q.Text, Fields: []string{}, Filters: []bridge.Filter{}, Sorts: []bridge.Sort{}}
	for _, f := range q.Fields {
		if name, ok := columnNames[f]; ok {
			out.Fields = append(out.Fields, name)
		}
	}
	for _, f := range q.Filters {
		name, ok := columnNames[f.Column]
		if !ok {
			continue
		}
		values := append([]string{}, f.Values...)
		if f.Column == library.ColumnKey {
			for i, v := range values {
				if k, ok := parseKey(v); ok {
					values[i] = strconv.Itoa(int(k)) // NoKey is -1
				}
			}
		}
		out.Filters = append(out.Filters, bridge.Filter{Column: name, Values: values})
	}
	for _, s := range q.Sorts {
		if name, ok := columnNames[s.Column]; ok {
			out.Sorts = append(out.Sorts, bridge.Sort{Column: name, Desc: s.Descending})
		}
	}
	return out
}

// filterKeys renders the core's key indexes as Engine DJ's GetSearchFilters
// does: Camelot names ("8A") in Camelot order (1A, 1B … 12B), unknown ("")
// first, each once. Camelot names from the core are accepted too.
func filterKeys(in []string) []string {
	if in == nil {
		return nil
	}
	seen := map[library.Key]bool{}
	var keys []library.Key
	for _, v := range in {
		k, ok := parseKey(v)
		if !ok || seen[k] {
			continue
		}
		seen[k] = true
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].CamelotOrder() < keys[j].CamelotOrder() })
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if k == library.NoKey {
			out = append(out, "")
		} else {
			out = append(out, k.Camelot())
		}
	}
	return out
}

func parseKey(v string) (library.Key, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return library.NoKey, true
	}
	if n, err := strconv.Atoi(v); err == nil {
		if n == -1 {
			return library.NoKey, true
		}
		if n >= 0 && n <= 23 {
			return library.Key(n), true
		}
		return 0, false
	}
	return library.KeyFromCamelot(v)
}

// filterBPMs renders BPMs as Engine DJ does: rounded integers in numeric
// order, each once; an unknown BPM contributes nothing (Engine DJ 5.1.0,
// see library.Options).
func filterBPMs(in []string) []string {
	if in == nil {
		return nil
	}
	seen := map[int]bool{}
	var bpms []int
	for _, v := range in {
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			continue // "" (unknown) or garbage
		}
		n := int(f + 0.5) // Engine DJ: CAST(bpm + 0.5 AS int)
		if !seen[n] {
			seen[n] = true
			bpms = append(bpms, n)
		}
	}
	sort.Ints(bpms)
	out := make([]string, 0, len(bpms))
	for _, n := range bpms {
		out = append(out, strconv.Itoa(n))
	}
	return out
}
