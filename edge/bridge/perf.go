package bridge

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/url"
	"strconv"
)

// Performance is a BridgePerformance: what a load of one audio serves
// (docs/bridge-api.md, "Write-back"). Blobs are Engine's database formats
// (enginedj-eaas perfdata), nil when not served; decoding is lenient, a
// blob that is not base64 is dropped.
type Performance struct {
	Version           int64
	Complete          bool // the grid and waveforms are the player's real analysis
	BeatGrid          []byte
	Overview          []byte
	OverviewRGB       []byte
	QuickCues         []byte
	Loops             []byte
	ActiveOnLoadLoops int64
	BPM               *float64 // the committed analysed tempo
	Key               int      // the committed analysed key index, -1 when none
}

// UnmarshalJSON implements the lenient decoding described on Performance.
func (p *Performance) UnmarshalJSON(b []byte) error {
	var w struct {
		Version     number `json:"version"`
		Complete    bool   `json:"complete"`
		BeatGrid    string `json:"beat_grid_b64"`
		Overview    string `json:"overview_b64"`
		OverviewRGB string `json:"overview_rgb_b64"`
		QuickCues   string `json:"quick_cues_b64"`
		Loops       string `json:"loops_b64"`
		Active      number `json:"active_on_load_loops"`
		BPM         number `json:"bpm"`
		Key         number `json:"key"`
	}
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*p = Performance{
		Version:           w.Version.int64Or(0),
		Complete:          w.Complete,
		BeatGrid:          decodeBase64(w.BeatGrid),
		Overview:          decodeBase64(w.Overview),
		OverviewRGB:       decodeBase64(w.OverviewRGB),
		QuickCues:         decodeBase64(w.QuickCues),
		Loops:             decodeBase64(w.Loops),
		ActiveOnLoadLoops: w.Active.int64Or(0),
		Key:               int(w.Key.int64Or(-1)),
	}
	if v := w.BPM.v; w.BPM.set && v > 0 && !math.IsInf(v, 0) && !math.IsNaN(v) {
		p.BPM = &v
	}
	return nil
}

// PerfSummary is what the edge decoded from a write's blobs.
type PerfSummary struct {
	SampleRate    float64 `json:"sample_rate,omitempty"`
	SampleCount   float64 `json:"sample_count,omitempty"`
	GridBPM       float64 `json:"grid_bpm,omitempty"`
	CuesSet       int     `json:"cues_set"`
	LoopsSet      int     `json:"loops_set"`
	MainCueManual bool    `json:"main_cue_manual"`
}

// PerfWrite is the body of PUT /perf/<n>: one TrackPerformanceData a
// player wrote, blobs as received (encoding/json sends []byte as standard
// base64; empty blobs are left out).
type PerfWrite struct {
	Token             string      `json:"token,omitempty"` // the media token that player got
	Peer              string      `json:"peer,omitempty"`
	BeatGrid          []byte      `json:"beat_grid_b64,omitempty"`
	Overview          []byte      `json:"overview_b64,omitempty"`
	OverviewRGB       []byte      `json:"overview_rgb_b64,omitempty"`
	QuickCues         []byte      `json:"quick_cues_b64,omitempty"`
	Loops             []byte      `json:"loops_b64,omitempty"`
	ActiveOnLoadLoops int64       `json:"active_on_load_loops"`
	Decoded           PerfSummary `json:"decoded"`
}

// PerfWriteResult is the answer to PUT /perf/<n>.
type PerfWriteResult struct {
	AudioID  string `json:"audio_id"`
	Version  int64  `json:"version"`
	Complete bool   `json:"complete"`
	Applied  string `json:"applied"`
}

// AnalysisWrite is the body of PUT /analysis/<n>: the tempo (nil or <= 0:
// none) and key index (nil: none; -1 is "no key") a player analysed.
type AnalysisWrite struct {
	Token string   `json:"token,omitempty"`
	Peer  string   `json:"peer,omitempty"`
	BPM   *float64 `json:"bpm"`
	Key   *int     `json:"key"`
}

// AnalysisWriteResult is the answer to PUT /analysis/<n>.
type AnalysisWriteResult struct {
	AudioID   string `json:"audio_id"`
	Version   int64  `json:"version"`
	Committed bool   `json:"committed"`
	Changed   bool   `json:"changed"`
}

func perfPath(prefix string, number int64) string {
	return prefix + strconv.FormatInt(number, 10)
}

// PutPerformance calls PUT /perf/<n>. Unknown numbers fail with ErrNotFound.
func (c *Client) PutPerformance(ctx context.Context, number int64, w PerfWrite) (PerfWriteResult, error) {
	var out PerfWriteResult
	err := c.call(ctx, http.MethodPut, perfPath("/perf/", number), c.caps.PerfWrite, w, &out)
	return out, err
}

// PutAnalysis calls PUT /analysis/<n>. Unknown numbers fail with ErrNotFound.
func (c *Client) PutAnalysis(ctx context.Context, number int64, w AnalysisWrite) (AnalysisWriteResult, error) {
	var out AnalysisWriteResult
	err := c.call(ctx, http.MethodPut, perfPath("/analysis/", number), c.caps.PerfWrite, w, &out)
	return out, err
}

// Performance calls GET /perf/<n>?token=<t>: what a load of the audio the
// token names serves ("" = the track's latest write); nil when nothing.
func (c *Client) Performance(ctx context.Context, number int64, token string) (*Performance, error) {
	path := perfPath("/perf/", number)
	if token != "" {
		path += "?token=" + url.QueryEscape(token)
	}
	var out struct {
		Performance *Performance `json:"performance"`
	}
	if err := c.call(ctx, http.MethodGet, path, c.caps.PerfRead, nil, &out); err != nil {
		return nil, err
	}
	return out.Performance, nil
}
