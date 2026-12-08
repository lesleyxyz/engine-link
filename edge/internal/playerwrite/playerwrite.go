// Package playerwrite builds the PutEvents an SC LIVE 4 sends after it
// analysed a track (enginedj-eaas PROTOCOL 11.6 and 16.6), for tests and
// hub-probe: a performance event with all eight cue and loop slots and a
// main cue, then a metadata event with the tempo and key index. The
// provisional pass has a 120 BPM grid from sample 0 and empty waveforms
// (00000000); the real pass the analysed grid and full overviews.
package playerwrite

import (
	"strconv"

	"google.golang.org/protobuf/proto"

	enginelibraryv1 "enginedj-eaas/gen/enginelibrary/v1"
	"enginedj-eaas/perfdata"
)

// SampleRate of the generated grids and waveforms.
const SampleRate = 44100.0

// Pass is one analysis pass of a player.
type Pass struct {
	Placeholder bool    // the provisional pass: 120 BPM from sample 0, empty waveforms
	BPM         float64 // the real pass's tempo (the grid and the metadata)
	Key         int     // Engine key index written with the metadata
	Seconds     float64 // the track's length
	CueSample   float64 // hot cue 1 at this sample; < 0: none
	LoopIn      float64 // saved loop 3 from LoopIn to LoopOut; < 0: none
	LoopOut     float64
}

// Grid is the beat grid blob of a pass.
func (p Pass) Grid() []byte {
	count := p.Seconds * SampleRate
	if p.Placeholder {
		return perfdata.NewConstantBeatGrid(SampleRate, count, 120, 0).Encode()
	}
	return perfdata.NewConstantBeatGrid(SampleRate, count, p.BPM, SampleRate/10).Encode()
}

// Overview is the overview waveform blob of a pass (00000000 for the
// provisional one).
func (p Pass) Overview() []byte {
	if p.Placeholder {
		return perfdata.Compress(nil)
	}
	entries := make([][3]byte, 1024)
	for i := range entries {
		entries[i] = [3]byte{byte(i % 200), byte(i * 7 % 180), byte(i * 13 % 160)}
	}
	return perfdata.NewOverviewWaveform(p.Seconds*SampleRate, entries).Encode()
}

// Performance is the track_performance_data_changed event of a pass.
func (p Pass) Performance(trackID string) *enginelibraryv1.Event {
	cues := map[uint32]*enginelibraryv1.QuickCue{}
	loops := map[uint32]*enginelibraryv1.Loop{}
	for slot := range uint32(8) {
		cues[slot] = &enginelibraryv1.QuickCue{Position: -1, Color: &enginelibraryv1.Color{}}
		loops[slot] = &enginelibraryv1.Loop{LoopIn: proto.Float64(-1), LoopOut: proto.Float64(-1), Color: &enginelibraryv1.Color{}}
	}
	if p.CueSample >= 0 {
		cues[0] = &enginelibraryv1.QuickCue{Name: "Drop", Position: p.CueSample, Color: &enginelibraryv1.Color{R: 255, G: 40, B: 0, A: 255}}
	}
	if p.LoopIn >= 0 && p.LoopOut > p.LoopIn {
		loops[2] = &enginelibraryv1.Loop{Name: "Break", LoopIn: proto.Float64(p.LoopIn), LoopOut: proto.Float64(p.LoopOut),
			Color: &enginelibraryv1.Color{G: 200, B: 255, A: 255}}
	}
	ov := p.Overview()
	pd := &enginelibraryv1.TrackPerformanceData{
		Id: trackID, BeatGrid: p.Grid(), OverviewWaveform: ov, OverviewWaveformRgb: ov,
		QuickCues: cues, Loops: loops,
		MainCue: &enginelibraryv1.MainCue{Position: SampleRate / 10, InitialPosition: SampleRate / 10},
	}
	return &enginelibraryv1.Event{Data: &enginelibraryv1.Event_TrackPerformanceDataChanged{
		TrackPerformanceDataChanged: &enginelibraryv1.EventTrackPerformanceDataChanged{
			TrackPerformanceData: []*enginelibraryv1.TrackPerformanceData{pd}}}}
}

// Metadata is the track_metadata_changed event of a pass (the provisional
// pass writes 120).
func (p Pass) Metadata(trackID string) *enginelibraryv1.Event {
	bpm := p.BPM
	if p.Placeholder {
		bpm = 120
	}
	md := &enginelibraryv1.TrackMetadata{Id: trackID, Bpm: proto.Float64(bpm), Key: strconv.Itoa(p.Key)}
	return &enginelibraryv1.Event{Data: &enginelibraryv1.Event_TrackMetadataChanged{
		TrackMetadataChanged: &enginelibraryv1.EventTrackMetadataChanged{TrackMetadata: []*enginelibraryv1.TrackMetadata{md}}}}
}
