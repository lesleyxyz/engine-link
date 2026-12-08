package backend

import (
	"context"
	"encoding/base64"
	"net/http"
	"testing"

	"engine-link/edge/bridge"
	"engine-link/edge/internal/fakecore"

	"enginedj-eaas/library"
	"enginedj-eaas/perfdata"
)

// TestPerformanceDataNeverFailsALoad: on a player's GetTrack, a core that
// fails or stored blobs Engine would refuse give nil, nil (the track loads
// and the player analyses it); for the server's re-reads after a write the
// same failure is an error, so no empty record is sent to other players.
func TestPerformanceDataNeverFailsALoad(t *testing.T) {
	core, b := setup(t, Options{WriteBack: true})
	core.AddTrack(fakecore.Track{Number: 7, Title: "t", Key: -1}, nil, []byte("audio"), "m4a")
	id := library.TrackID{Number: 7, Database: uuid}
	if _, err := b.Info(context.Background()); err != nil {
		t.Fatal(err)
	}

	core.ForceStatus("/perf/", http.StatusInternalServerError)
	if pd, err := b.PerformanceData(caller("GetTrack"), id); pd != nil || err != nil {
		t.Fatalf("GetTrack with a failing core: %v, %v", pd, err)
	}
	if _, err := b.PerformanceData(caller("PutEvents"), id); err == nil {
		t.Fatal("a re-read after a write with a failing core must fail")
	}

	// A cue blob of nine slots and a grid without an overview: not served;
	// the loops are fine and are.
	core.ForceStatus("/perf/", 0)
	nine := perfdata.EmptyQuickCues(9).Encode()
	loops := perfdata.EncodeLoops(perfdata.EmptyLoops(8))
	grid := perfdata.NewConstantBeatGrid(44100, 44100*60, 128, 0).Encode()
	_, err := WriteBack{b}.core.PutPerformance(context.Background(), 7, bridge.PerfWrite{
		BeatGrid: grid, QuickCues: nine, Loops: loops, Overview: perfdata.Compress(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := core.Performance(7).Write["quick_cues_b64"].(string); !ok {
		t.Fatalf("fake core record %v", core.Performance(7).Write)
	}
	pd, err := b.PerformanceData(caller("GetTrack"), id)
	if err != nil || pd == nil {
		t.Fatalf("%v, %v", pd, err)
	}
	if pd.QuickCues != nil || pd.BeatGrid != nil || pd.OverviewWaveform != nil {
		t.Errorf("served blobs Engine refuses: cues %d, grid %d, overview %d bytes", len(pd.QuickCues), len(pd.BeatGrid), len(pd.OverviewWaveform))
	}
	if base64.StdEncoding.EncodeToString(pd.Loops) != base64.StdEncoding.EncodeToString(loops) {
		t.Error("valid loops not served")
	}
}
