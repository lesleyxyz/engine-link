package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"engine-link/edge/internal/fakecore"

	"enginedj-eaas/library"
)

func TestMediaPathValidation(t *testing.T) {
	core, b := setup(t, Options{})
	token := "Qm9ZxP0d1A2b3C4d5E6f7g"
	forbidden := []string{
		"",
		"C:/hub/",
		"C:/hub/.mp3",
		"C:/hub/" + token,                            // no extension
		"C:/hub/" + token + ".",                      // empty extension
		"C:/hub/" + token + ".exe",                   // bad extension
		"C:/hub/" + token + ".MP3",                   // extensions are lower case
		"C:/hub/" + token + ".mp3.mp3",               // double extension
		"C:/hub/" + token + ".mp3 ",                  // trailing space
		"C:/hub/" + token + ".mp3\x00",               // NUL
		"C:/hub/" + token + ".mp3\n",                 // newline ($ must not match before it)
		"C:/hub/" + token + ".mp3/..",                // trailing traversal
		"C:/hub/abc1234.mp3",                         // token too short (7)
		"C:/hub/" + strings.Repeat("a", 65) + ".mp3", // token too long
		"C:/hub/Qm9Zx P0d1A2b3C4d.mp3",               // space in token
		"C:/hub/Qm9Zx.P0d1A2b3C4d.mp3",               // dot in token
		"C:/hub/Qm9Zx%2FP0d1A2b3.mp3",                // escaped slash
		"C:/hub/../../Windows/win.ini.mp3",           // traversal
		"C:/hub/../hub/" + token + ".mp3",            // traversal back in
		"C:/hub/./" + token + ".mp3",
		"C:/hub/sub/" + token + ".mp3", // sub-directory
		"C:/hub//" + token + ".mp3",
		"C:\\hub\\" + token + ".mp3", // backslashes
		"C:/hub\\" + token + ".mp3",
		"c:/hub/" + token + ".mp3", // drive letter case
		"C:/HUB/" + token + ".mp3",
		"D:/hub/" + token + ".mp3", // other drive
		"C:/hubx/" + token + ".mp3",
		"/C:/hub/" + token + ".mp3",   // leading slash
		"<C:/hub/" + token + ".mp3>",  // still wrapped
		"C:/Users/me/Music/track.mp3", // a real file
		"/etc/passwd",
		"C:/hub/" + token + "\u00e9.mp3", // non-ASCII token
	}
	for _, p := range forbidden {
		for _, method := range []string{"HTTP", "GetTrack"} {
			if _, err := b.OpenMedia(caller(method), p); !errors.Is(err, library.ErrForbidden) {
				t.Errorf("%s %q: %v, want ErrForbidden", method, p, err)
			}
		}
	}
	if n := core.Count("/media/"); n != 0 {
		t.Errorf("%d forbidden paths reached the core", n)
	}
	for _, ext := range []string{"mp3", "m4a", "flac", "wav", "aiff", "ogg"} {
		for _, tok := range []string{"abcd_-12", strings.Repeat("Z", 64), token} {
			if got, ok := parseMediaPath("C:/hub/" + tok + "." + ext); !ok || got != tok {
				t.Errorf("%s.%s rejected", tok, ext)
			}
		}
	}
}

func audioFixture(n int) []byte {
	r := rand.New(rand.NewPCG(1, 2))
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(r.Uint32())
	}
	return data
}

func mediaSetup(t *testing.T, opts Options, size int) (*fakecore.Core, *Backend, []byte, string) {
	core, b := setup(t, opts)
	audio := audioFixture(size)
	e := core.AddTrack(fakecore.Track{Number: 4182, Title: "hit", Key: -1}, nil, audio, "flac")
	return core, b, audio, "C:/hub/" + e.Token + ".flac"
}

func ranges(core *fakecore.Core) []string {
	var out []string
	for _, r := range core.Requests() {
		if strings.HasPrefix(r.Path, "/media/") {
			out = append(out, r.Range)
		}
	}
	return out
}

func TestOpenMediaAfterGetTrackFetchesNothing(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 1000)
	ctx := caller("GetTrack")
	tr, err := b.Track(ctx, library.TrackID{Number: 4182, Database: uuid})
	if err != nil || tr.Media.Path != path {
		t.Fatalf("%+v %v", tr, err)
	}
	f, err := b.OpenMedia(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	if f.Size() != int64(len(audio)) {
		t.Fatalf("size %d", f.Size())
	}
	f.Close()
	if n := core.Count("/media/"); n != 0 {
		t.Fatalf("GetTrack's file check made %d /media requests", n)
	}
}

func TestOpenMediaProbesUnknownSize(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 1234)
	f, err := b.OpenMedia(caller("GetTrack"), path)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if f.Size() != int64(len(audio)) {
		t.Fatalf("size %d", f.Size())
	}
	if r := ranges(core); len(r) != 1 || r[0] != "bytes=0-0" {
		t.Fatalf("probe ranges %q", r)
	}
	// The size is remembered.
	f, _ = b.OpenMedia(caller("GetTrack"), path)
	f.Close()
	if n := core.Count("/media/"); n != 1 {
		t.Fatalf("%d /media requests, want 1", n)
	}
	for _, method := range []string{"GetTrack", "HTTP"} {
		if _, err := b.OpenMedia(caller(method), "C:/hub/unknown-token.mp3"); !errors.Is(err, library.ErrNotFound) {
			t.Fatalf("%s unknown token: %v", method, err)
		}
	}
}

func TestMediaReadsByteExact(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 300_000)
	size := int64(len(audio))
	f, err := b.OpenMedia(caller("HTTP"), path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if f.Size() != size {
		t.Fatalf("size %d", f.Size())
	}
	// The download opened its stream at once.
	if r := ranges(core); len(r) != 1 || r[0] != "bytes=0-" {
		t.Fatalf("eager open ranges %q", r)
	}
	read := func(n int) []byte {
		t.Helper()
		buf := make([]byte, n)
		if _, err := io.ReadFull(f, buf); err != nil {
			t.Fatal(err)
		}
		return buf
	}
	seek := func(off int64, whence int, want int64) {
		t.Helper()
		got, err := f.Seek(off, whence)
		if err != nil || got != want {
			t.Fatalf("Seek(%d, %d) = %d, %v; want %d", off, whence, got, err, want)
		}
	}
	if got := read(70_000); !bytes.Equal(got, audio[:70_000]) {
		t.Fatal("head differs")
	}
	seek(0, io.SeekCurrent, 70_000) // no new request
	if got := read(1000); !bytes.Equal(got, audio[70_000:71_000]) {
		t.Fatal("continuation differs")
	}
	seek(250_000, io.SeekStart, 250_000)
	if got := read(10_000); !bytes.Equal(got, audio[250_000:260_000]) {
		t.Fatal("bytes after SeekStart differ")
	}
	seek(-5000, io.SeekCurrent, 255_000)
	if got := read(5000); !bytes.Equal(got, audio[255_000:260_000]) {
		t.Fatal("bytes after a backward SeekCurrent differ")
	}
	seek(-100, io.SeekEnd, size-100)
	rest, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(rest, audio[size-100:]) {
		t.Fatalf("tail: %d bytes, %v", len(rest), err)
	}
	if n, err := f.Read(make([]byte, 10)); n != 0 || err != io.EOF {
		t.Fatalf("read at EOF: %d %v", n, err)
	}
	seek(size+10, io.SeekStart, size+10)
	if n, err := f.Read(make([]byte, 10)); n != 0 || err != io.EOF {
		t.Fatalf("read past EOF: %d %v", n, err)
	}
	if _, err := f.Seek(-1, io.SeekStart); err == nil {
		t.Fatal("negative seek accepted")
	}
	seek(0, io.SeekStart, 0)
	all, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(all, audio) {
		t.Fatalf("full read after rewinding: %d bytes, %v", len(all), err)
	}
	want := []string{"bytes=0-", "bytes=250000-299999", "bytes=255000-299999", "bytes=299900-299999", "bytes=0-299999"}
	if got := ranges(core); strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("ranges %q\nwant   %q", got, want)
	}
	f.Close()
	if _, err := f.Read(make([]byte, 1)); err == nil {
		t.Fatal("read after Close succeeded")
	}
}

func TestMediaProgressiveStream(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 200_000)
	core.SetMedia(fakecore.MediaOptions{Chunk: 8192, Delay: 2 * time.Millisecond})
	f, err := b.OpenMedia(caller("HTTP"), path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(got, audio) {
		t.Fatalf("%d bytes, %v", len(got), err)
	}
	if n := core.Count("/media/"); n != 1 {
		t.Fatalf("%d requests for one progressive stream", n)
	}
}

func TestMediaResumesInterruptedStream(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 150_000)
	core.SetMedia(fakecore.MediaOptions{AbortAt: 50_000, AbortRuns: 2})
	f, err := b.OpenMedia(caller("HTTP"), path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(got, audio) {
		t.Fatalf("%d bytes, %v", len(got), err)
	}
	want := "bytes=0- bytes=50000-149999 bytes=100000-149999"
	if got := strings.Join(ranges(core), " "); got != want {
		t.Fatalf("ranges %q, want %q", got, want)
	}
}

func TestMediaGivesUpOnRepeatedFailures(t *testing.T) {
	core, b, _, path := mediaSetup(t, Options{MediaResumes: 2}, 150_000)
	f, err := b.OpenMedia(caller("HTTP"), path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Every answer from now on breaks before its first byte.
	core.SetMedia(fakecore.MediaOptions{AbortAt: 0, AbortRuns: 100})
	f.Seek(10, io.SeekStart)
	_, err = io.ReadAll(f)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err %v", err)
	}
}

func TestMediaCoreIgnoringRange(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 100_000)
	core.SetMedia(fakecore.MediaOptions{IgnoreRange: true})
	f, err := b.OpenMedia(caller("HTTP"), path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.Seek(12_345, io.SeekStart)
	buf := make([]byte, 1000)
	if _, err := io.ReadFull(f, buf); err != nil || !bytes.Equal(buf, audio[12_345:13_345]) {
		t.Fatalf("%v", err)
	}
}

func TestMediaIdleStream(t *testing.T) {
	core, b, _, path := mediaSetup(t, Options{MediaIdleTimeout: 150 * time.Millisecond, MediaResumes: 1}, 10_000)
	core.SetMedia(fakecore.MediaOptions{Stall: true})
	f, err := b.OpenMedia(caller("HTTP"), path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	began := time.Now()
	if _, err := f.Read(make([]byte, 100)); err == nil {
		t.Fatal("a stalled stream delivered")
	}
	if took := time.Since(began); took > 3*time.Second {
		t.Fatalf("gave up after %v", took)
	}
}

func TestMediaFollowsPlayerCancel(t *testing.T) {
	core, b, _, path := mediaSetup(t, Options{}, 10_000)
	core.SetMedia(fakecore.MediaOptions{Stall: true})
	ctx, cancel := context.WithCancel(caller("HTTP"))
	f, err := b.OpenMedia(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	time.AfterFunc(100*time.Millisecond, cancel)
	began := time.Now()
	if _, err := f.Read(make([]byte, 100)); err == nil || time.Since(began) > 2*time.Second {
		t.Fatalf("%v after %v", err, time.Since(began))
	}
}

// downloadServer serves path the way the EAAS server answers a player's
// download: Content-Length, then io.Copy(w, media).
func downloadServer(t *testing.T, b *Backend, path string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := library.WithCaller(r.Context(), library.Caller{Peer: r.RemoteAddr, Method: "HTTP"})
		media, err := b.OpenMedia(ctx, path)
		if err != nil {
			http.NotFound(w, r)
			return
		}
		defer media.Close()
		w.Header().Set("Content-Length", strconv.FormatInt(media.Size(), 10))
		w.WriteHeader(http.StatusOK)
		io.Copy(w, media)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A slowly growing body (a stream-on-load WAV trickling its padding) reaches
// the player as it arrives, not in buffered bursts.
func TestMediaDownloadTricklesThrough(t *testing.T) {
	core, b, audio, path := mediaSetup(t, Options{}, 3000)
	core.SetMedia(fakecore.MediaOptions{Chunk: 100, Delay: 40 * time.Millisecond})
	srv := downloadServer(t, b, path)
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.ContentLength != int64(len(audio)) {
		t.Fatalf("Content-Length %d", resp.ContentLength)
	}
	began := time.Now()
	first := make([]byte, 100)
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatal(err)
	}
	// All of it takes about 30 x 40 ms; buffered, the first bytes would come last.
	if took := time.Since(began); took > 600*time.Millisecond {
		t.Fatalf("the first 100 bytes took %v", took)
	}
	rest, err := io.ReadAll(resp.Body)
	if err != nil || !bytes.Equal(append(first, rest...), audio) {
		t.Fatalf("%d bytes, %v", len(first)+len(rest), err)
	}
}

// A stream the core aborts (and then refuses) ends the player's download as
// a broken connection short of Content-Length, never as a complete body.
func TestMediaDownloadAbortBreaksTheConnection(t *testing.T) {
	core, b, _, path := mediaSetup(t, Options{MediaResumes: 1}, 50_000)
	core.SetMedia(fakecore.MediaOptions{AbortAt: 10_000, AbortRuns: 1})
	srv := downloadServer(t, b, path)
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	core.ForceStatus("/media/", http.StatusNotFound) // the failed fill is gone
	got, err := io.ReadAll(resp.Body)
	if err == nil {
		t.Fatalf("a clean end after %d of 50000 bytes", len(got))
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Logf("read error: %v", err)
	}
	if len(got) >= 50_000 {
		t.Fatalf("%d bytes", len(got))
	}
}
