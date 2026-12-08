package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"time"

	"engine-link/edge/bridge"

	"enginedj-eaas/library"
)

// mediaPathPattern is the only media path the edge announces and accepts:
// C:/hub/<token>.<ext>, the token being a database key on the core side.
var mediaPathPattern = regexp.MustCompile(`^C:/hub/([A-Za-z0-9_-]{8,64})\.(?:mp3|m4a|flac|wav|aiff|ogg)$`)

// parseMediaPath returns the token of a valid media path.
func parseMediaPath(path string) (string, bool) {
	m := mediaPathPattern.FindStringSubmatch(path)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// OpenMedia opens "C:/hub/<token>.<ext>" as a reader over GET
// /media/<token>; any other path is ErrForbidden and never reaches the
// core. For a player's download (caller "HTTP") the stream is opened at
// once, so an unknown token is a 404 before the server sends a header.
// Otherwise (GetTrack checking the file) nothing is fetched when the size
// is known from the /track answer, and a one-byte Range probe asks for it
// when it is not.
func (b *Backend) OpenMedia(ctx context.Context, path string) (library.MediaFile, error) {
	token, ok := parseMediaPath(path)
	if !ok {
		return nil, library.ErrForbidden
	}
	f := &mediaFile{b: b, ctx: ctx, token: token, size: -1, opened: time.Now()}
	if size, ok := b.sizes.get(token); ok && size > 0 {
		f.size = size
	}
	if caller, _ := library.CallerFrom(ctx); caller.Method == "HTTP" {
		if err := f.open(); err != nil {
			return nil, b.mediaError(ctx, token, err)
		}
		return f, nil
	}
	if f.size <= 0 {
		size, err := b.probe(ctx, token)
		if err != nil {
			return nil, b.mediaError(ctx, token, err)
		}
		f.size = size
		b.sizes.put(token, size, sizeTTL)
	}
	return f, nil
}

// probe learns a media size with "Range: bytes=0-0".
func (b *Backend) probe(ctx context.Context, token string) (int64, error) {
	s, err := b.core.Media(ctx, token, 0, 0, b.opts.MediaIdleTimeout)
	if err != nil {
		return 0, err
	}
	s.Close()
	if s.Total <= 0 {
		return 0, fmt.Errorf("backend: media %s: the core did not tell its size: %w", token, library.ErrNotFound)
	}
	return s.Total, nil
}

func (b *Backend) mediaError(ctx context.Context, token string, err error) error {
	if errors.Is(err, bridge.ErrNotFound) || errors.Is(err, library.ErrNotFound) {
		b.sizes.delete(token)
		return fmt.Errorf("%w (%v)", library.ErrNotFound, err)
	}
	if ctx.Err() == nil {
		caller, _ := library.CallerFrom(ctx)
		b.log.Warn("could not open media", "token", token, "rpc", caller.Method, "peer", caller.Peer, "err", err)
	}
	return err
}

// mediaFile is a library.MediaFile over GET /media/<token>: reads take
// bytes from one Range request (pos to the end), a Seek elsewhere starts a
// new one on the next Read, and a stream that ends early or breaks (a
// progressive stream from an acquisition in progress, a restarted
// connection) is resumed from the current position with a new Range
// request. Not safe for concurrent use, like *os.File's Read and Seek.
type mediaFile struct {
	b      *Backend
	ctx    context.Context
	token  string
	size   int64 // -1 until known
	pos    int64 // logical position
	opened time.Time

	stream    *bridge.MediaStream
	streamPos int64 // offset of the next byte stream yields
	started   bool  // a stream was opened once (its size was checked)
	failures  int   // consecutive failed attempts without progress
	closed    bool
}

func (f *mediaFile) Size() int64        { return f.size }
func (f *mediaFile) ModTime() time.Time { return f.opened }

// open starts a Range request at f.pos.
func (f *mediaFile) open() error {
	end := int64(-1)
	if f.size > 0 {
		end = f.size - 1
	}
	s, err := f.b.core.Media(f.ctx, f.token, f.pos, end, f.b.opts.MediaIdleTimeout)
	if err != nil {
		return err
	}
	switch {
	case s.Total > 0 && f.size > 0 && s.Total != f.size && f.started:
		s.Close()
		return fmt.Errorf("backend: media %s changed size from %d to %d bytes", f.token, f.size, s.Total)
	case s.Total > 0:
		f.size = s.Total // the first answer is authoritative
	case f.size <= 0:
		s.Close()
		return fmt.Errorf("backend: media %s: the core did not tell its size: %w", f.token, library.ErrNotFound)
	}
	if s.Status == 200 && f.pos > 0 {
		// The core ignored the range: skip to the position.
		if _, err := io.CopyN(io.Discard, s, f.pos); err != nil {
			s.Close()
			return fmt.Errorf("backend: media %s: skipping to %d: %w", f.token, f.pos, err)
		}
	}
	f.stream, f.streamPos, f.started = s, f.pos, true
	f.b.sizes.put(f.token, f.size, sizeTTL)
	return nil
}

func (f *mediaFile) dropStream() {
	if f.stream != nil {
		f.stream.Close()
		f.stream = nil
	}
}

func (f *mediaFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	if f.pos >= f.size {
		return 0, io.EOF
	}
	if left := f.size - f.pos; int64(len(p)) > left {
		p = p[:left]
	}
	for {
		if f.stream == nil || f.streamPos != f.pos {
			f.dropStream()
			if err := f.open(); err != nil {
				if !resumable(f.ctx, err) || !f.backoff(err) {
					return 0, err
				}
				continue
			}
		}
		n, err := f.stream.Read(p)
		f.pos += int64(n)
		f.streamPos += int64(n)
		if n > 0 {
			f.failures = 0
			if err != nil {
				f.dropStream() // the next Read resumes or reports EOF
			}
			return n, nil
		}
		if err == nil {
			continue
		}
		f.dropStream()
		if f.pos >= f.size {
			return 0, io.EOF
		}
		if errors.Is(err, io.EOF) {
			err = fmt.Errorf("backend: media %s ended at byte %d of %d: %w", f.token, f.pos, f.size, io.ErrUnexpectedEOF)
		}
		if !resumable(f.ctx, err) || !f.backoff(err) {
			return 0, err
		}
	}
}

// resumable reports whether a failed open or read may be retried: not when
// the caller is gone or the core answered with an error status.
func resumable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var status *bridge.StatusError
	return !errors.As(err, &status) && !errors.Is(err, library.ErrNotFound)
}

// backoff counts a failure and waits before the next attempt; false when
// the attempts are spent or the caller gave up.
func (f *mediaFile) backoff(err error) bool {
	if f.failures >= f.b.opts.MediaResumes {
		return false
	}
	f.failures++
	f.b.log.Debug("media stream interrupted; resuming", "token", f.token, "at", f.pos, "size", f.size, "attempt", f.failures, "err", err)
	t := time.NewTimer(time.Duration(f.failures) * 100 * time.Millisecond)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-f.ctx.Done():
		return false
	}
}

// WriteTo copies the rest of the file to w, flushing w after every write
// when it is an http.Flusher. The EAAS server copies a player's download
// with io.Copy(w, media), which uses this: without the flushes, Go's HTTP
// server would hold up to several KB in its buffers, and a stream-on-load
// download trickling 1.5 KB/s would reach the player in bursts seconds
// apart (libcurl gives up below 1,000 bytes/s for 10 s). An error from Read
// (an aborted stream) is returned as it is, so the server ends the
// connection short of its Content-Length rather than completing the body.
func (f *mediaFile) WriteTo(w io.Writer) (int64, error) {
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 64*1024)
	var total int64
	for {
		n, err := f.Read(buf)
		if n > 0 {
			m, werr := w.Write(buf[:n])
			total += int64(m)
			if werr != nil {
				return total, werr
			}
			if m != n {
				return total, io.ErrShortWrite
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if errors.Is(err, io.EOF) {
			return total, nil
		}
		if err != nil {
			return total, err
		}
	}
}

func (f *mediaFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, os.ErrClosed
	}
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = f.pos + offset
	case io.SeekEnd:
		abs = f.size + offset
	default:
		return 0, fmt.Errorf("backend: media seek: invalid whence %d", whence)
	}
	if abs < 0 {
		return 0, fmt.Errorf("backend: media seek: negative position %d", abs)
	}
	if abs != f.pos {
		f.pos = abs
		f.failures = 0
		if f.stream != nil && f.streamPos != abs {
			f.dropStream()
		}
	}
	return abs, nil
}

func (f *mediaFile) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	f.dropStream()
	return nil
}
