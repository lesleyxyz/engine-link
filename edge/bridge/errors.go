package bridge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
)

// Sentinel errors a *StatusError unwraps to, by HTTP status.
var (
	ErrBadRequest   = errors.New("bridge: bad request")  // 400: malformed request
	ErrUnauthorized = errors.New("bridge: unauthorized") // 401: wrong or missing token
	ErrNotFound     = errors.New("bridge: not found")    // 404: unknown track, token or artwork
	ErrCore         = errors.New("bridge: core error")   // 5xx: a bug in the core
	// ErrNotReady: 503 with Retry-After, the core is still making it (an
	// artwork thumbnail being fetched); ask again later, it is no miss.
	ErrNotReady = errors.New("bridge: not ready yet")
	ErrStatus   = errors.New("bridge: unexpected status")

	// ErrNoBudget means the caller's deadline leaves no time for a call; no
	// request was sent. It wraps context.DeadlineExceeded.
	ErrNoBudget = fmt.Errorf("bridge: no time left before the caller's deadline: %w", context.DeadlineExceeded)

	// ErrIdle means a media stream delivered no bytes for the idle timeout.
	ErrIdle = errors.New("bridge: media stream idle")
)

// StatusError is a non-success answer of the core.
type StatusError struct {
	Method string
	Path   string
	Code   int
	Body   string // the beginning of the response body, for logs
	// RetryAfter is the response's Retry-After in seconds (0: none).
	RetryAfter int
}

func (e *StatusError) Error() string {
	msg := fmt.Sprintf("bridge: %s %s: %d %s", e.Method, e.Path, e.Code, http.StatusText(e.Code))
	if e.Body != "" {
		msg += ": " + e.Body
	}
	return msg
}

// Unwrap maps the status onto the sentinel errors.
func (e *StatusError) Unwrap() error {
	switch {
	case e.Code == http.StatusBadRequest:
		return ErrBadRequest
	case e.Code == http.StatusUnauthorized:
		return ErrUnauthorized
	case e.Code == http.StatusNotFound:
		return ErrNotFound
	case e.Code == http.StatusServiceUnavailable && e.RetryAfter > 0:
		return ErrNotReady
	case e.Code >= 500:
		return ErrCore
	}
	return ErrStatus
}
