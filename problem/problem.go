// Package problem writes RFC 9457 problem details responses.
package problem

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// ContentType is the media type for RFC 9457 problem details.
const ContentType = "application/problem+json"

// Stable problem type URIs.
const (
	TypeBadRequest       = "urn:framework:problem:bad-request"
	TypeUnauthorized     = "urn:framework:problem:unauthorized"
	TypeForbidden        = "urn:framework:problem:forbidden"
	TypeNotFound         = "urn:framework:problem:not-found"
	TypeMethodNotAllowed = "urn:framework:problem:method-not-allowed"
	TypeValidation       = "urn:framework:problem:validation"
	TypeConflict         = "urn:framework:problem:conflict"
	TypePayloadTooLarge  = "urn:framework:problem:payload-too-large"
	TypeRateLimited      = "urn:framework:problem:rate-limited"
	TypeTimeout          = "urn:framework:problem:timeout"
	TypeInternal         = "urn:framework:problem:internal"
)

// FieldError points at one invalid request field.
type FieldError struct {
	Pointer string `json:"pointer"`
	Detail  string `json:"detail"`
}

// Problem is an RFC 9457 problem details document.
type Problem struct {
	Type     string       `json:"type"`
	Title    string       `json:"title"`
	Status   int          `json:"status"`
	Detail   string       `json:"detail,omitempty"`
	Instance string       `json:"instance,omitempty"`
	Errors   []FieldError `json:"errors,omitempty"`
}

// New builds a problem with the standard title for status.
func New(status int, detail string) Problem {
	title := http.StatusText(status)
	if title == "" {
		title = fmt.Sprintf("HTTP %d", status)
	}
	return Problem{
		Type:   typeURI(status),
		Title:  title,
		Status: status,
		Detail: detail,
	}
}

// NewValidation builds a 422 problem with field pointers.
func NewValidation(detail string, fields ...FieldError) Problem {
	p := New(http.StatusUnprocessableEntity, detail)
	p.Errors = fields
	return p
}

func typeURI(status int) string {
	switch status {
	case http.StatusBadRequest:
		return TypeBadRequest
	case http.StatusUnauthorized:
		return TypeUnauthorized
	case http.StatusForbidden:
		return TypeForbidden
	case http.StatusNotFound:
		return TypeNotFound
	case http.StatusMethodNotAllowed:
		return TypeMethodNotAllowed
	case http.StatusConflict:
		return TypeConflict
	case http.StatusUnprocessableEntity:
		return TypeValidation
	case http.StatusRequestEntityTooLarge:
		return TypePayloadTooLarge
	case http.StatusTooManyRequests:
		return TypeRateLimited
	case http.StatusGatewayTimeout:
		return TypeTimeout
	case http.StatusInternalServerError:
		return TypeInternal
	default:
		return fmt.Sprintf("urn:framework:problem:status-%d", status)
	}
}

// Write writes one problem response. It returns false without writing when the
// response has already started.
func Write(w http.ResponseWriter, p Problem) bool {
	if p.Status == 0 {
		p.Status = http.StatusInternalServerError
	}
	if p.Title == "" {
		p.Title = http.StatusText(p.Status)
		if p.Title == "" {
			p.Title = fmt.Sprintf("HTTP %d", p.Status)
		}
	}
	if p.Type == "" {
		p.Type = typeURI(p.Status)
	}
	if started(w) {
		return false
	}
	body, err := json.Marshal(p)
	if err != nil {
		http.Error(w, http.StatusText(p.Status), p.Status)
		return true
	}
	w.Header().Set("Content-Type", ContentType)
	w.WriteHeader(p.Status)
	_, _ = w.Write(body)
	return true
}

func started(w http.ResponseWriter) bool {
	if reporter, ok := w.(interface{ Written() bool }); ok {
		return reporter.Written()
	}
	return false
}

// Track wraps w so Write can detect whether a response has already started.
func Track(w http.ResponseWriter) http.ResponseWriter {
	return &trackedWriter{ResponseWriter: w}
}

type trackedWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *trackedWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *trackedWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}

func (w *trackedWriter) Written() bool {
	return w.wroteHeader
}

func (w *trackedWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *trackedWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}
