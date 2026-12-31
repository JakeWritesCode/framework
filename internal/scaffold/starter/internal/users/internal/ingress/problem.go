package ingress

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/domain"
	"github.com/JakeWritesCode/framework/problem"
)

func classifyError(err error) problem.Problem {
	var validationErr *domain.ValidationError
	if errors.As(err, &validationErr) {
		fields := make([]problem.FieldError, 0, len(validationErr.Fields))
		for _, field := range validationErr.Fields {
			fields = append(fields, problem.FieldError{
				Pointer: field.Pointer,
				Detail:  field.Detail,
			})
		}
		return problem.NewValidation("The request violates profile rules.", fields...)
	}
	switch {
	case errors.Is(err, identity.ErrNoActor):
		return problem.New(http.StatusUnauthorized, "Authentication is required.")
	case errors.Is(err, context.DeadlineExceeded):
		return problem.New(http.StatusGatewayTimeout, "The request timed out.")
	case errors.Is(err, domain.ErrDeletionDenied):
		return problem.New(http.StatusForbidden, "Account deletion is not allowed.")
	case errors.Is(err, domain.ErrConflict):
		return problem.New(http.StatusConflict, "The profile could not be updated because of a conflict.")
	case errors.Is(err, domain.ErrExportNotFound):
		return problem.New(http.StatusNotFound, "The export was not found.")
	case errors.Is(err, domain.ErrProfileNotFound):
		return problem.New(http.StatusNotFound, "The profile was not found.")
	default:
		return problem.New(http.StatusInternalServerError, "An unexpected error occurred.")
	}
}

func (h *HTTP) writeError(w http.ResponseWriter, r *http.Request, err error) {
	h.writeProblem(w, r, classifyError(err))
}

func (h *HTTP) writeProblem(w http.ResponseWriter, r *http.Request, p problem.Problem) {
	if p.Status == http.StatusUnauthorized && w.Header().Get("WWW-Authenticate") == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	problem.Write(w, p)
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (h *HTTP) writeValidationError(w http.ResponseWriter, r *http.Request, status int, err error) {
	if isTimeoutError(err) {
		h.writeProblem(w, r, problem.New(http.StatusGatewayTimeout, "The request timed out."))
		return
	}
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		h.writeProblem(w, r, problem.New(http.StatusRequestEntityTooLarge, "The request body is too large."))
		return
	}
	var scopeErr *identity.ScopeError
	if errors.As(err, &scopeErr) {
		challenge := `Bearer error="insufficient_scope"`
		if len(scopeErr.Required) > 0 {
			challenge += `, scope="` + strings.Join(scopeErr.Required, " ") + `"`
		}
		w.Header().Set("WWW-Authenticate", challenge)
		h.writeProblem(w, r, problem.New(http.StatusForbidden, "The access token lacks the required scope."))
		return
	}
	if errors.Is(err, identity.ErrInsufficientScope) {
		w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope"`)
		h.writeProblem(w, r, problem.New(http.StatusForbidden, "The access token lacks the required scope."))
		return
	}
	switch status {
	case http.StatusUnauthorized:
		h.writeProblem(w, r, problem.New(http.StatusUnauthorized, "Authentication is required."))
	case http.StatusNotFound:
		h.writeProblem(w, r, problem.New(http.StatusNotFound, "The requested resource was not found."))
	case http.StatusMethodNotAllowed:
		h.writeProblem(w, r, problem.New(http.StatusMethodNotAllowed, "The request method is not allowed."))
	case http.StatusRequestEntityTooLarge:
		h.writeProblem(w, r, problem.New(http.StatusRequestEntityTooLarge, "The request body is too large."))
	case http.StatusInternalServerError:
		h.writeProblem(w, r, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
	default:
		h.writeProblem(w, r, problem.New(http.StatusBadRequest, "The request is invalid."))
	}
}

func (h *HTTP) writeBadRequest(w http.ResponseWriter, r *http.Request, err error) {
	if isTimeoutError(err) {
		h.writeProblem(w, r, problem.New(http.StatusGatewayTimeout, "The request timed out."))
		return
	}
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		h.writeProblem(w, r, problem.New(http.StatusRequestEntityTooLarge, "The request body is too large."))
		return
	}
	h.writeProblem(w, r, problem.New(http.StatusBadRequest, "The request is invalid."))
}

func trackResponse(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(problem.Track(w), r)
	})
}
