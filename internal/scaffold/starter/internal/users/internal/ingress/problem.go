package ingress

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/problem"
)

func classifyError(err error) problem.Problem {
	switch {
	case errors.Is(err, identity.ErrNoActor):
		return problem.New(http.StatusUnauthorized, "Authentication is required.")
	case errors.Is(err, domain.ErrProfileNotFound):
		return problem.New(http.StatusNotFound, "The profile was not found.")
	default:
		return problem.New(http.StatusInternalServerError, "An unexpected error occurred.")
	}
}

func (h *HTTP) writeError(w http.ResponseWriter, r *http.Request, err error) {
	h.writeProblem(w, r, classifyError(err), err)
}

func (h *HTTP) writeProblem(w http.ResponseWriter, r *http.Request, p problem.Problem, cause error) {
	if p.Status == http.StatusUnauthorized && w.Header().Get("WWW-Authenticate") == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	if problem.Write(w, p) {
		if p.Status >= http.StatusInternalServerError {
			slog.ErrorContext(
				r.Context(),
				"http request failed",
				"status", p.Status,
				"error", cause,
			)
		}
		return
	}
	slog.ErrorContext(
		r.Context(),
		"http error response skipped after response started",
		"status", p.Status,
		"error", cause,
	)
}

func (h *HTTP) writeValidationError(w http.ResponseWriter, r *http.Request, status int, err error) {
	switch status {
	case http.StatusUnauthorized:
		h.writeProblem(w, r, problem.New(http.StatusUnauthorized, "Authentication is required."), err)
	case http.StatusNotFound:
		h.writeProblem(w, r, problem.New(http.StatusNotFound, "The requested resource was not found."), err)
	case http.StatusMethodNotAllowed:
		h.writeProblem(w, r, problem.New(http.StatusMethodNotAllowed, "The request method is not allowed."), err)
	case http.StatusInternalServerError:
		h.writeProblem(w, r, problem.New(http.StatusInternalServerError, "An unexpected error occurred."), err)
	default:
		h.writeProblem(w, r, problem.New(http.StatusBadRequest, "The request is invalid."), err)
	}
}

func (h *HTTP) writeBadRequest(w http.ResponseWriter, r *http.Request, err error) {
	h.writeProblem(w, r, problem.New(http.StatusBadRequest, "The request is invalid."), err)
}

func (h *HTTP) writeNotFound(w http.ResponseWriter, r *http.Request) {
	h.writeProblem(w, r, problem.New(http.StatusNotFound, "The requested resource was not found."), nil)
}

func (h *HTTP) recoverPanic(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			if recovered == http.ErrAbortHandler {
				panic(recovered)
			}
			h.writeError(w, r, fmt.Errorf("panic: %v", recovered))
		}()
		next.ServeHTTP(w, r)
	})
}

func trackResponse(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(problem.Track(w), r)
	})
}
