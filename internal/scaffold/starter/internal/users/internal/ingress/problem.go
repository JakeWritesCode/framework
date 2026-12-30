package ingress

import (
	"errors"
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
	h.writeProblem(w, r, classifyError(err))
}

func (h *HTTP) writeProblem(w http.ResponseWriter, r *http.Request, p problem.Problem) {
	if p.Status == http.StatusUnauthorized && w.Header().Get("WWW-Authenticate") == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	problem.Write(w, p)
}

func (h *HTTP) writeValidationError(w http.ResponseWriter, r *http.Request, status int, err error) {
	switch status {
	case http.StatusUnauthorized:
		h.writeProblem(w, r, problem.New(http.StatusUnauthorized, "Authentication is required."))
	case http.StatusNotFound:
		h.writeProblem(w, r, problem.New(http.StatusNotFound, "The requested resource was not found."))
	case http.StatusMethodNotAllowed:
		h.writeProblem(w, r, problem.New(http.StatusMethodNotAllowed, "The request method is not allowed."))
	case http.StatusInternalServerError:
		h.writeProblem(w, r, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
	default:
		h.writeProblem(w, r, problem.New(http.StatusBadRequest, "The request is invalid."))
	}
}

func (h *HTTP) writeBadRequest(w http.ResponseWriter, r *http.Request, err error) {
	h.writeProblem(w, r, problem.New(http.StatusBadRequest, "The request is invalid."))
}

func (h *HTTP) writeNotFound(w http.ResponseWriter, r *http.Request) {
	h.writeProblem(w, r, problem.New(http.StatusNotFound, "The requested resource was not found."))
}

func trackResponse(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(problem.Track(w), r)
	})
}
