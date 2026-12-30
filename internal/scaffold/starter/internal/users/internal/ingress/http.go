// Package ingress serves the users HTTP contract and its middleware.
package ingress

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/go-chi/chi/v5"
	nethttpmiddleware "github.com/oapi-codegen/nethttp-middleware"

	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/ingress/api"
	"example.com/you/framework/problem"
)

// HTTP implements the users strict server interface.
type HTTP struct {
	users       *domain.Service
	validator   func(http.Handler) http.Handler
	credentials func(http.Handler) http.Handler
}

// New creates the users HTTP ingress.
func New(users *domain.Service, credentials func(http.Handler) http.Handler) (*HTTP, error) {
	if users == nil {
		return nil, errors.New("users ingress: nil domain service")
	}
	spec, err := api.GetSpec()
	if err != nil {
		return nil, fmt.Errorf("users ingress: load OpenAPI spec: %w", err)
	}
	h := &HTTP{users: users, credentials: credentials}
	h.validator = nethttpmiddleware.OapiRequestValidatorWithOptions(spec, &nethttpmiddleware.Options{
		Options: openapi3filter.Options{
			AuthenticationFunc: func(ctx context.Context, input *openapi3filter.AuthenticationInput) error {
				actor, err := identity.FromContext(ctx)
				if err != nil {
					return err
				}
				return authorizeCredential(actor, input)
			},
		},
		ErrorHandlerWithOpts: func(
			_ context.Context,
			err error,
			w http.ResponseWriter,
			r *http.Request,
			opts nethttpmiddleware.ErrorHandlerOpts,
		) {
			h.writeValidationError(w, r, opts.StatusCode, err)
		},
	})
	return h, nil
}

func authorizeCredential(actor identity.Actor, input *openapi3filter.AuthenticationInput) error {
	if input == nil || input.SecurityScheme == nil {
		return identity.ErrNoActor
	}
	scheme := input.SecurityScheme
	switch {
	case scheme.Type == "apiKey" && strings.EqualFold(scheme.In, "cookie"):
		if actor.Credential != identity.CredentialSession {
			return identity.ErrNoActor
		}
		return nil
	case scheme.Type == "oauth2" ||
		scheme.Type == "openIdConnect" ||
		(scheme.Type == "http" && strings.EqualFold(scheme.Scheme, "bearer")):
		if actor.Credential != identity.CredentialBearer {
			return identity.ErrNoActor
		}
		if !actor.HasScopes(input.Scopes) {
			return &identity.ScopeError{Required: append([]string(nil), input.Scopes...)}
		}
		return nil
	default:
		return identity.ErrNoActor
	}
}

// Routes mounts the users API on the host router.
func (h *HTTP) Routes(router chi.Router) {
	router.NotFound(h.writeNotFound)
	router.MethodNotAllowed(h.methodNotAllowed(router))

	strict := api.NewStrictHandlerWithOptions(h, nil, api.StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  h.writeBadRequest,
		ResponseErrorHandlerFunc: h.writeError,
	})
	credentials := h.credentials
	if credentials == nil {
		credentials = func(next http.Handler) http.Handler { return next }
	}
	scoped := router.With(credentials, trackResponse, h.validator)
	api.HandlerWithOptions(strict, api.ChiServerOptions{
		BaseRouter:       scoped,
		ErrorHandlerFunc: h.writeBadRequest,
	})
}

// GetMe reads the authenticated user's profile.
func (h *HTTP) GetMe(ctx context.Context, _ api.GetMeRequestObject) (api.GetMeResponseObject, error) {
	actor, err := identity.FromContext(ctx)
	if err != nil {
		return nil, err
	}
	profile, err := h.users.Me(ctx, actor)
	if err != nil {
		return nil, err
	}
	return api.GetMe200JSONResponse(toAPIProfile(profile)), nil
}

func toAPIProfile(profile domain.Profile) api.Profile {
	result := api.Profile{Id: profile.ID}
	if profile.DisplayName != "" {
		name := profile.DisplayName
		result.Name = &name
	}
	return result
}

func (h *HTTP) methodNotAllowed(router chi.Router) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if allowed := allowedMethods(router, r.URL.Path); len(allowed) > 0 {
			w.Header().Set("Allow", strings.Join(allowed, ", "))
		}
		h.writeProblem(
			w,
			r,
			problem.New(http.StatusMethodNotAllowed, "The request method is not allowed."))
	}
}

func allowedMethods(router chi.Router, path string) []string {
	methods := []string{
		http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions,
	}
	allowed := make([]string, 0, len(methods))
	for _, method := range methods {
		if router.Match(chi.NewRouteContext(), method, path) {
			allowed = append(allowed, method)
		}
	}
	return allowed
}
