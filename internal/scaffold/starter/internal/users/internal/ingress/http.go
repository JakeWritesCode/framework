// Package ingress serves the users HTTP contract and its middleware.
package ingress

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/go-chi/chi/v5"
	nethttpmiddleware "github.com/oapi-codegen/nethttp-middleware"

	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/domain"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/ingress/api"
	"github.com/JakeWritesCode/framework/telemetry"
)

// Config configures the users HTTP ingress middleware.
type Config struct {
	Credentials       func(http.Handler) http.Handler
	MaxBodyBytes      int64
	RequestTimeout    time.Duration
	WriteRateBurst    int
	WriteRateInterval time.Duration
}

// HTTP implements the users strict server interface.
type HTTP struct {
	users          *domain.Service
	validator      func(http.Handler) http.Handler
	credentials    func(http.Handler) http.Handler
	maxBodyBytes   int64
	requestTimeout time.Duration
	writeLimiter   *keyedLimiter
}

// New creates the users HTTP ingress.
func New(users *domain.Service, cfg Config) (*HTTP, error) {
	if users == nil {
		return nil, errors.New("users ingress: nil domain service")
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = defaultRequestTimeout
	}
	if cfg.WriteRateBurst <= 0 {
		cfg.WriteRateBurst = defaultWriteRateBurst
	}
	if cfg.WriteRateInterval <= 0 {
		cfg.WriteRateInterval = defaultWriteRateInterval
	}
	spec, err := api.GetSpec()
	if err != nil {
		return nil, fmt.Errorf("users ingress: load OpenAPI spec: %w", err)
	}
	h := &HTTP{
		users:          users,
		credentials:    cfg.Credentials,
		maxBodyBytes:   cfg.MaxBodyBytes,
		requestTimeout: cfg.RequestTimeout,
		writeLimiter:   newKeyedLimiter(cfg.WriteRateInterval, cfg.WriteRateBurst),
	}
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

// Routes mounts the users API on the host router without replacing the
// host's shared NotFound or MethodNotAllowed handlers.
func (h *HTTP) Routes(router chi.Router) {
	strict := api.NewStrictHandlerWithOptions(h, nil, api.StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  h.writeBadRequest,
		ResponseErrorHandlerFunc: h.writeError,
	})
	scoped := router.With(h.apiMiddleware()...)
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

// UpdateMe updates the authenticated user's display name.
func (h *HTTP) UpdateMe(
	ctx context.Context,
	request api.UpdateMeRequestObject,
) (api.UpdateMeResponseObject, error) {
	actor, err := identity.FromContext(ctx)
	if err != nil {
		return nil, err
	}
	if request.Body == nil {
		return nil, &domain.ValidationError{Fields: []domain.FieldError{{
			Pointer: "/name",
			Detail:  "Name is required.",
		}}}
	}
	profile, err := h.users.UpdateMe(ctx, actor, request.Body.Name)
	if err != nil {
		return nil, err
	}
	return api.UpdateMe200JSONResponse(toAPIProfile(profile)), nil
}

// DeleteMe deletes the authenticated user's local account.
func (h *HTTP) DeleteMe(
	ctx context.Context,
	_ api.DeleteMeRequestObject,
) (api.DeleteMeResponseObject, error) {
	actor, err := identity.FromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := h.users.DeleteMe(ctx, actor); err != nil {
		return nil, err
	}
	return api.DeleteMe204Response{}, nil
}

// CreateExport requests an asynchronous snapshot of the authenticated profile.
func (h *HTTP) CreateExport(
	ctx context.Context,
	_ api.CreateExportRequestObject,
) (api.CreateExportResponseObject, error) {
	actor, err := identity.FromContext(ctx)
	if err != nil {
		return nil, err
	}
	export, err := h.users.RequestExport(ctx, actor, telemetry.RequestIDFromContext(ctx))
	if err != nil {
		return nil, err
	}
	return api.CreateExport202JSONResponse(toAPIExport(export)), nil
}

// GetExport reads one export owned by the authenticated user.
func (h *HTTP) GetExport(
	ctx context.Context,
	request api.GetExportRequestObject,
) (api.GetExportResponseObject, error) {
	actor, err := identity.FromContext(ctx)
	if err != nil {
		return nil, err
	}
	export, err := h.users.GetExport(ctx, actor, request.ExportId)
	if err != nil {
		return nil, err
	}
	return api.GetExport200JSONResponse(toAPIExport(export)), nil
}

func toAPIExport(export domain.Export) api.Export {
	result := api.Export{
		Id:     export.ID,
		Status: api.ExportStatus(export.Status),
	}
	if export.Profile != nil {
		profile := toAPIProfile(*export.Profile)
		result.Profile = &profile
	}
	return result
}

func toAPIProfile(profile domain.Profile) api.Profile {
	result := api.Profile{Id: profile.ID}
	if profile.DisplayName != "" {
		name := profile.DisplayName
		result.Name = &name
	}
	return result
}
