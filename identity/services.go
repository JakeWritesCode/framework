package identity

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultHTTPTimeout bounds issuer discovery, token exchange and JWKS fetches.
const DefaultHTTPTimeout = 10 * time.Second

type discovery struct {
	provider           *oidc.Provider
	issuer             string
	endSessionEndpoint string
	jwksURL            string
}

// ServicesConfig assembles the browser and access-token services with one
// issuer discovery and one bounded HTTP client.
type ServicesConfig struct {
	Browser     Config
	Access      AccessConfig
	HTTPTimeout time.Duration
	HTTPClient  *http.Client
	Logger      *slog.Logger
}

// Services groups the browser session and access-token services for a host.
type Services struct {
	Browser *Service
	Access  *AccessTokens
}

// NewServices validates both identity configurations, discovers the issuer
// once, and builds both services.
func NewServices(ctx context.Context, pool *pgxpool.Pool, cfg ServicesConfig) (*Services, error) {
	if pool == nil {
		return nil, errors.New("identity: nil pool")
	}
	browserCfg := cfg.Browser
	if err := validateAuthConfig(&browserCfg); err != nil {
		return nil, err
	}
	accessCfg := cfg.Access
	if err := validateAccessConfig(&accessCfg); err != nil {
		return nil, err
	}
	if browserCfg.Issuer != accessCfg.Issuer {
		return nil, errors.New("identity: browser and access issuers must match")
	}
	client := cfg.HTTPClient
	if client == nil {
		timeout := cfg.HTTPTimeout
		if timeout <= 0 {
			timeout = browserCfg.HTTPTimeout
		}
		client = httpClient(timeout)
	}
	logger := cfg.Logger
	if logger != nil {
		browserCfg.Logger = logger
		accessCfg.Logger = logger
	}
	disc, err := discover(ctx, browserCfg.Issuer, client)
	if err != nil {
		return nil, err
	}
	browser, err := newService(pool, browserCfg, disc, client, nil)
	if err != nil {
		return nil, err
	}
	access, err := newAccessTokens(ctx, accessCfg, disc, client)
	if err != nil {
		return nil, err
	}
	return &Services{Browser: browser, Access: access}, nil
}

func httpClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = DefaultHTTPTimeout
	}
	return &http.Client{Timeout: timeout}
}

func discover(ctx context.Context, issuer string, client *http.Client) (*discovery, error) {
	if err := validateAuthURL(issuer); err != nil {
		return nil, fmt.Errorf("identity: issuer: %w", err)
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), issuer)
	if err != nil {
		return nil, fmt.Errorf("identity: provider discovery: %w", err)
	}
	var metadata struct {
		EndSessionEndpoint string `json:"end_session_endpoint"`
		JWKSURL            string `json:"jwks_uri"`
	}
	if err := provider.Claims(&metadata); err != nil {
		return nil, fmt.Errorf("identity: provider metadata: %w", err)
	}
	if strings.TrimSpace(metadata.JWKSURL) == "" {
		return nil, errors.New("identity: issuer discovery has no jwks_uri")
	}
	return &discovery{
		provider:           provider,
		issuer:             issuer,
		endSessionEndpoint: metadata.EndSessionEndpoint,
		jwksURL:            metadata.JWKSURL,
	}, nil
}
