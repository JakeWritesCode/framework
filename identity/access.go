package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lestrrat-go/httprc/v3"
	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/lestrrat-go/jwx/v3/jws"
	"github.com/lestrrat-go/jwx/v3/jwt"
	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"

	"github.com/JakeWritesCode/framework/problem"
)

// API scopes used by the direct HTTP API.
const (
	APIScopeProfileRead  = "profile:read"
	APIScopeProfileWrite = "profile:write"
)

// ErrInvalidToken means an access token failed verification or policy checks.
var ErrInvalidToken = errors.New("identity: invalid access token")

// ErrAccountLookup means local account status could not be checked.
var ErrAccountLookup = errors.New("identity: account lookup failed")

var errAuthenticationUnavailable = errors.New("authentication service unavailable")

// AccessAudience configures one resource audience and its approved user clients.
type AccessAudience struct {
	Audience       string
	AllowedClients []string
}

// AccessConfig configures access-token verification for the API and MCP.
type AccessConfig struct {
	Issuer      string
	API         AccessAudience
	MCP         AccessAudience
	HTTPTimeout time.Duration
	Logger      *slog.Logger
}

// VerifiedToken is an access token resolved to an active local account.
type VerifiedToken struct {
	UserID     string
	Subject    string
	ClientID   string
	Audience   string
	Scopes     []string
	Expiration time.Time
}

// AccessTokens verifies signed access tokens with issuer JWKS keys.
type AccessTokens struct {
	cfg        AccessConfig
	keys       jwk.CachedSet
	cache      *jwk.Cache
	api        map[string]struct{}
	mcp        map[string]struct{}
	closeMu    sync.Mutex
	closed     bool
	accountsMu sync.RWMutex
	accounts   Accounts
	logger     *slog.Logger
}

var allowedAccessAlgorithms = []jwa.SignatureAlgorithm{
	jwa.RS256(),
	jwa.RS384(),
	jwa.RS512(),
	jwa.PS256(),
	jwa.PS384(),
	jwa.PS512(),
	jwa.ES256(),
	jwa.ES384(),
	jwa.ES512(),
	jwa.EdDSA(),
}

// NewAccessTokens discovers the issuer keys and prepares API/MCP verification.
func NewAccessTokens(ctx context.Context, cfg AccessConfig) (*AccessTokens, error) {
	if err := validateAccessConfig(&cfg); err != nil {
		return nil, err
	}
	client := httpClient(cfg.HTTPTimeout)
	disc, err := discover(ctx, cfg.Issuer, client)
	if err != nil {
		return nil, err
	}
	return newAccessTokens(ctx, cfg, disc, client)
}

func newAccessTokens(ctx context.Context, cfg AccessConfig, disc *discovery, client *http.Client) (*AccessTokens, error) {
	if client == nil {
		client = httpClient(cfg.HTTPTimeout)
	}
	if _, err := jwk.Fetch(ctx, disc.jwksURL, jwk.WithHTTPClient(client)); err != nil {
		return nil, fmt.Errorf("identity: load JWKS: %w", err)
	}
	cache, err := jwk.NewCache(context.Background(), httprc.NewClient(httprc.WithHTTPClient(client)))
	if err != nil {
		return nil, fmt.Errorf("identity: create JWKS cache: %w", err)
	}
	registered := false
	defer func() {
		if !registered {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = cache.Shutdown(shutdownCtx)
		}
	}()
	if err := cache.Register(
		context.Background(),
		disc.jwksURL,
		jwk.WithMinInterval(5*time.Minute),
		jwk.WithMaxInterval(24*time.Hour),
		jwk.WithWaitReady(false),
	); err != nil {
		return nil, fmt.Errorf("identity: register JWKS: %w", err)
	}
	keys, err := cache.CachedSet(disc.jwksURL)
	if err != nil {
		return nil, fmt.Errorf("identity: load JWKS: %w", err)
	}
	registered = true

	return &AccessTokens{
		cfg:    cfg,
		keys:   keys,
		cache:  cache,
		api:    clientSet(cfg.API.AllowedClients),
		mcp:    clientSet(cfg.MCP.AllowedClients),
		logger: cfg.Logger,
	}, nil
}

func validateAccessConfig(cfg *AccessConfig) error {
	cfg.Issuer = strings.TrimSpace(cfg.Issuer)
	if cfg.Issuer == "" {
		return errors.New("identity: access issuer is required")
	}
	if err := validateAuthURL(cfg.Issuer); err != nil {
		return fmt.Errorf("identity: access issuer: %w", err)
	}
	for name, audience := range map[string]string{
		"API audience": cfg.API.Audience,
		"MCP audience": cfg.MCP.Audience,
	} {
		audience = strings.TrimSpace(audience)
		if audience == "" {
			return fmt.Errorf("identity: %s is required", name)
		}
		if err := validateAuthURL(audience); err != nil {
			return fmt.Errorf("identity: %s: %w", name, err)
		}
	}
	cfg.API.Audience = strings.TrimSpace(cfg.API.Audience)
	cfg.MCP.Audience = strings.TrimSpace(cfg.MCP.Audience)
	if cfg.API.Audience == cfg.MCP.Audience {
		return errors.New("identity: API and MCP audiences must be distinct")
	}
	if len(normalizedValues(cfg.API.AllowedClients)) == 0 {
		return errors.New("identity: at least one approved API client is required")
	}
	if len(normalizedValues(cfg.MCP.AllowedClients)) == 0 {
		return errors.New("identity: at least one approved MCP client is required")
	}
	cfg.API.AllowedClients = normalizedValues(cfg.API.AllowedClients)
	cfg.MCP.AllowedClients = normalizedValues(cfg.MCP.AllowedClients)
	return nil
}

func normalizedValues(values []string) []string {
	normalized := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		normalized = append(normalized, value)
	}
	return normalized
}

func clientSet(clients []string) map[string]struct{} {
	set := make(map[string]struct{}, len(clients))
	for _, client := range clients {
		set[client] = struct{}{}
	}
	return set
}

// SetAccounts wires local account resolution before serving.
func (a *AccessTokens) SetAccounts(accounts Accounts) {
	a.accountsMu.Lock()
	a.accounts = accounts
	a.accountsMu.Unlock()
}

func (a *AccessTokens) accountsSnapshot() Accounts {
	a.accountsMu.RLock()
	defer a.accountsMu.RUnlock()
	return a.accounts
}

// Close stops the issuer JWKS refresh worker.
func (a *AccessTokens) Close(ctx context.Context) error {
	a.closeMu.Lock()
	defer a.closeMu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	return a.cache.Shutdown(ctx)
}

func (a *AccessTokens) verify(ctx context.Context, raw string, audience AccessAudience, clients map[string]struct{}) (VerifiedToken, error) {
	if strings.Count(raw, ".") != 2 {
		return VerifiedToken{}, ErrInvalidToken
	}
	message, err := jws.ParseString(raw)
	if err != nil || len(message.Signatures()) != 1 {
		return VerifiedToken{}, ErrInvalidToken
	}
	algorithm, ok := message.Signatures()[0].ProtectedHeaders().Algorithm()
	if !ok || !allowedAlgorithm(algorithm) {
		return VerifiedToken{}, ErrInvalidToken
	}

	token, err := jwt.ParseString(
		raw,
		jwt.WithKeySet(a.keys,
			jws.WithRequireKid(true),
			jws.WithInferAlgorithmFromKey(true),
		),
		jwt.WithIssuer(a.cfg.Issuer),
		jwt.WithAudience(audience.Audience),
		jwt.WithRequiredClaim(jwt.ExpirationKey),
	)
	if err != nil {
		return VerifiedToken{}, ErrInvalidToken
	}

	audiences, ok := token.Audience()
	if !ok || len(audiences) != 1 || audiences[0] != audience.Audience {
		return VerifiedToken{}, ErrInvalidToken
	}
	subject, ok := token.Subject()
	if !ok || validateSubject(subject) != nil {
		return VerifiedToken{}, ErrInvalidToken
	}
	expiration, ok := token.Expiration()
	if !ok || expiration.IsZero() {
		return VerifiedToken{}, ErrInvalidToken
	}

	claims, err := extractAccessClaims(token)
	if err != nil {
		return VerifiedToken{}, ErrInvalidToken
	}
	clientID := strings.TrimSpace(claims.ClientID)
	if clientID == "" {
		clientID = strings.TrimSpace(claims.AZP)
	}
	if clientID == "" {
		return VerifiedToken{}, ErrInvalidToken
	}
	if _, approved := clients[clientID]; !approved {
		return VerifiedToken{}, ErrInvalidToken
	}
	if machineCredentials(subject, clientID, claims) {
		return VerifiedToken{}, ErrInvalidToken
	}
	scopes := parseScopes(claims.Scope)
	if len(scopes) == 0 {
		return VerifiedToken{}, ErrInvalidToken
	}

	accounts := a.accountsSnapshot()
	if accounts == nil {
		return VerifiedToken{}, fmt.Errorf("%w: accounts are not configured", ErrAccountLookup)
	}
	account, err := accounts.ActiveAccount(ctx, a.cfg.Issuer, subject)
	if err != nil {
		if errors.Is(err, ErrAccountNotActive) {
			return VerifiedToken{}, ErrInvalidToken
		}
		return VerifiedToken{}, fmt.Errorf("%w: %w", ErrAccountLookup, err)
	}
	return VerifiedToken{
		UserID:     account.UserID,
		Subject:    subject,
		ClientID:   clientID,
		Audience:   audience.Audience,
		Scopes:     scopes,
		Expiration: expiration,
	}, nil
}

func allowedAlgorithm(algorithm jwa.SignatureAlgorithm) bool {
	for _, allowed := range allowedAccessAlgorithms {
		if algorithm.String() == allowed.String() {
			return true
		}
	}
	return false
}

type accessClaims struct {
	ClientID   string          `json:"client_id"`
	AZP        string          `json:"azp"`
	Scope      json.RawMessage `json:"scope"`
	Gty        string          `json:"gty"`
	GrantType  string          `json:"grant_type"`
	GrantType2 string          `json:"grant-type"`
}

func extractAccessClaims(token jwt.Token) (accessClaims, error) {
	data, err := json.Marshal(token)
	if err != nil {
		return accessClaims{}, err
	}
	var claims accessClaims
	if err := json.Unmarshal(data, &claims); err != nil {
		return accessClaims{}, err
	}
	return claims, nil
}

func machineCredentials(subject, clientID string, claims accessClaims) bool {
	if subject == clientID {
		return true
	}
	for _, grantType := range []string{claims.Gty, claims.GrantType, claims.GrantType2} {
		normalized := strings.ToLower(strings.TrimSpace(grantType))
		normalized = strings.ReplaceAll(normalized, "_", "-")
		if normalized == "client-credentials" || normalized == "clientcredentials" {
			return true
		}
	}
	return false
}

func parseScopes(raw json.RawMessage) []string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return strings.Fields(single)
	}
	var many []string
	if err := json.Unmarshal(raw, &many); err == nil {
		var scopes []string
		for _, value := range many {
			scopes = append(scopes, strings.Fields(value)...)
		}
		return scopes
	}
	return nil
}

// MCPTokenVerifier adapts access-token verification to the MCP SDK.
func (a *AccessTokens) MCPTokenVerifier() mcpauth.TokenVerifier {
	return func(ctx context.Context, raw string, req *http.Request) (*mcpauth.TokenInfo, error) {
		if req != nil && req.Header.Get("Cookie") != "" {
			return nil, mcpauth.ErrInvalidToken
		}
		token, err := a.verify(ctx, raw, a.cfg.MCP, a.mcp)
		if err != nil {
			if errors.Is(err, ErrInvalidToken) {
				return nil, mcpauth.ErrInvalidToken
			}
			requestID := ""
			if req != nil {
				requestID = req.Header.Get("X-Request-ID")
			}
			logIdentityFailure(a.logger, ctx, requestID, "account_lookup_failed")
			return nil, errAuthenticationUnavailable
		}
		return &mcpauth.TokenInfo{
			UserID:     token.UserID,
			Scopes:     token.Scopes,
			Expiration: token.Expiration,
			Extra: map[string]any{
				"subject":   token.Subject,
				"client_id": token.ClientID,
				"audience":  token.Audience,
			},
		}, nil
	}
}

// APICredentials verifies an API bearer token and attaches its local actor
// with the granted scopes. Operation scopes are enforced by OpenAPI security.
func (a *AccessTokens) APICredentials() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Cookie") != "" {
				writeBearerProblem(w, http.StatusUnauthorized, "Authentication is required.", "Bearer")
				return
			}
			raw, ok := bearerToken(r.Header.Get("Authorization"))
			if !ok {
				writeBearerProblem(w, http.StatusUnauthorized, "Authentication is required.", "Bearer")
				return
			}
			token, err := a.verify(r.Context(), raw, a.cfg.API, a.api)
			if err != nil {
				if errors.Is(err, ErrInvalidToken) {
					writeBearerProblem(w, http.StatusUnauthorized, "The access token is invalid.", `Bearer error="invalid_token"`)
					return
				}
				logIdentityFailure(a.logger, r.Context(), "", "account_lookup_failed")
				writeBearerProblem(w, http.StatusInternalServerError, "An unexpected error occurred.", "")
				return
			}
			actor := Actor{
				UserID:     token.UserID,
				Credential: CredentialBearer,
				Scopes:     append([]string(nil), token.Scopes...),
			}
			next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), actor)))
		})
	}
}

func bearerToken(header string) (string, bool) {
	fields := strings.Fields(header)
	if len(fields) != 2 || !strings.EqualFold(fields[0], "bearer") || fields[1] == "" {
		return "", false
	}
	return fields[1], true
}

func writeBearerProblem(w http.ResponseWriter, status int, detail, challenge string) {
	if challenge != "" {
		w.Header().Set("WWW-Authenticate", challenge)
	}
	problem.Write(w, problem.New(status, detail))
}

// BrowserAndAPICredentials accepts either a browser session or an API bearer
// token, rejecting requests that mix cookies and bearer credentials.
func BrowserAndAPICredentials(
	browser *Service,
	tokens *AccessTokens,
) func(http.Handler) http.Handler {
	browserCredentials := browser.BrowserCredentials
	apiCredentials := tokens.APICredentials()
	return func(next http.Handler) http.Handler {
		browserNext := browserCredentials(next)
		apiNext := apiCredentials(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hasAuthorization := strings.TrimSpace(r.Header.Get("Authorization")) != ""
			hasCookie := strings.TrimSpace(r.Header.Get("Cookie")) != ""
			if hasAuthorization && hasCookie {
				writeBearerProblem(w, http.StatusUnauthorized, "Authentication is required.", "Bearer")
				return
			}
			if hasAuthorization {
				apiNext.ServeHTTP(w, r)
				return
			}
			browserNext.ServeHTTP(w, r)
		})
	}
}
