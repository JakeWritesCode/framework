package identity

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/alexedwards/scs/pgxstore"
	"github.com/alexedwards/scs/v2"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/oauth2"

	"example.com/you/framework/problem"
)

// Browser auth route and cookie names.
const (
	SessionCookieName = "app_session"
	AuthLoginPath     = "/auth/login"
	AuthCallbackPath  = "/auth/callback"
	AuthLogoutPath    = "/auth/logout"
)

// ErrAccountBlocked means the local account is disabled and cannot sign in.
var ErrAccountBlocked = errors.New("identity: account blocked")

// ErrAccountNotActive means a token has no active local account.
var ErrAccountNotActive = errors.New("identity: account is not active")

// ExternalIdentity is the verified provider identity used for local onboarding.
type ExternalIdentity struct {
	Issuer  string
	Subject string
	Name    string
	Email   string
}

// Account is the local account bound to a provider identity.
type Account struct {
	UserID         string
	SessionVersion int64
}

// Accounts is implemented by the editable project account policy.
type Accounts interface {
	EnsureAccount(ctx context.Context, external ExternalIdentity) (Account, error)
	ActiveSession(ctx context.Context, userID string, sessionVersion int64) (bool, error)
	ActiveAccount(ctx context.Context, issuer, subject string) (Account, error)
}

// Config configures OIDC browser sign-in and the server-side session store.
type Config struct {
	Issuer            string
	ClientID          string
	ClientSecret      string
	RedirectURL       string
	LogoutRedirectURL string
	Scopes            []string
	SessionTTL        time.Duration
	CookieSecure      bool
}

// Service owns the OIDC flow, SCS sessions and browser credential resolution.
type Service struct {
	cfg                Config
	pool               *pgxpool.Pool
	provider           *oidc.Provider
	oauth2             *oauth2.Config
	verifier           *oidc.IDTokenVerifier
	sessions           *scs.SessionManager
	endSessionEndpoint string
	crossOrigin        *http.CrossOriginProtection

	accountsMu sync.RWMutex
	accounts   Accounts
}

const (
	loginStateKey     = "auth.login.state"
	loginNonceKey     = "auth.login.nonce"
	loginVerifierKey  = "auth.login.verifier"
	loginReturnKey    = "auth.login.return"
	loginStartedKey   = "auth.login.started"
	sessionUserKey    = "auth.session.user_id"
	sessionVersionKey = "auth.session.version"
	sessionIDTokenKey = "auth.session.id_token"
	loginStateTTL     = 10 * time.Minute
)

// New discovers the issuer and prepares OIDC and Postgres-backed sessions.
func New(ctx context.Context, pool *pgxpool.Pool, cfg Config) (*Service, error) {
	if pool == nil {
		return nil, errors.New("identity: nil pool")
	}
	if err := validateAuthConfig(&cfg); err != nil {
		return nil, err
	}
	provider, err := oidc.NewProvider(ctx, cfg.Issuer)
	if err != nil {
		return nil, fmt.Errorf("identity: provider discovery: %w", err)
	}
	var metadata struct {
		EndSessionEndpoint string `json:"end_session_endpoint"`
	}
	_ = provider.Claims(&metadata)

	sessions := scs.New()
	sessions.Store = pgxstore.NewWithConfig(pool, pgxstore.Config{CleanUpInterval: 0})
	sessions.Lifetime = cfg.SessionTTL
	sessions.Cookie.Name = SessionCookieName
	sessions.Cookie.HttpOnly = true
	sessions.Cookie.Secure = cfg.CookieSecure
	sessions.Cookie.SameSite = http.SameSiteLaxMode
	sessions.Cookie.Persist = true
	sessions.HashTokenInStore = true
	sessions.ErrorFunc = func(w http.ResponseWriter, _ *http.Request, _ error) {
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
	}

	crossOrigin := http.NewCrossOriginProtection()
	crossOrigin.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		problem.Write(w, problem.New(http.StatusForbidden, "Cross-origin request rejected."))
	}))

	return &Service{
		cfg:                cfg,
		pool:               pool,
		provider:           provider,
		verifier:           provider.Verifier(&oidc.Config{ClientID: cfg.ClientID}),
		endSessionEndpoint: metadata.EndSessionEndpoint,
		crossOrigin:        crossOrigin,
		sessions:           sessions,
		oauth2: &oauth2.Config{
			ClientID:     cfg.ClientID,
			ClientSecret: cfg.ClientSecret,
			RedirectURL:  cfg.RedirectURL,
			Scopes:       cfg.Scopes,
			Endpoint:     provider.Endpoint(),
		},
	}, nil
}

func validateAuthConfig(cfg *Config) error {
	if strings.TrimSpace(cfg.Issuer) == "" ||
		strings.TrimSpace(cfg.ClientID) == "" ||
		strings.TrimSpace(cfg.ClientSecret) == "" ||
		strings.TrimSpace(cfg.RedirectURL) == "" ||
		strings.TrimSpace(cfg.LogoutRedirectURL) == "" {
		return errors.New("identity: issuer, client ID, client secret, redirect URL and logout redirect URL are required")
	}
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{oidc.ScopeOpenID, "profile"}
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 12 * time.Hour
	}
	for name, raw := range map[string]string{
		"issuer":              cfg.Issuer,
		"redirect URL":        cfg.RedirectURL,
		"logout redirect URL": cfg.LogoutRedirectURL,
	} {
		if err := validateAuthURL(raw); err != nil {
			return fmt.Errorf("identity: %s: %w", name, err)
		}
	}
	if !cfg.CookieSecure && !isLoopbackURL(cfg.RedirectURL) {
		return errors.New("identity: CookieSecure must be true outside loopback")
	}
	return nil
}

func validateAuthURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return errors.New("must be an absolute URL")
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if isLoopbackHost(u.Hostname()) {
			return nil
		}
	}
	return errors.New("must use https (http is allowed only for loopback)")
}

func isLoopbackURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return u.Scheme == "https" || (u.Scheme == "http" && isLoopbackHost(u.Hostname()))
}

func isLoopbackHost(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// SetAccounts wires the project's local account policy before serving.
func (s *Service) SetAccounts(accounts Accounts) {
	s.accountsMu.Lock()
	s.accounts = accounts
	s.accountsMu.Unlock()
}

func (s *Service) accountsSnapshot() Accounts {
	s.accountsMu.RLock()
	defer s.accountsMu.RUnlock()
	return s.accounts
}

// Routes mounts login, callback and logout handlers with session middleware.
func (s *Service) Routes(router chi.Router) {
	router.Group(func(r chi.Router) {
		r.Use(s.sessions.LoadAndSave)
		r.Get(AuthLoginPath, s.handleLogin)
		r.Get(AuthCallbackPath, s.handleCallback)
		r.With(s.crossOrigin.Handler).Post(AuthLogoutPath, s.handleLogout)
	})
}

// BrowserCredentials loads the browser session, resolves the active local
// account and attaches an Actor when a valid session is present.
func (s *Service) BrowserCredentials(next http.Handler) http.Handler {
	resolve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := FromContext(r.Context()); err == nil {
			next.ServeHTTP(w, r)
			return
		}
		if actor, ok := s.actorFromSession(r.Context()); ok {
			r = r.WithContext(WithActor(r.Context(), actor))
		}
		next.ServeHTTP(w, r)
	})
	return s.sessions.LoadAndSave(s.crossOrigin.Handler(resolve))
}

func (s *Service) actorFromSession(ctx context.Context) (Actor, bool) {
	userID := s.sessions.GetString(ctx, sessionUserKey)
	if userID == "" {
		return Actor{}, false
	}
	version := s.sessions.GetInt64(ctx, sessionVersionKey)
	accounts := s.accountsSnapshot()
	if accounts == nil {
		return Actor{}, false
	}
	active, err := accounts.ActiveSession(ctx, userID, version)
	if err != nil {
		return Actor{}, false
	}
	if !active {
		_ = s.sessions.Destroy(ctx)
		return Actor{}, false
	}
	return Actor{UserID: userID}, true
}

func (s *Service) handleLogin(w http.ResponseWriter, r *http.Request) {
	authURL, err := s.StartLogin(r.Context(), r.URL.Query().Get("return"))
	if err != nil {
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
		return
	}
	http.Redirect(w, r, authURL, http.StatusFound)
}

// StartLogin creates a browser-bound login transaction and returns the
// provider authorization URL.
func (s *Service) StartLogin(ctx context.Context, returnTo string) (string, error) {
	state, err := randomToken(32)
	if err != nil {
		return "", fmt.Errorf("identity: generate state: %w", err)
	}
	nonce, err := randomToken(24)
	if err != nil {
		return "", fmt.Errorf("identity: generate nonce: %w", err)
	}
	verifier, err := randomToken(48)
	if err != nil {
		return "", fmt.Errorf("identity: generate PKCE verifier: %w", err)
	}
	if !safeRedirect(returnTo) {
		returnTo = "/"
	}
	s.sessions.Put(ctx, loginStateKey, state)
	s.sessions.Put(ctx, loginNonceKey, nonce)
	s.sessions.Put(ctx, loginVerifierKey, verifier)
	s.sessions.Put(ctx, loginReturnKey, returnTo)
	s.sessions.Put(ctx, loginStartedKey, time.Now().Unix())
	return s.oauth2.AuthCodeURL(
		state,
		oidc.Nonce(nonce),
		oauth2.S256ChallengeOption(verifier),
		oauth2.AccessTypeOnline,
	), nil
}

func (s *Service) handleCallback(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	query := r.URL.Query()
	state := query.Get("state")
	expectedState := s.sessions.GetString(ctx, loginStateKey)
	if state == "" || expectedState == "" ||
		subtle.ConstantTimeCompare([]byte(state), []byte(expectedState)) != 1 {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}

	nonce := s.sessions.PopString(ctx, loginNonceKey)
	verifier := s.sessions.PopString(ctx, loginVerifierKey)
	returnTo := s.sessions.PopString(ctx, loginReturnKey)
	startedUnix := s.sessions.GetInt64(ctx, loginStartedKey)
	s.sessions.PopString(ctx, loginStateKey)
	s.sessions.Remove(ctx, loginStartedKey)

	if startedUnix <= 0 || time.Since(time.Unix(startedUnix, 0)) > loginStateTTL {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback expired.")
		return
	}
	if query.Get("error") != "" || query.Get("code") == "" {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}

	exchangeCtx := oidc.ClientContext(ctx, http.DefaultClient)
	token, err := s.oauth2.Exchange(exchangeCtx, query.Get("code"), oauth2.VerifierOption(verifier))
	if err != nil {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok || rawIDToken == "" {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	idToken, err := s.verifier.Verify(exchangeCtx, rawIDToken)
	if err != nil ||
		subtle.ConstantTimeCompare([]byte(idToken.Nonce), []byte(nonce)) != 1 {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}

	var claims struct {
		Email    string `json:"email"`
		Name     string `json:"name"`
		Username string `json:"username"`
	}
	if err := idToken.Claims(&claims); err != nil {
		s.writeAuthProblem(w, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	name := strings.TrimSpace(claims.Name)
	if name == "" {
		name = strings.TrimSpace(claims.Username)
	}
	accounts := s.accountsSnapshot()
	if accounts == nil {
		s.writeAuthProblem(w, http.StatusInternalServerError, "An unexpected error occurred.")
		return
	}
	account, err := accounts.EnsureAccount(ctx, ExternalIdentity{
		Issuer:  s.cfg.Issuer,
		Subject: idToken.Subject,
		Name:    name,
		Email:   claims.Email,
	})
	if err != nil {
		if errors.Is(err, ErrAccountBlocked) {
			s.writeAuthProblem(w, http.StatusForbidden, "Account access is unavailable.")
			return
		}
		s.writeAuthProblem(w, http.StatusInternalServerError, "An unexpected error occurred.")
		return
	}

	if err := s.sessions.RenewToken(ctx); err != nil {
		s.writeAuthProblem(w, http.StatusInternalServerError, "An unexpected error occurred.")
		return
	}
	s.sessions.Put(ctx, sessionUserKey, account.UserID)
	s.sessions.Put(ctx, sessionVersionKey, account.SessionVersion)
	s.sessions.Put(ctx, sessionIDTokenKey, rawIDToken)

	if !safeRedirect(returnTo) {
		returnTo = "/"
	}
	http.Redirect(w, r, returnTo, http.StatusSeeOther)
}

func (s *Service) handleLogout(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	idToken := s.sessions.GetString(ctx, sessionIDTokenKey)
	if err := s.sessions.Destroy(ctx); err != nil {
		s.writeAuthProblem(w, http.StatusInternalServerError, "An unexpected error occurred.")
		return
	}
	redirect := s.cfg.LogoutRedirectURL
	if s.endSessionEndpoint != "" {
		if u, err := url.Parse(s.endSessionEndpoint); err == nil {
			q := u.Query()
			if idToken != "" {
				q.Set("id_token_hint", idToken)
			}
			q.Set("post_logout_redirect_uri", s.cfg.LogoutRedirectURL)
			q.Set("client_id", s.cfg.ClientID)
			u.RawQuery = q.Encode()
			redirect = u.String()
		}
	}
	http.Redirect(w, r, redirect, http.StatusSeeOther)
}

func (s *Service) writeAuthProblem(w http.ResponseWriter, status int, detail string) {
	problem.Write(w, problem.New(status, detail))
}

// CleanupExpiredSessions deletes expired rows; the host schedules it.
func (s *Service) CleanupExpiredSessions(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, "DELETE FROM sessions WHERE expiry < now()")
	if err != nil {
		return 0, fmt.Errorf("identity: cleanup expired sessions: %w", err)
	}
	return tag.RowsAffected(), nil
}

func randomToken(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func safeRedirect(value string) bool {
	if value == "" || !strings.HasPrefix(value, "/") || strings.HasPrefix(value, "//") {
		return false
	}
	if strings.ContainsAny(value, "\\") {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	u, err := url.Parse(value)
	if err != nil || u.IsAbs() || u.Host != "" || u.User != nil {
		return false
	}
	return strings.HasPrefix(u.Path, "/") &&
		!strings.HasPrefix(u.Path, "//") &&
		!strings.Contains(u.Path, "\\")
}
