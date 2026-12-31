package identity

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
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

	"github.com/JakeWritesCode/framework/problem"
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
	HTTPTimeout       time.Duration
	Logger            *slog.Logger
}

// Service owns the OIDC flow, SCS sessions and browser credential resolution.
type Service struct {
	cfg                Config
	pool               *pgxpool.Pool
	provider           *oidc.Provider
	oauth2             *oauth2.Config
	verifier           *oidc.IDTokenVerifier
	sessions           *scs.SessionManager
	httpClient         *http.Client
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
	client := httpClient(cfg.HTTPTimeout)
	disc, err := discover(ctx, cfg.Issuer, client)
	if err != nil {
		return nil, err
	}
	return newService(pool, cfg, disc, client, nil)
}

func newService(
	pool *pgxpool.Pool,
	cfg Config,
	disc *discovery,
	client *http.Client,
	store scs.Store,
) (*Service, error) {
	if store == nil {
		if pool == nil {
			return nil, errors.New("identity: nil pool")
		}
		store = pgxstore.NewWithConfig(pool, pgxstore.Config{CleanUpInterval: 0})
	}
	if client == nil {
		client = httpClient(cfg.HTTPTimeout)
	}
	sessions := scs.New()
	sessions.Store = store
	sessions.Lifetime = cfg.SessionTTL
	sessions.Cookie.Name = SessionCookieName
	sessions.Cookie.HttpOnly = true
	sessions.Cookie.Secure = cfg.CookieSecure
	sessions.Cookie.SameSite = http.SameSiteLaxMode
	sessions.Cookie.Persist = true
	sessions.HashTokenInStore = true
	sessions.ErrorFunc = func(w http.ResponseWriter, r *http.Request, _ error) {
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
	}

	crossOrigin := http.NewCrossOriginProtection()
	crossOrigin.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		problem.Write(w, problem.New(http.StatusForbidden, "Cross-origin request rejected."))
	}))

	return &Service{
		cfg:                cfg,
		pool:               pool,
		provider:           disc.provider,
		verifier:           disc.provider.Verifier(&oidc.Config{ClientID: cfg.ClientID}),
		endSessionEndpoint: disc.endSessionEndpoint,
		httpClient:         client,
		crossOrigin:        crossOrigin,
		sessions:           sessions,
		oauth2: &oauth2.Config{
			ClientID:     cfg.ClientID,
			ClientSecret: cfg.ClientSecret,
			RedirectURL:  cfg.RedirectURL,
			Scopes:       cfg.Scopes,
			Endpoint:     disc.provider.Endpoint(),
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
	if !cfg.CookieSecure && !isLocalHTTPURL(cfg.RedirectURL) {
		return errors.New("identity: CookieSecure must be true outside local HTTP")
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

func isLocalHTTPURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return u.Scheme == "http" && isLoopbackHost(u.Hostname())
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
		r.Use(s.loadSession)
		r.Get(AuthLoginPath, s.handleLogin)
		r.Get(AuthCallbackPath, s.handleCallback)
		r.With(s.crossOrigin.Handler).Post(AuthLogoutPath, s.handleLogout)
	})
}

func (s *Service) loadSession(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Cookie")
		token := ""
		if cookie, err := r.Cookie(s.sessions.Cookie.Name); err == nil {
			token = cookie.Value
		}
		ctx, err := s.sessions.Load(r.Context(), token)
		if err != nil {
			logIdentityFailure(s.cfg.Logger, r.Context(), "", "session_load_failed")
			problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
			return
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Service) saveSession(ctx context.Context, w http.ResponseWriter) error {
	switch s.sessions.Status(ctx) {
	case scs.Modified:
		token, expiry, err := s.sessions.Commit(ctx)
		if err != nil {
			return err
		}
		s.sessions.WriteSessionCookie(ctx, w, token, expiry)
	case scs.Destroyed:
		s.sessions.WriteSessionCookie(ctx, w, "", time.Time{})
	}
	return nil
}

// BrowserCredentials loads the browser session, resolves the active local
// account and attaches an Actor when a valid session is present.
func (s *Service) BrowserCredentials(next http.Handler) http.Handler {
	resolve := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := FromContext(r.Context()); err == nil {
			next.ServeHTTP(w, r)
			return
		}
		actor, ok, err := s.actorFromSession(r.Context())
		if err != nil {
			logIdentityFailure(s.cfg.Logger, r.Context(), "", "account_lookup_failed")
			problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
			return
		}
		if !ok {
			if err := s.saveSession(r.Context(), w); err != nil {
				logIdentityFailure(s.cfg.Logger, r.Context(), "", "session_commit_failed")
				problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), actor)))
	})
	return s.loadSession(s.crossOrigin.Handler(resolve))
}

func (s *Service) actorFromSession(ctx context.Context) (Actor, bool, error) {
	userID := s.sessions.GetString(ctx, sessionUserKey)
	if userID == "" {
		return Actor{}, false, nil
	}
	version := s.sessions.GetInt64(ctx, sessionVersionKey)
	accounts := s.accountsSnapshot()
	if accounts == nil {
		return Actor{}, false, errors.New("identity: accounts are not configured")
	}
	active, err := accounts.ActiveSession(ctx, userID, version)
	if err != nil {
		return Actor{}, false, err
	}
	if !active {
		if err := s.sessions.Destroy(ctx); err != nil {
			return Actor{}, false, err
		}
		return Actor{}, false, nil
	}
	return Actor{UserID: userID, Credential: CredentialSession}, true, nil
}

func (s *Service) handleLogin(w http.ResponseWriter, r *http.Request) {
	authURL, err := s.StartLogin(r.Context(), r.URL.Query().Get("return"))
	if err != nil {
		logIdentityFailure(s.cfg.Logger, r.Context(), "", "login_start_failed")
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
		return
	}
	if err := s.saveSession(r.Context(), w); err != nil {
		logIdentityFailure(s.cfg.Logger, r.Context(), "", "session_commit_failed")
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
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}

	nonce := s.sessions.PopString(ctx, loginNonceKey)
	verifier := s.sessions.PopString(ctx, loginVerifierKey)
	returnTo := s.sessions.PopString(ctx, loginReturnKey)
	startedUnix := s.sessions.GetInt64(ctx, loginStartedKey)
	s.sessions.PopString(ctx, loginStateKey)
	s.sessions.Remove(ctx, loginStartedKey)

	if startedUnix <= 0 || time.Since(time.Unix(startedUnix, 0)) > loginStateTTL {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback expired.")
		return
	}
	if query.Get("error") != "" || query.Get("code") == "" {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}

	exchangeCtx := oidc.ClientContext(ctx, s.httpClient)
	token, err := s.oauth2.Exchange(exchangeCtx, query.Get("code"), oauth2.VerifierOption(verifier))
	if err != nil {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	rawIDToken, ok := token.Extra("id_token").(string)
	if !ok || rawIDToken == "" {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	idToken, err := s.verifier.Verify(exchangeCtx, rawIDToken)
	if err != nil ||
		subtle.ConstantTimeCompare([]byte(idToken.Nonce), []byte(nonce)) != 1 {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}

	var claims struct {
		Email    string `json:"email"`
		Name     string `json:"name"`
		Username string `json:"username"`
	}
	if err := idToken.Claims(&claims); err != nil {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	if err := validateSubject(idToken.Subject); err != nil {
		s.writeSessionProblem(w, r, http.StatusBadRequest, "The sign-in callback is invalid.")
		return
	}
	name := strings.TrimSpace(claims.Name)
	if name == "" {
		name = strings.TrimSpace(claims.Username)
	}
	accounts := s.accountsSnapshot()
	if accounts == nil {
		logIdentityFailure(s.cfg.Logger, ctx, "", "accounts_not_configured")
		s.writeSessionProblem(w, r, http.StatusInternalServerError, "An unexpected error occurred.")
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
			s.writeSessionProblem(w, r, http.StatusForbidden, "Account access is unavailable.")
			return
		}
		s.writeSessionProblem(w, r, http.StatusInternalServerError, "An unexpected error occurred.")
		return
	}

	if err := s.sessions.RenewToken(ctx); err != nil {
		s.writeSessionProblem(w, r, http.StatusInternalServerError, "An unexpected error occurred.")
		return
	}
	s.sessions.Put(ctx, sessionUserKey, account.UserID)
	s.sessions.Put(ctx, sessionVersionKey, account.SessionVersion)
	s.sessions.Put(ctx, sessionIDTokenKey, rawIDToken)

	if !safeRedirect(returnTo) {
		returnTo = "/"
	}
	if err := s.saveSession(ctx, w); err != nil {
		logIdentityFailure(s.cfg.Logger, ctx, "", "session_commit_failed")
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
		return
	}
	http.Redirect(w, r, returnTo, http.StatusSeeOther)
}

func (s *Service) handleLogout(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	idToken := s.sessions.GetString(ctx, sessionIDTokenKey)
	if err := s.sessions.Destroy(ctx); err != nil {
		logIdentityFailure(s.cfg.Logger, ctx, "", "session_delete_failed")
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
		return
	}
	if err := s.saveSession(ctx, w); err != nil {
		logIdentityFailure(s.cfg.Logger, ctx, "", "session_commit_failed")
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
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

func (s *Service) writeSessionProblem(w http.ResponseWriter, r *http.Request, status int, detail string) {
	if err := s.saveSession(r.Context(), w); err != nil {
		logIdentityFailure(s.cfg.Logger, r.Context(), "", "session_commit_failed")
		problem.Write(w, problem.New(http.StatusInternalServerError, "An unexpected error occurred."))
		return
	}
	problem.Write(w, problem.New(status, detail))
}

func validateSubject(subject string) error {
	if subject == "" || strings.TrimSpace(subject) == "" || strings.TrimSpace(subject) != subject {
		return errors.New("identity: invalid subject")
	}
	return nil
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
