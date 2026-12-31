package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alexedwards/scs/v2"
	"github.com/go-chi/chi/v5"
	mcpauth "github.com/modelcontextprotocol/go-sdk/auth"

	"github.com/JakeWritesCode/framework/identity/authtest"
	"github.com/JakeWritesCode/framework/problem"
	"github.com/JakeWritesCode/framework/telemetry"
)

type memoryStore struct {
	mu         sync.Mutex
	sessions   map[string][]byte
	failCommit bool
	failFind   bool
	failDelete bool
}

func newMemoryStore() *memoryStore {
	return &memoryStore{sessions: make(map[string][]byte)}
}

func (s *memoryStore) Find(token string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failFind {
		return nil, false, errors.New("find unavailable")
	}
	data, ok := s.sessions[token]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), data...), true, nil
}

func (s *memoryStore) Commit(token string, data []byte, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failCommit {
		return errors.New("commit unavailable")
	}
	s.sessions[token] = append([]byte(nil), data...)
	return nil
}

func (s *memoryStore) Delete(token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failDelete {
		return errors.New("delete unavailable")
	}
	delete(s.sessions, token)
	return nil
}

func (s *memoryStore) setFailCommit(v bool) {
	s.mu.Lock()
	s.failCommit = v
	s.mu.Unlock()
}

func (s *memoryStore) hasSession(token string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.sessions[token]
	return ok
}

type stubAccounts struct {
	mu             sync.Mutex
	active         map[string]Account
	ensured        []ExternalIdentity
	lookupErr      error
	sessionErr     error
	sessionActive  bool
	sessionChecked bool
}

func newStubAccounts() *stubAccounts {
	return &stubAccounts{active: make(map[string]Account), sessionActive: true}
}

func (a *stubAccounts) EnsureAccount(_ context.Context, external ExternalIdentity) (Account, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ensured = append(a.ensured, external)
	return Account{UserID: "local-" + external.Subject, SessionVersion: 0}, nil
}

func (a *stubAccounts) ActiveSession(_ context.Context, _ string, _ int64) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sessionChecked = true
	if a.sessionErr != nil {
		return false, a.sessionErr
	}
	return a.sessionActive, nil
}

func (a *stubAccounts) ActiveAccount(_ context.Context, _, subject string) (Account, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lookupErr != nil {
		return Account{}, a.lookupErr
	}
	account, ok := a.active[subject]
	if !ok {
		return Account{}, ErrAccountNotActive
	}
	return account, nil
}

func (a *stubAccounts) setSessionActive(active bool) {
	a.mu.Lock()
	a.sessionActive = active
	a.mu.Unlock()
}

func (a *stubAccounts) setSessionErr(err error) {
	a.mu.Lock()
	a.sessionErr = err
	a.mu.Unlock()
}

func (a *stubAccounts) setLookupErr(err error) {
	a.mu.Lock()
	a.lookupErr = err
	a.mu.Unlock()
}

func (a *stubAccounts) setActive(subject, userID string) {
	a.mu.Lock()
	a.active[subject] = Account{UserID: userID}
	a.mu.Unlock()
}

func (a *stubAccounts) ensuredSubects() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	subjects := make([]string, 0, len(a.ensured))
	for _, external := range a.ensured {
		subjects = append(subjects, external.Subject)
	}
	return subjects
}

func validTestConfig(provider *authtest.Provider) Config {
	return Config{
		Issuer:            provider.Issuer,
		ClientID:          provider.ClientID,
		ClientSecret:      provider.ClientSecret,
		RedirectURL:       "http://127.0.0.1/auth/callback",
		LogoutRedirectURL: "http://127.0.0.1/",
		Scopes:            []string{"openid", "profile"},
		SessionTTL:        time.Hour,
		CookieSecure:      false,
		HTTPTimeout:       time.Second,
	}
}

func newTestService(
	t *testing.T,
	provider *authtest.Provider,
	store scs.Store,
	accounts Accounts,
	cfg Config,
) (*Service, *http.Client) {
	t.Helper()
	if err := validateAuthConfig(&cfg); err != nil {
		t.Fatalf("validate auth config: %v", err)
	}
	client := httpClient(cfg.HTTPTimeout)
	disc, err := discover(context.Background(), cfg.Issuer, client)
	if err != nil {
		t.Fatalf("discover provider: %v", err)
	}
	svc, err := newService(nil, cfg, disc, client, store)
	if err != nil {
		t.Fatalf("create service: %v", err)
	}
	if accounts != nil {
		svc.SetAccounts(accounts)
	}
	return svc, client
}

func noRedirectHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 2 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func beginLogin(
	t *testing.T,
	svc *Service,
	provider *authtest.Provider,
	returnTo string,
) (*httptest.ResponseRecorder, []*http.Cookie, string) {
	t.Helper()
	router := chi.NewRouter()
	svc.Routes(router)
	target := "/auth/login"
	if returnTo != "" {
		target += "?return=" + url.QueryEscape(returnTo)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	if rec.Code != http.StatusFound {
		t.Fatalf("login status = %d, want 302: %s", rec.Code, rec.Body.String())
	}
	authURL, err := url.Parse(rec.Header().Get("Location"))
	if err != nil {
		t.Fatalf("parse authorize URL: %v", err)
	}
	query := authURL.Query()
	query.Set("login_hint", "ada-sub")
	authURL.RawQuery = query.Encode()
	authResp, err := noRedirectHTTPClient().Get(authURL.String())
	if err != nil {
		t.Fatalf("authorize request: %v", err)
	}
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusFound {
		t.Fatalf("authorize status = %d, want 302", authResp.StatusCode)
	}
	return rec, rec.Result().Cookies(), authResp.Header.Get("Location")
}

func finishLogin(
	t *testing.T,
	svc *Service,
	cookies []*http.Cookie,
	callbackURL string,
) *httptest.ResponseRecorder {
	t.Helper()
	router := chi.NewRouter()
	svc.Routes(router)
	req := httptest.NewRequest(http.MethodGet, callbackURL, nil)
	for _, cookie := range cookies {
		req.AddCookie(&http.Cookie{Name: cookie.Name, Value: cookie.Value})
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func assertSingleProblem(t *testing.T, rec *httptest.ResponseRecorder, status int) {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d: %s", rec.Code, status, rec.Body.String())
	}
	if rec.Header().Get("Content-Type") != problem.ContentType {
		t.Fatalf("Content-Type = %q, want %q", rec.Header().Get("Content-Type"), problem.ContentType)
	}
	if location := rec.Header().Get("Location"); location != "" {
		t.Fatalf("failure response kept Location %q", location)
	}
	if cookies := rec.Result().Cookies(); len(cookies) != 0 {
		t.Fatalf("failure response wrote cookies: %+v", cookies)
	}
	decoder := json.NewDecoder(bytes.NewReader(rec.Body.Bytes()))
	var p problem.Problem
	if err := decoder.Decode(&p); err != nil {
		t.Fatalf("decode problem: %v; body: %s", err, rec.Body.String())
	}
	if p.Status != status {
		t.Fatalf("problem status = %d, want %d", p.Status, status)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		t.Fatalf("problem response has extra body: %q (err=%v)", rec.Body.String(), err)
	}
}

func TestValidateAuthConfigCookieSecurePolicy(t *testing.T) {
	cases := []struct {
		name      string
		redirect  string
		secure    bool
		wantError bool
	}{
		{name: "public HTTPS secure", redirect: "https://app.example.test/auth/callback", secure: true},
		{name: "public HTTPS insecure", redirect: "https://app.example.test/auth/callback", secure: false, wantError: true},
		{name: "public HTTP secure", redirect: "http://app.example.test/auth/callback", secure: true, wantError: true},
		{name: "public HTTP insecure", redirect: "http://app.example.test/auth/callback", secure: false, wantError: true},
		{name: "local HTTP secure", redirect: "http://127.0.0.1:8080/auth/callback", secure: true},
		{name: "local HTTP insecure", redirect: "http://127.0.0.1:8080/auth/callback", secure: false},
		{name: "localhost HTTP insecure", redirect: "http://localhost:8080/auth/callback", secure: false},
		{name: "local HTTPS insecure", redirect: "https://localhost:8443/auth/callback", secure: false, wantError: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				Issuer:            "https://auth.example.test/oidc",
				ClientID:          "web-client",
				ClientSecret:      "web-secret",
				RedirectURL:       tc.redirect,
				LogoutRedirectURL: strings.TrimSuffix(tc.redirect, "/auth/callback") + "/",
				CookieSecure:      tc.secure,
			}
			err := validateAuthConfig(&cfg)
			if tc.wantError && err == nil {
				t.Fatal("validateAuthConfig returned nil, want error")
			}
			if !tc.wantError && err != nil {
				t.Fatalf("validateAuthConfig error = %v", err)
			}
		})
	}
}

func TestSessionCookieAttributesOnLoginAndRenewal(t *testing.T) {
	provider := authtest.New("web-client", "web-secret")
	defer provider.Close()
	provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
	store := newMemoryStore()
	accounts := newStubAccounts()
	cfg := validTestConfig(provider)
	cfg.RedirectURL = "https://app.example.test/auth/callback"
	cfg.LogoutRedirectURL = "https://app.example.test/"
	cfg.CookieSecure = true
	svc, _ := newTestService(t, provider, store, accounts, cfg)

	loginRec, cookies, callbackURL := beginLogin(t, svc, provider, "/profile")
	loginCookie := findCookie(t, loginRec.Result().Cookies(), SessionCookieName)
	assertSessionCookieAttrs(t, loginCookie)
	if loginCookie.Value == "" {
		t.Fatal("login cookie value is empty")
	}

	callbackRec := finishLogin(t, svc, cookies, callbackURL)
	if callbackRec.Code != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want 303: %s", callbackRec.Code, callbackRec.Body.String())
	}
	renewed := findCookie(t, callbackRec.Result().Cookies(), SessionCookieName)
	assertSessionCookieAttrs(t, renewed)
	if renewed.Value == "" || renewed.Value == loginCookie.Value {
		t.Fatalf("renewed session token = %q, initial = %q; want a fresh non-empty token", renewed.Value, loginCookie.Value)
	}
	subjects := accounts.ensuredSubects()
	if len(subjects) != 1 || subjects[0] != "ada-sub" {
		t.Fatalf("onboarding subjects = %v, want exact ada-sub", subjects)
	}
}

func findCookie(t *testing.T, cookies []*http.Cookie, name string) *http.Cookie {
	t.Helper()
	for _, cookie := range cookies {
		if cookie.Name == name {
			return cookie
		}
	}
	t.Fatalf("missing cookie %q in %+v", name, cookies)
	return nil
}

func assertSessionCookieAttrs(t *testing.T, cookie *http.Cookie) {
	t.Helper()
	if !cookie.Secure || !cookie.HttpOnly || cookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("cookie attrs = Secure:%v HttpOnly:%v SameSite:%v", cookie.Secure, cookie.HttpOnly, cookie.SameSite)
	}
}

func TestLoginAndCallbackCommitFailureReturnsOneProblem(t *testing.T) {
	t.Run("login", func(t *testing.T) {
		provider := authtest.New("web-client", "web-secret")
		defer provider.Close()
		provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		store := newMemoryStore()
		store.setFailCommit(true)
		svc, _ := newTestService(t, provider, store, newStubAccounts(), validTestConfig(provider))

		router := chi.NewRouter()
		svc.Routes(router)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/auth/login", nil))
		assertSingleProblem(t, rec, http.StatusInternalServerError)
	})

	t.Run("callback", func(t *testing.T) {
		provider := authtest.New("web-client", "web-secret")
		defer provider.Close()
		provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		store := newMemoryStore()
		svc, _ := newTestService(t, provider, store, newStubAccounts(), validTestConfig(provider))
		_, cookies, callbackURL := beginLogin(t, svc, provider, "/profile")
		store.setFailCommit(true)

		rec := finishLogin(t, svc, cookies, callbackURL)
		assertSingleProblem(t, rec, http.StatusInternalServerError)
	})
}

func accessTokenConfig(provider *authtest.Provider, logger *slog.Logger) AccessConfig {
	return AccessConfig{
		Issuer:      provider.Issuer,
		API:         AccessAudience{Audience: "https://api.example.test/v1", AllowedClients: []string{"api-client"}},
		MCP:         AccessAudience{Audience: "https://mcp.example.test/mcp", AllowedClients: []string{"mcp-client"}},
		HTTPTimeout: time.Second,
		Logger:      logger,
	}
}

func TestAccessTokenClaimPolicy(t *testing.T) {
	provider := authtest.New("web-client", "web-secret")
	defer provider.Close()
	cfg := accessTokenConfig(provider, nil)
	access, err := NewAccessTokens(context.Background(), cfg)
	if err != nil {
		t.Fatalf("create access tokens: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = access.Close(ctx)
	}()
	accounts := newStubAccounts()
	accounts.setActive("ada", "local-ada")
	access.SetAccounts(accounts)
	now := time.Now()

	t.Run("valid API and MCP tokens", func(t *testing.T) {
		apiToken := provider.MintAccessToken("ada", "api-client", cfg.API.Audience, []string{APIScopeProfileRead}, now.Add(time.Hour))
		token, err := access.verify(context.Background(), apiToken, cfg.API, access.api)
		if err != nil || token.UserID != "local-ada" || token.Subject != "ada" {
			t.Fatalf("verify API token = %+v, %v", token, err)
		}
		mcpToken := provider.MintAccessToken("ada", "mcp-client", cfg.MCP.Audience, []string{MCPScopeProfileRead}, now.Add(time.Hour))
		token, err = access.verify(context.Background(), mcpToken, cfg.MCP, access.mcp)
		if err != nil || token.UserID != "local-ada" || token.Subject != "ada" {
			t.Fatalf("verify MCP token = %+v, %v", token, err)
		}
	})

	cases := []struct {
		name      string
		token     string
		audience  AccessAudience
		clients   map[string]struct{}
		wantError error
	}{
		{
			name:      "swapped API token on MCP",
			token:     provider.MintAccessToken("ada", "api-client", cfg.API.Audience, []string{MCPScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.MCP,
			clients:   access.mcp,
			wantError: ErrInvalidToken,
		},
		{
			name:      "swapped MCP token on API",
			token:     provider.MintAccessToken("ada", "mcp-client", cfg.MCP.Audience, []string{APIScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "expired",
			token:     provider.MintAccessToken("ada", "api-client", cfg.API.Audience, []string{APIScopeProfileRead}, now.Add(-time.Second)),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "wrong client",
			token:     provider.MintAccessToken("ada", "other-client", cfg.API.Audience, []string{APIScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "machine caller",
			token:     provider.MintAccessToken("api-client", "api-client", cfg.API.Audience, []string{APIScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "padded subject on API",
			token:     provider.MintAccessToken(" ada ", "api-client", cfg.API.Audience, []string{APIScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "padded subject on MCP",
			token:     provider.MintAccessToken(" ada ", "mcp-client", cfg.MCP.Audience, []string{MCPScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.MCP,
			clients:   access.mcp,
			wantError: ErrInvalidToken,
		},
		{
			name:      "ID token",
			token:     provider.MintIDToken("ada", cfg.API.Audience),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "raw PAT",
			token:     "logto_pat_not-a-jwt",
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
		{
			name:      "missing account",
			token:     provider.MintAccessToken("ghost", "api-client", cfg.API.Audience, []string{APIScopeProfileRead}, now.Add(time.Hour)),
			audience:  cfg.API,
			clients:   access.api,
			wantError: ErrInvalidToken,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := access.verify(context.Background(), tc.token, tc.audience, tc.clients)
			if !errors.Is(err, tc.wantError) {
				t.Fatalf("verify error = %v, want %v", err, tc.wantError)
			}
		})
	}
}

func TestLookupFailureIsDistinguishedFromCredentialFailure(t *testing.T) {
	provider := authtest.New("web-client", "web-secret")
	defer provider.Close()
	provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
	cfg := accessTokenConfig(provider, nil)
	access, err := NewAccessTokens(context.Background(), cfg)
	if err != nil {
		t.Fatalf("create access tokens: %v", err)
	}
	defer func() {
		_ = access.Close(context.Background())
	}()
	accounts := newStubAccounts()
	accounts.setLookupErr(errors.New("database secret failure"))
	access.SetAccounts(accounts)

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	access.logger = logger
	apiToken := provider.MintAccessToken(
		"ada-sub", "api-client", cfg.API.Audience,
		[]string{APIScopeProfileRead}, time.Now().Add(time.Hour),
	)

	var nextCalled bool
	handler := telemetry.RequestID(access.APICredentials()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		nextCalled = true
	})))
	req := httptest.NewRequest(http.MethodGet, "/v1/users/me", nil)
	req.Header.Set("Authorization", "Bearer "+apiToken)
	req.Header.Set(telemetry.RequestIDHeader, "api-req-1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if nextCalled {
		t.Fatal("API handler ran after lookup failure")
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("API status = %d, want 500: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("API lookup failure set WWW-Authenticate = %q", rec.Header().Get("WWW-Authenticate"))
	}
	if strings.Contains(rec.Body.String(), "database secret failure") {
		t.Fatalf("API response leaked lookup detail: %s", rec.Body.String())
	}
	if !strings.Contains(logs.String(), `"request_id":"api-req-1"`) ||
		!strings.Contains(logs.String(), `"error_class":"account_lookup_failed"`) {
		t.Fatalf("API lookup log missing safe cause/request ID: %s", logs.String())
	}
	if strings.Contains(logs.String(), "database secret failure") {
		t.Fatalf("API lookup log leaked internal error: %s", logs.String())
	}

	var mcpLogs bytes.Buffer
	access.logger = slog.New(slog.NewJSONHandler(&mcpLogs, nil))
	mcpToken := provider.MintAccessToken(
		"ada-sub", "mcp-client", cfg.MCP.Audience,
		[]string{MCPScopeProfileRead}, time.Now().Add(time.Hour),
	)
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", nil)
	mcpReq.Header.Set(telemetry.RequestIDHeader, "mcp-req-2")
	_, err = access.MCPTokenVerifier()(context.Background(), mcpToken, mcpReq)
	if err == nil || err.Error() != "authentication service unavailable" {
		t.Fatalf("MCP lookup error = %v, want sanitized unavailable error", err)
	}
	if errors.Is(err, mcpauth.ErrInvalidToken) {
		t.Fatal("MCP lookup failure looked like invalid token")
	}
	if !strings.Contains(mcpLogs.String(), `"request_id":"mcp-req-2"`) ||
		!strings.Contains(mcpLogs.String(), `"error_class":"account_lookup_failed"`) {
		t.Fatalf("MCP lookup log missing safe cause/request ID: %s", mcpLogs.String())
	}

	// Inactive and missing accounts remain credential failures.
	accounts.setLookupErr(nil)
	_, err = access.MCPTokenVerifier()(context.Background(), mcpToken, nil)
	if !errors.Is(err, mcpauth.ErrInvalidToken) {
		t.Fatalf("inactive MCP account error = %v, want ErrInvalidToken", err)
	}
	accounts.setActive("ada-sub", "local-ada")
	apiReq := httptest.NewRequest(http.MethodGet, "/v1/users/me", nil)
	apiReq.Header.Set("Authorization", "Bearer "+apiToken)
	apiRec := httptest.NewRecorder()
	access.APICredentials()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(apiRec, apiReq)
	if apiRec.Code != http.StatusNoContent {
		t.Fatalf("API valid account status = %d, want 204", apiRec.Code)
	}
	accounts.active = map[string]Account{}
	apiRec = httptest.NewRecorder()
	access.APICredentials()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})).ServeHTTP(apiRec, apiReq)
	if apiRec.Code != http.StatusUnauthorized {
		t.Fatalf("API missing account status = %d, want 401", apiRec.Code)
	}
	if challenge := apiRec.Header().Get("WWW-Authenticate"); !strings.Contains(challenge, "invalid_token") {
		t.Fatalf("API missing account challenge = %q, want invalid_token", challenge)
	}
}

func TestBrowserCredentialLookupFailureAndInactiveSession(t *testing.T) {
	provider := authtest.New("web-client", "web-secret")
	defer provider.Close()
	provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
	store := newMemoryStore()
	accounts := newStubAccounts()
	cfg := validTestConfig(provider)
	var logs bytes.Buffer
	cfg.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	svc, _ := newTestService(t, provider, store, accounts, cfg)
	_, cookies, callbackURL := beginLogin(t, svc, provider, "/")
	loginRec := finishLogin(t, svc, cookies, callbackURL)
	if loginRec.Code != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want 303", loginRec.Code)
	}
	sessionCookie := findCookie(t, loginRec.Result().Cookies(), SessionCookieName)

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := FromContext(r.Context()); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	protected := telemetry.RequestID(svc.BrowserCredentials(next))

	accounts.setSessionErr(errors.New("database secret failure"))
	req := httptest.NewRequest(http.MethodGet, "/protected", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookieName, Value: sessionCookie.Value})
	req.Header.Set(telemetry.RequestIDHeader, "browser-req-3")
	rec := httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("browser lookup failure status = %d, want 500: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("browser lookup failure set challenge %q", rec.Header().Get("WWW-Authenticate"))
	}
	if strings.Contains(rec.Body.String(), "database secret failure") {
		t.Fatalf("browser response leaked lookup detail: %s", rec.Body.String())
	}
	if !strings.Contains(logs.String(), `"request_id":"browser-req-3"`) ||
		!strings.Contains(logs.String(), `"error_class":"account_lookup_failed"`) {
		t.Fatalf("browser lookup log missing safe cause/request ID: %s", logs.String())
	}

	accounts.setSessionErr(nil)
	accounts.setSessionActive(false)
	req = httptest.NewRequest(http.MethodGet, "/protected", nil)
	req.AddCookie(&http.Cookie{Name: SessionCookieName, Value: sessionCookie.Value})
	rec = httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("inactive browser session status = %d, want 401", rec.Code)
	}
	if store.hasSession(sessionCookie.Value) {
		t.Fatal("inactive browser session was not destroyed")
	}

	missingRec := httptest.NewRecorder()
	protected.ServeHTTP(missingRec, httptest.NewRequest(http.MethodGet, "/protected", nil))
	if missingRec.Code != http.StatusUnauthorized {
		t.Fatalf("missing browser session status = %d, want 401", missingRec.Code)
	}
}

func TestSubjectValidationRoundTripsExactly(t *testing.T) {
	valid := []string{"ada-sub", "Case-Sensitive", "with space"}
	for _, subject := range valid {
		if err := validateSubject(subject); err != nil {
			t.Fatalf("validateSubject(%q) = %v", subject, err)
		}
	}
	for _, subject := range []string{"", " ", " ada ", "ada\n", "\tada"} {
		if err := validateSubject(subject); err == nil {
			t.Fatalf("validateSubject(%q) returned nil", subject)
		}
	}

	provider := authtest.New("web-client", "web-secret")
	defer provider.Close()
	provider.AddUser(authtest.User{Subject: " ada-sub ", Name: "Ada Lovelace"})
	store := newMemoryStore()
	accounts := newStubAccounts()
	svc, _ := newTestService(t, provider, store, accounts, validTestConfig(provider))
	_, cookies, callbackURL := beginLogin(t, svc, provider, "/")
	rec := finishLogin(t, svc, cookies, callbackURL)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("padded subject callback status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Content-Type") != problem.ContentType {
		t.Fatalf("padded subject callback Content-Type = %q", rec.Header().Get("Content-Type"))
	}
	if len(accounts.ensuredSubects()) != 0 {
		t.Fatalf("padded subject reached onboarding: %v", accounts.ensuredSubects())
	}

	if err := validateSubject(" exact-sub "); err == nil {
		t.Fatal("validateSubject accepted padded exact-sub")
	}
}

func TestSafeRedirectPaths(t *testing.T) {
	valid := []string{"/", "/profile", "/v1/users/me?x=1", "/a/b#frag"}
	for _, target := range valid {
		if !safeRedirect(target) {
			t.Fatalf("safeRedirect(%q) = false, want true", target)
		}
	}
	invalid := []string{
		"",
		"https://evil.example/",
		"//evil.example/",
		"/\\evil",
		"https://app.example.test/x",
		"javascript:alert(1)",
		"/line\nbreak",
	}
	for _, target := range invalid {
		if safeRedirect(target) {
			t.Fatalf("safeRedirect(%q) = true, want false", target)
		}
	}
}

func TestStalledProviderCallsAreBoundedAndRecover(t *testing.T) {
	t.Run("discovery timeout and subsequent login", func(t *testing.T) {
		provider := authtest.New("web-client", "web-secret")
		defer provider.Close()
		provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		gate := make(chan struct{})
		provider.SetDiscoveryGate(gate)
		cfg := validTestConfig(provider)
		cfg.HTTPTimeout = 80 * time.Millisecond
		client := httpClient(cfg.HTTPTimeout)

		start := time.Now()
		if _, err := discover(context.Background(), provider.Issuer, client); err == nil {
			t.Fatal("stalled discovery returned nil error")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("stalled discovery took %s", elapsed)
		}
		close(gate)
		provider.SetDiscoveryGate(nil)
		if err := validateAuthConfig(&cfg); err != nil {
			t.Fatalf("validate config: %v", err)
		}
		disc, err := discover(context.Background(), provider.Issuer, client)
		if err != nil {
			t.Fatalf("healthy discovery: %v", err)
		}
		svc, err := newService(nil, cfg, disc, client, newMemoryStore())
		if err != nil {
			t.Fatalf("create service after stall: %v", err)
		}
		svc.SetAccounts(newStubAccounts())
		_, cookies, callbackURL := beginLogin(t, svc, provider, "/")
		rec := finishLogin(t, svc, cookies, callbackURL)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("subsequent login status = %d, want 303: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("token exchange timeout and subsequent login", func(t *testing.T) {
		provider := authtest.New("web-client", "web-secret")
		defer provider.Close()
		provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		store := newMemoryStore()
		cfg := validTestConfig(provider)
		cfg.HTTPTimeout = 80 * time.Millisecond
		svc, _ := newTestService(t, provider, store, newStubAccounts(), cfg)
		_, cookies, callbackURL := beginLogin(t, svc, provider, "/")
		gate := make(chan struct{})
		provider.SetTokenGate(gate)
		start := time.Now()
		rec := finishLogin(t, svc, cookies, callbackURL)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("stalled exchange status = %d, want 400: %s", rec.Code, rec.Body.String())
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("stalled exchange took %s", elapsed)
		}
		close(gate)
		provider.SetTokenGate(nil)
		_, cookies, callbackURL = beginLogin(t, svc, provider, "/")
		rec = finishLogin(t, svc, cookies, callbackURL)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("login after token stall status = %d, want 303: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("JWKS timeout cleanup and retry", func(t *testing.T) {
		provider := authtest.New("web-client", "web-secret")
		defer provider.Close()
		gate := make(chan struct{})
		provider.SetJWKSGate(gate)
		cfg := accessTokenConfig(provider, nil)
		cfg.HTTPTimeout = 80 * time.Millisecond
		start := time.Now()
		if _, err := NewAccessTokens(context.Background(), cfg); err == nil {
			t.Fatal("stalled JWKS returned nil error")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("stalled JWKS took %s", elapsed)
		}
		close(gate)
		provider.SetJWKSGate(nil)
		access, err := NewAccessTokens(context.Background(), cfg)
		if err != nil {
			t.Fatalf("access tokens after JWKS stall: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := access.Close(ctx); err != nil {
			t.Fatalf("close access tokens: %v", err)
		}
	})
}
