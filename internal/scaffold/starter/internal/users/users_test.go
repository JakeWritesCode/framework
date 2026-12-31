package users

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"github.com/JakeWritesCode/framework/apptest"
	"github.com/JakeWritesCode/framework/identity"
	"github.com/JakeWritesCode/framework/identity/authtest"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/domain"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/users/internal/ingress/api"
	"github.com/JakeWritesCode/framework/jobs"
	"github.com/JakeWritesCode/framework/outbox"
	"github.com/JakeWritesCode/framework/problem"
	"github.com/JakeWritesCode/framework/telemetry"
)

const (
	testUserID        = "11111111-1111-4111-8111-111111111111"
	testAPIClient     = "test-api-client"
	testMCPClient     = "test-mcp-client"
	testAllowedOrigin = "https://chatgpt.com"
)

type fixture struct {
	pool        *pgxpool.Pool
	app         *App
	service     *domain.Service
	schema      string
	router      chi.Router
	server      *httptest.Server
	baseURL     string
	actor       identity.Actor
	provider    *authtest.Provider
	auth        *identity.Service
	tokens      *identity.AccessTokens
	apiAudience string
	mcpAudience string
}

func withUsers(t *testing.T, fn func(*fixture)) {
	t.Helper()
	withUsersConfig(t, nil, fn)
}

func withUsersConfig(t *testing.T, mutateConfig func(*Config), fn func(*fixture)) {
	t.Helper()
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		server := httptest.NewUnstartedServer(nil)
		baseURL := "http://" + server.Listener.Addr().String()
		listenerOpen := true
		defer func() {
			if listenerOpen {
				_ = server.Listener.Close()
			}
		}()

		provider := authtest.New("web-client", "web-secret")
		t.Cleanup(provider.Close)
		authService, err := identity.New(context.Background(), db.Pool, identity.Config{
			Issuer:            provider.Issuer,
			ClientID:          provider.ClientID,
			ClientSecret:      provider.ClientSecret,
			RedirectURL:       baseURL + identity.AuthCallbackPath,
			LogoutRedirectURL: baseURL + "/",
			Scopes:            []string{"openid", "profile"},
			SessionTTL:        time.Hour,
			CookieSecure:      false,
		})
		if err != nil {
			t.Fatalf("create identity service: %v", err)
		}
		apiAudience := baseURL + "/v1"
		mcpAudience := baseURL + "/mcp"
		accessTokens, err := identity.NewAccessTokens(context.Background(), identity.AccessConfig{
			Issuer: provider.Issuer,
			API: identity.AccessAudience{
				Audience:       apiAudience,
				AllowedClients: []string{testAPIClient},
			},
			MCP: identity.AccessAudience{
				Audience:       mcpAudience,
				AllowedClients: []string{testMCPClient},
			},
		})
		if err != nil {
			t.Fatalf("create access token verifier: %v", err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = accessTokens.Close(ctx)
		})
		appConfig := Config{
			Credentials: identity.BrowserAndAPICredentials(authService, accessTokens),
		}
		if mutateConfig != nil {
			mutateConfig(&appConfig)
		}
		app, err := New(db.Pool, appConfig)
		if err != nil {
			t.Fatalf("create users app: %v", err)
		}
		jobRegistry := jobs.NewRegistry()
		app.RegisterJobs(jobRegistry.Register)
		jobClient, err := jobs.NewInsertClient(db.Pool, jobRegistry)
		if err != nil {
			t.Fatalf("create insert-only job client: %v", err)
		}
		app.SetJobs(jobClient)
		authService.SetAccounts(app.Accounts())
		accessTokens.SetAccounts(app.Accounts())

		router := chi.NewRouter()
		router.NotFound(func(w http.ResponseWriter, _ *http.Request) {
			problem.Write(w, problem.New(http.StatusNotFound, "The requested resource was not found."))
		})
		router.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
			methods := []string{
				http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
				http.MethodPatch, http.MethodDelete, http.MethodOptions,
			}
			allowed := make([]string, 0, len(methods))
			for _, method := range methods {
				if router.Match(chi.NewRouteContext(), method, r.URL.Path) {
					allowed = append(allowed, method)
				}
			}
			if len(allowed) > 0 {
				w.Header().Set("Allow", strings.Join(allowed, ", "))
			}
			problem.Write(w, problem.New(http.StatusMethodNotAllowed, "The request method is not allowed."))
		})
		router.Get("/", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<!doctype html><html><body>landing</body></html>\n"))
		})
		authService.Routes(router)
		app.Routes(router)

		mcpServer := mcp.NewServer(&mcp.Implementation{Name: "framework-test", Version: "0.0.1"}, nil)
		app.RegisterTools(mcpServer)
		err = identity.MountMCP(router, mcpServer, identity.MCPConfig{
			Issuer:         provider.Issuer,
			Resource:       mcpAudience,
			AllowedOrigins: []string{testAllowedOrigin},
			Verifier:       accessTokens.MCPTokenVerifier(),
		})
		if err != nil {
			t.Fatalf("mount MCP: %v", err)
		}

		server.Config.Handler = telemetry.RequestID(router)
		server.Start()
		listenerOpen = false
		t.Cleanup(server.Close)

		fn(&fixture{
			pool:        db.Pool,
			app:         app,
			service:     app.users,
			schema:      db.Schema,
			router:      router,
			server:      server,
			baseURL:     baseURL,
			actor:       identity.Actor{UserID: testUserID},
			provider:    provider,
			auth:        authService,
			tokens:      accessTokens,
			apiAudience: apiAudience,
			mcpAudience: mcpAudience,
		})
	})
}

func (f *fixture) Do(t *testing.T, method, path string, authenticated bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	if authenticated {
		req.Header.Set("Authorization", "Bearer "+f.apiToken(t, f.actor.UserID, identity.APIScopeProfileRead))
	}
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	return rec
}

func (f *fixture) GetMe(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()
	return f.Do(t, http.MethodGet, "/v1/users/me", true)
}

func (f *fixture) GetMeAnonymous(t *testing.T) *httptest.ResponseRecorder {
	t.Helper()
	return f.Do(t, http.MethodGet, "/v1/users/me", false)
}

func (f *fixture) Exec(t *testing.T, query string) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(), query); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

func (f *fixture) apiToken(t *testing.T, subject string, scopes ...string) string {
	t.Helper()
	return f.provider.MintAccessToken(
		subject,
		testAPIClient,
		f.apiAudience,
		scopes,
		time.Now().Add(time.Hour),
	)
}

func (f *fixture) mcpToken(t *testing.T, subject string, scopes ...string) string {
	t.Helper()
	return f.provider.MintAccessToken(
		subject,
		testMCPClient,
		f.mcpAudience,
		scopes,
		time.Now().Add(time.Hour),
	)
}

func (f *fixture) SeedProfile(t *testing.T, actor identity.Actor, displayName string) {
	t.Helper()
	if _, err := f.pool.Exec(
		context.Background(),
		"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, $2)",
		actor.UserID,
		displayName,
	); err != nil {
		t.Fatalf("seed profile: %v", err)
	}
	if _, err := f.pool.Exec(
		context.Background(),
		"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
		f.provider.Issuer,
		actor.UserID,
		actor.UserID,
	); err != nil {
		t.Fatalf("seed identity binding: %v", err)
	}
}

func (f *fixture) ReplaceConnections() {
	f.pool.Reset()
}

func (f *fixture) BackendPID(t *testing.T) int {
	t.Helper()
	var pid int
	if err := f.pool.QueryRow(context.Background(), "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatalf("read backend PID: %v", err)
	}
	return pid
}

func (f *fixture) Me(ctx context.Context, actor identity.Actor) (domain.Profile, error) {
	return f.service.Me(ctx, actor)
}

func (f *fixture) ConnectMCP(t *testing.T) *mcp.ClientSession {
	t.Helper()
	return f.ConnectMCPWithToken(t, f.mcpToken(t, f.actor.UserID, identity.MCPScopeProfileRead))
}

func (f *fixture) ConnectMCPWithToken(t *testing.T, token string) *mcp.ClientSession {
	t.Helper()
	transport := &mcp.StreamableClientTransport{
		Endpoint: f.baseURL + "/mcp",
		HTTPClient: &http.Client{
			Transport: bearerTransport{base: http.DefaultTransport, token: token},
			Timeout:   5 * time.Second,
		},
		DisableStandaloneSSE: true,
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "framework-test-client", Version: "0.0.1"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		t.Fatalf("connect MCP client: %v", err)
	}
	t.Cleanup(func() {
		_ = session.Close()
	})
	return session
}

type bearerTransport struct {
	base  http.RoundTripper
	token string
}

func (t bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+t.token)
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

func (f *fixture) WantProfile(t *testing.T, actor identity.Actor, displayName string) domain.Profile {
	t.Helper()
	profile, err := f.service.Me(context.Background(), actor)
	if err != nil {
		t.Fatalf("read profile %s: %v", actor.UserID, err)
	}
	if profile.ID != actor.UserID {
		t.Fatalf("profile ID = %q, want %q", profile.ID, actor.UserID)
	}
	if profile.DisplayName != displayName {
		t.Fatalf("display name = %q, want %q", profile.DisplayName, displayName)
	}
	return profile
}

func TestParallelCallbacksUseSameIdentityWithDifferentProfiles(t *testing.T) {
	actor := identity.Actor{UserID: testUserID}
	cases := []struct {
		name        string
		displayName string
	}{
		{name: "first", displayName: "Ada Lovelace"},
		{name: "second", displayName: "Grace Hopper"},
	}

	var mu sync.Mutex
	schemas := make([]string, 0, len(cases))
	t.Cleanup(func() {
		mu.Lock()
		got := append([]string(nil), schemas...)
		mu.Unlock()
		if len(got) == 0 {
			return
		}
		if len(got) != len(cases) {
			t.Errorf("recorded %d schemas, want %d", len(got), len(cases))
		}
		assertSchemasRemoved(t, got)
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			withUsers(t, func(f *fixture) {
				mu.Lock()
				schemas = append(schemas, f.schema)
				mu.Unlock()

				before := f.BackendPID(t)
				f.SeedProfile(t, actor, tc.displayName)
				f.ReplaceConnections()
				after := f.BackendPID(t)
				if before == after {
					t.Fatal("pool connection was not replaced")
				}
				f.WantProfile(t, actor, tc.displayName)
			})
		})
	}
}

func TestCancelledLookupStops(t *testing.T) {
	withUsers(t, func(f *fixture) {
		actor := identity.Actor{UserID: testUserID}
		f.SeedProfile(t, actor, "Ada Lovelace")

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := f.Me(ctx, actor)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Me error = %v, want context.Canceled", err)
		}
	})
}

func TestGetMeReturnsSeededProfile(t *testing.T) {
	withUsers(t, func(f *fixture) {
		actor := identity.Actor{UserID: testUserID}
		f.SeedProfile(t, actor, "Ada Lovelace")

		rec := f.GetMe(t)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body: %s", rec.Code, http.StatusOK, rec.Body.String())
		}
		if contentType := rec.Header().Get("Content-Type"); contentType != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json", contentType)
		}
		var profile api.Profile
		if err := json.Unmarshal(rec.Body.Bytes(), &profile); err != nil {
			t.Fatalf("decode profile response: %v", err)
		}
		if profile.Id != actor.UserID {
			t.Fatalf("profile ID = %q, want %q", profile.Id, actor.UserID)
		}
		if profile.Name == nil || *profile.Name != "Ada Lovelace" {
			t.Fatalf("profile name = %v, want %q", profile.Name, "Ada Lovelace")
		}
	})
}

func TestAnonymousGetMeStopsBeforeUseCase(t *testing.T) {
	withUsers(t, func(f *fixture) {
		rec := f.GetMeAnonymous(t)
		wantProblem(t, rec, http.StatusUnauthorized, problem.TypeUnauthorized)
		if challenge := rec.Header().Get("WWW-Authenticate"); challenge != "Bearer" {
			t.Fatalf("WWW-Authenticate = %q, want Bearer", challenge)
		}
	})
}

func TestGetMeMissingProfileReturnsNotFoundProblem(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.Exec(t, "ALTER TABLE identity_bindings DROP CONSTRAINT identity_bindings_user_id_fkey")
		f.Exec(t, "DELETE FROM profiles")
		rec := f.GetMe(t)
		wantProblem(t, rec, http.StatusNotFound, problem.TypeNotFound)
		body := rec.Body.String()
		if strings.Contains(body, "profile:") || strings.Contains(body, "users: me") {
			t.Fatalf("problem response leaked internal error: %s", body)
		}
	})
}

func TestWrongMethodReturnsMethodNotAllowedProblem(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")

		rec := f.Do(t, http.MethodPost, "/v1/users/me", true)
		wantProblem(t, rec, http.StatusMethodNotAllowed, problem.TypeMethodNotAllowed)
		if allow := rec.Header().Get("Allow"); !strings.Contains(allow, http.MethodGet) {
			t.Fatalf("Allow = %q, want GET", allow)
		}
	})
}

func TestUnexpectedStoreErrorReturnsSafeInternalProblem(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.Exec(t, "ALTER TABLE profiles RENAME TO profiles_unavailable")

		rec := f.GetMe(t)
		wantProblem(t, rec, http.StatusInternalServerError, problem.TypeInternal)
		body := rec.Body.String()
		for _, leaked := range []string{"profiles", "SQLSTATE", "query profile", "users: me"} {
			if strings.Contains(body, leaked) {
				t.Fatalf("problem response leaked %q: %s", leaked, body)
			}
		}
	})
}

func wantProblem(
	t *testing.T,
	rec *httptest.ResponseRecorder,
	status int,
	typeURI string,
) problem.Problem {
	t.Helper()
	if rec.Code != status {
		t.Fatalf("status = %d, want %d; body: %s", rec.Code, status, rec.Body.String())
	}
	if contentType := rec.Header().Get("Content-Type"); contentType != problem.ContentType {
		t.Fatalf("Content-Type = %q, want %q", contentType, problem.ContentType)
	}
	var p problem.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("decode problem response: %v; body: %s", err, rec.Body.String())
	}
	if p.Status != status {
		t.Fatalf("problem status = %d, want %d", p.Status, status)
	}
	if p.Type != typeURI {
		t.Fatalf("problem type = %q, want %q", p.Type, typeURI)
	}
	if p.Title != http.StatusText(status) {
		t.Fatalf("problem title = %q, want %q", p.Title, http.StatusText(status))
	}
	if p.Detail == "" {
		t.Fatal("problem detail is empty")
	}
	return p
}

func TestHTTPAndMCPReturnSameProfile(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")

		rec := f.GetMe(t)
		if rec.Code != http.StatusOK {
			t.Fatalf("HTTP status = %d, want %d; body: %s", rec.Code, http.StatusOK, rec.Body.String())
		}
		var httpProfile api.Profile
		if err := json.Unmarshal(rec.Body.Bytes(), &httpProfile); err != nil {
			t.Fatalf("decode HTTP profile: %v", err)
		}

		session := f.ConnectMCP(t)
		tools, err := session.ListTools(context.Background(), nil)
		if err != nil {
			t.Fatalf("list MCP tools: %v", err)
		}
		var tool *mcp.Tool
		for _, candidate := range tools.Tools {
			if candidate.Name == "get_my_profile" {
				tool = candidate
				break
			}
		}
		if tool == nil {
			t.Fatal("get_my_profile tool was not registered")
		}
		if marker, _ := tool.Meta["openai/profile"].(bool); !marker {
			t.Fatalf("openai/profile marker = %v, want true", tool.Meta["openai/profile"])
		}
		if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
			t.Fatalf("tool annotations = %+v, want readOnlyHint", tool.Annotations)
		}
		if tool.OutputSchema == nil {
			t.Fatal("tool output schema is missing")
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
		if err != nil {
			t.Fatalf("call get_my_profile: %v", err)
		}
		if result.IsError {
			t.Fatalf("get_my_profile returned tool error: %s", toolResultText(result))
		}
		toolProfile := decodeToolProfile(t, result)
		if toolProfile.ID != httpProfile.Id {
			t.Fatalf("tool ID = %q, HTTP ID = %q", toolProfile.ID, httpProfile.Id)
		}
		if httpProfile.Name == nil || toolProfile.Name != *httpProfile.Name {
			t.Fatalf("tool name = %q, HTTP name = %v", toolProfile.Name, httpProfile.Name)
		}
	})
}

func TestMCPProfileToolCannotSelectAnotherUser(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		other := identity.Actor{UserID: "22222222-2222-4222-8222-222222222222"}
		f.SeedProfile(t, other, "Grace Hopper")

		session := f.ConnectMCP(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		result, err := session.CallTool(ctx, &mcp.CallToolParams{
			Name:      "get_my_profile",
			Arguments: map[string]any{"user_id": other.UserID},
		})
		if err == nil && (result == nil || !result.IsError) {
			if result != nil {
				t.Fatalf("tool accepted a user selector and returned %s", toolResultText(result))
			}
			t.Fatal("tool accepted a user selector")
		}

		result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
		if err != nil {
			t.Fatalf("call get_my_profile: %v", err)
		}
		if result.IsError {
			t.Fatalf("get_my_profile returned tool error: %s", toolResultText(result))
		}
		profile := decodeToolProfile(t, result)
		if profile.ID != testUserID {
			t.Fatalf("tool returned ID %q, want authenticated user %q", profile.ID, testUserID)
		}
		if profile.ID == other.UserID || profile.Name == "Grace Hopper" {
			t.Fatalf("tool returned another user's profile: %+v", profile)
		}
	})
}

func TestMCPMissingCredentialsChallengePointsToMetadata(t *testing.T) {
	withUsers(t, func(f *fixture) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.baseURL+"/mcp", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("build MCP request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		resp, err := f.server.Client().Do(req)
		if err != nil {
			t.Fatalf("request MCP without credentials: %v", err)
		}
		defer func() {
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusUnauthorized)
		}

		challenges, err := oauthex.ParseWWWAuthenticate(resp.Header.Values("WWW-Authenticate"))
		if err != nil {
			t.Fatalf("parse WWW-Authenticate: %v", err)
		}
		var metadataURL string
		for _, challenge := range challenges {
			if challenge.Scheme == "bearer" {
				metadataURL = challenge.Params["resource_metadata"]
				break
			}
		}
		if metadataURL == "" {
			t.Fatalf("WWW-Authenticate = %q, want resource_metadata", resp.Header.Values("WWW-Authenticate"))
		}

		metadataResp, err := f.server.Client().Get(metadataURL)
		if err != nil {
			t.Fatalf("get resource metadata %s: %v", metadataURL, err)
		}
		defer func() {
			_ = metadataResp.Body.Close()
		}()
		if metadataResp.StatusCode != http.StatusOK {
			t.Fatalf("metadata status = %d, want %d", metadataResp.StatusCode, http.StatusOK)
		}
		var metadata oauthex.ProtectedResourceMetadata
		if err := json.NewDecoder(metadataResp.Body).Decode(&metadata); err != nil {
			t.Fatalf("decode resource metadata: %v", err)
		}
		if metadata.Resource != f.baseURL+"/mcp" {
			t.Fatalf("metadata resource = %q, want %q", metadata.Resource, f.baseURL+"/mcp")
		}
		if len(metadata.AuthorizationServers) != 1 || metadata.AuthorizationServers[0] != f.provider.Issuer {
			t.Fatalf("metadata authorization servers = %v, want [%s]", metadata.AuthorizationServers, f.provider.Issuer)
		}
		if !contains(metadata.ScopesSupported, identity.MCPScopeProfileRead) ||
			!contains(metadata.ScopesSupported, identity.MCPScopeOfflineAccess) {
			t.Fatalf("metadata scopes = %v, want profile:read and offline_access", metadata.ScopesSupported)
		}

		aliasResp, err := f.server.Client().Get(f.baseURL + "/.well-known/oauth-protected-resource")
		if err != nil {
			t.Fatalf("get root metadata alias: %v", err)
		}
		defer func() {
			_ = aliasResp.Body.Close()
		}()
		if aliasResp.StatusCode != http.StatusOK {
			t.Fatalf("root metadata status = %d, want %d", aliasResp.StatusCode, http.StatusOK)
		}
	})
}

func TestMCPDisallowedOriginIsRejected(t *testing.T) {
	withUsers(t, func(f *fixture) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, f.baseURL+"/mcp", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("build MCP request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+f.mcpToken(t, f.actor.UserID, identity.MCPScopeProfileRead))
		req.Header.Set("Origin", "https://evil.example")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		resp, err := f.server.Client().Do(req)
		if err != nil {
			t.Fatalf("request MCP with disallowed Origin: %v", err)
		}
		defer func() {
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusForbidden)
		}
		if contentType := resp.Header.Get("Content-Type"); contentType != problem.ContentType {
			t.Fatalf("Content-Type = %q, want %q", contentType, problem.ContentType)
		}
		var p problem.Problem
		if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
			t.Fatalf("decode problem response: %v", err)
		}
		if p.Type != problem.TypeForbidden || p.Status != http.StatusForbidden {
			t.Fatalf("problem = %+v, want forbidden 403", p)
		}
	})
}

func TestMCPDomainErrorReturnsSafeToolResult(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.Exec(t, "ALTER TABLE identity_bindings DROP CONSTRAINT identity_bindings_user_id_fkey")
		f.Exec(t, "DELETE FROM profiles")
		session := f.ConnectMCP(t)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
		if err != nil {
			t.Fatalf("call get_my_profile: %v", err)
		}
		if !result.IsError {
			t.Fatalf("expected tool error result, got %+v", result)
		}
		text := toolResultText(result)
		if !strings.Contains(text, "profile not found") {
			t.Fatalf("tool error = %q, want safe profile not found", text)
		}
		for _, leaked := range []string{"users: me", "query profile", "SQLSTATE", "profiles"} {
			if strings.Contains(text, leaked) {
				t.Fatalf("tool error leaked %q: %s", leaked, text)
			}
		}
	})
}

type toolProfile struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func decodeToolProfile(t *testing.T, result *mcp.CallToolResult) toolProfile {
	t.Helper()
	if result.StructuredContent == nil {
		t.Fatalf("tool result has no structured content: %s", toolResultText(result))
	}
	data, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatalf("marshal structured content: %v", err)
	}
	var profile toolProfile
	if err := json.Unmarshal(data, &profile); err != nil {
		t.Fatalf("decode structured content %s: %v", data, err)
	}
	return profile
}

func toolResultText(result *mcp.CallToolResult) string {
	var text strings.Builder
	for _, content := range result.Content {
		if block, ok := content.(*mcp.TextContent); ok {
			text.WriteString(block.Text)
		}
	}
	return text.String()
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func assertSchemasRemoved(t *testing.T, schemas []string) {
	t.Helper()
	baseDSN := os.Getenv("FRAMEWORK_TEST_DATABASE_URL")
	if baseDSN == "" {
		t.Error("FRAMEWORK_TEST_DATABASE_URL is not set during cleanup verification")
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Errorf("connect admin database to verify schema cleanup: %v", err)
		return
	}
	defer func() {
		_ = admin.Close(ctx)
	}()
	for _, schema := range schemas {
		var exists bool
		if err := admin.QueryRow(ctx, "SELECT to_regnamespace($1) IS NOT NULL", schema).Scan(&exists); err != nil {
			t.Errorf("check schema %s: %v", schema, err)
			continue
		}
		if exists {
			t.Errorf("schema %s still exists after cleanup", schema)
		}
	}
}

type browserLogin struct {
	initialCookies []*http.Cookie
	finalCookies   []*http.Cookie
	callbackURL    string
	callbackResp   *http.Response
}

func startBrowserLogin(f *fixture, subject, returnTo string) ([]*http.Cookie, string, error) {
	loginURL := f.baseURL + identity.AuthLoginPath
	if returnTo != "" {
		loginURL += "?return=" + url.QueryEscape(returnTo)
	}
	resp, err := noRedirectClient.Get(loginURL)
	if err != nil {
		return nil, "", err
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		return nil, "", fmt.Errorf("login status %d: %s", resp.StatusCode, body)
	}
	cookies := resp.Cookies()
	authURL, err := url.Parse(resp.Header.Get("Location"))
	if err != nil {
		return nil, "", err
	}
	query := authURL.Query()
	query.Set("login_hint", subject)
	authURL.RawQuery = query.Encode()

	authResp, err := noRedirectClient.Get(authURL.String())
	if err != nil {
		return cookies, "", err
	}
	authBody, _ := io.ReadAll(authResp.Body)
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusFound {
		return cookies, "", fmt.Errorf("authorize status %d: %s", authResp.StatusCode, authBody)
	}
	return cookies, authResp.Header.Get("Location"), nil
}

func completeBrowserLogin(f *fixture, cookies []*http.Cookie, callbackURL string) ([]*http.Cookie, *http.Response, error) {
	req, err := http.NewRequest(http.MethodGet, callbackURL, nil)
	if err != nil {
		return cookies, nil, err
	}
	addBrowserCookies(req, cookies)
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		return cookies, nil, err
	}
	merged := mergeBrowserCookies(cookies, resp.Cookies())
	return merged, resp, nil
}

func loginBrowser(t *testing.T, f *fixture, subject, returnTo string) browserLogin {
	t.Helper()
	initial, callbackURL, err := startBrowserLogin(f, subject, returnTo)
	if err != nil {
		t.Fatalf("start browser login: %v", err)
	}
	final, resp, err := completeBrowserLogin(f, initial, callbackURL)
	if err != nil {
		t.Fatalf("complete browser login: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("callback status = %d, want %d", resp.StatusCode, http.StatusSeeOther)
	}
	return browserLogin{
		initialCookies: initial,
		finalCookies:   final,
		callbackURL:    callbackURL,
		callbackResp:   resp,
	}
}

func addBrowserCookies(req *http.Request, cookies []*http.Cookie) {
	for _, cookie := range cookies {
		if cookie == nil || cookie.Name == "" || cookie.Value == "" {
			continue
		}
		req.AddCookie(&http.Cookie{Name: cookie.Name, Value: cookie.Value})
	}
}

func mergeBrowserCookies(current, updates []*http.Cookie) []*http.Cookie {
	byName := make(map[string]*http.Cookie, len(current)+len(updates))
	order := make([]string, 0, len(current)+len(updates))
	add := func(c *http.Cookie) {
		if c.Name == "" {
			return
		}
		if _, exists := byName[c.Name]; !exists {
			order = append(order, c.Name)
		}
		if c.MaxAge < 0 || c.Value == "" {
			delete(byName, c.Name)
			return
		}
		copyCookie := *c
		byName[c.Name] = &copyCookie
	}
	for _, c := range current {
		add(c)
	}
	for _, c := range updates {
		add(c)
	}
	result := make([]*http.Cookie, 0, len(byName))
	for _, name := range order {
		if c := byName[name]; c != nil {
			result = append(result, c)
		}
	}
	return result
}

func browserGetMe(t *testing.T, f *fixture, cookies []*http.Cookie) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, f.baseURL+"/v1/users/me", nil)
	if err != nil {
		t.Fatalf("build profile request: %v", err)
	}
	addBrowserCookies(req, cookies)
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		t.Fatalf("profile request: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read profile response: %v", err)
	}
	return resp, body
}

func browserLogout(f *fixture, cookies []*http.Cookie, origin string) (*http.Response, []*http.Cookie, error) {
	req, err := http.NewRequest(http.MethodPost, f.baseURL+identity.AuthLogoutPath, nil)
	if err != nil {
		return nil, cookies, err
	}
	addBrowserCookies(req, cookies)
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		return nil, cookies, err
	}
	merged := mergeBrowserCookies(cookies, resp.Cookies())
	return resp, merged, nil
}

var noRedirectClient = &http.Client{
	Timeout: 5 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func TestBrowserLoginCreatesProfileAndCookieReadsIt(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{
			Subject: "ada-sub",
			Email:   "ada@example.test",
			Name:    "Ada Lovelace",
		})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()
		if location := login.callbackResp.Header.Get("Location"); location != "/v1/users/me" {
			t.Fatalf("callback redirect = %q, want /v1/users/me", location)
		}
		findSessionCookie := func() *http.Cookie {
			for _, c := range login.callbackResp.Cookies() {
				if c.Name == identity.SessionCookieName {
					return c
				}
			}
			return nil
		}
		sessionCookie := findSessionCookie()
		if sessionCookie == nil {
			t.Fatal("callback did not set session cookie")
		}
		if !sessionCookie.HttpOnly || sessionCookie.SameSite != http.SameSiteLaxMode {
			t.Fatalf("session cookie attributes = %+v", sessionCookie)
		}
		if sessionCookie.Value == "" {
			t.Fatal("session cookie value is empty")
		}

		resp, body := browserGetMe(t, f, login.finalCookies)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("profile status = %d, want %d: %s", resp.StatusCode, http.StatusOK, body)
		}
		var profile api.Profile
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatalf("decode profile: %v", err)
		}
		if profile.Id == "" || profile.Name == nil || *profile.Name != "Ada Lovelace" {
			t.Fatalf("profile = %+v", profile)
		}
		var profiles, bindings int
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM profiles").Scan(&profiles); err != nil {
			t.Fatalf("count profiles: %v", err)
		}
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM identity_bindings").Scan(&bindings); err != nil {
			t.Fatalf("count bindings: %v", err)
		}
		if profiles != 1 || bindings != 1 {
			t.Fatalf("profiles=%d bindings=%d, want 1 and 1", profiles, bindings)
		}
	})
}

func TestConcurrentFirstLoginsProduceOneProfile(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})

		type loginStart struct {
			cookies     []*http.Cookie
			callbackURL string
		}
		starts := make([]loginStart, 2)
		for i := range starts {
			cookies, callbackURL, err := startBrowserLogin(f, "ada-sub", "/v1/users/me")
			if err != nil {
				t.Fatalf("start login %d: %v", i, err)
			}
			starts[i] = loginStart{cookies: cookies, callbackURL: callbackURL}
		}

		start := make(chan struct{})
		results := make([][]*http.Cookie, len(starts))
		errs := make([]error, len(starts))
		var wg sync.WaitGroup
		for i := range starts {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				<-start
				cookies, resp, err := completeBrowserLogin(f, starts[index].cookies, starts[index].callbackURL)
				if err == nil {
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusSeeOther {
						err = fmt.Errorf("callback status %d", resp.StatusCode)
					}
				}
				results[index] = cookies
				errs[index] = err
			}(i)
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("callback %d: %v", i, err)
			}
		}

		var ids []string
		for i, cookies := range results {
			resp, body := browserGetMe(t, f, cookies)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("profile %d status = %d: %s", i, resp.StatusCode, body)
			}
			var profile api.Profile
			if err := json.Unmarshal(body, &profile); err != nil {
				t.Fatalf("decode profile %d: %v", i, err)
			}
			ids = append(ids, profile.Id)
		}
		if ids[0] != ids[1] {
			t.Fatalf("concurrent logins produced IDs %q and %q", ids[0], ids[1])
		}
		var profiles, bindings int
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM profiles").Scan(&profiles); err != nil {
			t.Fatalf("count profiles: %v", err)
		}
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM identity_bindings").Scan(&bindings); err != nil {
			t.Fatalf("count bindings: %v", err)
		}
		if profiles != 1 || bindings != 1 {
			t.Fatalf("profiles=%d bindings=%d, want 1 and 1", profiles, bindings)
		}
	})
}

func TestBrowserLoginRejectsWrongStateNonceAndReplay(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})

		t.Run("wrong state", func(t *testing.T) {
			cookies, callbackURL, err := startBrowserLogin(f, "ada-sub", "/v1/users/me")
			if err != nil {
				t.Fatalf("start login: %v", err)
			}
			parsed, err := url.Parse(callbackURL)
			if err != nil {
				t.Fatalf("parse callback: %v", err)
			}
			q := parsed.Query()
			q.Set("state", "wrong-state")
			parsed.RawQuery = q.Encode()
			merged, resp, err := completeBrowserLogin(f, cookies, parsed.String())
			if err != nil {
				t.Fatalf("callback: %v", err)
			}
			defer func() {
				_ = resp.Body.Close()
			}()
			wantProblemStatus(t, resp, http.StatusBadRequest)
			profileResp, _ := browserGetMe(t, f, merged)
			if profileResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("profile after wrong state = %d, want 401", profileResp.StatusCode)
			}
		})

		t.Run("wrong nonce", func(t *testing.T) {
			cookies, callbackURL, err := startBrowserLogin(f, "ada-sub", "/v1/users/me")
			if err != nil {
				t.Fatalf("start login: %v", err)
			}
			f.provider.SetNonceOverride("wrong-nonce")
			merged, resp, err := completeBrowserLogin(f, cookies, callbackURL)
			f.provider.SetNonceOverride("")
			if err != nil {
				t.Fatalf("callback: %v", err)
			}
			defer func() {
				_ = resp.Body.Close()
			}()
			wantProblemStatus(t, resp, http.StatusBadRequest)
			profileResp, _ := browserGetMe(t, f, merged)
			if profileResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("profile after wrong nonce = %d, want 401", profileResp.StatusCode)
			}
		})

		t.Run("replayed callback", func(t *testing.T) {
			initial, callbackURL, err := startBrowserLogin(f, "ada-sub", "/v1/users/me")
			if err != nil {
				t.Fatalf("start login: %v", err)
			}
			final, resp, err := completeBrowserLogin(f, initial, callbackURL)
			if err != nil {
				t.Fatalf("callback: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusSeeOther {
				t.Fatalf("first callback status = %d, want 303", resp.StatusCode)
			}

			for _, replayCookies := range [][]*http.Cookie{initial, final} {
				merged, replayResp, err := completeBrowserLogin(f, replayCookies, callbackURL)
				if err != nil {
					t.Fatalf("replay callback: %v", err)
				}
				_ = merged
				wantProblemStatus(t, replayResp, http.StatusBadRequest)
				_ = replayResp.Body.Close()
			}
			profileResp, _ := browserGetMe(t, f, final)
			if profileResp.StatusCode != http.StatusOK {
				t.Fatalf("profile after replay attempt = %d, want 200", profileResp.StatusCode)
			}
		})
	})
}

func TestLogoutRevokesSessionAndRejectsCrossOrigin(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()

		crossResp, crossCookies, err := browserLogout(f, login.finalCookies, "https://evil.example")
		if err != nil {
			t.Fatalf("cross-origin logout: %v", err)
		}
		wantProblemStatus(t, crossResp, http.StatusForbidden)
		_ = crossResp.Body.Close()
		profileResp, _ := browserGetMe(t, f, crossCookies)
		if profileResp.StatusCode != http.StatusOK {
			t.Fatalf("profile after rejected logout = %d, want 200", profileResp.StatusCode)
		}

		logoutResp, _, err := browserLogout(f, login.finalCookies, f.baseURL)
		if err != nil {
			t.Fatalf("logout: %v", err)
		}
		_ = logoutResp.Body.Close()
		if logoutResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("logout status = %d, want %d", logoutResp.StatusCode, http.StatusSeeOther)
		}
		if location := logoutResp.Header.Get("Location"); !strings.HasPrefix(location, f.provider.Server.URL+"/logout") {
			t.Fatalf("logout redirect = %q, want provider logout endpoint", location)
		}
		profileResp, _ = browserGetMe(t, f, login.finalCookies)
		if profileResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("profile after logout = %d, want 401", profileResp.StatusCode)
		}
	})
}

func TestDisableThenReactivateInvalidatesBothBrowserSessions(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		loginOne := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = loginOne.callbackResp.Body.Close()
		}()
		loginTwo := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = loginTwo.callbackResp.Body.Close()
		}()

		resp, body := browserGetMe(t, f, loginOne.finalCookies)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("first profile status = %d: %s", resp.StatusCode, body)
		}
		var profile api.Profile
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatalf("decode profile: %v", err)
		}
		actor := identity.Actor{UserID: profile.Id}
		if err := f.service.DisableAccount(context.Background(), actor); err != nil {
			t.Fatalf("disable account: %v", err)
		}

		blockedCookies, blockedCallbackURL, err := startBrowserLogin(f, "ada-sub", "/v1/users/me")
		if err != nil {
			t.Fatalf("start blocked login: %v", err)
		}
		_, blockedResp, err := completeBrowserLogin(f, blockedCookies, blockedCallbackURL)
		if err != nil {
			t.Fatalf("blocked callback: %v", err)
		}
		wantProblemStatus(t, blockedResp, http.StatusForbidden)
		_ = blockedResp.Body.Close()

		if err := f.service.ReactivateAccount(context.Background(), actor); err != nil {
			t.Fatalf("reactivate account: %v", err)
		}
		for i, cookies := range [][]*http.Cookie{loginOne.finalCookies, loginTwo.finalCookies} {
			oldResp, _ := browserGetMe(t, f, cookies)
			if oldResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("old session %d after reactivation = %d, want 401", i, oldResp.StatusCode)
			}
		}

		fresh := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = fresh.callbackResp.Body.Close()
		}()
		freshResp, freshBody := browserGetMe(t, f, fresh.finalCookies)
		if freshResp.StatusCode != http.StatusOK {
			t.Fatalf("fresh profile status = %d: %s", freshResp.StatusCode, freshBody)
		}
		var freshProfile api.Profile
		if err := json.Unmarshal(freshBody, &freshProfile); err != nil {
			t.Fatalf("decode fresh profile: %v", err)
		}
		if freshProfile.Id != profile.Id {
			t.Fatalf("fresh login ID = %q, want %q", freshProfile.Id, profile.Id)
		}
		var version int64
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT session_version FROM identity_bindings WHERE user_id = $1::uuid",
			profile.Id,
		).Scan(&version); err != nil {
			t.Fatalf("read session version: %v", err)
		}
		if version != 1 {
			t.Fatalf("session version = %d, want 1", version)
		}
	})
}

func TestLandingRouteCompletesLoginReturnAndLogoutPaths(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})

		assertLanding := func(label string) {
			t.Helper()
			resp, err := noRedirectClient.Get(f.baseURL + "/")
			if err != nil {
				t.Fatalf("%s landing request: %v", label, err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s landing status = %d, want 200: %s", label, resp.StatusCode, body)
			}
			if contentType := resp.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/html") {
				t.Fatalf("%s landing Content-Type = %q, want text/html", label, contentType)
			}
		}

		plain := loginBrowser(t, f, "ada-sub", "")
		defer func() {
			_ = plain.callbackResp.Body.Close()
		}()
		if location := plain.callbackResp.Header.Get("Location"); location != "/" {
			t.Fatalf("plain login redirect = %q, want /", location)
		}
		assertLanding("plain login")

		rejected := loginBrowser(t, f, "ada-sub", "https://evil.example/")
		defer func() {
			_ = rejected.callbackResp.Body.Close()
		}()
		if location := rejected.callbackResp.Header.Get("Location"); location != "/" {
			t.Fatalf("rejected return redirect = %q, want /", location)
		}
		assertLanding("rejected return")

		logoutResp, _, err := browserLogout(f, rejected.finalCookies, f.baseURL)
		if err != nil {
			t.Fatalf("logout: %v", err)
		}
		_ = logoutResp.Body.Close()
		if logoutResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("logout status = %d, want 303", logoutResp.StatusCode)
		}
		providerLogoutURL := logoutResp.Header.Get("Location")
		if !strings.HasPrefix(providerLogoutURL, f.provider.Server.URL+"/logout") {
			t.Fatalf("logout redirect = %q, want provider logout", providerLogoutURL)
		}
		providerResp, err := noRedirectClient.Get(providerLogoutURL)
		if err != nil {
			t.Fatalf("provider logout request: %v", err)
		}
		_ = providerResp.Body.Close()
		if providerResp.StatusCode != http.StatusFound {
			t.Fatalf("provider logout status = %d, want 302", providerResp.StatusCode)
		}
		if location := providerResp.Header.Get("Location"); location != f.baseURL+"/" {
			t.Fatalf("provider logout redirect = %q, want %q", location, f.baseURL+"/")
		}
		assertLanding("logout")
	})
}

func TestMissingAndUnavailableAccountsAreDistinguishedAcrossClients(t *testing.T) {
	t.Run("missing accounts reject credentials", func(t *testing.T) {
		withUsers(t, func(f *fixture) {
			f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
			login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
			defer func() {
				_ = login.callbackResp.Body.Close()
			}()
			apiToken := f.provider.MintAccessToken(
				"ada-sub", testAPIClient, f.apiAudience,
				[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
			)
			mcpToken := f.provider.MintAccessToken(
				"ada-sub", testMCPClient, f.mcpAudience,
				[]string{identity.MCPScopeProfileRead}, time.Now().Add(time.Hour),
			)
			f.Exec(t, "DELETE FROM identity_bindings")

			browserResp, browserBody := browserGetMe(t, f, login.finalCookies)
			if browserResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("browser missing-account status = %d, want 401: %s", browserResp.StatusCode, browserBody)
			}
			apiResp, apiBody := apiProfileRequest(t, f, apiToken, nil)
			if apiResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("API missing-account status = %d, want 401: %s", apiResp.StatusCode, apiBody)
			}
			if challenge := apiResp.Header.Get("WWW-Authenticate"); !strings.Contains(challenge, "invalid_token") {
				t.Fatalf("API challenge = %q, want invalid_token", challenge)
			}
			mcpResp, mcpBody := mcpRawRequest(t, f, mcpToken, nil)
			if mcpResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("MCP missing-account status = %d, want 401: %s", mcpResp.StatusCode, mcpBody)
			}
			if challenge := strings.Join(mcpResp.Header.Values("WWW-Authenticate"), " "); !strings.Contains(challenge, "invalid_token") {
				t.Fatalf("MCP challenge = %q, want invalid_token", challenge)
			}
		})
	})

	t.Run("unavailable account store returns safe server errors", func(t *testing.T) {
		withUsers(t, func(f *fixture) {
			f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
			login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
			defer func() {
				_ = login.callbackResp.Body.Close()
			}()
			apiToken := f.provider.MintAccessToken(
				"ada-sub", testAPIClient, f.apiAudience,
				[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
			)
			mcpToken := f.provider.MintAccessToken(
				"ada-sub", testMCPClient, f.mcpAudience,
				[]string{identity.MCPScopeProfileRead}, time.Now().Add(time.Hour),
			)
			f.Exec(t, "ALTER TABLE identity_bindings RENAME TO identity_bindings_unavailable")

			assertSafe := func(label string, status int, challenge string, body []byte) {
				t.Helper()
				if status != http.StatusInternalServerError {
					t.Fatalf("%s status = %d, want 500: %s", label, status, body)
				}
				if challenge != "" {
					t.Fatalf("%s unexpectedly returned WWW-Authenticate %q", label, challenge)
				}
				for _, leaked := range []string{"identity_bindings", "SQLSTATE", "query active", "users: active"} {
					if strings.Contains(string(body), leaked) {
						t.Fatalf("%s leaked %q: %s", label, leaked, body)
					}
				}
			}

			browserResp, browserBody := browserGetMe(t, f, login.finalCookies)
			assertSafe("browser", browserResp.StatusCode, browserResp.Header.Get("WWW-Authenticate"), browserBody)
			if browserResp.Header.Get("Content-Type") != problem.ContentType {
				t.Fatalf("browser Content-Type = %q, want problem", browserResp.Header.Get("Content-Type"))
			}

			apiResp, apiBody := apiProfileRequest(t, f, apiToken, nil)
			assertSafe("API", apiResp.StatusCode, apiResp.Header.Get("WWW-Authenticate"), apiBody)
			if apiResp.Header.Get("Content-Type") != problem.ContentType {
				t.Fatalf("API Content-Type = %q, want problem", apiResp.Header.Get("Content-Type"))
			}

			mcpResp, mcpBody := mcpRawRequest(t, f, mcpToken, nil)
			assertSafe("MCP", mcpResp.StatusCode, strings.Join(mcpResp.Header.Values("WWW-Authenticate"), " "), mcpBody)
		})
	})
}

func apiPatchRequest(
	t *testing.T,
	f *fixture,
	token string,
	cookies []*http.Cookie,
	origin string,
	body string,
) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPatch, f.baseURL+"/v1/users/me", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build PATCH profile request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	addBrowserCookies(req, cookies)
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		t.Fatalf("PATCH profile request: %v", err)
	}
	responseBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read PATCH profile response: %v", err)
	}
	return resp, responseBody
}

func (f *fixture) apiWriteToken(t *testing.T, subject string, scopes ...string) string {
	t.Helper()
	return f.provider.MintAccessToken(
		subject,
		testAPIClient,
		f.apiAudience,
		scopes,
		time.Now().Add(time.Hour),
	)
}

func profileDisplayName(t *testing.T, f *fixture, userID string) string {
	t.Helper()
	var name string
	if err := f.pool.QueryRow(
		context.Background(),
		"SELECT display_name FROM profiles WHERE id = $1::uuid",
		userID,
	).Scan(&name); err != nil {
		t.Fatalf("read display name: %v", err)
	}
	return name
}

func TestBrowserAndAPITokenUpdateProfileEndToEnd(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()
		profileResp, body := browserGetMe(t, f, login.finalCookies)
		if profileResp.StatusCode != http.StatusOK {
			t.Fatalf("initial browser profile status = %d: %s", profileResp.StatusCode, body)
		}
		var initial api.Profile
		if err := json.Unmarshal(body, &initial); err != nil {
			t.Fatalf("decode initial profile: %v", err)
		}

		browserResp, browserBody := apiPatchRequest(
			t, f, "", login.finalCookies, f.baseURL, `{"name":"Grace Hopper"}`,
		)
		if browserResp.StatusCode != http.StatusOK {
			t.Fatalf("browser PATCH status = %d, want 200: %s", browserResp.StatusCode, browserBody)
		}
		var updated api.Profile
		if err := json.Unmarshal(browserBody, &updated); err != nil {
			t.Fatalf("decode browser PATCH response: %v", err)
		}
		if updated.Id != initial.Id || updated.Name == nil || *updated.Name != "Grace Hopper" {
			t.Fatalf("browser PATCH profile = %+v, initial ID %q", updated, initial.Id)
		}
		if got := profileDisplayName(t, f, initial.Id); got != "Grace Hopper" {
			t.Fatalf("display name after browser PATCH = %q", got)
		}

		mcpToken := f.mcpToken(t, "ada-sub", identity.MCPScopeProfileRead)
		session := f.ConnectMCPWithToken(t, mcpToken)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
		if err != nil {
			t.Fatalf("MCP read after browser update: %v", err)
		}
		if result.IsError {
			t.Fatalf("MCP read after browser update tool error: %s", toolResultText(result))
		}
		if profile := decodeToolProfile(t, result); profile.ID != initial.Id || profile.Name != "Grace Hopper" {
			t.Fatalf("MCP profile after browser update = %+v", profile)
		}

		writeToken := f.apiWriteToken(t, "ada-sub", identity.APIScopeProfileWrite)
		apiResp, apiBody := apiPatchRequest(
			t, f, writeToken, nil, "", `{"name":"Katherine Johnson"}`,
		)
		if apiResp.StatusCode != http.StatusOK {
			t.Fatalf("API PATCH status = %d, want 200: %s", apiResp.StatusCode, apiBody)
		}
		if got := profileDisplayName(t, f, initial.Id); got != "Katherine Johnson" {
			t.Fatalf("display name after API PATCH = %q", got)
		}
		result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
		if err != nil {
			t.Fatalf("MCP read after API update: %v", err)
		}
		if result.IsError {
			t.Fatalf("MCP read after API update tool error: %s", toolResultText(result))
		}
		if profile := decodeToolProfile(t, result); profile.ID != initial.Id || profile.Name != "Katherine Johnson" {
			t.Fatalf("MCP profile after API update = %+v", profile)
		}
	})
}

func TestUpdateProfileValidationConflictLimitsAndUnchangedRow(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		unchanged := func(label string) {
			t.Helper()
			if got := profileDisplayName(t, f, f.actor.UserID); got != "Ada Lovelace" {
				t.Fatalf("%s changed display name to %q", label, got)
			}
		}

		t.Run("missing required name is 400", func(t *testing.T) {
			resp, body := apiPatchRequest(t, f, token, nil, "", `{}`)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("missing-name status = %d, want 400: %s", resp.StatusCode, body)
			}
			if resp.Header.Get("Content-Type") != problem.ContentType {
				t.Fatalf("missing-name Content-Type = %q", resp.Header.Get("Content-Type"))
			}
			unchanged("missing name")
		})

		t.Run("missing body is 400", func(t *testing.T) {
			resp, body := apiPatchRequest(t, f, token, nil, "", ``)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("missing-body status = %d, want 400: %s", resp.StatusCode, body)
			}
			unchanged("missing body")
		})

		for _, tc := range []struct {
			name string
			body string
		}{
			{name: "too long", body: `{"name":"` + strings.Repeat("x", 201) + `"}`},
			{name: "blank", body: `{"name":"   "}`},
			{name: "control character", body: `{"name":"Ada\nLovelace"}`},
		} {
			t.Run("domain violation "+tc.name+" is 422 with pointer", func(t *testing.T) {
				resp, responseBody := apiPatchRequest(t, f, token, nil, "", tc.body)
				if resp.StatusCode != http.StatusUnprocessableEntity {
					t.Fatalf("status = %d, want 422: %s", resp.StatusCode, responseBody)
				}
				if resp.Header.Get("Content-Type") != problem.ContentType {
					t.Fatalf("Content-Type = %q", resp.Header.Get("Content-Type"))
				}
				var p problem.Problem
				if err := json.Unmarshal(responseBody, &p); err != nil {
					t.Fatalf("decode validation problem: %v", err)
				}
				if p.Type != problem.TypeValidation || len(p.Errors) == 0 || p.Errors[0].Pointer != "/name" {
					t.Fatalf("validation problem = %+v", p)
				}
				unchanged("domain violation")
			})
		}

		t.Run("wrapped conflict is 409", func(t *testing.T) {
			f.Exec(t, `CREATE OR REPLACE FUNCTION force_profile_conflict() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					RAISE EXCEPTION 'simulated conflict' USING ERRCODE = '23505';
				END $$`)
			f.Exec(t, `CREATE TRIGGER force_profile_conflict BEFORE UPDATE ON profiles
				FOR EACH ROW EXECUTE FUNCTION force_profile_conflict()`)
			resp, body := apiPatchRequest(t, f, token, nil, "", `{"name":"Grace Hopper"}`)
			if resp.StatusCode != http.StatusConflict {
				t.Fatalf("conflict status = %d, want 409: %s", resp.StatusCode, body)
			}
			if resp.Header.Get("Content-Type") != problem.ContentType {
				t.Fatalf("conflict Content-Type = %q", resp.Header.Get("Content-Type"))
			}
			var p problem.Problem
			if err := json.Unmarshal(body, &p); err != nil {
				t.Fatalf("decode conflict problem: %v", err)
			}
			if p.Type != problem.TypeConflict || p.Status != http.StatusConflict {
				t.Fatalf("conflict problem = %+v", p)
			}
			unchanged("conflict")
		})

		t.Run("oversized body is 413", func(t *testing.T) {
			oversized := `{"name":"` + strings.Repeat("x", 20*1024) + `"}`
			resp, body := apiPatchRequest(t, f, token, nil, "", oversized)
			if resp.StatusCode != http.StatusRequestEntityTooLarge {
				t.Fatalf("oversized status = %d, want 413: %s", resp.StatusCode, body)
			}
			if resp.Header.Get("Content-Type") != problem.ContentType {
				t.Fatalf("oversized Content-Type = %q", resp.Header.Get("Content-Type"))
			}
			unchanged("oversized body")
		})
	})
}

func TestUpdateProfileRejectsCrossOriginAndReadOnlyWrites(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()
		_, body := browserGetMe(t, f, login.finalCookies)
		var profile api.Profile
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatalf("decode profile: %v", err)
		}
		unchanged := func(label string) {
			t.Helper()
			if got := profileDisplayName(t, f, profile.Id); got != "Ada Lovelace" {
				t.Fatalf("%s changed display name to %q", label, got)
			}
		}

		crossResp, crossBody := apiPatchRequest(
			t, f, "", login.finalCookies, "https://evil.example", `{"name":"Cross Origin"}`,
		)
		if crossResp.StatusCode != http.StatusForbidden {
			t.Fatalf("cross-origin status = %d, want 403: %s", crossResp.StatusCode, crossBody)
		}
		unchanged("cross-origin PATCH")

		readToken := f.apiToken(t, "ada-sub", identity.APIScopeProfileRead)
		readResp, readBody := apiPatchRequest(
			t, f, readToken, nil, "", `{"name":"Read Only"}`,
		)
		if readResp.StatusCode != http.StatusForbidden {
			t.Fatalf("read-only status = %d, want 403: %s", readResp.StatusCode, readBody)
		}
		if challenge := readResp.Header.Get("WWW-Authenticate"); !strings.Contains(challenge, "insufficient_scope") {
			t.Fatalf("read-only challenge = %q", challenge)
		}
		unchanged("read-only PATCH")
	})
}

func TestUpdateProfileThrottlingLeavesRowUnchanged(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		for i := 0; i < 10; i++ {
			resp, body := apiPatchRequest(t, f, token, nil, "", `{"name":"Allowed Update"}`)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("write %d status = %d, want 200: %s", i, resp.StatusCode, body)
			}
		}
		resp, body := apiPatchRequest(t, f, token, nil, "", `{"name":"Blocked Update"}`)
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("throttled write status = %d, want 429: %s", resp.StatusCode, body)
		}
		if resp.Header.Get("Content-Type") != problem.ContentType {
			t.Fatalf("throttled Content-Type = %q", resp.Header.Get("Content-Type"))
		}
		if resp.Header.Get("Retry-After") == "" {
			t.Fatal("throttled response has no Retry-After")
		}
		if got := profileDisplayName(t, f, f.actor.UserID); got != "Allowed Update" {
			t.Fatalf("display name after throttled write = %q", got)
		}
	})
}

func TestRoutesPreserveHostErrorHandlers(t *testing.T) {
	withUsers(t, func(f *fixture) {
		router := chi.NewRouter()
		router.NotFound(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Host-Handler", "not-found")
			w.WriteHeader(http.StatusTeapot)
		})
		router.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Host-Handler", "method-not-allowed")
			w.WriteHeader(http.StatusTeapot)
		})
		f.app.Routes(router)

		notFound := httptest.NewRecorder()
		router.ServeHTTP(notFound, httptest.NewRequest(http.MethodGet, "/unrelated-page", nil))
		if notFound.Code != http.StatusTeapot || notFound.Header().Get("X-Host-Handler") != "not-found" {
			t.Fatalf("custom NotFound handler replaced: status=%d header=%q", notFound.Code, notFound.Header().Get("X-Host-Handler"))
		}
		method := httptest.NewRecorder()
		router.ServeHTTP(method, httptest.NewRequest(http.MethodPost, "/v1/users/me", nil))
		if method.Code != http.StatusTeapot || method.Header().Get("X-Host-Handler") != "method-not-allowed" {
			t.Fatalf("custom MethodNotAllowed handler replaced: status=%d header=%q", method.Code, method.Header().Get("X-Host-Handler"))
		}
	})
}

func TestWriteLimitsArePerActorBehindSharedProxy(t *testing.T) {
	withUsersConfig(t, func(cfg *Config) {
		cfg.WriteRateBurst = 1
		cfg.WriteRateInterval = time.Minute
	}, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		secondActor := identity.Actor{UserID: "22222222-2222-4222-8222-222222222222"}
		f.SeedProfile(t, secondActor, "Grace Hopper")
		tokenA := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		tokenB := f.apiWriteToken(t, secondActor.UserID, identity.APIScopeProfileWrite)

		resp, body := apiPatchRequest(t, f, tokenA, nil, "", `{"name":"Ada One"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("first user write status = %d: %s", resp.StatusCode, body)
		}
		resp, body = apiPatchRequest(t, f, tokenA, nil, "", `{"name":"Ada Two"}`)
		if resp.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("same-user throttled status = %d, want 429: %s", resp.StatusCode, body)
		}
		retryAfter := resp.Header.Get("Retry-After")
		if retryAfter == "" || retryAfter == "1" {
			t.Fatalf("Retry-After = %q, want limiter-derived delay", retryAfter)
		}
		resp, body = apiPatchRequest(t, f, tokenB, nil, "", `{"name":"Grace One"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("second user behind same proxy status = %d, want 200: %s", resp.StatusCode, body)
		}
	})
}

func TestUpdateProfileDeadlineReturnsTimeoutAndLeavesRowUnchanged(t *testing.T) {
	withUsersConfig(t, func(cfg *Config) {
		cfg.RequestTimeout = 50 * time.Millisecond
	}, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.Exec(t, `CREATE OR REPLACE FUNCTION slow_profile_update() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				PERFORM pg_sleep(1);
				RETURN NEW;
			END $$`)
		f.Exec(t, `CREATE TRIGGER slow_profile_update BEFORE UPDATE ON profiles
			FOR EACH ROW EXECUTE FUNCTION slow_profile_update()`)
		token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		start := time.Now()
		resp, body := apiPatchRequest(t, f, token, nil, "", `{"name":"Too Slow"}`)
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("deadline PATCH took %s", elapsed)
		}
		if resp.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("deadline status = %d, want 504: %s", resp.StatusCode, body)
		}
		if resp.Header.Get("Content-Type") != problem.ContentType {
			t.Fatalf("deadline Content-Type = %q", resp.Header.Get("Content-Type"))
		}
		if got := profileDisplayName(t, f, f.actor.UserID); got != "Ada Lovelace" {
			t.Fatalf("deadline PATCH changed display name to %q", got)
		}
	})
}

func deleteProfileRequest(
	t *testing.T,
	f *fixture,
	token string,
	cookies []*http.Cookie,
	origin string,
	requestID string,
) (*http.Response, []byte) {
	t.Helper()
	resp, body, err := deleteProfile(f, token, cookies, origin, requestID)
	if err != nil {
		t.Fatalf("DELETE profile request: %v", err)
	}
	return resp, body
}

func deleteProfile(
	f *fixture,
	token string,
	cookies []*http.Cookie,
	origin string,
	requestID string,
) (*http.Response, []byte, error) {
	req, err := http.NewRequest(http.MethodDelete, f.baseURL+"/v1/users/me", nil)
	if err != nil {
		return nil, nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	if requestID != "" {
		req.Header.Set(telemetry.RequestIDHeader, requestID)
	}
	addBrowserCookies(req, cookies)
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	return resp, body, nil
}

type outboxRow struct {
	ID            string
	Type          string
	Payload       string
	CorrelationID string
	Status        string
	OccurredAt    time.Time
	ExpiresAt     *time.Time
}

func outboxRows(t *testing.T, f *fixture) []outboxRow {
	t.Helper()
	rows, err := f.pool.Query(
		context.Background(),
		`SELECT id::text, type, payload::text, correlation_id, status, occurred_at, expires_at
		 FROM outbox_events ORDER BY occurred_at`,
	)
	if err != nil {
		t.Fatalf("query outbox events: %v", err)
	}
	defer rows.Close()
	var events []outboxRow
	for rows.Next() {
		var event outboxRow
		if err := rows.Scan(
			&event.ID,
			&event.Type,
			&event.Payload,
			&event.CorrelationID,
			&event.Status,
			&event.OccurredAt,
			&event.ExpiresAt,
		); err != nil {
			t.Fatalf("scan outbox event: %v", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox events: %v", err)
	}
	return events
}

func TestDeleteMePendingAndLocalOnlyOutbox(t *testing.T) {
	t.Run("pending delivery default", func(t *testing.T) {
		withUsers(t, func(f *fixture) {
			f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
			login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
			defer func() {
				_ = login.callbackResp.Body.Close()
			}()
			_, body := browserGetMe(t, f, login.finalCookies)
			var profile api.Profile
			if err := json.Unmarshal(body, &profile); err != nil {
				t.Fatalf("decode profile: %v", err)
			}
			resp, responseBody := deleteProfileRequest(
				t, f, "", login.finalCookies, f.baseURL, "delete-pending-req",
			)
			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("DELETE status = %d, want 204: %s", resp.StatusCode, responseBody)
			}
			if len(responseBody) != 0 {
				t.Fatalf("204 response body = %q, want empty", responseBody)
			}
			events := outboxRows(t, f)
			if len(events) != 1 {
				t.Fatalf("outbox event count = %d, want 1", len(events))
			}
			event := events[0]
			if event.Type != "users.deleted.v1" || event.Status != "pending" {
				t.Fatalf("outbox event = %+v", event)
			}
			if event.CorrelationID != "delete-pending-req" {
				t.Fatalf("correlation_id = %q, want delete-pending-req", event.CorrelationID)
			}
			if event.ExpiresAt != nil {
				t.Fatalf("pending event expires_at = %v, want null", event.ExpiresAt)
			}
			var payload struct {
				UserID string `json:"user_id"`
			}
			if err := json.Unmarshal([]byte(event.Payload), &payload); err != nil {
				t.Fatalf("decode event payload: %v", err)
			}
			if payload.UserID != profile.Id {
				t.Fatalf("event user_id = %q, want %q", payload.UserID, profile.Id)
			}
		})
	})

	t.Run("explicit local-only mode", func(t *testing.T) {
		withUsersConfig(t, func(cfg *Config) {
			cfg.Outbox = outbox.Config{
				Mode:           outbox.ModeLocalOnly,
				LocalRetention: time.Hour,
			}
		}, func(f *fixture) {
			f.SeedProfile(t, f.actor, "Ada Lovelace")
			token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
			resp, body := deleteProfileRequest(t, f, token, nil, "", "delete-local-req")
			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("DELETE status = %d, want 204: %s", resp.StatusCode, body)
			}
			events := outboxRows(t, f)
			if len(events) != 1 {
				t.Fatalf("outbox event count = %d, want 1", len(events))
			}
			event := events[0]
			if event.Type != "users.deleted.v1" || event.Status != "local_only" {
				t.Fatalf("outbox event = %+v", event)
			}
			if event.CorrelationID != "delete-local-req" {
				t.Fatalf("correlation_id = %q, want delete-local-req", event.CorrelationID)
			}
			if event.ExpiresAt == nil {
				t.Fatal("local-only event has no expires_at")
			}
			if got := event.ExpiresAt.Sub(event.OccurredAt); got < 59*time.Minute || got > 61*time.Minute {
				t.Fatalf("local-only retention = %s, want about 1h", got)
			}
		})
	})
}

func TestDeleteMeInvalidatesAccessAndPreventsReenrollment(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		loginOne := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = loginOne.callbackResp.Body.Close()
		}()
		loginTwo := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = loginTwo.callbackResp.Body.Close()
		}()
		_, body := browserGetMe(t, f, loginOne.finalCookies)
		var profile api.Profile
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatalf("decode profile: %v", err)
		}
		readToken := f.apiToken(t, "ada-sub", identity.APIScopeProfileRead)
		writeToken := f.apiWriteToken(t, "ada-sub", identity.APIScopeProfileWrite)
		mcpToken := f.mcpToken(t, "ada-sub", identity.MCPScopeProfileRead)

		readResp, readBody := deleteProfileRequest(t, f, readToken, nil, "", "")
		if readResp.StatusCode != http.StatusForbidden {
			t.Fatalf("read-only DELETE status = %d, want 403: %s", readResp.StatusCode, readBody)
		}
		if events := outboxRows(t, f); len(events) != 0 {
			t.Fatalf("read-only DELETE emitted %d events", len(events))
		}

		resp, responseBody := deleteProfileRequest(
			t, f, writeToken, nil, "", "delete-access-req",
		)
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE status = %d, want 204: %s", resp.StatusCode, responseBody)
		}
		if events := outboxRows(t, f); len(events) != 1 {
			t.Fatalf("outbox event count = %d, want 1", len(events))
		}

		for i, cookies := range [][]*http.Cookie{loginOne.finalCookies, loginTwo.finalCookies} {
			sessionResp, sessionBody := browserGetMe(t, f, cookies)
			if sessionResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("old session %d status = %d, want 401: %s", i, sessionResp.StatusCode, sessionBody)
			}
		}
		apiResp, apiBody := apiProfileRequest(t, f, writeToken, nil)
		if apiResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("old bearer status = %d, want 401: %s", apiResp.StatusCode, apiBody)
		}
		mcpResp, mcpBody := mcpRawRequest(t, f, mcpToken, nil)
		if mcpResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("old MCP bearer status = %d, want 401: %s", mcpResp.StatusCode, mcpBody)
		}

		blockedCookies, blockedCallbackURL, err := startBrowserLogin(f, "ada-sub", "/v1/users/me")
		if err != nil {
			t.Fatalf("start fresh login: %v", err)
		}
		_, blockedResp, err := completeBrowserLogin(f, blockedCookies, blockedCallbackURL)
		if err != nil {
			t.Fatalf("fresh login callback: %v", err)
		}
		wantProblemStatus(t, blockedResp, http.StatusForbidden)
		_ = blockedResp.Body.Close()

		var profiles int
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM profiles").Scan(&profiles); err != nil {
			t.Fatalf("count profiles: %v", err)
		}
		if profiles != 0 {
			t.Fatalf("profiles after delete = %d, want 0", profiles)
		}
		var blocked bool
		var userID *string
		var version int64
		if err := f.pool.QueryRow(
			context.Background(),
			`SELECT blocked_at IS NOT NULL, user_id::text, session_version
			 FROM identity_bindings WHERE issuer = $1 AND subject = $2`,
			f.provider.Issuer,
			"ada-sub",
		).Scan(&blocked, &userID, &version); err != nil {
			t.Fatalf("read retained binding: %v", err)
		}
		if !blocked || userID != nil || version != 1 {
			t.Fatalf("binding after delete: blocked=%v user_id=%v version=%d", blocked, userID, version)
		}
		if events := outboxRows(t, f); len(events) != 1 {
			t.Fatalf("outbox events after fresh login = %d, want 1", len(events))
		}
	})
}

func TestDeleteMeRollsBackWhenOutboxInsertFails(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()
		_, body := browserGetMe(t, f, login.finalCookies)
		var profile api.Profile
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatalf("decode profile: %v", err)
		}
		apiToken := f.apiWriteToken(t, "ada-sub", identity.APIScopeProfileRead, identity.APIScopeProfileWrite)
		f.Exec(t, `CREATE OR REPLACE FUNCTION fail_outbox_insert() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				RAISE EXCEPTION 'forced outbox failure';
			END $$`)
		f.Exec(t, `CREATE TRIGGER fail_outbox_insert BEFORE INSERT ON outbox_events
			FOR EACH ROW EXECUTE FUNCTION fail_outbox_insert()`)

		resp, responseBody := deleteProfileRequest(
			t, f, "", login.finalCookies, f.baseURL, "delete-rollback-req",
		)
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("failed DELETE status = %d, want 500: %s", resp.StatusCode, responseBody)
		}
		if resp.Header.Get("Content-Type") != problem.ContentType {
			t.Fatalf("failed DELETE Content-Type = %q", resp.Header.Get("Content-Type"))
		}
		for _, leaked := range []string{"outbox_events", "forced outbox failure", "SQLSTATE"} {
			if strings.Contains(string(responseBody), leaked) {
				t.Fatalf("failed DELETE leaked %q: %s", leaked, responseBody)
			}
		}
		if events := outboxRows(t, f); len(events) != 0 {
			t.Fatalf("failed DELETE left %d outbox events", len(events))
		}
		var displayName string
		var blocked bool
		var version int64
		if err := f.pool.QueryRow(
			context.Background(),
			`SELECT p.display_name, b.blocked_at IS NOT NULL, b.session_version
			 FROM profiles p JOIN identity_bindings b ON b.user_id = p.id
			 WHERE p.id = $1::uuid`,
			profile.Id,
		).Scan(&displayName, &blocked, &version); err != nil {
			t.Fatalf("read rolled-back account: %v", err)
		}
		if displayName != "Ada Lovelace" || blocked || version != 0 {
			t.Fatalf("rollback state: name=%q blocked=%v version=%d", displayName, blocked, version)
		}

		sessionResp, sessionBody := browserGetMe(t, f, login.finalCookies)
		if sessionResp.StatusCode != http.StatusOK {
			t.Fatalf("old session after failed delete = %d, want 200: %s", sessionResp.StatusCode, sessionBody)
		}
		apiResp, apiBody := apiProfileRequest(t, f, apiToken, nil)
		if apiResp.StatusCode != http.StatusOK {
			t.Fatalf("old bearer after failed delete = %d, want 200: %s", apiResp.StatusCode, apiBody)
		}

		f.Exec(t, "DROP TRIGGER fail_outbox_insert ON outbox_events")
		retryResp, retryBody := deleteProfileRequest(t, f, apiToken, nil, "", "delete-retry-req")
		if retryResp.StatusCode != http.StatusNoContent {
			t.Fatalf("retry DELETE status = %d, want 204: %s", retryResp.StatusCode, retryBody)
		}
		if events := outboxRows(t, f); len(events) != 1 || events[0].CorrelationID != "delete-retry-req" {
			t.Fatalf("retry outbox events = %+v", events)
		}
	})
}

func TestConcurrentDeleteMeEmitsOneEvent(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		start := make(chan struct{})
		type result struct {
			status int
			body   string
		}
		results := make(chan result, 2)
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				<-start
				resp, body, err := deleteProfile(
					f, token, nil, "", "delete-concurrent-"+fmt.Sprint(index),
				)
				if err != nil {
					results <- result{status: 0, body: err.Error()}
					return
				}
				results <- result{status: resp.StatusCode, body: string(body)}
			}(i)
		}
		close(start)
		wg.Wait()
		close(results)
		successes := 0
		for result := range results {
			switch result.status {
			case http.StatusNoContent:
				successes++
			case http.StatusUnauthorized, http.StatusNotFound:
			default:
				t.Fatalf("concurrent DELETE status = %d: %s", result.status, result.body)
			}
		}
		if successes != 1 {
			t.Fatalf("concurrent DELETE successes = %d, want 1", successes)
		}
		if events := outboxRows(t, f); len(events) != 1 {
			t.Fatalf("concurrent DELETE emitted %d events, want 1", len(events))
		}
		var profiles int
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM profiles").Scan(&profiles); err != nil {
			t.Fatalf("count profiles: %v", err)
		}
		if profiles != 0 {
			t.Fatalf("profiles after concurrent delete = %d, want 0", profiles)
		}
	})
}

func wantProblemStatus(t *testing.T, resp *http.Response, status int) {
	t.Helper()
	if resp.StatusCode != status {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want %d: %s", resp.StatusCode, status, body)
	}
	if contentType := resp.Header.Get("Content-Type"); contentType != problem.ContentType {
		t.Fatalf("Content-Type = %q, want %q", contentType, problem.ContentType)
	}
}

func apiProfileRequest(t *testing.T, f *fixture, token string, cookies []*http.Cookie) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, f.baseURL+"/v1/users/me", nil)
	if err != nil {
		t.Fatalf("build API profile request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	addBrowserCookies(req, cookies)
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		t.Fatalf("API profile request: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read API profile response: %v", err)
	}
	return resp, body
}

func mcpRawRequest(t *testing.T, f *fixture, token string, cookies []*http.Cookie) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, f.baseURL+"/mcp", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("build raw MCP request: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	addBrowserCookies(req, cookies)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	resp, err := noRedirectClient.Do(req)
	if err != nil {
		t.Fatalf("raw MCP request: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read raw MCP response: %v", err)
	}
	return resp, body
}

func TestBrowserAPIAndMCPIdentifySamePerson(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()

		browserResp, browserBody := browserGetMe(t, f, login.finalCookies)
		if browserResp.StatusCode != http.StatusOK {
			t.Fatalf("browser profile status = %d: %s", browserResp.StatusCode, browserBody)
		}
		var browserProfile api.Profile
		if err := json.Unmarshal(browserBody, &browserProfile); err != nil {
			t.Fatalf("decode browser profile: %v", err)
		}

		apiToken := f.provider.MintAccessToken(
			"ada-sub",
			testAPIClient,
			f.apiAudience,
			[]string{identity.APIScopeProfileRead},
			time.Now().Add(time.Hour),
		)
		apiResp, apiBody := apiProfileRequest(t, f, apiToken, nil)
		if apiResp.StatusCode != http.StatusOK {
			t.Fatalf("API profile status = %d: %s", apiResp.StatusCode, apiBody)
		}
		var apiProfile api.Profile
		if err := json.Unmarshal(apiBody, &apiProfile); err != nil {
			t.Fatalf("decode API profile: %v", err)
		}

		mcpToken := f.provider.MintAccessToken(
			"ada-sub",
			testMCPClient,
			f.mcpAudience,
			[]string{identity.MCPScopeProfileRead},
			time.Now().Add(time.Hour),
		)
		session := f.ConnectMCPWithToken(t, mcpToken)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
		if err != nil {
			t.Fatalf("call get_my_profile: %v", err)
		}
		if result.IsError {
			t.Fatalf("get_my_profile returned tool error: %s", toolResultText(result))
		}
		toolProfile := decodeToolProfile(t, result)

		if browserProfile.Id == "" {
			t.Fatal("browser returned an empty profile ID")
		}
		if apiProfile.Id != browserProfile.Id || toolProfile.ID != browserProfile.Id {
			t.Fatalf(
				"profile IDs differ: browser=%q API=%q MCP=%q",
				browserProfile.Id,
				apiProfile.Id,
				toolProfile.ID,
			)
		}
		if apiProfile.Name == nil || *apiProfile.Name != "Ada Lovelace" || toolProfile.Name != "Ada Lovelace" {
			t.Fatalf("profile names differ: API=%v MCP=%q", apiProfile.Name, toolProfile.Name)
		}
		var profiles, bindings int
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM profiles").Scan(&profiles); err != nil {
			t.Fatalf("count profiles: %v", err)
		}
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM identity_bindings").Scan(&bindings); err != nil {
			t.Fatalf("count bindings: %v", err)
		}
		if profiles != 1 || bindings != 1 {
			t.Fatalf("profiles=%d bindings=%d, want 1 and 1", profiles, bindings)
		}
	})
}

func TestAccessTokenRejectsInvalidAudienceClientScopeAndCredentials(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()

		now := time.Now()
		expired := now.Add(-time.Minute)
		validAPI := f.provider.MintAccessToken(
			"ada-sub", testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileRead}, now.Add(time.Hour),
		)
		validMCP := f.provider.MintAccessToken(
			"ada-sub", testMCPClient, f.mcpAudience,
			[]string{identity.MCPScopeProfileRead}, now.Add(time.Hour),
		)

		swappedForAPI := f.provider.MintAccessToken(
			"ada-sub", testAPIClient, f.mcpAudience,
			[]string{identity.APIScopeProfileRead}, now.Add(time.Hour),
		)
		swappedForMCP := f.provider.MintAccessToken(
			"ada-sub", testMCPClient, f.apiAudience,
			[]string{identity.MCPScopeProfileRead}, now.Add(time.Hour),
		)
		expiredAPI := f.provider.MintAccessToken(
			"ada-sub", testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileRead}, expired,
		)
		expiredMCP := f.provider.MintAccessToken(
			"ada-sub", testMCPClient, f.mcpAudience,
			[]string{identity.MCPScopeProfileRead}, expired,
		)
		wrongClientAPI := f.provider.MintAccessToken(
			"ada-sub", "unapproved-client", f.apiAudience,
			[]string{identity.APIScopeProfileRead}, now.Add(time.Hour),
		)
		wrongClientMCP := f.provider.MintAccessToken(
			"ada-sub", "unapproved-client", f.mcpAudience,
			[]string{identity.MCPScopeProfileRead}, now.Add(time.Hour),
		)
		wrongIssuer := f.provider.MintAccessTokenIssuer(
			"https://evil.example.test/oidc",
			"ada-sub", testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileRead}, now.Add(time.Hour),
		)
		insufficientAPI := f.provider.MintAccessToken(
			"ada-sub", testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileWrite}, now.Add(time.Hour),
		)
		insufficientMCP := f.provider.MintAccessToken(
			"ada-sub", testMCPClient, f.mcpAudience,
			[]string{identity.APIScopeProfileWrite}, now.Add(time.Hour),
		)
		rawPAT := "logto_pat_not-a-jwt"
		idTokenAPI := f.provider.MintIDToken("ada-sub", f.apiAudience)
		idTokenMCP := f.provider.MintIDToken("ada-sub", f.mcpAudience)

		t.Run("API rejects invalid tokens", func(t *testing.T) {
			cases := []struct {
				name     string
				token    string
				wantCode int
			}{
				{name: "swapped MCP audience", token: swappedForAPI, wantCode: http.StatusUnauthorized},
				{name: "expired", token: expiredAPI, wantCode: http.StatusUnauthorized},
				{name: "wrong issuer", token: wrongIssuer, wantCode: http.StatusUnauthorized},
				{name: "wrong client", token: wrongClientAPI, wantCode: http.StatusUnauthorized},
				{name: "insufficient scope", token: insufficientAPI, wantCode: http.StatusForbidden},
				{name: "raw PAT", token: rawPAT, wantCode: http.StatusUnauthorized},
				{name: "ID token", token: idTokenAPI, wantCode: http.StatusUnauthorized},
				{name: "unknown subject", token: f.provider.MintAccessToken(
					"ghost-sub", testAPIClient, f.apiAudience,
					[]string{identity.APIScopeProfileRead}, now.Add(time.Hour),
				), wantCode: http.StatusUnauthorized},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					resp, body := apiProfileRequest(t, f, tc.token, nil)
					if resp.StatusCode != tc.wantCode {
						t.Fatalf("status = %d, want %d: %s", resp.StatusCode, tc.wantCode, body)
					}
					if resp.Header.Get("Content-Type") != problem.ContentType {
						t.Fatalf("Content-Type = %q, want %q", resp.Header.Get("Content-Type"), problem.ContentType)
					}
					if tc.wantCode == http.StatusForbidden {
						if challenge := resp.Header.Get("WWW-Authenticate"); !strings.Contains(challenge, "insufficient_scope") {
							t.Fatalf("WWW-Authenticate = %q, want insufficient_scope", challenge)
						}
					}
				})
			}
		})

		t.Run("API rejects mixed cookies and bearer", func(t *testing.T) {
			resp, body := apiProfileRequest(t, f, validAPI, login.finalCookies)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want %d: %s", resp.StatusCode, http.StatusUnauthorized, body)
			}
		})

		t.Run("MCP rejects invalid tokens", func(t *testing.T) {
			cases := []struct {
				name     string
				token    string
				wantCode int
			}{
				{name: "swapped API audience", token: swappedForMCP, wantCode: http.StatusUnauthorized},
				{name: "expired", token: expiredMCP, wantCode: http.StatusUnauthorized},
				{name: "wrong issuer", token: f.provider.MintAccessTokenIssuer(
					"https://evil.example.test/oidc",
					"ada-sub", testMCPClient, f.mcpAudience,
					[]string{identity.MCPScopeProfileRead}, now.Add(time.Hour),
				), wantCode: http.StatusUnauthorized},
				{name: "wrong client", token: wrongClientMCP, wantCode: http.StatusUnauthorized},
				{name: "insufficient scope", token: insufficientMCP, wantCode: http.StatusForbidden},
				{name: "raw PAT", token: rawPAT, wantCode: http.StatusUnauthorized},
				{name: "ID token", token: idTokenMCP, wantCode: http.StatusUnauthorized},
				{name: "unknown subject", token: f.provider.MintAccessToken(
					"ghost-sub", testMCPClient, f.mcpAudience,
					[]string{identity.MCPScopeProfileRead}, now.Add(time.Hour),
				), wantCode: http.StatusUnauthorized},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					resp, body := mcpRawRequest(t, f, tc.token, nil)
					if resp.StatusCode != tc.wantCode {
						t.Fatalf("status = %d, want %d: %s", resp.StatusCode, tc.wantCode, body)
					}
					if tc.wantCode == http.StatusForbidden {
						challenge := strings.Join(resp.Header.Values("WWW-Authenticate"), " ")
						if !strings.Contains(challenge, "insufficient_scope") {
							t.Fatalf("WWW-Authenticate = %q, want insufficient_scope", challenge)
						}
					}
				})
			}
		})

		t.Run("MCP rejects mixed cookies and bearer", func(t *testing.T) {
			resp, body := mcpRawRequest(t, f, validMCP, login.finalCookies)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want %d: %s", resp.StatusCode, http.StatusUnauthorized, body)
			}
		})

		t.Run("valid tokens still work", func(t *testing.T) {
			resp, body := apiProfileRequest(t, f, validAPI, nil)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("API status = %d: %s", resp.StatusCode, body)
			}
			session := f.ConnectMCPWithToken(t, validMCP)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "get_my_profile"})
			if err != nil {
				t.Fatalf("call get_my_profile: %v", err)
			}
			if result.IsError {
				t.Fatalf("get_my_profile returned tool error: %s", toolResultText(result))
			}
		})
	})
}

func TestMachineCallerCannotUsePersonalEndpoints(t *testing.T) {
	withUsers(t, func(f *fixture) {
		for i, subject := range []string{testAPIClient, testMCPClient} {
			machineUserID := fmt.Sprintf("44444444-4444-4444-8444-44444444444%d", i)
			if _, err := f.pool.Exec(
				context.Background(),
				"INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Machine')",
				machineUserID,
			); err != nil {
				t.Fatalf("seed machine profile: %v", err)
			}
			if _, err := f.pool.Exec(
				context.Background(),
				"INSERT INTO identity_bindings (issuer, subject, user_id) VALUES ($1, $2, $3::uuid)",
				f.provider.Issuer,
				subject,
				machineUserID,
			); err != nil {
				t.Fatalf("seed machine binding: %v", err)
			}
		}
		now := time.Now()
		apiToken := f.provider.MintAccessToken(
			testAPIClient, testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileRead}, now.Add(time.Hour),
		)
		mcpToken := f.provider.MintAccessToken(
			testMCPClient, testMCPClient, f.mcpAudience,
			[]string{identity.MCPScopeProfileRead}, now.Add(time.Hour),
		)
		apiResp, apiBody := apiProfileRequest(t, f, apiToken, nil)
		if apiResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("API machine status = %d, want 401: %s", apiResp.StatusCode, apiBody)
		}
		mcpResp, mcpBody := mcpRawRequest(t, f, mcpToken, nil)
		if mcpResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("MCP machine status = %d, want 401: %s", mcpResp.StatusCode, mcpBody)
		}
	})
}

func TestValidTokenCannotProvisionOrReviveUser(t *testing.T) {
	withUsers(t, func(f *fixture) {
		f.provider.AddUser(authtest.User{Subject: "ada-sub", Name: "Ada Lovelace"})
		login := loginBrowser(t, f, "ada-sub", "/v1/users/me")
		defer func() {
			_ = login.callbackResp.Body.Close()
		}()
		resp, body := browserGetMe(t, f, login.finalCookies)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("browser profile status = %d: %s", resp.StatusCode, body)
		}
		var profile api.Profile
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatalf("decode profile: %v", err)
		}
		counts := func() (int, int) {
			var profiles, bindings int
			if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM profiles").Scan(&profiles); err != nil {
				t.Fatalf("count profiles: %v", err)
			}
			if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM identity_bindings").Scan(&bindings); err != nil {
				t.Fatalf("count bindings: %v", err)
			}
			return profiles, bindings
		}
		profilesBefore, bindingsBefore := counts()

		ghost := f.provider.MintAccessToken(
			"ghost-sub", testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
		)
		apiResp, _ := apiProfileRequest(t, f, ghost, nil)
		if apiResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("ghost API status = %d, want 401", apiResp.StatusCode)
		}
		ghostMCP := f.provider.MintAccessToken(
			"ghost-sub", testMCPClient, f.mcpAudience,
			[]string{identity.MCPScopeProfileRead}, time.Now().Add(time.Hour),
		)
		mcpResp, _ := mcpRawRequest(t, f, ghostMCP, nil)
		if mcpResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("ghost MCP status = %d, want 401", mcpResp.StatusCode)
		}
		profilesAfterGhost, bindingsAfterGhost := counts()
		if profilesAfterGhost != profilesBefore || bindingsAfterGhost != bindingsBefore {
			t.Fatalf(
				"token provisioned accounts: profiles %d->%d, bindings %d->%d",
				profilesBefore,
				profilesAfterGhost,
				bindingsBefore,
				bindingsAfterGhost,
			)
		}

		actor := identity.Actor{UserID: profile.Id}
		if err := f.service.DisableAccount(context.Background(), actor); err != nil {
			t.Fatalf("disable account: %v", err)
		}
		blockedAPI := f.provider.MintAccessToken(
			"ada-sub", testAPIClient, f.apiAudience,
			[]string{identity.APIScopeProfileRead}, time.Now().Add(time.Hour),
		)
		apiResp, _ = apiProfileRequest(t, f, blockedAPI, nil)
		if apiResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("blocked API status = %d, want 401", apiResp.StatusCode)
		}
		blockedMCP := f.provider.MintAccessToken(
			"ada-sub", testMCPClient, f.mcpAudience,
			[]string{identity.MCPScopeProfileRead}, time.Now().Add(time.Hour),
		)
		mcpResp, _ = mcpRawRequest(t, f, blockedMCP, nil)
		if mcpResp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("blocked MCP status = %d, want 401", mcpResp.StatusCode)
		}
		var blocked bool
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT blocked_at IS NOT NULL FROM identity_bindings WHERE user_id = $1::uuid",
			profile.Id,
		).Scan(&blocked); err != nil {
			t.Fatalf("read blocked status: %v", err)
		}
		if !blocked {
			t.Fatal("token request revived the blocked account")
		}
		profilesAfterBlock, bindingsAfterBlock := counts()
		if profilesAfterBlock != profilesBefore || bindingsAfterBlock != bindingsBefore {
			t.Fatalf(
				"blocked token changed account counts: profiles %d->%d, bindings %d->%d",
				profilesBefore,
				profilesAfterBlock,
				bindingsBefore,
				bindingsAfterBlock,
			)
		}
	})
}

func TestStalledBodyRequestBoundedAndLeavesRowUnchanged(t *testing.T) {
	withUsersConfig(t, func(cfg *Config) {
		cfg.RequestTimeout = 50 * time.Millisecond
	}, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		reader, writer := io.Pipe()
		defer func() { _ = writer.Close() }()
		go func() {
			_, _ = writer.Write([]byte(`{"name":"Incomplete`))
		}()
		req, err := http.NewRequest(http.MethodPatch, f.baseURL+"/v1/users/me", reader)
		if err != nil {
			t.Fatalf("build stalled PATCH: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{Timeout: 5 * time.Second}
		start := time.Now()
		resp, err := client.Do(req)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("stalled PATCH failed: %v after %s", err, elapsed)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if elapsed > 2*time.Second {
			t.Fatalf("stalled PATCH took %s, want bounded", elapsed)
		}
		if resp.StatusCode != http.StatusGatewayTimeout && resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("stalled PATCH status = %d, want bounded timeout/bad-request: %s", resp.StatusCode, body)
		}
		if got := profileDisplayName(t, f, f.actor.UserID); got != "Ada Lovelace" {
			t.Fatalf("stalled PATCH changed display name to %q", got)
		}
	})
}

func TestThrottledDeleteReturnsContractProblem(t *testing.T) {
	withUsersConfig(t, func(cfg *Config) {
		cfg.WriteRateBurst = 1
		cfg.WriteRateInterval = time.Minute
	}, func(f *fixture) {
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		token := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		f.Exec(t, "ALTER TABLE outbox_events RENAME TO outbox_events_unavailable")
		first, firstBody := deleteProfileRequest(t, f, token, nil, "", "throttle-delete-1")
		if first.StatusCode != http.StatusInternalServerError {
			t.Fatalf("first DELETE status = %d, want failed write before throttle bucket consumed: %s", first.StatusCode, firstBody)
		}
		second, secondBody := deleteProfileRequest(t, f, token, nil, "", "throttle-delete-2")
		if second.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("second DELETE status = %d, want 429: %s", second.StatusCode, secondBody)
		}
		if second.Header.Get("Content-Type") != problem.ContentType {
			t.Fatalf("DELETE 429 Content-Type = %q", second.Header.Get("Content-Type"))
		}
		if second.Header.Get("Retry-After") == "" {
			t.Fatal("DELETE 429 missing Retry-After")
		}
		if got := profileDisplayName(t, f, f.actor.UserID); got != "Ada Lovelace" {
			t.Fatalf("unavailable outbox DELETE changed profile to %q", got)
		}
	})
}

func exportRequest(
	t *testing.T,
	f *fixture,
	method string,
	path string,
	token string,
	requestID string,
) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, f.baseURL+path, nil)
	if err != nil {
		t.Fatalf("build %s %s: %v", method, path, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if requestID != "" {
		req.Header.Set(telemetry.RequestIDHeader, requestID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read %s %s response: %v", method, path, err)
	}
	return resp, body
}

func waitForUsersTest(t *testing.T, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestExportRequestPendingAndWorkerCompletion(t *testing.T) {
	withUsers(t, func(f *fixture) {
		other := identity.Actor{UserID: "22222222-2222-4222-8222-222222222222"}
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.SeedProfile(t, other, "Grace Hopper")
		writeToken := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		readToken := f.apiToken(t, f.actor.UserID, identity.APIScopeProfileRead)
		otherReadToken := f.apiToken(t, other.UserID, identity.APIScopeProfileRead)

		resp, body := exportRequest(
			t, f, http.MethodPost, "/v1/users/me/exports", writeToken, "export-request-1",
		)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST export status = %d, want 202: %s", resp.StatusCode, body)
		}
		if got := resp.Header.Get(telemetry.RequestIDHeader); got != "export-request-1" {
			t.Fatalf("POST export request ID = %q, want export-request-1", got)
		}
		var accepted api.Export
		if err := json.Unmarshal(body, &accepted); err != nil {
			t.Fatalf("decode accepted export: %v", err)
		}
		if accepted.Id == "" || accepted.Status != api.Pending || accepted.Profile != nil {
			t.Fatalf("accepted export = %+v, want pending with opaque id and no profile", accepted)
		}

		var status string
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT status FROM user_exports WHERE id = $1::uuid",
			accepted.Id,
		).Scan(&status); err != nil {
			t.Fatalf("read pending export row: %v", err)
		}
		if status != string(domain.ExportStatusPending) {
			t.Fatalf("stored export status = %q, want pending", status)
		}
		var argsJSON string
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT args::text FROM river_job WHERE kind = 'users.export'",
		).Scan(&argsJSON); err != nil {
			t.Fatalf("read export job args: %v", err)
		}
		var args map[string]any
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			t.Fatalf("decode export job args: %v", err)
		}
		if len(args) != 2 || args["export_id"] != accepted.Id || args["correlation_id"] != "export-request-1" {
			t.Fatalf("export job args = %v, want only export_id and correlation_id", args)
		}

		getResp, getBody := exportRequest(
			t, f, http.MethodGet, "/v1/users/me/exports/"+accepted.Id, readToken, "",
		)
		if getResp.StatusCode != http.StatusOK {
			t.Fatalf("GET pending export status = %d, want 200: %s", getResp.StatusCode, getBody)
		}
		var pending api.Export
		if err := json.Unmarshal(getBody, &pending); err != nil {
			t.Fatalf("decode pending export: %v", err)
		}
		if pending.Status != api.Pending || pending.Profile != nil {
			t.Fatalf("pending export = %+v, want pending with no profile", pending)
		}

		otherResp, otherBody := exportRequest(
			t, f, http.MethodGet, "/v1/users/me/exports/"+accepted.Id, otherReadToken, "",
		)
		if otherResp.StatusCode != http.StatusNotFound {
			t.Fatalf("other user GET export status = %d, want 404: %s", otherResp.StatusCode, otherBody)
		}

		jobRegistry := jobs.NewRegistry()
		f.app.RegisterJobs(jobRegistry.Register)
		worker, err := jobs.NewClient(f.pool, jobRegistry, nil, nil)
		if err != nil {
			t.Fatalf("create running job client: %v", err)
		}
		if err := worker.Start(context.WithoutCancel(context.Background())); err != nil {
			t.Fatalf("start job client: %v", err)
		}
		t.Cleanup(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = worker.Stop(stopCtx)
		})

		waitForUsersTest(t, "export ready", func() bool {
			resp, body := exportRequest(
				t, f, http.MethodGet, "/v1/users/me/exports/"+accepted.Id, readToken, "",
			)
			if resp.StatusCode != http.StatusOK {
				return false
			}
			var export api.Export
			return json.Unmarshal(body, &export) == nil && export.Status == api.Ready
		})
		finalResp, finalBody := exportRequest(
			t, f, http.MethodGet, "/v1/users/me/exports/"+accepted.Id, readToken, "",
		)
		if finalResp.StatusCode != http.StatusOK {
			t.Fatalf("GET ready export status = %d, want 200: %s", finalResp.StatusCode, finalBody)
		}
		var ready api.Export
		if err := json.Unmarshal(finalBody, &ready); err != nil {
			t.Fatalf("decode ready export: %v", err)
		}
		if ready.Profile == nil || ready.Profile.Id != f.actor.UserID ||
			ready.Profile.Name == nil || *ready.Profile.Name != "Ada Lovelace" {
			t.Fatalf("ready export profile = %+v, want seeded profile", ready.Profile)
		}
		var completedAt time.Time
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT completed_at FROM user_exports WHERE id = $1::uuid",
			accepted.Id,
		).Scan(&completedAt); err != nil {
			t.Fatalf("read completed_at: %v", err)
		}
		if err := f.service.CompleteExport(context.Background(), accepted.Id); err != nil {
			t.Fatalf("repeat CompleteExport: %v", err)
		}
		var again time.Time
		var exportRows int
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT completed_at, (SELECT count(*) FROM user_exports) FROM user_exports WHERE id = $1::uuid",
			accepted.Id,
		).Scan(&again, &exportRows); err != nil {
			t.Fatalf("read repeated export result: %v", err)
		}
		if exportRows != 1 || !again.Equal(completedAt) {
			t.Fatalf("repeated execution changed result: rows=%d completed=%s want %s", exportRows, again, completedAt)
		}
	})
}

func TestExportDeletionWhileQueuedAndExpiryCleanup(t *testing.T) {
	withUsers(t, func(f *fixture) {
		other := identity.Actor{UserID: "22222222-2222-4222-8222-222222222222"}
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.SeedProfile(t, other, "Grace Hopper")
		writeToken := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		otherWriteToken := f.apiWriteToken(t, other.UserID, identity.APIScopeProfileWrite)
		otherReadToken := f.apiToken(t, other.UserID, identity.APIScopeProfileRead)

		resp, body := exportRequest(
			t, f, http.MethodPost, "/v1/users/me/exports", writeToken, "delete-queued-export",
		)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST export status = %d, want 202: %s", resp.StatusCode, body)
		}
		var queued api.Export
		if err := json.Unmarshal(body, &queued); err != nil {
			t.Fatalf("decode queued export: %v", err)
		}
		deleteResp, deleteBody := deleteProfileRequest(
			t, f, writeToken, nil, "", "delete-with-queued-export",
		)
		if deleteResp.StatusCode != http.StatusNoContent {
			t.Fatalf("DELETE account status = %d, want 204: %s", deleteResp.StatusCode, deleteBody)
		}

		jobRegistry := jobs.NewRegistry()
		f.app.RegisterJobs(jobRegistry.Register)
		worker, err := jobs.NewClient(f.pool, jobRegistry, nil, nil)
		if err != nil {
			t.Fatalf("create running job client: %v", err)
		}
		if err := worker.Start(context.WithoutCancel(context.Background())); err != nil {
			t.Fatalf("start job client: %v", err)
		}
		stopped := false
		t.Cleanup(func() {
			if stopped {
				return
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = worker.Stop(stopCtx)
		})
		waitForUsersTest(t, "queued export for deleted account completes safely", func() bool {
			var state string
			err := f.pool.QueryRow(
				context.Background(),
				`SELECT state::text FROM river_job
				 WHERE kind = 'users.export' AND args->>'export_id' = $1`,
				queued.Id,
			).Scan(&state)
			return err == nil && state == "completed"
		})
		var deletedRows int
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT count(*) FROM user_exports WHERE id = $1::uuid",
			queued.Id,
		).Scan(&deletedRows); err != nil {
			t.Fatalf("count deleted queued export: %v", err)
		}
		if deletedRows != 0 {
			t.Fatalf("queued export rows after account deletion = %d, want 0", deletedRows)
		}

		exportIDs := make([]string, 0, 2)
		for range 2 {
			resp, body := exportRequest(
				t, f, http.MethodPost, "/v1/users/me/exports", otherWriteToken, "expiring-export",
			)
			if resp.StatusCode != http.StatusAccepted {
				t.Fatalf("POST expiring export status = %d, want 202: %s", resp.StatusCode, body)
			}
			var accepted api.Export
			if err := json.Unmarshal(body, &accepted); err != nil {
				t.Fatalf("decode expiring export: %v", err)
			}
			exportIDs = append(exportIDs, accepted.Id)
		}
		for _, id := range exportIDs {
			waitForUsersTest(t, "expiring export ready", func() bool {
				var status string
				err := f.pool.QueryRow(
					context.Background(),
					"SELECT status FROM user_exports WHERE id = $1::uuid",
					id,
				).Scan(&status)
				return err == nil && status == string(domain.ExportStatusReady)
			})
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := worker.Stop(stopCtx); err != nil {
			cancel()
			t.Fatalf("stop job client: %v", err)
		}
		cancel()
		stopped = true

		for _, id := range exportIDs {
			f.Exec(t, "UPDATE user_exports SET expires_at = now() - interval '1 hour' WHERE id = '"+id+"'")
			resp, body := exportRequest(
				t, f, http.MethodGet, "/v1/users/me/exports/"+id, otherReadToken, "",
			)
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("GET expired export status = %d, want 404: %s", resp.StatusCode, body)
			}
		}
		deleted, err := f.service.DeleteExpiredExports(context.Background(), time.Now().UTC())
		if err != nil {
			t.Fatalf("first cleanup: %v", err)
		}
		if deleted != 2 {
			t.Fatalf("first cleanup deleted = %d, want 2", deleted)
		}
		again, err := f.service.DeleteExpiredExports(context.Background(), time.Now().UTC())
		if err != nil {
			t.Fatalf("repeat cleanup: %v", err)
		}
		if again != 0 {
			t.Fatalf("repeat cleanup deleted = %d, want 0", again)
		}
		var remaining int
		if err := f.pool.QueryRow(context.Background(), "SELECT count(*) FROM user_exports").Scan(&remaining); err != nil {
			t.Fatalf("count remaining exports: %v", err)
		}
		if remaining != 0 {
			t.Fatalf("remaining exports after cleanup = %d, want 0", remaining)
		}
	})
}

func TestExportTerminalFailureReconcileAndExpiryGuard(t *testing.T) {
	withUsers(t, func(f *fixture) {
		other := identity.Actor{UserID: "22222222-2222-4222-8222-222222222222"}
		f.SeedProfile(t, f.actor, "Ada Lovelace")
		f.SeedProfile(t, other, "Grace Hopper")
		writeToken := f.apiWriteToken(t, f.actor.UserID, identity.APIScopeProfileWrite)
		readToken := f.apiToken(t, f.actor.UserID, identity.APIScopeProfileRead)
		otherReadToken := f.apiToken(t, other.UserID, identity.APIScopeProfileRead)

		resp, body := exportRequest(t, f, http.MethodPost, "/v1/users/me/exports", writeToken, "failed-export-1")
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST export status = %d: %s", resp.StatusCode, body)
		}
		var failedRequest api.Export
		if err := json.Unmarshal(body, &failedRequest); err != nil {
			t.Fatalf("decode failed export request: %v", err)
		}
		f.Exec(t, "UPDATE river_job SET state = 'discarded', finalized_at = now() WHERE kind = 'users.export' AND args->>'export_id' = '"+failedRequest.Id+"'")
		reconciled, err := f.service.ReconcileFailedExports(context.Background())
		if err != nil {
			t.Fatalf("reconcile failed exports: %v", err)
		}
		if reconciled != 1 {
			t.Fatalf("reconciled failed exports = %d, want 1", reconciled)
		}
		againReconciled, err := f.service.ReconcileFailedExports(context.Background())
		if err != nil {
			t.Fatalf("repeat reconcile failed exports: %v", err)
		}
		if againReconciled != 0 {
			t.Fatalf("repeat reconciled failed exports = %d, want 0", againReconciled)
		}
		getResp, getBody := exportRequest(t, f, http.MethodGet, "/v1/users/me/exports/"+failedRequest.Id, readToken, "")
		if getResp.StatusCode != http.StatusOK {
			t.Fatalf("GET failed export status = %d: %s", getResp.StatusCode, getBody)
		}
		var failed api.Export
		if err := json.Unmarshal(getBody, &failed); err != nil {
			t.Fatalf("decode failed export: %v", err)
		}
		if failed.Status != api.Failed || failed.Profile != nil {
			t.Fatalf("failed export = %+v, want failed without profile", failed)
		}
		otherResp, otherBody := exportRequest(t, f, http.MethodGet, "/v1/users/me/exports/"+failedRequest.Id, otherReadToken, "")
		if otherResp.StatusCode != http.StatusNotFound {
			t.Fatalf("other user GET failed export = %d: %s", otherResp.StatusCode, otherBody)
		}

		// A worker resuming after expiry must not copy profile data or overwrite
		// the row, and repeated delivery plus cleanup stay safe.
		resp, body = exportRequest(t, f, http.MethodPost, "/v1/users/me/exports", writeToken, "expired-export-1")
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST expired export status = %d: %s", resp.StatusCode, body)
		}
		var expiredRequest api.Export
		if err := json.Unmarshal(body, &expiredRequest); err != nil {
			t.Fatalf("decode expired export request: %v", err)
		}
		f.Exec(t, "UPDATE user_exports SET expires_at = now() - interval '1 hour' WHERE id = '"+expiredRequest.Id+"'")
		if err := f.service.CompleteExport(context.Background(), expiredRequest.Id); err != nil {
			t.Fatalf("complete expired export: %v", err)
		}
		if err := f.service.CompleteExport(context.Background(), expiredRequest.Id); err != nil {
			t.Fatalf("repeat complete expired export: %v", err)
		}
		var status string
		var displayName *string
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT status::text, display_name FROM user_exports WHERE id = $1::uuid",
			expiredRequest.Id,
		).Scan(&status, &displayName); err != nil {
			t.Fatalf("read expired export row: %v", err)
		}
		if status != string(domain.ExportStatusPending) || displayName != nil {
			t.Fatalf("expired export mutated: status=%q display_name=%v", status, displayName)
		}
		expiredGet, expiredBody := exportRequest(t, f, http.MethodGet, "/v1/users/me/exports/"+expiredRequest.Id, readToken, "")
		if expiredGet.StatusCode != http.StatusNotFound {
			t.Fatalf("GET expired export status = %d: %s", expiredGet.StatusCode, expiredBody)
		}
		deleted, err := f.service.DeleteExpiredExports(context.Background(), time.Now().UTC())
		if err != nil {
			t.Fatalf("delete expired export: %v", err)
		}
		if deleted != 1 {
			t.Fatalf("deleted expired exports = %d, want 1", deleted)
		}

		// Ready results are never downgraded by a late failure.
		resp, body = exportRequest(t, f, http.MethodPost, "/v1/users/me/exports", writeToken, "ready-export-1")
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("POST ready export status = %d: %s", resp.StatusCode, body)
		}
		var readyRequest api.Export
		if err := json.Unmarshal(body, &readyRequest); err != nil {
			t.Fatalf("decode ready export request: %v", err)
		}
		if err := f.service.CompleteExport(context.Background(), readyRequest.Id); err != nil {
			t.Fatalf("complete ready export: %v", err)
		}
		if err := f.service.FailExport(context.Background(), readyRequest.Id); err != nil {
			t.Fatalf("late fail ready export: %v", err)
		}
		if err := f.pool.QueryRow(
			context.Background(),
			"SELECT status::text, display_name FROM user_exports WHERE id = $1::uuid",
			readyRequest.Id,
		).Scan(&status, &displayName); err != nil {
			t.Fatalf("read ready export row: %v", err)
		}
		if status != string(domain.ExportStatusReady) || displayName == nil || *displayName != "Ada Lovelace" {
			t.Fatalf("late failure changed ready export: status=%q display_name=%v", status, displayName)
		}
	})
}
