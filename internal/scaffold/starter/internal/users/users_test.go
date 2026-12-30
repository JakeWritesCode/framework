package users

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"example.com/you/framework/apptest"
	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/ingress/api"
	"example.com/you/framework/problem"
)

const (
	testUserID        = "11111111-1111-4111-8111-111111111111"
	testIssuer        = "https://issuer.example.test/oidc"
	testMCPToken      = "test-mcp-token"
	testAllowedOrigin = "https://chatgpt.com"
)

type fixture struct {
	pool    *pgxpool.Pool
	service *domain.Service
	schema  string
	router  chi.Router
	server  *httptest.Server
	baseURL string
	actor   identity.Actor
}

func withUsers(t *testing.T, fn func(*fixture)) {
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

		app, err := New(db.Pool, Config{})
		if err != nil {
			t.Fatalf("create users app: %v", err)
		}
		router := chi.NewRouter()
		app.Routes(router)

		mcpServer := mcp.NewServer(&mcp.Implementation{Name: "framework-test", Version: "0.0.1"}, nil)
		app.RegisterTools(mcpServer)
		err = identity.MountMCP(router, mcpServer, identity.MCPConfig{
			Issuer:         testIssuer,
			Resource:       baseURL + "/mcp",
			AllowedOrigins: []string{testAllowedOrigin},
			Verifier:       testMCPVerifier,
		})
		if err != nil {
			t.Fatalf("mount MCP: %v", err)
		}

		server.Config.Handler = router
		server.Start()
		listenerOpen = false
		t.Cleanup(server.Close)

		fn(&fixture{
			pool:    db.Pool,
			service: app.users,
			schema:  db.Schema,
			router:  router,
			server:  server,
			baseURL: baseURL,
			actor:   identity.Actor{UserID: testUserID},
		})
	})
}

func testMCPVerifier(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
	if token != testMCPToken {
		return nil, auth.ErrInvalidToken
	}
	return &auth.TokenInfo{
		UserID:     testUserID,
		Scopes:     []string{identity.MCPScopeProfileRead},
		Expiration: time.Now().Add(time.Hour),
	}, nil
}

func (f *fixture) Do(t *testing.T, method, path string, authenticated bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	var handler http.Handler = f.router
	if authenticated {
		handler = testActor(f.actor)(handler)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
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

func testActor(actor identity.Actor) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(identity.WithActor(r.Context(), actor)))
		})
	}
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
	transport := &mcp.StreamableClientTransport{
		Endpoint: f.baseURL + "/mcp",
		HTTPClient: &http.Client{
			Transport: bearerTransport{base: http.DefaultTransport, token: testMCPToken},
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
		if len(metadata.AuthorizationServers) != 1 || metadata.AuthorizationServers[0] != testIssuer {
			t.Fatalf("metadata authorization servers = %v, want [%s]", metadata.AuthorizationServers, testIssuer)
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
		req.Header.Set("Authorization", "Bearer "+testMCPToken)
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
