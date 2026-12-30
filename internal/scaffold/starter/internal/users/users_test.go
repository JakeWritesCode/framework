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

	"example.com/you/framework/apptest"
	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/ingress/api"
	"example.com/you/framework/problem"
)

const testUserID = "11111111-1111-4111-8111-111111111111"

type fixture struct {
	pool    *pgxpool.Pool
	service *domain.Service
	schema  string
	router  chi.Router
	actor   identity.Actor
}

func withUsers(t *testing.T, fn func(*fixture)) {
	t.Helper()
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		app, err := New(db.Pool, Config{})
		if err != nil {
			t.Fatalf("create users app: %v", err)
		}
		router := chi.NewRouter()
		app.Routes(router)
		fn(&fixture{
			pool:    db.Pool,
			service: app.users,
			schema:  db.Schema,
			router:  router,
			actor:   identity.Actor{UserID: testUserID},
		})
	})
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
