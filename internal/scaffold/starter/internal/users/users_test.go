package users

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/you/framework/apptest"
	"example.com/you/framework/identity"
	"example.com/you/framework/internal/scaffold/starter/internal/db/migrations"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/store"
)

const testUserID = "11111111-1111-4111-8111-111111111111"

type fixture struct {
	pool    *pgxpool.Pool
	service *domain.Service
	schema  string
}

func withUsers(t *testing.T, fn func(*fixture)) {
	t.Helper()
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		fn(&fixture{
			pool:    db.Pool,
			service: domain.New(store.New(db.Pool)),
			schema:  db.Schema,
		})
	})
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
