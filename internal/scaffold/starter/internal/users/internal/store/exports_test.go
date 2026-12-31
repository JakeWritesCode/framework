package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/JakeWritesCode/framework/apptest"
	"github.com/JakeWritesCode/framework/internal/scaffold/starter/internal/db/migrations"
	"github.com/JakeWritesCode/framework/outbox"
)

type failingInserter struct{}

func (failingInserter) InsertTx(
	context.Context,
	pgx.Tx,
	river.JobArgs,
	*river.InsertOpts,
) (*rivertype.JobInsertResult, error) {
	return nil, errors.New("forced enqueue failure")
}

func TestCreateExportRollsBackWhenEnqueueFails(t *testing.T) {
	apptest.WithPostgres(t, migrations.Files, func(db apptest.Postgres) {
		ctx := context.Background()
		const userID = "11111111-1111-4111-8111-111111111111"
		if _, err := db.Pool.Exec(ctx, "INSERT INTO profiles (id, display_name) VALUES ($1::uuid, 'Ada')", userID); err != nil {
			t.Fatalf("seed profile: %v", err)
		}
		s := New(db.Pool, outbox.Config{})
		s.SetJobs(failingInserter{})
		if _, err := s.CreateExport(ctx, userID, "rollback-export"); err == nil {
			t.Fatal("CreateExport unexpectedly succeeded with failing insert")
		}
		var exports, jobs int
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM user_exports").Scan(&exports); err != nil {
			t.Fatalf("count exports: %v", err)
		}
		if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM river_job").Scan(&jobs); err != nil {
			t.Fatalf("count river jobs: %v", err)
		}
		if exports != 0 || jobs != 0 {
			t.Fatalf("rollback left rows: exports=%d jobs=%d", exports, jobs)
		}
	})
}
