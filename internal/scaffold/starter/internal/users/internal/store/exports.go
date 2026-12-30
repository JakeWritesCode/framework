package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/you/framework/internal/scaffold/starter/internal/users/internal/domain"
)

const exportRetention = 24 * time.Hour

type jobInserter interface {
	InsertTx(
		ctx context.Context,
		tx pgx.Tx,
		args river.JobArgs,
		opts *river.InsertOpts,
	) (*rivertype.JobInsertResult, error)
}

// SetJobs attaches the host's insert-only River client used for transactional enqueueing.
func (s *Store) SetJobs(jobs jobInserter) {
	s.jobs = jobs
}

// CreateExport inserts a pending export and its River job in one transaction.
func (s *Store) CreateExport(ctx context.Context, userID string, correlationID string) (domain.Export, error) {
	if strings.TrimSpace(userID) == "" {
		return domain.Export{}, fmt.Errorf("profile: %w", domain.ErrProfileNotFound)
	}
	if s.jobs == nil {
		return domain.Export{}, domain.ErrJobsUnavailable
	}
	var export domain.Export
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(
			ctx,
			`INSERT INTO user_exports (user_id, expires_at)
			 VALUES ($1::uuid, now() + make_interval(secs => $2))
			 RETURNING id::text, status::text, requested_at, expires_at`,
			userID,
			exportRetention.Seconds(),
		).Scan(&export.ID, &export.Status, &export.RequestedAt, &export.ExpiresAt)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				switch pgErr.Code {
				case "23503", "22P02":
					return fmt.Errorf("profile: %w", domain.ErrProfileNotFound)
				}
			}
			return fmt.Errorf("insert export: %w", err)
		}
		if _, err := s.jobs.InsertTx(ctx, tx, domain.ExportJobArgs{
			ExportID:      export.ID,
			CorrelationID: strings.TrimSpace(correlationID),
		}, nil); err != nil {
			return fmt.Errorf("enqueue export job: %w", err)
		}
		return nil
	})
	if err != nil {
		return domain.Export{}, err
	}
	return export, nil
}

// Export reads one unexpired export owned by userID.
func (s *Store) Export(ctx context.Context, userID string, exportID string) (domain.Export, error) {
	var export domain.Export
	var displayName string
	err := s.pool.QueryRow(
		ctx,
		`SELECT id::text, status::text, COALESCE(display_name, ''), requested_at, completed_at, expires_at
		 FROM user_exports
		 WHERE id = $1::uuid
		   AND user_id = $2::uuid
		   AND expires_at > now()`,
		exportID,
		userID,
	).Scan(
		&export.ID,
		&export.Status,
		&displayName,
		&export.RequestedAt,
		&export.CompletedAt,
		&export.ExpiresAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Export{}, domain.ErrExportNotFound
	}
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "22P02" {
			return domain.Export{}, domain.ErrExportNotFound
		}
		return domain.Export{}, fmt.Errorf("query export: %w", err)
	}
	if export.Status == domain.ExportStatusReady {
		export.Profile = &domain.Profile{ID: userID, DisplayName: displayName}
	}
	return export, nil
}

// CompleteExport builds one export idempotently. Missing exports are ignored.
func (s *Store) CompleteExport(ctx context.Context, exportID string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var userID, status string
		err := tx.QueryRow(
			ctx,
			`SELECT user_id::text, status::text
			 FROM user_exports
			 WHERE id = $1::uuid
			 FOR UPDATE`,
			exportID,
		).Scan(&userID, &status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "22P02" {
				return nil
			}
			return fmt.Errorf("lock export: %w", err)
		}
		if status == domain.ExportStatusReady {
			return nil
		}
		var displayName string
		err = tx.QueryRow(
			ctx,
			"SELECT display_name FROM profiles WHERE id = $1::uuid",
			userID,
		).Scan(&displayName)
		if errors.Is(err, pgx.ErrNoRows) {
			if _, err := tx.Exec(ctx, "DELETE FROM user_exports WHERE id = $1::uuid", exportID); err != nil {
				return fmt.Errorf("remove export for deleted profile: %w", err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("read export profile: %w", err)
		}
		if _, err := tx.Exec(
			ctx,
			`UPDATE user_exports
			 SET status = $2::user_export_status, display_name = $3, completed_at = now()
			 WHERE id = $1::uuid`,
			exportID,
			domain.ExportStatusReady,
			displayName,
		); err != nil {
			return fmt.Errorf("complete export: %w", err)
		}
		return nil
	})
}

// DeleteExpiredExports removes every overdue export row.
func (s *Store) DeleteExpiredExports(ctx context.Context, now time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, "DELETE FROM user_exports WHERE expires_at <= $1", now)
	if err != nil {
		return 0, fmt.Errorf("delete expired exports: %w", err)
	}
	return tag.RowsAffected(), nil
}
