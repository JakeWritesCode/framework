package domain

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/riverqueue/river"

	"example.com/you/framework/identity"
)

const (
	// ExportQueue is the River queue used by users background jobs.
	ExportQueue = "users"
	// ExportStatusPending means a requested export has not been built yet.
	ExportStatusPending = "pending"
	// ExportStatusReady means the profile snapshot is stored and readable.
	ExportStatusReady = "ready"
)

var (
	// ErrExportNotFound means no export exists for this user and ID.
	ErrExportNotFound = errors.New("export not found")
	// ErrJobsUnavailable means the host did not configure a River job client.
	ErrJobsUnavailable = errors.New("jobs are unavailable")
)

// Export is a small asynchronous snapshot of a user's own profile fields.
type Export struct {
	ID          string
	Status      string
	Profile     *Profile
	RequestedAt time.Time
	CompletedAt *time.Time
	ExpiresAt   time.Time
}

// ExportJobArgs asks the worker to build one export. It carries only the
// opaque export ID and the caller's correlation ID.
type ExportJobArgs struct {
	ExportID      string `json:"export_id"`
	CorrelationID string `json:"correlation_id"`
}

// Kind identifies the user export job handler.
func (ExportJobArgs) Kind() string { return "users.export" }

// InsertOpts bounds retries and routes export jobs to the users queue.
func (ExportJobArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: ExportQueue, MaxAttempts: 3}
}

// ExportSweepArgs asks the worker to remove expired exports.
type ExportSweepArgs struct {
	CorrelationID string `json:"correlation_id"`
}

// Kind identifies the expired export sweep job handler.
func (ExportSweepArgs) Kind() string { return "users.export_sweep" }

// InsertOpts routes sweep jobs to the users queue.
func (ExportSweepArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: ExportQueue, MaxAttempts: 2}
}

// ExportRepository persists export requests and results.
type ExportRepository interface {
	CreateExport(ctx context.Context, userID string, correlationID string) (Export, error)
	Export(ctx context.Context, userID string, exportID string) (Export, error)
	CompleteExport(ctx context.Context, exportID string) error
	DeleteExpiredExports(ctx context.Context, now time.Time) (int64, error)
}

// RequestExport stores a pending export and its River job in one transaction.
func (s *Service) RequestExport(
	ctx context.Context,
	actor identity.Actor,
	correlationID string,
) (Export, error) {
	if strings.TrimSpace(actor.UserID) == "" {
		return Export{}, identity.ErrNoActor
	}
	export, err := s.exports.CreateExport(ctx, actor.UserID, strings.TrimSpace(correlationID))
	if err != nil {
		return Export{}, fmt.Errorf("users: request export: %w", err)
	}
	return export, nil
}

// GetExport returns one export owned by the authenticated actor.
func (s *Service) GetExport(
	ctx context.Context,
	actor identity.Actor,
	exportID string,
) (Export, error) {
	if strings.TrimSpace(actor.UserID) == "" {
		return Export{}, identity.ErrNoActor
	}
	exportID = strings.TrimSpace(exportID)
	if exportID == "" || len(exportID) > 64 {
		return Export{}, fmt.Errorf("users: get export: %w", ErrExportNotFound)
	}
	export, err := s.exports.Export(ctx, actor.UserID, exportID)
	if err != nil {
		return Export{}, fmt.Errorf("users: get export: %w", err)
	}
	return export, nil
}

// CompleteExport builds one export idempotently. A missing export (deleted
// while queued or expired) is already satisfied.
func (s *Service) CompleteExport(ctx context.Context, exportID string) error {
	if strings.TrimSpace(exportID) == "" {
		return fmt.Errorf("users: complete export: %w", ErrExportNotFound)
	}
	if err := s.exports.CompleteExport(ctx, exportID); err != nil {
		return fmt.Errorf("users: complete export: %w", err)
	}
	return nil
}

// DeleteExpiredExports removes every overdue export, making repeated runs safe.
func (s *Service) DeleteExpiredExports(ctx context.Context, now time.Time) (int64, error) {
	deleted, err := s.exports.DeleteExpiredExports(ctx, now.UTC())
	if err != nil {
		return 0, fmt.Errorf("users: delete expired exports: %w", err)
	}
	return deleted, nil
}
