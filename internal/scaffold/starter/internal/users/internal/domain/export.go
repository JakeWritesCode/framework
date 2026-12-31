package domain

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/JakeWritesCode/framework/identity"
)

// ExportStatus is the closed set of export lifecycle states.
type ExportStatus string

const (
	// ExportStatusPending means a requested export has not been built yet.
	ExportStatusPending ExportStatus = "pending"
	// ExportStatusReady means the profile snapshot is stored and readable.
	ExportStatusReady ExportStatus = "ready"
	// ExportStatusFailed means the export job was permanently discarded.
	ExportStatusFailed ExportStatus = "failed"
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
	Status      ExportStatus
	Profile     *Profile
	RequestedAt time.Time
	CompletedAt *time.Time
	ExpiresAt   time.Time
}

// ExportRepository persists export requests and results.
type ExportRepository interface {
	CreateExport(ctx context.Context, userID string, correlationID string) (Export, error)
	Export(ctx context.Context, userID string, exportID string) (Export, error)
	CompleteExport(ctx context.Context, exportID string) error
	FailExport(ctx context.Context, exportID string) error
	ReconcileFailedExports(ctx context.Context) (int64, error)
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

// FailExport marks a pending export terminally failed without overwriting a
// ready or deleted result.
func (s *Service) FailExport(ctx context.Context, exportID string) error {
	if strings.TrimSpace(exportID) == "" {
		return fmt.Errorf("users: fail export: %w", ErrExportNotFound)
	}
	if err := s.exports.FailExport(ctx, exportID); err != nil {
		return fmt.Errorf("users: fail export: %w", err)
	}
	return nil
}

// ReconcileFailedExports marks pending rows whose River job was discarded or
// cancelled after a missed worker update.
func (s *Service) ReconcileFailedExports(ctx context.Context) (int64, error) {
	count, err := s.exports.ReconcileFailedExports(ctx)
	if err != nil {
		return 0, fmt.Errorf("users: reconcile failed exports: %w", err)
	}
	return count, nil
}

// DeleteExpiredExports removes every overdue export, making repeated runs safe.
func (s *Service) DeleteExpiredExports(ctx context.Context, now time.Time) (int64, error) {
	deleted, err := s.exports.DeleteExpiredExports(ctx, now.UTC())
	if err != nil {
		return 0, fmt.Errorf("users: delete expired exports: %w", err)
	}
	return deleted, nil
}
