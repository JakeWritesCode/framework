// Package jobs holds the users app's River job arguments and queue options.
package jobs

import "github.com/riverqueue/river"

// Queue is the River queue used by users background jobs.
const Queue = "users"

// ExportArgs asks the worker to build one export. It carries only the opaque
// export ID and the caller's correlation ID.
type ExportArgs struct {
	ExportID      string `json:"export_id"`
	CorrelationID string `json:"correlation_id"`
}

// Kind identifies the user export job handler.
func (ExportArgs) Kind() string { return "users.export" }

// InsertOpts bounds retries and routes export jobs to the users queue.
func (ExportArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue, MaxAttempts: 3}
}

// ExportSweepArgs asks the worker to remove expired exports and reconcile
// discarded jobs.
type ExportSweepArgs struct {
	CorrelationID string `json:"correlation_id"`
}

// Kind identifies the expired export sweep job handler.
func (ExportSweepArgs) Kind() string { return "users.export_sweep" }

// InsertOpts routes sweep jobs to the users queue.
func (ExportSweepArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue, MaxAttempts: 2}
}
