package jobs

import (
	"context"
	"log/slog"
	"strings"
)

// newRiverLogger wraps the process logger so River's raw error and panic
// fields cannot leak job data. Structured identifiers and outcomes remain.
func newRiverLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return nil
	}
	return slog.New(&redactingHandler{handler: logger.Handler()})
}

type redactingHandler struct {
	handler slog.Handler
}

func (h *redactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.handler.Enabled(ctx, level)
}

func (h *redactingHandler) Handle(ctx context.Context, record slog.Record) error {
	safe := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		safe.AddAttrs(redactAttr(attr))
		return true
	})
	return h.handler.Handle(ctx, safe)
}

func (h *redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	safe := make([]slog.Attr, len(attrs))
	for i, attr := range attrs {
		safe[i] = redactAttr(attr)
	}
	return &redactingHandler{handler: h.handler.WithAttrs(safe)}
}

func (h *redactingHandler) WithGroup(name string) slog.Handler {
	return &redactingHandler{handler: h.handler.WithGroup(name)}
}

func redactAttr(attr slog.Attr) slog.Attr {
	attr.Value = attr.Value.Resolve()
	switch strings.ToLower(attr.Key) {
	case "error", "err", "panic", "panic_val":
		return slog.String(attr.Key, "[redacted]")
	}
	if attr.Value.Kind() == slog.KindGroup {
		group := attr.Value.Group()
		safe := make([]slog.Attr, len(group))
		for i, item := range group {
			safe[i] = redactAttr(item)
		}
		attr.Value = slog.GroupValue(safe...)
	}
	return attr
}
