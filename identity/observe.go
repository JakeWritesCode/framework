package identity

import (
	"context"
	"log/slog"

	"example.com/you/framework/telemetry"
)

func logIdentityFailure(logger *slog.Logger, ctx context.Context, requestID, errorClass string) {
	if logger == nil {
		return
	}
	if requestID == "" {
		requestID = telemetry.RequestIDFromContext(ctx)
	}
	logger.ErrorContext(ctx, "identity request failed",
		"app", "identity",
		"request_id", requestID,
		"correlation_id", requestID,
		"error_class", errorClass,
	)
}
