package telemetry

import (
	"context"
	"log/slog"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/prometheus/client_golang/prometheus"
)

// MCPMetrics holds the default framework MCP tool instruments.
type MCPMetrics struct {
	calls    *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// NewMCPMetrics registers MCP tool counters and latency histograms.
func NewMCPMetrics(registerer prometheus.Registerer) (*MCPMetrics, error) {
	metrics := &MCPMetrics{
		calls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "framework",
			Subsystem: "mcp",
			Name:      "calls_total",
			Help:      "MCP tool calls completed.",
		}, []string{"tool", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "framework",
			Subsystem: "mcp",
			Name:      "call_duration_seconds",
			Help:      "MCP tool call duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"tool", "outcome"}),
	}
	if err := registerer.Register(metrics.calls); err != nil {
		return nil, err
	}
	if err := registerer.Register(metrics.duration); err != nil {
		return nil, err
	}
	return metrics, nil
}

// Middleware records one completion log and metrics sample per tool call.
func (m *MCPMetrics) Middleware(logger *slog.Logger) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			start := time.Now()
			result, err := next(ctx, method, req)
			elapsed := time.Since(start)

			tool := "unknown"
			if err == nil {
				if callReq, ok := req.(*mcp.CallToolRequest); ok && callReq.Params != nil && callReq.Params.Name != "" {
					tool = callReq.Params.Name
				}
			}
			outcome := "ok"
			errorClass := ""
			if err != nil {
				outcome = "error"
				errorClass = "protocol_error"
			} else if callResult, ok := result.(*mcp.CallToolResult); ok && callResult.IsError {
				outcome = "error"
				errorClass = "tool_error"
			}

			if m != nil {
				m.calls.WithLabelValues(tool, outcome).Inc()
				m.duration.WithLabelValues(tool, outcome).Observe(elapsed.Seconds())
			}
			if logger != nil {
				requestID := RequestIDFromContext(ctx)
				if requestID == "" {
					if extra := req.GetExtra(); extra != nil && extra.Header != nil {
						requestID = extra.Header.Get(RequestIDHeader)
					}
				}
				attrs := []any{
					"request_id", requestID,
					"correlation_id", requestID,
					"operation", "mcp.tools/call",
					"tool", tool,
					"outcome", outcome,
					"duration_ms", float64(elapsed) / float64(time.Millisecond),
				}
				if errorClass != "" {
					attrs = append(attrs, "error_class", errorClass)
				}
				logger.InfoContext(ctx, "mcp tool call completed", attrs...)
			}
			return result, err
		}
	}
}
