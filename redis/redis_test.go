package redis

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/JakeWritesCode/framework/telemetry"
)

func TestOpenRequiresURL(t *testing.T) {
	t.Parallel()
	client, err := Open(context.Background(), Config{})
	if err == nil {
		t.Fatal("Open() error = nil, want error")
	}
	if client != nil {
		t.Fatal("Open() client != nil, want nil")
	}
	if !strings.Contains(err.Error(), "redis: URL is required") {
		t.Fatalf("Open() error = %q, want URL required", err)
	}
}

func TestOpenRejectsInvalidURL(t *testing.T) {
	t.Parallel()
	if _, err := Open(context.Background(), Config{URL: "http://not-redis"}); err == nil {
		t.Fatal("Open() with non-redis URL succeeded, want error")
	}
}

func TestOpenFailsWhenUnreachable(t *testing.T) {
	t.Parallel()
	addr := closedAddress(t)
	url := "redis://" + addr + "/0?dial_timeout=200ms&max_retries=0"
	if _, err := Open(context.Background(), Config{URL: url}); err == nil {
		t.Fatal("Open() against closed port succeeded, want error")
	}
}

func TestReadyReportsConnection(t *testing.T) {
	t.Parallel()
	url := testRedisURL(t)
	ctx := context.Background()
	client, err := Open(ctx, Config{URL: url, Name: "test"})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if err := Ready(ctx, client); err != nil {
		t.Fatalf("Ready() error = %v", err)
	}
	if err := Ready(ctx, nil); err == nil {
		t.Fatal("Ready(nil) error = nil, want error")
	}

	registry := prometheus.NewRegistry()
	if err := registry.Register(telemetry.NewRedisCollector(client, "test")); err != nil {
		t.Fatalf("register redis collector: %v", err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	found := false
	for _, family := range families {
		if family.GetName() == "framework_redis_connections" {
			found = true
		}
	}
	if !found {
		t.Fatal("framework_redis_connections metric missing")
	}

	_ = client.Close()
	if err := Ready(ctx, client); err == nil {
		t.Fatal("Ready() after Close error = nil, want error")
	}
}

func closedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

func testRedisURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("FRAMEWORK_TEST_REDIS_URL")
	if url == "" {
		if os.Getenv("FRAMEWORK_REQUIRE_REDIS") == "1" {
			t.Fatal("FRAMEWORK_TEST_REDIS_URL is required when FRAMEWORK_REQUIRE_REDIS=1")
		}
		t.Skip("FRAMEWORK_TEST_REDIS_URL is not set; run make test-redis")
	}
	return url
}
