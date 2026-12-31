package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JakeWritesCode/framework/identity/authtest"
)

func TestComposeStackSmoke(t *testing.T) {
	if os.Getenv("FRAMEWORK_TEST_COMPOSE") != "1" {
		t.Skip("FRAMEWORK_TEST_COMPOSE is not set; run make test-compose")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolve project root: %v", err)
	}
	provider := authtest.NewPublic("smoke-web", "smoke-web-secret")
	t.Cleanup(provider.Close)
	issuerTLS := startSmokeIssuerTLSProxy(t, provider)
	t.Cleanup(issuerTLS.Close)
	provider.SetPublicBaseURL(fmt.Sprintf("https://host.docker.internal:%d", issuerTLS.Port()))

	tmp := t.TempDir()
	caPath := filepath.Join(tmp, "ca.pem")
	if err := os.WriteFile(caPath, issuerTLS.CAPEM(), 0o644); err != nil {
		t.Fatalf("write smoke CA: %v", err)
	}
	apiAddr := freeAddr(t)
	_, apiPort, err := net.SplitHostPort(apiAddr)
	if err != nil {
		t.Fatalf("parse smoke API address: %v", err)
	}
	pgAddr := freeAddr(t)
	_, pgPort, err := net.SplitHostPort(pgAddr)
	if err != nil {
		t.Fatalf("parse smoke Postgres address: %v", err)
	}
	suffix := smokeSuffix()
	projectName := "app-smoke-" + suffix
	imageTag := "app-smoke-" + suffix + ":local"
	overridePath := filepath.Join(tmp, "compose.smoke.yaml")
	override := fmt.Sprintf(`services:
  api:
    extra_hosts:
      - "host.docker.internal:host-gateway"
    volumes:
      - %s:/etc/ssl/test-ca.pem:ro
    environment:
      SSL_CERT_FILE: /etc/ssl/test-ca.pem
  worker:
    extra_hosts:
      - "host.docker.internal:host-gateway"
`, caPath)
	if err := os.WriteFile(overridePath, []byte(override), 0o644); err != nil {
		t.Fatalf("write compose smoke override: %v", err)
	}
	envPath := filepath.Join(root, ".env")
	originalEnv, envErr := os.ReadFile(envPath)
	hadEnv := envErr == nil
	if envErr != nil && !os.IsNotExist(envErr) {
		t.Fatalf("read existing .env: %v", envErr)
	}
	env := strings.Join([]string{
		"POSTGRES_USER=garden",
		"POSTGRES_PASSWORD=garden",
		"POSTGRES_DB=garden",
		"POSTGRES_PORT=" + pgPort,
		"API_PORT=" + apiPort,
		"APP_IMAGE=" + imageTag,
		"DATABASE_URL=postgres://garden:garden@127.0.0.1:" + pgPort + "/garden?sslmode=disable",
		"API_AUDIENCE=https://api.smoke.test/v1",
		"API_ALLOWED_CLIENTS=smoke-api-client",
		"MCP_ISSUER=" + provider.Issuer,
		"MCP_RESOURCE=http://127.0.0.1:" + apiPort + "/mcp",
		"MCP_ALLOWED_CLIENTS=smoke-mcp-client",
		"AUTH_ISSUER=" + provider.Issuer,
		"AUTH_CLIENT_ID=smoke-web",
		"AUTH_CLIENT_SECRET=smoke-web-secret",
		"AUTH_REDIRECT_URL=http://127.0.0.1:" + apiPort + "/auth/callback",
		"AUTH_LOGOUT_REDIRECT_URL=http://127.0.0.1:" + apiPort + "/",
		"AUTH_COOKIE_SECURE=false",
		"AUTH_HTTP_TIMEOUT=5s",
		"SHUTDOWN_TIMEOUT=5s",
		"SHUTDOWN_GRACE_PERIOD=10s",
		"SERVICE_NAME=garden",
		"APP_VERSION=smoke",
		"ENVIRONMENT=development",
		"LOG_LEVEL=info",
		"LOG_FORMAT=json",
	}, "\n") + "\n"
	if err := os.WriteFile(envPath, []byte(env), 0o644); err != nil {
		t.Fatalf("write smoke .env: %v", err)
	}
	t.Cleanup(func() {
		if hadEnv {
			_ = os.WriteFile(envPath, originalEnv, 0o644)
		} else {
			_ = os.Remove(envPath)
		}
	})
	compose := func(args ...string) (string, error) {
		commandArgs := []string{
			"compose", "-p", projectName,
			"-f", "compose.yaml", "-f", overridePath, "--env-file", ".env",
		}
		commandArgs = append(commandArgs, args...)
		command := exec.CommandContext(ctx, "docker", commandArgs...)
		command.Dir = root
		command.Env = composeSmokeEnv()
		out, err := command.CombinedOutput()
		return string(out), err
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cleanupCancel()
		command := exec.CommandContext(cleanupCtx, "docker", "compose", "-p", projectName,
			"-f", "compose.yaml", "-f", overridePath, "--env-file", ".env",
			"down", "-v", "--remove-orphans")
		command.Dir = root
		command.Env = composeSmokeEnv()
		_ = command.Run()
	})
	if out, err := compose("up", "-d", "--build", "--wait"); err != nil {
		logs, _ := compose("logs", "--no-color")
		t.Fatalf("compose smoke up failed: %v\n%s\n%s", err, out, logs)
	}
	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := client.Get("http://127.0.0.1:" + apiPort + "/readyz")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			logs, _ := compose("logs", "--no-color")
			t.Fatalf("API did not become ready in Compose smoke test: %v\n%s", err, logs)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if out, err := compose("exec", "-T", "worker", "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9091/readyz"); err != nil {
		t.Fatalf("worker not ready in Compose smoke test: %v\n%s", err, out)
	}
}

func composeSmokeEnv() []string {
	env := os.Environ()
	filtered := make([]string, 0, len(env))
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "COMPOSE_") {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

func smokeSuffix() string {
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	const hexChars = "0123456789abcdef"
	out := make([]byte, len(raw)*2)
	for i, b := range raw {
		out[i*2] = hexChars[b>>4]
		out[i*2+1] = hexChars[b&0xf]
	}
	return string(out)
}

type smokeIssuerTLS struct {
	server   *http.Server
	listener net.Listener
	caPEM    []byte
}

func (p *smokeIssuerTLS) Port() int {
	return p.listener.Addr().(*net.TCPAddr).Port
}

func (p *smokeIssuerTLS) CAPEM() []byte {
	return append([]byte(nil), p.caPEM...)
}

func (p *smokeIssuerTLS) Close() {
	_ = p.server.Close()
}

func startSmokeIssuerTLSProxy(t *testing.T, provider *authtest.Provider) *smokeIssuerTLS {
	t.Helper()
	upstream, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", provider.Port()))
	if err != nil {
		t.Fatalf("parse smoke issuer upstream: %v", err)
	}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate smoke CA key: %v", err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "app smoke test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create smoke CA certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse smoke CA certificate: %v", err)
	}
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate smoke leaf key: %v", err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "host.docker.internal"},
		DNSNames:     []string{"host.docker.internal", "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create smoke leaf certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(leafKey)})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load smoke issuer TLS keypair: %v", err)
	}
	listener, err := tls.Listen("tcp", "0.0.0.0:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("listen for smoke issuer TLS proxy: %v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	server := &http.Server{Handler: proxy, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return &smokeIssuerTLS{
		server:   server,
		listener: listener,
		caPEM:    pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
	}
}
