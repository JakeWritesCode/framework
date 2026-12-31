package identity

import (
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"github.com/JakeWritesCode/framework/problem"
)

// MCP scopes used by the protected resource metadata and bearer checks.
const (
	MCPScopeProfileRead   = "profile:read"
	MCPScopeOfflineAccess = "offline_access"
)

// MCPConfig configures the host's shared /mcp endpoint and public metadata.
type MCPConfig struct {
	Issuer         string
	Resource       string
	AllowedOrigins []string
	Verifier       auth.TokenVerifier
}

// MountMCP mounts the public protected resource metadata and the protected
// Streamable HTTP MCP handler on router.
func MountMCP(router chi.Router, server *mcp.Server, cfg MCPConfig) error {
	if router == nil {
		return errors.New("identity: nil router")
	}
	if server == nil {
		return errors.New("identity: nil MCP server")
	}
	if strings.TrimSpace(cfg.Issuer) == "" {
		return errors.New("identity: MCP issuer is required")
	}
	if strings.TrimSpace(cfg.Resource) == "" {
		return errors.New("identity: MCP resource is required")
	}
	if cfg.Verifier == nil {
		return errors.New("identity: MCP token verifier is required")
	}

	metadataURL, metadataPath, err := resourceMetadataURL(cfg.Resource)
	if err != nil {
		return err
	}

	metadata := &oauthex.ProtectedResourceMetadata{
		Resource:               cfg.Resource,
		AuthorizationServers:   []string{cfg.Issuer},
		ScopesSupported:        []string{MCPScopeProfileRead, MCPScopeOfflineAccess},
		BearerMethodsSupported: []string{"header"},
	}
	metadataHandler := auth.ProtectedResourceMetadataHandler(metadata)
	router.Handle(metadataPath, metadataHandler)
	const rootMetadataPath = "/.well-known/oauth-protected-resource"
	if metadataPath != rootMetadataPath {
		router.Handle(rootMetadataPath, metadataHandler)
	}

	streamable := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true},
	)
	protected := auth.RequireBearerToken(cfg.Verifier, &auth.RequireBearerTokenOptions{
		ResourceMetadataURL: metadataURL,
		Scopes:              []string{MCPScopeProfileRead},
	})(streamable)
	handler := requireAllowedOrigin(cfg.AllowedOrigins)(protected)
	router.Handle("/mcp", handler)
	return nil
}

func resourceMetadataURL(resource string) (metadataURL, metadataPath string, err error) {
	parsed, err := url.Parse(resource)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", "", errors.New("identity: MCP resource must be an absolute URL")
	}
	path := strings.TrimSuffix(parsed.Path, "/")
	parsed.Path = "/.well-known/oauth-protected-resource" + path
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String(), parsed.Path, nil
}

func requireAllowedOrigin(allowed []string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin != "" && !slices.Contains(allowed, origin) {
				problem.Write(w, problem.New(http.StatusForbidden, "Origin is not allowed."))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
