// Package server serves one inbound connector MCP server per configured
// server, each behind token checks and the scope-to-server rules.
package server

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/nexus-mcp/inbound"
	"go.temporal.io/sdk/client"

	"github.com/temporalio/nexus-connector-mcp/inbound-connector/internal/config"
	"github.com/temporalio/nexus-connector-mcp/inbound-connector/internal/identity"
)

// NewMCPServer returns the connector for s. Each tools/call is audited to
// records.
func NewMCPServer(c client.Client, s config.Server, records io.Writer, logger *slog.Logger) (*mcp.Server, error) {
	server, err := inbound.NewServer(inbound.Options{
		Client:   c,
		Services: []inbound.Service{{Name: s.Service, Endpoint: s.Endpoint}},
		Logger:   logger,
	})
	if err != nil {
		return nil, fmt.Errorf("servers %q: %w", s.Name, err)
	}
	server.AddReceivingMiddleware(audit(s.Name, records, logger))
	return server, nil
}

// NewHandler serves each of cfg's servers at /mcp/{name} with its protected
// resource metadata at /.well-known/oauth-protected-resource/mcp/{name}, and
// GET /healthz without a token.
func NewHandler(cfg *config.Config, servers map[string]*mcp.Server, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	for _, s := range cfg.Servers {
		path := "/mcp/" + s.Name
		allowed := allowedScopes(cfg.Authorization.Rules, s.Name)
		a := cfg.Auth
		a.Resource = cfg.Listen.PublicURL + path
		// Advertise the scopes that open this server, so that clients ask for them.
		a.ScopesSupported = slices.Concat(a.RequiredScopes, allowed)
		mcpHandler := mcp.NewStreamableHTTPHandler(
			func(*http.Request) *mcp.Server { return servers[s.Name] },
			// Stateless, and a closed request cancels its tool call, as in the
			// MCP 2026-07-28 spec. The connector then cancels the operation.
			&mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true},
		)
		metadataPath := identity.MetadataPath(a.Resource)
		challenge := fmt.Sprintf(`Bearer error="insufficient_scope", scope=%q, resource_metadata=%q`,
			strings.Join(a.ScopesSupported, " "), cfg.Listen.PublicURL+metadataPath)
		mux.Handle(metadataPath, identity.MetadataHandler(&a))
		mux.Handle(path, identity.RequireToken(&a, false, logger, authorize(s.Name, allowed, challenge, logger, mcpHandler)))
	}
	return mux
}

// allowedScopes returns the scopes of the rules that list server.
func allowedScopes(rules []config.Rule, server string) []string {
	var scopes []string
	for _, r := range rules {
		if slices.Contains(r.Servers, server) && !slices.Contains(scopes, r.Scope) {
			scopes = append(scopes, r.Scope)
		}
	}
	return scopes
}

// authorize serves a request with next only if the caller's token, which
// RequireToken has verified, has one of allowed in its scope or scp claim.
// Otherwise it answers 403 with challenge in WWW-Authenticate.
func authorize(server string, allowed []string, challenge string, logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		caller := identity.CallerFromTokenInfo(auth.TokenInfoFromContext(r.Context()))
		scopes := slices.Concat(caller.Scopes("scope"), caller.Scopes("scp"))
		if !slices.ContainsFunc(allowed, func(s string) bool { return slices.Contains(scopes, s) }) {
			logger.WarnContext(r.Context(), "denied access to server", "server", server, "caller", caller.Issuer+"#"+caller.Subject)
			w.Header().Set("WWW-Authenticate", challenge)
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
