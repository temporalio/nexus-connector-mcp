package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc/oidctest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/temporalio/nexus-connector-mcp/inbound-connector/internal/config"
)

const publicURL = "https://connector.example.com"

// fixture is a connector with two servers, environments and tickets, behind a
// local OIDC issuer.
type fixture struct {
	issuer  string
	key     *rsa.PrivateKey
	handler http.Handler
	audit   *bytes.Buffer
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	idp := &oidctest.Server{PublicKeys: []oidctest.PublicKey{{PublicKey: &key.PublicKey, KeyID: "k1", Algorithm: "RS256"}}}
	srv := httptest.NewServer(idp)
	t.Cleanup(srv.Close)
	idp.SetIssuer(srv.URL)

	cfg := &config.Config{
		Listen: config.Listen{Address: ":0", PublicURL: publicURL},
		Auth:   config.Auth{Issuer: srv.URL, Audience: publicURL, RequiredScopes: []string{"mcp:access"}},
		Servers: []config.Server{
			{Name: "environments", Endpoint: "platform-endpoint", Service: "environments"},
			{Name: "tickets", Endpoint: "mcp-tools-endpoint", Service: "tickets"},
		},
		Authorization: config.Authorization{Rules: []config.Rule{
			{Scope: "platform:tools", Servers: []string{"environments", "tickets"}},
			{Scope: "support:tools", Servers: []string{"tickets"}},
		}},
	}
	f := &fixture{issuer: srv.URL, key: key, audit: &bytes.Buffer{}}
	logger := slog.New(slog.DiscardHandler)
	servers := map[string]*mcp.Server{}
	for _, s := range cfg.Servers {
		// A plain MCP server stands in for the inbound connector, which needs Temporal.
		m := mcp.NewServer(&mcp.Implementation{Name: s.Name}, nil)
		mcp.AddTool(m, &mcp.Tool{Name: "echo"}, func(_ context.Context, _ *mcp.CallToolRequest, in struct{ Text string }) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: in.Text}}}, nil, nil
		})
		m.AddReceivingMiddleware(audit(s.Name, f.audit, logger))
		servers[s.Name] = m
	}
	f.handler = NewHandler(cfg, servers, logger)
	return f
}

// token returns a token from the fixture's issuer with claims over the defaults.
func (f *fixture) token(t *testing.T, claims map[string]any) string {
	t.Helper()
	c := map[string]any{"iss": f.issuer, "sub": "alice", "aud": publicURL, "exp": time.Now().Add(time.Hour).Unix(), "scope": "mcp:access support:tools"}
	for k, v := range claims {
		c[k] = v
	}
	b, err := json.Marshal(c)
	require.NoError(t, err)
	return oidctest.SignIDToken(f.key, "k1", "RS256", string(b))
}

// post sends an MCP tools/list request to path with token.
func (f *fixture) post(path, token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, r)
	return w
}

func TestMissingTokenGetsChallenge(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	w := f.post("/mcp/tickets", "")
	require.Equal(t, http.StatusUnauthorized, w.Code)
	challenge := w.Header().Get("WWW-Authenticate")
	require.Contains(t, challenge, `resource_metadata="https://connector.example.com/.well-known/oauth-protected-resource/mcp/tickets"`)
	require.Contains(t, challenge, `scope="mcp:access platform:tools support:tools"`)
}

func TestTokenRejected(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for name, tt := range map[string]struct {
		claims map[string]any
		code   int
	}{
		"wrong audience":         {map[string]any{"aud": "https://other.example.com"}, http.StatusUnauthorized},
		"wrong issuer":           {map[string]any{"iss": "https://other.example.com"}, http.StatusUnauthorized},
		"expired":                {map[string]any{"exp": time.Now().Add(-time.Hour).Unix()}, http.StatusUnauthorized},
		"missing required scope": {map[string]any{"scope": "support:tools"}, http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			w := f.post("/mcp/tickets", f.token(t, tt.claims))
			require.Equal(t, tt.code, w.Code, w.Body.String())
			require.NotEmpty(t, w.Header().Get("WWW-Authenticate"))
		})
	}
}

func TestRulesSelectServers(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	token := f.token(t, nil) // mcp:access support:tools

	w := f.post("/mcp/environments", token)
	require.Equal(t, http.StatusForbidden, w.Code)
	require.Contains(t, w.Header().Get("WWW-Authenticate"), `error="insufficient_scope"`)

	require.Equal(t, http.StatusOK, f.post("/mcp/tickets", token).Code)

	// scp as an array counts too.
	scp := f.token(t, map[string]any{"scope": "mcp:access", "scp": []string{"platform:tools"}})
	require.Equal(t, http.StatusOK, f.post("/mcp/environments", scp).Code)
}

func TestToolCallIsAudited(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	srv := httptest.NewServer(f.handler)
	t.Cleanup(srv.Close)
	token := f.token(t, nil)
	transport := &mcp.StreamableClientTransport{
		Endpoint:   srv.URL + "/mcp/tickets",
		HTTPClient: &http.Client{Transport: bearer{token}},
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(t.Context(), transport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })

	tools, err := session.ListTools(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, tools.Tools, 1)
	res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{"Text": "hi"}})
	require.NoError(t, err)
	require.Equal(t, "hi", res.Content[0].(*mcp.TextContent).Text)

	var rec auditRecord
	require.NoError(t, json.Unmarshal(f.audit.Bytes(), &rec))
	require.Equal(t, f.issuer+"#alice", rec.Caller)
	require.Equal(t, "tickets", rec.Server)
	require.Equal(t, "echo", rec.Tool)
	require.Equal(t, "ok", rec.Outcome)
}

type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

func TestMetadata(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/.well-known/oauth-protected-resource/mcp/environments", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var meta struct {
		Resource             string   `json:"resource"`
		AuthorizationServers []string `json:"authorization_servers"`
		ScopesSupported      []string `json:"scopes_supported"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &meta))
	require.Equal(t, publicURL+"/mcp/environments", meta.Resource)
	require.Equal(t, []string{f.issuer}, meta.AuthorizationServers)
	require.Equal(t, []string{"mcp:access", "platform:tools"}, meta.ScopesSupported)
}

func TestHealthz(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	w := httptest.NewRecorder()
	f.handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	require.Equal(t, http.StatusOK, w.Code)
	body, _ := io.ReadAll(w.Body)
	require.Equal(t, "ok\n", string(body))
}
