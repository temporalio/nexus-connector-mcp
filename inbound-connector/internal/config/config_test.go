package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadExample(t *testing.T) {
	t.Setenv("CODEC_TOKEN", "secret")
	cfg, err := Load("../../connector.example.yaml", false)
	require.NoError(t, err)
	require.Equal(t, "https://connector.example.com", cfg.Listen.PublicURL)
	require.Equal(t, "https://codec.example.com", cfg.Temporal.Codec.Endpoint)
	require.Len(t, cfg.Servers, 2)
	require.Equal(t, []string{"environments", "tickets"}, cfg.Authorization.Rules[0].Servers)
}

const valid = `
listen: { address: ":8080", public_url: "https://connector.example.com" }
auth: { issuer: "https://login.example.com/", audience: "https://connector.example.com" }
servers: [{ name: tickets, endpoint: e, service: s }]
authorization: { rules: [{ scope: support:tools, servers: [tickets] }] }
`

func TestLoadRejects(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ yaml, err string }{
		{valid + "extra: 1\n", "field extra not found"},
		{strings.Replace(valid, `audience:`, `audiences:`, 1), "field audiences not found"},
		{"", "config is empty"},
		{strings.Replace(valid, `name: tickets`, `name: "Tickets/x"`, 1), "servers[0].name"},
		{strings.Replace(valid, `endpoint: e,`, ``, 1), "servers[0].endpoint is required"},
		{strings.Replace(valid, `service: s`, ``, 1), "servers[0].service is required"},
		{strings.Replace(valid, `servers: [{ name: tickets, endpoint: e, service: s }]`, `servers: []`, 1), "servers: at least one"},
		{strings.Replace(valid, `https://connector.example.com"`, `http://connector.example.com"`, 1), "listen.public_url"},
		{strings.Replace(valid, `https://connector.example.com"`, `https://connector.example.com/mcp"`, 1), "listen.public_url must have no path"},
		{strings.Replace(valid, `https://login.example.com/`, `http://login.example.com/`, 1), "auth.issuer"},
		{strings.Replace(valid, `audience: "https://connector.example.com"`, ``, 1), "auth.audience is required"},
		{strings.Replace(valid, `servers: [tickets]`, `servers: [nope]`, 1), `authorization.rules[0].servers: "nope"`},
		{strings.Replace(valid, `rules: [{ scope: support:tools, servers: [tickets] }]`, `rules: []`, 1), "authorization.rules: at least one"},
		{valid + "temporal: { codec: { endpoint: https://codec.example.com, auth: { bearer_token_env: NOT_SET_ANYWHERE } } }\n", "bearer_token_env"},
	} {
		_, err := Load(write(t, tt.yaml), false)
		require.ErrorContains(t, err, tt.err, tt.yaml)
	}
}

func TestLoadStdioSkipsHTTPSections(t *testing.T) {
	t.Parallel()
	_, err := Load(write(t, "servers: [{ name: tickets, endpoint: e, service: s }]\n"), true)
	require.NoError(t, err)
}

func TestLoopbackIsAllowedOverHTTP(t *testing.T) {
	t.Parallel()
	yaml := strings.NewReplacer(`https://connector.example.com"`, `http://localhost:8080"`, `https://login.example.com/`, `http://127.0.0.1:9000`).Replace(valid)
	_, err := Load(write(t, yaml), false)
	require.NoError(t, err)
}

func write(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
	return path
}
