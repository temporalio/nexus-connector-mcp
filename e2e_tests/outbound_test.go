//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/nexus-mcp/inbound"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// upstreamTools are the tools that TestOutbound calls.
var upstreamTools = []string{gofixtures.UpstreamBroken, gofixtures.UpstreamEcho, gofixtures.UpstreamToolError}

// listedUpstreamTools are all tools of the shared upstream, sorted.
var listedUpstreamTools = []string{
	gofixtures.UpstreamBroken,
	gofixtures.UpstreamEcho,
	gofixtures.UpstreamToolError,
	gofixtures.UpstreamUnauthorized,
	gofixtures.UpstreamUnavailable,
}

// TestOutbound calls each upstream tool through each proxy language from each
// caller.
func TestOutbound(t *testing.T) {
	t.Parallel()

	for _, caller := range harness.Callers {
		for _, proxy := range harness.ProxyLangs {
			for _, tool := range upstreamTools {
				t.Run(caller+"/"+proxy+"/"+tool, func(t *testing.T) {
					t.Parallel()
					endpoint, err := env.Proxy(proxy)
					require.NoError(t, err)
					ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
					defer cancel()

					message := "from " + caller + " through " + proxy
					result, err := env.CallTool(ctx, caller, endpoint, harness.UpstreamService, tool, contract.Input{Message: message})
					require.NoError(t, err)
					require.Equal(t, listedUpstreamTools, result.Tools)
					switch tool {
					case gofixtures.UpstreamEcho:
						require.False(t, result.IsError, "tool error: %s", result.Text)
						requireUpstreamEcho(t, result, message)
					case gofixtures.UpstreamToolError:
						require.True(t, result.IsError)
						require.Equal(t, "tool error: "+message, result.Text)
					case gofixtures.UpstreamBroken:
						// The broken upstream answers with a JSON-RPC internal
						// error. Both proxies classify it as UpstreamError.
						require.True(t, result.IsError)
						require.Contains(t, result.Text, "UpstreamError")
					}
				})
			}
		}
	}
}

// TestOutboundToolNewUpstream calls a tool that the upstream adds after the
// connector cached the tool list. The proxy has its own upstream. tools/call
// lists the tools again, because the cached list does not have the name.
func TestOutboundToolNewUpstream(t *testing.T) {
	t.Parallel()

	for _, proxy := range harness.ProxyLangs {
		t.Run(proxy, func(t *testing.T) {
			t.Parallel()
			endpoint, upstream, err := env.NewUpstreamProxy(proxy)
			require.NoError(t, err)
			url, err := env.Connector(harness.ConnectorOptions{
				Services:        []inbound.Service{{Name: harness.UpstreamService, Endpoint: endpoint}},
				ReturnTaskAfter: inbound.NeverReturnTask,
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()
			session, err := harness.ConnectMCP(ctx, url)
			require.NoError(t, err)
			defer func() { _ = session.Close() }()

			// The first call fills the tool cache.
			result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: gofixtures.UpstreamEcho, Arguments: contract.Input{Message: "first"}})
			require.NoError(t, err)
			require.False(t, result.IsError, "tool error: %s", contentText(result))
			late := "late_" + uuid.NewString()[:8]
			upstream.AddEcho(late)
			listed, err := session.ListTools(ctx, nil)
			require.NoError(t, err)
			require.Positive(t, listed.TTLMs)
			require.False(t, hasTool(listed, late))
			result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: late, Arguments: contract.Input{Message: "late"}})
			require.NoError(t, err)
			require.False(t, result.IsError, "tool error: %s", contentText(result))
			require.Equal(t, contract.Output{Message: "late", Kind: gofixtures.KindUpstream}, structured(t, result))

			// The call updated the list for all sessions.
			other, err := harness.ConnectMCP(ctx, url)
			require.NoError(t, err)
			defer func() { _ = other.Close() }()
			listed, err = other.ListTools(ctx, nil)
			require.NoError(t, err)
			require.True(t, hasTool(listed, late))
		})
	}
}

// hasTool reports whether list has the tool name.
func hasTool(list *mcp.ListToolsResult, name string) bool {
	return slices.ContainsFunc(list.Tools, func(tool *mcp.Tool) bool { return tool.Name == name })
}

// TestOutboundUnknownTool calls a tool that the upstream does not list.
func TestOutboundUnknownTool(t *testing.T) {
	t.Parallel()

	for _, caller := range harness.Callers {
		for _, proxy := range harness.ProxyLangs {
			t.Run(caller+"/"+proxy, func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Proxy(proxy)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()

				result, err := env.CallTool(ctx, caller, endpoint, harness.UpstreamService, "missing", contract.Input{Message: "x"})
				requireUnknownTool(t, caller, result, err)
			})
		}
	}
}

// requireUpstreamEcho requires the structured output of an upstream echo.
func requireUpstreamEcho(t *testing.T, result harness.CallResult, message string) {
	t.Helper()
	var got contract.Output
	require.NoError(t, json.Unmarshal(result.StructuredContent, &got), "content: %s", result.Text)
	require.Equal(t, contract.Output{Message: message, Kind: gofixtures.KindUpstream}, got)
}

// TestOutboundHTTPErrorStatus calls upstream tools whose tools/call gets an
// HTTP error status with no JSON-RPC body. Both proxies fail the Activity with
// the non-retryable UpstreamError, so the call fails without retries.
func TestOutboundHTTPErrorStatus(t *testing.T) {
	t.Parallel()

	for _, caller := range harness.Callers {
		for _, proxy := range harness.ProxyLangs {
			for _, tool := range []string{gofixtures.UpstreamUnauthorized, gofixtures.UpstreamUnavailable} {
				t.Run(caller+"/"+proxy+"/"+tool, func(t *testing.T) {
					t.Parallel()
					endpoint, err := env.Proxy(proxy)
					require.NoError(t, err)
					ctx, cancel := context.WithTimeout(t.Context(), failFastTimeout)
					defer cancel()

					result, err := env.CallTool(ctx, caller, endpoint, harness.UpstreamService, tool, contract.Input{Message: "x"})
					require.NoError(t, err)
					require.True(t, result.IsError)
					require.Contains(t, result.Text, "UpstreamError")
				})
			}
		}
	}
}

// TestOutboundInvalidToolList lists the tools of an upstream whose first tool
// list has a reserved or a repeated name. The proxy has no earlier list, so
// list_tools fails with a non-retryable error, and each caller fails without
// retries.
func TestOutboundInvalidToolList(t *testing.T) {
	t.Parallel()

	for _, caller := range harness.Callers {
		for _, proxy := range harness.ProxyLangs {
			for name := range harness.InvalidToolLists {
				t.Run(caller+"/"+proxy+"/"+name, func(t *testing.T) {
					t.Parallel()
					endpoint, err := env.InvalidProxy(proxy, name)
					require.NoError(t, err)
					ctx, cancel := context.WithTimeout(t.Context(), failFastTimeout)
					defer cancel()

					_, err = env.CallTool(ctx, caller, endpoint, harness.UpstreamService, gofixtures.UpstreamEcho, contract.Input{Message: "x"})
					require.ErrorContains(t, err, "upstream tool list is not valid")
				})
			}
		}
	}
}
