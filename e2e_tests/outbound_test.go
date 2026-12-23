//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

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
	gofixtures.UpstreamAsk,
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
// proxy cached the tool list. The proxy has its own upstream, and the
// connector serves one service without prefixes, so tools/call does not list
// the tools. The proxy refreshes its tool list on the cache miss.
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
			result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: late, Arguments: contract.Input{Message: "late"}})
			require.NoError(t, err)
			require.False(t, result.IsError, "tool error: %s", contentText(result))
			require.Equal(t, contract.Output{Message: "late", Kind: gofixtures.KindUpstream}, structured(t, result))
		})
	}
}

// upstreamAnswers are the answers to the questions of UpstreamAsk.
var upstreamAnswers = map[string]string{"city": "Paris", "seat": "12A"}

// TestOutboundElicitation calls an upstream tool that asks two questions. The
// questions go through the proxy and the connector to the Go MCP client, and
// the answers go back.
func TestOutboundElicitation(t *testing.T) {
	t.Parallel()

	for _, proxy := range harness.ProxyLangs {
		for _, test := range []struct {
			name            string
			stateful        bool
			protocolVersion string
		}{
			{"input_required", false, ""},
			{"earlier protocol version", true, "2025-11-25"},
		} {
			t.Run(proxy+"/"+test.name, func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Proxy(proxy)
				require.NoError(t, err)
				url, err := env.Connector(harness.ConnectorOptions{
					Services: []inbound.Service{{Name: harness.UpstreamService, Endpoint: endpoint}},
					Stateful: test.stateful,
				})
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()
				session, err := harness.ConnectMCPWithOptions(ctx, url, &mcp.ClientOptions{
					ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
						key := req.Params.Message
						return &mcp.ElicitResult{Action: "accept", Content: map[string]any{key: upstreamAnswers[key]}}, nil
					},
				}, &mcp.ClientSessionOptions{ProtocolVersion: test.protocolVersion})
				require.NoError(t, err)
				defer func() { _ = session.Close() }()

				result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: gofixtures.UpstreamAsk, Arguments: contract.Input{Message: "trip"}})
				require.NoError(t, err)
				require.False(t, result.IsError, "tool error: %s", contentText(result))
				require.Equal(t, map[string]any{"message": "trip", "city": "Paris", "seat": "12A"}, result.StructuredContent)
			})
		}
	}
}

// TestOutboundElicitationFromTasksClient calls the asking upstream tool with a
// client that supports tasks. The client can answer only if the upstream asks
// before the connector returns a task.
func TestOutboundElicitationFromTasksClient(t *testing.T) {
	t.Parallel()

	for _, proxy := range harness.ProxyLangs {
		for _, returnTaskAfter := range []time.Duration{0, callTimeout} {
			t.Run(proxy+"/"+returnTaskAfter.String(), func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Proxy(proxy)
				require.NoError(t, err)
				url, err := env.Connector(harness.ConnectorOptions{
					Services:        []inbound.Service{{Name: harness.UpstreamService, Endpoint: endpoint}},
					ReturnTaskAfter: returnTaskAfter,
				})
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()
				client := harness.TaskClient{URL: url}
				input := contract.Input{Message: "trip"}

				created, result, err := client.CallTool(ctx, gofixtures.UpstreamAsk, input)
				require.NoError(t, err)
				if returnTaskAfter == 0 {
					require.Equal(t, "task", created.ResultType)
					waitForTask(ctx, t, client, created.TaskID, "failed")
					return
				}
				for _, key := range []string{"city", "seat"} {
					require.NotNil(t, result)
					require.True(t, result.NeedsInput())
					require.Contains(t, result.InputRequests, key)
					_, result, err = client.AnswerTool(ctx, gofixtures.UpstreamAsk, input, result.RequestState,
						map[string]*mcp.ElicitResult{key: {Action: "accept", Content: map[string]any{key: upstreamAnswers[key]}}})
					require.NoError(t, err)
				}
				require.NotNil(t, result)
				require.Equal(t, map[string]any{"message": "trip", "city": "Paris", "seat": "12A"}, result.StructuredContent)
			})
		}
	}
}

// TestOutboundElicitationFromWorkflow calls the asking upstream tool from a
// Workflow. NexusMCPClient cannot answer, so the call returns a tool error.
func TestOutboundElicitationFromWorkflow(t *testing.T) {
	t.Parallel()

	for _, caller := range []string{"python", "typescript"} {
		for _, proxy := range harness.ProxyLangs {
			t.Run(caller+"/"+proxy, func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Proxy(proxy)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()

				result, err := env.CallTool(ctx, caller, endpoint, harness.UpstreamService, gofixtures.UpstreamAsk, contract.Input{Message: "trip"})
				require.NoError(t, err)
				require.True(t, result.IsError)
				require.Contains(t, result.Text, "asked for input")
			})
		}
	}
}

// TestOutboundUnknownTool calls a tool that the upstream does not list.
func TestOutboundUnknownTool(t *testing.T) {
	t.Parallel()

	for _, proxy := range harness.ProxyLangs {
		t.Run(proxy, func(t *testing.T) {
			t.Parallel()
			endpoint, err := env.Proxy(proxy)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()

			result, err := env.CallTool(ctx, "go-mcp", endpoint, harness.UpstreamService, "missing", contract.Input{Message: "x"})
			require.NoError(t, err)
			require.True(t, result.IsError)
		})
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
