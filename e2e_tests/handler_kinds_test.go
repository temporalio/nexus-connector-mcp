//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-mcp/go/inbound"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// TestHandlerKinds calls each echo operation of each handler language through
// the inbound connector.
func TestHandlerKinds(t *testing.T) {
	t.Parallel()

	for _, lang := range harness.Langs {
		for _, operation := range contract.EchoOperations {
			t.Run(lang+"/"+operation, func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Handler(lang)
				require.NoError(t, err)
				url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{{Name: contract.Service, Endpoint: endpoint}}, ReturnTaskAfter: inbound.NeverReturnTask})
				require.NoError(t, err)
				session, err := harness.ConnectMCP(t.Context(), url)
				require.NoError(t, err)
				defer func() { _ = session.Close() }()

				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()
				result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: operation, Arguments: contract.Input{Message: "hi " + lang}})
				require.NoError(t, err)
				require.False(t, result.IsError, "tool error: %s", contentText(result))
				require.Equal(t, contract.Expected(operation, "hi "+lang), structured(t, result))
			})
		}
	}
}

// TestCustomAsyncHandler calls the custom async operation of each handler
// language. The operation does not complete, so the call returns a task that
// stays in the working status.
func TestCustomAsyncHandler(t *testing.T) {
	t.Parallel()

	for _, lang := range harness.Langs {
		t.Run(lang, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()

			client := langTaskClient(t, lang, 0)
			created, _, err := client.CallTool(ctx, contract.CustomAsync, contract.Input{Message: "custom-" + lang})
			require.NoError(t, err)
			require.Equal(t, "task", created.ResultType)
			task, err := client.GetTask(ctx, created.TaskID)
			require.NoError(t, err)
			require.Equal(t, "working", task.Status)
			require.NoError(t, client.CancelTask(ctx, created.TaskID))
		})
	}
}

// contentText returns the text blocks of result, one per line.
func contentText(result *mcp.CallToolResult) string {
	var lines []string
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			lines = append(lines, text.Text)
		}
	}
	return strings.Join(lines, "\n")
}

// structured decodes the structured content of result.
func structured(t *testing.T, result *mcp.CallToolResult) contract.Output {
	t.Helper()
	raw, err := json.Marshal(result.StructuredContent)
	require.NoError(t, err)
	var out contract.Output
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}
