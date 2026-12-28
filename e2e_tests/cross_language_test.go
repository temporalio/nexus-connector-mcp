//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// TestCrossLanguage calls a sync and an async operation of each handler
// language from each caller, and an operation that fails. Each caller lists
// the tools first.
func TestCrossLanguage(t *testing.T) {
	t.Parallel()

	for _, caller := range harness.Callers {
		for _, lang := range harness.Langs {
			for _, operation := range []string{contract.SyncEcho, contract.WorkflowRun, contract.Fail} {
				t.Run(caller+"/"+lang+"/"+operation, func(t *testing.T) {
					t.Parallel()
					endpoint, err := env.Handler(lang)
					require.NoError(t, err)
					ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
					defer cancel()

					message := "from " + caller + " to " + lang
					result, err := env.CallTool(ctx, caller, endpoint, contract.Service, operation, contract.Input{Message: message})
					require.NoError(t, err)
					require.Equal(t, contract.Tools, result.Tools)
					if operation == contract.Fail {
						require.True(t, result.IsError)
						require.Contains(t, result.Text, "failed: "+message)
						return
					}
					require.False(t, result.IsError, "tool error: %s", result.Text)
					var got contract.Output
					require.NoError(t, json.Unmarshal(result.StructuredContent, &got))
					require.Equal(t, contract.Expected(operation, message), got)
				})
			}
		}
	}
}

// TestToolResult calls a tool of each handler language that returns an MCP tool
// result, from each caller. The caller gets the content of the handler.
func TestToolResult(t *testing.T) {
	t.Parallel()

	for _, caller := range harness.Callers {
		for _, lang := range harness.Langs {
			t.Run(caller+"/"+lang, func(t *testing.T) {
				t.Parallel()
				endpoint, err := env.Handler(lang)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
				defer cancel()

				message := "from " + caller + " to " + lang
				result, err := env.CallTool(ctx, caller, endpoint, contract.Service, contract.Image, contract.Input{Message: message})
				require.NoError(t, err)
				require.False(t, result.IsError, "tool error: %s", result.Text)
				require.Empty(t, result.StructuredContent)
				want, err := json.Marshal([]mcp.Content{
					&mcp.ImageContent{MIMEType: contract.ImageType, Data: []byte(contract.ImageData)},
					&mcp.TextContent{Text: message},
				})
				require.NoError(t, err)
				require.JSONEq(t, string(want), string(result.Content))
			})
		}
	}
}

// TestDuplicateToolNames lists the tools of a service whose list_tools returns
// the same name twice. NexusMCPClient fails the caller Workflow with a
// non-retryable application error.
func TestDuplicateToolNames(t *testing.T) {
	t.Parallel()

	for _, caller := range []string{"python", "typescript"} {
		t.Run(caller, func(t *testing.T) {
			t.Parallel()
			endpoint, _, err := env.ToolListsHandlers()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), failFastTimeout)
			defer cancel()

			result, err := env.CallTool(ctx, caller, endpoint, gofixtures.DuplicateToolsService, gofixtures.DuplicateTool, contract.Input{Message: "x"})
			require.ErrorContains(t, err, "more than once")
			failure := workflowFailure(ctx, t, result.WorkflowID)
			for ; failure != nil; failure = failure.GetCause() {
				if strings.Contains(failure.GetMessage(), "more than once") {
					break
				}
			}
			require.NotNil(t, failure, "no failure with the duplicate name in the cause chain")
			require.NotNil(t, failure.GetApplicationFailureInfo(), "failure: %v", failure)
			require.True(t, failure.GetApplicationFailureInfo().GetNonRetryable(), "failure: %v", failure)
		})
	}
}

// workflowFailure returns the failure of the Workflow, from its close event.
func workflowFailure(ctx context.Context, t *testing.T, workflowID string) *failurepb.Failure {
	t.Helper()
	iter := env.Client.GetWorkflowHistory(ctx, workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	require.True(t, iter.HasNext(), "no close event")
	event, err := iter.Next()
	require.NoError(t, err)
	attrs := event.GetWorkflowExecutionFailedEventAttributes()
	require.NotNil(t, attrs, "close event: %v", event.GetEventType())
	return attrs.GetFailure()
}
