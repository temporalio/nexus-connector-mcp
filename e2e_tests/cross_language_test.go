//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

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

// TestDuplicateToolNames lists the tools of a service whose list_tools returns
// the same name twice. NexusMCPClient fails the Workflow with a non-retryable
// error, so the caller fails without retries.
func TestDuplicateToolNames(t *testing.T) {
	t.Parallel()

	for _, caller := range []string{"python", "typescript"} {
		t.Run(caller, func(t *testing.T) {
			t.Parallel()
			endpoint, err := env.DuplicateToolsHandler()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), failFastTimeout)
			defer cancel()

			_, err = env.CallTool(ctx, caller, endpoint, gofixtures.DuplicateToolsService, gofixtures.DuplicateTool, contract.Input{Message: "x"})
			require.ErrorContains(t, err, "more than once")
		})
	}
}
