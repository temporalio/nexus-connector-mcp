//go:build e2e

package e2e

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/nexus-mcp/inbound"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

const (
	// pollInterval is how often the tests poll tasks/get and Workflow status.
	pollInterval = 200 * time.Millisecond
	// returnTaskBudget is the ReturnTaskAfter of the connector that waits
	// before it returns a task.
	returnTaskBudget = 2 * time.Second
)

// taskClient returns a tasks client for the Go handler behind a connector with
// returnTaskAfter.
func taskClient(t *testing.T, returnTaskAfter time.Duration) harness.TaskClient {
	t.Helper()
	return langTaskClient(t, "go", returnTaskAfter)
}

// langTaskClient returns a tasks client for the handler of lang behind a
// connector with returnTaskAfter.
func langTaskClient(t *testing.T, lang string, returnTaskAfter time.Duration) harness.TaskClient {
	t.Helper()
	endpoint, err := env.Handler(lang)
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{{Name: contract.Service, Endpoint: endpoint}}, ReturnTaskAfter: returnTaskAfter})
	require.NoError(t, err)
	return harness.TaskClient{URL: url}
}

// terminalTaskStatuses are the task statuses that do not change.
var terminalTaskStatuses = []string{"completed", "failed", "cancelled"}

// waitForTask polls tasks/get until the task has status want. It fails at
// once if the task reaches another terminal status.
func waitForTask(ctx context.Context, t *testing.T, client harness.TaskClient, taskID, want string) harness.Task {
	t.Helper()
	var task harness.Task
	waitForStatus(ctx, t, "task "+taskID, want, func(ctx context.Context) (string, bool, error) {
		var err error
		task, err = client.GetTask(ctx, taskID)
		return task.Status, slices.Contains(terminalTaskStatuses, task.Status), err
	})
	return task
}

// requireWorkflowStatus waits until the Workflow id has status want. It fails
// at once if the Workflow closes with another status.
func requireWorkflowStatus(ctx context.Context, t *testing.T, id string, want enumspb.WorkflowExecutionStatus) {
	t.Helper()
	waitForStatus(ctx, t, "Workflow "+id, want.String(), workflowStatus(id))
}

// workflowStatus returns a status function for waitForStatus that describes
// the Workflow id.
func workflowStatus(id string) func(context.Context) (string, bool, error) {
	return func(ctx context.Context) (string, bool, error) {
		described, err := env.Client.DescribeWorkflow(ctx, id, "")
		if err != nil {
			return "", false, err
		}
		return described.Status.String(), described.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil
	}
}

// waitForStatus polls status until it returns want, until ctx ends. status
// returns the current status, and whether that status is terminal. A terminal
// status other than want fails the test at once. On a timeout, the failure has
// the last status and the last error that status returned before ctx ended.
func waitForStatus(ctx context.Context, t *testing.T, name, want string, status func(context.Context) (string, bool, error)) {
	t.Helper()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	var last string
	var lastErr error
	for {
		got, terminal, err := status(ctx)
		switch {
		case err != nil:
			// An error from the end of ctx would hide the last real error.
			if ctx.Err() == nil {
				lastErr = err
			}
		case got == want:
			return
		case terminal:
			require.FailNowf(t, "unexpected terminal status", "%s has status %s, want %s", name, got, want)
		default:
			last = got
		}
		select {
		case <-ctx.Done():
			require.FailNowf(t, "timed out", "%s did not reach status %s; last status %q, last error: %v", name, want, last, lastErr)
		case <-ticker.C:
		}
	}
}

func TestToolCallReturnsTaskThenResult(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	client := taskClient(t, 0)
	created, _, err := client.CallTool(ctx, contract.WorkflowRun, contract.Input{Message: "task"})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)
	require.NotEmpty(t, created.TaskID)

	task := waitForTask(ctx, t, client, created.TaskID, "completed")
	require.NotNil(t, task.Result)
	require.Equal(t, contract.Expected(contract.WorkflowRun, "task"), structured(t, task.Result))
}

func TestReturnTaskAfterWaitsForTheResult(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	// A result within the budget comes back as a tool result.
	client := taskClient(t, returnTaskBudget)
	_, tool, err := client.CallTool(ctx, contract.SyncEcho, contract.Input{Message: "fast"})
	require.NoError(t, err)
	require.NotNil(t, tool)
	require.Equal(t, contract.Expected(contract.SyncEcho, "fast"), structured(t, tool))

	// An operation that runs past the budget comes back as a task.
	message := "budget-" + uuid.NewString()
	started := time.Now()
	created, tool, err := client.CallTool(ctx, contract.Slow, contract.Input{Message: message})
	require.NoError(t, err)
	require.Nil(t, tool)
	require.Equal(t, "task", created.ResultType)
	require.GreaterOrEqual(t, time.Since(started), returnTaskBudget)
	require.NoError(t, client.CancelTask(ctx, created.TaskID))
}

func TestTaskCancelCancelsTheOperation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	client := taskClient(t, 0)
	message := "task-cancel-" + uuid.NewString()
	created, _, err := client.CallTool(ctx, contract.Slow, contract.Input{Message: message})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)

	require.NoError(t, client.CancelTask(ctx, created.TaskID))
	waitForTask(ctx, t, client, created.TaskID, "cancelled")
	requireWorkflowStatus(ctx, t, contract.SlowWorkflowID(message), enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED)
}

// TestClientCancelCancelsTheOperation closes a stateless call. The disconnect
// cancels the call, so the connector cancels the operation.
func TestClientCancelCancelsTheOperation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	endpoint, err := env.Handler("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{
		Services:        []inbound.Service{{Name: contract.Service, Endpoint: endpoint}},
		ReturnTaskAfter: inbound.NeverReturnTask,
	})
	require.NoError(t, err)
	session, err := harness.ConnectMCP(ctx, url)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	message := "client-cancel-" + uuid.NewString()
	callCtx, cancelCall := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := session.CallTool(callCtx, &mcp.CallToolParams{Name: contract.Slow, Arguments: contract.Input{Message: message}})
		done <- err
	}()
	// The call runs until the test cancels it. A call that returns before
	// that fails the test with its error.
	running := workflowStatus(contract.SlowWorkflowID(message))
	waitForStatus(ctx, t, "Workflow "+contract.SlowWorkflowID(message), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING.String(),
		func(ctx context.Context) (string, bool, error) {
			select {
			case err := <-done:
				require.FailNowf(t, "call returned", "the call returned before it was cancelled: %v", err)
			default:
			}
			return running(ctx)
		})
	cancelCall()
	require.Error(t, <-done)
	requireWorkflowStatus(ctx, t, contract.SlowWorkflowID(message), enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED)
}

func TestUnknownToolIsInvalidParams(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	client := taskClient(t, inbound.NeverReturnTask)
	_, _, err := client.CallTool(ctx, "missing", contract.Input{Message: "x"})
	require.ErrorContains(t, err, `unknown tool \"missing\"`)
	require.ErrorContains(t, err, "-32602")
}

// TestUnlistedOperation calls an operation that the service has but list_tools
// does not return. No caller can start it.
func TestUnlistedOperation(t *testing.T) {
	t.Parallel()

	endpoint, _, err := env.ToolListsHandlers()
	require.NoError(t, err)
	for _, caller := range harness.Callers {
		t.Run(caller, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()

			result, err := env.CallTool(ctx, caller, endpoint, gofixtures.ListService, gofixtures.UnlistedOperation, contract.Input{Message: "x"})
			requireUnknownTool(t, caller, result, err)
			if caller == "go-mcp" {
				return
			}
			require.Equal(t, []string{gofixtures.ListTool}, result.Tools)
			for _, operation := range scheduledOperations(ctx, t, result.WorkflowID) {
				require.Equal(t, "list_tools", operation.Operation)
			}
		})
	}
}

// requireUnknownTool requires that a call failed because the tool is not in
// the tool list. The connector returns a JSON-RPC error. NexusMCPClient
// returns a tool error.
func requireUnknownTool(t *testing.T, caller string, result harness.CallResult, err error) {
	t.Helper()
	if caller == "go-mcp" {
		require.ErrorContains(t, err, "unknown tool")
		return
	}
	require.NoError(t, err)
	require.True(t, result.IsError)
	require.Contains(t, result.Text, "Unknown tool")
}
