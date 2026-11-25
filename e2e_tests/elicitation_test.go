//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// TestElicitation calls the Go elicitation tool as a task. The task asks for
// input, the client answers with tasks/update, and the tool returns the
// answer.
func TestElicitation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	endpoint, err := env.Handler("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{Endpoint: endpoint, Service: gofixtures.ElicitService})
	require.NoError(t, err)
	client := harness.TaskClient{URL: url}

	question := "question " + uuid.NewString()
	created, _, err := client.CallTool(ctx, gofixtures.ElicitTool, contract.Input{Message: question})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)

	task := waitForTask(ctx, t, client, created.TaskID, "input_required")
	key := "elicitation-1"
	require.Equal(t, []string{key}, slices.Collect(maps.Keys(task.InputRequests)))
	request := task.InputRequests[key]
	require.Equal(t, "elicitation/create", request.Method)
	var params mcp.ElicitParams
	require.NoError(t, json.Unmarshal(request.Params, &params))
	require.Equal(t, question, params.Message)

	answer := map[string]any{"answer": "42"}
	resultType, err := client.UpdateTask(ctx, created.TaskID, map[string]*mcp.ElicitResult{key: {Action: "accept", Content: answer}})
	require.NoError(t, err)
	require.Equal(t, "complete", resultType)

	task = waitForTask(ctx, t, client, created.TaskID, "completed")
	require.NotNil(t, task.Result)
	require.False(t, task.Result.IsError, "tool error: %v", task.Result.Content)
	raw, err := json.Marshal(task.Result.StructuredContent)
	require.NoError(t, err)
	var got gofixtures.ElicitOutput
	require.NoError(t, json.Unmarshal(raw, &got))
	require.Equal(t, gofixtures.ElicitOutput{Action: "accept", Content: answer}, got)
}

// TestTaskUpdateWithoutElicitor sends tasks/update for a running Workflow
// that has no Elicitor. The Workflow rejects the input with a non-retryable
// error, so tasks/update fails before the input operation times out.
func TestTaskUpdateWithoutElicitor(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	client := taskClient(t, 0)
	message := "update-no-elicitor-" + uuid.NewString()
	created, _, err := client.CallTool(ctx, contract.Slow, contract.Input{Message: message})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)
	defer func() { require.NoError(t, client.CancelTask(ctx, created.TaskID)) }()
	requireWorkflowStatus(ctx, t, contract.SlowWorkflowID(message), enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)

	// The operation names its Workflow run shortly after the Workflow
	// starts. Until then, tasks/update answers "task does not accept input".
	// The connector limits one input operation to 10 seconds, so a retried
	// rejection would run past the 5 second limit of each attempt.
	require.Eventually(t, func() bool {
		updateCtx, cancelUpdate := context.WithTimeout(ctx, 5*time.Second)
		defer cancelUpdate()
		_, err = client.UpdateTask(updateCtx, created.TaskID, map[string]*mcp.ElicitResult{"elicitation-1": {Action: "accept"}})
		return err == nil || !strings.Contains(err.Error(), "task does not accept input")
	}, callTimeout, pollInterval)
	require.ErrorContains(t, err, "non-retryable application error")
}
