//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/nexus-mcp/inbound"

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
	url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{{Name: gofixtures.ElicitService, Endpoint: endpoint}}})
	require.NoError(t, err)
	client := harness.TaskClient{URL: url}

	question := "question " + uuid.NewString()
	created, _, err := client.CallTool(ctx, gofixtures.ElicitTool, contract.Input{Message: question})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)

	task := waitForTask(ctx, t, client, created.TaskID, "input_required")
	key := requestKey(t, task)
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

// TestElicitationAfterContinueAsNew answers two requests of one task. The
// Workflow continues as new between them. The keys of the requests differ,
// because a client ignores a key that it has answered.
func TestElicitationAfterContinueAsNew(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	endpoint, err := env.Handler("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{{Name: gofixtures.ElicitService, Endpoint: endpoint}}})
	require.NoError(t, err)
	client := harness.TaskClient{URL: url}

	created, _, err := client.CallTool(ctx, gofixtures.ElicitTwiceTool, contract.Input{Message: "question"})
	require.NoError(t, err)
	first := requestKey(t, waitForTask(ctx, t, client, created.TaskID, "input_required"))
	// The connector ignores the key that no request has, whatever its length.
	_, err = client.UpdateTask(ctx, created.TaskID, map[string]*mcp.ElicitResult{
		first:                     {Action: "accept"},
		strings.Repeat("x", 5000): {Action: "accept"},
	})
	require.NoError(t, err)

	second := first
	require.Eventually(t, func() bool {
		task, err := client.GetTask(ctx, created.TaskID)
		if err == nil && task.Status == "input_required" {
			second = requestKey(t, task)
		}
		return second != first
	}, callTimeout, pollInterval)
	_, err = client.UpdateTask(ctx, created.TaskID, map[string]*mcp.ElicitResult{second: {Action: "decline"}})
	require.NoError(t, err)
	task := waitForTask(ctx, t, client, created.TaskID, "completed")
	require.Equal(t, map[string]any{"action": "decline"}, task.Result.StructuredContent)
}

// requestKey returns the key of the only input request of task.
func requestKey(t *testing.T, task harness.Task) string {
	t.Helper()
	keys := slices.Collect(maps.Keys(task.InputRequests))
	require.Len(t, keys, 1)
	return keys[0]
}

// TestTaskUpdateWithInvalidResponse sends an input response that is not valid
// for MCP. tasks/update fails with the reason, and the task still asks
// for input.
func TestTaskUpdateWithInvalidResponse(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	endpoint, err := env.Handler("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{{Name: gofixtures.ElicitService, Endpoint: endpoint}}})
	require.NoError(t, err)
	client := harness.TaskClient{URL: url}

	created, _, err := client.CallTool(ctx, gofixtures.ElicitTool, contract.Input{Message: "question " + uuid.NewString()})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)
	defer func() { require.NoError(t, client.CancelTask(ctx, created.TaskID)) }()
	key := requestKey(t, waitForTask(ctx, t, client, created.TaskID, "input_required"))

	_, err = client.UpdateTask(ctx, created.TaskID, map[string]any{key: map[string]any{"action": 5}})
	require.ErrorContains(t, err, "-32602")

	task, err := client.GetTask(ctx, created.TaskID)
	require.NoError(t, err)
	require.Equal(t, "input_required", task.Status)
}

// TestTaskUpdateWithoutElicitor sends tasks/update for a running Workflow
// that has no Elicitor. No request waits for the response, so the connector
// acknowledges it and the task keeps working.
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

	resultType, err := client.UpdateTask(ctx, created.TaskID, map[string]*mcp.ElicitResult{"elicitation-1": {Action: "accept"}})
	require.NoError(t, err)
	require.Equal(t, "complete", resultType)
	task, err := client.GetTask(ctx, created.TaskID)
	require.NoError(t, err)
	require.Equal(t, "working", task.Status)
}

// TestElicitationWithMultipleServices calls the elicitation tool through a
// connector that also serves the contract service. tasks/get reads the input
// requests and tasks/update sends the answer on the service of the task.
func TestElicitationWithMultipleServices(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	endpoint, err := env.Handler("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{
		{Name: contract.Service, Endpoint: endpoint},
		{Name: gofixtures.ElicitService, Endpoint: endpoint},
	}})
	require.NoError(t, err)
	client := harness.TaskClient{URL: url}

	created, _, err := client.CallTool(ctx, gofixtures.ElicitTool, contract.Input{Message: "question " + uuid.NewString()})
	require.NoError(t, err)
	require.Equal(t, "task", created.ResultType)
	key := requestKey(t, waitForTask(ctx, t, client, created.TaskID, "input_required"))

	resultType, err := client.UpdateTask(ctx, created.TaskID, map[string]*mcp.ElicitResult{key: {Action: "decline"}})
	require.NoError(t, err)
	require.Equal(t, "complete", resultType)
	task := waitForTask(ctx, t, client, created.TaskID, "completed")
	require.NotNil(t, task.Result)
	require.False(t, task.Result.IsError, "tool error: %v", task.Result.Content)
}

// TestElicitationWithoutTasks calls the elicitation tool with the Go MCP
// client, which has no tasks extension.
func TestElicitationWithoutTasks(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name            string
		stateful        bool
		protocolVersion string
	}{
		// tools/call returns input_required, and the client calls again.
		{"input_required", false, ""},
		// The connector sends elicitation/create during tools/call.
		{"earlier protocol version", true, "2025-11-25"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()

			question := "question " + uuid.NewString()
			answer := map[string]any{"answer": "42"}
			session := connectElicitClient(ctx, t, test.stateful, test.protocolVersion, &mcp.ClientOptions{
				ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
					if req.Params.Message != question {
						return nil, fmt.Errorf("unexpected message %q", req.Params.Message)
					}
					return &mcp.ElicitResult{Action: "accept", Content: answer}, nil
				},
			})
			result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: gofixtures.ElicitTool, Arguments: contract.Input{Message: question}})
			require.NoError(t, err)
			require.False(t, result.IsError, "tool error: %v", result.Content)
			require.Equal(t, map[string]any{"action": "accept", "content": answer}, result.StructuredContent)
		})
	}
}

// TestElicitationWithoutCapability calls the elicitation tool with a client
// that cannot answer. The call fails, and the connector cancels the
// operation, so the Workflow does not wait forever.
func TestElicitationWithoutCapability(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	message := "no-capability-" + uuid.NewString()
	session := connectElicitClient(ctx, t, false, "", nil)
	_, err := session.CallTool(ctx, &mcp.CallToolParams{Name: gofixtures.ElicitTool, Arguments: contract.Input{Message: message}})
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.EqualValues(t, mcp.CodeMissingRequiredClientCapabilities, rpcErr.Code)
	requireWorkflowStatus(ctx, t, gofixtures.ElicitWorkflowID(message), enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED)
}

// connectElicitClient connects a Go MCP client to a connector for the
// elicitation service. An empty protocolVersion means the latest version.
func connectElicitClient(ctx context.Context, t *testing.T, stateful bool, protocolVersion string, options *mcp.ClientOptions) *mcp.ClientSession {
	t.Helper()
	endpoint, err := env.Handler("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{
		Services: []inbound.Service{{Name: gofixtures.ElicitService, Endpoint: endpoint}},
		Stateful: stateful,
	})
	require.NoError(t, err)
	session, err := harness.ConnectMCPWithOptions(ctx, url, options, &mcp.ClientSessionOptions{ProtocolVersion: protocolVersion})
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}
