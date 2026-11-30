package nexusmcp

import (
	"errors"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/temporalio/nexus-connector-mcp/go/internal/wire"
)

// askName is a tool Workflow that asks the client for a name.
func askName(ctx workflow.Context) (string, error) {
	e, err := NewElicitor(ctx)
	if err != nil {
		return "", err
	}
	result, err := e.Elicit(ctx, &mcp.ElicitParams{
		Message:         "What is your name?",
		RequestedSchema: map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}}},
	})
	if err != nil {
		return "", err
	}
	if result.Action != "accept" {
		return result.Action, nil
	}
	return result.Content["name"].(string), nil
}

// updateCallback records the outcome of one Update.
type updateCallback struct {
	rejected error
	done     error
}

func (u *updateCallback) Accept()                   {}
func (u *updateCallback) Reject(err error)          { u.rejected = err }
func (u *updateCallback) Complete(_ any, err error) { u.done = err }

// rejectedType returns the failure type of the rejection, or "".
func (u *updateCallback) rejectedType() string {
	if appErr, ok := errors.AsType[*temporal.ApplicationError](u.rejected); ok {
		return appErr.Type()
	}
	return ""
}

func TestElicitorAsksAndReceivesInput(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(askName)

	var pending map[string]inputRequest
	unknown, answer := &updateCallback{}, &updateCallback{}
	env.RegisterDelayedCallback(func() {
		value, err := env.QueryWorkflow(inputRequestsQuery)
		require.NoError(t, err)
		require.NoError(t, value.Get(&pending))

		// An answer to a key that is not pending is rejected, so it leaves no
		// event in the history.
		env.UpdateWorkflow(provideInputUpdate, "unknown", unknown, map[string]*mcp.ElicitResult{
			"elicitation-9": {Action: "accept"},
		})
		env.UpdateWorkflow(provideInputUpdate, "answer", answer, map[string]*mcp.ElicitResult{
			"elicitation-1": {Action: "accept", Content: map[string]any{"name": "Ada"}},
		})
	}, time.Second)
	env.ExecuteWorkflow(askName)

	require.NoError(t, env.GetWorkflowError())
	var name string
	require.NoError(t, env.GetWorkflowResult(&name))
	require.Equal(t, "Ada", name)

	require.Len(t, pending, 1)
	require.Equal(t, elicitationMethod, pending["elicitation-1"].Method)
	require.Equal(t, "What is your name?", pending["elicitation-1"].Params.Message)
	require.Equal(t, noPendingRequestsType, unknown.rejectedType())
	require.NoError(t, answer.rejected)
	require.NoError(t, answer.done)

	// The answered request is no longer pending.
	value, err := env.QueryWorkflow(inputRequestsQuery)
	require.NoError(t, err)
	var after map[string]inputRequest
	require.NoError(t, value.Get(&after))
	require.Empty(t, after)
}

func TestElicitorRejectsNullResponse(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(askName)

	// A null response is rejected, so the request stays pending for a later
	// answer.
	null, answer := &updateCallback{}, &updateCallback{}
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(provideInputUpdate, "null", null, map[string]*mcp.ElicitResult{"elicitation-1": nil})
		env.UpdateWorkflow(provideInputUpdate, "answer", answer, map[string]*mcp.ElicitResult{
			"elicitation-1": {Action: "accept", Content: map[string]any{"name": "Ada"}},
		})
	}, time.Second)
	env.ExecuteWorkflow(askName)

	require.NoError(t, env.GetWorkflowError())
	var name string
	require.NoError(t, env.GetWorkflowResult(&name))
	require.Equal(t, "Ada", name)
	require.Equal(t, wire.InputRejectedType, null.rejectedType())
	require.NoError(t, answer.rejected)
}

func TestProvideInputError(t *testing.T) {
	t.Parallel()

	require.NoError(t, provideInputError(nil))
	// Responses to keys that are not pending are ignored.
	require.NoError(t, provideInputError(temporal.NewApplicationError("no pending input request", noPendingRequestsType)))
	// Other errors, such as RPC errors, stay as they are.
	rpcErr := errors.New("unavailable")
	require.Equal(t, rpcErr, provideInputError(rpcErr))
	// A rejection by the Workflow is non-retryable.
	appErr, ok := errors.AsType[*temporal.ApplicationError](provideInputError(temporal.NewApplicationError("unknown update", "")))
	require.True(t, ok)
	require.True(t, appErr.NonRetryable())
	require.Equal(t, wire.InputRejectedType, appErr.Type())
	// A non-retryable rejection of another type also gets the type
	// wire.InputRejectedType, so the connector can recognize it.
	appErr, ok = errors.AsType[*temporal.ApplicationError](provideInputError(temporal.NewNonRetryableApplicationError("rejected", "Other", nil)))
	require.True(t, ok)
	require.Equal(t, wire.InputRejectedType, appErr.Type())
	// A rejection that already has the type stays as it is.
	rejected := temporal.NewNonRetryableApplicationError("null", wire.InputRejectedType, nil)
	require.Equal(t, rejected, provideInputError(rejected))
}

func TestElicitorReturnsDecline(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(askName)
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(provideInputUpdate, "decline", &updateCallback{}, map[string]*mcp.ElicitResult{
			"elicitation-1": {Action: "decline"},
		})
	}, time.Second)
	env.ExecuteWorkflow(askName)

	require.NoError(t, env.GetWorkflowError())
	var action string
	require.NoError(t, env.GetWorkflowResult(&action))
	require.Equal(t, "decline", action)
}
