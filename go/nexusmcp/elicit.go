package nexusmcp

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/workflow"
)

const (
	// getInputRequestsOperation returns the pending input requests of the
	// Workflow run that backs an operation. The connector calls it for
	// tasks/get.
	getInputRequestsOperation = "get_input_requests"
	// provideInputOperation delivers input responses to the Workflow run
	// that backs an operation. The connector calls it for tasks/update.
	provideInputOperation = "provide_input"

	// inputRequestsQuery and provideInputUpdate are the Workflow handlers
	// that NewElicitor registers.
	inputRequestsQuery = "nexusmcp_input_requests"
	provideInputUpdate = "nexusmcp_provide_input"
	// noPendingRequestsType is the failure type of a provideInputUpdate that
	// answers no pending request.
	noPendingRequestsType = "NoPendingInputRequests"
	// inputRejectedType is the failure type of an input that the Workflow
	// rejects.
	inputRejectedType = "InputRejected"
	// invalidInputRequestsType is the failure type of input requests that
	// cannot be decoded.
	invalidInputRequestsType = "InvalidInputRequests"

	// elicitationMethod is the MCP method of an elicitation input request.
	elicitationMethod = "elicitation/create"
)

// workflowRun names the Workflow run that backs an operation. The connector
// reads it from the operation links.
type workflowRun struct {
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId"`
}

// inputRequest is one entry of the inputRequests map of the MCP tasks
// extension.
type inputRequest struct {
	Method string            `json:"method"`
	Params *mcp.ElicitParams `json:"params"`
}

// inputRequests is the output of getInputRequestsOperation.
type inputRequests struct {
	InputRequests map[string]inputRequest `json:"inputRequests"`
}

// provideInput is the input of provideInputOperation. The keys of
// InputResponses are the keys of inputRequests.
type provideInput struct {
	workflowRun

	InputResponses map[string]*mcp.ElicitResult `json:"inputResponses"`
}

// Elicitor asks the MCP client for input from Workflow code. A tool backed by
// a Workflow run creates one Elicitor with NewElicitor, then calls Elicit.
//
// While a request is pending, the connector reports the task as
// input_required. The client answers with tasks/update, and Elicit returns
// the answer. Only clients that declare the MCP tasks extension can answer.
type Elicitor struct {
	// next numbers the requests. Request keys must be unique for the life of
	// a task.
	next      int
	pending   map[string]inputRequest
	responses map[string]*mcp.ElicitResult
}

// NewElicitor registers the Query and Update handlers that elicitation needs
// on the current Workflow. Call it once per Workflow run, before Elicit.
func NewElicitor(ctx workflow.Context) (*Elicitor, error) {
	e := &Elicitor{pending: map[string]inputRequest{}, responses: map[string]*mcp.ElicitResult{}}
	err := workflow.SetQueryHandler(ctx, inputRequestsQuery, func() (map[string]inputRequest, error) {
		return e.pending, nil
	})
	if err != nil {
		return nil, err
	}
	err = workflow.SetUpdateHandlerWithOptions(ctx, provideInputUpdate,
		func(_ workflow.Context, responses map[string]*mcp.ElicitResult) error {
			for key, response := range responses {
				if _, ok := e.pending[key]; ok && response != nil {
					delete(e.pending, key)
					e.responses[key] = response
				}
			}
			return nil
		},
		workflow.UpdateHandlerOptions{
			// The validator rejects an Update that answers no pending
			// request, so it leaves no event in the history. It also rejects
			// a null response. The handler would ignore it, but the Update ID
			// would stay used, and a later answer with that ID would not run.
			Validator: func(_ workflow.Context, responses map[string]*mcp.ElicitResult) error {
				for key, response := range responses {
					if response == nil {
						return temporal.NewNonRetryableApplicationError(fmt.Sprintf("input response %q is null", key), inputRejectedType, nil)
					}
				}
				for key := range responses {
					if _, ok := e.pending[key]; ok {
						return nil
					}
				}
				return temporal.NewApplicationError("no pending input request", noPendingRequestsType)
			},
		})
	if err != nil {
		return nil, err
	}
	return e, nil
}

// Elicit asks the MCP client for input and waits for the answer. The result
// action is "accept", "decline", or "cancel". Content holds the input when
// the action is "accept".
func (e *Elicitor) Elicit(ctx workflow.Context, params *mcp.ElicitParams) (*mcp.ElicitResult, error) {
	e.next++
	key := fmt.Sprintf("elicitation-%d", e.next)
	e.pending[key] = inputRequest{Method: elicitationMethod, Params: params}
	err := workflow.Await(ctx, func() bool { return e.responses[key] != nil })
	result := e.responses[key]
	delete(e.pending, key)
	delete(e.responses, key)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// inputOperations returns getInputRequestsOperation and provideInputOperation.
// Each one reaches the Workflow run that the connector names, in the
// namespace of the handler Worker.
func inputOperations() []nexus.RegisterableOperation {
	getInputRequests := nexus.NewSyncOperation(getInputRequestsOperation,
		func(ctx context.Context, run workflowRun, _ nexus.StartOperationOptions) (*inputRequests, error) {
			value, err := temporalnexus.GetClient(ctx).QueryWorkflow(ctx, run.WorkflowID, run.RunID, inputRequestsQuery)
			if _, ok := errors.AsType[*serviceerror.QueryFailed](err); ok {
				// The Workflow has no Elicitor, so it has no requests. A failed
				// Query handler also gives QueryFailed, so the log keeps the
				// error. It is at debug level, because each tasks/get of a
				// Workflow without an Elicitor gets here.
				temporalnexus.GetLogger(ctx).Debug("no input requests", "workflowID", run.WorkflowID, "error", err)
				return &inputRequests{InputRequests: map[string]inputRequest{}}, nil
			}
			if err != nil {
				return nil, err
			}
			out := &inputRequests{}
			if err := value.Get(&out.InputRequests); err != nil {
				// The Query result has another shape, for example from another
				// version of this package. A retry reads the same result.
				return nil, temporal.NewNonRetryableApplicationError("cannot decode input requests", invalidInputRequestsType, err)
			}
			return out, nil
		})
	provide := nexus.NewSyncOperation(provideInputOperation,
		func(ctx context.Context, in provideInput, _ nexus.StartOperationOptions) (nexus.NoValue, error) {
			c := temporalnexus.GetClient(ctx)
			handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				// Each key is answered once, so the keys identify the Update.
				// A retried call reuses the ID, and Temporal runs it once.
				UpdateID:     "provide-input-" + strings.Join(slices.Sorted(maps.Keys(in.InputResponses)), ","),
				WorkflowID:   in.WorkflowID,
				RunID:        in.RunID,
				UpdateName:   provideInputUpdate,
				Args:         []any{in.InputResponses},
				WaitForStage: client.WorkflowUpdateStageCompleted,
			})
			if err == nil {
				err = handle.Get(ctx, nil)
			}
			return nil, provideInputError(err)
		})
	return []nexus.RegisterableOperation{getInputRequests, provide}
}

// provideInputError maps the error of the provide_input Update.
//   - The MCP tasks extension says a server should ignore responses to keys
//     that are not pending, so that rejection is not an error.
//   - Another application error is a rejection by the Workflow, for example
//     because it has no Elicitor. A retry gets the same rejection, so it is
//     non-retryable.
//   - Other errors, such as RPC errors, stay as they are.
func provideInputError(err error) error {
	appErr, ok := errors.AsType[*temporal.ApplicationError](err)
	switch {
	case !ok:
		return err
	case appErr.Type() == noPendingRequestsType:
		return nil
	case appErr.NonRetryable():
		return err
	}
	return temporal.NewNonRetryableApplicationError("the Workflow rejected the input", inputRejectedType, err)
}
