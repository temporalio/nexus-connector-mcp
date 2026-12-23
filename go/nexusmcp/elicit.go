package nexusmcp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/workflow"

	"go.temporal.io/nexus-mcp/internal/wire"
)

const (
	// inputRequestsQuery and provideInputUpdate are the Workflow handlers
	// that NewElicitor registers.
	inputRequestsQuery = "nexusmcp_input_requests"
	provideInputUpdate = "nexusmcp_provide_input"
	// invalidInputRequestsType is the failure type of input requests that
	// cannot be decoded.
	invalidInputRequestsType = "InvalidInputRequests"
)

// Elicitor asks the MCP client for input from Workflow code. A tool backed by
// a Workflow run creates one Elicitor with NewElicitor, then calls Elicit.
//
// While a request is pending, the connector answers tools/call, or tasks/get
// for a task, with input_required. The client sends the answer with a new
// tools/call or with tasks/update, and Elicit returns it.
type Elicitor struct {
	pending   mcp.InputRequestMap
	responses map[string]*mcp.ElicitResult
}

// NewElicitor registers the Query and Update handlers that elicitation needs
// on the current Workflow. Call it once per Workflow run, before Elicit. The
// handlers have fixed names, so a second call replaces the handlers of the
// first Elicitor. The client then cannot see or answer the pending requests
// of the first Elicitor.
func NewElicitor(ctx workflow.Context) (*Elicitor, error) {
	info := workflow.GetInfo(ctx)
	e := &Elicitor{
		pending:   mcp.InputRequestMap{},
		responses: map[string]*mcp.ElicitResult{},
	}
	// The Query reaches the current run of the Workflow ID. That run belongs
	// to another operation if its chain has another first run.
	err := workflow.SetQueryHandler(ctx, inputRequestsQuery, func(firstRunID string) (mcp.InputRequestMap, error) {
		if firstRunID != info.FirstRunID {
			return mcp.InputRequestMap{}, nil
		}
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
			// request, so the Update leaves no event in the history.
			Validator: func(_ workflow.Context, responses map[string]*mcp.ElicitResult) error {
				for key, response := range responses {
					if _, ok := e.pending[key]; ok && response != nil {
						return nil
					}
				}
				return errors.New("no pending input request")
			},
		})
	if err != nil {
		return nil, err
	}
	return e, nil
}

// Elicit asks the MCP client for input and waits for the answer. The result
// action is "accept", "decline", or "cancel". Content holds the input when
// the action is "accept". A client can go away without an answer, so limit the
// wait: cancel ctx after a timer, or set a Workflow timeout.
//
// In form mode, MCP allows only a flat object schema. Each property is a
// string, a number, an integer, a boolean, or an array of enum values. Elicit
// returns an error for another property type, for an unknown string format, and
// for params that do not fit the mode. It does not check enum entries or
// default values.
func (e *Elicitor) Elicit(ctx workflow.Context, params *mcp.ElicitParams) (*mcp.ElicitResult, error) {
	if err := checkElicitParams(params); err != nil {
		return nil, fmt.Errorf("nexusmcp: invalid elicitation request: %w", err)
	}
	// A client ignores a key that it has answered. A random key stays unique
	// when the Workflow continues as new or is reset.
	var key string
	err := workflow.SideEffect(ctx, func(workflow.Context) any { return "elicitation-" + rand.Text() }).Get(&key)
	if err != nil {
		return nil, err
	}
	e.pending[key] = params
	err = workflow.Await(ctx, func() bool { return e.responses[key] != nil })
	result := e.responses[key]
	delete(e.pending, key)
	delete(e.responses, key)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// checkElicitParams returns an error if params do not fit the mode or the
// schema is not a flat object. A client can reject such a request without an
// answer, and the Workflow would then wait for one.
func checkElicitParams(params *mcp.ElicitParams) error {
	if params == nil {
		return errors.New("the params are nil")
	}
	mode := params.Mode
	if mode == "" {
		// The SDK sends this mode when Mode is empty.
		mode = "form"
		if params.URL != "" || params.ElicitationID != "" {
			mode = "url"
		}
	}
	switch {
	case mode != "form" && mode != "url":
		return fmt.Errorf("unknown mode %q", mode)
	case mode == "form" && params.RequestedSchema == nil:
		return errors.New("form mode needs RequestedSchema")
	case mode == "form" && params.URL != "":
		return errors.New("form mode does not allow URL")
	case mode == "url" && params.URL == "":
		return errors.New("url mode needs URL")
	case mode == "url" && params.RequestedSchema != nil:
		return errors.New("url mode does not allow RequestedSchema")
	}
	// The Query encodes the pending requests. If that fails, the client does
	// not see them.
	if _, err := json.Marshal(params); err != nil {
		return err
	}
	if mode == "form" {
		return checkRequestedSchema(params.RequestedSchema)
	}
	return nil
}

// checkRequestedSchema returns an error if the schema is not a flat object
// with the property types and formats that MCP allows in form mode.
func checkRequestedSchema(requested any) error {
	data, err := json.Marshal(requested)
	if err != nil {
		return err
	}
	var schema jsonschema.Schema
	if err := json.Unmarshal(data, &schema); err != nil {
		return fmt.Errorf("RequestedSchema is not a JSON schema: %w", err)
	}
	if schema.Type != "object" || schema.Properties == nil {
		return errors.New(`RequestedSchema needs the type "object" and properties`)
	}
	// The sorted order gives the same error on replay.
	for _, name := range slices.Sorted(maps.Keys(schema.Properties)) {
		property := schema.Properties[name]
		if property == nil {
			return fmt.Errorf("property %q has no schema", name)
		}
		switch property.Type {
		case "string":
			if !slices.Contains([]string{"", "email", "uri", "date", "date-time"}, property.Format) {
				return fmt.Errorf("property %q has the format %q, which MCP does not allow", name, property.Format)
			}
		case "number", "integer", "boolean":
		case "array":
			if property.Items == nil || len(property.Items.Enum) == 0 && len(property.Items.AnyOf) == 0 {
				return fmt.Errorf("property %q is an array without enum items", name)
			}
		default:
			return fmt.Errorf("property %q is not a string, number, integer, boolean, or enum array", name)
		}
	}
	return nil
}

// inputOperations returns wire.GetInputRequestsOperation and wire.ProvideInputOperation.
// Each one reaches the Workflow run that the connector names, in the
// namespace of the handler Worker.
func inputOperations() []nexus.RegisterableOperation {
	getInputRequests := nexus.NewSyncOperation(wire.GetInputRequestsOperation,
		func(ctx context.Context, run wire.WorkflowRun, _ nexus.StartOperationOptions) (*wire.InputRequests, error) {
			value, err := temporalnexus.GetClient(ctx).QueryWorkflow(ctx, run.WorkflowID, "", inputRequestsQuery, run.RunID)
			if _, ok := errors.AsType[*serviceerror.QueryFailed](err); ok {
				// The Workflow has no Elicitor, so it has no requests. A failed
				// Query handler also gives QueryFailed, so the log keeps the
				// error. It is at debug level, because each tasks/get of a
				// Workflow without an Elicitor gets here.
				temporalnexus.GetLogger(ctx).Debug("no input requests", "workflowID", run.WorkflowID, "error", err)
				return &wire.InputRequests{InputRequests: mcp.InputRequestMap{}}, nil
			}
			if err != nil {
				return nil, err
			}
			out := &wire.InputRequests{}
			if err := value.Get(&out.InputRequests); err != nil {
				// The Query result has another shape, for example from another
				// version of this package. A retry reads the same result.
				return nil, temporal.NewNonRetryableApplicationError("cannot decode input requests", invalidInputRequestsType, err)
			}
			return out, nil
		})
	provide := nexus.NewSyncOperation(wire.ProvideInputOperation,
		func(ctx context.Context, in wire.ProvideInput, opts nexus.StartOperationOptions) (nexus.NoValue, error) {
			c := temporalnexus.GetClient(ctx)
			handle, err := c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				// A retry of this operation has the same request ID, so
				// Temporal runs the Update once.
				UpdateID:            opts.RequestID,
				WorkflowID:          in.WorkflowID,
				FirstExecutionRunID: in.RunID,
				UpdateName:          provideInputUpdate,
				Args:                []any{in.InputResponses},
				WaitForStage:        client.WorkflowUpdateStageCompleted,
			})
			if err == nil {
				err = handle.Get(ctx, nil)
			}
			if _, ok := errors.AsType[*temporal.ApplicationError](err); ok {
				// The Workflow rejected the Update, because no request waits
				// for these responses or because it has no Elicitor. The MCP
				// spec says to ignore such responses.
				temporalnexus.GetLogger(ctx).Debug("the Workflow ignored the input responses", "workflowID", in.WorkflowID, "error", err)
				return nil, nil
			}
			return nil, err
		})
	return []nexus.RegisterableOperation{getInputRequests, provide}
}
