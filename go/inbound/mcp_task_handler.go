package inbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/sdk/temporal"

	"github.com/temporalio/nexus-connector-mcp/go/inbound/internal/mcpwire"
	"github.com/temporalio/nexus-connector-mcp/go/internal/wire"
)

const (
	// minResultWait is the shortest useful result read for tasks/get. The
	// SDK gives each poll RPC at least one second, so a shorter read always
	// ends on a deadline.
	minResultWait = 2 * time.Second
	// inputOperationTimeout limits one call of an input operation of the
	// handler.
	inputOperationTimeout = 10 * time.Second
	// inputIDPrefix starts the operation IDs of the input operations.
	inputIDPrefix = idPrefix + "-tasks"
)

// errUnknownTask answers a task ID that is not valid for the caller, or whose
// operation does not exist. Both cases have the same error, so a caller
// cannot learn which IDs exist.
var errUnknownTask = &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "unknown task"}

// noInput answers tasks/update for a task that cannot take input. reason
// tells the client why.
func noInput(reason string) *jsonrpc.Error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "task does not accept input: " + reason}
}

// addTaskMethods adds tasks/get, tasks/cancel, and tasks/update to s. The task
// ID is the Nexus operation ID.
//
// TODO(long-nt-tran): register these with the SDK task API when the SDK
// supports the tasks extension. SDK v1.8.0 has none, so they are custom
// methods.
func addTaskMethods(s *mcp.Server, c *connector) error {
	if err := mcp.AddReceivingCustomMethod(s, "tasks/get", c.taskMethod(func(ctx context.Context, id string) (mcp.Result, error) {
		return c.getTask(ctx, id)
	})); err != nil {
		return err
	}
	if err := mcp.AddReceivingCustomMethod(s, "tasks/cancel", c.taskMethod(c.cancelTask)); err != nil {
		return err
	}
	return mcp.AddReceivingCustomMethod(s, "tasks/update",
		func(ctx context.Context, _ *mcp.ServerSession, p *mcpwire.UpdateTaskParams) (mcp.Result, error) {
			if err := c.checkTask(ctx, p.Meta, p.TaskID); err != nil {
				return nil, err
			}
			result, err := c.updateTask(ctx, p)
			if err != nil {
				return nil, c.taskError(ctx, p.TaskID, err)
			}
			return result, nil
		})
}

// checkTask checks the capability and the task ID of a tasks/* request.
func (c *connector) checkTask(ctx context.Context, meta mcp.Meta, id string) error {
	if !mcpwire.ClientSupportsTasks(meta) {
		return mcpwire.MissingTasksCapability
	}
	if err := checkOperationID(id, c.owner(ctx)); err != nil {
		return c.taskError(ctx, id, err)
	}
	return nil
}

// taskMethod returns a tasks/* method that runs fn after the capability check
// and the task ID check.
func (c *connector) taskMethod(fn func(ctx context.Context, id string) (mcp.Result, error)) func(context.Context, *mcp.ServerSession, *mcpwire.TaskIDParams) (mcp.Result, error) {
	return func(ctx context.Context, _ *mcp.ServerSession, p *mcpwire.TaskIDParams) (mcp.Result, error) {
		if err := c.checkTask(ctx, p.Meta, p.TaskID); err != nil {
			return nil, err
		}
		result, err := fn(ctx, p.TaskID)
		if err != nil {
			return nil, c.taskError(ctx, p.TaskID, err)
		}
		return result, nil
	}
}

// getTask maps the operation state to a tasks/get result. It reads the result
// only after the operation closes, so it does not block.
func (c *connector) getTask(ctx context.Context, id string) (*mcpwire.GetTaskResult, error) {
	state, err := c.ops.describe(ctx, id)
	if err != nil {
		return nil, err
	}
	created, updated := state.scheduled, state.scheduled
	if !state.closed.IsZero() {
		updated = state.closed
	}
	out := &mcpwire.GetTaskResult{ResultType: "complete"}
	switch state.status {
	case opRunning:
		out.Task = mcpwire.NewTask(id, mcpwire.TaskWorking, created, updated)
		if requests := c.inputRequests(ctx, c.routeOf(state), state.run); len(requests) > 0 {
			out.Status = mcpwire.TaskInputRequired
			out.InputRequests = requests
		}
	case opClosed:
		result, err := c.ops.read(ctx, id, minResultWait)
		if err != nil {
			return nil, err
		}
		if result.running {
			// The read did not finish in time. Report working, so the client
			// polls again.
			out.Task = mcpwire.NewTask(id, mcpwire.TaskWorking, created, updated)
			break
		}
		// A handler failure is a tool error with isError set, so the task
		// completes. tools/call without a task returns the same result.
		out.Task = mcpwire.NewTask(id, mcpwire.TaskCompleted, created, updated)
		out.Result = toCallToolResult(result)
	case opCancelled:
		out.Task = mcpwire.NewTask(id, mcpwire.TaskCancelled, created, updated)
	case opTimedOut:
		out.Task = mcpwire.NewTask(id, mcpwire.TaskFailed, created, updated)
		out.Error = &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "operation timed out"}
	case opTerminated:
		out.Task = mcpwire.NewTask(id, mcpwire.TaskFailed, created, updated)
		out.Error = &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "operation was terminated"}
	}
	return out, nil
}

// cancelTask cancels the operation of the task.
func (c *connector) cancelTask(ctx context.Context, id string) (mcp.Result, error) {
	if err := c.ops.cancel(ctx, id, "cancelled by MCP client"); err != nil {
		return nil, err
	}
	return &mcpwire.AckResult{ResultType: "complete"}, nil
}

// updateTask sends the input responses of the client to the Workflow run that
// backs the task.
func (c *connector) updateTask(ctx context.Context, p *mcpwire.UpdateTaskParams) (mcp.Result, error) {
	// A null response answers nothing. Reject it before any Temporal call.
	for key, response := range p.InputResponses {
		if response == nil || string(response) == "null" {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("input response %q is null", key)}
		}
	}
	state, err := c.ops.describe(ctx, p.TaskID)
	if err != nil {
		return nil, err
	}
	r := c.routeOf(state)
	switch {
	case state.status != opRunning:
		return nil, noInput("the operation is closed")
	case state.run == nil:
		return nil, noInput("no Workflow run backs the operation")
	case r == nil:
		return nil, noInput(fmt.Sprintf("the connector has no route to service %q at endpoint %q", state.service, state.endpoint))
	}
	input := wire.ProvideInput[json.RawMessage]{WorkflowRun: *state.run, InputResponses: p.InputResponses}
	if _, err := c.runInputOperation(ctx, r, wire.ProvideInputOperation, input); err != nil {
		return nil, provideInputError(err)
	}
	return &mcpwire.AckResult{ResultType: "complete"}, nil
}

// provideInputError maps a failure of the provide_input operation. Failures
// caused by the client or by the state of the task are invalid params, so the
// client does not see them as server errors.
func provideInputError(err error) error {
	if handlerErr, ok := errors.AsType[*nexus.HandlerError](err); ok {
		switch handlerErr.Type {
		case nexus.HandlerErrorTypeBadRequest:
			// The handler cannot decode the input responses.
			return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid input responses: " + handlerMessage(handlerErr)}
		case nexus.HandlerErrorTypeNotFound:
			// The handler has no provide_input operation, or the Workflow run
			// closed after describe.
			return noInput("the handler has no provide_input operation, or the Workflow run is closed")
		}
	}
	if appErr, ok := errors.AsType[*temporal.ApplicationError](err); ok && appErr.Type() == wire.InputRejectedType {
		return noInput(appErr.Error())
	}
	return err
}

// handlerMessage returns the message of a handler error, or the message of
// its cause when the handler error has none.
func handlerMessage(err *nexus.HandlerError) string {
	if err.Message == "" && err.Cause != nil {
		return err.Cause.Error()
	}
	return err.Message
}

// routeOf returns the route of the service and endpoint of an operation, or
// nil. The input operations run on the service of the task, because the
// Workflow run belongs to that handler.
func (c *connector) routeOf(state opState) *route {
	for _, r := range c.routes {
		if r.service.Name == state.service && r.service.Endpoint == state.endpoint {
			return r
		}
	}
	return nil
}

// inputRequests returns the pending input requests of run, or nil. Only a
// Workflow run can have input requests. r is the route of the task, or nil
// when the connector has no route to its service.
//
// A handler without elicitation support has no get_input_requests operation.
// The task then stays working, so a failed read is logged and returns nil. That
// NOT_FOUND failure happens on each tasks/get, so it is logged at debug level.
// Other failures are logged as warnings.
//
// TODO(long-nt-tran): read input requests only for tools that declare
// elicitation in their _meta. Each tasks/get of a running Workflow-backed
// task now starts one more operation.
func (c *connector) inputRequests(ctx context.Context, r *route, run *wire.WorkflowRun) map[string]json.RawMessage {
	if run == nil || r == nil {
		return nil
	}
	raw, err := c.runInputOperation(ctx, r, wire.GetInputRequestsOperation, run)
	var out wire.InputRequests[json.RawMessage]
	if err == nil {
		err = mcpwire.Decode(raw, &out)
	}
	if err != nil {
		level := slog.LevelWarn
		if handlerErr, ok := errors.AsType[*nexus.HandlerError](err); ok && handlerErr.Type == nexus.HandlerErrorTypeNotFound {
			level = slog.LevelDebug
		}
		c.opts.Logger.Log(ctx, level, "could not read input requests", "workflow_id", run.WorkflowID, "error", err)
		return nil
	}
	return out.InputRequests
}

// runInputOperation runs an input operation of the handler on route r and
// returns its result. Input operations are sync operations.
func (c *connector) runInputOperation(ctx context.Context, r *route, operation string, input any) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, inputOperationTimeout)
	defer cancel()
	h, err := r.nexus.start(ctx, c.operationID(ctx, r, inputIDPrefix, operation), operation, input, inputOperationTimeout)
	if err != nil {
		return nil, err
	}
	out, err := wait(ctx, h, 0)
	if err == nil {
		err = out.failure
	}
	return out.value, err
}

// taskError maps an error of a task method on task id to a JSON-RPC error.
func (c *connector) taskError(ctx context.Context, id string, err error) error {
	var rpcErr *jsonrpc.Error
	switch {
	case errors.As(err, &rpcErr):
		return rpcErr
	case errors.Is(err, errInvalidOperationID), errors.Is(err, errOperationNotFound):
		// The client gets the same error for both causes. The log tells them
		// apart. It is at debug level, because any client can cause it.
		c.opts.Logger.DebugContext(ctx, "unknown task", "task_id", id, "reason", err.Error())
		return errUnknownTask
	}
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
}
