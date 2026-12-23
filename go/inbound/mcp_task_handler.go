package inbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
	"go.temporal.io/nexus-mcp/internal/wire"
)

const (
	// minResultWait is the shortest useful result read for tasks/get. The
	// SDK gives each poll RPC at least one second, so a shorter read always
	// ends on a deadline.
	minResultWait = 2 * time.Second
	// getInputTimeout and provideInputTimeout limit one call of
	// get_input_requests and provide_input. tasks/get waits for the first, so
	// it is short. The client polls again.
	getInputTimeout     = 3 * time.Second
	provideInputTimeout = 10 * time.Second
	// inputIDPrefix starts the operation IDs of the input operations.
	inputIDPrefix = idPrefix + "-input"
)

// errUnknownTask answers a task ID that is not valid for the caller, or whose
// operation does not exist. Both cases have the same error, so a caller
// cannot learn which IDs exist.
var errUnknownTask = &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "unknown task"}

// addTaskMethods adds tasks/get, tasks/cancel, and tasks/update to s. The task
// ID is the Nexus operation ID.
//
// TODO(long-nt-tran): register these with the SDK task API when the SDK
// supports the tasks extension. SDK v1.8.0 has none, so they are custom
// methods.
func addTaskMethods(s *mcp.Server, c *connector) error {
	if err := mcp.AddReceivingCustomMethod(s, "tasks/get", c.taskMethod(func(ctx context.Context, p *mcpwire.TaskIDParams) (mcp.Result, error) {
		return c.getTask(ctx, p.TaskID, (&mcp.ServerRequest[*mcpwire.TaskIDParams]{Params: p}).ClientCapabilities())
	})); err != nil {
		return err
	}
	if err := mcp.AddReceivingCustomMethod(s, "tasks/cancel", c.taskMethod(func(ctx context.Context, p *mcpwire.TaskIDParams) (mcp.Result, error) {
		return c.cancelTask(ctx, p.TaskID)
	})); err != nil {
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
func (c *connector) taskMethod(fn func(context.Context, *mcpwire.TaskIDParams) (mcp.Result, error)) func(context.Context, *mcp.ServerSession, *mcpwire.TaskIDParams) (mcp.Result, error) {
	return func(ctx context.Context, _ *mcp.ServerSession, p *mcpwire.TaskIDParams) (mcp.Result, error) {
		if err := c.checkTask(ctx, p.Meta, p.TaskID); err != nil {
			return nil, err
		}
		result, err := fn(ctx, p)
		if err != nil {
			return nil, c.taskError(ctx, p.TaskID, err)
		}
		return result, nil
	}
}

// getTask maps the operation state to a tasks/get result. It reads the result
// only after the operation closes. For a running operation, it waits up to
// getInputTimeout for the input requests. caps are the
// capabilities of the client. If the client cannot answer the pending input
// requests, getTask returns an error.
func (c *connector) getTask(ctx context.Context, id string, caps *mcp.ClientCapabilities) (*mcpwire.GetTaskResult, error) {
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
		// A failed read leaves the task working. inputRequests logs it.
		if requests, _ := c.inputRequests(ctx, c.routeOf(state), state.run); len(requests) > 0 {
			if err := mcpwire.CheckInputRequests(caps, requests); err != nil {
				return nil, err
			}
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
		if out.Result.NeedsInput() {
			// The upstream of an outbound proxy asks for input. The answer
			// needs a new operation, and the task ID names the closed one.
			out.Status, out.Result = mcpwire.TaskFailed, nil
			out.Error = &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "the upstream MCP server asked for input after the connector returned a task"}
		}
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
	state, err := c.ops.describe(ctx, p.TaskID)
	if err != nil {
		return nil, err
	}
	if err := c.provideInput(ctx, state, p.InputResponses); err != nil {
		return nil, err
	}
	return &mcpwire.AckResult{ResultType: "complete"}, nil
}

// provideInput sends the elicitation results in responses to the Workflow run
// that backs the operation. The MCP spec says to ignore a response that no
// request waits for. So provideInput does nothing when the operation is
// closed, when no Workflow run backs it, or when the handler has no
// provide_input operation. provide_input itself ignores keys that are not
// pending.
func (c *connector) provideInput(ctx context.Context, state opState, responses mcp.InputResponseMap) error {
	answers, err := elicitResults(responses)
	if err != nil {
		return err
	}
	if len(answers) == 0 || state.status != opRunning || state.run == nil {
		return nil
	}
	r := c.routeOf(state)
	if r == nil {
		return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("the connector has no route to service %q at endpoint %q", state.service, state.endpoint)}
	}
	_, err = c.runInputOperation(ctx, r, wire.ProvideInputOperation, wire.ProvideInput{WorkflowRun: *state.run, InputResponses: answers}, provideInputTimeout)
	if isHandlerNotFound(err) {
		c.opts.Logger.DebugContext(ctx, "the handler has no provide_input operation, or the Workflow run is closed", "workflow_id", state.run.WorkflowID, "error", err)
		return nil
	}
	return err
}

// elicitResults returns the elicitation results in responses. It returns an
// error for a result with an unknown action.
func elicitResults(responses mcp.InputResponseMap) (map[string]*mcp.ElicitResult, error) {
	answers := map[string]*mcp.ElicitResult{}
	for key, response := range responses {
		answer, ok := response.(*mcp.ElicitResult)
		if !ok {
			continue
		}
		if !slices.Contains([]string{"accept", "decline", "cancel"}, answer.Action) {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("input response %q has the unknown action %q", key, answer.Action)}
		}
		answers[key] = answer
	}
	return answers, nil
}

// isHandlerNotFound reports whether err is a NOT_FOUND failure of a Nexus
// handler. The handler returns it when it does not have the operation, or when
// the Workflow run does not exist or is closed.
func isHandlerNotFound(err error) bool {
	handlerErr, ok := errors.AsType[*nexus.HandlerError](err)
	return ok && handlerErr.Type == nexus.HandlerErrorTypeNotFound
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
// It logs a failed read. A handler without elicitation support has no
// get_input_requests operation. That NOT_FOUND failure happens on each read, so
// it is logged at debug level. Other failures are logged as warnings.
//
// TODO(long-nt-tran): read input requests only for tools that declare
// elicitation in their _meta. Each read is one more operation, also for a
// Workflow that never asks for input.
func (c *connector) inputRequests(ctx context.Context, r *route, run *wire.WorkflowRun) (mcp.InputRequestMap, error) {
	if run == nil || r == nil {
		return nil, nil
	}
	raw, err := c.runInputOperation(ctx, r, wire.GetInputRequestsOperation, run, getInputTimeout)
	var out wire.InputRequests
	if err == nil {
		err = mcpwire.Decode(raw, &out)
	}
	if err != nil {
		level := slog.LevelWarn
		// The caller cancels the read when it no longer needs it.
		if isHandlerNotFound(err) || ctx.Err() != nil {
			level = slog.LevelDebug
		}
		c.opts.Logger.Log(ctx, level, "could not read input requests", "workflow_id", run.WorkflowID, "error", err)
		return nil, err
	}
	return out.InputRequests, nil
}

// runInputOperation runs an input operation of the handler on route r and
// returns its result. Input operations are sync operations.
func (c *connector) runInputOperation(ctx context.Context, r *route, operation string, input any, timeout time.Duration) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	h, err := r.nexus.start(ctx, c.operationID(ctx, r, inputIDPrefix, operation), operation, input, timeout)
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
	if errors.Is(err, errInvalidOperationID) || errors.Is(err, errOperationNotFound) {
		// The client gets the same error for both causes. The log tells them
		// apart. It is at debug level, because any client can cause it.
		c.opts.Logger.DebugContext(ctx, "unknown task", "task_id", id, "reason", err.Error())
		return errUnknownTask
	}
	return rpcError(err)
}
