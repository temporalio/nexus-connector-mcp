package inbound

import (
	"context"
	"errors"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
)

const (
	// minResultWait is the shortest useful result read for tasks/get. The
	// SDK gives each poll RPC at least one second, so a shorter read always
	// ends on a deadline.
	minResultWait = 2 * time.Second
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
//
// TODO(long-nt-tran): return -32021 when a client without the tasks extension
// asks for task notifications in subscriptions/listen. The SDK drops the task
// IDs from the request. See
// https://github.com/modelcontextprotocol/go-sdk/issues/1559.
func addTaskMethods(s *mcp.Server, c *connector) error {
	if err := mcp.AddReceivingCustomMethod(s, "tasks/get", c.taskMethod(func(ctx context.Context, id string) (mcp.Result, error) {
		return c.getTask(ctx, id)
	})); err != nil {
		return err
	}
	if err := mcp.AddReceivingCustomMethod(s, "tasks/cancel", c.taskMethod(c.cancelTask)); err != nil {
		return err
	}
	// A Nexus operation does not ask the client for input, so no task is
	// input_required. The first release does not support tasks/update.
	return mcp.AddReceivingCustomMethod(s, "tasks/update", c.taskMethod(func(context.Context, string) (mcp.Result, error) {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "task does not accept input"}
	}))
}

// taskMethod returns a tasks/* method that runs fn after the capability check,
// the Mcp-Name check, and the task ID check.
func (c *connector) taskMethod(fn func(ctx context.Context, id string) (mcp.Result, error)) func(context.Context, *mcp.ServerSession, *mcpwire.TaskIDParams) (mcp.Result, error) {
	return func(ctx context.Context, _ *mcp.ServerSession, p *mcpwire.TaskIDParams) (mcp.Result, error) {
		if !mcpwire.ClientSupportsTasks(p.Meta) {
			return nil, mcpwire.MissingTasksCapability
		}
		if err := checkTaskName(ctx, p.TaskID); err != nil {
			return nil, err
		}
		if err := checkOperationID(p.TaskID, c.owner(ctx)); err != nil {
			return nil, c.taskError(ctx, p.TaskID, err)
		}
		result, err := fn(ctx, p.TaskID)
		if err != nil {
			return nil, c.taskError(ctx, p.TaskID, err)
		}
		return result, nil
	}
}

// checkTaskName checks that the Mcp-Name header of a tasks/* request is the task
// ID id. A gateway can route or authorize a request on the header, so the header
// and the body must not name different tasks.
//
// A request without the header passes, although the tasks extension requires it.
// The MCP Go SDK client does not send it for custom methods.
//
// TODO(long-nt-tran): leave this check to the SDK when the SDK supports the tasks
// extension. MCP requires HTTP status 400 for this error, but SDK v1.9.1 sends
// status 200 for it when a method returns it.
func checkTaskName(ctx context.Context, id string) error {
	extra := requestExtra(ctx)
	if extra == nil {
		return nil
	}
	for _, value := range extra.Header.Values("Mcp-Name") {
		if name, ok := mcpwire.DecodeHeaderValue(value); !ok || name != id {
			return &jsonrpc.Error{Code: mcp.CodeHeaderMismatch, Message: "header mismatch: the Mcp-Name header does not match taskId"}
		}
	}
	return nil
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

// cancelTask cancels the operation of the task. It also acknowledges a task that
// is already done or already has a cancel request.
func (c *connector) cancelTask(ctx context.Context, id string) (mcp.Result, error) {
	if err := c.ops.cancel(ctx, id, "cancelled by MCP client"); err != nil {
		return nil, err
	}
	return &mcpwire.AckResult{ResultType: "complete"}, nil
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
