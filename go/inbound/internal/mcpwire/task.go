package mcpwire

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// TasksExtension is the ID of the MCP tasks extension (SEP-2663).
	TasksExtension = "io.modelcontextprotocol/tasks"

	// Task statuses of SEP-2663.
	TaskWorking       = "working"
	TaskInputRequired = "input_required"
	TaskCompleted     = "completed"
	TaskFailed        = "failed"
	TaskCancelled     = "cancelled"

	// pollInterval is the poll interval that the connector suggests to
	// clients.
	pollInterval = 2 * time.Second
)

// TODO(long-nt-tran): replace Task, CreateTaskResult, GetTaskResult,
// AckResult, TaskIDParams, and UpdateTaskParams with the MCP Go SDK types
// when the SDK supports the tasks extension. SDK v1.8.0 has no task types, so
// these types follow SEP-2663.

// Task is the Task shape of SEP-2663.
type Task struct {
	TaskID string `json:"taskId"`
	// Status is TaskWorking, TaskInputRequired, TaskCompleted, TaskFailed,
	// or TaskCancelled.
	Status         string `json:"status"`
	CreatedAt      string `json:"createdAt"`
	LastUpdatedAt  string `json:"lastUpdatedAt"`
	PollIntervalMs int64  `json:"pollIntervalMs"`
	// TTLMs is always null. Temporal keeps the operation for the retention
	// period of the namespace.
	TTLMs *int64 `json:"ttlMs"`
}

// NewTask returns a Task with the suggested poll interval.
func NewTask(id, status string, created, updated time.Time) Task {
	return Task{
		TaskID:         id,
		Status:         status,
		CreatedAt:      created.UTC().Format(time.RFC3339Nano),
		LastUpdatedAt:  updated.UTC().Format(time.RFC3339Nano),
		PollIntervalMs: pollInterval.Milliseconds(),
	}
}

// CreateTaskResult answers tools/call with a task. The SDK sets resultType
// only on its own result types, so this type sets it.
type CreateTaskResult struct {
	mcp.ResultBase

	ResultType string `json:"resultType"`
	Task
}

// NewCreateTaskResult returns a working task with the task ID id.
func NewCreateTaskResult(id string) *CreateTaskResult {
	now := time.Now()
	return &CreateTaskResult{ResultType: "task", Task: NewTask(id, TaskWorking, now, now)}
}

// GetTaskResult answers tasks/get. Result is set when the task completed.
// Error is set when the task failed. InputRequests is set when the task is
// input_required.
type GetTaskResult struct {
	mcp.ResultBase

	ResultType string `json:"resultType"`
	Task
	Result        *mcp.CallToolResult `json:"result,omitempty"`
	Error         *jsonrpc.Error      `json:"error,omitempty"`
	InputRequests mcp.InputRequestMap `json:"inputRequests,omitempty"`
}

// AckResult answers tasks/cancel and tasks/update.
type AckResult struct {
	mcp.ResultBase

	ResultType string `json:"resultType"`
}

// TaskIDParams are the params of tasks/get and tasks/cancel.
type TaskIDParams struct {
	mcp.ParamsBase

	TaskID string `json:"taskId"`
}

// UpdateTaskParams are the params of tasks/update. InputResponses maps a key
// of inputRequests to the client response.
type UpdateTaskParams struct {
	mcp.ParamsBase

	TaskID         string               `json:"taskId"`
	InputResponses mcp.InputResponseMap `json:"inputResponses"`
}

// ClientSupportsTasks reports whether the request declares the tasks
// extension. Clients on MCP 2026-07-28 send their capabilities in the _meta
// of each request.
//
// TODO(long-nt-tran): use the SDK to read the request capabilities when it
// exports that. SDK v1.8.0 decodes them only internally, so this reads the
// _meta map.
func ClientSupportsTasks(meta mcp.Meta) bool {
	caps, _ := meta[mcp.MetaKeyClientCapabilities].(map[string]any)
	extensions, _ := caps["extensions"].(map[string]any)
	_, ok := extensions[TasksExtension]
	return ok
}

// MissingTasksCapability answers a task method from a client that did not
// declare the tasks extension.
//
// TODO(long-nt-tran): use the SDK error for a missing capability when the SDK
// supports the tasks extension.
var MissingTasksCapability = missingCapability(TasksExtension, map[string]any{
	"extensions": map[string]any{TasksExtension: map[string]any{}},
})

// CheckInputRequests returns an error if the client with capabilities caps
// cannot answer requests. A server must not send an elicitation in a mode that
// the client does not support.
func CheckInputRequests(caps *mcp.ClientCapabilities, requests mcp.InputRequestMap) error {
	supported := map[string]bool{}
	if caps != nil && caps.Elicitation != nil {
		supported["url"] = caps.Elicitation.URL != nil
		// An empty elicitation capability means form mode only.
		supported["form"] = caps.Elicitation.Form != nil || caps.Elicitation.URL == nil
	}
	for _, key := range slices.Sorted(maps.Keys(requests)) {
		params, ok := requests[key].(*mcp.ElicitParams)
		if !ok {
			return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("input request %q is not an elicitation", key)}
		}
		// A request without a mode is in form mode.
		mode := cmp.Or(params.Mode, "form")
		if !supported[mode] {
			return missingCapability("elicitation."+mode, map[string]any{"elicitation": map[string]any{mode: map[string]any{}}})
		}
	}
	return nil
}

// missingCapability returns the error for a request that needs a capability
// that the client did not declare. SEP-2575 requires data.requiredCapabilities
// on this error. The data is a plain map, because mcp.ClientCapabilities
// always encodes "roots".
func missingCapability(name string, required map[string]any) *jsonrpc.Error {
	data, _ := json.Marshal(map[string]any{"requiredCapabilities": required})
	return &jsonrpc.Error{
		Code:    mcp.CodeMissingRequiredClientCapabilities,
		Message: "missing required client capability: " + name,
		Data:    data,
	}
}
