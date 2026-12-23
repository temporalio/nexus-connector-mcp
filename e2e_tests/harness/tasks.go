package harness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// tasksExtension is the MCP tasks extension.
	tasksExtension = "io.modelcontextprotocol/tasks"
	// protocolVersion is the MCP version that sends client capabilities in
	// the _meta of each request.
	protocolVersion = "2026-07-28"
	// maxErrorBody limits the response body in the error for an HTTP error
	// status.
	maxErrorBody = 4 << 10
)

// TaskClient sends JSON-RPC requests that declare elicitation and the MCP tasks
// extension.
//
// TODO(long-nt-tran): use the MCP Go SDK client when it supports the tasks
// extension. SDK v1.9.0 decodes a task result as a CallToolResult and drops
// the task fields, so this client sends the requests itself, with the same
// headers and _meta as the SDK client.
type TaskClient struct {
	// URL is the MCP URL of the connector.
	URL string
}

// Task is the task part of a tools/call or tasks/get result.
type Task struct {
	ResultType string              `json:"resultType"`
	TaskID     string              `json:"taskId"`
	Status     string              `json:"status"`
	Result     *mcp.CallToolResult `json:"result"`
	// InputRequests maps a request key to a server-to-client request. It is
	// set when Status is "input_required".
	InputRequests map[string]InputRequest `json:"inputRequests"`
}

// InputRequest is one entry of the inputRequests of a task.
type InputRequest struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// CallTool sends tools/call. A task result has ResultType "task". A tool
// result has its fields in tool.
func (c TaskClient) CallTool(ctx context.Context, name string, arguments any) (task Task, tool *mcp.CallToolResult, err error) {
	return c.callTool(ctx, map[string]any{"name": name, "arguments": arguments}, name)
}

// AnswerTool sends tools/call again with responses to the input requests of a
// tool result, and with its requestState. The results are those of CallTool.
func (c TaskClient) AnswerTool(ctx context.Context, name string, arguments any, state string, responses map[string]*mcp.ElicitResult) (task Task, tool *mcp.CallToolResult, err error) {
	return c.callTool(ctx, map[string]any{"name": name, "arguments": arguments, "requestState": state, "inputResponses": responses}, name)
}

func (c TaskClient) callTool(ctx context.Context, params map[string]any, name string) (task Task, tool *mcp.CallToolResult, err error) {
	raw, err := c.call(ctx, "tools/call", name, params)
	if err != nil {
		return Task{}, nil, err
	}
	if err := json.Unmarshal(raw, &task); err != nil {
		return Task{}, nil, err
	}
	if task.ResultType == "task" {
		return task, nil, nil
	}
	tool = &mcp.CallToolResult{}
	return task, tool, json.Unmarshal(raw, tool)
}

// GetTask sends tasks/get.
func (c TaskClient) GetTask(ctx context.Context, taskID string) (Task, error) {
	return c.taskMethod(ctx, "tasks/get", taskID)
}

// CancelTask sends tasks/cancel.
func (c TaskClient) CancelTask(ctx context.Context, taskID string) error {
	_, err := c.taskMethod(ctx, "tasks/cancel", taskID)
	return err
}

// UpdateTask sends tasks/update with responses to the input requests of the
// task. responses maps a key of inputRequests to a response. It returns the
// resultType of the result.
func (c TaskClient) UpdateTask(ctx context.Context, taskID string, responses any) (string, error) {
	raw, err := c.call(ctx, "tasks/update", "", map[string]any{"taskId": taskID, "inputResponses": responses})
	if err != nil {
		return "", err
	}
	var ack struct {
		ResultType string `json:"resultType"`
	}
	return ack.ResultType, json.Unmarshal(raw, &ack)
}

func (c TaskClient) taskMethod(ctx context.Context, method, taskID string) (Task, error) {
	raw, err := c.call(ctx, method, "", map[string]any{"taskId": taskID})
	if err != nil {
		return Task{}, err
	}
	var task Task
	return task, json.Unmarshal(raw, &task)
}

// call sends one JSON-RPC request and returns its result.
func (c TaskClient) call(ctx context.Context, method, name string, params map[string]any) (json.RawMessage, error) {
	params["_meta"] = map[string]any{
		mcp.MetaKeyProtocolVersion: protocolVersion,
		mcp.MetaKeyClientInfo:      map[string]any{"name": "e2e", "version": "v0.0.0"},
		mcp.MetaKeyClientCapabilities: map[string]any{
			"elicitation": map[string]any{},
			"extensions":  map[string]any{tasksExtension: map[string]any{}},
		},
	}
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Mcp-Protocol-Version", protocolVersion)
	req.Header.Set("Mcp-Method", method)
	if name != "" {
		req.Header.Set("Mcp-Name", name)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		return nil, fmt.Errorf("%s: HTTP %d: %s", method, resp.StatusCode, body)
	}

	// The response is JSON, or SSE with the JSON in a data line. The client
	// reads only the first data line. The connector sends no notifications
	// before the result, so the first data line is the result.
	var data []byte
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(nil, 1<<20)
		for scanner.Scan() {
			if rest, ok := strings.CutPrefix(scanner.Text(), "data:"); ok {
				data = []byte(strings.TrimSpace(rest))
				break
			}
		}
		if err := scanner.Err(); err != nil {
			return nil, err
		}
	} else if err := json.NewDecoder(resp.Body).Decode((*json.RawMessage)(&data)); err != nil {
		return nil, err
	}
	var response struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return nil, fmt.Errorf("%s: decode %q: %w", method, data, err)
	}
	if response.Error != nil {
		return nil, fmt.Errorf("%s: JSON-RPC error %d: %s", method, response.Error.Code, response.Error.Message)
	}
	if response.Result == nil {
		return nil, errors.New(method + ": no result")
	}
	return response.Result, nil
}
