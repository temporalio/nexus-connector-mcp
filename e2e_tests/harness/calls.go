package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/nexus-mcp/inbound"
)

// Callers are the ways to call a Nexus-backed MCP tool:
//   - "go-mcp": a Go MCP client through the inbound connector.
//   - "python" and "typescript": a Workflow with NexusMCPClient.
var Callers = []string{"go-mcp", "python", "typescript"}

// CallResult is the outcome of a tool call, in the same shape for every
// caller.
type CallResult struct {
	// Tools are the tool names that the caller listed, sorted.
	Tools []string
	// IsError reports a tool error.
	IsError bool
	// StructuredContent is the structured content of the result.
	StructuredContent json.RawMessage
	// Content is the content blocks of the result.
	Content json.RawMessage
	// Text is the text of the first content block.
	Text string
	// WorkflowID is the ID of the caller Workflow. It is empty for the go-mcp
	// caller.
	WorkflowID string
}

// OperationTimeouts are Nexus operation timeouts for a Workflow caller. A
// zero value leaves the timeout unset.
type OperationTimeouts struct {
	ScheduleToClose time.Duration
	ScheduleToStart time.Duration
	StartToClose    time.Duration
}

// WorkflowCall is a tool call from a Workflow caller.
type WorkflowCall struct {
	Endpoint  string
	Service   string
	Tool      string
	Arguments any
	// ClientOptions go to the NexusMCPClient constructor, for all operations.
	ClientOptions *OperationTimeouts
	// CallOptions go to the tool call only.
	CallOptions *OperationTimeouts
}

// timeoutsJSON returns timeouts in the JSON shape of the caller programs: the
// set timeouts in milliseconds, by name.
func timeoutsJSON(timeouts *OperationTimeouts) map[string]int64 {
	out := map[string]int64{}
	for name, d := range map[string]time.Duration{
		"schedule_to_close": timeouts.ScheduleToClose,
		"schedule_to_start": timeouts.ScheduleToStart,
		"start_to_close":    timeouts.StartToClose,
	} {
		if d != 0 {
			out[name] = d.Milliseconds()
		}
	}
	return out
}

// callOutput is the JSON that the Workflow caller programs print.
type callOutput struct {
	Tools  []string `json:"tools"`
	Result struct {
		IsError           bool            `json:"isError"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		Content           json.RawMessage `json:"content"`
	} `json:"result"`
}

// CallTool lists the tools of service behind endpoint, then calls tool with
// arguments, through caller.
func (e *Env) CallTool(ctx context.Context, caller, endpoint, service, tool string, arguments any) (CallResult, error) {
	if caller == "go-mcp" {
		return e.callThroughConnector(ctx, endpoint, service, tool, arguments)
	}
	return e.CallFromWorkflow(ctx, caller, WorkflowCall{Endpoint: endpoint, Service: service, Tool: tool, Arguments: arguments})
}

// CallFromWorkflow runs call in a caller Workflow of caller, "python" or
// "typescript". The Workflow lists the tools, then calls call.Tool. The result
// has the Workflow ID also when the call fails.
func (e *Env) CallFromWorkflow(ctx context.Context, caller string, call WorkflowCall) (CallResult, error) {
	var out callOutput
	// The caller uses the ID also as its task queue.
	workflowID := "caller-" + caller + "-" + uuid.NewString()
	input := map[string]any{
		"workflow_id": workflowID,
		"endpoint":    call.Endpoint,
		"service":     call.Service,
		"tool":        call.Tool,
		"arguments":   call.Arguments,
	}
	// Omit unset options. The TypeScript caller reads a missing key as
	// undefined, but JSON null as null.
	if call.ClientOptions != nil {
		input["client_options"] = timeoutsJSON(call.ClientOptions)
	}
	if call.CallOptions != nil {
		input["call_options"] = timeoutsJSON(call.CallOptions)
	}
	if err := e.RunJSON(ctx, caller, "caller", input, &out); err != nil {
		return CallResult{WorkflowID: workflowID}, err
	}
	result := CallResult{
		Tools:             out.Tools,
		IsError:           out.Result.IsError,
		StructuredContent: out.Result.StructuredContent,
		Content:           out.Result.Content,
		WorkflowID:        workflowID,
	}
	var content []struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(out.Result.Content, &content); err != nil {
		return result, fmt.Errorf("decode content: %w", err)
	}
	if len(content) > 0 {
		result.Text = content[0].Text
	}
	return result, nil
}

func (e *Env) callThroughConnector(ctx context.Context, endpoint, service, tool string, arguments any) (CallResult, error) {
	url, err := e.Connector(ConnectorOptions{Services: []inbound.Service{{Name: service, Endpoint: endpoint}}, ReturnTaskAfter: inbound.NeverReturnTask})
	if err != nil {
		return CallResult{}, err
	}
	session, err := ConnectMCP(ctx, url)
	if err != nil {
		return CallResult{}, err
	}
	defer func() { _ = session.Close() }()
	listed, err := session.ListTools(ctx, nil)
	if err != nil {
		return CallResult{}, fmt.Errorf("tools/list: %w", err)
	}
	var result CallResult
	for _, t := range listed.Tools {
		result.Tools = append(result.Tools, t.Name)
	}
	slices.Sort(result.Tools)
	called, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: arguments})
	if err != nil {
		return CallResult{}, fmt.Errorf("tools/call: %w", err)
	}
	result.IsError = called.IsError
	if called.StructuredContent != nil {
		if result.StructuredContent, err = json.Marshal(called.StructuredContent); err != nil {
			return CallResult{}, err
		}
	}
	if result.Content, err = json.Marshal(called.Content); err != nil {
		return CallResult{}, err
	}
	if len(called.Content) > 0 {
		if text, ok := called.Content[0].(*mcp.TextContent); ok {
			result.Text = text.Text
		}
	}
	return result, nil
}
