package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// resultFormatKey marks a Nexus operation result that is already an MCP
	// tool result.
	//
	// callTool sets this key to resultFormatMCP in the _meta of the upstream
	// tool result and returns the result. The inbound connector and the
	// Workflow client check for the key, remove it, and return the result as
	// the upstream server sent it, with its content, _meta, and isError. They
	// wrap any other result in a new MCP tool result.
	resultFormatKey = "io.temporal/resultFormat"
	// resultFormatMCP is the value of resultFormatKey for an MCP tool result.
	resultFormatMCP = "mcp"
)

// invalidToolListError is an upstream tool list that the proxy cannot use. A
// retry gets the same list until the upstream changes, so the handler does not
// retry it.
type invalidToolListError struct {
	message string
}

func (e *invalidToolListError) Error() string { return e.message }

func invalidToolListErrorf(format string, args ...any) error {
	return &invalidToolListError{message: fmt.Sprintf(format, args...)}
}

// listTools reads all tool-list pages of the upstream. It returns an
// invalidToolListError if a tool is null, a tool name is empty, reserved, or
// repeated, or a cursor repeats. The caller's context sets the deadline.
func listTools(ctx context.Context, u *Upstream) ([]*mcp.Tool, error) {
	// Get a session to the upstream MCP server through the provided ClientFactory.
	// For now, we'll open and close the connection on every call, which should be
	// ok since these are request-response type interactions, not long-lived.
	session, err := u.ClientFactory(ctx)
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, errors.New("ClientFactory returned no session")
	}
	defer func() { _ = session.Close() }()

	// We use the MCP SDK's session.ListTools(...) which reads one page of the
	// upstream MCP server's tools via a "tools/list" call. The loop reads every
	// page. It does not use session.Tools(...), because that iterator hides the
	// cursors, and a cursor that repeats would make it read pages forever.
	tools := []*mcp.Tool{}
	names := map[string]bool{}
	seenCursors := map[string]bool{}
	params := &mcp.ListToolsParams{}
	for {
		page, err := session.ListTools(ctx, params)
		if err != nil {
			return nil, err
		}
		for _, tool := range page.Tools {
			if tool == nil {
				return nil, invalidToolListErrorf("upstream returned a null tool")
			}
			if !isToolName(tool.Name) {
				return nil, invalidToolListErrorf("upstream returned an empty or reserved tool name: %q", tool.Name)
			}
			if names[tool.Name] {
				return nil, invalidToolListErrorf("upstream returned tool %q more than once", tool.Name)
			}
			names[tool.Name] = true
			tools = append(tools, tool)
		}
		if page.NextCursor == "" {
			return tools, nil
		}
		if seenCursors[page.NextCursor] {
			return nil, invalidToolListErrorf("upstream returned cursor %q more than once", page.NextCursor)
		}
		seenCursors[page.NextCursor] = true
		params.Cursor = page.NextCursor
	}
}

// errProtocol reports an upstream result that the proxy cannot use.
var errProtocol = errors.New("invalid or incomplete upstream MCP result")

// callTool opens a session, calls the tool, and closes the session. The
// Activity context sets the deadline of the connection and the call.
func callTool(ctx context.Context, u *Upstream, tool string, arguments json.RawMessage) (map[string]json.RawMessage, error) {
	session, err := u.ClientFactory(ctx)
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, errProtocol
	}
	defer func() { _ = session.Close() }()
	if len(arguments) == 0 {
		arguments = json.RawMessage(`{}`)
	}
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: arguments})
	if err != nil {
		return nil, err
	}
	// The proxy does not support upstream tasks or input requests yet, so it
	// rejects them. It does not treat them as a complete tool result.
	if result == nil || result.NeedsInput() {
		return nil, errProtocol
	}
	// Change a copy, so the result of the session stays unchanged.
	complete := *result
	// The SDK decodes an empty content array as nil. Clients that require an
	// array reject null, so send an empty array.
	if complete.Content == nil {
		complete.Content = []mcp.Content{}
	}
	// Keep the _meta keys of the upstream and add the result format key.
	complete.Meta = maps.Clone(result.Meta)
	if complete.Meta == nil {
		complete.Meta = mcp.Meta{}
	}
	complete.Meta[resultFormatKey] = resultFormatMCP
	encoded, err := json.Marshal(&complete)
	if err != nil {
		return nil, errProtocol
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return nil, errProtocol
	}
	var resultType string
	if raw, ok := fields["resultType"]; ok {
		if err := json.Unmarshal(raw, &resultType); err != nil || (resultType != "" && resultType != "complete") {
			return nil, errProtocol
		}
	}
	return fields, nil
}
