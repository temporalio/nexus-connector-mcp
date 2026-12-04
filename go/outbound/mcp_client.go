package outbound

import (
	"context"
	"errors"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"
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
