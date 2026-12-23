package wire

import (
	"encoding/json"
	"fmt"
	"slices"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
)

// maxPageBytes limits the JSON size of the tools in one page. Temporal limits a
// payload to 2 MB, and the MCP Python SDK limits a server-sent event to 1 MiB.
// The rest leaves room for payload codecs and the message around the tools.
const maxPageBytes = 512 << 10

// ListToolsInput is the input of [ListToolsOperation]. The input of the first
// page can also be null.
type ListToolsInput struct {
	// Cursor is the nextCursor of the previous page. It is nil for the first
	// page, because an empty string is a valid MCP cursor.
	Cursor *string `json:"cursor,omitempty"`
}

// ListToolsPage returns the page of tools for input, and the cursor of the next
// page, or "". A page has at least one tool, so a tool that is larger than
// maxPageBytes gets its own page. A bad cursor gives a BAD_REQUEST handler
// error.
func ListToolsPage(tools []*mcp.Tool, input *ListToolsInput) (page []*mcp.Tool, nextCursor string, err error) {
	if input != nil && input.Cursor != nil {
		var ok bool
		if tools, ok = AfterCursor(tools, *input.Cursor); !ok {
			return nil, "", nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid cursor %q", *input.Cursor)
		}
	}
	size := 0
	for i, tool := range tools {
		encoded, err := json.Marshal(tool)
		if err != nil {
			return nil, "", fmt.Errorf("encode tool %q: %w", tool.Name, err)
		}
		size += len(encoded)
		if i > 0 && size > maxPageBytes {
			return tools[:i], tools[i-1].Name, nil
		}
	}
	return tools, "", nil
}

// AfterCursor returns the tools after cursor, which is the name of the last tool
// of the previous page. It returns false if no tool has the name.
func AfterCursor(tools []*mcp.Tool, cursor string) ([]*mcp.Tool, bool) {
	i := slices.IndexFunc(tools, func(tool *mcp.Tool) bool { return tool.Name == cursor })
	return tools[i+1:], i >= 0
}
