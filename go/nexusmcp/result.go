package nexusmcp

import (
	"encoding/json"
	"errors"
	"maps"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.temporal.io/nexus-mcp/internal/wire"
)

// ToolResult is an operation output that is already an MCP tool result. Use it
// for content that plain data cannot express, such as images, audio, resource
// links, and errors with structured content. An operation, a Workflow, an
// Activity, or an Update can return it.
//
// The connector and the Workflow client return it to the caller unchanged. They
// wrap any other output in a new tool result.
//
// A tool with this output has no output schema. ToolResult cannot ask the client
// for input, so encoding fails if InputRequests or RequestState is set.
type ToolResult mcp.CallToolResult

// MarshalJSON encodes r with [wire.ResultFormatKey] in its _meta, which marks it
// as an MCP tool result.
func (r ToolResult) MarshalJSON() ([]byte, error) {
	result := mcp.CallToolResult(r)
	if result.NeedsInput() || result.InputRequests != nil || result.RequestState != "" {
		return nil, errors.New("nexusmcp: a ToolResult cannot ask the client for input")
	}
	meta := mcp.Meta{}
	maps.Copy(meta, r.Meta)
	meta[wire.ResultFormatKey] = wire.ResultFormatMCP
	result.Meta = meta
	// A nil slice encodes as null. MCP requires an array.
	if result.Content == nil {
		result.Content = []mcp.Content{}
	}
	return json.Marshal(&result)
}

// UnmarshalJSON decodes the JSON of MarshalJSON. It removes
// [wire.ResultFormatKey] from the _meta.
func (r *ToolResult) UnmarshalJSON(data []byte) error {
	var result mcp.CallToolResult
	if err := json.Unmarshal(data, &result); err != nil {
		return err
	}
	delete(result.Meta, wire.ResultFormatKey)
	if len(result.Meta) == 0 {
		result.Meta = nil
	}
	*r = ToolResult(result)
	return nil
}
