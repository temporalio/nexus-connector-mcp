// Package wire holds the wire values that the inbound and outbound connectors
// and the nexusmcp helpers share. The Python and TypeScript packages define the
// same values.
package wire

import "strings"

const (
	// ListToolsOperation is the Nexus operation that returns the MCP tools of
	// a service as an MCP tools/list result.
	ListToolsOperation = "list_tools"
	// ReservedPrefix starts operation and service names that Temporal
	// reserves.
	ReservedPrefix = "__temporal_"

	// ResultFormatKey marks a Nexus operation result that is already an MCP
	// tool result.
	//
	// When a tool lives on an upstream MCP server, the outbound proxy calls
	// the upstream tool and gets back an MCP tool result. The proxy sets this
	// key to [ResultFormatMCP] in the _meta of that result and returns the
	// result. The inbound connector and the Workflow client remove the key and
	// return the result as the upstream server sent it.
	//
	// A Nexus tool that is not behind the proxy can also return an MCP tool
	// result. The nexusmcp helpers set this key on it. A result without the key
	// is plain data. The inbound connector and the Workflow client wrap that
	// data in a new MCP tool result.
	ResultFormatKey = "io.temporal/resultFormat"
	// ResultFormatMCP is the value of [ResultFormatKey] for an MCP tool result.
	ResultFormatMCP = "mcp"
)

// IsToolName reports whether name can be a tool name. A tool name is not
// empty. [ListToolsOperation] and names that start with [ReservedPrefix] are
// reserved.
func IsToolName(name string) bool {
	return strings.TrimSpace(name) != "" && name != ListToolsOperation && !strings.HasPrefix(name, ReservedPrefix)
}
