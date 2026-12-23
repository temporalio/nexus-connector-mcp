// Package wire holds the wire values that the inbound and outbound connectors
// and the nexusmcp helpers share. The Python and TypeScript packages define the
// same values.
package wire

import (
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// ListToolsOperation is the Nexus operation that returns the MCP tools of
	// a service as an MCP tools/list result.
	ListToolsOperation = "list_tools"
	// GetInputRequestsOperation returns the pending input requests of the
	// Workflow run that backs an operation. The inbound connector calls it for
	// tools/call and tasks/get.
	GetInputRequestsOperation = "get_input_requests"
	// ProvideInputOperation delivers input responses to the Workflow run that
	// backs an operation. The inbound connector calls it for
	// tools/call and tasks/update.
	ProvideInputOperation = "provide_input"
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
	// A Nexus tool that is not behind the proxy returns plain data. The
	// inbound connector and the Workflow client wrap that data in a new MCP
	// tool result.
	ResultFormatKey = "io.temporal/resultFormat"
	// ResultFormatMCP is the value of [ResultFormatKey] for an MCP tool result.
	ResultFormatMCP = "mcp"
)

// WorkflowRun names a Workflow run in the handler namespace. It is the input of
// GetInputRequestsOperation. RunID is the first run of its chain. The input
// operations use the current run of the chain, for example after
// Continue-As-New.
type WorkflowRun struct {
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId"`
}

// InputRequests is the output of GetInputRequestsOperation.
type InputRequests struct {
	InputRequests mcp.InputRequestMap `json:"inputRequests"`
}

// ProvideInput is the input of ProvideInputOperation. The keys of
// InputResponses are keys of InputRequests.InputRequests.
type ProvideInput struct {
	WorkflowRun

	InputResponses map[string]*mcp.ElicitResult `json:"inputResponses"`
}

// ReservedOperations are the operations of a service that are not tools.
var ReservedOperations = []string{ListToolsOperation, GetInputRequestsOperation, ProvideInputOperation}

// IsToolName reports whether name can be a tool name. A tool name is not
// empty. [ReservedOperations] and names that start with [ReservedPrefix] are
// reserved.
func IsToolName(name string) bool {
	return strings.TrimSpace(name) != "" && !slices.Contains(ReservedOperations, name) && !strings.HasPrefix(name, ReservedPrefix)
}
