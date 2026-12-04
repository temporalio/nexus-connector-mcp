// Package mcpwire holds the wire format of the inbound connector.
package mcpwire

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// ListToolsOperation is the Nexus operation that returns the MCP tools of
	// a service as an [mcp.ListToolsResult].
	ListToolsOperation = "list_tools"
	// GetInputRequestsOperation and ProvideInputOperation read and answer the
	// input requests of the Workflow run that backs an operation.
	GetInputRequestsOperation = "get_input_requests"
	ProvideInputOperation     = "provide_input"

	// ResultFormatKey marks an operation result that is already an MCP tool
	// result.
	//
	// When a tool lives on an upstream MCP server, the outbound proxy calls
	// the upstream tool and gets back an MCP tool result. The proxy sets this
	// key to [ResultFormatMCP] in the _meta of that result and returns the
	// result. [Result] removes the key and returns the result, so the client
	// gets the upstream result as the upstream server sent it.
	//
	// A Nexus tool that is not behind the proxy returns plain data. [Result]
	// wraps that data in a new MCP tool result.
	ResultFormatKey = "io.temporal/resultFormat"
	// ResultFormatMCP is the value of [ResultFormatKey] for an MCP tool result.
	ResultFormatMCP = "mcp"

	// maxErrorInputChars limits how much of the input a Decode error shows.
	maxErrorInputChars = 200
)

// ReservedOperations are the operations of a service that are not tools.
var ReservedOperations = []string{ListToolsOperation, GetInputRequestsOperation, ProvideInputOperation}

// Decode decodes one JSON value into value. It keeps numbers as json.Number,
// so integers above 2^53 keep their exact value. It rejects trailing data.
// An error includes the first maxErrorInputChars characters of data, so the
// reader can find the bad input.
func Decode(data []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(value); err != nil {
		if syntaxErr, ok := errors.AsType[*json.SyntaxError](err); ok {
			return fmt.Errorf("%w at offset %d in %.*q", err, syntaxErr.Offset, maxErrorInputChars, data)
		}
		return fmt.Errorf("%w in %.*q", err, maxErrorInputChars, data)
	}
	end := decoder.InputOffset()
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("expected one JSON value, found more data after offset %d in %.*q", end, maxErrorInputChars, data)
	}
	return nil
}

// Result maps an operation result to an MCP tool result.
//   - An object whose _meta sets [ResultFormatKey] to [ResultFormatMCP] is
//     already an MCP tool result. It becomes that result without the key.
//   - An object becomes structured content plus its JSON text.
//   - A string becomes text content.
//   - Other values become their JSON text.
func Result(value any) (*mcp.CallToolResult, error) {
	switch value := value.(type) {
	case map[string]any:
		if meta, ok := value["_meta"].(map[string]any); ok && meta[ResultFormatKey] == ResultFormatMCP {
			return mcpResult(value, meta)
		}
		text, err := json.MarshalIndent(value, "", "  ")
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{Content: textContent(string(text)), StructuredContent: value}, nil
	case string:
		return &mcp.CallToolResult{Content: textContent(value)}, nil
	case nil:
		return &mcp.CallToolResult{Content: textContent("")}, nil
	default:
		data, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{Content: textContent(string(data))}, nil
	}
}

// mcpResult decodes value, an MCP tool result, without [ResultFormatKey] in
// its _meta. The key is only for the connector, so the client does not get it.
// An empty _meta is removed.
func mcpResult(value, meta map[string]any) (*mcp.CallToolResult, error) {
	stripped := maps.Clone(value)
	rest := maps.Clone(meta)
	delete(rest, ResultFormatKey)
	delete(stripped, "_meta")
	if len(rest) > 0 {
		stripped["_meta"] = rest
	}
	data, err := json.Marshal(stripped)
	if err != nil {
		return nil, fmt.Errorf("encode MCP result: %w", err)
	}
	var result mcp.CallToolResult
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("decode MCP result: %w", err)
	}
	// json.Unmarshal decodes numbers as float64. Keep the decoded structured
	// content, which has json.Number values from Decode.
	if structured, ok := value["structuredContent"]; ok {
		result.StructuredContent = structured
	}
	return &result, nil
}

// Error returns a tool result with isError set and message as its text.
func Error(message string) *mcp.CallToolResult {
	result := &mcp.CallToolResult{}
	result.SetError(errors.New(message))
	return result
}

func textContent(text string) []mcp.Content {
	return []mcp.Content{&mcp.TextContent{Text: text}}
}
