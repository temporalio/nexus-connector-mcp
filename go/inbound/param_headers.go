package inbound

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
)

// maxSafeInteger is the largest integer that MCP allows in an Mcp-Param-*
// header. A float64 is exact up to this value.
const maxSafeInteger = 1<<53 - 1

// checkParamHeaders checks the Mcp-Param-* headers of a tools/call request
// against args. An x-mcp-header annotation in the input schema of tool maps an
// argument to a header. A gateway can route or authorize a call on the header, so
// the header and the argument must have the same value.
//
// Clients send these headers over HTTP from MCP 2026-07-28 on, so other requests
// pass.
//
// The SDK checks only the tools that are registered in its server. The tool list
// of the connector comes from Nexus at request time, so the connector does the
// check.
//
// TODO(long-nt-tran): MCP requires HTTP status 400 for this error, but SDK v1.9.1
// sends status 200 for it when middleware returns it.
func checkParamHeaders(ctx context.Context, tool *mcp.Tool, args map[string]any) error {
	extra := requestExtra(ctx)
	if extra == nil || extra.Header.Get("Mcp-Protocol-Version") < statelessProtocolVersion {
		return nil
	}
	return checkSchemaHeaders(extra.Header, tool.InputSchema, args)
}

// checkSchemaHeaders checks the headers for the properties of schema, and of the
// object schemas in it. MCP allows annotations only on properties that the
// "properties" keywords reach from the root. value is the argument for schema.
func checkSchemaHeaders(header http.Header, schema, value any) error {
	object, _ := schema.(map[string]any)
	properties, _ := object["properties"].(map[string]any)
	values, _ := value.(map[string]any)
	for name, property := range properties {
		annotations, _ := property.(map[string]any)
		if param, ok := annotations["x-mcp-header"].(string); ok {
			param = "Mcp-Param-" + param
			if !headerMatches(header.Values(param), values[name]) {
				return &jsonrpc.Error{Code: mcp.CodeHeaderMismatch, Message: fmt.Sprintf("header mismatch: the %s header does not match the argument %q", param, name)}
			}
		}
		if err := checkSchemaHeaders(header, property, values[name]); err != nil {
			return err
		}
	}
	return nil
}

// headerMatches reports whether headers, the values of one Mcp-Param-* header,
// match the argument value. An argument that is absent or null must have no
// header. value comes from mcpwire.Decode, so a number is a json.Number.
func headerMatches(headers []string, value any) bool {
	if value == nil {
		return len(headers) == 0
	}
	if len(headers) != 1 || strings.ContainsFunc(headers[0], notHeaderSafe) {
		return false
	}
	headerValue, ok := mcpwire.DecodeHeaderValue(headers[0])
	if !ok {
		return false
	}
	switch value := value.(type) {
	case string:
		return headerValue == value
	case bool:
		return headerValue == strconv.FormatBool(value)
	case json.Number:
		// 42 and 42.0 are the same value.
		headerNumber, headerErr := strconv.ParseFloat(headerValue, 64)
		argNumber, argErr := strconv.ParseFloat(value.String(), 64)
		return headerErr == nil && argErr == nil && headerNumber == argNumber &&
			-maxSafeInteger <= headerNumber && headerNumber <= maxSafeInteger
	}
	return false
}

// notHeaderSafe reports whether a client must encode a value with r in Base64.
func notHeaderSafe(r rune) bool {
	return r != '\t' && (r < ' ' || r > '~')
}
