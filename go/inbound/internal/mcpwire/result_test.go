package mcpwire_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/temporalio/nexus-connector-mcp/go/inbound/internal/mcpwire"
	"github.com/temporalio/nexus-connector-mcp/go/internal/wire"
)

func TestResultKeepsLargeIntegers(t *testing.T) {
	t.Parallel()

	for _, raw := range []string{
		`{"id":9007199254740993,"nested":[9007199254740993]}`,
		`{"content":[{"type":"text","text":"kept"}],"structuredContent":{"id":9007199254740993},"isError":true,"_meta":{"io.temporal/resultFormat":"mcp"}}`,
	} {
		var value any
		require.NoError(t, mcpwire.Decode([]byte(raw), &value))
		result, err := mcpwire.Result(value)
		require.NoError(t, err)
		encoded, err := json.Marshal(result)
		require.NoError(t, err)
		require.Contains(t, string(encoded), `9007199254740993`)
		if result.IsError {
			require.Equal(t, "kept", result.Content[0].(*mcp.TextContent).Text)
		}
	}
}

func TestResultMapsValueKinds(t *testing.T) {
	t.Parallel()

	text, err := mcpwire.Result("hello")
	require.NoError(t, err)
	require.Equal(t, "hello", text.Content[0].(*mcp.TextContent).Text)
	require.Nil(t, text.StructuredContent)

	object, err := mcpwire.Result(map[string]any{"a": json.Number("1")})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"a": json.Number("1")}, object.StructuredContent)

	list, err := mcpwire.Result([]any{json.Number("1"), "b"})
	require.NoError(t, err)
	require.Equal(t, `[1,"b"]`, list.Content[0].(*mcp.TextContent).Text)

	empty, err := mcpwire.Result(nil)
	require.NoError(t, err)
	require.Equal(t, "", empty.Content[0].(*mcp.TextContent).Text)
}

func TestMCPResultKeepsContentMetaAndErrorFlag(t *testing.T) {
	t.Parallel()

	result, err := mcpwire.Result(map[string]any{
		"content": []any{map[string]any{"type": "image", "data": "", "mimeType": "image/png"}},
		"isError": true,
		"_meta":   map[string]any{"trace": "id", wire.ResultFormatKey: wire.ResultFormatMCP},
	})
	require.NoError(t, err)
	require.True(t, result.IsError)
	require.IsType(t, &mcp.ImageContent{}, result.Content[0])
	// The connector removes the result format key. Other _meta keys stay.
	require.Equal(t, mcp.Meta{"trace": "id"}, result.Meta)

	result, err = mcpwire.Result(map[string]any{
		"content": []any{},
		"_meta":   map[string]any{wire.ResultFormatKey: wire.ResultFormatMCP},
	})
	require.NoError(t, err)
	require.Empty(t, result.Meta)
}

func TestInvalidMCPResultFails(t *testing.T) {
	t.Parallel()

	_, err := mcpwire.Result(map[string]any{
		"content": json.Number("5"),
		"_meta":   map[string]any{wire.ResultFormatKey: wire.ResultFormatMCP},
	})
	require.ErrorContains(t, err, "decode MCP result")
}

func TestResultWithoutFormatKeyIsData(t *testing.T) {
	t.Parallel()

	value := map[string]any{"content": []any{}, "_meta": map[string]any{"trace": "id"}}
	result, err := mcpwire.Result(value)
	require.NoError(t, err)
	require.Equal(t, value, result.StructuredContent)
}

func TestDecodeRejectsTrailingData(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ raw, message string }{
		{`{} {}`, `found more data after offset 2 in "{} {}"`},
		{`{} trailing`, `found more data after offset 2 in "{} trailing"`},
		{`{"id":`, `in "{\"id\":"`},
		{`{"id":x}`, `at offset 7 in "{\"id\":x}"`},
	} {
		var value any
		require.ErrorContains(t, mcpwire.Decode([]byte(test.raw), &value), test.message, test.raw)
	}
}

func TestDecodeErrorCutsLongInput(t *testing.T) {
	t.Parallel()

	var value map[string]any
	err := mcpwire.Decode([]byte(`[`+strings.Repeat("1,", 500)+`1]`), &value)
	require.ErrorContains(t, err, `in "[`+strings.Repeat("1,", 99)+`1"`)
}

func TestErrorSetsIsError(t *testing.T) {
	t.Parallel()

	result := mcpwire.Error("boom")
	require.True(t, result.IsError)
	require.Equal(t, "boom", result.Content[0].(*mcp.TextContent).Text)
}
