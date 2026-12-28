package nexusmcp_test

import (
	"context"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"

	"go.temporal.io/nexus-mcp/nexusmcp"
)

func TestToolResultEncoding(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		result nexusmcp.ToolResult
		want   string
	}{
		"image": {
			nexusmcp.ToolResult{Content: []mcp.Content{&mcp.ImageContent{MIMEType: "image/png", Data: []byte("png")}}},
			`{"_meta":{"io.temporal/resultFormat":"mcp"},"content":[{"type":"image","mimeType":"image/png","data":"cG5n"}]}`,
		},
		"error with structured content and _meta": {
			nexusmcp.ToolResult{
				Meta:              mcp.Meta{"example.com/id": "1"},
				Content:           []mcp.Content{&mcp.TextContent{Text: "no stock"}},
				StructuredContent: map[string]any{"code": "no_stock"},
				IsError:           true,
			},
			`{"_meta":{"io.temporal/resultFormat":"mcp","example.com/id":"1"},"content":[{"type":"text","text":"no stock"}],"structuredContent":{"code":"no_stock"},"isError":true}`,
		},
		"no content": {
			nexusmcp.ToolResult{},
			`{"_meta":{"io.temporal/resultFormat":"mcp"},"content":[]}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			meta := len(test.result.Meta)
			// A Workflow can return a value or a pointer.
			for _, value := range []any{test.result, &test.result} {
				payload, err := converter.GetDefaultDataConverter().ToPayload(value)
				require.NoError(t, err)
				require.JSONEq(t, test.want, string(payload.GetData()))

				// A typed caller gets the result without the format key.
				var decoded nexusmcp.ToolResult
				require.NoError(t, converter.GetDefaultDataConverter().FromPayload(payload, &decoded))
				require.Equal(t, test.result.Meta, decoded.Meta)
				require.Equal(t, test.result.IsError, decoded.IsError)
				require.Len(t, decoded.Content, len(test.result.Content))
			}
			// Encoding does not change the _meta of the author.
			require.Len(t, test.result.Meta, meta)
		})
	}
}

func TestToolResultCannotAskForInput(t *testing.T) {
	t.Parallel()

	for name, result := range map[string]nexusmcp.ToolResult{
		"InputRequests": {InputRequests: mcp.InputRequestMap{"name": &mcp.ElicitParams{Message: "Name?"}}},
		"RequestState":  {RequestState: "state"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := converter.GetDefaultDataConverter().ToPayload(result)
			require.ErrorContains(t, err, "cannot ask the client for input")
		})
	}
}

// newResultTool returns a tool with the output type O.
func newResultTool[O any](name string) nexusmcp.MarkedTool {
	return nexusmcp.Tool(nexus.NewSyncOperation(name, func(context.Context, lookupInput, nexus.StartOperationOptions) (O, error) {
		var out O
		return out, nil
	}), nexusmcp.ToolOptions{})
}

func TestToolResultHasNoOutputSchema(t *testing.T) {
	t.Parallel()

	svc := nexus.NewService("results")
	require.NoError(t, nexusmcp.Register(svc, newResultTool[nexusmcp.ToolResult]("value"), newResultTool[*nexusmcp.ToolResult]("pointer")))
	tools := listTools(t, svc)
	require.Len(t, tools, 2)
	for name, tool := range tools {
		require.NotContains(t, tool, "outputSchema", name)
	}
}

// TestRegisterRejectsCallToolResult checks the output types that would reach the
// client as JSON text, because they have no format key.
func TestRegisterRejectsCallToolResult(t *testing.T) {
	t.Parallel()

	for name, tool := range map[string]nexusmcp.MarkedTool{
		"value":   newResultTool[mcp.CallToolResult]("value"),
		"pointer": newResultTool[*mcp.CallToolResult]("pointer"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.ErrorContains(t, nexusmcp.Register(nexus.NewService("results"), tool), "return nexusmcp.ToolResult")
		})
	}
}
