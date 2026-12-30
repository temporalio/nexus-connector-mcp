package wire

import (
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
)

func sizedTool(name string, size int) *mcp.Tool {
	return &mcp.Tool{Name: name, Description: strings.Repeat("x", size)}
}

func TestListToolsPage(t *testing.T) {
	t.Parallel()

	const half = maxPageBytes / 2
	for name, test := range map[string]struct {
		tools []*mcp.Tool
		pages [][]string
	}{
		"no tools":       {nil, [][]string{nil}},
		"one page":       {[]*mcp.Tool{sizedTool("b", 1), sizedTool("a", 1)}, [][]string{{"b", "a"}}},
		"many pages":     {[]*mcp.Tool{sizedTool("c", half), sizedTool("a", half-1000), sizedTool("b", half)}, [][]string{{"c", "a"}, {"b"}}},
		"large tools":    {[]*mcp.Tool{sizedTool("a", 2*half), sizedTool("b", 2*half)}, [][]string{{"a"}, {"b"}}},
		"small, large":   {[]*mcp.Tool{sizedTool("a", 1), sizedTool("b", 2*half)}, [][]string{{"a"}, {"b"}}},
		"one large tool": {[]*mcp.Tool{sizedTool("a", 2*half)}, [][]string{{"a"}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var input *ListToolsInput
			for i, want := range test.pages {
				page, nextCursor, err := ListToolsPage(test.tools, input)
				require.NoError(t, err)
				var names []string
				for _, tool := range page {
					names = append(names, tool.Name)
				}
				require.Equal(t, want, names)
				require.Equal(t, i == len(test.pages)-1, nextCursor == "")
				input = &ListToolsInput{Cursor: &nextCursor}
			}
		})
	}
}

func TestListToolsPageRejectsUnknownCursor(t *testing.T) {
	t.Parallel()

	for _, cursor := range []string{"b", ""} {
		_, _, err := ListToolsPage([]*mcp.Tool{sizedTool("a", 1)}, &ListToolsInput{Cursor: &cursor})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
	}
}
