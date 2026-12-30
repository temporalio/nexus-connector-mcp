package inbound

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"go.temporal.io/nexus-mcp/internal/wire"
)

// page returns a list_tools result with a cursor.
func page(nextCursor string, names ...string) string {
	list := tools(names...)
	return fmt.Sprintf(`%s,"nextCursor":%q}`, list[:len(list)-1], nextCursor)
}

func TestListToolsReadsAllPagesOfAService(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.toolList = page("slow", "lookup", "slow")
	// An empty string is a valid cursor.
	fake.toolPages = map[string]string{"slow": page("", "b"), "": tools("a")}
	c := newConnector(fake, Options{})
	require.Equal(t, []string{"lookup", "slow", "b", "a"}, listedNames(t, c))
	// The first page needs no input.
	require.Equal(t, []any{nil, wire.ListToolsInput{Cursor: new("slow")}, wire.ListToolsInput{Cursor: new("")}}, fake.inputs)
}

func TestListToolsRejectsInvalidPages(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		next    string
		message string
	}{
		"repeated cursor":        {page("p2", "slow"), `service "svc-a" returned cursor "p2" more than once`},
		"tool name on two pages": {tools("lookup"), `more than once`},
		"bad second page":        {`not json`, `service "svc-a"`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake := newFakeClient()
			fake.toolList = page("p2", "lookup")
			fake.toolPages = map[string]string{"p2": test.next}
			_, err := newConnector(fake, Options{}).listTools(t.Context(), testPrefix, "")
			requireRPCError(t, err, jsonrpc.CodeInternalError, test.message)
		})
	}
}

// connectClient connects an MCP client to a server for c.
func connectClient(t *testing.T, c *connector) *mcp.ClientSession {
	t.Helper()
	server, err := newServer(c)
	require.NoError(t, err)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = serverSession.Close() })
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	session, err := client.Connect(t.Context(), clientTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func TestLaterPagesDoNotWaitForASlowRead(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() { fake.blockToolList = true })
		time.Sleep(2 * maxPagesAge)
		// The first page and a page of an old listing wait for the read. The
		// pages after them use the same list.
		for _, test := range []struct {
			cursor string
			wait   time.Duration
		}{{"lookup", readWait}, {"slow", 0}, {"", readWait}, {"lookup", 0}} {
			start := time.Now()
			result, err := c.listTools(t.Context(), testPrefix, test.cursor)
			require.NoError(t, err)
			require.NotEmpty(t, result.Tools)
			require.Equal(t, test.wait, time.Since(start), test.cursor)
		}
		// Wait for the read to end.
		time.Sleep(listToolsTimeout)
	})
}

func TestListToolsReturnsPagesToMCPClients(t *testing.T) {
	t.Parallel()

	// Two of these tools are larger than one page.
	names := []string{"c", "a", "b"}
	list := &mcp.ListToolsResult{}
	for _, name := range names {
		list.Tools = append(list.Tools, &mcp.Tool{Name: name, Description: strings.Repeat("x", 300<<10), InputSchema: map[string]any{"type": "object"}})
	}
	raw, err := json.Marshal(list)
	require.NoError(t, err)
	fake := newFakeClient()
	fake.toolList = string(raw)
	session := connectClient(t, newConnector(fake, Options{}))

	params := &mcp.ListToolsParams{}
	for i, name := range names {
		result, err := session.ListTools(t.Context(), params)
		require.NoError(t, err)
		require.Len(t, result.Tools, 1)
		require.Equal(t, name, result.Tools[0].Name)
		require.Equal(t, i == len(names)-1, result.NextCursor == "")
		params.Cursor = result.NextCursor
	}
	// All pages come from one read of the service.
	require.Equal(t, 1, fake.listReads())

	_, err = session.ListTools(t.Context(), &mcp.ListToolsParams{Cursor: "missing"})
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, `invalid cursor "missing"`)
}
