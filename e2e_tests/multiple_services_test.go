//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/nexus-mcp/inbound"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
	"github.com/temporalio/nexus-connector-mcp/e2e_tests/harness"
)

// TestMultipleServices serves the contract service of the Go handler and the
// upstream service of the Go proxy from one connector. The services use
// different endpoints. tools/list merges the tools of both services, and each
// call goes to the service of the tool.
func TestMultipleServices(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	handler, err := env.Handler("go")
	require.NoError(t, err)
	proxy, err := env.Proxy("go")
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{
		Services: []inbound.Service{
			{Name: contract.Service, Endpoint: handler},
			{Name: harness.UpstreamService, Endpoint: proxy},
		},
		ReturnTaskAfter: inbound.NeverReturnTask,
	})
	require.NoError(t, err)
	session, err := harness.ConnectMCP(ctx, url)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	listed, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	names := make([]string, 0, len(listed.Tools))
	for _, tool := range listed.Tools {
		names = append(names, tool.Name)
	}
	require.Contains(t, names, contract.SyncEcho)
	require.Contains(t, names, gofixtures.UpstreamEcho)

	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: contract.SyncEcho, Arguments: contract.Input{Message: "to handler"}})
	require.NoError(t, err)
	require.False(t, result.IsError, "tool error: %s", contentText(result))
	require.Equal(t, contract.Expected(contract.SyncEcho, "to handler"), structured(t, result))

	result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: gofixtures.UpstreamEcho, Arguments: contract.Input{Message: "to proxy"}})
	require.NoError(t, err)
	require.False(t, result.IsError, "tool error: %s", contentText(result))
	require.Equal(t, contract.Output{Message: "to proxy", Kind: gofixtures.KindUpstream}, structured(t, result))
}

// TestMultipleServicesWithInvalidList adds a service whose tool list is
// invalid. tools/list fails and names that service. Each tool call reads the
// merged list, so calls to the valid service also fail.
func TestMultipleServicesWithInvalidList(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ service, message string }{
		{gofixtures.DuplicateToolsService, `returned tool "twice" more than once`},
		{gofixtures.ReservedToolsService, `returned the reserved tool name "list_tools"`},
		{gofixtures.BlankToolsService, "returned a tool without a name"},
	} {
		t.Run(test.service, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
			defer cancel()

			handler, err := env.Handler("go")
			require.NoError(t, err)
			lists, _, err := env.ToolListsHandlers()
			require.NoError(t, err)
			url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{
				{Name: contract.Service, Endpoint: handler},
				{Name: test.service, Endpoint: lists},
			}})
			require.NoError(t, err)
			session, err := harness.ConnectMCP(ctx, url)
			require.NoError(t, err)
			defer func() { _ = session.Close() }()

			message := `service "` + test.service + `" ` + test.message
			_, err = session.ListTools(ctx, nil)
			require.ErrorContains(t, err, message)
			_, err = session.CallTool(ctx, &mcp.CallToolParams{Name: contract.SyncEcho, Arguments: contract.Input{Message: "x"}})
			require.ErrorContains(t, err, message)
		})
	}
}

// TestServesNameThatBreaksMCPRules serves the tool "my tool" next to the
// contract service. MCP tool names should not have spaces. As in the MCP SDK,
// the connector still lists the tool, and the tool can be called.
func TestServesNameThatBreaksMCPRules(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	handler, err := env.Handler("go")
	require.NoError(t, err)
	lists, _, err := env.ToolListsHandlers()
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{Services: []inbound.Service{
		{Name: contract.Service, Endpoint: handler},
		{Name: gofixtures.InvalidNameToolsService, Endpoint: lists},
	}})
	require.NoError(t, err)
	session, err := harness.ConnectMCP(ctx, url)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	listed, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	names := make([]string, 0, len(listed.Tools))
	for _, tool := range listed.Tools {
		names = append(names, tool.Name)
	}
	require.Contains(t, names, contract.SyncEcho)
	require.Contains(t, names, gofixtures.InvalidNameTool)

	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: gofixtures.InvalidNameTool, Arguments: contract.Input{Message: "spaced"}})
	require.NoError(t, err)
	require.False(t, result.IsError, "tool error: %s", contentText(result))
	require.Equal(t, contract.Output{Message: "spaced", Kind: contract.KindSync}, structured(t, result))
}

// TestPrefixMakesReservedName serves the tool "tools" of the service "list"
// with PrefixToolNames. The tool is listed and called as "list_tools", the
// name of the reserved operation, and the call runs the operation "tools".
func TestPrefixMakesReservedName(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	lists, _, err := env.ToolListsHandlers()
	require.NoError(t, err)
	url, err := env.Connector(harness.ConnectorOptions{
		Services:        []inbound.Service{{Name: gofixtures.ListService, Endpoint: lists}},
		PrefixToolNames: true,
	})
	require.NoError(t, err)
	session, err := harness.ConnectMCP(ctx, url)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	name := gofixtures.ListService + "_" + gofixtures.ListTool
	listed, err := session.ListTools(ctx, nil)
	require.NoError(t, err)
	require.Len(t, listed.Tools, 1)
	require.Equal(t, name, listed.Tools[0].Name)

	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: contract.Input{Message: "prefixed"}})
	require.NoError(t, err)
	require.False(t, result.IsError, "tool error: %s", contentText(result))
	require.Equal(t, contract.Output{Message: "prefixed", Kind: contract.KindSync}, structured(t, result))
}

// TestServiceNameThatCanStartToolNames starts connectors with a service name
// that tool names cannot have. With PrefixToolNames or with more than one
// service, the name can start tool names, and the connector does not start.
// With one service and no prefix, it starts.
func TestServiceNameThatCanStartToolNames(t *testing.T) {
	t.Parallel()

	handler, err := env.Handler("go")
	require.NoError(t, err)
	billing := inbound.Service{Name: "billing/v1", Endpoint: handler}
	contractService := inbound.Service{Name: contract.Service, Endpoint: handler}

	_, err = env.Connector(harness.ConnectorOptions{Services: []inbound.Service{billing}, PrefixToolNames: true})
	require.ErrorContains(t, err, `Options.Services[0] has the name "billing/v1" with the character '/'`)
	_, err = env.Connector(harness.ConnectorOptions{Services: []inbound.Service{contractService, billing}})
	require.ErrorContains(t, err, `Options.Services[1] has the name "billing/v1" with the character '/'`)
	_, err = env.Connector(harness.ConnectorOptions{Services: []inbound.Service{billing}})
	require.NoError(t, err)
}

// uncomparableError is an error value that Go cannot compare, because it
// holds a slice.
type uncomparableError struct{ reasons []string }

func (e uncomparableError) Error() string { return strings.Join(e.reasons, ", ") }

// TestListCancelledWithUncomparableCause cancels a tools/list request in HTTP
// middleware while the list_tools of one service runs. The cause of the
// cancel is an error value that Go cannot compare. The connector returns an
// error and does not panic. The MCP SDK runs each request handler in its own
// goroutine with no recover, so a panic exits the test binary.
func TestListCancelledWithUncomparableCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), callTimeout)
	defer cancel()

	handler, err := env.Handler("go")
	require.NoError(t, err)
	_, slow, err := env.ToolListsHandlers()
	require.NoError(t, err)
	server, err := inbound.NewServer(inbound.Options{
		Client: env.Client,
		Services: []inbound.Service{
			{Name: contract.Service, Endpoint: handler},
			{Name: gofixtures.SlowToolsService, Endpoint: slow},
		},
		// A cached read does not use the request context.
		ToolListTTL: inbound.NeverCacheTools,
	})
	require.NoError(t, err)
	mcpHandler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true},
	)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCtx, cancelReq := context.WithCancelCause(r.Context())
		defer cancelReq(nil)
		// A request that ends earlier, such as initialize, stops the timer.
		timer := time.AfterFunc(time.Second, func() {
			cancelReq(uncomparableError{reasons: []string{"cancelled by middleware"}})
		})
		defer timer.Stop()
		mcpHandler.ServeHTTP(w, r.WithContext(reqCtx))
	}))
	defer func() {
		httpServer.CloseClientConnections()
		httpServer.Close()
	}()

	session, err := harness.ConnectMCP(ctx, httpServer.URL)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()
	start := time.Now()
	_, err = session.ListTools(ctx, nil)
	require.Error(t, err)
	require.Less(t, time.Since(start), gofixtures.SlowToolsDelay)
}
