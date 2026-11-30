package inbound

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
	"go.temporal.io/nexus-mcp/internal/wire"
)

// svcB is the second service of the tests with more than one service.
var svcB = Service{Name: "svc-b", Endpoint: "ep-b"}

// twoServices returns a connector for svcA and svcB. svcA lists toolsA and
// svcB lists toolsB.
func twoServices(fake *fakeClient, opts Options, toolsA, toolsB string) *connector {
	fake.toolLists = map[string]string{svcA.Name: toolsA, svcB.Name: toolsB}
	opts.Services = []Service{svcA, svcB}
	return newConnector(fake, opts)
}

// requireStartedOn requires that the last started operation is operation on
// service s, with an ID that starts with idPrefix.
func requireStartedOn(t *testing.T, fake *fakeClient, idPrefix string, s Service, operation string) {
	t.Helper()
	fake.mu.Lock()
	defer fake.mu.Unlock()
	last := fake.starts[len(fake.starts)-1]
	require.Equal(t, operation, last.Summary)
	require.True(t, strings.HasPrefix(last.ID, strings.Join([]string{idPrefix, s.Name, s.Endpoint, operation}, "-")+"-"), last.ID)
	require.Equal(t, client.NexusClientOptions{Service: s.Name, Endpoint: s.Endpoint}, fake.operations[last.ID].route)
}

func requireRPCError(t *testing.T, err error, code int64, message string) {
	t.Helper()
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.EqualValues(t, code, rpcErr.Code)
	require.Contains(t, rpcErr.Message, message)
}

func TestListToolsMergesServicesInOrder(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	c := twoServices(fake, Options{}, tools("lookup", "slow"), tools("weather"))
	require.Equal(t, []string{"lookup", "slow", "weather"}, listedNames(t, c))
	require.ElementsMatch(t, []client.NexusClientOptions{
		{Service: svcA.Name, Endpoint: svcA.Endpoint},
		{Service: svcB.Name, Endpoint: svcB.Endpoint},
	}, fake.nexusClients)
}

func TestListToolsPrefixesConflictingNames(t *testing.T) {
	t.Parallel()

	var logs strings.Builder
	c := twoServices(newFakeClient(), Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))},
		tools("lookup", "slow"), tools("lookup", "weather"))
	require.Equal(t, []string{"svc-a_lookup", "slow", "svc-b_lookup", "weather"}, listedNames(t, c))
	require.Contains(t, logs.String(), `level=WARN msg="more than one service lists the tool; the tool names get the service prefix" tool=lookup services="[svc-a svc-b]"`)

	// tools/call also reads the list, but it does not log the conflict.
	logs.Reset()
	_, err := call(t.Context(), c, "svc-a_lookup", "")
	require.NoError(t, err)
	require.Empty(t, logs.String())
}

func TestListToolsWithPrefixToolNames(t *testing.T) {
	t.Parallel()

	one := newConnector(newFakeClient(), Options{PrefixToolNames: true})
	require.Equal(t, []string{"svc-a_lookup", "svc-a_slow", "svc-a_fails"}, listedNames(t, one))

	two := twoServices(newFakeClient(), Options{PrefixToolNames: true}, tools("lookup"), tools("weather"))
	require.Equal(t, []string{"svc-a_lookup", "svc-b_weather"}, listedNames(t, two))
}

func TestListToolsFailsWhenOneServiceFails(t *testing.T) {
	t.Parallel()

	c := twoServices(newFakeClient(), Options{}, tools("lookup"), `not json`)
	_, err := c.listTools(t.Context(), testPrefix)
	requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-b"`)

	// The failure of svc-b cancels the list_tools call of svc-a, which runs
	// until its context ends. Without the cancel, the call of svc-a would end
	// with the deadline of ctx, and its error would come first.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c = twoServices(newFakeClient(), Options{}, blockedList, `not json`)
	_, err = c.listTools(ctx, testPrefix)
	requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-b"`)
	require.NoError(t, ctx.Err())
}

// uncomparableError is an error value that Go cannot compare, because it
// holds a slice.
type uncomparableError struct{ reasons []string }

func (e uncomparableError) Error() string { return strings.Join(e.reasons, ", ") }

func TestListToolsWithUncomparableCancelCause(t *testing.T) {
	t.Parallel()

	// The caller cancels while svc-b blocks. The cause of the caller context
	// is an error value that Go cannot compare.
	ctx, cancel := context.WithCancelCause(t.Context())
	time.AfterFunc(50*time.Millisecond, func() { cancel(uncomparableError{reasons: []string{"client went away"}}) })
	c := twoServices(newFakeClient(), Options{}, tools("lookup"), blockedList)
	require.NotPanics(t, func() {
		_, err := c.listTools(ctx, testPrefix)
		requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-b"`)
	})
}

func TestListToolsRejectsReservedToolNames(t *testing.T) {
	t.Parallel()

	one := newConnector(newFakeClient(), Options{})
	one.opts.Client.(*fakeClient).toolList = tools("lookup", "list_tools")
	_, err := one.listTools(t.Context(), testPrefix)
	requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-a" returned the reserved tool name "list_tools"`)

	// With the prefix, the tool would be listed as "svc-b_list_tools".
	two := twoServices(newFakeClient(), Options{PrefixToolNames: true}, tools("lookup"), tools("list_tools"))
	_, err = two.listTools(t.Context(), testPrefix)
	requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-b" returned the reserved tool name "list_tools"`)
}

func TestListToolsServesNamesThatBreakMCPRules(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", 123)
	for _, test := range []struct {
		name            string
		prefixToolNames bool
		tool, listed    string
		reason          string
	}{
		{"character", false, "my tool", "my tool", "the name has the character ' '"},
		{"length", false, strings.Repeat("x", 129), strings.Repeat("x", 129), "the name has more than 128 characters"},
		// The tool name is valid alone. The prefix makes it 129 characters.
		{"length with prefix", true, long, "svc-a_" + long, "the name has more than 128 characters"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			var logs strings.Builder
			fake := newFakeClient()
			fake.toolList = tools(test.tool, "lookup")
			fake.results[test.tool] = `{"ok":true}`
			c := newConnector(fake, Options{
				PrefixToolNames: test.prefixToolNames,
				Logger:          slog.New(slog.NewTextHandler(&logs, nil)),
			})
			require.Contains(t, listedNames(t, c), test.listed)
			require.Contains(t, logs.String(), `level=WARN msg="the tool name breaks the MCP tool name rules; the connector still serves the tool"`)
			require.Contains(t, logs.String(), test.reason)

			// The tool can be called, and the call does not log the warning.
			logs.Reset()
			result, err := call(t.Context(), c, test.listed, "")
			require.NoError(t, err)
			require.JSONEq(t, `{"ok":true}`, string(mustJSON(t, result)))
			require.Empty(t, logs.String())
		})
	}

	// A name of 128 characters is valid.
	var logs strings.Builder
	fake := newFakeClient()
	fake.toolList = tools(strings.Repeat("x", 122))
	c := newConnector(fake, Options{PrefixToolNames: true, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	require.Len(t, listedNames(t, c)[0], 128)
	require.Empty(t, logs.String())
}

func TestListToolsWarnsOncePerName(t *testing.T) {
	t.Parallel()

	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c := twoServices(newFakeClient(), Options{Logger: logger}, tools("lookup", "my tool"), tools("lookup"))
	conflict := `msg="more than one service lists the tool; the tool names get the service prefix" tool=lookup`
	invalid := `msg="the tool name breaks the MCP tool name rules; the connector still serves the tool" tool="my tool" service=svc-a`

	listedNames(t, c)
	require.Contains(t, logs.String(), "level=WARN "+conflict)
	require.Contains(t, logs.String(), "level=WARN "+invalid)

	// The second tools/list logs the same warnings at debug level.
	logs.Reset()
	listedNames(t, c)
	require.NotContains(t, logs.String(), "level=WARN")
	require.Contains(t, logs.String(), "level=DEBUG "+conflict)
	require.Contains(t, logs.String(), "level=DEBUG "+invalid)

	// A conflict with another set of services is a new warning.
	c.opts.Client.(*fakeClient).toolLists[svcB.Name] = tools("lookup", "my tool")
	logs.Reset()
	listedNames(t, c)
	require.Contains(t, logs.String(), `level=WARN msg="more than one service lists the tool; the tool names get the service prefix" tool="my tool"`)
	require.NotContains(t, logs.String(), "level=WARN "+conflict)
}

func TestListToolsRejectsNamesThatStayInConflict(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, toolsA, toolsB, message string
	}{
		// svc-b's "x" becomes "svc-b_x", which svc-a also lists.
		{"two services", tools("x", "svc-b_x"), tools("x"), `tool "svc-b_x" of service "svc-a" and tool "x" of service "svc-b" both get the name "svc-b_x"`},
		// svc-a's "x" becomes "svc-a_x", which svc-a also lists.
		{"one service", tools("x", "svc-a_x"), tools("x"), `tool "x" of service "svc-a" and tool "svc-a_x" of service "svc-a" both get the name "svc-a_x"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			c := twoServices(newFakeClient(), Options{}, test.toolsA, test.toolsB)
			_, err := c.listTools(t.Context(), testPrefix)
			requireRPCError(t, err, jsonrpc.CodeInternalError, test.message)
		})
	}
}

func TestCallToolRoutesToTheServiceOfTheTool(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.results["weather"] = `{"sky":"clear"}`
	c := twoServices(fake, Options{}, tools("lookup"), tools("lookup", "weather"))

	result, err := call(t.Context(), c, "weather", "")
	require.NoError(t, err)
	require.JSONEq(t, `{"sky":"clear"}`, string(mustJSON(t, result)))
	requireStartedOn(t, fake, testPrefix, svcB, "weather")

	// A prefixed name starts the operation with the name that the service
	// lists.
	_, err = call(t.Context(), c, "svc-a_lookup", "")
	require.NoError(t, err)
	requireStartedOn(t, fake, testPrefix, svcA, "lookup")

	// A name that the merged list does not have is an unknown tool. That
	// includes the name before the prefix.
	for _, name := range []string{"lookup", "missing", "svc-a_list_tools"} {
		_, err = call(t.Context(), c, name, "")
		requireRPCError(t, err, jsonrpc.CodeInvalidParams, "unknown tool")
	}
}

func TestCallToolWithOneServiceAndPrefix(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	c := newConnector(fake, Options{PrefixToolNames: true})
	_, err := call(t.Context(), c, "svc-a_lookup", "")
	require.NoError(t, err)
	requireStartedOn(t, fake, testPrefix, svcA, "lookup")

	_, err = call(t.Context(), c, "lookup", "")
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown tool "lookup"`)
}

func TestCallToolWithReservedNameAfterPrefix(t *testing.T) {
	t.Parallel()

	// Each tool gets the name of a reserved operation, such as "list_tools"
	// for the tool "tools" of the service "list".
	for _, test := range []struct{ service, tool string }{
		{"list", "tools"},
		{"get", "input_requests"},
		{"provide", "input"},
	} {
		t.Run(test.service, func(t *testing.T) {
			t.Parallel()

			s := Service{Name: test.service, Endpoint: "ep-" + test.service}
			fake := newFakeClient()
			fake.toolLists = map[string]string{s.Name: tools(test.tool)}
			fake.results[test.tool] = `{"ok":true}`
			c := newConnector(fake, Options{Services: []Service{s}, PrefixToolNames: true})
			name := test.service + "_" + test.tool
			require.Equal(t, []string{name}, listedNames(t, c))

			result, err := call(t.Context(), c, name, "")
			require.NoError(t, err)
			require.JSONEq(t, `{"ok":true}`, string(mustJSON(t, result)))
			requireStartedOn(t, fake, testPrefix, s, test.tool)
		})
	}
}

func TestCallToolReturnsTaskWithMultipleServices(t *testing.T) {
	t.Parallel()

	// ReturnTaskAfter is 0, so the call returns a task after the start.
	fake := newFakeClient()
	c := twoServices(fake, Options{}, tools("lookup"), tools("weather"))
	result, err := callWithMeta(t.Context(), c, "weather", tasksMeta())
	require.NoError(t, err)
	created, ok := result.(*mcpwire.CreateTaskResult)
	require.True(t, ok, "result: %#v", result)
	requireStartedOn(t, fake, testPrefix, svcB, "weather")
	require.Equal(t, fake.starts[len(fake.starts)-1].ID, created.TaskID)
}

func TestCallToolFailsWhenTheToolListFails(t *testing.T) {
	t.Parallel()

	c := twoServices(newFakeClient(), Options{}, tools("lookup"), `not json`)
	_, err := call(t.Context(), c, "lookup", "")
	requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-b"`)
}

func TestTaskInputUsesTheServiceOfTheTask(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.results[wire.GetInputRequestsOperation] = `{"inputRequests":{"elicitation-1":{"method":"elicitation/create","params":{"message":"name?"}}}}`
	fake.results[wire.ProvideInputOperation] = `null`
	c := twoServices(fake, Options{}, tools("lookup"), tools("asks"))

	result, err := callWithMeta(t.Context(), c, "asks", tasksMeta())
	require.NoError(t, err)
	id := result.(*mcpwire.CreateTaskResult).TaskID

	got, err := c.getTask(t.Context(), id, formCaps)
	require.NoError(t, err)
	require.Equal(t, mcpwire.TaskInputRequired, got.Status)
	requireStartedOn(t, fake, inputIDPrefix, svcB, wire.GetInputRequestsOperation)

	_, err = c.updateTask(t.Context(), &mcpwire.UpdateTaskParams{
		TaskID:         id,
		InputResponses: mcp.InputResponseMap{"elicitation-1": &mcp.ElicitResult{Action: "accept"}},
	})
	require.NoError(t, err)
	requireStartedOn(t, fake, inputIDPrefix, svcB, wire.ProvideInputOperation)

	// A connector without a route to the service of the task reads no input
	// requests and does not accept input.
	other := newConnector(fake, Options{})
	got, err = other.getTask(t.Context(), id, formCaps)
	require.NoError(t, err)
	require.Equal(t, mcpwire.TaskWorking, got.Status)
	_, err = other.updateTask(t.Context(), &mcpwire.UpdateTaskParams{
		TaskID:         id,
		InputResponses: mcp.InputResponseMap{"elicitation-1": &mcp.ElicitResult{Action: "accept"}},
	})
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, `the connector has no route to service "svc-b" at endpoint "ep-b"`)
}

// mustJSON returns the structured content of a tool result as JSON.
func mustJSON(t *testing.T, result any) []byte {
	t.Helper()
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	var decoded struct {
		StructuredContent json.RawMessage `json:"structuredContent"`
	}
	require.NoError(t, json.Unmarshal(raw, &decoded))
	return decoded.StructuredContent
}
