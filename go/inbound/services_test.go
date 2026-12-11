package inbound

import (
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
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
// service s.
func requireStartedOn(t *testing.T, fake *fakeClient, s Service, operation string) {
	t.Helper()
	fake.mu.Lock()
	defer fake.mu.Unlock()
	last := fake.starts[len(fake.starts)-1]
	require.Equal(t, operation, last.Summary)
	require.Contains(t, last.ID, "-"+strings.Join([]string{s.Name, s.Endpoint, operation}, "-")+"-")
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
}

func TestListToolsRejectsNamesThatStayInConflict(t *testing.T) {
	t.Parallel()

	// svc-b's "x" becomes "svc-b_x", which svc-a also lists.
	c := twoServices(newFakeClient(), Options{}, tools("x", "svc-b_x"), tools("x"))
	_, err := c.listTools(t.Context(), testPrefix)
	requireRPCError(t, err, jsonrpc.CodeInternalError, `tool name "svc-b_x" is used by services "svc-a" and "svc-b"`)
}

func TestCallToolRoutesToTheServiceOfTheTool(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.results["weather"] = `{"sky":"clear"}`
	c := twoServices(fake, Options{}, tools("lookup"), tools("lookup", "weather"))

	result, err := call(t.Context(), c, "weather", "")
	require.NoError(t, err)
	require.JSONEq(t, `{"sky":"clear"}`, string(mustJSON(t, result)))
	requireStartedOn(t, fake, svcB, "weather")

	// A prefixed name starts the operation with the name that the service
	// lists.
	_, err = call(t.Context(), c, "svc-a_lookup", "")
	require.NoError(t, err)
	requireStartedOn(t, fake, svcA, "lookup")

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
	requireStartedOn(t, fake, svcA, "lookup")

	_, err = call(t.Context(), c, "lookup", "")
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown tool "lookup"`)
}

func TestCallToolFailsWhenTheToolListFails(t *testing.T) {
	t.Parallel()

	c := twoServices(newFakeClient(), Options{}, tools("lookup"), `not json`)
	_, err := call(t.Context(), c, "lookup", "")
	requireRPCError(t, err, jsonrpc.CodeInternalError, `service "svc-b"`)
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
