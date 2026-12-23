package inbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"go.temporal.io/nexus-mcp/internal/wire"
)

// fakeClient runs Nexus operations in memory.
//   - list_tools returns the tool list of the service: its entry in
//     toolLists, or toolList. With blockToolList, or when the entry is
//     blockedList, it runs until the read context ends.
//   - "slow" runs until the read context ends.
//   - "asks" runs until results has an entry for it, or until the read context
//     ends. Its description links it to the Workflow run asksRun, so it can
//     ask for input.
//   - "fails" fails with an application error.
//   - "bad_start" cannot start.
//   - Operations in replies return the next entry of their list. The operation
//     keeps its entry.
//   - Operations in results return their entry.
//   - Operations in failures fail with their entry.
//   - Other operations fail, as an unknown Nexus operation does.
type fakeClient struct {
	client.Client

	mu            sync.Mutex
	toolList      string
	toolLists     map[string]string
	blockToolList bool
	results       map[string]string
	replies       map[string][]string
	failures      map[string]error
	readError     error
	starts        []client.StartNexusOperationOptions
	inputs        []any
	cancelled     []string
	operations    map[string]*fakeHandle
	// onInput runs when provide_input starts. It holds mu.
	onInput func(wire.ProvideInput)

	nexusClients []client.NexusClientOptions
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		toolList:   tools("lookup", "slow", "fails"),
		results:    map[string]string{"lookup": `{"answer":42}`},
		operations: map[string]*fakeHandle{},
	}
}

func tools(names ...string) string {
	defs := make([]string, 0, len(names))
	for _, name := range names {
		defs = append(defs, fmt.Sprintf(`{"name":%q,"inputSchema":{"type":"object"},"outputSchema":{"type":"object"}}`, name))
	}
	return `{"tools":[` + strings.Join(defs, ",") + `]}`
}

func (c *fakeClient) NewNexusClient(options client.NexusClientOptions) (client.NexusClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nexusClients = append(c.nexusClients, options)
	return &fakeNexusClient{parent: c, options: options}, nil
}

func (c *fakeClient) GetNexusOperationHandle(options client.GetNexusOperationHandleOptions) client.NexusOperationHandle {
	c.mu.Lock()
	defer c.mu.Unlock()
	if h, ok := c.operations[options.OperationID]; ok {
		return h
	}
	return &fakeHandle{parent: c, id: options.OperationID, missing: true}
}

// lastInput returns the input of the last start of operation, or nil.
func (c *fakeClient) lastInput(operation string) any {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, v := range slices.Backward(c.starts) {
		if v.Summary == operation {
			return c.inputs[i]
		}
	}
	return nil
}

// startedOperations returns the operation names in start order.
func (c *fakeClient) startedOperations() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	names := make([]string, 0, len(c.starts))
	for _, start := range c.starts {
		names = append(names, start.Summary)
	}
	return names
}

type fakeNexusClient struct {
	client.NexusClient

	parent  *fakeClient
	options client.NexusClientOptions
}

func (n *fakeNexusClient) ExecuteOperation(_ context.Context, operation, input any, options client.StartNexusOperationOptions) (client.NexusOperationHandle, error) {
	c := n.parent
	c.mu.Lock()
	defer c.mu.Unlock()
	c.starts = append(c.starts, options)
	c.inputs = append(c.inputs, input)
	if operation == "bad_start" {
		return nil, errors.New("start rejected")
	}
	name, _ := operation.(string)
	h := &fakeHandle{parent: c, id: options.ID, operation: name, route: n.options}
	if replies := c.replies[name]; len(replies) > 0 {
		h.reply, c.replies[name] = replies[0], replies[1:]
	}
	c.operations[options.ID] = h
	if in, ok := input.(wire.ProvideInput); ok && c.onInput != nil {
		c.onInput(in)
	}
	return h, nil
}

type fakeHandle struct {
	client.NexusOperationHandle

	parent    *fakeClient
	id        string
	operation string
	// route is the service and endpoint that started the operation.
	route   client.NexusClientOptions
	missing bool
	// reply is the result from fakeClient.replies, or empty.
	reply string
	// status overrides the status that Describe derives from the operation.
	status enumspb.NexusOperationExecutionStatus
}

func (h *fakeHandle) GetID() string { return h.id }

func (h *fakeHandle) Get(ctx context.Context, out any) error {
	c := h.parent
	c.mu.Lock()
	readError, toolList, blockToolList := c.readError, c.toolList, c.blockToolList
	if list, ok := c.toolLists[h.route.Service]; ok {
		toolList = list
	}
	result, known := c.results[h.operation]
	failure := c.failures[h.operation]
	c.mu.Unlock()
	switch {
	case readError != nil:
		return readError
	case failure != nil:
		return failure
	case h.reply != "":
		result = h.reply
	case h.operation == "list_tools" && (blockToolList || toolList == blockedList):
		<-ctx.Done()
		return ctx.Err()
	case h.operation == "list_tools":
		return json.Unmarshal([]byte(toolList), out)
	case h.operation == "asks" && known:
	case h.operation == "asks":
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
			return h.Get(ctx, out)
		}
	case h.operation == "slow":
		<-ctx.Done()
		return ctx.Err()
	case h.operation == "fails":
		return temporal.NewApplicationError("operation failed", "ToolError")
	case !known:
		// The SDK reports an operation that the handler does not have as a
		// NOT_FOUND handler error.
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeNotFound, "operation not found")
	}
	return json.Unmarshal([]byte(result), out)
}

// Describe reports "slow" and "asks" as running, "fails" as failed, and
// other operations as completed, unless status is set.
func (h *fakeHandle) Describe(context.Context, client.DescribeNexusOperationOptions) (*client.NexusOperationExecutionDescription, error) {
	if h.missing {
		return nil, serviceerror.NewNotFound("operation not found")
	}
	d := &client.NexusOperationExecutionDescription{}
	d.ScheduledTime = time.Unix(100, 0)
	d.Service, d.Endpoint, d.Operation = h.route.Service, h.route.Endpoint, h.operation
	d.Status = h.status
	if d.Status == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_UNSPECIFIED {
		switch h.operation {
		case "slow", "asks":
			d.Status = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING
		case "fails":
			d.Status = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED
		default:
			d.Status = enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED
		}
	}
	if d.Status != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING {
		d.CloseTime = time.Unix(200, 0)
	}
	if h.operation == "asks" {
		d.RawInfo = &nexuspb.NexusOperationExecutionInfo{Links: []*commonpb.Link{{
			Variant: &commonpb.Link_WorkflowEvent_{WorkflowEvent: &commonpb.Link_WorkflowEvent{
				Namespace:  "handler-ns",
				WorkflowId: asksRun.WorkflowID,
				RunId:      asksRun.RunID,
				Reference: &commonpb.Link_WorkflowEvent_EventRef{EventRef: &commonpb.Link_WorkflowEvent_EventReference{
					EventId:   1,
					EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
				}},
			}},
		}}}
	}
	return d, nil
}

func (h *fakeHandle) Cancel(ctx context.Context, _ client.CancelNexusOperationOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if h.missing {
		return serviceerror.NewNotFound("operation not found")
	}
	h.parent.mu.Lock()
	defer h.parent.mu.Unlock()
	h.parent.cancelled = append(h.parent.cancelled, h.id)
	return nil
}

// asksRun is the Workflow run that backs the "asks" operation.
var asksRun = wire.WorkflowRun{WorkflowID: "asks-workflow", RunID: "asks-run"}

// svcA is the service of newConnector when Options.Services is empty.
var svcA = Service{Name: "svc-a", Endpoint: "ep-a"}

func newConnector(c *fakeClient, opts Options) *connector {
	if len(opts.Services) == 0 {
		opts.Services = []Service{svcA}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.CallerIdentity == nil {
		opts.CallerIdentity = tokenInfoIdentity
	}
	opts.Client = c
	connector, err := buildConnector(&opts)
	if err != nil {
		panic(err)
	}
	return connector
}

const (
	testPrefix = "mcp-inbound-stdio"
	// blockedList is a toolLists entry whose list_tools runs until the read
	// context ends.
	blockedList = "blocked"
)

func call(ctx context.Context, c *connector, name, args string) (mcp.Result, error) {
	params := &mcp.CallToolParamsRaw{Name: name}
	if args != "" {
		params.Arguments = json.RawMessage(args)
	}
	return c.callTool(ctx, testPrefix, &mcp.CallToolRequest{Params: params})
}

func listedNames(t *testing.T, c *connector) []string {
	t.Helper()
	result, err := c.listTools(t.Context(), testPrefix)
	require.NoError(t, err)
	names := make([]string, 0, len(result.Tools))
	for _, tool := range result.Tools {
		names = append(names, tool.Name)
	}
	return names
}

func TestCallToolStartsOperationAndKeepsLargeIntegers(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.results["lookup"] = `{"id":9007199254740993}`
	c := newConnector(fake, Options{})
	result, err := call(t.Context(), c, "lookup", `{"id":9007199254740993}`)
	require.NoError(t, err)
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"id":9007199254740993`)

	// tools/call starts the operation with the tool name. It does not call
	// list_tools first.
	require.Equal(t, []string{"lookup"}, fake.startedOperations())
	require.Equal(t, []client.NexusClientOptions{{Endpoint: "ep-a", Service: "svc-a"}}, fake.nexusClients)
	start := fake.starts[0]
	require.Regexp(t, `^mcp-inbound-stdio-svc-a-ep-a-lookup-[0-9a-f]{32}$`, start.ID)
	require.Equal(t, enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE, start.IDReusePolicy)
	require.Zero(t, start.ScheduleToCloseTimeout)
	require.Equal(t, map[string]any{"id": json.Number("9007199254740993")}, fake.inputs[0])
}

func TestCallToolWithoutArgumentsSendsEmptyObject(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	c := newConnector(fake, Options{})
	_, err := call(t.Context(), c, "lookup", "")
	require.NoError(t, err)
	require.Equal(t, map[string]any{}, fake.inputs[0])
}

func TestCallToolRejectsNonObjectArguments(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ args, message string }{
		{`[1]`, "cannot unmarshal array"},
		{`"text"`, "cannot unmarshal string"},
		{`null`, "not null"},
		{`{} {}`, "found more data"},
	} {
		fake := newFakeClient()
		_, err := call(t.Context(), newConnector(fake, Options{}), "lookup", test.args)
		var rpcErr *jsonrpc.Error
		require.ErrorAs(t, err, &rpcErr, test.args)
		require.EqualValues(t, jsonrpc.CodeInvalidParams, rpcErr.Code)
		require.Contains(t, rpcErr.Message, test.message, test.args)
		require.Empty(t, fake.startedOperations())
	}
}

func TestCallToolRejectsListToolsAndEmptyName(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"", "list_tools"} {
		fake := newFakeClient()
		_, err := call(t.Context(), newConnector(fake, Options{}), name, "")
		var rpcErr *jsonrpc.Error
		require.ErrorAs(t, err, &rpcErr, name)
		require.EqualValues(t, jsonrpc.CodeInvalidParams, rpcErr.Code)
		require.Empty(t, fake.startedOperations())
	}
}

func TestFailuresBecomeToolErrors(t *testing.T) {
	t.Parallel()

	c := newConnector(newFakeClient(), Options{})
	// "missing" is not an operation of the service, so the operation fails.
	for _, name := range []string{"fails", "bad_start", "missing"} {
		result, err := call(t.Context(), c, name, "")
		require.NoError(t, err)
		require.True(t, result.(*mcp.CallToolResult).IsError, name)
	}
}

func TestReadErrorIsJSONRPCError(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.readError = serviceerror.NewUnavailable("read unavailable")
	_, err := call(t.Context(), newConnector(fake, Options{}), "lookup", "")
	var rpcErr *jsonrpc.Error
	require.ErrorAs(t, err, &rpcErr)
	require.EqualValues(t, jsonrpc.CodeInternalError, rpcErr.Code)
}

func TestCancelledCallCancelsOperation(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := call(ctx, newConnector(fake, Options{}), "slow", "")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, fake.cancelled, 1)
	require.Equal(t, fake.starts[0].ID, fake.cancelled[0])
}

func TestListToolsKeepsOutputSchemaAndDisablesCaching(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	c := newConnector(fake, Options{})
	require.Equal(t, []string{"lookup", "slow", "fails"}, listedNames(t, c))
	result, err := c.listTools(t.Context(), testPrefix)
	require.NoError(t, err)
	require.NotNil(t, result.Tools[0].OutputSchema)
	require.Zero(t, result.TTLMs)
	require.Equal(t, "private", result.CacheScope)
	// The connector creates one Nexus client and uses it for every call.
	require.Equal(t, []client.NexusClientOptions{{Endpoint: "ep-a", Service: "svc-a"}}, fake.nexusClients)
	require.Equal(t, listToolsTimeout, fake.starts[0].ScheduleToCloseTimeout)
}

func TestListToolsRejectsInvalidToolNames(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ toolList, message string }{
		{`{"tools":[{"name":""}]}`, "without a name"},
		{`{"tools":[null]}`, "without a name"},
		{`{"tools":[{"name":"  "}]}`, "without a name"},
		{tools("dup", "dup"), "more than once"},
	} {
		fake := newFakeClient()
		fake.toolList = test.toolList
		_, err := newConnector(fake, Options{}).listTools(t.Context(), testPrefix)
		var rpcErr *jsonrpc.Error
		require.ErrorAs(t, err, &rpcErr, test.toolList)
		require.EqualValues(t, jsonrpc.CodeInternalError, rpcErr.Code)
		require.Contains(t, rpcErr.Message, test.message)
	}
}

func TestListToolsErrors(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, message string
		change        func(*fakeClient)
	}{
		{"timeout", "check that the handler Worker runs", func(f *fakeClient) { f.blockToolList = true }},
		{"failure", "list tools failed", func(f *fakeClient) { f.readError = temporal.NewApplicationError("list tools failed", "Error") }},
		{"read error", "read unavailable", func(f *fakeClient) { f.readError = serviceerror.NewUnavailable("read unavailable") }},
	} {
		fake := newFakeClient()
		test.change(fake)
		// The caller deadline ends the blocked read before listToolsTimeout.
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		_, err := newConnector(fake, Options{}).listTools(ctx, testPrefix)
		cancel()
		var rpcErr *jsonrpc.Error
		require.ErrorAs(t, err, &rpcErr, test.name)
		require.EqualValues(t, jsonrpc.CodeInternalError, rpcErr.Code, test.name)
		require.Contains(t, rpcErr.Message, `list tools of service "svc-a"`, test.name)
		require.Contains(t, rpcErr.Message, test.message, test.name)
	}
}

func TestEmptyToolListEncodesEmptyArray(t *testing.T) {
	t.Parallel()

	for _, toolList := range []string{`{"tools":[]}`, `{}`} {
		fake := newFakeClient()
		fake.toolList = toolList
		result, err := newConnector(fake, Options{}).listTools(t.Context(), testPrefix)
		require.NoError(t, err)
		encoded, err := json.Marshal(result)
		require.NoError(t, err)
		require.Contains(t, string(encoded), `"tools":[]`)
	}
}

func TestCallerIdentityAddsOwnerHash(t *testing.T) {
	t.Parallel()

	require.Equal(t, "430ea27824a993fe1754730c8434fbd26a9cde578fdcb0e68da3cdb85bd272d4", ownerHash("issuer#alice"))
	_, ok := tokenInfoIdentity(t.Context())
	require.False(t, ok)

	ctx := context.WithValue(t.Context(), requestExtraKey{}, &mcp.RequestExtra{TokenInfo: &auth.TokenInfo{UserID: "issuer#alice"}})
	identity, ok := tokenInfoIdentity(ctx)
	require.True(t, ok)
	require.Equal(t, "issuer#alice", identity)

	fake := newFakeClient()
	_, err := call(ctx, newConnector(fake, Options{}), "lookup", "")
	require.NoError(t, err)
	require.Regexp(t, `-430ea27824a993fe1754730c8434fbd26a9cde578fdcb0e68da3cdb85bd272d4-[0-9a-f]{32}$`, fake.starts[0].ID)

	custom := newConnector(newFakeClient(), Options{CallerIdentity: func(context.Context) (string, bool) { return "issuer#bob", true }})
	require.Equal(t, ownerHash("issuer#bob"), custom.owner(t.Context()))
}

// TestServerOverMCPClient runs tools/list and tools/call through the MCP SDK
// client and server over an in-memory transport.
func TestServerOverMCPClient(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	server, err := NewServer(Options{
		Client:        fake,
		Services:      []Service{svcA},
		ConnectorName: "test-connector",
		Logger:        slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	require.NoError(t, err)
	defer func() { _ = serverSession.Close() }()
	mcpClient := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	session, err := mcpClient.Connect(t.Context(), clientTransport, nil)
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	require.Equal(t, "test-connector", session.InitializeResult().ServerInfo.Name)
	require.Equal(t, connectorVersion, session.InitializeResult().ServerInfo.Version)
	require.NotNil(t, session.InitializeResult().Capabilities.Tools)

	listed, err := session.ListTools(t.Context(), nil)
	require.NoError(t, err)
	names := make([]string, 0, len(listed.Tools))
	for _, tool := range listed.Tools {
		names = append(names, tool.Name)
	}
	require.Equal(t, []string{"lookup", "slow", "fails"}, names)

	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "lookup", Arguments: map[string]any{"q": "x"}})
	require.NoError(t, err)
	require.False(t, result.IsError)
	// The go-sdk client decodes structured content numbers as json.Number.
	require.Equal(t, map[string]any{"answer": json.Number("42")}, result.StructuredContent)

	failed, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "fails"})
	require.NoError(t, err)
	require.True(t, failed.IsError)

	missing, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "missing"})
	require.NoError(t, err)
	require.True(t, missing.IsError)

	// The in-memory transport has no HTTP header, so the transport is stdio.
	require.True(t, strings.HasPrefix(fake.starts[0].ID, "mcp-inbound-stdio-"))
}
