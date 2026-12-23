package inbound

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
	"go.temporal.io/nexus-mcp/internal/wire"
)

// question returns the get_input_requests result with one form request.
func question(key, message string) string {
	return `{"inputRequests":{"` + key + `":{"method":"elicitation/create","params":{"mode":"form","message":"` + message + `"}}}}`
}

// newAskingClient returns a fake client whose "asks" tool asks two questions,
// then returns the two answers.
func newAskingClient() *fakeClient {
	fake := newFakeClient()
	fake.toolList = tools("asks", "lookup")
	fake.results[wire.GetInputRequestsOperation] = question("elicitation-1", "name?")
	fake.results[wire.ProvideInputOperation] = `null`
	fake.onInput = func(in wire.ProvideInput) {
		if _, ok := in.InputResponses["elicitation-1"]; ok {
			fake.results[wire.GetInputRequestsOperation] = question("elicitation-2", "city?")
		}
		if _, ok := in.InputResponses["elicitation-2"]; ok {
			fake.results[wire.GetInputRequestsOperation] = `{"inputRequests":{}}`
			fake.results["asks"] = `{"done":true}`
		}
	}
	return fake
}

// elicitMeta declares form elicitation, as a client on MCP 2026-07-28 does.
func elicitMeta() mcp.Meta {
	return mcp.Meta{
		mcp.MetaKeyProtocolVersion:    statelessProtocolVersion,
		mcp.MetaKeyClientCapabilities: map[string]any{"elicitation": map[string]any{"form": map[string]any{}}},
	}
}

func retryCall(ctx context.Context, c *connector, name, state string, responses mcp.InputResponseMap) (*mcp.CallToolResult, error) {
	result, err := c.callTool(ctx, testPrefix, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{
		Meta: elicitMeta(), Name: name, RequestState: state, InputResponses: responses,
	}})
	tool, _ := result.(*mcp.CallToolResult)
	return tool, err
}

func accept(name string) *mcp.ElicitResult {
	return &mcp.ElicitResult{Action: "accept", Content: map[string]any{"value": name}}
}

func TestCallToolAsksForInput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newAskingClient()
		c := newConnector(fake, Options{})

		first, err := retryCall(t.Context(), c, "asks", "", nil)
		require.NoError(t, err)
		require.Equal(t, mcp.InputRequestMap{"elicitation-1": &mcp.ElicitParams{Mode: "form", Message: "name?"}}, first.InputRequests)
		id := fake.starts[0].ID
		require.Equal(t, id, first.RequestState)

		// A retry without the answer gets the same request.
		again, err := retryCall(t.Context(), c, "asks", id, nil)
		require.NoError(t, err)
		require.Equal(t, first, again)

		second, err := retryCall(t.Context(), c, "asks", id, mcp.InputResponseMap{"elicitation-1": accept("Ada")})
		require.NoError(t, err)
		require.Contains(t, second.InputRequests, "elicitation-2")
		require.Equal(t, id, second.RequestState)
		require.Equal(t, wire.ProvideInput{
			WorkflowRun:    asksRun,
			InputResponses: map[string]*mcp.ElicitResult{"elicitation-1": accept("Ada")},
		}, fake.lastInput(wire.ProvideInputOperation))

		// A retry after the operation closed returns the result again.
		for range 2 {
			done, err := retryCall(t.Context(), c, "asks", id, mcp.InputResponseMap{"elicitation-2": accept("Paris")})
			require.NoError(t, err)
			require.Empty(t, done.InputRequests)
			require.Empty(t, done.RequestState)
			require.Equal(t, map[string]any{"done": true}, done.StructuredContent)
		}

		// All calls used one operation of the tool, and none cancelled it.
		starts := 0
		for _, name := range fake.startedOperations() {
			if name == "asks" {
				starts++
			}
		}
		require.Equal(t, 1, starts)
		require.Empty(t, fake.cancelled)
	})
}

func TestCallToolRejectsForeignRequestState(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newAskingClient()
		caller := "issuer#alice"
		c := newConnector(fake, Options{CallerIdentity: func(context.Context) (string, bool) { return caller, true }})
		first, err := retryCall(t.Context(), c, "asks", "", nil)
		require.NoError(t, err)
		id := first.RequestState
		answer := mcp.InputResponseMap{"elicitation-1": accept("Ada")}
		started := len(fake.starts)

		for _, test := range []struct{ name, caller, tool, state string }{
			{"another caller", "issuer#bob", "asks", id},
			{"another tool", caller, "lookup", id},
			{"not an operation ID", caller, "asks", "state"},
			{"unknown operation", caller, "asks", newOperationID(testPrefix, ownerHash(caller))},
		} {
			alice := caller
			caller = test.caller
			_, err := retryCall(t.Context(), c, test.tool, test.state, answer)
			requireRPCError(t, err, jsonrpc.CodeInvalidParams, "invalid requestState")
			caller = alice
		}
		// The connector starts no operation and cancels none.
		require.Len(t, fake.starts, started)
		require.Empty(t, fake.cancelled)
	})
}

func TestCallToolCancelsWhenClientCannotAnswer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newAskingClient()
		meta := mcp.Meta{mcp.MetaKeyProtocolVersion: statelessProtocolVersion}
		_, err := callWithMeta(t.Context(), newConnector(fake, Options{}), "asks", meta)
		requireRPCError(t, err, mcp.CodeMissingRequiredClientCapabilities, "elicitation.form")
		require.Equal(t, []string{fake.starts[0].ID}, fake.cancelled)
	})
}

func TestCallToolKeepsOperationWhenAnswerFails(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newAskingClient()
		c := newConnector(fake, Options{})
		first, err := retryCall(t.Context(), c, "asks", "", nil)
		require.NoError(t, err)

		// The client can send the same answer again.
		fake.failures = map[string]error{wire.ProvideInputOperation: nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "unavailable")}
		_, err = retryCall(t.Context(), c, "asks", first.RequestState, mcp.InputResponseMap{"elicitation-1": accept("Ada")})
		requireRPCError(t, err, jsonrpc.CodeInternalError, "unavailable")
		require.Empty(t, fake.cancelled)
	})
}

func TestCallToolCancelsWhenClientCancelsTheRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newAskingClient()
		c := newConnector(fake, Options{})
		first, err := retryCall(t.Context(), c, "asks", "", nil)
		require.NoError(t, err)

		// The client goes away while the connector sends the answer.
		ctx, cancel := context.WithCancel(t.Context())
		fake.onInput = func(wire.ProvideInput) { cancel() }
		fake.failures = map[string]error{wire.ProvideInputOperation: context.Canceled}
		_, err = retryCall(ctx, c, "asks", first.RequestState, mcp.InputResponseMap{"elicitation-1": accept("Ada")})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []string{first.RequestState}, fake.cancelled)
	})
}

func TestCallToolPollsForInput(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, tool string
		requests   string
		reads      int
	}{
		// Reads start after 1, 3, 7, 12, 17, 22, and 27 seconds.
		{"no question yet", "asks", `{"inputRequests":{}}`, 7},
		{"failed reads", "asks", `not json`, 7},
		{"handler without input operations", "asks", "", 1},
		{"no Workflow run", "slow", `{"inputRequests":{}}`, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				fake := newFakeClient()
				if test.requests != "" {
					fake.results[wire.GetInputRequestsOperation] = test.requests
				}
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				_, err := call(ctx, newConnector(fake, Options{}), test.tool, "")
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Len(t, fake.starts, 1+test.reads)
				require.Equal(t, []string{fake.starts[0].ID}, fake.cancelled)
			})
		})
	}
}

func TestUsesInputRequired(t *testing.T) {
	t.Parallel()

	// The session of an initialize handshake records the version that the
	// client asked for, not the version that the server chose.
	for _, declared := range []string{"2025-11-25", statelessProtocolVersion, "DRAFT-2027"} {
		server, err := NewServer(Options{Client: newFakeClient(), Services: []Service{svcA}})
		require.NoError(t, err)
		serverTransport, _ := mcp.NewInMemoryTransports()
		session, err := server.Connect(t.Context(), serverTransport, &mcp.ServerSessionOptions{
			State: &mcp.ServerSessionState{InitializeParams: &mcp.InitializeParams{ProtocolVersion: declared}},
		})
		require.NoError(t, err)
		defer func() { _ = session.Close() }()
		require.False(t, usesInputRequired(&mcp.CallToolRequest{Session: session, Params: &mcp.CallToolParamsRaw{}}), declared)
		require.True(t, usesInputRequired(&mcp.CallToolRequest{Session: session, Params: &mcp.CallToolParamsRaw{Meta: elicitMeta()}}), declared)
	}
}

func TestCallToolRejectsUnknownAction(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := newAskingClient()
		c := newConnector(fake, Options{})
		first, err := retryCall(t.Context(), c, "asks", "", nil)
		require.NoError(t, err)
		_, err = retryCall(t.Context(), c, "asks", first.RequestState, mcp.InputResponseMap{"elicitation-1": &mcp.ElicitResult{Action: "ok"}})
		requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown action "ok"`)
		require.Empty(t, fake.cancelled)
	})
}

// connectLegacyClient connects an MCP client on an earlier protocol version. A
// nil handler means that the client does not support elicitation.
func connectLegacyClient(t *testing.T, fake *fakeClient, handler func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error)) *mcp.ClientSession {
	t.Helper()
	server, err := NewServer(Options{Client: fake, Services: []Service{svcA}})
	require.NoError(t, err)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = serverSession.Close() })
	caps := &mcp.ClientCapabilities{}
	if handler != nil {
		caps.Elicitation = &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}, URL: &mcp.URLElicitationCapabilities{}}
	}
	mcpClient := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, &mcp.ClientOptions{Capabilities: caps, ElicitationHandler: handler})
	session, err := mcpClient.Connect(t.Context(), clientTransport, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	require.Equal(t, "2025-11-25", session.InitializeResult().ProtocolVersion)
	return session
}

func TestEarlierProtocolVersionAnswersDuringTheCall(t *testing.T) {
	t.Parallel()

	fake := newAskingClient()
	var asked []string
	session := connectLegacyClient(t, fake, func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		asked = append(asked, req.Params.Message)
		return accept("x"), nil
	})
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "asks"})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"done": true}, result.StructuredContent)
	require.Equal(t, []string{"name?", "city?"}, asked)
}

func TestEarlierProtocolVersionCancelsWhenTheAnswerIsLost(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name, message string
		elicitErr     error
		provideErr    error
	}{
		{"the client fails", "no user", errors.New("no user"), nil},
		{"the handler fails", "unavailable", nil, nexus.NewHandlerErrorf(nexus.HandlerErrorTypeUnavailable, "unavailable")},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			fake := newAskingClient()
			if test.provideErr != nil {
				fake.failures = map[string]error{wire.ProvideInputOperation: test.provideErr}
			}
			session := connectLegacyClient(t, fake, func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
				return accept("x"), test.elicitErr
			})
			_, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "asks"})
			requireRPCError(t, err, jsonrpc.CodeInternalError, test.message)
			require.Equal(t, []string{fake.starts[0].ID}, fake.cancelled)
		})
	}
}

func TestEarlierProtocolVersionReturnsWhenTheOperationCloses(t *testing.T) {
	t.Parallel()

	// The Workflow stops waiting while the user has not answered.
	fake := newAskingClient()
	session := connectLegacyClient(t, fake, func(ctx context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		fake.mu.Lock()
		fake.results["asks"] = `{"done":true}`
		fake.mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	})
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "asks"})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"done": true}, result.StructuredContent)
	require.Empty(t, fake.cancelled)
}

func TestEarlierProtocolVersionGetsElicitationID(t *testing.T) {
	t.Parallel()

	fake := newAskingClient()
	fake.results[wire.GetInputRequestsOperation] = `{"inputRequests":{"elicitation-2":{"method":"elicitation/create","params":{"mode":"url","message":"sign in","url":"https://example.com"}}}}`
	var got mcp.ElicitParams
	session := connectLegacyClient(t, fake, func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		got = *req.Params
		return &mcp.ElicitResult{Action: "accept"}, nil
	})
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "asks"})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"done": true}, result.StructuredContent)
	require.Equal(t, "https://example.com", got.URL)
	require.NotEmpty(t, got.ElicitationID)
}

func TestEarlierProtocolVersionGetsUniqueElicitationIDs(t *testing.T) {
	t.Parallel()

	// The upstream uses the same key for both requests.
	question := `{"resultType":"input_required","inputRequests":{"authorize":{"method":"elicitation/create","params":{"mode":"url","message":"sign in","url":"https://example.com"}}},"_meta":{"io.temporal/resultFormat":"mcp"}}`
	fake := newFakeClient()
	fake.replies = map[string][]string{"proxied": {question, question, `{"done":true}`}}
	ids := map[string]bool{}
	session := connectLegacyClient(t, fake, func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		ids[req.Params.ElicitationID] = true
		return &mcp.ElicitResult{Action: "accept"}, nil
	})
	_, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "proxied"})
	require.NoError(t, err)
	require.Len(t, ids, 2)
}

func TestEarlierProtocolVersionWithoutElicitation(t *testing.T) {
	t.Parallel()

	fake := newAskingClient()
	session := connectLegacyClient(t, fake, nil)
	_, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "asks"})
	requireRPCError(t, err, mcp.CodeMissingRequiredClientCapabilities, "elicitation.form")
	require.Equal(t, []string{fake.starts[0].ID}, fake.cancelled)
}

// upstreamQuestion is the input_required result of an outbound proxy.
func upstreamQuestion(key, state string) string {
	return `{"resultType":"input_required","requestState":"` + state + `","inputRequests":{"` + key + `":{"method":"elicitation/create","params":{"mode":"form","message":"` + key + `?"}}},"_meta":{"io.temporal/resultFormat":"mcp"}}`
}

// newProxyClient returns a fake client whose "proxied" tool asks two questions,
// each with the result of its own operation, then returns a result.
func newProxyClient() *fakeClient {
	fake := newFakeClient()
	fake.replies = map[string][]string{"proxied": {
		upstreamQuestion("name", "state-1"), upstreamQuestion("city", "state-2"), `{"done":true}`,
	}}
	return fake
}

func TestCallToolPassesUpstreamQuestions(t *testing.T) {
	t.Parallel()

	for name, returnTaskAfter := range map[string]time.Duration{"no task": NeverReturnTask, "before the task": time.Minute} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				fake := newProxyClient()
				c := newConnector(fake, Options{ReturnTaskAfter: returnTaskAfter})
				send := func(state string, responses mcp.InputResponseMap) *mcp.CallToolResult {
					meta := elicitMeta()
					caps, _ := meta[mcp.MetaKeyClientCapabilities].(map[string]any)
					caps["extensions"] = map[string]any{mcpwire.TasksExtension: map[string]any{}}
					result, err := c.callTool(t.Context(), testPrefix, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{
						Meta: meta, Name: "proxied", Arguments: json.RawMessage(`{"x":1}`), RequestState: state, InputResponses: responses,
					}})
					require.NoError(t, err)
					tool, ok := result.(*mcp.CallToolResult)
					require.True(t, ok)
					return tool
				}

				first := send("", nil)
				require.True(t, first.NeedsInput())
				require.NotNil(t, first.Content)
				require.Empty(t, first.Meta)
				require.Contains(t, first.InputRequests, "name")
				// The client gets the operation ID, not the state of the upstream.
				require.Equal(t, fake.starts[0].ID, first.RequestState)

				second := send(first.RequestState, mcp.InputResponseMap{"name": accept("Ada")})
				require.Contains(t, second.InputRequests, "city")
				require.Equal(t, fake.starts[1].ID, second.RequestState)
				done := send(second.RequestState, mcp.InputResponseMap{"city": accept("Paris")})
				require.Equal(t, map[string]any{"done": true}, done.StructuredContent)

				require.Equal(t, []any{
					map[string]any{"x": json.Number("1")},
					map[string]any{"x": json.Number("1"), wire.RetryKey: &wire.Retry{
						RequestState: "state-1", InputResponses: map[string]wire.ElicitResult{"name": {ElicitResult: accept("Ada")}},
					}},
					map[string]any{"x": json.Number("1"), wire.RetryKey: &wire.Retry{
						RequestState: "state-2", InputResponses: map[string]wire.ElicitResult{"city": {ElicitResult: accept("Paris")}},
					}},
				}, fake.inputs)
				require.Empty(t, fake.cancelled)

				// A retry after the last operation closed returns its result.
				again := send(fake.starts[2].ID, nil)
				require.Equal(t, done, again)
				require.Len(t, fake.starts, 3)
			})
		})
	}
}

func TestCallToolRejectsInvalidUpstreamRetries(t *testing.T) {
	t.Parallel()

	fake := newProxyClient()
	caller := "issuer#alice"
	c := newConnector(fake, Options{CallerIdentity: func(context.Context) (string, bool) { return caller, true }})
	first, err := retryCall(t.Context(), c, "proxied", "", nil)
	require.NoError(t, err)

	_, err = retryCall(t.Context(), c, "proxied", first.RequestState, mcp.InputResponseMap{"name": &mcp.ElicitResult{Action: "ok"}})
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown action "ok"`)
	_, err = retryCall(t.Context(), c, "lookup", first.RequestState, nil)
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, "invalid requestState")
	caller = "issuer#bob"
	_, err = retryCall(t.Context(), c, "proxied", first.RequestState, nil)
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, "invalid requestState")
	// A client cannot send its own state to the upstream.
	_, err = c.callTool(t.Context(), testPrefix, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{
		Name: "proxied", Arguments: json.RawMessage(`{"io.temporal/retry":{"requestState":"state-1"}}`),
	}})
	requireRPCError(t, err, jsonrpc.CodeInvalidParams, "reserved")
	require.Len(t, fake.starts, 1)
}

func TestCallToolChecksCapabilityForUpstreamQuestion(t *testing.T) {
	t.Parallel()

	fake := newProxyClient()
	_, err := callWithMeta(t.Context(), newConnector(fake, Options{}), "proxied", mcp.Meta{mcp.MetaKeyProtocolVersion: statelessProtocolVersion})
	requireRPCError(t, err, mcp.CodeMissingRequiredClientCapabilities, "elicitation.form")
	require.Empty(t, fake.cancelled)
}

func TestEarlierProtocolVersionAnswersTheUpstream(t *testing.T) {
	t.Parallel()

	fake := newProxyClient()
	var asked []string
	session := connectLegacyClient(t, fake, func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		asked = append(asked, req.Params.Message)
		return accept("x"), nil
	})
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "proxied"})
	require.NoError(t, err)
	require.Equal(t, map[string]any{"done": true}, result.StructuredContent)
	require.Equal(t, []string{"name?", "city?"}, asked)
	require.Equal(t, map[string]any{wire.RetryKey: &wire.Retry{
		RequestState: "state-2", InputResponses: map[string]wire.ElicitResult{"city": {ElicitResult: accept("x")}},
	}}, fake.lastInput("proxied"))
}

func TestEarlierProtocolVersionStopsAnUpstreamThatKeepsAsking(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	fake.results["proxied"] = `{"resultType":"input_required","requestState":"wait","_meta":{"io.temporal/resultFormat":"mcp"}}`
	session := connectLegacyClient(t, fake, nil)
	_, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "proxied"})
	requireRPCError(t, err, jsonrpc.CodeInternalError, "more than 10 times")
	// The first call, then one call for each round.
	require.Len(t, fake.starts, 1+maxInputRounds)
}

func TestGetTaskFailsForUpstreamQuestion(t *testing.T) {
	t.Parallel()

	fake := newProxyClient()
	c := newConnector(fake, Options{})
	first, err := retryCall(t.Context(), c, "proxied", "", nil)
	require.NoError(t, err)
	task, err := c.getTask(t.Context(), first.RequestState, nil)
	require.NoError(t, err)
	require.Equal(t, mcpwire.TaskFailed, task.Status)
	require.Nil(t, task.Result)
	require.Contains(t, task.Error.Message, "asked for input after the connector returned a task")
}
