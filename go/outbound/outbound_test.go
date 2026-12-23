package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"go.temporal.io/nexus-mcp/internal/wire"
)

// fakeUpstream answers tools/list and tools/call for a real MCP client
// session.
type fakeUpstream struct {
	list   func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error)
	call   func(context.Context, *mcp.CallToolParams) (*mcp.CallToolResult, error)
	closes *atomic.Int32
}

// session returns a real MCP client session whose tools/list and tools/call
// go to f. The client middleware lets f return failures and malformed data
// that a real server would not send.
func (f *fakeUpstream) session(t *testing.T) *mcp.ClientSession {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "upstream", Version: "1"}, nil)
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	require.NoError(t, err)
	mcpClient := mcp.NewClient(&mcp.Implementation{Name: "proxy", Version: "1"}, nil)
	mcpClient.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, request mcp.Request) (mcp.Result, error) {
			switch method {
			case "tools/list":
				return f.list(ctx, request.GetParams().(*mcp.ListToolsParams))
			case "tools/call":
				return f.call(ctx, request.GetParams().(*mcp.CallToolParams))
			}
			return next(ctx, method, request)
		}
	})
	session, err := mcpClient.Connect(t.Context(), clientTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close(); _ = serverSession.Close() })
	if f.closes != nil {
		go func() { _ = serverSession.Wait(); f.closes.Add(1) }()
	}
	return session
}

func (f *fakeUpstream) factory(t *testing.T) ClientFactory {
	return func(context.Context) (*mcp.ClientSession, error) { return f.session(t), nil }
}

func listing(names ...string) func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
	return func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		tools := make([]*mcp.Tool, 0, len(names))
		for _, name := range names {
			tools = append(tools, &mcp.Tool{Name: name})
		}
		return &mcp.ListToolsResult{Tools: tools}, nil
	}
}

// discardLogger drops the logs of functions that tests call outside a Nexus
// operation.
var discardLogger = log.NewStructuredLogger(slog.New(slog.DiscardHandler))

func prepared(t *testing.T, u Upstream) *Upstream {
	t.Helper()
	if u.Service == "" {
		u.Service = "tools"
	}
	if u.ClientFactory == nil {
		u.ClientFactory = func(context.Context) (*mcp.ClientSession, error) { return nil, errors.New("not connected") }
	}
	result, err := prepareUpstream(u)
	require.NoError(t, err)
	return &result
}

func TestActivityOptionsDefaultsAndOverrides(t *testing.T) {
	t.Parallel()

	u := prepared(t, Upstream{})
	defaults := u.activityOptionsFor("tool", nil, "id")
	require.Equal(t, "id", defaults.ID)
	require.Equal(t, enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING, defaults.ActivityIDConflictPolicy)
	require.Equal(t, enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE, defaults.ActivityIDReusePolicy)
	require.Equal(t, time.Minute, defaults.StartToCloseTimeout)
	require.Zero(t, defaults.ScheduleToCloseTimeout)
	require.Zero(t, defaults.HeartbeatTimeout)
	require.Zero(t, defaults.Priority)
	require.Zero(t, defaults.TypedSearchAttributes.Size())

	// Read-only and idempotent tools use the Temporal default retry policy.
	// Other tools, and tools without annotations, get one attempt.
	for name, test := range map[string]struct {
		annotations *mcp.ToolAnnotations
		retry       bool
	}{
		"no annotations":          {nil, false},
		"empty annotations":       {&mcp.ToolAnnotations{}, false},
		"destructive":             {&mcp.ToolAnnotations{DestructiveHint: new(true)}, false},
		"not destructive":         {&mcp.ToolAnnotations{DestructiveHint: new(false)}, false},
		"read-only":               {&mcp.ToolAnnotations{ReadOnlyHint: true}, true},
		"idempotent":              {&mcp.ToolAnnotations{IdempotentHint: true}, true},
		"destructive, idempotent": {&mcp.ToolAnnotations{DestructiveHint: new(true), IdempotentHint: true}, true},
	} {
		opts := u.activityOptionsFor("tool", test.annotations, "id")
		if test.retry {
			require.Nil(t, opts.RetryPolicy, name)
		} else {
			require.EqualValues(t, 1, opts.RetryPolicy.MaximumAttempts, name)
		}
	}

	policy := &temporal.RetryPolicy{MaximumAttempts: 3, NonRetryableErrorTypes: []string{"CustomFailure"}}
	priority := temporal.Priority{PriorityKey: 2, FairnessKey: "tenant", FairnessWeight: 2}
	attributes := temporal.NewSearchAttributes(temporal.NewSearchAttributeKeyKeyword("project").ValueSet("weather"))
	u = prepared(t, Upstream{ActivityOptionsOverrides: map[string]client.StartActivityOptions{
		"tool": {
			StartToCloseTimeout:    time.Hour,
			ScheduleToCloseTimeout: 2 * time.Hour,
			ScheduleToStartTimeout: 5 * time.Second,
			HeartbeatTimeout:       30 * time.Second,
			StartDelay:             time.Second,
			RetryPolicy:            policy,
			Priority:               priority,
			TypedSearchAttributes:  attributes,
			Summary:                "weather tool",
			StaticDetails:          "Runs the upstream tool",
		},
	}})
	opts := u.activityOptionsFor("tool", &mcp.ToolAnnotations{DestructiveHint: new(true)}, "id")
	require.Equal(t, time.Hour, opts.StartToCloseTimeout)
	require.Equal(t, 2*time.Hour, opts.ScheduleToCloseTimeout)
	require.Equal(t, 5*time.Second, opts.ScheduleToStartTimeout)
	require.Equal(t, 30*time.Second, opts.HeartbeatTimeout)
	require.Equal(t, time.Second, opts.StartDelay)
	require.Same(t, policy, opts.RetryPolicy)
	require.Equal(t, priority, opts.Priority)
	require.Equal(t, 1, opts.TypedSearchAttributes.Size())
	require.Equal(t, "weather tool", opts.Summary)
	require.Equal(t, "Runs the upstream tool", opts.StaticDetails)

	// Other tools keep the defaults.
	other := u.activityOptionsFor("other", nil, "id")
	require.Equal(t, defaults, other)
}

func TestNewPluginValidatesOptions(t *testing.T) {
	t.Parallel()

	factory := func(context.Context) (*mcp.ClientSession, error) { return nil, errors.New("not connected") }
	valid := Upstream{Service: "tools", ClientFactory: factory}
	for name, test := range map[string]struct {
		opts    Options
		message string
	}{
		"no upstreams":     {Options{}, "at least one Upstream"},
		"duplicate":        {Options{Upstreams: []Upstream{valid, valid}}, "duplicate"},
		"empty service":    {Options{Upstreams: []Upstream{{ClientFactory: factory}}}, "non-empty and not reserved"},
		"reserved service": {Options{Upstreams: []Upstream{{Service: "__temporal_x", ClientFactory: factory}}}, "non-empty and not reserved"},
		"no factory":       {Options{Upstreams: []Upstream{{Service: "tools"}}}, "needs a ClientFactory"},
		"reserved tool": {Options{Upstreams: []Upstream{{Service: "tools", ClientFactory: factory,
			ActivityOptionsOverrides: map[string]client.StartActivityOptions{"list_tools": {}}}}}, "non-empty and not reserved"},
		"negative timeout": {Options{Upstreams: []Upstream{{Service: "tools", ClientFactory: factory,
			ActivityOptionsOverrides: map[string]client.StartActivityOptions{"tool": {HeartbeatTimeout: -time.Second}}}}}, "must not be negative"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			p, err := NewPlugin(test.opts)
			require.ErrorContains(t, err, test.message)
			require.Nil(t, p)
		})
	}

	p, err := NewPlugin(Options{Upstreams: []Upstream{valid, {Service: "other", ClientFactory: factory}}})
	require.NoError(t, err)
	require.Equal(t, pluginName, p.Name())
}

func TestConnectorOwnedActivityOptionsAreRejected(t *testing.T) {
	t.Parallel()

	for _, options := range []client.StartActivityOptions{
		{ID: "custom-id"},
		{TaskQueue: "other-queue"},
		{ActivityIDConflictPolicy: enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING},
		{ActivityIDReusePolicy: enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE},
	} {
		_, err := NewPlugin(Options{Upstreams: []Upstream{{
			Service:                  "tools",
			ClientFactory:            func(context.Context) (*mcp.ClientSession, error) { return nil, errors.New("unused") },
			ActivityOptionsOverrides: map[string]client.StartActivityOptions{"tool": options},
		}}})
		require.ErrorContains(t, err, "the proxy sets")
	}
}

func TestActivityID(t *testing.T) {
	t.Parallel()

	require.Equal(t, "mcp-outbound-endpoint-service-tool-request", activityID("endpoint", "service", "tool", "request"))
	long := activityID("endpoint", "service", "tool", strings.Repeat("x", 2000))
	require.Len(t, long, maxActivityIDBytes)
	require.Regexp(t, "^mcp-outbound-endpoint-service-tool-x+-[0-9a-f]{64}$", long)
	require.NotEqual(t, long, activityID("endpoint", "service", "tool", strings.Repeat("x", 2001)))
	multibyte := activityID("endpoint", "service", "tool", strings.Repeat("é", 600))
	require.True(t, utf8.ValidString(multibyte))
	require.LessOrEqual(t, len(multibyte), maxActivityIDBytes)
}

func TestToolCacheReadsAllPagesAndKeepsMetadata(t *testing.T) {
	t.Parallel()

	var closes atomic.Int32
	pages := map[string]*mcp.ListToolsResult{
		"": {Tools: []*mcp.Tool{{
			Name:         "a",
			InputSchema:  map[string]any{"type": "object"},
			OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"message": map[string]any{"type": "string"}}},
			Annotations:  &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)},
			Meta:         mcp.Meta{"source": "upstream"},
		}}, NextCursor: "second"},
		"second": {Tools: []*mcp.Tool{{Name: "b"}}},
	}
	upstream := &fakeUpstream{closes: &closes, list: func(_ context.Context, p *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		return pages[p.Cursor], nil
	}}
	c := newToolCache(prepared(t, Upstream{ClientFactory: upstream.factory(t)}))
	tools, err := c.listTools(t.Context(), discardLogger)
	require.NoError(t, err)
	require.Len(t, tools, 2)
	require.Equal(t, "object", tools[0].InputSchema.(map[string]any)["type"])
	require.Equal(t, "object", tools[0].OutputSchema.(map[string]any)["type"])
	require.True(t, tools[0].Annotations.ReadOnlyHint)
	require.True(t, tools[0].Annotations.IdempotentHint)
	require.False(t, *tools[0].Annotations.OpenWorldHint)
	require.Equal(t, "upstream", tools[0].Meta["source"])
	require.Equal(t, "b", tools[1].Name)
	// The proxy closes each discovery session.
	require.Eventually(t, func() bool { return closes.Load() == 1 }, time.Second, time.Millisecond)
}

// The list_tools result has only the tools. MCP SDKs reject the empty
// cacheScope that mcp.ListToolsResult encodes.
func TestListToolsResultHasOnlyTools(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{list: func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		return &mcp.ListToolsResult{Tools: []*mcp.Tool{{Name: "a"}}}, nil
	}}
	u := prepared(t, Upstream{ClientFactory: upstream.factory(t)})
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterNexusService(newService(u, newToolCache(u), activityName(u.Service)))
	env.ExecuteWorkflow(func(ctx workflow.Context) (map[string]json.RawMessage, error) {
		var result map[string]json.RawMessage
		err := workflow.NewNexusClient("endpoint", u.Service).
			ExecuteOperation(ctx, wire.ListToolsOperation, nil, workflow.NexusOperationOptions{}).
			Get(ctx, &result)
		return result, err
	})
	require.NoError(t, env.GetWorkflowError())
	var result map[string]json.RawMessage
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, []string{"tools"}, slices.Collect(maps.Keys(result)))
}

// The first page runs a discovery. The later pages come from the cached list,
// unless it is old or misses the cursor.
func TestListToolsPagesRunOneDiscovery(t *testing.T) {
	t.Parallel()

	var discoveries atomic.Int32
	upstream := &fakeUpstream{list: func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		discoveries.Add(1)
		var tools []*mcp.Tool
		for _, name := range []string{"b", "a"} {
			tools = append(tools, &mcp.Tool{Name: name, Description: strings.Repeat("x", 300<<10)})
		}
		return &mcp.ListToolsResult{Tools: tools}, nil
	}}
	u := prepared(t, Upstream{ClientFactory: upstream.factory(t)})
	c := newToolCache(u)
	service := newService(u, c, activityName(u.Service))
	list := func(cursor *string) (listToolsResult, error) {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterNexusService(service)
		env.ExecuteWorkflow(func(ctx workflow.Context) (result listToolsResult, err error) {
			err = workflow.NewNexusClient("endpoint", u.Service).
				ExecuteOperation(ctx, wire.ListToolsOperation, wire.ListToolsInput{Cursor: cursor}, workflow.NexusOperationOptions{}).
				Get(ctx, &result)
			return result, err
		})
		var result listToolsResult
		if err := env.GetWorkflowError(); err != nil {
			return result, err
		}
		return result, env.GetWorkflowResult(&result)
	}

	// The cached list is empty, so the page runs a discovery.
	page, err := list(new("b"))
	require.NoError(t, err)
	require.Len(t, page.Tools, 1)
	require.Equal(t, "a", page.Tools[0].Name)
	require.Empty(t, page.NextCursor)
	require.EqualValues(t, 1, discoveries.Load())

	page, err = list(nil)
	require.NoError(t, err)
	require.Equal(t, "b", page.NextCursor)
	require.EqualValues(t, 2, discoveries.Load())
	_, err = list(&page.NextCursor)
	require.NoError(t, err)
	require.EqualValues(t, 2, discoveries.Load())

	// An old list can differ from the list of the first page.
	c.lastReturnedAt = time.Now().Add(-2 * maxPagesAge)
	_, err = list(&page.NextCursor)
	require.NoError(t, err)
	require.EqualValues(t, 3, discoveries.Load())

	_, err = list(new("missing"))
	require.ErrorContains(t, err, `invalid cursor "missing"`)
	require.EqualValues(t, 4, discoveries.Load())
}

func TestToolCacheFollowsUpstreamChangesAndKeepsListOnFailure(t *testing.T) {
	t.Parallel()

	names := []string{"a"}
	var fail atomic.Bool
	attempts := 0
	upstream := &fakeUpstream{list: func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		return listing(names...)(context.Background(), nil)
	}}
	c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		attempts++
		if fail.Load() {
			return nil, errors.New("offline")
		}
		return upstream.session(t), nil
	}}))

	first, err := c.listTools(t.Context(), discardLogger)
	require.NoError(t, err)
	require.Equal(t, "a", first[0].Name)

	names = []string{"b", "c"}
	next, err := c.listTools(t.Context(), discardLogger)
	require.NoError(t, err)
	require.Equal(t, []string{"b", "c"}, []string{next[0].Name, next[1].Name})

	// A failed discovery keeps the last list. The backoff skips the next
	// discovery.
	fail.Store(true)
	for range 2 {
		next, err = c.listTools(t.Context(), discardLogger)
		require.NoError(t, err)
		require.Equal(t, "b", next[0].Name)
	}
	require.Equal(t, 3, attempts)
	tool, err := c.findTool(t.Context(), discardLogger, "c")
	require.NoError(t, err)
	require.Equal(t, "c", tool.Name)
	// The backoff skips the refresh, so a tool that is not in the cache can be
	// new upstream. It is unavailable, not unknown.
	_, err = c.findTool(t.Context(), discardLogger, "a")
	require.ErrorIs(t, err, errToolListUnavailable)
}

// refreshErr runs refresh and returns only its error.
func refreshErr(ctx context.Context, c *toolCache) error {
	_, err := c.refresh(ctx, discardLogger)
	return err
}

func TestToolCacheRejectsBadListsAndKeepsPreviousList(t *testing.T) {
	t.Parallel()

	page := &mcp.ListToolsResult{Tools: []*mcp.Tool{{Name: "weather.lookup"}, {Name: strings.Repeat("x", 100)}}}
	upstream := &fakeUpstream{list: func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) { return page, nil }}
	c := newToolCache(prepared(t, Upstream{ClientFactory: upstream.factory(t)}))
	previous, err := c.listTools(t.Context(), discardLogger)
	require.NoError(t, err)
	require.Equal(t, "weather.lookup", previous[0].Name)

	for _, bad := range [][]*mcp.Tool{
		{{Name: "list_tools"}},
		{{Name: "__temporal_internal"}},
		{{Name: "dup"}, {Name: "dup"}},
	} {
		page = &mcp.ListToolsResult{Tools: bad}
		c.mu.Lock()
		c.nextDiscoveryAt = time.Time{}
		c.mu.Unlock()
		_, ok := errors.AsType[*invalidToolListError](refreshErr(t.Context(), c))
		require.True(t, ok)
		current, err := c.listTools(t.Context(), discardLogger)
		require.NoError(t, err)
		require.Equal(t, previous, current)
	}
}

func TestListToolsWithoutDiscoveryRejectsBadLists(t *testing.T) {
	t.Parallel()

	for _, bad := range [][]*mcp.Tool{
		{{Name: "list_tools"}},
		{{Name: "__temporal_internal"}},
		{{Name: "dup"}, {Name: "dup"}},
	} {
		upstream := &fakeUpstream{list: func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
			return &mcp.ListToolsResult{Tools: bad}, nil
		}}
		requireInvalidToolList(t, newToolCache(prepared(t, Upstream{ClientFactory: upstream.factory(t)})))
	}
}

func TestListToolsWithoutDiscoveryRejectsARepeatedCursor(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{list: func(context.Context, *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		return &mcp.ListToolsResult{Tools: []*mcp.Tool{}, NextCursor: "second"}, nil
	}}
	requireInvalidToolList(t, newToolCache(prepared(t, Upstream{ClientFactory: upstream.factory(t)})))
}

func requireInvalidToolList(t *testing.T, c *toolCache) {
	t.Helper()
	_, err := handleListTools(t.Context(), discardLogger, c)
	var handlerErr *nexus.HandlerError
	require.ErrorAs(t, err, &handlerErr)
	require.Equal(t, nexus.HandlerErrorTypeInternal, handlerErr.Type)
	require.False(t, handlerErr.Retryable())
	// The backoff skips the next discovery. The error stays the same.
	_, err = handleListTools(t.Context(), discardLogger, c)
	require.ErrorAs(t, err, &handlerErr)
	require.Equal(t, nexus.HandlerErrorTypeInternal, handlerErr.Type)
}

func TestListToolsWithoutDiscoveryIsUnavailable(t *testing.T) {
	t.Parallel()

	c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		return nil, errors.New("dial https://private.example.com?token=secret")
	}}))
	var logs strings.Builder
	logger := log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	_, err := handleListTools(t.Context(), logger, c)
	var handlerErr *nexus.HandlerError
	require.ErrorAs(t, err, &handlerErr)
	require.Equal(t, nexus.HandlerErrorTypeUnavailable, handlerErr.Type)
	require.True(t, handlerErr.Retryable())
	require.NotContains(t, err.Error(), "secret")
	// The log has the error type and leaves out the error message.
	require.Contains(t, logs.String(), "errorType=*errors.errorString")
	require.NotContains(t, logs.String(), "secret")
}

func TestToolCacheWithoutDiscoveryIsUnavailable(t *testing.T) {
	t.Parallel()

	c := newToolCache(prepared(t, Upstream{}))
	_, err := c.listTools(t.Context(), discardLogger)
	require.ErrorIs(t, err, errToolListUnavailable)
	_, err = c.findTool(t.Context(), discardLogger, "a")
	require.ErrorIs(t, err, errToolListUnavailable)
}

func TestToolCacheWithNoUpstreamToolsIsDiscovered(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{list: listing()}
	c := newToolCache(prepared(t, Upstream{ClientFactory: upstream.factory(t)}))
	tools, err := c.listTools(t.Context(), discardLogger)
	require.NoError(t, err)
	require.Empty(t, tools)
	_, err = c.findTool(t.Context(), discardLogger, "a")
	require.ErrorIs(t, err, errToolNotFound)
}

func TestToolCacheSharesOneDiscovery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		names := []string{"a"}
		var attempts atomic.Int32
		c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
			attempts.Add(1)
			upstream := &fakeUpstream{list: listing(names...)}
			time.Sleep(time.Second)
			return upstream.session(t), nil
		}}))

		// The first caller starts the discovery and goes away. The discovery
		// continues for the other callers.
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := c.refresh(ctx, discardLogger)
			require.ErrorIs(t, err, context.Canceled)
		})
		synctest.Wait()
		for range 5 {
			wg.Go(func() {
				tools, err := c.listTools(t.Context(), discardLogger)
				require.NoError(t, err)
				require.Equal(t, "a", tools[0].Name)
			})
		}
		// The upstream adds a tool after the discovery started. The discovery
		// cannot show that the tool is unknown.
		names = []string{"a", "b"}
		wg.Go(func() {
			_, err := c.findTool(t.Context(), discardLogger, "b")
			require.ErrorIs(t, err, errToolListUnavailable)
		})
		synctest.Wait()
		cancel()
		wg.Wait()
		require.EqualValues(t, 1, attempts.Load())

		_, err := c.findTool(t.Context(), discardLogger, "b")
		require.NoError(t, err)
		require.EqualValues(t, 2, attempts.Load())
	})
}

func TestToolCacheDiscoveryTimeout(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		c := newToolCache(prepared(t, Upstream{ClientFactory: func(ctx context.Context) (*mcp.ClientSession, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}}))
		start := time.Now()
		require.ErrorIs(t, refreshErr(t.Context(), c), context.DeadlineExceeded)
		require.Equal(t, discoveryTimeout, time.Since(start))
		require.Equal(t, minDiscoveryBackoff, c.backoff)
	})
}

func TestListToolsServesTheLastListWhenDiscoveryHangs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		upstream := &fakeUpstream{list: listing("a")}
		var hang atomic.Bool
		c := newToolCache(prepared(t, Upstream{ClientFactory: func(ctx context.Context) (*mcp.ClientSession, error) {
			if hang.Load() {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return upstream.session(t), nil
		}}))
		_, err := c.listTools(t.Context(), discardLogger)
		require.NoError(t, err)

		time.Sleep(2 * maxPagesAge)
		require.Nil(t, c.recentToolsWith("a"))
		hang.Store(true)
		for range 2 {
			start := time.Now()
			tools, err := c.listTools(t.Context(), discardLogger)
			require.NoError(t, err)
			require.Equal(t, "a", tools[0].Name)
			require.Equal(t, discoveryWait, time.Since(start))
			// The later pages of the listing do not wait again.
			require.NotNil(t, c.recentToolsWith("a"))
		}
		// The discovery ends, and the backoff starts.
		time.Sleep(discoveryTimeout - 2*discoveryWait)
		synctest.Wait()
		require.Equal(t, minDiscoveryBackoff, c.backoff)
	})
}

// A last list without the tool cannot answer the call, so findTool waits for a
// slow discovery.
func TestFindToolWaitsForASlowDiscovery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		upstream := &fakeUpstream{list: listing("a")}
		c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
			time.Sleep(discoveryWait + time.Second)
			return upstream.session(t), nil
		}}))
		_, err := c.listTools(t.Context(), discardLogger)
		require.NoError(t, err)
		_, err = c.findTool(t.Context(), discardLogger, "removed")
		require.ErrorIs(t, err, errToolNotFound)
	})
}

func TestDiscoveryLogsAFailureAfterTheCallerStoppedWaiting(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var logs strings.Builder
		logger := log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil)))
		c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
			time.Sleep(10 * time.Second)
			return nil, &net.OpError{Op: "dial", Err: errors.New("secret")}
		}}))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := c.listTools(ctx, logger)
		require.ErrorIs(t, err, errToolListUnavailable)

		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Contains(t, logs.String(), "could not discover upstream MCP tools")
		require.Contains(t, logs.String(), "errorType=")
		require.NotContains(t, logs.String(), "secret")
	})
}

func TestPanicInClientFactoryIsAFailedDiscovery(t *testing.T) {
	t.Parallel()

	var logs strings.Builder
	logger := log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		panic("secret")
	}}))
	_, err := c.listTools(t.Context(), logger)
	require.ErrorIs(t, err, errToolListUnavailable)
	require.Equal(t, minDiscoveryBackoff, c.backoff)
	require.Contains(t, logs.String(), "TestPanicInClientFactoryIsAFailedDiscovery")
	require.NotContains(t, logs.String(), "secret")
}

func TestToolCacheBackoffAndRecovery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		fail := true
		upstream := &fakeUpstream{list: listing("recovered")}
		c := newToolCache(prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
			attempts++
			if fail {
				return nil, errors.New("private-token")
			}
			return upstream.session(t), nil
		}}))
		for i := range 9 {
			require.Error(t, refreshErr(t.Context(), c))
			expected := min(time.Second*time.Duration(1<<i), time.Minute)
			require.Equal(t, expected, c.backoff)
			wait := time.Until(c.nextDiscoveryAt)
			require.GreaterOrEqual(t, wait, expected/2)
			require.LessOrEqual(t, wait, expected)
			// Calls during the backoff do not reach the upstream.
			for range 5 {
				require.NoError(t, refreshErr(t.Context(), c))
			}
			require.Equal(t, i+1, attempts)
			time.Sleep(wait)
		}
		fail = false
		require.NoError(t, refreshErr(t.Context(), c))
		require.Zero(t, c.backoff)
		require.True(t, c.nextDiscoveryAt.IsZero())
		tools, err := c.listTools(t.Context(), discardLogger)
		require.NoError(t, err)
		require.Equal(t, "recovered", tools[0].Name)
	})
}

// toolCall is one run of the call Activity.
type toolCall struct {
	input callToolInput
	info  activity.Info
}

// runToolCall starts operation on the proxy service from a test Workflow. A
// recording Activity replaces the call Activity, so no upstream call runs.
func runToolCall(t *testing.T, u *Upstream, c *toolCache, operation string, input any) ([]toolCall, json.RawMessage, error) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	name := activityName(u.Service)
	var calls []toolCall
	env.RegisterActivityWithOptions(func(ctx context.Context, call callToolInput) (json.RawMessage, error) {
		calls = append(calls, toolCall{input: call, info: activity.GetInfo(ctx)})
		return json.RawMessage(`{"done":true}`), nil
	}, activity.RegisterOptions{Name: name})
	env.RegisterNexusService(newService(u, c, name))
	caller := func(ctx workflow.Context) (json.RawMessage, error) {
		var out json.RawMessage
		err := workflow.NewNexusClient("weather-endpoint", u.Service).
			ExecuteOperation(ctx, operation, input, workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Minute}).
			Get(ctx, &out)
		return out, err
	}
	env.RegisterWorkflow(caller)
	env.ExecuteWorkflow(caller)
	require.True(t, env.IsWorkflowCompleted())
	if err := env.GetWorkflowError(); err != nil {
		return calls, nil, err
	}
	var out json.RawMessage
	require.NoError(t, env.GetWorkflowResult(&out))
	return calls, out, nil
}

// weatherUpstream lists tools a and b, and counts the upstream connections.
type weatherUpstream struct {
	mu       sync.Mutex
	tools    []string
	connects atomic.Int32
}

func newWeatherUpstream(t *testing.T) (*weatherUpstream, *Upstream) {
	t.Helper()
	w := &weatherUpstream{tools: []string{"a", "b"}}
	fake := &fakeUpstream{list: func(ctx context.Context, p *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		w.mu.Lock()
		names := slices.Clone(w.tools)
		w.mu.Unlock()
		return listing(names...)(ctx, p)
	}}
	u := prepared(t, Upstream{Service: "weather", ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		w.connects.Add(1)
		return fake.session(t), nil
	}})
	return w, u
}

func (w *weatherUpstream) add(name string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tools = append(w.tools, name)
}

// requireHandlerError requires that err holds a Nexus handler error of type
// want.
func requireHandlerError(t *testing.T, err error, want nexus.HandlerErrorType) {
	t.Helper()
	var handlerErr *nexus.HandlerError
	require.ErrorAs(t, err, &handlerErr)
	require.Equal(t, want, handlerErr.Type)
}

func TestNewStartUsesOptionsAndStableIdentity(t *testing.T) {
	t.Parallel()

	_, weather := newWeatherUpstream(t)
	u := prepared(t, Upstream{Service: "weather", ClientFactory: weather.ClientFactory, ActivityOptionsOverrides: map[string]client.StartActivityOptions{
		"a": {ScheduleToCloseTimeout: time.Hour},
	}})
	c := newToolCache(u)
	require.NoError(t, refreshErr(t.Context(), c))
	calls, out, err := runToolCall(t, u, c, "a", map[string]any{"x": 1})
	require.NoError(t, err)
	require.JSONEq(t, `{"done":true}`, string(out))
	require.Len(t, calls, 1)
	require.Equal(t, "a", calls[0].input.Tool)
	require.JSONEq(t, `{"x":1}`, string(calls[0].input.Arguments))
	require.Regexp(t, "^mcp-outbound-weather-endpoint-weather-a-[0-9a-f-]+$", calls[0].info.ActivityID)
	require.Equal(t, defaultStartToCloseTimeout, calls[0].info.StartToCloseTimeout)
	// The test environment does not report the retry policy or priority of
	// the Activity. TestActivityOptionsDefaultsAndOverrides covers them.
	require.Equal(t, time.Hour, calls[0].info.ScheduleToCloseTimeout)
}

func TestUnknownToolAndMissingDiscovery(t *testing.T) {
	t.Parallel()

	u := prepared(t, Upstream{Service: "weather", ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		return nil, errors.New("offline")
	}})
	calls, _, err := runToolCall(t, u, newToolCache(u), "a", map[string]any{})
	requireHandlerError(t, err, nexus.HandlerErrorTypeUnavailable)
	require.Empty(t, calls)

	// A tool call fills an empty cache. A tool that the upstream does not list
	// is not found.
	_, u = newWeatherUpstream(t)
	calls, _, err = runToolCall(t, u, cacheWithActivity(u, false, nil), "missing", map[string]any{})
	requireHandlerError(t, err, nexus.HandlerErrorTypeNotFound)
	require.Empty(t, calls)
}

// cacheWithActivity returns a tool cache whose Activity check returns exists
// and err.
func cacheWithActivity(u *Upstream, exists bool, err error) *toolCache {
	c := newToolCache(u)
	c.activityExists = func(context.Context, temporalnexus.NexusClient, string) (bool, error) { return exists, err }
	return c
}

func TestRemovedToolReattachesToEarlierStart(t *testing.T) {
	t.Parallel()

	// The upstream does not list the tool, but the call has an Activity from
	// an earlier start. The retried start reattaches to it.
	_, u := newWeatherUpstream(t)
	calls, out, err := runToolCall(t, u, cacheWithActivity(u, true, nil), "removed", map[string]any{})
	require.NoError(t, err)
	require.JSONEq(t, `{"done":true}`, string(out))
	require.Len(t, calls, 1)

	// A failed check is retryable, because the tool can have an Activity.
	calls, _, err = runToolCall(t, u, cacheWithActivity(u, false, errors.New("unavailable")), "removed", map[string]any{})
	requireHandlerError(t, err, nexus.HandlerErrorTypeUnavailable)
	require.Empty(t, calls)
}

func TestCacheHitMakesNoUpstreamCallAndMissRefreshesOnce(t *testing.T) {
	t.Parallel()

	w, u := newWeatherUpstream(t)
	c := newToolCache(u)
	require.NoError(t, refreshErr(t.Context(), c))
	_, _, err := runToolCall(t, u, c, "a", map[string]any{})
	require.NoError(t, err)
	require.Equal(t, int32(1), w.connects.Load())

	// A tool that is new upstream is a cache miss, so the call refreshes once.
	w.add("c")
	_, _, err = runToolCall(t, u, c, "c", map[string]any{})
	require.NoError(t, err)
	require.Equal(t, int32(2), w.connects.Load())
}

func TestNewToolIsUnavailableUntilDiscoveryRecovers(t *testing.T) {
	t.Parallel()

	w, weather := newWeatherUpstream(t)
	var offline atomic.Bool
	u := prepared(t, Upstream{Service: "weather", ClientFactory: func(ctx context.Context) (*mcp.ClientSession, error) {
		if offline.Load() {
			return nil, errors.New("offline")
		}
		return weather.ClientFactory(ctx)
	}})
	c := cacheWithActivity(u, false, nil)
	_, _, err := runToolCall(t, u, c, "a", map[string]any{})
	require.NoError(t, err)

	// The upstream adds a tool while discovery fails. The first call refreshes
	// and fails. The second call is in the backoff, so it skips the refresh.
	// Neither call can tell the new tool from an unknown one.
	w.add("c")
	offline.Store(true)
	for range 2 {
		calls, _, err := runToolCall(t, u, c, "c", map[string]any{})
		requireHandlerError(t, err, nexus.HandlerErrorTypeUnavailable)
		require.Empty(t, calls)
	}

	// Discovery recovers after the backoff. The new tool starts, and a tool
	// that the fresh list does not have is not found.
	offline.Store(false)
	c.mu.Lock()
	c.nextDiscoveryAt = time.Time{}
	c.mu.Unlock()
	calls, _, err := runToolCall(t, u, c, "c", map[string]any{})
	require.NoError(t, err)
	require.Len(t, calls, 1)
	_, _, err = runToolCall(t, u, c, "missing", map[string]any{})
	requireHandlerError(t, err, nexus.HandlerErrorTypeNotFound)
}

func TestToolCallFillsAnEmptyCache(t *testing.T) {
	t.Parallel()

	w, u := newWeatherUpstream(t)
	calls, _, err := runToolCall(t, u, newToolCache(u), "a", map[string]any{})
	require.NoError(t, err)
	require.Equal(t, int32(1), w.connects.Load())
	require.Len(t, calls, 1)
}

func TestNullArgumentsBecomeEmptyObject(t *testing.T) {
	t.Parallel()

	_, u := newWeatherUpstream(t)
	calls, _, err := runToolCall(t, u, newToolCache(u), "b", nil)
	require.NoError(t, err)
	require.Len(t, calls, 1)
	require.JSONEq(t, `{}`, string(calls[0].input.Arguments))
}

func TestNonObjectArgumentsAreBadRequests(t *testing.T) {
	t.Parallel()

	for _, value := range []any{[]any{}, []int{1}, "text", 7, false} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			t.Parallel()

			_, u := newWeatherUpstream(t)
			calls, _, err := runToolCall(t, u, newToolCache(u), "a", value)
			requireHandlerError(t, err, nexus.HandlerErrorTypeBadRequest)
			require.Empty(t, calls)
		})
	}
}

func TestInvalidToolNamesAreNotFound(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"", "__temporal_internal"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, u := newWeatherUpstream(t)
			calls, _, err := runToolCall(t, u, newToolCache(u), name, map[string]any{})
			requireHandlerError(t, err, nexus.HandlerErrorTypeNotFound)
			require.Empty(t, calls)
		})
	}
}

// closedHandle is an Activity handle whose Activity already closed.
type closedHandle struct {
	client.ActivityHandle

	result string
}

func (h closedHandle) Get(_ context.Context, valuePtr any) error {
	return json.Unmarshal([]byte(h.result), valuePtr)
}

// A retried start of an Activity that already closed fails with
// ActivityExecutionAlreadyStarted. The test environment does not return that
// error, so this test calls closedResult directly.
func TestRetriedStartOfClosedActivityReturnsItsResult(t *testing.T) {
	t.Parallel()

	result, err := closedResult(t.Context(), closedHandle{result: `"earlier result"`})
	require.NoError(t, err)
	require.Equal(t, temporalnexus.NewSyncResult[any](json.RawMessage(`"earlier result"`)), result)
}

func runActivity(t *testing.T, u *Upstream, call callToolInput) (map[string]json.RawMessage, error) {
	t.Helper()
	return runActivityWithLogger(t, u, call, nil)
}

// runActivityWithLogger runs the call Activity. A nil logger keeps the test
// suite logger.
func runActivityWithLogger(t *testing.T, u *Upstream, call callToolInput, logger log.Logger) (map[string]json.RawMessage, error) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	if logger != nil {
		suite.SetLogger(logger)
	}
	env := suite.NewTestActivityEnvironment()
	fn := callToolActivity(u)
	env.RegisterActivity(fn)
	value, err := env.ExecuteActivity(fn, call)
	if err != nil {
		return nil, err
	}
	var result map[string]json.RawMessage
	require.NoError(t, value.Get(&result))
	return result, nil
}

func TestCallActivityReturnsMarkedToolResult(t *testing.T) {
	t.Parallel()

	var closes atomic.Int32
	upstream := &fakeUpstream{closes: &closes, call: func(_ context.Context, p *mcp.CallToolParams) (*mcp.CallToolResult, error) {
		if p.Name != "echo" {
			return nil, errors.New("unexpected tool")
		}
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: "detail"}, &mcp.ImageContent{Data: []byte{1, 2}, MIMEType: "image/png"}},
			StructuredContent: map[string]any{"x": 1},
			IsError:           true,
			Meta:              mcp.Meta{"trace": "id"},
		}, nil
	}}
	fields, err := runActivity(t, prepared(t, Upstream{ClientFactory: upstream.factory(t)}),
		callToolInput{Tool: "echo", Arguments: json.RawMessage(`{"x":1}`)})
	require.NoError(t, err)
	encoded, err := json.Marshal(fields)
	require.NoError(t, err)
	var result mcp.CallToolResult
	require.NoError(t, json.Unmarshal(encoded, &result))
	// A tool error is a result, not an Activity failure.
	require.True(t, result.IsError)
	require.Len(t, result.Content, 2)
	// The proxy keeps the _meta keys of the upstream and adds the result
	// format key.
	require.Equal(t, mcp.Meta{"trace": "id", wire.ResultFormatKey: wire.ResultFormatMCP}, result.Meta)
	require.Eventually(t, func() bool { return closes.Load() == 1 }, time.Second, time.Millisecond)
}

func TestCallActivitySendsEmptyContentArray(t *testing.T) {
	t.Parallel()

	upstream := &fakeUpstream{call: func(context.Context, *mcp.CallToolParams) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{}, nil
	}}
	result, err := callTool(t.Context(), prepared(t, Upstream{ClientFactory: upstream.factory(t)}), "empty", nil)
	require.NoError(t, err)
	require.JSONEq(t, `[]`, string(result["content"]))
	var meta map[string]any
	require.NoError(t, json.Unmarshal(result["_meta"], &meta))
	require.Equal(t, map[string]any{wire.ResultFormatKey: wire.ResultFormatMCP}, meta)
}

func TestCallActivityRejectsIncompleteResults(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"input_required", "task"} {
		var incomplete mcp.CallToolResult
		require.NoError(t, json.Unmarshal(fmt.Appendf(nil, `{"content":[],"resultType":%q}`, kind), &incomplete))
		upstream := &fakeUpstream{call: func(context.Context, *mcp.CallToolParams) (*mcp.CallToolResult, error) { return &incomplete, nil }}
		_, err := callTool(t.Context(), prepared(t, Upstream{ClientFactory: upstream.factory(t)}), "incomplete", nil)
		require.ErrorIs(t, err, errProtocol, kind)
		require.Equal(t, failureProtocol, defaultClassification(err).Type)
	}
}

func TestCallActivityFailuresHoldOnlyTheType(t *testing.T) {
	t.Parallel()

	u := prepared(t, Upstream{ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		return nil, fmt.Errorf("dial https://private.example.com?token=secret: %w", mcp.ErrConnectionClosed)
	}})
	var logs strings.Builder
	logger := log.NewStructuredLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	_, err := runActivityWithLogger(t, u, callToolInput{Tool: "echo"}, logger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, failureConnection, appErr.Type())
	require.False(t, appErr.NonRetryable())
	require.NotContains(t, err.Error(), "secret")
	// The log has the innermost error type and leaves out the error message.
	require.Contains(t, logs.String(), "tool=echo errorType=*errors.errorString")
	require.NotContains(t, logs.String(), "secret")

	// The hook can change the type and retryability.
	u.ClassifyError = func(_ error, def FailureClassification) FailureClassification {
		require.Equal(t, failureConnection, def.Type)
		return FailureClassification{Type: "CustomFailure"}
	}
	_, err = runActivity(t, u, callToolInput{Tool: "echo"})
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, "CustomFailure", appErr.Type())
	require.True(t, appErr.NonRetryable())

	// A hook that panics gives a configuration failure without its value.
	u.ClassifyError = func(error, FailureClassification) FailureClassification { panic("private-hook-value") }
	logs.Reset()
	_, err = runActivityWithLogger(t, u, callToolInput{Tool: "echo"}, logger)
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, failureConfiguration, appErr.Type())
	require.True(t, appErr.NonRetryable())
	require.NotContains(t, err.Error(), "private")
	// The log has the type of the panic value and leaves out the value.
	require.Contains(t, logs.String(), "ClassifyError panicked")
	require.Contains(t, logs.String(), "panicType=string")
	require.NotContains(t, logs.String(), "private")
}

// The real streamable HTTP client reports an HTTP error status without a
// JSON-RPC error body only as status text.
func TestStreamableHTTPErrorStatusIsUpstreamError(t *testing.T) {
	t.Parallel()

	for _, status := range []int{http.StatusUnauthorized, http.StatusServiceUnavailable, 520} {
		// The handler reads the request body first. Otherwise the server can
		// close the connection while the client still sends the body, and the
		// client sees a network error.
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(status)
		}))
		mcpClient := mcp.NewClient(&mcp.Implementation{Name: "proxy", Version: "1"}, nil)
		session, err := mcpClient.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
		if err == nil {
			_ = session.Close()
		}
		server.Close()
		require.Error(t, err, status)
		require.Equal(t, FailureClassification{Type: failureOther}, defaultClassification(err), status)
	}
}

// The real streamable HTTP client reports a connection that the server closes
// during the request as a URL error with EOF. It is a connection failure.
func TestStreamableHTTPClosedConnectionIsRetryable(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer server.Close()
	mcpClient := mcp.NewClient(&mcp.Implementation{Name: "proxy", Version: "1"}, nil)
	session, err := mcpClient.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: server.URL}, nil)
	if err == nil {
		_ = session.Close()
	}
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, FailureClassification{Type: failureConnection, Retryable: true}, defaultClassification(err))
}

func TestDefaultClassification(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		err       error
		failure   string
		retryable bool
	}{
		{os.ErrPermission, failureAuthentication, false},
		{&exec.Error{Name: "missing", Err: exec.ErrNotFound}, failureConfiguration, false},
		{&jsonrpc.Error{Code: jsonrpc.CodeInvalidParams}, failureProtocol, false},
		{&jsonrpc.Error{Code: jsonrpc.CodeInternalError}, failureOther, false},
		{&url.Error{Op: "Post", URL: "bad", Err: errors.New("unsupported protocol scheme")}, failureProtocol, false},
		{&url.Error{Op: "Post", URL: "upstream", Err: io.EOF}, failureConnection, true},
		{&url.Error{Op: "Post", URL: "upstream", Err: io.ErrUnexpectedEOF}, failureConnection, true},
		{fmt.Errorf("call: %w", mcp.ErrConnectionClosed), failureConnection, true},
		// modelcontextprotocol/go-sdk closes the connection after an HTTP
		// error status.
		{fmt.Errorf("%w: POST: %w", mcp.ErrConnectionClosed, errors.New("sending: Unauthorized")), failureOther, false},
		{fmt.Errorf("%w: POST: %w", mcp.ErrConnectionClosed, mcp.ErrSessionMissing), failureOther, false},
		{fmt.Errorf("%w: GET: %w: Service Unavailable", mcp.ErrConnectionClosed, &jsonrpc.Error{Code: codeTransportRejected}), failureOther, false},
		// net/http has no text for 520.
		{fmt.Errorf("%w: POST: %w", mcp.ErrConnectionClosed, errors.New("sending: ")), failureOther, false},
		{fmt.Errorf("%w: POST: %w", mcp.ErrConnectionClosed, errors.New("sending: exceeded 5 retries without progress")), failureConnection, true},
		// The go-sdk wraps a request that got no JSON-RPC response in its
		// transport-rejected error.
		{fmt.Errorf("POST: %w: %w", &jsonrpc.Error{Code: codeTransportRejected}, &net.OpError{Op: "dial", Err: errors.New("refused")}), failureConnection, true},
		{fmt.Errorf("%w: POST: Service Unavailable", &jsonrpc.Error{Code: codeTransportRejected}), failureOther, false},
		{fmt.Errorf("POST: %w: %w", &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams}, &jsonrpc.Error{Code: codeTransportRejected}), failureProtocol, false},
		{context.DeadlineExceeded, failureConnection, true},
		{errors.New("other"), failureOther, false},
	} {
		got := defaultClassification(test.err)
		require.Equal(t, FailureClassification{Type: test.failure, Retryable: test.retryable}, got, test.err.Error())
	}
}

// testRegistry records the registrations of the plugin.
type testRegistry struct {
	worker.Worker

	activities []string
	services   []*nexus.Service
}

func (r *testRegistry) RegisterActivityWithOptions(_ any, options activity.RegisterOptions) {
	r.activities = append(r.activities, options.Name)
}

func (r *testRegistry) RegisterNexusService(service *nexus.Service) {
	r.services = append(r.services, service)
}

func TestPluginRegistersHandlers(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	p, err := NewPlugin(Options{Upstreams: []Upstream{{Service: "tools", ClientFactory: func(context.Context) (*mcp.ClientSession, error) {
		calls.Add(1)
		return nil, errors.New("not connected")
	}}}})
	require.NoError(t, err)
	registry := &testRegistry{}
	started := false
	err = p.(*plugin).StartWorker(t.Context(), worker.PluginStartWorkerOptions{WorkerRegistry: registry},
		func(context.Context, worker.PluginStartWorkerOptions) error { started = true; return nil })
	require.NoError(t, err)
	require.True(t, started)
	// The Worker starts without discovery, so it starts while an upstream is
	// down.
	require.Zero(t, calls.Load())
	require.Equal(t, []string{"mcp-outbound.tools.call_upstream_tool"}, registry.activities)
	require.Len(t, registry.services, 1)
	require.NotNil(t, registry.services[0].Operation("list_tools"))
	// Every other name goes to the dynamic handler.
	require.NotNil(t, registry.services[0].Operation("any_tool"))
}
func TestDiscoveryChangesToolsWithoutReplacingHandlers(t *testing.T) {
	t.Parallel()

	names := []string{"a"}
	var gate bool
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	upstream := &fakeUpstream{list: func(ctx context.Context, _ *mcp.ListToolsParams) (*mcp.ListToolsResult, error) {
		if gate {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return listing(names...)(ctx, nil)
	}}
	u := prepared(t, Upstream{ClientFactory: upstream.factory(t)})
	c := newToolCache(u)
	service := newService(u, c, "call")
	require.NoError(t, refreshErr(t.Context(), c))

	names, gate = []string{"b"}, true
	done := make(chan error, 1)
	go func() { done <- refreshErr(t.Context(), c) }()
	<-entered
	// A running discovery does not change the published list.
	require.Contains(t, c.nameToTools, "a")
	releaseOnce()
	require.NoError(t, <-done)
	require.Contains(t, c.nameToTools, "b")
	require.NotContains(t, c.nameToTools, "a")
	// The handlers stay the same: list_tools plus the dynamic handler.
	require.NotNil(t, service.Operation("list_tools"))
	require.Equal(t, "b", service.Operation("b").Name())
}
