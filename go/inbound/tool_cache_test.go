package inbound

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
)

// cacheTest runs test in a synctest bubble with a connector for svcA. logs has
// the logs of the connector.
func cacheTest(t *testing.T, opts Options, test func(t *testing.T, fake *fakeClient, c *connector, logs *strings.Builder)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		var logs strings.Builder
		opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		fake := newFakeClient()
		test(t, fake, newConnector(fake, opts), &logs)
	})
}

// set changes a field of the fake while operations can run.
func (c *fakeClient) set(change func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	change()
}

// listReads returns how many list_tools operations started.
func (c *fakeClient) listReads() int {
	n := 0
	for _, name := range c.startedOperations() {
		if name == "list_tools" {
			n++
		}
	}
	return n
}

func TestToolListIsCachedForTheTTL(t *testing.T) {
	t.Parallel()

	for _, test := range []struct{ option, ttl time.Duration }{
		{0, 30 * time.Second},
		{time.Minute, time.Minute},
	} {
		cacheTest(t, Options{ToolListTTL: test.option}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
			first, err := c.listTools(t.Context(), testPrefix, "")
			require.NoError(t, err)
			require.EqualValues(t, test.ttl.Milliseconds(), first.TTLMs)

			// Later requests use the cached list. ttlMs is the time that is left.
			fake.set(func() { fake.toolList = tools("new") })
			time.Sleep(10 * time.Second)
			_, err = call(t.Context(), c, "lookup", "")
			require.NoError(t, err)
			second, err := c.listTools(t.Context(), testPrefix, "")
			require.NoError(t, err)
			require.Equal(t, first.Tools, second.Tools)
			require.EqualValues(t, (test.ttl - 10*time.Second).Milliseconds(), second.TTLMs)
			require.Equal(t, 1, fake.listReads())

			time.Sleep(test.ttl - 10*time.Second)
			require.Equal(t, []string{"new"}, listedNames(t, c))
			require.Equal(t, 2, fake.listReads())
		})
	}
}

func TestListToolsReturnsCopiesOfCachedTools(t *testing.T) {
	t.Parallel()

	c := newConnector(newFakeClient(), Options{})
	first, err := c.listTools(t.Context(), testPrefix, "")
	require.NoError(t, err)
	first.Tools[0].Name = "changed"
	require.Equal(t, []string{"lookup", "slow", "fails"}, listedNames(t, c))
}

func TestFailedReadServesTheLastList(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, logs *strings.Builder) {
		listedNames(t, c)
		fake.set(func() {
			fake.toolList = tools("new")
			fake.readError = serviceerror.NewUnavailable("read unavailable")
		})
		time.Sleep(DefaultToolListTTL)

		// One read fails. The next one is refreshInterval later.
		for range 3 {
			result, err := c.listTools(t.Context(), testPrefix, "")
			require.NoError(t, err)
			require.Equal(t, "lookup", result.Tools[0].Name)
			require.EqualValues(t, refreshInterval.Milliseconds(), result.TTLMs)
		}
		require.Equal(t, 2, fake.listReads())
		require.Equal(t, 1, strings.Count(logs.String(), "level=WARN"))
		require.Contains(t, logs.String(), "read unavailable")

		fake.set(func() { fake.readError = nil })
		time.Sleep(refreshInterval)
		require.Equal(t, []string{"new"}, listedNames(t, c))
	})
}

func TestListToolsServesTheLastListWhenTheReadIsSlow(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() {
			fake.toolList = tools("new")
			fake.listDelay = 2 * readWait
		})
		time.Sleep(DefaultToolListTTL)
		start := time.Now()
		result, err := c.listTools(t.Context(), testPrefix, "")
		require.NoError(t, err)
		require.Equal(t, readWait, time.Since(start))
		require.Equal(t, "lookup", result.Tools[0].Name)
		require.Zero(t, result.TTLMs)

		// The read continues, and its list replaces the last one.
		time.Sleep(readWait)
		synctest.Wait()
		require.Equal(t, []string{"new"}, listedNames(t, c))
		require.Equal(t, 2, fake.listReads())
	})
}

func TestCallToolWithAnOldListDoesNotWaitForTheRead(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() { fake.listDelay = time.Second })
		time.Sleep(DefaultToolListTTL)
		start := time.Now()
		_, err := call(t.Context(), c, "lookup", "")
		require.NoError(t, err)
		require.Zero(t, time.Since(start))

		// The call read the list in the background.
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, 2, fake.listReads())
		_, ttlMsLeft := c.cache.snapshot()
		require.EqualValues(t, DefaultToolListTTL.Milliseconds(), ttlMsLeft)
	})
}

func TestCallToolReadsTheListForANewName(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() {
			fake.toolList = tools("lookup", "late")
			fake.results["late"] = `{}`
		})
		_, err := call(t.Context(), c, "late", "")
		require.NoError(t, err)
		require.Equal(t, 2, fake.listReads())

		// Unknown names cause at most one read for each refreshInterval.
		for range 3 {
			_, err = call(t.Context(), c, "missing", "")
			requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown tool "missing"`)
		}
		require.Equal(t, 2, fake.listReads())
		time.Sleep(refreshInterval)
		_, err = call(t.Context(), c, "missing", "")
		requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown tool "missing"`)
		require.Equal(t, 3, fake.listReads())
	})
}

func TestCallToolFailsWhenTheReadForANewNameFails(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() { fake.readError = serviceerror.NewUnavailable("read unavailable") })
		// The name can be new, so the error does not say that it is unknown. The
		// later calls start no read.
		for range 3 {
			_, err := call(t.Context(), c, "late", "")
			requireRPCError(t, err, jsonrpc.CodeInternalError, "read unavailable")
		}
		require.Equal(t, 2, fake.listReads())
		// The failed read does not shorten the time that the list stays fresh.
		_, ttlMsLeft := c.cache.snapshot()
		require.EqualValues(t, DefaultToolListTTL.Milliseconds(), ttlMsLeft)
	})
}

// The refreshInterval limit for new names applies only while the list is fresh.
func TestCallToolReadsAnOldListForANewName(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{ToolListTTL: time.Second}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		_, err := call(t.Context(), c, "late", "")
		requireRPCError(t, err, jsonrpc.CodeInvalidParams, `unknown tool "late"`)
		fake.set(func() {
			fake.toolList = tools("late")
			fake.results["late"] = `{}`
		})
		time.Sleep(time.Second)
		_, err = call(t.Context(), c, "late", "")
		require.NoError(t, err)
	})
}

// The first caller starts the read after maxReadsForUnknownTool returns. A caller
// between the two waits for that read.
func TestMaxReadsForUnknownTool(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, _ *fakeClient, c *connector, _ *strings.Builder) {
		for _, want := range []int{2, 1} {
			maxReads, err := c.cache.maxReadsForUnknownTool()
			require.NoError(t, err)
			require.Equal(t, want, maxReads)
		}
	})
}

func TestConcurrentCallsToANewToolShareOneRead(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() {
			fake.listDelay = time.Second
			fake.toolList = tools("late")
			fake.results["late"] = `{}`
		})
		errs := make(chan error)
		for range 3 {
			go func() {
				_, err := call(t.Context(), c, "late", "")
				errs <- err
			}()
		}
		for range 3 {
			require.NoError(t, <-errs)
		}
		require.Equal(t, 2, fake.listReads())
	})
}

func TestFailedReadKeepsTheListFreshForAtMostTheTTL(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{ToolListTTL: time.Second}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		listedNames(t, c)
		fake.set(func() { fake.readError = serviceerror.NewUnavailable("read unavailable") })
		time.Sleep(time.Second)
		result, err := c.listTools(t.Context(), testPrefix, "")
		require.NoError(t, err)
		require.EqualValues(t, time.Second.Milliseconds(), result.TTLMs)
	})
}

func TestCallToolReadsAgainAfterItJoinsARunningRead(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		fake.set(func() { fake.listDelay = time.Second })
		go func() { _, _ = c.listTools(t.Context(), testPrefix, "") }()
		synctest.Wait()
		// The service adds a tool after the running read started.
		fake.set(func() {
			fake.toolList = tools("late")
			fake.results["late"] = `{}`
		})
		_, err := call(t.Context(), c, "late", "")
		require.NoError(t, err)
		require.Equal(t, 2, fake.listReads())
	})
}

func TestConcurrentCallersShareOneRead(t *testing.T) {
	t.Parallel()

	cacheTest(t, Options{}, func(t *testing.T, fake *fakeClient, c *connector, _ *strings.Builder) {
		fake.set(func() { fake.listDelay = time.Second })
		// The first caller starts the read and goes away. The read continues.
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := c.listTools(ctx, testPrefix, "")
			require.ErrorIs(t, err, context.Canceled)
		})
		synctest.Wait()
		for range 5 {
			wg.Go(func() {
				_, err := c.listTools(t.Context(), testPrefix, "")
				require.NoError(t, err)
			})
		}
		synctest.Wait()
		cancel()
		wg.Wait()
		require.Equal(t, 1, fake.listReads())
	})
}

func TestSharedReadHasNoCallerData(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	ctx := context.WithValue(t.Context(), requestExtraKey{}, &mcp.RequestExtra{TokenInfo: &auth.TokenInfo{UserID: "issuer#alice"}})
	_, err := newConnector(fake, Options{}).listTools(ctx, testPrefix, "")
	require.NoError(t, err)
	require.Regexp(t, `^mcp-inbound-cache-svc-a-ep-a-list_tools-[0-9a-f]{32}$`, fake.starts[0].ID)
	require.Nil(t, requestExtra(fake.startContexts[0]))
}

func TestNeverCacheToolsReadsTheListForEachRequest(t *testing.T) {
	t.Parallel()

	fake := newFakeClient()
	c := newConnector(fake, Options{ToolListTTL: NeverCacheTools})
	ctx := context.WithValue(t.Context(), requestExtraKey{}, &mcp.RequestExtra{TokenInfo: &auth.TokenInfo{UserID: "issuer#alice"}})
	result, err := c.listTools(ctx, testPrefix, "")
	require.NoError(t, err)
	require.Zero(t, result.TTLMs)
	_, err = call(ctx, c, "lookup", "")
	require.NoError(t, err)
	require.Equal(t, []string{"list_tools", "list_tools", "lookup"}, fake.startedOperations())
	// The read has the context of the caller, so the tools can depend on it.
	require.NotNil(t, requestExtra(fake.startContexts[0]))
	require.Contains(t, fake.starts[0].ID, ownerHash("issuer#alice"))
}
