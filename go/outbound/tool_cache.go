package outbound

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporalnexus"
	"golang.org/x/sync/singleflight"
)

const (
	// minDiscoveryBackoff and maxDiscoveryBackoff bound the backoff
	// after a failed discovery.
	minDiscoveryBackoff = time.Second
	maxDiscoveryBackoff = time.Minute
	// discoveryTimeout limits one discovery.
	discoveryTimeout = 30 * time.Second
	// discoveryWait limits how long list_tools waits for a discovery when there
	// is a last successful list to serve. It is shorter than the deadline of a
	// Nexus request, which is about 10 seconds.
	discoveryWait = 5 * time.Second
	// maxPagesAge is the longest time that the later pages of list_tools come
	// from the list that listTools returned, without a discovery. Another Worker
	// can serve the first page, and a list that this Worker returned long ago can
	// differ from the list of that Worker.
	maxPagesAge = 30 * time.Second
)

var (
	// errToolListUnavailable means that the proxy has no current tool list
	// to answer from.
	errToolListUnavailable = errors.New("upstream tool list is not available")
	// errToolListInvalid means that discovery never succeeded, and the last
	// discovery got an invalid tool list.
	errToolListInvalid = errors.New("upstream tool list is not valid")
	// errToolNotFound means that the upstream tool list has no tool with the
	// name.
	errToolNotFound = errors.New("unknown upstream tool")
)

// toolCache holds the last complete tool list of one upstream. Each list_tools
// call refreshes it, and a tool call refreshes it on a cache miss. When
// discovery fails, it serves the last successful list. A published list is
// never changed, so readers share it without copies.
type toolCache struct {
	upstream *Upstream
	// flight shares one discovery between concurrent callers.
	flight singleflight.Group

	// Using RWMutex here, since this is probably a read-heavy cache.
	mu sync.RWMutex

	// tools is nil until discovery succeeds.
	// The reason why we keep this list separate from the map nameToTools
	// is because Go map doesn't preserve ordering. If the upstream provides
	// the list of tools in some order, for now we want to stably preserve it,
	// hence using this tools list.
	tools []*mcp.Tool
	// nameToTools maps each tool name to its entry in tools.
	nameToTools map[string]*mcp.Tool
	// lastReturnedAt is the last time that listTools returned the tools. It also
	// counts when discovery failed, so that each later page does not wait for
	// an upstream that is down.
	lastReturnedAt  time.Time
	nextDiscoveryAt time.Time
	backoff         time.Duration
	// invalid is true when the last discovery got an invalid tool list. A
	// retry gets the same list until the upstream changes.
	invalid bool

	// activityExists reports whether the Activity of a tool call exists. It is
	// a field so that tests can replace it, because the Workflow test
	// environment cannot describe an Activity.
	activityExists func(ctx context.Context, nc temporalnexus.NexusClient, id string) (bool, error)
}

func newToolCache(u *Upstream) *toolCache {
	return &toolCache{upstream: u, activityExists: describeActivity}
}

// refresh waits for a discovery, which replaces the tool list when it succeeds.
// Concurrent callers share one discovery. After a failure, it backs off with
// jitter, and calls during the backoff return without discovery.
//
// discovered reports whether a discovery that this call started succeeded. A
// discovery that was already running can miss a tool that is new upstream, so
// it does not count.
//
// The discovery continues when the caller goes away, because other callers can
// wait for it.
// The discovery logs its own failure, because it can fail after all callers
// stopped waiting. So callers can ignore err.
func (c *toolCache) refresh(ctx context.Context, logger log.Logger) (discovered bool, err error) {
	c.mu.RLock()
	nextDiscoveryAt := c.nextDiscoveryAt
	c.mu.RUnlock()
	if time.Now().Before(nextDiscoveryAt) {
		return false, nil
	}
	started := false
	done := c.flight.DoChan("", func() (any, error) {
		started = true
		discoveryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discoveryTimeout)
		defer cancel()
		err := c.discover(discoveryCtx)
		if err != nil {
			c.logFailure(logger, err)
		}
		return nil, err
	})
	select {
	case result := <-done:
		return started && result.Err == nil, result.Err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// discover reads all tool-list pages of the upstream. It replaces the tool
// list, or sets the backoff when it fails.
func (c *toolCache) discover(ctx context.Context) error {
	tools, err := listToolsNoPanic(ctx, c.upstream)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		_, c.invalid = errors.AsType[*invalidToolListError](err)
		var wait time.Duration
		c.backoff, wait = nextBackoff(c.backoff)
		c.nextDiscoveryAt = time.Now().Add(wait)
		return err
	}
	nameToTools := make(map[string]*mcp.Tool, len(tools))
	for _, tool := range tools {
		nameToTools[tool.Name] = tool
	}
	c.tools, c.nameToTools = tools, nameToTools
	c.nextDiscoveryAt, c.backoff, c.invalid = time.Time{}, 0, false
	return nil
}

// discoveryPanicError is a panic during discovery.
type discoveryPanicError struct {
	value any
	stack []byte
}

func (e *discoveryPanicError) Error() string { return fmt.Sprintf("discovery panicked: %v", e.value) }

// listToolsNoPanic runs listTools and returns a panic as an error. The discovery
// has its own goroutine, so the SDK does not recover a panic of the
// ClientFactory, and the panic would stop the process.
func listToolsNoPanic(ctx context.Context, u *Upstream) (tools []*mcp.Tool, err error) {
	defer func() {
		if value := recover(); value != nil {
			tools, err = nil, &discoveryPanicError{value: value, stack: debug.Stack()}
		}
	}()
	return listTools(ctx, u)
}

// nextBackoff implements exponential backoff with jitter for discovery
// retries. It avoids a retry storm when an upstream is down: each Worker
// skips discovery for a while after a failure, and the random wait keeps
// Workers from retrying at the same moment.
//
// backoff doubles from the previous backoff, from minDiscoveryBackoff up to
// maxDiscoveryBackoff. wait is a random duration in [backoff/2, backoff].
func nextBackoff(previous time.Duration) (backoff, wait time.Duration) {
	backoff = min(max(minDiscoveryBackoff, previous*2), maxDiscoveryBackoff)
	wait = backoff/2 + rand.N(backoff/2+1)
	return backoff, wait
}

// logFailure logs a failed discovery. The log leaves out the error message,
// because upstream errors can hold credentials and private URLs. The log has the
// error type.
func (c *toolCache) logFailure(logger log.Logger, err error) {
	fields := []any{"service", c.upstream.Service, "errorType", errorType(err)}
	if panicErr, ok := errors.AsType[*discoveryPanicError](err); ok {
		fields = append(fields, "stack", string(panicErr.stack))
	}
	logger.Warn("could not discover upstream MCP tools; using the last successful tool list", fields...)
}

// listTools runs discovery and returns the last successful tool list. If
// discovery never succeeded, it returns the error of discoveryError. If there is
// a list, it waits for the discovery up to discoveryWait.
func (c *toolCache) listTools(ctx context.Context, logger log.Logger) ([]*mcp.Tool, error) {
	c.mu.RLock()
	hasTools := c.tools != nil
	c.mu.RUnlock()
	waitCtx := ctx
	if hasTools {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, discoveryWait)
		defer cancel()
	}
	if _, err := c.refresh(waitCtx, logger); err != nil && waitCtx.Err() != nil && ctx.Err() == nil {
		logger.Warn("the discovery of upstream MCP tools is slow; using the last successful tool list", "service", c.upstream.Service)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tools == nil {
		return nil, c.discoveryError()
	}
	c.lastReturnedAt = time.Now()
	return c.tools, nil
}

// recentToolsWith returns the last successful tool list if it has the named tool
// and listTools returned within maxPagesAge. Otherwise it returns nil.
func (c *toolCache) recentToolsWith(name string) []*mcp.Tool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.nameToTools[name] == nil || time.Since(c.lastReturnedAt) > maxPagesAge {
		return nil
	}
	return c.tools
}

// discoveryError returns errToolListInvalid if the last discovery got an
// invalid tool list, and errToolListUnavailable otherwise. The caller holds
// c.mu.
func (c *toolCache) discoveryError() error {
	if c.invalid {
		return errToolListInvalid
	}
	return errToolListUnavailable
}

// findTool returns the named tool. A cache hit makes no upstream call. A cache
// miss refreshes the cache once. If discovery never succeeded, it returns the
// error of discoveryError. If the tool list of the refresh does not have the
// tool, it returns errToolNotFound.
//
// Only a discovery that started after this call shows that the upstream has no
// such tool. An older list can miss a tool that is new upstream. So if the
// refresh failed, was skipped, or joined a running discovery, a tool that is
// not in the list gives errToolListUnavailable, which the caller can retry.
func (c *toolCache) findTool(ctx context.Context, logger log.Logger, name string) (*mcp.Tool, error) {
	c.mu.RLock()
	tool := c.nameToTools[name]
	c.mu.RUnlock()
	if tool != nil {
		return tool, nil
	}

	discovered, _ := c.refresh(ctx, logger)
	c.mu.RLock()
	defer c.mu.RUnlock()
	switch {
	case c.tools == nil:
		return nil, c.discoveryError()
	case c.nameToTools[name] != nil:
		return c.nameToTools[name], nil
	case !discovered:
		return nil, errToolListUnavailable
	}
	return nil, errToolNotFound
}
