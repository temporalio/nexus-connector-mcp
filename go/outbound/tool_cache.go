package outbound

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporalnexus"
)

const (
	// minDiscoveryBackoff and maxDiscoveryBackoff bound the backoff
	// after a failed discovery.
	minDiscoveryBackoff = time.Second
	maxDiscoveryBackoff = time.Minute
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

	// Using RWMutex here, since this is probably a read-heavy cache.
	mu sync.RWMutex

	// tools is nil until discovery succeeds.
	// The reason why we keep this list separate from the map nameToTools
	// is because Go map doesn't preserve ordering. If the upstream provides
	// the list of tools in some order, for now we want to stably preserve it,
	// hence using this tools list.
	tools []*mcp.Tool
	// nameToTools maps each tool name to its entry in tools.
	nameToTools     map[string]*mcp.Tool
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

// refresh reads all tool-list pages of the upstream. It replaces the tool
// list only when discovery succeeds, and then returns true. After a failure,
// it backs off with jitter, and calls during the backoff return false without
// discovery. The
// caller's context sets the deadline. Concurrent callers run their own
// discovery, and the last one to finish sets the tool list.
//
// TODO(long-nt-tran): use singleflight to share 1 listTools call across
// callers. Need to be careful which calls we can optimize away and which
// we always wanna reach upstream for.
func (c *toolCache) refresh(ctx context.Context) (discovered bool, err error) {
	c.mu.RLock()
	nextDiscoveryAt := c.nextDiscoveryAt
	c.mu.RUnlock()
	if time.Now().Before(nextDiscoveryAt) {
		return false, nil
	}
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		switch {
		case err == nil:
			c.nextDiscoveryAt, c.backoff, c.invalid = time.Time{}, 0, false
		case ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded):
			// A cancelled caller does not start a backoff. A failure or a
			// discovery timeout does.
			_, c.invalid = errors.AsType[*invalidToolListError](err)
			var wait time.Duration
			c.backoff, wait = nextBackoff(c.backoff)
			c.nextDiscoveryAt = time.Now().Add(wait)
		}
	}()

	tools, err := listTools(ctx, c.upstream)
	if err != nil {
		return false, err
	}
	nameToTools := make(map[string]*mcp.Tool, len(tools))
	for _, tool := range tools {
		nameToTools[tool.Name] = tool
	}
	c.mu.Lock()
	c.tools, c.nameToTools = tools, nameToTools
	c.mu.Unlock()
	return true, nil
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

// refreshAndLog runs refresh and logs a failure. It returns true if discovery
// succeeded. The log leaves out the error message, because upstream errors
// can hold credentials and private URLs. The log has the error type.
func (c *toolCache) refreshAndLog(ctx context.Context, logger log.Logger) bool {
	discovered, err := c.refresh(ctx)
	if err != nil && ctx.Err() == nil {
		logger.Warn("could not discover upstream MCP tools; using the last successful tool list", "service", c.upstream.Service, "errorType", errorType(err))
	}
	return discovered
}

// listTools runs discovery and returns the last successful tool list. If
// discovery never succeeded, it returns the error of discoveryError.
func (c *toolCache) listTools(ctx context.Context, logger log.Logger) ([]*mcp.Tool, error) {
	c.refreshAndLog(ctx, logger)
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.tools == nil {
		return nil, c.discoveryError()
	}
	return c.tools, nil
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
// Only the tool list of a successful refresh shows that the upstream has no
// such tool. An older list can miss a tool that is new upstream. So if the
// refresh failed or was skipped, a tool that is not in the list gives
// errToolListUnavailable.
func (c *toolCache) findTool(ctx context.Context, logger log.Logger, name string) (*mcp.Tool, error) {
	c.mu.RLock()
	tool := c.nameToTools[name]
	c.mu.RUnlock()
	if tool != nil {
		return tool, nil
	}

	discovered := c.refreshAndLog(ctx, logger)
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
