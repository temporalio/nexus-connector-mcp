package inbound

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	// defaultToolListTTL is the Options.ToolListTTL default.
	defaultToolListTTL = 30 * time.Second
	// refreshInterval limits how often the cache reads the tool list again when
	// there is a last list. A failed read keeps that list fresh for this time, or
	// for the TTL if it is shorter. While the list is fresh, names that are not
	// in it start at most one read per refreshInterval.
	refreshInterval = 5 * time.Second
	// readWait limits how long tools/list waits for a read when there is a last
	// list to serve.
	readWait = 5 * time.Second
	// maxPagesAge is the longest time that the later pages of tools/list come
	// from the list that getPage returned, without a read. Another connector
	// instance can serve the first page, and a list that this instance returned
	// long ago can differ from the list of that instance.
	maxPagesAge = 30 * time.Second
)

// toolCache holds the last merged tool list. Concurrent callers share one
// read. A published list is never changed, so readers share it without copies.
type toolCache struct {
	ttl time.Duration
	// read reads the list of all services. Its context has no values of a
	// caller, because all callers get the list.
	read   func(context.Context) (*toolList, error)
	logger *slog.Logger
	flight singleflight.Group

	mu sync.Mutex
	// list is nil until a read succeeds.
	list *toolList
	// listedAt is the last time that getPage returned the list. It also counts
	// when a read failed, so that each later page does not wait for a service
	// that is down.
	listedAt time.Time
	// expiresAt is when the next get reads the list again.
	expiresAt time.Time
	// nextMissAt is the earliest time that a name that is not in the list
	// causes another read.
	nextMissAt time.Time
	// reading is true while a read runs.
	reading bool
	// readErr is the error of the last read, or nil.
	readErr error
}

// snapshot returns the last list, or nil, and how long it stays fresh.
func (c *toolCache) snapshot() (*toolList, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.list, max(0, time.Until(c.expiresAt))
}

// get returns the tool list and how long it stays fresh. It reads the list
// when the last one is older than the TTL. If that read fails or takes longer
// than readWait, it returns the last list. A slow read continues.
func (c *toolCache) get(ctx context.Context) (*toolList, time.Duration, error) {
	list, fresh := c.snapshot()
	if list != nil && fresh > 0 {
		return list, fresh, nil
	}
	waitCtx := ctx
	if list != nil {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, readWait)
		defer cancel()
	}
	_, err := c.refresh(waitCtx)
	if ctx.Err() != nil {
		return nil, 0, ctx.Err()
	}
	list, fresh = c.snapshot()
	if list == nil {
		return nil, 0, err
	}
	return list, fresh, nil
}

// getPage returns the tool list for the page after cursor, and how long it stays
// fresh. A later page comes from the last list if getPage returned it recently
// and it has the cursor. Otherwise getPage runs get.
func (c *toolCache) getPage(ctx context.Context, cursor string) (*toolList, time.Duration, error) {
	c.mu.Lock()
	recent := time.Since(c.listedAt) <= maxPagesAge
	c.mu.Unlock()
	if list, fresh := c.snapshot(); cursor != "" && recent && list != nil {
		if _, ok := list.byName[cursor]; ok {
			return list, fresh, nil
		}
	}
	list, fresh, err := c.get(ctx)
	if err == nil {
		c.mu.Lock()
		c.listedAt = time.Now()
		c.mu.Unlock()
	}
	return list, fresh, err
}

// find returns the tool that the client calls name.
//
// A name in the last list needs no read, also when the list is older than the
// TTL. The list is then read in the background, so a service that is down does
// not delay calls to the others. A name that is not in the list can be new, so
// find reads the list before it reports that the tool is unknown.
func (c *toolCache) find(ctx context.Context, name string) (tool routedTool, ok bool, err error) {
	// A read that started before this call can miss a new tool. So if the
	// first read was already running, read once more.
	reads := 2
	list, fresh := c.snapshot()
	if list != nil {
		if tool, ok := list.byName[name]; ok {
			if fresh == 0 {
				c.start()
			}
			return tool, true, nil
		}
		if fresh > 0 {
			if reads, err = c.missReads(); err != nil {
				return routedTool{}, false, err
			}
		}
	}
	for range reads {
		started, err := c.refresh(ctx)
		if err != nil {
			return routedTool{}, false, err
		}
		list, _ := c.snapshot()
		if tool, ok := list.byName[name]; ok || started {
			return tool, ok, nil
		}
	}
	// A read can end after the first lookup and before missReads.
	list, _ = c.snapshot()
	tool, ok = list.byName[name]
	return tool, ok, nil
}

// missReads returns how many reads a name that is not in the list can wait for.
// Such names start a read at most once per refreshInterval. Between these reads,
// a name waits only for a read that is already running. That read can miss a tool
// that is newer than the read, and then the tool stays unknown until the next
// read. If no read is running and the last one failed, the name can be new, so
// missReads returns the error.
func (c *toolCache) missReads() (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	switch {
	case !now.Before(c.nextMissAt):
		c.nextMissAt = now.Add(refreshInterval)
		// The caller starts the read next. Set reading now, so that other
		// callers wait for it.
		c.reading = true
		return 2, nil
	case c.reading:
		return 1, nil
	}
	return 0, c.readErr
}

// refresh waits for a read of the list. started reports whether this call
// started the read. Otherwise the read was already running.
func (c *toolCache) refresh(ctx context.Context) (started bool, err error) {
	done, startedHere := c.start()
	select {
	case result := <-done:
		return *startedHere, result.Err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// start starts a read, or joins the running one. The read continues when the
// caller goes away, because other callers can wait for it. The caller can read
// started after done has a result.
func (c *toolCache) start() (done <-chan singleflight.Result, started *bool) {
	started = new(bool)
	return c.flight.DoChan("", func() (any, error) {
		*started = true
		return nil, c.load()
	}), started
}

// load reads the list and stores it. When the read fails, the last list stays
// fresh for refreshInterval, or for the TTL if that is shorter.
func (c *toolCache) load() error {
	c.mu.Lock()
	c.reading = true
	c.mu.Unlock()
	list, err := c.read(context.Background())
	// Log without the lock, so that a slow log handler does not block the
	// callers that use the last list.
	if hasList := c.store(list, err); err != nil && hasList {
		c.logger.Warn("could not read the tool list; using the last list", "error", err)
	}
	return err
}

// store stores the result of a read. It reports whether there is a list.
func (c *toolCache) store(list *toolList, err error) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reading, c.readErr = false, err
	if err == nil {
		c.list, c.expiresAt = list, time.Now().Add(c.ttl)
	} else if retryAt := time.Now().Add(min(refreshInterval, c.ttl)); retryAt.After(c.expiresAt) {
		c.expiresAt = retryAt
	}
	return c.list != nil
}
