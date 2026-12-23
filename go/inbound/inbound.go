// Package inbound serves Nexus operations as MCP tools.
//
// [NewServer] returns a standard [mcp.Server]. The user supplies the Temporal
// client, the Nexus services and their endpoints, authentication middleware,
// and the server lifecycle. The user serves the returned server over Streamable HTTP
// or stdio with the MCP SDK transports.
//
// Each tool call starts a standalone Nexus operation in the connector
// namespace and waits for its result. Clients that support the MCP tasks
// extension can receive a task while the operation continues.
package inbound

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/sdk/client"
)

const (
	// NeverReturnTask is an [Options.ReturnTaskAfter] value. The connector waits
	// for the operation to complete or for the caller to cancel. It never returns
	// a task.
	NeverReturnTask time.Duration = -1

	// DefaultToolListTTL is the default of [Options.ToolListTTL].
	DefaultToolListTTL = 30 * time.Second
	// NeverCacheTools is an [Options.ToolListTTL] value. The connector reads the
	// tool list from the services for each tools/list and tools/call.
	NeverCacheTools time.Duration = -1
)

// Service is one route from the connector to a Nexus service.
type Service struct {
	// Name is the Nexus service name. Required.
	Name string

	// Endpoint is the Nexus endpoint name used to reach the service.
	// Required.
	Endpoint string
}

// Options configures [NewServer].
type Options struct {
	// Client is the Temporal client. The connector starts the Nexus
	// operations in the namespace of Client. Required. Its data converter
	// must match the payload encoding of the Nexus handlers.
	Client client.Client

	// Services lists the Nexus services whose tools the connector serves.
	// At least one is required, and each name can appear once. tools/list
	// merges the tools of all services. tools/call starts the operation of
	// the service that lists the tool. With more than one service, or with
	// PrefixToolNames, a service name can start tool names, so NewServer
	// rejects a name with characters that MCP tool names cannot have (A-Z,
	// a-z, 0-9, "_", "-", and "." are valid) or with more than 126
	// characters. A tool name that breaks the MCP tool name rules is served,
	// and tools/list logs a warning.
	Services []Service

	// PrefixToolNames exposes every tool as {service}_{tool}. When false, a
	// tool keeps its name, unless more than one service lists that name.
	// Each of those tools then gets the prefix, and the connector logs a
	// warning. Set it to keep tool names stable when services are added.
	PrefixToolNames bool

	// ConnectorName is an optional logical deployment name. Use the same
	// name across replicas.
	ConnectorName string

	// Logger receives connector logs. Defaults to slog.Default(). With
	// stdio, stdout is reserved for MCP.
	Logger *slog.Logger

	// ReturnTaskAfter sets how long the connector waits before it returns
	// a task to a client that supports the MCP tasks extension.
	//   - 0 (default): return a task right after the operation starts.
	//   - Positive: wait up to this duration. Return the tool result if it
	//     is ready. Otherwise return a task.
	//   - NeverReturnTask: never return a task.
	//   - Other negative values are invalid.
	//
	// It is not an operation execution timeout.
	ReturnTaskAfter time.Duration

	// ToolListTTL sets how long the connector caches the tool list. Use
	// NeverCacheTools to turn the cache off. Other negative values are invalid.
	//
	// default: DefaultToolListTTL (30 seconds)
	//
	// All callers share the cached list. The connector reads it with a context
	// that has no caller data, such as the token info. Use NeverCacheTools if
	// the tools of a service depend on the caller.
	//
	// Middleware can set the fields of a tool in a tools/list result. The cache
	// shares the nested values, such as InputSchema and Meta, so middleware must
	// replace them and not change them in place.
	ToolListTTL time.Duration

	// CallerIdentity returns the verified caller identity as
	// issuer#subject. The connector uses it for task ownership checks.
	// The default reads the MCP SDK token info from the request context.
	// Set it when the user uses other authentication middleware.
	CallerIdentity func(context.Context) (string, bool)
}

// NewServer validates opts and returns an MCP server that maps MCP requests
// to standalone Nexus operations.
func NewServer(opts Options) (*mcp.Server, error) {
	if opts.Client == nil {
		return nil, errors.New("inbound: Options.Client is required")
	}
	if err := checkServices(opts.Services, opts.PrefixToolNames || len(opts.Services) > 1); err != nil {
		return nil, err
	}
	if opts.ReturnTaskAfter < 0 && opts.ReturnTaskAfter != NeverReturnTask {
		return nil, errors.New("inbound: Options.ReturnTaskAfter must be zero, positive, or NeverReturnTask")
	}
	if opts.ToolListTTL < 0 && opts.ToolListTTL != NeverCacheTools {
		return nil, errors.New("inbound: Options.ToolListTTL must be zero, positive, or NeverCacheTools")
	}
	if len(opts.ConnectorName) > maxConnectorNameBytes {
		return nil, fmt.Errorf("inbound: Options.ConnectorName must be at most %d bytes", maxConnectorNameBytes)
	}

	if opts.ConnectorName == "" {
		opts.ConnectorName = defaultConnectorName
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.ToolListTTL == 0 {
		opts.ToolListTTL = DefaultToolListTTL
	}
	if opts.CallerIdentity == nil {
		opts.CallerIdentity = tokenInfoIdentity
	}
	c, err := buildConnector(&opts)
	if err != nil {
		return nil, fmt.Errorf("inbound: %w", err)
	}
	return newServer(c)
}

// checkServices checks Options.Services. With prefix, a service name can
// start tool names, so it can have only characters of MCP tool names, and it
// must leave room for a tool name. prefix is true with PrefixToolNames or
// with more than one service, where a name conflict adds the prefix.
func checkServices(services []Service, prefix bool) error {
	if len(services) == 0 {
		return errors.New("inbound: Options.Services needs at least one service")
	}
	seen := map[string]bool{}
	for i, s := range services {
		if strings.TrimSpace(s.Name) == "" || strings.TrimSpace(s.Endpoint) == "" {
			return fmt.Errorf("inbound: Options.Services[%d] needs a Name and an Endpoint", i)
		}
		// The name becomes part of tool names, and " a" and "a" must not be
		// two services.
		if s.Name != strings.TrimSpace(s.Name) || s.Endpoint != strings.TrimSpace(s.Endpoint) {
			return fmt.Errorf("inbound: Options.Services[%d] has spaces around its Name or Endpoint", i)
		}
		if r, ok := invalidToolNameRune(s.Name); prefix && ok {
			return fmt.Errorf("inbound: Options.Services[%d] has the name %q with the character %q, which tool names cannot have; the name can start tool names", i, s.Name, r)
		}
		// The prefix is the name and "_". A tool name needs at least one more
		// character.
		if prefix && len(s.Name)+2 > maxToolNameLength {
			return fmt.Errorf("inbound: Options.Services[%d] has a name of %d characters; the name can start tool names, so it can have at most %d", i, len(s.Name), maxToolNameLength-2)
		}
		// The service name is the prefix of conflicting tool names, so it
		// must identify one route.
		if seen[s.Name] {
			return fmt.Errorf("inbound: Options.Services has service %q more than once", s.Name)
		}
		seen[s.Name] = true
	}
	return nil
}

// buildConnector returns a connector with one route for each service in
// opts.Services. opts must have its defaults applied.
func buildConnector(opts *Options) (*connector, error) {
	c := &connector{opts: opts, ops: operations{client: opts.Client}}
	for _, s := range opts.Services {
		nexus, err := newNexusClient(opts.Client, s.Endpoint, s.Name)
		if err != nil {
			return nil, err
		}
		c.routes = append(c.routes, &route{service: s, nexus: nexus})
	}
	if opts.ToolListTTL != NeverCacheTools {
		c.cache = &toolCache{ttl: opts.ToolListTTL, logger: opts.Logger, read: func(ctx context.Context) (*toolList, error) {
			return c.routedTools(ctx, idPrefix+"-cache", "")
		}}
	}
	return c, nil
}
