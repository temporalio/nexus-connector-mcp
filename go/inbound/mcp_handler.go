package inbound

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/sdk/client"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
	"go.temporal.io/nexus-mcp/internal/wire"
)

const (
	// defaultConnectorName is the MCP server name when Options.ConnectorName
	// is empty.
	defaultConnectorName = "nexus-connector-mcp"
	// maxConnectorNameBytes limits Options.ConnectorName.
	maxConnectorNameBytes = 64
	// connectorVersion is the MCP server version and the version of this Go
	// module. The release workflows read it and tag go/v<connectorVersion>.
	// Change it only in a release pull request.
	connectorVersion = "0.1.0"
	// listToolsTimeout limits one list_tools call. list_tools is a sync
	// operation.
	listToolsTimeout = 30 * time.Second
	// maxToolNameLength is the longest tool name that MCP recommends.
	maxToolNameLength = 128
)

// connector answers MCP tools/list and tools/call. It has one route for each
// configured Nexus service.
type connector struct {
	// opts is the NewServer copy of the options, with defaults applied.
	opts   *Options
	routes []*route
	// ops reads, describes, and cancels operations by ID.
	ops operations
	// warned holds the keys of the tool-list warnings that were logged at
	// warn level. See warnOnce.
	warned sync.Map
}

// route starts operations on one Nexus service.
type route struct {
	service Service
	nexus   *nexusClient
}

// routedTool is a tool of the merged tool list and the route that serves it.
type routedTool struct {
	// tool has the name that the client sees.
	tool  *mcp.Tool
	route *route
	// operation is the tool name that the service lists.
	operation string
}

func newServer(c *connector) (*mcp.Server, error) {
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	caps.AddExtension(mcpwire.TasksExtension, map[string]any{})
	s := mcp.NewServer(
		&mcp.Implementation{Name: c.opts.ConnectorName, Version: connectorVersion},
		&mcp.ServerOptions{Capabilities: caps},
	)
	if err := addTaskMethods(s, c); err != nil {
		return nil, err
	}
	// The tool list comes from Nexus at request time, so no tool is
	// registered in the SDK. This middleware answers tools/list and
	// tools/call. The SDK answers all other methods, including the tasks/*
	// custom methods.
	s.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			// Options.CallerIdentity reads the token info from the context.
			ctx = context.WithValue(ctx, requestExtraKey{}, req.GetExtra())
			switch method {
			case "tools/list":
				return c.listTools(ctx, operationIDPrefix(req))
			case "tools/call":
				callReq, ok := req.(*mcp.CallToolRequest)
				if !ok {
					return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("unexpected request type %T", req)}
				}
				return c.callTool(ctx, operationIDPrefix(req), callReq)
			}
			return next(ctx, method, req)
		}
	})
	return s, nil
}

// owner returns the owner hash of the verified caller, or "".
func (c *connector) owner(ctx context.Context) string {
	if identity, ok := c.opts.CallerIdentity(ctx); ok && identity != "" {
		return ownerHash(identity)
	}
	return ""
}

// operationID returns a new operation ID for operation on route r. It adds
// the service, endpoint, and operation to prefix.
func (c *connector) operationID(ctx context.Context, r *route, prefix, operation string) string {
	return newOperationID(strings.Join([]string{prefix, r.service.Name, r.service.Endpoint, operation}, "-"), c.owner(ctx))
}

// listTools returns the merged tool list of all services.
func (c *connector) listTools(ctx context.Context, prefix string) (*mcp.ListToolsResult, error) {
	list, err := c.routedTools(ctx, prefix)
	if err != nil {
		return nil, err
	}
	// Log warnings only here. tools/call also reads the list, and a warning
	// on each call would flood the logs.
	for _, name := range slices.Sorted(maps.Keys(list.conflicts)) {
		services := list.conflicts[name]
		c.warnOnce(ctx, fmt.Sprintf("conflict %q %q", name, services),
			"more than one service lists the tool; the tool names get the service prefix", "tool", name, "services", services)
	}
	for _, t := range list.invalid {
		c.warnOnce(ctx, fmt.Sprintf("invalid %q %q", t.route.service.Name, t.tool.Name),
			"the tool name breaks the MCP tool name rules; the connector still serves the tool", "tool", t.tool.Name, "service", t.route.service.Name, "error", t.err)
	}
	tools := make([]*mcp.Tool, 0, len(list.routed))
	for _, t := range list.routed {
		tools = append(tools, t.tool)
	}
	// TODO(long-nt-tran): cache the tool list. Refresh it on a timer and on
	// an unknown tool name, and keep a failed read for a short time.
	//
	// Each tools/list reads the tools from Nexus, and the tool list can
	// depend on the caller. Clients must not cache it or share it.
	return &mcp.ListToolsResult{Tools: tools, Cacheable: mcp.Cacheable{TTLMs: 0, CacheScope: "private"}}, nil
}

// warnOnce logs msg at warn level the first time that the connector logs key,
// and at debug level after that. Clients call tools/list often and cannot
// cache the result, so the same warning at warn level on each call would
// flood the logs.
func (c *connector) warnOnce(ctx context.Context, key, msg string, args ...any) {
	level := slog.LevelDebug
	if _, logged := c.warned.LoadOrStore(key, struct{}{}); !logged {
		level = slog.LevelWarn
	}
	c.opts.Logger.Log(ctx, level, msg, args...)
}

// routedTools runs list_tools on each service at the same time and merges the
// results in the order of Options.Services.
//
// It fails if any service fails, so a service that is down for a short time
// cannot change the names of the tools of the other services. The first
// failure cancels the reads of the other list_tools calls. Their sync Nexus
// operations still run until they end or reach listToolsTimeout.
//
// A tool keeps its name, unless Options.PrefixToolNames is set or more than
// one service lists the name. Then the name is {service}_{tool}. Names that
// are still not unique fail the list.
//
// A name that breaks the MCP tool name rules is still served, as the MCP SDK
// does in Server.AddTool, and nexusmcp and the outbound connector accept such
// names. NewServer checks the service names, so only the tool part, or the
// length that the prefix adds, can break the rules.
func (c *connector) routedTools(ctx context.Context, prefix string) (*toolList, error) {
	listCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	lists := make([][]*mcp.Tool, len(c.routes))
	errs := make([]error, len(c.routes))
	var wg sync.WaitGroup
	for i, r := range c.routes {
		wg.Go(func() {
			if lists[i], errs[i] = c.listRoute(listCtx, r, prefix); errs[i] != nil {
				// Only the first cause is kept, so a call that this cancel
				// stops does not replace the error.
				cancel(errs[i])
			}
		})
	}
	wg.Wait()
	// While ctx is live, a cause of listCtx comes only from a failed
	// list_tools call. When ctx ended, each call has its own error, so return
	// the first in service order. The causes are not compared, because the
	// cause of ctx can be an error value that Go cannot compare.
	if ctx.Err() == nil {
		if cause := context.Cause(listCtx); cause != nil {
			return nil, cause
		}
	}
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}

	services := map[string][]string{}
	for i, r := range c.routes {
		for _, tool := range lists[i] {
			services[tool.Name] = append(services[tool.Name], r.service.Name)
		}
	}
	list := &toolList{}
	exposed := map[string]routedTool{}
	for i, r := range c.routes {
		for _, tool := range lists[i] {
			name := tool.Name
			if c.opts.PrefixToolNames || len(services[name]) > 1 {
				name = r.service.Name + "_" + tool.Name
			}
			if other, ok := exposed[name]; ok {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("tool %q of service %q and tool %q of service %q both get the name %q",
					other.operation, other.route.service.Name, tool.Name, r.service.Name, name)}
			}
			renamed := *tool
			renamed.Name = name
			t := routedTool{tool: &renamed, route: r, operation: tool.Name}
			exposed[name] = t
			list.routed = append(list.routed, t)
			if err := checkToolName(name); err != nil {
				list.invalid = append(list.invalid, invalidTool{routedTool: t, err: err})
			}
		}
	}
	if !c.opts.PrefixToolNames {
		list.conflicts = map[string][]string{}
		for name, names := range services {
			if len(names) > 1 {
				list.conflicts[name] = names
			}
		}
	}
	return list, nil
}

// toolList is the merged tool list of all services.
type toolList struct {
	routed []routedTool
	// conflicts maps each name that more than one service lists to those
	// services. It is empty when Options.PrefixToolNames is set.
	conflicts map[string][]string
	// invalid are the tools whose names break the MCP tool name rules.
	invalid []invalidTool
}

// invalidTool is a served tool whose name breaks the MCP tool name rules.
type invalidTool struct {
	routedTool
	err error
}

// checkToolName checks a tool name against the MCP rules. MCP tool names
// should have 1 to 128 characters from A-Z, a-z, 0-9, "_", "-", and ".".
func checkToolName(name string) error {
	if len(name) > maxToolNameLength {
		return fmt.Errorf("the name has more than %d characters", maxToolNameLength)
	}
	if r, ok := invalidToolNameRune(name); ok {
		return fmt.Errorf("the name has the character %q, which MCP tool names do not allow", r)
	}
	return nil
}

// invalidToolNameRune returns the first character of s that MCP tool names
// do not allow.
func invalidToolNameRune(s string) (rune, bool) {
	for _, r := range s {
		valid := 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '_' || r == '-' || r == '.'
		if !valid {
			return r, true
		}
	}
	return 0, false
}

// listRoute runs list_tools on the service of r and returns its tools.
func (c *connector) listRoute(ctx context.Context, r *route, prefix string) ([]*mcp.Tool, error) {
	ctx, cancel := context.WithTimeout(ctx, listToolsTimeout)
	defer cancel()
	operation := wire.ListToolsOperation
	h, err := r.nexus.start(ctx, c.operationID(ctx, r, prefix, operation), operation, nil, listToolsTimeout)
	if err != nil {
		return nil, listToolsError(r, err)
	}
	out, err := wait(ctx, h, 0)
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("did not complete in %s; check that the handler Worker runs", listToolsTimeout)
	}
	if err == nil {
		err = out.failure
	}
	if err != nil {
		return nil, listToolsError(r, err)
	}
	tools, err := checkTools(r.service.Name, out.value)
	if err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
	}
	return tools, nil
}

// listToolsError maps a failed list_tools call on r to a JSON-RPC error.
func listToolsError(r *route, err error) *jsonrpc.Error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("list tools of service %q: %s", r.service.Name, err)}
}

// checkTools decodes the result of the list_tools operation and checks the
// tool names.
//
// The result is one JSON object. All tools are elements of its "tools" array:
//
//	{"tools": [{"name": "lookup", "inputSchema": {...}}, ...]}
//
// Each element decodes as an [mcp.Tool]. Unknown fields are ignored. A missing
// "tools" field gives an empty list. checkTools does not check underneath
// inputSchema or outputSchema, since the MCP spec says these could be any object.
//
// checkTools accepts all tools or none. It returns an error, and tools/list
// fails, when:
//   - the result is not one JSON object. An example is data after the object.
//   - a field has the wrong JSON type. An example is "name": 5.
//   - a tool is null or has a name that cannot be a tool name, such as an
//     empty name or a reserved operation name.
//   - two tools have the same name.
func checkTools(svc string, raw []byte) ([]*mcp.Tool, error) {
	var result mcp.ListToolsResult
	if err := mcpwire.Decode(raw, &result); err != nil {
		return nil, fmt.Errorf("decode list_tools result of service %q: %w", svc, err)
	}
	// MCP requires "tools" to be an array. An empty list must not encode as
	// null.
	tools := []*mcp.Tool{}
	seen := map[string]bool{}
	for _, tool := range result.Tools {
		if tool == nil || strings.TrimSpace(tool.Name) == "" {
			return nil, fmt.Errorf("service %q returned a tool without a name", svc)
		}
		if !wire.IsToolName(tool.Name) {
			return nil, fmt.Errorf("service %q returned the reserved tool name %q", svc, tool.Name)
		}
		if seen[tool.Name] {
			return nil, fmt.Errorf("service %q returned tool %q more than once", svc, tool.Name)
		}
		seen[tool.Name] = true
		tools = append(tools, tool)
	}
	return tools, nil
}

// callTool runs a tool as a Nexus operation. A request with a requestState
// continues the operation of an earlier call.
func (c *connector) callTool(ctx context.Context, prefix string, req *mcp.CallToolRequest) (mcp.Result, error) {
	args := map[string]any{}
	if len(req.Params.Arguments) > 0 {
		err := mcpwire.Decode(req.Params.Arguments, &args)
		if err != nil {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("arguments must be a JSON object: %s", err)}
		}
		if args == nil {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "arguments must be a JSON object, not null"}
		}
		// The proxy would send the retry of the client to the upstream. The
		// upstream sees all callers as one client, so only this connector can
		// check that the request state belongs to the caller.
		if _, ok := args[wire.RetryKey]; ok {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("the argument %q is reserved", wire.RetryKey)}
		}
	}
	r, operation, err := c.resolveTool(ctx, prefix, req.Params.Name)
	if err != nil {
		return nil, err
	}
	start := func(retry *wire.Retry) (client.NexusOperationHandle, error) {
		input := args
		if retry != nil {
			input = maps.Clone(args)
			input[wire.RetryKey] = retry
		}
		return r.nexus.start(ctx, c.operationID(ctx, r, prefix, operation), operation, input, 0)
	}
	var h client.NexusOperationHandle
	if req.Params.RequestState != "" {
		if h, err = c.resumeTool(ctx, r, operation, req.Params, start); err != nil {
			return nil, err
		}
	} else if h, err = start(nil); err != nil {
		return mcpwire.Error(err.Error()), nil
	}

	// SEP-2663: the server decides when to create a task. It must not send
	// one to a client that did not declare the extension on the request.
	tasks := mcpwire.ClientSupportsTasks(req.Params.Meta) && c.opts.ReturnTaskAfter != NeverReturnTask
	if tasks && c.opts.ReturnTaskAfter == 0 {
		return mcpwire.NewCreateTaskResult(h.GetID()), nil
	}
	var out outcome
	var requests mcp.InputRequestMap
	for rounds := 1; ; rounds++ {
		switch {
		case tasks:
			// If the tool asks for input, tasks/get returns the requests.
			out, err = wait(ctx, h, c.opts.ReturnTaskAfter)
		case usesInputRequired(req):
			out, requests, err = c.waitOrAsk(ctx, h)
		default:
			out, err = c.waitAndElicit(ctx, h, req)
		}
		if ctx.Err() != nil {
			c.cancelCall(ctx, h, "cancelled by MCP client")
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, rpcError(err)
		}
		if len(requests) > 0 {
			return c.inputRequired(ctx, h, req.ClientCapabilities(), requests)
		}
		if out.running {
			// The operation keeps running. The client reads it with tasks/get.
			return mcpwire.NewCreateTaskResult(h.GetID()), nil
		}
		result := toCallToolResult(out)
		if !result.NeedsInput() {
			return result, nil
		}
		// The upstream of an outbound proxy asks for input. The operation is
		// closed, so there is nothing to cancel.
		if err := mcpwire.CheckInputRequests(req.ClientCapabilities(), result.InputRequests); err != nil {
			return nil, err
		}
		if tasks || usesInputRequired(req) {
			result.RequestState = h.GetID()
			return result, nil
		}
		if rounds > maxInputRounds {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("the tool asked for input more than %d times", maxInputRounds)}
		}
		retry, err := answerUpstream(ctx, req.Session, result)
		if err != nil {
			return nil, rpcError(err)
		}
		if h, err = start(retry); err != nil {
			return nil, rpcError(err)
		}
	}
}

// cancelCall cancels the operation of a tools/call that ends without its
// result.
func (c *connector) cancelCall(ctx context.Context, h client.NexusOperationHandle, reason string) {
	if err := cancelOperation(ctx, h, reason); err != nil {
		c.opts.Logger.Warn("could not cancel Nexus operation", "operation_id", h.GetID(), "error", err)
	}
}

// rpcError returns err if it is a JSON-RPC error, and an internal error with
// its message otherwise.
func rpcError(err error) error {
	if rpcErr, ok := errors.AsType[*jsonrpc.Error](err); ok {
		return rpcErr
	}
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
}

// unknownTool answers tools/call for a tool that no service lists.
func unknownTool(name string) *jsonrpc.Error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("unknown tool %q", name)}
}

// resolveTool returns the route and the operation of the tool that the client
// calls name.
//
// With one service and no prefix, the tool name is the operation name, and no
// list is read. A reserved operation name is an unknown tool. An operation
// that the service does not have fails, and the failure becomes a tool error.
// Otherwise the connector reads the merged tool list to find the service. A
// name that the list does not have is an unknown tool. The list has no
// reserved operations, so a name with the prefix that looks like a reserved
// operation, such as "list_tools" for the tool "tools" of the service "list",
// is a tool.
//
// TODO(long-nt-tran): resolve names from the cached tool list, so each
// tools/call does not run list_tools on every service, and a single service
// also rejects unknown tools.
func (c *connector) resolveTool(ctx context.Context, prefix, name string) (*route, string, error) {
	if len(c.routes) == 1 && !c.opts.PrefixToolNames {
		if !wire.IsToolName(name) {
			return nil, "", unknownTool(name)
		}
		return c.routes[0], name, nil
	}
	list, err := c.routedTools(ctx, prefix)
	if err != nil {
		return nil, "", err
	}
	for _, t := range list.routed {
		if t.tool.Name == name {
			return t.route, t.operation, nil
		}
	}
	return nil, "", unknownTool(name)
}

// toCallToolResult maps a closed operation to an MCP tool result. A failed
// operation becomes a tool result with isError set.
func toCallToolResult(out outcome) *mcp.CallToolResult {
	if out.failure != nil {
		return mcpwire.Error(out.failure.Error())
	}
	var value any
	if len(out.value) > 0 {
		if err := mcpwire.Decode(out.value, &value); err != nil {
			return mcpwire.Error("invalid operation result: " + err.Error())
		}
	}
	result, err := mcpwire.Result(value)
	if err != nil {
		return mcpwire.Error("invalid operation result: " + err.Error())
	}
	return result
}
