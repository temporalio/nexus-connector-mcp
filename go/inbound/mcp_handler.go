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
	// cache holds the merged tool list. It is nil with NeverCacheTools.
	cache *toolCache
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
				var cursor string
				if listReq, ok := req.(*mcp.ListToolsRequest); ok && listReq.Params != nil {
					cursor = listReq.Params.Cursor
				}
				return c.listTools(ctx, operationIDPrefix(req), cursor)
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
// the service, endpoint, and operation to prefix. owner is the owner hash of
// the verified caller, or "".
func operationID(r *route, prefix, operation, owner string) string {
	return newOperationID(strings.Join([]string{prefix, r.service.Name, r.service.Endpoint, operation}, "-"), owner)
}

// listTools returns the page of the merged tool list after cursor.
func (c *connector) listTools(ctx context.Context, prefix, cursor string) (*mcp.ListToolsResult, error) {
	var list *toolList
	var ttlMsLeft int
	var err error
	if c.cache == nil {
		list, err = c.routedTools(ctx, prefix, c.owner(ctx))
	} else {
		list, ttlMsLeft, err = c.cache.getPage(ctx, cursor)
	}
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
		// Middleware of the user can change the fields of a tool. The cache
		// keeps the tool, so return a copy. The copy shares nested values, such
		// as the schemas.
		tool := *t.tool
		tools = append(tools, &tool)
	}
	// The MCP SDK gives an empty cursor for a request without a cursor.
	if cursor != "" {
		var ok bool
		if tools, ok = wire.AfterCursor(tools, cursor); !ok {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("invalid cursor %q", cursor)}
		}
	}
	page, nextCursor, err := wire.ListToolsPage(tools, nil)
	if err != nil {
		return nil, err
	}
	// The server can require authentication, so a client must not share the
	// list with other users.
	return &mcp.ListToolsResult{
		Tools:      page,
		NextCursor: nextCursor,
		Cacheable:  mcp.Cacheable{TTLMs: ttlMsLeft, CacheScope: "private"},
	}, nil
}

// warnOnce logs msg at warn level the first time that the connector logs key,
// and at debug level after that. Clients call tools/list often, so the same
// warning at warn level on each call would flood the logs.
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
//
// prefix and owner go into the operation IDs. See operationID.
func (c *connector) routedTools(ctx context.Context, prefix, owner string) (*toolList, error) {
	listCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	lists := make([][]*mcp.Tool, len(c.routes))
	errs := make([]error, len(c.routes))
	var wg sync.WaitGroup
	for i, r := range c.routes {
		wg.Go(func() {
			if lists[i], errs[i] = c.listRoute(listCtx, r, prefix, owner); errs[i] != nil {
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
	list := &toolList{byName: map[string]routedTool{}}
	for i, r := range c.routes {
		for _, tool := range lists[i] {
			name := tool.Name
			if c.opts.PrefixToolNames || len(services[name]) > 1 {
				name = r.service.Name + "_" + tool.Name
			}
			if other, ok := list.byName[name]; ok {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("tool %q of service %q and tool %q of service %q both get the name %q",
					other.operation, other.route.service.Name, tool.Name, r.service.Name, name)}
			}
			renamed := *tool
			renamed.Name = name
			t := routedTool{tool: &renamed, route: r, operation: tool.Name}
			list.byName[name] = t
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
	// byName maps the name that the client sees to its entry in routed.
	byName map[string]routedTool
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

// listRoute runs list_tools on the service of r for each page and returns all
// tools. listToolsTimeout limits all pages together.
func (c *connector) listRoute(ctx context.Context, r *route, prefix, owner string) ([]*mcp.Tool, error) {
	ctx, cancel := context.WithTimeout(ctx, listToolsTimeout)
	defer cancel()
	// TODO(long-nt-tran): reevaluate whether we should chunk fetches in the
	// connector. This holds all pages of the service in memory.
	var tools []*mcp.Tool
	// The first page needs no input.
	var input any
	// A cursor that repeats would make the loop read pages until the timeout.
	seenCursors := map[string]bool{}
	for {
		page, err := c.listPage(ctx, r, prefix, owner, input)
		if err != nil {
			return nil, err
		}
		tools = append(tools, page.Tools...)
		if page.NextCursor == nil {
			break
		}
		if seenCursors[*page.NextCursor] {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("service %q returned cursor %q more than once", r.service.Name, *page.NextCursor)}
		}
		seenCursors[*page.NextCursor] = true
		input = wire.ListToolsInput{Cursor: page.NextCursor}
	}
	tools, err := checkTools(r.service.Name, tools)
	if err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
	}
	return tools, nil
}

// listPage runs list_tools on the service of r for one page.
func (c *connector) listPage(ctx context.Context, r *route, prefix, owner string, input any) (*toolPage, error) {
	operation := wire.ListToolsOperation
	h, err := r.nexus.start(ctx, operationID(r, prefix, operation, owner), operation, input, listToolsTimeout)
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
	page, err := decodePage(r.service.Name, out.value)
	if err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
	}
	return page, nil
}

// listToolsError maps a failed list_tools call on r to a JSON-RPC error.
func listToolsError(r *route, err error) *jsonrpc.Error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("list tools of service %q: %s", r.service.Name, err)}
}

// toolPage is a result of the list_tools operation. NextCursor is nil on the last
// page. mcp.ListToolsResult cannot tell a missing cursor from an empty one, and
// an empty string is a valid MCP cursor.
type toolPage struct {
	Tools      []*mcp.Tool `json:"tools"`
	NextCursor *string     `json:"nextCursor"`
}

// decodePage decodes the result of the list_tools operation.
//
// The result is one JSON object. All tools are elements of its "tools" array:
//
//	{"tools": [{"name": "lookup", "inputSchema": {...}}, ...]}
//
// Each element decodes as an [mcp.Tool]. Unknown fields are ignored. A missing
// "tools" field gives an empty list. decodePage does not check underneath
// inputSchema or outputSchema, since the MCP spec says these could be any object.
//
// It returns an error, and tools/list fails, when:
//   - the result is not one JSON object. An example is data after the object.
//   - a field has the wrong JSON type. An example is "name": 5.
func decodePage(svc string, raw []byte) (*toolPage, error) {
	var result toolPage
	if err := mcpwire.Decode(raw, &result); err != nil {
		return nil, fmt.Errorf("decode list_tools result of service %q: %w", svc, err)
	}
	return &result, nil
}

// checkTools checks the tools of all pages of a service. It accepts all tools or
// none. It returns an error, and tools/list fails, when:
//   - a tool is null or has a name that cannot be a tool name, such as an
//     empty name or a reserved operation name.
//   - two tools have the same name.
func checkTools(svc string, listed []*mcp.Tool) ([]*mcp.Tool, error) {
	// MCP requires "tools" to be an array. An empty list must not encode as
	// null.
	tools := []*mcp.Tool{}
	seen := map[string]bool{}
	for _, tool := range listed {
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
	}
	tool, err := c.resolveTool(ctx, prefix, req.Params.Name)
	if err != nil {
		return nil, err
	}
	if err := checkParamHeaders(ctx, tool.tool, args); err != nil {
		return nil, err
	}
	r, operation := tool.route, tool.operation
	h, err := r.nexus.start(ctx, operationID(r, prefix, operation, c.owner(ctx)), operation, args, 0)
	if err != nil {
		return mcpwire.Error(err.Error()), nil
	}

	// SEP-2663: the server decides when to create a task. It must not send
	// one to a client that did not declare the extension on the request.
	tasks := mcpwire.ClientSupportsTasks(req.Params.Meta) && c.opts.ReturnTaskAfter != NeverReturnTask
	if tasks && c.opts.ReturnTaskAfter == 0 {
		return mcpwire.NewCreateTaskResult(h.GetID()), nil
	}
	var budget time.Duration
	if tasks {
		budget = c.opts.ReturnTaskAfter
	}
	out, err := wait(ctx, h, budget)
	if ctx.Err() != nil {
		// The caller cancelled the tool call, so cancel the operation.
		if cancelErr := cancelOperation(ctx, h, "cancelled by MCP client"); cancelErr != nil {
			c.opts.Logger.Warn("could not cancel Nexus operation", "operation_id", h.GetID(), "error", cancelErr)
		}
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
	}
	if out.running {
		// The operation keeps running. The client reads it with tasks/get.
		return mcpwire.NewCreateTaskResult(h.GetID()), nil
	}
	return toCallToolResult(out), nil
}

// unknownTool answers tools/call for a tool that no service lists.
func unknownTool(name string) *jsonrpc.Error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("unknown tool %q", name)}
}

// resolveTool returns the tool that the client calls name.
//
// It reads the merged tool list, so a client can start only the operations
// that list_tools returns. A service can have other operations, and a name that
// is not in the list is an unknown tool. The list has no reserved operations,
// so a name with the prefix that looks like a reserved operation, such as
// "list_tools" for the tool "tools" of the service "list", is a tool.
func (c *connector) resolveTool(ctx context.Context, prefix, name string) (routedTool, error) {
	var tool routedTool
	var ok bool
	var err error
	if c.cache == nil {
		var list *toolList
		if list, err = c.routedTools(ctx, prefix, c.owner(ctx)); err == nil {
			tool, ok = list.byName[name]
		}
	} else {
		tool, ok, err = c.cache.find(ctx, name)
	}
	if err != nil {
		return routedTool{}, err
	}
	if !ok {
		return routedTool{}, unknownTool(name)
	}
	return tool, nil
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
