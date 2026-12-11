package inbound

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/temporalio/nexus-connector-mcp/go/inbound/internal/mcpwire"
	"github.com/temporalio/nexus-connector-mcp/go/internal/wire"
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
	connectorVersion = "0.0.0"
	// listToolsTimeout limits one list_tools call. list_tools is a sync
	// operation.
	listToolsTimeout = 30 * time.Second
)

// connector answers MCP tools/list and tools/call. It has one route for each
// configured Nexus service.
type connector struct {
	// opts is the NewServer copy of the options, with defaults applied.
	opts   *Options
	routes []*route
	// ops reads, describes, and cancels operations by ID.
	ops *nexusClient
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
	routed, err := c.routedTools(ctx, prefix)
	if err != nil {
		return nil, err
	}
	tools := make([]*mcp.Tool, 0, len(routed))
	for _, t := range routed {
		tools = append(tools, t.tool)
	}
	// TODO(long-nt-tran): cache the tool list. Refresh it on a timer and on
	// an unknown tool name, and keep a failed read for a short time.
	//
	// Each tools/list reads the tools from Nexus, and the tool list can
	// depend on the caller. Clients must not cache it or share it.
	return &mcp.ListToolsResult{Tools: tools, Cacheable: mcp.Cacheable{TTLMs: 0, CacheScope: "private"}}, nil
}

// routedTools runs list_tools on each service at the same time and merges the
// results in the order of Options.Services.
//
// It fails if any service fails, so a service that is down for a short time
// cannot change the names of the tools of the other services.
//
// A tool keeps its name, unless Options.PrefixToolNames is set or more than
// one service lists the name. Then the name is {service}_{tool}. Names that
// are still not unique fail the list.
func (c *connector) routedTools(ctx context.Context, prefix string) ([]routedTool, error) {
	lists := make([][]*mcp.Tool, len(c.routes))
	errs := make([]error, len(c.routes))
	var wg sync.WaitGroup
	for i, r := range c.routes {
		wg.Go(func() { lists[i], errs[i] = c.listRoute(ctx, r, prefix) })
	}
	wg.Wait()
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
	var routed []routedTool
	exposedBy := map[string]string{}
	for i, r := range c.routes {
		for _, tool := range lists[i] {
			name := tool.Name
			if c.opts.PrefixToolNames || len(services[name]) > 1 {
				name = r.service.Name + "_" + tool.Name
			}
			if other, ok := exposedBy[name]; ok {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("tool name %q is used by services %q and %q", name, other, r.service.Name)}
			}
			exposedBy[name] = r.service.Name
			renamed := *tool
			renamed.Name = name
			routed = append(routed, routedTool{tool: &renamed, route: r, operation: tool.Name})
		}
	}
	for name, names := range services {
		if len(names) > 1 && !c.opts.PrefixToolNames {
			c.opts.Logger.WarnContext(ctx, "more than one service lists the tool; the tool names get the service prefix", "tool", name, "services", names)
		}
	}
	return routed, nil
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
//   - a tool is null or has an empty name.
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
		if tool == nil || tool.Name == "" {
			return nil, fmt.Errorf("service %q returned a tool without a name", svc)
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
	name := req.Params.Name
	if name == "" || name == wire.ListToolsOperation {
		return nil, unknownTool(name)
	}
	r, operation, err := c.resolveTool(ctx, prefix, name)
	if err != nil {
		return nil, err
	}
	h, err := r.nexus.start(ctx, c.operationID(ctx, r, prefix, operation), operation, args, 0)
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

// resolveTool returns the route and the operation of the tool that the client
// calls name.
//
// With one service and no prefix, the tool name is the operation name, and no
// list is read. An operation that the service does not have fails, and the
// failure becomes a tool error. Otherwise the connector reads the merged tool
// list to find the service. A name that the list does not have is an unknown
// tool.
//
// TODO(long-nt-tran): resolve names from the cached tool list, so each
// tools/call does not run list_tools on every service, and a single service
// also rejects unknown tools.
func (c *connector) resolveTool(ctx context.Context, prefix, name string) (*route, string, error) {
	if len(c.routes) == 1 && !c.opts.PrefixToolNames {
		return c.routes[0], name, nil
	}
	routed, err := c.routedTools(ctx, prefix)
	if err != nil {
		return nil, "", err
	}
	for _, t := range routed {
		if t.tool.Name == name {
			if t.operation == wire.ListToolsOperation {
				break
			}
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
