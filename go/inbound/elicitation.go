package inbound

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/sdk/client"

	"go.temporal.io/nexus-mcp/inbound/internal/mcpwire"
)

const (
	// minInputPoll and maxInputPoll limit the time between two reads of the
	// input requests of a running tool call. Each read is a Nexus operation, so
	// the time doubles from the first to the second.
	minInputPoll = time.Second
	maxInputPoll = 5 * time.Second
)

// errOtherTool reports a requestState whose operation runs another tool.
var errOtherTool = errors.New("the operation runs another tool")

// usesInputRequired reports whether the client of req knows the result type
// input_required. Such a client sends its protocol version in the _meta of each
// request. A client of an initialize handshake does not know it, whatever
// version it asked for, because the handshake accepts only earlier versions.
func usesInputRequired(req *mcp.CallToolRequest) bool {
	version, _ := req.Params.Meta[mcp.MetaKeyProtocolVersion].(string)
	return version >= statelessProtocolVersion
}

// waitAndElicit waits until the operation of h closes. It sends the input
// requests of the Workflow run to the client as elicitation/create, one at a
// time, while the tools/call of req still runs. It serves the clients that do
// not know input_required.
//
// The SDK has the same loop, but it does not run here, because this server
// answers tools/call in a middleware that wraps the SDK middleware.
func (c *connector) waitAndElicit(ctx context.Context, h client.NexusOperationHandle, req *mcp.CallToolRequest) (outcome, error) {
	for {
		out, requests, err := c.waitOrAsk(ctx, h)
		if err != nil || len(requests) == 0 {
			return out, err
		}
		var closed bool
		if err = mcpwire.CheckInputRequests(req.ClientCapabilities(), requests); err == nil {
			out, closed, err = c.elicit(ctx, h, req.Session, requests)
		}
		if err != nil {
			// The client does not know the operation, so it cannot answer
			// later. The Workflow would wait forever.
			if ctx.Err() == nil {
				c.cancelCall(ctx, h, "the MCP client did not answer the input request")
			}
			return outcome{}, err
		}
		if closed {
			return out, nil
		}
	}
}

// elicit sends one of requests to the client and the answer to the Workflow
// run. If the operation of h closes first, elicit stops and returns its outcome
// with closed set.
func (c *connector) elicit(ctx context.Context, h client.NexusOperationHandle, session *mcp.ServerSession, requests mcp.InputRequestMap) (out outcome, closed bool, err error) {
	key := slices.Min(slices.Collect(maps.Keys(requests)))
	// CheckInputRequests accepts only elicitations.
	params, _ := requests[key].(*mcp.ElicitParams)
	if params.Mode == "url" && params.ElicitationID == "" {
		// MCP 2025-11-25 requires this ID. MCP 2026-07-28 removed it, so the
		// Workflow does not set it.
		withID := *params
		withID.ElicitationID = key
		params = &withID
	}
	askCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	waited := make(chan error, 1)
	go func() {
		var err error
		if out, err = wait(askCtx, h, 0); err == nil {
			// The SDK also tells the client that the request is cancelled.
			// Over HTTP, the tools/call result can close the stream before
			// that message.
			cancel()
		}
		waited <- err
	}()
	answer, err := session.Elicit(askCtx, params)
	cancel()
	if waitErr := <-waited; waitErr == nil {
		return out, true, nil
	}
	if err != nil {
		// Do not wrap err. An error code of the client is not an error code of
		// this server.
		return outcome{}, false, fmt.Errorf("input request %q: %s", key, err.Error())
	}
	state, err := c.ops.describe(ctx, h.GetID())
	if err != nil {
		return outcome{}, false, err
	}
	return outcome{}, false, c.provideInput(ctx, state, mcp.InputResponseMap{key: answer})
}

// inputRequired returns the tools/call result that asks the client for input.
// The client sends tools/call again with the responses and the request state,
// which is the operation ID. If the client cannot answer requests,
// inputRequired cancels the operation, because it would wait forever.
func (c *connector) inputRequired(ctx context.Context, h client.NexusOperationHandle, caps *mcp.ClientCapabilities, requests mcp.InputRequestMap) (mcp.Result, error) {
	if err := mcpwire.CheckInputRequests(caps, requests); err != nil {
		c.cancelCall(ctx, h, "the MCP client cannot answer the input requests")
		return nil, err
	}
	return &mcp.CallToolResult{Content: []mcp.Content{}, InputRequests: requests, RequestState: h.GetID()}, nil
}

// resumeTool continues the operation of an earlier tools/call that returned
// input requests. It sends the input responses and returns the operation. The
// operation keeps the arguments of the first tools/call.
//
// The client controls the request state. It must be the ID of an operation
// that belongs to the caller and runs the tool of this request.
func (c *connector) resumeTool(ctx context.Context, r *route, operation string, params *mcp.CallToolParamsRaw) (client.NexusOperationHandle, error) {
	id := params.RequestState
	// The client gets the same error for all causes, so a caller cannot learn
	// which IDs exist.
	invalid := func(cause error) error {
		c.opts.Logger.DebugContext(ctx, "invalid requestState", "operation_id", id, "reason", cause.Error())
		return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "invalid requestState"}
	}
	if err := checkOperationID(id, c.owner(ctx)); err != nil {
		return nil, invalid(err)
	}
	h := c.ops.handle(id)
	state, err := c.ops.describe(ctx, id)
	if err == nil && (c.routeOf(state) != r || state.operation != operation) {
		err = errOtherTool
	}
	if errors.Is(err, errOperationNotFound) || errors.Is(err, errOtherTool) {
		return nil, invalid(err)
	}
	if err != nil {
		return nil, rpcError(err)
	}
	err = c.provideInput(ctx, state, params.InputResponses)
	if err == nil {
		return h, nil
	}
	if ctx.Err() != nil {
		c.cancelCall(ctx, h, "cancelled by MCP client")
		return nil, ctx.Err()
	}
	// The operation keeps running, so the client can send the answers again.
	return nil, rpcError(err)
}

// waitOrAsk waits until the operation of h closes, or until the Workflow run
// that backs it has input requests. It returns the outcome or the requests.
func (c *connector) waitOrAsk(ctx context.Context, h client.NexusOperationHandle) (outcome, mcp.InputRequestMap, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	polled := make(chan mcp.InputRequestMap, 1)
	go func() {
		requests := c.pollInputRequests(waitCtx, h.GetID())
		if len(requests) > 0 {
			// Stop the wait. A poll that ends without requests must not stop
			// it.
			cancel()
		}
		polled <- requests
	}()
	out, err := wait(waitCtx, h, 0)
	cancel()
	requests := <-polled
	if err != nil && ctx.Err() == nil && len(requests) > 0 {
		return outcome{}, requests, nil
	}
	return out, nil, err
}

// pollInputRequests reads the input requests of the operation id until there
// are some. It returns nil when ctx ends, or when the handler has no
// get_input_requests operation. Temporal does not report an input request to
// the connector, because the operation keeps running.
func (c *connector) pollInputRequests(ctx context.Context, id string) mcp.InputRequestMap {
	var state opState
	for delay := minInputPoll; ; delay = min(2*delay, maxInputPoll) {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		if state.run == nil {
			// The operation gets its Workflow link when the handler has started
			// the Workflow. An operation without a Workflow never gets one.
			var err error
			if state, err = c.ops.describe(ctx, id); err != nil || state.run == nil {
				continue
			}
		}
		requests, err := c.inputRequests(ctx, c.routeOf(state), state.run)
		if len(requests) > 0 || isHandlerNotFound(err) {
			return requests
		}
	}
}
