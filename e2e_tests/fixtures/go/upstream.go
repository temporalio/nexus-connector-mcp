package gofixtures

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/temporalio/nexus-connector-mcp/e2e_tests/contract"
)

const (
	// UpstreamEcho echoes the message with the kind "upstream".
	UpstreamEcho = "echo"
	// UpstreamToolError returns a tool result with isError set.
	UpstreamToolError = "tool_error"
	// UpstreamBroken is listed, but tools/call for it returns a JSON-RPC
	// error.
	UpstreamBroken = "broken"
	// UpstreamUnauthorized is listed, but tools/call for it gets HTTP 401
	// with no JSON-RPC body.
	UpstreamUnauthorized = "unauthorized"
	// UpstreamUnavailable is listed, but tools/call for it gets HTTP 503
	// with no JSON-RPC body.
	UpstreamUnavailable = "unavailable"
	// KindUpstream is the output kind of the upstream tools.
	KindUpstream = "upstream"
)

// httpStatusTools maps a tool to the HTTP status that tools/call for it gets.
var httpStatusTools = map[string]int{
	UpstreamUnauthorized: http.StatusUnauthorized,
	UpstreamUnavailable:  http.StatusServiceUnavailable,
}

// Upstream is an MCP server for the outbound proxy to call.
type Upstream struct {
	// URL is the MCP URL of the server.
	URL string

	server *mcp.Server
	http   *httptest.Server
}

func echo(_ context.Context, _ *mcp.CallToolRequest, in contract.Input) (*mcp.CallToolResult, contract.Output, error) {
	return nil, contract.Output{Message: in.Message, Kind: KindUpstream}, nil
}

// StartUpstream serves the upstream MCP server over Streamable HTTP.
func StartUpstream() *Upstream {
	server := mcp.NewServer(&mcp.Implementation{Name: "upstream", Version: "v0.0.0"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: UpstreamEcho, Description: "Echo the message."}, echo)
	mcp.AddTool(server, &mcp.Tool{Name: UpstreamToolError, Description: "Return a tool error."},
		func(_ context.Context, _ *mcp.CallToolRequest, in contract.Input) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "tool error: " + in.Message}}}, nil, nil
		})
	// The failing tools are read-only, so the proxy gives them the default
	// retry policy. A test that fails fast then shows that the error is not
	// retryable.
	readOnly := &mcp.ToolAnnotations{ReadOnlyHint: true}
	mcp.AddTool(server, &mcp.Tool{Name: UpstreamBroken, Description: "Fail with a JSON-RPC error.", Annotations: readOnly}, echo)
	mcp.AddTool(server, &mcp.Tool{Name: UpstreamUnauthorized, Description: "Fail with HTTP 401.", Annotations: readOnly}, echo)
	mcp.AddTool(server, &mcp.Tool{Name: UpstreamUnavailable, Description: "Fail with HTTP 503.", Annotations: readOnly}, echo)
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if call, ok := req.(*mcp.CallToolRequest); ok && call.Params.Name == UpstreamBroken {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "broken upstream"}
			}
			return next(ctx, method, req)
		}
	})
	return serve(server)
}

// StartLargeUpstream serves an MCP server with contract.LargeTools. Each tool
// echoes the message.
func StartLargeUpstream() *Upstream {
	// The MCP Python SDK limits a server-sent event to 1 MiB, so a page of the
	// default size, 1,000 tools, is too large.
	server := mcp.NewServer(&mcp.Implementation{Name: "large-upstream", Version: "v0.0.0"}, &mcp.ServerOptions{PageSize: 500})
	for _, name := range contract.LargeTools {
		mcp.AddTool(server, &mcp.Tool{Name: name, Description: largeDescription}, echo)
	}
	return serve(server)
}

// StartInvalidUpstream serves an MCP server whose tools/list returns tools.
// The list can have names that the proxy rejects, such as a reserved name or
// the same name twice. A middleware returns the list, because the SDK server
// keeps one tool per name.
func StartInvalidUpstream(tools ...*mcp.Tool) *Upstream {
	server := mcp.NewServer(&mcp.Implementation{Name: "invalid-upstream", Version: "v0.0.0"}, nil)
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" {
				// An empty cacheScope fails validation in the Python MCP SDK,
				// so set it as an MCP server does.
				return &mcp.ListToolsResult{Tools: tools, Cacheable: mcp.Cacheable{CacheScope: "private"}}, nil
			}
			return next(ctx, method, req)
		}
	})
	return serve(server)
}

// serve serves server over stateless Streamable HTTP. A tools/call request
// for a tool in httpStatusTools gets that HTTP status, before the MCP server
// reads it.
func serve(server *mcp.Server) *Upstream {
	handler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true},
	)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status, ok := httpStatus(r); ok {
			http.Error(w, http.StatusText(status), status)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	return &Upstream{URL: httpServer.URL, server: server, http: httpServer}
}

// httpStatus returns the HTTP status for a tools/call request of a tool in
// httpStatusTools. It restores the request body for the MCP server.
func httpStatus(r *http.Request) (int, bool) {
	if r.Method != http.MethodPost {
		return 0, false
	}
	body, err := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil {
		return 0, false
	}
	var request struct {
		Method string `json:"method"`
		Params struct {
			Name string `json:"name"`
		} `json:"params"`
	}
	if json.Unmarshal(body, &request) != nil || request.Method != "tools/call" {
		return 0, false
	}
	status, ok := httpStatusTools[request.Params.Name]
	return status, ok
}

// AddEcho adds an echo tool named name, after the proxy has listed the tools.
func (u *Upstream) AddEcho(name string) {
	mcp.AddTool(u.server, &mcp.Tool{Name: name, Description: "Echo the message."}, echo)
}

// Close stops the server.
func (u *Upstream) Close() {
	u.http.CloseClientConnections()
	u.http.Close()
}
