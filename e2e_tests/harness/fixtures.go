package harness

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.temporal.io/nexus-mcp/inbound"

	gofixtures "github.com/temporalio/nexus-connector-mcp/e2e_tests/fixtures/go"
)

// Langs are the languages that implement the contract handler.
var Langs = []string{"go", "python", "typescript"}

// ProxyLangs are the languages that implement the outbound proxy.
var ProxyLangs = []string{"go", "python"}

// UpstreamService is the Nexus service name of the proxied upstream.
const UpstreamService = "upstream"

// Handler starts the contract handler of lang once, and returns the Nexus
// endpoint that targets it.
func (e *Env) Handler(lang string) (string, error) {
	return Fixture(e, "handler-"+lang, func() (string, error) {
		taskQueue := "contract-" + lang
		endpoint := "e2e-contract-" + lang
		if lang == "go" {
			stop, err := gofixtures.StartHandler(context.Background(), e.Client, taskQueue)
			if err != nil {
				return "", err
			}
			e.OnStop(stop)
		} else if _, err := e.StartProcess(lang, "handler", "handler-"+lang, "--task-queue", taskQueue); err != nil {
			return "", err
		}
		return endpoint, e.CreateEndpoint(context.Background(), endpoint, taskQueue)
	})
}

// Upstream starts the upstream MCP server once.
func (e *Env) Upstream() (*gofixtures.Upstream, error) {
	return Fixture(e, "upstream", func() (*gofixtures.Upstream, error) {
		upstream := gofixtures.StartUpstream()
		e.OnStop(upstream.Close)
		return upstream, nil
	})
}

// Proxy starts the outbound proxy of lang once, and returns the Nexus endpoint
// that targets it. The proxy serves the upstream as UpstreamService.
func (e *Env) Proxy(lang string) (string, error) {
	return Fixture(e, "proxy-"+lang, func() (string, error) {
		upstream, err := e.Upstream()
		if err != nil {
			return "", err
		}
		return e.startProxy(lang, "proxy-"+lang, upstream.URL)
	})
}

// NewUpstreamProxy starts an upstream and an outbound proxy of lang for it,
// once. It returns the Nexus endpoint that targets the proxy, and the
// upstream. Only one test uses them, so no other call fills the tool cache of
// the proxy.
func (e *Env) NewUpstreamProxy(lang string) (string, *gofixtures.Upstream, error) {
	type proxy struct {
		endpoint string
		upstream *gofixtures.Upstream
	}
	p, err := Fixture(e, "new-upstream-proxy-"+lang, func() (proxy, error) {
		upstream := gofixtures.StartUpstream()
		e.OnStop(upstream.Close)
		endpoint, err := e.startProxy(lang, "proxy-"+lang+"-new-upstream", upstream.URL)
		return proxy{endpoint, upstream}, err
	})
	return p.endpoint, p.upstream, err
}

// LargeProxy starts an upstream with contract.LargeTools and an outbound proxy
// of lang for it, once. It returns the Nexus endpoint that targets the proxy.
func (e *Env) LargeProxy(lang string) (string, error) {
	return Fixture(e, "large-proxy-"+lang, func() (string, error) {
		upstream := gofixtures.StartLargeUpstream()
		e.OnStop(upstream.Close)
		return e.startProxy(lang, "proxy-"+lang+"-large", upstream.URL)
	})
}

// InvalidToolLists are the names of the upstreams whose tool list the proxy
// rejects, with the tools that each one lists.
var InvalidToolLists = map[string][]*mcp.Tool{
	// list_tools is the reserved name of the tool-list operation.
	"reserved":  {upstreamTool(gofixtures.UpstreamEcho), upstreamTool("list_tools")},
	"duplicate": {upstreamTool(gofixtures.UpstreamEcho), upstreamTool(gofixtures.UpstreamEcho)},
}

func upstreamTool(name string) *mcp.Tool {
	return &mcp.Tool{Name: name, InputSchema: map[string]any{"type": "object"}}
}

// InvalidProxy starts the upstream named name of InvalidToolLists and an
// outbound proxy of lang for it, once. It returns the Nexus endpoint that
// targets the proxy. Each proxy has its own tool cache, so a proxy that
// served a valid list before would serve that list instead.
func (e *Env) InvalidProxy(lang, name string) (string, error) {
	return Fixture(e, "invalid-proxy-"+lang+"-"+name, func() (string, error) {
		tools, ok := InvalidToolLists[name]
		if !ok {
			return "", fmt.Errorf("no invalid tool list %q", name)
		}
		upstream := gofixtures.StartInvalidUpstream(tools...)
		e.OnStop(upstream.Close)
		return e.startProxy(lang, "proxy-"+lang+"-"+name, upstream.URL)
	})
}

// startProxy starts a proxy Worker of lang for upstreamURL on the task queue
// name, and creates the endpoint "e2e-<name>" for it.
func (e *Env) startProxy(lang, name, upstreamURL string) (string, error) {
	endpoint := "e2e-" + name
	if lang == "go" {
		stop, err := gofixtures.StartProxy(e.Client, name, UpstreamService, upstreamURL)
		if err != nil {
			return "", err
		}
		e.OnStop(stop)
	} else if _, err := e.StartProcess(lang, "proxy", name,
		"--task-queue", name, "--service", UpstreamService, "--upstream", upstreamURL); err != nil {
		return "", err
	}
	return endpoint, e.CreateEndpoint(context.Background(), endpoint, name)
}

// ToolListsHandlers starts the Go handlers of the tool-list services of
// gofixtures once, such as gofixtures.DuplicateToolsService. It returns the
// Nexus endpoint of those services and the endpoint of
// gofixtures.SlowToolsService.
func (e *Env) ToolListsHandlers() (lists, slow string, err error) {
	endpoints, err := Fixture(e, "tool-lists", func() ([2]string, error) {
		taskQueue, slowTaskQueue := "tool-lists", "slow-tools"
		stop, err := gofixtures.StartToolListsHandler(e.Client, taskQueue, slowTaskQueue)
		if err != nil {
			return [2]string{}, err
		}
		e.OnStop(stop)
		endpoints := [2]string{"e2e-" + taskQueue, "e2e-" + slowTaskQueue}
		for i, queue := range []string{taskQueue, slowTaskQueue} {
			if err := e.CreateEndpoint(context.Background(), endpoints[i], queue); err != nil {
				return [2]string{}, err
			}
		}
		return endpoints, nil
	})
	return endpoints[0], endpoints[1], err
}

// ConnectorOptions configure a connector fixture.
type ConnectorOptions struct {
	Services        []inbound.Service
	PrefixToolNames bool
	ReturnTaskAfter time.Duration
}

// Connector serves an inbound connector over stateless Streamable HTTP, once
// per option set. It returns the MCP URL. A client disconnect cancels the tool
// call, as the README of the go module recommends.
func (e *Env) Connector(opts ConnectorOptions) (string, error) {
	key := fmt.Sprintf("connector-%+v", opts)
	return Fixture(e, key, func() (string, error) {
		server, err := inbound.NewServer(inbound.Options{
			Client:          e.Client,
			Services:        opts.Services,
			PrefixToolNames: opts.PrefixToolNames,
			ReturnTaskAfter: opts.ReturnTaskAfter,
		})
		if err != nil {
			return "", err
		}
		handler := mcp.NewStreamableHTTPHandler(
			func(*http.Request) *mcp.Server { return server },
			&mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true},
		)
		httpServer := httptest.NewServer(handler)
		e.OnStop(func() {
			// A tool call can still wait on an operation. Close its connection
			// first, so Close does not wait for it.
			httpServer.CloseClientConnections()
			httpServer.Close()
		})
		return httpServer.URL, nil
	})
}

// ConnectMCP connects a Go MCP client to url.
func ConnectMCP(ctx context.Context, url string) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "v0.0.0"}, nil)
	return client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: url}, nil)
}
