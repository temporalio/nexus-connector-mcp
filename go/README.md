# Nexus MCP Connector for Go

Go module `go.temporal.io/nexus-mcp`. It serves Temporal Nexus operations as MCP
tools.

| Package | Purpose |
| --- | --- |
| `nexusmcp` | Mark Nexus operations as MCP tools. |
| `inbound` | Serve the tools of a Nexus service to MCP clients. |

> [!NOTE]
> This project is currently experimental. APIs are subject to change.

## Requirements

- Go 1.26 or later
- A Temporal server with Standalone Nexus Operations enabled

## Installation

```bash
go get go.temporal.io/nexus-mcp
```

## Mark operations as tools

`nexusmcp.Tool` marks a Nexus operation as an MCP tool. `nexusmcp.Register` registers the marked
operations on a Nexus service and adds a `list_tools` operation. Register the service on a Worker
as usual.

```go
type WeatherInput struct {
	City string `json:"city" jsonschema:"the city name"`
}

type WeatherOutput struct {
	Forecast string `json:"forecast"`
}

var getWeather = temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[WeatherInput, WeatherOutput]{
	Name: "get_weather",
	Start: func(ctx context.Context, nc temporalnexus.NexusClient, input WeatherInput, opts temporalnexus.StartTemporalOperationOptions) (temporalnexus.TemporalOperationResult[WeatherOutput], error) {
		return temporalnexus.StartWorkflow(ctx, nc, client.StartWorkflowOptions{ID: opts.RequestID}, WeatherWorkflow, input)
	},
})

func main() {
	svc := nexus.NewService("weather")
	err := nexusmcp.Register(svc,
		nexusmcp.Tool(getWeather, nexusmcp.ToolOptions{Description: "Get the weather forecast for a city."}),
	)
	if err != nil {
		log.Fatal(err)
	}
	w.RegisterNexusService(svc)
}
```

- The tool name is the Nexus operation name.
- The input and output schemas come from the operation types. The `json` and `jsonschema` struct
  tags set the field names and descriptions.
- The input type must be a struct, a pointer to a struct, or a map with string keys.
- Sync and async operations work, such as Workflow, Activity, and Update operations.
- `list_tools` lists only the operations passed to `nexusmcp.Tool`. Register other operations with
  `svc.Register`.
- `list_tools` returns pages of about 512 KB, because Temporal limits the payload size. If the result
  has a `nextCursor`, the input `{"cursor": "<nextCursor>"}` returns the next page.

## Serve tools to MCP clients

`inbound.NewServer` returns a standard `*mcp.Server`. Serve it with an MCP SDK transport.

```go
func main() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	server, err := inbound.NewServer(inbound.Options{
		Client:   c,
		Services: []inbound.Service{{Name: "weather", Endpoint: "weather-endpoint"}},
	})
	if err != nil {
		log.Fatal(err)
	}
	handler := mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true},
	)
	// Add authentication middleware around handler here.
	log.Fatal(http.ListenAndServe(":8080", handler))
}
```

| MCP method | Nexus |
| --- | --- |
| `tools/list` | Returns the merged tools of all services from the [tool list cache](#tool-list-cache). |
| `tools/call` | Checks the name against the tool list. Then starts the operation of the tool on its service and waits for its result. |
| `tasks/get` | Describes the operation. Returns the result when it is complete. |
| `tasks/cancel` | Cancels the operation. |

An MCP client can call only the tools that `list_tools` returns. Other operations of the service are
unknown tools, which return a JSON-RPC `InvalidParams` error.

Each tool call starts a standalone Nexus operation in the namespace of `Client`. The Nexus endpoint
must allow that namespace as a caller. A failed operation returns a tool result with `isError` set.
If the MCP client cancels the call, the connector cancels the operation. Over stateless Streamable
HTTP, the client cancels by closing the request, so set `PropagateRequestCancellation`.

### Options

| Field | Purpose |
| --- | --- |
| `Client` | Temporal client. Required. Its data converter must match the Nexus handlers. |
| `Services` | Nexus services and their endpoints. Requires at least one. See [Multiple services](#multiple-services). |
| `PrefixToolNames` | Adds the `{service}_` prefix to all tool names. |
| `ConnectorName` | MCP server name. Use the same name across replicas. |
| `Logger` | Connector logs. Defaults to `slog.Default()`. |
| `ReturnTaskAfter` | When to return an MCP task. See [Tasks](#tasks). |
| `ToolListTTL` | How long to cache the tool list. See [Tool list cache](#tool-list-cache). |
| `CallerIdentity` | Returns the verified caller identity. See [Authentication](#authentication). |

### Multiple services

One connector can serve more than one Nexus service. `tools/list` returns the tools of the services
in the order of `Services`.

```go
Services: []inbound.Service{
	{Name: "weather", Endpoint: "weather-endpoint"},
	{Name: "billing", Endpoint: "billing-endpoint"},
},
```

If two services list the same tool name, the connector names those tools `{service}_{tool}` and logs
a warning on `tools/list`. A tool name that still conflicts fails `tools/list`.

A tool keeps its name only while no other service lists the same name. If a service adds that name
later, the tool gets the prefix, and clients that use the old name get an unknown-tool error. Set
`PrefixToolNames` when services can add tools. It adds the prefix to all tool names, so the names do
not change.

MCP tool names should have at most 128 characters from `A-Z`, `a-z`, `0-9`, `_`, `-`, and `.`. As
in the MCP SDK, the connector logs a tool name that breaks these rules on `tools/list` and still
serves the tool. With more than one service, or with `PrefixToolNames`, a service name can start
tool names. `NewServer` then rejects service names with other characters or with more than 126
characters. A service name is configuration, so it fails at startup. A tool name comes from a
service at run time, so the connector serves it with a warning.

The connector logs each warning about tool names at warn level once, and at debug level on later
`tools/list` calls.

### Tool list cache

The connector runs `list_tools` on all services and caches the merged list. All callers share the
list. A read fails if one service fails or takes more than 30 seconds. If there is no last list to
use, `tools/list` and `tools/call` then fail for all services.

`tools/list` returns pages of about 512 KB. Follow `nextCursor` to get all tools. For 30 seconds
after the first page, the connector serves later pages from its last list, also when that list is
older than `ToolListTTL`. With `inbound.NeverCacheTools`, the connector reads the full list for each
page.

`ToolListTTL` sets how long the list stays fresh:

| Value | Behavior |
| --- | --- |
| Not set | `inbound.DefaultToolListTTL`, 30 seconds. |
| Positive | This duration. |
| `inbound.NeverCacheTools` | Read the list for each `tools/list` and `tools/call`. |

- `tools/list` reads the list again after the TTL. If that read fails or takes more than 5 seconds,
  it returns the last list. The connector logs a warning for a failed read, and reads the list again
  after 5 seconds, or after the TTL if it is shorter. `ttlMs` in the result is the time that the list
  stays fresh.
- `tools/call` finds the tool in the last list. If the list is older than the TTL, the connector
  reads it again in the background.
- `tools/call` with a name that is not in the list reads the list again. Before the TTL ends, it does
  so at most once every 5 seconds. So a new tool can be called before the TTL ends.
- The connector reads the shared list without caller data. Use `inbound.NeverCacheTools` if the
  tools of a service depend on the caller.
- Middleware that changes a tool in a `tools/list` result must replace nested values, such as
  `InputSchema` and `Meta`. The cache shares them, so do not change them in place.

### Parameter headers

A tool can mark an argument with `x-mcp-header` in its input schema. MCP clients on `2026-07-28` then
also send the argument as an `Mcp-Param-*` HTTP header, so a gateway can route on it. The connector
rejects a call with the error `-32020` if a header is missing or does not match the argument.

- The check uses the last tool list, as `tools/call` does. If a service changes an annotation, calls
  are checked against the old one until the connector reads the list again. The first call after the
  TTL starts that read, but is still checked against the old annotation.
- Middleware must not change the `x-mcp-header` annotations in a `tools/list` result. The check uses
  the annotations of the service.

### Tasks

Clients that declare the MCP tasks extension can get a task while the operation runs. The task ID
is the Nexus operation ID. `ReturnTaskAfter` sets when the connector returns the task:

| Value | Behavior |
| --- | --- |
| `0` (default) | Return a task right after the operation starts. |
| Positive | Wait up to this duration. Return the result if it is ready, otherwise a task. |
| `inbound.NeverReturnTask` | Always wait for the result. |

A client without the tasks extension waits for the result.

### Authentication

Add authentication, TLS, and rate limiting with your own HTTP middleware around the handler.

The connector binds each task to the caller identity. Only the same caller can read or cancel the
task. Without an identity, any caller with the task ID can read or cancel it. By default, the
identity is `TokenInfo.UserID` from the MCP SDK
[`auth`](https://pkg.go.dev/github.com/modelcontextprotocol/go-sdk/auth) middleware. Set
`CallerIdentity` to read the identity from other middleware.

The [OAuth sample](../samples/go/oauth_inbound_connector) serves the connector behind OAuth.

## Call tools from a Workflow

`NexusMCPClient` calls the tools from Workflow code. See the
[Python](../python/README.md#call-tools-from-a-workflow) and
[TypeScript](../typescript/README.md#call-tools-from-a-workflow) READMEs.

## Proxy upstream MCP servers

`outbound.NewPlugin` returns a Worker plugin that proxies upstream MCP servers. Each `Upstream`
becomes a Nexus service on the Worker. Each tool call runs as a Standalone Activity, so Temporal
retries, times out, and records it.

The Temporal server must have Standalone Activities enabled.

```go
func main() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	plugin, err := outbound.NewPlugin(outbound.Options{
		Upstreams: []outbound.Upstream{{
			Service: "github",
			ClientFactory: func(ctx context.Context) (*mcp.ClientSession, error) {
				client := mcp.NewClient(&mcp.Implementation{Name: "mcp-proxy", Version: "v1"}, nil)
				return client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: "https://api.example.com/mcp"}, nil)
			},
		}},
	})
	if err != nil {
		log.Fatal(err)
	}
	w := worker.New(c, "mcp-proxy", worker.Options{Plugins: []worker.Plugin{plugin}})
	log.Fatal(w.Run(worker.InterruptCh()))
}
```

Create a Nexus endpoint that targets the Worker task queue. Callers then use the service like any
Nexus service:

| Nexus operation | Upstream |
| --- | --- |
| `list_tools` | Calls `tools/list` for all pages. Returns the last successful list if the upstream is down or takes more than 5 seconds. The result has pages of about 512 KB. A Worker serves later pages from the list that it returned in the last 30 seconds. |
| Tool name | Starts an Activity that calls `tools/call`. Returns the MCP tool result. |

If the upstream tool returns a result with `isError` set, the caller gets that result and the
Activity completes. A failed upstream call fails the Activity. See [Failures](#failures).

### Upstream options

| Field | Purpose |
| --- | --- |
| `Service` | Nexus service name. Required. |
| `ClientFactory` | Connects to the upstream. It sets the transport, URL, and credentials. Required. |
| `ActivityOptionsOverrides` | Activity options per tool name, such as timeouts, retry policy, and heartbeat timeout. |
| `ClassifyError` | Overrides the failure classification. |

The proxy calls `ClientFactory` once for each discovery and each Activity attempt. The credentials
stay in the Worker, because the Activity input holds only the tool name and arguments.

The OAuth samples connect to an upstream that requires OAuth. The Worker gets tokens with the client
credentials grant:

- [Client secret](../samples/go/oauth_outbound_connector).
- [Private key JWT](../samples/go/oauth_private_key_jwt_outbound_connector): no shared secret.
- [Kubernetes workload identity](../samples/go/oauth_workload_identity_outbound_connector): no stored credential.

### Activity defaults

- Start-to-close timeout: 1 minute.
- Retry policy: one attempt. A tool annotated with `readOnlyHint` or `idempotentHint` uses the
  Temporal default retry policy. A tool without annotations gets one attempt.
- Heartbeats: off. Set `HeartbeatTimeout` to turn them on. Heartbeats deliver cancellation to the
  running call.

### Failures

A failed upstream call fails the Activity with one of these types. The failure message holds only
the type, because upstream messages can hold private data.

| Type | Cause | Retryable |
| --- | --- | --- |
| `UpstreamConnectionError` | Network error, closed connection, or timeout. | Yes |
| `UpstreamAuthenticationError` | Permission denied. | No |
| `UpstreamProtocolError` | Invalid MCP or JSON-RPC response. | No |
| `ProxyConfigurationError` | Missing command or file, or an invalid `ClassifyError` result. | No |
| `UpstreamError` | Any other error, including HTTP error statuses. | No |

The MCP streamable HTTP client does not report the HTTP status of an error response. The proxy then
cannot tell an authentication failure from an unavailable upstream, so both fail as `UpstreamError`
and do not retry.

## Development

See [CONTRIBUTING.md](../CONTRIBUTING.md).

## License

[MIT](../LICENSE)
