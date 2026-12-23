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
| `tools/list` | Runs the `list_tools` operation of each service and merges the tools. Fails if one service fails or takes more than 30 seconds. |
| `tools/call` | Starts the operation of the tool on its service and waits for its result. While a Workflow run of the operation runs, it also runs `get_input_requests`, and `provide_input` to send answers. After a request of an outbound proxy, the answer starts a new operation of the tool. |
| `tasks/get` | Describes the operation. Returns the result when it is complete. While a Workflow run of the operation runs, it also runs `get_input_requests`. |
| `tasks/update` | Runs `provide_input` to send answers to the Workflow run. |
| `tasks/cancel` | Cancels the operation. |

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

With more than one service, or with `PrefixToolNames`, each tool call runs the `list_tools`
operations of all services to find the service of the tool. As a result:

- A tool call waits for the slowest `list_tools`. This also applies when `ReturnTaskAfter` is `0`.
- If one service fails `list_tools`, tool calls to the other services also fail.
- An unknown tool name returns a JSON-RPC `InvalidParams` error. With one service and no prefix, the
  connector starts the operation, and an unknown tool returns a tool result with `isError` set.

### Tasks

Clients that declare the MCP tasks extension can get a task while the operation runs. The task ID
is the Nexus operation ID. `ReturnTaskAfter` sets when the connector returns the task:

| Value | Behavior |
| --- | --- |
| `0` (default) | Return a task right after the operation starts. |
| Positive | Wait up to this duration. Return the result if it is ready, otherwise a task. |
| `inbound.NeverReturnTask` | Never return a task. |

Without a task, `tools/call` returns when the operation completes or when the tool asks for input.

### Ask for input

A tool backed by a Workflow run can ask the MCP client for input. Create an `Elicitor` in the
Workflow, then call `Elicit`:

```go
func BookFlight(ctx workflow.Context, in BookInput) (BookOutput, error) {
	elicitor, err := nexusmcp.NewElicitor(ctx)
	if err != nil {
		return BookOutput{}, err
	}
	answer, err := elicitor.Elicit(ctx, &mcp.ElicitParams{
		Message: "Which seat do you want?",
		RequestedSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{"seat": map[string]any{"type": "string"}},
			"required":   []string{"seat"},
		},
	})
	if err != nil {
		return BookOutput{}, err
	}
	// The action is "accept", "decline", or "cancel". The connector does not
	// always check the content against the schema.
	seat, ok := answer.Content["seat"].(string)
	if answer.Action != "accept" || !ok {
		return BookOutput{}, temporal.NewApplicationError("no seat selected", "NoSeat")
	}
	return book(ctx, in, seat)
}
```

`RequestedSchema` must be a flat object. MCP allows string, number, integer, boolean, and enum array
properties. `Elicit` returns an error for another property type or an unknown string format. It does
not check enum entries or default values.

The client answers in one of these ways:

| Client | How it gets the request | How it answers |
| --- | --- | --- |
| Has a task | `tasks/get` returns the status `input_required` | `tasks/update` |
| MCP `2026-07-28` or later, no task | `tools/call` returns `input_required` | It sends `tools/call` again with the answer and the `requestState` |
| Earlier MCP version | The connector sends `elicitation/create` during `tools/call` | It responds to that request |

- An earlier MCP version needs a stateful connection, such as stdio or an HTTP handler with
  `Stateless: false`. That HTTP handler does not serve MCP `2026-07-28`, so clients use an earlier
  version with it, without tasks.
- A client on an earlier MCP version gets one request at a time. It gets the next one after it
  answers, also when the Workflow no longer waits for the first. If the answer does not match the
  schema, the call fails and the connector cancels the operation.
- If the client does not declare the elicitation mode of the request, it gets the error `-32021`.
  Without a task, the connector also cancels the operation.
- A client can go away without an answer, or cancel the second `tools/call` before the connector
  reads it. The Workflow then still waits. Set a Workflow timeout, or cancel the context of `Elicit`
  after a timer.
- The operation must start its own Workflow run. Sync operations, operations backed only by an
  Activity, and operations that use a running Workflow, such as an Update, cannot ask for input.

The connector reads and answers the requests through the `get_input_requests` and `provide_input`
operations that `nexusmcp.Register` adds. `get_input_requests` can take up to 3 seconds, and
`provide_input` up to 10 seconds. During a `tools/call` without a task, the connector reads the
requests of a Workflow run every 1 to 5 seconds. Each read is a Nexus operation.

A tool of an [outbound proxy](#let-the-upstream-ask-for-input) can also ask for input. Its operation
closes with the request, so `tasks/get` cannot give the request to the client. If the connector
already returned a task, the task fails. Set `ReturnTaskAfter` longer than the upstream takes to ask,
or to `inbound.NeverReturnTask`. `tools/call` then returns `input_required`, also to a client that
supports tasks.

### Authentication

Add authentication, TLS, and rate limiting with your own HTTP middleware around the handler.

The connector binds each task and each `requestState` to the caller identity. Only the same caller
can read, answer, or cancel the operation. Without an identity, any caller with the task ID or the
`requestState` can do so. By default, the identity is `TokenInfo.UserID` from the MCP SDK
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
| `list_tools` | Calls `tools/list`. Returns the last successful list if the upstream is down. |
| Tool name | Starts an Activity that calls `tools/call`. Returns the MCP tool result. |

If the upstream tool returns a result with `isError` set, the caller gets that result and the
Activity completes. A failed upstream call fails the Activity. See [Failures](#failures).

The names `list_tools`, `get_input_requests`, and `provide_input`, and names that start with
`__temporal_`, are reserved. If an upstream tool has a reserved name, the proxy rejects the whole tool
list of that upstream.

### Let the upstream ask for input

Declare elicitation in the MCP client of `ClientFactory`, and turn off its automatic retry:

```go
client := mcp.NewClient(&mcp.Implementation{Name: "mcp-proxy", Version: "v1"}, &mcp.ClientOptions{
	Capabilities: &mcp.ClientCapabilities{Elicitation: &mcp.ElicitationCapabilities{
		Form: &mcp.FormElicitationCapabilities{},
		URL:  &mcp.URLElicitationCapabilities{},
	}},
	MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
})
```

The proxy returns the request of the upstream as the result of the tool call. The Activity completes
and does not wait for the user. The connector gives the request to the MCP client, and calls the tool
again with the answer in a new Activity.

- The upstream must use MCP `2026-07-28` or later.
- The proxy passes on only elicitation. Do not declare sampling or roots in this MCP client.
- The upstream can ask any caller of the proxy. An MCP client that does not support elicitation gets the
  error `-32021`.
- A client with a task cannot answer. See [Ask for input](#ask-for-input).
- `NexusMCPClient` cannot answer. The call returns a tool error.

### Upstream options

| Field | Purpose |
| --- | --- |
| `Service` | Nexus service name. Required. |
| `ClientFactory` | Connects to the upstream. It sets the transport, URL, and credentials. Required. |
| `ActivityOptionsOverrides` | Activity options per tool name, such as timeouts, retry policy, and heartbeat timeout. |
| `ClassifyError` | Overrides the failure classification. |

The proxy calls `ClientFactory` once for each discovery and each Activity attempt. The credentials
stay in the Worker. The Activity input holds only the tool name and arguments. After a request of the
upstream, it also holds the answers of the user and the `requestState` of the upstream.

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
