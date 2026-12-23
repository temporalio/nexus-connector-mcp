# temporalio-nexus-mcp

Python package `temporalio-nexus-mcp`. Import path: `temporalio.nexusmcp`. It exposes Temporal
Nexus operations as MCP tools and calls them from Workflows.

| Module | Purpose |
| --- | --- |
| `temporalio.nexusmcp` | Mark Nexus operations as MCP tools. Safe to import in Workflow code. |
| `temporalio.nexusmcp.workflow` | Call Nexus-backed MCP tools from a Workflow. |

> [!NOTE]
> This project is currently experimental. APIs are subject to change.

## Requirements

- Python 3.11 or later

## Installation

```bash
pip install temporalio-nexus-mcp
```

## Mark operations as tools

Add `@nexusmcp.service` below `@nexusrpc.service`, and `@nexusmcp.service_handler` below
`@nexusrpc.handler.service_handler`. They add a `list_tools` operation. Mark each tool with
`@nexusmcp.tool` above its operation decorator.

```python
from dataclasses import dataclass

import nexusrpc
import nexusrpc.handler
from temporalio import nexus, nexusmcp


@dataclass
class WeatherInput:
    city: str


@dataclass
class WeatherOutput:
    forecast: str


@nexusrpc.service(name="weather")
@nexusmcp.service
class WeatherService:
    get_weather: nexusrpc.Operation[WeatherInput, WeatherOutput]


@nexusrpc.handler.service_handler(service=WeatherService)
@nexusmcp.service_handler
class WeatherHandler:
    @nexusmcp.tool(description="Get the weather forecast for a city.")
    @nexus.temporal_operation
    async def get_weather(
        self, client: nexus.TemporalNexusClient, input: WeatherInput
    ) -> nexus.TemporalOperationResult[WeatherOutput]:
        return await client.start_workflow(
            WeatherWorkflow.run, input, id=f"weather-{nexus.info().request_id}"
        )
```

Register `WeatherHandler()` on a Worker with `nexus_service_handlers` as usual.

- The tool name is the Nexus operation name.
- The input and output schemas come from the operation types.
- The input type must have an object JSON schema, such as a dataclass or a Pydantic model.
- Sync and async operations work, such as Workflow, Activity, and Update operations.
- `list_tools` lists only the operations marked with `@nexusmcp.tool`.
- `@nexusmcp.tool` also takes `title`, `annotations`, and `meta`.

## Serve tools to MCP clients

The inbound connector is in the Go module. It serves the tools of a Nexus service in any
language. See [Serve tools to MCP clients](../go/README.md#serve-tools-to-mcp-clients) in the Go
README.

## Call tools from a Workflow

`NexusMCPClient` lists and calls the tools of a Nexus service from Workflow code.

```python
from temporalio import workflow
from temporalio.nexusmcp.workflow import NexusMCPClient


@workflow.defn
class AgentWorkflow:
    @workflow.run
    async def run(self, city: str) -> None:
        mcp = NexusMCPClient(service="weather", endpoint="weather-endpoint")
        tools = await mcp.list_tools()
        result = await mcp.call_tool("get_weather", {"city": city})
```

- `list_tools` returns `list[mcp.types.Tool]`.
- `call_tool` returns `mcp.types.CallToolResult`. A failed operation returns a result with
  `is_error` set. So does a tool of an outbound proxy that asks for input.
- The Workflow waits for each operation durably. Workflow cancellation cancels the operation.
- `nexus_operation_config` sets the Nexus operation options, such as timeouts. Pass it to the
  constructor for all operations, or to `list_tools` and `call_tool` for one call. A call option
  overrides the client option key by key. If no option sets a timeout, the operation gets a
  one-minute schedule-to-close timeout.
- Use one client per Workflow execution.

AI SDK bindings for `NexusMCPClient` are in
[temporalio/ai-integrations](https://github.com/temporalio/ai-integrations).

## Proxy upstream MCP servers

`MCPProxyPlugin` is a Worker plugin that proxies upstream MCP servers. Each `Upstream` becomes a
Nexus service on the Worker. Each tool call runs as a Standalone Activity, so Temporal retries,
times out, and records it.

The Temporal server must have Standalone Activities enabled.

```python
from datetime import timedelta

from mcp import Client
from temporalio.client import Client as TemporalClient
from temporalio.nexusmcp.outbound import MCPProxyPlugin, Options, Upstream
from temporalio.worker import Worker


async def main() -> None:
    client = await TemporalClient.connect("localhost:7233")
    plugin = MCPProxyPlugin(
        options=Options(
            upstreams=[
                Upstream(
                    service="github",
                    client_factory=lambda: Client("https://api.example.com/mcp"),
                    activity_options_overrides={
                        "create_issue": {
                            "start_to_close_timeout": timedelta(minutes=5)
                        },
                    },
                )
            ]
        )
    )
    worker = Worker(client, task_queue="mcp-proxy", plugins=[plugin])
    await worker.run()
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

Pass `forward_elicitation` to the MCP client of `client_factory`:

```python
from temporalio.nexusmcp.outbound import Upstream, forward_elicitation

Upstream(
    service="github",
    client_factory=lambda: Client(
        "https://api.example.com/mcp", elicitation_callback=forward_elicitation
    ),
)
```

The proxy returns the request of the upstream as the result of the tool call. The Activity completes
and does not wait for the user. The connector gives the request to the MCP client, and calls the tool
again with the answer in a new Activity.

- The upstream must use MCP `2026-07-28` or later.
- The proxy passes on only elicitation. The MCP client cannot also use `sampling_callback` or
  `list_roots_callback`.
- The upstream can ask any caller of the proxy. An MCP client that does not support elicitation gets the
  error `-32021`.
- A client with a task cannot answer. See [Ask for input](../go/README.md#ask-for-input) in the Go
  README.
- `NexusMCPClient` cannot answer. The call returns a tool error.
- The MCP client cannot have an extension that claims tool results. The call then fails.

### Upstream options

| Field | Purpose |
| --- | --- |
| `service` | Nexus service name. Required. |
| `client_factory` | Returns an `mcp.Client`. It sets the transport, URL, and credentials. Required. |
| `activity_options_overrides` | `start_activity` options per tool name, such as timeouts, retry policy, and heartbeat timeout. |
| `classify_error` | Overrides the failure classification. |

The proxy calls `client_factory` once for each discovery and each Activity attempt. The credentials
stay in the Worker. The Activity input holds only the tool name and arguments. After a request of the
upstream, it also holds the answers of the user and the `requestState` of the upstream.

The OAuth samples connect to an upstream that requires OAuth. The Worker gets tokens with the client
credentials grant:

- [Client secret](../samples/python/oauth_outbound_connector).
- [Private key JWT](../samples/python/oauth_private_key_jwt_outbound_connector): no shared secret.
- [Kubernetes workload identity](../samples/python/oauth_workload_identity_outbound_connector): no stored credential.

### Activity defaults

- Start-to-close timeout: 1 minute.
- Retry policy: one attempt. A tool annotated with `readOnlyHint` or `idempotentHint` uses the
  Temporal default retry policy. A tool without annotations gets one attempt.
- Heartbeats: off. Set `heartbeat_timeout` to turn them on. Heartbeats deliver cancellation to the
  running call.

### Failures

A failed upstream call fails the Activity with one of these types. The failure message holds only
the type, because upstream messages can hold private data.

| Type | Cause | Retryable |
| --- | --- | --- |
| `UpstreamConnectionError` | Network error, closed connection, or timeout. | Yes |
| `UpstreamAuthenticationError` | Permission denied, or HTTP 401 or 403 from the SSE transport. | No |
| `UpstreamProtocolError` | Invalid MCP or JSON-RPC response. | No |
| `ProxyConfigurationError` | Missing command or file, or an invalid `classify_error` result. | No |
| `UpstreamError` | Any other error, including HTTP error statuses from the streamable HTTP transport. | No |

The MCP streamable HTTP client does not report the HTTP status of an error response. The proxy then
cannot tell an authentication failure from an unavailable upstream, so both fail as `UpstreamError`
and do not retry.

## Development

See [CONTRIBUTING.md](../CONTRIBUTING.md).

## License

[MIT](LICENSE)
