# temporalio-nexus-mcp

Python package for the Nexus MCP connector. Import path: `temporalio.nexusmcp`.

> [!NOTE]
> This project is currently experimental. APIs are subject to change.

## Features

| Feature | Module | Entry points |
| --- | --- | --- |
| Authoring: marks Nexus operations as MCP tools. | `temporalio.nexusmcp` | `service`. Safe to import in Workflow code. |
| | `temporalio.nexusmcp.handler` | `service_handler`, `tool`. Nexus handler code only. |
| Workflow client: calls Nexus-backed MCP tools from Workflow code. | `temporalio.nexusmcp.workflow` | `NexusMCPClient`. |
| Outbound proxy: runs upstream MCP tool calls as Activities behind a Nexus service. | `temporalio.nexusmcp.outbound` | `MCPProxyPlugin`, `Options`, `Upstream`. |

The inbound connector is in the [Go module](../go). AI SDK bindings for `NexusMCPClient` are in
[temporalio/ai-integrations](https://github.com/temporalio/ai-integrations).

## Development

See [CONTRIBUTING.md](../.github/CONTRIBUTING.md).
