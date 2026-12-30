# Nexus MCP e2e sample

MCP clients call two kinds of MCP servers through Temporal Nexus:

- A **Nexus-backed MCP server**: Nexus operations marked as MCP tools.
- An **MCP proxy**: a Nexus service in front of a **third-party MCP server**. Each tool call runs as
  a Standalone Activity.

```mermaid
flowchart LR
    subgraph clients["mcp_client"]
        agent["openai_agent, tasks_client,<br/>Claude Code, Codex"]
        caller["workflow_caller<br/>Python, TypeScript"]
        kit["agent_kit<br/>Temporal Agent Kit"]
    end
    connector["inbound_connector<br/>Go, localhost:8080/mcp or stdio"]
    temporal[("Temporal")]
    backed["nexus_backed_mcp_server<br/>Go, Python, TypeScript"]
    proxy["mcp_proxy<br/>Go, Python"]
    third["third_party_mcp_server<br/>127.0.0.1:9000/mcp"]

    agent -->|MCP| connector
    connector -->|Nexus operation| temporal
    caller -->|NexusMCPClient| temporal
    kit -->|nexus_native_mcp_server| temporal
    temporal -->|lucky-number-endpoint| backed
    temporal -->|weather-endpoint| proxy
    proxy -->|Standalone Activity| third
```

| Directory | Part | Languages |
| --- | --- | --- |
| [`nexus_backed_mcp_server`](nexus_backed_mcp_server) | Worker for the `lucky-number` service. Its operations are MCP tools. | Go, Python, TypeScript |
| [`third_party_mcp_server`](third_party_mcp_server) | Plain MCP server. It does not use Temporal. | Python |
| [`mcp_proxy`](mcp_proxy) | Worker for the `weather` service. It proxies the third-party MCP server. | Go, Python |
| [`inbound_connector`](inbound_connector) | MCP server that serves the tools of both services to MCP clients over Streamable HTTP. | Go |
| [`inbound_connector_stdio`](inbound_connector_stdio) | The same MCP server over stdio. The MCP client starts it. | Go |
| [`mcp_client/workflow_caller`](mcp_client/workflow_caller) | Workflow that calls the tools through `NexusMCPClient`. No LLM. | Python, TypeScript |
| [`mcp_client/tasks_client`](mcp_client/tasks_client) | MCP client with the MCP tasks extension. No LLM. | Python |
| [`mcp_client/openai_agent`](mcp_client/openai_agent) | OpenAI Agents SDK agent that uses the inbound connector. | Python |
| [`mcp_client/agent_kit`](mcp_client/agent_kit) | [Temporal Agent Kit](https://github.com/temporalio-labs/temporal-agent-kit) agent that calls the tools over Nexus from its Workflow, with `nexus_native_mcp_server`. | Python |

The versions of one part in different languages serve the same Nexus service on the same task queue,
with the same tools. Run one version of each part. Any client works with any version.

| Tool | Service | Backing |
| --- | --- | --- |
| `get_lucky_number` | `lucky-number` | Sync Nexus operation. Returns at once. |
| `get_delayed_lucky_number` | `lucky-number` | Workflow. Waits on a durable timer, 5 seconds by default. |
| `get_weather` | `weather` | Standalone Activity that calls the third-party server. Returns at once. |
| `get_forecast_report` | `weather` | Standalone Activity that calls the third-party server. Takes 30 seconds by default. |

## Run

Requirements: [`just`](https://github.com/casey/just), the
[`temporal`](https://docs.temporal.io/cli) CLI, and the tools of the repository's `mise.toml`: Go,
uv, Node.js, and pnpm. Run every command from this directory. Run `just` to list the recipes.

### Start the servers

Run each recipe in its own terminal, in this order:

```bash
just temporal                          # dev server
just setup                             # once per dev server: the two Nexus endpoints
just third-party-mcp-server
just nexus-backed-mcp-server python    # or go, or typescript
just mcp-proxy python                  # or go
```

### Call the tools

Pick a client.

**Workflow caller.** A Workflow calls the tools through `NexusMCPClient`. No LLM.

```bash
just workflow-caller python            # or typescript
```

**Temporal Agent Kit agent.** It calls the tools over Nexus from its Workflow. Set
`OPENAI_API_KEY`, then run the Worker and the Agent Kit UI, each in its own terminal:

```bash
just agent-kit-worker
```

```bash
just agent-kit-ui
```

Open <http://localhost:8000>, select **Nexus MCP agent**, and chat.

**MCP clients over HTTP.** Start the inbound connector in its own terminal. It serves the tools at
`http://localhost:8080/mcp`:

```bash
just inbound-connector
```

Then use one of these clients:

```bash
just tasks-client                      # MCP tasks extension. No LLM.
```

```bash
just openai-agent "What is Ada's delayed lucky number, and the weather in Lisbon?"   # needs OPENAI_API_KEY
```

```bash
claude mcp add --transport http nexus-tools http://localhost:8080/mcp
```

```bash
codex mcp add nexus-tools --url http://localhost:8080/mcp
```

**MCP clients over stdio.** Claude Code or Codex starts the connector binary itself, so do not run
`just inbound-connector`. Build the binary and register its absolute path:

```bash
just build-stdio-connector
claude mcp add nexus-tools-stdio -- "$(pwd)/bin/inbound_connector_stdio"
```

```bash
just build-stdio-connector
codex mcp add nexus-tools-stdio -- "$(pwd)/bin/inbound_connector_stdio"
```

Over stdio, the connector has no caller identity, so its tasks have no owner. Use it for one local
client. See [`samples/go/oauth_inbound_connector`](../go/oauth_inbound_connector) for a connector
behind OAuth.

## What to look at

- The Temporal UI shows the Workflows: the `CallerWorkflow` runs, the `NexusMCPAgent` sessions of
  the Agent Kit agent, and the Workflows that back `get_delayed_lucky_number`. The history of a
  caller or agent Workflow shows the Nexus operations of its tool calls, and of the tool listings
  that do not come from the client cache.
- The Agent Kit UI shows each agent turn with its tool calls.
- `tasks_client` shows the MCP tasks extension. A call that completes within 2 seconds returns its
  result. A longer call returns a task. The task ID is the Nexus operation ID. `tasks/get`
  describes the operation, and `tasks/cancel` cancels it.
- `temporal workflow list` shows the Workflows that back `get_delayed_lucky_number`, and the
  `CallerWorkflow` runs.
- `temporal activity list` shows a Standalone Activity for each call to a `weather` tool.
