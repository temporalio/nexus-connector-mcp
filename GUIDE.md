# Guide: durable tools for agents

This guide explains what the Nexus MCP connector is for, which pattern to pick, and how to design
tools that stay safe when calls fail. The package READMEs ([Go](go/README.md),
[Python](python/README.md), [TypeScript](typescript/README.md)) are the API reference. This guide
covers the decisions around the API.

> [!NOTE]
> The connector is experimental and APIs can change. Check each claim here against the README of
> your language before you build on it.

## The use case

An AI agent calls tools over [MCP](https://modelcontextprotocol.io). A tool call crosses a network,
may run for minutes, and may change something in the outside world. Plain MCP gives the caller a
connection and a timeout. It does not give a record of the call, a way to ask about it later, a
way to cancel it, or a rule for what a retry is allowed to do.

The connector puts Temporal behind the tool call:

- Every call is a durable Nexus operation. You can see it, ask for its state, and cancel it.
- A slow call becomes an MCP task, so the agent is not stuck holding a connection.
- A call that fails is retried only when retrying is safe.
- The same tools work from an MCP client, such as Claude Code, and from a Workflow.

It does not make tool calls "guaranteed delivery". It makes each call visible and controlled, and it
gives you the pieces to build reliable writes. See [Reliability, honestly](#reliability-honestly).

## Which pattern do you need?

```mermaid
flowchart TD
    start{"What do you have?"}
    start -->|"An existing MCP server"| p1["Pattern 1<br/>Wrap it with the outbound proxy"]
    start -->|"Logic you will write"| steps{"More than one step,<br/>or does it wait?"}
    steps -->|"Yes: waits, approvals, state"| p2a["Pattern 2<br/>Tool backed by a Workflow"]
    steps -->|"No: one durable call"| p2b["Pattern 2<br/>Tool backed by an Activity<br/>or a sync operation"]
    start -->|"An agent that is a Workflow"| p3["Pattern 3<br/>Call tools with NexusMCPClient"]
    p1 --> many{"Several services?"}
    p2a --> many
    p2b --> many
    many -->|"Yes"| p4["Pattern 4<br/>One front door, many services"]
```

| Pattern | Use it when | You write | Reliability you get |
| --- | --- | --- | --- |
| 1. Wrap an upstream | The tool already exists as an MCP server you do not control | A small Worker with `MCPProxyPlugin` | A recorded call, timeouts, retries for safe tools, cancel |
| 2. Durable tool | You own the logic behind the tool | A Nexus service with tools | Whatever your Workflow or Activity gives you, including multi-step logic |
| 3. Workflow as caller | The agent loop runs inside a Workflow | A Workflow using `NexusMCPClient` | Durable waits and cancellation across the whole agent run |
| 4. Many services | Teams or upstreams each own a service | One `inbound` connector with several services | One address for clients, one endpoint per service |

## How a call travels

```mermaid
flowchart TD
    client["MCP client<br/>Claude Code, Codex, an SDK agent"]
    inbound["Inbound connector<br/>Go, one MCP address"]
    temporal[("Temporal<br/>Nexus endpoint per service")]
    own["Your Nexus service<br/>operations marked as tools"]
    proxy["Outbound proxy Worker"]
    upstream["Third party MCP server"]
    workflow["Workflow with<br/>NexusMCPClient"]

    client -->|"tools/call"| inbound
    inbound -->|"Nexus operation"| temporal
    workflow -->|"Nexus operation"| temporal
    temporal --> own
    temporal --> proxy
    proxy -->|"Standalone Activity"| upstream
```

The connector maps MCP methods to Nexus like this (details in the [Go README](go/README.md#serve-tools-to-mcp-clients)):

| MCP method | Nexus |
| --- | --- |
| `tools/list` | Runs the `list_tools` operation of each service and merges the tools |
| `tools/call` | Starts the operation of the tool and waits for its result |
| `tasks/get` | Describes the operation, and returns the result when it is complete |
| `tasks/cancel` | Cancels the operation |

### Fast calls and slow calls

With `ReturnTaskAfter` set, a client that supports the MCP tasks extension gets the result if the
call finishes in time, and a task if it takes longer. The client then polls `tasks/get`, or is told
when the task completes.

```mermaid
sequenceDiagram
    participant C as MCP client
    participant I as Inbound connector
    participant T as Temporal
    participant H as Handler Worker
    C->>I: tools call
    I->>T: start Nexus operation
    T->>H: run the operation
    Note over I: ReturnTaskAfter passes
    I-->>C: task id
    H-->>T: result
    C->>I: tasks get
    I->>T: describe operation
    T-->>I: completed with result
    I-->>C: completed with result
    Note over C,I: tasks cancel works the same way and cancels the operation
```

## Pattern 1: wrap an existing MCP server

The outbound proxy turns each upstream MCP server into a Nexus service. Each tool call runs as a
[Standalone Activity](https://docs.temporal.io/standalone-activity), so Temporal records it, times
it out, and retries it by rule. The upstream changes nothing.

```mermaid
flowchart LR
    caller["Inbound connector<br/>or a Workflow"] --> endpoint["Nexus endpoint"]
    endpoint --> worker["Worker with<br/>MCPProxyPlugin"]
    worker -->|"tools list"| up["Upstream MCP server"]
    worker -->|"tools call as a<br/>Standalone Activity"| up
    secrets[("Credentials stay in<br/>the Worker")] -.-> worker
```

Start from the [Python README](python/README.md#proxy-upstream-mcp-servers) or the
[Go README](go/README.md#proxy-upstream-mcp-servers). The runnable version is in
[`samples/nexus_mcp_e2e`](samples/nexus_mcp_e2e) (`mcp_proxy`).

### How the proxy decides to retry

```mermaid
flowchart TD
    fail["A tool call fails"] --> kind{"What kind of failure?"}
    kind -->|"Upstream returned a tool result<br/>with isError set"| result["Returned to the caller as a result.<br/>The Activity completes."]
    kind -->|"Connection error,<br/>closed connection, timeout"| safe{"Tool annotated<br/>readOnlyHint or idempotentHint?"}
    kind -->|"Authentication, protocol,<br/>configuration, other"| final["Activity fails.<br/>Not retried."]
    safe -->|"Yes"| retry["Temporal default retry policy:<br/>backoff until success or timeout"]
    safe -->|"No"| once["One attempt.<br/>The caller decides what to do."]
```

What this means for you:

- **Tool annotations are the contract.** The proxy retries a tool only if its upstream marks it
  `readOnlyHint` or `idempotentHint`. If an upstream leaves annotations off, nothing retries. If it
  marks a write as idempotent when it is not, a retry can repeat the write. Check the annotations of
  every upstream you wrap.
- **Only connection failures retry.** A tool-level error and an HTTP error status are final answers.
  The README's [Failures](python/README.md#failures) table lists every class.
- **You can override per tool.** `activity_options_overrides` sets timeouts, retry policy and
  heartbeats for one tool, for example a longer timeout for a report that takes minutes.
- **A caller cannot tell "never arrived" from "arrived, reply lost"** after a connection error on a
  write. Only the upstream can, with an idempotency key. See below.

## Pattern 2: a durable tool you write

Mark Nexus operations as MCP tools and the connector serves them. The operation can be a synchronous
call, a Standalone Activity, or a Workflow. Use a Workflow when the tool has several steps, needs to
wait, or needs state.

```mermaid
flowchart LR
    tool["MCP tool<br/>= Nexus operation"] --> kind{"Backed by"}
    kind -->|"Short, reliable call"| sync["Sync operation<br/>10 second handler deadline"]
    kind -->|"One durable step"| act["Standalone Activity"]
    kind -->|"Several steps, waits, state"| wf["Workflow<br/>async operation, up to 60 days<br/>schedule to close in Temporal Cloud"]
```

The Temporal docs set the limits and the choice between these shapes: see
[How Nexus works](https://docs.temporal.io/nexus/how-nexus-works) and
[Nexus Standalone Activity](https://docs.temporal.io/nexus/standalone-activity), which is marked
pre-release at the time of writing. The sample's `get_delayed_lucky_number` is a Workflow-backed tool
that waits on a durable timer.

This is the pattern for reliable writes. A Workflow can retry an Activity, and an idempotency key
makes the outside service act once. See the next section.

## Pattern 3: an agent that runs as a Workflow

`NexusMCPClient` lists and calls tools from Workflow code. The Workflow waits durably for each tool,
and cancelling the Workflow cancels the operation.

```mermaid
sequenceDiagram
    participant W as Agent Workflow
    participant T as Temporal
    participant S as Tool service
    W->>T: list_tools
    T->>S: list_tools operation
    S-->>W: tool list
    W->>T: call_tool
    T->>S: tool operation
    S-->>W: result
    Note over W: The Workflow can wait, crash,<br/>and resume without losing the call
```

See [Call tools from a Workflow](python/README.md#call-tools-from-a-workflow). AI SDK bindings are in
[temporalio/ai-integrations](https://github.com/temporalio/ai-integrations).

## Pattern 4: many services, one front door

One inbound connector serves any number of Nexus services, and one proxy Worker can serve any number
of upstreams. Each service has its own Nexus endpoint, so each team controls its own access.

```mermaid
flowchart LR
    clients["MCP clients"] --> door["Inbound connector<br/>one MCP address"]
    door --> e1["weather-endpoint"]
    door --> e2["billing-endpoint"]
    door --> e3["github-endpoint"]
    e1 --> s1["Service: weather"]
    e2 --> s2["Service: billing"]
    e3 --> s3["Proxy for a GitHub MCP server"]
```

Set `PrefixToolNames` when services can add tools, so a new tool never renames an existing one. The
[Go README](go/README.md#multiple-services) explains the naming rules. A service list kept in a
file or a registry, and read at start-up, keeps adding a service from needing a code change.

## Reliability, honestly

| Claim | True? | Why |
| --- | --- | --- |
| Every call is recorded | Yes | Each call is a Nexus operation, backed by a Workflow or Activity |
| You can ask about a call, and cancel it | Yes | `tasks/get` and `tasks/cancel` from a client that supports the MCP tasks extension, or cancelling the caller Workflow |
| Safe calls survive a dropped connection | Yes | Retry for tools annotated read-only or idempotent |
| A write happens exactly once | Not by itself | Temporal runs an Activity at least once. The outside service must deduplicate |
| A call is held and delivered after a long upstream outage | No | A safe tool is retried only until its timeouts run out. A failed call is a failed call, not a queued message |

Temporal's own documentation puts the line in the same place: Activities are at-least-once, and
at-least-once execution plus an idempotent receiver gives effectively-once side effects. For a write
that must not repeat:

1. Make the outside service accept an idempotency key, or check state before it writes.
2. Build the key from a stable business identity, not a random value per attempt, and not only from
   the Workflow run, because a new run produces a new key.
3. Put the retries in a Workflow-backed tool (Pattern 2), where you control the retry policy.
4. Leave retries off for tools that have no key. One attempt, with the caller told the outcome is
   unknown, is a legitimate design.

```mermaid
flowchart LR
    c["Caller"] -->|"business id"| t["Durable tool"]
    t -->|"idempotency key from the id"| svc["Outside service"]
    svc -->|"first time: act<br/>repeat: return the first result"| t
```

## Security

- **Authenticate in front of the connector.** `inbound.NewServer` returns an MCP server. Add your
  authentication middleware around the handler, or use `CallerIdentity`. See the
  [Go README](go/README.md#authentication) and
  [`samples/go/oauth_inbound_connector`](samples/go/oauth_inbound_connector).
- **Keep upstream credentials in the Worker.** The proxy's Activity input holds only the tool name
  and arguments, and `client_factory` supplies the credentials. The OAuth samples under
  [`samples/python`](samples/python) show client secret, private key JWT, and workload identity.
- **Control who can call an endpoint.** A Nexus endpoint has an allowlist of caller namespaces, and
  none are allowed by default. See [Nexus Endpoints](https://docs.temporal.io/nexus/endpoints).
- **Error messages hide upstream detail.** The proxy's failure message holds only the failure type.

## Try it

The end-to-end sample runs every pattern above with fake services and no accounts:
[`samples/nexus_mcp_e2e`](samples/nexus_mcp_e2e). The shortest path, with each recipe in its own
terminal because they keep running:

```bash
just temporal                     # dev server with the needed settings
just setup                        # the two Nexus endpoints
just third-party-mcp-server
just nexus-backed-mcp-server python
just mcp-proxy python
just inbound-connector
just tasks-client                 # MCP tasks, no LLM
```

Then register `http://localhost:8080/mcp` in Claude Code and ask it to call a long tool. What to
look at in the Temporal UI is in the sample's README.

## Status and limits

- The project is experimental, and the proxy retries only connection failures today.
- The server needs Standalone Nexus Operations and Standalone Activities enabled. The sample's
  `justfile` has the exact dynamic-config values for a local server.
- Elicitation for Workflow-backed tools is not in a release yet. It is tracked in
  [pull request 43](https://github.com/temporalio/nexus-connector-mcp/pull/43).
- A synchronous Nexus operation has a 10 second handler deadline. Use an asynchronous operation for
  anything slower.

## Related work and further reading

**In Temporal**

- [Temporal Nexus](https://docs.temporal.io/nexus) and [How Nexus works](https://docs.temporal.io/nexus/how-nexus-works)
- [Standalone Activities](https://docs.temporal.io/standalone-activity): retries, timeouts, and
  deduplication by Activity ID
- [Idempotency in Activity definitions](https://docs.temporal.io/activity-definition#idempotency)
  and [Idempotency and durable execution](https://temporal.io/blog/idempotency-and-durable-execution)
- [Why making every Activity idempotent doesn't make your Workflow idempotent](https://temporal.io/blog/idempotent-workflows-temporal)
- [Delayed callback (webhooks) design pattern](https://docs.temporal.io/design-patterns/delayed-callback)

**Other projects that join MCP and Temporal**

- [temporal-community/durable-async-mcp](https://github.com/temporal-community/durable-async-mcp):
  MCP tasks backed by a Workflow, an invoice example.
- [temporal-community/durable-mcp](https://github.com/temporal-community/durable-mcp)
- [temporal-community/bedrock-agents-mcp-workshop](https://github.com/temporal-community/bedrock-agents-mcp-workshop)
- [temporalio/ai-integrations](https://github.com/temporalio/ai-integrations): AI SDK bindings for
  `NexusMCPClient`.
- [temporalio/temporal-mcp](https://github.com/temporalio/temporal-mcp): a different thing. It gives
  agents access to Temporal itself.

**MCP**

- [Model Context Protocol](https://modelcontextprotocol.io): the specification, including tool
  annotations and the tasks extension.
