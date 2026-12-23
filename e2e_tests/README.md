# E2E tests

The e2e tests run the inbound connector, the outbound proxy, and the Workflow client of each language
against each other. All parts are real: a Temporal dev server, SDK Workers, and MCP clients and
servers.

## Run

```bash
mise run e2e
```

The task builds the TypeScript package and fixtures, then runs `go test -tags e2e` in this directory.
After one `mise run e2e`, run one cell with `-run`:

```bash
cd e2e_tests && go test -tags e2e -run 'TestHandlerKinds/typescript/start_update' .
```

| Variable | Purpose |
| --- | --- |
| `TEMPORAL_ADDRESS` | Use a running dev server. It needs the flags in `harness/env.go`. The tests print them. |
| `E2E_LOG_DIR` | Directory for the dev server and fixture logs. The default is a temp directory. |

## Components

```mermaid
flowchart LR
    subgraph callers["Callers"]
        gomcp["go-mcp<br/>Go MCP client → inbound connector"]
        wf["python, typescript<br/>CallerWorkflow with NexusMCPClient"]
    end
    temporal[("Temporal dev server<br/>Nexus endpoints")]
    subgraph workers["Workers"]
        handlers["Handlers<br/>Go, Python, TypeScript"]
        proxies["Proxies<br/>Go, Python"]
    end
    upstream["Upstream MCP server"]

    gomcp & wf --> temporal
    temporal -->|"e2e-contract-*"| handlers
    temporal -->|"e2e-proxy-*"| proxies
    proxies -->|Standalone Activity| upstream
```

Go parts run in the test process: the MCP client, the connector, the Go Workers, and the upstream.
Python and TypeScript parts run as subprocesses.

## Flow

1. `TestMain` starts one Temporal dev server, or connects to `TEMPORAL_ADDRESS`.
2. A test asks `env` for its fixtures, for example `env.Handler("python")`, `env.Proxy("go")`, or
   `env.Connector(opts)`. The harness starts each fixture once and creates its Nexus endpoint.
   Parallel tests share it.
3. The test calls a tool through a caller:
   - `go-mcp`: Go MCP client → inbound connector → Nexus operation.
   - `python`, `typescript`: a subprocess runs `CallerWorkflow`, which calls through
     `NexusMCPClient`.
4. The endpoint selects the Worker. A handler Worker runs the operation. A proxy Worker calls the
   upstream MCP server from a Standalone Activity.
5. The test compares the result with the expected value in `contract/`.
6. `env.Stop` stops the fixtures in reverse order, then the dev server.

Subprocess fixtures:

- A Worker prints `READY` when it serves. It exits when its stdin closes, so it stops when the test
  process dies.
- A caller runs one call. The harness sets its Workflow ID and kills it at the call timeout: one
  minute, or 30 seconds for a call that must fail fast. The test error has the caller's stderr.

## Tests

| File | Tests | Callers × servers | Checks |
| --- | --- | --- | --- |
| `handler_kinds_test.go` | `TestHandlerKinds` | `go-mcp` × each handler | Each operation kind: sync, Workflow run and start, Activity, Update, sync Temporal operation, renamed operation. |
| | `TestCustomAsyncHandler` | MCP tasks client × each handler | A custom async handler returns a working task. |
| `inbound_modes_test.go` | `TestToolCall…`, `TestReturnTask…`, `TestTaskCancel…`, `TestClientCancel…`, `TestUnknownTool…` | MCP tasks client × Go handler. `TestUnknownToolFromMCPClient`: `go-mcp` × each handler. | Tasks, the wait budget, cancellation, unknown tools. |
| `elicitation_test.go` | `TestElicitation…`, `TestTaskUpdateWith…` | MCP tasks client and Go MCP client × the `elicit` service of the Go handler | A tool asks for input, the client answers with `tasks/update`, a new `tools/call`, or an `elicitation/create` response, and the tool returns the answer. Invalid responses fail. Responses that no request waits for are acknowledged. |
| `cross_language_test.go` | `TestCrossLanguage` | Each caller × each handler | Sync, Workflow run, failure. |
| | `TestDuplicateToolNames` | `python`, `typescript` × `tool-lists` | A duplicate tool name fails the caller with a non-retryable error. |
| `schema_parity_test.go` | `TestSchemaParity` | `go-mcp` × each handler | All handlers list the same schemas. |
| `operation_options_test.go` | `TestNexusOperationOptions`, `TestNexusOperationTimeout` | `python`, `typescript` × Go handler | Operation timeouts in the caller history. A timeout gives a tool error. |
| `outbound_test.go` | `TestOutbound`, `TestOutboundUnknownTool`, `TestOutboundHTTPErrorStatus`, `TestOutboundInvalidToolList` | Each caller × each proxy | Result, tool error, JSON-RPC error, unknown tool. HTTP 401 and 503, and invalid tool lists, fail with no retries. |
| | `TestOutboundElicitation…` | Go MCP client, MCP tasks client, `python`, `typescript` × each proxy | The upstream asks two questions, and the MCP client answers. The task fails if the connector already returned one. A Workflow caller gets a tool error. |
| | `TestOutboundToolNewUpstream` | `go-mcp` × each proxy | A tool added upstream after the proxy cached the list. The call does no `tools/list`. |
| `multiple_services_test.go` | `TestMultipleServices…`, `TestServesNameThatBreaksMCPRules`, `TestPrefixMakesReservedName`, `TestServiceNameThatCanStartToolNames`, `TestListCancelledWithUncomparableCause` | `go-mcp` × one connector with more than one service | Merged tool list, invalid list, tool names, prefixes, service name checks, a cancelled `tools/list`. |

## Fixtures

Each Worker has a task queue and the Nexus endpoint `e2e-<task queue>`.

| Task queue | Worker | Used by |
| --- | --- | --- |
| `contract-<lang>` | Handler of `<lang>` for the contract service | Most tests |
| `proxy-<lang>` | Proxy of `<lang>` for the shared upstream | `TestOutbound`, `TestOutboundUnknownTool`, `TestOutboundHTTPErrorStatus`, `TestOutboundElicitation…`, `TestMultipleServices` |
| `proxy-<lang>-<list>` | Proxy for an upstream with an invalid list: `reserved` or `duplicate` | `TestOutboundInvalidToolList` |
| `proxy-<lang>-new-upstream` | Proxy with its own upstream | `TestOutboundToolNewUpstream` |
| `tool-lists` | Go services with special tool lists | `TestDuplicateToolNames`, `multiple_services_test.go` |
| `slow-tools` | Go service with a slow `list_tools` | `TestListCancelledWithUncomparableCause` |

The contract echo operations return `{message, kind}`. `kind` is the Temporal primitive that ran:
`sync`, `workflow`, `activity`, or `update`.

The Go handler also serves the `elicit` service. Its tools ask the MCP client for an answer with
`nexusmcp.Elicitor`. The other handlers do not have it.

The shared upstream lists `ask`, `echo`, `tool_error`, `broken`, `unauthorized`, and `unavailable`:

- `ask` asks for a city and a seat with `input_required`, one at a time.
- `broken` returns a JSON-RPC internal error.
- `unauthorized` returns HTTP 401, and `unavailable` returns HTTP 503, with no JSON-RPC body.
- The last three have `readOnlyHint: true`, so the proxy retries them by default. A test that fails
  fast shows that the proxy marks the error as not retryable.

## Layout

| Path | Contents |
| --- | --- |
| `contract/` | Contract service: operation names, types, expected results. |
| `harness/` | Dev server, endpoints, fixture processes, MCP clients. |
| `fixtures/go/` | Go handler, proxy, and upstream MCP servers. |
| `fixtures/python/`, `fixtures/typescript/` | Handler, proxy, and caller programs. TypeScript has no proxy. |

The Python and TypeScript fixtures use the same file names:

| File | Contents |
| --- | --- |
| `handler`, `proxy`, `caller` | Programs that the harness runs. |
| `contract` | Types and names of the contract service. |
| `workflows` | All Workflows, including `CallerWorkflow`. |
| `activities` | The echo Activity. |
| `stdin` | Exits the program when stdin closes. |
