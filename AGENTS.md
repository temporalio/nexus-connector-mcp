# AGENTS.md

[CONTRIBUTING.md](CONTRIBUTING.md) is the guide for setup, tests, and pull requests. This file adds
the rules for agents.

## Git Workflow

### Branch and PR Requirements

- **NEVER** push changes directly to the `main` branch.
- **ALWAYS** create a new branch for changes.
- **ALWAYS** submit a Pull Request for code review.
- Branch naming convention: `username/feature-name`.

### Commit Requirements

- Use the pull request title format in [CONTRIBUTING.md](CONTRIBUTING.md#pull-requests) for the
  first line of the commit message, for example `[Inbound][Go] <what changed>` or `[ci] <what changed>`.
- Do not add co-author attribution for AI agents.
- Run `mise run format` before committing.

## Repository Layout

| Directory     | Contents                                                                   |
| ------------- | -------------------------------------------------------------------------- |
| `go/`         | Go module `go.temporal.io/nexus-mcp`.                  |
| `go/inbound`  | `NewServer`: returns an MCP server that maps MCP requests to Nexus.        |
| `go/outbound` | `NewPlugin`: Worker plugin that proxies upstream MCP servers.              |
| `go/nexusmcp` | `Tool`, `Register`: mark Nexus operations as MCP tools.                    |
| `python/`     | `temporalio-nexus-mcp`. Source is in `python/src/temporalio/nexusmcp`.    |
| `typescript/` | `@temporalio/nexus-mcp`. Source is in `typescript/src`.                    |
| `inbound-connector/` | `nexus-mcp-inbound` binary: runs `inbound.NewServer` from a YAML config. |

Each language directory is a separate package with its own lockfile. The root `mise.toml` pins the
tools and defines the tasks.

The API shapes follow the inbound and outbound connector design blueprints. Do not change an
exported name or signature without a matching blueprint change.

## Useful Commands

```sh
mise run deps     # Install dependencies for all languages
mise run lint     # Lint and type-check all languages
mise run format   # Format all languages
mise run test     # Run unit tests for all languages
mise run build    # Build all packages

# Run one language
mise run test:go
mise run lint:python
mise run build:typescript

# Run a single test
cd go && go test ./inbound/... -run TestOperationIDs
cd python && uv run pytest tests/test_handler.py -k list_tools
```

## Code Style & Conventions

- Fix lint errors before pushing. Run `mise run format` before fixing them by hand.
- Code comments state the mechanism and the reason. No incident history.

### Go

- `gci` enforces three import groups in order: standard library, third-party, local module
  (`go.temporal.io/nexus-mcp`). `mise run format` fixes the order.
- Tests use `testify` (`require`, not `assert`) and `t.Parallel()` where possible.

### Python

- The SDK wheel owns the `temporalio` package. Do not add `__init__.py` to `python/src/temporalio`.
- uv installs this package as a wheel, not in editable mode. The root `mise.toml` sets
  `UV_NO_EDITABLE=1`. Run Python commands through `mise run` or from a shell with mise activated.
- `temporalio.nexusmcp`, `temporalio.nexusmcp.handler`, and `temporalio.nexusmcp.workflow` must
  stay safe to import in Workflow code. `temporalio.nexusmcp` imports `handler` to export
  `service_handler` and `tool`.
- Type checkers: pyright, mypy, and basedpyright (`python/basedpyrightconfig.json`). Docstrings use
  the Google convention.

### TypeScript

- Prettier formats the code. ESLint enforces import order and type-only imports.
- Tests use ava and run from the compiled `lib/` output.

### License files

`python/LICENSE` and `typescript/LICENSE` are copies of the root `LICENSE`. The package builds
include them. Keep the three files identical.
