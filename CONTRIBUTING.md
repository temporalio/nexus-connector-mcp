# Contributing

This guide tells you how to set up the repository, make a change, and open a pull request.

## Repository layout

| Directory     | Contents                                                                     |
| ------------- | ---------------------------------------------------------------------------- |
| `go/`         | Go module `github.com/temporalio/nexus-connector-mcp/go`.                    |
| `python/`     | Python package `temporalio-nexus-mcp`. Source is in `src/temporalio/nexusmcp`. |
| `typescript/` | npm package `@temporalio/nexus-mcp`. Source is in `src`.                     |
| `samples/`    | Runnable samples.                                                            |

Each language directory is a separate package with its own lockfile.

## Set up

This project uses [mise] to pin every tool it depends on: Go, golangci-lint, Python, uv, Node, and
pnpm. Install mise, then run these commands in the repository root:

```sh
mise install
mise run deps
```

Run Python commands through `mise run` or from a shell with mise activated. The root `mise.toml`
sets `UV_NO_EDITABLE=1`, so uv installs the package as a wheel.

## Useful commands

`mise` is also the task runner. Run `mise tasks` to list all tasks.

| Command           | Description          |
| ----------------- | -------------------- |
| `mise run deps`   | Install dependencies |
| `mise run lint`   | Lint and type-check  |
| `mise run format` | Format               |
| `mise run test`   | Run unit tests       |
| `mise run build`  | Build packages       |

Each task has one subtask per language, for example `mise run lint:go`, `mise run test:python`, and
`mise run build:typescript`.

To run one test:

```sh
(cd go && go test ./inbound/... -run TestOperationIDs)
(cd python && uv run pytest tests/test_workflow.py -k <pattern>)
(cd typescript && pnpm run build && pnpm exec ava lib/__tests__/workflow.test.js --match '<title>')
```

## Make a change

1. Create a branch from `main`. Contributors outside the repository work in a fork.
2. Make one change per pull request. If you change a public API in one language, say in the pull
   request whether the other languages need the same change.
3. Add or update tests for the change:
   - Go: `*_test.go` next to the code. Use `testify` `require` and `t.Parallel()` where possible.
   - Python: `python/tests`, with pytest.
   - TypeScript: `typescript/src/__tests__`, with ava.
   - Prefer real objects over mocks.
4. Run `mise run format`, then `mise run lint` and `mise run test`. CI runs the `deps`, `lint`,
   `test`, and `build` tasks for each language on each pull request.

## Pull requests

- Title: start with the area in brackets, then say what changed. Examples:
  `[Inbound][Go] Elicitation for Workflow-backed tools`, `[Outbound][Python] README updates`,
  `[ci] Release workflows`. Start with an upper-case letter. Do not end with a period. Use the same
  format for commit messages.
- Description: say what changed and why.
- A code owner in [`.github/CODEOWNERS`](.github/CODEOWNERS) reviews the pull request. CI must pass
  before merge.

## Releases

See [RELEASE.md](RELEASE.md).

## Contributor License Agreement

All contributors must complete the Temporal Contributor License Agreement (CLA) before changes can be
merged. A link to the CLA will be posted in the pull request.

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).

[mise]: https://mise.jdx.dev/
