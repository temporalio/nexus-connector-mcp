# Releasing

Each language is a separate package with its own version and tag. Release one language at a time.
The release workflows create the tag and the GitHub release. Do not push a version tag by hand. Do
not publish a draft release from the GitHub UI.

| Package | Registry | Version | Tag |
| --- | --- | --- | --- |
| `go.temporal.io/nexus-mcp` | Go module proxy | `connectorVersion` in `go/inbound/mcp_handler.go` | `go/v0.1.0` |
| `temporalio-nexus-mcp` | PyPI | `version` in `python/pyproject.toml` | `python/v0.1.0` |
| `@temporalio/nexus-mcp` | npm | `version` in `typescript/package.json` | `typescript/v0.1.0` |

## Version format

| Language | Release | Pre-release |
| --- | --- | --- |
| Go | `0.1.0` | `0.1.0-rc.1` |
| Python | `0.1.0` | `0.1.0rc1` |
| TypeScript | `0.1.0` | `0.1.0-rc.1` |

A pre-release version gets a GitHub pre-release. On npm it gets the dist-tag `next`. A published
version cannot be changed or published again, so release a pre-release first if you are not sure.

## Steps

The examples release Python `0.1.0` from `main`. Use your language and version.

### 1. Bump the version

Create a branch from `main` and change the version:

- Go: set `connectorVersion` in `go/inbound/mcp_handler.go`:

  ```go
  connectorVersion = "0.1.0"
  ```

- Python: in `python/`, run this command. It updates `pyproject.toml` and `uv.lock`.

  ```sh
  uv version --no-sync 0.1.0
  ```

- TypeScript: in `typescript/`, run this command. It updates `package.json`.

  ```sh
  pnpm version 0.1.0 --no-git-tag-version
  ```

Open a pull request, for example `[python] Release 0.1.0`, and merge it. CI fails if the version is
not valid.

### 2. Prepare the release

Run the **Prepare release** workflow with the language and `ref`. `ref` is a branch or commit SHA,
and defaults to `main`. The commit must be on `main` or a `release/*` branch.

```sh
gh workflow run release-prepare.yml -f language=python -f ref=main
```

The workflow creates a draft release for the tag, with generated notes. It creates no tag. It fails
if that version already has a tag, a release, or a draft.

### 3. Review the draft

Open the draft on the releases page of the repository, or run:

```sh
gh release view python/v0.1.0
```

The notes list the pull requests since the previous release of the same language. For the first
release of a language, they list every commit. The notes include changes to all languages. Edit the
notes in the GitHub UI to keep the changes of this package. Do not publish the draft.

### 4. Publish the release

Run the **Publish release** workflow from `main` with the same language and `ref`. `gh workflow
run` uses `main` unless you pass `--ref`:

```sh
gh workflow run release-publish.yml -f language=python -f ref=main
```

The workflow resolves `ref` to one commit and runs CI and the e2e tests on it. It then publishes the draft, which
creates the tag on that commit. For Python and TypeScript, it then builds that commit, and the
upload job waits for approval in the `pypi` or `npm` environment. A maintainer approves the job in
the workflow run, and the job uploads the package. The tag exists before the approval.

The `npm` job stages the TypeScript package. A maintainer with publish access approves the staged
version on npm with 2FA: on the package page under **Staged Packages**, or with
`npm stage approve`. The version cannot be installed before the approval.

Python uploads the same build twice. The `testpypi` job uploads to TestPyPI and waits for approval
in the `testpypi` environment. The `pypi` job starts only after the TestPyPI upload succeeds.

### 5. Check the release

- Go: `GOPROXY=https://proxy.golang.org go list -m go.temporal.io/nexus-mcp@v0.1.0`
- Python: <https://test.pypi.org/project/temporalio-nexus-mcp/> and
  <https://pypi.org/project/temporalio-nexus-mcp/>
- TypeScript: `npm view @temporalio/nexus-mcp versions`

## If something fails

| Problem | Action |
| --- | --- |
| **Prepare release** fails because a draft exists | Delete the draft, or publish it with step 4. |
| CI or the e2e tests fail in **Publish release** | Merge a fix to `ref`, then run **Publish release** again. If the fix changes the version, delete the draft and start from step 1. |
| The upload fails after the tag exists | Re-run the failed job. |
| `ref` is not on `main` or a `release/*` branch | Merge the change to `main` or a `release/*` branch, then run the workflow again with that branch. |
| **Publish release** fails because it does not run from `main` | Run it again from `main`. `ref` chooses the commit. |
| Nobody approves the upload job, or a maintainer rejects it | The tag and the release exist without a package. Re-run the job and approve it. |
| Nobody approves the staged npm version | `npm view` does not list it. Approve it on npm. |
| `ref` moved after step 2 | **Publish release** tags the commit it resolved and checked. That commit must still have the same version. |
| **Release tag guard** fails | Delete the tag and the release, then follow the steps above. |

The **Release tag guard** workflow runs when someone other than the release workflows pushes a
`go/v*`, `python/v*`, or `typescript/v*` tag or publishes a release. It fails if the tag does not
match the version in the code, the tag is not on `main` or a `release/*` branch, the tag has no
published release, or someone published the release by hand. It reports after the tag exists and
cannot remove it.

The Go proxy can fetch a tag as soon as it exists. A fetched version cannot change.

## Registry setup

TestPyPI, PyPI, and npm authenticate uploads with trusted publishing. Each trusted publisher names
this repository, the workflow file `release-publish.yml`, and the environment `testpypi`, `pypi`,
or `npm`. The npm trusted publisher allows `npm stage publish` only.

The `testpypi`, `pypi`, and `npm` environments are set in the repository settings, under **Environments**. Each
one accepts only runs from `main`, and needs a maintainer to approve each upload job.
