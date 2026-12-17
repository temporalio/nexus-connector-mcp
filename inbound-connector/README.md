# nexus-mcp-inbound

`nexus-mcp-inbound` runs the [inbound connector](../go/README.md#serve-tools-to-mcp-clients) from a
YAML config. Teams that write their Nexus handlers in Python or TypeScript can expose them to MCP
clients without writing a Go service.

> [!NOTE]
> This project is currently experimental. The config format is subject to change.

The binary:

- Serves each configured Nexus service as an MCP server at `/mcp/{name}`, over stateless Streamable
  HTTP.
- Acts as an OAuth resource server. It checks JWT access tokens from one OIDC issuer: signature,
  issuer, audience, expiry and required scopes. It runs no OAuth flows and issues no tokens.
- Serves protected resource metadata (RFC 9728) for each server at
  `/.well-known/oauth-protected-resource/mcp/{name}`, so MCP clients can find the issuer.
- Allows a caller on a server only if a scope in its token matches an `authorization` rule that
  lists the server.
- Writes one JSON audit record per `tools/call` to stdout. Logs go to stderr.
- Serves `GET /healthz` without a token.

## Build

```bash
cd inbound-connector && go build .
```

## Configure

Start from [connector.example.yaml](connector.example.yaml):

```yaml
temporal:
  profile: default                  # standard Temporal client config (envconfig)
  codec:                            # optional
    endpoint: https://codec.example.com
    auth: { bearer_token_env: CODEC_TOKEN }

listen:
  address: ":8080"
  public_url: https://connector.example.com

auth:
  issuer: https://login.example.com/
  audience: https://connector.example.com
  required_scopes: [mcp:access]

servers:
  - name: environments              # served at /mcp/environments
    endpoint: platform-endpoint
    service: environments
  - name: tickets                   # served at /mcp/tickets
    endpoint: mcp-tools-endpoint
    service: tickets

authorization:                      # no match = no access
  rules:
    - { scope: platform:tools, servers: [environments, tickets] }
    - { scope: support:tools,  servers: [tickets] }
```

| Key | Meaning |
| --- | --- |
| `temporal.profile` | Profile of the [Temporal client config](https://docs.temporal.io/develop/environment-configuration). The `TEMPORAL_*` environment variables apply on top. Without it, `TEMPORAL_PROFILE` or `default`. |
| `temporal.codec` | Optional remote codec server for encrypted payloads. `auth.bearer_token_env` names the environment variable that holds its bearer token. |
| `listen.public_url` | The origin clients reach the binary at, with no path. Server `name` has the resource `public_url/mcp/name`. |
| `auth.issuer` | The exact `iss` of the tokens. The binary reads its OIDC discovery document and signing keys. |
| `auth.audience` | The `aud` the tokens must have: your connector's API identifier. |
| `auth.required_scopes` | Scopes every token must have, in `scope` or `scp`. |
| `servers` | One MCP server per Nexus service. `endpoint` is the Nexus endpoint, `service` the Nexus service name. |
| `authorization.rules` | A token with `scope` may use `servers`. A caller that matches no rule for a server gets 403. |

The binary rejects unknown keys and stops at startup on an invalid config, naming the bad field.
URLs must use `https`, except on `localhost` or a loopback address. The metadata and 401 challenge
of each server advertise the required scopes and the scopes of the rules that list it, so MCP
clients ask for them.

## Run

```bash
nexus-mcp-inbound --config connector.yaml
```

Serve it behind HTTPS at `public_url`. In your identity provider, create an API with the identifier
`auth.audience`, add the scopes, and register the MCP client. Then add
`https://connector.example.com/mcp/tickets` to the MCP client.

For local testing, serve one server over stdio with no auth. The `listen`, `auth` and
`authorization` sections are then optional, and audit records go to stderr.

```bash
nexus-mcp-inbound --config connector.yaml --stdio --server tickets
```

The Temporal namespace needs Standalone Nexus Operations. The handler Worker serves the Nexus
services as described in the [Go](../go/README.md), [Python](../python/README.md) and
[TypeScript](../typescript/README.md) READMEs.

## Audit records

```json
{"time":"2026-12-17T17:52:44.563Z","caller":"https://login.example.com/#alice","server":"tickets","tool":"echo","outcome":"ok","duration_ms":3}
```

`caller` is the token's `iss#sub`, empty over stdio. `outcome` is `ok`, `task` (the call returned
an MCP task), `tool_error` (the tool returned an error result), or `error`.
