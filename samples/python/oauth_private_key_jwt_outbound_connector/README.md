# OAuth outbound connector: private key JWT

> [!NOTE]
> This is a sample, not a supported component. It has not been tested against a real
> authorization server. Check it against your authorization server before you rely on it.

A sample Worker that proxies an upstream MCP server that requires OAuth. The Worker is an OAuth
client. It gets access tokens with the client credentials grant, and authenticates with a private
key JWT (RFC 7523) instead of a client secret.

- The private key stays in the Worker. No shared secret goes over the wire.
- Each token request carries a new signed assertion that expires after one minute.
- The authorization server checks the assertion with the public key from the Worker's JWKS.

| File | Contents |
| --- | --- |
| [`main.py`](main.py) | Connector usage: connect to Temporal, create `MCPProxyPlugin`, run the Worker. |
| [`oauth.py`](oauth.py) | OAuth: `oauth_http_client` returns an HTTP client that adds the access token, and serves the JWKS. |

## Set up

1. Generate an RSA key pair:

   ```bash
   openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out private-key.pem
   ```

2. In the authorization server, register a client for the Worker:
   - Grant type: client credentials.
   - Client authentication: `private_key_jwt`.
   - JWKS URL: the public HTTPS URL of the Worker's JWKS endpoint, such as
     `https://mcp-proxy.example.com/.well-known/jwks.json`. If the server only accepts an uploaded
     key, start the Worker and paste the output of
     `curl http://localhost:8081/.well-known/jwks.json` instead. The Worker serves the JWKS over
     plain HTTP, so put TLS in front of it, for example with your ingress.

3. Give every Worker replica the same private key, for example from a Kubernetes Secret. The
   server picks the key by its ID, so a replica with a different key fails whenever the server
   fetched the JWKS from another replica. To rotate the key, have the server accept both keys while
   the replicas switch over.

## Run

Run from this directory. The recipe is in [`samples/python/justfile`](../justfile). It runs
`main.py` in the environment of the [`python`](../../../python) package and passes its arguments:

```bash
just oauth-private-key-jwt-outbound-connector \
  --upstream https://mcp.example.com/mcp \
  --issuer https://login.example.com \
  --client-id mcp-proxy \
  --private-key private-key.pem \
  --service weather
```

| Argument | Purpose |
| --- | --- |
| `--upstream` | Upstream MCP URL. |
| `--issuer` | Authorization server issuer. It is the audience of the client assertion. |
| `--client-id` | OAuth client ID. |
| `--private-key` | PEM file with the RSA private key. |
| `--jwks-port` | Port of the JWKS endpoint. Defaults to `8081`. |
| `--scope` | Optional requested scopes, space separated. |
| `--service` | Nexus service name. |
| `--temporal`, `--namespace`, `--task-queue` | Temporal address, namespace, and Worker task queue. |

Create a Nexus endpoint that targets the task queue. Callers then call the upstream tools through
the endpoint.

## How OAuth is wired

`oauth_http_client` uses the MCP SDK
[`PrivateKeyJWTOAuthProvider`](https://github.com/modelcontextprotocol/python-sdk):

- It loads the private key. The key ID is the RFC 7638 thumbprint of the public key.
- It serves the public key as a JWKS at `/.well-known/jwks.json`.
- On the first `401`, it reads the protected resource metadata of the upstream (RFC 9728) and the
  authorization server metadata (RFC 8414).
- It only talks to the authorization server of `--issuer`.
- For each token request, `assertion_provider` signs an assertion with
  [PyJWT](https://pyjwt.readthedocs.io). The assertion has the client ID as `iss` and `sub`, the
  issuer as `aud`, a unique `jti`, and the key ID in its header.
- It caches the token. It holds a lock, so all tool calls share one HTTP client.

The `client_factory` passes the HTTP client to the MCP SDK `streamable_http_client`. Each request
to the upstream has an `Authorization: Bearer` header. The tokens and the private key stay in the
Worker and are not sent to Temporal.

```mermaid
sequenceDiagram
    participant Caller as Nexus caller
    participant Temporal
    participant Worker as Proxy Worker
    participant IdP as Authorization server
    participant Upstream as Upstream MCP server

    Caller->>Temporal: Start operation (tool name)
    Temporal->>Worker: Nexus start
    Worker->>Temporal: Start Standalone Activity
    Temporal->>Worker: Run Activity
    Worker->>Upstream: tools/call
    opt No token, or token expired
        Upstream-->>Worker: 401 with resource_metadata URL
        Worker->>Upstream: GET protected resource metadata
        Worker->>IdP: GET authorization server metadata
        Worker->>Worker: Sign client assertion with the private key
        Worker->>IdP: Client credentials grant with client_assertion
        IdP->>Worker: GET JWKS (cached by the server)
        IdP-->>Worker: Access token
        Worker->>Upstream: tools/call with Authorization: Bearer token
    end
    Upstream-->>Worker: Tool result
    Worker-->>Temporal: Activity result
    Temporal-->>Caller: Operation result
```
