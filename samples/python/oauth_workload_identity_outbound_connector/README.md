# OAuth outbound connector: Kubernetes workload identity

> [!NOTE]
> This is a sample, not a supported component. It has not been tested in a Kubernetes cluster or
> against a real authorization server. Check it against your setup before you rely on it.

A sample Worker that proxies an upstream MCP server that requires OAuth. The Worker is an OAuth
client. It gets access tokens with the client credentials grant, and authenticates with its
Kubernetes service account token instead of a secret or a key.

- The Worker stores no credential. The kubelet writes a short-lived token to a file and rotates it.
- The authorization server trusts the cluster's token issuer, and checks the token with the
  cluster's public keys.
- It works the same on EKS, GKE, AKS, and self-hosted clusters.

Use it when you can configure the upstream's authorization server to trust your cluster, such as
your organization's identity provider. Many third-party authorization servers do not accept tokens
from other issuers. For those, use the [private key JWT sample](../oauth_private_key_jwt_outbound_connector).

| File | Contents |
| --- | --- |
| [`main.py`](main.py) | Connector usage: connect to Temporal, create `MCPProxyPlugin`, run the Worker. |
| [`oauth.py`](oauth.py) | OAuth: `oauth_http_client` returns an HTTP client that adds the access token. |

## Set up

1. Mount a projected service account token in the Worker pod. Set `audience` to the value the
   authorization server expects, often its issuer or token endpoint URL:

   ```yaml
   spec:
     serviceAccountName: mcp-proxy
     containers:
       - name: worker
         volumeMounts:
           - name: mcp-proxy-token
             mountPath: /var/run/secrets/tokens
             readOnly: true
     volumes:
       - name: mcp-proxy-token
         projected:
           sources:
             - serviceAccountToken:
                 path: mcp-proxy
                 audience: https://login.example.com
                 expirationSeconds: 3600
   ```

2. In the authorization server, register a client for the Worker with a federated credential:
   - Grant type: client credentials.
   - Trusted issuer: the cluster's service account issuer. Read it with
     `kubectl get --raw /.well-known/openid-configuration`. The authorization server fetches the
     cluster's public keys from it, so it must be reachable, as it is on EKS, GKE, and AKS.
   - Subject: `system:serviceaccount:<namespace>:mcp-proxy`.
   - Audience: the `audience` from step 1.

## Run

Run from this directory. The recipe is in [`samples/python/justfile`](../justfile). It runs
`main.py` in the environment of the [`python`](../../../python) package and passes its arguments:

```bash
just oauth-workload-identity-outbound-connector \
  --upstream https://mcp.example.com/mcp \
  --issuer https://login.example.com \
  --client-id mcp-proxy \
  --service weather
```

| Argument | Purpose |
| --- | --- |
| `--upstream` | Upstream MCP URL. |
| `--issuer` | OAuth authorization server issuer. |
| `--client-id` | OAuth client ID. |
| `--token-file` | File with the service account token. Defaults to `/var/run/secrets/tokens/mcp-proxy`. |
| `--scope` | Optional requested scopes, space separated. |
| `--service` | Nexus service name. |
| `--temporal`, `--namespace`, `--task-queue` | Temporal address, namespace, and Worker task queue. |

Create a Nexus endpoint that targets the task queue. Callers then call the upstream tools through
the endpoint.

## How OAuth is wired

`oauth_http_client` uses the MCP SDK
[`PrivateKeyJWTOAuthProvider`](https://github.com/modelcontextprotocol/python-sdk). The provider
sends any JWT as the client assertion (RFC 7523), so it also sends the service account token:

- On the first `401`, it reads the protected resource metadata of the upstream (RFC 9728) and the
  authorization server metadata (RFC 8414).
- It only talks to the authorization server of `--issuer`.
- For each token request, it reads the service account token from the file. The kubelet replaces
  the file before the token expires.
- It caches the access token. It holds a lock, so all tool calls share one HTTP client.

The `client_factory` passes the HTTP client to the MCP SDK `streamable_http_client`. Each request
to the upstream has an `Authorization: Bearer` header. The tokens stay in the Worker and are not
sent to Temporal.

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
        Worker->>Worker: Read service account token file
        Worker->>IdP: Client credentials grant with client_assertion
        IdP->>IdP: Check the token with the cluster's public keys
        IdP-->>Worker: Access token
        Worker->>Upstream: tools/call with Authorization: Bearer token
    end
    Upstream-->>Worker: Tool result
    Worker-->>Temporal: Activity result
    Temporal-->>Caller: Operation result
```
