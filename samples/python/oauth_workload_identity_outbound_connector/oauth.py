"""OAuth for the sample Worker: client credentials with a Kubernetes token."""

import argparse
from pathlib import Path

import httpx2
from mcp.client.auth.extensions.client_credentials import PrivateKeyJWTOAuthProvider
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken


def add_oauth_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the OAuth arguments to parser."""
    parser.add_argument(
        "--issuer", required=True, help="OAuth authorization server issuer"
    )
    parser.add_argument("--client-id", required=True, help="OAuth client ID")
    parser.add_argument("--scope", help="requested scopes, space separated (optional)")
    parser.add_argument(
        "--token-file",
        default="/var/run/secrets/tokens/mcp-proxy",
        help="file with the projected service account token",
    )


def oauth_http_client(args: argparse.Namespace, resource: str) -> httpx2.AsyncClient:
    """Return an HTTP client that adds an OAuth access token to each request.

    It uses the client credentials grant, because the Worker has no user to
    log in. The Worker has no secret and no key. It authenticates with its
    Kubernetes service account token, a JWT that the kubelet writes to a file
    and rotates. The authorization server trusts the cluster's token issuer
    and checks the token with the cluster's public keys.

    The MCP SDK private key JWT provider sends any JWT as the client
    assertion, so it also sends the service account token. It discovers the
    token endpoint from the protected resource metadata of resource
    (RFC 9728), and only sends the token to the authorization server of
    issuer.

    The provider caches the access token and gets a new one when it expires.
    It holds a lock, so all tool calls share it. Tokens do not enter Temporal.
    """
    token_file = Path(args.token_file)

    async def read_service_account_token(audience: str) -> str:
        # The kubelet replaces the file before the token expires, so read it
        # on each token request. The token audience is set in the pod spec,
        # so the audience the provider passes is not used.
        del audience
        return token_file.read_text().strip()

    provider = PrivateKeyJWTOAuthProvider(
        server_url=resource,
        storage=_MemoryTokenStorage(),
        client_id=args.client_id,
        assertion_provider=read_service_account_token,
        scope=args.scope,
        issuer=args.issuer,
    )
    # These are the MCP SDK default timeouts. The httpx default of 5 seconds
    # is too short for a long tool call.
    return httpx2.AsyncClient(auth=provider, timeout=httpx2.Timeout(30.0, read=300.0))


class _MemoryTokenStorage:
    """Keeps the token in memory. The provider needs a TokenStorage."""

    def __init__(self) -> None:
        self._tokens: OAuthToken | None = None
        self._client_info: OAuthClientInformationFull | None = None

    async def get_tokens(self) -> OAuthToken | None:
        return self._tokens

    async def set_tokens(self, tokens: OAuthToken) -> None:
        self._tokens = tokens

    async def get_client_info(self) -> OAuthClientInformationFull | None:
        return self._client_info

    async def set_client_info(self, client_info: OAuthClientInformationFull) -> None:
        self._client_info = client_info
