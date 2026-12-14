"""OAuth for the sample Worker: client credentials with a private key JWT."""

import argparse
import base64
import hashlib
import json
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx2
import jwt
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from jwt.algorithms import RSAAlgorithm
from mcp.client.auth.extensions.client_credentials import PrivateKeyJWTOAuthProvider
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken

# Where the Worker serves its public key.
JWKS_PATH = "/.well-known/jwks.json"
# The assertion is short-lived, because it is used once.
ASSERTION_LIFETIME_SECONDS = 60


def add_oauth_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the OAuth arguments to parser."""
    parser.add_argument(
        "--issuer", required=True, help="OAuth authorization server issuer"
    )
    parser.add_argument("--client-id", required=True, help="OAuth client ID")
    parser.add_argument("--scope", help="requested scopes, space separated (optional)")
    parser.add_argument(
        "--private-key",
        required=True,
        help="PEM file with the RSA private key that signs client assertions",
    )
    parser.add_argument(
        "--jwks-port", type=int, default=8081, help="port of the JWKS endpoint"
    )


def oauth_http_client(args: argparse.Namespace, resource: str) -> httpx2.AsyncClient:
    """Return an HTTP client that adds an OAuth access token to each request.

    It uses the client credentials grant, because the Worker has no user to
    log in. The Worker authenticates with a private key JWT (RFC 7523), not a
    client secret. It signs a short-lived assertion for each token request.
    The authorization server checks the signature with the public key from
    the Worker's JWKS. The private key never leaves the Worker.

    It also starts the JWKS endpoint. The provider discovers the token
    endpoint from the protected resource metadata of resource (RFC 9728). It
    only sends assertions to the authorization server of issuer, and uses
    that issuer as the assertion audience.

    The provider caches the token and gets a new one when it expires. It holds
    a lock, so all tool calls share it. Tokens and the private key do not
    enter Temporal.
    """
    key, jwk = load_signing_key(args.private_key)
    serve_jwks(args.jwks_port, jwk)
    provider = PrivateKeyJWTOAuthProvider(
        server_url=resource,
        storage=_MemoryTokenStorage(),
        client_id=args.client_id,
        assertion_provider=assertion_provider(args.client_id, key, jwk["kid"]),
        scope=args.scope,
        issuer=args.issuer,
    )
    # These are the MCP SDK default timeouts. The httpx default of 5 seconds
    # is too short for a long tool call.
    return httpx2.AsyncClient(auth=provider, timeout=httpx2.Timeout(30.0, read=300.0))


def assertion_provider(
    client_id: str, key: RSAPrivateKey, kid: str
) -> Callable[[str], Awaitable[str]]:
    """Return a callback that signs a new client assertion for audience.

    Each token request needs a new assertion, because each one is short-lived
    and has a unique ID (jti) that the server can reject on reuse. The key ID
    in the header tells the server which JWKS key to check it with.
    """

    async def provider(audience: str) -> str:
        now = int(time.time())
        claims = {
            "iss": client_id,
            "sub": client_id,
            "aud": audience,
            "iat": now,
            "exp": now + ASSERTION_LIFETIME_SECONDS,
            "jti": str(uuid.uuid4()),
        }
        return jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})

    return provider


def load_signing_key(path: str) -> tuple[RSAPrivateKey, dict[str, Any]]:
    """Read an RSA private key in PEM. Return it and its public JWK.

    The key ID is the RFC 7638 thumbprint of the public key, so the ID
    changes when the key changes.
    """
    key = load_pem_private_key(Path(path).read_bytes(), password=None)
    if not isinstance(key, RSAPrivateKey):
        raise ValueError("private key is not an RSA key")
    jwk: dict[str, Any] = json.loads(RSAAlgorithm.to_jwk(key.public_key()))
    thumbprint_input = json.dumps(
        {"e": jwk["e"], "kty": "RSA", "n": jwk["n"]}, separators=(",", ":")
    )
    digest = hashlib.sha256(thumbprint_input.encode()).digest()
    # Keep only the public fields. PyJWT also adds key_ops, which RFC 7517
    # says not to combine with use.
    return key, {
        "kty": "RSA",
        "n": jwk["n"],
        "e": jwk["e"],
        "kid": base64.urlsafe_b64encode(digest).rstrip(b"=").decode(),
        "alg": "RS256",
        "use": "sig",
    }


def serve_jwks(port: int, jwk: dict[str, Any]) -> None:
    """Serve the public key as a JSON Web Key Set (RFC 7517) in a thread.

    Register its URL as the client's jwks_uri in the authorization server. The
    server is plain HTTP. Put TLS in front of it, because the authorization
    server fetches the JWKS over HTTPS.
    """
    body = json.dumps({"keys": [jwk]}).encode()

    class Handler(BaseHTTPRequestHandler):
        # Time out slow clients, so they cannot hold connections open.
        timeout = 10

        def do_GET(self) -> None:
            if self.path != JWKS_PATH:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()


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
