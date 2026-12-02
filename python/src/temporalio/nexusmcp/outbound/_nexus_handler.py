"""Nexus service that wraps an upstream MCP server.

This turns an MCP server into a Nexus service with Nexus operation
handlers for each tool, alongside a list_tools Nexus operation
handler to list all tools available upstream.

TODO(long-nt-tran): investigate smart type inference here based on
in/out schemas + past tool calls. This would allow us to provide
smartly typed APIs given an upstream MCP spec.
"""

from typing import Any

import nexusrpc
import nexusrpc.handler

from temporalio import nexus

from ._config import LIST_TOOLS_OPERATION, Upstream
from ._mcp_client import InvalidToolListError, list_tools


def service_handler(upstream: Upstream) -> object:
    """Return the Nexus service of an upstream.

    list_tools calls the upstream tools/list.
    """

    @nexusrpc.handler.service_handler(name=upstream.service)
    class _ProxyService:
        @nexusrpc.handler.sync_operation(name=LIST_TOOLS_OPERATION)
        async def list_tools(
            self, ctx: nexusrpc.handler.StartOperationContext, input: None
        ) -> dict[str, Any]:
            return {"tools": await _handle_list_tools(upstream)}

    return _ProxyService()


async def _handle_list_tools(upstream: Upstream) -> list[dict[str, Any]]:
    """Run discovery for each call.

    An invalid tool list gives a non-retryable internal handler error. Any
    other failure gives an unavailable handler error. The log and the error
    leave out the cause, because upstream errors can hold credentials and
    private URLs. The log has the error type.

    Raises:
        nexusrpc.HandlerError: If the upstream call fails.
    """
    # TODO(long-nt-tran): cache the last successful tool list, and use it before
    # calling upstream (similar to what MCP SDK does).
    try:
        return list((await list_tools(upstream)).values())
    except InvalidToolListError as err:
        _log_discovery_failure(upstream, err)
        # A retry gets the same list until the upstream changes. The caller
        # can call list_tools again after that.
        raise nexusrpc.HandlerError(
            "upstream tool list is not valid",
            type=nexusrpc.HandlerErrorType.INTERNAL,
            retryable_override=False,
        ) from None
    # Any other upstream error makes the tool list unavailable.
    except Exception as err:  # noqa: BLE001
        _log_discovery_failure(upstream, err)
        raise nexusrpc.HandlerError(
            "upstream tool list is not available",
            type=nexusrpc.HandlerErrorType.UNAVAILABLE,
        ) from None


def _log_discovery_failure(upstream: Upstream, err: Exception) -> None:
    # The Temporal Nexus logger adds the service and operation to the log.
    nexus.logger.warning(
        "Could not discover upstream MCP tools for service %s: %s",
        upstream.service,
        type(err).__name__,
    )
