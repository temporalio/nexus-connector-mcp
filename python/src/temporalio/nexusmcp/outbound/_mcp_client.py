"""Upstream MCP calls, handling actual HTTP calls and parsing results.

This module intentionally does not know about Temporal. The Temporal
Nexus handler delegates interfacing with the upstream MCP server to
this module.
"""

import asyncio
from typing import Any

from ._config import Upstream, is_tool_name

# Marks a Nexus operation result that is already an MCP tool result.
#
# call_tool sets this key to "mcp" in the _meta of the upstream tool result and
# returns the result. The inbound connector and the Workflow client check for
# the key, remove it, and return the result as the upstream server sent it, with
# its content, _meta, and isError. They wrap any other result in a new MCP tool
# result.
_RESULT_FORMAT_KEY = "io.temporal/resultFormat"
_RESULT_FORMAT_MCP = "mcp"


def first_leaf(err: BaseException) -> BaseException:
    """Return the first exception in an exception group.

    A cancellation in the group comes first, so it does not become a
    retryable upstream failure.
    """
    if isinstance(err, BaseExceptionGroup):
        leaves = [first_leaf(child) for child in err.exceptions]  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
        for leaf in leaves:
            if isinstance(leaf, asyncio.CancelledError):
                return leaf
        return leaves[0]
    return err


class InvalidToolListError(Exception):
    """An upstream tool list that the proxy cannot use.

    A retry gets the same list until the upstream changes, so the handler
    does not retry it.
    """


async def list_tools(upstream: Upstream) -> dict[str, dict[str, Any]]:
    """Read all tool-list pages of the upstream using the MCP SDK.

    Raises:
        InvalidToolListError: If the upstream returns an empty or reserved
            tool name, the same tool name more than once, or a cursor that it
            returned before.
    """
    try:
        return await _read_tools(upstream)
    # The MCP client raises an error from inside its context in an exception
    # group. Raise the error itself, so the caller can classify and log it.
    except BaseExceptionGroup as group:
        raise first_leaf(group) from None


async def _read_tools(upstream: Upstream) -> dict[str, dict[str, Any]]:
    """Read all tool-list pages in one client session."""
    tools: dict[str, dict[str, Any]] = {}
    # Get a session to the upstream MCP server through the provided client
    # factory. For now, we open and close the connection on every call, which
    # should be ok since these are request-response type interactions, not
    # long-lived.
    async with upstream.client_factory() as client:
        cursor: str | None = None
        # A cursor that repeats would make the loop read pages forever.
        seen_cursors: set[str] = set()
        # We use the MCP SDK's list_tools(...) with cache_mode="bypass", which:
        # - skips the MCP client cache, and
        # - reads one page of the upstream MCP server's tools via a
        #   "tools/list" call. The loop reads every page.
        while True:
            page = await client.list_tools(cursor=cursor, cache_mode="bypass")
            for tool in page.tools:
                if not is_tool_name(tool.name):
                    raise InvalidToolListError(
                        "upstream returned an empty or reserved tool name: "
                        f"{tool.name!r}"
                    )
                if tool.name in tools:
                    raise InvalidToolListError(
                        f"upstream returned tool {tool.name!r} more than once"
                    )
                tools[tool.name] = tool.model_dump(
                    mode="json", by_alias=True, exclude_none=True
                )
            cursor = page.next_cursor
            if not cursor:
                return tools
            if cursor in seen_cursors:
                raise InvalidToolListError(
                    f"upstream returned cursor {cursor!r} more than once"
                )
            seen_cursors.add(cursor)


class ProtocolError(Exception):
    """An upstream result that the proxy cannot use."""

    def __init__(self) -> None:
        """Create the error."""
        super().__init__("invalid or incomplete upstream MCP result")


async def call_tool(
    upstream: Upstream, tool: str, arguments: dict[str, Any], timeout: float | None
) -> dict[str, Any]:
    """Open a session, call the tool, and close the session.

    The Activity deadline limits the connection and the call.
    """
    async with asyncio.timeout(timeout), upstream.client_factory() as client:
        result = await client.call_tool(tool, arguments)
    # The proxy does not support upstream tasks or input requests yet, so it
    # rejects them. It does not treat them as a complete tool result.
    if result.result_type != "complete":
        raise ProtocolError
    tool_result = result.model_dump(mode="json", by_alias=True, exclude_none=True)
    # Keep the _meta keys of the upstream and add the result format key.
    tool_result["_meta"] = {
        **tool_result.get("_meta", {}),
        _RESULT_FORMAT_KEY: _RESULT_FORMAT_MCP,
    }
    return tool_result
