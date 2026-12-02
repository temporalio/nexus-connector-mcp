"""Upstream MCP calls, handling actual HTTP calls and parsing results.

This module intentionally does not know about Temporal. The Temporal
Nexus handler delegates interfacing with the upstream MCP server to
this module.
"""

from typing import Any

from ._config import Upstream, is_tool_name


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
