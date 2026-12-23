"""Upstream MCP calls, handling actual HTTP calls and parsing results.

This module intentionally does not know about Temporal. The Temporal
Nexus handler delegates interfacing with the upstream MCP server to
this module.
"""

import asyncio
from typing import Any

from mcp.client import Client, ClientRequestContext
from mcp.shared.exceptions import MCPError
from mcp.types import (
    HEADER_MISMATCH,
    INVALID_REQUEST,
    CallToolResult,
    ElicitRequestParams,
    ElicitResult,
    ErrorData,
    InputRequiredResult,
    InputResponses,
)

from temporalio.nexusmcp._wire import RESULT_FORMAT_KEY, RESULT_FORMAT_MCP, is_tool_name

from ._config import Upstream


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
    """Open a session and read all tool-list pages."""
    # Get a session to the upstream MCP server through the provided client
    # factory. For now, we open and close the connection on every call, which
    # should be ok since these are request-response type interactions, not
    # long-lived.
    async with upstream.client_factory() as client:
        return await _read_pages(client)


async def _read_pages(client: Client) -> dict[str, dict[str, Any]]:
    """Read all tool-list pages in the session of client."""
    tools: dict[str, dict[str, Any]] = {}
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
                    f"upstream returned an empty or reserved tool name: {tool.name!r}"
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


async def forward_elicitation(
    context: ClientRequestContext, params: ElicitRequestParams
) -> ElicitResult | ErrorData:
    """Let an upstream ask the MCP client of the inbound connector for input.

    Pass it to the MCP client of an upstream::

        Upstream(
            service="github",
            client_factory=lambda: Client(url, elicitation_callback=forward_elicitation),
        )

    The MCP client then declares elicitation, and the proxy returns the input
    requests of the upstream to the inbound connector. This needs MCP
    2026-07-28 or later. An upstream on an earlier version sends its request
    during the call, and this function answers that request with an error.

    The proxy then does not run the ``sampling_callback`` or
    ``list_roots_callback`` of the client for a tool call. Do not set them.
    """
    del context, params
    return ErrorData(
        code=INVALID_REQUEST,
        message="The proxy forwards elicitation only on MCP 2026-07-28 or later",
    )


async def call_tool(
    upstream: Upstream,
    tool: str,
    arguments: dict[str, Any],
    retry: dict[str, Any] | None,
    timeout: float | None,
) -> dict[str, Any]:
    """Open a session, call the tool, and close the session.

    The Activity deadline limits the connection and the call.

    An upstream that asks for input returns ``input_required``. If the client
    has :func:`forward_elicitation`, call_tool returns that result. The upstream
    keeps its state in the ``requestState`` of the result, so the next call can
    use another session. ``retry`` holds the answers and that state.
    """
    result: CallToolResult | InputRequiredResult
    async with asyncio.timeout(timeout), upstream.client_factory() as client:
        if client.elicitation_callback is forward_elicitation:
            result = await _call_tool_once(client, tool, arguments, retry or {})
        else:
            result = await client.call_tool(tool, arguments)
    # The proxy does not support upstream tasks yet, so it rejects them. It does
    # not treat them as a complete tool result.
    if not isinstance(result, InputRequiredResult) and result.result_type != "complete":
        raise ProtocolError
    tool_result = result.model_dump(mode="json", by_alias=True, exclude_none=True)
    # Keep the _meta keys of the upstream and add the result format key.
    tool_result["_meta"] = {
        **tool_result.get("_meta", {}),
        RESULT_FORMAT_KEY: RESULT_FORMAT_MCP,
    }
    return tool_result


async def _call_tool_once(
    client: Client, tool: str, arguments: dict[str, Any], retry: dict[str, Any]
) -> CallToolResult | InputRequiredResult:
    """Call the tool, and return an input_required result as it is.

    Client.call_tool answers the input requests itself, so this function uses
    the session. The session does not list the tools again after a
    HEADER_MISMATCH error, so this function does.
    """
    responses: InputResponses = {
        key: ElicitResult.model_validate(response)
        for key, response in retry.get("inputResponses", {}).items()
    }

    async def call() -> CallToolResult | InputRequiredResult:
        return await client.session.call_tool(
            tool,
            arguments,
            input_responses=responses or None,
            request_state=retry.get("requestState"),
            allow_input_required=True,
        )

    try:
        return await call()
    except MCPError as err:
        if err.error.code != HEADER_MISMATCH:
            raise
    await _read_pages(client)
    return await call()
