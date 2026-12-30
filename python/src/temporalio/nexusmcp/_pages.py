"""Pages of the ``list_tools`` operation."""

import json
from typing import Any

import nexusrpc

_MAX_PAGE_BYTES = 512 * 1024
"""Limits the JSON size of the tools in one ``list_tools`` result.

Temporal limits a payload to 2 MB. The rest leaves room for payload codecs, such
as encryption.
"""


def list_tools_page(
    tools: list[dict[str, Any]], input: dict[str, Any] | None
) -> dict[str, Any]:
    """Return the ``list_tools`` result for one page of tools.

    A cursor is the name of the last tool of the previous page. A page has at
    least one tool, so a tool that is larger than the limit gets its own page.

    Args:
        tools: All tools, as JSON objects.
        input: The operation input. ``{"cursor": ...}`` selects a later page.
            ``None`` and ``{}`` select the first page.

    Returns:
        ``{"tools": [...]}``, with ``nextCursor`` if there are more tools.

    Raises:
        HandlerError: If no tool has the name in the cursor.
    """
    start = 0
    cursor = (input or {}).get("cursor")
    if cursor is not None:
        names = [tool["name"] for tool in tools]
        if cursor not in names:
            raise nexusrpc.HandlerError(
                f"invalid cursor {cursor!r}",
                type=nexusrpc.HandlerErrorType.BAD_REQUEST,
            )
        start = names.index(cursor) + 1
    size = 0
    for end in range(start, len(tools)):
        size += len(json.dumps(tools[end]))
        if end > start and size > _MAX_PAGE_BYTES:
            return {"tools": tools[start:end], "nextCursor": tools[end - 1]["name"]}
    return {"tools": tools[start:]}
