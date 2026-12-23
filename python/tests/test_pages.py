"""Tests for the pages of the list_tools operation."""

from typing import Any

import pytest

from temporalio.nexusmcp._pages import _MAX_PAGE_BYTES, list_tools_page

_HALF = _MAX_PAGE_BYTES // 2


@pytest.mark.parametrize(
    ("sizes", "pages"),
    [
        ([], [[]]),
        ([1, 1], [["tool-0", "tool-1"]]),
        ([_HALF, _HALF - 1000, _HALF], [["tool-0", "tool-1"], ["tool-2"]]),
        # A tool that is larger than the limit gets its own page.
        ([2 * _HALF, 2 * _HALF], [["tool-0"], ["tool-1"]]),
        ([1, 2 * _HALF], [["tool-0"], ["tool-1"]]),
    ],
)
def test_pages_limit_the_size(sizes: list[int], pages: list[list[str]]) -> None:
    tools: list[dict[str, Any]] = [
        {"name": f"tool-{i}", "description": "x" * size} for i, size in enumerate(sizes)
    ]
    read: list[list[str]] = []
    input: dict[str, Any] | None = None
    while True:
        page = list_tools_page(tools, input)
        read.append([tool["name"] for tool in page["tools"]])
        if "nextCursor" not in page:
            break
        input = {"cursor": page["nextCursor"]}
    assert read == pages
