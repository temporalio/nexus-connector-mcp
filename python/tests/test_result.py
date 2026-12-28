"""Tests for temporalio.nexusmcp.tool_result."""

import json
from typing import Any

import pytest
from mcp.types import CallToolResult, ImageContent, TextContent

from temporalio import nexusmcp
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.converter import DataConverter


@pytest.mark.parametrize(
    "converter",
    [DataConverter.default, pydantic_data_converter],
    ids=["json", "pydantic"],
)
async def test_tool_result_encoding(converter: DataConverter) -> None:
    result = CallToolResult(
        content=[ImageContent(type="image", data="cG5n", mime_type="image/png")],
        structured_content={"code": None},
        is_error=True,
        _meta={"example.com/id": "1"},
    )
    output = nexusmcp.tool_result(result)
    payloads = await converter.encode([output])
    assert json.loads(payloads[0].data) == {
        "_meta": {"example.com/id": "1", "io.temporal/resultFormat": "mcp"},
        "content": [{"type": "image", "data": "cG5n", "mimeType": "image/png"}],
        "structuredContent": {"code": None},
        "isError": True,
        "resultType": "complete",
    }
    # A typed caller decodes the output with the type of the operation.
    tool_result_type: Any = nexusmcp.ToolResult
    decoded = await converter.decode(payloads, [tool_result_type])
    assert decoded == [output]
    # The result of the author does not change.
    assert result.meta == {"example.com/id": "1"}


def test_tool_result_cannot_ask_for_input() -> None:
    result = CallToolResult(
        content=[TextContent(type="text", text="Name?")], result_type="input_required"
    )
    with pytest.raises(ValueError, match="cannot ask the client for input"):
        nexusmcp.tool_result(result)
