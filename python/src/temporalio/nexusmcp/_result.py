"""MCP tool results that Nexus operations return.

This module is safe to import in Workflow code.
"""

from typing import Any, NewType

from mcp.types import CallToolResult

from temporalio.nexusmcp._wire import RESULT_FORMAT_KEY, RESULT_FORMAT_MCP

__all__ = ["ToolResult", "tool_result"]

ToolResult = NewType("ToolResult", dict[str, Any])
"""An operation output that is already an MCP tool result.

:func:`tool_result` creates it. It is a JSON object, so each Temporal data
converter encodes it with the MCP field names.
"""


def tool_result(result: CallToolResult) -> ToolResult:
    """Return an MCP tool result as the output of a Nexus operation.

    Use it for content that plain data cannot express, such as images, audio,
    resource links, and errors with structured content. An operation, a Workflow,
    an Activity, or an Update can return it. Annotate the output type of the
    operation as :data:`ToolResult`.

    The connector and the Workflow client return the result to the caller
    unchanged. They wrap any other output in a new tool result. A tool with this
    output has no output schema.

    Args:
        result: The MCP tool result.

    Returns:
        The operation output.

    Raises:
        ValueError: If the result asks the client for input.
    """
    if result.result_type != "complete":
        raise ValueError("a tool result cannot ask the client for input")
    output = result.model_dump(mode="json", by_alias=True, exclude_none=True)
    # The key marks the output as an MCP tool result.
    output["_meta"] = {
        **output.get("_meta", {}),
        RESULT_FORMAT_KEY: RESULT_FORMAT_MCP,
    }
    return ToolResult(output)
