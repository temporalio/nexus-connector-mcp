"""Call Nexus-backed MCP tools from Workflow code.

AI SDK bindings delegate ``list_tools`` and ``call_tool`` to
:class:`NexusMCPClient`. The bindings live in ``temporalio/ai-integrations``.
"""

import json
from collections.abc import Mapping
from typing import Any

import pydantic
from mcp import types
from mcp.shared.exceptions import MCPError

from temporalio import workflow
from temporalio.exceptions import ApplicationError, FailureError, is_cancelled_exception

__all__ = ["NexusMCPClient"]

_LIST_TOOLS_OPERATION = "list_tools"
# Marks a Nexus operation result that is already an MCP tool result.
#
# When a tool lives on an upstream MCP server, the outbound proxy calls the
# upstream tool and gets back an MCP tool result. The proxy sets this key to
# "mcp" in the _meta of that result and returns the result. call_tool removes
# the key and returns the result, so the caller gets the upstream result as the
# upstream server sent it.
#
# A Nexus tool that is not behind the proxy returns plain data. call_tool wraps
# that data in a new MCP tool result.
_RESULT_FORMAT_KEY = "io.temporal/resultFormat"
_RESULT_FORMAT_MCP = "mcp"


class NexusMCPClient:
    """MCP client that calls tools through Workflow Nexus operations.

    ``list_tools`` runs the ``list_tools`` operation of the service.
    ``call_tool`` runs the Nexus operation that has the tool name. The
    Workflow waits for each operation durably, so a long-running tool needs no
    polling. Workflow cancellation cancels the operation.

    Use one client per Workflow execution. Do not share it across Workflows.
    """

    def __init__(self, *, service: str, endpoint: str) -> None:
        """Create a client for one Nexus service.

        Args:
            service: The Nexus service name.
            endpoint: The Nexus endpoint name.

        Raises:
            ValueError: If service or endpoint is empty.
        """
        if not service.strip() or not endpoint.strip():
            raise ValueError("service and endpoint are required")
        self._service = service
        # create_nexus_client only stores the service and endpoint. It does not
        # need the Workflow runtime, so the constructor can run outside a
        # Workflow.
        self._nexus = workflow.create_nexus_client(service=service, endpoint=endpoint)

    async def list_tools(self) -> list[types.Tool]:
        """List the tools of the Nexus service.

        Returns:
            The MCP tool definitions.

        Raises:
            ApplicationError: If the service returns an invalid tool list, a
                tool without a name, or the same tool name more than once. The
                error is non-retryable and fails the Workflow. Another
                exception would fail the Workflow task, and each retry would
                read the same result from history.
        """
        value = await self._execute(_LIST_TOOLS_OPERATION, None)
        try:
            manifest = types.ListToolsResult.model_validate(value)
        except pydantic.ValidationError as exc:
            raise ApplicationError(
                f"Service {self._service!r} returned an invalid tool list: {exc}",
                non_retryable=True,
            ) from None
        names: set[str] = set()
        for tool in manifest.tools:
            if not tool.name:
                raise ApplicationError(
                    f"Service {self._service!r} returned a tool without a name",
                    non_retryable=True,
                )
            if tool.name in names:
                raise ApplicationError(
                    f"Service {self._service!r} returned tool {tool.name!r} more than once",
                    non_retryable=True,
                )
            names.add(tool.name)
        return list(manifest.tools)

    async def call_tool(
        self, name: str, arguments: Mapping[str, Any] | None = None
    ) -> types.CallToolResult:
        """Call a tool and wait for its result.

        The tool name is the operation name. An operation that the service
        does not have fails, and the failure becomes a tool error.

        Args:
            name: The tool name.
            arguments: The tool arguments.

        Returns:
            The MCP tool result. A failed operation, or a result that is not a
            valid tool result, returns a result with ``is_error`` set.

        Raises:
            MCPError: If the name is empty or ``list_tools``. The code is
                ``INVALID_PARAMS``.
            CancelledError: If the operation or the Workflow is cancelled.
        """
        # TODO(long-nt-tran): cache the list_tools result and check the name
        # against it, so call_tool can start only the operations that
        # list_tools returns.
        if not name or name == _LIST_TOOLS_OPERATION:
            raise MCPError(types.INVALID_PARAMS, f"Unknown tool {name!r}")
        try:
            result = await self._execute(name, dict(arguments or {}))
        except Exception as exc:
            if is_cancelled_exception(exc):
                raise
            return _error_result(_failure_message(exc))
        # The inbound connector also turns an invalid result into a tool error.
        # A binary payload decodes to bytes, and json.dumps raises TypeError
        # for bytes.
        try:
            return _to_call_tool_result(result)
        except (pydantic.ValidationError, TypeError) as exc:
            return _error_result(f"invalid operation result: {exc}")

    async def _execute(self, operation: str, argument: Any) -> Any:
        return await self._nexus.execute_operation(operation, argument)


def _to_call_tool_result(value: Any) -> types.CallToolResult:
    """Map a Nexus operation result to an MCP tool result.

    The inbound connector uses the same rules:

    - A dict whose ``_meta`` sets ``io.temporal/resultFormat`` to ``mcp`` is
      already an MCP tool result. It becomes that result without the key.
    - A dict becomes structured content plus its JSON text.
    - A string becomes text content.
    - ``None`` becomes empty text content.
    - Other values become their JSON text.

    Args:
        value: The operation result.

    Returns:
        The MCP tool result.
    """
    if isinstance(value, dict):
        structured: dict[str, Any] = dict(value)  # pyright: ignore[reportUnknownArgumentType]
        meta = structured.get("_meta")
        if (
            isinstance(meta, dict)
            and meta.get(_RESULT_FORMAT_KEY) == _RESULT_FORMAT_MCP
        ):
            return types.CallToolResult.model_validate(
                _without_result_format(structured, meta)  # pyright: ignore[reportUnknownArgumentType]
            )
        return types.CallToolResult(
            content=[
                types.TextContent(type="text", text=json.dumps(structured, indent=2))
            ],
            structured_content=structured,
        )
    if isinstance(value, str):
        text = value
    elif value is None:
        text = ""
    else:
        text = json.dumps(value)
    return types.CallToolResult(content=[types.TextContent(type="text", text=text)])


def _without_result_format(
    result: dict[str, Any], meta: dict[str, Any]
) -> dict[str, Any]:
    """Return result without the result format key in its _meta.

    The key is only for call_tool, so the caller does not get it. An empty
    _meta is removed.
    """
    rest = {key: item for key, item in meta.items() if key != _RESULT_FORMAT_KEY}
    stripped = {key: item for key, item in result.items() if key != "_meta"}
    if rest:
        stripped["_meta"] = rest
    return stripped


def _failure_message(exc: BaseException) -> str:
    """Return the message of the innermost cause of exc.

    A Nexus operation error wraps the handler failure in one or more causes.
    The outer messages describe the operation and the failure types, not the
    tool error.
    """
    innermost = exc
    while innermost.__cause__ is not None:
        innermost = innermost.__cause__
    if isinstance(innermost, FailureError) and innermost.message:
        return innermost.message
    return str(innermost)


def _error_result(message: str) -> types.CallToolResult:
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=message)], is_error=True
    )
