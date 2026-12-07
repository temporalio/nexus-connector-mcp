"""Call Nexus-backed MCP tools from Workflow code.

AI SDK bindings delegate ``list_tools`` and ``call_tool`` to
:class:`NexusMCPClient`. The bindings live in ``temporalio/ai-integrations``.
"""

import json
from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any, TypedDict

import pydantic
from mcp import types
from mcp.shared.exceptions import MCPError

from temporalio import workflow
from temporalio.exceptions import ApplicationError, FailureError, is_cancelled_exception

__all__ = ["NexusMCPClient", "NexusOperationConfig"]

_LIST_TOOLS_OPERATION = "list_tools"
# The outbound proxy uses the same default for its Activity timeout.
_DEFAULT_SCHEDULE_TO_CLOSE_TIMEOUT = timedelta(minutes=1)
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


# TODO(long-nt-tran): upstream NexusOperationConfig to SDK so we don't have to
# maintain this map.
class NexusOperationConfig(TypedDict, total=False):
    """Options for the Nexus operations of :class:`NexusMCPClient`.

    The keys are the options of ``workflow.NexusClient.execute_operation``,
    except ``output_type`` and ``headers``.
    """

    schedule_to_close_timeout: timedelta | None
    schedule_to_start_timeout: timedelta | None
    start_to_close_timeout: timedelta | None
    cancellation_type: workflow.NexusOperationCancellationType
    summary: str | None
    event_groups: Sequence[workflow.EventGroup] | None


def _check_config(config: Mapping[str, Any] | None) -> None:
    """Raise ValueError if config has a key that NexusOperationConfig does not have.

    A TypedDict does not check its keys at run time. Without this check, an
    unknown key fails only when the operation starts.
    """
    unknown = set(config or {}) - NexusOperationConfig.__optional_keys__
    if unknown:
        raise ValueError(
            f"unknown Nexus operation config keys: {', '.join(sorted(unknown))}"
        )


class NexusMCPClient:
    """MCP client that calls tools through Workflow Nexus operations.

    ``list_tools`` runs the ``list_tools`` operation of the service.
    ``call_tool`` runs the Nexus operation that has the tool name. The
    Workflow waits for each operation durably, so a long-running tool needs no
    polling. Workflow cancellation cancels the operation.

    Each operation uses ``nexus_operation_config`` from the constructor. A
    config passed to ``list_tools`` or ``call_tool`` overrides it for that call,
    key by key. If neither config sets ``schedule_to_close_timeout`` or
    ``start_to_close_timeout``, the operation gets a one-minute
    ``schedule_to_close_timeout``.

    Use one client per Workflow execution. Do not share it across Workflows.
    """

    def __init__(
        self,
        *,
        service: str,
        endpoint: str,
        nexus_operation_config: NexusOperationConfig | None = None,
    ) -> None:
        """Create a client for one Nexus service.

        Args:
            service: The Nexus service name.
            endpoint: The Nexus endpoint name.
            nexus_operation_config: The options for every Nexus operation of
                this client.

        Raises:
            ValueError: If service or endpoint is empty, or if
                nexus_operation_config has an unknown key.
        """
        if not service.strip() or not endpoint.strip():
            raise ValueError("service and endpoint are required")
        _check_config(nexus_operation_config)
        self._service = service
        self._config = NexusOperationConfig(**(nexus_operation_config or {}))
        # create_nexus_client only stores the service and endpoint. It does not
        # need the Workflow runtime, so the constructor can run outside a
        # Workflow.
        self._nexus = workflow.create_nexus_client(service=service, endpoint=endpoint)

    async def list_tools(
        self, *, nexus_operation_config: NexusOperationConfig | None = None
    ) -> list[types.Tool]:
        """List the tools of the Nexus service.

        Args:
            nexus_operation_config: The options for this operation. They
                override the client options key by key.

        Returns:
            The MCP tool definitions.

        Raises:
            ValueError: If nexus_operation_config has an unknown key.
            ApplicationError: If the service returns an invalid tool list, a
                tool without a name, or the same tool name more than once. The
                error is non-retryable and fails the Workflow. Another
                exception would fail the Workflow task, and each retry would
                read the same result from history.
        """
        config = self._operation_config(nexus_operation_config)
        value = await self._execute(_LIST_TOOLS_OPERATION, None, config)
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
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        nexus_operation_config: NexusOperationConfig | None = None,
    ) -> types.CallToolResult:
        """Call a tool and wait for its result.

        The tool name is the operation name. An operation that the service
        does not have fails, and the failure becomes a tool error.

        Args:
            name: The tool name.
            arguments: The tool arguments.
            nexus_operation_config: The options for this operation. They
                override the client options key by key.

        Returns:
            The MCP tool result. A failed operation, or a result that is not a
            valid tool result, returns a result with ``is_error`` set.

        Raises:
            MCPError: If the name is empty or ``list_tools``. The code is
                ``INVALID_PARAMS``.
            ValueError: If nexus_operation_config has an unknown key.
            CancelledError: If the operation or the Workflow is cancelled.
        """
        # TODO(long-nt-tran): cache the list_tools result and check the name
        # against it, so call_tool can start only the operations that
        # list_tools returns.
        if not name or name == _LIST_TOOLS_OPERATION:
            raise MCPError(types.INVALID_PARAMS, f"Unknown tool {name!r}")
        config = self._operation_config(nexus_operation_config)
        try:
            result = await self._execute(name, dict(arguments or {}), config)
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

    def _operation_config(
        self, override: NexusOperationConfig | None
    ) -> NexusOperationConfig:
        """Return the client config with override applied, plus the default timeout."""
        _check_config(override)
        config: NexusOperationConfig = {**self._config, **(override or {})}
        if (
            config.get("schedule_to_close_timeout") is None
            and config.get("start_to_close_timeout") is None
        ):
            config["schedule_to_close_timeout"] = _DEFAULT_SCHEDULE_TO_CLOSE_TIMEOUT
        return config

    async def _execute(
        self, operation: str, argument: Any, config: NexusOperationConfig
    ) -> Any:
        return await self._nexus.execute_operation(operation, argument, **config)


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
