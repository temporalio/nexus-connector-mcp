"""Nexus service APIs that expose operations as MCP tools.

:mod:`temporalio.nexusmcp` exports :func:`service`, :func:`service_handler`,
and :func:`tool`. Import them from there. This module must stay safe to import
in Workflow code, because :mod:`temporalio.nexusmcp` imports it.

The author keeps the ``nexusrpc`` decorators. The decorators of this module go
below them on the class, and above them on each operation:

- ``@nexusmcp.service`` on the service definition class adds ``list_tools``.
- ``@nexusmcp.service_handler`` on the service handler class implements
  ``list_tools``.
- ``@nexusmcp.tool(...)`` on each operation marks it as an MCP tool.
  Operations without it are not tools.
"""

import functools
import inspect
import logging
import typing
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, TypeVar, cast, overload

import nexusrpc
import nexusrpc.handler
import pydantic
import pydantic_core
from mcp.shared.tool_name_validation import validate_and_warn_tool_name
from mcp.types import Tool, ToolAnnotations

from temporalio.nexusmcp._pages import list_tools_page
from temporalio.nexusmcp._wire import LIST_TOOLS_OPERATION, is_tool_name

__all__ = ["service", "service_handler", "tool"]

ServiceT = TypeVar("ServiceT", bound=type)
HandlerT = TypeVar("HandlerT", bound=type)
OperationT = TypeVar("OperationT", bound=Callable[..., Any])

_logger = logging.getLogger(__name__)
# The attribute that holds the tool options of a marked operation.
_TOOL_ATTR = "__temporalio_nexusmcp_tool__"
# The input schema of an operation that takes no input.
_EMPTY_OBJECT_SCHEMA: dict[str, Any] = {"type": "object", "properties": {}}
# The input type of an operation that takes no input. MCP callers send {} as
# the arguments of such a tool, and the data converter cannot decode {} as
# None. With this type, the handler gets {} or None. @nexusmcp.service sets
# this type in the service definition.
_NO_INPUT: Any = Any | None
# The input type of list_tools. The Any annotation is for the type checkers,
# because nexusrpc.Operation takes only a class.
_LIST_TOOLS_INPUT: Any = dict[str, Any] | None


def service(cls: ServiceT) -> ServiceT:
    """Add the ``list_tools`` operation to a Nexus service definition.

    Apply it below ``@nexusrpc.service``. ``list_tools`` returns
    ``{"tools": [...]}``, an MCP ``tools/list`` result. If the result has a
    ``nextCursor``, the input ``{"cursor": nextCursor}`` returns the next page.
    The first page needs no input.

    An operation with input type ``None`` accepts any input, because MCP
    callers send ``{}`` as the arguments of a tool without input. Its handler
    gets ``{}`` or ``None``.

    Args:
        cls: The Nexus service definition class.

    Returns:
        The service definition with a ``list_tools`` operation.

    Raises:
        TypeError: If it is applied above ``@nexusrpc.service``, or the class
            already declares ``list_tools``.
    """
    if nexusrpc.get_service_definition(cls) is not None:
        raise TypeError(
            f"{cls.__name__}: apply @nexusmcp.service below @nexusrpc.service"
        )
    if LIST_TOOLS_OPERATION in vars(cls) or LIST_TOOLS_OPERATION in getattr(
        cls, "__annotations__", {}
    ):
        raise TypeError(
            f"{cls.__name__} must not declare {LIST_TOOLS_OPERATION}; "
            "@nexusmcp.service adds it"
        )
    _accept_any_input(cls)
    setattr(
        cls,
        LIST_TOOLS_OPERATION,
        nexusrpc.Operation[dict[str, Any] | None, dict[str, Any]](
            name=LIST_TOOLS_OPERATION,
            input_type=_LIST_TOOLS_INPUT,
            output_type=dict[str, Any],
        ),
    )
    return cls


def _accept_any_input(cls: type) -> None:
    """Change the input type of each operation without input to _NO_INPUT.

    MCP callers send {} as the arguments of a tool without input. The data
    converter decodes the input with the type of the service definition, and it
    cannot decode {} as None.
    """
    operation: Any = nexusrpc.Operation
    annotations = inspect.get_annotations(cls, eval_str=True)
    changed = False
    for name, hint in annotations.items():
        if typing.get_origin(hint) is nexusrpc.Operation:
            input_type, output_type = typing.get_args(hint)
            if input_type is type(None):
                annotations[name] = operation[_NO_INPUT, output_type]
                changed = True
    if changed:
        cls.__annotations__ = annotations
    for value in vars(cls).values():
        if isinstance(value, nexusrpc.Operation):
            op = typing.cast(nexusrpc.Operation[Any, Any], value)
            if op.input_type is type(None):
                op.input_type = _NO_INPUT


@dataclass(frozen=True)
class _ToolOptions:
    title: str | None
    description: str | None
    annotations: ToolAnnotations | None
    meta: Mapping[str, Any] | None


@overload
def service_handler(cls: HandlerT, /) -> HandlerT: ...


@overload
def service_handler(
    *, expose: Literal["marked"] = "marked"
) -> Callable[[HandlerT], HandlerT]: ...


def service_handler(
    cls: HandlerT | None = None, /, *, expose: Literal["marked"] = "marked"
) -> HandlerT | Callable[[HandlerT], HandlerT]:
    """Implement the ``list_tools`` operation on a Nexus service handler.

    Apply it below ``@nexusrpc.handler.service_handler``. Use it bare or with
    arguments. The service definition needs ``@nexusmcp.service``.

    It checks each marked operation when the class is built. A tool name must
    not be ``list_tools`` and must not start with ``__temporal_``. A tool name
    that does not follow the MCP naming rules logs a warning. The input type
    must have an object JSON schema.

    Args:
        cls: The Nexus service handler class.
        expose: Which operations to list as tools. ``"marked"`` lists only
            operations marked with :func:`tool`.

    Returns:
        The service handler class, or a decorator that returns it.

    Raises:
        TypeError: If it is applied above
            ``@nexusrpc.handler.service_handler``.
        ValueError: If a tool name is reserved, or a tool input type has no
            object JSON schema.
    """
    # The Literal type allows only "marked". Untyped callers can pass other
    # values, so check at run time too.
    if expose != "marked":
        raise ValueError(f"expose must be 'marked', not {expose!r}")  # pyright: ignore[reportUnreachable]
    if cls is None:
        return _service_handler
    return _service_handler(cls)


def _service_handler(cls: HandlerT) -> HandlerT:
    if nexusrpc.get_service_definition(cls) is not None:
        raise TypeError(
            f"{cls.__name__}: apply @nexusmcp.service_handler below "
            "@nexusrpc.handler.service_handler"
        )
    if LIST_TOOLS_OPERATION in vars(cls):
        raise TypeError(
            f"{cls.__name__} must not implement {LIST_TOOLS_OPERATION}; "
            "@nexusmcp.service_handler adds it"
        )
    # Check the marked operations now, so a bad tool fails at Worker start,
    # not at the first tools/list. An output schema that cannot be built is
    # logged once here.
    for method in vars(cls).values():
        op = nexusrpc.get_operation(method)
        if op is not None and op.input_type is type(None):
            op.input_type = _NO_INPUT
        if op is not None and _tool_options(method) is not None:
            _check_tool_name(op.name)
            _input_schema(op.name, op.input_type)
            _object_schema(op.output_type, tool_name=op.name)

    @nexusrpc.handler.sync_operation(name=LIST_TOOLS_OPERATION)
    async def list_tools(
        self: Any,
        ctx: nexusrpc.handler.StartOperationContext,
        input: dict[str, Any] | None,
    ) -> dict[str, Any]:
        """Return a page of the MCP tool definitions of this service."""
        # mypy does not accept a type as a hashable cache key.
        handler_class: Any = type(self)
        return list_tools_page(_tools(handler_class), input)

    setattr(cls, LIST_TOOLS_OPERATION, list_tools)
    return cls


def tool(
    *,
    title: str | None = None,
    description: str | None = None,
    annotations: ToolAnnotations | None = None,
    meta: Mapping[str, Any] | None = None,
) -> Callable[[OperationT], OperationT]:
    """Mark a Nexus operation as an MCP tool.

    The tool name is the registered Nexus operation name. Apply it above the
    Nexus operation decorator. It works for sync and async operations, such
    as ``workflow_run_operation`` and ``temporal_operation`` operations that
    start a Workflow, an Activity, or a Workflow Update.

    Args:
        title: Display label for the tool.
        description: Tool description. When unset or empty, the handler
            docstring is used if present.
        annotations: MCP tool annotations.
        meta: MCP ``_meta`` for the tool.

    Returns:
        A decorator that marks the operation.

    Raises:
        TypeError: If the decorated function is not a Nexus operation, or meta
            cannot be encoded as JSON.
    """
    # Check meta now, so a value that cannot be encoded fails at import, not
    # at each tools/list.
    if meta is not None:
        try:
            pydantic_core.to_jsonable_python(dict(meta))
        except pydantic_core.PydanticSerializationError as err:
            raise TypeError(f"meta must be JSON-encodable: {err}") from err
    options = _ToolOptions(title, description, annotations, meta)

    def decorate(op: OperationT) -> OperationT:
        if nexusrpc.get_operation(op) is None:
            raise TypeError("apply @nexusmcp.tool above a Nexus operation decorator")
        setattr(op, _TOOL_ATTR, options)
        return op

    return decorate


def _tool_options(method: Any) -> _ToolOptions | None:
    options = getattr(method, _TOOL_ATTR, None)
    return options if isinstance(options, _ToolOptions) else None


# The schemas take time to build, and list_tools runs once for each page.
@functools.cache
def _tools(handler_class: type) -> list[dict[str, Any]]:
    """Return the MCP tool definitions of a service handler class."""
    definition = nexusrpc.get_service_definition(handler_class)
    if definition is None:
        raise TypeError(f"{handler_class.__name__} is not a Nexus service handler")
    tools: list[dict[str, Any]] = []
    for op in definition.operation_definitions.values():
        if op.name == LIST_TOOLS_OPERATION:
            continue
        method = getattr(handler_class, op.method_name or op.name, None)
        options = _tool_options(method)
        if options is None:
            continue
        description = options.description
        if (not description or not description.strip()) and method is not None:
            doc = inspect.getdoc(method)
            description = doc or None
        fields: dict[str, Any] = {
            "name": op.name,
            "title": options.title,
            "description": description or None,
            "inputSchema": _input_schema(op.name, op.input_type),
            "outputSchema": _object_schema(op.output_type),
            "annotations": options.annotations,
            "_meta": dict(options.meta) if options.meta else None,
        }
        mcp_tool = Tool.model_validate(
            {key: value for key, value in fields.items() if value is not None}
        )
        tools.append(mcp_tool.model_dump(mode="json", by_alias=True, exclude_none=True))
    return tools


def _check_tool_name(name: str) -> None:
    """Raise if a tool name is reserved, and warn if it breaks the MCP rules.

    The MCP SDK validator only logs a warning, because the MCP naming rules are
    recommendations.
    """
    if not is_tool_name(name):
        raise ValueError(f"Tool name {name!r} must be non-empty and not reserved")
    validate_and_warn_tool_name(name)


def _input_schema(name: str, input_type: Any) -> dict[str, Any]:
    """Return the input schema of a tool, or raise if it is not valid."""
    if input_type in (None, type(None), _NO_INPUT):
        return dict(_EMPTY_OBJECT_SCHEMA)
    try:
        schema = _json_schema(input_type, "validation")
    except (pydantic.PydanticUserError, TypeError, ValueError) as err:
        raise ValueError(
            f"Tool {name!r}: cannot generate an input schema: {err}"
        ) from err
    if schema.get("type") != "object":
        raise ValueError(f"Tool {name!r} must have an object input type")
    return schema


def _object_schema(
    output_type: Any, *, tool_name: str | None = None
) -> dict[str, Any] | None:
    """Return the output schema of a tool.

    Only object outputs have one. Other outputs become text content. A type
    that has no schema gives no output schema. Many MCP servers have no
    usable output schema, so this is not an error. With tool_name set, it is
    logged as a warning.
    """
    if output_type in (None, type(None), Any):
        return None
    try:
        # The data converter writes the output, so the schema describes what
        # pydantic writes: serialization aliases and computed fields.
        schema = _json_schema(output_type, "serialization")
    except (pydantic.PydanticUserError, TypeError, ValueError) as err:
        if tool_name is not None:
            _logger.warning(
                "Tool %r has no output schema: cannot generate one: %s",
                tool_name,
                err,
            )
        return None
    return schema if schema.get("type") == "object" else None


def _json_schema(
    type_: Any, mode: Literal["validation", "serialization"]
) -> dict[str, Any]:
    """Return the JSON schema of a type, with the root definition inline.

    The validation mode describes the JSON that pydantic reads. The
    serialization mode describes the JSON that pydantic writes.

    For a recursive type, pydantic returns a root ``$ref`` into ``$defs``. MCP
    needs ``type: object`` at the root of a tool schema, so this copies the
    referenced definition into the root. ``$defs`` stays, so the references
    inside the definition still resolve.
    """
    schema = pydantic.TypeAdapter(type_).json_schema(mode=mode)
    ref = schema.get("$ref")
    prefix = "#/$defs/"
    if not isinstance(ref, str) or not ref.startswith(prefix):
        return schema
    definition = schema.get("$defs", {}).get(ref.removeprefix(prefix))
    if not isinstance(definition, dict):
        return schema
    root = {key: value for key, value in schema.items() if key != "$ref"}
    return {**root, **cast(dict[str, Any], definition)}
