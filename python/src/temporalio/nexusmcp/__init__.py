"""Expose Temporal Nexus operations as MCP tools.

Authoring APIs are in this module: :func:`service` for the service
definition, and :func:`service_handler` and :func:`tool` for the service
handler. This module is safe to import in Workflow code. The Workflow client
is in :mod:`temporalio.nexusmcp.workflow`. The upstream MCP proxy is in
:mod:`temporalio.nexusmcp.outbound`.
"""

import inspect
import typing
from typing import Any, TypeVar

import nexusrpc

from temporalio.nexusmcp.handler import service_handler, tool

__all__ = ["service", "service_handler", "tool"]

ServiceT = TypeVar("ServiceT", bound=type)

_LIST_TOOLS_OPERATION = "list_tools"
# The input type of an operation that takes no input. It is the same as in
# temporalio.nexusmcp.handler.
_NO_INPUT: Any = Any | None


def service(cls: ServiceT) -> ServiceT:
    """Add the ``list_tools`` operation to a Nexus service definition.

    Apply it below ``@nexusrpc.service``. ``list_tools`` takes no input and
    returns ``{"tools": [...]}``, an MCP ``tools/list`` result.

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
    if _LIST_TOOLS_OPERATION in vars(cls) or _LIST_TOOLS_OPERATION in getattr(
        cls, "__annotations__", {}
    ):
        raise TypeError(
            f"{cls.__name__} must not declare {_LIST_TOOLS_OPERATION}; "
            "@nexusmcp.service adds it"
        )
    _accept_any_input(cls)
    setattr(
        cls,
        _LIST_TOOLS_OPERATION,
        nexusrpc.Operation[None, dict[str, Any]](
            name=_LIST_TOOLS_OPERATION,
            input_type=type(None),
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
