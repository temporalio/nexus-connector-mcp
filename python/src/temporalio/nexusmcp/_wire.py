"""Wire values that the inbound and outbound connectors and the helpers share.

The Go and TypeScript packages define the same values. This module imports
nothing, so it is safe to import in Workflow code.
"""

LIST_TOOLS_OPERATION = "list_tools"
"""The Nexus operation that returns the MCP tools of a service."""

GET_INPUT_REQUESTS_OPERATION = "get_input_requests"
"""Returns the pending input requests of the Workflow run behind an operation.

The inbound connector calls it for ``tools/call`` and ``tasks/get``.
"""

PROVIDE_INPUT_OPERATION = "provide_input"
"""Sends input responses to the Workflow run behind an operation.

The inbound connector calls it for ``tools/call`` and
``tasks/update``.
"""

RESERVED_OPERATIONS = (
    LIST_TOOLS_OPERATION,
    GET_INPUT_REQUESTS_OPERATION,
    PROVIDE_INPUT_OPERATION,
)
"""The operations of a service that are not tools."""

RESERVED_PREFIX = "__temporal_"
"""Operation and service names with this prefix are reserved for Temporal."""

RESULT_FORMAT_KEY = "io.temporal/resultFormat"
"""Marks a Nexus operation result that is already an MCP tool result.

When a tool lives on an upstream MCP server, the outbound proxy calls the
upstream tool and gets back an MCP tool result. The proxy sets this key to
:data:`RESULT_FORMAT_MCP` in the ``_meta`` of that result and returns the
result. The inbound connector and the Workflow client remove the key and return
the result as the upstream server sent it.

A Nexus tool that is not behind the proxy returns plain data. The inbound
connector and the Workflow client wrap that data in a new MCP tool result.
"""

RESULT_FORMAT_MCP = "mcp"
"""The value of :data:`RESULT_FORMAT_KEY` for an MCP tool result."""

RETRY_KEY = "io.temporal/retry"
"""The tool argument that continues an upstream call that asked for input.

The inbound connector adds it when it calls a tool of the outbound proxy again
with the answers of the client. Its value is an object with the
``inputResponses`` and ``requestState`` for the upstream. The proxy removes it
from the arguments.
"""


def is_tool_name(name: str) -> bool:
    """Report whether name can be a tool name.

    A tool name is not empty. :data:`RESERVED_OPERATIONS` and names that start
    with ``__temporal_`` are reserved.

    Args:
        name: The tool name.

    Returns:
        True if name can be a tool name.
    """
    return (
        bool(name.strip())
        and name not in RESERVED_OPERATIONS
        and not name.startswith(RESERVED_PREFIX)
    )
