"""Wire values that the inbound and outbound connectors and the helpers share.

The Go and TypeScript packages define the same values. This module imports
nothing, so it is safe to import in Workflow code.
"""

LIST_TOOLS_OPERATION = "list_tools"
"""The Nexus operation that returns the MCP tools of a service."""

RESERVED_PREFIX = "__temporal_"
"""Operation and service names with this prefix are reserved for Temporal."""

RESULT_FORMAT_KEY = "io.temporal/resultFormat"
"""Marks a Nexus operation result that is already an MCP tool result.

When a tool lives on an upstream MCP server, the outbound proxy calls the
upstream tool and gets back an MCP tool result. The proxy sets this key to
:data:`RESULT_FORMAT_MCP` in the ``_meta`` of that result and returns the
result. The inbound connector and the Workflow client remove the key and return
the result as the upstream server sent it.

A Nexus tool that is not behind the proxy can also return an MCP tool result.
:func:`temporalio.nexusmcp.tool_result` sets this key on it. A result without
the key is plain data. The inbound connector and the Workflow client wrap that
data in a new MCP tool result.
"""

RESULT_FORMAT_MCP = "mcp"
"""The value of :data:`RESULT_FORMAT_KEY` for an MCP tool result."""


def is_tool_name(name: str) -> bool:
    """Report whether name can be a tool name.

    A tool name is not empty. ``list_tools`` and names that start with
    ``__temporal_`` are reserved.

    Args:
        name: The tool name.

    Returns:
        True if name can be a tool name.
    """
    return (
        bool(name.strip())
        and name != LIST_TOOLS_OPERATION
        and not name.startswith(RESERVED_PREFIX)
    )
