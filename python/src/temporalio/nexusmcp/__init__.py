"""Expose Temporal Nexus operations as MCP tools.

Authoring APIs are in this module: :func:`service` for the service
definition, and :func:`service_handler` and :func:`tool` for the service
handler. :func:`tool_result` returns images and other MCP content. This module is safe to import in Workflow code. The Workflow client
is in :mod:`temporalio.nexusmcp.workflow`. The upstream MCP proxy is in
:mod:`temporalio.nexusmcp.outbound`.
"""

from temporalio.nexusmcp._result import ToolResult, tool_result
from temporalio.nexusmcp.handler import service, service_handler, tool

__all__ = ["ToolResult", "service", "service_handler", "tool", "tool_result"]
