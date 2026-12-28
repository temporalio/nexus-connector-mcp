"""Workflows of the e2e fixtures.

The Workflows are in their own module, so the Workflow sandbox can import
them.
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from contract import Input, Output
from temporalio import nexusmcp, workflow
from temporalio.nexusmcp.workflow import NexusMCPClient, NexusOperationConfig

with workflow.unsafe.imports_passed_through():
    from mcp.types import CallToolResult, ImageContent, TextContent


@workflow.defn(name="EchoWorkflow")
class EchoWorkflow:
    """Echoes its input."""

    @workflow.run
    async def run(self, input: Input) -> Output:
        """Echo the message."""
        return Output(message=input.message, kind="workflow")


@workflow.defn(name="KeeperWorkflow")
class KeeperWorkflow:
    """Runs until it is cancelled. Its update echoes the input."""

    @workflow.run
    async def run(self) -> None:
        """Wait forever."""
        await workflow.wait_condition(lambda: False)

    @workflow.update(name="echo")
    async def echo(self, input: Input) -> Output:
        """Echo the message."""
        return Output(message=input.message, kind="update")


@workflow.defn(name="SlowWorkflow")
class SlowWorkflow:
    """Runs for an hour."""

    @workflow.run
    async def run(self, input: Input) -> Output:
        """Sleep for an hour."""
        await asyncio.sleep(timedelta(hours=1).total_seconds())
        return Output(message=input.message, kind="workflow")


@workflow.defn(name="ImageWorkflow")
class ImageWorkflow:
    """Returns an image and the input message."""

    @workflow.run
    async def run(self, input: Input) -> nexusmcp.ToolResult:
        """Return an MCP tool result. The image data is "png" in Base64."""
        return nexusmcp.tool_result(
            CallToolResult(
                content=[
                    ImageContent(type="image", data="cG5n", mime_type="image/png"),
                    TextContent(type="text", text=input.message),
                ]
            )
        )


@dataclass
class CallInput:
    """The tool call to make.

    client_options and call_options map a timeout name to milliseconds. The
    names are schedule_to_close, schedule_to_start, and start_to_close.
    """

    endpoint: str
    service: str
    tool: str
    arguments: dict[str, Any]
    client_options: dict[str, int] | None = None
    call_options: dict[str, int] | None = None


def _config(timeouts: dict[str, int] | None) -> NexusOperationConfig | None:
    """Return the config for timeouts.

    The config has only the given keys, because a key set to None overrides
    the client config.
    """
    if timeouts is None:
        return None
    config = NexusOperationConfig()
    if "schedule_to_close" in timeouts:
        config["schedule_to_close_timeout"] = timedelta(
            milliseconds=timeouts["schedule_to_close"]
        )
    if "schedule_to_start" in timeouts:
        config["schedule_to_start_timeout"] = timedelta(
            milliseconds=timeouts["schedule_to_start"]
        )
    if "start_to_close" in timeouts:
        config["start_to_close_timeout"] = timedelta(
            milliseconds=timeouts["start_to_close"]
        )
    return config


@workflow.defn(name="CallerWorkflow")
class CallerWorkflow:
    """Lists the tools of a Nexus service and calls one."""

    @workflow.run
    async def run(self, input: CallInput) -> dict[str, Any]:
        """List the tools, then call input.tool."""
        client = NexusMCPClient(
            service=input.service,
            endpoint=input.endpoint,
            nexus_operation_config=_config(input.client_options),
        )
        tools = sorted(tool.name for tool in await client.list_tools())
        result = await client.call_tool(
            input.tool,
            input.arguments,
            nexus_operation_config=_config(input.call_options),
        )
        return {
            "tools": tools,
            "result": result.model_dump(mode="json", by_alias=True, exclude_none=True),
        }
