"""MCP client: a Python Workflow that lists and calls the tools of the
lucky-number service through NexusMCPClient. It uses no LLM. Each call is a
Nexus operation, so the Workflow waits for it durably.

    just workflow-caller python
"""

import asyncio
import uuid

from temporalio import workflow
from temporalio.client import Client
from temporalio.nexusmcp.workflow import NexusMCPClient
from temporalio.worker import Worker

with workflow.unsafe.imports_passed_through():
    from mcp.types import CallToolResult, TextContent

TASK_QUEUE = "workflow-caller"


@workflow.defn
class CallerWorkflow:
    """List the tools of the lucky-number service, then call two of them."""

    @workflow.run
    async def run(self, name: str) -> list[str]:
        mcp = NexusMCPClient(service="lucky-number", endpoint="lucky-number-endpoint")
        tools = await mcp.list_tools()
        workflow.logger.info("Tools: %s", [tool.name for tool in tools])

        lucky = await mcp.call_tool("get_lucky_number", {"name": name})
        # The Workflow waits on this call durably. It can outlive a Worker restart.
        delayed = await mcp.call_tool(
            "get_delayed_lucky_number", {"name": name, "delay_seconds": 3}
        )
        return [text_of(lucky), text_of(delayed)]


def text_of(result: CallToolResult) -> str:
    """Return the text content of a tool result."""
    return " ".join(c.text for c in result.content if isinstance(c, TextContent))


async def main() -> None:
    """Run a Worker and one CallerWorkflow."""
    client = await Client.connect("localhost:7233", namespace="default")
    async with Worker(client, task_queue=TASK_QUEUE, workflows=[CallerWorkflow]):
        results = await client.execute_workflow(
            CallerWorkflow.run,
            "Ada",
            id=f"workflow-caller-{uuid.uuid4()}",
            task_queue=TASK_QUEUE,
        )
    for result in results:
        print(result)


if __name__ == "__main__":
    asyncio.run(main())
