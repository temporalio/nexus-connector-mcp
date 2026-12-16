"""MCP client with the MCP tasks extension. It uses no LLM.

The MCP Python SDK has no tasks client, so this file adds one as a client
extension. The extension declares the tasks capability on each request. When a
tool call returns a task, the extension polls tasks/get until the task is done.

The client calls the inbound connector at http://localhost:8080/mcp:

1. tools/list.
2. A short tool. The call completes within 2 seconds, so it returns a result.
3. A long tool. It returns a task, and the client polls tasks/get.
4. A long tool, then tasks/cancel.

    just tasks-client
"""

import asyncio
from typing import Any, Literal

from mcp import Client, types
from mcp.client.extension import ClaimContext, ClientExtension, ResultClaim
from mcp.client.session import ClientSession

CONNECTOR_URL = "http://localhost:8080/mcp"


class CreateTaskResult(types.Result):
    """A tools/call result that is a task, not a tool result."""

    result_type: Literal["task"]
    task_id: str
    status: str
    poll_interval_ms: int | None = None


class TaskParams(types.RequestParams):
    """The params of tasks/get and tasks/cancel."""

    task_id: str


class GetTaskRequest(types.Request[TaskParams, Literal["tasks/get"]]):
    """The tasks/get request."""

    method: Literal["tasks/get"] = "tasks/get"
    # The tasks extension sends the task ID in the Mcp-Name HTTP header.
    name_param = "taskId"


class CancelTaskRequest(types.Request[TaskParams, Literal["tasks/cancel"]]):
    """The tasks/cancel request."""

    method: Literal["tasks/cancel"] = "tasks/cancel"
    name_param = "taskId"


class GetTaskResult(types.Result):
    """The tasks/get result. The connector maps the Nexus operation state to status."""

    task_id: str
    status: str  # working, completed, failed, or cancelled
    poll_interval_ms: int | None = None
    result: types.CallToolResult | None = None
    error: dict[str, Any] | None = None


async def wait_for_task(session: ClientSession, task_id: str) -> GetTaskResult:
    """Poll tasks/get until the task is no longer working."""
    while True:
        task = await session.send_request(
            GetTaskRequest(params=TaskParams(task_id=task_id)), GetTaskResult
        )
        print(f"  tasks/get: {task.status}")
        if task.status != "working":
            return task
        await asyncio.sleep((task.poll_interval_ms or 1000) / 1000)


async def resolve_task(
    created: CreateTaskResult, ctx: ClaimContext
) -> types.CallToolResult:
    """Turn a task into the tool result that call_tool returns."""
    print(f"  {ctx.tool_name} returned task {created.task_id}")
    task = await wait_for_task(ctx.session, created.task_id)
    if task.status == "completed" and task.result is not None:
        return task.result
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=f"Task {task.status}")],
        is_error=True,
    )


class TasksExtension(ClientExtension):
    """Client side of the MCP tasks extension."""

    identifier = "io.modelcontextprotocol/tasks"

    def claims(self) -> list[ResultClaim[Any]]:
        """Handle a tools/call result with resultType "task"."""
        return [
            ResultClaim(
                result_type="task", model=CreateTaskResult, resolve=resolve_task
            )
        ]


def text_of(result: types.CallToolResult) -> str:
    """Return the text content of a tool result."""
    return " ".join(c.text for c in result.content if isinstance(c, types.TextContent))


async def main() -> None:
    """Run the four steps."""
    async with Client(CONNECTOR_URL, extensions=[TasksExtension()]) as client:
        tools = await client.list_tools()
        print(f"1. tools/list: {sorted(t.name for t in tools.tools)}")

        print("\n2. Short tool:")
        result = await client.call_tool("get_lucky_number", {"name": "Ada"})
        print(f"  {text_of(result)}")

        print("\n3. Long tool:")
        result = await client.call_tool(
            "get_delayed_lucky_number", {"name": "Ada", "delay_seconds": 10}
        )
        print(f"  {text_of(result)}")

        print("\n4. Long tool, then tasks/cancel:")
        # allow_claimed returns the task itself, so the extension does not poll it.
        created = await client.session.call_tool(
            "get_delayed_lucky_number",
            {"name": "Bo", "delay_seconds": 60},
            allow_claimed=True,
        )
        assert isinstance(created, CreateTaskResult), created
        print(f"  returned task {created.task_id}")
        await client.session.send_request(
            CancelTaskRequest(params=TaskParams(task_id=created.task_id)), types.Result
        )
        print("  sent tasks/cancel")
        await wait_for_task(client.session, created.task_id)


if __name__ == "__main__":
    asyncio.run(main())
