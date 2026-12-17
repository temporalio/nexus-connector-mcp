"""Nexus-backed MCP server in Python.

The Worker serves the lucky-number Nexus service. Its operations are MCP tools:

- get_lucky_number returns at once.
- get_delayed_lucky_number starts a Workflow that waits on a durable timer.

The Go and TypeScript versions serve the same service on the same task queue.
Run one of them:

    just nexus-backed-mcp-server python
"""

import asyncio
from dataclasses import dataclass

from temporalio import workflow

# The Workflow sandbox imports this file again. These modules are not Workflow code.
with workflow.unsafe.imports_passed_through():
    import random

    import nexusrpc
    import nexusrpc.handler
    from mcp.types import ToolAnnotations

    from temporalio import nexus, nexusmcp
    from temporalio.client import Client
    from temporalio.worker import Worker

TASK_QUEUE = "lucky-number"


@dataclass
class LuckyNumberInput:
    name: str


@dataclass
class DelayedLuckyNumberInput:
    name: str
    delay_seconds: float = 5


@dataclass
class LuckyNumberOutput:
    message: str


@workflow.defn
class DelayedLuckyNumberWorkflow:
    @workflow.run
    async def run(self, input: DelayedLuckyNumberInput) -> LuckyNumberOutput:
        await workflow.sleep(input.delay_seconds)
        number = workflow.random().randint(1, 100)
        return LuckyNumberOutput(f"{input.name}'s delayed lucky number is {number}.")


# @nexusmcp.service adds the list_tools operation to the service contract.
@nexusrpc.service(name="lucky-number")
@nexusmcp.service
class LuckyNumberService:
    get_lucky_number: nexusrpc.Operation[LuckyNumberInput, LuckyNumberOutput]
    get_delayed_lucky_number: nexusrpc.Operation[
        DelayedLuckyNumberInput, LuckyNumberOutput
    ]


# @nexusmcp.service_handler implements list_tools from the operations marked with
# @nexusmcp.tool. The tool name is the operation name. The schemas come from the
# operation types.
@nexusrpc.handler.service_handler(service=LuckyNumberService)
@nexusmcp.service_handler
class LuckyNumberHandler:
    @nexusmcp.tool(
        description="Return a lucky number for a name.",
        annotations=ToolAnnotations(
            read_only_hint=True, destructive_hint=False, idempotent_hint=True
        ),
    )
    @nexus.temporal_operation
    async def get_lucky_number(
        self, client: nexus.TemporalNexusClient, input: LuckyNumberInput
    ) -> LuckyNumberOutput:
        return LuckyNumberOutput(
            f"{input.name}'s lucky number is {random.randint(1, 100)}."
        )

    @nexusmcp.tool(
        description="Return a lucky number for a name after a delay of "
        "delay_seconds, 5 by default.",
        annotations=ToolAnnotations(
            read_only_hint=True, destructive_hint=False, idempotent_hint=True
        ),
    )
    @nexus.temporal_operation
    async def get_delayed_lucky_number(
        self, client: nexus.TemporalNexusClient, input: DelayedLuckyNumberInput
    ) -> nexus.TemporalOperationResult[LuckyNumberOutput]:
        # The request ID is stable across Nexus retries, so a retry reuses the Workflow.
        return await client.start_workflow(
            DelayedLuckyNumberWorkflow.run,
            input,
            id=f"delayed-lucky-number-{nexus.info().request_id}",
        )


async def main() -> None:
    """Run the Worker."""
    client = await Client.connect("localhost:7233", namespace="default")
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[DelayedLuckyNumberWorkflow],
        nexus_service_handlers=[LuckyNumberHandler()],
    )
    print(f"Python Nexus-backed MCP server on task queue {TASK_QUEUE}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
