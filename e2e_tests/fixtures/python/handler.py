"""Worker for the e2e contract service.

Prints READY when the Worker runs.
"""

import argparse
import asyncio
import os
from datetime import timedelta
from typing import Any

import nexusrpc
import nexusrpc.handler

from activities import echo_activity
from contract import (
    LARGE_DESCRIPTION,
    LARGE_SERVICE,
    LARGE_TOOLS,
    SERVICE,
    Input,
    Output,
)
from stdin import exit_on_stdin_close
from temporalio import nexus, nexusmcp
from temporalio.client import Client, WorkflowUpdateStage
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.worker import Worker
from workflows import EchoWorkflow, KeeperWorkflow, SlowWorkflow


@nexusrpc.service(name=SERVICE)
@nexusmcp.service
class ContractService:
    """The contract service definition."""

    sync_echo: nexusrpc.Operation[Input, Output]
    workflow_run: nexusrpc.Operation[Input, Output]
    start_workflow: nexusrpc.Operation[Input, Output]
    start_activity: nexusrpc.Operation[Input, Output]
    start_update: nexusrpc.Operation[Input, Output]
    temporal_sync: nexusrpc.Operation[Input, Output]
    # The operation name differs from the attribute and method name.
    echo_with_own_name: nexusrpc.Operation[Input, Output] = nexusrpc.Operation(
        name="renamed_echo"
    )
    custom_async: nexusrpc.Operation[Input, Output]
    fail: nexusrpc.Operation[Input, Output]
    slow: nexusrpc.Operation[Input, Output]


class _CustomAsync(nexusrpc.handler.OperationHandler[Input, Output]):
    """A custom operation that starts async and does not complete.

    The operation token is the input message.
    """

    async def start(
        self, ctx: nexusrpc.handler.StartOperationContext, input: Input
    ) -> nexusrpc.handler.StartOperationResultAsync:
        return nexusrpc.handler.StartOperationResultAsync(input.message)

    async def cancel(
        self, ctx: nexusrpc.handler.CancelOperationContext, token: str
    ) -> None:
        pass


@nexusrpc.handler.service_handler(service=ContractService)
@nexusmcp.service_handler
class ContractHandler:
    """The contract service handler."""

    def __init__(self, task_queue: str) -> None:
        self._task_queue = task_queue

    @nexusmcp.tool(description="Echo the message in a sync operation.")
    @nexusrpc.handler.sync_operation
    async def sync_echo(
        self, ctx: nexusrpc.handler.StartOperationContext, input: Input
    ) -> Output:
        return Output(message=input.message, kind="sync")

    @nexusmcp.tool(description="Echo the message in a Workflow run.")
    @nexus.workflow_run_operation
    async def workflow_run(
        self, ctx: nexus.WorkflowRunOperationContext, input: Input
    ) -> nexus.WorkflowHandle[Output]:
        return await ctx.start_workflow(EchoWorkflow.run, input, id=ctx.request_id)

    @nexusmcp.tool(description="Echo the message in a started Workflow.")
    @nexus.temporal_operation
    async def start_workflow(
        self,
        client: nexus.TemporalNexusClient,
        input: Input,
    ) -> nexus.TemporalOperationResult[Output]:
        return await client.start_workflow(EchoWorkflow.run, input, id=request_id())

    @nexusmcp.tool(description="Echo the message in an Activity.")
    @nexus.temporal_operation
    async def start_activity(
        self,
        client: nexus.TemporalNexusClient,
        input: Input,
    ) -> nexus.TemporalOperationResult[Output]:
        return await client.start_activity(
            echo_activity,
            input,
            id=request_id(),
            task_queue=self._task_queue,
            start_to_close_timeout=timedelta(minutes=1),
        )

    @nexusmcp.tool(description="Echo the message in a Workflow update.")
    @nexus.temporal_operation
    async def start_update(
        self,
        client: nexus.TemporalNexusClient,
        input: Input,
    ) -> nexus.TemporalOperationResult[Output]:
        return await client.start_workflow_update(
            keeper_id(self._task_queue),
            "echo",
            input,
            wait_for_stage=WorkflowUpdateStage.ACCEPTED,
            result_type=Output,
        )

    @nexusmcp.tool(description="Echo the message in a sync Temporal operation.")
    @nexus.temporal_operation
    async def temporal_sync(
        self,
        client: nexus.TemporalNexusClient,
        input: Input,
    ) -> nexus.TemporalOperationResult[Output]:
        return nexus.TemporalOperationResult.sync(
            Output(message=input.message, kind="sync")
        )

    @nexusmcp.tool(
        description="Echo the message in a Workflow run with its own operation name."
    )
    @nexus.workflow_run_operation(name="renamed_echo")
    async def echo_with_own_name(
        self, ctx: nexus.WorkflowRunOperationContext, input: Input
    ) -> nexus.WorkflowHandle[Output]:
        return await ctx.start_workflow(EchoWorkflow.run, input, id=ctx.request_id)

    @nexusmcp.tool(description="Start a custom async operation.")
    @nexusrpc.handler.operation_handler
    def custom_async(self) -> nexusrpc.handler.OperationHandler[Input, Output]:
        return _CustomAsync()

    @nexusmcp.tool(description="Fail the operation.")
    @nexusrpc.handler.sync_operation
    async def fail(
        self, ctx: nexusrpc.handler.StartOperationContext, input: Input
    ) -> Output:
        raise nexusrpc.OperationError(
            f"failed: {input.message}", state=nexusrpc.OperationErrorState.FAILED
        )

    @nexusmcp.tool(description="Run a Workflow for an hour.")
    @nexus.workflow_run_operation
    async def slow(
        self, ctx: nexus.WorkflowRunOperationContext, input: Input
    ) -> nexus.WorkflowHandle[Output]:
        return await ctx.start_workflow(
            SlowWorkflow.run, input, id=f"slow-{input.message}"
        )


def _large_tool(name: str) -> Any:
    async def echo(
        self: Any, ctx: nexusrpc.handler.StartOperationContext, input: Input
    ) -> Output:
        return Output(message=input.message, kind="sync")

    # The Nexus SDK finds the operation of a service by the method name.
    echo.__name__ = name
    return nexusmcp.tool(description=LARGE_DESCRIPTION)(
        nexusrpc.handler.sync_operation(echo)
    )


def large_handler() -> Any:
    """Return the handler of the large service."""
    operations = dict.fromkeys(LARGE_TOOLS, nexusrpc.Operation[Input, Output])
    definition: type[Any] = type("Large", (), {"__annotations__": operations})
    service = nexusrpc.service(name=LARGE_SERVICE)(nexusmcp.service(definition))
    methods = {name: _large_tool(name) for name in LARGE_TOOLS}
    handler: type[Any] = type("LargeHandler", (), methods)
    return nexusrpc.handler.service_handler(service=service)(
        nexusmcp.service_handler(handler)
    )()


def request_id() -> str:
    """Return the request ID of the running start request.

    A Temporal operation gets no context argument, so it reads the request ID
    from the operation info. Retries of a start request have the same ID.
    """
    request_id = nexus.info().request_id
    if request_id is None:
        raise RuntimeError("the start request has no request ID")
    return request_id


def keeper_id(task_queue: str) -> str:
    """Return the ID of the KeeperWorkflow that the update operation targets."""
    return f"contract-keeper-{task_queue}"


async def main() -> None:
    exit_on_stdin_close()
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-queue", required=True)
    args = parser.parse_args()

    client = await Client.connect(
        os.environ["TEMPORAL_ADDRESS"], namespace=os.environ["TEMPORAL_NAMESPACE"]
    )
    worker = Worker(
        client,
        task_queue=args.task_queue,
        nexus_service_handlers=[ContractHandler(args.task_queue), large_handler()],
        workflows=[EchoWorkflow, KeeperWorkflow, SlowWorkflow],
        activities=[echo_activity],
    )
    async with worker:
        await client.start_workflow(
            KeeperWorkflow.run,
            id=keeper_id(args.task_queue),
            task_queue=args.task_queue,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )
        print("READY", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
