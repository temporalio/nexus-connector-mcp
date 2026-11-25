"""Runs CallerWorkflow once.

Reads a CallInput and a workflow_id as JSON on stdin, and prints the Workflow
result as JSON on stdout. The Workflow ID is also the task queue.
"""

import asyncio
import json
import os
import sys

from temporalio.client import Client
from temporalio.worker import Worker
from workflows import CallerWorkflow, CallInput


async def main() -> None:
    fields = json.load(sys.stdin)
    workflow_id = fields.pop("workflow_id")
    call = CallInput(**fields)
    client = await Client.connect(
        os.environ["TEMPORAL_ADDRESS"], namespace=os.environ["TEMPORAL_NAMESPACE"]
    )
    async with Worker(client, task_queue=workflow_id, workflows=[CallerWorkflow]):
        handle = await client.start_workflow(
            CallerWorkflow.run, call, id=workflow_id, task_queue=workflow_id
        )
        # The test process kills a caller that runs too long. The ID in stderr
        # finds the Workflow in that case.
        print(f"Workflow ID: {handle.id}", file=sys.stderr, flush=True)
        output = await handle.result()
    json.dump(output, sys.stdout)


if __name__ == "__main__":
    asyncio.run(main())
