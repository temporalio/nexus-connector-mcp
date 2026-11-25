/**
 * Runs CallerWorkflow once. Reads a CallInput and a workflow_id as JSON on
 * stdin, and prints a CallOutput as JSON on stdout. The Workflow ID is also the
 * task queue.
 */

import { text } from 'node:stream/consumers';
import { Client, Connection } from '@temporalio/client';
import { NativeConnection, Worker } from '@temporalio/worker';
import type { CallInput, CallOutput } from './workflows';

async function main(): Promise<void> {
  const { workflow_id: workflowId, ...input } = JSON.parse(await text(process.stdin)) as CallInput & {
    workflow_id: string;
  };
  const address = process.env.TEMPORAL_ADDRESS!;
  const namespace = process.env.TEMPORAL_NAMESPACE!;
  const worker = await Worker.create({
    connection: await NativeConnection.connect({ address }),
    namespace,
    taskQueue: workflowId,
    workflowsPath: require.resolve('./workflows'),
  });
  const client = new Client({ connection: await Connection.connect({ address }), namespace });
  const output = await worker.runUntil(async () => {
    const handle = await client.workflow.start('CallerWorkflow', { workflowId, taskQueue: workflowId, args: [input] });
    // The test process kills a caller that runs too long. The ID in stderr
    // finds the Workflow in that case.
    console.error(`Workflow ID: ${handle.workflowId}`);
    return (await handle.result()) as CallOutput;
  });
  process.stdout.write(JSON.stringify(output));
}

main().catch((err) => {
  console.error(err);
  // console.error prints nested causes as [Object], so print each message of
  // the cause chain. The test matches the handler error message. The depth
  // limit stops a cyclic chain.
  let cause: unknown = err;
  for (let depth = 0; depth < 32 && cause instanceof Error; depth++, cause = cause.cause) {
    console.error(`cause: ${cause.message}`);
  }
  process.exit(1);
});
