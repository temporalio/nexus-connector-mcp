/**
 * MCP client: a TypeScript Workflow that lists and calls the tools of the
 * lucky-number service through NexusMCPClient. It uses no LLM. Each call is a
 * Nexus operation, so the Workflow waits for it durably.
 *
 *     just workflow-caller typescript
 */

import { randomUUID } from 'node:crypto';
import { Client, Connection } from '@temporalio/client';
import { NativeConnection, Worker } from '@temporalio/worker';
import { CallerWorkflow } from './workflows';

const TASK_QUEUE = 'workflow-caller';

async function main(): Promise<void> {
  const worker = await Worker.create({
    connection: await NativeConnection.connect({ address: 'localhost:7233' }),
    namespace: 'default',
    taskQueue: TASK_QUEUE,
    workflowsPath: require.resolve('./workflows'),
  });
  const client = new Client({ connection: await Connection.connect({ address: 'localhost:7233' }) });
  const results = await worker.runUntil(
    client.workflow.execute(CallerWorkflow, {
      args: ['Ada'],
      workflowId: `workflow-caller-${randomUUID()}`,
      taskQueue: TASK_QUEUE,
    }),
  );
  for (const result of results) {
    console.log(result);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
