/**
 * Nexus-backed MCP server in TypeScript.
 *
 * The Worker serves the lucky-number Nexus service. Its operations are MCP tools:
 *
 * - get_lucky_number returns at once.
 * - get_delayed_lucky_number starts a Workflow that waits on a durable timer.
 *
 * The Go and Python versions serve the same service on the same task queue.
 * Run one of them:
 *
 *     just nexus-backed-mcp-server typescript
 */

import * as nexus from 'nexus-rpc';
import * as z from 'zod';
import { TemporalOperationHandler } from '@temporalio/nexus';
import { serviceHandler, tool } from '@temporalio/nexus-mcp';
import { NativeConnection, Worker } from '@temporalio/worker';
import { DelayedLuckyNumberWorkflow } from './workflows';

const TASK_QUEUE = 'lucky-number';

// The Zod schemas set the tool input and output schemas.
const LuckyNumberInput = z.object({ name: z.string() });
const DelayedLuckyNumberInput = z.object({ name: z.string(), delay_seconds: z.number().optional() });
const LuckyNumberOutput = z.object({ message: z.string() });

type LuckyNumberInput = z.infer<typeof LuckyNumberInput>;
type DelayedLuckyNumberInput = z.infer<typeof DelayedLuckyNumberInput>;
type LuckyNumberOutput = z.infer<typeof LuckyNumberOutput>;

const luckyNumberService = nexus.service('lucky-number', {
  get_lucky_number: nexus.operation<LuckyNumberInput, LuckyNumberOutput>(),
  get_delayed_lucky_number: nexus.operation<DelayedLuckyNumberInput, LuckyNumberOutput>(),
});

// serviceHandler adds the list_tools operation. It lists the operations wrapped
// in tool. The tool name is the operation name.
const luckyNumberHandler = serviceHandler(
  nexus.serviceHandler(luckyNumberService, {
    get_lucky_number: tool({
      handler: async (_ctx: nexus.StartOperationContext, input: LuckyNumberInput): Promise<LuckyNumberOutput> => ({
        message: `${input.name}'s lucky number is ${Math.floor(Math.random() * 100) + 1}.`,
      }),
      description: 'Return a lucky number for a name.',
      inputSchema: LuckyNumberInput,
      outputSchema: LuckyNumberOutput,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    }),
    get_delayed_lucky_number: tool({
      handler: new TemporalOperationHandler<DelayedLuckyNumberInput, LuckyNumberOutput>({
        // The request ID is stable across Nexus retries, so a retry reuses the Workflow.
        start: async (ctx, client, input) =>
          await client.startWorkflow(DelayedLuckyNumberWorkflow, {
            workflowId: `delayed-lucky-number-${ctx.requestId}`,
            args: [input],
          }),
      }),
      description: 'Return a lucky number for a name after a delay of delay_seconds, 5 by default.',
      inputSchema: DelayedLuckyNumberInput,
      outputSchema: LuckyNumberOutput,
      annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
    }),
  }),
);

async function main(): Promise<void> {
  const worker = await Worker.create({
    connection: await NativeConnection.connect({ address: 'localhost:7233' }),
    namespace: 'default',
    taskQueue: TASK_QUEUE,
    workflowsPath: require.resolve('./workflows'),
    nexusServices: [luckyNumberHandler],
  });
  console.log(`TypeScript Nexus-backed MCP server on task queue ${TASK_QUEUE}`);
  await worker.run();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
