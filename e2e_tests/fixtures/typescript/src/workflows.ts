/** Workflows of the e2e fixtures. */

import { condition, defineUpdate, setHandler, sleep } from '@temporalio/workflow';
import {
  NexusMCPClient,
  toolResult,
  type NexusOperationOptions,
  type ToolResult,
} from '@temporalio/nexus-mcp/workflow';
import type { Input, Output } from './contract';

export const echoUpdate = defineUpdate<Output, [Input]>('echo');

/** Echoes its input. */
export async function EchoWorkflow(input: Input): Promise<Output> {
  return { message: input.message, kind: 'workflow' };
}

/** Runs until it is cancelled. Its update echoes the input. */
export async function KeeperWorkflow(): Promise<void> {
  setHandler(echoUpdate, async (input: Input) => ({ message: input.message, kind: 'update' }));
  await condition(() => false);
}

/** Runs for an hour. */
export async function SlowWorkflow(input: Input): Promise<Output> {
  await sleep('1 hour');
  return { message: input.message, kind: 'workflow' };
}

/** Returns an image and the input message. The image data is "png" in Base64. */
export async function ImageWorkflow(input: Input): Promise<ToolResult> {
  return toolResult({
    content: [
      { type: 'image', data: 'cG5n', mimeType: 'image/png' },
      { type: 'text', text: input.message },
    ],
  });
}

/** Timeouts in milliseconds, by name. */
type Timeouts = Partial<Record<'schedule_to_close' | 'schedule_to_start' | 'start_to_close', number>>;

/** Input of CallerWorkflow. */
export interface CallInput {
  endpoint: string;
  service: string;
  tool: string;
  arguments: Record<string, unknown>;
  client_options?: Timeouts;
  call_options?: Timeouts;
}

/** Output of CallerWorkflow. */
export interface CallOutput {
  tools: string[];
  result: Awaited<ReturnType<NexusMCPClient['callTool']>>;
}

/** Lists the tools of a Nexus service and calls one, with NexusMCPClient. */
export async function CallerWorkflow(input: CallInput): Promise<CallOutput> {
  const client = new NexusMCPClient({
    service: input.service,
    endpoint: input.endpoint,
    nexusOperationOptions: operationOptions(input.client_options),
  });
  const tools = (await client.listTools()).map((tool) => tool.name).sort();
  const result = await client.callTool(input.tool, input.arguments, operationOptions(input.call_options));
  return { tools, result };
}

/** Option names by timeout name. */
const optionNames = {
  schedule_to_close: 'scheduleToCloseTimeout',
  schedule_to_start: 'scheduleToStartTimeout',
  start_to_close: 'startToCloseTimeout',
} as const;

/**
 * Return the Nexus operation options for timeouts. A number Duration is in
 * milliseconds. The options have only the given keys, because a key set to
 * undefined overrides the client option.
 */
function operationOptions(timeouts: Timeouts | undefined): NexusOperationOptions | undefined {
  if (timeouts === undefined) {
    return undefined;
  }
  return Object.fromEntries(
    Object.entries(timeouts).map(([name, ms]) => [optionNames[name as keyof Timeouts], ms]),
  ) as NexusOperationOptions;
}
