import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { log } from '@temporalio/workflow';
import { NexusMCPClient } from '@temporalio/nexus-mcp/workflow';

/** List the tools of the lucky-number service, then call two of them. */
export async function CallerWorkflow(name: string): Promise<string[]> {
  const mcp = new NexusMCPClient({ service: 'lucky-number', endpoint: 'lucky-number-endpoint' });
  const tools = await mcp.listTools();
  log.info('Tools', { tools: tools.map((tool) => tool.name) });

  const lucky = await mcp.callTool('get_lucky_number', { name });
  // The Workflow waits on this call durably. It can outlive a Worker restart.
  const delayed = await mcp.callTool('get_delayed_lucky_number', { name, delay_seconds: 3 });
  return [textOf(lucky), textOf(delayed)];
}

function textOf(result: CallToolResult): string {
  return result.content.map((c) => (c.type === 'text' ? c.text : '')).join(' ');
}
