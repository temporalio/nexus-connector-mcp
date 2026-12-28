/**
 * MCP tool results that Nexus operations return.
 *
 * This module is safe in the Workflow bundle. The package exports it from both
 * entry points.
 *
 * @module
 */

import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { RESULT_FORMAT_KEY, RESULT_FORMAT_MCP } from './wire.js';

/**
 * An operation output that is already an MCP tool result. {@link toolResult}
 * creates it.
 */
export type ToolResult = CallToolResult & {
  _meta: { [RESULT_FORMAT_KEY]: typeof RESULT_FORMAT_MCP };
};

/**
 * Return an MCP tool result as the output of a Nexus operation.
 *
 * Use it for content that plain data cannot express, such as images, audio,
 * resource links, and errors with structured content. An operation, a Workflow, an
 * Activity, or an Update can return it. Use {@link ToolResult} as the output type of
 * the operation, and omit the `outputSchema` of the tool.
 *
 * The connector and the Workflow client return the result to the caller unchanged.
 * They wrap any other output in a new tool result.
 *
 * @throws TypeError if the result asks the client for input.
 */
export function toolResult(result: CallToolResult): ToolResult {
  const { resultType } = result;
  if (resultType !== undefined && resultType !== 'complete') {
    throw new TypeError('@temporalio/nexus-mcp: a tool result cannot ask the client for input');
  }
  // The key marks the output as an MCP tool result.
  return { ...result, _meta: { ...result._meta, [RESULT_FORMAT_KEY]: RESULT_FORMAT_MCP } };
}
