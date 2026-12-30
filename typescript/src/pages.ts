/** Pages of the `list_tools` operation. */

import type { ListToolsResult, Tool } from '@modelcontextprotocol/sdk/types.js';
import { HandlerError } from 'nexus-rpc';

/**
 * Limits the JSON size of the tools in one `list_tools` result. Temporal limits a
 * payload to 2 MB. The rest leaves room for payload codecs, such as encryption.
 */
const MAX_PAGE_BYTES = 512 * 1024;

/** The input of `list_tools`. An input without a cursor selects the first page. */
export type ListToolsInput = { cursor?: string | null } | null;

const encoder = new TextEncoder();

/**
 * Return the `list_tools` result for one page of tools. A cursor is the name of
 * the last tool of the previous page. A page has at least one tool, so a tool that
 * is larger than the limit gets its own page.
 */
export function listToolsPage(tools: Tool[], input: ListToolsInput | undefined): ListToolsResult {
  const cursor = input?.cursor ?? undefined;
  let start = 0;
  if (cursor !== undefined) {
    start = tools.findIndex((tool) => tool.name === cursor) + 1;
    if (start === 0) {
      throw new HandlerError('BAD_REQUEST', `invalid cursor ${JSON.stringify(cursor)}`);
    }
  }
  let size = 0;
  for (const [i, tool] of tools.entries()) {
    if (i < start) {
      continue;
    }
    size += encoder.encode(JSON.stringify(tool)).length;
    const previous = tools[i - 1];
    if (i > start && previous && size > MAX_PAGE_BYTES) {
      return { tools: tools.slice(start, i), nextCursor: previous.name };
    }
  }
  return { tools: tools.slice(start) };
}
