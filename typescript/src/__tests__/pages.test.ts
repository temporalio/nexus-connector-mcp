import type { Tool } from '@modelcontextprotocol/sdk/types.js';
import test from 'ava';
import { HandlerError } from 'nexus-rpc';
import { listToolsPage, type ListToolsInput } from '../pages.js';

const HALF = 256 * 1024;

const toolsOf = (sizes: number[]): Tool[] =>
  sizes.map((size, i) => ({ name: `tool-${i}`, description: 'x'.repeat(size), inputSchema: { type: 'object' } }));

for (const [title, sizes, pages] of [
  ['no tools', [], [[]]],
  ['small tools', [1, 1], [['tool-0', 'tool-1']]],
  ['many tools', [HALF, HALF - 1000, HALF], [['tool-0', 'tool-1'], ['tool-2']]],
  ['large tools', [2 * HALF, 2 * HALF], [['tool-0'], ['tool-1']]],
  ['a small and a large tool', [1, 2 * HALF], [['tool-0'], ['tool-1']]],
] as [string, number[], string[][]][]) {
  test(`listToolsPage returns pages of ${title}`, (t) => {
    const tools = toolsOf(sizes);
    const read: string[][] = [];
    let input: ListToolsInput = null;
    for (;;) {
      const page = listToolsPage(tools, input);
      read.push(page.tools.map((tool) => tool.name));
      if (page.nextCursor === undefined) {
        break;
      }
      input = { cursor: page.nextCursor };
    }
    t.deepEqual(read, pages);
  });
}

test('listToolsPage returns the first page without a cursor', (t) => {
  for (const input of [null, undefined, {}, { cursor: null }]) {
    t.is(listToolsPage(toolsOf([1]), input).tools.length, 1);
  }
});

test('listToolsPage rejects an unknown cursor', (t) => {
  const err = t.throws(() => listToolsPage(toolsOf([1]), { cursor: 'missing' }), { instanceOf: HandlerError });
  t.is(err?.type, 'BAD_REQUEST');
});
