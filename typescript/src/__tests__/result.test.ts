import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import test from 'ava';
import { defaultPayloadConverter } from '@temporalio/workflow';
import { toolResult } from '../index.js';
import { toolResult as workflowToolResult } from '../workflow.js';

test('toolResult marks an MCP tool result', (t) => {
  const result: CallToolResult = {
    content: [{ type: 'image', data: 'cG5n', mimeType: 'image/png' }],
    structuredContent: { code: null },
    isError: true,
    _meta: { 'example.com/id': '1' },
  };
  const payload = defaultPayloadConverter.toPayload(toolResult(result));
  t.deepEqual(JSON.parse(new TextDecoder().decode(payload.data!)), {
    ...result,
    _meta: { 'example.com/id': '1', 'io.temporal/resultFormat': 'mcp' },
  });
  // The result of the author does not change.
  t.deepEqual(result._meta, { 'example.com/id': '1' });
});

test('toolResult rejects a result that asks for input', (t) => {
  t.throws(() => toolResult({ content: [], resultType: 'input_required' }), { instanceOf: TypeError });
  t.notThrows(() => toolResult({ content: [], resultType: 'complete' }));
});

test('both entry points export toolResult', (t) => {
  t.is(workflowToolResult, toolResult);
});
