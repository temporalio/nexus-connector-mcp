import { ErrorCode, McpError } from '@modelcontextprotocol/sdk/types.js';
import test from 'ava';
import { ApplicationFailure, CancelledFailure, defaultPayloadConverter } from '@temporalio/workflow';
import { NexusMCPClient } from '../workflow.js';

// The _meta entry that the outbound proxy adds to an upstream tool result.
const MCP_FORMAT = { 'io.temporal/resultFormat': 'mcp' };

const TOOLS = {
  tools: [
    { name: 'lookup', inputSchema: { type: 'object' } },
    { name: 'slow', inputSchema: { type: 'object' } },
  ],
};

interface Fake {
  results: Record<string, unknown>;
  calls: [string, unknown][];
}

/** Return a client whose Nexus operations return or throw the entry in results. */
function fakeClient(results: Record<string, unknown> = {}): { client: NexusMCPClient; fake: Fake } {
  const fake: Fake = { results: { list_tools: TOOLS, ...results }, calls: [] };
  const client = new NexusMCPClient({ service: 'weather', endpoint: 'weather-endpoint' });
  // execute is the only method that calls the Workflow SDK.
  (client as unknown as { execute: (operation: string, input: unknown) => Promise<unknown> }).execute = async (
    operation,
    input,
  ) => {
    fake.calls.push([operation, input]);
    const result = fake.results[operation];
    if (result instanceof Error) {
      throw result;
    }
    return result;
  };
  return { client, fake };
}

test('constructor requires service and endpoint', (t) => {
  t.throws(() => new NexusMCPClient({ service: '', endpoint: 'endpoint' }), { message: /required/ });
  t.throws(() => new NexusMCPClient({ service: 'service', endpoint: ' ' }), { message: /required/ });
});

test('listTools returns the tool definitions', async (t) => {
  const { client, fake } = fakeClient();
  const tools = await client.listTools();
  t.deepEqual(
    tools.map((tool) => tool.name),
    ['lookup', 'slow'],
  );
  t.deepEqual(fake.calls, [['list_tools', null]]);
});

test('listTools keeps boolean subschemas and other fields', async (t) => {
  const tool = {
    name: 'search',
    inputSchema: { type: 'object', properties: { filter: true } },
    annotations: { readOnlyHint: true },
    _meta: { trace: 'id' },
  };
  const { client, fake } = fakeClient();
  fake.results['list_tools'] = { tools: [tool] };
  t.deepEqual(await client.listTools(), [tool]);
});

// A non-retryable ApplicationFailure fails the Workflow. Any other error would
// fail the Workflow task again on each retry.
for (const [title, tools, message] of [
  ['duplicate tool names', { tools: [TOOLS.tools[0], TOOLS.tools[0]] }, /more than once/],
  ['a tool without a name', { tools: [{ name: '', inputSchema: { type: 'object' } }] }, /without a name/],
  ['a tool with a bad name type', { tools: [{ name: 5 }] }, /invalid tool list/],
  ['a tool without an input schema', { tools: [{ name: 'a' }] }, /invalid tool list/],
  [
    'an input schema that is not an object',
    { tools: [{ name: 'a', inputSchema: { type: 'string' } }] },
    /invalid tool list/,
  ],
  ['a result that is not an object', [], /invalid tool list/],
] as const) {
  test(`listTools rejects ${title}`, async (t) => {
    const { client, fake } = fakeClient();
    fake.results['list_tools'] = tools;
    const err = await t.throwsAsync(client.listTools(), { instanceOf: ApplicationFailure, message });
    t.true(err?.nonRetryable);
  });
}

test('an invalid MCP result becomes a tool error', async (t) => {
  const { client } = fakeClient({ lookup: { content: 5, _meta: MCP_FORMAT } });
  const result = await client.callTool('lookup');
  t.true(result.isError);
  t.regex((result.content[0] as { text: string }).text, /^invalid operation result:/);
});

test('a binary result becomes a tool error', async (t) => {
  // The default data converter decodes a binary/plain payload to a Uint8Array.
  const value: unknown = defaultPayloadConverter.fromPayload(
    defaultPayloadConverter.toPayload(new Uint8Array([104, 105])),
  );
  const { client } = fakeClient({ lookup: value });
  const result = await client.callTool('lookup');
  t.true(result.isError);
  t.regex((result.content[0] as { text: string }).text, /^invalid operation result:/);
});

test('callTool calls the operation of the same name', async (t) => {
  const { client, fake } = fakeClient({ lookup: { answer: 42 } });
  const result = await client.callTool('lookup', { q: 'x' });
  t.deepEqual(result.structuredContent, { answer: 42 });
  t.falsy(result.isError);
  t.deepEqual(result.content, [{ type: 'text', text: '{\n  "answer": 42\n}' }]);

  await client.callTool('lookup');
  t.deepEqual(fake.calls, [
    ['lookup', { q: 'x' }],
    ['lookup', {}],
  ]);
});

test('empty and list_tools names throw InvalidParams', async (t) => {
  const { client, fake } = fakeClient();
  for (const name of ['', 'list_tools']) {
    const err = await t.throwsAsync(client.callTool(name), { instanceOf: McpError });
    t.is(err?.code, ErrorCode.InvalidParams);
  }
  t.deepEqual(fake.calls, []);
});

test('operation failure becomes a tool error with the cause message', async (t) => {
  const handlerFailure = ApplicationFailure.create({
    message: 'handler error',
    cause: ApplicationFailure.create({ message: 'tool failed' }),
  });
  const failure = new Error('nexus operation failed', { cause: handlerFailure });
  const { client } = fakeClient({ lookup: failure });
  const result = await client.callTool('lookup');
  t.true(result.isError);
  t.deepEqual(result.content, [{ type: 'text', text: 'tool failed' }]);
});

test('cancellation is rethrown', async (t) => {
  const { client } = fakeClient({ slow: new CancelledFailure('cancelled') });
  await t.throwsAsync(client.callTool('slow'), { instanceOf: CancelledFailure });
});

for (const [name, value, text, structured] of [
  ['string', 'hello', 'hello', undefined],
  ['null', null, '', undefined],
  ['array', [1, 'b'], '[1,"b"]', undefined],
  ['object', { a: 1 }, '{\n  "a": 1\n}', { a: 1 }],
] as const) {
  test(`result mapping: ${name}`, async (t) => {
    const { client } = fakeClient({ lookup: value });
    const result = await client.callTool('lookup');
    t.deepEqual(result.content, [{ type: 'text', text }]);
    t.deepEqual(result.structuredContent, structured);
  });
}

test('an MCP result keeps content, _meta, and the error flag', async (t) => {
  const { client } = fakeClient({
    lookup: {
      content: [{ type: 'image', data: '', mimeType: 'image/png' }],
      isError: true,
      _meta: { trace: 'id', ...MCP_FORMAT },
    },
  });
  const result = await client.callTool('lookup');
  t.true(result.isError);
  t.is(result.content[0]?.type, 'image');
  // callTool removes the result format key. Other _meta keys stay.
  t.deepEqual(result._meta, { trace: 'id' });
});

test('an MCP result without other _meta has no _meta', async (t) => {
  const { client } = fakeClient({ lookup: { content: [], _meta: MCP_FORMAT } });
  const result = await client.callTool('lookup');
  t.is(result._meta, undefined);
  t.is(result.structuredContent, undefined);
});

test('a result without the format key is data', async (t) => {
  const value = { content: [], _meta: { trace: 'id' } };
  const { client } = fakeClient({ lookup: value });
  const result = await client.callTool('lookup');
  t.deepEqual(result.structuredContent, value);
});

test('execute uses the Workflow Nexus client', async (t) => {
  const executed: [string, unknown][] = [];
  const client = new NexusMCPClient({ service: 'weather', endpoint: 'weather-endpoint' });
  // Replace the Nexus client that the constructor created. Each call must use it
  // and pass an operation definition with the tool name.
  (client as unknown as { nexus: unknown }).nexus = {
    executeOperation: async (operation: { name: string }, input: unknown) => {
      executed.push([operation.name, input]);
      return operation.name === 'list_tools' ? TOOLS : 'ok';
    },
  };
  await client.listTools();
  await client.callTool('lookup', { city: 'Paris' });
  t.deepEqual(executed, [
    ['list_tools', null],
    ['lookup', { city: 'Paris' }],
  ]);
});
