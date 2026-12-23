import { ErrorCode, McpError, type Tool } from '@modelcontextprotocol/sdk/types.js';
import test from 'ava';
import { ApplicationFailure, CancelledFailure, defaultPayloadConverter } from '@temporalio/workflow';
import { NexusMCPClient, type NexusMCPClientOptions, type NexusOperationOptions } from '../workflow.js';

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

/**
 * Return a client whose Nexus operations return or throw the entry in results.
 * list_tools with a cursor returns the entry of the cursor.
 */
function fakeClient(
  results: Record<string, unknown> = {},
  options: Partial<NexusMCPClientOptions> = {},
): { client: NexusMCPClient; fake: Fake } {
  const fake: Fake = { results: { list_tools: TOOLS, ...results }, calls: [] };
  const client = new NexusMCPClient({ service: 'weather', endpoint: 'weather-endpoint', ...options });
  // execute is the only method that calls the Workflow SDK.
  (client as unknown as { execute: (operation: string, input: unknown) => Promise<unknown> }).execute = async (
    operation,
    input,
  ) => {
    fake.calls.push([operation, input]);
    const cursor = operation === 'list_tools' ? (input as { cursor: string } | null)?.cursor : undefined;
    const result = fake.results[cursor ?? operation];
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
  ['a tool with a blank name', { tools: [{ name: ' ', inputSchema: { type: 'object' } }] }, /without a name/],
  [
    'a reserved tool name',
    { tools: [{ name: 'list_tools', inputSchema: { type: 'object' } }] },
    /reserved tool name "list_tools"/,
  ],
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

const page = (name: string, nextCursor?: string) => ({
  tools: [{ name, inputSchema: { type: 'object' } }],
  ...(nextCursor === undefined ? {} : { nextCursor }),
});

test('listTools reads all pages', async (t) => {
  // An empty string is a valid cursor.
  const { client, fake } = fakeClient({
    list_tools: page('b', 'p2'),
    p2: page('a', ''),
    '': { ...page('c'), nextCursor: null },
    c: 'ok',
  });
  t.deepEqual(
    (await client.listTools()).map((tool) => tool.name),
    ['b', 'a', 'c'],
  );
  await client.callTool('c');
  t.deepEqual(fake.calls, [
    ['list_tools', null],
    ['list_tools', { cursor: 'p2' }],
    ['list_tools', { cursor: '' }],
    ['c', {}],
  ]);
});

for (const [title, second, message] of [
  ['a cursor with a bad type', { tools: [], nextCursor: 5 }, /invalid tool list/],
  ['a repeated cursor', page('b', 'p2'), /cursor "p2" more than once/],
  ['a tool name on two pages', page('a'), /more than once/],
] as const) {
  test(`listTools rejects ${title}`, async (t) => {
    const { client } = fakeClient({ list_tools: page('a', 'p2'), p2: second });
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

  // Only the first call lists the tools.
  await client.callTool('lookup');
  t.deepEqual(fake.calls, [
    ['list_tools', null],
    ['lookup', { q: 'x' }],
    ['lookup', {}],
  ]);
});

test('listTools caches the list', async (t) => {
  const { client, fake } = fakeClient({ lookup: 'ok' });
  const operations = () => fake.calls.map(([name]) => name);
  const first = await client.listTools();
  // A change to a returned tool does not change the cache.
  first[0]!.name = 'changed';
  t.deepEqual(await client.listTools(), TOOLS.tools as Tool[]);
  await client.callTool('lookup');
  t.deepEqual(operations(), ['list_tools', 'lookup']);

  client.invalidateToolsCache();
  await client.callTool('lookup');
  await client.listTools();
  t.deepEqual(operations(), ['list_tools', 'lookup', 'list_tools', 'lookup']);
});

test('listTools runs the operation each time without the cache', async (t) => {
  const { client, fake } = fakeClient({ lookup: 'ok' }, { cacheToolsList: false });
  await client.listTools();
  await client.listTools();
  // callTool checks the name against the last list.
  await client.callTool('lookup');
  t.deepEqual(
    fake.calls.map(([name]) => name),
    ['list_tools', 'list_tools', 'lookup'],
  );
});

test('an invalidation during listTools does not cache the older list', async (t) => {
  const { client, fake } = fakeClient();
  const listed = client.listTools();
  client.invalidateToolsCache();
  t.is((await listed).length, 2);
  await client.listTools();
  t.is(fake.calls.length, 2);
});

test('an older read does not replace a newer list', async (t) => {
  const { client, fake } = fakeClient({ lookup: 'ok' });
  let finish = (_tools: unknown) => {};
  fake.results['list_tools'] = new Promise((resolve) => (finish = resolve));
  const older = client.listTools();
  fake.results['list_tools'] = TOOLS;
  t.falsy((await client.callTool('lookup')).isError);
  finish({ tools: [] });
  t.deepEqual(await older, []);
  t.is((await client.listTools()).length, 2);
});

test('callTool does not run an operation that is not listed', async (t) => {
  const { client, fake } = fakeClient({ internal: 'secret' });
  await client.listTools();
  const result = await client.callTool('internal');
  t.true(result.isError);
  t.deepEqual(result.content, [{ type: 'text', text: 'Unknown tool "internal"' }]);
  // The miss refreshes the list once. The operation does not run.
  t.deepEqual(fake.calls, [
    ['list_tools', null],
    ['list_tools', null],
  ]);
});

test('callTool finds a tool that was added after the last list', async (t) => {
  const { client, fake } = fakeClient({ late: 'ok' });
  await client.listTools();
  fake.results['list_tools'] = { tools: [{ name: 'late', inputSchema: { type: 'object' } }] };
  const result = await client.callTool('late');
  t.falsy(result.isError);
  t.deepEqual(
    fake.calls.map(([name]) => name),
    ['list_tools', 'list_tools', 'late'],
  );
});

test('callTool checks the list that it read when a parallel call reads an older one', async (t) => {
  const { client } = fakeClient({ lookup: 'ok', late: 'ok' });
  const lists: ((list: unknown) => void)[] = [];
  const internals = client as unknown as { execute: (operation: string, input: unknown) => Promise<unknown> };
  const execute = internals.execute;
  internals.execute = (operation, input) =>
    operation === 'list_tools' ? new Promise((resolve) => lists.push(resolve)) : execute(operation, input);
  const calls = [client.callTool('lookup'), client.callTool('late')];
  // The newer list arrives first, and the older one replaces it.
  lists[1]?.({ tools: [...TOOLS.tools, { name: 'late', inputSchema: { type: 'object' } }] });
  lists[0]?.(TOOLS);
  for (const result of await Promise.all(calls)) {
    t.falsy(result.isError);
  }
});

test('a failed list becomes a tool error', async (t) => {
  const { client, fake } = fakeClient({ list_tools: ApplicationFailure.create({ message: 'down' }) });
  const result = await client.callTool('lookup');
  t.true(result.isError);
  t.deepEqual(result.content, [{ type: 'text', text: 'down' }]);
  t.deepEqual(fake.calls, [['list_tools', null]]);
});

test('empty and reserved names throw InvalidParams', async (t) => {
  const { client, fake } = fakeClient();
  for (const name of ['', ' ', 'list_tools', '__temporal_op']) {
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

/**
 * Return a client whose Nexus client records the options of each operation. The
 * client code that merges the options runs unchanged.
 */
function recordingClient(nexusOperationOptions?: NexusOperationOptions): {
  client: NexusMCPClient;
  options: unknown[];
} {
  const options: unknown[] = [];
  const client = new NexusMCPClient({ service: 'weather', endpoint: 'weather-endpoint', nexusOperationOptions });
  (client as unknown as { nexus: unknown }).nexus = {
    executeOperation: async (operation: { name: string }, _input: unknown, operationOptions: unknown) => {
      options.push(operationOptions);
      return operation.name === 'list_tools' ? TOOLS : 'ok';
    },
  };
  return { client, options };
}

test('operations get a one-minute scheduleToCloseTimeout by default', async (t) => {
  const { client, options } = recordingClient();
  await client.listTools();
  await client.callTool('lookup');
  const defaults = { scheduleToCloseTimeout: '1 minute' };
  t.deepEqual(options, [defaults, defaults]);
});

test('startToCloseTimeout turns off the default timeout', async (t) => {
  const { client, options } = recordingClient({ startToCloseTimeout: '5 minutes' });
  await client.callTool('lookup');
  // callTool lists the tools first, with the client options.
  t.deepEqual(options, [{ startToCloseTimeout: '5 minutes' }, { startToCloseTimeout: '5 minutes' }]);
});

test('call options override client options key by key', async (t) => {
  const { client, options } = recordingClient({ scheduleToCloseTimeout: '5 minutes', cancellationType: 'ABANDON' });
  await client.listTools({ summary: 'list' });
  await client.callTool('lookup', {}, { scheduleToCloseTimeout: '10 minutes', summary: 'lookup' });
  t.deepEqual(options, [
    { scheduleToCloseTimeout: '5 minutes', cancellationType: 'ABANDON', summary: 'list' },
    { scheduleToCloseTimeout: '10 minutes', cancellationType: 'ABANDON', summary: 'lookup' },
  ]);
});

for (const key of ['headers', 'retryPolicy']) {
  test(`unknown option ${key} throws`, async (t) => {
    const bad = { [key]: {} } as NexusOperationOptions;
    t.throws(
      () => new NexusMCPClient({ service: 'weather', endpoint: 'weather-endpoint', nexusOperationOptions: bad }),
      {
        instanceOf: TypeError,
        message: `@temporalio/nexus-mcp: unknown Nexus operation options: ${key}`,
      },
    );
    const { client, options } = recordingClient();
    // callTool throws before it starts the operation, so the error does not
    // become a tool error.
    await t.throwsAsync(client.callTool('lookup', {}, bad), { instanceOf: TypeError });
    await t.throwsAsync(client.listTools(bad), { instanceOf: TypeError });
    t.deepEqual(options, []);
  });
}
