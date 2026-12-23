import type { ListToolsResult, Tool } from '@modelcontextprotocol/sdk/types.js';
import { AjvJsonSchemaValidator } from '@modelcontextprotocol/sdk/validation/ajv';
import test from 'ava';
import * as nexus from 'nexus-rpc';
import * as z from 'zod';
import { service, serviceHandler, tool } from '../index.js';

const LookupInput = z.object({ topic: z.string().describe('The topic to look up.') });
const LookupOutput = z.object({ number: z.number() });
type LookupInput = z.infer<typeof LookupInput>;
type LookupOutput = z.infer<typeof LookupOutput>;

/**
 * Run the list_tools operation of handler and return its result.
 *
 * It calls the operation handler directly, so the tests need no Worker and no Temporal
 * server. It also checks that list_tools completes synchronously.
 */
async function listTools(handler: nexus.ServiceHandler<any>): Promise<ListToolsResult> {
  const result = await handler.getOperationHandler('list_tools').start({} as nexus.StartOperationContext, null);
  if (!('value' in result)) {
    throw new Error('list_tools must complete synchronously');
  }
  return result.value as ListToolsResult;
}

/** Return the tool definition of one operation with the given Zod schemas. */
async function toolDefinition(inputSchema: z.ZodType, outputSchema?: z.ZodType): Promise<Tool> {
  const types = nexus.service('types', { op: nexus.operation<unknown, unknown>() });
  const handler = serviceHandler(
    nexus.serviceHandler(types, {
      op: tool({
        handler: async () => null,
        description: 'Op.',
        inputSchema,
        ...(outputSchema === undefined ? {} : { outputSchema }),
      }),
    }),
  );
  const [definition] = (await listTools(handler)).tools;
  if (definition === undefined) {
    throw new Error('list_tools returned no tool');
  }
  return definition;
}

// The MCP SDK validates tool arguments and structured content with this validator.
const validator = new AjvJsonSchemaValidator();

const TreeNode = z.object({
  value: z.number(),
  get children() {
    return z.array(TreeNode);
  },
});
const Point = z.object({ x: z.number() });

interface SchemaCase {
  /** The Zod schema, used as the input and as the output schema. */
  schema: z.ZodType;
  /** The expected JSON schema of the input, without $schema. */
  input: Record<string, unknown>;
  /** The keys of the output schema that differ from the input schema. */
  output?: Record<string, unknown>;
  /** A value that the Zod schema and the JSON schemas accept. */
  valid: unknown;
  /** A value that the Zod schema and the JSON schemas reject. */
  invalid: unknown;
}

// Each case is an object root. Zod omits additionalProperties on input schemas and sets
// it to false on output schemas, so the output of each case adds it at the root.
const schemaCases: Record<string, SchemaCase> = {
  primitives: {
    schema: z.object({ s: z.string(), n: z.number(), i: z.int(), b: z.boolean() }),
    input: {
      type: 'object',
      properties: {
        s: { type: 'string' },
        n: { type: 'number' },
        i: { type: 'integer', minimum: Number.MIN_SAFE_INTEGER, maximum: Number.MAX_SAFE_INTEGER },
        b: { type: 'boolean' },
      },
      required: ['s', 'n', 'i', 'b'],
    },
    valid: { s: 's', n: 1.5, i: 2, b: true },
    invalid: { s: 's', n: 1.5, i: 2.5, b: true },
  },
  'optional and nullable': {
    schema: z.object({ o: z.string().optional(), nl: z.string().nullable() }),
    input: {
      type: 'object',
      properties: { o: { type: 'string' }, nl: { type: ['string', 'null'] } },
      required: ['nl'],
    },
    valid: { nl: null },
    invalid: { o: null, nl: null },
  },
  arrays: {
    schema: z.object({ tags: z.array(z.string()), points: z.array(Point) }),
    input: {
      type: 'object',
      properties: {
        tags: { type: 'array', items: { type: 'string' } },
        points: {
          type: 'array',
          items: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'] },
        },
      },
      required: ['tags', 'points'],
    },
    output: {
      properties: {
        tags: { type: 'array', items: { type: 'string' } },
        points: {
          type: 'array',
          items: {
            type: 'object',
            properties: { x: { type: 'number' } },
            required: ['x'],
            additionalProperties: false,
          },
        },
      },
    },
    valid: { tags: ['a'], points: [{ x: 1 }] },
    invalid: { tags: ['a'], points: [{ x: 'one' }] },
  },
  record: {
    schema: z.object({ counts: z.record(z.string(), z.number()) }),
    input: {
      type: 'object',
      properties: {
        counts: { type: 'object', propertyNames: { type: 'string' }, additionalProperties: { type: 'number' } },
      },
      required: ['counts'],
    },
    valid: { counts: { a: 1 } },
    invalid: { counts: { a: 'one' } },
  },
  // A schema used twice is inlined at each use.
  'nested and shared object': {
    schema: z.object({ from: Point, to: Point }),
    input: {
      type: 'object',
      properties: {
        from: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'] },
        to: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'] },
      },
      required: ['from', 'to'],
    },
    output: {
      properties: {
        from: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'], additionalProperties: false },
        to: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'], additionalProperties: false },
      },
    },
    valid: { from: { x: 1 }, to: { x: 2 } },
    invalid: { from: { x: 1 } },
  },
  // The root keeps type object, and the recursion refers to the root.
  recursive: {
    schema: TreeNode,
    input: {
      type: 'object',
      properties: { value: { type: 'number' }, children: { type: 'array', items: { $ref: '#' } } },
      required: ['value', 'children'],
    },
    valid: { value: 1, children: [{ value: 2, children: [] }] },
    invalid: { value: 1, children: [{ value: 'two', children: [] }] },
  },
  'enum and literal': {
    schema: z.object({ color: z.enum(['red', 'blue']), kind: z.literal('paint') }),
    input: {
      type: 'object',
      properties: { color: { type: 'string', enum: ['red', 'blue'] }, kind: { type: 'string', const: 'paint' } },
      required: ['color', 'kind'],
    },
    valid: { color: 'red', kind: 'paint' },
    invalid: { color: 'green', kind: 'paint' },
  },
  unions: {
    schema: z.object({
      id: z.union([z.string(), z.number()]),
      shape: z.discriminatedUnion('kind', [
        z.object({ kind: z.literal('circle'), radius: z.number() }),
        z.object({ kind: z.literal('square'), side: z.number() }),
      ]),
    }),
    input: {
      type: 'object',
      properties: {
        id: { type: ['string', 'number'] },
        shape: {
          oneOf: [
            {
              type: 'object',
              properties: { kind: { type: 'string', const: 'circle' }, radius: { type: 'number' } },
              required: ['kind', 'radius'],
            },
            {
              type: 'object',
              properties: { kind: { type: 'string', const: 'square' }, side: { type: 'number' } },
              required: ['kind', 'side'],
            },
          ],
        },
      },
      required: ['id', 'shape'],
    },
    output: {
      properties: {
        id: { type: ['string', 'number'] },
        shape: {
          oneOf: [
            {
              type: 'object',
              properties: { kind: { type: 'string', const: 'circle' }, radius: { type: 'number' } },
              required: ['kind', 'radius'],
              additionalProperties: false,
            },
            {
              type: 'object',
              properties: { kind: { type: 'string', const: 'square' }, side: { type: 'number' } },
              required: ['kind', 'side'],
              additionalProperties: false,
            },
          ],
        },
      },
    },
    valid: { id: 7, shape: { kind: 'circle', radius: 1 } },
    invalid: { id: 7, shape: { kind: 'circle', side: 1 } },
  },
  descriptions: {
    schema: z.object({ topic: z.string().describe('The topic.') }).describe('A lookup.'),
    input: {
      type: 'object',
      description: 'A lookup.',
      properties: { topic: { type: 'string', description: 'The topic.' } },
      required: ['topic'],
    },
    valid: { topic: 'cats' },
    invalid: {},
  },
};

for (const [name, { schema, input, output, valid, invalid }] of Object.entries(schemaCases)) {
  test(`schema: ${name}`, async (t) => {
    const definition = await toolDefinition(schema, schema);
    const schemas = { input: definition.inputSchema, output: definition.outputSchema };
    const $schema = 'https://json-schema.org/draft/2020-12/schema';
    t.deepEqual(schemas.input, { $schema, ...input });
    t.deepEqual(schemas.output, { $schema, ...input, ...output, additionalProperties: false });

    t.true(schema.safeParse(valid).success);
    t.false(schema.safeParse(invalid).success);
    for (const [io, jsonSchema] of Object.entries(schemas)) {
      const validate = validator.getValidator(jsonSchema as object);
      t.true(validate(valid).valid, `${io} schema rejects the valid value`);
      t.false(validate(invalid).valid, `${io} schema accepts the invalid value`);
    }
  });
}

test('schema: string formats', async (t) => {
  const schema = z.object({ at: z.iso.datetime(), id: z.uuid() });
  const { inputSchema } = await toolDefinition(schema);
  const properties = inputSchema.properties as Record<string, { type: string; format: string }>;
  t.like(properties, { at: { type: 'string', format: 'date-time' }, id: { type: 'string', format: 'uuid' } });

  const validate = validator.getValidator(inputSchema as object);
  const valid = { at: '2026-01-02T03:04:05Z', id: '123e4567-e89b-12d3-a456-426614174000' };
  t.true(schema.safeParse(valid).success);
  t.true(validate(valid).valid);
  t.false(validate({ at: 'yesterday', id: valid.id }).valid);
  t.false(validate({ at: valid.at, id: 'not-a-uuid' }).valid);
});

// A default makes an input field optional, because the caller can leave it out. The
// output always has the field.
test('schema: default', async (t) => {
  const schema = z.object({ lang: z.string().default('en') });
  const definition = await toolDefinition(schema, schema);
  const lang = { type: 'string', default: 'en' };
  t.like(definition.inputSchema, { properties: { lang } });
  t.is(definition.inputSchema.required, undefined);
  t.like(definition.outputSchema, { properties: { lang }, required: ['lang'] });
});

const nonObjectInputs: Record<string, z.ZodType> = {
  string: z.string(),
  number: z.number(),
  array: z.array(z.string()),
  'union of objects': z.union([z.object({ a: z.string() }), z.object({ b: z.string() })]),
  'nullable object': z.object({ a: z.string() }).nullable(),
};

for (const [name, schema] of Object.entries(nonObjectInputs)) {
  test(`input root ${name} is rejected`, (t) => {
    t.throws(() => tool({ handler: async () => null, description: 'Op.', inputSchema: schema }), {
      instanceOf: TypeError,
      message: /must describe an object/,
    });
  });
}

// Only an object output has an output schema. Other outputs become text content.
const nonObjectOutputs: Record<string, z.ZodType> = {
  string: z.string(),
  number: z.number(),
  array: z.array(LookupOutput),
  'union of objects': z.union([z.object({ a: z.string() }), z.object({ b: z.string() })]),
  'nullable object': LookupOutput.nullable(),
};

for (const [name, schema] of Object.entries(nonObjectOutputs)) {
  test(`output root ${name} has no output schema`, async (t) => {
    const definition = await toolDefinition(LookupInput, schema);
    t.false('outputSchema' in definition);
  });
}

test('a tool without input has an empty-object input schema', async (t) => {
  for (const schema of [z.null(), z.undefined(), z.void()]) {
    const definition = await toolDefinition(schema);
    t.deepEqual(definition.inputSchema, { type: 'object', properties: {} });
  }
});

test('service adds list_tools to the definition', (t) => {
  const lookupService = nexus.service('lookup', { lookup: nexus.operation<LookupInput, LookupOutput>() });
  const definition = service(lookupService);
  t.is(definition.name, 'lookup');
  t.is((definition.operations as Record<string, { name: string }>)['list_tools']?.name, 'list_tools');
  t.throws(() => service(definition), { message: /must not declare list_tools/ });
});

test('list_tools lists only marked operations, by operation name', async (t) => {
  const lookupService = nexus.service('lookup', {
    lookup: nexus.operation<LookupInput, LookupOutput>(),
    hidden: nexus.operation<LookupInput, string>(),
    // The key differs from the operation name. The tool name is the operation name.
    lookupNamed: nexus.operation<LookupInput, LookupOutput>({ name: 'lookup-named' }),
  });
  const lookup = async (): Promise<LookupOutput> => ({ number: 7 });
  const handler = serviceHandler(
    nexus.serviceHandler(lookupService, {
      lookup: tool({ handler: lookup, description: 'Look up.', inputSchema: LookupInput }),
      hidden: async (_ctx, input) => input.topic,
      lookupNamed: tool({ handler: lookup, description: 'Look up.', inputSchema: LookupInput }),
    }),
  );
  const { tools } = await listTools(handler);
  t.deepEqual(tools.map((tool) => tool.name).sort(), ['lookup', 'lookup-named']);
});

test('a function shared by two operations is a tool only where tool() marks it', async (t) => {
  const files = nexus.service('files', {
    read: nexus.operation<LookupInput, LookupOutput>(),
    remove: nexus.operation<LookupInput, LookupOutput>(),
  });
  const generic = async (): Promise<LookupOutput> => ({ number: 1 });
  const handler = serviceHandler(
    nexus.serviceHandler(files, {
      read: tool({ handler: generic, description: 'Read.', inputSchema: LookupInput }),
      remove: generic,
    }),
  );
  const { tools } = await listTools(handler);
  t.deepEqual(
    tools.map((tool) => tool.name),
    ['read'],
  );
  const result = await handler.getOperationHandler('remove').start({} as nexus.StartOperationContext, { topic: 'x' });
  t.deepEqual(result, nexus.HandlerStartOperationResult.sync({ number: 1 }));
});

test('each tool() call keeps its own definition', async (t) => {
  const files = nexus.service('files', {
    read: nexus.operation<LookupInput, LookupOutput>(),
    remove: nexus.operation<{ path: string }, LookupOutput>(),
  });
  const generic = async (): Promise<LookupOutput> => ({ number: 1 });
  const handler = serviceHandler(
    nexus.serviceHandler(files, {
      read: tool({ handler: generic, description: 'Read.', inputSchema: LookupInput }),
      remove: tool({ handler: generic, description: 'Remove.', inputSchema: z.object({ path: z.string() }) }),
    }),
  );
  const { tools } = await listTools(handler);
  t.deepEqual(
    tools.map((tool) => [tool.name, tool.description, Object.keys(tool.inputSchema.properties ?? {})]),
    [
      ['read', 'Read.', ['topic']],
      ['remove', 'Remove.', ['path']],
    ],
  );
});

test('the handler from tool() runs the original handler', async (t) => {
  // A private field fails if a method runs with a different `this`.
  class TokenHandler implements nexus.OperationHandler<LookupInput, LookupOutput> {
    readonly #cancelled: string[] = [];
    get cancelled(): string[] {
      return this.#cancelled;
    }
    async start(): Promise<nexus.HandlerStartOperationResult<LookupOutput>> {
      return nexus.HandlerStartOperationResult.async(`token-${this.#cancelled.length}`);
    }
    async cancel(_ctx: nexus.CancelOperationContext, token: string): Promise<void> {
      this.#cancelled.push(token);
    }
  }
  const original = new TokenHandler();
  const lookupService = nexus.service('lookup', { lookup: nexus.operation<LookupInput, LookupOutput>() });
  const handler = serviceHandler(
    nexus.serviceHandler(lookupService, {
      lookup: tool({ handler: original, description: 'Look up.', inputSchema: LookupInput }),
    }),
  );
  const operation = handler.getOperationHandler('lookup');
  const result = await operation.start({} as nexus.StartOperationContext, { topic: 'x' });
  t.deepEqual(result, nexus.HandlerStartOperationResult.async('token-0'));
  await operation.cancel({} as nexus.CancelOperationContext, 'token-0');
  t.deepEqual(original.cancelled, ['token-0']);
});

test('tool definitions carry metadata', async (t) => {
  const lookupService = nexus.service('lookup', { lookup: nexus.operation<LookupInput, LookupOutput>() });
  const handler = serviceHandler(
    nexus.serviceHandler(lookupService, {
      lookup: tool({
        handler: async () => ({ number: 7 }),
        title: 'Look up a number',
        description: 'Look up a number now.',
        inputSchema: LookupInput,
        outputSchema: LookupOutput,
        annotations: { readOnlyHint: true },
        meta: { 'example.com/owner': 'team' },
      }),
    }),
  );
  const [lookup] = (await listTools(handler)).tools;
  t.like(lookup, {
    name: 'lookup',
    title: 'Look up a number',
    description: 'Look up a number now.',
    annotations: { readOnlyHint: true },
    _meta: { 'example.com/owner': 'team' },
  });
});

test('serviceHandler rejects a definition that already has list_tools', (t) => {
  const withListTools = nexus.service('with-list-tools', {
    list_tools: nexus.operation<null, string>(),
  });
  const handler = nexus.serviceHandler(withListTools, { list_tools: async () => '' });
  t.throws(() => serviceHandler(handler), { message: /without list_tools/ });
});

test('serviceHandler rejects reserved tool names', (t) => {
  for (const name of ['__temporal_op', 'get_input_requests', 'provide_input']) {
    const reserved = nexus.service('reserved', {
      op: nexus.operation<LookupInput, string>({ name }),
    });
    const handler = nexus.serviceHandler(reserved, {
      op: tool({ handler: async () => '', description: 'Reserved.', inputSchema: LookupInput }),
    });
    t.throws(() => serviceHandler(handler), { message: /is reserved/ }, name);
  }
});

test('serviceHandler rejects reserved operation names', (t) => {
  for (const name of ['get_input_requests', 'provide_input']) {
    const reserved = nexus.service('reserved', { op: nexus.operation<LookupInput, string>({ name }) });
    const handler = nexus.serviceHandler(reserved, { op: async () => '' });
    t.throws(() => serviceHandler(handler), { message: /is reserved/ }, name);
  }
});

test('serviceHandler warns on a tool name outside the MCP naming rules', (t) => {
  const spaced = nexus.service('spaced', {
    op: nexus.operation<LookupInput, string>({ name: 'bad name' }),
  });
  const handler = nexus.serviceHandler(spaced, {
    op: tool({ handler: async () => '', description: 'Spaced.', inputSchema: LookupInput }),
  });
  const warnings: unknown[][] = [];
  const warn = console.warn;
  console.warn = (...args: unknown[]) => warnings.push(args);
  try {
    serviceHandler(handler);
  } finally {
    console.warn = warn;
  }
  t.true(warnings.some((args) => String(args[0]).includes('"bad name"')));
});
