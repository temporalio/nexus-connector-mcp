/**
 * Call Nexus-backed MCP tools from Workflow code.
 *
 * AI SDK bindings delegate `listTools` and `callTool` to {@link NexusMCPClient}.
 * The bindings live in `temporalio/ai-integrations`.
 *
 * @module
 */

import {
  CallToolResultSchema,
  ErrorCode,
  McpError,
  type CallToolResult,
  type Tool,
} from '@modelcontextprotocol/sdk/types.js';
import type * as nexus from 'nexus-rpc';
import { z } from 'zod';
import {
  ApplicationFailure,
  createNexusServiceClient,
  isCancellation,
  type NexusServiceClient,
  type StartNexusOperationOptions,
} from '@temporalio/workflow';
import { isToolName, LIST_TOOLS_OPERATION, RESULT_FORMAT_KEY, RESULT_FORMAT_MCP } from './wire.js';

// The outbound proxy uses the same default for its Activity timeout.
const DEFAULT_SCHEDULE_TO_CLOSE_TIMEOUT = '1 minute';
// The fields of a list_tools result that NexusMCPClient checks. Every other field
// of a tool, and the contents of its schemas, pass through unchanged. MCP schemas
// use JSON Schema 2020-12, which allows `true` and `false` as subschemas, and the
// SDK ListToolsResultSchema rejects them.
//
// TODO(long-nt-tran): use the SDK ListToolsResultSchema when it accepts all the
// schemas that MCP allows.
const ToolListSchema = z.object({
  tools: z.array(
    z.looseObject({
      name: z.string(),
      inputSchema: z.looseObject({ type: z.literal('object') }),
    }),
  ),
  // Go and Python also read null as the last page.
  nextCursor: z.string().nullish(),
});

const NEXUS_OPERATION_OPTION_KEYS = [
  'scheduleToCloseTimeout',
  'scheduleToStartTimeout',
  'startToCloseTimeout',
  'cancellationType',
  'summary',
  'eventGroups',
] as const satisfies readonly (keyof StartNexusOperationOptions)[];

/**
 * Options for the Nexus operations of {@link NexusMCPClient}. The keys are the
 * Workflow Nexus operation options.
 */
export type NexusOperationOptions = Partial<
  Pick<StartNexusOperationOptions, (typeof NEXUS_OPERATION_OPTION_KEYS)[number]>
>;

/**
 * Options for {@link NexusMCPClient}.
 */
export interface NexusMCPClientOptions {
  /** The Nexus service name. */
  service: string;
  /** The Nexus endpoint name. */
  endpoint: string;
  /** The options for every Nexus operation of the client. */
  nexusOperationOptions?: NexusOperationOptions;
  /**
   * Whether `listTools` returns the cached list. Defaults to `true`. If `false`,
   * each `listTools` runs the operation. `callTool` checks names against the last
   * list in both cases.
   */
  cacheToolsList?: boolean;
}

/** A service definition with any operation name. Tool names come from list_tools at run time. */
type AnyService = nexus.ServiceDefinition<Record<string, nexus.OperationDefinition<unknown, unknown>>>;

/**
 * MCP client that calls tools through Workflow Nexus operations.
 *
 * `listTools` runs the `list_tools` operation of the service. `callTool` runs the
 * Nexus operation that has the tool name. It runs only operations that
 * `list_tools` returns. The Workflow waits for each operation durably, so a
 * long-running tool needs no polling. Workflow cancellation cancels the operation.
 *
 * Each operation uses `nexusOperationOptions` from the constructor. Options passed
 * to `listTools` or `callTool` override them for that call, key by key. If neither
 * sets `scheduleToCloseTimeout` or `startToCloseTimeout`, the operation gets a
 * one-minute `scheduleToCloseTimeout`.
 *
 * By default, the client caches the tool list in Workflow state until
 * `invalidateToolsCache`. The cache has no time limit.
 *
 * Use one client per Workflow execution. Do not share it across Workflows.
 */
export class NexusMCPClient {
  private readonly service: string;
  private readonly nexus: NexusServiceClient<AnyService>;
  private readonly operationOptions: NexusOperationOptions;
  private readonly cacheToolsList: boolean;
  /**
   * The last tool list, by name. Undefined until a list_tools operation succeeds,
   * and after invalidateToolsCache.
   */
  private tools: ReadonlyMap<string, Tool> | undefined;
  /** ID of the last list_tools read that started. */
  private lastReadId = 0;
  /**
   * The cache does not take the result of this read or an older one. It is the read
   * that filled the cache, or the last read before an invalidation.
   */
  private cachedReadId = 0;

  /**
   * @throws TypeError if service or endpoint is empty, or if
   *   `nexusOperationOptions` has an unknown key.
   */
  constructor(options: NexusMCPClientOptions) {
    if (!options.service.trim() || !options.endpoint.trim()) {
      throw new TypeError('@temporalio/nexus-mcp: service and endpoint are required');
    }
    checkOptions(options.nexusOperationOptions);
    this.service = options.service;
    this.operationOptions = { ...options.nexusOperationOptions };
    this.cacheToolsList = options.cacheToolsList ?? true;
    // createNexusServiceClient only stores the service and endpoint. It does not
    // need the Workflow runtime, so the constructor can run outside a Workflow.
    const service: AnyService = { name: options.service, operations: {} };
    this.nexus = createNexusServiceClient({ service, endpoint: options.endpoint });
  }

  /**
   * List the tools of the Nexus service. A change to the returned tools does not
   * change the cache.
   *
   * @param options The options for this operation. They override the client
   *   options key by key. They have no effect when the list comes from the cache.
   * @throws TypeError if `options` has an unknown key.
   * @throws ApplicationFailure if the service returns an invalid tool list, a tool
   *   without a name, a reserved tool name, or the same tool name more than once.
   *   The failure is non-retryable and fails the Workflow. Another error would fail
   *   the Workflow task, and each retry would read the same result from history.
   */
  async listTools(options?: NexusOperationOptions): Promise<Tool[]> {
    const operationOptions = this.mergeOptions(options);
    const cached = this.cacheToolsList ? this.tools : undefined;
    const tools = cached ?? (await this.readTools(operationOptions));
    // The tools are JSON from a Nexus payload, so a JSON round trip copies them.
    // The Workflow sandbox has no structuredClone.
    return JSON.parse(JSON.stringify([...tools.values()])) as Tool[];
  }

  /** Clear the cached tool list. The next call lists the tools again. */
  invalidateToolsCache(): void {
    this.tools = undefined;
    this.cachedReadId = this.lastReadId;
  }

  /**
   * Run list_tools for each page, and check and cache the tools. options apply to
   * each operation. Return the tools of all pages, by name.
   */
  private async readTools(options: NexusOperationOptions): Promise<ReadonlyMap<string, Tool>> {
    const readId = ++this.lastReadId;
    const tools = new Map<string, Tool>();
    // The first page needs no input.
    let cursor: string | undefined;
    // A cursor that repeats would make the loop read pages forever.
    const seenCursors = new Set<string>();
    for (;;) {
      cursor = await this.readPage(cursor, tools, options);
      if (cursor === undefined) {
        break;
      }
      if (seenCursors.has(cursor)) {
        throw ApplicationFailure.nonRetryable(`Service "${this.service}" returned cursor "${cursor}" more than once`);
      }
      seenCursors.add(cursor);
    }
    if (readId > this.cachedReadId) {
      this.tools = tools;
      this.cachedReadId = readId;
    }
    return tools;
  }

  /** Run list_tools for one page and add its tools. Return the next cursor. */
  private async readPage(
    cursor: string | undefined,
    tools: Map<string, Tool>,
    options: NexusOperationOptions,
  ): Promise<string | undefined> {
    const input = cursor === undefined ? null : { cursor };
    const parsed = ToolListSchema.safeParse(await this.execute(LIST_TOOLS_OPERATION, input, options));
    if (!parsed.success) {
      throw ApplicationFailure.nonRetryable(
        `Service "${this.service}" returned an invalid tool list: ${parsed.error.message}`,
      );
    }
    // ToolListSchema is looser than the SDK Tool type. It checks the fields that
    // callers read.
    for (const tool of parsed.data.tools as Tool[]) {
      if (!tool.name.trim()) {
        throw ApplicationFailure.nonRetryable(`Service "${this.service}" returned a tool without a name`);
      }
      if (!isToolName(tool.name)) {
        throw ApplicationFailure.nonRetryable(
          `Service "${this.service}" returned the reserved tool name "${tool.name}"`,
        );
      }
      if (tools.has(tool.name)) {
        throw ApplicationFailure.nonRetryable(`Service "${this.service}" returned tool "${tool.name}" more than once`);
      }
      tools.set(tool.name, tool);
    }
    return parsed.data.nextCursor ?? undefined;
  }

  /**
   * Call a tool and wait for its result.
   *
   * The tool name is the operation name. The client checks the name against the
   * last tool list. If the name is not in that list, or there is no list, the
   * client runs `list_tools` once with the client options.
   *
   * A name that `list_tools` does not return, a failed operation, or a result that
   * is not a valid tool result returns a result with `isError` set.
   *
   * @param options The options for this operation. They override the client
   *   options key by key.
   * @throws TypeError if `options` has an unknown key.
   * @throws McpError with code `InvalidParams` if the name is empty or reserved,
   *   such as `list_tools`.
   * @throws The cancellation error if the operation or the Workflow is cancelled.
   */
  async callTool(
    name: string,
    args?: Record<string, unknown>,
    options?: NexusOperationOptions,
  ): Promise<CallToolResult> {
    if (!isToolName(name)) {
      throw new McpError(ErrorCode.InvalidParams, `Unknown tool "${name}"`);
    }
    const operationOptions = this.mergeOptions(options);
    let value: unknown;
    try {
      if (!(await this.isListed(name))) {
        // The model can pick a name that does not exist. A tool error lets it pick
        // another one.
        return errorResult(`Unknown tool "${name}"`);
      }
      value = await this.execute(name, args ?? {}, operationOptions);
    } catch (err) {
      if (isCancellation(err)) {
        throw err;
      }
      return errorResult(failureMessage(err));
    }
    return toCallToolResult(value);
  }

  /** Report whether list_tools returns name. Refresh the list on a miss. */
  private async isListed(name: string): Promise<boolean> {
    if (this.tools?.has(name)) {
      return true;
    }
    // Check the list that this call read. A parallel call can replace the cache.
    return (await this.readTools(this.mergeOptions(undefined))).has(name);
  }

  /** Return the client options with override applied, plus the default timeout. */
  private mergeOptions(override: NexusOperationOptions | undefined): NexusOperationOptions {
    checkOptions(override);
    const options: NexusOperationOptions = { ...this.operationOptions, ...override };
    if (options.scheduleToCloseTimeout == null && options.startToCloseTimeout == null) {
      return { ...options, scheduleToCloseTimeout: DEFAULT_SCHEDULE_TO_CLOSE_TIMEOUT };
    }
    return options;
  }

  private async execute(operation: string, input: unknown, options: NexusOperationOptions): Promise<unknown> {
    // The service definition has no operations, so pass the operation
    // definition. A name alone would not resolve to an operation.
    const definition = { name: operation } as nexus.OperationDefinition<unknown, unknown>;
    return await this.nexus.executeOperation(definition, input, options);
  }
}

/**
 * Throw TypeError if options has a key that NexusOperationOptions does not have.
 * TypeScript does not check the keys of a value built at run time. Without this
 * check, the Workflow SDK ignores an unknown key.
 */
function checkOptions(options: NexusOperationOptions | undefined): void {
  const allowed: readonly string[] = NEXUS_OPERATION_OPTION_KEYS;
  const unknown = Object.keys(options ?? {})
    .filter((key) => !allowed.includes(key))
    .sort();
  if (unknown.length > 0) {
    throw new TypeError(`@temporalio/nexus-mcp: unknown Nexus operation options: ${unknown.join(', ')}`);
  }
}

/**
 * Map a Nexus operation result to an MCP tool result. The inbound connector uses
 * the same rules:
 *   - An object whose `_meta` sets `io.temporal/resultFormat` to `mcp` is already an
 *     MCP tool result. It becomes that result without the key.
 *   - An object becomes structured content plus its JSON text.
 *   - A string becomes text content.
 *   - `null` or `undefined` becomes empty text content.
 *   - Binary data becomes a tool error, because it has no JSON form.
 *   - Other values become their JSON text.
 */
function toCallToolResult(value: unknown): CallToolResult {
  // A binary payload decodes to a Uint8Array.
  if (value instanceof Uint8Array) {
    return errorResult('invalid operation result: binary data is not JSON');
  }
  if (isPlainObject(value)) {
    const meta = value['_meta'];
    if (isPlainObject(meta) && meta[RESULT_FORMAT_KEY] === RESULT_FORMAT_MCP) {
      // The inbound connector also turns an invalid result into a tool error.
      const parsed = CallToolResultSchema.safeParse(withoutResultFormat(value, meta));
      return parsed.success ? parsed.data : errorResult(`invalid operation result: ${parsed.error.message}`);
    }
    return { content: [textContent(JSON.stringify(value, null, 2))], structuredContent: value };
  }
  if (typeof value === 'string') {
    return { content: [textContent(value)] };
  }
  if (value === null || value === undefined) {
    return { content: [textContent('')] };
  }
  return { content: [textContent(JSON.stringify(value))] };
}

/**
 * Return result without the result format key in its `_meta`. The key is only for
 * callTool, so the caller does not get it. An empty `_meta` is removed.
 */
function withoutResultFormat(result: Record<string, unknown>, meta: Record<string, unknown>): Record<string, unknown> {
  const { [RESULT_FORMAT_KEY]: _format, ...rest } = meta;
  const { _meta: _old, ...stripped } = result;
  return Object.keys(rest).length > 0 ? { ...stripped, _meta: rest } : stripped;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null) {
    return false;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function textContent(text: string): { type: 'text'; text: string } {
  return { type: 'text', text };
}

/**
 * Return the message of the innermost cause of err. A Nexus operation failure wraps
 * the handler failure in one or more causes. The outer messages describe the
 * operation and the failure types, not the tool error.
 */
function failureMessage(err: unknown): string {
  let innermost = err;
  while (innermost instanceof Error && innermost.cause instanceof Error) {
    innermost = innermost.cause;
  }
  return innermost instanceof Error ? innermost.message : String(innermost);
}

function errorResult(message: string): CallToolResult {
  return { content: [textContent(message)], isError: true };
}
