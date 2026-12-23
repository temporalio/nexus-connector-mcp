/**
 * Wire values that the inbound and outbound connectors and the helpers share.
 *
 * The Go and Python packages define the same values. This module imports nothing,
 * so it is safe in the Workflow bundle. The package exports do not include it.
 *
 * @module
 */

/** The Nexus operation that returns the MCP tools of a service. */
export const LIST_TOOLS_OPERATION = 'list_tools';

/** Operation and service names with this prefix are reserved for Temporal. */
export const RESERVED_PREFIX = '__temporal_';

/**
 * Report whether name can be a tool name. A tool name is not empty.
 * {@link LIST_TOOLS_OPERATION} and names that start with {@link RESERVED_PREFIX}
 * are reserved.
 */
export function isToolName(name: string): boolean {
  return name.trim() !== '' && name !== LIST_TOOLS_OPERATION && !name.startsWith(RESERVED_PREFIX);
}

/**
 * Marks a Nexus operation result that is already an MCP tool result.
 *
 * When a tool lives on an upstream MCP server, the outbound proxy calls the
 * upstream tool and gets back an MCP tool result. The proxy sets this key to
 * {@link RESULT_FORMAT_MCP} in the `_meta` of that result and returns the result.
 * The inbound connector and the Workflow client remove the key and return the
 * result as the upstream server sent it.
 *
 * A Nexus tool that is not behind the proxy returns plain data. The inbound
 * connector and the Workflow client wrap that data in a new MCP tool result.
 */
export const RESULT_FORMAT_KEY = 'io.temporal/resultFormat';

/** The value of {@link RESULT_FORMAT_KEY} for an MCP tool result. */
export const RESULT_FORMAT_MCP = 'mcp';
