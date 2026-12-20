import { Client } from "./client.js";
import { parseDSN, type ClientOptions } from "./options.js";
import { NodeHttpTransport } from "./transport-node.js";

export * from "./core.js";
export { createNodeTransport, NodeHttpTransport } from "./transport-node.js";

/**
 * Opens a CoordinatorDB Client backed by Node.js HTTP/HTTPS keep-alive Agents
 * with full custom CA, mTLS, and O(1)-memory chunked streaming support.
 */
export function open(opts: ClientOptions = {}): Client {
  return new Client(opts, (cfg) => new NodeHttpTransport(cfg));
}

/**
 * Parses a CoordinatorDB DSN URL and opens a Node.js CoordinatorDB Client.
 */
export function openDSN(dsn: string): Client {
  return open(parseDSN(dsn));
}
