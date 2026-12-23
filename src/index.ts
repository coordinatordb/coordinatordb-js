import { Client as BaseClient } from "./client.js";
import { NodeExportResult, createNodeExportResult } from "./fs-node.js";
import { parseDSN, type ClientOptions } from "./options.js";
import { NodeHttpTransport } from "./transport-node.js";

export * from "./core.js";
export { NodeExportResult } from "./fs-node.js";
export { createNodeTransport, NodeHttpTransport } from "./transport-node.js";

/**
 * Node.js CoordinatorDB v2 Client backed by node:http / node:https keep-alive
 * Agents with custom CA, mTLS, O(1)-memory chunked streaming, and filesystem
 * streaming export (`ExportResult.saveTo`).
 */
export class Client extends BaseClient<NodeExportResult> {
  constructor(options: ClientOptions = {}) {
    super(options, (cfg) => new NodeHttpTransport(cfg), createNodeExportResult);
  }

  /**
   * Connects to CoordinatorDB from a canonical DSN string or structured ClientOptions.
   */
  static override connect(optionsOrDsn?: ClientOptions | string): Client {
    const opts = typeof optionsOrDsn === "string" ? parseDSN(optionsOrDsn) : (optionsOrDsn ?? {});
    return new Client(opts);
  }
}

/**
 * Connects to CoordinatorDB from a canonical DSN string or structured ClientOptions
 * using the Node.js HTTP/HTTPS keep-alive transport.
 */
export function connect(optionsOrDsn?: ClientOptions | string): Client {
  return Client.connect(optionsOrDsn);
}
