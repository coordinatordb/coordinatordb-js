import { Client as BaseClient } from "./client.js";
import { NodeExportResult, createNodeExportResult } from "./fs-node.js";
import { parseDSN, type ClientOptions } from "./options.js";
import { NodeHttpTransport } from "./transport-node.js";

export * from "./core.js";
export { NodeExportResult } from "./fs-node.js";
export { createNodeTransport, NodeHttpTransport } from "./transport-node.js";

/**
 * Node.js CoordinatorDB Client backed by `node:http` / `node:https` keep-alive
 * Agents with custom CA, mTLS, O(1)-memory chunked streaming, and filesystem
 * streaming export ({@link NodeExportResult.saveTo}).
 *
 * @example
 * ```ts
 * import { Client, Format, sql } from "@coordinatordb/client";
 *
 * const db = Client.connect("coordinatordb://127.0.0.1:24702/default");
 * try {
 *   const rows = await (await db.query(sql`SELECT ${1} AS n`)).all();
 *   const exp = await db.export("SELECT * FROM events", Format.Parquet);
 *   await exp.saveTo("/tmp/events.parquet");
 * } finally {
 *   await db.close();
 * }
 * ```
 */
export class Client extends BaseClient<NodeExportResult> {
  /**
   * Creates a new Node.js CoordinatorDB client from structured {@link ClientOptions}.
   *
   * @param options - Connection, authentication, TLS, timeout, and pool options.
   * @example
   * ```ts
   * const db = new Client({
   *   addr: "127.0.0.1:24702",
   *   database: "analytics",
   *   auth: { username: "analyst", password: "secret" },
   * });
   * ```
   */
  constructor(options: ClientOptions = {}) {
    super(options, (cfg) => new NodeHttpTransport(cfg), createNodeExportResult);
  }

  /**
   * Connects to CoordinatorDB from a canonical DSN string or structured {@link ClientOptions}.
   *
   * @param optionsOrDsn - Canonical CoordinatorDB DSN URL or structured {@link ClientOptions}.
   * @returns A ready-to-use Node.js {@link Client} instance.
   * @example
   * ```ts
   * const db = Client.connect("coordinatordb://analyst:secret@127.0.0.1:24702/analytics");
   * await db.ping();
   * await db.close();
   * ```
   */
  static override connect(optionsOrDsn?: ClientOptions | string): Client {
    const opts = typeof optionsOrDsn === "string" ? parseDSN(optionsOrDsn) : (optionsOrDsn ?? {});
    return new Client(opts);
  }
}

/**
 * Connects to CoordinatorDB from a canonical DSN string or structured {@link ClientOptions}
 * using the Node.js HTTP/HTTPS keep-alive transport.
 *
 * @param optionsOrDsn - Canonical CoordinatorDB DSN URL or structured {@link ClientOptions}.
 * @returns A ready-to-use Node.js {@link Client} instance.
 * @example
 * ```ts
 * import { connect, sql } from "@coordinatordb/client";
 *
 * const db = connect("coordinatordb://127.0.0.1:24702/default");
 * try {
 *   const version = await db.version();
 *   const total = await (await db.query(sql`SELECT count() FROM events`)).scalar<bigint>();
 *   console.log(version, total);
 * } finally {
 *   await db.close();
 * }
 * ```
 */
export function connect(optionsOrDsn?: ClientOptions | string): Client {
  return Client.connect(optionsOrDsn);
}
