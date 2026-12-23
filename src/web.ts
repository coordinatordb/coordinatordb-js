import { Client } from "./client.js";
import type { ClientOptions } from "./options.js";

export * from "./core.js";
export { Client } from "./client.js";

/**
 * Connects to CoordinatorDB from a canonical DSN string or structured {@link ClientOptions}
 * using the Web Fetch API (Browsers, Cloudflare Workers, Vercel Edge, Deno, Bun, Node 18+).
 *
 * This entrypoint uses pure Fetch and Web Streams with zero Node.js built-in imports.
 *
 * @param optionsOrDsn - Canonical CoordinatorDB DSN URL or structured {@link ClientOptions}.
 * @returns A ready-to-use Fetch-backed {@link Client} instance.
 * @example
 * ```ts
 * import { connect, Format, sql } from "@coordinatordb/client/web";
 *
 * const db = connect({
 *   addr: "https://db.example.com",
 *   database: "analytics",
 *   auth: { username: "analyst", password: "secret" },
 *   readOnly: true,
 * });
 * const rows = await (await db.query(sql`SELECT id FROM events LIMIT ${10}`)).all();
 * const bytes = await (await db.export("SELECT * FROM events LIMIT 10", Format.JSONLines)).bytes();
 * ```
 */
export function connect(optionsOrDsn?: ClientOptions | string): Client {
  return Client.connect(optionsOrDsn);
}
