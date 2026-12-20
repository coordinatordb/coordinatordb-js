import { Client } from "./client.js";
import { parseDSN, type ClientOptions } from "./options.js";
import { FetchTransport } from "./transport-fetch.js";

export * from "./core.js";

/**
 * Opens a CoordinatorDB Client backed by the Web Fetch API (Browsers,
 * Cloudflare Workers, Vercel Edge, Deno, Bun, and Node.js 18+).
 */
export function open(opts: ClientOptions = {}): Client {
  return new Client(opts, (cfg) => new FetchTransport(cfg));
}

/**
 * Parses a CoordinatorDB DSN URL and opens a Client backed by the Web Fetch API.
 */
export function openDSN(dsn: string): Client {
  return open(parseDSN(dsn));
}
