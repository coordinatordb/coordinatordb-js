import { Client } from "./client.js";
import type { ClientOptions } from "./options.js";

export * from "./core.js";
export { Client } from "./client.js";

/**
 * Connects to CoordinatorDB from a canonical DSN string or structured ClientOptions
 * using the Web Fetch API (Browsers, Cloudflare Workers, Vercel Edge, Deno, Bun, Node 18+).
 */
export function connect(optionsOrDsn?: ClientOptions | string): Client {
  return Client.connect(optionsOrDsn);
}
