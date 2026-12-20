import { CoordinatorError, parseServerError } from "./errors.js";
import { normalizeOptions, type ClientOptions, type EndpointConfig, type NormalizedConfig } from "./options.js";
import {
  HEADER_IN_TRANSACTION,
  MAX_ERROR_BODY_BYTES,
  MAX_PING_BODY_BYTES,
  SessionPinStore,
  buildBasicAuthHeader,
  buildCloseSessionURL,
  buildQueryURL,
  createRequestAbort,
  mergeHeadersCaseInsensitive,
  nowMs,
  parseInTransactionHeader,
  shouldFailoverRead,
  shouldFailoverWrite,
  type ExecuteRequest,
  type ExecuteResponse,
  type InsertBodyInput,
  type InsertRequest,
  type PingResult,
  type Transport,
} from "./transport.js";

const UTF8_ENCODER = new TextEncoder();

/**
 * Creates a pure Web Fetch API Transport suitable for Browsers, Cloudflare
 * Workers, Vercel Edge, Deno, Bun, and Node.js 18+.
 */
export function createFetchTransport(opts: ClientOptions = {}): Transport {
  return new FetchTransport(normalizeOptions(opts));
}

export class FetchTransport implements Transport {
  private readonly cfg: NormalizedConfig;
  private readonly fetchFn: typeof globalThis.fetch;
  private readonly authHeader?: string;
  private activeIdx = 0;
  private readonly sessionPins = new SessionPinStore();

  constructor(cfg: NormalizedConfig) {
    this.cfg = cfg;
    const fn = cfg.fetchImpl ?? globalThis.fetch;
    if (typeof fn !== "function") {
      throw new Error("coordinatordb: global fetch is unavailable; supply ClientOptions.fetch");
    }
    this.fetchFn = fn;
    this.authHeader = buildBasicAuthHeader(cfg.username, cfg.password);
  }

  private currentIndex(): number {
    return this.activeIdx % this.cfg.endpoints.length;
  }

  async ping(signal?: AbortSignal): Promise<PingResult> {
    const start = this.currentIndex();
    const count = this.cfg.endpoints.length;
    let lastErr: unknown;
    for (let offset = 0; offset < count; offset++) {
      const idx = (start + offset) % count;
      try {
        const result = await this.pingEndpoint(this.cfg.endpoints[idx], signal);
        this.activeIdx = idx;
        return result;
      } catch (err) {
        lastErr = err;
        if (offset + 1 >= count || !shouldFailoverRead(err, signal)) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  private async pingEndpoint(ep: EndpointConfig, callerSignal?: AbortSignal): Promise<PingResult> {
    // CoordinatorDB emits CORS headers only on "/" (not "/ping"), so browser
    // runtimes use "/" while non-browser runtimes without auth use "/ping".
    const endpoint = this.authHeader || isBrowserRuntime() ? `${ep.baseURL}/` : `${ep.baseURL}/ping`;
    const timeoutMs = this.cfg.queryTimeoutMs || this.cfg.connectTimeoutMs;
    const { signal, cleanup } = createRequestAbort(timeoutMs, callerSignal);
    const startedAt = nowMs();
    try {
      const resp = await this.fetchFn(endpoint, {
        method: "GET",
        headers: this.buildHeaders(),
        redirect: "manual",
        signal,
      });
      if (resp.type === "opaqueredirect") {
        throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
      }
      if (resp.status !== 200) {
        const body = await readLimitedText(resp);
        throw parseServerError(resp.status, body);
      }
      const raw = await readLimitedText(resp, MAX_PING_BODY_BYTES);
      const message = raw.trim() || "Ok.";
      return {
        ok: true,
        message,
        latencyMs: Math.max(0, nowMs() - startedAt),
        endpoint: ep.baseURL,
      };
    } finally {
      cleanup();
    }
  }

  async execute(req: ExecuteRequest): Promise<ExecuteResponse> {
    const count = this.cfg.endpoints.length;

    if (req.session && req.session.id) {
      const pinned = this.sessionPins.get(req.session.id);
      if (pinned !== undefined) {
        const resp = await this.executeEndpoint(this.cfg.endpoints[pinned], req);
        this.sessionPins.touch(req.session.id, req.session.timeoutSec);
        return resp;
      }
      const start = this.currentIndex();
      let lastErr: unknown;
      for (let offset = 0; offset < count; offset++) {
        const idx = (start + offset) % count;
        try {
          const resp = await this.executeEndpoint(this.cfg.endpoints[idx], req);
          this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
          this.activeIdx = idx;
          return resp;
        } catch (err) {
          if (err instanceof CoordinatorError && err.inTransaction !== undefined) {
            this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
            throw err;
          }
          lastErr = err;
          if (req.session.check || offset + 1 >= count || !shouldFailoverWrite(err, req.signal)) {
            throw err;
          }
        }
      }
      throw lastErr;
    }

    const start = this.currentIndex();
    let lastErr: unknown;
    for (let offset = 0; offset < count; offset++) {
      const idx = (start + offset) % count;
      try {
        const resp = await this.executeEndpoint(this.cfg.endpoints[idx], req);
        this.activeIdx = idx;
        return resp;
      } catch (err) {
        lastErr = err;
        if (offset + 1 >= count) throw err;
        const canFailover = req.readOnly
          ? shouldFailoverRead(err, req.signal)
          : shouldFailoverWrite(err, req.signal);
        if (!canFailover) throw err;
      }
    }
    throw lastErr;
  }

  private async executeEndpoint(ep: EndpointConfig, req: ExecuteRequest): Promise<ExecuteResponse> {
    const effectiveTimeout = req.timeoutMs > 0 ? req.timeoutMs : this.cfg.queryTimeoutMs;
    const { signal, cleanup } = createRequestAbort(effectiveTimeout, req.signal);

    const url = req.readOnly
      ? buildQueryURL(ep, this.cfg, req.database, req.sql, req.params, req.session)
      : buildQueryURL(ep, this.cfg, req.database, "", req.params, req.session);

    const headers = this.buildHeaders(req.headers);
    if (!req.readOnly) {
      headers["Content-Type"] = "text/plain; charset=utf-8";
    }

    let resp: Response;
    try {
      resp = await this.fetchFn(url, {
        method: req.readOnly ? "GET" : "POST",
        headers,
        body: req.readOnly ? undefined : req.sql,
        redirect: "manual",
        signal,
      });
    } catch (err) {
      cleanup();
      throw err;
    }

    if (resp.type === "opaqueredirect") {
      cleanup();
      throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
    }

    const inTransaction = parseInTransactionHeader(resp.headers.get(HEADER_IN_TRANSACTION));
    if (resp.status < 200 || resp.status >= 300) {
      const body = await readLimitedText(resp);
      cleanup();
      throw parseServerError(resp.status, body, inTransaction);
    }

    const rawBody = resp.body ?? new ReadableStream<Uint8Array>({ start(c) { c.close(); } });
    const wrappedBody = wrapStreamWithCleanup(rawBody, cleanup);

    return {
      body: wrappedBody,
      contentType: resp.headers.get("content-type") ?? "",
      statusCode: resp.status,
      inTransaction,
    };
  }

  async insert(req: InsertRequest): Promise<void> {
    const count = this.cfg.endpoints.length;
    const replayable = typeof req.body === "string" || req.body instanceof Uint8Array;

    if (req.session && req.session.id) {
      const pinned = this.sessionPins.get(req.session.id);
      if (pinned !== undefined) {
        await this.insertEndpoint(this.cfg.endpoints[pinned], req);
        this.sessionPins.touch(req.session.id, req.session.timeoutSec);
        return;
      }
      const start = this.currentIndex();
      let lastErr: unknown;
      for (let offset = 0; offset < count; offset++) {
        const idx = (start + offset) % count;
        try {
          await this.insertEndpoint(this.cfg.endpoints[idx], req);
          this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
          this.activeIdx = idx;
          return;
        } catch (err) {
          if (err instanceof CoordinatorError && err.inTransaction !== undefined) {
            this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
            throw err;
          }
          lastErr = err;
          if (
            !replayable ||
            req.session.check ||
            offset + 1 >= count ||
            !shouldFailoverWrite(err, req.signal)
          ) {
            throw err;
          }
        }
      }
      throw lastErr;
    }

    const start = this.currentIndex();
    let lastErr: unknown;
    for (let offset = 0; offset < count; offset++) {
      const idx = (start + offset) % count;
      try {
        await this.insertEndpoint(this.cfg.endpoints[idx], req);
        this.activeIdx = idx;
        return;
      } catch (err) {
        lastErr = err;
        if (!replayable || offset + 1 >= count || !shouldFailoverWrite(err, req.signal)) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  private async insertEndpoint(ep: EndpointConfig, req: InsertRequest): Promise<void> {
    const effectiveTimeout = req.timeoutMs > 0 ? req.timeoutMs : this.cfg.queryTimeoutMs;
    const { signal, cleanup } = createRequestAbort(effectiveTimeout, req.signal);

    const url = buildQueryURL(ep, this.cfg, req.database, req.query, req.params, req.session);
    const headers = this.buildHeaders(req.headers);
    headers["Content-Type"] = "application/octet-stream";

    const body = toFetchBody(req.body);
    const init: RequestInit & { duplex?: "half" } = {
      method: "POST",
      headers,
      body,
      redirect: "manual",
      signal,
    };
    if (body instanceof ReadableStream) {
      init.duplex = "half";
    }

    try {
      const resp = await this.fetchFn(url, init);
      if (resp.type === "opaqueredirect") {
        throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
      }
      const inTransaction = parseInTransactionHeader(resp.headers.get(HEADER_IN_TRANSACTION));
      if (resp.status < 200 || resp.status >= 300) {
        const errBody = await readLimitedText(resp);
        throw parseServerError(resp.status, errBody, inTransaction);
      }
      await resp.body?.cancel().catch(() => {});
    } finally {
      cleanup();
    }
  }

  async closeSession(
    sessionID: string,
    callerSignal?: AbortSignal,
    extraHeaders?: Readonly<Record<string, string>>
  ): Promise<void> {
    if (!sessionID.trim()) return;
    const pinned = this.sessionPins.delete(sessionID);
    const idx = pinned !== undefined ? pinned : this.currentIndex();
    const ep = this.cfg.endpoints[idx];

    const timeoutMs = Math.min(this.cfg.connectTimeoutMs || 5000, 5000);
    const { signal, cleanup } = createRequestAbort(timeoutMs, callerSignal);
    try {
      const resp = await this.fetchFn(buildCloseSessionURL(ep, sessionID), {
        method: "POST",
        headers: this.buildHeaders(extraHeaders),
        redirect: "manual",
        signal,
      });
      if (resp.type === "opaqueredirect") {
        throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
      }
      if (resp.status < 200 || resp.status >= 300) {
        const errBody = await readLimitedText(resp);
        throw parseServerError(resp.status, errBody);
      }
      await resp.body?.cancel().catch(() => {});
    } finally {
      cleanup();
    }
  }

  async close(): Promise<void> {
    // Web Fetch manages its own connection pool.
  }

  private buildHeaders(extra?: Readonly<Record<string, string>>): Record<string, string> {
    const out = mergeHeadersCaseInsensitive(this.cfg.headers, extra);
    if (!hasHeaderCaseInsensitive(out, "user-agent")) {
      out["User-Agent"] = this.cfg.clientName;
    }
    if (this.authHeader && !hasHeaderCaseInsensitive(out, "authorization")) {
      out["Authorization"] = this.authHeader;
    }
    return out;
  }
}

function isBrowserRuntime(): boolean {
  const g = globalThis as {
    window?: unknown;
    document?: unknown;
    WorkerGlobalScope?: unknown;
  };
  return (
    (typeof g.window !== "undefined" && typeof g.document !== "undefined") ||
    typeof g.WorkerGlobalScope !== "undefined"
  );
}

function hasHeaderCaseInsensitive(headers: Record<string, string>, lowerName: string): boolean {
  for (const k of Object.keys(headers)) {
    if (k.toLowerCase() === lowerName) return true;
  }
  return false;
}

function toFetchBody(input: InsertBodyInput): BodyInit {
  if (typeof input === "string") return input;
  if (input instanceof Uint8Array) {
    // Copy to a plain ArrayBuffer-backed Uint8Array for strict DOM BodyInit typing.
    const copy = new Uint8Array(input.byteLength);
    copy.set(input);
    return copy;
  }
  if (input instanceof ReadableStream) return input;
  // AsyncIterable<Uint8Array | string> -> ReadableStream<Uint8Array>
  const iterator = input[Symbol.asyncIterator]();
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      const next = await iterator.next();
      if (next.done) {
        controller.close();
        return;
      }
      const chunk = typeof next.value === "string" ? UTF8_ENCODER.encode(next.value) : next.value;
      controller.enqueue(chunk);
    },
    async cancel() {
      if (iterator.return) {
        await iterator.return();
      }
    },
  });
}

async function readLimitedText(resp: Response, maxBytes = MAX_ERROR_BODY_BYTES): Promise<string> {
  if (!resp.body) return "";
  const reader = resp.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  let done = false;
  try {
    while (total < maxBytes) {
      const next = await reader.read();
      if (next.done) {
        done = true;
        break;
      }
      if (next.value) {
        const take = Math.min(next.value.length, maxBytes - total);
        chunks.push(next.value.subarray(0, take));
        total += take;
      }
    }
  } catch {
    // Ignore read failure on body.
  } finally {
    if (!done) {
      await reader.cancel().catch(() => {});
    } else {
      reader.releaseLock();
    }
  }
  const merged = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    merged.set(c, off);
    off += c.length;
  }
  return new TextDecoder("utf-8").decode(merged);
}

function wrapStreamWithCleanup(
  inner: ReadableStream<Uint8Array>,
  cleanup: () => void
): ReadableStream<Uint8Array> {
  const reader = inner.getReader();
  let cleaned = false;
  const done = (): void => {
    if (!cleaned) {
      cleaned = true;
      cleanup();
    }
  };
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      try {
        const next = await reader.read();
        if (next.done) {
          done();
          controller.close();
          return;
        }
        controller.enqueue(next.value);
      } catch (err) {
        done();
        controller.error(err);
      }
    },
    async cancel(reason) {
      try {
        await reader.cancel(reason);
      } finally {
        done();
      }
    },
  });
}
