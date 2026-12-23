import {
  CoordinatorError,
  createInvalidConfigError,
  parseRetryAfterMs,
  parseServerError,
} from "./errors.js";
import {
  normalizeOptions,
  validateQueryId,
  type ClientOptions,
  type EndpointConfig,
  type NormalizedConfig,
} from "./options.js";
import {
  EndpointHealthTracker,
  HEADER_IN_TRANSACTION,
  HEADER_QUERY_ID,
  HEADER_RETRY_AFTER,
  MAX_ERROR_BODY_BYTES,
  MAX_PING_BODY_BYTES,
  SessionPinStore,
  buildBasicAuthHeader,
  buildCloseSessionURL,
  buildQueryURL,
  createRequestAbort,
  isGzipContentEncoding,
  mergeHeadersCaseInsensitive,
  nowMs,
  parseInTransactionHeader,
  resolveResponseQueryId,
  shouldFailoverRead,
  shouldFailoverWrite,
  shouldMarkEndpointUnhealthy,
  wrapTransportError,
  type ExecuteRequest,
  type ExecuteResponse,
  type InsertBodyInput,
  type InsertRequest,
  type InsertResponse,
  type PingOptions,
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
  private readonly health: EndpointHealthTracker;

  constructor(cfg: NormalizedConfig) {
    this.cfg = cfg;
    const fn = cfg.fetchImpl ?? globalThis.fetch;
    if (typeof fn !== "function") {
      throw new Error("coordinatordb: global fetch is unavailable; supply ClientOptions.fetch");
    }
    this.fetchFn = fn;
    this.authHeader = buildBasicAuthHeader(cfg.username, cfg.password);
    this.health = new EndpointHealthTracker(cfg.endpoints.length, cfg.failoverCooldownMs);
  }

  private currentIndex(): number {
    return this.activeIdx % this.cfg.endpoints.length;
  }

  async ping(signal?: AbortSignal, opts?: PingOptions): Promise<PingResult> {
    const candidates = this.health.selectCandidates(this.currentIndex());
    let lastErr: unknown;
    for (let i = 0; i < candidates.length; i++) {
      const idx = candidates[i];
      try {
        const result = await this.pingEndpoint(this.cfg.endpoints[idx], signal, opts);
        this.health.markHealthy(idx);
        this.activeIdx = idx;
        return result;
      } catch (err) {
        if (shouldMarkEndpointUnhealthy(err, true, signal)) {
          this.health.markUnhealthy(idx, err instanceof CoordinatorError ? err.retryAfterMs : undefined);
        }
        lastErr = err;
        if (i + 1 >= candidates.length || !shouldFailoverRead(err, signal)) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  private async pingEndpoint(
    ep: EndpointConfig,
    callerSignal?: AbortSignal,
    opts?: PingOptions
  ): Promise<PingResult> {
    // CoordinatorDB emits CORS headers only on "/" (not "/ping"), so browser
    // runtimes use "/" while non-browser runtimes without auth use "/ping".
    const headers = this.buildHeaders(opts?.headers);
    const hasAuth = hasHeaderCaseInsensitive(headers, "authorization");
    const endpoint = hasAuth || isBrowserRuntime() ? `${ep.baseURL}/` : `${ep.baseURL}/ping`;
    const baseTimeout = opts?.timeoutMs !== undefined ? opts.timeoutMs : this.cfg.queryTimeoutMs;
    const timeoutMs = baseTimeout > 0 ? baseTimeout : this.cfg.connectTimeoutMs;
    const { signal, cleanup, timedOut } = createRequestAbort(timeoutMs, callerSignal);
    const startedAt = nowMs();
    try {
      let resp: Response;
      try {
        resp = await this.fetchFn(endpoint, {
          method: "GET",
          headers,
          redirect: "manual",
          signal,
        });
      } catch (err) {
        throw wrapTransportError(err, ep.baseURL, timedOut(), callerSignal);
      }
      if (resp.type === "opaqueredirect") {
        throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
      }
      if (resp.status !== 200) {
        const retryAfterMs = parseRetryAfterMs(resp.headers.get(HEADER_RETRY_AFTER));
        const body = await readLimitedText(resp);
        throw parseServerError(resp.status, body, undefined, retryAfterMs);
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
    if (req.session && req.session.id) {
      const pinned = this.sessionPins.get(req.session.id);
      if (pinned !== undefined) {
        const resp = await this.executeEndpoint(this.cfg.endpoints[pinned], req);
        this.health.markHealthy(pinned);
        this.sessionPins.touch(req.session.id, req.session.timeoutSec);
        return resp;
      }
      const candidates = this.health.selectCandidates(this.currentIndex());
      let lastErr: unknown;
      for (let i = 0; i < candidates.length; i++) {
        const idx = candidates[i];
        try {
          const resp = await this.executeEndpoint(this.cfg.endpoints[idx], req);
          this.health.markHealthy(idx);
          this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
          this.activeIdx = idx;
          return resp;
        } catch (err) {
          if (err instanceof CoordinatorError && err.inTransaction !== undefined) {
            this.health.markHealthy(idx);
            this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
            throw err;
          }
          if (shouldMarkEndpointUnhealthy(err, false, req.signal)) {
            this.health.markUnhealthy(idx, err instanceof CoordinatorError ? err.retryAfterMs : undefined);
          }
          lastErr = err;
          if (
            req.session.check ||
            i + 1 >= candidates.length ||
            !shouldFailoverWrite(err, req.signal)
          ) {
            throw err;
          }
        }
      }
      throw lastErr;
    }

    const candidates = this.health.selectCandidates(this.currentIndex());
    let lastErr: unknown;
    for (let i = 0; i < candidates.length; i++) {
      const idx = candidates[i];
      try {
        const resp = await this.executeEndpoint(this.cfg.endpoints[idx], req);
        this.health.markHealthy(idx);
        this.activeIdx = idx;
        return resp;
      } catch (err) {
        if (shouldMarkEndpointUnhealthy(err, req.readOnly, req.signal)) {
          this.health.markUnhealthy(idx, err instanceof CoordinatorError ? err.retryAfterMs : undefined);
        }
        lastErr = err;
        if (i + 1 >= candidates.length) throw err;
        const canFailover = req.readOnly
          ? shouldFailoverRead(err, req.signal)
          : shouldFailoverWrite(err, req.signal);
        if (!canFailover) throw err;
      }
    }
    throw lastErr;
  }

  private async executeEndpoint(ep: EndpointConfig, req: ExecuteRequest): Promise<ExecuteResponse> {
    const effectiveTimeout = req.timeoutMs !== undefined ? req.timeoutMs : this.cfg.queryTimeoutMs;
    const { signal, cleanup, timedOut } = createRequestAbort(effectiveTimeout, req.signal);

    const url = req.readOnly
      ? buildQueryURL(ep, this.cfg, req.database, req.sql, req.params, req.session, req.settings)
      : buildQueryURL(ep, this.cfg, req.database, "", req.params, req.session, req.settings);

    const effectiveQueryId =
      req.queryId !== undefined ? validateQueryId(req.queryId) : this.cfg.queryId;
    const headers = this.buildHeaders(
      effectiveQueryId
        ? mergeHeadersCaseInsensitive(req.headers, { "X-CoordinatorDB-Query-Id": effectiveQueryId })
        : req.headers
    );
    const useCompression = req.compression ?? this.cfg.compression;
    if (useCompression && !hasHeaderCaseInsensitive(headers, "accept-encoding")) {
      headers["Accept-Encoding"] = "gzip";
    }
    if (!req.readOnly) {
      headers["Content-Type"] = "text/plain; charset=utf-8";
    }

    const startedAt = nowMs();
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
      throw wrapTransportError(err, ep.baseURL, timedOut(), req.signal);
    }

    if (resp.type === "opaqueredirect") {
      cleanup();
      throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
    }

    const inTransaction = parseInTransactionHeader(resp.headers.get(HEADER_IN_TRANSACTION));
    if (resp.status < 200 || resp.status >= 300) {
      const retryAfterMs = parseRetryAfterMs(resp.headers.get(HEADER_RETRY_AFTER));
      const body = await readLimitedText(resp);
      cleanup();
      throw parseServerError(resp.status, body, inTransaction, retryAfterMs);
    }

    const rawBody = resp.body ?? new ReadableStream<Uint8Array>({ start(c) { c.close(); } });
    const decodedBody = isGzipContentEncoding(resp.headers.get("content-encoding"))
      ? maybeDecompressGzipWebStream(rawBody)
      : rawBody;
    const wrappedBody = wrapStreamWithCleanup(decodedBody, cleanup, ep.baseURL, timedOut, req.signal);
    const respQueryId = resolveResponseQueryId(
      resp.headers.get(HEADER_QUERY_ID),
      effectiveQueryId
    );

    return {
      body: wrappedBody,
      contentType: resp.headers.get("content-type") ?? "",
      statusCode: resp.status,
      endpoint: ep.baseURL,
      durationMs: Math.max(0, nowMs() - startedAt),
      inTransaction,
      queryId: respQueryId,
    };
  }

  async insert(req: InsertRequest): Promise<InsertResponse> {
    const replayable = typeof req.body === "string" || req.body instanceof Uint8Array;

    if (req.session && req.session.id) {
      const pinned = this.sessionPins.get(req.session.id);
      if (pinned !== undefined) {
        const resp = await this.insertEndpoint(this.cfg.endpoints[pinned], req);
        this.health.markHealthy(pinned);
        this.sessionPins.touch(req.session.id, req.session.timeoutSec);
        return resp;
      }
      const candidates = this.health.selectCandidates(this.currentIndex());
      let lastErr: unknown;
      for (let i = 0; i < candidates.length; i++) {
        const idx = candidates[i];
        try {
          const resp = await this.insertEndpoint(this.cfg.endpoints[idx], req);
          this.health.markHealthy(idx);
          this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
          this.activeIdx = idx;
          return resp;
        } catch (err) {
          if (err instanceof CoordinatorError && err.inTransaction !== undefined) {
            this.health.markHealthy(idx);
            this.sessionPins.set(req.session.id, idx, req.session.timeoutSec);
            throw err;
          }
          if (shouldMarkEndpointUnhealthy(err, false, req.signal)) {
            this.health.markUnhealthy(idx, err instanceof CoordinatorError ? err.retryAfterMs : undefined);
          }
          lastErr = err;
          if (
            !replayable ||
            req.session.check ||
            i + 1 >= candidates.length ||
            !shouldFailoverWrite(err, req.signal)
          ) {
            throw err;
          }
        }
      }
      throw lastErr;
    }

    const candidates = this.health.selectCandidates(this.currentIndex());
    let lastErr: unknown;
    for (let i = 0; i < candidates.length; i++) {
      const idx = candidates[i];
      try {
        const resp = await this.insertEndpoint(this.cfg.endpoints[idx], req);
        this.health.markHealthy(idx);
        this.activeIdx = idx;
        return resp;
      } catch (err) {
        if (shouldMarkEndpointUnhealthy(err, false, req.signal)) {
          this.health.markUnhealthy(idx, err instanceof CoordinatorError ? err.retryAfterMs : undefined);
        }
        lastErr = err;
        if (!replayable || i + 1 >= candidates.length || !shouldFailoverWrite(err, req.signal)) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  private async insertEndpoint(ep: EndpointConfig, req: InsertRequest): Promise<InsertResponse> {
    const effectiveTimeout = req.timeoutMs !== undefined ? req.timeoutMs : this.cfg.queryTimeoutMs;
    const { signal, cleanup, timedOut } = createRequestAbort(effectiveTimeout, req.signal);

    const url = buildQueryURL(
      ep,
      this.cfg,
      req.database,
      req.query,
      req.params,
      req.session,
      req.settings
    );
    const effectiveQueryId =
      req.queryId !== undefined ? validateQueryId(req.queryId) : this.cfg.queryId;
    const headers = this.buildHeaders(
      effectiveQueryId
        ? mergeHeadersCaseInsensitive(req.headers, { "X-CoordinatorDB-Query-Id": effectiveQueryId })
        : req.headers
    );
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

    const startedAt = nowMs();
    try {
      let resp: Response;
      try {
        resp = await this.fetchFn(url, init);
      } catch (err) {
        throw wrapTransportError(err, ep.baseURL, timedOut(), req.signal);
      }
      if (resp.type === "opaqueredirect") {
        throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
      }
      const inTransaction = parseInTransactionHeader(resp.headers.get(HEADER_IN_TRANSACTION));
      if (resp.status < 200 || resp.status >= 300) {
        const retryAfterMs = parseRetryAfterMs(resp.headers.get(HEADER_RETRY_AFTER));
        const errBody = await readLimitedText(resp);
        throw parseServerError(resp.status, errBody, inTransaction, retryAfterMs);
      }
      const respQueryId = resolveResponseQueryId(
        resp.headers.get(HEADER_QUERY_ID),
        effectiveQueryId
      );
      await resp.body?.cancel().catch(() => {});
      return {
        statusCode: resp.status,
        endpoint: ep.baseURL,
        durationMs: Math.max(0, nowMs() - startedAt),
        inTransaction,
        queryId: respQueryId,
      };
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
    const { signal, cleanup, timedOut } = createRequestAbort(timeoutMs, callerSignal);
    try {
      let resp: Response;
      try {
        resp = await this.fetchFn(buildCloseSessionURL(ep, sessionID), {
          method: "POST",
          headers: this.buildHeaders(extraHeaders),
          redirect: "manual",
          signal,
        });
      } catch (err) {
        throw wrapTransportError(err, ep.baseURL, timedOut(), callerSignal);
      }
      if (resp.type === "opaqueredirect") {
        throw parseServerError(302, "HTTP redirect blocked (redirect: manual)");
      }
      if (resp.status < 200 || resp.status >= 300) {
        const retryAfterMs = parseRetryAfterMs(resp.headers.get(HEADER_RETRY_AFTER));
        const errBody = await readLimitedText(resp);
        throw parseServerError(resp.status, errBody, undefined, retryAfterMs);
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
    const copy = new Uint8Array(input.byteLength);
    copy.set(input);
    return copy;
  }
  if (input instanceof ReadableStream) return input;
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
  const stream = isGzipContentEncoding(resp.headers.get("content-encoding"))
    ? maybeDecompressGzipWebStream(resp.body)
    : resp.body;
  const reader = stream.getReader();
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

/**
 * Streams a Web ReadableStream with O(1) memory, transparently piping through
 * DecompressionStream("gzip") if the stream still carries raw RFC 1952 gzip
 * magic bytes (0x1f 0x8b), while passing through streams already auto-decoded
 * by native Fetch runtimes (browsers / Node undici).
 */
function maybeDecompressGzipWebStream(
  input: ReadableStream<Uint8Array>
): ReadableStream<Uint8Array> {
  const reader = input.getReader();
  let activeReader: ReadableStreamDefaultReader<Uint8Array> | null = null;
  let initPromise: Promise<void> | null = null;
  let eofBeforeInit = false;

  const init = async (): Promise<void> => {
    const peekChunks: Uint8Array[] = [];
    let peekLen = 0;
    let hitEof = false;

    while (peekLen < 2) {
      const next = await reader.read();
      if (next.done) {
        hitEof = true;
        break;
      }
      if (next.value && next.value.length > 0) {
        peekChunks.push(next.value);
        peekLen += next.value.length;
      }
    }

    if (peekLen === 0 && hitEof) {
      reader.releaseLock();
      eofBeforeInit = true;
      return;
    }

    const firstByte = peekChunks[0][0];
    const secondByte = peekChunks[0].length >= 2 ? peekChunks[0][1] : peekChunks[1]?.[0];
    const isRawGzip = peekLen >= 2 && firstByte === 0x1f && secondByte === 0x8b;

    let idx = 0;
    const replayed = new ReadableStream<Uint8Array>({
      async pull(controller) {
        if (idx < peekChunks.length) {
          controller.enqueue(peekChunks[idx++]);
          if (idx >= peekChunks.length && hitEof) {
            reader.releaseLock();
            controller.close();
          }
          return;
        }
        if (hitEof) {
          controller.close();
          return;
        }
        const next = await reader.read();
        if (next.done) {
          reader.releaseLock();
          controller.close();
          return;
        }
        controller.enqueue(next.value);
      },
      async cancel(reason) {
        if (!hitEof) {
          await reader.cancel(reason).catch(() => {});
        }
      },
    });

    if (isRawGzip) {
      if (typeof DecompressionStream !== "function") {
        await replayed.cancel().catch(() => {});
        throw createInvalidConfigError(
          "DecompressionStream('gzip') is unavailable in this runtime"
        );
      }
      const decompressed = replayed.pipeThrough(
        new DecompressionStream("gzip") as unknown as ReadableWritablePair<Uint8Array, Uint8Array>
      );
      activeReader = decompressed.getReader();
    } else {
      activeReader = replayed.getReader();
    }
  };

  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (!initPromise) {
        initPromise = init();
      }
      await initPromise;
      if (eofBeforeInit) {
        controller.close();
        return;
      }
      const next = await activeReader!.read();
      if (next.done) {
        activeReader!.releaseLock();
        controller.close();
        return;
      }
      controller.enqueue(next.value);
    },
    async cancel(reason) {
      if (activeReader) {
        await activeReader.cancel(reason).catch(() => {});
      } else {
        await reader.cancel(reason).catch(() => {});
      }
    },
  });
}

function wrapStreamWithCleanup(
  inner: ReadableStream<Uint8Array>,
  cleanup: () => void,
  endpoint: string,
  timedOut: () => boolean,
  callerSignal?: AbortSignal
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
        controller.error(wrapTransportError(err, endpoint, timedOut(), callerSignal, false));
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
