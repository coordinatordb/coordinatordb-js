import * as fs from "node:fs";
import * as http from "node:http";
import * as https from "node:https";
import * as zlib from "node:zlib";
import {
  ConnectionError,
  CoordinatorError,
  parseRetryAfterMs,
  parseServerError,
} from "./errors.js";
import {
  normalizeOptions,
  validateQueryId,
  type ClientOptions,
  type EndpointConfig,
  type NormalizedConfig,
  type TLSOptions,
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

/**
 * Creates the default Node.js 18+ HTTP/1.1 Transport backed by node:http /
 * node:https with persistent keep-alive Agents, custom PEM CA / mTLS client
 * certificates, O(1)-memory chunked streaming, multi-endpoint failover, and
 * sticky stateful session pinning.
 */
export function createNodeTransport(opts: ClientOptions = {}): Transport {
  return new NodeHttpTransport(normalizeOptions(opts));
}

export class NodeHttpTransport implements Transport {
  private readonly cfg: NormalizedConfig;
  private readonly authHeader?: string;
  private readonly httpAgent: http.Agent;
  private readonly httpsAgent?: https.Agent;
  private activeIdx = 0;
  private readonly sessionPins = new SessionPinStore();
  private readonly health: EndpointHealthTracker;

  constructor(cfg: NormalizedConfig) {
    this.cfg = cfg;
    this.authHeader = buildBasicAuthHeader(cfg.username, cfg.password);
    this.health = new EndpointHealthTracker(cfg.endpoints.length, cfg.failoverCooldownMs);

    this.httpAgent = new http.Agent({
      keepAlive: true,
      keepAliveMsecs: 30_000,
      maxFreeSockets: cfg.maxIdleConns,
      maxSockets: cfg.maxConnsPerHost > 0 ? cfg.maxConnsPerHost : Infinity,
    });

    const needsHTTPS = cfg.endpoints.some((e) => e.scheme === "https");
    if (needsHTTPS) {
      this.httpsAgent = buildHttpsAgent(cfg);
    }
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
    const headers = this.buildHeaders(opts?.headers);
    const hasAuth = hasHeaderCaseInsensitive(headers, "authorization");
    const urlStr = hasAuth ? `${ep.baseURL}/` : `${ep.baseURL}/ping`;
    const baseTimeout = opts?.timeoutMs !== undefined ? opts.timeoutMs : this.cfg.queryTimeoutMs;
    const timeoutMs = baseTimeout > 0 ? baseTimeout : this.cfg.connectTimeoutMs;
    const startedAt = nowMs();
    const { res, cleanup } = await this.sendRequest(
      ep,
      urlStr,
      "GET",
      headers,
      undefined,
      timeoutMs,
      callerSignal
    );
    try {
      const status = res.statusCode ?? 0;
      const isGzip = isGzipContentEncoding(singleHeader(res.headers["content-encoding"]));
      if (status !== 200) {
        const retryAfterMs = parseRetryAfterMs(singleHeader(res.headers[HEADER_RETRY_AFTER]));
        const body = await readIncomingLimited(res, MAX_ERROR_BODY_BYTES, isGzip);
        throw parseServerError(status, body, undefined, retryAfterMs);
      }
      const raw = await readIncomingLimited(res, MAX_PING_BODY_BYTES, isGzip);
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
    const urlStr = req.readOnly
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
    const { res, cleanup } = await this.sendRequest(
      ep,
      urlStr,
      req.readOnly ? "GET" : "POST",
      headers,
      req.readOnly ? undefined : req.sql,
      effectiveTimeout,
      req.signal
    );

    const status = res.statusCode ?? 0;
    const inTransaction = parseInTransactionHeader(singleHeader(res.headers[HEADER_IN_TRANSACTION]));
    const isGzip = isGzipContentEncoding(singleHeader(res.headers["content-encoding"]));
    if (status < 200 || status >= 300) {
      const retryAfterMs = parseRetryAfterMs(singleHeader(res.headers[HEADER_RETRY_AFTER]));
      const body = await readIncomingLimited(res, MAX_ERROR_BODY_BYTES, isGzip);
      cleanup();
      throw parseServerError(status, body, inTransaction, retryAfterMs);
    }

    const respQueryId = resolveResponseQueryId(
      singleHeader(res.headers[HEADER_QUERY_ID]),
      effectiveQueryId
    );
    return {
      body: incomingMessageToWebStream(res, cleanup, ep.baseURL, isGzip),
      contentType: singleHeader(res.headers["content-type"]) ?? "",
      statusCode: status,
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
    const urlStr = buildQueryURL(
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

    const startedAt = nowMs();
    const { res, cleanup, abortReq } = await this.sendRequest(
      ep,
      urlStr,
      "POST",
      headers,
      req.body,
      effectiveTimeout,
      req.signal
    );
    try {
      const status = res.statusCode ?? 0;
      const inTransaction = parseInTransactionHeader(singleHeader(res.headers[HEADER_IN_TRANSACTION]));
      const isGzip = isGzipContentEncoding(singleHeader(res.headers["content-encoding"]));
      if (status < 200 || status >= 300) {
        abortReq();
        const retryAfterMs = parseRetryAfterMs(singleHeader(res.headers[HEADER_RETRY_AFTER]));
        const body = await readIncomingLimited(res, MAX_ERROR_BODY_BYTES, isGzip);
        throw parseServerError(status, body, inTransaction, retryAfterMs);
      }
      const respQueryId = resolveResponseQueryId(
        singleHeader(res.headers[HEADER_QUERY_ID]),
        effectiveQueryId
      );
      await drainIncoming(res);
      return {
        statusCode: status,
        endpoint: ep.baseURL,
        durationMs: Math.max(0, nowMs() - startedAt),
        inTransaction,
        queryId: respQueryId,
      };
    } catch (err) {
      abortReq();
      throw err;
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
    const { res, cleanup } = await this.sendRequest(
      ep,
      buildCloseSessionURL(ep, sessionID),
      "POST",
      this.buildHeaders(extraHeaders),
      undefined,
      timeoutMs,
      callerSignal
    );
    try {
      const status = res.statusCode ?? 0;
      if (status < 200 || status >= 300) {
        const isGzip = isGzipContentEncoding(singleHeader(res.headers["content-encoding"]));
        const retryAfterMs = parseRetryAfterMs(singleHeader(res.headers[HEADER_RETRY_AFTER]));
        const body = await readIncomingLimited(res, MAX_ERROR_BODY_BYTES, isGzip);
        throw parseServerError(status, body, undefined, retryAfterMs);
      }
      await drainIncoming(res);
    } finally {
      cleanup();
    }
  }

  async close(): Promise<void> {
    this.httpAgent.destroy();
    this.httpsAgent?.destroy();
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

  private sendRequest(
    ep: EndpointConfig,
    urlStr: string,
    method: "GET" | "POST",
    headers: Record<string, string>,
    body: InsertBodyInput | undefined,
    timeoutMs: number,
    callerSignal?: AbortSignal
  ): Promise<{ res: http.IncomingMessage; cleanup: () => void; abortReq: () => void }> {
    const { signal, cleanup, timedOut } = createRequestAbort(timeoutMs, callerSignal);

    return new Promise((resolve, reject) => {
      if (signal.aborted) {
        cleanup();
        reject(
          wrapTransportError(
            signal.reason ?? new DOMException("Aborted", "AbortError"),
            ep.baseURL,
            timedOut(),
            callerSignal,
            true
          )
        );
        return;
      }

      const mod = ep.scheme === "https" ? https : http;
      const agent = ep.scheme === "https" ? this.httpsAgent : this.httpAgent;

      const reqHeaders: http.OutgoingHttpHeaders = { ...headers };
      if (typeof body === "string") {
        reqHeaders["Content-Length"] = Buffer.byteLength(body, "utf8");
      } else if (body instanceof Uint8Array) {
        reqHeaders["Content-Length"] = body.byteLength;
      }

      let settled = false;
      let socketConnected = false;
      const bodyAbort = new AbortController();
      const abortReq = (): void => {
        if (!bodyAbort.signal.aborted) {
          bodyAbort.abort();
        }
        if (!httpReq.destroyed) {
          httpReq.destroy();
        }
      };
      const fail = (err: unknown): void => {
        if (settled) return;
        settled = true;
        if (!bodyAbort.signal.aborted) {
          bodyAbort.abort();
        }
        cleanup();
        reject(
          wrapTransportError(
            err,
            ep.baseURL,
            timedOut(),
            callerSignal,
            !socketConnected
          )
        );
      };

      const httpReq = mod.request(
        urlStr,
        {
          method,
          headers: reqHeaders,
          agent,
          signal,
        },
        (res) => {
          if (settled) return;
          settled = true;
          resolve({ res, cleanup, abortReq });
        }
      );

      httpReq.on("socket", (socket) => {
        if (!socket.connecting) {
          socketConnected = true;
          return;
        }
        const readyEvent = ep.scheme === "https" ? "secureConnect" : "connect";
        socket.once(readyEvent, () => {
          socketConnected = true;
        });

        if (this.cfg.connectTimeoutMs > 0) {
          const dialTimer = setTimeout(() => {
            httpReq.destroy(
              new ConnectionError(
                `coordinatordb: connect timeout after ${this.cfg.connectTimeoutMs}ms (${ep.baseURL})`,
                { dialFailed: true, timedOut: true, endpoint: ep.baseURL }
              )
            );
          }, this.cfg.connectTimeoutMs);
          dialTimer.unref?.();
          socket.once(readyEvent, () => clearTimeout(dialTimer));
          socket.once("error", () => clearTimeout(dialTimer));
          socket.once("close", () => clearTimeout(dialTimer));
        }
      });

      httpReq.on("error", fail);

      if (body === undefined) {
        httpReq.end();
      } else if (typeof body === "string" || body instanceof Uint8Array) {
        httpReq.end(body);
      } else {
        pipeBodyToRequest(body, httpReq, bodyAbort.signal).catch((err) => {
          if (!httpReq.destroyed) {
            httpReq.destroy(err instanceof Error ? err : new Error(String(err)));
          }
          fail(err);
        });
      }
    });
  }
}

function buildHttpsAgent(cfg: NormalizedConfig): https.Agent {
  const tls: TLSOptions = cfg.tls ?? {};
  const agentOpts: https.AgentOptions = {
    keepAlive: true,
    keepAliveMsecs: 30_000,
    maxFreeSockets: cfg.maxIdleConns,
    maxSockets: cfg.maxConnsPerHost > 0 ? cfg.maxConnsPerHost : Infinity,
    minVersion: "TLSv1.2",
    rejectUnauthorized: !tls.insecureSkipVerify,
  };

  const caList: Array<string | Buffer> = [];
  if (tls.caFile) {
    caList.push(fs.readFileSync(tls.caFile));
  }
  if (tls.caPem) {
    caList.push(typeof tls.caPem === "string" ? tls.caPem : Buffer.from(tls.caPem));
  }
  if (caList.length > 0) {
    agentOpts.ca = caList;
  }

  if (tls.clientCertFile && tls.clientKeyFile) {
    agentOpts.cert = fs.readFileSync(tls.clientCertFile);
    agentOpts.key = fs.readFileSync(tls.clientKeyFile);
  } else if (tls.clientCertPem && tls.clientKeyPem) {
    agentOpts.cert =
      typeof tls.clientCertPem === "string" ? tls.clientCertPem : Buffer.from(tls.clientCertPem);
    agentOpts.key =
      typeof tls.clientKeyPem === "string" ? tls.clientKeyPem : Buffer.from(tls.clientKeyPem);
  }

  return new https.Agent(agentOpts);
}

async function pipeBodyToRequest(
  body: ReadableStream<Uint8Array> | AsyncIterable<Uint8Array | string>,
  req: http.ClientRequest,
  abortSignal: AbortSignal
): Promise<void> {
  if (body instanceof ReadableStream) {
    const reader = body.getReader();
    const onAbort = (): void => {
      reader.cancel().catch(() => {});
    };
    abortSignal.addEventListener("abort", onAbort, { once: true });
    try {
      while (!abortSignal.aborted && !req.destroyed) {
        const next = await reader.read();
        if (next.done || abortSignal.aborted || req.destroyed) break;
        if (next.value && next.value.length > 0) {
          await writeChunkWithBackpressure(req, next.value);
        }
      }
      if (!abortSignal.aborted && !req.destroyed) {
        req.end();
      }
    } catch (err) {
      await reader.cancel().catch(() => {});
      if (!abortSignal.aborted) throw err;
    } finally {
      abortSignal.removeEventListener("abort", onAbort);
    }
    return;
  }

  for await (const chunk of body) {
    if (abortSignal.aborted || req.destroyed) break;
    if (chunk.length > 0) {
      await writeChunkWithBackpressure(req, chunk);
    }
  }
  if (!abortSignal.aborted && !req.destroyed) {
    req.end();
  }
}

function writeChunkWithBackpressure(
  req: http.ClientRequest,
  chunk: Uint8Array | string
): Promise<void> {
  if (req.destroyed) {
    return Promise.reject(new Error("coordinatordb: request stream destroyed"));
  }
  if (req.write(chunk)) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    const onDrain = (): void => {
      cleanupListeners();
      resolve();
    };
    const onError = (err: Error): void => {
      cleanupListeners();
      reject(err);
    };
    const onClose = (): void => {
      cleanupListeners();
      reject(new Error("coordinatordb: request closed before drain"));
    };
    const cleanupListeners = (): void => {
      req.off("drain", onDrain);
      req.off("error", onError);
      req.off("close", onClose);
    };
    req.once("drain", onDrain);
    req.once("error", onError);
    req.once("close", onClose);
  });
}

function incomingMessageToWebStream(
  res: http.IncomingMessage,
  cleanup: () => void,
  endpoint: string,
  isGzip = false
): ReadableStream<Uint8Array> {
  const gunzip = isGzip ? zlib.createGunzip() : null;
  const source: NodeJS.ReadableStream = gunzip ? res.pipe(gunzip) : res;

  let cleaned = false;
  let canceled = false;
  let errored = false;
  const done = (): void => {
    if (!cleaned) {
      cleaned = true;
      cleanup();
    }
  };
  let onData: ((chunk: Buffer) => void) | undefined;
  return new ReadableStream<Uint8Array>({
    start(controller) {
      const failStream = (err: Error, prefix = "response stream error"): void => {
        if (errored || canceled) return;
        errored = true;
        done();
        if (gunzip) {
          res.unpipe(gunzip);
          gunzip.destroy();
        }
        try {
          controller.error(
            new ConnectionError(`coordinatordb: ${prefix} (${endpoint}): ${err.message}`, {
              dialFailed: false,
              timedOut: false,
              endpoint,
              cause: err,
            })
          );
        } catch {
          // Already closed/errored.
        }
      };

      onData = (chunk: Buffer): void => {
        if (canceled || cleaned || errored) return;
        try {
          controller.enqueue(new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength));
          if ((controller.desiredSize ?? 1) <= 0) {
            source.pause();
          }
        } catch {
          // Stream was already canceled/closed.
          source.pause();
        }
      };
      source.on("data", onData);
      source.once("end", () => {
        if (errored || canceled) return;
        done();
        try {
          controller.close();
        } catch {
          // Already closed/errored.
        }
      });
      source.once("error", (err: Error) => {
        failStream(err, gunzip ? "gzip decompression error" : "response stream error");
      });
      if (gunzip) {
        res.once("error", (err: Error) => {
          failStream(err, "response stream error");
        });
      }
      res.once("close", () => {
        if (!cleaned && !canceled && !errored && !res.complete) {
          errored = true;
          done();
          if (gunzip) {
            res.unpipe(gunzip);
            gunzip.destroy();
          }
          try {
            controller.error(
              new ConnectionError(
                `coordinatordb: response stream closed prematurely (${endpoint})`,
                { dialFailed: false, timedOut: false, endpoint }
              )
            );
          } catch {
            // Already closed/errored.
          }
        }
      });
    },
    pull() {
      if (!canceled && !cleaned && !errored) {
        source.resume();
      }
    },
    cancel() {
      canceled = true;
      if (onData) {
        source.off("data", onData);
      }
      if (gunzip) {
        res.unpipe(gunzip);
        gunzip.destroy();
      }
      res.destroy();
      done();
    },
  });
}

function readIncomingLimited(
  res: http.IncomingMessage,
  maxBytes = MAX_ERROR_BODY_BYTES,
  isGzip = false
): Promise<string> {
  return new Promise((resolve) => {
    const gunzip = isGzip ? zlib.createGunzip() : null;
    const source: NodeJS.ReadableStream = gunzip ? res.pipe(gunzip) : res;
    const chunks: Buffer[] = [];
    let total = 0;
    let done = false;
    const finish = (): void => {
      if (done) return;
      done = true;
      resolve(Buffer.concat(chunks, total).toString("utf8"));
    };
    source.on("data", (chunk: Buffer) => {
      if (total < maxBytes) {
        const take = Math.min(chunk.length, maxBytes - total);
        chunks.push(chunk.subarray(0, take));
        total += take;
      }
    });
    source.once("end", finish);
    source.once("close", finish);
    source.once("error", finish);
    if (gunzip) {
      res.once("error", finish);
    }
  });
}

function drainIncoming(res: http.IncomingMessage): Promise<void> {
  return new Promise((resolve) => {
    res.resume();
    res.once("end", () => resolve());
    res.once("close", () => resolve());
    res.once("error", () => resolve());
  });
}

function singleHeader(v: string | string[] | undefined): string | undefined {
  if (Array.isArray(v)) return v[0];
  return v;
}

function hasHeaderCaseInsensitive(headers: Record<string, string>, lowerName: string): boolean {
  for (const k of Object.keys(headers)) {
    if (k.toLowerCase() === lowerName) return true;
  }
  return false;
}
