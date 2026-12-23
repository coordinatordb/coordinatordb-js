import { ConnectionError, CoordinatorError, ErrorCode } from "./errors.js";
import {
  validateSettingName,
  type EndpointConfig,
  type NormalizedConfig,
} from "./options.js";

export const MAX_ERROR_BODY_BYTES = 64 * 1024;
export const MAX_PING_BODY_BYTES = 4096;
export const HEADER_IN_TRANSACTION = "x-coordinatordb-in-transaction";
export const HEADER_QUERY_ID = "x-coordinatordb-query-id";
export const HEADER_RETRY_AFTER = "retry-after";

/** Health-check response returned by Client.ping() and Transport.ping(). */
export interface PingResult {
  readonly ok: boolean;
  readonly message: string;
  readonly latencyMs: number;
  readonly endpoint: string;
}

/** Optional per-call overrides for Transport.ping(). */
export interface PingOptions {
  readonly headers?: Readonly<Record<string, string>>;
  readonly timeoutMs?: number;
}

/** Monotonic millisecond clock using performance.now() with Date.now() fallback. */
export function nowMs(): number {
  return typeof performance !== "undefined" && typeof performance.now === "function"
    ? performance.now()
    : Date.now();
}

/** Stateful HTTP session binding attached to a Transport request. */
export interface SessionRequestOptions {
  /** Session identifier (1–128 ASCII chars from [A-Za-z0-9._-]). */
  readonly id: string;
  /** Server-side idle session timeout in seconds. */
  readonly timeoutSec: number;
  /** When true, passes session_check=1 so expired sessions fail cleanly. */
  readonly check: boolean;
}

/** Input body accepted by InsertRequest / raw Executor.insert(). */
export type InsertBodyInput =
  | ReadableStream<Uint8Array>
  | AsyncIterable<Uint8Array | string>
  | Uint8Array
  | string;

/** Low-level SQL execution request passed to Transport.execute. */
export interface ExecuteRequest {
  readonly database: string;
  readonly sql: string;
  readonly params?: Readonly<Record<string, string>>;
  readonly settings?: Readonly<Record<string, string>>;
  readonly headers?: Readonly<Record<string, string>>;
  readonly session?: SessionRequestOptions;
  readonly readOnly: boolean;
  readonly compression?: boolean;
  readonly queryId?: string;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

/** Low-level streaming SQL response returned by Transport.execute. */
export interface ExecuteResponse {
  readonly body: ReadableStream<Uint8Array>;
  readonly contentType: string;
  readonly statusCode: number;
  readonly endpoint: string;
  readonly durationMs: number;
  readonly inTransaction?: boolean;
  readonly queryId?: string;
}

/** Low-level streaming INSERT request passed to Transport.insert. */
export interface InsertRequest {
  readonly database: string;
  readonly query: string;
  readonly params?: Readonly<Record<string, string>>;
  readonly settings?: Readonly<Record<string, string>>;
  readonly headers?: Readonly<Record<string, string>>;
  readonly session?: SessionRequestOptions;
  readonly queryId?: string;
  readonly body: InsertBodyInput;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

/** Low-level response returned by Transport.insert. */
export interface InsertResponse {
  readonly statusCode: number;
  readonly endpoint: string;
  readonly durationMs: number;
  readonly inTransaction?: boolean;
  readonly queryId?: string;
}

/** Pluggable wire transport interface used by Client, Session, Tx, and Batch. */
export interface Transport {
  ping(signal?: AbortSignal, opts?: PingOptions): Promise<PingResult>;
  execute(req: ExecuteRequest): Promise<ExecuteResponse>;
  insert(req: InsertRequest): Promise<InsertResponse>;
  closeSession(
    sessionID: string,
    signal?: AbortSignal,
    headers?: Readonly<Record<string, string>>
  ): Promise<void>;
  close(): Promise<void>;
}

/** Merges header maps with case-insensitive key deduplication (later entries win). */
export function mergeHeadersCaseInsensitive(
  ...maps: Array<Readonly<Record<string, string>> | undefined>
): Record<string, string> {
  const out: Record<string, string> = {};
  const keyByLower = new Map<string, string>();
  for (const m of maps) {
    if (!m) continue;
    for (const [k, v] of Object.entries(m)) {
      const lower = k.toLowerCase();
      const prev = keyByLower.get(lower);
      if (prev !== undefined && prev !== k) {
        delete out[prev];
      }
      keyByLower.set(lower, k);
      out[k] = v;
    }
  }
  return out;
}

/** Encodes Basic Auth header using UTF-8 safe base64 (works in Node, browsers, Workers, Bun, Deno). */
export function buildBasicAuthHeader(username: string, password: string): string | undefined {
  if (!username && !password) return undefined;
  const bytes = new TextEncoder().encode(`${username}:${password}`);
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return `Basic ${btoa(binary)}`;
}

/** Builds a CoordinatorDB HTTP SQL endpoint URL strictly conforming to accepted server query params. */
export function buildQueryURL(
  ep: EndpointConfig,
  cfg: NormalizedConfig,
  database: string,
  query: string,
  params?: Readonly<Record<string, string>>,
  session?: SessionRequestOptions,
  settings?: Readonly<Record<string, string>>
): string {
  const parts: string[] = [];
  const push = (k: string, v: string): void => {
    parts.push(`${encodeURIComponent(k)}=${encodeURIComponent(v)}`);
  };

  // On subsequent stateful session requests (session.check === true), omit database
  // when empty so server-side USE <db> persists across statements.
  const db = database || (!session || !session.check ? cfg.database : "");
  if (db) {
    push("database", db);
  }
  if (session && session.id) {
    push("session_id", session.id);
    if (session.timeoutSec > 0) {
      push("session_timeout", String(Math.max(1, Math.floor(session.timeoutSec))));
    }
    if (session.check) {
      push("session_check", "1");
    }
  }
  if (query) {
    push("query", query);
  }
  if (params) {
    const keys = Object.keys(params).sort();
    for (const k of keys) {
      push(`param_${k}`, params[k]);
    }
  }
  const mergedSettings = mergeSettingsMaps(cfg.settings, settings);
  if (mergedSettings) {
    const keys = Object.keys(mergedSettings).sort();
    for (const k of keys) {
      const validKey = validateSettingName(k);
      push(validKey, mergedSettings[k]);
    }
  }
  return parts.length > 0 ? `${ep.baseURL}/?${parts.join("&")}` : `${ep.baseURL}/`;
}

function mergeSettingsMaps(
  base?: Readonly<Record<string, string>>,
  override?: Readonly<Record<string, string>>
): Record<string, string> | undefined {
  const hasBase = base !== undefined && Object.keys(base).length > 0;
  const hasOverride = override !== undefined && Object.keys(override).length > 0;
  if (!hasBase && !hasOverride) return undefined;
  return {
    ...(base ?? {}),
    ...(override ?? {}),
  };
}

/** Reports whether an HTTP Content-Encoding header indicates gzip compression. */
export function isGzipContentEncoding(val: string | null | undefined): boolean {
  if (!val) return false;
  for (const token of val.split(",")) {
    const lower = token.trim().toLowerCase();
    if (lower === "gzip" || lower === "x-gzip") {
      return true;
    }
  }
  return false;
}

/** Resolves ResponseMeta.queryId preferring server-echoed X-CoordinatorDB-Query-Id over sent queryId. */
export function resolveResponseQueryId(
  echoedHeader: string | null | undefined,
  sentQueryId?: string
): string | undefined {
  const trimmed = echoedHeader?.trim();
  return trimmed ? trimmed : sentQueryId;
}

/** Builds the explicit session close URL (POST /?session_id=...&session_close=1). */
export function buildCloseSessionURL(ep: EndpointConfig, sessionID: string): string {
  return `${ep.baseURL}/?session_id=${encodeURIComponent(sessionID)}&session_close=1`;
}

export function parseInTransactionHeader(val: string | null | undefined): boolean | undefined {
  if (!val) return undefined;
  const trimmed = val.trim().toLowerCase();
  if (trimmed === "1" || trimmed === "true") return true;
  if (trimmed === "0" || trimmed === "false") return false;
  return undefined;
}

export function isAbortError(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const name = (err as { name?: unknown }).name;
  return name === "AbortError" || name === "TimeoutError";
}

export function shouldFailoverRead(err: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted || isAbortError(err)) return false;
  if (err instanceof CoordinatorError) {
    if (
      err.code === ErrorCode.NotMetastoreLeader ||
      err.code === ErrorCode.NoMetastoreQuorum ||
      err.code === ErrorCode.ShardFailoverInProgress ||
      err.code === ErrorCode.TooManyConnections ||
      err.code === ErrorCode.TooManyQueries
    ) {
      return true;
    }
    return err.httpStatus === 503 || err.httpStatus === 502;
  }
  return true;
}

const PRE_CONNECT_ERROR_CODES = new Set([
  "ECONNREFUSED",
  "ENOTFOUND",
  "EHOSTUNREACH",
  "ENETUNREACH",
  "EAI_AGAIN",
]);

export function isPreConnectError(err: unknown, depth = 0): boolean {
  if (!err || typeof err !== "object" || depth > 4) return false;
  if (err instanceof ConnectionError) {
    return err.dialFailed;
  }
  const obj = err as {
    dialFailed?: unknown;
    code?: unknown;
    cause?: unknown;
    errors?: unknown;
  };
  if (obj.dialFailed === true) return true;
  if (typeof obj.code === "string" && PRE_CONNECT_ERROR_CODES.has(obj.code)) {
    return true;
  }
  if (obj.cause && isPreConnectError(obj.cause, depth + 1)) {
    return true;
  }
  if (Array.isArray(obj.errors) && obj.errors.length > 0) {
    return obj.errors.every((e) => isPreConnectError(e, depth + 1));
  }
  return false;
}

export function isTimeoutError(err: unknown, depth = 0): boolean {
  if (!err || typeof err !== "object" || depth > 4) return false;
  if (err instanceof ConnectionError) {
    return err.timedOut;
  }
  const obj = err as { name?: unknown; code?: unknown; cause?: unknown };
  if (obj.name === "TimeoutError") return true;
  if (obj.code === "ETIMEDOUT" || obj.code === "UND_ERR_CONNECT_TIMEOUT" || obj.code === "UND_ERR_HEADERS_TIMEOUT") {
    return true;
  }
  if (obj.cause && isTimeoutError(obj.cause, depth + 1)) {
    return true;
  }
  return false;
}

/**
 * Wraps low-level network/dial/timeout errors into ConnectionError while
 * preserving CoordinatorError and caller-initiated AbortError verbatim.
 */
export function wrapTransportError(
  err: unknown,
  endpoint: string,
  requestTimedOut: boolean,
  callerSignal?: AbortSignal,
  dialFailedOverride?: boolean
): unknown {
  if (err instanceof CoordinatorError || err instanceof ConnectionError) {
    return err;
  }
  if (callerSignal?.aborted) {
    return err;
  }
  const timedOut = requestTimedOut || isTimeoutError(err);
  const dialFailed = dialFailedOverride ?? isPreConnectError(err);
  const msg =
    err instanceof Error && err.message
      ? `coordinatordb: connection error (${endpoint}): ${err.message}`
      : `coordinatordb: connection error (${endpoint}): ${String(err)}`;
  return new ConnectionError(msg, {
    dialFailed,
    timedOut,
    endpoint,
    cause: err,
  });
}

export function shouldFailoverWrite(err: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted || isAbortError(err)) return false;
  if (err instanceof CoordinatorError) {
    return (
      err.code === ErrorCode.NotMetastoreLeader ||
      err.code === ErrorCode.NoMetastoreQuorum ||
      err.code === ErrorCode.ShardFailoverInProgress
    );
  }
  // Fail over writes only when TCP dial failed before any request bytes reached the node.
  return isPreConnectError(err);
}

/**
 * Reports whether an error should place the endpoint into cooldown in the
 * health-aware failover circuit breaker (dial failure, 5009/5010/5011, or
 * HTTP 502/503 on reads/ping).
 */
export function shouldMarkEndpointUnhealthy(
  err: unknown,
  readOnlyOrPing: boolean,
  signal?: AbortSignal
): boolean {
  if (signal?.aborted || isAbortError(err)) return false;
  if (isPreConnectError(err)) return true;
  if (err instanceof CoordinatorError) {
    if (
      err.code === ErrorCode.NotMetastoreLeader ||
      err.code === ErrorCode.NoMetastoreQuorum ||
      err.code === ErrorCode.ShardFailoverInProgress
    ) {
      return true;
    }
    if (readOnlyOrPing) {
      return (
        err.httpStatus === 502 ||
        err.httpStatus === 503 ||
        err.code === ErrorCode.TooManyConnections ||
        err.code === ErrorCode.TooManyQueries
      );
    }
  }
  return false;
}

export interface EndpointHealthState {
  unhealthyUntil: number;
  consecutiveFailures: number;
}

/**
 * Per-endpoint cooldown circuit breaker for multi-endpoint cluster failover
 * (CLIENT_CONTRACT.md §2.0): skips cooled-down dead nodes with zero wasted dials,
 * probes soonest-expiring endpoint when all nodes are in cooldown (half-open
 * fallback), honors Retry-After delays, and immediately resets state on success.
 */
export class EndpointHealthTracker {
  private readonly states: EndpointHealthState[];
  private readonly defaultCooldownMs: number;
  private readonly clock: () => number;

  constructor(endpointCount: number, defaultCooldownMs: number, clock: () => number = nowMs) {
    const count = Math.max(0, Math.floor(endpointCount));
    this.states = Array.from({ length: count }, () => ({
      unhealthyUntil: 0,
      consecutiveFailures: 0,
    }));
    this.defaultCooldownMs = defaultCooldownMs > 0 ? defaultCooldownMs : 0;
    this.clock = clock;
  }

  /** Marks endpoint idx unhealthy for max(failoverCooldownMs, retryAfterMs ?? 0). */
  markUnhealthy(idx: number, retryAfterMs?: number): void {
    if (this.defaultCooldownMs <= 0) return;
    const state = this.states[idx];
    if (!state) return;
    const retryDelay = retryAfterMs !== undefined && retryAfterMs > 0 ? retryAfterMs : 0;
    const cooldownMs = Math.max(this.defaultCooldownMs, retryDelay);
    const now = this.clock();
    state.consecutiveFailures += 1;
    state.unhealthyUntil = Math.max(state.unhealthyUntil, now + cooldownMs);
  }

  /** Clears endpoint cooldown and consecutive failure count immediately upon success. */
  markHealthy(idx: number): void {
    const state = this.states[idx];
    if (!state) return;
    state.unhealthyUntil = 0;
    state.consecutiveFailures = 0;
  }

  /** Reports whether endpoint idx is currently healthy (not in cooldown). */
  isHealthy(idx: number): boolean {
    if (this.defaultCooldownMs <= 0) return true;
    const state = this.states[idx];
    if (!state) return false;
    return state.unhealthyUntil <= this.clock();
  }

  /** Returns a snapshot of endpoint health state for diagnostics/testing. */
  getState(idx: number): Readonly<EndpointHealthState> {
    const state = this.states[idx];
    return state ? { ...state } : { unhealthyUntil: 0, consecutiveFailures: 0 };
  }

  /**
   * Selects candidate endpoint indices starting from sticky startIdx:
   * - Prefers healthy endpoints only (skipping cooled-down dead nodes).
   * - Half-open probe fallback: when ALL endpoints are in cooldown, returns all
   *   endpoints ordered by soonest-expiring cooldown first.
   */
  selectCandidates(startIdx: number): number[] {
    const count = this.states.length;
    if (count === 0) return [];
    const base = ((startIdx % count) + count) % count;
    const roundRobin: number[] = [];
    for (let offset = 0; offset < count; offset++) {
      roundRobin.push((base + offset) % count);
    }
    if (count === 1 || this.defaultCooldownMs <= 0) {
      return roundRobin;
    }

    const now = this.clock();
    const healthy: number[] = [];
    for (const idx of roundRobin) {
      if (this.states[idx].unhealthyUntil <= now) {
        healthy.push(idx);
      }
    }
    if (healthy.length > 0) {
      return healthy;
    }

    // Half-open probe fallback: all endpoints are in cooldown; try soonest-expiring first.
    return [...roundRobin].sort((a, b) => {
      const diff = this.states[a].unhealthyUntil - this.states[b].unhealthyUntil;
      return diff !== 0 ? diff : roundRobin.indexOf(a) - roundRobin.indexOf(b);
    });
  }
}

/**
 * Bounded session-to-endpoint pin map with automatic stale eviction so leaked
 * sessions cannot grow memory unboundedly in long-running services.
 */
export class SessionPinStore {
  private readonly pins = new Map<string, { idx: number; expiresAt: number }>();

  get(sessionID: string): number | undefined {
    const entry = this.pins.get(sessionID);
    if (!entry) return undefined;
    if (Date.now() > entry.expiresAt) {
      this.pins.delete(sessionID);
      return undefined;
    }
    return entry.idx;
  }

  set(sessionID: string, idx: number, timeoutSec: number): void {
    const ttlMs = Math.max(timeoutSec, 60) * 1000 + 30_000;
    this.pins.set(sessionID, { idx, expiresAt: Date.now() + ttlMs });
    if (this.pins.size > 4096) {
      this.prune();
    }
  }

  /** Refreshes the TTL for an active pinned session so long-lived sessions stay pinned. */
  touch(sessionID: string, timeoutSec: number): void {
    const entry = this.pins.get(sessionID);
    if (!entry) return;
    const ttlMs = Math.max(timeoutSec, 60) * 1000 + 30_000;
    entry.expiresAt = Date.now() + ttlMs;
  }

  delete(sessionID: string): number | undefined {
    const entry = this.pins.get(sessionID);
    this.pins.delete(sessionID);
    return entry?.idx;
  }

  private prune(): void {
    const now = Date.now();
    for (const [k, v] of this.pins) {
      if (now > v.expiresAt) {
        this.pins.delete(k);
      }
    }
  }
}

/** Combines an optional caller AbortSignal and timeoutMs into a single AbortController + cleanup. */
export function createRequestAbort(
  timeoutMs: number,
  callerSignal?: AbortSignal
): { signal: AbortSignal; cleanup: () => void; timedOut: () => boolean } {
  const controller = new AbortController();
  let didTimeout = false;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const onCallerAbort = (): void => {
    controller.abort(callerSignal?.reason ?? new DOMException("Aborted", "AbortError"));
  };

  if (callerSignal) {
    if (callerSignal.aborted) {
      onCallerAbort();
    } else {
      callerSignal.addEventListener("abort", onCallerAbort, { once: true });
    }
  }

  if (timeoutMs > 0 && !controller.signal.aborted) {
    timer = setTimeout(() => {
      didTimeout = true;
      controller.abort(new DOMException(`Timed out after ${timeoutMs}ms`, "TimeoutError"));
    }, timeoutMs);
    if (typeof (timer as { unref?: () => void }).unref === "function") {
      (timer as { unref: () => void }).unref();
    }
  }

  const cleanup = (): void => {
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    if (callerSignal) {
      callerSignal.removeEventListener("abort", onCallerAbort);
    }
  };

  return {
    signal: controller.signal,
    cleanup,
    timedOut: () => didTimeout,
  };
}
