import { ConnectionError, CoordinatorError, ErrorCode } from "./errors.js";
import type { EndpointConfig, NormalizedConfig } from "./options.js";

export const MAX_ERROR_BODY_BYTES = 64 * 1024;
export const MAX_PING_BODY_BYTES = 4096;
export const HEADER_IN_TRANSACTION = "x-coordinatordb-in-transaction";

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
  readonly headers?: Readonly<Record<string, string>>;
  readonly session?: SessionRequestOptions;
  readonly readOnly: boolean;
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
}

/** Low-level streaming INSERT request passed to Transport.insert. */
export interface InsertRequest {
  readonly database: string;
  readonly query: string;
  readonly params?: Readonly<Record<string, string>>;
  readonly headers?: Readonly<Record<string, string>>;
  readonly session?: SessionRequestOptions;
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
  session?: SessionRequestOptions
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
  return parts.length > 0 ? `${ep.baseURL}/?${parts.join("&")}` : `${ep.baseURL}/`;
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
