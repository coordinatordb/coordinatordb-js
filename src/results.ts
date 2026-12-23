import { createClosedError } from "./errors.js";
import type { FormatName } from "./formats.js";

/**
 * Transport and execution metadata attached to every CoordinatorDB result object
 * (`QueryResult.meta()`, `ExecResult.meta()`, `InsertResult.meta()`, `ExportResult.meta()`).
 *
 * @example
 * ```ts
 * const res = await db.query("SELECT 1");
 * const { endpoint, durationMs, httpStatus, queryId } = res.meta();
 * ```
 */
export interface ResponseMeta {
  /** Base URL of the responding CoordinatorDB node (e.g. "http://127.0.0.1:24702"). */
  readonly endpoint: string;
  /** End-to-end elapsed request/execution duration in milliseconds. */
  readonly durationMs: number;
  /** HTTP status code returned by the server (e.g. 200). */
  readonly httpStatus: number;
  /** Server's X-CoordinatorDB-In-Transaction flag inside sessions; undefined for stateless requests. */
  readonly inTransaction?: boolean;
  /** Resolved query correlation ID (server-echoed X-CoordinatorDB-Query-Id or client-sent queryId). */
  readonly queryId?: string;
}

/** Optional Node-only filesystem adapter injected exclusively by the Node.js entrypoint. */
export interface FileSystemAdapter {
  createReadStream(filePath: string): ReadableStream<Uint8Array>;
  createWriteStream(filePath: string): WritableStream<Uint8Array>;
}

/**
 * Result returned by {@link Executor.exec} and DDL/DML/control statements.
 *
 * @example
 * ```ts
 * const res = await db.exec("CREATE TABLE IF NOT EXISTS t (id UInt64) ORDER BY id");
 * console.log(res.endpoint, res.durationMs, res.meta().queryId);
 * ```
 */
export class ExecResult {
  readonly endpoint: string;
  readonly durationMs: number;
  readonly httpStatus: number;
  readonly inTransaction?: boolean;
  readonly queryId?: string;
  private readonly _meta: ResponseMeta;

  constructor(meta: ResponseMeta) {
    this._meta = { ...meta };
    this.endpoint = meta.endpoint;
    this.durationMs = meta.durationMs;
    this.httpStatus = meta.httpStatus;
    this.inTransaction = meta.inTransaction;
    this.queryId = meta.queryId;
  }

  /**
   * Returns transport and execution metadata for this statement.
   *
   * @returns Immutable {@link ResponseMeta} snapshot.
   * @example
   * ```ts
   * const res = await db.exec("SELECT 1");
   * console.log(res.meta().httpStatus); // 200
   * ```
   */
  meta(): ResponseMeta {
    return this._meta;
  }
}

export interface InsertResultInit {
  readonly rowsSent: number;
  readonly batches: number;
  readonly meta: ResponseMeta;
}

/**
 * Result returned by {@link Executor.insert} and {@link Batch.send}.
 *
 * @example
 * ```ts
 * const res = await db.insert("events", [{ id: 1, kind: "signup" }]);
 * console.log(`Sent ${res.rowsSent} rows in ${res.batches} batch(es)`);
 * ```
 */
export class InsertResult {
  readonly rowsSent: number;
  readonly batches: number;
  readonly endpoint: string;
  readonly durationMs: number;
  private readonly _meta: ResponseMeta;

  constructor(init: InsertResultInit) {
    this.rowsSent = init.rowsSent;
    this.batches = init.batches;
    this._meta = { ...init.meta };
    this.endpoint = init.meta.endpoint;
    this.durationMs = init.meta.durationMs;
  }

  /**
   * Returns transport and execution metadata for the insert operation.
   *
   * @returns Immutable {@link ResponseMeta} snapshot.
   * @example
   * ```ts
   * const res = await db.insert("events", [[1, "click"]]);
   * console.log(res.meta().queryId, res.meta().durationMs);
   * ```
   */
  meta(): ResponseMeta {
    return this._meta;
  }
}

export interface ExportResultInit {
  readonly body: ReadableStream<Uint8Array>;
  readonly format: FormatName;
  readonly contentType: string;
  readonly meta: ResponseMeta;
  readonly onClose?: () => void;
}

/**
 * Streaming result returned by {@link Executor.export}.
 * Universal across Node.js, Browsers, Workers, Bun, and Deno (`stream()`,
 * `bytes()`, `writeTo()`). On Node.js, `NodeExportResult` extends this class
 * with `saveTo(path)`.
 *
 * @example
 * ```ts
 * import { Format } from "@coordinatordb/client";
 *
 * const exp = await db.export("SELECT * FROM events ORDER BY id", Format.JSONLines);
 * const text = new TextDecoder().decode(await exp.bytes());
 * ```
 */
export class ExportResult {
  readonly format: FormatName;
  readonly contentType: string;
  private readonly rawBody: ReadableStream<Uint8Array>;
  private readonly _meta: ResponseMeta;
  private readonly onClose?: () => void;
  private consumed = false;
  private closed = false;

  constructor(init: ExportResultInit) {
    this.rawBody = init.body;
    this.format = init.format;
    this.contentType = init.contentType;
    this._meta = { ...init.meta };
    this.onClose = init.onClose;
  }

  /**
   * Returns response metadata (`endpoint`, `durationMs`, `httpStatus`,
   * `inTransaction`, `queryId`).
   *
   * @returns Immutable {@link ResponseMeta} snapshot.
   * @example
   * ```ts
   * const exp = await db.export("SELECT 1", Format.CSV);
   * console.log(exp.meta().endpoint);
   * await exp.close();
   * ```
   */
  meta(): ResponseMeta {
    return this._meta;
  }

  /**
   * Returns the underlying streaming `ReadableStream<Uint8Array>` without buffering.
   *
   * @returns Single-use Web `ReadableStream<Uint8Array>` of exported bytes.
   * @example
   * ```ts
   * const exp = await db.export("SELECT * FROM events", Format.JSONLines);
   * for await (const chunk of exp.stream()) {
   *   processChunk(chunk);
   * }
   * ```
   */
  stream(): ReadableStream<Uint8Array> {
    if (this.closed) {
      throw createClosedError("ExportResult");
    }
    if (this.consumed) {
      throw createClosedError("ExportResult stream (already consumed)");
    }
    this.consumed = true;
    return this.rawBody;
  }

  /**
   * Collects the entire exported stream into a `Uint8Array` and closes the stream.
   *
   * @returns Promise resolving to the complete exported payload bytes.
   * @example
   * ```ts
   * const exp = await db.export("SELECT id FROM events", Format.CSVWithNames);
   * const csv = new TextDecoder().decode(await exp.bytes());
   * ```
   */
  async bytes(): Promise<Uint8Array> {
    const s = this.stream();
    try {
      return await collectWebStream(s);
    } finally {
      this.markClosed();
    }
  }

  /**
   * Pipes the exported stream into any Web `WritableStream<Uint8Array>` in O(1) memory.
   *
   * @param writable - Destination Web `WritableStream<Uint8Array>`.
   * @returns Promise resolving when piping completes.
   * @example
   * ```ts
   * const exp = await db.export("SELECT * FROM events", Format.Parquet);
   * await exp.writeTo(myWritableStream);
   * ```
   */
  async writeTo(writable: WritableStream<Uint8Array>): Promise<void> {
    const s = this.stream();
    try {
      await s.pipeTo(writable);
    } finally {
      this.markClosed();
    }
  }

  /**
   * Releases and cancels the underlying stream if it has not yet been consumed.
   *
   * @returns Promise resolving when cleanup completes.
   * @example
   * ```ts
   * const exp = await db.export("SELECT * FROM events", Format.JSONLines);
   * await exp.close();
   * ```
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      if (!this.consumed) {
        this.consumed = true;
        await this.rawBody.cancel().catch(() => {});
      }
    } finally {
      this.onClose?.();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  private markClosed(): void {
    if (!this.closed) {
      this.closed = true;
      this.onClose?.();
    }
  }
}

export async function drainWebStream(stream: ReadableStream<Uint8Array>): Promise<void> {
  const reader = stream.getReader();
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
    }
  } finally {
    reader.releaseLock();
  }
}

export async function collectWebStream(stream: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
      if (next.value && next.value.length > 0) {
        chunks.push(next.value);
        total += next.value.length;
      }
    }
  } finally {
    reader.releaseLock();
  }
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}
