import { Batch } from "./batch.js";
import {
  CoordinatorError,
  ErrorCode,
  createClosedError,
  createInvalidConfigError,
  createSessionBusyError,
} from "./errors.js";
import { Format, type FormatName } from "./formats.js";
import type {
  BatchOptions,
  NormalizedConfig,
  QueryOptions,
  SessionOptions,
  TxOptions,
} from "./options.js";
import { Rows } from "./rows.js";
import {
  bindPositional,
  formatHTTPParam,
  hasTrailingFormatClause,
  prepareForFormat,
  stripTrailingSemicolons,
} from "./sql.js";
import type {
  ExecuteRequest,
  ExecuteResponse,
  InsertBodyInput,
  InsertRequest,
  Transport,
} from "./transport.js";
import { runTxWithRetries, startTxOnSession, type Tx } from "./tx.js";
import { generateRandomUUID } from "./types.js";

const SESSION_ID_RE = /^[A-Za-z0-9._-]{1,128}$/;

export interface SessionHost {
  readonly config: NormalizedConfig;
  readonly transport: Transport;
  readonly isClosed: boolean;
}

/**
 * Stateful server-side CoordinatorDB HTTP session backed by session_id,
 * session_timeout, session_check, session_close, and X-CoordinatorDB-In-Transaction.
 *
 * Preserves USE <database>, SET settings, temporary tables, PREPARE/EXECUTE/DEALLOCATE,
 * and interactive MVCC transactions across sequential HTTP requests.
 */
export class Session {
  private readonly host: SessionHost;
  readonly id: string;
  private readonly timeoutSec: number;
  private readonly initialDB: string;
  private readonly readOnly: boolean;
  private readonly headers?: Readonly<Record<string, string>>;

  private established = false;
  private inTx = false;
  private activeStream = false;
  private activeCloser: (() => Promise<void>) | null = null;
  private closed = false;

  constructor(host: SessionHost, opts: SessionOptions = {}) {
    this.host = host;

    const id = (opts.id ?? "").trim() || generateRandomUUID();
    if (!SESSION_ID_RE.test(id)) {
      throw createInvalidConfigError(
        `invalid session_id ${JSON.stringify(id)} (must be 1..128 ASCII chars from [A-Za-z0-9._-])`
      );
    }
    this.id = id;

    const timeoutSec = opts.timeoutSec ?? host.config.sessionTimeoutSec;
    if (!Number.isFinite(timeoutSec) || timeoutSec < 1) {
      throw createInvalidConfigError(`session timeoutSec must be >= 1 (got ${timeoutSec})`);
    }
    this.timeoutSec = Math.floor(timeoutSec);
    this.initialDB = (opts.database ?? "").trim() || host.config.database;
    this.readOnly = opts.readOnly ?? host.config.readOnly;
    this.headers = opts.headers ? { ...opts.headers } : undefined;
  }

  /** Reports whether the server last reported an open transaction on this session. */
  get inTransaction(): boolean {
    return this.inTx;
  }

  /** Executes a SQL statement without returning a result set inside this session. */
  async exec(sql: string, opts: QueryOptions = {}): Promise<void> {
    const { resp, release } = await this.executeRaw(sql, "", opts, false);
    try {
      await drainWebStream(resp.body);
    } finally {
      release();
    }
  }

  /** Executes a SQL query inside this session and returns a streaming Rows<T> cursor. */
  async query<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<Rows<T>> {
    if (opts.format && opts.format !== Format.TSVWithNamesAndTypes) {
      throw new Error(
        `coordinatordb: query() requires ${Format.TSVWithNamesAndTypes} (got format=${JSON.stringify(opts.format)}); use exportStream() for other formats`
      );
    }
    const { resp, release } = await this.executeRaw(sql, Format.TSVWithNamesAndTypes, opts, true);
    const rows = await Rows.create<T>(resp.body, resp.contentType, {
      rawStrings: opts.rawStrings,
      onClose: release,
    });
    this.activeCloser = () => rows.close();
    return rows;
  }

  /** Executes a query and returns all rows as an array. */
  async queryAll<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<T[]> {
    const rows = await this.query<T>(sql, opts);
    return rows.toArray();
  }

  /** Executes a query expecting exactly one row (throws NO_ROWS / TOO_MANY_ROWS otherwise). */
  async queryOne<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<T> {
    const rows = await this.query<T>(sql, opts);
    return rows.one();
  }

  /** Executes a query expecting zero or one row (returns null on zero rows). */
  async queryMaybeOne<T = Record<string, unknown>>(
    sql: string,
    opts: QueryOptions = {}
  ): Promise<T | null> {
    const rows = await this.query<T>(sql, opts);
    return rows.maybeOne();
  }

  /** Executes a single-column single-row scalar query (e.g. SELECT count() FROM tbl). */
  async queryScalar<S = unknown>(sql: string, opts: QueryOptions = {}): Promise<S> {
    const rows = await this.query(sql, opts);
    return rows.scalar<S>();
  }

  /** Exports query results in any of the 22 CoordinatorDB formats as a ReadableStream<Uint8Array>. */
  async exportStream(
    sql: string,
    format: FormatName,
    opts: QueryOptions = {}
  ): Promise<ReadableStream<Uint8Array>> {
    if (!format) {
      throw new Error("coordinatordb: exportStream requires a non-empty format");
    }
    const { resp, release } = await this.executeRaw(sql, format, opts, true);
    const stream = wrapSessionStream(resp.body, release);
    this.activeCloser = () => stream.cancel().catch(() => {});
    return stream;
  }

  /** Exports query results in any CoordinatorDB format and collects the bytes into a Uint8Array. */
  async exportBytes(
    sql: string,
    format: FormatName,
    opts: QueryOptions = {}
  ): Promise<Uint8Array> {
    const stream = await this.exportStream(sql, format, opts);
    return collectWebStream(stream);
  }

  /** Streams pre-formatted rows (JSONLines, Parquet, CSV, etc.) into CoordinatorDB inside this session. */
  async insertStream(
    insertSQL: string,
    format: FormatName,
    body: InsertBodyInput,
    opts: QueryOptions = {}
  ): Promise<void> {
    if (!format) {
      throw new Error("coordinatordb: insertStream requires a non-empty format");
    }
    const effectiveRO = opts.readOnly ?? this.readOnly;
    if (effectiveRO) {
      throw new CoordinatorError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot execute INSERT on a read-only session",
        httpStatus: 403,
      });
    }
    let prefix = stripTrailingSemicolons(insertSQL).trim();
    if (!hasTrailingFormatClause(prefix)) {
      prefix = `${prefix} FORMAT ${format}`;
    }
    await this.submitInsert({
      database: opts.database ?? "",
      query: prefix,
      params: formatParamsRecord(opts.params),
      headers: opts.headers,
      body,
      timeoutMs: opts.timeoutMs ?? 0,
      signal: opts.signal,
    });
  }

  /** Starts a streaming batch insert participating in this session (and any active transaction). */
  prepareBatch(insertSQL: string, opts: BatchOptions = {}): Batch {
    if (this.closed || this.host.isClosed) {
      throw createClosedError("Session");
    }
    if (this.readOnly) {
      throw new CoordinatorError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot prepare batch INSERT on a read-only session",
        httpStatus: 403,
      });
    }
    return new Batch(
      {
        defaultDatabase: "",
        submitInsert: (req) => this.submitInsert(req),
      },
      insertSQL,
      opts
    );
  }

  /** Starts an interactive MVCC transaction on this session (keeps session open after commit/rollback). */
  async beginTx(opts: TxOptions = {}): Promise<Tx> {
    const readOnly = opts.readOnly ?? this.readOnly;
    return startTxOnSession(this, false, readOnly, opts);
  }

  /** Runs fn inside an interactive MVCC transaction on this session (supports maxRetries on conflict). */
  async tx<R>(fn: (tx: Tx) => Promise<R>, opts: TxOptions = {}): Promise<R> {
    return runTxWithRetries(opts, () => this.beginTx(opts), fn);
  }

  /** Explicitly closes the server-side HTTP session (POST /?session_id=...&session_close=1). */
  async close(signal?: AbortSignal): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const wasEstablished = this.established;
    const closer = this.activeCloser;
    this.activeCloser = null;
    this.inTx = false;
    this.activeStream = false;
    if (closer) {
      await closer().catch(() => {});
    }
    if (!wasEstablished || this.host.isClosed) {
      return;
    }
    await this.host.transport.closeSession(this.id, signal, this.headers);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  /** @internal */
  private async executeRaw(
    sql: string,
    fixedFormat: FormatName | "",
    opts: QueryOptions,
    lockFormat: boolean
  ): Promise<{ resp: ExecuteResponse; release: () => void }> {
    if (this.closed || this.host.isClosed) {
      throw createClosedError("Session");
    }
    if (this.activeStream) {
      throw createSessionBusyError();
    }

    const boundSQL = bindPositional(sql, opts.args);
    const fmt = lockFormat ? fixedFormat : opts.format ?? fixedFormat;
    const preparedSQL = prepareForFormat(boundSQL, fmt);
    const params = formatParamsRecord(opts.params);

    const sessionCheck = this.established;
    const db = opts.database || (!sessionCheck ? this.initialDB : "");
    const effectiveRO = opts.readOnly ?? this.readOnly;
    // Enforce read-only mode via HTTP GET on read-only sessions (Tx explicitly
    // passes readOnly: false for BEGIN READ ONLY / COMMIT / ROLLBACK / SAVEPOINT).
    const useGet = effectiveRO;

    const req: ExecuteRequest = {
      database: db,
      sql: preparedSQL,
      params,
      headers: mergeHeaders(this.headers, opts.headers),
      session: {
        id: this.id,
        timeoutSec: this.timeoutSec,
        check: sessionCheck,
      },
      readOnly: useGet,
      timeoutMs: opts.timeoutMs ?? 0,
      signal: opts.signal,
    };

    this.activeStream = true;
    let released = false;
    const release = (): void => {
      if (!released) {
        released = true;
        this.activeStream = false;
        this.activeCloser = null;
      }
    };

    let resp: ExecuteResponse;
    try {
      resp = await this.host.transport.execute(req);
    } catch (err) {
      release();
      if (err instanceof CoordinatorError && err.inTransaction !== undefined) {
        this.established = true;
        this.inTx = err.inTransaction;
      }
      throw err;
    }

    this.established = true;
    if (resp.inTransaction !== undefined) {
      this.inTx = resp.inTransaction;
    }

    return { resp, release };
  }

  /** @internal */
  async submitInsert(req: InsertRequest): Promise<void> {
    if (this.closed || this.host.isClosed) {
      throw createClosedError("Session");
    }
    if (this.activeStream) {
      throw createSessionBusyError();
    }

    const sessionCheck = this.established;
    const db = req.database || (!sessionCheck ? this.initialDB : "");
    const wrapped: InsertRequest = {
      ...req,
      database: db,
      headers: mergeHeaders(this.headers, req.headers),
      session: {
        id: this.id,
        timeoutSec: this.timeoutSec,
        check: sessionCheck,
      },
    };

    this.activeStream = true;
    try {
      await this.host.transport.insert(wrapped);
    } catch (err) {
      if (err instanceof CoordinatorError && err.inTransaction !== undefined) {
        this.established = true;
        this.inTx = err.inTransaction;
      }
      throw err;
    } finally {
      this.activeStream = false;
    }
    this.established = true;
  }
}

export function formatParamsRecord(
  params?: Readonly<Record<string, unknown>>
): Record<string, string> | undefined {
  if (!params) return undefined;
  const keys = Object.keys(params);
  if (keys.length === 0) return undefined;
  const out: Record<string, string> = {};
  for (const k of keys) {
    if (!k.trim()) {
      throw new Error("coordinatordb: named parameter key cannot be empty");
    }
    out[k] = formatHTTPParam(params[k]);
  }
  return out;
}

export function mergeHeaders(
  base?: Readonly<Record<string, string>>,
  override?: Readonly<Record<string, string>>
): Record<string, string> | undefined {
  if (!base && !override) return undefined;
  if (!base) return override ? { ...override } : undefined;
  if (!override) return { ...base };
  return { ...base, ...override };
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

function wrapSessionStream(
  inner: ReadableStream<Uint8Array>,
  release: () => void
): ReadableStream<Uint8Array> {
  const reader = inner.getReader();
  let released = false;
  const done = (): void => {
    if (!released) {
      released = true;
      release();
    }
  };
  return new ReadableStream<Uint8Array>(
    {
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
    },
    { highWaterMark: 0 }
  );
}
