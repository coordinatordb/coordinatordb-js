import { Batch } from "./batch.js";
import {
  CoordinatorError,
  ErrorCode,
  PermissionError,
  createClosedError,
  createInvalidConfigError,
  createSessionBusyError,
} from "./errors.js";
import {
  executeInsert,
  resolveParamsAndOptions,
  type Executor,
  type ExportResultFactory,
  type InsertData,
  type InsertOptions,
  type QueryParams,
  type RequestOptions,
} from "./executor.js";
import { Format, type FormatName } from "./formats.js";
import type {
  BatchOptions,
  NormalizedConfig,
  SessionOptions,
  TxOptions,
} from "./options.js";
import {
  ExecResult,
  ExportResult,
  InsertResult,
  drainWebStream,
  type ResponseMeta,
} from "./results.js";
import { QueryResult } from "./rows.js";
import {
  bindPositional,
  formatHTTPParam,
  formatSQLLiteral,
  prepareForFormat,
  quoteIdentifier,
  stripTrailingSemicolons,
} from "./sql.js";
import {
  mergeHeadersCaseInsensitive,
  nowMs,
  type ExecuteRequest,
  type ExecuteResponse,
  type InsertRequest,
  type InsertResponse,
} from "./transport.js";
import { runTxWithRetries, startTxOnSession, type Tx } from "./tx.js";
import { generateRandomUUID } from "./types.js";

const SESSION_ID_RE = /^[A-Za-z0-9._-]{1,128}$/;

export interface SessionHost<TExport extends ExportResult = ExportResult> {
  readonly config: NormalizedConfig;
  readonly isClosed: boolean;
  readonly createExportResult: ExportResultFactory<TExport>;
  dispatchExecute(req: ExecuteRequest): Promise<ExecuteResponse>;
  dispatchInsert(req: InsertRequest): Promise<InsertResponse>;
  dispatchCloseSession(
    sessionID: string,
    signal?: AbortSignal,
    headers?: Readonly<Record<string, string>>
  ): Promise<void>;
}

/**
 * Stateful server-side CoordinatorDB HTTP session backed by session_id,
 * session_timeout, session_check, session_close, and X-CoordinatorDB-In-Transaction.
 *
 * Implements the unified 5-method Executor interface (`query`, `exec`, `insert`,
 * `batch`, `export`) plus nested transactions (`transaction`, `beginTransaction`)
 * and session-state helpers (`useDatabase`, `set`, `prepare`, `executePrepared`,
 * `deallocate`, `close`).
 */
export class Session<TExport extends ExportResult = ExportResult> implements Executor<TExport> {
  readonly id: string;

  private readonly host: SessionHost<TExport>;
  private readonly timeoutSec: number;
  private readonly initialDB: string;
  private readonly readOnly: boolean;
  private readonly headers?: Readonly<Record<string, string>>;

  private established = false;
  private inTx = false;
  private activeStream = false;
  private activeCloser: (() => Promise<void>) | null = null;
  private closed = false;

  constructor(host: SessionHost<TExport>, opts: SessionOptions = {}) {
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

  /** Reports whether this session (or its underlying client) has been closed. */
  get isClosed(): boolean {
    return this.closed || this.host.isClosed;
  }

  /** Executes a result-producing SQL query and returns a lazy O(1)-memory QueryResult<T>. */
  async query<T = Record<string, unknown>>(
    sql: string,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<T>> {
    const { resp, release, resolvedOpts } = await this.executeRaw(
      sql,
      Format.TSVWithNamesAndTypes,
      params,
      options
    );
    const meta: ResponseMeta = {
      endpoint: resp.endpoint,
      durationMs: resp.durationMs,
      httpStatus: resp.statusCode,
      inTransaction: resp.inTransaction,
    };
    const result = await QueryResult.create<T>(resp.body, resp.contentType, {
      rawStrings: resolvedOpts.rawStrings ?? this.host.config.rawStrings,
      bigIntUInt64: resolvedOpts.bigIntUInt64,
      meta,
      onClose: release,
    });
    this.activeCloser = () => result.close();
    return result;
  }

  /** Executes a DDL/DML/control statement (draining body to surface mid-stream errors). */
  async exec(
    sql: string,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<ExecResult> {
    const startedAt = nowMs();
    const { resp, release } = await this.executeRaw(sql, "", params, options);
    try {
      await drainWebStream(resp.body);
      const durationMs = Math.max(resp.durationMs, nowMs() - startedAt);
      return new ExecResult({
        endpoint: resp.endpoint,
        durationMs,
        httpStatus: resp.statusCode,
        inTransaction: resp.inTransaction,
      });
    } finally {
      release();
    }
  }

  /** Inserts row arrays/iterables or raw formatted bytes/streams into table. */
  async insert(
    table: string,
    data: InsertData,
    options: InsertOptions = {}
  ): Promise<InsertResult> {
    if (this.isClosed) {
      throw createClosedError("Session");
    }
    const effectiveRO = options.readOnly ?? this.readOnly;
    if (effectiveRO) {
      throw new PermissionError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot execute INSERT on a read-only session",
        httpStatus: 403,
      });
    }
    return executeInsert(
      {
        defaultEndpoint: this.host.config.endpoints[0]?.baseURL ?? "",
        submitRaw: (queryPrefix, body, opts) =>
          this.submitInsertInternal({
            database: opts.database ?? "",
            query: queryPrefix,
            params: formatParamsRecord(opts.params),
            headers: opts.headers,
            body,
            timeoutMs:
              opts.timeoutMs !== undefined ? opts.timeoutMs : this.host.config.queryTimeoutMs,
            signal: opts.signal,
          }),
        createBatch: (target, batchOpts) => this.batch(target, batchOpts),
      },
      table,
      data,
      options
    );
  }

  /** Opens an O(1)-memory streaming Batch targeting a table name or INSERT INTO statement. */
  batch(target: string, opts: BatchOptions = {}): Batch {
    if (this.isClosed) {
      throw createClosedError("Session");
    }
    if (this.readOnly) {
      throw new PermissionError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot prepare batch INSERT on a read-only session",
        httpStatus: 403,
      });
    }
    return new Batch(
      {
        defaultDatabase: "",
        defaultEndpoint: this.host.config.endpoints[0]?.baseURL ?? "",
        defaultTimeoutMs: this.host.config.queryTimeoutMs,
        submitInsert: (req) => this.submitInsertInternal(req),
      },
      target,
      opts
    );
  }

  /** Streams arbitrary SQL output in any of the 23 CoordinatorDB formats without buffering. */
  async export(
    sql: string,
    format: FormatName,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<TExport> {
    if (!format) {
      throw createInvalidConfigError("export() requires a non-empty format");
    }
    const { resp, release } = await this.executeRaw(sql, format, params, options);
    const stream = wrapSessionStream(resp.body, release);
    const meta: ResponseMeta = {
      endpoint: resp.endpoint,
      durationMs: resp.durationMs,
      httpStatus: resp.statusCode,
      inTransaction: resp.inTransaction,
    };
    const result = this.host.createExportResult({
      body: stream,
      format,
      contentType: resp.contentType,
      meta,
      onClose: release,
    });
    this.activeCloser = () => result.close();
    return result;
  }

  /** Starts a manual interactive MVCC transaction borrowing this session. */
  async beginTransaction(opts: TxOptions = {}): Promise<Tx<TExport>> {
    if (this.isClosed) {
      throw createClosedError("Session");
    }
    const readOnly = opts.readOnly ?? this.readOnly;
    return startTxOnSession(this, false, readOnly, opts);
  }

  /**
   * Runs fn inside an interactive MVCC transaction borrowing this session,
   * committing on normal completion, rolling back on error, and optionally retrying
   * from BEGIN on TransactionConflictError when options.retries > 0.
   */
  transaction<R>(
    fn: (tx: Tx<TExport>) => Promise<R>,
    options: TxOptions = {}
  ): Promise<R> {
    if (this.isClosed) {
      return Promise.reject(createClosedError("Session"));
    }
    return runTxWithRetries(options, () => this.beginTransaction(options), fn);
  }

  /** Switches the session's active default database ("USE <quoted_db>"). */
  async useDatabase(db: string, options?: RequestOptions): Promise<ExecResult> {
    if (!db || !db.trim()) {
      throw createInvalidConfigError("database name cannot be empty");
    }
    return this.exec(`USE ${quoteIdentifier(db)}`, undefined, options);
  }

  /** Sets a session-scoped setting ("SET <quoted_setting> = <sql_literal>"). */
  async set(setting: string, value: unknown, options?: RequestOptions): Promise<ExecResult> {
    if (!setting || !setting.trim()) {
      throw createInvalidConfigError("setting name cannot be empty");
    }
    return this.exec(
      `SET ${quoteIdentifier(setting)} = ${formatSQLLiteral(value)}`,
      undefined,
      options
    );
  }

  /** Prepares a named server-side SQL statement ("PREPARE <quoted_name> AS <sql>"). */
  async prepare(name: string, sql: string, options?: RequestOptions): Promise<ExecResult> {
    if (!name || !name.trim()) {
      throw createInvalidConfigError("prepared statement name cannot be empty");
    }
    const cleanSQL = stripTrailingSemicolons(sql).trim();
    if (!cleanSQL) {
      throw createInvalidConfigError("prepared statement SQL cannot be empty");
    }
    return this.exec(`PREPARE ${quoteIdentifier(name)} AS ${cleanSQL}`, undefined, options);
  }

  /** Executes a named prepared statement ("EXECUTE <quoted_name>[(args...)]"). */
  async executePrepared<T = Record<string, unknown>>(
    name: string,
    args?: readonly unknown[],
    options?: RequestOptions
  ): Promise<QueryResult<T>> {
    if (!name || !name.trim()) {
      throw createInvalidConfigError("prepared statement name cannot be empty");
    }
    const argList =
      args && args.length > 0 ? `(${args.map((a) => formatSQLLiteral(a)).join(", ")})` : "";
    return this.query<T>(`EXECUTE ${quoteIdentifier(name)}${argList}`, undefined, options);
  }

  /** Deallocates a named prepared statement ("DEALLOCATE PREPARE <quoted_name>"). */
  async deallocate(name: string, options?: RequestOptions): Promise<ExecResult> {
    if (!name || !name.trim()) {
      throw createInvalidConfigError("prepared statement name cannot be empty");
    }
    return this.exec(`DEALLOCATE PREPARE ${quoteIdentifier(name)}`, undefined, options);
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
    await this.host.dispatchCloseSession(this.id, signal, this.headers);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  private async executeRaw(
    sql: string,
    fixedFormat: FormatName | "",
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<{ resp: ExecuteResponse; release: () => void; resolvedOpts: RequestOptions }> {
    if (this.isClosed) {
      throw createClosedError("Session");
    }
    if (this.activeStream) {
      throw createSessionBusyError();
    }

    const { args, namedParams, options: opts } = resolveParamsAndOptions(params, options);
    const boundSQL = bindPositional(sql, args);
    const preparedSQL = prepareForFormat(boundSQL, fixedFormat);
    const formattedParams = formatParamsRecord(namedParams);

    const sessionCheck = this.established;
    const db = opts.database || (!sessionCheck ? this.initialDB : "");
    const effectiveRO = opts.readOnly ?? this.readOnly;

    const req: ExecuteRequest = {
      database: db,
      sql: preparedSQL,
      params: formattedParams,
      headers: mergeHeadersCaseInsensitive(this.headers, opts.headers),
      session: {
        id: this.id,
        timeoutSec: this.timeoutSec,
        check: sessionCheck,
      },
      readOnly: effectiveRO,
      timeoutMs: opts.timeoutMs !== undefined ? opts.timeoutMs : this.host.config.queryTimeoutMs,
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
      resp = await this.host.dispatchExecute(req);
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

    return { resp, release, resolvedOpts: opts };
  }

  private async submitInsertInternal(req: InsertRequest): Promise<InsertResponse> {
    if (this.isClosed) {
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
      headers: mergeHeadersCaseInsensitive(this.headers, req.headers),
      timeoutMs: req.timeoutMs !== undefined ? req.timeoutMs : this.host.config.queryTimeoutMs,
      session: {
        id: this.id,
        timeoutSec: this.timeoutSec,
        check: sessionCheck,
      },
    };

    this.activeStream = true;
    let resp: InsertResponse;
    try {
      resp = await this.host.dispatchInsert(wrapped);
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
    if (resp.inTransaction !== undefined) {
      this.inTx = resp.inTransaction;
    }
    return resp;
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
      throw createInvalidConfigError("named parameter key cannot be empty");
    }
    out[k] = formatHTTPParam(params[k]);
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
