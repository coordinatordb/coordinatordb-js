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
import {
  formatSettingsRecord,
  validateQueryId,
  type BatchOptions,
  type NormalizedConfig,
  type SessionOptions,
  type TxOptions,
} from "./options.js";
import {
  ExecResult,
  ExportResult,
  InsertResult,
  drainWebStream,
  type ResponseMeta,
} from "./results.js";
import { QueryResult, createRowHydrator, type RowHydrator } from "./rows.js";
import {
  bindPositional,
  formatHTTPParam,
  formatSQLLiteral,
  prepareForFormat,
  quoteIdentifier,
  stripTrailingSemicolons,
} from "./sql.js";
import { resolveSqlInput, type SqlInput } from "./sql-builder.js";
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
 * Stateful server-side CoordinatorDB HTTP session backed by `session_id`,
 * `session_timeout`, `session_check`, `session_close`, and
 * `X-CoordinatorDB-In-Transaction`.
 *
 * Implements the unified 5-method {@link Executor} interface (`query`,
 * `queryAs`, `exec`, `insert`, `batch`, `export`) plus nested transactions
 * (`transaction`, `beginTransaction`) and session-state helpers (`useDatabase`,
 * `set`, `prepare`, `executePrepared`, `deallocate`, `close`).
 *
 * @example
 * ```ts
 * const total = await db.session(async (sess) => {
 *   await sess.set("max_query_time", 30);
 *   await sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)");
 *   await sess.insert("scratch", [[1], [2]]);
 *   return (await sess.query(sql`SELECT sum(id) FROM scratch`)).scalar<bigint>();
 * });
 * ```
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

  /**
   * Executes a result-producing SQL query inside this session and returns a lazy
   * O(1)-memory {@link QueryResult}.
   *
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a streaming {@link QueryResult}.
   * @example
   * ```ts
   * const rows = await (await sess.query(sql`SELECT * FROM scratch WHERE id > ${0}`)).all();
   * ```
   */
  async query<T = Record<string, unknown>>(
    sql: SqlInput,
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
      queryId: resp.queryId,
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

  /**
   * Executes a result-producing SQL query inside this session and hydrates every
   * row via an ES class constructor or mapper function in O(1) streaming memory.
   *
   * @param ctorOrMapper - ES class constructor (`new Ctor(row)`) or mapper function (`(row) => U`).
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a hydrated streaming {@link QueryResult}.
   * @example
   * ```ts
   * const ids = await (await sess.queryAs((r) => Number(r.id), sql`SELECT id FROM scratch`)).all();
   * ```
   */
  async queryAs<U>(
    ctorOrMapper: RowHydrator<U>,
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<U>> {
    const hydrator = createRowHydrator<U>(ctorOrMapper);
    const res = await this.query(sql, params, options);
    return res.map<U>(hydrator);
  }

  /**
   * Executes a DDL, DML, or control statement inside this session (draining the
   * body to surface mid-stream errors).
   *
   * @param sql - SQL statement string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult}.
   * @example
   * ```ts
   * await sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)");
   * ```
   */
  async exec(
    sql: SqlInput,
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
        queryId: resp.queryId,
      });
    } finally {
      release();
    }
  }

  /**
   * Inserts row arrays/iterables or raw formatted bytes/streams into a table
   * inside this session.
   *
   * @param table - Target table name (quoted automatically).
   * @param data - Row iterable/async-iterable or raw bytes/string/`ReadableStream`.
   * @param options - Optional columns, format, `batchSize`, settings, and overrides.
   * @returns Promise resolving to {@link InsertResult}.
   * @example
   * ```ts
   * await sess.insert("scratch", [[1], [2]]);
   * ```
   */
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
            settings: formatSettingsRecord(opts.settings),
            headers: opts.headers,
            queryId: opts.queryId !== undefined ? validateQueryId(opts.queryId) : undefined,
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

  /**
   * Opens an O(1)-memory streaming {@link Batch} targeting a table name or
   * explicit `INSERT INTO` statement inside this session.
   *
   * @param target - Table name or `INSERT INTO ...` prefix.
   * @param opts - Optional columns, `batchSize`, format, settings, and signal.
   * @returns A new streaming {@link Batch} builder.
   * @example
   * ```ts
   * const batch = sess.batch("scratch", { batchSize: 1_000 });
   * await batch.append(1);
   * await batch.send();
   * ```
   */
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

  /**
   * Streams arbitrary SQL output in any of the 23 CoordinatorDB formats inside
   * this session without buffering.
   *
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param format - Target output format (e.g. `Format.JSONLines`, `Format.Parquet`).
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a streaming {@link ExportResult}.
   * @example
   * ```ts
   * const exp = await sess.export(sql`SELECT * FROM scratch`, Format.JSONLines);
   * const data = await exp.bytes();
   * ```
   */
  async export(
    sql: SqlInput,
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
      queryId: resp.queryId,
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

  /**
   * Starts a manual interactive MVCC transaction borrowing this session
   * (does not close the session on `commit()` or `rollback()`).
   *
   * @param opts - Optional transaction options (`readOnly`, `isolation`, `timeoutMs`, `headers`).
   * @returns Promise resolving to an active {@link Tx}.
   * @example
   * ```ts
   * const tx = await sess.beginTransaction();
   * await tx.insert("events", [[1, "click"]]);
   * await tx.commit();
   * ```
   */
  async beginTransaction(opts: TxOptions = {}): Promise<Tx<TExport>> {
    if (this.isClosed) {
      throw createClosedError("Session");
    }
    const readOnly = opts.readOnly ?? this.readOnly;
    return startTxOnSession(this, false, readOnly, opts);
  }

  /**
   * Runs `fn` inside an interactive MVCC transaction borrowing this session,
   * committing on normal completion, rolling back on error, and optionally
   * retrying from `BEGIN` on `TransactionConflictError` when `options.retries > 0`.
   *
   * @param fn - Async callback receiving the active {@link Tx}.
   * @param options - Optional transaction settings and retry policy.
   * @returns Promise resolving to the value returned by `fn`.
   * @example
   * ```ts
   * await sess.transaction(async (tx) => {
   *   await tx.insert("events", [[42, "session_tx"]]);
   * });
   * ```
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

  /**
   * Switches the session's active default database (`USE <quoted_db>`).
   *
   * @param db - Target database name.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult}.
   * @example
   * ```ts
   * await sess.useDatabase("analytics");
   * ```
   */
  async useDatabase(db: string, options?: RequestOptions): Promise<ExecResult> {
    if (!db || !db.trim()) {
      throw createInvalidConfigError("database name cannot be empty");
    }
    return this.exec(`USE ${quoteIdentifier(db)}`, undefined, options);
  }

  /**
   * Sets a session-scoped CoordinatorDB setting (`SET <quoted_setting> = <sql_literal>`).
   *
   * @param setting - Setting name.
   * @param value - Value formatted as a CoordinatorDB SQL literal.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult}.
   * @example
   * ```ts
   * await sess.set("max_query_time", 30);
   * ```
   */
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

  /**
   * Prepares a named server-side SQL statement (`PREPARE <quoted_name> AS <sql>`).
   *
   * @param name - Prepared statement name.
   * @param sql - SQL query string or {@link SqlFragment} with `$1`, `$2`, ... placeholders.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult}.
   * @example
   * ```ts
   * await sess.prepare("add_nums", "SELECT $1 + $2 AS total");
   * ```
   */
  async prepare(name: string, sql: SqlInput, options?: RequestOptions): Promise<ExecResult> {
    if (!name || !name.trim()) {
      throw createInvalidConfigError("prepared statement name cannot be empty");
    }
    const cleanSQL = stripTrailingSemicolons(resolveSqlInput(sql)).trim();
    if (!cleanSQL) {
      throw createInvalidConfigError("prepared statement SQL cannot be empty");
    }
    return this.exec(`PREPARE ${quoteIdentifier(name)} AS ${cleanSQL}`, undefined, options);
  }

  /**
   * Executes a previously prepared server-side statement (`EXECUTE <quoted_name>[(args...)]`).
   *
   * @param name - Prepared statement name.
   * @param args - Optional positional arguments bound to `$1`, `$2`, ...
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a streaming {@link QueryResult}.
   * @example
   * ```ts
   * const total = await (await sess.executePrepared("add_nums", [19, 23])).scalar<number>();
   * ```
   */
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

  /**
   * Deallocates a named prepared statement (`DEALLOCATE PREPARE <quoted_name>`).
   *
   * @param name - Prepared statement name.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult}.
   * @example
   * ```ts
   * await sess.deallocate("add_nums");
   * ```
   */
  async deallocate(name: string, options?: RequestOptions): Promise<ExecResult> {
    if (!name || !name.trim()) {
      throw createInvalidConfigError("prepared statement name cannot be empty");
    }
    return this.exec(`DEALLOCATE PREPARE ${quoteIdentifier(name)}`, undefined, options);
  }

  /**
   * Explicitly closes the server-side HTTP session (`POST /?session_id=...&session_close=1`).
   * Safe to call multiple times.
   *
   * @param signal - Optional `AbortSignal` for the close request.
   * @returns Promise resolving once the session is closed.
   * @example
   * ```ts
   * await sess.close();
   * ```
   */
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
    sql: SqlInput,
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

    const sqlText = resolveSqlInput(sql);
    const { args, namedParams, options: opts } = resolveParamsAndOptions(params, options);
    const boundSQL = bindPositional(sqlText, args);
    const preparedSQL = prepareForFormat(boundSQL, fixedFormat);
    const formattedParams = formatParamsRecord(namedParams);

    const sessionCheck = this.established;
    const db = opts.database || (!sessionCheck ? this.initialDB : "");
    const effectiveRO = opts.readOnly ?? this.readOnly;

    const req: ExecuteRequest = {
      database: db,
      sql: preparedSQL,
      params: formattedParams,
      settings: formatSettingsRecord(opts.settings),
      headers: mergeHeadersCaseInsensitive(this.headers, opts.headers),
      session: {
        id: this.id,
        timeoutSec: this.timeoutSec,
        check: sessionCheck,
      },
      readOnly: effectiveRO,
      queryId: opts.queryId !== undefined ? validateQueryId(opts.queryId) : undefined,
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
