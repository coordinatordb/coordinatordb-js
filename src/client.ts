import { Batch } from "./batch.js";
import {
  ConnectionError,
  CoordinatorError,
  ErrorCode,
  PermissionError,
  createClosedError,
  createInvalidConfigError,
} from "./errors.js";
import {
  defaultExportResultFactory,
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
  runAfterResponseHooks,
  runBeforeRequestHooks,
  runErrorHooks,
  sanitizeHeadersForHook,
  type BeforeRequestEvent,
  type ClientHooks,
} from "./hooks.js";
import {
  formatSettingValue,
  formatSettingsRecord,
  normalizeOptions,
  parseDSN,
  validateQueryId,
  validateSettingName,
  type BatchOptions,
  type ClientOptions,
  type NormalizedConfig,
  type SessionOptions,
  type SettingValue,
  type TxOptions,
} from "./options.js";
import {
  ExecResult,
  ExportResult,
  InsertResult,
  drainWebStream,
  type ResponseMeta,
} from "./results.js";
import { createRetryTransport } from "./retry.js";
import { QueryResult, createRowHydrator, type RowHydrator } from "./rows.js";
import { Session, formatParamsRecord, type SessionHost } from "./session.js";
import { bindPositional, prepareForFormat } from "./sql.js";
import { resolveSqlInput, type SqlInput } from "./sql-builder.js";
import {
  mergeHeadersCaseInsensitive,
  nowMs,
  type ExecuteRequest,
  type ExecuteResponse,
  type InsertRequest,
  type InsertResponse,
  type PingResult,
  type Transport,
} from "./transport.js";
import { FetchTransport } from "./transport-fetch.js";
import { runTxWithRetries, startTxOnSession, type Tx } from "./tx.js";

export type TransportFactory = (cfg: NormalizedConfig) => Transport;

interface SharedRootState {
  closed: boolean;
}

const CLONE_INIT_TAG = Symbol("coordinatordb.cloneInit");

interface InternalCloneInit<TExport extends ExportResult> {
  readonly [CLONE_INIT_TAG]: true;
  readonly config: NormalizedConfig;
  readonly transport: Transport;
  readonly rootState: SharedRootState;
  readonly hooks: readonly ClientHooks[];
  readonly createExportResult: ExportResultFactory<TExport>;
}

/**
 * Concurrency-safe CoordinatorDB Client with Immutable Scoped Clones (`with*`)
 * and short direct methods: unified {@link Executor} (`query`, `queryAs`,
 * `exec`, `insert`, `batch`, `export`), scoped `session()`/`transaction()`,
 * health (`ping`, `version`), shared transport pool with non-owning `close()`
 * on clones, and lifecycle observability hooks.
 *
 * @example
 * ```ts
 * import { connect, sql } from "@coordinatordb/client";
 *
 * const db = connect("coordinatordb://127.0.0.1:24702/default");
 * const analytics = db.withDatabase("analytics").withReadOnly().withTimeout(5_000);
 * try {
 *   const rows = await (await analytics.query(sql`SELECT id FROM events LIMIT ${5}`)).all();
 *   console.log(rows);
 * } finally {
 *   await db.close();
 * }
 * ```
 */
export class Client<TExport extends ExportResult = ExportResult> implements Executor<TExport> {
  readonly config: NormalizedConfig;
  readonly transport: Transport;

  private readonly rootState: SharedRootState;
  private readonly ownsTransport: boolean;
  private readonly hooks: readonly ClientHooks[];
  private readonly createExportResult: ExportResultFactory<TExport>;
  private closed = false;

  constructor(
    options: ClientOptions = {},
    defaultTransportFactory?: TransportFactory,
    exportResultFactory?: ExportResultFactory<TExport>
  ) {
    if (isInternalCloneInit<TExport>(options)) {
      this.config = options.config;
      this.transport = options.transport;
      this.rootState = options.rootState;
      this.ownsTransport = false;
      this.hooks = options.hooks;
      this.createExportResult = options.createExportResult;
    } else {
      const opts = options ?? {};
      this.config = normalizeOptions(opts);
      const factory = defaultTransportFactory ?? ((cfg) => new FetchTransport(cfg));
      let tr = opts.transport ?? factory(this.config);
      if (opts.retry && opts.retry.maxRetries > 0) {
        tr = createRetryTransport(tr, opts.retry);
      }
      if (opts.wrapTransport) {
        tr = opts.wrapTransport(tr);
      }
      this.transport = tr;
      this.rootState = { closed: false };
      this.ownsTransport = true;
      this.hooks = normalizeHooks(opts.hooks);
      this.createExportResult =
        exportResultFactory ??
        (defaultExportResultFactory as unknown as ExportResultFactory<TExport>);
    }
  }

  /**
   * Connects to CoordinatorDB from a canonical DSN string or structured {@link ClientOptions}.
   * (The Web/Edge build uses `FetchTransport`; the Node.js entrypoint overrides this to use `NodeHttpTransport`.)
   *
   * @param optionsOrDsn - Canonical CoordinatorDB DSN URL or structured {@link ClientOptions}.
   * @returns A new {@link Client} instance.
   * @example
   * ```ts
   * const db = Client.connect("coordinatordb://127.0.0.1:24702/default");
   * await db.ping();
   * await db.close();
   * ```
   */
  static connect(optionsOrDsn?: ClientOptions | string): Client {
    const opts = typeof optionsOrDsn === "string" ? parseDSN(optionsOrDsn) : (optionsOrDsn ?? {});
    return new Client(opts, (cfg) => new FetchTransport(cfg));
  }

  /** Reports whether this client (or its root transport owner) has been closed. */
  get isClosed(): boolean {
    return this.closed || this.rootState.closed;
  }

  /**
   * Releases idle pooled connections when called on the root `Client`.
   * On scoped clones created via `with*()`, marks only the clone closed without
   * tearing down the shared underlying transport pool.
   *
   * @returns Promise resolving when the transport pool (on root) is closed.
   * @example
   * ```ts
   * const scoped = db.withReadOnly();
   * await scoped.close(); // leaves db's connection pool open
   * await db.close();     // closes the shared pool
   * ```
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.ownsTransport && !this.rootState.closed) {
      this.rootState.closed = true;
      await this.transport.close();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  /**
   * Returns an immutable scoped clone targeting a different default database
   * while sharing the same underlying connection pool.
   *
   * @param database - Non-empty target database name.
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const analytics = db.withDatabase("analytics");
   * const count = await (await analytics.query("SELECT count() FROM events")).scalar<bigint>();
   * ```
   */
  withDatabase(database: string): this {
    this.assertOpen();
    const trimmed = database.trim();
    if (!trimmed) {
      throw createInvalidConfigError("database cannot be empty");
    }
    return this.cloneWith({
      config: { ...this.config, database: trimmed },
    });
  }

  /**
   * Returns an immutable scoped clone with read-only mode enabled or disabled.
   * Read-only queries use HTTP `GET` and transactions start with `BEGIN READ ONLY`.
   *
   * @param readOnly - Whether to enforce read-only execution (defaults to `true`).
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const ro = db.withReadOnly();
   * const rows = await (await ro.query("SELECT * FROM events LIMIT 10")).all();
   * ```
   */
  withReadOnly(readOnly = true): this {
    this.assertOpen();
    return this.cloneWith({
      config: { ...this.config, readOnly: Boolean(readOnly) },
    });
  }

  /**
   * Returns an immutable scoped clone with an overridden default per-request timeout.
   *
   * @param timeoutMs - Per-request timeout in milliseconds (`0` disables timeout).
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const fast = db.withTimeout(3_000);
   * await fast.query("SELECT count() FROM events");
   * ```
   */
  withTimeout(timeoutMs: number): this {
    this.assertOpen();
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw createInvalidConfigError(`timeoutMs must be >= 0 (got ${timeoutMs})`);
    }
    return this.cloneWith({
      config: { ...this.config, queryTimeoutMs: timeoutMs },
    });
  }

  /**
   * Returns an immutable scoped clone with custom HTTP headers merged case-insensitively.
   *
   * @param headers - Map of HTTP header names to values.
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const traced = db.withHeaders({ "X-Trace-Id": "abc-123" });
   * ```
   */
  withHeaders(headers: Readonly<Record<string, string>>): this {
    this.assertOpen();
    return this.cloneWith({
      config: {
        ...this.config,
        headers: mergeHeadersCaseInsensitive(this.config.headers, headers),
      },
    });
  }

  /**
   * Returns an immutable scoped clone with a single custom HTTP header set or overridden.
   *
   * @param name - Non-empty HTTP header name.
   * @param value - Header value.
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const traced = db.withHeader("X-Request-Id", "req-42");
   * ```
   */
  withHeader(name: string, value: string): this {
    this.assertOpen();
    const trimmed = name.trim();
    if (!trimmed) {
      throw createInvalidConfigError("header name cannot be empty");
    }
    return this.withHeaders({ [trimmed]: value });
  }

  /**
   * Returns an immutable scoped clone with a single CoordinatorDB per-query
   * engine setting set or overridden.
   *
   * @param name - CoordinatorDB setting name (e.g. `"max_workers"`).
   * @param value - Setting value (`string | number | boolean | bigint`).
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const tuned = db.withSetting("max_workers", 4);
   * ```
   */
  withSetting(name: string, value: SettingValue): this {
    this.assertOpen();
    const validName = validateSettingName(name);
    const formatted = formatSettingValue(validName, value);
    return this.cloneWith({
      config: {
        ...this.config,
        settings: {
          ...this.config.settings,
          [validName]: formatted,
        },
      },
    });
  }

  /**
   * Returns an immutable scoped clone with CoordinatorDB per-query engine settings merged.
   *
   * @param settings - Record of setting names to values.
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const tuned = db.withSettings({ max_workers: 4, max_query_time: 30 });
   * ```
   */
  withSettings(settings: Readonly<Record<string, SettingValue>>): this {
    this.assertOpen();
    const formatted = formatSettingsRecord(settings);
    return this.cloneWith({
      config: {
        ...this.config,
        settings: {
          ...this.config.settings,
          ...(formatted ?? {}),
        },
      },
    });
  }

  /**
   * Returns an immutable scoped clone toggling HTTP response gzip compression
   * (`Accept-Encoding: gzip` + O(1) streaming gunzip).
   *
   * @param enabled - Whether to enable gzip response compression (defaults to `true`).
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const compressed = db.withCompression(true);
   * ```
   */
  withCompression(enabled = true): this {
    this.assertOpen();
    return this.cloneWith({
      config: { ...this.config, compression: Boolean(enabled) },
    });
  }

  /**
   * Returns an immutable scoped clone attaching an `X-CoordinatorDB-Query-Id`
   * correlation header to all requests.
   *
   * @param queryId - Non-empty correlation ID without CR, LF, or NUL characters.
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const tracked = db.withQueryId("report-2026-12");
   * const res = await tracked.query("SELECT count() FROM events");
   * console.log(res.meta().queryId);
   * ```
   */
  withQueryId(queryId: string): this {
    this.assertOpen();
    const valid = validateQueryId(queryId);
    return this.cloneWith({
      config: { ...this.config, queryId: valid },
    });
  }

  /**
   * Returns an immutable scoped clone with additional lifecycle observability
   * hooks appended.
   *
   * @param hooks - Lifecycle callbacks (`onBeforeRequest`, `onAfterResponse`, `onError`).
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const logged = db.withHook({
   *   onAfterResponse: (ev) => console.log(ev.method, ev.httpStatus, `${ev.durationMs}ms`),
   * });
   * ```
   */
  withHook(hooks: ClientHooks): this {
    this.assertOpen();
    return this.cloneWith({
      hooks: [...this.hooks, hooks],
    });
  }

  /**
   * Returns an immutable scoped clone toggling lossless `Uint8Array` decoding
   * for `String` / `FixedString` columns.
   *
   * @param rawStrings - Whether to return raw `Uint8Array` bytes (defaults to `true`).
   * @returns A new scoped `Client` clone.
   * @example
   * ```ts
   * const blob = await (await db.withRawStrings().query("SELECT payload FROM blobs LIMIT 1")).scalar<Uint8Array>();
   * ```
   */
  withRawStrings(rawStrings = true): this {
    this.assertOpen();
    return this.cloneWith({
      config: { ...this.config, rawStrings: Boolean(rawStrings) },
    });
  }

  /**
   * Verifies server reachability and (when credentials are configured) authentication.
   *
   * @param signal - Optional `AbortSignal` for cancellation.
   * @returns Promise resolving to {@link PingResult} (`ok`, `message`, `latencyMs`, `endpoint`).
   * @example
   * ```ts
   * const ping = await db.ping();
   * console.log(ping.ok, ping.endpoint, `${ping.latencyMs.toFixed(1)}ms`);
   * ```
   */
  async ping(signal?: AbortSignal): Promise<PingResult> {
    this.assertOpen();
    const defaultEndpoint = this.config.endpoints[0]?.baseURL ?? "";
    const mergedHeaders = this.effectiveHeaders(
      this.config.queryId ? { "X-CoordinatorDB-Query-Id": this.config.queryId } : undefined
    );
    const hasAuth =
      Boolean(this.config.username || this.config.password) ||
      hasHeaderCaseInsensitive(mergedHeaders, "authorization");
    const beforeEvent: BeforeRequestEvent = {
      method: "GET",
      endpoint: defaultEndpoint,
      path: hasAuth ? "/" : "/ping",
      database: this.config.database,
      readOnly: true,
      queryId: this.config.queryId,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      const result = await this.transport.ping(signal, {
        headers: mergedHeaders,
        timeoutMs: this.config.queryTimeoutMs > 0 ? this.config.queryTimeoutMs : undefined,
      });
      await runAfterResponseHooks(this.hooks, {
        ...beforeEvent,
        endpoint: result.endpoint,
        httpStatus: 200,
        durationMs: result.latencyMs,
      });
      return result;
    } catch (err) {
      await runErrorHooks(this.hooks, {
        ...beforeEvent,
        endpoint: extractErrorEndpoint(err, defaultEndpoint),
        error: err,
        httpStatus: extractErrorStatus(err),
        durationMs: Math.max(0, nowMs() - startedAt),
      });
      throw err;
    }
  }

  /**
   * Returns the running CoordinatorDB server version string (`SELECT version()`).
   *
   * @param signal - Optional `AbortSignal` for cancellation.
   * @returns Promise resolving to the server version string.
   * @example
   * ```ts
   * const version = await db.version();
   * console.log("Server version:", version);
   * ```
   */
  async version(signal?: AbortSignal): Promise<string> {
    const res = await this.query("SELECT version()", undefined, {
      readOnly: true,
      signal,
    });
    return res.scalar<string>();
  }

  /**
   * Executes a result-producing SQL query and returns a lazy O(1)-memory {@link QueryResult}.
   *
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a streaming {@link QueryResult}.
   * @example
   * ```ts
   * const rows = await (
   *   await db.query<{ id: bigint; kind: string }>(
   *     sql`SELECT id, kind FROM events WHERE kind = ${"purchase"} ORDER BY id`
   *   )
   * ).all();
   * ```
   */
  async query<T = Record<string, unknown>>(
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<T>> {
    this.assertOpen();
    const { options: resolvedOpts } = resolveParamsAndOptions(params, options);
    const req = this.buildExecRequest(sql, Format.TSVWithNamesAndTypes, params, options);
    const resp = await this.dispatchExecute(req);
    const meta: ResponseMeta = {
      endpoint: resp.endpoint,
      durationMs: resp.durationMs,
      httpStatus: resp.statusCode,
      inTransaction: resp.inTransaction,
      queryId: resp.queryId,
    };
    return QueryResult.create<T>(resp.body, resp.contentType, {
      rawStrings: resolvedOpts.rawStrings ?? this.config.rawStrings,
      bigIntUInt64: resolvedOpts.bigIntUInt64,
      meta,
    });
  }

  /**
   * Executes a result-producing SQL query and hydrates every row via an ES class
   * constructor or mapper function in O(1) streaming memory.
   *
   * @param ctorOrMapper - ES class constructor (`new Ctor(row)`) or mapper function (`(row) => U`).
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a hydrated streaming {@link QueryResult}.
   * @example
   * ```ts
   * class EventDto {
   *   constructor(public readonly row: { id: bigint; kind: string }) {}
   * }
   * const events = await (
   *   await db.queryAs(EventDto, sql`SELECT id, kind FROM events ORDER BY id`)
   * ).all();
   * ```
   */
  async queryAs<U>(
    ctorOrMapper: RowHydrator<U>,
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<U>> {
    this.assertOpen();
    const hydrator = createRowHydrator<U>(ctorOrMapper);
    const res = await this.query(sql, params, options);
    return res.map<U>(hydrator);
  }

  /**
   * Executes a DDL, DML, or control SQL statement (draining the body to surface
   * mid-stream errors).
   *
   * @param sql - SQL statement string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult}.
   * @example
   * ```ts
   * await db.exec(sql`CREATE TABLE IF NOT EXISTS ${sql.ident("events")} (id UInt64, kind String) ORDER BY id`);
   * ```
   */
  async exec(
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<ExecResult> {
    this.assertOpen();
    const startedAt = nowMs();
    const req = this.buildExecRequest(sql, "", params, options);
    const resp = await this.dispatchExecute(req);
    await drainWebStream(resp.body);
    return new ExecResult({
      endpoint: resp.endpoint,
      durationMs: Math.max(resp.durationMs, nowMs() - startedAt),
      httpStatus: resp.statusCode,
      inTransaction: resp.inTransaction,
      queryId: resp.queryId,
    });
  }

  /**
   * Inserts row arrays/iterables or raw formatted bytes/streams into a table
   * (table identifier is quoted safely).
   *
   * @param table - Target table name.
   * @param data - Row iterable/async-iterable or raw bytes/string/`ReadableStream`.
   * @param options - Optional columns, wire format, `batchSize`, settings, and overrides.
   * @returns Promise resolving to {@link InsertResult}.
   * @example
   * ```ts
   * const res = await db.insert("events", [
   *   { id: 1, kind: "signup" },
   *   { id: 2, kind: "purchase" },
   * ]);
   * console.log(`Inserted ${res.rowsSent} rows`);
   * ```
   */
  async insert(
    table: string,
    data: InsertData,
    options: InsertOptions = {}
  ): Promise<InsertResult> {
    this.assertOpen();
    const effectiveRO = options.readOnly ?? this.config.readOnly;
    if (effectiveRO) {
      throw new PermissionError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot execute INSERT on a read-only client",
        httpStatus: 403,
      });
    }
    return executeInsert(
      {
        defaultEndpoint: this.config.endpoints[0]?.baseURL ?? "",
        submitRaw: (queryPrefix, body, opts) =>
          this.dispatchInsert({
            database: opts.database || this.config.database,
            query: queryPrefix,
            params: formatParamsRecord(opts.params),
            settings: formatSettingsRecord(opts.settings),
            headers: mergeHeadersCaseInsensitive(this.config.headers, opts.headers),
            queryId: opts.queryId !== undefined ? validateQueryId(opts.queryId) : undefined,
            body,
            timeoutMs:
              opts.timeoutMs !== undefined ? opts.timeoutMs : this.config.queryTimeoutMs,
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
   * explicit `INSERT INTO` statement.
   *
   * @param target - Table name (quoted safely) or `INSERT INTO ...` prefix.
   * @param opts - Optional columns, `batchSize`, wire format, settings, and signal.
   * @returns A new streaming {@link Batch} instance.
   * @example
   * ```ts
   * const batch = db.batch("events", { columns: ["id", "kind"], batchSize: 5_000 });
   * for (let i = 1; i <= 10_000; i++) {
   *   await batch.append(i, "click");
   * }
   * const inserted = await batch.send();
   * ```
   */
  batch(target: string, opts: BatchOptions = {}): Batch {
    this.assertOpen();
    if (this.config.readOnly) {
      throw new PermissionError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot prepare batch INSERT on a read-only client",
        httpStatus: 403,
      });
    }
    return new Batch(
      {
        defaultDatabase: this.config.database,
        defaultEndpoint: this.config.endpoints[0]?.baseURL ?? "",
        defaultTimeoutMs: this.config.queryTimeoutMs,
        submitInsert: (req) =>
          this.dispatchInsert({
            ...req,
            headers: mergeHeadersCaseInsensitive(this.config.headers, req.headers),
          }),
      },
      target,
      opts
    );
  }

  /**
   * Streams arbitrary SQL output in any of the 23 CoordinatorDB formats without
   * buffering the full response in memory.
   *
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param format - Target output format (e.g. `Format.Parquet`, `Format.JSONLines`).
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a streaming {@link ExportResult} (`NodeExportResult` in Node.js).
   * @example
   * ```ts
   * const exp = await db.export(sql`SELECT * FROM events ORDER BY id`, Format.JSONLines);
   * const bytes = await exp.bytes();
   * ```
   */
  async export(
    sql: SqlInput,
    format: FormatName,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<TExport> {
    this.assertOpen();
    if (!format) {
      throw createInvalidConfigError("export() requires a non-empty format");
    }
    const req = this.buildExecRequest(sql, format, params, options);
    const resp = await this.dispatchExecute(req);
    const meta: ResponseMeta = {
      endpoint: resp.endpoint,
      durationMs: resp.durationMs,
      httpStatus: resp.statusCode,
      inTransaction: resp.inTransaction,
      queryId: resp.queryId,
    };
    return this.createExportResult({
      body: resp.body,
      format,
      contentType: resp.contentType,
      meta,
    });
  }

  /**
   * Opens a manual stateful {@link Session} (caller owns `session.close()`).
   *
   * @param opts - Optional session ID, database, idle timeout, read-only flag, and headers.
   * @returns A new stateful {@link Session}.
   * @example
   * ```ts
   * const sess = db.openSession({ timeoutSec: 60 });
   * try {
   *   await sess.set("max_query_time", 30);
   *   await sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)");
   * } finally {
   *   await sess.close();
   * }
   * ```
   */
  openSession(opts: SessionOptions = {}): Session<TExport> {
    this.assertOpen();
    const self = this;
    const host: SessionHost<TExport> = {
      config: this.config,
      get isClosed(): boolean {
        return self.isClosed;
      },
      createExportResult: this.createExportResult,
      dispatchExecute: (req) => this.dispatchExecute(req),
      dispatchInsert: (req) => this.dispatchInsert(req),
      dispatchCloseSession: (sessionID, signal, headers) =>
        this.dispatchCloseSession(sessionID, signal, headers),
    };
    return new Session<TExport>(host, opts);
  }

  /**
   * Opens a stateful {@link Session}, executes `fn(session)`, returns its result,
   * and ALWAYS closes the session via `session_close=1` in `finally` (even on
   * thrown errors).
   *
   * @param fn - Async callback receiving the active {@link Session}.
   * @param options - Optional session configuration.
   * @returns Promise resolving to the value returned by `fn`.
   * @example
   * ```ts
   * const total = await db.session(async (sess) => {
   *   await sess.prepare("add", "SELECT $1 + $2");
   *   const sum = await (await sess.executePrepared("add", [19, 23])).scalar<number>();
   *   await sess.deallocate("add");
   *   return sum;
   * });
   * ```
   */
  async session<R>(
    fn: (session: Session<TExport>) => Promise<R>,
    options?: SessionOptions
  ): Promise<R> {
    const sess = this.openSession(options);
    try {
      return await fn(sess);
    } finally {
      await sess.close().catch(() => {});
    }
  }

  /**
   * Starts a manual interactive MVCC transaction (caller owns `commit()` / `rollback()`).
   *
   * @param opts - Optional database, `readOnly`, isolation, timeout, and headers.
   * @returns Promise resolving to an active {@link Tx}.
   * @example
   * ```ts
   * const tx = await db.beginTransaction();
   * try {
   *   await tx.exec(sql`INSERT INTO events VALUES (${1}, ${"signup"})`);
   *   await tx.commit();
   * } catch (err) {
   *   await tx.rollback();
   *   throw err;
   * }
   * ```
   */
  async beginTransaction(opts: TxOptions = {}): Promise<Tx<TExport>> {
    this.assertOpen();
    const readOnly = opts.readOnly ?? this.config.readOnly;
    const sess = this.openSession({
      database: opts.database,
      timeoutSec: opts.sessionTimeoutSec,
      readOnly,
      headers: opts.headers,
    });
    return startTxOnSession(sess, true, readOnly, opts);
  }

  /**
   * Runs `fn` inside an interactive MVCC transaction, committing on normal
   * completion, rolling back on error, closing owned sessions, and optionally
   * retrying from `BEGIN` on `TransactionConflictError` when `options.retries > 0`.
   *
   * @param fn - Async callback receiving the active {@link Tx}.
   * @param options - Optional transaction settings and automatic conflict retry policy.
   * @returns Promise resolving to the value returned by `fn`.
   * @example
   * ```ts
   * await db.transaction(
   *   async (tx) => {
   *     await tx.exec(sql`INSERT INTO events VALUES (${1}, ${"purchase"})`);
   *   },
   *   { retries: 3 }
   * );
   * ```
   */
  transaction<R>(
    fn: (tx: Tx<TExport>) => Promise<R>,
    options: TxOptions = {}
  ): Promise<R> {
    if (this.isClosed) {
      return Promise.reject(createClosedError("Client"));
    }
    return runTxWithRetries(options, () => this.beginTransaction(options), fn);
  }

  private cloneWith(overrides: {
    config?: NormalizedConfig;
    hooks?: readonly ClientHooks[];
  }): this {
    const Ctor = this.constructor as new (options?: ClientOptions) => this;
    const init: InternalCloneInit<TExport> = {
      [CLONE_INIT_TAG]: true,
      config: overrides.config ?? this.config,
      transport: this.transport,
      rootState: this.rootState,
      hooks: overrides.hooks ?? this.hooks,
      createExportResult: this.createExportResult,
    };
    return new Ctor(init as unknown as ClientOptions);
  }

  private assertOpen(): void {
    if (this.isClosed) {
      throw createClosedError("Client");
    }
  }

  private buildExecRequest(
    sql: SqlInput,
    fixedFormat: FormatName | "",
    params?: QueryParams,
    options?: RequestOptions
  ): ExecuteRequest {
    const sqlText = resolveSqlInput(sql);
    const { args, namedParams, options: opts } = resolveParamsAndOptions(params, options);
    const boundSQL = bindPositional(sqlText, args);
    const preparedSQL = prepareForFormat(boundSQL, fixedFormat);
    const formattedParams = formatParamsRecord(namedParams);

    return {
      database: opts.database || this.config.database,
      sql: preparedSQL,
      params: formattedParams,
      settings: formatSettingsRecord(opts.settings),
      headers: mergeHeadersCaseInsensitive(this.config.headers, opts.headers),
      readOnly: opts.readOnly ?? this.config.readOnly,
      compression: this.config.compression,
      queryId: opts.queryId !== undefined ? validateQueryId(opts.queryId) : undefined,
      timeoutMs: opts.timeoutMs !== undefined ? opts.timeoutMs : this.config.queryTimeoutMs,
      signal: opts.signal,
    };
  }

  private effectiveHeaders(extra?: Readonly<Record<string, string>>): Record<string, string> {
    return mergeHeadersCaseInsensitive(this.config.headers, extra);
  }

  private effectiveSettings(
    extra?: Readonly<Record<string, string>>
  ): Record<string, string> | undefined {
    const hasBase = Object.keys(this.config.settings).length > 0;
    const hasExtra = extra !== undefined && Object.keys(extra).length > 0;
    if (!hasBase && !hasExtra) return undefined;
    return {
      ...this.config.settings,
      ...(extra ?? {}),
    };
  }

  private async dispatchExecute(req: ExecuteRequest): Promise<ExecuteResponse> {
    const defaultEndpoint = this.config.endpoints[0]?.baseURL ?? "";
    const effectiveQueryId =
      req.queryId !== undefined ? validateQueryId(req.queryId) : this.config.queryId;
    const mergedHeaders = this.effectiveHeaders(
      effectiveQueryId
        ? mergeHeadersCaseInsensitive(req.headers, { "X-CoordinatorDB-Query-Id": effectiveQueryId })
        : req.headers
    );
    const reqWithHeaders: ExecuteRequest = {
      ...req,
      settings: this.effectiveSettings(req.settings),
      headers: mergedHeaders,
      compression: req.compression ?? this.config.compression,
      queryId: effectiveQueryId,
    };
    const beforeEvent: BeforeRequestEvent = {
      method: req.readOnly ? "GET" : "POST",
      endpoint: defaultEndpoint,
      path: "/",
      database: req.database || this.config.database,
      sql: req.sql,
      readOnly: req.readOnly,
      sessionId: req.session?.id,
      queryId: effectiveQueryId,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      const resp = await this.transport.execute(reqWithHeaders);
      const resolvedQueryId = resp.queryId ?? effectiveQueryId;
      const enrichedResp: ExecuteResponse =
        resp.queryId === resolvedQueryId ? resp : { ...resp, queryId: resolvedQueryId };
      await runAfterResponseHooks(this.hooks, {
        ...beforeEvent,
        endpoint: enrichedResp.endpoint || defaultEndpoint,
        httpStatus: enrichedResp.statusCode,
        durationMs: enrichedResp.durationMs,
        inTransaction: enrichedResp.inTransaction,
        queryId: resolvedQueryId,
      });
      return enrichedResp;
    } catch (err) {
      await runErrorHooks(this.hooks, {
        ...beforeEvent,
        endpoint: extractErrorEndpoint(err, defaultEndpoint),
        error: err,
        httpStatus: extractErrorStatus(err),
        durationMs: Math.max(0, nowMs() - startedAt),
      });
      throw err;
    }
  }

  private async dispatchInsert(req: InsertRequest): Promise<InsertResponse> {
    const defaultEndpoint = this.config.endpoints[0]?.baseURL ?? "";
    const effectiveQueryId =
      req.queryId !== undefined ? validateQueryId(req.queryId) : this.config.queryId;
    const mergedHeaders = this.effectiveHeaders(
      effectiveQueryId
        ? mergeHeadersCaseInsensitive(req.headers, { "X-CoordinatorDB-Query-Id": effectiveQueryId })
        : req.headers
    );
    const reqWithHeaders: InsertRequest = {
      ...req,
      settings: this.effectiveSettings(req.settings),
      headers: mergedHeaders,
      queryId: effectiveQueryId,
    };
    const beforeEvent: BeforeRequestEvent = {
      method: "POST",
      endpoint: defaultEndpoint,
      path: "/",
      database: req.database || this.config.database,
      sql: req.query,
      readOnly: false,
      sessionId: req.session?.id,
      queryId: effectiveQueryId,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      const resp = await this.transport.insert(reqWithHeaders);
      const resolvedQueryId = resp?.queryId ?? effectiveQueryId;
      const normalized: InsertResponse = resp
        ? resp.queryId === resolvedQueryId
          ? resp
          : { ...resp, queryId: resolvedQueryId }
        : {
            statusCode: 200,
            endpoint: defaultEndpoint,
            durationMs: Math.max(0, nowMs() - startedAt),
            queryId: resolvedQueryId,
          };
      await runAfterResponseHooks(this.hooks, {
        ...beforeEvent,
        endpoint: normalized.endpoint || defaultEndpoint,
        httpStatus: normalized.statusCode,
        durationMs: normalized.durationMs,
        inTransaction: normalized.inTransaction,
        queryId: normalized.queryId,
      });
      return normalized;
    } catch (err) {
      await runErrorHooks(this.hooks, {
        ...beforeEvent,
        endpoint: extractErrorEndpoint(err, defaultEndpoint),
        error: err,
        httpStatus: extractErrorStatus(err),
        durationMs: Math.max(0, nowMs() - startedAt),
      });
      throw err;
    }
  }

  private async dispatchCloseSession(
    sessionID: string,
    signal?: AbortSignal,
    extraHeaders?: Readonly<Record<string, string>>
  ): Promise<void> {
    const defaultEndpoint = this.config.endpoints[0]?.baseURL ?? "";
    const mergedHeaders = this.effectiveHeaders(extraHeaders);
    const beforeEvent: BeforeRequestEvent = {
      method: "POST",
      endpoint: defaultEndpoint,
      path: "/",
      database: this.config.database,
      readOnly: false,
      sessionId: sessionID,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      await this.transport.closeSession(sessionID, signal, mergedHeaders);
      await runAfterResponseHooks(this.hooks, {
        ...beforeEvent,
        httpStatus: 200,
        durationMs: Math.max(0, nowMs() - startedAt),
      });
    } catch (err) {
      await runErrorHooks(this.hooks, {
        ...beforeEvent,
        endpoint: extractErrorEndpoint(err, defaultEndpoint),
        error: err,
        httpStatus: extractErrorStatus(err),
        durationMs: Math.max(0, nowMs() - startedAt),
      });
      throw err;
    }
  }
}

function isInternalCloneInit<TExport extends ExportResult>(
  v: unknown
): v is InternalCloneInit<TExport> {
  return typeof v === "object" && v !== null && CLONE_INIT_TAG in v;
}

function normalizeHooks(hooks?: ClientHooks | readonly ClientHooks[]): readonly ClientHooks[] {
  if (!hooks) return [];
  return Array.isArray(hooks) ? [...hooks] : [hooks as ClientHooks];
}

function extractErrorStatus(err: unknown): number {
  if (err instanceof CoordinatorError) {
    return err.httpStatus;
  }
  return 0;
}

function extractErrorEndpoint(err: unknown, fallback: string): string {
  if (err instanceof ConnectionError && err.endpoint) {
    return err.endpoint;
  }
  return fallback;
}

function hasHeaderCaseInsensitive(headers: Record<string, string>, lowerName: string): boolean {
  for (const k of Object.keys(headers)) {
    if (k.toLowerCase() === lowerName) return true;
  }
  return false;
}
