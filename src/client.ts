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
  normalizeOptions,
  parseDSN,
  type BatchOptions,
  type ClientOptions,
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
import { createRetryTransport } from "./retry.js";
import { QueryResult } from "./rows.js";
import { Session, formatParamsRecord, type SessionHost } from "./session.js";
import { bindPositional, prepareForFormat } from "./sql.js";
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
 * Concurrency-safe CoordinatorDB v2 Client with Immutable Scoped Clones (`with*`)
 * and short direct methods (CLIENT_CONTRACT.md §9): unified `Executor` (`query`,
 * `exec`, `insert`, `batch`, `export`), scoped `session()`/`transaction()`, health
 * (`ping`, `version`), shared transport pool with non-owning close on clones, and
 * lifecycle observability hooks.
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
   * Connects to CoordinatorDB from a canonical DSN string or structured ClientOptions.
   * (The Web/Edge build uses FetchTransport; the Node.js entrypoint overrides this to use NodeHttpTransport.)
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
   * Releases idle pooled connections when called on the root Client.
   * On scoped clones created via with*(), marks only the clone closed without
   * tearing down the shared underlying transport pool (CLIENT_CONTRACT.md §9.1).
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

  /** Returns an immutable scoped clone targeting a different default database. */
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

  /** Returns an immutable scoped clone with read-only mode enabled or disabled. */
  withReadOnly(readOnly = true): this {
    this.assertOpen();
    return this.cloneWith({
      config: { ...this.config, readOnly: Boolean(readOnly) },
    });
  }

  /** Returns an immutable scoped clone with an overridden default per-request timeout in ms. */
  withTimeout(timeoutMs: number): this {
    this.assertOpen();
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw createInvalidConfigError(`timeoutMs must be >= 0 (got ${timeoutMs})`);
    }
    return this.cloneWith({
      config: { ...this.config, queryTimeoutMs: timeoutMs },
    });
  }

  /** Returns an immutable scoped clone with custom headers merged case-insensitively. */
  withHeaders(headers: Readonly<Record<string, string>>): this {
    this.assertOpen();
    return this.cloneWith({
      config: {
        ...this.config,
        headers: mergeHeadersCaseInsensitive(this.config.headers, headers),
      },
    });
  }

  /** Returns an immutable scoped clone with a single custom header set/overridden. */
  withHeader(name: string, value: string): this {
    this.assertOpen();
    const trimmed = name.trim();
    if (!trimmed) {
      throw createInvalidConfigError("header name cannot be empty");
    }
    return this.withHeaders({ [trimmed]: value });
  }

  /** Returns an immutable scoped clone with additional lifecycle observability hooks appended. */
  withHook(hooks: ClientHooks): this {
    this.assertOpen();
    return this.cloneWith({
      hooks: [...this.hooks, hooks],
    });
  }

  /** Returns an immutable scoped clone toggling lossless Uint8Array decoding for String/FixedString columns. */
  withRawStrings(rawStrings = true): this {
    this.assertOpen();
    return this.cloneWith({
      config: { ...this.config, rawStrings: Boolean(rawStrings) },
    });
  }

  /** Verifies server reachability and (when credentials are configured) authentication. */
  async ping(signal?: AbortSignal): Promise<PingResult> {
    this.assertOpen();
    const defaultEndpoint = this.config.endpoints[0]?.baseURL ?? "";
    const mergedHeaders = this.effectiveHeaders();
    const hasAuth =
      Boolean(this.config.username || this.config.password) ||
      hasHeaderCaseInsensitive(mergedHeaders, "authorization");
    const beforeEvent: BeforeRequestEvent = {
      method: "GET",
      endpoint: defaultEndpoint,
      path: hasAuth ? "/" : "/ping",
      database: this.config.database,
      readOnly: true,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      const result = await this.transport.ping(signal, {
        headers: this.config.headers,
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

  /** Returns the running CoordinatorDB server version string (SELECT version()). */
  async version(signal?: AbortSignal): Promise<string> {
    const res = await this.query("SELECT version()", undefined, {
      readOnly: true,
      signal,
    });
    return res.scalar<string>();
  }

  /** Executes a result-producing SQL query and returns a lazy O(1)-memory QueryResult<T>. */
  async query<T = Record<string, unknown>>(
    sql: string,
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
    };
    return QueryResult.create<T>(resp.body, resp.contentType, {
      rawStrings: resolvedOpts.rawStrings ?? this.config.rawStrings,
      bigIntUInt64: resolvedOpts.bigIntUInt64,
      meta,
    });
  }

  /** Executes a DDL/DML/control SQL statement (draining body to surface mid-stream errors). */
  async exec(
    sql: string,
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
    });
  }

  /** Inserts row arrays/iterables or raw formatted bytes/streams into table (identifier safely quoted). */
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
            headers: mergeHeadersCaseInsensitive(this.config.headers, opts.headers),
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

  /** Opens an O(1)-memory streaming Batch targeting a table name or INSERT INTO statement. */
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

  /** Streams arbitrary SQL output in any of the 23 CoordinatorDB formats without buffering. */
  async export(
    sql: string,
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
    };
    return this.createExportResult({
      body: resp.body,
      format,
      contentType: resp.contentType,
      meta,
    });
  }

  /** Opens a manual stateful Session (caller owns session.close()). */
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
   * Opens a stateful Session, executes fn(session), returns its result, and
   * ALWAYS closes the session via session_close=1 in finally (even on thrown errors).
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

  /** Starts a manual interactive MVCC transaction (caller owns commit() / rollback()). */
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
   * Runs fn inside an interactive MVCC transaction, committing on normal completion,
   * rolling back on error, closing owned sessions, and optionally retrying from BEGIN
   * on TransactionConflictError when options.retries > 0.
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
    sql: string,
    fixedFormat: FormatName | "",
    params?: QueryParams,
    options?: RequestOptions
  ): ExecuteRequest {
    const { args, namedParams, options: opts } = resolveParamsAndOptions(params, options);
    const boundSQL = bindPositional(sql, args);
    const preparedSQL = prepareForFormat(boundSQL, fixedFormat);
    const formattedParams = formatParamsRecord(namedParams);

    return {
      database: opts.database || this.config.database,
      sql: preparedSQL,
      params: formattedParams,
      headers: mergeHeadersCaseInsensitive(this.config.headers, opts.headers),
      readOnly: opts.readOnly ?? this.config.readOnly,
      timeoutMs: opts.timeoutMs !== undefined ? opts.timeoutMs : this.config.queryTimeoutMs,
      signal: opts.signal,
    };
  }

  private effectiveHeaders(extra?: Readonly<Record<string, string>>): Record<string, string> {
    return mergeHeadersCaseInsensitive(this.config.headers, extra);
  }

  private async dispatchExecute(req: ExecuteRequest): Promise<ExecuteResponse> {
    const defaultEndpoint = this.config.endpoints[0]?.baseURL ?? "";
    const mergedHeaders = this.effectiveHeaders(req.headers);
    const reqWithHeaders: ExecuteRequest = {
      ...req,
      headers: mergedHeaders,
    };
    const beforeEvent: BeforeRequestEvent = {
      method: req.readOnly ? "GET" : "POST",
      endpoint: defaultEndpoint,
      path: "/",
      database: req.database || this.config.database,
      sql: req.sql,
      readOnly: req.readOnly,
      sessionId: req.session?.id,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      const resp = await this.transport.execute(reqWithHeaders);
      await runAfterResponseHooks(this.hooks, {
        ...beforeEvent,
        endpoint: resp.endpoint || defaultEndpoint,
        httpStatus: resp.statusCode,
        durationMs: resp.durationMs,
        inTransaction: resp.inTransaction,
      });
      return resp;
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
    const mergedHeaders = this.effectiveHeaders(req.headers);
    const reqWithHeaders: InsertRequest = {
      ...req,
      headers: mergedHeaders,
    };
    const beforeEvent: BeforeRequestEvent = {
      method: "POST",
      endpoint: defaultEndpoint,
      path: "/",
      database: req.database || this.config.database,
      sql: req.query,
      readOnly: false,
      sessionId: req.session?.id,
      headers: sanitizeHeadersForHook(mergedHeaders),
    };
    await runBeforeRequestHooks(this.hooks, beforeEvent);
    const startedAt = nowMs();
    try {
      const resp = await this.transport.insert(reqWithHeaders);
      const normalized: InsertResponse = resp ?? {
        statusCode: 200,
        endpoint: defaultEndpoint,
        durationMs: Math.max(0, nowMs() - startedAt),
      };
      await runAfterResponseHooks(this.hooks, {
        ...beforeEvent,
        endpoint: normalized.endpoint || defaultEndpoint,
        httpStatus: normalized.statusCode,
        durationMs: normalized.durationMs,
        inTransaction: normalized.inTransaction,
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
