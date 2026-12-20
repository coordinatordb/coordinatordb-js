import { Batch } from "./batch.js";
import { CoordinatorError, ErrorCode, createClosedError } from "./errors.js";
import { Format, type FormatName } from "./formats.js";
import {
  normalizeOptions,
  type BatchOptions,
  type ClientOptions,
  type NormalizedConfig,
  type QueryOptions,
  type SessionOptions,
  type TxOptions,
} from "./options.js";
import { createRetryTransport } from "./retry.js";
import { Rows } from "./rows.js";
import {
  Session,
  collectWebStream,
  drainWebStream,
  formatParamsRecord,
} from "./session.js";
import {
  bindPositional,
  hasTrailingFormatClause,
  prepareForFormat,
  stripTrailingSemicolons,
} from "./sql.js";
import type {
  ExecuteRequest,
  InsertBodyInput,
  InsertRequest,
  PingResult,
  Transport,
} from "./transport.js";
import { runTxWithRetries, startTxOnSession, type Tx } from "./tx.js";

export type TransportFactory = (cfg: NormalizedConfig) => Transport;

/**
 * Concurrency-safe CoordinatorDB client. Create one Client per cluster/endpoint
 * and reuse it across requests; call close() (or use `await using`) on shutdown.
 */
export class Client {
  readonly config: NormalizedConfig;
  readonly transport: Transport;
  private closed = false;

  constructor(opts: ClientOptions, defaultTransportFactory: TransportFactory) {
    this.config = normalizeOptions(opts);
    let tr = opts.transport ?? defaultTransportFactory(this.config);
    if (opts.retry && opts.retry.maxRetries > 0) {
      tr = createRetryTransport(tr, opts.retry);
    }
    if (opts.wrapTransport) {
      tr = opts.wrapTransport(tr);
    }
    this.transport = tr;
  }

  /** Reports whether this client has been closed. */
  get isClosed(): boolean {
    return this.closed;
  }

  /** Releases idle pooled connections. Safe to call multiple times. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.transport.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  /** Verifies server reachability and (when credentials are configured) authentication. */
  async ping(signal?: AbortSignal): Promise<PingResult> {
    this.assertOpen();
    return this.transport.ping(signal);
  }

  /** Returns the running CoordinatorDB server version string (via SELECT version()). */
  async serverVersion(signal?: AbortSignal): Promise<string> {
    return this.queryScalar<string>("SELECT version()", { readOnly: true, signal });
  }

  /** Executes a SQL statement that does not return a result set (DDL, DML, SYSTEM). */
  async exec(sql: string, opts: QueryOptions = {}): Promise<void> {
    this.assertOpen();
    const req = this.buildExecRequest(sql, "", opts, false);
    const resp = await this.transport.execute(req);
    await drainWebStream(resp.body);
  }

  /** Executes a SQL query and returns an O(1)-memory streaming Rows<T> cursor. */
  async query<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<Rows<T>> {
    this.assertOpen();
    if (opts.format && opts.format !== Format.TSVWithNamesAndTypes) {
      throw new Error(
        `coordinatordb: query() requires ${Format.TSVWithNamesAndTypes} (got format=${JSON.stringify(opts.format)}); use exportStream() for other formats`
      );
    }
    const req = this.buildExecRequest(sql, Format.TSVWithNamesAndTypes, opts, true);
    const resp = await this.transport.execute(req);
    return Rows.create<T>(resp.body, resp.contentType, { rawStrings: opts.rawStrings });
  }

  /** Executes a query and returns all decoded rows as an array. */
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

  /** Executes a single-column single-row scalar query (e.g. SELECT count() FROM events). */
  async queryScalar<S = unknown>(sql: string, opts: QueryOptions = {}): Promise<S> {
    const rows = await this.query(sql, opts);
    return rows.scalar<S>();
  }

  /**
   * Executes query in any of the 22 CoordinatorDB formats (Parquet, Arrow, JSONLines,
   * CSV, XLSX, etc.) and returns the raw streaming ReadableStream<Uint8Array>.
   */
  async exportStream(
    sql: string,
    format: FormatName,
    opts: QueryOptions = {}
  ): Promise<ReadableStream<Uint8Array>> {
    this.assertOpen();
    if (!format) {
      throw new Error("coordinatordb: exportStream requires a non-empty format");
    }
    const req = this.buildExecRequest(sql, format, opts, true);
    const resp = await this.transport.execute(req);
    return resp.body;
  }

  /** Executes query in the requested format and collects the raw bytes into a Uint8Array. */
  async exportBytes(
    sql: string,
    format: FormatName,
    opts: QueryOptions = {}
  ): Promise<Uint8Array> {
    const stream = await this.exportStream(sql, format, opts);
    return collectWebStream(stream);
  }

  /** Streams pre-formatted rows directly into CoordinatorDB ("INSERT INTO ... FORMAT <fmt>"). */
  async insertStream(
    insertSQL: string,
    format: FormatName,
    body: InsertBodyInput,
    opts: QueryOptions = {}
  ): Promise<void> {
    this.assertOpen();
    if (!format) {
      throw new Error("coordinatordb: insertStream requires a non-empty format");
    }
    const effectiveRO = opts.readOnly ?? this.config.readOnly;
    if (effectiveRO) {
      throw new CoordinatorError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot execute INSERT on a read-only client",
        httpStatus: 403,
      });
    }
    let prefix = stripTrailingSemicolons(insertSQL).trim();
    if (!hasTrailingFormatClause(prefix)) {
      prefix = `${prefix} FORMAT ${format}`;
    }
    const req: InsertRequest = {
      database: opts.database || this.config.database,
      query: prefix,
      params: formatParamsRecord(opts.params),
      headers: opts.headers,
      body,
      timeoutMs: opts.timeoutMs ?? 0,
      signal: opts.signal,
    };
    await this.transport.insert(req);
  }

  /** Starts an O(1)-memory streaming batch insert. */
  prepareBatch(insertSQL: string, opts: BatchOptions = {}): Batch {
    this.assertOpen();
    if (this.config.readOnly) {
      throw new CoordinatorError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot prepare batch INSERT on a read-only client",
        httpStatus: 403,
      });
    }
    return new Batch(
      {
        defaultDatabase: this.config.database,
        submitInsert: (req) => this.transport.insert(req),
      },
      insertSQL,
      opts
    );
  }

  /** Opens a stateful server-side HTTP Session (USE, SET, TEMP TABLE, PREPARE/EXECUTE, Tx). */
  newSession(opts: SessionOptions = {}): Session {
    this.assertOpen();
    return new Session(this, opts);
  }

  /** Starts an interactive MVCC Snapshot Isolation transaction backed by a stateful HTTP session. */
  async beginTx(opts: TxOptions = {}): Promise<Tx> {
    this.assertOpen();
    const readOnly = opts.readOnly ?? this.config.readOnly;
    const sess = new Session(this, {
      database: opts.database,
      timeoutSec: opts.sessionTimeoutSec,
      readOnly,
      headers: opts.headers,
    });
    return startTxOnSession(sess, true, readOnly, opts);
  }

  /**
   * Runs fn inside an interactive MVCC transaction, automatically committing on
   * success, rolling back on error, and optionally retrying on MVCC conflict
   * when opts.maxRetries > 0.
   */
  async tx<R>(fn: (tx: Tx) => Promise<R>, opts: TxOptions = {}): Promise<R> {
    this.assertOpen();
    return runTxWithRetries(opts, () => this.beginTx(opts), fn);
  }

  private assertOpen(): void {
    if (this.closed) {
      throw createClosedError("Client");
    }
  }

  private buildExecRequest(
    sql: string,
    fixedFormat: FormatName | "",
    opts: QueryOptions,
    lockFormat: boolean
  ): ExecuteRequest {
    const boundSQL = bindPositional(sql, opts.args);
    const fmt = lockFormat ? fixedFormat : opts.format ?? fixedFormat;
    const preparedSQL = prepareForFormat(boundSQL, fmt);
    const params = formatParamsRecord(opts.params);

    return {
      database: opts.database || this.config.database,
      sql: preparedSQL,
      params,
      headers: opts.headers,
      readOnly: opts.readOnly ?? this.config.readOnly,
      timeoutMs: opts.timeoutMs ?? 0,
      signal: opts.signal,
    };
  }
}
