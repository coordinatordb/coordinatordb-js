import type { Batch } from "./batch.js";
import {
  ErrorCode,
  PermissionError,
  TransactionConflictError,
  createClosedError,
  createInvalidConfigError,
  isErrorCode,
} from "./errors.js";
import type {
  Executor,
  InsertData,
  InsertOptions,
  QueryParams,
  RequestOptions,
} from "./executor.js";
import type { FormatName } from "./formats.js";
import type { BatchOptions, TxOptions } from "./options.js";
import type { ExecResult, ExportResult, InsertResult } from "./results.js";
import { sleepBackoff } from "./retry.js";
import type { QueryResult } from "./rows.js";
import type { Session } from "./session.js";
import { quoteIdentifier, stripTrailingSemicolons } from "./sql.js";
import { mergeHeadersCaseInsensitive } from "./transport.js";

/**
 * Interactive CoordinatorDB MVCC Snapshot Isolation transaction backed by a
 * stateful HTTP session.
 *
 * Implements the unified 5-method Executor interface (`query`, `exec`, `insert`,
 * `batch`, `export`) plus transaction controls (`savepoint`, `rollbackTo`,
 * `releaseSavepoint`, `commit`, `rollback`) and `Symbol.asyncDispose` auto-rollback.
 */
export class Tx<TExport extends ExportResult = ExportResult> implements Executor<TExport> {
  private readonly session: Session<TExport>;
  private readonly ownsSession: boolean;
  private readonly readOnly: boolean;
  private readonly timeoutMs?: number;
  private readonly headers?: Readonly<Record<string, string>>;
  private done = false;

  constructor(
    session: Session<TExport>,
    ownsSession: boolean,
    readOnly: boolean,
    timeoutMs?: number,
    headers?: Readonly<Record<string, string>>
  ) {
    this.session = session;
    this.ownsSession = ownsSession;
    this.readOnly = readOnly;
    this.timeoutMs = timeoutMs;
    this.headers = headers ? { ...headers } : undefined;
  }

  /** Session ID backing this transaction. */
  get sessionId(): string {
    return this.session.id;
  }

  /** Reports whether this transaction is still active on the server. */
  get inTransaction(): boolean {
    return !this.done && this.session.inTransaction;
  }

  /** Executes a result-producing SQL query inside this transaction. */
  async query<T = Record<string, unknown>>(
    sql: string,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<T>> {
    this.assertOpen();
    return this.session.query<T>(sql, params, this.mergeReqOpts(options, false));
  }

  /** Executes a DDL/DML/control statement inside this transaction. */
  async exec(
    sql: string,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<ExecResult> {
    this.assertOpen();
    if (!stripTrailingSemicolons(sql).trim()) {
      throw new Error("coordinatordb: empty statement in transaction");
    }
    return this.session.exec(sql, params, this.mergeReqOpts(options, false));
  }

  /** Inserts row arrays/iterables or raw formatted bytes/streams inside this transaction. */
  async insert(
    table: string,
    data: InsertData,
    options: InsertOptions = {}
  ): Promise<InsertResult> {
    this.assertOpen();
    if (this.readOnly) {
      throw new PermissionError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot execute INSERT inside a read-only transaction",
        httpStatus: 403,
      });
    }
    const merged: InsertOptions = {
      ...options,
      timeoutMs: options.timeoutMs !== undefined ? options.timeoutMs : this.timeoutMs,
      headers: mergeHeadersCaseInsensitive(this.headers, options.headers),
      readOnly: false,
    };
    return this.session.insert(table, data, merged);
  }

  /** Opens an O(1)-memory streaming Batch inside this transaction. */
  batch(target: string, opts: BatchOptions = {}): Batch {
    this.assertOpen();
    if (this.readOnly) {
      throw new PermissionError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot prepare batch INSERT inside a read-only transaction",
        httpStatus: 403,
      });
    }
    const merged: BatchOptions = {
      ...opts,
      timeoutMs: opts.timeoutMs !== undefined ? opts.timeoutMs : this.timeoutMs,
      headers: mergeHeadersCaseInsensitive(this.headers, opts.headers),
    };
    return this.session.batch(target, merged);
  }

  /** Streams arbitrary SQL output in any of the 23 CoordinatorDB formats inside this transaction. */
  async export(
    sql: string,
    format: FormatName,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<TExport> {
    this.assertOpen();
    return this.session.export(sql, format, params, this.mergeReqOpts(options, false));
  }

  /**
   * Creates a named savepoint ("SAVEPOINT <name>").
   * - Callback form: runs fn(tx), releases on success, rolls back to savepoint on error and rethrows.
   * - Manual form (fn omitted): creates the savepoint for manual rollbackTo() / releaseSavepoint().
   */
  savepoint(name: string, signal?: AbortSignal): Promise<void>;
  savepoint<R>(
    name: string,
    fn: (tx: Tx<TExport>) => Promise<R>,
    signal?: AbortSignal
  ): Promise<R>;
  async savepoint<R = void>(
    name: string,
    fnOrSignal?: ((tx: Tx<TExport>) => Promise<R>) | AbortSignal,
    signal?: AbortSignal
  ): Promise<R | void> {
    this.assertOpen();
    assertSavepointName(name);
    if (typeof fnOrSignal === "function") {
      await this.session.exec(
        `SAVEPOINT ${quoteIdentifier(name)}`,
        undefined,
        this.mergeReqOpts({ signal }, true)
      );
      let result: R;
      try {
        result = await fnOrSignal(this);
      } catch (err) {
        await this.rollbackTo(name).catch(() => {});
        throw err;
      }
      await this.releaseSavepoint(name, signal);
      return result;
    }

    await this.session.exec(
      `SAVEPOINT ${quoteIdentifier(name)}`,
      undefined,
      this.mergeReqOpts({ signal: fnOrSignal }, true)
    );
  }

  /** Rolls back changes made after the named savepoint ("ROLLBACK TO SAVEPOINT <name>"). */
  async rollbackTo(name: string, signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    assertSavepointName(name);
    await this.session.exec(
      `ROLLBACK TO SAVEPOINT ${quoteIdentifier(name)}`,
      undefined,
      this.mergeReqOpts({ signal }, true)
    );
  }

  /** Releases a named savepoint ("RELEASE SAVEPOINT <name>"). */
  async releaseSavepoint(name: string, signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    assertSavepointName(name);
    await this.session.exec(
      `RELEASE SAVEPOINT ${quoteIdentifier(name)}`,
      undefined,
      this.mergeReqOpts({ signal }, true)
    );
  }

  /** Commits the transaction and closes the underlying session if owned. */
  async commit(signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    try {
      await this.session.exec("COMMIT", undefined, this.mergeReqOpts({ signal }, true));
      this.done = true;
    } finally {
      if (this.ownsSession) {
        this.done = true;
        await this.session.close().catch(() => {});
      }
    }
  }

  /** Rolls back the transaction and closes the underlying session if owned. Safe to call repeatedly. */
  async rollback(signal?: AbortSignal): Promise<void> {
    if (this.done) return;
    this.done = true;
    try {
      if (this.session.inTransaction) {
        try {
          await this.session.exec("ROLLBACK", undefined, this.mergeReqOpts({ signal }, true));
        } catch (err) {
          if (!isErrorCode(err, ErrorCode.InvalidTransactionState)) {
            throw err;
          }
        }
      }
    } finally {
      if (this.ownsSession) {
        await this.session.close().catch(() => {});
      }
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.rollback();
  }

  private assertOpen(): void {
    if (this.done) {
      throw createClosedError("Tx");
    }
  }

  private mergeReqOpts(opts: RequestOptions = {}, forcePost: boolean): RequestOptions {
    return {
      ...opts,
      timeoutMs: opts.timeoutMs !== undefined ? opts.timeoutMs : this.timeoutMs,
      headers: mergeHeadersCaseInsensitive(this.headers, opts.headers),
      readOnly: forcePost ? false : opts.readOnly ?? (this.readOnly ? true : undefined),
    };
  }
}

function assertSavepointName(name: string): void {
  if (!name || !name.trim()) {
    throw createInvalidConfigError("savepoint name cannot be empty");
  }
}

export function validateTxIsolation(isolation?: string): void {
  if (!isolation) return;
  const norm = isolation.trim().toUpperCase().replace(/[\s_-]+/g, " ");
  if (norm === "DEFAULT" || norm === "REPEATABLE READ" || norm === "SNAPSHOT") {
    return;
  }
  throw createInvalidConfigError(
    `unsupported transaction isolation level ${JSON.stringify(isolation)} (CoordinatorDB supports MVCC Snapshot Isolation / REPEATABLE READ)`
  );
}

export async function startTxOnSession<TExport extends ExportResult>(
  session: Session<TExport>,
  ownsSession: boolean,
  readOnly: boolean,
  opts: TxOptions
): Promise<Tx<TExport>> {
  validateTxIsolation(opts.isolation);
  const beginSQL = readOnly ? "BEGIN READ ONLY" : "BEGIN";
  try {
    await session.exec(beginSQL, undefined, {
      database: opts.database,
      readOnly: false,
      timeoutMs: opts.timeoutMs,
      headers: opts.headers,
      signal: opts.signal,
    });
  } catch (err) {
    if (ownsSession) {
      await session.close().catch(() => {});
    }
    throw err;
  }
  return new Tx<TExport>(session, ownsSession, readOnly, opts.timeoutMs, opts.headers);
}

function isTxConflict(err: unknown): boolean {
  return err instanceof TransactionConflictError || isErrorCode(err, ErrorCode.TransactionConflict);
}

export async function runTxWithRetries<R, TExport extends ExportResult>(
  opts: TxOptions,
  begin: () => Promise<Tx<TExport>>,
  fn: (tx: Tx<TExport>) => Promise<R>
): Promise<R> {
  const configured = opts.retries ?? opts.maxRetries ?? 0;
  const maxRetries = configured > 0 ? configured : 0;
  const initialMs =
    opts.retryInitialBackoffMs && opts.retryInitialBackoffMs > 0 ? opts.retryInitialBackoffMs : 50;
  const maxMs = Math.max(
    initialMs,
    opts.retryMaxBackoffMs && opts.retryMaxBackoffMs > 0 ? opts.retryMaxBackoffMs : 2000
  );

  let lastErr: unknown;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    if (attempt > 0) {
      await sleepBackoff(attempt, initialMs, maxMs, opts.signal);
    }
    let tx: Tx<TExport>;
    try {
      tx = await begin();
    } catch (err) {
      lastErr = err;
      if (isTxConflict(err) && attempt < maxRetries) {
        continue;
      }
      throw err;
    }

    try {
      const result = await fn(tx);
      await tx.commit(opts.signal);
      return result;
    } catch (err) {
      await tx.rollback().catch(() => {});
      lastErr = err;
      if (isTxConflict(err) && attempt < maxRetries) {
        continue;
      }
      throw err;
    }
  }
  throw lastErr;
}
