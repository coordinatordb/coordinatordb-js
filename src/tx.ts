import type { Batch } from "./batch.js";
import {
  CoordinatorError,
  ErrorCode,
  createClosedError,
  createInvalidConfigError,
  isErrorCode,
} from "./errors.js";
import type { FormatName } from "./formats.js";
import type { BatchOptions, QueryOptions, TxOptions } from "./options.js";
import { sleepBackoff } from "./retry.js";
import type { Rows } from "./rows.js";
import type { Session } from "./session.js";
import { quoteIdentifier, stripTrailingSemicolons } from "./sql.js";
import type { InsertBodyInput } from "./transport.js";

/**
 * Interactive CoordinatorDB MVCC Snapshot Isolation transaction backed by a
 * stateful HTTP session. Supports read-your-own-writes, streaming batch inserts,
 * savepoints, BEGIN READ ONLY, and Symbol.asyncDispose auto-rollback.
 */
export class Tx {
  private readonly session: Session;
  private readonly ownsSession: boolean;
  private readonly readOnly: boolean;
  private readonly timeoutMs: number;
  private readonly headers?: Readonly<Record<string, string>>;
  private done = false;

  constructor(
    session: Session,
    ownsSession: boolean,
    readOnly: boolean,
    timeoutMs: number,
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

  /** Executes a SQL statement immediately inside the transaction. */
  async exec(sql: string, opts: QueryOptions = {}): Promise<void> {
    this.assertOpen();
    if (!stripTrailingSemicolons(sql).trim()) {
      throw new Error("coordinatordb: empty statement in transaction");
    }
    await this.session.exec(sql, this.mergeQueryOpts(opts, false));
  }

  /** Executes a SQL query immediately inside the transaction (sees uncommitted writes). */
  async query<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<Rows<T>> {
    this.assertOpen();
    return this.session.query<T>(sql, this.mergeQueryOpts(opts, false));
  }

  /** Executes a query inside the transaction and returns all rows as an array. */
  async queryAll<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<T[]> {
    const rows = await this.query<T>(sql, opts);
    return rows.toArray();
  }

  /** Executes a query inside the transaction expecting exactly one row. */
  async queryOne<T = Record<string, unknown>>(sql: string, opts: QueryOptions = {}): Promise<T> {
    const rows = await this.query<T>(sql, opts);
    return rows.one();
  }

  /** Executes a query inside the transaction expecting zero or one row. */
  async queryMaybeOne<T = Record<string, unknown>>(
    sql: string,
    opts: QueryOptions = {}
  ): Promise<T | null> {
    const rows = await this.query<T>(sql, opts);
    return rows.maybeOne();
  }

  /** Executes a single-column single-row scalar query inside the transaction. */
  async queryScalar<S = unknown>(sql: string, opts: QueryOptions = {}): Promise<S> {
    const rows = await this.query(sql, opts);
    return rows.scalar<S>();
  }

  /** Exports query results inside this transaction in any of the 22 CoordinatorDB formats. */
  async exportStream(
    sql: string,
    format: FormatName,
    opts: QueryOptions = {}
  ): Promise<ReadableStream<Uint8Array>> {
    this.assertOpen();
    return this.session.exportStream(sql, format, this.mergeQueryOpts(opts, false));
  }

  /** Exports query results inside this transaction and collects the bytes into a Uint8Array. */
  async exportBytes(
    sql: string,
    format: FormatName,
    opts: QueryOptions = {}
  ): Promise<Uint8Array> {
    this.assertOpen();
    return this.session.exportBytes(sql, format, this.mergeQueryOpts(opts, false));
  }

  /** Streams pre-formatted rows (JSONLines, Parquet, CSV, etc.) into CoordinatorDB inside this transaction. */
  async insertStream(
    insertSQL: string,
    format: FormatName,
    body: InsertBodyInput,
    opts: QueryOptions = {}
  ): Promise<void> {
    this.assertOpen();
    if (this.readOnly) {
      throw new CoordinatorError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot execute INSERT inside a read-only transaction",
        httpStatus: 403,
      });
    }
    await this.session.insertStream(insertSQL, format, body, this.mergeQueryOpts(opts, true));
  }

  /** Starts a streaming batch INSERT participating in this transaction. */
  prepareBatch(insertSQL: string, opts: BatchOptions = {}): Batch {
    this.assertOpen();
    if (this.readOnly) {
      throw new CoordinatorError({
        code: ErrorCode.ReadOnly,
        errorName: "READ_ONLY",
        message: "Cannot prepare batch INSERT inside a read-only transaction",
        httpStatus: 403,
      });
    }
    const merged: BatchOptions = {
      ...opts,
      timeoutMs: opts.timeoutMs ?? this.timeoutMs,
      headers: this.headers ? { ...this.headers, ...opts.headers } : opts.headers,
    };
    return this.session.prepareBatch(insertSQL, merged);
  }

  /** Creates a named savepoint ("SAVEPOINT <name>"). */
  async savepoint(name: string, signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    assertSavepointName(name);
    await this.session.exec(`SAVEPOINT ${quoteIdentifier(name)}`, this.mergeQueryOpts({ signal }, true));
  }

  /** Rolls back changes made after the named savepoint ("ROLLBACK TO SAVEPOINT <name>"). */
  async rollbackTo(name: string, signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    assertSavepointName(name);
    await this.session.exec(
      `ROLLBACK TO SAVEPOINT ${quoteIdentifier(name)}`,
      this.mergeQueryOpts({ signal }, true)
    );
  }

  /** Releases a named savepoint ("RELEASE SAVEPOINT <name>"). */
  async releaseSavepoint(name: string, signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    assertSavepointName(name);
    await this.session.exec(
      `RELEASE SAVEPOINT ${quoteIdentifier(name)}`,
      this.mergeQueryOpts({ signal }, true)
    );
  }

  /** Commits the transaction and closes the underlying session if owned. */
  async commit(signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    try {
      await this.session.exec("COMMIT", this.mergeQueryOpts({ signal }, true));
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
          await this.session.exec("ROLLBACK", this.mergeQueryOpts({ signal }, true));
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

  private mergeQueryOpts(opts: QueryOptions, forcePost: boolean): QueryOptions {
    return {
      ...opts,
      timeoutMs: opts.timeoutMs ?? this.timeoutMs,
      headers: this.headers ? { ...this.headers, ...opts.headers } : opts.headers,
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

export async function startTxOnSession(
  session: Session,
  ownsSession: boolean,
  readOnly: boolean,
  opts: TxOptions
): Promise<Tx> {
  validateTxIsolation(opts.isolation);
  const beginSQL = readOnly ? "BEGIN READ ONLY" : "BEGIN";
  try {
    await session.exec(beginSQL, {
      database: opts.database,
      readOnly: false,
      timeoutMs: opts.timeoutMs ?? 0,
      headers: opts.headers,
      signal: opts.signal,
    });
  } catch (err) {
    if (ownsSession) {
      await session.close().catch(() => {});
    }
    throw err;
  }
  return new Tx(session, ownsSession, readOnly, opts.timeoutMs ?? 0, opts.headers);
}

export async function runTxWithRetries<R>(
  opts: TxOptions,
  begin: () => Promise<Tx>,
  fn: (tx: Tx) => Promise<R>
): Promise<R> {
  const maxRetries = opts.maxRetries && opts.maxRetries > 0 ? opts.maxRetries : 0;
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
    let tx: Tx;
    try {
      tx = await begin();
    } catch (err) {
      lastErr = err;
      if (isErrorCode(err, ErrorCode.TransactionConflict) && attempt < maxRetries) {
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
      if (isErrorCode(err, ErrorCode.TransactionConflict) && attempt < maxRetries) {
        continue;
      }
      throw err;
    }
  }
  throw lastErr;
}
