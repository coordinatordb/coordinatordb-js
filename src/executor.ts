import type { Batch } from "./batch.js";
import { createInvalidConfigError } from "./errors.js";
import { Format, type FormatName } from "./formats.js";
import type { BatchOptions, SettingValue } from "./options.js";
import {
  ExportResult,
  InsertResult,
  type ExecResult,
  type ExportResultInit,
} from "./results.js";
import type { QueryResult, RowHydrator } from "./rows.js";
import { quoteIdentifier } from "./sql.js";
import type { SqlInput } from "./sql-builder.js";
import type { InsertBodyInput, InsertResponse } from "./transport.js";

/**
 * Auto-detected query parameter argument:
 * - Array -> positional `?` arguments formatted as safe CoordinatorDB SQL literals
 * - Plain object -> HTTP `param_<name>` named parameters (`{name:Type}`, `:name`, `@name`)
 *
 * @example
 * ```ts
 * // Positional '?' arguments
 * await db.query("SELECT * FROM events WHERE kind = ? LIMIT ?", ["purchase", 10]);
 *
 * // Named HTTP param_* bindings
 * await db.query("SELECT * FROM events WHERE amount >= {min:UInt64}", { min: 100 });
 * ```
 */
export type QueryParams = readonly unknown[] | Readonly<Record<string, unknown>>;

/**
 * Per-call execution overrides for {@link Executor.query}, {@link Executor.queryAs},
 * {@link Executor.exec}, and {@link Executor.export}.
 *
 * @example
 * ```ts
 * const res = await db.query("SELECT * FROM events WHERE id > ?", [10], {
 *   database: "analytics",
 *   readOnly: true,
 *   timeoutMs: 5_000,
 *   queryId: "dashboard-top-events",
 *   settings: { max_workers: 4 },
 * });
 * ```
 */
export interface RequestOptions {
  /** Override target database for this request. */
  database?: string;
  /** Execute via HTTP GET (true) or HTTP POST (false). */
  readOnly?: boolean;
  /** Explicit named SQL bind parameters (useful when mixing named and positional in one SQL). */
  params?: Readonly<Record<string, unknown>>;
  /** Explicit positional '?' arguments (useful when mixing named and positional in one SQL). */
  args?: readonly unknown[];
  /** Extra HTTP headers for this request. */
  headers?: Readonly<Record<string, string>>;
  /** Per-request CoordinatorDB engine SETTINGS (merged over client-scoped settings; per-request wins). */
  settings?: Readonly<Record<string, SettingValue>>;
  /** Query correlation ID sent in X-CoordinatorDB-Query-Id header. */
  queryId?: string;
  /** Per-request timeout in milliseconds (0 disables timeout). */
  timeoutMs?: number;
  /** Optional AbortSignal for request cancellation. */
  signal?: AbortSignal;
  /** When true, String/FixedString columns decode as lossless Uint8Array instead of UTF-8 string. */
  rawStrings?: boolean;
  /** When true (default), Int64/UInt64 decode as bigint; when false, decode as number. */
  bigIntUInt64?: boolean;
}

/**
 * Single row accepted by {@link Executor.insert}: either a positional value
 * tuple or a column-keyed plain object.
 *
 * @example
 * ```ts
 * const positional: InsertRow = [1, "signup", 0];
 * const keyed: InsertRow = { id: 1, kind: "signup", amount: 0 };
 * ```
 */
export type InsertRow = readonly unknown[] | Readonly<Record<string, unknown>>;

/**
 * Payload accepted by {@link Executor.insert}: row arrays/iterables/async-iterables
 * OR raw formatted bytes/streams (`Uint8Array`, `string`, `ReadableStream`).
 *
 * @example
 * ```ts
 * await db.insert("events", [{ id: 1, kind: "signup" }]);
 * await db.insert("events", '{"id":2,"kind":"click"}\n', { format: Format.JSONLines });
 * ```
 */
export type InsertData =
  | InsertBodyInput
  | Iterable<InsertRow>
  | AsyncIterable<InsertRow | Uint8Array | string>;

/**
 * Per-call options for {@link Executor.insert}.
 *
 * @example
 * ```ts
 * await db.insert("events", rows, {
 *   columns: ["id", "kind", "amount"],
 *   batchSize: 5_000,
 *   settings: { async_insert: true, wait_for_async_insert: true },
 *   queryId: "ingest-batch-1",
 * });
 * ```
 */
export interface InsertOptions {
  /** Override target database for this insert. */
  database?: string;
  /** Explicit column names (quoted via quoteIdentifier) when inserting into a table. */
  columns?: readonly string[];
  /** Wire format: defaults to Format.SQLValues for row iterables; required for raw bytes/streams. */
  format?: FormatName;
  /** Auto-flush every N rows when inserting row iterables (0 streams all rows in one request). */
  batchSize?: number;
  /** Named SQL bind parameters if applicable. */
  params?: Readonly<Record<string, unknown>>;
  /** Extra HTTP headers for this request. */
  headers?: Readonly<Record<string, string>>;
  /** Per-request CoordinatorDB engine SETTINGS (e.g. async_insert, wait_for_async_insert). */
  settings?: Readonly<Record<string, SettingValue>>;
  /** Query correlation ID sent in X-CoordinatorDB-Query-Id header. */
  queryId?: string;
  /** Per-request timeout in milliseconds. */
  timeoutMs?: number;
  /** Optional AbortSignal for cancellation. */
  signal?: AbortSignal;
  /** Override readOnly flag. */
  readOnly?: boolean;
}

/**
 * Unified 5-method execution interface implemented identically by `Client`,
 * `Session`, and `Tx`, allowing application and repository code to run
 * transparently statelessly, inside a stateful `Session`, or inside an ACID
 * transaction.
 *
 * @example
 * ```ts
 * import { sql, type Executor } from "@coordinatordb/client";
 *
 * async function countByKind(ex: Executor, kind: string): Promise<bigint> {
 *   const res = await ex.query(sql`SELECT count() FROM events WHERE kind = ${kind}`);
 *   return res.scalar<bigint>();
 * }
 * ```
 */
export interface Executor<TExport extends ExportResult = ExportResult> {
  /**
   * Executes a result-producing SQL query and returns a lazy O(1)-memory {@link QueryResult}.
   *
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides (database, timeout, settings, queryId, signal).
   * @returns Promise resolving to a streaming {@link QueryResult}.
   * @example
   * ```ts
   * const rows = await (
   *   await ex.query<{ id: bigint; kind: string }>(
   *     sql`SELECT id, kind FROM events WHERE kind = ${"purchase"}`
   *   )
   * ).all();
   * ```
   */
  query<T = Record<string, unknown>>(
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<T>>;

  /**
   * Executes a result-producing SQL query and hydrates every row via an ES class
   * constructor or mapper function in O(1) streaming memory.
   *
   * @param ctorOrMapper - ES class constructor (`new Ctor(row)`) or mapper function (`(row) => U`).
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a typed streaming {@link QueryResult}.
   * @example
   * ```ts
   * const labels = await (
   *   await ex.queryAs((r) => `${r.kind}#${r.id}`, sql`SELECT id, kind FROM events`)
   * ).all();
   * ```
   */
  queryAs<U>(
    ctorOrMapper: RowHydrator<U>,
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<U>>;

  /**
   * Executes a DDL, DML, or control statement and drains the response stream to
   * surface mid-stream errors.
   *
   * @param sql - SQL statement string or composable {@link SqlFragment}.
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to {@link ExecResult} with execution metadata.
   * @example
   * ```ts
   * const res = await ex.exec(sql`DELETE FROM events WHERE id = ${42}`);
   * console.log(res.durationMs, res.endpoint);
   * ```
   */
  exec(
    sql: SqlInput,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<ExecResult>;

  /**
   * Inserts row arrays/iterables (`Format.SQLValues` default) or raw formatted
   * bytes/streams into a table (identifier safely quoted).
   *
   * @param table - Target table name (quoted automatically).
   * @param data - Row iterable/async-iterable or raw bytes/string/`ReadableStream`.
   * @param options - Optional columns, format, batchSize, settings, and request overrides.
   * @returns Promise resolving to {@link InsertResult} with row and batch counts.
   * @example
   * ```ts
   * const res = await ex.insert("events", [
   *   { id: 1, kind: "signup" },
   *   { id: 2, kind: "purchase" },
   * ]);
   * console.log(res.rowsSent);
   * ```
   */
  insert(
    table: string,
    data: InsertData,
    options?: InsertOptions
  ): Promise<InsertResult>;

  /**
   * Opens an O(1)-memory streaming {@link Batch} targeting a table name or
   * explicit `INSERT INTO ...` statement.
   *
   * @param target - Table name (quoted automatically) or `INSERT INTO ...` prefix.
   * @param options - Optional columns, `batchSize`, wire format, settings, and signal.
   * @returns A new streaming {@link Batch} builder.
   * @example
   * ```ts
   * const batch = ex.batch("events", { columns: ["id", "kind"], batchSize: 5_000 });
   * await batch.append(1, "signup");
   * const res = await batch.send();
   * ```
   */
  batch(target: string, options?: BatchOptions): Batch;

  /**
   * Streams arbitrary SQL output in any of the 23 CoordinatorDB formats without
   * buffering the full response in memory.
   *
   * @param sql - SQL query string or composable {@link SqlFragment}.
   * @param format - Target output format (e.g. `Format.Parquet`, `Format.JSONLines`).
   * @param params - Optional positional `?` array or named `param_*` object.
   * @param options - Optional per-request overrides.
   * @returns Promise resolving to a streaming {@link ExportResult} (or `NodeExportResult` in Node.js).
   * @example
   * ```ts
   * const exp = await ex.export(sql`SELECT * FROM events ORDER BY id`, Format.JSONLines);
   * const bytes = await exp.bytes();
   * ```
   */
  export(
    sql: SqlInput,
    format: FormatName,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<TExport>;
}

/** @internal Runtime factory creating ExportResult (Web) or NodeExportResult (Node.js). */
export type ExportResultFactory<TExport extends ExportResult = ExportResult> = (
  init: ExportResultInit
) => TExport;

/** @internal Universal Web/Edge ExportResult factory (zero filesystem helpers). */
export const defaultExportResultFactory: ExportResultFactory<ExportResult> = (init) =>
  new ExportResult(init);

/** Resolves auto-detected positional/named params combined with explicit RequestOptions. */
export function resolveParamsAndOptions(
  params?: QueryParams,
  options?: RequestOptions
): {
  args?: readonly unknown[];
  namedParams?: Readonly<Record<string, unknown>>;
  options: RequestOptions;
} {
  const opts = options ?? {};
  let args: readonly unknown[] | undefined = opts.args;
  let namedParams: Readonly<Record<string, unknown>> | undefined = opts.params;

  if (params !== undefined) {
    if (Array.isArray(params)) {
      args = opts.args ? [...params, ...opts.args] : params;
    } else if (isPlainObject(params)) {
      namedParams = opts.params ? { ...params, ...opts.params } : params;
    } else {
      throw createInvalidConfigError(
        "params must be an array (positional '?') or a plain object (named param_*)"
      );
    }
  }

  return { args, namedParams, options: opts };
}

export function isPlainObject(v: unknown): v is Record<string, unknown> {
  if (typeof v !== "object" || v === null || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
}

export function buildInsertPrefix(table: string, columns?: readonly string[]): string {
  const trimmed = table.trim();
  if (!trimmed) {
    throw createInvalidConfigError("table name cannot be empty");
  }
  const quotedTable = quoteIdentifier(trimmed);
  if (columns && columns.length > 0) {
    const quotedCols = columns.map((c) => {
      if (!c || !c.trim()) {
        throw createInvalidConfigError("column name cannot be empty");
      }
      return quoteIdentifier(c);
    });
    return `INSERT INTO ${quotedTable} (${quotedCols.join(", ")})`;
  }
  return `INSERT INTO ${quotedTable}`;
}

export interface InsertExecutorHooks {
  readonly defaultEndpoint: string;
  submitRaw(
    queryPrefix: string,
    body: InsertBodyInput,
    options: InsertOptions
  ): Promise<InsertResponse>;
  createBatch(target: string, options: BatchOptions): Batch;
}

/** Shared O(1)-memory insert implementation used by Client, Session, and Tx. */
export async function executeInsert(
  hooks: InsertExecutorHooks,
  table: string,
  data: InsertData,
  options: InsertOptions = {}
): Promise<InsertResult> {
  if (!table || !table.trim()) {
    throw createInvalidConfigError("table name cannot be empty");
  }

  // Case 1: Raw bytes, string, or ReadableStream -> direct streaming formatted INSERT.
  if (typeof data === "string" || data instanceof Uint8Array || data instanceof ReadableStream) {
    const format = options.format;
    if (!format) {
      throw createInvalidConfigError(
        "insert() with raw Uint8Array, string, or ReadableStream requires options.format"
      );
    }
    const prefix = `${buildInsertPrefix(table, options.columns)} FORMAT ${format}`;
    const resp = await hooks.submitRaw(prefix, data, options);
    return new InsertResult({
      rowsSent: 0,
      batches: 1,
      meta: {
        endpoint: resp.endpoint,
        durationMs: resp.durationMs,
        httpStatus: resp.statusCode,
        inTransaction: resp.inTransaction,
        queryId: resp.queryId,
      },
    });
  }

  // Case 2: Sync iterable of rows (Array, Set, Generator, etc.)
  if (isSyncIterable(data)) {
    const rowFormat = resolveRowBatchFormat(options.format);
    let batch: Batch | null = null;
    try {
      for (const row of data) {
        if (!batch) {
          const inferredCols =
            !options.columns && !Array.isArray(row) && isPlainObject(row)
              ? Object.keys(row)
              : options.columns;
          batch = hooks.createBatch(table, {
            database: options.database,
            columns: inferredCols,
            batchSize: options.batchSize,
            timeoutMs: options.timeoutMs,
            format: rowFormat,
            headers: options.headers,
            settings: options.settings,
            queryId: options.queryId,
            signal: options.signal,
          });
        }
        await appendRowToBatch(batch, row);
      }
      if (!batch) {
        return new InsertResult({
          rowsSent: 0,
          batches: 0,
          meta: {
            endpoint: hooks.defaultEndpoint,
            durationMs: 0,
            httpStatus: 200,
          },
        });
      }
      return await batch.send();
    } catch (err) {
      await batch?.abort().catch(() => {});
      throw err;
    }
  }

  // Case 3: AsyncIterable — could yield raw chunks (Uint8Array | string) OR row objects/arrays.
  if (isAsyncIterable(data)) {
    const iterator = data[Symbol.asyncIterator]();
    const first = await iterator.next();
    if (first.done) {
      return new InsertResult({
        rowsSent: 0,
        batches: 0,
        meta: {
          endpoint: hooks.defaultEndpoint,
          durationMs: 0,
          httpStatus: 200,
        },
      });
    }

    if (typeof first.value === "string" || first.value instanceof Uint8Array) {
      const format = options.format;
      if (!format) {
        await iterator.return?.().catch(() => {});
        throw createInvalidConfigError(
          "insert() with AsyncIterable of raw bytes/strings requires options.format"
        );
      }
      const prefix = `${buildInsertPrefix(table, options.columns)} FORMAT ${format}`;
      const replayed: AsyncIterable<Uint8Array | string> = {
        async *[Symbol.asyncIterator]() {
          try {
            yield first.value as Uint8Array | string;
            while (true) {
              const next = await iterator.next();
              if (next.done) break;
              yield next.value as Uint8Array | string;
            }
          } finally {
            await iterator.return?.().catch(() => {});
          }
        },
      };
      const resp = await hooks.submitRaw(prefix, replayed, options);
      return new InsertResult({
        rowsSent: 0,
        batches: 1,
        meta: {
          endpoint: resp.endpoint,
          durationMs: resp.durationMs,
          httpStatus: resp.statusCode,
          inTransaction: resp.inTransaction,
          queryId: resp.queryId,
        },
      });
    }

    const rowFormat = resolveRowBatchFormat(options.format);
    const firstRow = first.value as InsertRow;
    const inferredCols =
      !options.columns && !Array.isArray(firstRow) && isPlainObject(firstRow)
        ? Object.keys(firstRow)
        : options.columns;
    const batch = hooks.createBatch(table, {
      database: options.database,
      columns: inferredCols,
      batchSize: options.batchSize,
      timeoutMs: options.timeoutMs,
      format: rowFormat,
      headers: options.headers,
      settings: options.settings,
      queryId: options.queryId,
      signal: options.signal,
    });
    try {
      await appendRowToBatch(batch, firstRow);
      while (true) {
        const next = await iterator.next();
        if (next.done) break;
        await appendRowToBatch(batch, next.value as InsertRow);
      }
      return await batch.send();
    } catch (err) {
      await batch.abort().catch(() => {});
      await iterator.return?.().catch(() => {});
      throw err;
    }
  }

  throw createInvalidConfigError(
    "insert() data must be an array/iterable/async-iterable of rows or a Uint8Array/string/ReadableStream"
  );
}

function resolveRowBatchFormat(
  format?: FormatName
): typeof Format.SQLValues | typeof Format.TSV {
  if (!format || format === Format.SQLValues) {
    return Format.SQLValues;
  }
  if (format === Format.TSV) {
    return Format.TSV;
  }
  throw createInvalidConfigError(
    `row-iterable insert() supports Format.SQLValues or Format.TSV (got ${JSON.stringify(format)}); pass raw Uint8Array/string/ReadableStream for other formats`
  );
}

async function appendRowToBatch(batch: Batch, row: InsertRow): Promise<void> {
  if (Array.isArray(row)) {
    await batch.append(...row);
  } else if (isPlainObject(row)) {
    await batch.appendObject(row);
  } else {
    throw createInvalidConfigError("each row in insert() must be an array or plain object");
  }
}

function isSyncIterable(v: unknown): v is Iterable<InsertRow> {
  return (
    typeof v === "object" &&
    v !== null &&
    typeof (v as { [Symbol.iterator]?: unknown })[Symbol.iterator] === "function"
  );
}

function isAsyncIterable(v: unknown): v is AsyncIterable<InsertRow | Uint8Array | string> {
  return (
    typeof v === "object" &&
    v !== null &&
    typeof (v as { [Symbol.asyncIterator]?: unknown })[Symbol.asyncIterator] === "function"
  );
}
