import type { Batch } from "./batch.js";
import { createInvalidConfigError } from "./errors.js";
import { Format, type FormatName } from "./formats.js";
import type { BatchOptions } from "./options.js";
import {
  ExportResult,
  InsertResult,
  type ExecResult,
  type ExportResultInit,
} from "./results.js";
import type { QueryResult } from "./rows.js";
import { quoteIdentifier } from "./sql.js";
import type { InsertBodyInput, InsertResponse } from "./transport.js";

/**
 * Auto-detected query parameter argument:
 * - Array -> positional '?' arguments formatted as safe CoordinatorDB SQL literals
 * - Plain object -> HTTP param_<name> named parameters ({name:Type}, :name, @name)
 */
export type QueryParams = readonly unknown[] | Readonly<Record<string, unknown>>;

/** Per-call execution overrides for query(), exec(), and export(). */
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
  /** Per-request timeout in milliseconds (0 disables timeout). */
  timeoutMs?: number;
  /** Optional AbortSignal for request cancellation. */
  signal?: AbortSignal;
  /** When true, String/FixedString columns decode as lossless Uint8Array instead of UTF-8 string. */
  rawStrings?: boolean;
  /** When true (default), Int64/UInt64 decode as bigint; when false, decode as number. */
  bigIntUInt64?: boolean;
}

/** Single row accepted by insert(): positional value tuple or column-keyed object. */
export type InsertRow = readonly unknown[] | Readonly<Record<string, unknown>>;

/** Payload accepted by insert(): row arrays/iterables OR raw formatted bytes/streams. */
export type InsertData =
  | InsertBodyInput
  | Iterable<InsertRow>
  | AsyncIterable<InsertRow | Uint8Array | string>;

/** Options for insert(). */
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
  /** Per-request timeout in milliseconds. */
  timeoutMs?: number;
  /** Optional AbortSignal for cancellation. */
  signal?: AbortSignal;
  /** Override readOnly flag. */
  readOnly?: boolean;
}

/**
 * Unified 5-method execution interface implemented identically by Client, Session, and Tx
 * (CLIENT_CONTRACT.md §9.2), allowing application and repository code to run transparently
 * statelessly, inside a stateful Session, or inside an ACID transaction.
 */
export interface Executor<TExport extends ExportResult = ExportResult> {
  /** Executes a result-producing SQL query and returns a lazy O(1)-memory QueryResult<T>. */
  query<T = Record<string, unknown>>(
    sql: string,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<QueryResult<T>>;

  /** Executes a DDL/DML/control statement (draining body to surface mid-stream errors). */
  exec(
    sql: string,
    params?: QueryParams,
    options?: RequestOptions
  ): Promise<ExecResult>;

  /** Inserts row arrays/iterables or raw formatted bytes/streams into table (identifier safely quoted). */
  insert(
    table: string,
    data: InsertData,
    options?: InsertOptions
  ): Promise<InsertResult>;

  /** Opens an O(1)-memory streaming Batch targeting a table name or INSERT INTO statement. */
  batch(target: string, options?: BatchOptions): Batch;

  /** Streams arbitrary SQL output in any of the 23 CoordinatorDB formats without buffering. */
  export(
    sql: string,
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
