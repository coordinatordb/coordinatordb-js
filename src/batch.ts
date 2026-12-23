import { createClosedError, createInvalidConfigError } from "./errors.js";
import { buildInsertPrefix } from "./executor.js";
import { Format } from "./formats.js";
import {
  formatSettingsRecord,
  validateQueryId,
  type BatchOptions,
} from "./options.js";
import { InsertResult, type ResponseMeta } from "./results.js";
import {
  extractInsertColumnList,
  formatHTTPParam,
  formatSQLLiteral,
  leadingKeyword,
  stripTrailingSemicolons,
  trailingFormatClauseStart,
} from "./sql.js";
import type { InsertRequest, InsertResponse } from "./transport.js";
import { escapeTSVBytes } from "./tsv.js";

const UTF8_ENCODER = new TextEncoder();

export interface BatchSubmitter {
  readonly defaultDatabase: string;
  readonly defaultEndpoint: string;
  readonly defaultTimeoutMs?: number;
  submitInsert(req: InsertRequest): Promise<InsertResponse>;
}

/**
 * O(1)-memory streaming batch INSERT builder backed by a Web `TransformStream`,
 * avoiding `TOO_MANY_PARTS` on MergeColumns tables.
 *
 * @example
 * ```ts
 * const batch = db.batch("events", { columns: ["id", "kind"], batchSize: 5_000 });
 * for (let i = 1; i <= 10_000; i++) {
 *   await batch.append(i, "purchase");
 * }
 * const res = await batch.send();
 * console.log(`Sent ${res.rowsSent} rows in ${res.batches} batches`);
 * ```
 */
export class Batch {
  private readonly submitter: BatchSubmitter;
  private readonly query: string;
  private readonly columns: readonly string[];
  private readonly format: typeof Format.SQLValues | typeof Format.TSV;
  private readonly batchSize: number;
  private readonly database: string;
  private readonly timeoutMs?: number;
  private readonly headers?: Readonly<Record<string, string>>;
  private readonly settings?: Readonly<Record<string, string>>;
  private readonly queryId?: string;
  private readonly signal?: AbortSignal;

  private writer: WritableStreamDefaultWriter<Uint8Array> | null = null;
  private inFlightPromise: Promise<InsertResponse> | null = null;
  private pending = 0;
  private sent = 0;
  private batchesSent = 0;
  private totalDurationMs = 0;
  private lastMeta: ResponseMeta;
  private closed = false;
  private aborted = false;
  private firstErr: unknown = null;

  constructor(submitter: BatchSubmitter, target: string, opts: BatchOptions = {}) {
    const format = opts.format ?? Format.SQLValues;
    if (format !== Format.SQLValues && format !== Format.TSV) {
      throw createInvalidConfigError(
        `unsupported batch format ${JSON.stringify(format)} (supported: Format.SQLValues, Format.TSV)`
      );
    }
    const { prefix, columns } = normalizeBatchTarget(target, format, opts.columns);

    this.submitter = submitter;
    this.query = prefix;
    this.columns = columns;
    this.format = format;
    this.batchSize = opts.batchSize && opts.batchSize > 0 ? opts.batchSize : 0;
    this.database = opts.database ?? submitter.defaultDatabase;
    this.timeoutMs = opts.timeoutMs !== undefined ? opts.timeoutMs : submitter.defaultTimeoutMs;
    this.headers = opts.headers;
    this.settings = formatSettingsRecord(opts.settings);
    this.queryId = opts.queryId !== undefined ? validateQueryId(opts.queryId) : undefined;
    this.signal = opts.signal;
    this.lastMeta = {
      endpoint: submitter.defaultEndpoint,
      durationMs: 0,
      httpStatus: 200,
    };
  }

  /**
   * Returns the total number of rows confirmed inserted by the server so far.
   *
   * @returns Number of committed rows across flushed batches.
   * @example
   * ```ts
   * await batch.flush();
   * console.log(batch.rowsSent());
   * ```
   */
  rowsSent(): number {
    return this.sent;
  }

  /**
   * Appends a single row of positional values to the streaming batch,
   * auto-flushing if `batchSize` is reached.
   *
   * @param values - One or more column values in table/column order.
   * @returns Promise resolving once the row is written (and flushed if `batchSize` triggered).
   * @example
   * ```ts
   * await batch.append(1, "signup", Decimal.parse("0.00"));
   * ```
   */
  async append(...values: unknown[]): Promise<void> {
    if (this.closed || this.aborted) {
      throw createClosedError("Batch");
    }
    if (this.firstErr !== null) {
      throw this.firstErr;
    }
    if (values.length === 0) {
      throw new Error("coordinatordb: Batch.append requires at least one value");
    }

    this.ensureStream();
    const rowBytes =
      this.format === Format.TSV ? encodeTSVRow(values) : encodeValuesRow(values);

    try {
      await this.writer!.write(rowBytes);
    } catch (writeErr) {
      throw await this.handleWriteError(writeErr);
    }

    this.pending++;
    if (this.batchSize > 0 && this.pending >= this.batchSize) {
      await this.flushInternal();
    }
  }

  /**
   * Appends an object row, matching explicit column names from the batch target
   * or `BatchOptions.columns` if present, or `Object.values(row)` otherwise.
   *
   * @param row - Column-keyed row object.
   * @returns Promise resolving once the row is written.
   * @example
   * ```ts
   * await batch.appendObject({ id: 1, kind: "signup" });
   * ```
   */
  async appendObject(row: Record<string, unknown>): Promise<void> {
    if (!row || typeof row !== "object") {
      throw new Error("coordinatordb: Batch.appendObject requires a non-null object");
    }
    if (this.columns.length > 0) {
      const values = this.columns.map((col) => {
        if (col in row) return row[col];
        const lower = col.toLowerCase();
        for (const key of Object.keys(row)) {
          if (key.toLowerCase() === lower) return row[key];
        }
        return undefined;
      });
      await this.append(...values);
    } else {
      await this.append(...Object.values(row));
    }
  }

  /**
   * Finishes the current in-flight INSERT HTTP request and waits for server
   * acknowledgment while keeping the batch open for subsequent rows.
   *
   * @returns Promise resolving once the current chunk is acknowledged.
   * @example
   * ```ts
   * await batch.append(1, "signup");
   * await batch.flush();
   * ```
   */
  async flush(): Promise<void> {
    if (this.closed || this.aborted) {
      throw createClosedError("Batch");
    }
    if (this.firstErr !== null) {
      throw this.firstErr;
    }
    await this.flushInternal();
  }

  /**
   * Flushes any remaining buffered rows, waits for server acknowledgment,
   * closes the batch, and returns an {@link InsertResult}.
   *
   * @returns Promise resolving to {@link InsertResult} with total `rowsSent` and `batches`.
   * @example
   * ```ts
   * const res = await batch.send();
   * console.log(res.rowsSent, res.batches);
   * ```
   */
  async send(): Promise<InsertResult> {
    if (this.aborted) {
      throw createClosedError("Batch");
    }
    if (this.closed) {
      if (this.firstErr !== null) throw this.firstErr;
      return this.buildResult();
    }
    try {
      await this.flushInternal();
    } finally {
      this.closed = true;
    }
    return this.buildResult();
  }

  /**
   * Cancels any in-flight streaming INSERT without committing pending rows.
   * Safe to call multiple times or in `finally` / `await using`.
   *
   * @returns Promise resolving once the stream is aborted.
   * @example
   * ```ts
   * try {
   *   await batch.append(1, "signup");
   *   await batch.send();
   * } catch (err) {
   *   await batch.abort();
   *   throw err;
   * }
   * ```
   */
  async abort(): Promise<void> {
    if (this.closed || this.aborted) return;
    this.aborted = true;
    if (this.writer) {
      const w = this.writer;
      const p = this.inFlightPromise;
      this.writer = null;
      this.inFlightPromise = null;
      this.pending = 0;
      await w.abort(new Error("coordinatordb: batch aborted")).catch(() => {});
      await p?.catch(() => {});
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.abort();
  }

  private buildResult(): InsertResult {
    return new InsertResult({
      rowsSent: this.sent,
      batches: this.batchesSent,
      meta: {
        endpoint: this.lastMeta.endpoint,
        durationMs: this.totalDurationMs,
        httpStatus: this.lastMeta.httpStatus,
        inTransaction: this.lastMeta.inTransaction,
        queryId: this.lastMeta.queryId,
      },
    });
  }

  private ensureStream(): void {
    if (this.writer) return;
    const stream = new TransformStream<Uint8Array, Uint8Array>();
    this.writer = stream.writable.getWriter();

    const req: InsertRequest = {
      database: this.database,
      query: this.query,
      settings: this.settings,
      headers: this.headers,
      queryId: this.queryId,
      body: stream.readable,
      timeoutMs: this.timeoutMs,
      signal: this.signal,
    };

    // Start streaming HTTP POST immediately; errors are collected in flushInternal / handleWriteError.
    this.inFlightPromise = this.submitter.submitInsert(req);
    this.inFlightPromise.catch(() => {});
  }

  private async flushInternal(): Promise<void> {
    if (!this.writer) {
      if (this.firstErr !== null) throw this.firstErr;
      return;
    }
    const w = this.writer;
    const p = this.inFlightPromise!;
    const flushedRows = this.pending;
    this.writer = null;
    this.inFlightPromise = null;
    this.pending = 0;

    let closeErr: unknown = null;
    try {
      await w.close();
    } catch (err) {
      closeErr = err;
    }

    let resp: InsertResponse;
    try {
      resp = await p;
    } catch (serverErr) {
      this.firstErr = serverErr;
      throw serverErr;
    }

    if (closeErr !== null) {
      this.firstErr = closeErr;
      throw closeErr;
    }

    this.sent += flushedRows;
    this.batchesSent += 1;
    this.totalDurationMs += resp?.durationMs ?? 0;
    if (resp) {
      this.lastMeta = {
        endpoint: resp.endpoint,
        durationMs: resp.durationMs,
        httpStatus: resp.statusCode,
        inTransaction: resp.inTransaction,
        queryId: resp.queryId,
      };
    }
  }

  private async handleWriteError(writeErr: unknown): Promise<unknown> {
    const w = this.writer;
    const p = this.inFlightPromise;
    this.writer = null;
    this.inFlightPromise = null;
    this.pending = 0;

    if (w) {
      await w.abort(writeErr).catch(() => {});
    }
    if (p) {
      try {
        await p;
      } catch (serverErr) {
        this.firstErr = serverErr;
        return serverErr;
      }
    }
    this.firstErr = writeErr;
    return writeErr;
  }
}

function encodeValuesRow(values: unknown[]): Uint8Array {
  const parts = values.map((v) => formatSQLLiteral(v));
  return UTF8_ENCODER.encode(`(${parts.join(",")})\n`);
}

function encodeTSVRow(values: unknown[]): Uint8Array {
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (let i = 0; i < values.length; i++) {
    if (i > 0) {
      chunks.push(TAB_BYTE);
      total += 1;
    }
    const v = values[i];
    if (v === null || v === undefined) {
      chunks.push(NULL_TSV_BYTES);
      total += 2;
    } else if (v instanceof Uint8Array) {
      const escaped = escapeTSVBytes(v);
      chunks.push(escaped);
      total += escaped.length;
    } else {
      const text = formatHTTPParam(v);
      const escaped = escapeTSVBytes(UTF8_ENCODER.encode(text));
      chunks.push(escaped);
      total += escaped.length;
    }
  }
  chunks.push(NEWLINE_BYTE);
  total += 1;

  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}

const TAB_BYTE = new Uint8Array([0x09]);
const NEWLINE_BYTE = new Uint8Array([0x0a]);
const NULL_TSV_BYTES = new Uint8Array([0x5c, 0x4e]); // \N

function normalizeBatchTarget(
  target: string,
  format: string,
  explicitColumns?: readonly string[]
): { prefix: string; columns: string[] } {
  const trimmedRaw = stripTrailingSemicolons(target).trim();
  if (!trimmedRaw) {
    throw createInvalidConfigError("batch target cannot be empty");
  }

  let trimmed = trimmedRaw;
  if (leadingKeyword(trimmed) !== "INSERT") {
    // Target is a table name: quote safely via quoteIdentifier (CLIENT_CONTRACT.md §9.2).
    const prefix = buildInsertPrefix(trimmedRaw, explicitColumns);
    return {
      prefix: `${prefix} FORMAT ${format}`,
      columns: explicitColumns ? [...explicitColumns] : [],
    };
  }

  const fmtStart = trailingFormatClauseStart(trimmed);
  if (fmtStart >= 0) {
    trimmed = trimmed.slice(0, fmtStart).trim();
  } else if (/\s+VALUES$/i.test(trimmed)) {
    trimmed = trimmed.replace(/\s+VALUES$/i, "").trim();
  }

  const extracted = extractInsertColumnList(trimmed);
  const columns = explicitColumns && explicitColumns.length > 0 ? [...explicitColumns] : extracted;
  return { prefix: `${trimmed} FORMAT ${format}`, columns };
}
