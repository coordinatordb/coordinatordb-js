import {
  createClosedError,
  createInvalidConfigError,
  createNoRowsError,
  createTooManyRowsError,
} from "./errors.js";
import type { ResponseMeta } from "./results.js";
import {
  TSVLineReader,
  parseTSVDataLine,
  parseTSVHeaderLine,
  unescapeTSVBytes,
  type TSVCell,
} from "./tsv.js";
import {
  CoordinatorDate,
  Decimal,
  parseColumnType,
  parseDateTime,
  type ColumnType,
} from "./types.js";

const UTF8_DECODER = new TextDecoder("utf-8");
const UTF8_ENCODER = new TextEncoder();

export interface QueryResultDecodeOptions {
  readonly rawStrings?: boolean;
  /** When true (default), Int64/UInt64 decode as bigint; when false, decode as number. */
  readonly bigIntUInt64?: boolean;
  /** Response metadata attached to this QueryResult. */
  readonly meta?: ResponseMeta;
  /** @internal Optional hook invoked once when the cursor is closed or fails initialization. */
  readonly onClose?: () => void;
}

const DEFAULT_META: ResponseMeta = {
  endpoint: "",
  durationMs: 0,
  httpStatus: 200,
};

/**
 * O(1)-memory streaming cursor over CoordinatorDB's tsv_with_column_names_and_types
 * response stream. Implements AsyncIterable<T> and Symbol.asyncDispose and provides
 * ergonomic collectors (all, one, first, scalar, column) plus ResponseMeta via meta().
 */
export class QueryResult<T = Record<string, unknown>> implements AsyncIterable<T> {
  private readonly tsv: TSVLineReader;
  private readonly cols: readonly string[];
  private readonly colTypes: readonly ColumnType[];
  private readonly rawStrings: boolean;
  private readonly bigIntUInt64: boolean;
  private readonly _meta: ResponseMeta;
  private readonly onClose?: () => void;
  private closed = false;
  private eof = false;

  private constructor(
    tsv: TSVLineReader,
    cols: string[],
    colTypes: ColumnType[],
    rawStrings: boolean,
    bigIntUInt64: boolean,
    meta: ResponseMeta,
    eof: boolean,
    onClose?: () => void
  ) {
    this.tsv = tsv;
    this.cols = cols;
    this.colTypes = colTypes;
    this.rawStrings = rawStrings;
    this.bigIntUInt64 = bigIntUInt64;
    this._meta = { ...meta };
    this.eof = eof;
    this.onClose = onClose;
  }

  /** Creates a QueryResult cursor by reading and validating the two TSV header lines. */
  static async create<T = Record<string, unknown>>(
    body: ReadableStream<Uint8Array>,
    contentType: string,
    opts?: QueryResultDecodeOptions
  ): Promise<QueryResult<T>> {
    const rawStrings = Boolean(opts?.rawStrings);
    const bigIntUInt64 = opts?.bigIntUInt64 ?? true;
    const meta = opts?.meta ?? DEFAULT_META;
    let notified = false;
    const notifyClose = opts?.onClose
      ? (): void => {
          if (!notified) {
            notified = true;
            opts.onClose!();
          }
        }
      : undefined;

    const ctLower = contentType.toLowerCase();
    const tsv = new TSVLineReader(body);

    try {
      if (ctLower.includes("text/tab-separated-values") && !ctLower.includes("header=present")) {
        const firstLine = await tsv.readLine();
        await tsv.close(0);
        if (firstLine === null) {
          return new QueryResult<T>(tsv, [], [], rawStrings, bigIntUInt64, meta, true, notifyClose);
        }
        throw new Error(
          `coordinatordb: query returned headerless TSV (${JSON.stringify(contentType)}, first line ${JSON.stringify(UTF8_DECODER.decode(firstLine))}); remove explicit FORMAT clause or use export()`
        );
      }

      const nameLine = await tsv.readLine();
      if (nameLine === null) {
        await tsv.close(0);
        return new QueryResult<T>(tsv, [], [], rawStrings, bigIntUInt64, meta, true, notifyClose);
      }
      const names = parseTSVHeaderLine(nameLine);

      const typeLine = await tsv.readLine();
      if (typeLine === null) {
        await tsv.close(0);
        throw new Error("coordinatordb: unexpected EOF while reading column types header");
      }
      const types = parseTSVHeaderLine(typeLine);

      const colTypes = names.map((name, idx) => parseColumnType(name, types[idx] ?? "String"));
      return new QueryResult<T>(tsv, names, colTypes, rawStrings, bigIntUInt64, meta, false, notifyClose);
    } catch (err) {
      await tsv.close(0).catch(() => {});
      notifyClose?.();
      throw err;
    }
  }

  /** Response metadata (endpoint, durationMs, httpStatus, inTransaction). */
  meta(): ResponseMeta {
    return this._meta;
  }

  /** Result column names in order. */
  columns(): string[] {
    return [...this.cols];
  }

  /** Parsed CoordinatorDB type metadata for every result column. */
  columnTypes(): ColumnType[] {
    return [...this.colTypes];
  }

  /** Reads the next row as a positional array of decoded values, or null at EOF. */
  async nextArray(): Promise<unknown[] | null> {
    if (this.closed) {
      throw createClosedError("QueryResult");
    }
    if (this.eof) {
      await this.close();
      return null;
    }

    const line = await this.tsv.readLine();
    if (line === null) {
      this.eof = true;
      await this.close();
      return null;
    }
    const cells = parseTSVDataLine(line, this.colTypes);
    const out = new Array<unknown>(this.colTypes.length);
    for (let i = 0; i < this.colTypes.length; i++) {
      out[i] = decodeCell(cells[i], this.colTypes[i], this.rawStrings, this.bigIntUInt64);
    }
    return out;
  }

  /** Reads the next row as an object keyed by column name, or null at EOF. */
  async next(): Promise<T | null> {
    const arr = await this.nextArray();
    if (arr === null) return null;
    const obj: Record<string, unknown> = {};
    for (let i = 0; i < this.cols.length; i++) {
      obj[this.cols[i]] = arr[i];
    }
    return obj as T;
  }

  /** Materializes all remaining rows into an array and closes the stream. */
  async all<R = T>(): Promise<R[]> {
    const out: R[] = [];
    try {
      while (true) {
        const row = await this.next();
        if (row === null) break;
        out.push(row as unknown as R);
      }
      return out;
    } finally {
      await this.close();
    }
  }

  /** Expects exactly one row and closes the stream; throws NO_ROWS or TOO_MANY_ROWS otherwise. */
  async one<R = T>(): Promise<R> {
    try {
      const first = await this.next();
      if (first === null) {
        throw createNoRowsError();
      }
      const second = await this.next();
      if (second !== null) {
        throw createTooManyRowsError();
      }
      return first as unknown as R;
    } finally {
      await this.close();
    }
  }

  /** Returns the first row, or null when 0 rows, cleanly closing any remaining stream. */
  async first<R = T>(): Promise<R | null> {
    try {
      const row = await this.next();
      return row as unknown as R | null;
    } finally {
      await this.close();
    }
  }

  /** Expects a single-row result and returns column 0, closing the stream. */
  async scalar<S = unknown>(): Promise<S> {
    try {
      const first = await this.nextArray();
      if (first === null) {
        throw createNoRowsError();
      }
      const second = await this.nextArray();
      if (second !== null) {
        throw createTooManyRowsError();
      }
      return first[0] as S;
    } finally {
      await this.close();
    }
  }

  /** Collects all values of a single column by name or 0-based index and closes the stream. */
  async column<C = unknown>(nameOrIdx: string | number): Promise<C[]> {
    try {
      let colIdx: number;
      if (typeof nameOrIdx === "number") {
        if (
          !Number.isInteger(nameOrIdx) ||
          nameOrIdx < 0 ||
          (this.cols.length > 0 && nameOrIdx >= this.cols.length)
        ) {
          throw createInvalidConfigError(
            `column index ${nameOrIdx} out of range (0..${Math.max(0, this.cols.length - 1)})`
          );
        }
        colIdx = nameOrIdx;
      } else {
        colIdx = this.cols.indexOf(nameOrIdx);
        if (colIdx < 0) {
          if (this.eof && this.cols.length === 0) {
            return [];
          }
          throw createInvalidConfigError(
            `unknown column ${JSON.stringify(nameOrIdx)} (available: ${this.cols.join(", ")})`
          );
        }
      }

      const out: C[] = [];
      while (true) {
        const arr = await this.nextArray();
        if (arr === null) break;
        out.push(arr[colIdx] as C);
      }
      return out;
    } finally {
      await this.close();
    }
  }

  /** Closes the stream, draining small tails so keep-alive connections are reused cleanly. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      await this.tsv.close(this.eof ? 0 : 512);
    } finally {
      this.onClose?.();
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<T> {
    try {
      while (true) {
        const row = await this.next();
        if (row === null) break;
        yield row;
      }
    } finally {
      await this.close();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/** Decodes a single TSVCell into its natural JS/TS value according to ColumnType. */
export function decodeCell(
  cell: TSVCell,
  colType: ColumnType,
  rawStrings = false,
  bigIntUInt64 = true
): unknown {
  if (cell.isNull || cell.data === null) {
    return null;
  }

  const base = colType.baseType.toUpperCase();
  if (rawStrings && (base === "STRING" || base === "FIXEDSTRING")) {
    return new Uint8Array(cell.data);
  }

  if (
    rawStrings &&
    (base === "ARRAY" || base === "QBIT" || base === "NESTED" || base === "MAP" || base === "TUPLE")
  ) {
    const rawStr = bytesToBinaryString(cell.data);
    switch (base) {
      case "ARRAY":
      case "QBIT":
        return decodeArrayText(rawStr, colType, true, bigIntUInt64);
      case "NESTED":
        return decodeNestedText(rawStr, colType, true, bigIntUInt64);
      case "MAP":
        return decodeMapText(rawStr, colType, true, bigIntUInt64);
      case "TUPLE":
        return decodeTupleText(rawStr, colType, true, bigIntUInt64);
    }
  }

  const text = UTF8_DECODER.decode(cell.data);
  switch (base) {
    case "NOTHING":
      return null;
    case "BOOL":
      return parseBoolText(text);
    case "INT8":
    case "INT16":
    case "INT32":
    case "UINT8":
    case "UINT16":
    case "UINT32":
      return Number.parseInt(text, 10);
    case "INT64":
    case "UINT64":
      return bigIntUInt64 ? BigInt(text.trim()) : Number(text.trim());
    case "INT128":
    case "UINT128":
    case "INT256":
    case "UINT256":
      return BigInt(text.trim());
    case "FLOAT16":
    case "BFLOAT16":
    case "FLOAT32":
    case "FLOAT64":
      return parseFloatText(text);
    case "DECIMAL":
      return Decimal.parse(text);
    case "DATE":
    case "DATE32":
      return CoordinatorDate.parse(text);
    case "DATETIME":
    case "DATETIME64":
      return parseDateTime(text, colType.timezone);
    case "UUID":
      return text.trim().toLowerCase();
    case "JSON":
      return JSON.parse(text);
    case "ARRAY":
    case "QBIT":
      return decodeArrayText(text, colType, rawStrings, bigIntUInt64);
    case "NESTED":
      return decodeNestedText(text, colType, rawStrings, bigIntUInt64);
    case "MAP":
      return decodeMapText(text, colType, rawStrings, bigIntUInt64);
    case "TUPLE":
      return decodeTupleText(text, colType, rawStrings, bigIntUInt64);
    default:
      return text;
  }
}

function parseBoolText(s: string): boolean {
  switch (s.trim().toLowerCase()) {
    case "true":
    case "1":
    case "t":
      return true;
    case "false":
    case "0":
    case "f":
      return false;
    default:
      throw new Error(`coordinatordb: cannot parse ${JSON.stringify(s)} as Bool`);
  }
}

function parseFloatText(s: string): number {
  switch (s.trim().toLowerCase()) {
    case "nan":
    case "+nan":
    case "-nan":
      return Number.NaN;
    case "inf":
    case "+inf":
    case "infinity":
    case "+infinity":
      return Number.POSITIVE_INFINITY;
    case "-inf":
    case "-infinity":
      return Number.NEGATIVE_INFINITY;
    default: {
      const n = Number(s.trim());
      if (Number.isNaN(n)) {
        throw new Error(`coordinatordb: cannot parse ${JSON.stringify(s)} as Float`);
      }
      return n;
    }
  }
}

function decodeArrayText(
  text: string,
  colType: ColumnType,
  rawStrings: boolean,
  bigIntUInt64: boolean
): unknown[] {
  const trimmed = text.trim();
  if (trimmed.length < 2 || trimmed[0] !== "[" || trimmed[trimmed.length - 1] !== "]") {
    throw new Error(`coordinatordb: invalid Array literal ${JSON.stringify(text)}`);
  }
  const inner = trimmed.slice(1, -1).trim();
  if (!inner) return [];
  const items = splitCompositeItems(inner);
  const elemType = colType.elementType ?? parseColumnType("", "String");
  return items.map((item) =>
    decodeCell(compositeItemToCell(item, rawStrings), elemType, rawStrings, bigIntUInt64)
  );
}

function decodeNestedText(
  text: string,
  colType: ColumnType,
  rawStrings: boolean,
  bigIntUInt64: boolean
): unknown[] {
  const trimmed = text.trim();
  if (trimmed.length < 2 || trimmed[0] !== "[" || trimmed[trimmed.length - 1] !== "]") {
    throw new Error(`coordinatordb: invalid Nested literal ${JSON.stringify(text)}`);
  }
  const inner = trimmed.slice(1, -1).trim();
  if (!inner) return [];
  const items = splitCompositeItems(inner);
  const tupleCol: ColumnType = {
    name: colType.name,
    databaseType: colType.databaseType,
    baseType: "Tuple",
    nullable: false,
    precision: 0,
    scale: 0,
    tupleTypes: colType.tupleTypes,
    stringTSVValue: false,
  };
  return items.map((item) => decodeTupleText(item, tupleCol, rawStrings, bigIntUInt64));
}

function decodeMapText(
  text: string,
  colType: ColumnType,
  rawStrings: boolean,
  bigIntUInt64: boolean
): Map<unknown, unknown> {
  const trimmed = text.trim();
  if (trimmed.length < 2 || trimmed[0] !== "{" || trimmed[trimmed.length - 1] !== "}") {
    throw new Error(`coordinatordb: invalid Map literal ${JSON.stringify(text)}`);
  }
  const inner = trimmed.slice(1, -1).trim();
  const out = new Map<unknown, unknown>();
  if (!inner) return out;

  const entries = splitCompositeItems(inner);
  const keyType = colType.keyType ?? parseColumnType("", "String");
  const valType = colType.valueType ?? parseColumnType("", "String");
  for (const entry of entries) {
    const colon = findTopLevelColon(entry);
    if (colon < 0) {
      throw new Error(`coordinatordb: invalid Map entry ${JSON.stringify(entry)}`);
    }
    const kRaw = entry.slice(0, colon).trim();
    const vRaw = entry.slice(colon + 1).trim();
    const k = decodeCell(compositeItemToCell(kRaw, rawStrings), keyType, rawStrings, bigIntUInt64);
    const v = decodeCell(compositeItemToCell(vRaw, rawStrings), valType, rawStrings, bigIntUInt64);
    out.set(k, v);
  }
  return out;
}

function decodeTupleText(
  text: string,
  colType: ColumnType,
  rawStrings: boolean,
  bigIntUInt64: boolean
): unknown[] | Record<string, unknown> {
  const trimmed = text.trim();
  if (trimmed.length < 2 || trimmed[0] !== "(" || trimmed[trimmed.length - 1] !== ")") {
    throw new Error(`coordinatordb: invalid Tuple literal ${JSON.stringify(text)}`);
  }
  const inner = trimmed.slice(1, -1).trim();
  if (!inner) return [];
  const items = splitCompositeItems(inner);
  const tupleTypes = colType.tupleTypes ?? [];
  const isNamed =
    tupleTypes.length === items.length && tupleTypes.every((tt) => tt.name.length > 0);
  if (isNamed) {
    const obj: Record<string, unknown> = {};
    for (let i = 0; i < items.length; i++) {
      obj[tupleTypes[i].name] = decodeCell(
        compositeItemToCell(items[i], rawStrings),
        tupleTypes[i],
        rawStrings,
        bigIntUInt64
      );
    }
    return obj;
  }
  return items.map((item, idx) =>
    decodeCell(
      compositeItemToCell(item, rawStrings),
      tupleTypes[idx] ?? parseColumnType("", "String"),
      rawStrings,
      bigIntUInt64
    )
  );
}

function splitCompositeItems(s: string): string[] {
  const items: string[] = [];
  let depth = 0;
  let inQuote = false;
  let start = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (inQuote) {
      if (c === "\\" && i + 1 < s.length) {
        i++;
      } else if (c === "'") {
        inQuote = false;
      }
      continue;
    }
    if (c === "'") {
      inQuote = true;
    } else if (c === "[" || c === "{" || c === "(") {
      depth++;
    } else if (c === "]" || c === "}" || c === ")") {
      if (depth > 0) depth--;
    } else if (c === "," && depth === 0) {
      items.push(s.slice(start, i).trim());
      start = i + 1;
    }
  }
  items.push(s.slice(start).trim());
  return items;
}

function findTopLevelColon(s: string): number {
  let depth = 0;
  let inQuote = false;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (inQuote) {
      if (c === "\\" && i + 1 < s.length) {
        i++;
      } else if (c === "'") {
        inQuote = false;
      }
      continue;
    }
    if (c === "'") {
      inQuote = true;
    } else if (c === "[" || c === "{" || c === "(") {
      depth++;
    } else if (c === "]" || c === "}" || c === ")") {
      if (depth > 0) depth--;
    } else if (c === ":" && depth === 0) {
      return i;
    }
  }
  return -1;
}

function bytesToBinaryString(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += String.fromCharCode(bytes[i]);
  }
  return out;
}

function binaryStringToBytes(s: string): Uint8Array {
  const out = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) {
    out[i] = s.charCodeAt(i) & 0xff;
  }
  return out;
}

function compositeItemToCell(item: string, binaryMode = false): TSVCell {
  if (item === "NULL" || item === "\\N") {
    return { data: null, isNull: true };
  }
  const encode = binaryMode ? binaryStringToBytes : (s: string) => UTF8_ENCODER.encode(s);
  if (item.length >= 2 && item[0] === "'" && item[item.length - 1] === "'") {
    const rawBytes = encode(item.slice(1, -1));
    return { data: unescapeTSVBytes(rawBytes, true), isNull: false };
  }
  return { data: encode(item), isNull: false };
}
