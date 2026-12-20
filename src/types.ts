/** Metadata describing a CoordinatorDB result column's SQL type. */
export interface ColumnType {
  /** Column name or alias returned by the query. */
  readonly name: string;
  /** Raw CoordinatorDB type string (e.g. "Nullable(Decimal(12, 2))"). */
  readonly databaseType: string;
  /** Unwrapped CoordinatorDB type family (e.g. "Decimal", "UInt64", "String"). */
  readonly baseType: string;
  /** True when wrapped in Nullable(...) or Nothing. */
  readonly nullable: boolean;
  /** Numeric precision or FixedString byte length (0 when unbounded). */
  readonly precision: number;
  /** Fractional scale for Decimal, DateTime64, and Time64 columns. */
  readonly scale: number;
  /** Optional IANA timezone name for DateTime/DateTime64 columns. */
  readonly timezone?: string;
  /** Parsed element type for Array(T) columns. */
  readonly elementType?: ColumnType;
  /** Parsed key type for Map(K, V) columns. */
  readonly keyType?: ColumnType;
  /** Parsed value type for Map(K, V) columns. */
  readonly valueType?: ColumnType;
  /** Parsed element types for Tuple(...) columns. */
  readonly tupleTypes?: readonly ColumnType[];
  /** Mirrors coordinator-output/src/tsv.rs::is_string_value. */
  readonly stringTSVValue: boolean;
}

const DECIMAL_RE = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$/;

/** Exact fixed-point CoordinatorDB Decimal(P, S) value without IEEE-754 rounding loss. */
export class Decimal {
  readonly raw: string;

  private constructor(raw: string) {
    this.raw = raw;
  }

  /** Validates and constructs a Decimal from a base-10 string. */
  static parse(value: string): Decimal {
    const trimmed = value.trim();
    if (!trimmed || !DECIMAL_RE.test(trimmed)) {
      throw new Error(`coordinatordb: invalid Decimal ${JSON.stringify(value)}`);
    }
    return new Decimal(trimmed);
  }

  /** Constructs a Decimal from a string, number, bigint, or existing Decimal. */
  static from(value: string | number | bigint | Decimal): Decimal {
    if (value instanceof Decimal) {
      return value;
    }
    if (typeof value === "bigint") {
      return new Decimal(value.toString(10));
    }
    if (typeof value === "number") {
      if (!Number.isFinite(value)) {
        throw new Error(`coordinatordb: Decimal cannot represent ${value}`);
      }
      return Decimal.parse(String(value));
    }
    return Decimal.parse(value);
  }

  toString(): string {
    return this.raw;
  }

  toNumber(): number {
    return Number(this.raw);
  }

  isZero(): boolean {
    return /^[+-]?0+(?:\.0+)?(?:[eE][+-]?\d+)?$/.test(this.raw);
  }

  equals(other: Decimal): boolean {
    return this.raw === other.raw;
  }

  toJSON(): string {
    return this.raw;
  }
}

const DATE_RE = /^(-?\d{4,})-(\d{2})-(\d{2})$/;

/** Exact calendar date (YYYY-MM-DD) for CoordinatorDB Date and Date32 columns. */
export class CoordinatorDate {
  readonly year: number;
  readonly month: number;
  readonly day: number;

  constructor(year: number, month: number, day: number) {
    if (!Number.isInteger(year) || !Number.isInteger(month) || !Number.isInteger(day)) {
      throw new Error(`coordinatordb: invalid Date (${year}, ${month}, ${day})`);
    }
    if (month < 1 || month > 12 || day < 1 || day > 31) {
      throw new Error(`coordinatordb: invalid Date (${year}, ${month}, ${day})`);
    }
    const check = new Date(0);
    check.setUTCFullYear(year, month - 1, day);
    if (
      check.getUTCFullYear() !== year ||
      check.getUTCMonth() + 1 !== month ||
      check.getUTCDate() !== day
    ) {
      throw new Error(`coordinatordb: non-existent calendar Date ${year}-${month}-${day}`);
    }
    this.year = year;
    this.month = month;
    this.day = day;
  }

  static parse(value: string): CoordinatorDate {
    const trimmed = value.trim();
    const match = DATE_RE.exec(trimmed);
    if (!match) {
      throw new Error(`coordinatordb: invalid Date ${JSON.stringify(value)}`);
    }
    return new CoordinatorDate(
      Number.parseInt(match[1], 10),
      Number.parseInt(match[2], 10),
      Number.parseInt(match[3], 10)
    );
  }

  static fromDate(date: Date): CoordinatorDate {
    return new CoordinatorDate(
      date.getUTCFullYear(),
      date.getUTCMonth() + 1,
      date.getUTCDate()
    );
  }

  /** Converts to a UTC midnight JS Date. */
  toDate(): Date {
    const d = new Date(0);
    d.setUTCFullYear(this.year, this.month - 1, this.day);
    return d;
  }

  toString(): string {
    const y =
      this.year < 0
        ? `-${String(-this.year).padStart(4, "0")}`
        : String(this.year).padStart(4, "0");
    return `${y}-${String(this.month).padStart(2, "0")}-${String(this.day).padStart(2, "0")}`;
  }

  equals(other: CoordinatorDate): boolean {
    return this.year === other.year && this.month === other.month && this.day === other.day;
  }

  toJSON(): string {
    return this.toString();
  }
}

const UUID_HYPHEN_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;
const UUID_COMPACT_RE = /^[0-9a-fA-F]{32}$/;

/** Validated canonical 128-bit CoordinatorDB UUID value. */
export class UUID {
  readonly value: string;

  private constructor(canonical: string) {
    this.value = canonical;
  }

  static parse(raw: string): UUID {
    const trimmed = raw.trim();
    if (UUID_HYPHEN_RE.test(trimmed)) {
      return new UUID(trimmed.toLowerCase());
    }
    if (UUID_COMPACT_RE.test(trimmed)) {
      const lower = trimmed.toLowerCase();
      return new UUID(
        `${lower.slice(0, 8)}-${lower.slice(8, 12)}-${lower.slice(12, 16)}-${lower.slice(16, 20)}-${lower.slice(20)}`
      );
    }
    throw new Error(`coordinatordb: invalid UUID ${JSON.stringify(raw)}`);
  }

  static random(): UUID {
    return new UUID(generateRandomUUID());
  }

  toString(): string {
    return this.value;
  }

  equals(other: UUID | string): boolean {
    return this.value === (typeof other === "string" ? other.toLowerCase() : other.value);
  }

  toJSON(): string {
    return this.value;
  }
}

/** Generates an RFC 4122 UUIDv4 using Web Crypto (available in Node 18+, browsers, Workers, Bun, Deno). */
export function generateRandomUUID(): string {
  const cryptoObj = globalThis.crypto;
  if (cryptoObj && typeof cryptoObj.randomUUID === "function") {
    return cryptoObj.randomUUID();
  }
  const bytes = new Uint8Array(16);
  if (cryptoObj && typeof cryptoObj.getRandomValues === "function") {
    cryptoObj.getRandomValues(bytes);
  } else {
    for (let i = 0; i < 16; i++) {
      bytes[i] = Math.floor(Math.random() * 256);
    }
  }
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  let hex = "";
  for (let i = 0; i < 16; i++) {
    hex += bytes[i].toString(16).padStart(2, "0");
  }
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

/**
 * Parses a CoordinatorDB SQL type declaration (such as
 * "LowCardinality(Nullable(String))", "DateTime64(6, 'UTC')", or
 * "Map(String, Array(DateTime64(3, 'Asia/Tokyo')))") into a ColumnType.
 */
export function parseColumnType(name: string, rawType: string): ColumnType {
  const original = rawType.trim() || "String";
  let current = original;
  let nullable = false;

  while (true) {
    if (hasTypeWrapper(current, "Nullable")) {
      nullable = true;
      current = unwrapType(current);
    } else if (hasTypeWrapper(current, "LowCardinality")) {
      current = unwrapType(current);
    } else if (hasTypeWrapper(current, "SimpleAggregateFunction")) {
      const inner = unwrapType(current);
      const parts = splitTopLevelCommas(inner);
      if (parts.length >= 2) {
        current = parts[parts.length - 1].trim();
      } else {
        break;
      }
    } else {
      break;
    }
  }

  const family = extractTypeFamily(current);
  const args = extractTypeArgs(current);
  const upper = family.toUpperCase();

  let baseType = family;
  let precision = 0;
  let scale = 0;
  let timezone: string | undefined;
  let elementType: ColumnType | undefined;
  let keyType: ColumnType | undefined;
  let valueType: ColumnType | undefined;
  let tupleTypes: ColumnType[] | undefined;
  let stringTSVValue = false;

  switch (upper) {
    case "NOTHING":
      baseType = "Nothing";
      nullable = true;
      break;
    case "BOOL":
    case "BOOLEAN":
      baseType = "Bool";
      precision = 1;
      break;
    case "INT8":
      baseType = "Int8";
      precision = 3;
      break;
    case "INT16":
      baseType = "Int16";
      precision = 5;
      break;
    case "INT32":
      baseType = "Int32";
      precision = 10;
      break;
    case "INT64":
      baseType = "Int64";
      precision = 19;
      break;
    case "INT128":
      baseType = "Int128";
      precision = 39;
      break;
    case "INT256":
      baseType = "Int256";
      precision = 77;
      break;
    case "UINT8":
      baseType = "UInt8";
      precision = 3;
      break;
    case "UINT16":
      baseType = "UInt16";
      precision = 5;
      break;
    case "UINT32":
      baseType = "UInt32";
      precision = 10;
      break;
    case "UINT64":
      baseType = "UInt64";
      precision = 20;
      break;
    case "UINT128":
      baseType = "UInt128";
      precision = 39;
      break;
    case "UINT256":
      baseType = "UInt256";
      precision = 78;
      break;
    case "FLOAT16":
      baseType = "Float16";
      precision = 7;
      break;
    case "BFLOAT16":
      baseType = "BFloat16";
      precision = 7;
      break;
    case "FLOAT32":
      baseType = "Float32";
      precision = 7;
      break;
    case "FLOAT64":
      baseType = "Float64";
      precision = 15;
      break;
    case "DECIMAL": {
      baseType = "Decimal";
      const [p, s] = parseDecimalArgs(args);
      precision = p;
      scale = s;
      break;
    }
    case "STRING":
      baseType = "String";
      stringTSVValue = true;
      break;
    case "FIXEDSTRING":
      baseType = "FixedString";
      precision = parseFirstIntArg(args, 0);
      stringTSVValue = true;
      break;
    case "DATE":
      baseType = "Date";
      precision = 10;
      break;
    case "DATE32":
      baseType = "Date32";
      precision = 10;
      break;
    case "TIME":
      baseType = "Time";
      precision = 8;
      break;
    case "TIME64":
      baseType = "Time64";
      scale = parseFirstIntArg(args, 3);
      precision = scale > 0 ? 9 + scale : 8;
      break;
    case "DATETIME":
      baseType = "DateTime";
      precision = 19;
      timezone = parseTimezoneArg(args, 0);
      break;
    case "DATETIME64":
      baseType = "DateTime64";
      scale = parseFirstIntArg(args, 3);
      precision = scale > 0 ? 20 + scale : 19;
      timezone = parseTimezoneArg(args, 1);
      break;
    case "UUID":
      baseType = "UUID";
      precision = 36;
      break;
    case "IPV4":
      baseType = "IPv4";
      precision = 15;
      break;
    case "IPV6":
      baseType = "IPv6";
      precision = 39;
      break;
    case "JSON":
      baseType = "JSON";
      break;
    case "ARRAY":
      baseType = "Array";
      if (args) {
        elementType = parseColumnType("", args);
      }
      break;
    case "MAP": {
      baseType = "Map";
      const comma = findTopLevelComma(args);
      if (comma >= 0) {
        keyType = parseColumnType("", args.slice(0, comma).trim());
        valueType = parseColumnType("", args.slice(comma + 1).trim());
      }
      break;
    }
    case "TUPLE":
      baseType = "Tuple";
      if (args) {
        tupleTypes = splitTopLevelCommas(args).map((decl) => {
          const [tName, tType] = parseTupleElementDecl(decl);
          return parseColumnType(tName, tType);
        });
      }
      break;
    case "NESTED":
      baseType = "Nested";
      if (args) {
        tupleTypes = splitTopLevelCommas(args).map((decl) => {
          const [tName, tType] = parseTupleElementDecl(decl);
          return parseColumnType(tName, tType);
        });
      }
      break;
    case "QBIT": {
      baseType = "QBit";
      if (args) {
        const comma = findTopLevelComma(args);
        const elemDecl = comma >= 0 ? args.slice(0, comma).trim() : args.trim();
        if (elemDecl) {
          elementType = parseColumnType("", elemDecl);
        }
      }
      break;
    }
  }

  return {
    name,
    databaseType: original,
    baseType,
    nullable,
    precision,
    scale,
    timezone,
    elementType,
    keyType,
    valueType,
    tupleTypes,
    stringTSVValue,
  };
}

function hasTypeWrapper(s: string, wrapper: string): boolean {
  return (
    s.length > wrapper.length + 2 &&
    s.slice(0, wrapper.length).toLowerCase() === wrapper.toLowerCase() &&
    s[wrapper.length] === "(" &&
    s[s.length - 1] === ")"
  );
}

function unwrapType(s: string): string {
  const open = s.indexOf("(");
  return s.slice(open + 1, -1).trim();
}

function extractTypeFamily(s: string): string {
  const open = s.indexOf("(");
  return open < 0 ? s.trim() : s.slice(0, open).trim();
}

function extractTypeArgs(s: string): string {
  const open = s.indexOf("(");
  if (open < 0 || s[s.length - 1] !== ")") {
    return "";
  }
  return s.slice(open + 1, -1).trim();
}

export function findTopLevelComma(s: string): number {
  let depth = 0;
  let quote = "";
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (quote) {
      if (c === "\\" && i + 1 < s.length) {
        i++;
      } else if (c === quote) {
        quote = "";
      }
      continue;
    }
    if (c === "'" || c === "`" || c === '"') {
      quote = c;
    } else if (c === "(") {
      depth++;
    } else if (c === ")") {
      if (depth > 0) depth--;
    } else if (c === "," && depth === 0) {
      return i;
    }
  }
  return -1;
}

export function splitTopLevelCommas(s: string): string[] {
  const parts: string[] = [];
  let depth = 0;
  let quote = "";
  let start = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (quote) {
      if (c === "\\" && i + 1 < s.length) {
        i++;
      } else if (c === quote) {
        quote = "";
      }
      continue;
    }
    if (c === "'" || c === "`" || c === '"') {
      quote = c;
    } else if (c === "(") {
      depth++;
    } else if (c === ")") {
      if (depth > 0) depth--;
    } else if (c === "," && depth === 0) {
      parts.push(s.slice(start, i).trim());
      start = i + 1;
    }
  }
  parts.push(s.slice(start).trim());
  return parts;
}

function parseTupleElementDecl(decl: string): [string, string] {
  const trimmed = decl.trim();
  if (!trimmed) return ["", ""];

  // Backtick- or double-quoted identifier with possible spaces/escapes (e.g. "`a b` Int8").
  if (trimmed[0] === "`" || trimmed[0] === '"') {
    const q = trimmed[0];
    let name = "";
    let i = 1;
    while (i < trimmed.length) {
      const c = trimmed[i];
      if (c === "\\" && i + 1 < trimmed.length) {
        name += trimmed[i + 1];
        i += 2;
        continue;
      }
      if (c === q) {
        if (i + 1 < trimmed.length && trimmed[i + 1] === q) {
          name += q;
          i += 2;
          continue;
        }
        const rest = trimmed.slice(i + 1).trim();
        if (rest) {
          return [name, rest];
        }
        break;
      }
      name += c;
      i++;
    }
    return ["", trimmed];
  }

  const open = trimmed.indexOf("(");
  const spaceMatch = /[ \t]/.exec(trimmed);
  if (spaceMatch && spaceMatch.index > 0 && (open < 0 || spaceMatch.index < open)) {
    const rawName = trimmed.slice(0, spaceMatch.index).trim();
    const rest = trimmed.slice(spaceMatch.index + 1).trim();
    if (rest) {
      return [rawName, rest];
    }
  }
  return ["", trimmed];
}

function parseDecimalArgs(args: string): [number, number] {
  if (!args) return [18, 0];
  const parts = args.split(",");
  const p = Number.parseInt(parts[0]?.trim() ?? "", 10);
  const s = Number.parseInt(parts[1]?.trim() ?? "", 10);
  return [Number.isNaN(p) ? 18 : p, Number.isNaN(s) ? 0 : s];
}

function parseFirstIntArg(args: string, fallback: number): number {
  if (!args) return fallback;
  const first = args.split(",")[0]?.trim() ?? "";
  const v = Number.parseInt(first, 10);
  return Number.isNaN(v) ? fallback : v;
}

function parseTimezoneArg(args: string, idx: number): string | undefined {
  if (!args) return undefined;
  const parts = args.split(",");
  if (idx >= parts.length) return undefined;
  const raw = parts[idx].trim().replace(/^['"]+|['"]+$/g, "");
  return raw || undefined;
}

const DT_PARTS_RE =
  /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?)?(Z|[+-]\d{2}:?\d{2})?$/;

/**
 * Parses a CoordinatorDB DateTime / DateTime64 text value into a JS Date,
 * honoring explicit offsets or an optional IANA timezone name (e.g. "Asia/Tokyo").
 */
export function parseDateTime(text: string, timezone?: string): Date {
  const trimmed = text.trim();
  const match = DT_PARTS_RE.exec(trimmed);
  if (!match) {
    const fallback = new Date(trimmed);
    if (!Number.isNaN(fallback.getTime())) {
      return fallback;
    }
    throw new Error(`coordinatordb: cannot parse datetime ${JSON.stringify(text)}`);
  }

  const year = Number.parseInt(match[1], 10);
  const month = Number.parseInt(match[2], 10);
  const day = Number.parseInt(match[3], 10);
  const hour = match[4] ? Number.parseInt(match[4], 10) : 0;
  const minute = match[5] ? Number.parseInt(match[5], 10) : 0;
  const second = match[6] ? Number.parseInt(match[6], 10) : 0;
  const frac = match[7] ?? "";
  const ms = frac ? Number.parseInt(frac.padEnd(3, "0").slice(0, 3), 10) : 0;
  const tzOffset = match[8];

  const utcGuess = Date.UTC(year, month - 1, day, hour, minute, second, ms);

  if (tzOffset) {
    if (tzOffset === "Z") {
      return new Date(utcGuess);
    }
    const sign = tzOffset[0] === "-" ? -1 : 1;
    const clean = tzOffset.slice(1).replace(":", "");
    const offH = Number.parseInt(clean.slice(0, 2), 10);
    const offM = Number.parseInt(clean.slice(2, 4), 10);
    const offsetMs = sign * (offH * 60 + offM) * 60_000;
    return new Date(utcGuess - offsetMs);
  }

  if (!timezone || timezone === "UTC" || timezone === "Etc/UTC" || timezone === "GMT") {
    return new Date(utcGuess);
  }

  // Convert wall-clock time in IANA timezone to exact UTC epoch using Intl.DateTimeFormat.
  const offsetMs = getTimeZoneOffsetMs(timezone, utcGuess);
  const adjusted = utcGuess - offsetMs;
  const verifyOffset = getTimeZoneOffsetMs(timezone, adjusted);
  return new Date(utcGuess - verifyOffset);
}

const tzFormatterCache = new Map<string, Intl.DateTimeFormat>();

function getTimeZoneOffsetMs(timeZone: string, epochMs: number): number {
  let fmt = tzFormatterCache.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat("en-US", {
      timeZone,
      hourCycle: "h23",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
    tzFormatterCache.set(timeZone, fmt);
  }
  const parts = fmt.formatToParts(new Date(epochMs));
  let y = 0;
  let m = 1;
  let d = 1;
  let h = 0;
  let min = 0;
  let s = 0;
  for (const p of parts) {
    switch (p.type) {
      case "year":
        y = Number.parseInt(p.value, 10);
        break;
      case "month":
        m = Number.parseInt(p.value, 10);
        break;
      case "day":
        d = Number.parseInt(p.value, 10);
        break;
      case "hour":
        h = Number.parseInt(p.value, 10) % 24;
        break;
      case "minute":
        min = Number.parseInt(p.value, 10);
        break;
      case "second":
        s = Number.parseInt(p.value, 10);
        break;
    }
  }
  const asUTC = Date.UTC(y, m - 1, d, h, min, s);
  const roundedEpoch = Math.floor(epochMs / 1000) * 1000;
  return asUTC - roundedEpoch;
}
