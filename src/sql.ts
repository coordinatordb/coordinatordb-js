import type { FormatName } from "./formats.js";
import { CoordinatorDate, Decimal, UUID, splitTopLevelCommas } from "./types.js";

const READ_ONLY_KEYWORDS = new Set([
  "SELECT",
  "WITH",
  "SHOW",
  "DESCRIBE",
  "DESC",
  "EXPLAIN",
  "EXISTS",
  "VALUES",
  "TABLE",
]);

const RESULT_ONLY_KEYWORDS = new Set(["EXECUTE", "CALL"]);

const MIN_INT64 = -(1n << 63n);
const MAX_INT64 = (1n << 63n) - 1n;
const MAX_UINT64 = (1n << 64n) - 1n;
const MIN_INT128 = -(1n << 127n);
const MAX_INT128 = (1n << 127n) - 1n;
const MAX_UINT128 = (1n << 128n) - 1n;

// CoordinatorDB Date (UInt16 days) spans [1970-01-01, 2149-06-06]; Date32 covers wider dates.
const DATE_MIN_EPOCH_MS = 0;
const DATE_MAX_EPOCH_MS = 65_535 * 86_400_000;
// CoordinatorDB DateTime (UInt32 seconds) spans [1970-01-01 00:00:00, 2106-02-07 06:28:15] UTC.
const DATETIME_MAX_EPOCH_MS = 4_294_967_295 * 1000;

const TEXT_DECODER = new TextDecoder("utf-8");

/** Extracts the first SQL keyword outside leading whitespace and comments, upper-cased. */
export function leadingKeyword(sql: string): string {
  const n = sql.length;
  const i = skipWhitespaceAndComments(sql, 0, n);
  if (i >= n) return "";
  if (sql[i] === "(") {
    const inner = skipWhitespaceAndComments(sql, i + 1, n);
    const kw = readSQLWord(sql, inner, n);
    if (kw) return kw.toUpperCase();
  }
  return readSQLWord(sql, i, n).toUpperCase();
}

/** Reports whether sql produces a tabular result set and can safely take a trailing FORMAT clause. */
export function isResultQuery(sql: string): boolean {
  const kw = leadingKeyword(sql);
  if (!kw) return false;
  if (kw === "WITH") {
    if (!containsTopLevelDMLAfterWith(sql)) return true;
    return containsTopLevelKeyword(sql, "RETURNING");
  }
  if (READ_ONLY_KEYWORDS.has(kw) || RESULT_ONLY_KEYWORDS.has(kw)) {
    return true;
  }
  if (kw === "INSERT" || kw === "REPLACE" || kw === "UPDATE" || kw === "DELETE" || kw === "MERGE") {
    return containsTopLevelKeyword(sql, "RETURNING");
  }
  return false;
}

/** Reports whether sql is strictly read-only and safe to execute via HTTP GET. */
export function isReadOnlyQuery(sql: string): boolean {
  const kw = leadingKeyword(sql);
  if (!kw) return false;
  if (kw === "WITH") {
    return !containsTopLevelDMLAfterWith(sql);
  }
  return READ_ONLY_KEYWORDS.has(kw);
}

/** Reports whether sql starts a transaction control statement (BEGIN, START, COMMIT, ROLLBACK). */
export function isTransactionBoundary(sql: string): boolean {
  const kw = leadingKeyword(sql);
  return kw === "BEGIN" || kw === "START" || kw === "COMMIT" || kw === "ROLLBACK";
}

/** Extracts the target database name if sql is a standalone "USE <database>" statement. */
export function parseUseDatabase(sql: string): string | null {
  const n = sql.length;
  let i = skipWhitespaceAndComments(sql, 0, n);
  const kw = readSQLWord(sql, i, n);
  if (kw.toUpperCase() !== "USE") return null;
  i = skipWhitespaceAndComments(sql, i + kw.length, n);
  if (i >= n) return null;

  let dbName = "";
  if (sql[i] === "`" || sql[i] === '"') {
    const quote = sql[i];
    let end = i + 1;
    while (end < n) {
      const c = sql[end];
      if (c === "\\" && end + 1 < n) {
        dbName += sql[end + 1];
        end += 2;
        continue;
      }
      if (c === quote) {
        if (end + 1 < n && sql[end + 1] === quote) {
          dbName += quote;
          end += 2;
          continue;
        }
        end++;
        break;
      }
      dbName += c;
      end++;
    }
    i = end;
  } else {
    const start = i;
    while (i < n && !isASCIIWhitespace(sql.charCodeAt(i)) && sql[i] !== ";") {
      i++;
    }
    dbName = sql.slice(start, i);
  }

  i = skipWhitespaceAndComments(sql, i, n);
  while (i < n && sql[i] === ";") {
    i = skipWhitespaceAndComments(sql, i + 1, n);
  }
  if (i < n || !dbName) return null;
  return dbName;
}

/** Reports whether sql already ends with a trailing FORMAT <name> clause. */
export function hasTrailingFormatClause(sql: string): boolean {
  return trailingFormatClauseStart(sql) >= 0;
}

/**
 * Returns the exact index of a trailing top-level "FORMAT <name>" clause, or -1 if absent.
 * Avoids false positives on table aliases like "SELECT * FROM format t" or "INSERT INTO format t".
 */
export function trailingFormatClauseStart(sql: string): number {
  const tokens = extractTopLevelTokenSpans(sql);
  if (tokens.length < 2) return -1;
  const fmtTok = tokens[tokens.length - 2];
  if (fmtTok.text.toUpperCase() !== "FORMAT") return -1;
  if (tokens.length >= 3) {
    const prev = tokens[tokens.length - 3].text.toUpperCase();
    if (
      prev === "FROM" ||
      prev === "JOIN" ||
      prev === "INTO" ||
      prev === "TABLE" ||
      prev === "SELECT" ||
      prev === ","
    ) {
      return -1;
    }
  }
  const nameTok = tokens[tokens.length - 1];
  if (!nameTok.text || !isSQLWordStart(nameTok.text.charCodeAt(0))) return -1;
  return fmtTok.start;
}

/** Appends "\nFORMAT <format>" to result-producing statements without an explicit FORMAT clause. */
export function prepareForFormat(sql: string, format: FormatName | ""): string {
  if (!format || !isResultQuery(sql) || hasTrailingFormatClause(sql)) {
    return sql;
  }
  const stripped = stripTrailingSemicolons(sql);
  return `${stripped}\nFORMAT ${format}`;
}

/** Removes trailing semicolons and trailing whitespace/comments. */
export function stripTrailingSemicolons(sql: string): string {
  const n = sql.length;
  let i = 0;
  let lastNonSemiEnd = 0;
  while (i < n) {
    const next = skipWhitespaceAndComments(sql, i, n);
    if (next >= n) break;
    if (sql[next] === ";") {
      i = next + 1;
      continue;
    }
    i = advanceOneSQLToken(sql, next, n);
    lastNonSemiEnd = i;
  }
  return sql.slice(0, lastNonSemiEnd);
}

/** Splits sql on unquoted, uncommented '?' positional placeholders. */
export function splitPlaceholders(sql: string): string[] {
  const parts: string[] = [];
  const n = sql.length;
  let segStart = 0;
  let i = 0;
  while (i < n) {
    const c = sql[i];
    if (c === "-" && i + 1 < n && sql[i + 1] === "-") {
      i = skipLineComment(sql, i + 2, n);
    } else if (c === "#" && i + 1 < n && (sql[i + 1] === "!" || sql[i + 1] === " ")) {
      i = skipLineComment(sql, i + 2, n);
    } else if (c === "/" && i + 1 < n && sql[i + 1] === "*") {
      i = skipBlockComment(sql, i + 2, n);
    } else if (c === "'" || c === '"' || c === "`") {
      i = skipQuoted(sql, i, n, c);
    } else if (c === "$") {
      const tagEnd = matchDollarTag(sql, i, n);
      i = tagEnd > 0 ? skipDollarQuoted(sql, i, tagEnd, n) : i + 1;
    } else if (c === "?") {
      parts.push(sql.slice(segStart, i));
      i++;
      segStart = i;
    } else {
      i++;
    }
  }
  parts.push(sql.slice(segStart));
  return parts;
}

/** Substitutes positional '?' placeholders with safely escaped CoordinatorDB SQL literals. */
export function bindPositional(sql: string, args?: readonly unknown[]): string {
  if (!args || args.length === 0) return sql;
  const parts = splitPlaceholders(sql);
  const expected = parts.length - 1;
  if (expected !== args.length) {
    throw new Error(
      `coordinatordb: SQL has ${expected} '?' placeholder(s), got ${args.length} argument(s)`
    );
  }
  let out = "";
  for (let i = 0; i < args.length; i++) {
    out += parts[i];
    out += formatSQLLiteral(args[i]);
  }
  out += parts[parts.length - 1];
  return out;
}

/**
 * Quotes a SQL identifier safely using double quotes (for SAVEPOINT, USE, etc.).
 * CoordinatorDB's lexer interprets backslash escapes inside "..." identifiers,
 * so both '\' and '"' are escaped to prevent identifier breakout / SQL injection.
 */
export function quoteIdentifier(name: string): string {
  const trimmed = name.trim();
  if (!trimmed) return '""';
  return `"${trimmed.replace(/\\/g, "\\\\").replace(/"/g, '""')}"`;
}

/** Quotes and escapes a string as a CoordinatorDB single-quoted SQL literal. */
export function quoteSQLString(s: string): string {
  let out = "'";
  for (let i = 0; i < s.length; i++) {
    const ch = s[i];
    switch (ch) {
      case "\0":
        out += "\\0";
        break;
      case "\b":
        out += "\\b";
        break;
      case "\f":
        out += "\\f";
        break;
      case "\n":
        out += "\\n";
        break;
      case "\r":
        out += "\\r";
        break;
      case "\t":
        out += "\\t";
        break;
      case "\\":
        out += "\\\\";
        break;
      case "'":
        out += "\\'";
        break;
      default:
        out += ch;
        break;
    }
  }
  return out + "'";
}

/** Formats any supported JS/TS value as an exact, safe CoordinatorDB SQL literal. */
export function formatSQLLiteral(v: unknown): string {
  if (v === null || v === undefined) return "NULL";
  if (v instanceof Decimal) return formatDecimalLiteral(v.raw);
  if (v instanceof UUID) return `to_uuid('${v.value}')`;
  if (v instanceof CoordinatorDate) return formatDateLiteral(v);
  if (v instanceof Date) return formatDateTimeLiteral(v);
  if (v instanceof Uint8Array) return `hex_decode('${bytesToHex(v)}')`;
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "bigint") return formatBigIntLiteral(v);
  if (typeof v === "number") {
    if (Number.isNaN(v)) return "CAST('nan' AS Float64)";
    if (v === Infinity) return "CAST('inf' AS Float64)";
    if (v === -Infinity) return "CAST('-inf' AS Float64)";
    return String(v);
  }
  if (typeof v === "string") return quoteSQLString(v);
  if (Array.isArray(v)) {
    return `[${v.map((el) => formatSQLLiteral(el)).join(", ")}]`;
  }
  if (v instanceof Map) {
    if (v.size === 0) return "map()";
    const pairs: Array<[string, string]> = [];
    for (const [k, val] of v.entries()) {
      pairs.push([formatSQLLiteral(k), formatSQLLiteral(val)]);
    }
    pairs.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    return `map(${pairs.map(([k, val]) => `${k}, ${val}`).join(", ")})`;
  }
  if (typeof v === "object") {
    return quoteSQLString(JSON.stringify(v));
  }
  return quoteSQLString(String(v));
}

/** Formats a JS/TS value for CoordinatorDB's HTTP param_<name> query string and TSV cells. */
export function formatHTTPParam(v: unknown): string {
  if (v === null || v === undefined) return "\\N";
  if (v instanceof Decimal) return v.raw;
  if (v instanceof UUID) return v.value;
  if (v instanceof CoordinatorDate) return v.toString();
  if (v instanceof Date) return formatDateTimePlain(v);
  if (v instanceof Uint8Array) return TEXT_DECODER.decode(v);
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "bigint") return v.toString(10);
  if (typeof v === "number") {
    if (Number.isNaN(v)) return "nan";
    if (v === Infinity) return "inf";
    if (v === -Infinity) return "-inf";
    return String(v);
  }
  if (typeof v === "string") return v;
  if (Array.isArray(v)) {
    return `[${v.map((el) => formatCompositeElementText(el)).join(",")}]`;
  }
  if (v instanceof Map) {
    if (v.size === 0) return "{}";
    const pairs: Array<[string, string]> = [];
    for (const [k, val] of v.entries()) {
      pairs.push([formatCompositeElementText(k), formatCompositeElementText(val)]);
    }
    pairs.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    return `{${pairs.map(([k, val]) => `${k}:${val}`).join(",")}}`;
  }
  if (typeof v === "object") {
    return JSON.stringify(v);
  }
  return String(v);
}

function formatCompositeElementText(v: unknown): string {
  if (v === null || v === undefined) return "NULL";
  if (v instanceof Decimal) return v.raw;
  if (v instanceof UUID) return `'${v.value}'`;
  if (v instanceof CoordinatorDate) return `'${v.toString()}'`;
  if (v instanceof Date) return `'${formatDateTimePlain(v)}'`;
  if (v instanceof Uint8Array) return quoteSQLString(TEXT_DECODER.decode(v));
  if (typeof v === "boolean") return v ? "true" : "false";
  if (typeof v === "bigint") return v.toString(10);
  if (typeof v === "number") {
    if (Number.isNaN(v)) return "nan";
    if (v === Infinity) return "inf";
    if (v === -Infinity) return "-inf";
    return String(v);
  }
  if (typeof v === "string") return quoteSQLString(v);
  if (Array.isArray(v)) {
    return `[${v.map((el) => formatCompositeElementText(el)).join(",")}]`;
  }
  if (v instanceof Map) {
    if (v.size === 0) return "{}";
    const pairs: Array<[string, string]> = [];
    for (const [k, val] of v.entries()) {
      pairs.push([formatCompositeElementText(k), formatCompositeElementText(val)]);
    }
    pairs.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    return `{${pairs.map(([k, val]) => `${k}:${val}`).join(",")}}`;
  }
  if (typeof v === "object") {
    return quoteSQLString(JSON.stringify(v));
  }
  return quoteSQLString(String(v));
}

function formatDecimalLiteral(s: string): string {
  let digits = 0;
  let scale = 0;
  let afterDot = false;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === ".") {
      afterDot = true;
      continue;
    }
    if (c >= "0" && c <= "9") {
      digits++;
      if (afterDot) scale++;
    }
  }
  if (scale === 0 && digits <= 15) return s;
  const prec = Math.max(digits, scale + 1);
  return `CAST('${s}' AS Decimal(${prec}, ${scale}))`;
}

function formatBigIntLiteral(n: bigint): string {
  if ((n >= MIN_INT64 && n <= MAX_INT64) || (n >= 0n && n <= MAX_UINT64)) {
    return n.toString(10);
  }
  const s = n.toString(10);
  if (n < 0n) {
    return n >= MIN_INT128 ? `to_int128('${s}')` : `to_int256('${s}')`;
  }
  if (n <= MAX_INT128) return `to_int128('${s}')`;
  if (n <= MAX_UINT128) return `to_uint128('${s}')`;
  return `to_uint256('${s}')`;
}

export function formatDateTimePlain(d: Date): string {
  if (Number.isNaN(d.getTime())) {
    throw new Error("coordinatordb: cannot format invalid Date (NaN)");
  }
  const rawYear = d.getUTCFullYear();
  const y =
    rawYear < 0
      ? `-${String(-rawYear).padStart(4, "0")}`
      : String(rawYear).padStart(4, "0");
  const mo = String(d.getUTCMonth() + 1).padStart(2, "0");
  const da = String(d.getUTCDate()).padStart(2, "0");
  const h = String(d.getUTCHours()).padStart(2, "0");
  const mi = String(d.getUTCMinutes()).padStart(2, "0");
  const s = String(d.getUTCSeconds()).padStart(2, "0");
  const ms = d.getUTCMilliseconds();
  const base = `${y}-${mo}-${da} ${h}:${mi}:${s}`;
  if (ms === 0) return base;
  return `${base}.${String(ms).padStart(3, "0")}000`;
}

function formatDateLiteral(d: CoordinatorDate): string {
  const ms = d.toDate().getTime();
  if (ms >= DATE_MIN_EPOCH_MS && ms <= DATE_MAX_EPOCH_MS) {
    return `to_date('${d.toString()}')`;
  }
  return `to_date32('${d.toString()}')`;
}

function formatDateTimeLiteral(d: Date): string {
  const plain = formatDateTimePlain(d);
  const ms = d.getTime();
  if (d.getUTCMilliseconds() === 0) {
    if (ms >= 0 && ms <= DATETIME_MAX_EPOCH_MS) {
      return `CAST('${plain}' AS DateTime('UTC'))`;
    }
    return `CAST('${plain}' AS DateTime64(0, 'UTC'))`;
  }
  return `CAST('${plain}' AS DateTime64(6, 'UTC'))`;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i].toString(16).padStart(2, "0");
  }
  return out;
}

/** Parses explicit column names from "INSERT INTO [db.]tbl (c1, c2, ...) [SETTINGS ...]". */
export function extractInsertColumnList(sql: string): string[] {
  const n = sql.length;
  let i = skipWhitespaceAndComments(sql, 0, n);
  const kw = readSQLWord(sql, i, n);
  if (kw.toUpperCase() !== "INSERT") return [];
  i = skipWhitespaceAndComments(sql, i + kw.length, n);
  const intoKw = readSQLWord(sql, i, n);
  if (intoKw.toUpperCase() === "INTO") {
    i = skipWhitespaceAndComments(sql, i + intoKw.length, n);
  }
  const tableKw = readSQLWord(sql, i, n);
  if (tableKw.toUpperCase() === "TABLE") {
    i = skipWhitespaceAndComments(sql, i + tableKw.length, n);
  }
  i = skipSQLIdentifier(sql, i, n);
  i = skipWhitespaceAndComments(sql, i, n);
  if (i < n && sql[i] === ".") {
    i = skipWhitespaceAndComments(sql, i + 1, n);
    i = skipSQLIdentifier(sql, i, n);
    i = skipWhitespaceAndComments(sql, i, n);
  }
  if (i >= n || sql[i] !== "(") return [];

  const start = i;
  let depth = 0;
  let end = -1;
  for (let j = start; j < n; j++) {
    const c = sql[j];
    if (c === "-" && j + 1 < n && sql[j + 1] === "-") {
      j = skipLineComment(sql, j + 2, n) - 1;
      continue;
    }
    if (c === "#" && j + 1 < n && (sql[j + 1] === "!" || sql[j + 1] === " ")) {
      j = skipLineComment(sql, j + 2, n) - 1;
      continue;
    }
    if (c === "/" && j + 1 < n && sql[j + 1] === "*") {
      j = skipBlockComment(sql, j + 2, n) - 1;
      continue;
    }
    if (c === "$") {
      const tagEnd = matchDollarTag(sql, j, n);
      if (tagEnd > 0) {
        j = skipDollarQuoted(sql, j, tagEnd, n) - 1;
        continue;
      }
    }
    if (c === "'" || c === '"' || c === "`") {
      j = skipQuoted(sql, j, n, c) - 1;
      continue;
    }
    if (c === "(") depth++;
    else if (c === ")") {
      depth--;
      if (depth === 0) {
        end = j;
        break;
      }
    }
  }
  if (end < 0) return [];

  const inner = sql.slice(start + 1, end);
  return splitTopLevelCommas(inner)
    .map((p) => unquoteSQLIdentifier(p.trim()))
    .filter(Boolean);
}

function unquoteSQLIdentifier(raw: string): string {
  if (raw.length < 2 || (raw[0] !== '"' && raw[0] !== "`") || raw[raw.length - 1] !== raw[0]) {
    return raw;
  }
  const q = raw[0];
  let out = "";
  for (let i = 1; i < raw.length - 1; i++) {
    const c = raw[i];
    if (c === "\\" && i + 1 < raw.length - 1) {
      out += raw[i + 1];
      i++;
      continue;
    }
    if (c === q && i + 1 < raw.length - 1 && raw[i + 1] === q) {
      out += q;
      i++;
      continue;
    }
    out += c;
  }
  return out;
}

function skipSQLIdentifier(sql: string, i: number, n: number): number {
  if (i >= n) return i;
  if (sql[i] === "`" || sql[i] === '"') {
    return skipQuoted(sql, i, n, sql[i]);
  }
  while (i < n && (isSQLWordPart(sql.charCodeAt(i)) || sql[i] === "-")) {
    i++;
  }
  return i;
}

function containsTopLevelDMLAfterWith(sql: string): boolean {
  const n = sql.length;
  let i = 0;
  let depth = 0;
  while (i < n) {
    i = skipWhitespaceAndComments(sql, i, n);
    if (i >= n) break;
    const c = sql[i];
    if (c === "'" || c === '"' || c === "`") {
      i = skipQuoted(sql, i, n, c);
    } else if (c === "$") {
      const tagEnd = matchDollarTag(sql, i, n);
      i = tagEnd > 0 ? skipDollarQuoted(sql, i, tagEnd, n) : i + 1;
    } else if (c === "(") {
      depth++;
      i++;
    } else if (c === ")") {
      if (depth > 0) depth--;
      i++;
    } else if (isSQLWordStart(sql.charCodeAt(i))) {
      const word = readSQLWord(sql, i, n);
      if (depth === 0) {
        const up = word.toUpperCase();
        if (up === "INSERT" || up === "UPDATE" || up === "DELETE" || up === "MERGE") {
          return true;
        }
        if (up === "SELECT") return false;
      }
      i += word.length;
    } else {
      i++;
    }
  }
  return false;
}

function containsTopLevelKeyword(sql: string, targetUpper: string): boolean {
  const n = sql.length;
  let i = 0;
  let depth = 0;
  while (i < n) {
    i = skipWhitespaceAndComments(sql, i, n);
    if (i >= n) break;
    const c = sql[i];
    if (c === "'" || c === '"' || c === "`") {
      i = skipQuoted(sql, i, n, c);
    } else if (c === "$") {
      const tagEnd = matchDollarTag(sql, i, n);
      i = tagEnd > 0 ? skipDollarQuoted(sql, i, tagEnd, n) : i + 1;
    } else if (c === "(") {
      depth++;
      i++;
    } else if (c === ")") {
      if (depth > 0) depth--;
      i++;
    } else if (isSQLWordStart(sql.charCodeAt(i))) {
      const word = readSQLWord(sql, i, n);
      if (depth === 0 && word.toUpperCase() === targetUpper) {
        return true;
      }
      i += word.length;
    } else {
      i++;
    }
  }
  return false;
}

interface SQLTokenSpan {
  readonly text: string;
  readonly start: number;
}

function extractTopLevelTokenSpans(sql: string): SQLTokenSpan[] {
  const tokens: SQLTokenSpan[] = [];
  const n = sql.length;
  let i = 0;
  let depth = 0;
  while (i < n) {
    i = skipWhitespaceAndComments(sql, i, n);
    if (i >= n) break;
    const c = sql[i];
    if (c === ";") {
      i++;
      continue;
    }
    if (c === "(") {
      depth++;
      if (depth === 1) tokens.push({ text: "(", start: i });
      i++;
    } else if (c === ")") {
      if (depth > 0) depth--;
      if (depth === 0) tokens.push({ text: ")", start: i });
      i++;
    } else if (c === "'" || c === '"' || c === "`") {
      const end = skipQuoted(sql, i, n, c);
      if (depth === 0) tokens.push({ text: sql.slice(i, end), start: i });
      i = end;
    } else if (c === "$") {
      const tagEnd = matchDollarTag(sql, i, n);
      if (tagEnd > 0) {
        const end = skipDollarQuoted(sql, i, tagEnd, n);
        if (depth === 0) tokens.push({ text: sql.slice(i, end), start: i });
        i = end;
      } else {
        if (depth === 0) tokens.push({ text: "$", start: i });
        i++;
      }
    } else if (isSQLWordStart(sql.charCodeAt(i))) {
      const word = readSQLWord(sql, i, n);
      if (depth === 0) tokens.push({ text: word, start: i });
      i += word.length;
    } else {
      if (depth === 0) tokens.push({ text: c, start: i });
      i++;
    }
  }
  return tokens;
}

function advanceOneSQLToken(sql: string, i: number, n: number): number {
  const c = sql[i];
  if (c === "'" || c === '"' || c === "`") return skipQuoted(sql, i, n, c);
  if (c === "$") {
    const tagEnd = matchDollarTag(sql, i, n);
    if (tagEnd > 0) return skipDollarQuoted(sql, i, tagEnd, n);
  }
  if (isSQLWordStart(sql.charCodeAt(i))) {
    let end = i + 1;
    while (end < n && isSQLWordPart(sql.charCodeAt(end))) end++;
    return end;
  }
  return i + 1;
}

function skipWhitespaceAndComments(sql: string, i: number, n: number): number {
  while (i < n) {
    const c = sql[i];
    if (isASCIIWhitespace(sql.charCodeAt(i))) {
      i++;
    } else if (c === "-" && i + 1 < n && sql[i + 1] === "-") {
      i = skipLineComment(sql, i + 2, n);
    } else if (c === "#" && i + 1 < n && (sql[i + 1] === "!" || sql[i + 1] === " ")) {
      i = skipLineComment(sql, i + 2, n);
    } else if (c === "/" && i + 1 < n && sql[i + 1] === "*") {
      i = skipBlockComment(sql, i + 2, n);
    } else {
      break;
    }
  }
  return i;
}

function skipLineComment(sql: string, i: number, n: number): number {
  while (i < n && sql[i] !== "\n") i++;
  return i;
}

function skipBlockComment(sql: string, i: number, n: number): number {
  let depth = 1;
  while (i + 1 < n) {
    if (sql[i] === "/" && sql[i + 1] === "*") {
      depth++;
      i += 2;
      continue;
    }
    if (sql[i] === "*" && sql[i + 1] === "/") {
      depth--;
      i += 2;
      if (depth === 0) return i;
      continue;
    }
    i++;
  }
  return n;
}

function skipQuoted(sql: string, start: number, n: number, quote: string): number {
  let i = start + 1;
  while (i < n) {
    const c = sql[i];
    // CoordinatorDB's lexer interprets backslash escapes inside single-quoted
    // strings as well as double-quoted and backtick-quoted identifiers.
    if (c === "\\" && i + 1 < n) {
      i += 2;
      continue;
    }
    if (c === quote) {
      if (i + 1 < n && sql[i + 1] === quote) {
        i += 2;
        continue;
      }
      return i + 1;
    }
    i++;
  }
  return n;
}

function matchDollarTag(sql: string, start: number, n: number): number {
  if (start >= n || sql[start] !== "$") return 0;
  let i = start + 1;
  while (i < n && isSQLWordPart(sql.charCodeAt(i))) i++;
  if (i < n && sql[i] === "$") return i + 1;
  return 0;
}

function skipDollarQuoted(sql: string, start: number, tagEnd: number, n: number): number {
  const tag = sql.slice(start, tagEnd);
  const idx = sql.indexOf(tag, tagEnd);
  return idx >= 0 ? idx + tag.length : n;
}

function readSQLWord(sql: string, start: number, n: number): string {
  if (start >= n || !isSQLWordStart(sql.charCodeAt(start))) return "";
  let end = start + 1;
  while (end < n && isSQLWordPart(sql.charCodeAt(end))) end++;
  return sql.slice(start, end);
}

function isSQLWordStart(code: number): boolean {
  return (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code === 95;
}

function isSQLWordPart(code: number): boolean {
  return isSQLWordStart(code) || (code >= 48 && code <= 57);
}

function isASCIIWhitespace(code: number): boolean {
  return code === 32 || code === 9 || code === 10 || code === 13 || code === 12 || code === 11;
}
