import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as path from "node:path";
import { describe, it } from "node:test";
import {
  ALL_FORMATS,
  AuthenticationError,
  ClusterFailoverError,
  ConstraintViolationError,
  CoordinatorDate,
  CoordinatorError,
  Decimal,
  PermissionError,
  RateLimitError,
  SqlError,
  TransactionConflictError,
  UUID,
  decodeCell,
  errorCodeCategory,
  errorCodeName,
  formatHTTPParam,
  formatHostPort,
  formatSQLLiteral,
  isInputFormat,
  isOutputFormat,
  isReadOnlyQuery,
  isResultQuery,
  normalizeOptions,
  parseColumnType,
  parseDSN,
  parseRetryAfterMs,
  parseServerError,
  parseUseDatabase,
  prepareForFormat,
  quoteIdentifier,
  splitPlaceholders,
  unescapeTSVString,
  type FormatName,
} from "../src/index.js";

const LOCAL_SPEC_DIR = path.resolve(process.cwd(), "spec");
const UPSTREAM_SPEC_DIR = path.resolve(process.cwd(), "..", "coordinatordb-go", "spec");
const SPEC_DIR = process.env.COORDINATORDB_SPEC_DIR || LOCAL_SPEC_DIR;

function loadJSON<T>(filename: string): T {
  const full = path.join(SPEC_DIR, filename);
  return JSON.parse(fs.readFileSync(full, "utf8")) as T;
}

describe("Shared CoordinatorDB Client Contract Conformance", () => {
  it("matches all 147 error codes, names, categories, and retryability flags", () => {
    const spec = loadJSON<{
      codes: Array<{ code: number; name: string; category: string; retryable: boolean }>;
    }>("error_codes.json");

    assert.equal(spec.codes.length, 147);
    for (const entry of spec.codes) {
      assert.equal(errorCodeName(entry.code), entry.name, `code ${entry.code} name`);
      assert.equal(errorCodeCategory(entry.code), entry.category, `code ${entry.code} category`);
      const err = new CoordinatorError({
        code: entry.code,
        errorName: entry.name,
        message: "test",
      });
      assert.equal(err.isRetryable(), entry.retryable, `code ${entry.code} retryable`);
    }
  });

  it("matches all 23 built-in formats and input/output capabilities", () => {
    const spec = loadJSON<{
      formats: Array<{ name: string; is_input: boolean; is_output: boolean }>;
    }>("formats.json");

    assert.equal(spec.formats.length, 23);
    assert.equal(ALL_FORMATS.length, spec.formats.length);
    for (let i = 0; i < spec.formats.length; i++) {
      const entry = spec.formats[i];
      assert.equal(ALL_FORMATS[i], entry.name);
      assert.equal(isInputFormat(ALL_FORMATS[i]), entry.is_input, `${entry.name} isInput`);
      assert.equal(isOutputFormat(ALL_FORMATS[i]), entry.is_output, `${entry.name} isOutput`);
    }
  });

  it("passes all golden conformance vectors (DSN, errors, error_subtypes, types, TSV, SQL)", () => {
    const spec = loadJSON<{
      dsn_valid: Array<{
        name: string;
        dsn: string;
        expected: {
          scheme: string;
          host: string;
          port: number;
          endpoints?: string[];
          database: string;
          user: string;
          password: string;
          ssl: boolean;
          ssl_verify: boolean;
          connect_timeout_ms: number;
          query_timeout_ms: number;
          session_timeout_sec: number;
          read_only: boolean;
          path_prefix: string;
          client_name?: string;
        };
      }>;
      dsn_invalid: string[];
      server_errors: Array<{
        http_status: number;
        body: string;
        expected_code: number;
        expected_name: string;
        expected_message: string;
        expected_retryable: boolean;
      }>;
      error_subtypes: Array<{
        http_status: number;
        body: string;
        expected_code: number;
        expected_name: string;
        expected_subtype: string;
      }>;
      column_types: Array<{
        raw: string;
        base_type: string;
        nullable: boolean;
        precision: number;
        scale: number;
        timezone?: string;
        string_tsv: boolean;
      }>;
      tsv_unescape: Array<{
        raw: string;
        unescape_single_quote: boolean;
        expected: string;
      }>;
      sql_result_queries: Array<{ sql: string; is_result: boolean; is_read_only: boolean }>;
      sql_placeholders: Array<{ sql: string; expected_count: number }>;
      sql_use_database: Array<{ sql: string; expected: string }>;
      sql_prepare_format: Array<{ sql: string; format: FormatName; expected: string }>;
      quote_identifier: Array<{ raw: string; expected: string }>;
      sql_literal_encoding: Array<{ kind: string; value?: unknown; expected: string }>;
      http_param_encoding: Array<{ kind: string; value?: unknown; expected: string }>;
      retry_after: Array<{ header: string; expected_ms: number | null }>;
    }>("conformance.json");

    for (const tc of spec.dsn_valid) {
      const opts = parseDSN(tc.dsn);
      const cfg = normalizeOptions(opts);
      const exp = tc.expected;
      assert.equal(cfg.scheme, exp.scheme, `${tc.name}: scheme`);
      assert.equal(cfg.host, exp.host, `${tc.name}: host`);
      assert.equal(cfg.port, exp.port, `${tc.name}: port`);
      if (exp.endpoints) {
        assert.deepEqual(
          cfg.endpoints.map((e) => formatHostPort(e.host, e.port)),
          exp.endpoints,
          `${tc.name}: endpoints`
        );
      }
      assert.equal(cfg.database, exp.database, `${tc.name}: database`);
      assert.equal(cfg.username, exp.user, `${tc.name}: user`);
      assert.equal(cfg.password, exp.password, `${tc.name}: password`);
      assert.equal(cfg.scheme === "https", exp.ssl, `${tc.name}: ssl`);
      if (opts.tls) {
        assert.equal(!opts.tls.insecureSkipVerify, exp.ssl_verify, `${tc.name}: ssl_verify`);
      }
      assert.equal(cfg.connectTimeoutMs, exp.connect_timeout_ms, `${tc.name}: connect_timeout_ms`);
      assert.equal(cfg.queryTimeoutMs, exp.query_timeout_ms, `${tc.name}: query_timeout_ms`);
      assert.equal(cfg.sessionTimeoutSec, exp.session_timeout_sec, `${tc.name}: session_timeout_sec`);
      assert.equal(cfg.readOnly, exp.read_only, `${tc.name}: read_only`);
      assert.equal(cfg.pathPrefix, exp.path_prefix, `${tc.name}: path_prefix`);
      if (exp.client_name) {
        assert.equal(cfg.clientName, exp.client_name, `${tc.name}: client_name`);
      }
    }

    for (const bad of spec.dsn_invalid) {
      assert.throws(() => parseDSN(bad), `expected invalid DSN to throw: ${bad}`);
    }

    // Explicit SSL conflict checks required by CLIENT_CONTRACT.md §2.2
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?ssl=false&ssl_ca=/tmp/ca.pem"));
    assert.throws(() => parseDSN("https://127.0.0.1:443/default?ssl=false"));
    assert.equal(
      normalizeOptions(parseDSN("coordinatordb://db.example.com/prod?ssl_ca=/tmp/ca.pem")).port,
      443
    );

    for (const tc of spec.server_errors) {
      const err = parseServerError(tc.http_status, tc.body);
      assert.equal(err.code, tc.expected_code);
      assert.equal(err.errorName, tc.expected_name);
      assert.equal(err.serverMessage, tc.expected_message);
      assert.equal(err.isRetryable(), tc.expected_retryable);
    }

    // Typed server error subclasses (CLIENT_CONTRACT.md §9.5)
    assert.ok(spec.error_subtypes.length > 0);
    for (const tc of spec.error_subtypes) {
      const err = parseServerError(tc.http_status, tc.body);
      assert.ok(err instanceof CoordinatorError, `base class for ${tc.body}`);
      assert.equal(err.code, tc.expected_code, `code for ${tc.body}`);
      assert.equal(err.errorName, tc.expected_name, `name for ${tc.body}`);
      assert.equal(err.subtype, tc.expected_subtype, `subtype for ${tc.body}`);
      switch (tc.expected_subtype) {
        case "authentication":
          assert.ok(err instanceof AuthenticationError, `expected AuthenticationError: ${tc.body}`);
          break;
        case "permission":
          assert.ok(err instanceof PermissionError, `expected PermissionError: ${tc.body}`);
          break;
        case "transaction_conflict":
          assert.ok(
            err instanceof TransactionConflictError,
            `expected TransactionConflictError: ${tc.body}`
          );
          break;
        case "constraint_violation":
          assert.ok(
            err instanceof ConstraintViolationError,
            `expected ConstraintViolationError: ${tc.body}`
          );
          break;
        case "rate_limit":
          assert.ok(err instanceof RateLimitError, `expected RateLimitError: ${tc.body}`);
          break;
        case "cluster_failover":
          assert.ok(err instanceof ClusterFailoverError, `expected ClusterFailoverError: ${tc.body}`);
          break;
        case "sql":
          assert.ok(err instanceof SqlError, `expected SqlError: ${tc.body}`);
          break;
        case "coordinator":
          assert.equal(err.constructor, CoordinatorError, `expected exact CoordinatorError: ${tc.body}`);
          break;
        default:
          assert.fail(`unhandled expected_subtype ${tc.expected_subtype}`);
      }
    }

    for (const tc of spec.column_types) {
      const ct = parseColumnType("col", tc.raw);
      assert.equal(ct.baseType, tc.base_type);
      assert.equal(ct.nullable, tc.nullable);
      assert.equal(ct.precision, tc.precision);
      assert.equal(ct.scale, tc.scale);
      assert.equal(ct.stringTSVValue, tc.string_tsv);
      if (tc.timezone) {
        assert.equal(ct.timezone, tc.timezone);
      }
    }

    for (const tc of spec.tsv_unescape) {
      assert.equal(unescapeTSVString(tc.raw, tc.unescape_single_quote), tc.expected);
    }

    for (const tc of spec.sql_result_queries) {
      assert.equal(isResultQuery(tc.sql), tc.is_result, `isResultQuery(${tc.sql})`);
      assert.equal(isReadOnlyQuery(tc.sql), tc.is_read_only, `isReadOnlyQuery(${tc.sql})`);
    }

    for (const tc of spec.sql_placeholders) {
      assert.equal(splitPlaceholders(tc.sql).length - 1, tc.expected_count, tc.sql);
    }

    for (const tc of spec.sql_use_database) {
      const got = parseUseDatabase(tc.sql);
      assert.equal(got ?? "", tc.expected, tc.sql);
    }

    for (const tc of spec.sql_prepare_format) {
      assert.equal(prepareForFormat(tc.sql, tc.format), tc.expected, tc.sql);
    }

    for (const tc of spec.quote_identifier) {
      assert.equal(quoteIdentifier(tc.raw), tc.expected, tc.raw);
    }

    for (const tc of spec.sql_literal_encoding) {
      const val = decodeConformanceValue(tc.kind, tc.value);
      assert.equal(formatSQLLiteral(val), tc.expected, `sql_literal:${tc.kind}`);
    }

    for (const tc of spec.http_param_encoding) {
      const val = decodeConformanceValue(tc.kind, tc.value);
      assert.equal(formatHTTPParam(val), tc.expected, `http_param:${tc.kind}`);
    }

    assert.ok(spec.retry_after.length > 0);
    for (const tc of spec.retry_after) {
      const got = parseRetryAfterMs(tc.header);
      if (tc.expected_ms === null) {
        assert.equal(got, undefined, `retry_after:${JSON.stringify(tc.header)}`);
      } else {
        assert.equal(got, tc.expected_ms, `retry_after:${JSON.stringify(tc.header)}`);
      }
    }

    // Strict Decimal fixed-point, invalid Date rejection, and lossless rawStrings inside Array(String)
    assert.throws(() => Decimal.parse("1.5e-2"));
    assert.throws(() => formatSQLLiteral(new Date(Number.NaN)));
    const rawArrBytes = new Uint8Array([0x5b, 0x27, 0xff, 0x00, 0xfe, 0x27, 0x5d]); // ['\xff\x00\xfe']
    const decodedArr = decodeCell(
      { data: rawArrBytes, isNull: false },
      parseColumnType("a", "Array(String)"),
      true
    ) as Uint8Array[];
    assert.deepEqual(Array.from(decodedArr[0]), [0xff, 0x00, 0xfe]);
  });

  it("stays byte-for-byte synced with ../coordinatordb-go/spec when present", (t) => {
    if (!fs.existsSync(UPSTREAM_SPEC_DIR)) {
      return t.skip("standalone checkout without sibling ../coordinatordb-go/spec");
    }
    for (const name of ["CLIENT_CONTRACT.md", "error_codes.json", "formats.json", "conformance.json"]) {
      const localBytes = fs.readFileSync(path.join(LOCAL_SPEC_DIR, name), "utf8");
      const upstreamBytes = fs.readFileSync(path.join(UPSTREAM_SPEC_DIR, name), "utf8");
      assert.equal(localBytes, upstreamBytes, `spec/${name} drifted from ../coordinatordb-go/spec/${name}`);
    }
  });
});

function decodeConformanceValue(kind: string, value: unknown): unknown {
  switch (kind) {
    case "null":
      return null;
    case "bool":
      return Boolean(value);
    case "int64":
    case "uint64":
    case "int128":
    case "uint128":
    case "uint256":
      return BigInt(String(value));
    case "float64_nan":
      return Number.NaN;
    case "float64_pos_inf":
      return Number.POSITIVE_INFINITY;
    case "float64_neg_inf":
      return Number.NEGATIVE_INFINITY;
    case "decimal":
      return Decimal.parse(String(value));
    case "string":
      return String(value);
    case "bytes_hex": {
      const hex = String(value);
      const out = new Uint8Array(hex.length / 2);
      for (let i = 0; i < out.length; i++) {
        out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
      }
      return out;
    }
    case "date":
      return CoordinatorDate.parse(String(value));
    case "datetime_utc":
      return new Date(String(value));
    case "uuid":
      return UUID.parse(String(value));
    case "array_int64":
      return (value as number[]).map((n) => BigInt(n));
    case "array_string":
      return value as string[];
    case "map_string_int64":
      return new Map(Object.entries(value as Record<string, number>).map(([k, v]) => [k, BigInt(v)]));
    default:
      throw new Error(`Unknown conformance kind: ${kind}`);
  }
}
