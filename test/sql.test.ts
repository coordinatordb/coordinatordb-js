import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  CoordinatorDate,
  Decimal,
  Format,
  UUID,
  bindPositional,
  extractInsertColumnList,
  formatHTTPParam,
  formatSQLLiteral,
  leadingKeyword,
  prepareForFormat,
} from "../src/index.js";

describe("SQL Lexer, Binding, and Literal Formatting", () => {
  it("handles leadingKeyword and prepareForFormat", () => {
    assert.equal(
      leadingKeyword("  /* outer /* nested */ */ -- line\n (SELECT 1) UNION ALL (SELECT 2)"),
      "SELECT"
    );
    assert.equal(
      prepareForFormat("SELECT 1; -- trailing", Format.TSVWithNamesAndTypes),
      "SELECT 1\nFORMAT tsv_with_column_names_and_types"
    );
    assert.equal(
      prepareForFormat("SELECT 1 FORMAT json_lines", Format.TSVWithNamesAndTypes),
      "SELECT 1 FORMAT json_lines"
    );
  });

  it("binds positional '?' while ignoring quotes, dollar-quotes, and comments", () => {
    const sql =
      "SELECT '?' AS q, $$not ? here$$, $t$also ?$t$, /* ? /* ? */ */ id FROM t WHERE name = ? AND score > ? -- ?\n# ?\n";
    const bound = bindPositional(sql, ["it's\nme", 42.5]);
    assert.equal(
      bound,
      "SELECT '?' AS q, $$not ? here$$, $t$also ?$t$, /* ? /* ? */ */ id FROM t WHERE name = 'it\\'s\\nme' AND score > 42.5 -- ?\n# ?\n"
    );
  });

  it("formats exact CoordinatorDB SQL literals", () => {
    const cases: Array<[unknown, string]> = [
      [null, "NULL"],
      [undefined, "NULL"],
      [true, "true"],
      [false, "false"],
      [Number.NaN, "CAST('nan' AS Float64)"],
      [Number.POSITIVE_INFINITY, "CAST('inf' AS Float64)"],
      [Number.NEGATIVE_INFINITY, "CAST('-inf' AS Float64)"],
      [18446744073709551615n, "18446744073709551615"],
      [
        -170141183460469231731687303715884105727n,
        "to_int128('-170141183460469231731687303715884105727')",
      ],
      [
        115792089237316195423570985008687907853269984665640564039457584007913129639935n,
        "to_uint256('115792089237316195423570985008687907853269984665640564039457584007913129639935')",
      ],
      [new CoordinatorDate(2026, 12, 20), "to_date('2026-12-20')"],
      [new CoordinatorDate(1970, 1, 1), "to_date('1970-01-01')"],
      [new CoordinatorDate(2149, 6, 6), "to_date('2149-06-06')"],
      [new CoordinatorDate(1969, 12, 31), "to_date32('1969-12-31')"],
      [new CoordinatorDate(1950, 5, 15), "to_date32('1950-05-15')"],
      [new CoordinatorDate(2149, 6, 7), "to_date32('2149-06-07')"],
      [new CoordinatorDate(2200, 1, 1), "to_date32('2200-01-01')"],
      [new Date("2026-12-20T12:34:56.000Z"), "CAST('2026-12-20 12:34:56' AS DateTime('UTC'))"],
      [new Date("1950-05-15T12:00:00.000Z"), "CAST('1950-05-15 12:00:00' AS DateTime64(0, 'UTC'))"],
      [new Date("2200-01-01T00:00:00.000Z"), "CAST('2200-01-01 00:00:00' AS DateTime64(0, 'UTC'))"],
      [new Date("2026-12-20T12:34:56.123Z"), "CAST('2026-12-20 12:34:56.123000' AS DateTime64(6, 'UTC'))"],
      [
        UUID.parse("550e8400-e29b-41d4-a716-446655440000"),
        "to_uuid('550e8400-e29b-41d4-a716-446655440000')",
      ],
      [new Uint8Array([0xde, 0xad, 0xbe, 0xef]), "hex_decode('deadbeef')"],
      [[1, 2, 3], "[1, 2, 3]"],
      [
        new Map<string, number>([
          ["b", 2],
          ["a", 1],
        ]),
        "map('a', 1, 'b', 2)",
      ],
      [Decimal.parse("19.99"), "CAST('19.99' AS Decimal(4, 2))"],
      [Decimal.parse("42"), "42"],
      [
        Decimal.parse("12345678901234567890.1234567890"),
        "CAST('12345678901234567890.1234567890' AS Decimal(30, 10))",
      ],
    ];
    for (const [val, want] of cases) {
      assert.equal(formatSQLLiteral(val), want);
    }
  });

  it("formats HTTP params including arrays, maps, and special floats", () => {
    assert.equal(formatHTTPParam(null), "\\N");
    assert.equal(formatHTTPParam([1, 2, 3]), "[1,2,3]");
    assert.equal(formatHTTPParam(["a", "it's"]), "['a','it\\'s']");
    assert.equal(
      formatHTTPParam(
        new Map<string, number>([
          ["b", 2],
          ["a", 1],
        ])
      ),
      "{'a':1,'b':2}"
    );
    assert.equal(formatHTTPParam(Number.NaN), "nan");
    assert.equal(formatHTTPParam(Number.POSITIVE_INFINITY), "inf");
    assert.equal(formatHTTPParam(Number.NEGATIVE_INFINITY), "-inf");
  });

  it("extracts explicit INSERT column list while ignoring SETTINGS and VALUES", () => {
    assert.deepEqual(
      extractInsertColumnList("INSERT INTO db.events (id, kind) SETTINGS max_threads = 2"),
      ["id", "kind"]
    );
    assert.deepEqual(extractInsertColumnList("INSERT INTO events VALUES (1, 2)"), []);
  });
});
