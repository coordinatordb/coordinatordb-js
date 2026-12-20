import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  CoordinatorDate,
  Decimal,
  Rows,
  UUID,
  decodeCell,
  parseColumnType,
  parseTSVDataLine,
} from "../src/index.js";

const enc = new TextEncoder();

function streamFromText(text: string): ReadableStream<Uint8Array> {
  const bytes = enc.encode(text);
  return new ReadableStream<Uint8Array>({
    start(controller) {
      // Feed in small chunks to stress boundary handling.
      for (let i = 0; i < bytes.length; i += 7) {
        controller.enqueue(bytes.subarray(i, Math.min(i + 7, bytes.length)));
      }
      controller.close();
    },
  });
}

describe("TSV Parser and Custom Types", () => {
  it("parses exact escapes, NULL vs literal \\N, and composite strings", () => {
    const colTypes = [
      parseColumnType("id", "UInt64"),
      parseColumnType("text", "Nullable(String)"),
      parseColumnType("null_col", "Nullable(String)"),
      parseColumnType("arr", "Array(String)"),
    ];
    const line = enc.encode("42\ta\\tb\\nc\\'d\\\\N\\0e\t\\N\t['it\\'s','ok']");
    const cells = parseTSVDataLine(line, colTypes);

    assert.equal(decodeCell(cells[0], colTypes[0]), 42n);
    assert.equal(decodeCell(cells[1], colTypes[1]), "a\tb\nc'd\\N\0e");
    assert.equal(decodeCell(cells[2], colTypes[2]), null);
    assert.deepEqual(decodeCell(cells[3], colTypes[3]), ["it's", "ok"]);
  });

  it("streams long lines (>200 KiB) cleanly", async () => {
    const big = "x".repeat(200 * 1024);
    const input = `col\nString\n${big}\n`;
    const rows = await Rows.create<{ col: string }>(
      streamFromText(input),
      "text/tab-separated-values; charset=UTF-8; header=present"
    );
    const all = await rows.toArray();
    assert.equal(all.length, 1);
    assert.equal(all[0].col.length, big.length);
  });

  it("rejects headerless TSV responses", async () => {
    await assert.rejects(
      () => Rows.create(streamFromText("1\t2.5\n"), "text/tab-separated-values; charset=UTF-8"),
      /headerless TSV/
    );
  });

  it("decodes JSON, named Tuple, Map, and Array(DateTime64(6, 'Asia/Tokyo')) accurately", () => {
    const arrTZ = parseColumnType("ts_arr", "Nullable(Array(DateTime64(6, 'Asia/Tokyo')))");
    const decodedArr = decodeCell(
      { data: enc.encode("['2026-12-19 09:00:00.000000']"), isNull: false },
      arrTZ
    ) as Date[];
    assert.equal(decodedArr.length, 1);
    assert.equal(decodedArr[0].toISOString(), "2026-12-19T00:00:00.000Z");

    const jsonCol = parseColumnType("meta", "Nullable(JSON)");
    assert.deepEqual(
      decodeCell({ data: enc.encode('{"role":"admin","tier":3}'), isNull: false }, jsonCol),
      { role: "admin", tier: 3 }
    );
    assert.equal(decodeCell({ data: null, isNull: true }, jsonCol), null);

    const tupleCol = parseColumnType("pair", "Tuple(name String, score Int64)");
    assert.deepEqual(decodeCell({ data: enc.encode("('alice',42)"), isNull: false }, tupleCol), {
      name: "alice",
      score: 42n,
    });

    const quotedTupleCol = parseColumnType("qt", "Tuple(`a b` Int8, `x,y` String)");
    assert.deepEqual(decodeCell({ data: enc.encode("(7,'ok')"), isNull: false }, quotedTupleCol), {
      "a b": 7,
      "x,y": "ok",
    });

    const qbitCol = parseColumnType("qb", "QBit(Float32, 3)");
    assert.deepEqual(decodeCell({ data: enc.encode("[0.25,0.5,1]"), isNull: false }, qbitCol), [
      0.25, 0.5, 1,
    ]);

    const nestedCol = parseColumnType("nest", "Nested(k String, v Int32)");
    assert.deepEqual(
      decodeCell({ data: enc.encode("[('a',1),('b',2)]"), isNull: false }, nestedCol),
      [
        { k: "a", v: 1 },
        { k: "b", v: 2 },
      ]
    );

    const mapCol = parseColumnType("mp", "Map(String, Int64)");
    const mp = decodeCell({ data: enc.encode("{'ok':100,'err':2}"), isNull: false }, mapCol) as Map<
      string,
      bigint
    >;
    assert.equal(mp.get("ok"), 100n);
    assert.equal(mp.get("err"), 2n);
  });

  it("validates Decimal, CoordinatorDate, and UUID helpers", () => {
    const d = Decimal.parse("12345.67890");
    assert.equal(d.toString(), "12345.67890");
    assert.equal(d.isZero(), false);
    assert.equal(Decimal.parse("0.00").isZero(), true);
    assert.equal(JSON.stringify(d), '"12345.67890"');

    const dt = CoordinatorDate.parse("2026-12-20");
    assert.equal(dt.toString(), "2026-12-20");
    assert.equal(dt.toDate().toISOString(), "2026-12-20T00:00:00.000Z");

    const pre1970Date = CoordinatorDate.parse("1950-05-15");
    assert.equal(pre1970Date.toString(), "1950-05-15");
    assert.equal(pre1970Date.toDate().toISOString(), "1950-05-15T00:00:00.000Z");

    const earlyYearDate = new CoordinatorDate(50, 3, 15);
    assert.equal(earlyYearDate.toString(), "0050-03-15");
    assert.equal(earlyYearDate.toDate().getUTCFullYear(), 50);

    const u = UUID.parse("550E8400E29B41D4A716446655440000");
    assert.equal(u.toString(), "550e8400-e29b-41d4-a716-446655440000");

    // Pre-1970 sub-second DateTime in non-UTC IANA timezone (Asia/Tokyo = UTC+9)
    const pre1970Col = parseColumnType("ts", "DateTime64(3, 'Asia/Tokyo')");
    const pre1970 = decodeCell(
      { data: new TextEncoder().encode("1970-01-01 08:59:59.500"), isNull: false },
      pre1970Col
    ) as Date;
    assert.equal(pre1970.toISOString(), "1969-12-31T23:59:59.500Z");
  });
});
