import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  Client,
  CoordinatorDate,
  Decimal,
  Format,
  SqlFragment,
  UUID,
  isClientError,
  sql,
  type ExecuteRequest,
  type ExecuteResponse,
  type InsertRequest,
  type InsertResponse,
  type PingResult,
  type SqlInput,
  type Transport,
} from "../src/index.js";
import * as web from "../src/web.js";

function makeMockTransport(captured: ExecuteRequest[]): Transport {
  const encoder = new TextEncoder();
  return {
    async execute(req: ExecuteRequest): Promise<ExecuteResponse> {
      captured.push(req);
      const bodyText = req.sql.includes("FORMAT tsv_with_column_names_and_types")
        ? "id\tkind\nUInt64\tString\n1\tpurchase\n"
        : req.sql.includes("FORMAT json_lines")
          ? '{"id":1,"kind":"purchase"}\n'
          : "";
      return {
        statusCode: 200,
        contentType: req.sql.includes("FORMAT tsv_with_column_names_and_types")
          ? "text/tab-separated-values; charset=utf-8; header=present"
          : "application/x-ndjson",
        endpoint: "http://mock:24702",
        durationMs: 1,
        inTransaction: req.sql === "BEGIN" ? true : req.sql === "COMMIT" ? false : undefined,
        body: new ReadableStream<Uint8Array>({
          start(controller) {
            if (bodyText) controller.enqueue(encoder.encode(bodyText));
            controller.close();
          },
        }),
      };
    },
    async insert(_req: InsertRequest): Promise<InsertResponse> {
      return { statusCode: 200, endpoint: "http://mock:24702", durationMs: 1 };
    },
    async ping(): Promise<PingResult> {
      return { ok: true, message: "Ok.", latencyMs: 1, endpoint: "http://mock:24702" };
    },
    async closeSession(): Promise<void> {},
    async close(): Promise<void> {},
  };
}

describe("Safe Composable SQL Fragment Builder (sql)", () => {
  it("exports sql and SqlFragment identically from Node and Web entrypoints", () => {
    assert.equal(web.sql, sql);
    assert.equal(web.SqlFragment, SqlFragment);
    assert.equal(web.sql.empty, sql.empty);
  });

  it("formats scalars, bigint, Date, CoordinatorDate, Decimal, UUID, Uint8Array, null, and nested SqlFragment", () => {
    const dt = new Date("2026-12-20T12:34:56.123Z");
    const d = new CoordinatorDate(2026, 12, 20);
    const dec = Decimal.parse("19.99");
    const uuid = UUID.parse("550e8400-e29b-41d4-a716-446655440000");
    const bytes = new Uint8Array([0xca, 0xfe]);
    const nested = sql`amount >= ${dec}`;

    const q = sql`SELECT ${1}, ${"hello"}, ${true}, ${false}, ${null}, ${undefined}, ${9007199254740993n}, ${dt}, ${d}, ${dec}, ${uuid}, ${bytes} WHERE ${nested}`;
    assert.ok(q instanceof SqlFragment);
    assert.equal(
      q.toSQL(),
      "SELECT 1, 'hello', true, false, NULL, NULL, 9007199254740993, " +
        "CAST('2026-12-20 12:34:56.123000' AS DateTime64(6, 'UTC')), " +
        "to_date('2026-12-20'), " +
        "CAST('19.99' AS Decimal(4, 2)), " +
        "to_uuid('550e8400-e29b-41d4-a716-446655440000'), " +
        "hex_decode('cafe') " +
        "WHERE amount >= CAST('19.99' AS Decimal(4, 2))"
    );
    assert.equal(q.toString(), q.toSQL());
    assert.equal(q.isEmpty(), false);
  });

  it("supports SqlFragment.empty, isEmpty, raw, value, and immutable append", () => {
    assert.equal(sql.empty.toSQL(), "");
    assert.equal(sql.empty.toString(), "");
    assert.equal(sql.empty.isEmpty(), true);
    assert.equal(sql``.isEmpty(), true);
    assert.equal(sql`   \n\t  `.isEmpty(), true);
    assert.equal(sql.raw("").isEmpty(), true);
    assert.equal(sql.raw("   ").isEmpty(), true);
    assert.equal(sql.raw("DESC").toSQL(), "DESC");
    assert.equal(sql.value("O'Reilly").toSQL(), "'O\\'Reilly'");
    assert.equal(sql.value(null).toSQL(), "NULL");

    const base = sql`SELECT id FROM ${sql.ident("events")}`;
    const limited = base.append(sql` LIMIT ${10}`);
    assert.equal(base.toSQL(), 'SELECT id FROM "events"');
    assert.equal(limited.toSQL(), 'SELECT id FROM "events" LIMIT 10');
    assert.equal(sql.empty.append(base), base);
    assert.equal(base.append(sql.empty), base);

    // Runtime guard: append() must reject raw strings
    assert.throws(
      () => base.append(" LIMIT 10" as unknown as SqlFragment),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
    // Runtime guard: sql.value() rejects SqlFragment
    assert.throws(
      () => sql.value(sql`1`),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
    // Runtime guard: sql.raw() rejects non-string
    assert.throws(
      () => sql.raw(123 as unknown as string),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
  });

  it("quotes single & qualified identifiers, escapes backslash and double-quote, and rejects empty parts", () => {
    assert.equal(sql.ident("events").toSQL(), '"events"');
    assert.equal(sql.ident("analytics", "events").toSQL(), '"analytics"."events"');
    assert.equal(sql.ident("analytics", "events", "user_id").toSQL(), '"analytics"."events"."user_id"');
    assert.equal(sql.ident('weird"name').toSQL(), '"weird""name"');
    assert.equal(sql.ident("path\\name").toSQL(), '"path\\\\name"');
    assert.equal(sql.ident('a\\"b; DROP TABLE t; --').toSQL(), '"a\\\\""b; DROP TABLE t; --"');

    assert.throws(
      () => sql.ident(),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
    assert.throws(
      () => sql.ident(""),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
    assert.throws(
      () => sql.ident("   "),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
    assert.throws(
      () => sql.ident("db", "  "),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
  });

  it("formats sql.list() from iterables, supports nested SqlFragment, and rejects empty or string inputs", () => {
    assert.equal(sql.list([1, 2, 3]).toSQL(), "1, 2, 3");
    assert.equal(sql.list(new Set(["a", "b'c"])).toSQL(), "'a', 'b\\'c'");
    assert.equal(sql.list([1, sql.raw("DEFAULT"), null]).toSQL(), "1, DEFAULT, NULL");

    function* gen(): Generator<bigint> {
      yield 10n;
      yield 20n;
    }
    assert.equal(sql.list(gen()).toSQL(), "10, 20");

    assert.throws(
      () => sql.list([]),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
    assert.throws(
      () => sql.list("abc" as unknown as Iterable<unknown>),
      (err) => isClientError(err, "INVALID_CONFIG")
    );
  });

  it("supports sql.join(), sql.and(), sql.or(), and sql.where() with falsy skipping and boolean precedence", () => {
    // sql.join
    assert.equal(sql.join([null, undefined, false, sql.empty, sql`   `]).isEmpty(), true);
    assert.equal(
      sql.join([sql.ident("id"), false, null, sql.ident("kind"), undefined, sql.empty]).toSQL(),
      '"id", "kind"'
    );
    assert.equal(
      sql.join([sql`a = ${1}`, sql`b = ${2}`], " | ").toSQL(),
      "a = 1 | b = 2"
    );
    assert.equal(
      sql.join([sql`SELECT 1`, sql`SELECT 2`], sql.raw(" UNION ALL ")).toSQL(),
      "SELECT 1 UNION ALL SELECT 2"
    );
    assert.throws(
      () => sql.join(["raw" as unknown as SqlFragment]),
      (err) => isClientError(err, "INVALID_CONFIG")
    );

    // sql.and / sql.or
    assert.equal(sql.and(null, undefined, false, sql.empty).isEmpty(), true);
    assert.equal(sql.or(null, undefined, false, sql.empty).isEmpty(), true);

    // Single active condition has no redundant parens
    assert.equal(sql.and(null, sql`a = ${1}`, false).toSQL(), "a = 1");
    assert.equal(sql.or(undefined, sql`b = ${2}`, sql.empty).toSQL(), "b = 2");

    // Multiple conditions parenthesize each branch to preserve precedence
    const orBranch = sql.or(sql`kind = ${"signup"}`, sql`kind = ${"upgrade"}`);
    assert.equal(orBranch.toSQL(), "(kind = 'signup') OR (kind = 'upgrade')");

    const combined = sql.and(sql`active = ${true}`, orBranch, null, false);
    assert.equal(
      combined.toSQL(),
      "(active = true) AND ((kind = 'signup') OR (kind = 'upgrade'))"
    );

    // sql.where
    assert.equal(sql.where().isEmpty(), true);
    assert.equal(sql.where(null, undefined, false, sql.empty).isEmpty(), true);
    assert.equal(sql.where(sql`id = ${1}`).toSQL(), "WHERE id = 1");
    assert.equal(
      sql.where(sql`active = ${true}`, orBranch).toSQL(),
      "WHERE (active = true) AND ((kind = 'signup') OR (kind = 'upgrade'))"
    );
  });

  it("safely escapes SQL injection payloads in interpolated values and identifiers", () => {
    const payload1 = "'; DROP TABLE users; --";
    const payload2 = "\\'; SELECT 1; --";
    const payload3 = "line1\nline2\0null\t'quote'\\slash";

    const q1 = sql`SELECT * FROM ${sql.ident("users")} WHERE name = ${payload1}`;
    assert.equal(q1.toSQL(), "SELECT * FROM \"users\" WHERE name = '\\'; DROP TABLE users; --'");

    const q2 = sql`SELECT * FROM ${sql.ident("users")} WHERE name = ${payload2}`;
    assert.equal(q2.toSQL(), "SELECT * FROM \"users\" WHERE name = '\\\\\\'; SELECT 1; --'");

    const q3 = sql`SELECT ${payload3}`;
    assert.equal(q3.toSQL(), "SELECT 'line1\\nline2\\0null\\t\\'quote\\'\\\\slash'");
  });

  it("works seamlessly with Client, Session, and Tx query/queryAs/exec/export", async () => {
    const captured: ExecuteRequest[] = [];
    const client = new Client({ transport: makeMockTransport(captured) });
    try {
      const q: SqlInput = sql`SELECT id, kind FROM ${sql.ident("events")} ${sql.where(
        sql`kind = ${"purchase"}`,
        sql`id IN (${sql.list([1, 2])})`
      )}`;

      const rows = await (await client.query(q)).all();
      assert.equal(rows.length, 1);

      const mapped = await (await client.queryAs((r) => `${r.kind}#${r.id}`, q)).all();
      assert.deepEqual(mapped, ["purchase#1"]);

      await client.exec(sql`DELETE FROM ${sql.ident("events")} WHERE id = ${99}`);

      const exp = await client.export(q, Format.JSONLines);
      const text = new TextDecoder().decode(await exp.bytes());
      assert.ok(text.includes('"purchase"'));

      await client.session(async (sess) => {
        await sess.exec(sql`SET max_query_time = ${30}`);
        await sess.query(q).then((r) => r.all());
        await sess.queryAs((r) => r.kind, q).then((r) => r.all());
        await sess.export(q, Format.JSONLines).then((e) => e.bytes());
        await sess.transaction(async (tx) => {
          await tx.exec(sql`INSERT INTO ${sql.ident("events")} VALUES (${1}, ${"purchase"})`);
          await tx.query(q).then((r) => r.all());
          await tx.queryAs((r) => r.id, q).then((r) => r.all());
          await tx.export(q, Format.JSONLines).then((e) => e.bytes());
        });
      });

      const expectedPrefix =
        'SELECT id, kind FROM "events" WHERE (kind = \'purchase\') AND (id IN (1, 2))';
      assert.ok(captured.some((r) => r.sql.startsWith(expectedPrefix)));
      assert.ok(captured.some((r) => r.sql === 'DELETE FROM "events" WHERE id = 99'));
      assert.ok(captured.some((r) => r.sql === 'INSERT INTO "events" VALUES (1, \'purchase\')'));
    } finally {
      await client.close();
    }
  });
});
