import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import { createRequire } from "node:module";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  AuthenticationError,
  Client,
  CoordinatorDate,
  Decimal,
  ErrorCode,
  Format,
  PermissionError,
  QueryResult,
  SqlError,
  SqlFragment,
  UUID,
  connect,
  isClientError,
  isErrorCode,
  quoteIdentifier,
  sql,
  type ClientOptions,
  type Executor,
  type FormatName,
} from "../src/index.js";
import * as web from "../src/web.js";

const requireCjs = createRequire(import.meta.url);

interface LiveServer {
  httpURL: string;
  binary?: string;
  proc?: ChildProcess;
  dataDir?: string;
}

function resolveBinary(): string | undefined {
  const candidates = [
    process.env.COORDINATORDB_BINARY?.trim(),
    path.resolve(process.cwd(), "..", "database", "target", "release", "coordinator-db"),
    path.resolve(process.cwd(), "..", "database", "target", "debug", "coordinator-db"),
  ];
  for (const c of candidates) {
    if (c && fs.existsSync(c)) return c;
  }
  return undefined;
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.listen(0, "127.0.0.1", () => {
      const port = (s.address() as net.AddressInfo).port;
      s.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

async function waitForPing(baseURL: string, timeoutMs = 15_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  const pingURL = `${baseURL.replace(/\/+$/, "")}/ping`;
  while (Date.now() < deadline) {
    try {
      const resp = await fetch(pingURL);
      if (resp.status === 200) {
        await resp.body?.cancel();
        return;
      }
    } catch {
      // Server still booting.
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`Timeout waiting for ${pingURL}`);
}

async function spawnServer(binary: string, usersXML = ""): Promise<LiveServer> {
  const tcpPort = await freePort();
  const httpPort = await freePort();
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "cdb-js-it-"));
  if (usersXML) {
    fs.writeFileSync(path.join(dataDir, "users.xml"), usersXML, { mode: 0o600 });
  }
  const cfgPath = path.join(dataDir, "config.xml");
  fs.writeFileSync(
    cfgPath,
    `<coordinator>\n  <http>\n    <enabled>true</enabled>\n    <host>127.0.0.1</host>\n    <port>${httpPort}</port>\n  </http>\n</coordinator>\n`,
    { mode: 0o600 }
  );

  const proc = spawn(
    binary,
    ["serve", "--path", dataDir, "--addr", `127.0.0.1:${tcpPort}`, "--config", cfgPath],
    { stdio: "ignore" }
  );
  const httpURL = `http://127.0.0.1:${httpPort}`;
  try {
    await waitForPing(httpURL, 15_000);
  } catch (err) {
    proc.kill("SIGKILL");
    fs.rmSync(dataDir, { recursive: true, force: true });
    throw err;
  }
  return { httpURL, binary, proc, dataDir };
}

async function stopServer(srv: LiveServer | undefined): Promise<void> {
  if (!srv) return;
  if (srv.proc && srv.proc.exitCode === null) {
    srv.proc.kill("SIGINT");
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        srv.proc?.kill("SIGKILL");
        resolve();
      }, 5000);
      srv.proc?.once("exit", () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }
  if (srv.dataDir) {
    fs.rmSync(srv.dataDir, { recursive: true, force: true });
  }
}

let seq = 0;
function uniqueName(prefix: string): string {
  return `${prefix}_${Date.now()}_${++seq}`;
}

async function countRows(ex: Executor, table: string): Promise<bigint> {
  const res = await ex.query(`SELECT count() FROM ${quoteIdentifier(table)}`);
  return res.scalar<bigint>();
}

describe("Live CoordinatorDB Integration Tests (Variant 3 Immutable Scoped Client)", () => {
  let srv: LiveServer | undefined;

  before(async () => {
    const ext = process.env.COORDINATORDB_HTTP_URL?.trim();
    if (ext) {
      await waitForPing(ext, 10_000);
      srv = { httpURL: ext.replace(/\/+$/, "") };
      return;
    }
    const bin = resolveBinary();
    if (bin) {
      srv = await spawnServer(bin);
    }
  });

  after(async () => {
    await stopServer(srv);
  });

  it("pings and reads version() over Node (ESM+CJS) and Web Fetch (ESM+CJS, including browser CORS GET /)", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary or COORDINATORDB_HTTP_URL available");
    const cjsNode = requireCjs(path.resolve(process.cwd(), "dist/cjs/index.js")) as {
      connect: typeof connect;
      Client: typeof Client;
    };
    const cjsWeb = requireCjs(path.resolve(process.cwd(), "dist/cjs/web.js")) as {
      connect: typeof web.connect;
      Client: typeof web.Client;
    };

    const entrypoints: Array<[string, (o?: ClientOptions | string) => Client | web.Client]> = [
      ["esm-node-connect", connect],
      ["esm-node-Client.connect", (o) => Client.connect(o)],
      ["esm-web-connect", web.connect],
      ["esm-web-Client.connect", (o) => web.Client.connect(o)],
      ["cjs-node-connect", cjsNode.connect],
      ["cjs-web-connect", cjsWeb.connect],
    ];
    for (const [label, connectFn] of entrypoints) {
      const client = connectFn({ addr: srv.httpURL });
      try {
        const res = await client.ping();
        assert.equal(res.ok, true, label);
        assert.equal(res.message, "Ok.", label);
        assert.equal(typeof res.latencyMs, "number", label);
        assert.ok(Number.isFinite(res.latencyMs) && res.latencyMs >= 0, label);
        assert.equal(res.endpoint, srv.httpURL, label);
        const ver = await client.version();
        assert.ok(ver.trim().length > 0, label);
      } finally {
        await client.close();
      }
    }

    // Verify Web Fetch probes GET / (with CORS headers) in browser/Worker runtimes
    const prevWorkerGlobal = (globalThis as { WorkerGlobalScope?: unknown }).WorkerGlobalScope;
    let seenPingURL = "";
    let seenACAO: string | null = null;
    (globalThis as { WorkerGlobalScope?: unknown }).WorkerGlobalScope = function WorkerGlobalScope() {};
    try {
      const corsClient = web.connect({
        addr: srv.httpURL,
        fetch: async (input, init) => {
          seenPingURL = String(input);
          const resp = await globalThis.fetch(input, init);
          seenACAO = resp.headers.get("access-control-allow-origin");
          return resp;
        },
      });
      try {
        const ping = await corsClient.ping();
        assert.equal(ping.ok, true);
        assert.equal(ping.message, "Ok.");
        assert.equal(ping.endpoint, srv.httpURL);
        assert.equal(seenPingURL, `${srv.httpURL}/`);
        assert.equal(seenACAO, "*");
      } finally {
        await corsClient.close();
      }
    } finally {
      if (prevWorkerGlobal === undefined) {
        delete (globalThis as { WorkerGlobalScope?: unknown }).WorkerGlobalScope;
      } else {
        (globalThis as { WorkerGlobalScope?: unknown }).WorkerGlobalScope = prevWorkerGlobal;
      }
    }
  });

  it("supports scoped clones, hooks, unified Executor methods, and Parquet file export/import round-trip", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const hookEvents: string[] = [];
    const root = Client.connect({
      addr: srv.httpURL,
      hooks: {
        onBeforeRequest() {
          hookEvents.push("before");
        },
        onAfterResponse() {
          hookEvents.push("after");
        },
      },
    });
    const dbName = uniqueName("js_v3_db");
    const tbl = uniqueName("js_v3_tbl");
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cdb-js-io-"));
    const pqFile = path.join(tmpDir, "export.parquet");

    try {
      await root.exec(`CREATE DATABASE IF NOT EXISTS ${quoteIdentifier(dbName)}`);
      const dbs = await (await root.query("SHOW DATABASES")).column<string>(0);
      assert.ok(dbs.includes(dbName));

      // Scoped clone targeting dbName with shared transport & non-owning close
      const scoped = root.withDatabase(dbName).withHeader("X-App", "v3-test");
      assert.equal(scoped.transport, root.transport);

      const execRes = await scoped.exec(
        `CREATE TABLE "${tbl}" (id UInt64, label String, amount Decimal(10, 2)) ORDER BY id`
      );
      assert.equal(execRes.httpStatus, 200);
      assert.equal(execRes.endpoint, srv.httpURL);
      assert.ok(hookEvents.includes("before") && hookEvents.includes("after"));

      // DESCRIBE TABLE via query()
      const descRes = await scoped.query<{ name: string; type: string }>(
        `DESCRIBE TABLE "${tbl}"`
      );
      assert.ok(descRes instanceof QueryResult);
      const cols = await descRes.all();
      assert.deepEqual(
        cols.map((c) => c.name),
        ["id", "label", "amount"]
      );

      // insert(): row objects and async generator
      const ins1 = await scoped.insert(tbl, [
        { label: "first", id: 1, amount: Decimal.parse("10.50") },
        { label: "second", id: 2, amount: Decimal.parse("20.00") },
      ]);
      assert.equal(ins1.rowsSent, 2);
      assert.equal(ins1.batches, 1);

      async function* genRows() {
        yield [3, "third", Decimal.parse("30.25")];
        yield [4, "fourth", Decimal.parse("40.00")];
      }
      const ins2 = await scoped.insert(tbl, genRows(), {
        columns: ["id", "label", "amount"],
      });
      assert.equal(ins2.rowsSent, 2);

      assert.equal(await countRows(scoped, tbl), 4n);

      // QueryResult collectors: column(), first(), meta() via scoped readOnly clone
      const scopedRO = scoped.withReadOnly().withTimeout(5_000);
      const qAll = await scopedRO.query<{ id: bigint; label: string }>(
        `SELECT id, label FROM "${tbl}" ORDER BY id`
      );
      assert.equal(qAll.meta().httpStatus, 200);
      assert.deepEqual(await qAll.column<string>("label"), ["first", "second", "third", "fourth"]);

      const qFirst = await scopedRO.query<{ id: bigint; label: string }>(
        `SELECT id, label FROM "${tbl}" ORDER BY id`
      );
      assert.deepEqual(await qFirst.first(), { id: 1n, label: "first" });

      // ExportResult.saveTo() + TRUNCATE + insert(fs.createReadStream) round-trip!
      const exp = await scopedRO.export(`SELECT * FROM "${tbl}"`, Format.Parquet);
      assert.equal(exp.meta().httpStatus, 200);
      await exp.saveTo(pqFile);
      assert.ok(fs.statSync(pqFile).size > 8);

      await scoped.exec(`TRUNCATE TABLE "${tbl}"`);
      assert.equal(await countRows(scoped, tbl), 0n);

      const imported = await scoped.insert(tbl, fs.createReadStream(pqFile), {
        format: Format.Parquet,
      });
      assert.equal(imported.batches, 1);
      assert.equal(await countRows(scoped, tbl), 4n);

      // ExportResult.writeTo(WritableStream)
      const expJson = await scopedRO.export(`SELECT * FROM "${tbl}"`, Format.JSONLines);
      const chunks: Uint8Array[] = [];
      await expJson.writeTo(
        new WritableStream<Uint8Array>({
          write(c) {
            chunks.push(c);
          },
        })
      );
      const jsonText = new TextDecoder().decode(Buffer.concat(chunks));
      assert.ok(jsonText.includes('"first"') && jsonText.includes('"fourth"'));

      await scoped.exec(`DROP TABLE IF EXISTS "${tbl}"`);
      await assert.rejects(
        () => countRows(scoped, tbl),
        (err: unknown) => err instanceof SqlError && isErrorCode(err, ErrorCode.UnknownTable)
      );

      // Non-owning close on scoped clones does NOT close root!
      await scopedRO.close();
      await scoped.close();
      assert.equal(scoped.isClosed, true);
      assert.equal(root.isClosed, false);
      assert.ok((await root.version()).length > 0);
    } finally {
      await root.exec(`DROP DATABASE IF EXISTS ${quoteIdentifier(dbName)}`).catch(() => {});
      await root.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("round-trips all CoordinatorDB data types with exact fidelity", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = connect({ addr: srv.httpURL });
    const tbl = uniqueName("js_types");
    try {
      await client.exec(`
        CREATE TABLE ${tbl} (
          id UInt64,
          b Bool,
          i8 Int8,
          i16 Int16,
          i32 Int32,
          i64 Int64,
          u8 UInt8,
          u16 UInt16,
          u32 UInt32,
          u64 UInt64,
          i128 Int128,
          u128 UInt128,
          i256 Int256,
          u256 UInt256,
          f32 Float32,
          f64 Float64,
          dec Decimal(12, 2),
          dec38 Decimal(38, 10),
          s String,
          ns Nullable(String),
          lc LowCardinality(String),
          fs FixedString(8),
          d Date,
          d32 Date32,
          tm Time,
          tm64 Time64(6),
          dt DateTime('UTC'),
          dt64 DateTime64(6, 'UTC'),
          u UUID,
          ip4 IPv4,
          ip6 IPv6,
          en Enum8('active' = 1, 'it''s' = 2),
          arr_i Array(Int64),
          arr_s Array(String),
          vec Array(Float32),
          mp Map(String, Int64),
          tup Tuple(String, Int64),
          js JSON,
          njson Nullable(JSON)
        ) ORDER BY id
      `);

      const sampleUUID = UUID.parse("550e8400-e29b-41d4-a716-446655440000");
      const i128Val = -170141183460469231731687303715884105727n;
      const u128Val = 340282366920938463463374607431768211455n;
      const i256Val =
        -57896044618658097711785492504343953926634992332820282019728792003956564819967n;
      const u256Val =
        115792089237316195423570985008687907853269984665640564039457584007913129639935n;
      const dtVal = new Date("2026-12-20T12:34:56.000Z");
      const dt64Val = new Date("2026-12-20T12:34:56.123Z");
      const dt64Pre1970 = new Date("1950-05-15T12:00:00.000Z");
      const dt64Future = new Date("2200-01-01T00:00:00.000Z");
      const trickyStr = "hello\tworld\nline2\r\n 'quoted' \\back \\N emoji: 🚀";

      const batch = client.batch(tbl);
      await batch.append(
        1n,
        true,
        -128,
        -32768,
        -2147483648,
        -9223372036854775808n,
        255,
        65535,
        4294967295,
        18446744073709551615n,
        i128Val,
        u128Val,
        i256Val,
        u256Val,
        3.25,
        -123456.789012,
        Decimal.parse("98765432.12"),
        Decimal.parse("12345678901234567890123456.1234567891"),
        trickyStr,
        "",
        "purchase",
        "ABCDEFGH",
        new CoordinatorDate(2026, 12, 20),
        new CoordinatorDate(1950, 5, 15),
        "-123:45:56",
        "12:34:56.123456",
        dtVal,
        dt64Val,
        sampleUUID,
        "192.168.1.42",
        "2001:db8::1",
        "it's",
        [-5n, 0n, 42n],
        ["alpha", "it's", "a,b", "c\\d", "omega"],
        [0.25, 0.5, 0.75],
        new Map<string, bigint>([
          ["ok", 100n],
          ["err", 2n],
        ]),
        "('pair_val', 42)",
        { role: "admin", tier: 3 },
        { env: "prod" }
      );
      await batch.append(
        2n,
        false,
        127,
        32767,
        2147483647,
        9223372036854775807n,
        0,
        0,
        0,
        0n,
        0n,
        0n,
        0n,
        42n,
        Number.POSITIVE_INFINITY,
        Number.NaN,
        Decimal.parse("-0.01"),
        Decimal.parse("-98765432109876543210987654.9876543219"),
        "",
        null,
        "signup",
        "WXYZ1234",
        new CoordinatorDate(2020, 1, 1),
        new CoordinatorDate(2200, 1, 1),
        "00:00:00",
        "00:00:00.000001",
        dtVal,
        dt64Pre1970,
        sampleUUID,
        "10.0.0.1",
        "::1",
        "active",
        [],
        [],
        [1, 0, 0],
        new Map(),
        "('', -1)",
        {},
        null
      );
      await batch.append(
        3n,
        true,
        0,
        0,
        0,
        0n,
        1,
        1,
        1,
        1n,
        1n,
        1n,
        1n,
        1n,
        Number.NEGATIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
        Decimal.parse("0.00"),
        Decimal.parse("0.0000000000"),
        "\\N",
        "\\N",
        "other",
        "12345678",
        new CoordinatorDate(1970, 1, 1),
        new CoordinatorDate(1969, 12, 31),
        "10:20:30",
        "23:59:59.999999",
        dtVal,
        dt64Future,
        sampleUUID,
        "127.0.0.1",
        "::1",
        "active",
        [1n],
        [""],
        [0],
        new Map([["k:1", -9n]]),
        "('it\\'s', 0)",
        { ok: true },
        null
      );
      const sendRes = await batch.send();
      assert.equal(sendRes.rowsSent, 3);
      assert.equal(batch.rowsSent(), 3);

      const rows = await (
        await client.withReadOnly().query<Record<string, unknown>>(`SELECT * FROM ${tbl} ORDER BY id`)
      ).all();
      assert.equal(rows.length, 3);
      const r1 = rows[0];
      assert.equal(r1.id, 1n);
      assert.equal(r1.b, true);
      assert.equal(r1.i8, -128);
      assert.equal(r1.i16, -32768);
      assert.equal(r1.i32, -2147483648);
      assert.equal(r1.i64, -9223372036854775808n);
      assert.equal(r1.u8, 255);
      assert.equal(r1.u16, 65535);
      assert.equal(r1.u32, 4294967295);
      assert.equal(r1.u64, 18446744073709551615n);
      assert.equal(r1.i128, i128Val);
      assert.equal(r1.u128, u128Val);
      assert.equal(r1.i256, i256Val);
      assert.equal(r1.u256, u256Val);
      assert.equal((r1.dec as Decimal).toString(), "98765432.12");
      assert.equal((r1.dec38 as Decimal).toString(), "12345678901234567890123456.1234567891");
      assert.equal(r1.s, trickyStr);
      assert.equal(r1.ns, "");
      assert.equal(r1.lc, "purchase");
      assert.equal(r1.fs, "ABCDEFGH");
      assert.equal((r1.d as CoordinatorDate).toString(), "2026-12-20");
      assert.equal((r1.d32 as CoordinatorDate).toString(), "1950-05-15");
      assert.equal(r1.tm, "-123:45:56");
      assert.equal(r1.tm64, "12:34:56.123456");
      assert.equal((r1.dt as Date).toISOString(), dtVal.toISOString());
      assert.equal((r1.dt64 as Date).toISOString(), dt64Val.toISOString());
      assert.equal(r1.u, sampleUUID.toString());
      assert.equal(r1.ip4, "192.168.1.42");
      assert.equal(r1.ip6, "2001:db8::1");
      assert.equal(r1.en, "it's");
      assert.deepEqual(r1.arr_i, [-5n, 0n, 42n]);
      assert.deepEqual(r1.arr_s, ["alpha", "it's", "a,b", "c\\d", "omega"]);
      assert.deepEqual(r1.vec, [0.25, 0.5, 0.75]);
      assert.equal((r1.mp as Map<string, bigint>).get("ok"), 100n);
      assert.deepEqual(r1.tup, ["pair_val", 42n]);
      assert.deepEqual(r1.js, { role: "admin", tier: 3 });
      assert.deepEqual(r1.njson, { env: "prod" });

      const r2 = rows[1];
      assert.equal(r2.ns, null);
      assert.equal(r2.njson, null);
      assert.equal(r2.f32, Number.POSITIVE_INFINITY);
      assert.ok(Number.isNaN(r2.f64 as number));
      assert.equal((r2.d32 as CoordinatorDate).toString(), "2200-01-01");
      assert.equal((r2.dt64 as Date).toISOString(), dt64Pre1970.toISOString());
      assert.equal(r2.en, "active");
      assert.deepEqual(r2.arr_s, []);
      assert.deepEqual(r2.tup, ["", -1n]);

      const r3 = rows[2];
      assert.equal(r3.s, "\\N");
      assert.equal(r3.ns, "\\N");
      assert.equal(r3.f32, Number.NEGATIVE_INFINITY);
      assert.equal(r3.f64, Number.NEGATIVE_INFINITY);
      assert.equal((r3.d32 as CoordinatorDate).toString(), "1969-12-31");
      assert.equal((r3.dt64 as Date).toISOString(), dt64Future.toISOString());
      assert.equal((r3.mp as Map<string, bigint>).get("k:1"), -9n);
      assert.deepEqual(r3.tup, ["it's", 0n]);

      const trickyPayload = { msg: "line1\nline2\tok\\end", quote: 'say "hi" it\'s' };
      const trickyJson = await (
        await client.query("SELECT CAST(? AS JSON)", [trickyPayload])
      ).scalar<Record<string, unknown>>();
      assert.deepEqual(trickyJson, trickyPayload);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(tbl)}`).catch(() => {});
      await client.close();
    }
  });

  it("preserves lossless binary Uint8Array bytes via client.withRawStrings()", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = connect({ addr: srv.httpURL });
    const rawRO = client.withRawStrings().withReadOnly();
    const tbl = uniqueName("js_bin");
    try {
      await client.exec(
        `CREATE TABLE ${tbl} (id UInt64, payload String, fixed FixedString(8)) ORDER BY id`
      );
      const raw = new Uint8Array([0x00, 0x01, 0x09, 0x0a, 0x0d, 0x27, 0x5c, 0x7f, 0x80, 0xfe, 0xff]);
      const fixedRaw = new Uint8Array([0x00, 0xff, 0xfe, 0x41, 0x00, 0x00, 0x00, 0x00]);
      await client.exec(`INSERT INTO ${tbl} VALUES (?, ?, ?)`, [1, raw, fixedRaw]);
      const row = await (
        await rawRO.query<{ id: bigint; payload: Uint8Array; fixed: Uint8Array }>(
          `SELECT id, payload, fixed FROM ${tbl}`
        )
      ).one();
      assert.deepEqual(row.payload, raw);
      assert.deepEqual(row.fixed, fixedRaw);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(tbl)}`).catch(() => {});
      await client.close();
    }
  });

  it("supports auto-detected named/positional params, typed SqlError, and readOnly PermissionError enforcement", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const rwClient = connect({ addr: srv.httpURL });
    const roClient = rwClient.withReadOnly();
    const tbl = uniqueName("js_ro_guard");
    try {
      await rwClient.exec(`CREATE TABLE ${tbl} (id UInt64, v String) ORDER BY id`);

      const sum = await (
        await roClient.query("SELECT {a:Int64} + {b:Int64}", { a: 17, b: 25 })
      ).scalar<bigint>();
      assert.equal(sum, 42n);

      const litNull = await (
        await roClient.query("SELECT :raw", { raw: "\\N" })
      ).scalar<string>();
      assert.equal(litNull, "\\N");

      const d32Param = await (
        await roClient.query("SELECT {d:Date32}", { d: new CoordinatorDate(1950, 5, 15) })
      ).scalar<CoordinatorDate>();
      assert.equal(d32Param.toString(), "1950-05-15");

      const arrLen = await (
        await roClient.query("SELECT length({nums:Array(Int64)})", { nums: [10, 20, 30, 40] })
      ).scalar<bigint>();
      assert.equal(arrLen, 4n);

      const dq = await (
        await roClient.query(
          "SELECT concat($$question ? inside$$, ' ? ', /* ? */ ?, '') -- ?\n",
          ["ok"]
        )
      ).scalar<string>();
      assert.equal(dq, "question ? inside ? ok");

      const posRow = await (
        await roClient.withRawStrings().query<{
          b: Uint8Array;
          dec: Decimal;
          d: CoordinatorDate;
          d32: CoordinatorDate;
          arr: Uint8Array[];
          mp: Map<Uint8Array, number>;
          n: null;
        }>("SELECT ? AS b, ? AS dec, ? AS d, ? AS d32, ? AS arr, ? AS mp, ? AS n", [
          new Uint8Array([0x00, 0xff, 0xfe]),
          Decimal.parse("12345678901234567890.1234567891"),
          new CoordinatorDate(2026, 12, 20),
          new CoordinatorDate(1950, 5, 15),
          ["a,b", "it's"],
          new Map([["k", 7]]),
          null,
        ])
      ).one();
      assert.deepEqual(posRow.b, new Uint8Array([0x00, 0xff, 0xfe]));
      assert.equal(posRow.dec.toString(), "12345678901234567890.1234567891");
      assert.equal(posRow.d.toString(), "2026-12-20");
      assert.equal(posRow.d32.toString(), "1950-05-15");
      assert.equal(posRow.n, null);

      // Typed SqlError on unknown table
      await assert.rejects(
        () => roClient.query("SELECT * FROM definitely_missing_table_xyz"),
        (err: unknown) => err instanceof SqlError && isErrorCode(err, ErrorCode.UnknownTable)
      );

      // ReadOnly enforcement -> PermissionError (403 READ_ONLY)
      await assert.rejects(
        () => roClient.exec("CREATE TABLE ro_deny_test (id UInt64) ORDER BY id"),
        (err: unknown) =>
          err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly) && err.httpStatus === 403
      );
      await assert.rejects(
        () => roClient.exec(`INSERT INTO ${tbl} VALUES (1, 'no')`),
        (err: unknown) =>
          err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly) && err.httpStatus === 403
      );
      await assert.rejects(
        () => roClient.exec(`DROP TABLE ${quoteIdentifier(tbl)}`),
        (err: unknown) =>
          err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly) && err.httpStatus === 403
      );
      await assert.rejects(
        async () => (await roClient.query(`INSERT INTO ${tbl} VALUES (2, 'no') RETURNING id`)).all(),
        (err: unknown) =>
          err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly) && err.httpStatus === 403
      );
      assert.throws(
        () => roClient.batch(tbl, { columns: ["id", "v"] }),
        (err: unknown) =>
          err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly) && err.httpStatus === 403
      );
      await assert.rejects(
        () => roClient.insert(tbl, '{"id":3,"v":"no"}\n', { format: Format.JSONLines }),
        (err: unknown) =>
          err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly) && err.httpStatus === 403
      );
      assert.equal(await countRows(rwClient, tbl), 0n);
    } finally {
      await rwClient.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(tbl)}`).catch(() => {});
      await roClient.close();
      await rwClient.close();
    }
  });

  it("streams 10,000 batch rows (SQLValues + TSV with Array/Map), exports/imports Parquet/XLSX/Arrow/JSONLines", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = connect({ addr: srv.httpURL });
    const srcTbl = uniqueName("js_batch_src");
    const dstTbl = uniqueName("js_batch_dst");
    try {
      await client.exec(
        `CREATE TABLE ${srcTbl} (id UInt64, kind String, amount Decimal(12, 2)) ORDER BY (kind, id)`
      );
      await client.exec(
        `CREATE TABLE ${dstTbl} (id UInt64, kind String, amount Decimal(12, 2)) ORDER BY (kind, id)`
      );

      // 1. 10,000 rows in Format.SQLValues
      const batch = client.batch(srcTbl, { columns: ["id", "kind", "amount"] });
      for (let i = 1; i <= 10_000; i++) {
        await batch.append(i, i % 2 === 0 ? "click" : "purchase", Decimal.parse("2.50"));
      }
      const b1Res = await batch.send();
      assert.equal(b1Res.rowsSent, 10_000);
      assert.equal(b1Res.batches, 1);

      // 2. 5,000 rows in Format.TSV with auto-flush batchSize=1000
      const tsvBatch = client.batch(`INSERT INTO ${srcTbl} (id, kind, amount)`, {
        batchSize: 1_000,
        format: Format.TSV,
      });
      for (let i = 10_001; i <= 15_000; i++) {
        await tsvBatch.appendObject({ id: i, kind: "tsv_event", amount: Decimal.parse("1.00") });
      }
      const b2Res = await tsvBatch.send();
      assert.equal(b2Res.rowsSent, 5_000);
      assert.equal(b2Res.batches, 5);

      // 3. Aborted batch discards rows
      const aborted = client.batch(srcTbl, { columns: ["id", "kind", "amount"] });
      await aborted.append(999_999, "aborted", Decimal.parse("9.99"));
      await aborted.abort();

      assert.equal(await countRows(client, srcTbl), 15_000n);

      // 3b. TSV batch with special escapes
      const escTbl = uniqueName("js_tsv_esc");
      await client.exec(
        `CREATE TABLE ${escTbl} (id UInt64, txt Nullable(String), tags Array(String), attrs Map(String, Int64)) ORDER BY id`
      );
      try {
        const escBatch = client.batch(escTbl, {
          columns: ["id", "txt", "tags", "attrs"],
          format: Format.TSV,
        });
        await escBatch.append(
          1,
          "\\N",
          ["it's", "a\\b", "x\ty", "a,b"],
          new Map<string, bigint>([
            ["k:1", 10n],
            ["it's", -5n],
          ])
        );
        await escBatch.append(2, null, [], new Map());
        await escBatch.send();
        const escRows = await (
          await client.query<{
            id: bigint;
            txt: string | null;
            tags: string[];
            attrs: Map<string, bigint>;
          }>(`SELECT id, txt, tags, attrs FROM ${escTbl} ORDER BY id`)
        ).all();
        assert.equal(escRows[0].txt, "\\N");
        assert.deepEqual(escRows[0].tags, ["it's", "a\\b", "x\ty", "a,b"]);
        assert.equal(escRows[0].attrs.get("k:1"), 10n);
        assert.equal(escRows[0].attrs.get("it's"), -5n);
        assert.equal(escRows[1].txt, null);
        assert.deepEqual(escRows[1].tags, []);
        assert.equal(escRows[1].attrs.size, 0);
      } finally {
        await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(escTbl)}`).catch(() => {});
      }

      // 4. Full export() + insert() round-trip across 6 formats
      const formatsToRoundTrip: FormatName[] = [
        Format.Parquet,
        Format.CSVWithNames,
        Format.JSONLines,
        Format.TSVWithNamesAndTypes,
        Format.ArrowStream,
        Format.XLSX,
      ];
      const ro = client.withReadOnly();
      for (const fmt of formatsToRoundTrip) {
        const fmtDst = uniqueName(`js_fmt_${fmt}`);
        await client.exec(
          `CREATE TABLE ${fmtDst} (id UInt64, kind String, amount Decimal(12, 2)) ORDER BY (kind, id)`
        );
        try {
          const exp = await ro.export(
            `SELECT id, kind, amount FROM ${srcTbl} WHERE id <= 25 ORDER BY id`,
            fmt
          );
          const bytes = await exp.bytes();
          if (fmt === Format.Parquet) {
            assert.equal(new TextDecoder().decode(bytes.subarray(0, 4)), "PAR1");
            assert.equal(new TextDecoder().decode(bytes.subarray(bytes.length - 4)), "PAR1");
          } else if (fmt === Format.XLSX) {
            assert.equal(new TextDecoder().decode(bytes.subarray(0, 2)), "PK");
          } else {
            assert.ok(bytes.length > 0, fmt);
          }

          await client.insert(fmtDst, bytes, { format: fmt });
          assert.equal(await countRows(client, fmtDst), 25n, `${fmt} bytes`);

          const expStream = await ro.export(
            `SELECT id, kind, amount FROM ${srcTbl} WHERE id > 25 AND id <= 40 ORDER BY id`,
            fmt
          );
          await client.insert(fmtDst, expStream.stream(), { format: fmt });
          assert.equal(await countRows(client, fmtDst), 40n, `${fmt} stream`);
        } finally {
          await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(fmtDst)}`).catch(() => {});
        }
      }
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(srcTbl)}`).catch(() => {});
      await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(dstTbl)}`).catch(() => {});
      await client.close();
    }
  });

  it("streams 100,000 rows in O(1) memory with for-await, early break, and immediate follow-up on Node and Web Fetch", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    for (const connectFn of [connect, web.connect]) {
      const client = connectFn({ addr: srv.httpURL }).withReadOnly();
      try {
        const rows = await client.query<{ number: bigint }>("SELECT number FROM numbers(100000)");
        let count = 0n;
        let sum = 0n;
        for await (const row of rows) {
          sum += row.number;
          count++;
        }
        assert.equal(count, 100_000n);
        assert.equal(sum, (99_999n * 100_000n) / 2n);

        const early = await client.query<{ number: bigint }>(
          "SELECT number, repeat('a', 64) AS pad FROM numbers(25000)"
        );
        let seen = 0;
        for await (const _row of early) {
          seen++;
          if (seen === 5) break;
        }
        assert.equal(seen, 5);
        assert.equal(await (await client.query("SELECT 12345")).scalar<number>(), 12345);
      } finally {
        await client.close();
      }
    }
  });

  it("supports stateful Session, interactive MVCC Tx, scoped savepoints, conflict retries, and multi-host failover", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const dead = await freePort();
    const liveHostPort = srv.httpURL.replace(/^http:\/\//, "");
    const client = Client.connect(`coordinatordb://127.0.0.1:${dead},${liveHostPort}/default`);
    const tbl = uniqueName("js_tx");
    const altDB = uniqueName("js_sess_db");

    try {
      const pingRes = await client.ping();
      assert.equal(pingRes.ok, true);
      assert.equal(pingRes.message, "Ok.");
      assert.equal(pingRes.endpoint, srv.httpURL);
      await client.exec(`CREATE TABLE ${tbl} (id UInt64, note String) ORDER BY id`);
      await client.exec(`CREATE DATABASE ${quoteIdentifier(altDB)}`);

      // 1. Scoped Session via client.session(): useDatabase, set, TEMP TABLE, prepare/executePrepared/deallocate, active stream guard
      await client.session(
        async (sess) => {
          await sess.useDatabase(altDB);
          assert.equal(await (await sess.query("SELECT current_database()")).scalar<string>(), altDB);
          const sessDbs = await (await sess.query("SHOW DATABASES")).column<string>(0);
          assert.ok(sessDbs.includes(altDB));

          await sess.set("max_query_time", 30);

          await sess.exec("CREATE TEMPORARY TABLE tmp_js (id UInt64, v String)");
          await sess.insert("tmp_js", [
            [1, "a"],
            [2, "b"],
          ]);
          assert.equal(await countRows(sess, "tmp_js"), 2n);

          await sess.prepare("add_js", "SELECT $1 + $2 AS total");
          const prepRes = await sess.executePrepared("add_js", [19, 23]);
          assert.equal(await prepRes.scalar<number>(), 42);
          await sess.deallocate("add_js");

          const openCursor = await sess.query("SELECT 1 AS x");
          await assert.rejects(
            () => sess.exec("SELECT 2"),
            (err: unknown) => isClientError(err, "SESSION_BUSY")
          );
          await openCursor.close();
          await sess.exec("SELECT 2");
        },
        { timeoutSec: 60 }
      );

      // 2. Manual Tx via client.beginTransaction(): unified Executor, read-your-own-writes, MVCC isolation, scoped + manual savepoints
      const tx = await client.beginTransaction();
      try {
        assert.equal(tx.inTransaction, true);
        await tx.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, [1, "uncommitted"]);

        assert.equal(await countRows(tx, tbl), 1n);
        assert.equal(await countRows(client, tbl), 0n);

        // Scoped savepoint auto-rollback on error
        await assert.rejects(
          () =>
            tx.savepoint("sp_auto_rb", async (t2) => {
              await t2.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, [2, "discarded"]);
              throw new Error("undo savepoint");
            }),
          /undo savepoint/
        );

        // Scoped savepoint auto-release on success
        await tx.savepoint("sp_auto_ok", async (t2) => {
          await t2.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, [20, "kept_from_sp"]);
        });

        // Manual savepoint
        await tx.savepoint("sp_manual");
        await tx.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, [999, "discarded_manual"]);
        await tx.rollbackTo("sp_manual");
        await tx.releaseSavepoint("sp_manual");

        const txBatch = tx.batch(tbl, { columns: ["id", "note"] });
        await txBatch.append(3, "from_batch");
        const txBatchRes = await txBatch.send();
        assert.equal(txBatchRes.rowsSent, 1);

        // tx.insert() + tx.export() inside same uncommitted MVCC transaction
        await tx.insert(tbl, '{"id":4,"note":"from_tx_stream"}\n', {
          columns: ["id", "note"],
          format: Format.JSONLines,
        });
        const txExp = await tx.export(`SELECT id, note FROM ${tbl} ORDER BY id`, Format.JSONLines);
        const txJson = new TextDecoder().decode(await txExp.bytes());
        assert.ok(txJson.includes("from_tx_stream"));

        await tx.commit();
      } catch (err) {
        await tx.rollback();
        throw err;
      }

      const ids = await (await client.query(`SELECT id FROM ${tbl} ORDER BY id`)).column<bigint>("id");
      assert.deepEqual(ids, [1n, 3n, 4n, 20n]);

      // 2b. Unsupported isolation level rejected explicitly
      await assert.rejects(
        () => client.beginTransaction({ isolation: "SERIALIZABLE" }),
        (err: unknown) => isClientError(err, "INVALID_CONFIG")
      );

      // 2c. Read-only standalone Session rejects DDL/DML writes with PermissionError
      const roSess = client.openSession({ readOnly: true });
      try {
        assert.equal(await countRows(roSess, tbl), 4n);
        await assert.rejects(
          () => roSess.exec(`INSERT INTO ${tbl} VALUES (88, 'ro_sess_denied')`),
          (err: unknown) => err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly)
        );
      } finally {
        await roSess.close();
      }

      // 3. Read-only Tx rejects writes with PermissionError
      const roTx = await client.beginTransaction({ readOnly: true });
      try {
        assert.equal(await countRows(roTx, tbl), 4n);
        await assert.rejects(
          () => roTx.exec(`INSERT INTO ${tbl} VALUES (99, 'denied')`),
          (err: unknown) => err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly)
        );
      } finally {
        await roTx.rollback();
      }

      // 4. Failed callback in client.transaction() rolls back cleanly
      await assert.rejects(
        () =>
          client.transaction(async (tx2) => {
            await tx2.exec(`INSERT INTO ${tbl} VALUES (777, 'rolled_back')`);
            throw new Error("abort locally");
          }),
        /abort locally/
      );
      assert.equal(await countRows(client, tbl), 4n);

      // 5. Real concurrent MVCC TRANSACTION_CONFLICT + automatic retries
      const retryTbl = uniqueName("js_tx_retry");
      await client.exec(`CREATE TABLE ${retryTbl} (id UInt64, counter Int64) ORDER BY id`);
      try {
        await client.exec(`INSERT INTO ${retryTbl} VALUES (1, 0)`);
        let tx1ReadyResolve!: () => void;
        const tx1Ready = new Promise<void>((r) => {
          tx1ReadyResolve = r;
        });
        let tx2StartedResolve!: () => void;
        const tx2Started = new Promise<void>((r) => {
          tx2StartedResolve = r;
        });

        let tx2Attempts = 0;
        const p1 = client.transaction(
          async (txA) => {
            const cur = await (
              await txA.query(`SELECT counter FROM ${retryTbl} WHERE id = 1`)
            ).scalar<bigint>();
            tx1ReadyResolve();
            await tx2Started;
            await txA.exec(`UPDATE ${retryTbl} SET counter = ? WHERE id = 1`, [cur + 1n]);
          },
          { retries: 5, retryInitialBackoffMs: 10, retryMaxBackoffMs: 50 }
        );
        const p2 = (async () => {
          await tx1Ready;
          await client.transaction(
            async (txB) => {
              tx2Attempts++;
              const cur = await (
                await txB.query(`SELECT counter FROM ${retryTbl} WHERE id = 1`)
              ).scalar<bigint>();
              if (tx2Attempts === 1) tx2StartedResolve();
              await new Promise((r) => setTimeout(r, 40));
              await txB.exec(`UPDATE ${retryTbl} SET counter = ? WHERE id = 1`, [cur + 1n]);
            },
            { retries: 5, retryInitialBackoffMs: 10, retryMaxBackoffMs: 50 }
          );
        })();
        await Promise.all([p1, p2]);
        assert.ok(tx2Attempts >= 2, `expected MVCC conflict retry, got ${tx2Attempts} attempts`);
        assert.equal(
          await (await client.query(`SELECT counter FROM ${retryTbl} WHERE id = 1`)).scalar<bigint>(),
          2n
        );
      } finally {
        await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(retryTbl)}`).catch(() => {});
      }

      // 6. Multi-endpoint failover on Web Fetch transport
      const webFailover = web.Client.connect(`coordinatordb://127.0.0.1:${dead},${liveHostPort}/default`);
      try {
        const webPing = await webFailover.ping();
        assert.equal(webPing.ok, true);
        assert.equal(webPing.message, "Ok.");
        assert.equal(webPing.endpoint, srv.httpURL);
        assert.equal(await countRows(webFailover, tbl), 4n);
      } finally {
        await webFailover.close();
      }
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(tbl)}`).catch(() => {});
      await client.exec(`DROP DATABASE IF EXISTS ${quoteIdentifier(altDB)}`).catch(() => {});
      await client.close();
    }
  });

  it("supports BM25 full-text and vector similarity search", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = connect({ addr: srv.httpURL });
    const ro = client.withReadOnly();
    const tbl = uniqueName("js_hybrid");
    try {
      await client.exec(`
        CREATE TABLE ${tbl} (
          id UInt64,
          body String,
          embedding Array(Float32),
          INDEX idx_ft body TYPE full_text('simple')
        ) ORDER BY id
      `);
      const batch = client.batch(tbl, { columns: ["id", "body", "embedding"] });
      await batch.append(1, "CoordinatorDB columnar SQL engine with BM25 search", [0.9, 0.1, 0.0]);
      await batch.append(2, "Vector HNSW similarity retrieval", [0.1, 0.9, 0.0]);
      await batch.append(3, "Sourdough bread baking guide", [0.0, 0.0, 1.0]);
      await batch.send();

      const bm25Hits = await (
        await ro.query<{ id: bigint; score: number }>(
          `SELECT id, bm25(body, ?) AS score FROM ${tbl} ORDER BY score DESC LIMIT 2`,
          ["columnar BM25 search"]
        )
      ).all();
      assert.equal(bm25Hits[0].id, 1n);

      const vecHits = await (
        await ro.query<{ id: bigint; dist: number }>(
          `SELECT id, cosine_distance(embedding, ?) AS dist FROM ${tbl} ORDER BY dist ASC LIMIT 2`,
          [[0.95, 0.05, 0.0]]
        )
      ).all();
      assert.equal(vecHits[0].id, 1n);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(tbl)}`).catch(() => {});
      await client.close();
    }
  });

  it("supports HTTP Basic authentication with users.xml and throws typed AuthenticationError", async (t) => {
    if (!srv?.binary) return t.skip("requires local coordinator-db binary");
    const password = "s3cr3t-js-pass!";
    const shaHex = crypto.createHash("sha256").update(password).digest("hex");
    const usersXML = `<coordinator>\n  <users>\n    <user>\n      <name>analyst</name>\n      <password_sha256>${shaHex}</password_sha256>\n      <admin>true</admin>\n    </user>\n  </users>\n</coordinator>\n`;
    const authSrv = await spawnServer(srv.binary, usersXML);
    try {
      for (const connectFn of [connect, web.connect]) {
        const good = connectFn({ addr: authSrv.httpURL, auth: { username: "analyst", password } });
        const goodPing = await good.ping();
        assert.equal(goodPing.ok, true);
        assert.equal(goodPing.message, "Ok.");
        assert.equal(goodPing.endpoint, authSrv.httpURL);
        assert.equal(
          await (await good.withReadOnly().query("SELECT current_user()")).scalar<string>(),
          "analyst"
        );
        await good.close();

        const bad = connectFn({ addr: authSrv.httpURL, auth: { username: "analyst", password: "wrong" } });
        await assert.rejects(
          () => bad.ping(),
          (err: unknown) => err instanceof AuthenticationError && isErrorCode(err, ErrorCode.AuthenticationFailed)
        );
        await bad.close();

        const anon = connectFn({ addr: authSrv.httpURL });
        await assert.rejects(
          async () => (await anon.query("SELECT 1")).scalar(),
          (err: unknown) => err instanceof AuthenticationError && isErrorCode(err, ErrorCode.AuthenticationRequired)
        );
        await anon.close();
      }
    } finally {
      await stopServer(authSrv);
    }
  });

  it("supports live per-query SETTINGS (including async_insert), withQueryId, withCompression, and queryAs hydration", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");

    class LiveEvent {
      readonly id: bigint;
      readonly kind: string;
      readonly tag: string;
      constructor(row: { id: bigint; kind: string }) {
        this.id = row.id;
        this.kind = row.kind;
        this.tag = `${row.kind}:${row.id}`;
      }
    }

    const hookQueryIds: Array<string | undefined> = [];
    const root = connect({
      addr: srv.httpURL,
      hooks: {
        onAfterResponse: (ev) => {
          hookQueryIds.push(ev.queryId);
        },
      },
    });
    const tbl = uniqueName("js_live_v21");

    try {
      await root.exec(`CREATE TABLE ${tbl} (id UInt64, kind String) ORDER BY id`);

      // 1. withSetting + withSettings + withQueryId + withCompression on live CoordinatorDB
      const scoped = root
        .withSetting("max_workers", 2)
        .withSettings({ max_query_time: 30 })
        .withQueryId("live-qid-root")
        .withCompression(true);
      assert.equal(scoped.transport, root.transport);

      // Streaming INSERT with async_insert + wait_for_async_insert settings
      const ins = await scoped.insert(
        tbl,
        [
          { id: 1, kind: "signup" },
          { id: 2, kind: "purchase" },
        ],
        {
          settings: { async_insert: true, wait_for_async_insert: true },
          queryId: "live-qid-insert",
        }
      );
      assert.equal(ins.rowsSent, 2);
      assert.equal(ins.meta().queryId, "live-qid-insert");

      const batch = scoped.batch(tbl, {
        columns: ["id", "kind"],
        settings: { async_insert: true, wait_for_async_insert: true },
        queryId: "live-qid-batch",
      });
      await batch.append(3, "upgrade");
      const batchRes = await batch.send();
      assert.equal(batchRes.rowsSent, 1);
      assert.equal(batchRes.meta().queryId, "live-qid-batch");

      // 2. Live queryAs with ES class + mapper function + ResponseMeta.queryId + hooks
      const classRes = await scoped
        .withReadOnly()
        .queryAs(LiveEvent, `SELECT id, kind FROM ${tbl} ORDER BY id`);
      assert.equal(classRes.meta().queryId, "live-qid-root");
      const dtos = await classRes.all();
      assert.equal(dtos.length, 3);
      assert.ok(dtos.every((d) => d instanceof LiveEvent));
      assert.deepEqual(
        dtos.map((d) => d.tag),
        ["signup:1", "purchase:2", "upgrade:3"]
      );
      assert.ok(hookQueryIds.includes("live-qid-root"));
      assert.ok(hookQueryIds.includes("live-qid-insert"));
      assert.ok(hookQueryIds.includes("live-qid-batch"));

      // 3. Live Session & Tx inherit settings/compression/queryId, close cleanly (no settings on session_close=1!), and support queryAs
      await scoped.session(async (sess) => {
        const mapped = await (
          await sess.queryAs(
            (r) => `${String(r.kind).toUpperCase()}#${r.id}`,
            `SELECT id, kind FROM ${tbl} ORDER BY id`,
            undefined,
            { queryId: "live-qid-session" }
          )
        ).all();
        assert.deepEqual(mapped, ["SIGNUP#1", "PURCHASE#2", "UPGRADE#3"]);

        await sess.transaction(async (tx) => {
          const first = await (
            await tx.queryAs(LiveEvent, `SELECT id, kind FROM ${tbl} WHERE id = ?`, [2])
          ).one();
          assert.ok(first instanceof LiveEvent);
          assert.equal(first.tag, "purchase:2");
        });
      });

      // 4. Live Web Fetch entrypoint with compression + settings + queryId + queryAs
      const webScoped = web
        .connect({ addr: srv.httpURL, compression: true })
        .withSetting("max_workers", 2)
        .withQueryId("live-qid-web");
      try {
        const res = await webScoped
          .withReadOnly()
          .queryAs(LiveEvent, `SELECT id, kind FROM ${tbl} WHERE id = ?`, [3]);
        assert.equal(res.meta().queryId, "live-qid-web");
        const ev = await res.one();
        assert.ok(ev instanceof LiveEvent);
        assert.equal(ev.tag, "upgrade:3");
      } finally {
        await webScoped.close();
      }
    } finally {
      await root.exec(`DROP TABLE IF EXISTS ${quoteIdentifier(tbl)}`).catch(() => {});
      await root.close();
    }
  });

  it("executes composable sql`...` fragments safely across Client, Session, Tx, Web, tricky identifiers, and injection payloads", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");

    const db = connect({ addr: srv.httpURL });
    const tbl = uniqueName("js_sql_builder");
    const trickyTbl = `${uniqueName("js_tricky")} "q" \\ col`;
    const trickyCol = 'note "a" \\ b';

    const injection1 = `'; DROP TABLE ${quoteIdentifier(tbl)}; --`;
    const injection2 = "\\'; SELECT 1; --";

    class RowDto {
      readonly id: bigint;
      readonly kind: string;
      readonly note: string;
      constructor(row: { id: bigint; kind: string; note: string }) {
        this.id = row.id;
        this.kind = row.kind;
        this.note = row.note;
      }
    }

    try {
      // 1. Client.exec with sql`...` and sql.ident
      await db.exec(sql`
        CREATE TABLE ${sql.ident(tbl)} (
          id UInt64,
          kind String,
          amount Decimal(12, 2),
          note String
        ) ORDER BY id
      `);

      // Insert rows via sql`...` including injection payloads
      await db.exec(sql`
        INSERT INTO ${sql.ident(tbl)} (id, kind, amount, note) VALUES
          (${1}, ${"signup"}, ${Decimal.parse("0.00")}, ${"welcome"}),
          (${2}, ${"purchase"}, ${Decimal.parse("19.99")}, ${injection1}),
          (${3}, ${"upgrade"}, ${Decimal.parse("49.50")}, ${injection2}),
          (${4}, ${"refund"}, ${Decimal.parse("-19.99")}, ${"back"})
      `);

      // 2. Empty sql.where(...) returns all rows cleanly
      const allRows = await (
        await db.query<{ id: bigint; kind: string; note: string }>(sql`
          SELECT id, kind, note
          FROM ${sql.ident(tbl)}
          ${sql.where(null, undefined, false, sql.empty)}
          ORDER BY id
        `)
      ).all();
      assert.equal(allRows.length, 4);
      assert.equal(allRows[1].note, injection1);
      assert.equal(allRows[2].note, injection2);

      // 3. sql.where + sql.and + sql.or + sql.list + precedence on Client.query & Client.queryAs
      const filtered = sql`
        SELECT id, kind, note
        FROM ${sql.ident(tbl)}
        ${sql.where(
          sql`id IN (${sql.list([1, 2, 3, 4])})`,
          sql.or(sql`kind = ${"purchase"}`, sql`kind = ${"upgrade"}`),
          sql.and(sql`amount > ${Decimal.parse("10.00")}`, sql`note != ${"nope"}`)
        )}
        ORDER BY id ${sql.raw("ASC")}
      `;
      assert.ok(filtered instanceof SqlFragment);

      const queried = await (await db.query<{ id: bigint; kind: string; note: string }>(filtered)).all();
      assert.deepEqual(
        queried.map((r) => [r.id, r.kind]),
        [
          [2n, "purchase"],
          [3n, "upgrade"],
        ]
      );
      assert.equal(queried[0].note, injection1);
      assert.equal(queried[1].note, injection2);

      const hydrated = await (await db.queryAs(RowDto, filtered)).all();
      assert.equal(hydrated.length, 2);
      assert.ok(hydrated.every((r) => r instanceof RowDto));
      assert.equal(hydrated[0].note, injection1);

      // 4. Client.export with SqlFragment
      const exp = await db.export(filtered, Format.JSONLines);
      const expLines = new TextDecoder()
        .decode(await exp.bytes())
        .trim()
        .split("\n")
        .map((l) => JSON.parse(l) as { id: number | string; kind: string; note: string });
      assert.equal(expLines.length, 2);
      assert.equal(expLines[0].note, injection1);
      assert.equal(expLines[1].note, injection2);

      // 5. Session & Tx with sql`...`, sql.ident, sql.where, sql.list
      await db.session(async (sess) => {
        const sCount = await (
          await sess.query(sql`
            SELECT count()
            FROM ${sql.ident(tbl)}
            ${sql.where(sql`kind IN (${sql.list(["signup", "refund"])})`)}
          `)
        ).scalar<bigint>();
        assert.equal(sCount, 2n);

        const sKinds = await (
          await sess.queryAs(
            (r) => String(r.kind),
            sql`SELECT kind FROM ${sql.ident(tbl)} WHERE id = ${2}`
          )
        ).all();
        assert.deepEqual(sKinds, ["purchase"]);

        const sExp = await sess.export(
          sql`SELECT id FROM ${sql.ident(tbl)} WHERE id IN (${sql.list([1, 4])}) ORDER BY id`,
          Format.CSV
        );
        assert.equal(new TextDecoder().decode(await sExp.bytes()).trim(), "1\n4");

        await sess.transaction(async (tx) => {
          await tx.exec(sql`
            INSERT INTO ${sql.ident(tbl)} (id, kind, amount, note)
            VALUES (${5}, ${"tx_row"}, ${Decimal.parse("7.25")}, ${injection1})
          `);
          const txRow = await (
            await tx.queryAs(
              RowDto,
              sql`SELECT id, kind, note FROM ${sql.ident(tbl)} WHERE id = ${5}`
            )
          ).one();
          assert.equal(txRow.kind, "tx_row");
          assert.equal(txRow.note, injection1);

          const txExp = await tx.export(
            sql`SELECT kind FROM ${sql.ident(tbl)} WHERE id = ${5}`,
            Format.JSONLines
          );
          const txLine = JSON.parse(new TextDecoder().decode(await txExp.bytes()).trim()) as {
            kind: string;
          };
          assert.equal(txLine.kind, "tx_row");
        });
      });

      // Verify committed tx row is visible on root client
      const finalCount = await (
        await db.query(sql`SELECT count() FROM ${sql.ident(tbl)}`)
      ).scalar<bigint>();
      assert.equal(finalCount, 5n);

      // 6. Tricky quoted table & column identifiers with spaces, double quotes, and backslashes
      await db.exec(sql`
        CREATE TABLE ${sql.ident(trickyTbl)} (
          id UInt64,
          ${sql.ident(trickyCol)} String
        ) ORDER BY id
      `);
      await db.exec(sql`
        INSERT INTO ${sql.ident(trickyTbl)} (id, ${sql.ident(trickyCol)})
        VALUES (${1}, ${injection2})
      `);
      const trickyRow = await (
        await db.query<Record<string, unknown>>(sql`
          SELECT id, ${sql.ident(trickyCol)}
          FROM ${sql.ident("default", trickyTbl)}
          WHERE ${sql.ident(trickyCol)} = ${injection2}
        `)
      ).one();
      assert.equal(trickyRow.id, 1n);
      assert.equal(trickyRow[trickyCol], injection2);

      // 7. Web Fetch entrypoint with web.sql
      const webDb = web.connect({ addr: srv.httpURL });
      try {
        const webRow = await (
          await webDb.query<{ note: string }>(
            web.sql`SELECT note FROM ${web.sql.ident(tbl)} WHERE id = ${2}`
          )
        ).one();
        assert.equal(webRow.note, injection1);
      } finally {
        await webDb.close();
      }
    } finally {
      await db.exec(sql`DROP TABLE IF EXISTS ${sql.ident(tbl)}`).catch(() => {});
      await db.exec(sql`DROP TABLE IF EXISTS ${sql.ident(trickyTbl)}`).catch(() => {});
      await db.close();
    }
  });
});
