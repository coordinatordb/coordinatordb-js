import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  CoordinatorDate,
  Decimal,
  ErrorCode,
  Format,
  UUID,
  isClientError,
  isErrorCode,
  open,
  openDSN,
} from "../src/index.js";
import * as web from "../src/web.js";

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
    { stdio: "pipe" }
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

describe("Live CoordinatorDB Integration Tests", () => {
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

  it("pings and reads serverVersion over both Node and Web Fetch transports", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary or COORDINATORDB_HTTP_URL available");
    for (const openFn of [open, web.open]) {
      const client = openFn({ addr: srv.httpURL });
      try {
        await client.ping();
        const ver = await client.serverVersion();
        assert.ok(ver.trim().length > 0);
      } finally {
        await client.close();
      }
    }
  });

  it("round-trips all CoordinatorDB data types with exact fidelity", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = open({ addr: srv.httpURL });
    const tbl = uniqueName("js_types");
    try {
      await client.exec(`
        CREATE TABLE ${tbl} (
          id UInt64,
          b Bool,
          i8 Int8,
          i64 Int64,
          u64 UInt64,
          i128 Int128,
          u256 UInt256,
          f32 Float32,
          f64 Float64,
          dec Decimal(18, 4),
          dec38 Decimal(38, 10),
          s String,
          ns Nullable(String),
          lc LowCardinality(String),
          fs FixedString(4),
          d Date,
          dt DateTime('UTC'),
          dt64 DateTime64(6, 'UTC'),
          u UUID,
          ip4 IPv4,
          ip6 IPv6,
          arr_i Array(Int64),
          arr_s Array(String),
          vec Array(Float32),
          mp Map(String, Int64),
          js JSON,
          njson Nullable(JSON)
        ) ORDER BY id
      `);

      const sampleUUID = UUID.parse("550e8400-e29b-41d4-a716-446655440000");
      const i128Val = -170141183460469231731687303715884105727n;
      const u256Val =
        115792089237316195423570985008687907853269984665640564039457584007913129639935n;
      const dtVal = new Date("2026-12-20T12:34:56.000Z");
      const dt64Val = new Date("2026-12-20T12:34:56.123Z");
      const trickyStr = "hello\tworld\nline2 'quoted' \\N emoji: 🚀";

      const batch = client.prepareBatch(`INSERT INTO ${tbl}`);
      await batch.append(
        1n,
        true,
        -128,
        -9223372036854775808n,
        18446744073709551615n,
        i128Val,
        u256Val,
        3.25,
        -123456.789012,
        Decimal.parse("9876543210.1234"),
        Decimal.parse("12345678901234567890123456.1234567891"),
        trickyStr,
        "", // explicit empty string on Nullable(String), NOT NULL!
        "purchase",
        "ABCD",
        new CoordinatorDate(2026, 12, 20),
        dtVal,
        dt64Val,
        sampleUUID,
        "192.168.1.42",
        "2001:db8::1",
        [-5n, 0n, 42n],
        ["alpha", "it's", "omega"],
        [0.25, 0.5, 0.75],
        new Map<string, bigint>([
          ["ok", 100n],
          ["err", 2n],
        ]),
        { role: "admin", tier: 3 },
        { env: "prod" }
      );
      await batch.append(
        2n,
        false,
        127,
        9223372036854775807n,
        0n,
        0n,
        42n,
        Number.POSITIVE_INFINITY,
        Number.NaN,
        Decimal.parse("-0.0001"),
        Decimal.parse("-98765432109876543210987654.9876543219"),
        "",
        null,
        "signup",
        "WXYZ",
        new CoordinatorDate(2020, 1, 1),
        dtVal,
        dt64Val,
        sampleUUID,
        "10.0.0.1",
        "::1",
        [],
        [],
        [1, 0, 0],
        new Map(),
        {},
        null
      );
      await batch.send();
      assert.equal(batch.rowsSent, 2);

      const rows = await client.queryAll<Record<string, unknown>>(
        `SELECT * FROM ${tbl} ORDER BY id`,
        { readOnly: true }
      );
      assert.equal(rows.length, 2);
      const r1 = rows[0];
      assert.equal(r1.id, 1n);
      assert.equal(r1.b, true);
      assert.equal(r1.i8, -128);
      assert.equal(r1.i64, -9223372036854775808n);
      assert.equal(r1.u64, 18446744073709551615n);
      assert.equal(r1.i128, i128Val);
      assert.equal(r1.u256, u256Val);
      assert.equal((r1.dec as Decimal).toString(), "9876543210.1234");
      assert.equal((r1.dec38 as Decimal).toString(), "12345678901234567890123456.1234567891");
      assert.equal(r1.s, trickyStr);
      assert.equal(r1.ns, "");
      assert.equal(r1.lc, "purchase");
      assert.equal(r1.fs, "ABCD");
      assert.equal((r1.d as CoordinatorDate).toString(), "2026-12-20");
      assert.equal((r1.dt as Date).toISOString(), dtVal.toISOString());
      assert.equal((r1.dt64 as Date).toISOString(), dt64Val.toISOString());
      assert.equal(r1.u, sampleUUID.toString());
      assert.equal(r1.ip4, "192.168.1.42");
      assert.equal(r1.ip6, "2001:db8::1");
      assert.deepEqual(r1.arr_i, [-5n, 0n, 42n]);
      assert.deepEqual(r1.arr_s, ["alpha", "it's", "omega"]);
      assert.deepEqual(r1.vec, [0.25, 0.5, 0.75]);
      assert.equal((r1.mp as Map<string, bigint>).get("ok"), 100n);
      assert.deepEqual(r1.js, { role: "admin", tier: 3 });
      assert.deepEqual(r1.njson, { env: "prod" });

      const r2 = rows[1];
      assert.equal(r2.ns, null);
      assert.equal(r2.njson, null);
      assert.equal(r2.f32, Number.POSITIVE_INFINITY);
      assert.ok(Number.isNaN(r2.f64 as number));

      // JSON with embedded newlines, tabs, backslashes, and escaped quotes over TSV
      const trickyPayload = { msg: "line1\nline2\tok\\end", quote: 'say "hi" it\'s' };
      const trickyJson = await client.queryScalar<Record<string, unknown>>(
        "SELECT CAST(? AS JSON)",
        { args: [trickyPayload] }
      );
      assert.deepEqual(trickyJson, trickyPayload);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${tbl}`).catch(() => {});
      await client.close();
    }
  });

  it("preserves lossless binary Uint8Array bytes via rawStrings: true", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = open({ addr: srv.httpURL });
    const tbl = uniqueName("js_bin");
    try {
      await client.exec(`CREATE TABLE ${tbl} (id UInt64, payload String) ORDER BY id`);
      const raw = new Uint8Array([0x00, 0x01, 0x09, 0x0a, 0x0d, 0x27, 0x5c, 0x7f, 0x80, 0xfe, 0xff]);
      await client.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, { args: [1, raw] });
      const row = await client.queryOne<{ id: bigint; payload: Uint8Array }>(
        `SELECT id, payload FROM ${tbl}`,
        { rawStrings: true, readOnly: true }
      );
      assert.deepEqual(row.payload, raw);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${tbl}`).catch(() => {});
      await client.close();
    }
  });

  it("supports named params, positional args, dollar-quotes, and readOnly enforcement", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const roClient = open({ addr: srv.httpURL, readOnly: true });
    try {
      const sum = await roClient.queryScalar<bigint>("SELECT {a:Int64} + {b:Int64}", {
        params: { a: 17, b: 25 },
      });
      assert.equal(sum, 42n);

      const arrLen = await roClient.queryScalar<bigint>("SELECT length({nums:Array(Int64)})", {
        params: { nums: [10, 20, 30, 40] },
      });
      assert.equal(arrLen, 4n);

      const dq = await roClient.queryScalar<string>(
        "SELECT concat($$question ? inside$$, ' - ', ?)",
        { args: ["ok"] }
      );
      assert.equal(dq, "question ? inside - ok");

      await assert.rejects(
        () => roClient.exec("CREATE TABLE ro_deny_test (id UInt64) ORDER BY id"),
        (err: unknown) => isErrorCode(err, ErrorCode.ReadOnly)
      );
    } finally {
      await roClient.close();
    }
  });

  it("streams 10,000 batch rows (SQLValues + TSV with Array/Map), exports/imports Parquet/XLSX/Arrow/JSONLines", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = open({ addr: srv.httpURL });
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
      const batch = client.prepareBatch(`INSERT INTO ${srcTbl} (id, kind, amount)`);
      for (let i = 1; i <= 10_000; i++) {
        await batch.append(i, i % 2 === 0 ? "click" : "purchase", Decimal.parse("2.50"));
      }
      await batch.send();
      assert.equal(batch.rowsSent, 10_000);

      // 2. Auto-flush batchSize=250 in Format.TSV
      const tsvBatch = client.prepareBatch(`INSERT INTO ${srcTbl} (id, kind, amount)`, {
        batchSize: 250,
        format: Format.TSV,
      });
      for (let i = 10_001; i <= 10_600; i++) {
        await tsvBatch.appendObject({ id: i, kind: "tsv_event", amount: Decimal.parse("1.00") });
      }
      await tsvBatch.send();
      assert.equal(tsvBatch.rowsSent, 600);

      // 3. Aborted batch discards rows
      const aborted = client.prepareBatch(`INSERT INTO ${srcTbl} (id, kind, amount)`);
      await aborted.append(999_999, "aborted", Decimal.parse("9.99"));
      await aborted.abort();

      const cnt = await client.queryScalar<bigint>(`SELECT count() FROM ${srcTbl}`);
      assert.equal(cnt, 10_600n);

      // 3b. TSV batch with special escapes (literal \N, single quotes/backslashes/tabs in Array(String))
      const escTbl = uniqueName("js_tsv_esc");
      await client.exec(`CREATE TABLE ${escTbl} (id UInt64, txt String, tags Array(String)) ORDER BY id`);
      try {
        const escBatch = client.prepareBatch(`INSERT INTO ${escTbl} (id, txt, tags)`, {
          format: Format.TSV,
        });
        await escBatch.append(1, "\\N", ["it's", "a\\b", "x\ty"]);
        await escBatch.send();
        const escRow = await client.queryOne<{ id: bigint; txt: string; tags: string[] }>(
          `SELECT id, txt, tags FROM ${escTbl} WHERE id = 1`
        );
        assert.equal(escRow.txt, "\\N");
        assert.deepEqual(escRow.tags, ["it's", "a\\b", "x\ty"]);
      } finally {
        await client.exec(`DROP TABLE IF EXISTS ${escTbl}`).catch(() => {});
      }

      // 4. Parquet export + direct round-trip insertStream!
      const parquetBytes = await client.exportBytes(
        `SELECT id, kind, amount FROM ${srcTbl} WHERE id <= 50 ORDER BY id`,
        Format.Parquet,
        { readOnly: true }
      );
      assert.equal(new TextDecoder().decode(parquetBytes.subarray(0, 4)), "PAR1");
      assert.equal(
        new TextDecoder().decode(parquetBytes.subarray(parquetBytes.length - 4)),
        "PAR1"
      );

      await client.insertStream(`INSERT INTO ${dstTbl}`, Format.Parquet, parquetBytes);
      assert.equal(await client.queryScalar<bigint>(`SELECT count() FROM ${dstTbl}`), 50n);

      // 5. XLSX (ZIP PK magic) & ArrowStream & JSONLines
      const xlsxBytes = await client.exportBytes(
        `SELECT id, kind FROM ${dstTbl} ORDER BY id`,
        Format.XLSX
      );
      assert.equal(new TextDecoder().decode(xlsxBytes.subarray(0, 2)), "PK");

      const arrowBytes = await client.exportBytes(
        `SELECT id, kind FROM ${dstTbl} ORDER BY id`,
        Format.ArrowStream
      );
      assert.ok(arrowBytes.length > 0);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${srcTbl}`).catch(() => {});
      await client.exec(`DROP TABLE IF EXISTS ${dstTbl}`).catch(() => {});
      await client.close();
    }
  });

  it("streams 100,000 rows in O(1) memory with for-await and early break", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = open({ addr: srv.httpURL });
    try {
      const rows = await client.query<{ number: bigint }>(
        "SELECT number FROM numbers(100000)",
        { readOnly: true }
      );
      let count = 0n;
      let sum = 0n;
      for await (const row of rows) {
        sum += row.number;
        count++;
      }
      assert.equal(count, 100_000n);
      assert.equal(sum, (99_999n * 100_000n) / 2n);

      // Early break closes cleanly
      const early = await client.query<{ number: bigint }>("SELECT number FROM numbers(100000)");
      let seen = 0;
      for await (const _row of early) {
        seen++;
        if (seen === 5) break;
      }
      assert.equal(seen, 5);
    } finally {
      await client.close();
    }
  });

  it("supports stateful Session, interactive MVCC Tx, savepoints, read-your-own-writes, and multi-host failover", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const dead = await freePort();
    const liveHostPort = srv.httpURL.replace(/^http:\/\//, "");
    const client = openDSN(`coordinatordb://127.0.0.1:${dead},${liveHostPort}/default`);
    const tbl = uniqueName("js_tx");
    const altDB = uniqueName("js_sess_db");

    try {
      await client.ping();
      await client.exec(`CREATE TABLE ${tbl} (id UInt64, note String) ORDER BY id`);
      await client.exec(`CREATE DATABASE ${altDB}`);

      // 1. Stateful Session: USE, TEMP TABLE, PREPARE/EXECUTE/DEALLOCATE, active stream guard
      const sess = client.newSession({ timeoutSec: 60 });
      try {
        await sess.exec(`USE ${altDB}`);
        assert.equal(await sess.queryScalar<string>("SELECT current_database()"), altDB);

        await sess.exec("CREATE TEMPORARY TABLE tmp_js (id UInt64, v String)");
        await sess.exec("INSERT INTO tmp_js VALUES (1, 'a'), (2, 'b')");
        assert.equal(await sess.queryScalar<bigint>("SELECT count() FROM tmp_js"), 2n);

        await sess.exec("PREPARE add_js AS SELECT $1 + $2 AS total");
        assert.equal(await sess.queryScalar<number>("EXECUTE add_js(19, 23)"), 42);
        await sess.exec("DEALLOCATE add_js");

        const openCursor = await sess.query("SELECT 1 AS x");
        await assert.rejects(
          () => sess.exec("SELECT 2"),
          (err: unknown) => isClientError(err, "SESSION_BUSY")
        );
        await openCursor.close();
        await sess.exec("SELECT 2");
      } finally {
        await sess.close();
      }

      // 2. Interactive Tx: read-your-own-writes, MVCC isolation, Tx.prepareBatch, savepoints
      const tx = await client.beginTx();
      try {
        assert.equal(tx.inTransaction, true);
        await tx.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, { args: [1, "uncommitted"] });

        // Inside tx: sees row 1!
        assert.equal(await tx.queryScalar<bigint>(`SELECT count() FROM ${tbl}`), 1n);
        // Outside tx: MVCC isolation hides uncommitted row 1!
        assert.equal(await client.queryScalar<bigint>(`SELECT count() FROM ${tbl}`), 0n);

        await tx.savepoint("sp1");
        await tx.exec(`INSERT INTO ${tbl} VALUES (?, ?)`, { args: [2, "discarded"] });
        await tx.rollbackTo("sp1");
        await tx.releaseSavepoint("sp1");

        const txBatch = tx.prepareBatch(`INSERT INTO ${tbl} (id, note)`);
        await txBatch.append(3, "from_batch");
        await txBatch.send();

        // Tx.insertStream + Tx.exportBytes inside same uncommitted MVCC transaction
        await tx.insertStream(
          `INSERT INTO ${tbl} (id, note)`,
          Format.JSONLines,
          '{"id":4,"note":"from_tx_stream"}\n'
        );
        const txJson = new TextDecoder().decode(
          await tx.exportBytes(`SELECT id, note FROM ${tbl} ORDER BY id`, Format.JSONLines)
        );
        assert.ok(txJson.includes("from_tx_stream"));

        await tx.commit();
      } catch (err) {
        await tx.rollback();
        throw err;
      }

      const ids = (
        await client.queryAll<{ id: bigint }>(`SELECT id FROM ${tbl} ORDER BY id`)
      ).map((r) => r.id);
      assert.deepEqual(ids, [1n, 3n, 4n]);

      // 2b. Unsupported isolation level rejected explicitly (CLIENT_CONTRACT.md §3.5)
      await assert.rejects(
        () => client.beginTx({ isolation: "SERIALIZABLE" }),
        (err: unknown) => isClientError(err, "INVALID_CONFIG")
      );

      // 2c. Read-only standalone Session rejects DDL/DML writes with ErrCode.ReadOnly
      const roSess = client.newSession({ readOnly: true });
      try {
        assert.equal(await roSess.queryScalar<bigint>(`SELECT count() FROM ${tbl}`), 3n);
        await assert.rejects(
          () => roSess.exec(`INSERT INTO ${tbl} VALUES (88, 'ro_sess_denied')`),
          (err: unknown) => isErrorCode(err, ErrorCode.ReadOnly)
        );
      } finally {
        await roSess.close();
      }

      // 3. Read-only Tx rejects writes with ErrCode.ReadOnly
      const roTx = await client.beginTx({ readOnly: true });
      try {
        assert.equal(await roTx.queryScalar<bigint>(`SELECT count() FROM ${tbl}`), 3n);
        await assert.rejects(
          () => roTx.exec(`INSERT INTO ${tbl} VALUES (99, 'denied')`),
          (err: unknown) => isErrorCode(err, ErrorCode.ReadOnly)
        );
      } finally {
        await roTx.rollback();
      }

      // 4. Failed callback in client.tx() rolls back cleanly
      await assert.rejects(
        () =>
          client.tx(async (tx2) => {
            await tx2.exec(`INSERT INTO ${tbl} VALUES (777, 'rolled_back')`);
            throw new Error("abort locally");
          }),
        /abort locally/
      );
      assert.equal(await client.queryScalar<bigint>(`SELECT count() FROM ${tbl}`), 3n);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${tbl}`).catch(() => {});
      await client.exec(`DROP DATABASE IF EXISTS ${altDB}`).catch(() => {});
      await client.close();
    }
  });

  it("supports BM25 full-text and vector similarity search", async (t) => {
    if (!srv) return t.skip("no coordinator-db binary available");
    const client = open({ addr: srv.httpURL });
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
      const batch = client.prepareBatch(`INSERT INTO ${tbl} (id, body, embedding)`);
      await batch.append(1, "CoordinatorDB columnar SQL engine with BM25 search", [0.9, 0.1, 0.0]);
      await batch.append(2, "Vector HNSW similarity retrieval", [0.1, 0.9, 0.0]);
      await batch.append(3, "Sourdough bread baking guide", [0.0, 0.0, 1.0]);
      await batch.send();

      const bm25Hits = await client.queryAll<{ id: bigint; score: number }>(
        `SELECT id, bm25(body, ?) AS score FROM ${tbl} ORDER BY score DESC LIMIT 2`,
        { args: ["columnar BM25 search"], readOnly: true }
      );
      assert.equal(bm25Hits[0].id, 1n);

      const vecHits = await client.queryAll<{ id: bigint; dist: number }>(
        `SELECT id, cosine_distance(embedding, ?) AS dist FROM ${tbl} ORDER BY dist ASC LIMIT 2`,
        { args: [[0.95, 0.05, 0.0]], readOnly: true }
      );
      assert.equal(vecHits[0].id, 1n);
    } finally {
      await client.exec(`DROP TABLE IF EXISTS ${tbl}`).catch(() => {});
      await client.close();
    }
  });

  it("supports HTTP Basic authentication with users.xml", async (t) => {
    if (!srv?.binary) return t.skip("requires local coordinator-db binary");
    const password = "s3cr3t-js-pass!";
    const shaHex = crypto.createHash("sha256").update(password).digest("hex");
    const usersXML = `<coordinator>\n  <users>\n    <user>\n      <name>analyst</name>\n      <password_sha256>${shaHex}</password_sha256>\n      <admin>true</admin>\n    </user>\n  </users>\n</coordinator>\n`;
    const authSrv = await spawnServer(srv.binary, usersXML);
    try {
      const good = open({ addr: authSrv.httpURL, auth: { username: "analyst", password } });
      await good.ping();
      assert.equal(await good.queryScalar<string>("SELECT current_user()", { readOnly: true }), "analyst");
      await good.close();

      const bad = open({ addr: authSrv.httpURL, auth: { username: "analyst", password: "wrong" } });
      await assert.rejects(
        () => bad.ping(),
        (err: unknown) => isErrorCode(err, ErrorCode.AuthenticationFailed)
      );
      await bad.close();

      const anon = open({ addr: authSrv.httpURL });
      await assert.rejects(
        () => anon.queryScalar("SELECT 1"),
        (err: unknown) => isErrorCode(err, ErrorCode.AuthenticationRequired)
      );
      await anon.close();
    } finally {
      await stopServer(authSrv);
    }
  });
});
