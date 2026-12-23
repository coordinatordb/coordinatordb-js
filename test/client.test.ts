import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import * as http from "node:http";
import * as https from "node:https";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import * as zlib from "node:zlib";
import { describe, it } from "node:test";
import {
  Client,
  ConnectionError,
  CoordinatorError,
  DEFAULT_FAILOVER_COOLDOWN_MS,
  Decimal,
  EndpointHealthTracker,
  ErrorCode,
  ExecResult,
  ExportResult,
  Format,
  InsertResult,
  NodeExportResult,
  PermissionError,
  QueryResult,
  RateLimitError,
  SqlError,
  TransactionConflictError,
  connect,
  createNodeTransport,
  isClientError,
  isErrorCode,
  normalizeOptions,
  parseDSN,
  parseRetryAfterMs,
  type AfterResponseEvent,
  type BeforeRequestEvent,
  type ErrorEvent,
  type Executor,
  type PingResult,
  type Transport,
} from "../src/index.js";
import * as web from "../src/web.js";
import type { PingResult as WebPingResult } from "../src/web.js";

function startMockServer(
  handler: http.RequestListener
): Promise<{ url: string; server: http.Server; close: () => Promise<void> }> {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address() as net.AddressInfo;
      resolve({
        url: `http://127.0.0.1:${addr.port}`,
        server,
        close: () =>
          new Promise<void>((res) => {
            server.closeAllConnections?.();
            server.close(() => res());
          }),
      });
    });
  });
}

function readBody(req: http.IncomingMessage): Promise<string> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
  });
}

describe("Client v2 Variant 3 Unit Tests (Node + Web Fetch Transports)", () => {
  it("enforces clean Variant 3 API on Client, Session, and Tx (zero service wrappers or v1 aliases)", async () => {
    const srv = await startMockServer((req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.searchParams.get("session_close") === "1") {
        res.end();
        return;
      }
      res.setHeader("X-CoordinatorDB-In-Transaction", "1");
      res.end();
    });

    const client = Client.connect({ addr: srv.url });
    try {
      // Zero domain service properties or v1 legacy aliases on Client
      const forbiddenClientProps = [
        "queries",
        "tables",
        "batches",
        "exports",
        "databases",
        "sessions",
        "transactions",
        "system",
        "open",
        "queryAll",
        "queryOne",
        "queryMaybeOne",
        "queryScalar",
        "exportStream",
        "exportBytes",
        "insertStream",
        "prepareBatch",
        "newSession",
        "beginTx",
        "tx",
        "serverVersion",
      ];
      const clientRec = client as unknown as Record<string, unknown>;
      for (const name of forbiddenClientProps) {
        assert.equal(clientRec[name], undefined, `forbidden property ${name} must not exist on Client`);
      }

      // Direct Variant 3 methods on Client
      for (const method of [
        "ping",
        "version",
        "query",
        "queryAs",
        "exec",
        "insert",
        "batch",
        "export",
        "session",
        "openSession",
        "transaction",
        "beginTransaction",
        "withDatabase",
        "withReadOnly",
        "withTimeout",
        "withHeaders",
        "withHeader",
        "withSetting",
        "withSettings",
        "withCompression",
        "withQueryId",
        "withHook",
        "withRawStrings",
        "close",
      ]) {
        assert.equal(typeof clientRec[method], "function", `Client.${method} must be a function`);
      }

      // Session surface: unified Executor + session/tx helpers, zero service wrappers
      const sess = client.openSession();
      try {
        const forbiddenSessionProps = [
          "queries",
          "tables",
          "batches",
          "exports",
          "databases",
          "sessions",
          "transactions",
          "system",
          "begin",
          "submitInsert",
        ];
        const sessRec = sess as unknown as Record<string, unknown>;
        for (const name of forbiddenSessionProps) {
          assert.equal(sessRec[name], undefined, `forbidden property ${name} must not exist on Session`);
        }
        assert.equal(sess.isClosed, false);
        for (const method of [
          "query",
          "queryAs",
          "exec",
          "insert",
          "batch",
          "export",
          "transaction",
          "beginTransaction",
          "useDatabase",
          "set",
          "prepare",
          "executePrepared",
          "deallocate",
          "close",
        ]) {
          assert.equal(typeof sessRec[method], "function", `Session.${method} must be a function`);
        }

        // Tx surface: unified Executor + tx/savepoint helpers, zero service wrappers
        const tx = await sess.beginTransaction();
        try {
          const forbiddenTxProps = [
            "queries",
            "tables",
            "batches",
            "exports",
            "databases",
            "sessions",
            "transactions",
            "system",
          ];
          const txRec = tx as unknown as Record<string, unknown>;
          for (const name of forbiddenTxProps) {
            assert.equal(txRec[name], undefined, `forbidden property ${name} must not exist on Tx`);
          }
          for (const method of [
            "query",
            "queryAs",
            "exec",
            "insert",
            "batch",
            "export",
            "savepoint",
            "rollbackTo",
            "releaseSavepoint",
            "commit",
            "rollback",
          ]) {
            assert.equal(typeof txRec[method], "function", `Tx.${method} must be a function`);
          }
          assert.equal(tx.sessionId, sess.id);
          assert.equal(tx.inTransaction, true);

          // Client, Session, and Tx all implement unified Executor interface
          const executors: Executor[] = [client, sess, tx];
          assert.equal(executors.length, 3);
        } finally {
          await tx.rollback();
        }
      } finally {
        await sess.close();
        assert.equal(sess.isClosed, true);
      }
    } finally {
      await client.close();
      await srv.close();
    }
  });

  it("supports mock HTTP Variant 3 flows on both Node and Web Fetch entrypoints", async () => {
    let lastMethod = "";
    let lastQuery = "";
    let lastAuth = "";
    let lastUA = "";
    let lastProxyHdr = "";
    let lastBody = "";
    let sessionClosed = false;
    const seenSQLs: string[] = [];

    const srv = await startMockServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      lastMethod = req.method ?? "";
      lastQuery = u.search;
      lastAuth = String(req.headers.authorization ?? "");
      lastUA = String(req.headers["user-agent"] ?? "");
      lastProxyHdr = String(req.headers["x-proxy-token"] ?? "");
      const body = await readBody(req);
      lastBody = body;

      if (u.pathname === "/ping" || (req.method === "GET" && !u.searchParams.has("query"))) {
        res.end("Ok.\n");
        return;
      }
      if (u.searchParams.get("session_close") === "1") {
        sessionClosed = true;
        res.statusCode = 200;
        res.end();
        return;
      }
      const sqlText = (u.searchParams.get("query") ?? body).trim();
      seenSQLs.push(sqlText);

      if (u.searchParams.has("session_id")) {
        const up = sqlText.toUpperCase();
        if (up.startsWith("COMMIT") || (up.startsWith("ROLLBACK") && !up.startsWith("ROLLBACK TO"))) {
          res.setHeader("X-CoordinatorDB-In-Transaction", "0");
          res.end();
          return;
        }
        res.setHeader("X-CoordinatorDB-In-Transaction", "1");
        if (up.startsWith("SELECT") || up.startsWith("EXECUTE")) {
          res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
          res.end("cnt\nUInt64\n1\n");
          return;
        }
        res.end();
        return;
      }
      if (sqlText.includes("FAIL_TABLE")) {
        res.statusCode = 400;
        res.end("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing");
        return;
      }
      if (sqlText.toUpperCase().startsWith("INSERT INTO")) {
        res.statusCode = 200;
        res.end();
        return;
      }
      if (sqlText.includes("FORMAT json_lines")) {
        res.setHeader("Content-Type", "application/x-ndjson; charset=UTF-8");
        res.end('{"id":1}\n{"id":2}\n');
        return;
      }
      if (sqlText.toUpperCase().includes("SELECT VERSION()")) {
        res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
        res.end("version()\nString\n0.9.0-test\n");
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("id\tkind\tamount\nUInt64\tString\tDecimal(12, 2)\n1\tpurchase\t19.99\n2\tsignup\t0.00\n");
    });

    try {
      for (const connectFn of [connect, Client.connect, web.connect, web.Client.connect]) {
        sessionClosed = false;
        seenSQLs.length = 0;
        const client = connectFn({
          addr: srv.url,
          database: "shop",
          auth: { username: "analyst", password: "secret" },
          clientName: "test-js/1.0",
          headers: { "X-Proxy-Token": "tok-123" },
        });
        try {
          const pingRes: PingResult = await client.ping();
          const webPingRes: WebPingResult = pingRes;
          assert.equal(webPingRes.ok, true);
          assert.equal(webPingRes.message, "Ok.");
          assert.equal(typeof webPingRes.latencyMs, "number");
          assert.ok(Number.isFinite(webPingRes.latencyMs) && webPingRes.latencyMs >= 0);
          assert.equal(webPingRes.endpoint, srv.url);
          assert.ok(lastAuth.startsWith("Basic "));
          assert.equal(lastUA, "test-js/1.0");
          assert.equal(lastProxyHdr, "tok-123");

          assert.equal(await client.version(), "0.9.0-test");

          // query() with named params auto-detection (plain object -> param_*)
          const qRes = await client.query<{ id: bigint; kind: string; amount: Decimal }>(
            "SELECT id, kind, amount FROM events WHERE id >= {min:UInt64}",
            { min: 1 },
            { readOnly: true }
          );
          assert.ok(qRes instanceof QueryResult);
          assert.equal(qRes.meta().endpoint, srv.url);
          assert.equal(qRes.meta().httpStatus, 200);
          assert.equal(lastMethod, "GET");
          assert.ok(lastQuery.includes("database=shop"));
          assert.ok(lastQuery.includes("param_min=1"));
          const rows = await qRes.all();
          assert.equal(rows.length, 2);
          assert.equal(rows[0].id, 1n);
          assert.equal(rows[0].amount.toString(), "19.99");

          // exec() with positional params auto-detection (array -> '?')
          const execRes = await client.exec("INSERT INTO events VALUES (?, ?, ?)", [
            10,
            "buy",
            Decimal.parse("9.99"),
          ]);
          assert.ok(execRes instanceof ExecResult);
          assert.equal(execRes.httpStatus, 200);
          assert.equal(execRes.endpoint, srv.url);
          assert.ok(execRes.durationMs >= 0);
          assert.ok(lastBody.includes("CAST('9.99' AS Decimal(3, 2))"));

          // Typed SqlError on UNKNOWN_TABLE
          await assert.rejects(
            () => client.exec("SELECT * FROM FAIL_TABLE"),
            (err: unknown) => err instanceof SqlError && isErrorCode(err, ErrorCode.UnknownTable)
          );

          // export() -> ExportResult (bytes() + writeTo() + meta())
          const expRes = await client.export("SELECT id FROM events", Format.JSONLines);
          assert.ok(expRes instanceof ExportResult);
          assert.equal(expRes.meta().httpStatus, 200);
          assert.equal(expRes.meta().endpoint, srv.url);
          const exported = new TextDecoder().decode(await expRes.bytes());
          assert.ok(exported.includes('{"id":1}'));

          const expRes2 = await client.export("SELECT * FROM events", Format.JSONLines);
          const writtenChunks: Uint8Array[] = [];
          await expRes2.writeTo(
            new WritableStream<Uint8Array>({
              write(chunk) {
                writtenChunks.push(chunk);
              },
            })
          );
          assert.ok(new TextDecoder().decode(Buffer.concat(writtenChunks)).includes('{"id":1}'));

          // batch() with table name target + send() returning InsertResult
          const batch = client.batch("events", {
            columns: ["id", "kind", "amount"],
            batchSize: 2,
          });
          for (let i = 1; i <= 5; i++) {
            await batch.appendObject({ id: i, kind: "ev", amount: Decimal.parse("1.50") });
          }
          const batchRes = await batch.send();
          assert.ok(batchRes instanceof InsertResult);
          assert.equal(batchRes.rowsSent, 5);
          assert.equal(batchRes.batches, 3);
          assert.equal(batchRes.endpoint, srv.url);
          assert.equal(batchRes.meta().httpStatus, 200);
          assert.equal(batch.rowsSent(), 5);

          // insert() with row objects and raw JSONLines
          const insObj = await client.insert("events", [
            { id: 1, kind: "a", amount: Decimal.parse("1.00") },
            { id: 2, kind: "b", amount: Decimal.parse("2.00") },
          ]);
          assert.equal(insObj.rowsSent, 2);
          assert.equal(insObj.batches, 1);

          const insRaw = await client.insert("events", '{"id":3,"kind":"c","amount":"3.00"}\n', {
            format: Format.JSONLines,
          });
          assert.equal(insRaw.batches, 1);

          // session() + typed helpers + direct Executor methods
          const sessVal = await client.session(async (s) => {
            await s.useDatabase("analytics");
            await s.set("max_threads", 4);
            await s.prepare("p1", "SELECT $1");
            const r = await s.executePrepared("p1", [7]);
            const v = await r.scalar<bigint>();
            await s.deallocate("p1");
            return v;
          });
          assert.equal(sessVal, 1n);
          assert.equal(sessionClosed, true);

          // transaction() + direct Executor methods + scoped savepoint
          sessionClosed = false;
          await client.transaction(async (tx) => {
            assert.equal(tx.inTransaction, true);
            await tx.exec("INSERT INTO events VALUES (?, ?, ?)", [
              10,
              "buy",
              Decimal.parse("9.99"),
            ]);
            const cnt = await (await tx.query("SELECT count() FROM events")).scalar<bigint>();
            assert.equal(cnt, 1n);

            const spOk = await tx.savepoint("sp_ok", async (t) => {
              await t.exec("INSERT INTO events VALUES (11, 'ok', 1.00)");
              return "released";
            });
            assert.equal(spOk, "released");

            await assert.rejects(
              () =>
                tx.savepoint("sp_fail", async (t) => {
                  await t.exec("INSERT INTO events VALUES (12, 'bad', 1.00)");
                  throw new Error("rollback sp");
                }),
              /rollback sp/
            );
            assert.ok(seenSQLs.some((s) => s === 'RELEASE SAVEPOINT "sp_ok"'));
            assert.ok(seenSQLs.some((s) => s === 'ROLLBACK TO SAVEPOINT "sp_fail"'));
          });
          assert.equal(sessionClosed, true);
        } finally {
          await client.close();
        }
      }
    } finally {
      await srv.close();
    }
  });

  it("supports immutable scoped clones (including withRawStrings) sharing one transport with non-owning close", async () => {
    const seenHeaders: Array<Record<string, string | string[] | undefined>> = [];
    const seenDBs: string[] = [];
    const seenMethods: string[] = [];
    const srv = await startMockServer((req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.searchParams.get("session_close") === "1") {
        res.end();
        return;
      }
      seenDBs.push(u.searchParams.get("database") ?? "");
      seenMethods.push(req.method ?? "");
      seenHeaders.push({ ...req.headers });
      if (u.searchParams.has("session_id")) {
        res.setHeader("X-CoordinatorDB-In-Transaction", "0");
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("label\nString\nhello\n");
    });

    try {
      const root = Client.connect({
        addr: srv.url,
        database: "base_db",
        headers: { "X-Root": "1" },
      });
      const cloneA = root
        .withDatabase("tenant_a")
        .withReadOnly(true)
        .withTimeout(5000)
        .withHeader("X-Tenant", "a")
        .withHeaders({ "X-Extra": "yes" })
        .withRawStrings(true);
      const cloneB = root.withDatabase("tenant_b").withHeader("X-Tenant", "b");

      // Must share exact same underlying transport pool and preserve Node Client type
      assert.equal(cloneA.transport, root.transport);
      assert.equal(cloneB.transport, root.transport);
      assert.ok(cloneA instanceof Client);

      // Parent must remain immutable
      assert.equal(root.config.database, "base_db");
      assert.equal(root.config.readOnly, false);
      assert.equal(root.config.rawStrings, false);
      assert.equal(root.config.headers["X-Tenant"], undefined);

      // cloneA has withRawStrings(true) -> String column decodes as Uint8Array without RequestOptions!
      const rawVal = await (await cloneA.query("SELECT 'hello' AS label")).scalar<Uint8Array>();
      assert.ok(rawVal instanceof Uint8Array);
      assert.deepEqual(rawVal, new TextEncoder().encode("hello"));
      assert.equal(seenDBs[0], "tenant_a");
      assert.equal(seenMethods[0], "GET");
      assert.equal(seenHeaders[0]["x-root"], "1");
      assert.equal(seenHeaders[0]["x-tenant"], "a");
      assert.equal(seenHeaders[0]["x-extra"], "yes");

      // Per-call rawStrings: false overrides scoped withRawStrings(true)
      const strOverride = await (
        await cloneA.query("SELECT 'hello' AS label", undefined, { rawStrings: false })
      ).scalar<string>();
      assert.equal(strOverride, "hello");

      // Sessions opened from cloneA inherit withRawStrings(true)
      const sessRaw = await cloneA.session(async (s) => {
        return (await s.query("SELECT 'hello' AS label")).scalar<Uint8Array>();
      });
      assert.ok(sessRaw instanceof Uint8Array);
      assert.deepEqual(sessRaw, new TextEncoder().encode("hello"));

      // Closing cloneA MUST NOT close root or cloneB!
      await cloneA.close();
      assert.equal(cloneA.isClosed, true);
      assert.equal(root.isClosed, false);
      assert.equal(cloneB.isClosed, false);

      await assert.rejects(
        () => cloneA.query("SELECT 1"),
        (err: unknown) => isClientError(err, "CLOSED")
      );

      // Root and sibling cloneB continue working on the shared transport (default UTF-8 string)
      assert.equal(await (await cloneB.query("SELECT 'hello' AS label")).scalar<string>(), "hello");
      assert.equal(seenDBs[3], "tenant_b");
      assert.equal(await (await root.query("SELECT 'hello' AS label")).scalar<string>(), "hello");
      assert.equal(seenDBs[4], "base_db");

      // Closing root closes everything
      await root.close();
      assert.equal(root.isClosed, true);
      assert.equal(cloneB.isClosed, true);
      await assert.rejects(
        () => cloneB.query("SELECT 1"),
        (err: unknown) => isClientError(err, "CLOSED")
      );
    } finally {
      await srv.close();
    }
  });

  it("invokes ClientHooks in order, redacts Authorization, and isolates hook exceptions", async () => {
    const srv = await startMockServer((req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.searchParams.get("query")?.includes("FAIL")) {
        res.statusCode = 400;
        res.end("CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: bad sql");
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("n\nUInt8\n7\n");
    });

    try {
      const order: string[] = [];
      let seenAuthHeader: string | undefined;
      let seenAfter: AfterResponseEvent | undefined;
      let seenErr: ErrorEvent | undefined;

      const root = Client.connect({
        addr: srv.url,
        auth: { username: "u", password: "p" },
        headers: { Authorization: "Basic dTpw", "X-Trace": "t1" },
        hooks: {
          onBeforeRequest(ev: BeforeRequestEvent) {
            order.push("root:before");
            seenAuthHeader = ev.headers.Authorization;
          },
          onAfterResponse(ev: AfterResponseEvent) {
            order.push("root:after");
            seenAfter = ev;
          },
          onError(ev: ErrorEvent) {
            order.push("root:error");
            seenErr = ev;
          },
        },
      });

      const scoped = root.withHook({
        onBeforeRequest() {
          order.push("scoped:before");
          throw new Error("hook boom (must be isolated)");
        },
        onAfterResponse() {
          order.push("scoped:after");
          throw new Error("after boom");
        },
        onError() {
          order.push("scoped:error");
          throw new Error("error boom");
        },
      });

      try {
        const v = await (
          await scoped.query("SELECT 7", undefined, { readOnly: true })
        ).scalar<number>();
        assert.equal(v, 7);
        assert.deepEqual(order, ["root:before", "scoped:before", "root:after", "scoped:after"]);
        assert.equal(seenAuthHeader, "[REDACTED]");
        assert.equal(seenAfter?.httpStatus, 200);
        assert.equal(seenAfter?.endpoint, srv.url);

        // Parent client does not run scoped hook
        order.length = 0;
        await (await root.query("SELECT 7", undefined, { readOnly: true })).scalar<number>();
        assert.deepEqual(order, ["root:before", "root:after"]);

        // Error hook fires on server error
        order.length = 0;
        await assert.rejects(
          () => scoped.query("SELECT FAIL", undefined, { readOnly: true }),
          (err: unknown) => err instanceof SqlError
        );
        assert.deepEqual(order, ["root:before", "scoped:before", "root:error", "scoped:error"]);
        assert.equal(seenErr?.httpStatus, 400);
        assert.ok(seenErr?.error instanceof SqlError);
      } finally {
        await root.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("wraps dial failures and timeouts into ConnectionError with dialFailed / timedOut flags", async () => {
    const deadPort = await new Promise<number>((resolve) => {
      const s = net.createServer();
      s.listen(0, "127.0.0.1", () => {
        const port = (s.address() as net.AddressInfo).port;
        s.close(() => resolve(port));
      });
    });

    const slowSrv = await startMockServer((_req, res) => {
      setTimeout(() => {
        res.end("Ok.\n");
      }, 500);
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        const deadClient = connectFn({ addr: `http://127.0.0.1:${deadPort}` });
        try {
          await assert.rejects(
            () => deadClient.ping(),
            (err: unknown) =>
              err instanceof ConnectionError && err.dialFailed === true && err.timedOut === false
          );
        } finally {
          await deadClient.close();
        }

        const slowClient = connectFn({ addr: slowSrv.url, queryTimeoutMs: 40 });
        try {
          await assert.rejects(
            () => slowClient.ping(),
            (err: unknown) => err instanceof ConnectionError && err.timedOut === true
          );
        } finally {
          await slowClient.close();
        }
      }
    } finally {
      await slowSrv.close();
    }
  });

  it("disables HTTP redirects automatically", async () => {
    const srv = await startMockServer((_req, res) => {
      res.statusCode = 302;
      res.setHeader("Location", "/other");
      res.end();
    });
    try {
      for (const connectFn of [connect, web.connect]) {
        const client = connectFn({ addr: srv.url });
        try {
          await assert.rejects(
            () => client.ping(),
            (err: unknown) => err instanceof CoordinatorError && err.httpStatus === 302
          );
        } finally {
          await client.close();
        }
      }
    } finally {
      await srv.close();
    }
  });

  it("retries only safe ReadOnly GET queries and never mutating POST writes", async () => {
    let attempts = 0;
    const srv = await startMockServer((_req, res) => {
      attempts++;
      if (attempts < 3) {
        res.statusCode = 503;
        res.end("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy");
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("n\nUInt8\n7\n");
    });

    try {
      const client = connect({
        addr: srv.url,
        retry: { maxRetries: 3, initialBackoffMs: 5, maxBackoffMs: 15 },
      });
      try {
        const val = await (
          await client.query("SELECT 7", undefined, { readOnly: true })
        ).scalar<number>();
        assert.equal(val, 7);
        assert.equal(attempts, 3);

        attempts = 0;
        await assert.rejects(
          () => client.exec("INSERT INTO t VALUES (1)"),
          (err: unknown) => err instanceof RateLimitError && isErrorCode(err, ErrorCode.TooManyQueries)
        );
        assert.equal(attempts, 1);
      } finally {
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("reuses HTTP/1.1 keep-alive connection across repeated queries", async () => {
    let newConns = 0;
    const srv = await startMockServer((_req, res) => {
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("n\nUInt64\n42\n");
    });
    srv.server.on("connection", () => {
      newConns++;
    });

    try {
      const client = connect({ addr: srv.url });
      try {
        for (let i = 0; i < 5; i++) {
          assert.equal(await (await client.query("SELECT 42")).scalar<bigint>(), 42n);
        }
        assert.equal(newConns, 1);
      } finally {
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("enforces active stream guard (SESSION_BUSY) on Session until QueryResult is closed", async () => {
    const srv = await startMockServer((req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.searchParams.get("session_close") === "1") {
        res.end();
        return;
      }
      res.setHeader("X-CoordinatorDB-In-Transaction", "0");
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("n\nUInt64\n1\n2\n");
    });

    try {
      const client = connect({ addr: srv.url });
      const sess = client.openSession();
      try {
        const res = await sess.query("SELECT number FROM numbers(2)");
        await assert.rejects(
          () => sess.exec("SELECT 1"),
          (err: unknown) => isClientError(err, "SESSION_BUSY")
        );
        await res.close();
        await sess.exec("SELECT 1");
      } finally {
        await sess.close();
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("retries transaction() callback on TransactionConflictError when retries > 0", async () => {
    let commits = 0;
    const srv = await startMockServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.searchParams.get("session_close") === "1") {
        res.end();
        return;
      }
      const body = (await readBody(req)).trim().toUpperCase();
      if (body.startsWith("COMMIT")) {
        commits++;
        res.setHeader("X-CoordinatorDB-In-Transaction", "0");
        if (commits < 3) {
          res.statusCode = 409;
          res.end("CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: conflict");
          return;
        }
        res.end();
        return;
      }
      if (body.startsWith("ROLLBACK")) {
        res.setHeader("X-CoordinatorDB-In-Transaction", "0");
        res.end();
        return;
      }
      res.setHeader("X-CoordinatorDB-In-Transaction", "1");
      res.end();
    });

    try {
      const client = connect({ addr: srv.url });
      try {
        let runs = 0;
        const result = await client.transaction(
          async (tx) => {
            runs++;
            await tx.exec("INSERT INTO accounts VALUES (1)");
            return "committed";
          },
          { retries: 3, retryInitialBackoffMs: 2, retryMaxBackoffMs: 10 }
        );
        assert.equal(result, "committed");
        assert.equal(runs, 3);
        assert.equal(commits, 3);

        // Without retries, surfaces TransactionConflictError directly
        commits = 0;
        await assert.rejects(
          () =>
            client.transaction(async (tx) => {
              await tx.exec("INSERT INTO accounts VALUES (2)");
            }),
          (err: unknown) => err instanceof TransactionConflictError
        );
      } finally {
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("fails over across multiple endpoints and pins stateful sessions to owner node", async () => {
    let node0Hits = 0;
    const node0 = await startMockServer((_req, res) => {
      node0Hits++;
      res.statusCode = 400;
      res.end("CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: not leader");
    });

    let node1Hits = 0;
    let node1Closed = false;
    const node1 = await startMockServer(async (req, res) => {
      node1Hits++;
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.pathname === "/ping") {
        res.end("Ok.\n");
        return;
      }
      if (u.searchParams.get("session_close") === "1") {
        node1Closed = true;
        res.end();
        return;
      }
      if (u.searchParams.has("session_id")) {
        const body = (await readBody(req)).trim().toUpperCase();
        res.setHeader(
          "X-CoordinatorDB-In-Transaction",
          body.startsWith("COMMIT") || body.startsWith("ROLLBACK") ? "0" : "1"
        );
        res.end();
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("ok\nUInt8\n1\n");
    });

    const deadPort = await new Promise<number>((resolve) => {
      const s = net.createServer();
      s.listen(0, "127.0.0.1", () => {
        const port = (s.address() as net.AddressInfo).port;
        s.close(() => resolve(port));
      });
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        node0Hits = 0;
        node1Hits = 0;
        node1Closed = false;
        const client = connectFn({
          addrs: [`http://127.0.0.1:${deadPort}`, node0.url, node1.url],
        });
        try {
          const pingRes = await client.ping();
          assert.equal(pingRes.ok, true);
          assert.equal(pingRes.message, "Ok.");
          assert.equal(pingRes.endpoint, node1.url);
          assert.equal(node0Hits, 1);
          assert.equal(node1Hits, 1);

          assert.equal(
            await (await client.query("SELECT 1", undefined, { readOnly: true })).scalar<number>(),
            1
          );
          assert.equal(node0Hits, 1); // sticky on node1

          await client.transaction(async (tx) => {
            await tx.exec("INSERT INTO events VALUES (1)");
          });
          assert.equal(node1Closed, true);
        } finally {
          await client.close();
        }
      }
    } finally {
      await node0.close();
      await node1.close();
    }
  });

  it("omits filesystem-only ExportResult.saveTo on Web entrypoint while exposing it on Node", async () => {
    const srv = await startMockServer((_req, res) => {
      res.end('{"id":1}\n');
    });
    try {
      const webClient = web.connect({ addr: srv.url });
      const nodeClient = connect({ addr: srv.url });
      try {
        const webExp = await webClient.export("SELECT 1", Format.JSONLines);
        assert.ok(webExp instanceof ExportResult);
        assert.equal("saveTo" in webExp, false);
        await webExp.close();

        const nodeExp = await nodeClient.export("SELECT 1", Format.JSONLines);
        assert.ok(nodeExp instanceof ExportResult);
        assert.ok(nodeExp instanceof NodeExportResult);
        assert.equal(typeof nodeExp.saveTo, "function");
        await nodeExp.close();
      } finally {
        await webClient.close();
        await nodeClient.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("throws PermissionError on read-only client insert() / batch()", async () => {
    const client = connect({ addr: "http://127.0.0.1:24702", readOnly: true });
    try {
      await assert.rejects(
        () => client.insert("events", [[1, "a"]]),
        (err: unknown) => err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly)
      );
      assert.throws(
        () => client.batch("events"),
        (err: unknown) => err instanceof PermissionError && isErrorCode(err, ErrorCode.ReadOnly)
      );
    } finally {
      await client.close();
    }
  });

  it("supports custom Transport via createNodeTransport + wrapTransport", async () => {
    const srv = await startMockServer((_req, res) => res.end("Ok.\n"));
    try {
      let calls = 0;
      const base = createNodeTransport({ addr: srv.url });
      const counting: Transport = {
        ping: (s, o) => {
          calls++;
          return base.ping(s, o);
        },
        execute: (r) => {
          calls++;
          return base.execute(r);
        },
        insert: (r) => {
          calls++;
          return base.insert(r);
        },
        closeSession: (id, s, h) => {
          calls++;
          return base.closeSession(id, s, h);
        },
        close: () => base.close(),
      };
      const client = connect({ addr: srv.url, transport: counting });
      const res1 = await client.ping();
      assert.equal(res1.ok, true);
      assert.equal(res1.message, "Ok.");
      assert.equal(res1.endpoint, srv.url);
      await client.close();
      assert.equal(calls, 1);

      let wrapCount = 0;
      const client2 = connect({
        addr: srv.url,
        wrapTransport: (inner) => {
          wrapCount++;
          return inner;
        },
      });
      const res2 = await client2.ping();
      assert.equal(res2.ok, true);
      await client2.close();
      assert.equal(wrapCount, 1);
    } finally {
      await srv.close();
    }
  });

  it("supports HTTPS custom CA and mTLS client certificates in NodeHttpTransport", async (t) => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "cdb-js-mtls-"));
    try {
      try {
        execFileSync("openssl", ["version"], { stdio: "ignore" });
      } catch {
        t.skip("openssl not available");
        return;
      }

      const caKey = path.join(tmpDir, "ca.key");
      const caCert = path.join(tmpDir, "ca.crt");
      const srvKey = path.join(tmpDir, "srv.key");
      const srvCsr = path.join(tmpDir, "srv.csr");
      const srvCert = path.join(tmpDir, "srv.crt");
      const srvExt = path.join(tmpDir, "srv.ext");
      const cliKey = path.join(tmpDir, "cli.key");
      const cliCsr = path.join(tmpDir, "cli.csr");
      const cliCert = path.join(tmpDir, "cli.crt");

      fs.writeFileSync(srvExt, "subjectAltName=IP:127.0.0.1\n");
      execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", caKey, "-out", caCert, "-days", "1", "-subj", "/CN=TestCA"], { stdio: "ignore" });
      execFileSync("openssl", ["req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", srvKey, "-out", srvCsr, "-subj", "/CN=127.0.0.1"], { stdio: "ignore" });
      execFileSync("openssl", ["x509", "-req", "-in", srvCsr, "-CA", caCert, "-CAkey", caKey, "-CAcreateserial", "-out", srvCert, "-days", "1", "-extfile", srvExt], { stdio: "ignore" });
      execFileSync("openssl", ["req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", cliKey, "-out", cliCsr, "-subj", "/CN=client-1"], { stdio: "ignore" });
      execFileSync("openssl", ["x509", "-req", "-in", cliCsr, "-CA", caCert, "-CAkey", caKey, "-CAcreateserial", "-out", cliCert, "-days", "1"], { stdio: "ignore" });

      const httpsServer = https.createServer(
        {
          key: fs.readFileSync(srvKey),
          cert: fs.readFileSync(srvCert),
          ca: fs.readFileSync(caCert),
          requestCert: true,
          rejectUnauthorized: true,
        },
        (_req, res) => res.end("Ok.\n")
      );

      await new Promise<void>((resolve) => httpsServer.listen(0, "127.0.0.1", resolve));
      const port = (httpsServer.address() as net.AddressInfo).port;

      try {
        const client = connect({
          addr: `https://127.0.0.1:${port}`,
          tls: {
            enabled: true,
            caFile: caCert,
            clientCertFile: cliCert,
            clientKeyFile: cliKey,
          },
        });
        try {
          const pingRes = await client.ping();
          assert.equal(pingRes.ok, true);
          assert.equal(pingRes.message, "Ok.");
          assert.equal(pingRes.endpoint, `https://127.0.0.1:${port}`);
        } finally {
          await client.close();
        }
      } finally {
        await new Promise<void>((res) => {
          httpsServer.closeAllConnections?.();
          httpsServer.close(() => res());
        });
      }
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("parses DSN edge cases (multi-host, IPv6, path_prefix, header.*, canonical precedence, invalid params)", () => {
    const withHeaders = parseDSN(
      "coordinatordb://[::1]:24702,[::1]:24703/analytics?path_prefix=/proxy/cdb/&header.X-Api-Key=secret&header.x-trace=t1&header.X-Trace=t2&read_only=true&readOnly=false"
    );
    const cfg = normalizeOptions(withHeaders);
    assert.deepEqual(
      cfg.endpoints.map((e) => e.baseURL),
      ["http://[::1]:24702/proxy/cdb", "http://[::1]:24703/proxy/cdb"]
    );
    assert.equal(cfg.database, "analytics");
    assert.equal(cfg.readOnly, true);
    assert.deepEqual(cfg.headers, { "X-Api-Key": "secret", "X-Trace": "t2" });

    const bareV6 = normalizeOptions(parseDSN("[::1]:24702/default"));
    assert.equal(bareV6.endpoints[0].baseURL, "http://[::1]:24702");
    const defaultPortV6 = normalizeOptions(parseDSN("coordinatordb://[::1]/default"));
    assert.equal(defaultPortV6.endpoints[0].baseURL, "http://[::1]:24702");

    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?header.=val"));
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?header.Bad%20Name=val"));
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?header.X-Bad=a%0Db"));
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?bad_param=1"));
  });

  it("ships zero node:* imports in web, core, client, results, executor, and fetch transport bundles (ESM + CJS)", () => {
    const webModules = [
      "web.js",
      "core.js",
      "client.js",
      "results.js",
      "executor.js",
      "hooks.js",
      "rows.js",
      "batch.js",
      "session.js",
      "tx.js",
      "transport.js",
      "transport-fetch.js",
      "errors.js",
      "formats.js",
      "options.js",
      "retry.js",
      "sql.js",
      "tsv.js",
      "types.js",
      "version.js",
    ];
    for (const dir of ["dist/esm", "dist/cjs"]) {
      for (const file of webModules) {
        const full = path.resolve(process.cwd(), dir, file);
        const src = fs.readFileSync(full, "utf8");
        assert.equal(src.includes("node:"), false, `${dir}/${file} must not contain any node:* imports`);
      }
    }
  });

  it("propagates abrupt mid-stream HTTP 200 disconnects as ConnectionError on both Node and Web Fetch", async () => {
    const srv = await startMockServer((_req, res) => {
      res.writeHead(200, {
        "Content-Type": "text/tab-separated-values; charset=UTF-8; header=present",
        "Transfer-Encoding": "chunked",
      });
      res.write("n\nUInt64\n1\n2\n");
      setTimeout(() => res.socket?.destroy(), 20);
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        const client = connectFn({ addr: srv.url });
        try {
          await assert.rejects(
            async () => (await client.query("SELECT 1")).all(),
            (err: unknown) => err instanceof ConnectionError
          );
          await assert.rejects(
            () => client.exec("SELECT 1"),
            (err: unknown) => err instanceof ConnectionError
          );
        } finally {
          await client.close();
        }
      }
    } finally {
      await srv.close();
    }
  });

  it("validates and emits per-query SETTINGS on GET, POST, and streaming INSERT, never on session_close=1", async () => {
    const seenRequests: Array<{ method: string; params: Record<string, string> }> = [];
    const srv = await startMockServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      const params: Record<string, string> = {};
      for (const [k, v] of u.searchParams.entries()) {
        params[k] = v;
      }
      seenRequests.push({ method: req.method ?? "", params });
      await readBody(req);

      if (u.searchParams.get("session_close") === "1") {
        // CoordinatorDB rejects session_close=1 combined with settings!
        for (const k of u.searchParams.keys()) {
          if (k !== "session_id" && k !== "session_close") {
            res.statusCode = 400;
            res.end("CoordinatorDB::Exception [code=1012 name=INVALID_ARGUMENT]: unexpected param on session_close");
            return;
          }
        }
        res.end();
        return;
      }
      if (u.searchParams.has("session_id")) {
        res.setHeader("X-CoordinatorDB-In-Transaction", "0");
      }
      if (u.searchParams.get("query")?.toUpperCase().startsWith("INSERT")) {
        res.end();
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("n\nUInt8\n1\n");
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        seenRequests.length = 0;
        const root = connectFn({ addr: srv.url });
        try {
          // Reserved and empty setting names rejected with INVALID_CONFIG
          for (const bad of [
            "",
            "   ",
            "query",
            "database",
            "session_id",
            "session_timeout",
            "session_check",
            "session_close",
            "param_x",
            "PARAM_foo",
          ]) {
            assert.throws(
              () => root.withSetting(bad, 1),
              (err: unknown) => isClientError(err, "INVALID_CONFIG"),
              `expected INVALID_CONFIG for setting ${JSON.stringify(bad)}`
            );
          }
          assert.throws(
            () => root.withSetting("max_threads", Number.NaN),
            (err: unknown) => isClientError(err, "INVALID_CONFIG")
          );

          const scoped = root
            .withSetting("max_threads", 4)
            .withSettings({
              async_insert: true,
              wait_for_async_insert: false,
              max_memory_ratio: 0.75,
              custom_label: "a b",
            });
          assert.equal(scoped.transport, root.transport);
          assert.deepEqual(root.config.settings, {});

          // 1. GET query with per-request override winning over client-scoped setting
          await (
            await scoped.withReadOnly().query("SELECT 1", undefined, {
              settings: { max_threads: 8, wait_for_async_insert: true },
            })
          ).scalar<number>();
          assert.equal(seenRequests[0].method, "GET");
          assert.equal(seenRequests[0].params.max_threads, "8");
          assert.equal(seenRequests[0].params.async_insert, "1");
          assert.equal(seenRequests[0].params.wait_for_async_insert, "1");
          assert.equal(seenRequests[0].params.max_memory_ratio, "0.75");
          assert.equal(seenRequests[0].params.custom_label, "a b");

          // 2. POST exec inheriting client-scoped settings
          await scoped.exec("SELECT 1");
          assert.equal(seenRequests[1].method, "POST");
          assert.equal(seenRequests[1].params.max_threads, "4");
          assert.equal(seenRequests[1].params.wait_for_async_insert, "0");

          // 3. Streaming INSERT / Batch with per-request settings override
          await scoped.insert("events", [[1, "a"]], {
            columns: ["id", "kind"],
            settings: { wait_for_async_insert: true },
          });
          assert.equal(seenRequests[2].method, "POST");
          assert.equal(seenRequests[2].params.async_insert, "1");
          assert.equal(seenRequests[2].params.wait_for_async_insert, "1");

          const b = scoped.batch("events", {
            columns: ["id"],
            settings: { max_threads: 2 },
          });
          await b.append(1);
          await b.send();
          assert.equal(seenRequests[3].params.max_threads, "2");
          assert.equal(seenRequests[3].params.async_insert, "1");

          // 4. Session inherits client settings on statements, NEVER emits settings on session_close=1
          await scoped.session(async (s) => {
            await s.exec("SELECT 1");
          });
          const sessExec = seenRequests[4];
          const sessClose = seenRequests[5];
          assert.equal(sessExec.params.max_threads, "4");
          assert.equal(sessClose.params.session_close, "1");
          assert.equal(sessClose.params.max_threads, undefined);
          assert.equal(sessClose.params.async_insert, undefined);
        } finally {
          await root.close();
        }
      }
    } finally {
      await srv.close();
    }
  });

  it("supports optional gzip response compression on Node (node:zlib) and Web Fetch (DecompressionStream + native fetch)", async () => {
    let lastAcceptEncoding = "";
    let gzipMode: "gzip" | "plain" | "gzip-error" = "gzip";
    const bigTSV =
      "id\ttext\nUInt64\tString\n" +
      Array.from({ length: 200 }, (_, i) => `${i + 1}\trow_${i + 1}_payload_abcdef`).join("\n") +
      "\n";
    const bigJsonLines =
      Array.from({ length: 50 }, (_, i) => JSON.stringify({ id: i + 1, msg: "hello gzip" })).join(
        "\n"
      ) + "\n";

    const srv = await startMockServer(async (req, res) => {
      lastAcceptEncoding = String(req.headers["accept-encoding"] ?? "");
      const body = await readBody(req);
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      const sql = u.searchParams.get("query") ?? body;

      if (gzipMode === "gzip-error") {
        const gzErr = zlib.gzipSync(
          Buffer.from("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: missing tbl")
        );
        res.writeHead(400, { "Content-Encoding": "gzip", "Content-Type": "text/plain" });
        res.end(gzErr);
        return;
      }

      const isExport = sql.includes("FORMAT json_lines");
      const payload = isExport ? bigJsonLines : bigTSV;
      const contentType = isExport
        ? "application/x-ndjson; charset=UTF-8"
        : "text/tab-separated-values; charset=UTF-8; header=present";

      if (gzipMode === "gzip") {
        const gz = zlib.gzipSync(Buffer.from(payload, "utf8"));
        res.writeHead(200, {
          "Content-Type": contentType,
          "Content-Encoding": "gzip",
          "Transfer-Encoding": "chunked",
        });
        // Stream across multiple chunks (including a 1-byte first chunk!) to test O(1) streaming
        res.write(gz.subarray(0, 1));
        res.write(gz.subarray(1, 17));
        res.end(gz.subarray(17));
        return;
      }

      res.writeHead(200, { "Content-Type": contentType });
      res.end(payload);
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        const base = connectFn({ addr: srv.url });
        const gzClient = base.withCompression(true);
        assert.equal(base.config.compression, false);
        assert.equal(gzClient.config.compression, true);
        assert.equal(gzClient.transport, base.transport);

        try {
          // 1. Compressed query response
          gzipMode = "gzip";
          const rows = await (
            await gzClient.withReadOnly().query<{ id: bigint; text: string }>("SELECT id, text")
          ).all();
          assert.ok(lastAcceptEncoding.includes("gzip"));
          assert.equal(rows.length, 200);
          assert.equal(rows[0].id, 1n);
          assert.equal(rows[199].text, "row_200_payload_abcdef");

          // 2. Compressed export response
          const exp = await gzClient.export("SELECT * FROM t", Format.JSONLines);
          const expText = new TextDecoder().decode(await exp.bytes());
          assert.equal(expText, bigJsonLines);

          // 3. Uncompressed server response when compression is enabled never breaks
          gzipMode = "plain";
          const plainRows = await (
            await gzClient.query<{ id: bigint; text: string }>("SELECT id, text")
          ).all();
          assert.equal(plainRows.length, 200);
          assert.equal(plainRows[0].text, "row_1_payload_abcdef");

          // 4. Gzipped error response decodes into typed SqlError
          gzipMode = "gzip-error";
          await assert.rejects(
            () => gzClient.query("SELECT * FROM missing"),
            (err: unknown) => err instanceof SqlError && isErrorCode(err, ErrorCode.UnknownTable)
          );
        } finally {
          await base.close();
        }
      }

      // 5. Explicit DecompressionStream("gzip") path in FetchTransport with custom fetch returning raw gzip bytes
      const gzBytes = new Uint8Array(zlib.gzipSync(Buffer.from(bigTSV, "utf8")));
      let seenFetchAcceptEncoding = "";
      const rawGzipFetchClient = web.connect({
        addr: "http://mock.local:24702",
        compression: true,
        fetch: async (_input, init) => {
          const hdrs = init?.headers as Record<string, string>;
          seenFetchAcceptEncoding = hdrs["Accept-Encoding"] ?? "";
          const stream = new ReadableStream<Uint8Array>({
            start(c) {
              // Split across the 2-byte gzip magic header (0x1f | 0x8b...) to test peek logic!
              c.enqueue(gzBytes.subarray(0, 1));
              c.enqueue(gzBytes.subarray(1, 10));
              c.enqueue(gzBytes.subarray(10));
              c.close();
            },
          });
          return new Response(stream, {
            status: 200,
            headers: {
              "Content-Type": "text/tab-separated-values; charset=UTF-8; header=present",
              "Content-Encoding": "gzip",
            },
          });
        },
      });
      try {
        const rows = await (
          await rawGzipFetchClient.query<{ id: bigint; text: string }>("SELECT id, text")
        ).all();
        assert.equal(seenFetchAcceptEncoding, "gzip");
        assert.equal(rows.length, 200);
        assert.equal(rows[199].id, 200n);
      } finally {
        await rawGzipFetchClient.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("sends X-CoordinatorDB-Query-Id, exposes ResponseMeta.queryId and hook queryId, and validates invalid IDs", async () => {
    let lastReqQueryId = "";
    let echoHeader: string | undefined;
    const srv = await startMockServer(async (req, res) => {
      lastReqQueryId = String(req.headers["x-coordinatordb-query-id"] ?? "");
      await readBody(req);
      if (echoHeader !== undefined) {
        res.setHeader("X-CoordinatorDB-Query-Id", echoHeader);
      }
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (u.searchParams.get("query")?.includes("FAIL")) {
        res.statusCode = 400;
        res.end("CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: bad");
        return;
      }
      if (u.searchParams.get("query")?.toUpperCase().startsWith("INSERT")) {
        res.end();
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("x\nUInt8\n9\n");
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        const beforeIds: Array<string | undefined> = [];
        const afterIds: Array<string | undefined> = [];
        const errorIds: Array<string | undefined> = [];

        const root = connectFn({
          addr: srv.url,
          hooks: {
            onBeforeRequest: (ev) => {
              beforeIds.push(ev.queryId);
            },
            onAfterResponse: (ev) => {
              afterIds.push(ev.queryId);
            },
            onError: (ev) => {
              errorIds.push(ev.queryId);
            },
          },
        });
        try {
          // Invalid queryIds rejected with INVALID_CONFIG
          for (const bad of ["", "   ", "a\rb", "a\nb", "a\0b"]) {
            assert.throws(
              () => root.withQueryId(bad),
              (err: unknown) => isClientError(err, "INVALID_CONFIG")
            );
          }

          const scoped = root.withQueryId("client-qid-1");
          assert.equal(root.config.queryId, undefined);
          assert.equal(scoped.config.queryId, "client-qid-1");

          // 1. Server does not echo header -> ResponseMeta.queryId falls back to sent queryId
          echoHeader = undefined;
          const qRes = await scoped.query("SELECT 9");
          assert.equal(lastReqQueryId, "client-qid-1");
          assert.equal(qRes.meta().queryId, "client-qid-1");
          assert.equal(await qRes.scalar<number>(), 9);
          assert.equal(beforeIds.at(-1), "client-qid-1");
          assert.equal(afterIds.at(-1), "client-qid-1");

          // 2. Per-request queryId overrides client-scoped queryId, and server echo wins on ResponseMeta
          echoHeader = "server-echoed-qid-2";
          const execRes = await scoped.exec("SELECT 9", undefined, { queryId: "req-qid-2" });
          assert.equal(lastReqQueryId, "req-qid-2");
          assert.equal(execRes.meta().queryId, "server-echoed-qid-2");
          assert.equal(execRes.queryId, "server-echoed-qid-2");
          assert.equal(beforeIds.at(-1), "req-qid-2");
          assert.equal(afterIds.at(-1), "server-echoed-qid-2");

          // 3. Insert & Export carry queryId
          echoHeader = undefined;
          const insRes = await scoped.insert("events", [[1]], {
            columns: ["id"],
            queryId: "ins-qid-3",
          });
          assert.equal(lastReqQueryId, "ins-qid-3");
          assert.equal(insRes.meta().queryId, "ins-qid-3");

          const expRes = await scoped.export("SELECT 9", Format.JSONLines, undefined, {
            queryId: "exp-qid-4",
          });
          assert.equal(lastReqQueryId, "exp-qid-4");
          assert.equal(expRes.meta().queryId, "exp-qid-4");
          await expRes.close();

          // 4. Error hook receives queryId
          await assert.rejects(
            () => scoped.query("SELECT FAIL", undefined, { readOnly: true, queryId: "err-qid-5" }),
            (err: unknown) => err instanceof SqlError
          );
          assert.equal(errorIds.at(-1), "err-qid-5");
        } finally {
          await root.close();
        }
      }
    } finally {
      await srv.close();
    }
  });

  it("parses Retry-After (delta-seconds + HTTP-date) and honors it in RetryTransport with AbortSignal & timeout bounds", async () => {
    // Unit tests for RFC 9110 HTTP-date & delta-seconds parsing
    const baseNow = Date.parse("Wed, 21 Oct 2026 07:27:55 GMT");
    assert.equal(parseRetryAfterMs("Wed, 21 Oct 2026 07:28:00 GMT", baseNow), 5000);
    assert.equal(parseRetryAfterMs("Wed, 21 Oct 2026 07:27:50 GMT", baseNow), 0); // past -> clamped 0
    assert.equal(parseRetryAfterMs("Wednesday, 21-Oct-26 07:28:00 GMT", baseNow), 5000);
    assert.equal(parseRetryAfterMs("Wed Oct 21 07:28:00 2026", baseNow), 5000);
    assert.equal(parseRetryAfterMs("1.5", baseNow), undefined);
    assert.equal(parseRetryAfterMs("-5", baseNow), undefined);
    assert.equal(parseRetryAfterMs("not-a-date", baseNow), undefined);

    // Loopback HTTP test: 503 with Retry-After header -> parsed onto CoordinatorError & honored by RetryTransport
    let attempts = 0;
    let retryAfterHeader = "1";
    const srv = await startMockServer((_req, res) => {
      attempts++;
      if (attempts === 1) {
        res.statusCode = 503;
        res.setHeader("Retry-After", retryAfterHeader);
        res.end("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: overloaded");
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("ok\nUInt8\n1\n");
    });

    try {
      // 1. Without retry transport, error exposes retryAfterMs directly (both Node & Fetch)
      for (const connectFn of [connect, web.connect]) {
        attempts = 0;
        retryAfterHeader = "7";
        const noRetry = connectFn({ addr: srv.url });
        try {
          await assert.rejects(
            () => noRetry.query("SELECT 1", undefined, { readOnly: true }),
            (err: unknown) =>
              err instanceof RateLimitError && err.retryAfterMs === 7000
          );
        } finally {
          await noRetry.close();
        }
      }

      // 2. With RetryTransport, Retry-After (HTTP-date ~60ms ahead) is honored and bounded by maxBackoffMs
      attempts = 0;
      retryAfterHeader = "10"; // 10_000ms, capped to maxBackoffMs=80ms
      const retryClient = connect({
        addr: srv.url,
        retry: { maxRetries: 2, initialBackoffMs: 5, maxBackoffMs: 80 },
      });
      try {
        const t0 = Date.now();
        const val = await (
          await retryClient.query("SELECT 1", undefined, { readOnly: true })
        ).scalar<number>();
        const elapsed = Date.now() - t0;
        assert.equal(val, 1);
        assert.equal(attempts, 2);
        assert.ok(elapsed >= 50, `expected Retry-After wait bounded to ~80ms, got ${elapsed}ms`);

        // 3. AbortSignal cancels Retry-After sleep immediately
        attempts = 0;
        retryAfterHeader = "60";
        const longRetryClient = connect({
          addr: srv.url,
          retry: { maxRetries: 2, initialBackoffMs: 5, maxBackoffMs: 10_000 },
        });
        try {
          const ac = new AbortController();
          setTimeout(() => ac.abort(new DOMException("Cancelled", "AbortError")), 30);
          const tAbort = Date.now();
          await assert.rejects(
            () =>
              longRetryClient.query("SELECT 1", undefined, {
                readOnly: true,
                signal: ac.signal,
              })
          );
          assert.ok(Date.now() - tAbort < 1000, "AbortSignal must cancel Retry-After sleep immediately");

          // 4. Caller timeoutMs shorter than Retry-After fails immediately without sleeping past timeout
          attempts = 0;
          const tTimeout = Date.now();
          await assert.rejects(
            () =>
              longRetryClient.query("SELECT 1", undefined, {
                readOnly: true,
                timeoutMs: 150,
              }),
            (err: unknown) => err instanceof RateLimitError && err.retryAfterMs === 60_000
          );
          assert.ok(
            Date.now() - tTimeout < 1000,
            "RetryTransport must not sleep past caller timeoutMs"
          );
        } finally {
          await longRetryClient.close();
        }
      } finally {
        await retryClient.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("tracks endpoint health cooldowns, skips dead nodes, and performs half-open soonest-expiring recovery", async () => {
    // 1. Default failoverCooldownMs: 5000 for multi-host, 0 for single-host
    assert.equal(
      normalizeOptions({ addrs: ["127.0.0.1:24702", "127.0.0.1:24703"] }).failoverCooldownMs,
      DEFAULT_FAILOVER_COOLDOWN_MS
    );
    assert.equal(normalizeOptions({ addr: "127.0.0.1:24702" }).failoverCooldownMs, 0);
    assert.equal(
      normalizeOptions({
        addrs: ["127.0.0.1:24702", "127.0.0.1:24703"],
        failoverCooldownMs: 0,
      }).failoverCooldownMs,
      0
    );

    // 2. Unit test EndpointHealthTracker with deterministic clock
    let now = 1000;
    const tracker = new EndpointHealthTracker(3, 5000, () => now);
    assert.deepEqual(tracker.selectCandidates(0), [0, 1, 2]);

    // Mark 0 unhealthy with Retry-After: 8000 (> default 5000)
    tracker.markUnhealthy(0, 8000);
    assert.equal(tracker.isHealthy(0), false);
    assert.equal(tracker.getState(0).consecutiveFailures, 1);
    assert.equal(tracker.getState(0).unhealthyUntil, 9000);
    // Endpoint 0 is skipped while 1 and 2 are healthy
    assert.deepEqual(tracker.selectCandidates(0), [1, 2]);

    // Mark 1 unhealthy (default 5000 -> until 6000) and 2 unhealthy (Retry-After 7000 -> until 8000)
    tracker.markUnhealthy(1);
    tracker.markUnhealthy(2, 7000);
    // Half-open fallback: all endpoints are in cooldown -> sorted by soonest-expiring: 1 (6000), 2 (8000), 0 (9000)
    assert.deepEqual(tracker.selectCandidates(0), [1, 2, 0]);

    // Success on endpoint 1 clears its cooldown and consecutiveFailures immediately
    tracker.markHealthy(1);
    assert.equal(tracker.isHealthy(1), true);
    assert.equal(tracker.getState(1).consecutiveFailures, 0);
    assert.deepEqual(tracker.selectCandidates(0), [1]);

    // Advance clock past endpoint 2's cooldown (8000)
    now = 8500;
    assert.deepEqual(tracker.selectCandidates(0), [1, 2]);

    // 3. Loopback HTTP test on BOTH Node & Web Fetch:
    //    - node0 fails (503 with Retry-After: 10), node1 fails (503 with Retry-After: 1),
    //      then node1 recovers -> half-open probe hits soonest-expiring node1 FIRST!
    let node0Hits = 0;
    let node0Healthy = false;
    const node0 = await startMockServer((_req, res) => {
      node0Hits++;
      if (!node0Healthy) {
        res.statusCode = 503;
        res.setHeader("Retry-After", "10");
        res.end("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: node0 busy");
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("node\nUInt8\n0\n");
    });

    let node1Hits = 0;
    let node1Healthy = true;
    const node1 = await startMockServer((_req, res) => {
      node1Hits++;
      if (!node1Healthy) {
        res.statusCode = 503;
        res.setHeader("Retry-After", "1");
        res.end("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: node1 busy");
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("node\nUInt8\n1\n");
    });

    try {
      for (const connectFn of [connect, web.connect]) {
        node0Hits = 0;
        node1Hits = 0;
        node0Healthy = false;
        node1Healthy = true;

        const client = connectFn({
          addrs: [node0.url, node1.url],
          failoverCooldownMs: 500,
        });
        try {
          // Request 1: node0 fails (cooldown 10s via Retry-After), fails over to node1 -> succeeds
          const n1 = await (
            await client.query("SELECT 1", undefined, { readOnly: true })
          ).scalar<number>();
          assert.equal(n1, 1);
          assert.equal(node0Hits, 1);
          assert.equal(node1Hits, 1);

          // Requests 2..4: node0 is cooled down, node1 handles all with zero wasted hits to node0
          for (let i = 0; i < 3; i++) {
            assert.equal(
              await (await client.query("SELECT 1", undefined, { readOnly: true })).scalar<number>(),
              1
            );
          }
          assert.equal(node0Hits, 1);
          assert.equal(node1Hits, 4);

          // Now node1 ALSO fails (cooldown 1s via Retry-After < node0's 10s)
          node1Healthy = false;
          await assert.rejects(
            () => client.query("SELECT 1", undefined, { readOnly: true }),
            (err: unknown) => err instanceof RateLimitError
          );
          // node0 was STILL skipped while node1 was the only healthy candidate!
          assert.equal(node0Hits, 1);
          assert.equal(node1Hits, 5);

          // Now BOTH are in cooldown; node1 recovers (and its cooldown expires soonest: 1s vs 10s)
          node1Healthy = true;
          const recovered = await (
            await client.query("SELECT 1", undefined, { readOnly: true })
          ).scalar<number>();
          assert.equal(recovered, 1);
          assert.equal(node0Hits, 1); // half-open probe hit soonest-expiring node1 first!
          assert.equal(node1Hits, 6);
        } finally {
          await client.close();
        }
      }
    } finally {
      await node0.close();
      await node1.close();
    }
  });

  it("supports O(1) streaming QueryResult.map(), QueryResult.as(), and Executor.queryAs() across Client, Session, and Tx", async () => {
    class EventDto {
      readonly id: bigint;
      readonly kind: string;
      readonly label: string;
      constructor(row: { id: bigint; kind: string }) {
        this.id = row.id;
        this.kind = row.kind;
        this.label = `${row.kind}#${row.id}`;
      }
    }

    class SubEventDto extends EventDto {}

    class PlainEvent {
      id!: bigint;
      kind!: string;
    }

    const srv = await startMockServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      const body = await readBody(req);
      if (u.searchParams.get("session_close") === "1") {
        res.end();
        return;
      }
      if (u.searchParams.has("session_id")) {
        const up = body.trim().toUpperCase();
        res.setHeader(
          "X-CoordinatorDB-In-Transaction",
          up.startsWith("COMMIT") || up.startsWith("ROLLBACK") ? "0" : "1"
        );
        if (up.startsWith("BEGIN") || up.startsWith("COMMIT") || up.startsWith("ROLLBACK")) {
          res.end();
          return;
        }
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("id\tkind\nUInt64\tString\n1\tclick\n2\tpurchase\n3\trefund\n");
    });

    try {
      const client = connect({ addr: srv.url });
      try {
        // 1. QueryResult.as(ESClass) with for-await streaming & meta preserved
        const r1 = (await client.query("SELECT id, kind")).as(EventDto);
        const streamed: EventDto[] = [];
        for await (const dto of r1) {
          assert.ok(dto instanceof EventDto);
          streamed.push(dto);
        }
        assert.deepEqual(
          streamed.map((d) => d.label),
          ["click#1", "purchase#2", "refund#3"]
        );

        // 2. Chained QueryResult.as(Class).map(fn)
        const r2 = (await client.query("SELECT id, kind"))
          .as(SubEventDto)
          .map((d) => {
            assert.ok(d instanceof SubEventDto);
            return d.label.toUpperCase();
          });
        assert.deepEqual(await r2.all(), ["CLICK#1", "PURCHASE#2", "REFUND#3"]);

        // 3. Bare ES class without explicit constructor
        const plain = await (await client.queryAs(PlainEvent, "SELECT id, kind")).first();
        assert.ok(plain instanceof PlainEvent);
        assert.equal(plain.id, 1n);
        assert.equal(plain.kind, "click");

        // 4. Mapper function via queryAs()
        const mapped = await (
          await client.queryAs((row) => `${row.kind}:${row.id}`, "SELECT id, kind")
        ).all();
        assert.deepEqual(mapped, ["click:1", "purchase:2", "refund:3"]);

        // 5. Works identically through unified Executor (Session + Tx), and early close releases Session lock
        const runViaExecutor = async (ex: Executor): Promise<EventDto> => {
          const res = await ex.queryAs(EventDto, "SELECT id, kind");
          const first = await res.first();
          assert.ok(first instanceof EventDto);
          return first;
        };
        assert.equal((await runViaExecutor(client)).label, "click#1");

        await client.session(async (s) => {
          assert.equal((await runViaExecutor(s)).label, "click#1");
          // Immediately execute follow-up statement (verifying first() closed shared cursor & released activeStream)
          assert.equal((await runViaExecutor(s)).label, "click#1");
        });

        await client.transaction(async (tx) => {
          assert.equal((await runViaExecutor(tx)).label, "click#1");
        });

        // 6. Invalid hydrator rejected with INVALID_CONFIG
        await assert.rejects(
          () => client.queryAs("not-a-fn" as unknown as typeof EventDto, "SELECT id, kind"),
          (err: unknown) => isClientError(err, "INVALID_CONFIG")
        );
      } finally {
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });
});
