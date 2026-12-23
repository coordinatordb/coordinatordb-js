import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import * as fs from "node:fs";
import * as http from "node:http";
import * as https from "node:https";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { describe, it } from "node:test";
import {
  Client,
  ConnectionError,
  CoordinatorError,
  Decimal,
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
});
