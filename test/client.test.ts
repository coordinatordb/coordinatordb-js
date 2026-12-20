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
  CoordinatorError,
  Decimal,
  ErrorCode,
  Format,
  createNodeTransport,
  isClientError,
  isErrorCode,
  open,
  type Transport,
} from "../src/index.js";
import * as web from "../src/web.js";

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

describe("Client Unit Tests (Node + Web Fetch Transports)", () => {
  it("supports mock HTTP flows on both Node and Web Fetch entrypoints", async () => {
    let lastMethod = "";
    let lastQuery = "";
    let lastAuth = "";
    let lastUA = "";
    let lastProxyHdr = "";
    let sessionClosed = false;

    const srv = await startMockServer(async (req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      lastMethod = req.method ?? "";
      lastQuery = u.search;
      lastAuth = String(req.headers.authorization ?? "");
      lastUA = String(req.headers["user-agent"] ?? "");
      lastProxyHdr = String(req.headers["x-proxy-token"] ?? "");
      const body = await readBody(req);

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
      if (u.searchParams.has("session_id")) {
        const up = body.trim().toUpperCase();
        if (up.startsWith("COMMIT") || up.startsWith("ROLLBACK")) {
          res.setHeader("X-CoordinatorDB-In-Transaction", "0");
          res.end();
          return;
        }
        res.setHeader("X-CoordinatorDB-In-Transaction", "1");
        if (up.startsWith("SELECT")) {
          res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
          res.end("cnt\nUInt64\n1\n");
          return;
        }
        res.end();
        return;
      }
      if (body.includes("FAIL_TABLE")) {
        res.statusCode = 400;
        res.end("CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table missing");
        return;
      }
      if ((u.searchParams.get("query") ?? "").startsWith("INSERT INTO")) {
        res.statusCode = 200;
        res.end();
        return;
      }
      if (body.includes("FORMAT json_lines") || (u.searchParams.get("query") ?? "").includes("FORMAT json_lines")) {
        res.end('{"id":1}\n{"id":2}\n');
        return;
      }
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("id\tkind\tamount\nUInt64\tString\tDecimal(12, 2)\n1\tpurchase\t19.99\n2\tsignup\t0.00\n");
    });

    try {
      for (const openFn of [open, web.open]) {
        sessionClosed = false;
        const client = openFn({
          addr: srv.url,
          database: "shop",
          auth: { username: "analyst", password: "secret" },
          clientName: "test-js/1.0",
          headers: { "X-Proxy-Token": "tok-123" },
        });
        try {
          await client.ping();
          assert.ok(lastAuth.startsWith("Basic "));
          assert.equal(lastUA, "test-js/1.0");
          assert.equal(lastProxyHdr, "tok-123");

          const rows = await client.queryAll<{ id: bigint; kind: string; amount: Decimal }>(
            "SELECT id, kind, amount FROM events WHERE id >= {min:UInt64}",
            { params: { min: 1 }, readOnly: true }
          );
          assert.equal(lastMethod, "GET");
          assert.ok(lastQuery.includes("database=shop"));
          assert.ok(lastQuery.includes("param_min=1"));
          assert.equal(rows.length, 2);
          assert.equal(rows[0].id, 1n);
          assert.equal(rows[0].amount.toString(), "19.99");

          await assert.rejects(
            () => client.query("SELECT 1", { format: Format.JSONLines }),
            /requires tsv_with_column_names_and_types/
          );

          await assert.rejects(
            () => client.exec("SELECT * FROM FAIL_TABLE"),
            (err: unknown) => isErrorCode(err, ErrorCode.UnknownTable)
          );

          const exported = new TextDecoder().decode(
            await client.exportBytes("SELECT id FROM events", Format.JSONLines)
          );
          assert.ok(exported.includes('{"id":1}'));

          const batch = client.prepareBatch("INSERT INTO events (id, kind, amount)", {
            batchSize: 2,
          });
          for (let i = 1; i <= 5; i++) {
            await batch.appendObject({ id: i, kind: "ev", amount: Decimal.parse("1.50") });
          }
          await batch.send();
          assert.equal(batch.rowsSent, 5);

          await client.tx(async (tx) => {
            assert.equal(tx.inTransaction, true);
            await tx.exec("INSERT INTO events VALUES (?, ?, ?)", {
              args: [10, "buy", Decimal.parse("9.99")],
            });
            const cnt = await tx.queryScalar<bigint>("SELECT count() FROM events");
            assert.equal(cnt, 1n);
            await tx.savepoint("sp1");
            await tx.releaseSavepoint("sp1");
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

  it("disables HTTP redirects automatically", async () => {
    const srv = await startMockServer((_req, res) => {
      res.statusCode = 302;
      res.setHeader("Location", "/other");
      res.end();
    });
    try {
      for (const openFn of [open, web.open]) {
        const client = openFn({ addr: srv.url });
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
      const client = open({
        addr: srv.url,
        retry: { maxRetries: 3, initialBackoffMs: 5, maxBackoffMs: 15 },
      });
      try {
        const val = await client.queryScalar<number>("SELECT 7", { readOnly: true });
        assert.equal(val, 7);
        assert.equal(attempts, 3);

        attempts = 0;
        await assert.rejects(
          () => client.exec("INSERT INTO t VALUES (1)"),
          (err: unknown) => isErrorCode(err, ErrorCode.TooManyQueries)
        );
        assert.equal(attempts, 1);
      } finally {
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("reuses HTTP/1.1 keep-alive connection across repeated queryScalar calls", async () => {
    let newConns = 0;
    const srv = await startMockServer((_req, res) => {
      res.setHeader("Content-Type", "text/tab-separated-values; charset=UTF-8; header=present");
      res.end("n\nUInt64\n42\n");
    });
    srv.server.on("connection", () => {
      newConns++;
    });

    try {
      const client = open({ addr: srv.url });
      try {
        for (let i = 0; i < 5; i++) {
          assert.equal(await client.queryScalar<bigint>("SELECT 42"), 42n);
        }
        assert.equal(newConns, 1);
      } finally {
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("enforces active stream guard (ErrSessionBusy) on Session until Rows is closed", async () => {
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
      const client = open({ addr: srv.url });
      const sess = client.newSession();
      try {
        const rows = await sess.query("SELECT number FROM numbers(2)");
        await assert.rejects(
          () => sess.exec("SELECT 1"),
          (err: unknown) => isClientError(err, "SESSION_BUSY")
        );
        await rows.close();
        await sess.exec("SELECT 1");
      } finally {
        await sess.close();
        await client.close();
      }
    } finally {
      await srv.close();
    }
  });

  it("retries tx() callback on TRANSACTION_CONFLICT when maxRetries > 0", async () => {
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
      const client = open({ addr: srv.url });
      try {
        let runs = 0;
        const result = await client.tx(
          async (tx) => {
            runs++;
            await tx.exec("INSERT INTO accounts VALUES (1)");
            return "committed";
          },
          { maxRetries: 3, retryInitialBackoffMs: 2, retryMaxBackoffMs: 10 }
        );
        assert.equal(result, "committed");
        assert.equal(runs, 3);
        assert.equal(commits, 3);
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
      const client = open({
        addrs: [`http://127.0.0.1:${deadPort}`, node0.url, node1.url],
      });
      try {
        await client.ping();
        assert.equal(node0Hits, 1);
        assert.equal(node1Hits, 1);

        assert.equal(await client.queryScalar<number>("SELECT 1", { readOnly: true }), 1);
        assert.equal(node0Hits, 1); // sticky on node1

        await client.tx(async (tx) => {
          await tx.exec("INSERT INTO events VALUES (1)");
        });
        assert.equal(node1Closed, true);
      } finally {
        await client.close();
      }
    } finally {
      await node0.close();
      await node1.close();
    }
  });

  it("supports custom Transport via createNodeTransport + wrapTransport", async () => {
    const srv = await startMockServer((_req, res) => res.end("Ok.\n"));
    try {
      let calls = 0;
      const base = createNodeTransport({ addr: srv.url });
      const counting: Transport = {
        ping: (s) => {
          calls++;
          return base.ping(s);
        },
        execute: (r) => {
          calls++;
          return base.execute(r);
        },
        insert: (r) => {
          calls++;
          return base.insert(r);
        },
        closeSession: (id, s) => {
          calls++;
          return base.closeSession(id, s);
        },
        close: () => base.close(),
      };
      const client = open({ addr: srv.url, transport: counting });
      await client.ping();
      await client.close();
      assert.equal(calls, 1);

      let wrapCount = 0;
      const client2 = open({
        addr: srv.url,
        wrapTransport: (inner) => {
          wrapCount++;
          return inner;
        },
      });
      await client2.ping();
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
        const client = open({
          addr: `https://127.0.0.1:${port}`,
          tls: {
            enabled: true,
            caFile: caCert,
            clientCertFile: cliCert,
            clientKeyFile: cliKey,
          },
        });
        try {
          await client.ping();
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
});
