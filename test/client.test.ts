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
  normalizeOptions,
  open,
  parseDSN,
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
      for (const openFn of [open, web.open]) {
        node0Hits = 0;
        node1Hits = 0;
        node1Closed = false;
        const client = openFn({
          addrs: [`http://127.0.0.1:${deadPort}`, node0.url, node1.url],
        });
        try {
          const pingRes = await client.ping();
          assert.equal(pingRes.ok, true);
          assert.equal(pingRes.message, "Ok.");
          assert.equal(typeof pingRes.latencyMs, "number");
          assert.ok(Number.isFinite(pingRes.latencyMs) && pingRes.latencyMs >= 0);
          assert.equal(pingRes.endpoint, node1.url);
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
      }
    } finally {
      await node0.close();
      await node1.close();
    }
  });

  it("handles PingResult body trimming, empty default, 4096-byte cap, pathPrefix, and retries on Node + Web Fetch", async () => {
    let mode: "empty" | "whitespace" | "custom" | "large" | "retry" = "empty";
    let retryAttempts = 0;
    const srv = await startMockServer((req, res) => {
      const u = new URL(req.url ?? "/", "http://127.0.0.1");
      if (mode === "retry") {
        retryAttempts++;
        if (retryAttempts < 2) {
          res.statusCode = 503;
          res.end("CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy");
          return;
        }
        res.end("Ok.\n");
        return;
      }
      if (u.pathname === "/prefix/ping" || u.pathname === "/prefix/") {
        res.end("  Healthy  \n");
        return;
      }
      if (mode === "empty") {
        res.end("");
      } else if (mode === "whitespace") {
        res.end("   \r\n\t  ");
      } else if (mode === "custom") {
        res.end("  Ready. \n");
      } else {
        res.end("A".repeat(8192));
      }
    });

    try {
      for (const openFn of [open, web.open]) {
        const client = openFn({ addr: srv.url });
        try {
          mode = "empty";
          const emptyRes = await client.ping();
          assert.equal(emptyRes.ok, true);
          assert.equal(emptyRes.message, "Ok.");
          assert.equal(typeof emptyRes.latencyMs, "number");
          assert.ok(emptyRes.latencyMs >= 0);
          assert.equal(emptyRes.endpoint, srv.url);

          mode = "whitespace";
          const wsRes = await client.ping();
          assert.equal(wsRes.message, "Ok.");

          mode = "custom";
          const customRes = await client.ping();
          assert.equal(customRes.message, "Ready.");

          mode = "large";
          const largeRes = await client.ping();
          assert.equal(largeRes.message.length, 4096);
          assert.equal(largeRes.message, "A".repeat(4096));
        } finally {
          await client.close();
        }

        const prefixed = openFn({ addr: srv.url, pathPrefix: "/prefix" });
        try {
          mode = "custom";
          const prefRes = await prefixed.ping();
          assert.equal(prefRes.ok, true);
          assert.equal(prefRes.message, "Healthy");
          assert.equal(prefRes.endpoint, `${srv.url}/prefix`);
        } finally {
          await prefixed.close();
        }

        const retrying = openFn({
          addr: srv.url,
          retry: { maxRetries: 2, initialBackoffMs: 5, maxBackoffMs: 10 },
        });
        try {
          mode = "retry";
          retryAttempts = 0;
          const retryRes = await retrying.ping();
          assert.equal(retryAttempts, 2);
          assert.equal(retryRes.ok, true);
          assert.equal(retryRes.message, "Ok.");
          assert.equal(retryRes.endpoint, srv.url);
          assert.ok(retryRes.latencyMs >= 0);
        } finally {
          await retrying.close();
        }
      }
    } finally {
      await srv.close();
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
      const res1 = await client.ping();
      assert.equal(res1.ok, true);
      assert.equal(res1.message, "Ok.");
      assert.equal(res1.endpoint, srv.url);
      assert.ok(res1.latencyMs >= 0);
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
      const res2 = await client2.ping();
      assert.equal(res2.ok, true);
      assert.equal(res2.message, "Ok.");
      assert.equal(res2.endpoint, srv.url);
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
          const pingRes = await client.ping();
          assert.equal(pingRes.ok, true);
          assert.equal(pingRes.message, "Ok.");
          assert.equal(typeof pingRes.latencyMs, "number");
          assert.ok(pingRes.latencyMs >= 0);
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

    // Bare IPv6 without scheme and IPv6 without port
    const bareV6 = normalizeOptions(parseDSN("[::1]:24702/default"));
    assert.equal(bareV6.endpoints[0].baseURL, "http://[::1]:24702");
    const defaultPortV6 = normalizeOptions(parseDSN("coordinatordb://[::1]/default"));
    assert.equal(defaultPortV6.endpoints[0].baseURL, "http://[::1]:24702");

    // Invalid header.* and invalid params must be rejected
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?header.=val"));
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?header.Bad%20Name=val"));
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?header.X-Bad=a%0Db"));
    assert.throws(() => parseDSN("coordinatordb://127.0.0.1:24702/default?bad_param=1"));
  });

  it("ships zero node:* imports in web and fetch transport bundles (ESM + CJS)", () => {
    for (const rel of [
      "dist/esm/web.js",
      "dist/esm/transport-fetch.js",
      "dist/cjs/web.js",
      "dist/cjs/transport-fetch.js",
    ]) {
      const full = path.resolve(process.cwd(), rel);
      const src = fs.readFileSync(full, "utf8");
      assert.equal(src.includes("node:"), false, `${rel} must not contain any node:* imports`);
    }
  });

  it("propagates abrupt mid-stream HTTP 200 disconnects on both Node and Web Fetch", async () => {
    const srv = await startMockServer((_req, res) => {
      res.writeHead(200, {
        "Content-Type": "text/tab-separated-values; charset=UTF-8; header=present",
        "Transfer-Encoding": "chunked",
      });
      res.write("n\nUInt64\n1\n2\n");
      setTimeout(() => res.socket?.destroy(), 20);
    });

    try {
      for (const openFn of [open, web.open]) {
        const client = openFn({ addr: srv.url });
        try {
          await assert.rejects(() => client.queryAll("SELECT 1"));
          await assert.rejects(() => client.exec("SELECT 1"));
        } finally {
          await client.close();
        }
      }
    } finally {
      await srv.close();
    }
  });
});
