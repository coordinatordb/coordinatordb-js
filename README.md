<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png">
    <img alt="CoordinatorDB" src="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png" width="442">
  </picture>
</p>

<h3 align="center">
  JavaScript &amp; TypeScript Client for CoordinatorDB
</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb-js/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb-js/ci.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://coordinatordb.com/docs/clients/javascript"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
</p>

The JavaScript and TypeScript client (`@coordinatordb/client`) for CoordinatorDB. It has no runtime dependencies, ships dual ESM and CommonJS builds with TypeScript declarations, and connects over CoordinatorDB's [HTTP SQL API](https://coordinatordb.com/docs/server/http-api).

## Features

- **Zero runtime dependencies**: dual ESM and CommonJS output, full `.d.ts` declaration maps, and a browser/edge entrypoint (`@coordinatordb/client/web`) with no `node:*` imports.
- **Node.js and Web transports**: `@coordinatordb/client` uses `node:http`/`node:https` (keep-alive pooling, custom PEM CA, mTLS); `@coordinatordb/client/web` uses Fetch and Web Streams for browsers, Cloudflare Workers, Bun, and Deno.
- **O(1)-memory streaming**: lazy byte-accurate TSV row streaming (`for await (const row of rows)`), streaming `prepareBatch` over Web `TransformStream` (`Format.SQLValues` default + `Format.TSV`) to avoid `TOO_MANY_PARTS`, and `exportStream` / `exportBytes` / `insertStream` across all 22 formats.
- **Stateful HTTP sessions and MVCC transactions**: `newSession`, `beginTx`, and `tx` with `REPEATABLE READ` Snapshot Isolation, read-your-own-writes, savepoints, `BEGIN READ ONLY`, automatic `maxRetries` on `TRANSACTION_CONFLICT`, `USE <db>`, temporary tables, `PREPARE`/`EXECUTE`, active stream guards (`SESSION_BUSY`), and `await using` (`Symbol.asyncDispose`).
- **Exact type handling**: fixed-point `Decimal` (including `Decimal(38, 10)`), `bigint` for 64/128/256-bit integers, `UUID`, `CoordinatorDate`, timezone-aware `Date`, `Array(T)`, `Map(K, V)`, `Tuple(...)`, `Nested(...)`, `QBit`, `JSON`, `NaN`/`±Infinity`, and lossless binary `Uint8Array` via `rawStrings: true`.
- **Cluster failover**: comma-separated DSN hosts (`coordinatordb://node1:24702,node2:24702/db`) or `addrs` with pre-connect vs post-connect write safety and sticky session pinning.
- **Pluggable transport and shared contract**: wrap `createNodeTransport` or `createFetchTransport` via `wrapTransport` for tracing, metrics, retries, or testing. The language-neutral specification lives in [`spec/CLIENT_CONTRACT.md`](spec/CLIENT_CONTRACT.md).

---

## Installation

Requires Node.js 18+ or any runtime with Fetch and Web Streams:

```bash
npm install github:coordinatordb/coordinatordb-js
```

> **Note:** Public `.d.ts` declarations expose `[Symbol.asyncDispose]()` for `await using`. On TypeScript 5.2+ with `skipLibCheck: false`, include `"ESNext.Disposable"` (or `"ESNext"`) in `tsconfig.json` `lib`.

---

## Quick Start

```ts
import { Decimal, open } from "@coordinatordb/client";

interface KindSummary {
  kind: string;
  rows: bigint;
  total: Decimal;
}

const client = open({
  addr: "127.0.0.1:24702",
  database: "default",
  auth: { username: "analyst", password: "secret" },
  connectTimeoutMs: 5_000,
  queryTimeoutMs: 30_000,
});

try {
  const ping = await client.ping();
  console.log(`Connected to ${ping.endpoint} (${ping.message}, ${ping.latencyMs.toFixed(1)}ms)`);

  await client.exec(`
    CREATE TABLE IF NOT EXISTS events (
      id UInt64,
      kind String,
      amount Decimal(12, 2)
    ) ORDER BY (kind, id)
  `);

  // Stream 10,000 rows in O(1) memory
  const batch = client.prepareBatch("INSERT INTO events (id, kind, amount)", {
    batchSize: 5_000,
  });
  for (let i = 1; i <= 10_000; i++) {
    await batch.append(i, "purchase", Decimal.parse("19.99"));
  }
  await batch.send();

  // Query with HTTP bind parameters and read-only enforcement
  const summaries = await client.queryAll<KindSummary>(
    `SELECT kind, count() AS rows, sum(amount) AS total
     FROM events
     WHERE amount >= {min:Decimal(12, 2)}
     GROUP BY kind
     ORDER BY kind`,
    {
      params: { min: Decimal.parse("10.00") },
      readOnly: true,
    }
  );
  for (const s of summaries) {
    console.log(`${s.kind}: ${s.rows} rows, total=${s.total}`);
  }
} finally {
  await client.close();
}
```

---

## Browsers, Workers, Bun, and Deno

```ts
import { open } from "@coordinatordb/client/web";

const client = open({
  addr: "https://db.example.com",
  database: "analytics",
  auth: { username: "analyst", password: "secret" },
  readOnly: true,
});

const version = await client.serverVersion();
```

In browser environments, `ping()` probes `GET /` (which returns CORS headers) rather than `GET /ping`.

---

## Export and Import

```ts
import { Format } from "@coordinatordb/client";

// Export to a Web ReadableStream<Uint8Array> or Uint8Array
const parquetStream = await client.exportStream(
  "SELECT * FROM events ORDER BY id",
  Format.Parquet,
  { readOnly: true }
);
const parquetBytes = await client.exportBytes(
  "SELECT * FROM events ORDER BY id",
  Format.Parquet,
  { readOnly: true }
);

// Stream a ReadableStream<Uint8Array> or Uint8Array into a table
await client.insertStream(
  "INSERT INTO events",
  Format.JSONLines,
  jsonlReadableStream
);
```

## Sessions and Transactions

```ts
// Interactive MVCC transaction with savepoints and conflict retries
await client.tx(
  async (tx) => {
    await tx.exec("INSERT INTO events VALUES (?, ?, ?)", {
      args: [1, "purchase", Decimal.parse("49.50")],
    });
    const cnt = await tx.queryScalar<bigint>("SELECT count() FROM events");
    await tx.savepoint("sp1");
    await tx.exec("INSERT INTO audit_log VALUES (?, ?)", { args: [cnt, "created"] });
    await tx.releaseSavepoint("sp1");
  },
  { maxRetries: 3 }
);

// Stateful session for USE <db>, TEMP TABLE, SET, and PREPARE / EXECUTE
const sess = client.newSession({ timeoutSec: 60 });
try {
  await sess.exec("USE analytics");
  await sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)");
} finally {
  await sess.close();
}
```

## Error Handling

```ts
import { CoordinatorError, ErrorCode, isErrorCode } from "@coordinatordb/client";

try {
  await client.exec("SELECT * FROM missing_table");
} catch (err) {
  if (isErrorCode(err, ErrorCode.TooManyParts)) {
    // Match numeric error codes directly
  }
  if (err instanceof CoordinatorError && err.isRetryable()) {
    console.error(`retryable error [${err.code} ${err.errorName}]: ${err.serverMessage}`);
  }
}
```

---

## DSN and Connection Options

```text
coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
http://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
https://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
coordinatordb+http://...
coordinatordb+https://...
```

| Option | DSN Parameter | Default | Description |
| --- | --- | --- | --- |
| `addr` / `addrs` | `host[:port][,host2[:port2]]` | `127.0.0.1:24702` | Single endpoint or comma-separated cluster failover endpoints. |
| `database` | `/database`, `database`, `db` | `default` | Target database. |
| `auth.username` | `user`, `username` | *(empty)* | HTTP Basic Auth username (`users.xml`). |
| `auth.password` | `password` | *(empty)* | HTTP Basic Auth password. |
| `tls.enabled` | `ssl`, `tls` | `false` (`true` for `https://`) | Enable HTTPS (defaults to port `443`). |
| `tls.caFile` / `tls.caPem` | `ssl_ca`, `sslCa`, `tls_ca` | *(system roots)* | Custom PEM CA bundle (Node.js). |
| `tls.clientCertFile` / `tls.clientKeyFile` | `ssl_cert`, `ssl_key` | *(none)* | Client certificate and private key PEM files for mTLS (Node.js). |
| `tls.insecureSkipVerify` | `ssl_verify=false` | `false` | Disable TLS certificate verification when `true` (Node.js, development only). |
| `connectTimeoutMs` | `connect_timeout` | `10000` (`10s`) | TCP dial and TLS handshake timeout (ms or duration such as `1.5s`). |
| `queryTimeoutMs` | `query_timeout`, `socket_timeout` | `0` *(unlimited)* | Default per-query timeout (ms or duration such as `1m30s`). |
| `sessionTimeoutSec` | `session_timeout` | `60` (`60s`) | Idle timeout for stateful HTTP sessions (seconds or duration such as `2m`). |
| `readOnly` | `read_only` | `false` | Send queries via HTTP `GET` (`403 READ_ONLY` on writes) and `BEGIN READ ONLY`. |
| `pathPrefix` | `path_prefix` | *(empty)* | Reverse-proxy URL prefix (for example `/coordinatordb`). |
| `clientName` | `client_name` | `coordinatordb-js/<version>` | `User-Agent` recorded in `system.client_connections`. |
| `headers` | `header.<name>` | *(none)* | Extra static HTTP headers sent on every request. |
| `retry` | — | *(disabled)* | Optional `RetryPolicy` for safe read-only `GET` queries and `ping()`. |
| `transport` / `wrapTransport` | — | Node HTTP/1.1 or Fetch | Custom or wrapped `Transport` (`createNodeTransport` / `createFetchTransport`). |

---

## Type Mapping

| CoordinatorDB Type | TypeScript / JavaScript Type |
| --- | --- |
| `Bool` | `boolean` |
| `Int8`, `Int16`, `Int32`, `UInt8`, `UInt16`, `UInt32` | `number` |
| `Int64`, `UInt64`, `Int128`, `UInt128`, `Int256`, `UInt256` | `bigint` |
| `Float16`, `BFloat16`, `Float32`, `Float64` | `number` (preserves `NaN`, `±Infinity`) |
| `Decimal(P, S)` | `Decimal` |
| `String`, `FixedString(N)` | `string` or `Uint8Array` (via `rawStrings: true`) |
| `Nullable(T)` | `T \| null` |
| `Date`, `Date32` | `CoordinatorDate` |
| `Time`, `Time64(S)` | `string` (`-999:59:59`..`+999:59:59`) |
| `DateTime`, `DateTime64(P[, tz])` | `Date` |
| `UUID` | `UUID` or `string` |
| `IPv4`, `IPv6`, `Enum8`, `Enum16` | `string` |
| `Array(T)`, `QBit(E, D)` | `T[]` (for example `number[]`, `string[]`, `bigint[]`) |
| `Map(K, V)` | `Map<K, V>` |
| `Tuple(...)`, `Nested(...)` | object (named fields) or `unknown[]` |
| `JSON` | parsed JSON value |

---

## Development and Testing

```bash
# Typecheck and build ESM + CommonJS bundles
npm run typecheck
npm run build

# Run unit and contract conformance tests
npm run test:unit

# Run live integration tests against a specific coordinator-db binary
COORDINATORDB_BINARY=/path/to/coordinator-db npm test

# Run live integration tests against a running CoordinatorDB HTTP server
COORDINATORDB_HTTP_URL=http://127.0.0.1:24702 npm test
```

---

## Links and License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs/clients/javascript](https://coordinatordb.com/docs/clients/javascript)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **Go Client**: [github.com/coordinatordb/coordinatordb-go](https://github.com/coordinatordb/coordinatordb-go)
- **Rust Client**: [github.com/coordinatordb/coordinatordb-rs](https://github.com/coordinatordb/coordinatordb-rs)
- **JDBC Driver**: [github.com/coordinatordb/coordinatordb-jdbc](https://github.com/coordinatordb/coordinatordb-jdbc)
- **Helm Charts**: [github.com/coordinatordb/coordinatordb-helm](https://github.com/coordinatordb/coordinatordb-helm)
- **Homebrew Tap**: [github.com/coordinatordb/homebrew-tap](https://github.com/coordinatordb/homebrew-tap)
- **Agent Skills**: [github.com/coordinatordb/agent-skills](https://github.com/coordinatordb/agent-skills)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
