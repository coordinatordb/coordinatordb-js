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

The official zero-dependency JavaScript and TypeScript client (`@coordinatordb/client`) for CoordinatorDB. Designed around an immutable scoped client (`with*`) and 5 short direct methods (`query`, `exec`, `insert`, `batch`, `export`) shared identically across `Client`, `Session`, and `Tx`. Ships dual ESM + CommonJS builds with TypeScript declarations and a pure Web/Edge `/web` entrypoint with zero `node:*` imports.

## Installation

Requires Node.js 18+ or any runtime with Fetch and Web Streams:

```bash
npm install github:coordinatordb/coordinatordb-js
```

> **Note:** Public `.d.ts` declarations expose `[Symbol.asyncDispose]()` for `await using`. On TypeScript 5.2+ with `skipLibCheck: false`, include `"ESNext.Disposable"` (or `"ESNext"`) in `tsconfig.json` `lib`.

---

## Quick Start

```ts
import { connect, Decimal, Format } from "@coordinatordb/client";

const db = connect("coordinatordb://analyst:secret@127.0.0.1:24702/default");

try {
  // 1. Health & version
  const ping = await db.ping();
  console.log(`Connected to ${ping.endpoint} (${await db.version()}, ${ping.latencyMs.toFixed(1)}ms)`);

  // 2. Execute DDL
  await db.exec(`
    CREATE TABLE IF NOT EXISTS events (
      id UInt64,
      kind String,
      amount Decimal(12, 2)
    ) ORDER BY (kind, id)
  `);

  // 3. Insert rows or stream 10,000 rows in O(1) memory
  await db.insert("events", [
    { id: 1, kind: "signup", amount: Decimal.parse("0.00") },
  ]);

  const batch = db.batch("events", { columns: ["id", "kind", "amount"], batchSize: 5_000 });
  for (let i = 2; i <= 10_000; i++) {
    await batch.append(i, "purchase", Decimal.parse("19.99"));
  }
  const inserted = await batch.send();
  console.log(`Inserted ${inserted.rowsSent} rows in ${inserted.batches} batch(es)`);

  // 4. Immutable scoped client sharing the SAME connection pool (no per-call options clutter!)
  const analytics = db.withDatabase("default").withReadOnly().withTimeout(5_000);

  const rows = await (
    await analytics.query<{ kind: string; rows: bigint; total: Decimal }>(
      "SELECT kind, count() AS rows, sum(amount) AS total FROM events WHERE kind = ? GROUP BY kind",
      ["purchase"]
    )
  ).all();
  console.log(rows);

  // 5. Stream Parquet export directly to disk (Node.js)
  const exported = await analytics.export("SELECT * FROM events ORDER BY id", Format.Parquet);
  await exported.saveTo("/tmp/events.parquet");

  // 6. Interactive MVCC transaction with savepoints & automatic conflict retries
  await db.transaction(
    async (tx) => {
      await tx.exec("INSERT INTO events VALUES (?, ?, ?)", [10_001, "refund", Decimal.parse("-19.99")]);
      await tx.savepoint("audit", async (sp) => {
        const total = await (await sp.query("SELECT count() FROM events")).scalar<bigint>();
        await sp.exec("INSERT INTO events VALUES (?, ?, ?)", [total + 1n, "audit", Decimal.parse("0.00")]);
      });
    },
    { retries: 3 }
  );

  // 7. Scoped stateful session (auto-closes via session_close=1 in finally)
  const answer = await db.session(async (sess) => {
    await sess.set("max_query_time", 30);
    await sess.prepare("add_nums", "SELECT $1 + $2 AS total");
    const total = await (await sess.executePrepared("add_nums", [19, 23])).scalar<number>();
    await sess.deallocate("add_nums");
    return total;
  });
  console.log("Prepared result:", answer);
} finally {
  await db.close();
}
```

---

## Unified `Executor` Interface

`Client`, `Session`, and `Tx` all implement the exact same 5-method `Executor` interface so application and repository code works identically statelessly, in a stateful session, or inside an ACID transaction:

| Method | Return Type | Purpose |
| --- | --- | --- |
| `query<T>(sql, params?, options?)` | `Promise<QueryResult<T>>` | Lazy O(1) streaming cursor (`for await`, `map`, `as`, `all`, `one`, `first`, `scalar`, `column`, `columns`, `columnTypes`, `meta`, `close`) |
| `queryAs<U>(ctorOrMapper, sql, params?, options?)` | `Promise<QueryResult<U>>` | Lazy O(1) streaming query hydrating every row via an ES class constructor or mapper function |
| `exec(sql, params?, options?)` | `Promise<ExecResult>` | Execute DDL/DML/control SQL (drains body to catch mid-stream HTTP 200 errors) |
| `insert(table, data, options?)` | `Promise<InsertResult>` | Stream row arrays/iterables (`Format.SQLValues` default) OR raw bytes/streams (`Parquet`, `JSONLines`, `CSV`, `ArrowStream`, `XLSX`, etc.) |
| `batch(target, options?)` | `Batch` | O(1)-memory chunked batch builder (`append`, `appendObject`, `flush`, `send`, `abort`, `rowsSent`) |
| `export(sql, format, params?, options?)` | `Promise<ExportResult>` | Stream any of the 23 formats (`stream`, `bytes`, `writeTo`, `saveTo` *(Node only)*, `meta`, `close`) |

```ts
import type { Executor } from "@coordinatordb/client";

async function countByKind(ex: Executor, kind: string): Promise<bigint> {
  const res = await ex.query("SELECT count() FROM events WHERE kind = ?", [kind]);
  return res.scalar<bigint>();
}
```

### Parameter Auto-Detection

`query()`, `exec()`, and `export()` inspect `params` automatically:
- **Array** (`["purchase", 10]`) → positional `?` placeholders formatted as safe CoordinatorDB SQL literals.
- **Plain object** (`{ min: 10 }`) → HTTP `param_<name>` named parameters (`{min:UInt64}`, `:min`, `@min`).
- Mix both in one query via `options.args` and `options.params`.

### Safe Composable SQL (`sql`)

Use the `` sql`...` `` tagged template builder (exported from both `@coordinatordb/client` and `@coordinatordb/client/web`) to compose dynamic queries safely across `Client`, `Session`, and `Tx`:

```ts
import { Decimal, sql } from "@coordinatordb/client";

const filter = sql.where(
  sql`kind IN (${sql.list(["purchase", "upgrade"])})`,
  minAmount ? sql`amount >= ${Decimal.parse(minAmount)}` : null,
  sql.or(sql`region = ${"us"}`, sql`region = ${"eu"}`)
);

const query = sql`
  SELECT id, kind, amount
  FROM ${sql.ident("analytics", "events")}
  ${filter}
  ORDER BY id ${ascending ? sql.raw("ASC") : sql.raw("DESC")}
`;

const rows = await (await db.query(query)).all();
```

- Interpolated values are automatically formatted as exact, escaped CoordinatorDB SQL literals; nested `SqlFragment` values are spliced directly.
- `sql.ident(...parts)` safely quotes identifiers (escaping both `\` and `"`) and joins qualified names with `.`.
- `sql.list(values)` formats non-empty `IN (...)` lists and rejects empty iterables.
- `sql.join(fragments, sep)`, `sql.and(...)`, `sql.or(...)`, and `sql.where(...)` automatically skip `null`, `undefined`, `false`, and `sql.empty`, and parenthesize multi-branch `AND`/`OR` predicates to preserve boolean precedence.
- `sql.value(v)` explicitly formats a single literal; `sql.raw(text)` explicitly opts in for trusted SQL keywords (`ASC`/`DESC`).

### Rich Result Objects, `ResponseMeta` & Typed Row Hydration

- **`QueryResult<T>`** — lazy O(1) streaming cursor (`for await (const row of res)`) with streaming row mapping (`map(fn)`, `as(ClassOrFn)`) plus collectors that automatically close the stream: `all()`, `one()`, `first()`, `scalar()`, `column(nameOrIdx)`, `columns()`, `columnTypes()`, `meta()`, `close()`.
- **`ExecResult`** — `endpoint`, `durationMs`, `httpStatus`, `inTransaction`, `queryId`, `meta()`.
- **`InsertResult`** — `rowsSent`, `batches`, `endpoint`, `durationMs`, `meta()`.
- **`ExportResult`** — `stream()`, `bytes()`, `writeTo(WritableStream)`, `saveTo(path)` *(Node.js only)*, `meta()`, `close()`.
- **`PingResult`** — `ok`, `message`, `latencyMs`, `endpoint`.
- **`ResponseMeta`** — `{ endpoint, durationMs, httpStatus, inTransaction?, queryId? }`.

```ts
class EventDto {
  readonly id: bigint;
  readonly kind: string;
  constructor(row: { id: bigint; kind: string }) {
    this.id = row.id;
    this.kind = row.kind;
  }
}

// Stream typed DTO instances directly from Client, Session, or Tx
const events = await (
  await db.queryAs(EventDto, "SELECT id, kind FROM events ORDER BY id")
).all();

// Or chain streaming map() / as() on any QueryResult in O(1) memory
const labels = await (await db.query("SELECT id, kind FROM events"))
  .as(EventDto)
  .map((e) => `${e.kind}#${e.id}`)
  .all();
```

---

## Immutable Scoped Clones (`with*`) & Hooks

Every `with*` modifier returns a new immutable `Client` sharing the **same underlying HTTP transport / connection pool** (non-owning `close()` on clones never tears down the root pool):

```ts
const analytics = db
  .withDatabase("analytics")
  .withReadOnly()
  .withTimeout(15_000)
  .withSetting("max_workers", 4)
  .withSettings({ max_query_time: 30 })
  .withCompression(true) // Accept-Encoding: gzip + O(1) streaming gunzip
  .withQueryId("req-42") // X-CoordinatorDB-Query-Id header + ResponseMeta.queryId
  .withHeader("X-Request-Id", "req-42")
  .withRawStrings() // decode String/FixedString as lossless Uint8Array
  .withHook({
    onBeforeRequest: (ev) => console.log("->", ev.method, ev.endpoint, ev.queryId),
    onAfterResponse: (ev) => console.log("<-", ev.httpStatus, ev.queryId, `${ev.durationMs.toFixed(1)}ms`),
    onError: (ev) => console.error("!!", ev.queryId, ev.error),
  });

const payload = await (await analytics.query("SELECT blob FROM files LIMIT 1")).scalar<Uint8Array>();

// Per-request settings & queryId overrides work on query(), exec(), export(), insert(), and batch()
await db.insert("events", [{ id: 1, kind: "click" }], {
  settings: { async_insert: true, wait_for_async_insert: true },
  queryId: "ingest-batch-1",
});

// Non-owning close: closes only the clone without tearing down db's pool
await analytics.close();
```

Available modifiers: `withDatabase(db)`, `withReadOnly(ro = true)`, `withTimeout(ms)`, `withHeaders(headers)`, `withHeader(name, value)`, `withSetting(name, value)`, `withSettings(settings)`, `withCompression(enabled = true)`, `withQueryId(id)`, `withHook(hook)`, `withRawStrings(raw = true)`.

---

## Browsers, Workers, Bun, and Deno

```ts
import { connect, Format } from "@coordinatordb/client/web";

const db = connect({
  addr: "https://db.example.com",
  database: "analytics",
  auth: { username: "analyst", password: "secret" },
  readOnly: true,
});

const ping = await db.ping();
const version = await db.version();
const exp = await db.export("SELECT * FROM events LIMIT 100", Format.JSONLines);
const bytes = await exp.bytes();
```

The `/web` entrypoint contains **zero `node:*` imports**, omits filesystem-only `ExportResult.saveTo()`, and runs on Fetch + Web Streams. In browser/Worker environments, `ping()` probes `GET /` (which returns CORS headers) rather than `GET /ping`.

---

## Streaming Export & Import (23 Formats)

```ts
import * as fs from "node:fs";
import { Decimal, Format } from "@coordinatordb/client";

// Insert row objects, arrays, sync/async generators, or raw formatted streams
await db.insert("events", [
  { id: 1, kind: "signup", amount: Decimal.parse("0.00") },
]);

// Node.js O(1)-memory Parquet file export & import
const exp = await db.export("SELECT * FROM events", Format.Parquet);
await exp.saveTo("/tmp/events.parquet");
await db.insert("events_copy", fs.createReadStream("/tmp/events.parquet"), {
  format: Format.Parquet,
});

// Universal Web WritableStream / ReadableStream
const exp2 = await db.export("SELECT * FROM events", Format.JSONLines);
await exp2.writeTo(myWritableStream);
await db.insert("events", jsonlReadableStream, { format: Format.JSONLines });
```

---

## Sessions, Transactions & Savepoints

```ts
// Scoped stateful session (auto-closes via session_close=1 in finally)
await db.session(
  async (sess) => {
    await sess.useDatabase("analytics");
    await sess.set("max_query_time", 30);
    await sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)");
    await sess.insert("scratch", [[1], [2]]);

    // Nested transaction borrowing this session
    await sess.transaction(async (tx) => {
      await tx.insert("events", [[42, "session_tx", Decimal.parse("5.00")]]);
    });
  },
  { timeoutSec: 60 }
);

// Manual handles when needed
const sess = db.openSession({ timeoutSec: 60 });
const tx = await db.beginTransaction({ readOnly: true });
try {
  const count = await (await tx.query("SELECT count() FROM events")).scalar<bigint>();
  await tx.commit();
} catch (err) {
  await tx.rollback();
  throw err;
} finally {
  await sess.close();
}
```

---

## Typed Error Handling

```ts
import {
  AuthenticationError,
  ClusterFailoverError,
  ConnectionError,
  ConstraintViolationError,
  CoordinatorError,
  ErrorCode,
  PermissionError,
  RateLimitError,
  SqlError,
  TransactionConflictError,
  isErrorCode,
} from "@coordinatordb/client";

try {
  await db.exec("SELECT * FROM missing_table");
} catch (err) {
  if (err instanceof AuthenticationError) {
    // 5007/5008 or HTTP 401
  } else if (err instanceof PermissionError) {
    // 1017 READ_ONLY, 1106 ACCESS_DENIED, or HTTP 403
  } else if (err instanceof TransactionConflictError) {
    // 1110 TRANSACTION_CONFLICT or HTTP 409
  } else if (err instanceof ConstraintViolationError) {
    // 4000..4999 (CHECK, UNIQUE, FOREIGN KEY)
  } else if (err instanceof RateLimitError) {
    // 1091 TOO_MANY_PARTS, 6000..6999, or HTTP 503/504 (err.retryAfterMs parsed from Retry-After)
  } else if (err instanceof ClusterFailoverError) {
    // 5009/5010/5011
  } else if (err instanceof SqlError) {
    // Remaining 1000..1999 SQL errors
  } else if (err instanceof ConnectionError) {
    console.error(`dialFailed=${err.dialFailed} timedOut=${err.timedOut}`);
  } else if (err instanceof CoordinatorError && isErrorCode(err, ErrorCode.InternalError)) {
    console.error(`[${err.code} ${err.errorName}] ${err.serverMessage}`);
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
| `rawStrings` | — | `false` | Decode `String`/`FixedString` columns as lossless `Uint8Array`. |
| `pathPrefix` | `path_prefix` | *(empty)* | Reverse-proxy URL prefix (for example `/coordinatordb`). |
| `clientName` | `client_name` | `coordinatordb-js/<version>` | `User-Agent` recorded in `system.client_connections`. |
| `headers` | `header.<name>` | *(none)* | Extra static HTTP headers sent on every request. |
| `settings` | — | *(none)* | Default CoordinatorDB per-query `SETTINGS` emitted as URL query params (never on `session_close=1`). |
| `compression` | `compression` | `false` | Send `Accept-Encoding: gzip` and transparently gunzip responses (`node:zlib` in Node, `DecompressionStream` in Web). |
| `queryId` | — | *(none)* | Default `X-CoordinatorDB-Query-Id` correlation header value. |
| `failoverCooldownMs` | `failover_cooldown` | `5000` *(multi-host)* / `0` *(single)* | Health-aware endpoint cooldown circuit breaker duration in ms (`0` disables cooldown). |
| `hooks` | — | *(none)* | `ClientHooks` (`onBeforeRequest`, `onAfterResponse`, `onError`). |
| `retry` | — | *(disabled)* | Optional `RetryPolicy` for safe read-only `GET` queries and `ping()` (honors HTTP `Retry-After`). |
| `transport` / `wrapTransport` | — | Node HTTP/1.1 or Fetch | Custom or wrapped `Transport` (`createNodeTransport` / `createFetchTransport`). |

---

## Type Mapping

| CoordinatorDB Type | TypeScript / JavaScript Type |
| --- | --- |
| `Bool` | `boolean` |
| `Int8`, `Int16`, `Int32`, `UInt8`, `UInt16`, `UInt32` | `number` |
| `Int64`, `UInt64` | `bigint` (or `number` via `bigIntUInt64: false`) |
| `Int128`, `UInt128`, `Int256`, `UInt256` | `bigint` |
| `Float16`, `BFloat16`, `Float32`, `Float64` | `number` (preserves `NaN`, `±Infinity`) |
| `Decimal(P, S)` | `Decimal` |
| `String`, `FixedString(N)` | `string` or `Uint8Array` (via `withRawStrings()` or `rawStrings: true`) |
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
