# Changelog

All notable changes to `@coordinatordb/client` (`coordinatordb-js`) are documented in this file.

## [0.1.0] - 2026-12-20

### Added

- **Zero-dependency TypeScript & JavaScript client (`@coordinatordb/client`):**
  - Dual ESM + CJS builds with full TypeScript declarations and dual entrypoints: Node.js 18+ (`@coordinatordb/client`, `node:http`/`node:https` with keep-alive, custom CA, and mTLS) and Web/Edge/Bun/Deno (`@coordinatordb/client/web`, pure Web Fetch + Web Streams with zero `node:*` imports).
  - Full conformance to the shared CoordinatorDB Client Contract (`error_codes.json` 145/145, `formats.json` 22/22, `conformance.json` DSN/SQL/TSV/error vectors).
  - O(1)-memory streaming `Rows<T>` (`AsyncIterable<T>`, `Symbol.asyncDispose`, keep-alive tail draining, `header=present` validation, lossless binary `Uint8Array` via `rawStrings: true`).
  - O(1)-memory streaming `Batch` over Web `TransformStream` (`Format.SQLValues` default & `Format.TSV`, `batchSize` auto-flush, `append`, `appendObject`, `flush`, `send`, `abort`).
  - Streaming `exportStream` / `exportBytes` / `insertStream` across all 22 CoordinatorDB formats (Parquet, Arrow, JSONLines, CSV, XLSX, etc.).
  - Stateful HTTP `Session` (`session_id`, `session_timeout`, `session_check`, `session_close`, `X-CoordinatorDB-In-Transaction`, active stream guard `SESSION_BUSY`) and interactive MVCC `Tx` (`beginTx`, `tx`, read-your-own-writes, `savepoint`/`rollbackTo`/`releaseSavepoint`, `BEGIN READ ONLY`, `maxRetries` on `TRANSACTION_CONFLICT`).
  - Multi-endpoint cluster failover (`addrs` / comma-separated cluster DSN) with sticky stateful session pinning, opt-in `RetryPolicy`, `wrapTransport` middleware, custom proxy `headers`, and disabled HTTP redirects.
  - Exact custom types: `Decimal` (including `Decimal(38, 10)`), `CoordinatorDate`, `UUID`, `bigint` (`Int64`–`UInt256`), timezone-aware `Date`, `Array`, `Map`, `Tuple`, `JSON`, and `NaN`/`±Infinity`.
