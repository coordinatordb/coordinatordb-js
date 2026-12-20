import { createInvalidConfigError } from "./errors.js";
import type { FormatName } from "./formats.js";
import type { Transport } from "./transport.js";
import { defaultClientName } from "./version.js";

export const DEFAULT_HOST = "127.0.0.1";
export const DEFAULT_HTTP_PORT = 24702;
export const DEFAULT_HTTPS_PORT = 443;
export const DEFAULT_DATABASE = "default";
export const DEFAULT_CONNECT_TIMEOUT_MS = 10_000;
export const DEFAULT_SESSION_TIMEOUT_SEC = 60;

/** HTTP Basic authentication credentials for CoordinatorDB users.xml. */
export interface AuthOptions {
  username: string;
  password: string;
}

/** HTTPS / TLS verification and optional mTLS client certificate options (Node.js transport). */
export interface TLSOptions {
  /** Force HTTPS even when addr omits "https://". */
  enabled?: boolean;
  /** Path to a PEM CA certificate bundle (Node.js only). */
  caFile?: string;
  /** In-memory PEM CA certificate bundle (Node.js only). */
  caPem?: string | Uint8Array;
  /** Path to a PEM client certificate for mTLS (Node.js only). */
  clientCertFile?: string;
  /** Path to a PEM client private key for mTLS (Node.js only). */
  clientKeyFile?: string;
  /** In-memory PEM client certificate for mTLS (Node.js only). */
  clientCertPem?: string | Uint8Array;
  /** In-memory PEM client private key for mTLS (Node.js only). */
  clientKeyPem?: string | Uint8Array;
  /** Skip TLS server certificate verification (local dev only; does not enable HTTPS by itself). */
  insecureSkipVerify?: boolean;
}

/** Automatic retry configuration for safe, idempotent operations (Ping and stateless ReadOnly GET). */
export interface RetryPolicy {
  /** Maximum number of retry attempts after the initial call (0 disables retries). */
  maxRetries: number;
  /** Base delay before the first retry in milliseconds (default 100). */
  initialBackoffMs?: number;
  /** Maximum backoff delay in milliseconds (default 5000). */
  maxBackoffMs?: number;
}

/** Strongly-typed configuration for a CoordinatorDB Client. */
export interface ClientOptions {
  /** Primary server address ("host:port", "host", "http://host:port", or "https://host:port"). */
  addr?: string;
  /** Multiple cluster endpoints for automatic failover (sessions pin to their creating node). */
  addrs?: readonly string[];
  /** Default target database (defaults to "default"). */
  database?: string;
  /** Optional HTTP Basic authentication credentials. */
  auth?: AuthOptions;
  /** Optional HTTPS / TLS and mTLS configuration. */
  tls?: TLSOptions;
  /** TCP dial & TLS handshake timeout in milliseconds (default 10000). */
  connectTimeoutMs?: number;
  /** Default per-query timeout in milliseconds (0 = unlimited). */
  queryTimeoutMs?: number;
  /** Default server-side idle timeout for stateful HTTP sessions in seconds (default 60). */
  sessionTimeoutSec?: number;
  /** Enforce read-only mode via HTTP GET and BEGIN READ ONLY. */
  readOnly?: boolean;
  /** URL path prefix behind an HTTPS reverse proxy (e.g. "/coordinatordb"). */
  pathPrefix?: string;
  /** Custom User-Agent header recorded in system.client_connections. */
  clientName?: string;
  /** Extra HTTP headers sent on every request (e.g. reverse-proxy auth, traceparent). */
  headers?: Readonly<Record<string, string>>;
  /** Optional automatic retry policy for Ping and stateless ReadOnly GET queries. */
  retry?: RetryPolicy;
  /** Maximum idle keep-alive connections (Node.js HTTP Agent, default 64). */
  maxIdleConns?: number;
  /** Maximum concurrent connections per host (Node.js HTTP Agent, default unlimited). */
  maxConnsPerHost?: number;
  /** Custom Fetch implementation (for FetchTransport / web entrypoint). */
  fetch?: typeof globalThis.fetch;
  /** Optional custom Transport replacing the built-in transport. */
  transport?: Transport;
  /** Optional middleware wrapping the constructed Transport (OpenTelemetry, logging, metrics). */
  wrapTransport?: (inner: Transport) => Transport;
}

/** Per-query / per-exec / per-export options. */
export interface QueryOptions {
  /** Override target database for this request. */
  database?: string;
  /** Execute via HTTP GET (true) or HTTP POST (false). */
  readOnly?: boolean;
  /** Named SQL bind parameters sent via HTTP param_<name> ({name:Type}, :name, @name). */
  params?: Readonly<Record<string, unknown>>;
  /** Positional '?' arguments formatted as exact CoordinatorDB SQL literals. */
  args?: readonly unknown[];
  /** Extra HTTP headers for this request. */
  headers?: Readonly<Record<string, string>>;
  /** Per-request timeout in milliseconds. */
  timeoutMs?: number;
  /** Optional AbortSignal for request cancellation. */
  signal?: AbortSignal;
  /** Override output format (rejected on query() unless Format.TSVWithNamesAndTypes). */
  format?: FormatName;
  /** When true, String/FixedString columns decode as lossless Uint8Array instead of UTF-8 string. */
  rawStrings?: boolean;
}

/** Options for streaming Batch inserts. */
export interface BatchOptions {
  /** Override target database for the batch. */
  database?: string;
  /** Auto-flush every N appended rows (0 disables auto-flush). */
  batchSize?: number;
  /** Per-flush timeout in milliseconds. */
  timeoutMs?: number;
  /** Wire format for streaming rows: Format.SQLValues (default) or Format.TSV. */
  format?: typeof import("./formats.js").Format.SQLValues | typeof import("./formats.js").Format.TSV;
  /** Extra HTTP headers for batch INSERT requests. */
  headers?: Readonly<Record<string, string>>;
  /** Optional AbortSignal for cancellation. */
  signal?: AbortSignal;
}

/** Options for opening a stateful server-side HTTP Session. */
export interface SessionOptions {
  /** Explicit session_id (1–128 ASCII chars from [A-Za-z0-9._-]); random UUIDv4 if omitted. */
  id?: string;
  /** Initial target database for the session. */
  database?: string;
  /** Server-side idle timeout in seconds (default from ClientOptions.sessionTimeoutSec). */
  timeoutSec?: number;
  /** Enforce read-only mode in this session. */
  readOnly?: boolean;
  /** Extra HTTP headers sent on every request in this session. */
  headers?: Readonly<Record<string, string>>;
}

/** Supported CoordinatorDB MVCC isolation levels (Snapshot Isolation / Repeatable Read). */
export type TxIsolationLevel = "DEFAULT" | "REPEATABLE READ" | "SNAPSHOT";

/** Options for starting an interactive MVCC Transaction. */
export interface TxOptions {
  /** Override target database for the transaction. */
  database?: string;
  /** Start a read-only MVCC transaction ("BEGIN READ ONLY"). */
  readOnly?: boolean;
  /**
   * Requested transaction isolation level. CoordinatorDB implements MVCC Snapshot
   * Isolation ("REPEATABLE READ" / "SNAPSHOT" / "DEFAULT"); unsupported levels
   * such as "SERIALIZABLE" are rejected explicitly instead of silently downgraded.
   */
  isolation?: TxIsolationLevel | (string & {});
  /** Override server-side idle session timeout in seconds. */
  sessionTimeoutSec?: number;
  /** Default per-statement timeout in milliseconds inside the transaction. */
  timeoutMs?: number;
  /** Extra HTTP headers sent on all requests in the transaction. */
  headers?: Readonly<Record<string, string>>;
  /** Optional AbortSignal for BEGIN/COMMIT/ROLLBACK. */
  signal?: AbortSignal;
  /** Automatically retry the entire tx() callback from BEGIN on ErrCodeTransactionConflict (1110). */
  maxRetries?: number;
  /** Initial backoff delay in ms for transaction conflict retries (default 50). */
  retryInitialBackoffMs?: number;
  /** Max backoff delay in ms for transaction conflict retries (default 2000). */
  retryMaxBackoffMs?: number;
}

export interface EndpointConfig {
  readonly scheme: "http" | "https";
  readonly host: string;
  readonly port: number;
  readonly pathPrefix: string;
  readonly baseURL: string;
}

export interface NormalizedConfig {
  readonly scheme: "http" | "https";
  readonly host: string;
  readonly port: number;
  readonly endpoints: readonly EndpointConfig[];
  readonly database: string;
  readonly username: string;
  readonly password: string;
  readonly tls?: TLSOptions;
  readonly connectTimeoutMs: number;
  readonly queryTimeoutMs: number;
  readonly sessionTimeoutSec: number;
  readonly readOnly: boolean;
  readonly pathPrefix: string;
  readonly clientName: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly maxIdleConns: number;
  readonly maxConnsPerHost: number;
  readonly fetchImpl?: typeof globalThis.fetch;
}

/** Formats a host (bracketing bare IPv6 addresses) and port into a URL origin. */
export function formatHostPort(host: string, port: number): string {
  const h = host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
  return `${h}:${port}`;
}

function makeEndpoint(
  scheme: "http" | "https",
  host: string,
  port: number,
  pathPrefix: string
): EndpointConfig {
  const cleanHost = host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
  const baseURL = `${scheme}://${formatHostPort(cleanHost, port)}${pathPrefix}`;
  return { scheme, host: cleanHost, port, pathPrefix, baseURL };
}

export function normalizePathPrefix(raw: string | undefined): string {
  const trimmed = (raw ?? "").trim();
  if (!trimmed || trimmed === "/") {
    return "";
  }
  const withLead = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  return withLead.replace(/\/+$/, "");
}

function splitHostPortDefault(raw: string): { host: string; port: number } {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw createInvalidConfigError("empty host");
  }
  if (trimmed.startsWith("[")) {
    const close = trimmed.indexOf("]");
    if (close < 0) {
      throw createInvalidConfigError(`invalid IPv6 host ${JSON.stringify(raw)}`);
    }
    const host = trimmed.slice(1, close);
    const rest = trimmed.slice(close + 1);
    if (!rest) {
      return { host, port: 0 };
    }
    if (!rest.startsWith(":")) {
      throw createInvalidConfigError(`invalid host:port ${JSON.stringify(raw)}`);
    }
    const port = parsePort(rest.slice(1));
    return { host, port };
  }
  const firstColon = trimmed.indexOf(":");
  const lastColon = trimmed.lastIndexOf(":");
  if (firstColon >= 0 && firstColon === lastColon) {
    const host = trimmed.slice(0, firstColon);
    const port = parsePort(trimmed.slice(firstColon + 1));
    return { host, port };
  }
  return { host: trimmed, port: 0 };
}

function parsePort(raw: string): number {
  if (!/^\d+$/.test(raw)) {
    throw createInvalidConfigError(`invalid port ${JSON.stringify(raw)}`);
  }
  const port = Number.parseInt(raw, 10);
  if (port <= 0 || port > 65535) {
    throw createInvalidConfigError(`port out of range (1..65535): ${port}`);
  }
  return port;
}

function parseEndpointAddr(
  addr: string,
  forceHTTPS: boolean,
  overridePathPrefix?: string
): { endpoint: EndpointConfig; username: string; password: string } {
  let scheme: "http" | "https" = "http";
  let host = "";
  let port = 0;
  let pathPrefix = "";
  let username = "";
  let password = "";

  if (addr.includes("://")) {
    let u: URL;
    try {
      // Node/WHATWG URL rejects custom schemes with host/port parsing nuances; normalize scheme for parsing.
      const sep = addr.indexOf("://");
      const rawScheme = addr.slice(0, sep).toLowerCase();
      if (rawScheme === "http" || rawScheme === "coordinatordb" || rawScheme === "coordinatordb+http") {
        scheme = "http";
      } else if (rawScheme === "https" || rawScheme === "coordinatordb+https") {
        scheme = "https";
      } else {
        throw createInvalidConfigError(`unsupported Addr scheme ${JSON.stringify(addr.slice(0, sep))}`);
      }
      u = new URL(`${scheme}://${addr.slice(sep + 3)}`);
    } catch (err) {
      if (err instanceof Error && err.name === "CoordinatorClientError") {
        throw err;
      }
      throw createInvalidConfigError(`invalid Addr ${JSON.stringify(addr)}`);
    }
    host = u.hostname;
    if (u.port) {
      port = parsePort(u.port);
    }
    if (u.username) {
      username = decodeURIComponent(u.username);
    }
    if (u.password) {
      password = decodeURIComponent(u.password);
    }
    if (u.pathname && u.pathname !== "/") {
      pathPrefix = u.pathname;
    }
  } else {
    const parsed = splitHostPortDefault(addr);
    host = parsed.host;
    port = parsed.port;
  }

  if (forceHTTPS) {
    scheme = "https";
  }
  if (!host) {
    host = DEFAULT_HOST;
  }
  if (port === 0) {
    port = scheme === "https" ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT;
  }
  if (overridePathPrefix !== undefined && overridePathPrefix !== "") {
    pathPrefix = overridePathPrefix;
  }
  pathPrefix = normalizePathPrefix(pathPrefix);

  return {
    endpoint: makeEndpoint(scheme, host, port, pathPrefix),
    username,
    password,
  };
}

/** Validates and normalizes ClientOptions into an immutable NormalizedConfig. */
export function normalizeOptions(opts: ClientOptions = {}): NormalizedConfig {
  const rawAddrs: string[] = [];
  if (opts.addr && opts.addr.trim()) {
    rawAddrs.push(opts.addr.trim());
  }
  if (opts.addrs) {
    for (const a of opts.addrs) {
      const trimmed = a.trim();
      if (trimmed && !rawAddrs.includes(trimmed)) {
        rawAddrs.push(trimmed);
      }
    }
  }
  if (rawAddrs.length === 0) {
    rawAddrs.push(`${DEFAULT_HOST}:${DEFAULT_HTTP_PORT}`);
  }

  const tls = opts.tls;
  const forceHTTPS = Boolean(
    tls &&
      (tls.enabled ||
        tls.caFile ||
        tls.caPem ||
        tls.clientCertFile ||
        tls.clientCertPem ||
        tls.clientKeyFile ||
        tls.clientKeyPem)
  );

  if (tls) {
    const hasCertFile = Boolean(tls.clientCertFile);
    const hasKeyFile = Boolean(tls.clientKeyFile);
    if (hasCertFile !== hasKeyFile) {
      throw createInvalidConfigError("TLS clientCertFile and clientKeyFile must both be set");
    }
    const hasCertPem = Boolean(tls.clientCertPem);
    const hasKeyPem = Boolean(tls.clientKeyPem);
    if (hasCertPem !== hasKeyPem) {
      throw createInvalidConfigError("TLS clientCertPem and clientKeyPem must both be set");
    }
  }

  let username = opts.auth?.username ?? "";
  let password = opts.auth?.password ?? "";
  const endpoints: EndpointConfig[] = [];
  for (const addr of rawAddrs) {
    const parsed = parseEndpointAddr(addr, forceHTTPS, opts.pathPrefix);
    if (!username && parsed.username) username = parsed.username;
    if (!password && parsed.password) password = parsed.password;
    endpoints.push(parsed.endpoint);
  }
  const primary = endpoints[0];

  const database = (opts.database ?? "").trim() || DEFAULT_DATABASE;
  const connectTimeoutMs =
    opts.connectTimeoutMs === undefined || opts.connectTimeoutMs === 0
      ? DEFAULT_CONNECT_TIMEOUT_MS
      : opts.connectTimeoutMs < 0
        ? 0
        : opts.connectTimeoutMs;
  const queryTimeoutMs = opts.queryTimeoutMs ?? 0;
  if (queryTimeoutMs < 0) {
    throw createInvalidConfigError("queryTimeoutMs must be >= 0");
  }
  const sessionTimeoutSec = opts.sessionTimeoutSec ?? DEFAULT_SESSION_TIMEOUT_SEC;
  if (sessionTimeoutSec < 1 || !Number.isFinite(sessionTimeoutSec)) {
    throw createInvalidConfigError(`sessionTimeoutSec must be >= 1 (got ${sessionTimeoutSec})`);
  }

  const clientName = (opts.clientName ?? "").trim() || defaultClientName();
  const headers: Record<string, string> = {};
  if (opts.headers) {
    for (const [k, v] of Object.entries(opts.headers)) {
      headers[k] = v;
    }
  }

  return {
    scheme: primary.scheme,
    host: primary.host,
    port: primary.port,
    endpoints,
    database,
    username,
    password,
    tls: tls ? { ...tls } : undefined,
    connectTimeoutMs,
    queryTimeoutMs,
    sessionTimeoutSec: Math.floor(sessionTimeoutSec),
    readOnly: Boolean(opts.readOnly),
    pathPrefix: primary.pathPrefix,
    clientName,
    headers,
    maxIdleConns: opts.maxIdleConns && opts.maxIdleConns > 0 ? opts.maxIdleConns : 64,
    maxConnsPerHost: opts.maxConnsPerHost && opts.maxConnsPerHost > 0 ? opts.maxConnsPerHost : 0,
    fetchImpl: opts.fetch,
  };
}

/**
 * Parses a canonical CoordinatorDB DSN URL (single-node or multi-host cluster)
 * into strongly-typed ClientOptions matching spec/CLIENT_CONTRACT.md.
 */
export function parseDSN(dsn: string): ClientOptions {
  const trimmed = dsn.trim();
  if (!trimmed) {
    throw createInvalidConfigError("empty DSN");
  }
  const withScheme = trimmed.includes("://") ? trimmed : `coordinatordb://${trimmed}`;
  const sep = withScheme.indexOf("://");
  const rawScheme = withScheme.slice(0, sep).toLowerCase();

  let useHTTPS = false;
  if (rawScheme === "coordinatordb" || rawScheme === "http" || rawScheme === "coordinatordb+http") {
    useHTTPS = false;
  } else if (rawScheme === "https" || rawScheme === "coordinatordb+https") {
    useHTTPS = true;
  } else {
    throw createInvalidConfigError(`unsupported DSN scheme ${JSON.stringify(withScheme.slice(0, sep))}`);
  }

  const { singleURL, extraHosts } = extractMultiHostDSN(
    `${useHTTPS ? "https" : "http"}://${withScheme.slice(sep + 3)}`
  );

  let u: URL;
  try {
    u = new URL(singleURL);
  } catch {
    throw createInvalidConfigError(`invalid DSN ${JSON.stringify(dsn)}`);
  }

  // Validate explicit port range if present in raw authority (URL() rejects invalid ports or strips default ports).
  const rawAuthorityPort = extractRawPrimaryPort(singleURL);
  let port = 0;
  if (rawAuthorityPort !== undefined) {
    port = parsePort(rawAuthorityPort);
  } else if (u.port) {
    port = parsePort(u.port);
  }

  const host = u.hostname || DEFAULT_HOST;
  const opts: ClientOptions = {
    database: DEFAULT_DATABASE,
    sessionTimeoutSec: DEFAULT_SESSION_TIMEOUT_SEC,
  };

  let username = u.username ? decodeURIComponent(u.username) : "";
  let password = u.password ? decodeURIComponent(u.password) : "";

  const trimmedPath = u.pathname.replace(/^\/+|\/+$/g, "");
  if (trimmedPath) {
    if (trimmedPath.includes("/")) {
      throw createInvalidConfigError(
        `database path must be a single segment, got ${JSON.stringify(u.pathname)} (use path_prefix for reverse-proxy prefixes)`
      );
    }
    opts.database = decodeURIComponent(trimmedPath);
  }

  const tlsOpts: TLSOptions = { enabled: useHTTPS };
  let tlsTouched = useHTTPS;
  let sslExplicit: boolean | undefined;
  const dsnHeaders: Record<string, string> = {};
  const dsnHeaderLowerKeys = new Map<string, string>();
  let hasHeaders = false;

  // Apply aliases before canonical snake_case keys so canonical parameters
  // deterministically take precedence regardless of query string order.
  const entries = Array.from(u.searchParams.entries());
  const orderedEntries = [
    ...entries.filter(([k]) => !CANONICAL_DSN_KEYS.has(k.toLowerCase())),
    ...entries.filter(([k]) => CANONICAL_DSN_KEYS.has(k.toLowerCase())),
  ];

  for (const [rawKey, val] of orderedEntries) {
    const lowerKey = rawKey.toLowerCase();
    if (lowerKey.startsWith("header.")) {
      const headerName = rawKey.slice("header.".length).trim();
      if (!headerName) {
        throw createInvalidConfigError(`empty header name in DSN parameter ${JSON.stringify(rawKey)}`);
      }
      if (!HTTP_HEADER_NAME_RE.test(headerName) || /[\r\n]/.test(val)) {
        throw createInvalidConfigError(`invalid HTTP header ${JSON.stringify(rawKey)} in DSN`);
      }
      const lowerHeader = headerName.toLowerCase();
      const prev = dsnHeaderLowerKeys.get(lowerHeader);
      if (prev !== undefined && prev !== headerName) {
        delete dsnHeaders[prev];
      }
      dsnHeaderLowerKeys.set(lowerHeader, headerName);
      dsnHeaders[headerName] = val;
      hasHeaders = true;
      continue;
    }

    switch (lowerKey) {
      case "user":
      case "username":
        username = val;
        break;
      case "password":
        password = val;
        break;
      case "database":
      case "db":
        opts.database = val;
        break;
      case "ssl":
      case "tls": {
        const b = parseBoolOption(rawKey, val);
        if (useHTTPS && !b) {
          throw createInvalidConfigError(`conflicting HTTPS scheme with ${rawKey}=false`);
        }
        sslExplicit = b;
        tlsOpts.enabled = b;
        tlsTouched = tlsTouched || b;
        break;
      }
      case "sslca":
      case "tls_ca":
      case "ssl_ca":
        tlsOpts.caFile = val;
        if (val) {
          tlsTouched = true;
        }
        break;
      case "sslcert":
      case "tls_cert":
      case "ssl_cert":
        tlsOpts.clientCertFile = val;
        if (val) {
          tlsTouched = true;
        }
        break;
      case "sslkey":
      case "tls_key":
      case "ssl_key":
        tlsOpts.clientKeyFile = val;
        if (val) {
          tlsTouched = true;
        }
        break;
      case "sslverify":
      case "ssl_verify": {
        const b = parseBoolOption(rawKey, val);
        tlsOpts.insecureSkipVerify = !b;
        tlsTouched = true;
        break;
      }
      case "connecttimeout":
      case "connect_timeout":
        opts.connectTimeoutMs = parseDurationMsOption(rawKey, val);
        break;
      case "querytimeout":
      case "query_timeout":
      case "sockettimeout":
      case "socket_timeout":
        opts.queryTimeoutMs = parseDurationMsOption(rawKey, val);
        break;
      case "sessiontimeout":
      case "session_timeout":
        opts.sessionTimeoutSec = parseSessionTimeoutSecOption(rawKey, val);
        break;
      case "readonly":
      case "read_only":
        opts.readOnly = parseBoolOption(rawKey, val);
        break;
      case "pathprefix":
      case "path_prefix":
        opts.pathPrefix = val;
        break;
      case "clientname":
      case "client_name":
        opts.clientName = val;
        break;
      default:
        throw createInvalidConfigError(`unknown DSN parameter ${JSON.stringify(rawKey)}`);
    }
  }

  const hasCertMaterial = Boolean(tlsOpts.caFile || tlsOpts.clientCertFile || tlsOpts.clientKeyFile);
  if (hasCertMaterial) {
    if (sslExplicit === false) {
      throw createInvalidConfigError(
        "conflicting DSN options: ssl=false cannot be combined with ssl_ca/ssl_cert/ssl_key"
      );
    }
    tlsOpts.enabled = true;
  }

  if (username || password) {
    opts.auth = { username, password };
  }
  if (tlsTouched) {
    opts.tls = tlsOpts;
  }
  if (hasHeaders) {
    opts.headers = dsnHeaders;
  }

  const effectiveHTTPS = Boolean(tlsOpts.enabled);
  const addrScheme = effectiveHTTPS ? "https" : "http";
  if (port === 0) {
    port = effectiveHTTPS ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT;
  }
  opts.addr = `${addrScheme}://${formatHostPort(host, port)}`;

  if (extraHosts.length > 0) {
    const allAddrs: string[] = [opts.addr];
    for (const rawHost of extraHosts) {
      const parsed = splitHostPortDefault(rawHost);
      const p = parsed.port || (effectiveHTTPS ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT);
      allAddrs.push(`${addrScheme}://${formatHostPort(parsed.host, p)}`);
    }
    opts.addrs = allAddrs;
  }

  // Validate full normalized options eagerly.
  normalizeOptions(opts);
  return opts;
}

function extractMultiHostDSN(raw: string): { singleURL: string; extraHosts: string[] } {
  const sep = raw.indexOf("://");
  if (sep < 0) return { singleURL: raw, extraHosts: [] };
  const authStart = sep + 3;
  let authEnd = raw.length;
  for (let i = authStart; i < raw.length; i++) {
    const c = raw[i];
    if (c === "/" || c === "?" || c === "#") {
      authEnd = i;
      break;
    }
  }
  const authority = raw.slice(authStart, authEnd);
  const at = authority.lastIndexOf("@");
  const userPart = at >= 0 ? authority.slice(0, at + 1) : "";
  const hostPart = at >= 0 ? authority.slice(at + 1) : authority;
  if (!hostPart.includes(",")) {
    return { singleURL: raw, extraHosts: [] };
  }
  const hosts = splitHostList(hostPart);
  if (hosts.length < 2) {
    return { singleURL: raw, extraHosts: [] };
  }
  for (const h of hosts) {
    if (!h) {
      throw createInvalidConfigError(`empty host in multi-host DSN ${JSON.stringify(raw)}`);
    }
  }
  const singleURL = `${raw.slice(0, authStart)}${userPart}${hosts[0]}${raw.slice(authEnd)}`;
  return { singleURL, extraHosts: hosts.slice(1) };
}

function extractRawPrimaryPort(urlStr: string): string | undefined {
  const sep = urlStr.indexOf("://");
  if (sep < 0) return undefined;
  const authStart = sep + 3;
  let authEnd = urlStr.length;
  for (let i = authStart; i < urlStr.length; i++) {
    const c = urlStr[i];
    if (c === "/" || c === "?" || c === "#") {
      authEnd = i;
      break;
    }
  }
  const authority = urlStr.slice(authStart, authEnd);
  const at = authority.lastIndexOf("@");
  const hostPart = at >= 0 ? authority.slice(at + 1) : authority;
  if (hostPart.startsWith("[")) {
    const close = hostPart.indexOf("]");
    if (close >= 0 && hostPart[close + 1] === ":") {
      return hostPart.slice(close + 2);
    }
    return undefined;
  }
  const colon = hostPart.indexOf(":");
  if (colon >= 0 && colon === hostPart.lastIndexOf(":")) {
    return hostPart.slice(colon + 1);
  }
  return undefined;
}

function splitHostList(s: string): string[] {
  const out: string[] = [];
  let inBrackets = false;
  let start = 0;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (c === "[") inBrackets = true;
    else if (c === "]") inBrackets = false;
    else if (c === "," && !inBrackets) {
      out.push(s.slice(start, i).trim());
      start = i + 1;
    }
  }
  out.push(s.slice(start).trim());
  return out;
}

function parseBoolOption(key: string, val: string): boolean {
  switch (val.trim().toLowerCase()) {
    case "1":
    case "true":
    case "yes":
    case "on":
      return true;
    case "0":
    case "false":
    case "no":
    case "off":
      return false;
    default:
      throw createInvalidConfigError(`invalid boolean for ${JSON.stringify(key)}: ${JSON.stringify(val)}`);
  }
}

function parseDurationMsOption(key: string, val: string): number {
  const trimmed = val.trim();
  if (!trimmed) return 0;
  if (/^-?\d+$/.test(trimmed)) {
    const ms = Number.parseInt(trimmed, 10);
    if (ms < 0) {
      throw createInvalidConfigError(`${JSON.stringify(key)} must be >= 0`);
    }
    return ms;
  }
  const ms = parseHumanDurationMs(trimmed);
  if (ms === null || ms < 0) {
    throw createInvalidConfigError(`invalid duration for ${JSON.stringify(key)}: ${JSON.stringify(val)}`);
  }
  return ms;
}

function parseSessionTimeoutSecOption(key: string, val: string): number {
  const trimmed = val.trim();
  if (!trimmed) return DEFAULT_SESSION_TIMEOUT_SEC;
  if (/^-?\d+$/.test(trimmed)) {
    const sec = Number.parseInt(trimmed, 10);
    if (sec <= 0) {
      throw createInvalidConfigError(`${JSON.stringify(key)} must be > 0`);
    }
    return sec;
  }
  const ms = parseHumanDurationMs(trimmed);
  if (ms === null || ms < 1000) {
    throw createInvalidConfigError(
      `invalid session timeout for ${JSON.stringify(key)}: ${JSON.stringify(val)} (must be >= 1s)`
    );
  }
  return Math.floor(ms / 1000);
}

const CANONICAL_DSN_KEYS = new Set([
  "user",
  "password",
  "database",
  "ssl",
  "ssl_ca",
  "ssl_cert",
  "ssl_key",
  "ssl_verify",
  "connect_timeout",
  "query_timeout",
  "session_timeout",
  "read_only",
  "path_prefix",
  "client_name",
]);

const HTTP_HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

const DURATION_TOKEN_RE = /(\d+(?:\.\d+)?)(ms|s|m|h)/gi;

function parseHumanDurationMs(input: string): number | null {
  let total = 0;
  let matchedLen = 0;
  DURATION_TOKEN_RE.lastIndex = 0;
  let m: RegExpExecArray | null;
  while ((m = DURATION_TOKEN_RE.exec(input)) !== null) {
    if (m.index !== matchedLen) return null;
    matchedLen += m[0].length;
    const num = Number.parseFloat(m[1]);
    switch (m[2].toLowerCase()) {
      case "ms":
        total += num;
        break;
      case "s":
        total += num * 1000;
        break;
      case "m":
        total += num * 60_000;
        break;
      case "h":
        total += num * 3_600_000;
        break;
    }
  }
  return matchedLen === input.length && matchedLen > 0 ? Math.round(total) : null;
}
