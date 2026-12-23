/**
 * Context passed to {@link ClientHooks.onBeforeRequest} before dispatching an HTTP request.
 *
 * @example
 * ```ts
 * const hooked = db.withHook({
 *   onBeforeRequest: (ev) => console.log("->", ev.method, ev.endpoint, ev.queryId),
 * });
 * ```
 */
export interface BeforeRequestEvent {
  readonly method: "GET" | "POST";
  readonly endpoint: string;
  readonly path: string;
  readonly database: string;
  readonly sql?: string;
  readonly readOnly: boolean;
  readonly sessionId?: string;
  /** Resolved `X-CoordinatorDB-Query-Id` correlation ID, when configured. */
  readonly queryId?: string;
  /** Sanitized request headers (`Authorization` is redacted). */
  readonly headers: Readonly<Record<string, string>>;
}

/**
 * Context passed to {@link ClientHooks.onAfterResponse} when an HTTP response succeeds.
 *
 * @example
 * ```ts
 * const hooked = db.withHook({
 *   onAfterResponse: (ev) => console.log("<-", ev.httpStatus, `${ev.durationMs.toFixed(1)}ms`),
 * });
 * ```
 */
export interface AfterResponseEvent extends BeforeRequestEvent {
  readonly httpStatus: number;
  readonly durationMs: number;
  readonly inTransaction?: boolean;
}

/**
 * Context passed to {@link ClientHooks.onError} when a request fails with a
 * server or transport error.
 *
 * @example
 * ```ts
 * const hooked = db.withHook({
 *   onError: (ev) => console.error("!!", ev.endpoint, ev.httpStatus, ev.error),
 * });
 * ```
 */
export interface ErrorEvent extends BeforeRequestEvent {
  readonly error: unknown;
  readonly httpStatus: number;
  readonly durationMs: number;
}

/**
 * Pluggable lifecycle observability hooks attached via `ClientOptions.hooks` or
 * `client.withHook()`. Hook exceptions are caught so observability code never
 * breaks query execution or session cleanup.
 *
 * @example
 * ```ts
 * const observed = db.withHook({
 *   onBeforeRequest: (ev) => console.log("->", ev.method, ev.queryId),
 *   onAfterResponse: (ev) => console.log("<-", ev.httpStatus, `${ev.durationMs}ms`),
 *   onError: (ev) => console.error("!!", ev.queryId, ev.error),
 * });
 * ```
 */
export interface ClientHooks {
  /** Invoked before an HTTP request is dispatched. */
  onBeforeRequest?(event: BeforeRequestEvent): void | Promise<void>;
  /** Invoked after a successful HTTP response header is received. */
  onAfterResponse?(event: AfterResponseEvent): void | Promise<void>;
  /** Invoked when a request fails with a server or connection error. */
  onError?(event: ErrorEvent): void | Promise<void>;
}

/** Returns a shallow header copy with sensitive credentials (Authorization) redacted. */
export function sanitizeHeadersForHook(
  headers?: Readonly<Record<string, string>>
): Readonly<Record<string, string>> {
  if (!headers) return {};
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) {
    if (k.toLowerCase() === "authorization") {
      out[k] = "[REDACTED]";
    } else {
      out[k] = v;
    }
  }
  return out;
}

export async function runBeforeRequestHooks(
  hooks: readonly ClientHooks[],
  event: BeforeRequestEvent
): Promise<void> {
  for (const hook of hooks) {
    if (hook.onBeforeRequest) {
      try {
        await hook.onBeforeRequest(event);
      } catch {
        // Hooks must never break request execution or cleanup guarantees.
      }
    }
  }
}

export async function runAfterResponseHooks(
  hooks: readonly ClientHooks[],
  event: AfterResponseEvent
): Promise<void> {
  for (const hook of hooks) {
    if (hook.onAfterResponse) {
      try {
        await hook.onAfterResponse(event);
      } catch {
        // Hooks must never break request execution or cleanup guarantees.
      }
    }
  }
}

export async function runErrorHooks(
  hooks: readonly ClientHooks[],
  event: ErrorEvent
): Promise<void> {
  for (const hook of hooks) {
    if (hook.onError) {
      try {
        await hook.onError(event);
      } catch {
        // Hooks must never mask the underlying error or break cleanup/rollback guarantees.
      }
    }
  }
}
