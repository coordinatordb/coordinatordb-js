/** Context passed to ClientHooks.onBeforeRequest before dispatching an HTTP request. */
export interface BeforeRequestEvent {
  readonly method: "GET" | "POST";
  readonly endpoint: string;
  readonly path: string;
  readonly database: string;
  readonly sql?: string;
  readonly readOnly: boolean;
  readonly sessionId?: string;
  /** Sanitized request headers (Authorization is redacted). */
  readonly headers: Readonly<Record<string, string>>;
}

/** Context passed to ClientHooks.onAfterResponse when an HTTP response succeeds. */
export interface AfterResponseEvent extends BeforeRequestEvent {
  readonly httpStatus: number;
  readonly durationMs: number;
  readonly inTransaction?: boolean;
}

/** Context passed to ClientHooks.onError when a request fails with a server or transport error. */
export interface ErrorEvent extends BeforeRequestEvent {
  readonly error: unknown;
  readonly httpStatus: number;
  readonly durationMs: number;
}

/** Pluggable lifecycle observability hooks attached via ClientOptions.hooks or client.withHook(). */
export interface ClientHooks {
  onBeforeRequest?(event: BeforeRequestEvent): void | Promise<void>;
  onAfterResponse?(event: AfterResponseEvent): void | Promise<void>;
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
