import { CoordinatorError } from "./errors.js";
import type { RetryPolicy } from "./options.js";
import {
  isAbortError,
  nowMs,
  type ExecuteRequest,
  type ExecuteResponse,
  type InsertRequest,
  type InsertResponse,
  type PingOptions,
  type PingResult,
  type Transport,
} from "./transport.js";

/** Wraps inner Transport with exponential-backoff + full-jitter + Retry-After retries for safe operations. */
export function createRetryTransport(inner: Transport, policy: RetryPolicy): Transport {
  if (!policy || policy.maxRetries <= 0) {
    return inner;
  }
  const initialMs = policy.initialBackoffMs && policy.initialBackoffMs > 0 ? policy.initialBackoffMs : 100;
  const maxMs = Math.max(
    initialMs,
    policy.maxBackoffMs && policy.maxBackoffMs > 0 ? policy.maxBackoffMs : 5000
  );
  return new RetryTransport(inner, policy.maxRetries, initialMs, maxMs);
}

class RetryTransport implements Transport {
  constructor(
    private readonly inner: Transport,
    private readonly maxRetries: number,
    private readonly initialBackoffMs: number,
    private readonly maxBackoffMs: number
  ) {}

  async ping(signal?: AbortSignal, opts?: PingOptions): Promise<PingResult> {
    const deadline = opts?.timeoutMs && opts.timeoutMs > 0 ? nowMs() + opts.timeoutMs : undefined;
    let lastErr: unknown;
    for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
      if (attempt > 0) {
        const delayMs = computeRetryDelayMs(
          attempt,
          this.initialBackoffMs,
          this.maxBackoffMs,
          lastErr
        );
        if (deadline !== undefined) {
          const remaining = deadline - nowMs();
          if (remaining <= 0 || delayMs >= remaining) {
            throw lastErr;
          }
        }
        await sleepDelay(delayMs, signal);
      }
      try {
        return await this.inner.ping(signal, opts);
      } catch (err) {
        lastErr = err;
        if (!isRetryableTransportError(err, signal) || attempt === this.maxRetries) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  async execute(req: ExecuteRequest): Promise<ExecuteResponse> {
    // Only retry stateless ReadOnly GET queries (never mutating POST or stateful sessions).
    if (!req.readOnly || req.session) {
      return this.inner.execute(req);
    }
    const deadline = req.timeoutMs && req.timeoutMs > 0 ? nowMs() + req.timeoutMs : undefined;
    let lastErr: unknown;
    for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
      if (attempt > 0) {
        const delayMs = computeRetryDelayMs(
          attempt,
          this.initialBackoffMs,
          this.maxBackoffMs,
          lastErr
        );
        if (deadline !== undefined) {
          const remaining = deadline - nowMs();
          if (remaining <= 0 || delayMs >= remaining) {
            throw lastErr;
          }
        }
        await sleepDelay(delayMs, req.signal);
      }
      try {
        return await this.inner.execute(req);
      } catch (err) {
        lastErr = err;
        if (!isRetryableTransportError(err, req.signal) || attempt === this.maxRetries) {
          throw err;
        }
      }
    }
    throw lastErr;
  }

  insert(req: InsertRequest): Promise<InsertResponse> {
    // Streaming INSERT bodies cannot be rewound safely.
    return this.inner.insert(req);
  }

  closeSession(
    sessionID: string,
    signal?: AbortSignal,
    headers?: Readonly<Record<string, string>>
  ): Promise<void> {
    return this.inner.closeSession(sessionID, signal, headers);
  }

  close(): Promise<void> {
    return this.inner.close();
  }
}

export function isRetryableTransportError(err: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted || isAbortError(err)) return false;
  if (err instanceof CoordinatorError) {
    return err.isRetryable();
  }
  return err instanceof Error;
}

/**
 * Computes the next retry delay in ms, honoring CoordinatorError.retryAfterMs
 * when present (bounded by maxMs) and falling back to exponential backoff with jitter.
 */
export function computeRetryDelayMs(
  attempt: number,
  initialMs: number,
  maxMs: number,
  err?: unknown
): number {
  if (err instanceof CoordinatorError && err.retryAfterMs !== undefined) {
    const clamped = Math.max(0, err.retryAfterMs);
    return maxMs > 0 ? Math.min(clamped, maxMs) : clamped;
  }
  let delay = initialMs;
  for (let i = 1; i < attempt && delay < maxMs; i++) {
    delay = Math.min(maxMs, delay * 2);
  }
  const half = delay / 2;
  return Math.round(half + Math.random() * half);
}

/** Sleeps for delayMs milliseconds, aborting immediately if AbortSignal fires. */
export function sleepDelay(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
  }
  if (delayMs <= 0) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, delayMs);
    if (typeof (timer as { unref?: () => void }).unref === "function") {
      (timer as { unref: () => void }).unref();
    }
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/** Sleeps with exponential backoff and jitter in [delay/2, delay], honoring AbortSignal. */
export function sleepBackoff(
  attempt: number,
  initialMs: number,
  maxMs: number,
  signal?: AbortSignal,
  err?: unknown
): Promise<void> {
  const delayMs = computeRetryDelayMs(attempt, initialMs, maxMs, err);
  return sleepDelay(delayMs, signal);
}
