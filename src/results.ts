import { createClosedError } from "./errors.js";
import type { FormatName } from "./formats.js";

/** Transport and execution metadata attached to every CoordinatorDB result object. */
export interface ResponseMeta {
  /** Base URL of the responding CoordinatorDB node (e.g. "http://127.0.0.1:24702"). */
  readonly endpoint: string;
  /** End-to-end elapsed request/execution duration in milliseconds. */
  readonly durationMs: number;
  /** HTTP status code returned by the server (e.g. 200). */
  readonly httpStatus: number;
  /** Server's X-CoordinatorDB-In-Transaction flag inside sessions; undefined for stateless requests. */
  readonly inTransaction?: boolean;
}

/** Optional Node-only filesystem adapter injected exclusively by the Node.js entrypoint. */
export interface FileSystemAdapter {
  createReadStream(filePath: string): ReadableStream<Uint8Array>;
  createWriteStream(filePath: string): WritableStream<Uint8Array>;
}

/** Result returned by exec() and DDL/control statements. */
export class ExecResult {
  readonly endpoint: string;
  readonly durationMs: number;
  readonly httpStatus: number;
  readonly inTransaction?: boolean;
  private readonly _meta: ResponseMeta;

  constructor(meta: ResponseMeta) {
    this._meta = { ...meta };
    this.endpoint = meta.endpoint;
    this.durationMs = meta.durationMs;
    this.httpStatus = meta.httpStatus;
    this.inTransaction = meta.inTransaction;
  }

  meta(): ResponseMeta {
    return this._meta;
  }
}

export interface InsertResultInit {
  readonly rowsSent: number;
  readonly batches: number;
  readonly meta: ResponseMeta;
}

/** Result returned by insert() and Batch.send(). */
export class InsertResult {
  readonly rowsSent: number;
  readonly batches: number;
  readonly endpoint: string;
  readonly durationMs: number;
  private readonly _meta: ResponseMeta;

  constructor(init: InsertResultInit) {
    this.rowsSent = init.rowsSent;
    this.batches = init.batches;
    this._meta = { ...init.meta };
    this.endpoint = init.meta.endpoint;
    this.durationMs = init.meta.durationMs;
  }

  meta(): ResponseMeta {
    return this._meta;
  }
}

export interface ExportResultInit {
  readonly body: ReadableStream<Uint8Array>;
  readonly format: FormatName;
  readonly contentType: string;
  readonly meta: ResponseMeta;
  readonly onClose?: () => void;
}

/**
 * Streaming result returned by export().
 * Universal across Node.js, Browsers, Workers, Bun, and Deno (stream(), bytes(), writeTo()).
 * On Node.js, NodeExportResult extends this class with saveTo(path).
 */
export class ExportResult {
  readonly format: FormatName;
  readonly contentType: string;
  private readonly rawBody: ReadableStream<Uint8Array>;
  private readonly _meta: ResponseMeta;
  private readonly onClose?: () => void;
  private consumed = false;
  private closed = false;

  constructor(init: ExportResultInit) {
    this.rawBody = init.body;
    this.format = init.format;
    this.contentType = init.contentType;
    this._meta = { ...init.meta };
    this.onClose = init.onClose;
  }

  /** Returns response metadata (endpoint, durationMs, httpStatus, inTransaction). */
  meta(): ResponseMeta {
    return this._meta;
  }

  /** Returns the underlying streaming ReadableStream<Uint8Array> without buffering. */
  stream(): ReadableStream<Uint8Array> {
    if (this.closed) {
      throw createClosedError("ExportResult");
    }
    if (this.consumed) {
      throw createClosedError("ExportResult stream (already consumed)");
    }
    this.consumed = true;
    return this.rawBody;
  }

  /** Collects the entire exported stream into a Uint8Array and closes the stream. */
  async bytes(): Promise<Uint8Array> {
    const s = this.stream();
    try {
      return await collectWebStream(s);
    } finally {
      this.markClosed();
    }
  }

  /** Pipes the exported stream into any Web WritableStream<Uint8Array>. */
  async writeTo(writable: WritableStream<Uint8Array>): Promise<void> {
    const s = this.stream();
    try {
      await s.pipeTo(writable);
    } finally {
      this.markClosed();
    }
  }

  /** Releases/cancels the underlying stream if not yet consumed. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      if (!this.consumed) {
        this.consumed = true;
        await this.rawBody.cancel().catch(() => {});
      }
    } finally {
      this.onClose?.();
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  private markClosed(): void {
    if (!this.closed) {
      this.closed = true;
      this.onClose?.();
    }
  }
}

export async function drainWebStream(stream: ReadableStream<Uint8Array>): Promise<void> {
  const reader = stream.getReader();
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
    }
  } finally {
    reader.releaseLock();
  }
}

export async function collectWebStream(stream: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const next = await reader.read();
      if (next.done) break;
      if (next.value && next.value.length > 0) {
        chunks.push(next.value);
        total += next.value.length;
      }
    }
  } finally {
    reader.releaseLock();
  }
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}
