import * as fs from "node:fs";
import { createInvalidConfigError } from "./errors.js";
import type { ExportResultFactory } from "./executor.js";
import { ExportResult, type ExportResultInit, type FileSystemAdapter } from "./results.js";

/** Node.js filesystem streaming adapter (imported exclusively by src/index.ts). */
export const nodeFileSystem: FileSystemAdapter = {
  createReadStream(filePath: string): ReadableStream<Uint8Array> {
    const stream = fs.createReadStream(filePath);
    let canceled = false;
    let onData: ((chunk: string | Buffer) => void) | undefined;
    return new ReadableStream<Uint8Array>({
      start(controller) {
        onData = (chunk: string | Buffer): void => {
          if (canceled) return;
          const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
          try {
            controller.enqueue(new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength));
            if ((controller.desiredSize ?? 1) <= 0) {
              stream.pause();
            }
          } catch {
            stream.pause();
          }
        };
        stream.on("data", onData);
        stream.once("end", () => {
          if (canceled) return;
          try {
            controller.close();
          } catch {
            // Already closed/errored.
          }
        });
        stream.once("error", (err) => {
          if (canceled) return;
          try {
            controller.error(err);
          } catch {
            // Already closed/errored.
          }
        });
      },
      pull() {
        if (!canceled) {
          stream.resume();
        }
      },
      cancel() {
        canceled = true;
        if (onData) {
          stream.off("data", onData);
        }
        stream.destroy();
      },
    });
  },

  createWriteStream(filePath: string): WritableStream<Uint8Array> {
    const stream = fs.createWriteStream(filePath);
    return new WritableStream<Uint8Array>({
      write(chunk) {
        return new Promise<void>((resolve, reject) => {
          const onError = (err: Error): void => {
            cleanup();
            reject(err);
          };
          const onDrain = (): void => {
            cleanup();
            resolve();
          };
          const cleanup = (): void => {
            stream.off("error", onError);
            stream.off("drain", onDrain);
          };
          stream.once("error", onError);
          if (stream.write(chunk)) {
            cleanup();
            resolve();
          } else {
            stream.once("drain", onDrain);
          }
        });
      },
      close() {
        return new Promise<void>((resolve, reject) => {
          const onFinish = (): void => {
            cleanup();
            resolve();
          };
          const onError = (err: Error): void => {
            cleanup();
            reject(err);
          };
          const cleanup = (): void => {
            stream.off("finish", onFinish);
            stream.off("error", onError);
          };
          stream.once("finish", onFinish);
          stream.once("error", onError);
          stream.end();
        });
      },
      abort(reason) {
        stream.destroy(reason instanceof Error ? reason : undefined);
      },
    });
  },
};

/**
 * Node.js streaming {@link ExportResult} extending `ExportResult` with
 * O(1)-memory {@link NodeExportResult.saveTo}. Omitted from the Web/Edge `/web`
 * entrypoint.
 *
 * @example
 * ```ts
 * import { Format } from "@coordinatordb/client";
 *
 * const exported = await db.export("SELECT * FROM events ORDER BY id", Format.Parquet);
 * await exported.saveTo("/tmp/events.parquet");
 * ```
 */
export class NodeExportResult extends ExportResult {
  private readonly fsAdapter: FileSystemAdapter;

  constructor(init: ExportResultInit, fsAdapter: FileSystemAdapter) {
    super(init);
    this.fsAdapter = fsAdapter;
  }

  /**
   * Streams the exported payload directly to a local file path in O(1) memory.
   *
   * @param filePath - Destination filesystem path to write.
   * @returns Resolves once the file stream finishes flushing and closes.
   * @example
   * ```ts
   * const exp = await db.export("SELECT * FROM events", Format.CSVWithNames);
   * await exp.saveTo("/tmp/events.csv");
   * ```
   */
  async saveTo(filePath: string): Promise<void> {
    if (!filePath || !filePath.trim()) {
      throw createInvalidConfigError("filePath cannot be empty");
    }
    const writable = this.fsAdapter.createWriteStream(filePath);
    await this.writeTo(writable);
  }
}

/** @internal Node.js ExportResult factory enabling ExportResult.saveTo(). */
export const createNodeExportResult: ExportResultFactory<NodeExportResult> = (init) =>
  new NodeExportResult(init, nodeFileSystem);
