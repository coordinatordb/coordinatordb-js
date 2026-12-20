import type { ColumnType } from "./types.js";

const UTF8_DECODER = new TextDecoder("utf-8");
const UTF8_ENCODER = new TextEncoder();

export interface TSVCell {
  readonly data: Uint8Array | null;
  readonly isNull: boolean;
}

/**
 * O(1)-memory streaming byte-accurate line reader over any Web ReadableStream<Uint8Array>.
 * Preserves arbitrary binary bytes (including 0x00 and non-UTF-8 bytes in String/FixedString).
 */
export class TSVLineReader {
  private readonly reader: ReadableStreamDefaultReader<Uint8Array>;
  private pending: Uint8Array = new Uint8Array(0);
  private pos = 0;
  private eof = false;
  private closed = false;

  constructor(stream: ReadableStream<Uint8Array>) {
    this.reader = stream.getReader();
  }

  get isEOF(): boolean {
    return this.eof;
  }

  /** Reads the next '\n'-terminated line (without trailing '\n' / '\r'), or null at EOF. */
  async readLine(): Promise<Uint8Array | null> {
    if (this.eof || this.closed) {
      return null;
    }

    const parts: Uint8Array[] = [];
    let totalLen = 0;

    while (true) {
      const nl = this.pending.indexOf(0x0a, this.pos);
      if (nl >= 0) {
        const slice = this.pending.subarray(this.pos, nl);
        this.pos = nl + 1;
        if (parts.length === 0) {
          return stripCR(slice);
        }
        parts.push(slice);
        totalLen += slice.length;
        return stripCR(concatChunks(parts, totalLen));
      }

      if (this.pos < this.pending.length) {
        const rest = this.pending.subarray(this.pos);
        parts.push(rest);
        totalLen += rest.length;
      }
      this.pending = new Uint8Array(0);
      this.pos = 0;

      const next = await this.reader.read();
      if (next.done) {
        this.eof = true;
        if (totalLen === 0) return null;
        return stripCR(concatChunks(parts, totalLen));
      }
      if (next.value && next.value.length > 0) {
        this.pending = next.value;
        this.pos = 0;
      }
    }
  }

  /**
   * Drains up to maxDrainBytes when not yet at EOF so small responses
   * (such as queryOne) return their HTTP/1.1 keep-alive connection to the pool,
   * then cancels/releases the reader.
   */
  async close(maxDrainBytes = 512): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    try {
      if (!this.eof && maxDrainBytes > 0) {
        let drained = this.pending.length - this.pos;
        while (drained <= maxDrainBytes) {
          const next = await this.reader.read();
          if (next.done) {
            this.eof = true;
            break;
          }
          drained += next.value ? next.value.length : 0;
        }
      }
      if (!this.eof) {
        await this.reader.cancel();
      }
    } catch {
      // Ignore cancellation errors during close.
    } finally {
      try {
        this.reader.releaseLock();
      } catch {
        // Already released.
      }
    }
  }
}

function stripCR(line: Uint8Array): Uint8Array {
  if (line.length > 0 && line[line.length - 1] === 0x0d) {
    return line.subarray(0, line.length - 1);
  }
  return line;
}

function concatChunks(chunks: Uint8Array[], totalLen: number): Uint8Array {
  const out = new Uint8Array(totalLen);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.length;
  }
  return out;
}

/** Splits and unescapes a TSV header line (column names or SQL types). */
export function parseTSVHeaderLine(line: Uint8Array): string[] {
  const out: string[] = [];
  let start = 0;
  for (let i = 0; i <= line.length; i++) {
    if (i === line.length || line[i] === 0x09) {
      const raw = line.subarray(start, i);
      out.push(UTF8_DECODER.decode(unescapeTSVBytes(raw, true)));
      start = i + 1;
    }
  }
  return out;
}

/** Splits a TSV data line into cells using column type metadata to mirror coordinator-output/src/tsv.rs. */
export function parseTSVDataLine(line: Uint8Array, colTypes: readonly ColumnType[]): TSVCell[] {
  const expected = colTypes.length;
  const cells: TSVCell[] = new Array(expected);
  let colIdx = 0;
  let start = 0;
  for (let i = 0; i <= line.length && colIdx < expected; i++) {
    if (i === line.length || line[i] === 0x09) {
      const raw = line.subarray(start, i);
      if (raw.length === 2 && raw[0] === 0x5c && raw[1] === 0x4e) {
        cells[colIdx] = { data: null, isNull: true };
      } else {
        cells[colIdx] = {
          data: unescapeTSVBytes(raw, colTypes[colIdx].stringTSVValue),
          isNull: false,
        };
      }
      colIdx++;
      start = i + 1;
    }
  }
  while (colIdx < expected) {
    cells[colIdx] = { data: null, isNull: true };
    colIdx++;
  }
  return cells;
}

/** Exact byte-level TSV unescaping mirroring coordinator-output/src/tsv.rs::push_tsv_escaped. */
export function unescapeTSVBytes(raw: Uint8Array, unescapeSingleQuote: boolean): Uint8Array {
  if (raw.indexOf(0x5c) < 0) {
    return raw;
  }
  const out = new Uint8Array(raw.length);
  let w = 0;
  for (let i = 0; i < raw.length; i++) {
    const b = raw[i];
    if (b === 0x5c && i + 1 < raw.length) {
      const next = raw[i + 1];
      switch (next) {
        case 0x30: // '0'
          out[w++] = 0x00;
          i++;
          continue;
        case 0x62: // 'b'
          out[w++] = 0x08;
          i++;
          continue;
        case 0x74: // 't'
          out[w++] = 0x09;
          i++;
          continue;
        case 0x6e: // 'n'
          out[w++] = 0x0a;
          i++;
          continue;
        case 0x66: // 'f'
          out[w++] = 0x0c;
          i++;
          continue;
        case 0x72: // 'r'
          out[w++] = 0x0d;
          i++;
          continue;
        case 0x5c: // '\\'
          out[w++] = 0x5c;
          i++;
          continue;
        case 0x27: // '\''
          if (unescapeSingleQuote) {
            out[w++] = 0x27;
            i++;
            continue;
          }
          break;
      }
    }
    out[w++] = b;
  }
  return out.subarray(0, w);
}

/** Convenience string wrapper over unescapeTSVBytes (primarily for conformance tests). */
export function unescapeTSVString(raw: string, unescapeSingleQuote: boolean): string {
  return UTF8_DECODER.decode(unescapeTSVBytes(UTF8_ENCODER.encode(raw), unescapeSingleQuote));
}

/** Encodes raw bytes for CoordinatorDB TSV input format. */
export function escapeTSVBytes(raw: Uint8Array): Uint8Array {
  const chunks: number[] = [];
  for (let i = 0; i < raw.length; i++) {
    const b = raw[i];
    switch (b) {
      case 0x00:
        chunks.push(0x5c, 0x30);
        break;
      case 0x08:
        chunks.push(0x5c, 0x62);
        break;
      case 0x09:
        chunks.push(0x5c, 0x74);
        break;
      case 0x0a:
        chunks.push(0x5c, 0x6e);
        break;
      case 0x0c:
        chunks.push(0x5c, 0x66);
        break;
      case 0x0d:
        chunks.push(0x5c, 0x72);
        break;
      case 0x5c:
        chunks.push(0x5c, 0x5c);
        break;
      default:
        chunks.push(b);
        break;
    }
  }
  return new Uint8Array(chunks);
}
