import { concatBytes } from "./protocol/primitives.js";
import { isAmqpHeader } from "./frame.js";

export const DEFAULT_MAX_FRAME_SIZE = 4 * 1024 * 1024;

export class AmqpFrameReader {
  private readonly maxFrameSize: number;
  private pending: Uint8Array = new Uint8Array(0);

  constructor(options: { maxFrameSize?: number } = {}) {
    this.maxFrameSize = options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
  }

  push(chunk: Uint8Array): Uint8Array[] {
    if (chunk.length === 0) {
      return [];
    }

    this.pending = this.pending.length === 0 ? chunk : concatBytes(this.pending, chunk);
    const frames: Uint8Array[] = [];

    while (this.pending.length >= 8) {
      const length = isAmqpHeader(this.pending)
        ? 8
        : (((this.pending[0] << 24) | (this.pending[1] << 16) | (this.pending[2] << 8) | this.pending[3]) >>> 0);

      if (length < 8 || length > this.maxFrameSize) {
        this.pending = new Uint8Array(0);
        throw new Error(`Invalid AMQP frame length: ${length}`);
      }

      if (this.pending.length < length) {
        break;
      }

      frames.push(new Uint8Array(this.pending.subarray(0, length)));
      this.pending = this.pending.length === length
        ? new Uint8Array(0)
        : this.pending.subarray(length);
    }

    return frames;
  }

  reset(): void {
    this.pending = new Uint8Array(0);
  }
}
