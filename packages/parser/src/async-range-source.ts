/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

/**
 * Generic async byte transport. A sidecar index resolves dependency closure
 * into known source ranges before synchronous parser/property readers run.
 */
export interface AsyncByteRangeSource {
  readonly byteLength: number;
  readonly contentKey: string;
  read(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
}

export interface SourceRange {
  offset: number;
  length: number;
}

export interface PrefetchedRangeSourceOptions {
  blockSize?: number;
  maxResidentBytes?: number;
  /**
   * How many block reads may be in flight at once. A closure scattered over a
   * remote source spends most of its time waiting, not transferring, so this
   * is the difference between one round trip per block and a handful of
   * batches. Defaults to 1, which keeps the original strictly ordered
   * behaviour for callers that depend on it.
   */
  maxConcurrentReads?: number;
}

export interface PrefetchedRangeEvidence {
  sourceBytes: number;
  blockSize: number;
  maxResidentBytes: number;
  maxConcurrentReads: number;
  peakConcurrentReads: number;
  readRequests: number;
  requestedBytes: number;
  fetchedBytes: number;
  residentBlocks: number;
  residentBytes: number;
  cacheHits: number;
  evictions: number;
  refused: number;
  cancelled: number;
  shortReads: number;
  missingBlocks: number;
}


export type AsyncRangeErrorCode =
  | "RANGE_CANCELLED"
  | "RANGE_MISSING_BLOCK"
  | "RANGE_SHORT_READ"
  | "RANGE_REFUSED"
  | "RANGE_UNSUPPORTED";

export class AsyncRangeSourceError extends Error {
  constructor(
    readonly code: AsyncRangeErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "AsyncRangeSourceError";
  }
}

export class RangeReadCancelledError extends AsyncRangeSourceError {
  constructor(message = "Async range read was cancelled", options?: ErrorOptions) {
    super("RANGE_CANCELLED", message, options);
    this.name = "RangeReadCancelledError";
  }
}

export class MissingRangeBlockError extends AsyncRangeSourceError {
  constructor(readonly blockIndex: number) {
    super("RANGE_MISSING_BLOCK", `Source block ${blockIndex} was not prefetched`);
    this.name = "MissingRangeBlockError";
  }
}

export class ShortRangeReadError extends AsyncRangeSourceError {
  constructor(readonly expected: number, readonly actual: number) {
    super("RANGE_SHORT_READ", `Async range returned ${actual} bytes; expected ${expected}`);
    this.name = "ShortRangeReadError";
  }
}

export class RangeSourceRefusalError extends AsyncRangeSourceError {
  constructor(message: string, options?: ErrorOptions) {
    super("RANGE_REFUSED", message, options);
    this.name = "RangeSourceRefusalError";
  }
}

export class UnsupportedRangeOperationError extends AsyncRangeSourceError {
  constructor(message: string) {
    super("RANGE_UNSUPPORTED", message);
    this.name = "UnsupportedRangeOperationError";
  }
}

/**
 * Bounded block cache with an async prefetch phase and a synchronous read
 * phase. It is structurally compatible with IfcSourceBytes after the known
 * ranges have been prefetched. Missing blocks fail closed instead of causing
 * an implicit whole-source download.
 */
export class PrefetchedAsyncRangeSource {
  readonly isResident = false;
  readonly blockSize: number;
  readonly maxResidentBytes: number;
  readonly maxConcurrentReads: number;
  private peakConcurrentReads = 0;
  private readonly blocks = new Map<number, Uint8Array>();
  private readonly counters = {
    readRequests: 0,
    requestedBytes: 0,
    fetchedBytes: 0,
    cacheHits: 0,
    evictions: 0,
    refused: 0,
    cancelled: 0,
    shortReads: 0,
    missingBlocks: 0,
  };

  constructor(
    private readonly source: AsyncByteRangeSource,
    options: PrefetchedRangeSourceOptions = {},
  ) {
    this.blockSize = positiveSafeInteger(options.blockSize ?? 64 * 1024, "block size");
    this.maxResidentBytes = positiveSafeInteger(options.maxResidentBytes ?? 8 * 1024 * 1024, "resident limit");
    this.maxConcurrentReads = positiveSafeInteger(options.maxConcurrentReads ?? 1, "read concurrency");
    if (source.byteLength <= 0 || !Number.isSafeInteger(source.byteLength)) {
      throw new RangeSourceRefusalError("Async source length must be a positive safe integer");
    }
    if (!source.contentKey) throw new RangeSourceRefusalError("Async source requires a stable content identity");
  }

  get byteLength(): number {
    return this.source.byteLength;
  }

  get length(): number {
    return this.byteLength;
  }

  get contentKey(): string {
    return this.source.contentKey;
  }

  async prefetch(ranges: readonly SourceRange[], signal?: AbortSignal): Promise<void> {
    try {
      throwIfAborted(signal);
      const required = requiredBlocks(ranges, this.byteLength, this.blockSize);
      const requiredBytes = Array.from(required).reduce((sum, block) => sum + this.blockLength(block), 0);
      if (requiredBytes > this.maxResidentBytes) {
        throw new RangeSourceRefusalError(
          `Prefetch closure is ${requiredBytes} bytes; resident limit is ${this.maxResidentBytes}`,
        );
      }

      const fetched = new Map<number, Uint8Array>();
      const pending: number[] = [];
      for (const block of required) {
        const cached = this.blocks.get(block);
        if (cached) {
          this.touch(block, cached);
          this.counters.cacheHits += 1;
          continue;
        }
        pending.push(block);
      }

      // Reads are issued in ascending block order and awaited in bounded
      // batches, so a scattered closure pays a few round trips instead of one
      // per block. A failure still fails the whole closure closed.
      let cursor = 0;
      let inFlight = 0;
      const readOne = async (block: number): Promise<void> => {
        throwIfAborted(signal);
        const offset = block * this.blockSize;
        const length = this.blockLength(block);
        this.counters.readRequests += 1;
        this.counters.requestedBytes += length;
        inFlight += 1;
        this.peakConcurrentReads = Math.max(this.peakConcurrentReads, inFlight);
        try {
          const bytes = await this.source.read(offset, length, signal);
          if (bytes.byteLength !== length) throw new ShortRangeReadError(length, bytes.byteLength);
          this.counters.fetchedBytes += bytes.byteLength;
          fetched.set(block, bytes);
        } finally {
          inFlight -= 1;
        }
      };
      const worker = async (): Promise<void> => {
        while (cursor < pending.length) {
          const block = pending[cursor];
          cursor += 1;
          if (block === undefined) return;
          await readOne(block);
        }
      };
      const lanes = Math.max(1, Math.min(this.maxConcurrentReads, pending.length));
      const settled = await Promise.allSettled(Array.from({ length: lanes }, () => worker()));
      const failure = settled.find((result) => result.status === "rejected");
      if (failure && failure.status === "rejected") throw failure.reason;

      this.makeRoom(required, Array.from(fetched.values()).reduce((sum, bytes) => sum + bytes.byteLength, 0));
      for (const [block, bytes] of fetched) this.blocks.set(block, bytes);
    } catch (error) {
      this.recordFailure(error);
      throw error;
    }
  }

  slice(start: number, end: number): Uint8Array {
    const [from, to] = clampRange(start, end, this.byteLength);
    if (from === to) return new Uint8Array();
    const firstBlock = Math.floor(from / this.blockSize);
    const lastBlock = Math.floor((to - 1) / this.blockSize);
    const pieces: Uint8Array[] = [];
    for (let block = firstBlock; block <= lastBlock; block += 1) {
      const bytes = this.blocks.get(block);
      if (!bytes) {
        this.counters.refused += 1;
        this.counters.missingBlocks += 1;
        throw new MissingRangeBlockError(block);
      }
      this.touch(block, bytes);
      const blockStart = block * this.blockSize;
      pieces.push(bytes.subarray(Math.max(0, from - blockStart), Math.min(bytes.byteLength, to - blockStart)));
    }
    if (pieces.length === 1) return pieces[0]!;
    const result = new Uint8Array(to - from);
    let cursor = 0;
    for (const piece of pieces) {
      result.set(piece, cursor);
      cursor += piece.byteLength;
    }
    return result;
  }

  decodeUtf8(start: number, end: number): string {
    return new TextDecoder().decode(this.slice(start, end));
  }

  materialize(): Uint8Array {
    return this.slice(0, this.byteLength);
  }

  withMaterialized<T>(fn: (bytes: Uint8Array) => T): T {
    return fn(this.materialize());
  }

  withMaterializedAsync<T>(fn: (bytes: Uint8Array) => Promise<T>): Promise<T> {
    return fn(this.materialize());
  }

  toTransferable(): { kind: "contiguous"; bytes: Uint8Array; contentKey: string } {
    return { kind: "contiguous", bytes: this.materialize(), contentKey: this.contentKey };
  }

  evictAll(): { blocks: number; bytes: number } {
    const result = { blocks: this.blocks.size, bytes: this.residentBytes };
    this.blocks.clear();
    this.counters.evictions += result.blocks;
    return result;
  }

  evidence(): PrefetchedRangeEvidence {
    return {
      sourceBytes: this.byteLength,
      blockSize: this.blockSize,
      maxResidentBytes: this.maxResidentBytes,
      maxConcurrentReads: this.maxConcurrentReads,
      peakConcurrentReads: this.peakConcurrentReads,
      ...this.counters,
      residentBlocks: this.blocks.size,
      residentBytes: this.residentBytes,
    };
  }

  private get residentBytes(): number {
    return Array.from(this.blocks.values()).reduce((sum, bytes) => sum + bytes.byteLength, 0);
  }

  private blockLength(block: number): number {
    return Math.min(this.blockSize, this.byteLength - block * this.blockSize);
  }

  private touch(block: number, bytes: Uint8Array): void {
    this.blocks.delete(block);
    this.blocks.set(block, bytes);
  }

  private makeRoom(required: ReadonlySet<number>, incomingBytes: number): void {
    let projected = this.residentBytes + incomingBytes;
    for (const [block, bytes] of this.blocks) {
      if (projected <= this.maxResidentBytes) break;
      if (required.has(block)) continue;
      this.blocks.delete(block);
      projected -= bytes.byteLength;
      this.counters.evictions += 1;
    }
    if (projected > this.maxResidentBytes) {
      throw new RangeSourceRefusalError("Bounded block cache cannot retain the requested closure");
    }
  }

  private recordFailure(error: unknown): void {
    this.counters.refused += 1;
    if (isCancellation(error)) this.counters.cancelled += 1;
    if (error instanceof ShortRangeReadError) this.counters.shortReads += 1;
  }
}

/* The helpers below are shared with the HTTP transport in
 * http-async-range-source.ts. They are not part of the package surface. */

function requiredBlocks(ranges: readonly SourceRange[], size: number, blockSize: number): Set<number> {
  const result = new Set<number>();
  for (const range of ranges) {
    const end = checkedEnd(range.offset, range.length, size);
    if (range.length === 0) continue;
    const first = Math.floor(range.offset / blockSize);
    const last = Math.floor((end - 1) / blockSize);
    for (let block = first; block <= last; block += 1) result.add(block);
  }
  return result;
}

export function checkedEnd(offset: number, length: number, size: number): number {
  if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) || offset < 0 || length < 0) {
    throw new RangeSourceRefusalError("Range offset and length must be non-negative safe integers");
  }
  const end = offset + length;
  if (!Number.isSafeInteger(end) || end > size) throw new RangeSourceRefusalError("Range exceeds source bounds");
  return end;
}

export function positiveSafeInteger(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) throw new RangeSourceRefusalError(`Invalid ${label}`);
  return value;
}

function clampRange(start: number, end: number, size: number): [number, number] {
  const clamp = (value: number): number => Number.isNaN(value) ? 0 : Math.max(0, Math.min(Math.trunc(value), size));
  const from = clamp(start);
  const to = clamp(end);
  return to < from ? [from, from] : [from, to];
}

export function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw new RangeReadCancelledError();
}

export function isCancellation(error: unknown): boolean {
  return error instanceof RangeReadCancelledError
    || (error instanceof DOMException && error.name === "AbortError")
    || (error instanceof Error && error.name === "AbortError");
}
