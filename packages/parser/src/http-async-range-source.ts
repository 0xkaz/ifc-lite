/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */


import {
  RangeReadCancelledError,
  RangeSourceRefusalError,
  ShortRangeReadError,
  checkedEnd,
  isCancellation,
  positiveSafeInteger,
  throwIfAborted,
  type AsyncByteRangeSource,
} from './async-range-source.js';

export interface HttpAsyncRangeSourceOptions {
  byteLength: number;
  etag: string;
  contentKey: string;
  headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>);
  credentials?: RequestCredentials;
  fetcher?: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;
  /**
   * How the host's HTTP cache may serve a range. Defaults to `no-store`: an
   * identity check the caller cannot see is worse than a slow read. A caller
   * that pins a strong ETag can opt into reuse, and the ETag comparison below
   * still runs on whatever the cache returns.
   */
  cache?: RequestCache;
}

/** Strict HTTP Range transport used by the bounded prefetch source. */
export class HttpAsyncByteRangeSource implements AsyncByteRangeSource {
  readonly byteLength: number;
  readonly contentKey: string;
  private readonly fetcher: NonNullable<HttpAsyncRangeSourceOptions["fetcher"]>;

  constructor(
    private readonly url: string | URL,
    private readonly options: HttpAsyncRangeSourceOptions,
  ) {
    this.byteLength = positiveSafeInteger(options.byteLength, "source length");
    this.contentKey = options.contentKey;
    this.fetcher = options.fetcher ?? fetch.bind(globalThis);
    if (!/^"[^"\r\n]+"$/.test(options.etag)) {
      throw new RangeSourceRefusalError("HTTP async source requires a strong quoted ETag");
    }
    if (!this.contentKey) throw new RangeSourceRefusalError("HTTP async source requires a content key");
  }

  async read(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array> {
    const end = checkedEnd(offset, length, this.byteLength);
    throwIfAborted(signal);
    const headers = new Headers(await resolveHeaders(this.options.headers));
    headers.set("Range", `bytes=${offset}-${end - 1}`);
    headers.set("If-Range", this.options.etag);
    let response: Response;
    try {
      response = await this.fetcher(this.url, {
        cache: this.options.cache ?? "no-store",
        credentials: this.options.credentials,
        headers,
        mode: "cors",
        signal,
      });
    } catch (error) {
      if (isCancellation(error) || signal?.aborted) throw new RangeReadCancelledError(undefined, { cause: error });
      throw new RangeSourceRefusalError("HTTP async range request failed", { cause: error });
    }
    if (response.status === 200) {
      throw new RangeSourceRefusalError("HTTP async source attempted a forbidden full-body fallback");
    }
    if (response.status !== 206) throw new RangeSourceRefusalError(`HTTP async source returned ${response.status}, expected 206`);
    const contentRange = parseContentRange(response.headers.get("Content-Range"));
    if (contentRange.start !== offset || contentRange.end !== end - 1 || contentRange.total !== this.byteLength) {
      throw new RangeSourceRefusalError("HTTP async source returned a different range or size");
    }
    if (response.headers.get("ETag") !== this.options.etag) {
      throw new RangeSourceRefusalError("HTTP async source ETag changed");
    }
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (bytes.byteLength !== length) throw new ShortRangeReadError(length, bytes.byteLength);
    return bytes;
  }
}

async function resolveHeaders(
  headers: HttpAsyncRangeSourceOptions["headers"],
): Promise<HeadersInit | undefined> {
  return typeof headers === "function" ? await headers() : headers;
}

function parseContentRange(value: string | null): { start: number; end: number; total: number } {
  const match = value && /^bytes (\d+)-(\d+)\/(\d+)$/.exec(value);
  if (!match) throw new RangeSourceRefusalError("HTTP async source has an invalid Content-Range");
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = Number(match[3]);
  if (![start, end, total].every(Number.isSafeInteger) || start > end || end >= total) {
    throw new RangeSourceRefusalError("HTTP async source has an invalid Content-Range");
  }
  return { start, end, total };
}
