/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import { afterEach, describe, expect, it } from "vitest";
import { RangeSourceRefusalError, ShortRangeReadError } from "./async-range-source.js";
import { HttpAsyncByteRangeSource } from "./http-async-range-source.js";

const SIZE = 4096;
const ETAG = '"raw-ifc-v1"';
const original = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = original;
});

function transport(fetcher?: typeof fetch) {
  return new HttpAsyncByteRangeSource("http://127.0.0.1/source.ifc", {
    byteLength: SIZE,
    contentKey: "sha256:raw-ifc-v1",
    etag: ETAG,
    ...(fetcher ? { fetcher } : {}),
  });
}

function respond(body: Uint8Array, status: number, headers: Record<string, string>) {
  return Promise.resolve(new Response(body, { status, headers }));
}

describe("strict HTTP range transport", () => {
  it("requests one explicit range pinned to the ETag and returns those bytes", async () => {
    const seen: Array<Record<string, string | null>> = [];
    const bytes = await transport((_input, init) => {
      const headers = new Headers(init?.headers);
      seen.push({ range: headers.get("Range"), ifRange: headers.get("If-Range"), cache: init?.cache ?? null });
      return respond(new Uint8Array(16).fill(7), 206, {
        "Content-Range": `bytes 32-47/${SIZE}`,
        ETag: ETAG,
      });
    }).read(32, 16);

    expect(seen).toEqual([{ range: "bytes=32-47", ifRange: ETAG, cache: "no-store" }]);
    expect(bytes).toEqual(new Uint8Array(16).fill(7));
  });

  it("refuses a 200 whole-body answer instead of accepting it as a fallback", async () => {
    const source = transport(() => respond(new Uint8Array(SIZE), 200, { ETag: ETAG }));
    await expect(source.read(0, 16)).rejects.toThrow(RangeSourceRefusalError);
  });

  it("refuses a range or size that disagrees with the request", async () => {
    const source = transport(() => respond(new Uint8Array(16), 206, {
      "Content-Range": `bytes 0-15/${SIZE}`,
      ETag: ETAG,
    }));
    await expect(source.read(32, 16)).rejects.toThrow(RangeSourceRefusalError);
  });

  it("refuses an ETag that changed mid-session", async () => {
    const source = transport(() => respond(new Uint8Array(16), 206, {
      "Content-Range": `bytes 0-15/${SIZE}`,
      ETag: '"raw-ifc-v2"',
    }));
    await expect(source.read(0, 16)).rejects.toThrow(RangeSourceRefusalError);
  });

  it("types a body shorter than the requested range", async () => {
    const source = transport(() => respond(new Uint8Array(8), 206, {
      "Content-Range": `bytes 0-15/${SIZE}`,
      ETag: ETAG,
    }));
    await expect(source.read(0, 16)).rejects.toThrow(ShortRangeReadError);
  });

  it("refuses a weak ETag at construction rather than at the first read", () => {
    expect(() => new HttpAsyncByteRangeSource("http://127.0.0.1/source.ifc", {
      byteLength: SIZE,
      contentKey: "sha256:raw-ifc-v1",
      etag: 'W/"raw-ifc-v1"',
    })).toThrow(RangeSourceRefusalError);
  });

  it("calls the default global fetch without rebinding it to the source instance", async () => {
    // A browser's fetch is a Window operation: invoking it with the source as
    // `this` throws "Illegal invocation", which only shows up outside Node.
    const receivers: unknown[] = [];
    globalThis.fetch = function trackingFetch(this: unknown) {
      receivers.push(this);
      return respond(new Uint8Array(16), 206, {
        "Content-Range": `bytes 0-15/${SIZE}`,
        ETag: ETAG,
      });
    } as typeof fetch;

    await transport().read(0, 16);

    expect(receivers).toHaveLength(1);
    expect(receivers[0] === globalThis || receivers[0] === undefined).toBe(true);
  });
});
