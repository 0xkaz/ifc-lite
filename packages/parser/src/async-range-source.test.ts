/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import { createServer, type Server } from "node:http";
import { afterEach, describe, expect, it } from "vitest";
import { EntityExtractor } from "./entity-extractor.js";
import type { IfcSourceBytes } from "./source-bytes.js";
import { HttpAsyncByteRangeSource } from "./http-async-range-source.js";
import {
  MissingRangeBlockError,
  PrefetchedAsyncRangeSource,
  RangeReadCancelledError,
  RangeSourceRefusalError,
  ShortRangeReadError,
} from "./async-range-source.js";

const BLOCK = 64 * 1024;
const ETAG = '"raw-ifc-v1"';
const bytes = Uint8Array.from({ length: 4 * BLOCK }, (_, index) => index % 251);
const servers: Server[] = [];

afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => new Promise<void>((resolve, reject) => {
    server.close((error) => error ? reject(error) : resolve());
  })));
});

async function startServer(mode: "normal" | "short" | "slow" = "normal", content = bytes) {
  const requests: Array<{ range: string | undefined; ifRange: string | undefined }> = [];
  const server = createServer((request, response) => {
    const range = request.headers.range;
    requests.push({ range, ifRange: request.headers["if-range"] });
    const match = range && /^bytes=(\d+)-(\d+)$/.exec(range);
    if (!match) return response.writeHead(400).end();
    const start = Number(match[1]);
    const end = Number(match[2]);
    const send = () => {
      const requested = content.slice(start, end + 1);
      const body = mode === "short" ? requested.subarray(0, requested.byteLength - 1) : requested;
      response.writeHead(206, {
        "Content-Range": `bytes ${start}-${end}/${content.byteLength}`,
        ETag: ETAG,
      }).end(body);
    };
    if (mode === "slow") setTimeout(send, 100);
    else send();
  });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { requests, url: `http://127.0.0.1:${(server.address()).port}/source.ifc` };
}

function source(url: string, maxResidentBytes = 2 * BLOCK, content = bytes) {
  return new PrefetchedAsyncRangeSource(new HttpAsyncByteRangeSource(url, {
    byteLength: content.byteLength,
    contentKey: "sha256:raw-ifc-v1",
    etag: ETAG,
  }), { blockSize: BLOCK, maxResidentBytes });
}

describe("prefetched async raw range source candidate", () => {
  it("fetches only sidecar-known blocks and supplies synchronous IfcSourceBytes reads", async () => {
    const mock = await startServer();
    const candidate = source(mock.url);
    const compatible: IfcSourceBytes = candidate;
    await candidate.prefetch([{ offset: 10, length: 20 }, { offset: 2 * BLOCK + 5, length: 12 }]);

    expect(compatible.slice(10, 30)).toEqual(bytes.subarray(10, 30));
    expect(compatible.slice(2 * BLOCK + 5, 2 * BLOCK + 17)).toEqual(
      bytes.subarray(2 * BLOCK + 5, 2 * BLOCK + 17),
    );
    expect(mock.requests).toEqual([
      { range: `bytes=0-${BLOCK - 1}`, ifRange: ETAG },
      { range: `bytes=${2 * BLOCK}-${3 * BLOCK - 1}`, ifRange: ETAG },
    ]);
    expect(candidate.evidence()).toMatchObject({
      requestedBytes: 2 * BLOCK,
      fetchedBytes: 2 * BLOCK,
      residentBytes: 2 * BLOCK,
      residentBlocks: 2,
      refused: 0,
    });
  });

  it("types missing blocks and bounded-closure refusal without whole-source fallback", async () => {
    const mock = await startServer();
    const candidate = source(mock.url);
    await candidate.prefetch([{ offset: 0, length: 1 }]);
    expect(() => candidate.slice(BLOCK, BLOCK + 1)).toThrow(MissingRangeBlockError);
    await expect(candidate.prefetch([{ offset: 0, length: 3 * BLOCK }])).rejects.toThrow(RangeSourceRefusalError);
    expect(mock.requests).toHaveLength(1);
    expect(candidate.evidence()).toMatchObject({ refused: 2, missingBlocks: 1 });
  });

  it("types short reads and cancellation and commits no partial block", async () => {
    const shortMock = await startServer("short");
    const short = source(shortMock.url);
    await expect(short.prefetch([{ offset: 0, length: 1 }])).rejects.toThrow(ShortRangeReadError);
    expect(short.evidence()).toMatchObject({ residentBlocks: 0, shortReads: 1, refused: 1 });

    const slowMock = await startServer("slow");
    const cancelled = source(slowMock.url);
    const controller = new AbortController();
    const pending = cancelled.prefetch([{ offset: BLOCK, length: 1 }], controller.signal);
    controller.abort();
    await expect(pending).rejects.toThrow(RangeReadCancelledError);
    expect(cancelled.evidence()).toMatchObject({ residentBlocks: 0, cancelled: 1, refused: 1 });
  });

  it("evicts cached blocks and then fails closed on synchronous reads", async () => {
    const mock = await startServer();
    const candidate = source(mock.url);
    await candidate.prefetch([{ offset: 0, length: 1 }]);
    expect(candidate.evictAll()).toEqual({ blocks: 1, bytes: BLOCK });
    expect(() => candidate.decodeUtf8(0, 1)).toThrow(MissingRangeBlockError);
    expect(candidate.evidence()).toMatchObject({ residentBlocks: 0, residentBytes: 0, evictions: 1 });
  });

  it("prefetches a content-free IFC entity record for the synchronous EntityExtractor", async () => {
    const raw = new Uint8Array(4 * BLOCK).fill(0x20);
    const entityBytes = new TextEncoder().encode("#262=IFCWALL('identity',$,'Wall',$,$,$,$,$,.NOTDEFINED.);");
    const offset = Math.floor(BLOCK / 2);
    raw.set(entityBytes, offset);
    const ref = { expressId: 262, type: "IFCWALL", byteOffset: offset, byteLength: entityBytes.byteLength, lineNumber: 1 };

    const mock = await startServer("normal", raw);
    const candidate = source(mock.url, 2 * BLOCK, raw);
    await candidate.prefetch([{ offset: ref.byteOffset, length: ref.byteLength }]);
    const entity = new EntityExtractor(candidate).extractEntity(ref);

    expect(entity).toMatchObject({ expressId: ref.expressId, type: ref.type });
    expect(candidate.evidence().fetchedBytes).toBeLessThan(raw.byteLength);
    expect(mock.requests.length).toBeLessThan(Math.ceil(raw.byteLength / BLOCK));
  });
});
