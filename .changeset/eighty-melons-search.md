---
"@ifc-lite/parser": minor
---

Add a bounded async range source so a caller that already knows which byte
ranges it needs can read those records without the rest of the source ever
being resident.

`PrefetchedAsyncRangeSource` wraps any `AsyncByteRangeSource` with a bounded
block cache: prefetch the known ranges, then read synchronously. After the
prefetch it is structurally compatible with `IfcSourceBytes`, so
`EntityExtractor` and the other synchronous readers consume it unchanged, and a
read outside the prefetched blocks throws `MissingRangeBlockError` instead of
quietly pulling the whole file. `maxConcurrentReads` (default `1`) bounds how
many block reads overlap.

`HttpAsyncByteRangeSource` is the strict HTTP transport for it: one explicit
byte range per request, `If-Range` pinned to a strong ETag, and a `200` answer
refused rather than accepted as a whole-body fallback.
