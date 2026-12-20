# ADR-081: The page keeps a Snappy chunk as it is

**Date:** 2026-12-20 · **Status:** accepted, built · **Builds on:** ADR-078 (ZSTD(1) the default codec),
designs/l2-load-keeps-parquet.md (K1: a loaded Parquet file's chunks are copied, undecoded)

## Context

A `CREATE TABLE … AS FROM 'f.parquet'` keeps the file's column chunks (`keep_parquet`). A chunk in another codec than
the lake's has each page recompressed in the lake's codec (`squeeze`), so a kept file is in the one codec the lake's
files are. Since ADR-078 that codec is ZSTD(1), and most Parquet files in the wild are Snappy, so every page of such a
file is decoded and compressed again.

On a node that costs little: its compressor is native, and its kept loads came out faster in ZSTD than in LZ4. On the
page (wasm, one loop) it became most of a load. Checked on 2026-12-20 (TPC-H SF1 Snappy files, `tools/web_bench.mjs`,
the CI page module of main 8f5e9d51e, three runs each, in Node):

- **Load:** 8.2-9.6 s with the chunks recompressed in ZSTD, 4.8-5.4 s with them kept as they are. DuckDB-WASM took
  5.0-6.7 s in the same runs. Before ADR-078 (LZ4 then, also recompressed) the page took 5.4-6.5 s.
- **Queries:** the 22 took 3.4-4.4 s either way, within the machine's noise.
- **Memory after the load:** 885-896 MB in ZSTD, 1,018-1,022 MB kept as Snappy (about 15% more).

## Decision

1. **On a machine with one loop (the page), a Snappy chunk is copied as it is** (`keep_parquet::kept_as_is`, asked of
   `machine::process().one_loop()`, so the core names no platform). Every engine reads Snappy, and only the page reads
   a page's files: it writes no bucket.
2. **Only Snappy.** An LZ4_RAW chunk is still recompressed: Trino and Athena don't read LZ4_RAW (ADR-078). GZIP and
   Brotli decode slowly and an uncompressed chunk is large, so those are recompressed too.
3. **A node still recompresses every chunk not in the lake's codec**, as ADR-078 says: its files go to buckets, where
   fewer bytes read faster, and its compressor is cheap.
4. **The page's own writes stay ZSTD.** Writing is not where the time goes: a `CREATE TABLE … AS SELECT *` of TPC-H
   SF1's lineitem took 13.0-16.0 s in ZSTD and 13.2-14.7 s in Snappy, and orders 2.8-3.1 s and 2.1-2.6 s. ZSTD keeps
   the page's memory smaller.

## Consequences

- A page's table loaded from Snappy files holds Snappy and ZSTD files side by side, which it reads as one table, as
  any reader does: Parquet names the codec per chunk.
- The page holds about 15% more memory after such a load.
- The hot tier's first guess of a decoded file's size is four times its bytes (ADR-078: ZSTD's ratio). A kept Snappy
  file has about 1.4 times the bytes for the same values (TPC-H SF1: 336 MB against 247 MB), so on the page that guess
  runs high. That is safe: the tier may decline a file it could have held, never hold more than its room, and it counts
  the decoded size after the decode.
