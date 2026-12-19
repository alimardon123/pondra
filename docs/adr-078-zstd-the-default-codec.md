# ADR-078: ZSTD(1) is the default Parquet codec

**Date:** 2026-12-19 · **Status:** accepted, built (the owner's pick of 2026-12-19, "ZSTD now") ·
**Replaces:** ADR-013's "LZ4 is the default Parquet codec"

## Context

ADR-013 (2026-09-23) made LZ4_RAW the default: on TPC-H read from local disk, LZ4 ran 13-20% faster than ZSTD(1), and
its files were a third bigger. That measure was decode speed alone. It didn't ask which other engines read the files,
or how long a read from a bucket takes. Since then the hot tier keeps the columns queries reuse decoded in memory, so
for those reads the file's codec no longer matters, and the lake format promises files other engines read.

Checked on 2026-12-19 (TPC-H SF1, main eafc32a89, release, 4 cores):

- **Readers.** Trino and Athena (Iceberg tables) refuse LZ4_RAW; every engine checked (Trino, Athena, Snowflake,
  BigQuery, Spark 4, DuckDB) reads ZSTD.
- **Size.** 247 MB in ZSTD(1) against 337 MB in LZ4 (27% smaller; Snappy 336 MB).
- **A cold read from a GCS bucket** (a fresh node per query, nothing cached): 44.1 s against 48.5 s for the 22
  queries, 9% faster, 18 of 22 faster.
- **Hot tier on** (the default, repeated queries): 0.98 of LZ4's time, level.
- **Hot tier off, local files** (every read decodes): 1.16 of LZ4's time, 16% slower in CPU.
- **Kept loads** (a Snappy Parquet file kept, its pages recompressed, `keep_parquet`): median 0.95 s against 1.12 s,
  153 MB against 208 MB, the same answers.

## Decision

1. **ZSTD(1) is the default** (`file_formats::parquet::codec`). `PONDRA_CODEC=lz4` keeps LZ4_RAW for a lake only Pondra
   reads; `snappy` and `none` stay.
2. **Kept files take it too.** `keep_parquet` copies a chunk already in ZSTD at any level as it is, and recompresses
   other chunks' pages into ZSTD, one compressor a chunk and one frame a page.
3. **Files already written keep their codec** until compaction rewrites them. Every reader reads both, so no migration
   is needed; Trino and Athena read a table's old LZ4 files only once they are rewritten.
4. **Not a codec per column.** No codec on the columns ZSTD saves less than 10% of, ZSTD on the rest, ran 0.997 of
   all-ZSTD's time on TPC-H SF1 with the hot tier off (noise), with files 0.3% bigger: not worth a second write path.

## Consequences

- Files are a quarter smaller in buckets, on SSD caches and in a page's storage, and every engine of the lake format
  reads them.
- A scan that decodes every file from local disk (a first read, a table bigger than memory with the hot tier off)
  costs about 16% more CPU. A later step could let the SSD cache keep decoded copies of the files it fetches.
- The hot tier's guess of a decoded file's size is four times its bytes, ZSTD's ratio (three times for LZ4).
