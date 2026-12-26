# ADR-138: word lists in each file, for LIKE '%word%'

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-137 (an index is a part of each file), ADR-022 (stored column names)

## Context

`message LIKE '%blk_2961385741473448487%'` read the whole column: 612 ms over 11 million log lines, most of it spent on lines that can't match.
Ranges and Bloom filters say nothing of a text inside a text. Filters of trigrams were tried on the same logs and skip almost nothing for ids
and addresses, whose trigrams every page holds. What tells pages apart is whole words.

## Decision

1. **`CREATE INDEX … USING gin (c gin_trgm_ops)`**, as Postgres's `pg_trgm` writes it (`gist`, or no operator class, too), over a text column: each file
   written from then on lists the column's words. A word is a run of ASCII letters and digits and of any other character's bytes; all else separates.
2. **A list covers up to 64 stretches of rows**, each of 8,192 rows or 1 MB of text, with a bit a stretch for each word; the words in order,
   compressed. It is bytes between the file's row groups, placed by one key of the footer (`pondra.words`), so another reader passes over it, and
   it goes where its file goes. No new lake format: the file's record names its listed columns (`DataFile::words`), and a node that drops the name reads as before.
3. **A pattern is cut into words the same way**, and a word at its open edge may be a part of one: `LIKE`, `ILIKE`, `contains`, `starts_with`, `ends_with`,
   and `~` or `regexp_like` with a plain text. AND leaves what both sides leave; OR asks where both sides can; NOT isn't asked. The filter stays
   above the scan, so a list only leaves out rows that can't match (invariant 601).
4. **Read as the scan runs** (`word_lists.rs`): the scan's own morsels, partitions and order, with each file narrowed to the rows left. In a spread
   query each node asks for the files it reads. A top N by best pages (ADR-143) asks for what its first run left.
5. **What it can't help costs next to nothing** (invariant 602). The words in half of a list's stretches or more are written again together, 1 to 8 KB a list,
   and asked first; then the file's first and last lists; where either leaves more than 3/4 of the rows, the file is read whole. After
   four files that kept so many, no more are asked. Files under 1 MB aren't asked, nor columns held in memory.

## What it costs and gives

11.2 million real log lines (HDFS from Loghub), four cores, local disk, each query a new `pondra sql` process in turns, medians of 8 to 20;
the commit before this and this built the same way.

| | before | no index | with the index |
|---|---|---|---|
| `LIKE '%blk_2961385741473448487%'` | 612 ms | 606 ms | **114 ms** |
| `LIKE '%ERR-2471%'`, not there | 451 ms | 462 ms | **110 ms** |
| `ILIKE '%err-2471%'` | 609 ms | 642 ms | **115 ms** |
| `contains(message, '10.251.67.113:54778')` | 493 ms | 488 ms | **168 ms** |
| `regexp_like(message, 'ERR-2471')` | 917 ms | 925 ms | **111 ms** |
| the first, `ORDER BY id DESC LIMIT 5` | 768 ms | 783 ms | **135 ms** |
| `LIKE '%Exception%'` | 497 ms | 485 ms | 434 ms |
| `LIKE '%blk_%'`, every row | 569 ms | 572 ms | 566 ms |
| the same with `LIMIT 10` | 43 ms | 41 ms | 43 ms |
| `LIKE '%9123%'`, inside some word of every stretch | 493 ms | 494 ms | 505 ms |
| `ORDER BY id DESC LIMIT 5`, no filter | 100 ms | 99 ms | 102 ms |
| INSERT of all rows (two runs) | 2.46, 2.33 s | 2.44, 2.35 s | 4.86, 4.58 s |
| its CPU | 6.2 s | 6.2 s | 14 s |
| its most memory, four files at once | 618 MB | 586 MB | 515 MB |
| the files | 165.0 MB | 165.0 MB | 185.5 MB |

("before" of a query is the older program on the same files as "with the index", so the files' layout is the same.) A load takes twice as long, as
every byte of the text is read once more, so it is asked for by name and never made by itself. The worst case is a few ms a file.

## Not done

- **Files written before the index**: they are read whole until a merge writes them again. A statement that does is a proposal of its own.
- **Words of one or two letters, other scripts' words apart from their separators, JSON**: read as before.
- **Ranking** (`bm25`) stays refused by name.
