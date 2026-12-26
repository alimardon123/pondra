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
   four files that kept so many, no more are asked. Nor is a file under 4 MB, a column held in memory, or a file of which the scan reads fewer
   than 65,536 rows, as another condition's page bounds or a cluster's share of it leave; of a file read in part, only the lists of the parts
   read. A run decodes four lists at once.
6. **A column of ids or hashes gets no lists.** Where they hold more than an eighth of the bytes of the text, judged once there is 1 MB of it, the file
   carries none: asking them takes longer than reading the text (five million MD5 hashes: 325 ms, not 150). `=` on such a column has ADR-137's filter.
7. **Under a row filter too** (`row_scan.rs`): the reader's `LIKE` goes to the files as their other conditions do, and what the lists left out is not told.

## What it costs and gives

11.2 million real log lines (HDFS from Loghub), four cores, local disk, each query a new `pondra sql` process in turns, medians of 5 to 7;
the commit before this and this built the same way.

| | before | no index | with the index |
|---|---|---|---|
| `LIKE '%blk_2961385741473448487%'` | 648 ms | 662 ms | **121 ms** |
| `LIKE '%ERR-2471%'`, not there | 497 ms | 515 ms | **111 ms** |
| `ILIKE '%err-2471%'` | 669 ms | 679 ms | **124 ms** |
| `contains(message, '10.251.67.113:54778')` | 557 ms | 551 ms | **195 ms** |
| `regexp_like(message, 'ERR-2471')` | 982 ms | 1025 ms | **130 ms** |
| the first, `ORDER BY id DESC LIMIT 5` | 646 ms | 645 ms | **134 ms** |
| `LIKE '%Exception%'` | 505 ms | 500 ms | 435 ms |
| `LIKE '%blk_%'`, every row | 640 ms | 620 ms | 589 ms |
| the same with `LIMIT 10` | 49 ms | 46 ms | 48 ms |
| `LIKE '%9123%'`, inside some word of every stretch | 499 ms | 496 ms | 501 ms |
| `id BETWEEN 5000000 AND 5000100 AND … LIKE '%ERR-2471%'` | 38 ms | 40 ms | 40 ms |
| `ORDER BY id DESC LIMIT 5`, no filter, on the indexed files | 103 ms | | 100 ms |
| five million MD5 hashes, `LIKE '%abc%'` (they get no lists) | 144 ms | | 142 ms |
| INSERT of all rows (two runs) | 2.47, 2.52 s | 2.42, 2.64 s | 4.96, 5.05 s |
| its CPU | 6.4 s | 6.6 s | 15 s |
| its most memory, four files at once | 657 MB | 631 MB | 527 MB |
| the files | 165.0 MB | 165.0 MB | 185.5 MB |

("before" of a query is the older program on the same files as "with the index", so the files' layout is the same.) A load takes twice as long, as
every byte of the text is read once more, so it is asked for by name and never made by itself. The worst case is a few ms a file.

## Not done

- **Files written before the index**: they are read whole until a merge writes them again. A statement that does is a proposal of its own.
- **Words of one or two letters, other scripts' words apart from their separators, JSON**: read as before.
- **Ranking** (`bm25`) stays refused by name.
