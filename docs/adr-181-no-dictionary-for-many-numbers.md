# ADR-181: a column of many different numbers begins with no dictionary

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-097 (columns of numbers judged by their first rows)

## Context

ADR-097 packs a column of whole numbers whose values hardly repeat. Floats, decimals of over 18 digits and hashes can't be packed, and began with a
dictionary, as Parquet's writer begins every column. It puts each value in a table, and gives the dictionary up once its page is over 1 MB: 131,072
floats, or 65,536 decimals, of each row group. Those values were hashed, written as a page of their own and as places in it, for a file that is
larger for it. A load of a million different amounts spent a quarter of its CPU so.

## Decision

1. **A float's, a hash's or a long decimal's column begins plain where its dictionary would outgrow its page**, by the first 4,096 rows of the file, which
   ADR-097's rule reads anyway: where values that come twice are so few that the column has more than twice as many values as the page holds.
2. **One that repeats keeps its dictionary**, and so does one near the line: a dictionary of 90,000 prices takes 17 bits a value, a plain float 64.
3. **Texts are left as they are.** A table in order of a day and a shop begins with thousands of names that differ, and repeats each a day later.
4. **A keyed table's rule is the same, with its smaller pages** (64 KB).

## What it gives

@@TABLE@@
