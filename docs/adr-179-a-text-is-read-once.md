# ADR-179: a text is read once, and only for what its answer needs

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-099 (crates taken with our changes), ADR-158 (a CSV's plain values)

## Context

Functions of texts took two to six times DuckDB's time over a million rows, each for a reason of its own:

- `LIKE '%special%requests%'`, `LIKE 'Customer%7'` and `ILIKE '%region%'` were regular expressions: Arrow knows a text at the start, at the end or
  in the middle, and gives any other pattern to `regex`, which reads a haystack byte by byte once its first text is found.
- `regexp_like(s, 'Region 7')` spent over half its time comparing two empty texts, the options that nobody gave with the ones of the row before. An
  empty `&str` of Rust's points at no memory, and glibc's comparison for a processor with AVX-512 reads there under a mask that hides every byte:
  the processor takes 130 ns to find that nothing is asked, where any other comparison takes 2.
- `regexp_extract(m, '@(.*)$', 1)` made a list of every group's text, for one of them.
- `'2024-01-05 10:20:30'::TIMESTAMP`, a TIME's text and an INTERVAL's were read by Postgres's rules, written as the text that Arrow's cast reads, and
  read again by it. A DECIMAL's was split into a list of texts, filled up with zeros, and read as a number of 256 bits.

## Decision

1. **A pattern of `%` and plain text is its texts, one after another** (the changed `arrow-string`): the one at the start and the one at the end are
   compared, and each in the middle is looked for by `memmem` in what is left. The first place where a text stands is the right one, as it leaves the most room for the
   next. A pattern with a `_` is a regular expression, as before.
2. **In either case, a text is looked for by its two rarest bytes at eight places at once**, in one number of 64 bits, and the places where both stand are
   compared. Texts of over 64 bytes stay regular expressions, so that no haystack is read many times over.
3. **An ASCII pattern asks for an ASCII column only where it has a `k` or an `s`**: the Kelvin sign and the long s are the only letters past ASCII that are one of
   ASCII's in another case.
4. **A literal argument stays one value** (`columnar::over_given`): a function over whole columns that asks for it gets a literal once, not a copy for each row,
   and knows it for the same one by where it is in memory. All eight functions of a regular expression do, and read a column of views where its texts are.
5. **`regexp_extract` asks for one text** (`regexp_substr`): the whole match without looking for groups, or the group, where the pattern is a literal that has it.
6. **A text's value is what its cast function gives** (`leaves::Values`): a TIMESTAMP's, a TIME's and an INTERVAL's, as a DATE's already did. The plain forms
   (`2024-01-05 10:20:30.5`) are read in one pass, any other by Postgres's rules as before.
7. **A DECIMAL's plain text is one pass over its digits** (the changed `arrow-cast`), up to 18 digits of value; any other goes the old way.

Each new reading has a test that holds it against the way it replaces, over made-up texts.

## What it gives

A million rows in one query, 4 cores, no server, in ms, DuckDB 2.0 beside it:

@@TABLE@@

## Rejected

- **`memcmp` of our own, for every comparison in the program.** The library is loaded into other programs' processes, whose comparisons it would take over.
- **A regular expression kept from batch to batch.** Making one is about 1% of a filter's time over a million rows.
- **`lower(s) LIKE '%region%'` made an ILIKE.** `lower('İ')` holds an `i`, so the two differ outside ASCII, and it is within a quarter of DuckDB's time.
