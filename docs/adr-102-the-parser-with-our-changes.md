# ADR 102: the SQL parser, taken with changes of our own

12-23. After ADR-099, which took five crates of DataFusion's and Arrow's with changes of ours by `[patch.crates-io]`: two more,
`sqlparser` and `arrow-schema`, on a new branch beside the five. Nothing goes upstream (the owner, 11-09).

## A tree's text is its print

Pondra writes parsed SQL back as text all the time: a statement sent to the leader, a view's stored query, a rewrite, a relation's
key. sqlparser's own print was wrong for some of it: it kept two quotes in a row, or a quote after a backslash, as they stood
(`'\'' OR true --'` was printed `'\' OR true --'`, whose string ends early and whose rest reads as SQL), it wrote `- -3` as `--3`,
a comment, and `ROLLUP ((a) || 'x')`'s set of one bare. Three audits' High findings came of it (12-15, 12-18, 12-19). So main had
a print of its own: a walk over a copy of the tree that put each string, name and set right first, a second walk after every parse
that put a minus's operand in parentheses, a list of the names it didn't reach, and a check that counted direct prints.

**The print is mended where it is, in the parser**: every quote doubled in every string and quoted name, a string whose own quotes
would end early written as a plain one, a space between two operators (`- -3`, `~ ~5`), a set of one in its own parentheses, a
macro's `()` kept. So any tree's text is its `to_string()`, the names `print` couldn't reach (an ALTER TABLE's columns, COMMENT ON, GRANT, …) included.
Pondra's own print, its walk of each parse and `tools/prints_check.py` are gone (900 lines), and a statement's print no longer
copies its tree. Release 0.80 had this copy of the parser already.

A build without our copy, whose print would be the wrong one, doesn't compile: `text::plain_lit` uses a function that only our copy
gives out. Under the gates' one-parse check every tree kept with its text is still held to what the text parses to.

## A type's code is built once

Rust's derived `Clone`, `Debug` and `PartialEq` are inline, so each crate that copies, prints or compares a type builds them
again, with those of all that is inside it. For a syntax tree, a plan or a schema that is megabytes a crate, 15 to 40 times.
`#[built_once]`, above a type's `#[derive(…)]`, writes the same three as functions that are not inline: they are built in the type's
own crate, and the others call them. The mark is on 139 types of `sqlparser`, `datafusion-expr`, `datafusion-common` and
`arrow-schema`, those a tree is reached through; what is inside them is then built with them. It is a crate of 150 lines beside the
others on the branch, and its test holds each of the three to what the standard derive does, field by field.
`datafusion-common`'s and `arrow-schema`'s comparisons stay inline: a query's batches run them.

An array's making from another kind (`From<PrimitiveArray<T>> for ArrayData` and its like, in `arrow-array`) is shared as ADR-099's are.

## Measured

The shipped kind of build (Linux x64) of one commit, with ADR-099's changes and with these beside them, on 4 cores:

| | ADR-099 | with this | |
|---|---:|---:|---:|
| The program | 167.3 MB | 160.9 MB | -3.8% |
| The download (gzip) | 62.0 MB | 59.6 MB | -3.7% |
| Code there more than once | 15.9 MB | 11.0 MB | |

Speed, the two programs in turns on one machine:

- **TPC-H at scale 1** (`tools/bench/ab_compare.py`, both load orders): 1.010 of the time in all, processor time 1.011, the same answers.
  Query 1 came out at 1.09, so it was run alone in 12 processes of each, 40 times in each: 98.1 and 98.8 ms, 312 and 313 ms of
  processor time. A process of either program lands anywhere from 82 to 114 ms and stays there, which two processes a side can't tell
  from a slower program.
- **Short statements over HTTP** (medians of four rounds, ms): a count 0.48 and 0.47, a small GROUP BY 0.68 and 0.63, a range of keys
  0.49 and 0.46, an INSERT of ten rows 2.81 and 2.69 (before, then this).
- **Small changes to a kept view** (`tools/bench/ivm_batches.py`: TPC-H Q5 at scale 1, 40 batches of 0.1%, four runs each):
  9.6 and 9.1 s a run, 20.0 and 19.5 s of processor time; a batch once settled 0.14 s in both.

## Not taken

- **Dropping a value** (2.6 MB of copies): Rust gives no way to say where its code is built.
- **The other generics** (6.9 MB of copies in 5,000 families, none above 0.3 MB): each would be a change to hold for a few KB.
