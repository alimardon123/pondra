# ADR-177: an append refuses a name the table lacks

*Accepted 2026-12-26 (the coordinator's pick on this lane's recommendation; the owner may still change it before 0.91.0).*

## The problem

`/append` left out, with no error, a key the table has no column for. A feed that sends `{"id": 1, "amuont": 5}` was
answered as if all was well, and every row was kept with its amount null. SQL's INSERT has always refused the same row, and
so do COPY and COPY INTO of a CSV file. The docs warned of it, which is not a cure.

## The decision

1. **A name the table has no column for is refused at the row doors**: `/append` on a node and in a page, and Flight's
   `DoPut` (ADBC's ingest too). It is `42703`, in INSERT's own words, and nothing of the batch is written. A STRUCT's field
   that its column hasn't is refused too, however deep, as its value was lost the same way. So is the old name of a renamed
   column, which ADR-022 left out: a writer from before the rename learns of it from its first batch.
2. **`ignore_unknown=true` keeps the old way** for a feed with more in its rows than the table keeps: a parameter of
   `/append`, `ignore_unknown=True` of Python's `append`, `{ ignoreUnknown: true }` of JavaScript's. The refusal names it.
   `DoPut` has no such option: an Arrow sender selects the columns it sends.
3. **The table is looked at again before a refusal.** A column just added through another node may not be in this node's
   catalog yet. Such a row lost its value without a word before; now it is kept.
4. **Kafka stays as it is**: a record's key with no column is left out. A topic is written by others, for several readers, and
   its envelopes (Debezium's, Connect's) carry fields that are not the row's. COPY INTO's JSON files stay as they are too, for
   the same reason, as their docs say.

A user with grants is told the name they sent and not the table's columns, which they may not all read.

Python lost values in one more place, found with this: a list of dicts became a table of the first dict's keys alone (so
does pyarrow's `from_pylist`), and a key that only later rows have was dropped. It is a table of every row's keys now, as
JavaScript's was: `write_table`, `from_arrow`, PySpark's `createDataFrame`, a Python function's rows, and an answer's
`to_arrow()` where pyarrow reads it from JSON.

## What it costs

Nothing for rows that fit: the JSON reader looks each key up already, and an Arrow stream's schema is checked once.
