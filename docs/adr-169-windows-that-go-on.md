# ADR-169: a view's windows go on from each key's last row

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-120 (first rows kept from the change), ADR-164 (which tables' rows only add), ADR-145 (a run that adds to the last one's rows)

## Context

A view of a running total, a row's place or the value before (`sum(n) OVER (PARTITION BY account ORDER BY at)`, `row_number()`,
`lag(price)`) was kept by key: a commit's rows name their keys, and every row of those keys was read from the table, its windows worked
out again and compared with the view's rows, to write the few that are new. With a thousand accounts that is a thousandth of the table for
each row that came. With one account, or a total over all the rows, it is the whole table for every commit:

| View of 5 million orders, 4 cores | CPU of a commit of 1,000 |
|---|---|
| a running total per customer (100,000 of them) | 135 ms |
| the time since each customer's last order (`lag`) | 165 ms |
| a running total over all of them | 9,670 ms |

## Decision

Rows mostly come in the order the windows read them. A row past its key's last one changes no row there is, and what it answers follows
from the key's last rows as the view shows them:

| Window | Goes on from |
|---|---|
| `sum`, `count`, `min`, `max`, `first_value` from the first row to this one, `row_number()` | the last row's answer |
| `lag(x, n)` | `x` in the last `n` rows |
| `sum`, `avg`, `count`, `min`, `max`, `first_value` over `ROWS n PRECEDING` | `x` in the last `n` rows |

So a run reads the rows that came, and from the view the last row (or the last `n`, up to 100) of each of their keys. It works the windows
out over those few together and adds the new rows. It reads nothing of the table, and nothing of the view is replaced.

- **Which views.** Windows of one PARTITION BY and ORDER BY, over rows that a table's new ones only add to (one table, or a join by the
  rule of ADR-164), where the view shows the partition's and the order's columns, each running answer, and the column a `lag` or a moving
  frame reads. `EXPLAIN CREATE MATERIALIZED VIEW` and `pondra.flows` say which it is.
- **A row that comes late**, before or beside a row its key has, moves every row after it. Its run works the keys out from the table, as
  before. The next run then doesn't look whether its rows go on, nor the next two after another late one, up to eight, so a table whose rows
  never come in order pays for the look at one run in nine.
- **Rows tied in the order.** A total by the window's own frame (`RANGE`) is one for all the rows of a tie, so any of them will do. A place,
  a `lag` or a `ROWS` frame reads one row at a time, and which of two tied rows came first is only known where the view shows its
  `row_number()`. Where it doesn't, a key whose last rows are tied is worked out from the table.
- **An update or a delete** works the keys out from the table, as before.
- **The rows are exact.** The run starts from rows that are exactly its last run's (`exact_mark`, invariant 616), so no row is added twice.
- **Not a running total of a `FLOAT` or a `DOUBLE`.** Adding in another order gives other last digits, and a view must answer what its
  query does.

## Rejected

- **A state kept beside the view** (each key's last total): one more table to write, to clean and to keep in step, when the view's own last
  row says the same.
- **Late rows worked out from where they fall**, not from the key's first row: the view would have to be read from there on, and
  most of the cost of such a commit is the rows after it. It may come if tables that need it turn up.
- **`rank()`, `dense_rank()`, `ntile()`, `lead()`**: a rank needs how many rows its key has, which the view doesn't show, and a `lead`
  changes the row before. They stay by key.

## What it gives

CPU of a commit of 1,000 orders beyond its own 10 ms, the middle of eight, in ms:

| View of 5 million orders, 4 cores | before | now |
|---|---|---|
| a running total per customer | 135 | 75 |
| the time since each customer's last order (`lag`) | 165 | 80 |
| a running total over all of them | 9,670 | 10 |

What is left of the first two is one read of the view, 5 million rows, for the last row of a thousand customers: an index on its key would
make that a lookup. `tools/random_views.py` has six such views among its shapes, each beside its query after random writes, late rows and
changes among them.
