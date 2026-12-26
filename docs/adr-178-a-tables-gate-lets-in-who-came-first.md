# ADR-178: a table's gate lets in who came first

**Date:** 2026-12-26 · **Status:** accepted, built · **Goes on from:** ADR-067 §7

A `COMMIT` closes the gate of each table it writes (`locks::close`): it waits for the appends in flight there, of `UPDATE`s, `DELETE`s and
`INSERT`s outside a transaction, and the ones that come meanwhile wait until it has landed. Both sides found out by looking again every
50 ms. And `COMMIT`s share a flush, so where a few clients commit all the time, the next one has closed the table before the last one opens
it. An `UPDATE` outside a transaction, which only looked now and then, found it closed nearly every time:

| updates a second, one table of 20,000 rows | outside a transaction | in one |
|---|---|---|
| 8 clients outside | 2,890 | |
| 8 clients in transactions | | 2,142 |
| 4 and 4 | **7** | 1,055 |
| 1 and 1 | **18** | **18** |

Any program mixes the two: a request in a transaction beside a job that updates a counter.

## In turns

Closers and the appenders that find a table closed are numbered as they come.

- **An appender is let in once every closer that came before it has opened.** Whoever opens the table lets it in, so it doesn't race the
  next closer.
- **A closer waits for the appenders that came before it**, as it waits for the appends in flight, and no longer.
- **Both are told**, by who opens and by who leaves. The look every 50 ms stays for what tells no one, a lease that lapsed.
- **A `COMMIT` lets who waits at the gate by before it takes its turn of the lake's lock** (`locks::let_by`). In its turn it would wait
  for them, and for the flush they wait for, with every other table's `COMMIT`s behind it.

So each side waits for one turn of the other, never more. The 5 seconds after which a closer gives up (40001) count once no closer that came
before it is left: that one's flush may take as long as the store does. A closer holds its table's gate once: a second close by the same writer would
wait for appenders that wait for its first (`change::run_once`'s second try keeps the gate it has).

## Measured

@@TIMES

## Checked

`cargo test --lib locks::` (`a_closed_table_admits_no_new_appender_until_it_opens`, `a_gate_is_passed_as_soon_as_it_can_be`: twenty rounds
under a clock that moves only while everyone waits), `harness.py autocommit`'s gate check.
