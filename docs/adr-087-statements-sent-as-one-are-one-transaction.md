# ADR-087: Statements sent as one are one transaction at the Postgres door

**Date:** 2026-12-22 · **Status:** accepted, built · **Builds on:** ADR-036 §5 (a transaction is a session's and one
commit), ADR-067 (READ COMMITTED with row locks). **Replaces:** for the Postgres door, ADR-023 §6's scripts, whose
statements each commit as they end.

## Context

A client of Postgres sends several statements as one in two ways: a Query with `;` between them, and a pipeline of the
extended protocol up to its Sync. Postgres writes them together or not at all, with no `BEGIN` said. Here each committed
as it ended. So a migration sent as one Query that failed at its third statement left the first two behind, and a
driver's batch that failed in the middle left half of it, where the same program on Postgres left nothing.

## Decision

1. **Their writes are one transaction**, begun by the first statement that writes (`txn::together`) and landed at their
   end in one commit (`txn::land`): a Query's before its last CommandComplete, a pipeline's at its Sync. An error, a
   cancel request or a client that goes first drops them all. Reads alone begin nothing.
2. **It is none to its client.** ReadyForQuery says `I`, `SAVEPOINT` and `COMMIT AND CHAIN` are refused (25P01), and
   only the node's own idle limit bounds it. A `BEGIN` makes it the client's from there on. A `COMMIT` lands it and a
   `ROLLBACK` drops it, and what follows either begins another.
3. **A statement sent alone goes as before**, at the same cost but a load and a compare. An Execute is alone when its
   Sync stands behind it in what was read already; a Query's last statement is, when nothing before it wrote.
4. **What the transaction can't hold runs by itself** (`txn::apart`): what came before it lands, it runs as it does when
   sent alone, and what follows begins another. It is never refused for its neighbours, and no notice is sent. An error
   after it says in its DETAIL what stays written.
5. **It runs at the session's level, READ COMMITTED by default, and takes the row locks any transaction takes**, held
   till the end. So an UPDATE that works beside other sessions still does: they wait for each other, as in Postgres. A
   write whose rows no lock covers would be refused at the end (40001) for a change it never met before. Those run by
   themselves, by rule 4.
6. **A Query is read whole before its first statement runs.** One that no parser takes refuses them all. What each
   parsed to is kept for its run, so nothing is parsed twice.

By rule 4, these run by themselves: an UPDATE, DELETE or MERGE that the leader works out (a table with no key, one with
an enforced UNIQUE, one that a view joins or is kept from each change of, a MERGE of many rows), a write of more than 10,000 rows of a keyed table, an
INSERT … SELECT into a table with no key (its rows stream into files), COPY FROM STDIN, a WITH of several writes, a
TRUNCATE of several tables, a CREATE TABLE … AS or a FOREIGN KEY after another write, views and the rest of DDL a
transaction doesn't keep, CALL and DO, a write to an attached database, a folder or a table another format keeps, and
whatever an extension adds. So does what comes once the statements hold a quarter of the node's memory for queries: what
they hold lands, and the next begins another.

## What still differs from Postgres

- A Query or a pipeline with one of those in it isn't all or nothing. Its error says so.
- A read before the first write isn't part of it: `SELECT … FOR UPDATE` there locks nothing, and `DECLARE CURSOR`
  without `HOLD` is refused.
- A materialized view shows a held write only once it has landed, as in any transaction here.
- The syntax check ahead covers the first 64 KB of a Query, in Pondra's SQL alone. A statement in the extended protocol
  is read as it runs, and its error drops the pipeline's writes.
- What the statements changed of the session's temporary tables lands or goes with the rest (since 12-27: invariant 665).
- A script over HTTP, MCP or Flight commits a statement at a time, as before: ADR-023 §6 stays for them, and `BEGIN; …;
  COMMIT` is how one is all or nothing.

## Consequences

- Four things that went through before may fail. A keyed row that a held UPDATE changed, and then a writer that takes no
  row locks (a MERGE of many rows, a COPY, a loading door), refuses the whole with 40001. Two sessions that change the
  same rows in opposite orders meet 40P01, as in Postgres. A CREATE TABLE whose name another session takes meanwhile is
  42P07 at the end (Postgres has the other wait). A pipeline left without its Sync past `PONDRA_TXN_IDLE_SECS` is ended
  (25P03).
- A pipeline of a thousand one-row INSERTs is one commit where it was a thousand, each waited for before the next began.
  Its rows wait in memory till the Sync. It hasn't been timed.
- A client that goes before its Sync leaves nothing of its pipeline.
- A read after a held write runs on its node alone, as in any transaction, where it was spread before.
- `a_querys_statements_are_all_written_or_none` and `a_pipelines_statements_are_all_written_at_its_sync_or_none` hold
  each line to what Postgres 16 answers. Invariant 508.
