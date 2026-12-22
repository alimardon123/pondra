# ADR-084: A lost session is said, never replaced

**Date:** 2026-12-22 · **Status:** accepted, built · **Builds on:** ADR-036 (sessions, their transactions and temporary
tables), ADR-079 (what a client hears when a node stops). **Replaces:** the idle time of sessions a door ends itself.

## Context

A session is kept on one node: its settings, temporary tables, variables and open transaction. A node answers
`x-pondra-session: held` while it keeps one, and a client keeps to that node meanwhile. But nobody told the client when
the node no longer kept it. A node that was started again at its address, as every follower is when its leader changes,
or that ended the session as idle, took the next statement into a new, empty session. Three things were seen on 12-21:

- A transaction lost its first half. The node was started again after BEGIN and an INSERT; the second INSERT ran by
  itself and was committed, and COMMIT answered ok.
- An INSERT went to another schema, since the session's `SET search_path` was gone.
- A Postgres connection that sat an hour lost its settings and temporary tables without a word, though it was open.
  Postgres ends them with the connection only.

Two more came from the same code. A session was ended as idle in the middle of a statement that ran longer than the idle
time. And a statement with a transaction of its own (a data-modifying WITH, RETURNING, a TRUNCATE of several tables) that
was cancelled midway left that transaction open in its caller's session.

## Decision

1. **The client says what it was told.** With each request to a node that answered `held`, a client sends
   `x-pondra-held: 1`. A node that doesn't keep the session refuses it with 08006 before anything runs, without the held
   header. A client that sends no such header is served as before.
2. **After that the client starts anew.** It drops the node and takes a new session id, since the old one's transaction
   may still be open on a node that only couldn't be reached, and asks that node once to end it. The error says that the
   node is gone and that the session's transaction, settings and temporary tables went with it. A refusal that carries the
   held header is the statement's own: it is raised as it is, and never sent again.
3. **Told `held`, a session is kept** until it ends or goes idle, one that holds only a transaction too.
4. **Only a session that a client names by an id goes idle** (HTTP, MCP, Flight SQL), since nobody tells the node that
   such a client is gone. A Postgres connection's session ends with its connection, and a script's own with the script.
   A session that is answering its client isn't idle, and its idle time starts when the answer ends.
5. **A transaction that a statement begins for itself ends with that statement**, however it ends.
6. **A transaction whose node is gone is a failed one to a DB-API client**: every statement but a rollback is refused
   25P02 until it rolls back, so the next one never runs by itself.

## Consequences

- One more request header, which only clients with a held session send, and one lookup in a map on the node for it.
- An application sees 08006 where it saw a wrong result. SQLAlchemy's dialect says such a connection is dead, so its pool
  opens another.
- A Postgres connection that is open and unused keeps its temporary tables' memory for as long as it is open, as in
  Postgres. The connection limit and the temporary tables' own limits bound it.
- Invariant 500. Unit tests: `temp::tests::only_a_session_a_client_names_goes_idle` and `a_scripts_session_ends_with_it`;
  `node::tests::a_session_its_node_lost_is_refused_not_run` and `a_dropped_writes_own_transaction_ends`. The harness's
  `temps` section and `resilience clients` check it through the doors, with a node killed in the middle.
