# ADR-142: An extension has clauses of its own

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-075 (the extension system), ADR-140, ADR-141

## Context

An extension could add functions and whole statements, but no word inside a query: `FROM clicks SESSIONIZE BY user GAP '30 minutes'` was refused by the
parser. ADR-075 refused such clauses, and said nothing was lost against DuckDB by it; DuckDB's parser takes them from extensions now. Pick P1 of the
review of 21 December: an extension claims a word, and rewrites the statement that has it.

## Decision

1. **`describe()` names clauses**, `"clauses": [{"word": "SESSIONIZE", "about": "…"}]`, and the part exports `clause(word, text, at)`: the whole
   statement, and where the word stands in it outside strings, comments and quoted names. It answers the statement in Pondra's SQL, or the same text
   where the word is no clause of its own (a column named so). Text in, text out: no plan or syntax tree of ours becomes a promise.
2. **It is read first.** `clauses::read` runs before anything classes the statement: what is planned, checked against rights, audited, cached and sent
   to the leader is the SQL it wrote. So no later step knows of clauses, and a leader that may load no extension still writes what a node with one was asked.
3. **It is read on the session's language's answer**, so a clause is Pondra's SQL only: in a Spark session its text is refused as before, never half read.
4. **One statement at its turn.** A script that installs an extension uses its clause in the next statement.
5. **What is kept is what it wrote.** A view, or a task whose statement isn't in quotes, answers on after UNINSTALL. A procedure's body in quotes is kept as written, and each
   of its statements is read as it runs. A SQL function's or macro's body in quotes takes no clause: it is refused as it is created (42601), and a column of the word's name goes in quotes there.
6. **The same text means the same everywhere.** The part is asked with nothing granted (no network, secrets, files or queries), and its settings are
   their declared defaults, so a clause can't answer one session one thing and another something else. Its answers can then be kept, by the part's hash, the word and the text.
7. **An answer is checked.** One statement, no longer than 1 MB or twice the text sent (54000), that comes back as it is when read again (eight rounds at most), and
   no other kind of statement: a query can't come back as a write, a SET or a COMMIT (38000). A door that only reads asks again of what
   the clause wrote (25006), so one that couldn't tell from the text sent (`WITH … INSERT … SESSIONIZE`) lets nothing through.
8. **INSTALL refuses a word that means something** (42710): SQL's keywords, Pondra's own, other databases' that are refused by name, a function's name, another extension's; and
   a function or statement that comes later may not take an installed clause's word. A word a later Pondra takes is Pondra's, and `pondra.statements` lists the extension's clause as shadowed.

## Consequences

- A lake whose extensions have no clause pays one look at a kept list: 526 instructions a statement, whatever its length (callgrind; a statement of the mix of key lookups, one-row INSERTs
  and joins it was counted in runs about a million). The list itself is now read again only after a commit that wrote more than rows, where each commit had the next query scan for it. With one, a statement is searched for the word, and only a statement that has it is tokenized and asked about.
- All of a statement's clauses share one call's time (`PONDRA_EXTENSION_SECS`), or its asker's `statement_timeout` where that is less.
- A node that may not load the extension (`PONDRA_ALLOW_UNSIGNED_EXTENSIONS`) refuses a statement with the word anywhere outside quotes (0A000), a column of that name too: it can't
  tell the two apart, and an answer with the clause passed over would be a wrong one. Quoted, `"sessionize"` is always the column.
- An error in a statement that a clause rewrote names what is wrong without a place in the text, since the text isn't the caller's.
- Two extensions' clauses may stand in one statement: they are read in turn, until none changes it.
- `EXPLAIN` shows the plan of the SQL a clause wrote.
- An extension can't take a word that is already SQL, change what a built-in clause means, or see a statement without its word.

## Rejected

- **A pass of the front, or the parser's own grammar:** the front runs after a statement is classed (a read, a write, a script), which a text no one can parse can't be.
- **A session setting that turns clauses off:** `UNINSTALL` does, and a statement would then mean two things.
