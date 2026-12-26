# ADR-140: An extension says what it requires

**Date:** 2026-12-26 · **Status:** accepted, built · **Builds on:** ADR-075 (the extension system), ADR-068 (what 1.0 keeps)

## Context

An extension can answer with SQL, and that SQL can call another extension's functions or keep objects of its kinds. Nothing said so: a
`tiles` built on `geo` installed without it and failed at its first call, and `UNINSTALL geo` broke `tiles` without a word. A
whole ecosystem of extensions, each building on the last, needs the lake to know (pick P2 of the review of 21 December).

## Decision

1. **`describe()` may say `"requires": [{"name": "geo", "version": ">=1.2, <2"}]`**, in the kit `.requires("geo", ">=1.2, <2")`. The
   record keeps it, and `extensions()` and `SHOW EXTENSIONS` show it in a column of its own.
2. **A range is comparators apart by commas** (`>=`, `>`, `<=`, `<`, `=`), a bare version (Cargo's caret) or nothing (any version). It
   compares the three numbers alone. A pre-release is passed over, and a range has no `||`, `~` or `*`: what two short rules
   can't say is said with comparators.
3. **`INSTALL` refuses, and never fetches.** An extension whose requirement is missing is refused with the `INSTALL` to write first
   (42704), and so is one that finds another version (55000), one that would leave an extension already there unmet (2BP01) and a cycle
   (42P17). Each extension's `INSTALL` grants it hosts, secrets and files, which only a person can say, so none is installed on
   another's word.
4. **`UNINSTALL name [RESTRICT]` is refused while another requires it or its kinds have objects** (2BP01), and
   **`UNINSTALL name CASCADE`** takes those extensions and the objects of all their kinds in one commit, and names them in its notice.
   Postgres's `DROP EXTENSION` has the same two words for the same two answers.
5. **The leader checks**, against the catalog it writes to. Running an extension asks nothing more, so a call costs what it did.

## Consequences

- A record kept by a Pondra that didn't read `requires` has none. The extension goes on working after an upgrade, and `INSTALL` of the
  same file again keeps what it requires.
- While a cluster is upgraded, an older leader doesn't know `CASCADE` and refuses the `UNINSTALL` as it did before.
- `CASCADE` takes an extension's objects with no copy kept: `UNDROP` doesn't bring them back, as a `DROP` of one doesn't.
- `pondra apply` keeps no extensions yet. When it does, it installs them in the order `requires` gives.
