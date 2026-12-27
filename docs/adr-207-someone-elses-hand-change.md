# ADR-207: an apply from a working tree stops on someone else's change

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-060 (an apply makes the database as the files say), ADR-134 (status and capture) ·
**From:** the team workflow design's E15

## Context

In a small team people also work directly in a shared stage: one changes a view in a SQL client, another applies the project from their own
folder. An apply makes every declared object as the files say, so the second person's apply took the first one's work away without a word to either.
Where the file hadn't changed, the statement it replaced is kept in the apply's record, but nobody was told to look there; where it had, not even that.

## Decision

1. **An apply of files that aren't committed stops on an object that someone else changed outside an apply** since the project's last apply: a changed tree, or no Git at
   all. The refusal is a line for each object, with who and when, and names the ways on: `pondra capture NAME` keeps the change in the files, a commit agrees on the
   files, `pondra apply --force` replaces it. The plan says the same.
2. **What was agreed on goes on**: an apply of a commit, a CI job's, an approved plan's, and an emergency's. It replaces the hand version and keeps it in its
   record, whether or not the file changed too.
3. **Your own hand change is yours to replace**: no stop. Who it was comes from `pondra.history`. An open server tells nobody apart, so nothing stops there.
   Where it has no row (it is off or trimmed, or this is a clone, which has none of its base's), nothing stops, and the plan notes that who changed it isn't known.
4. **Names are for those who may read them**: a superuser and an APPLY holder read who and when; anyone else's plan says "someone else".
5. **One rule at every door**: the node decides, and `force` goes with the ask (HTTP, `CALL apply` and `CALL plan`, the clients). `--watch` passes it to its first apply only.

## Not chosen

- **Who made each object's last change, kept with the object.** It is exact and never trimmed, but a new field of every object's record for one message;
  the history has it for its days.
- **`[env.X] editors = role`.** A `GRANT` says already who may change a stage's objects by hand, and `protected = true` says that only an apply may. A second list in
  pondra.toml could disagree with both.
- **A lock on an object while someone works on it.** Forgotten locks stop more work than they save; a branch is the place to work alone.
