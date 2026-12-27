# ADR-209: a plan of prod needs no secret of prod's

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-060 (plan and apply), ADR-135 (a plan that waits for approval) ·
**From:** the team workflow design's X8

## Context

A copy of prod has none of its secrets, users or attachments, so a rehearsal can't show what an apply does to them: only a plan on prod itself can. But `pondra plan prod`
stopped on a machine without the values of prod's secrets, which is every machine but CI's, and rightly so. And a secret whose value had changed was listed as made.

## Decision

1. **A plan and a status go on without a secret's value.** The node knows which names pondra.toml declares and which came with the ask. For each that didn't, the plan notes
   that whether its value changed isn't known. A changed statement is still seen: it is compared, without values, with the files the last apply kept.
2. **Such a plan is to read, not to apply**: its id is another than an apply's. An apply, a test and a capture need every value, at every door.
3. **A secret that changed says so**: `its value or its statement changed`. No step or note says the value or its hash. The plan that CI sends has the values, so the
   plan that waits for an approval says it for sure, and `pondra approve` prints that one.
4. **Only who may apply has values compared.** A plan is a read, and its caller sends the values, so a reader could try guesses: a reader's are left out.

## Not chosen

- **Keeping a hash of each value where a reader could compare it.** A short secret is found from its hash by trying. A plan's id still covers the
  hashes (it must change with them), beside every file: who has the files and the steps could try short values against it. Use long ones.
