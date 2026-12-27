# ADR-135: a database that waits for an approval runs only the plan an approver accepted

**Date:** 2026-12-26 · **Status:** built (the engine, the SQL and HTTP doors, `pondra apply` with its exit 3 and `--tag`, `--change`, `--emergency`, `pondra approve` that prints the plan, the Python and JavaScript clients; see Consequences for what is left out) · **Builds on:** ADR-047 (environments and branches), ADR-058 (an environment is a server), ADR-134 (one strict pondra.toml), ADR-028 (one vocabulary)

## Context

An apply re-plans and runs in one go. Nobody sees production's plan before it happens, and the record's `approval` is never set. The gate for a protected database is whoever holds APPLY, and the same person often writes the change and runs it. Pondra's gate should be the same from CI, a laptop or the console, and should not depend on who is at the keyboard.

## Decision

1. **A plan's id covers all that was asked.** `Plan.id` was a hash of the steps, the refusals and the database's time. It now also covers the project's files, its environment, `prune`, and each secret's name and hash, canonically ordered. `Plan.asked` is the full 64-hex hash; the short id (16 hex) is for people. A changed `$value`, test or secret therefore makes a new plan.
2. **`approval` is a setting of its own.** `ALTER DATABASE db SET (approval = true|false)` and `(self_approval = false)` sit beside `protected`, with the same rights, stamp and audit class. `approval` implies `protected`: a database that waits is protected too, so direct statements, the rights check and the audit follow. Lifting `protected` while `approval` is on is refused. `protected` alone needs no approval. A branch never copies the setting. `[env.X] approval = true` turns it on after an apply that succeeded; removing the key never turns it off.
3. **A plan that waits is kept.** On an `approval` database an apply that changes something is kept as `pa/<id>`, with its files as one object (`files/.deploys/plan-<id>.json`), written first. The answer is `{"waiting": id, "ok": false, "steps": …}`, and an older client fails on it rather than claims success. An apply with nothing to change is not kept, and runs as before.
4. **The leader decides, not the caller.** `applies::keep` is the one writer of the kept plan and of its approval. An approval is refused when the plan is unknown, when the database changed since the plan was made, or when `self_approval` is false and the approver made the plan. Approving twice changes nothing. A claim (an apply) on an `approval` database is refused unless its plan is kept and approved, of the same project and the same `after`, or its kind is `emergency`. The record's approval is copied from the kept plan, not from the caller. The claim's commit checks, writes the record and deletes the kept plans under the leader's lock, so two claims of one approved plan have one winner.
5. **The names come from who is signed in.** The requester's name is taken from the sign-in and not from the JSON it sent. APPROVE itself is checked on the node asked, before anything is sent.
6. **Approving.** `CALL approve('<id>', note => '…')` and `POST /approve {"plan": id, "note": …}` (beside `POST /apply`) need APPROVE on the database (`GRANT APPROVE ON DATABASE prod TO leads`), or they run as whoever runs the nodes, or the lake is open. A superuser without APPROVE is refused. Each writes one audit line of class `role`. Applying a kept plan is `CALL apply(plan => 'id')` or `POST /apply {"plan": id}`: the caller still needs APPLY, and the files are read from the kept plan. A plan that uses secrets is refused by name, because they come from the machine that applies it.
7. **The rule is one function.** `apply::protected_right` decides who may apply or approve on a protected database: a user holding the right, whoever runs the nodes, or an open lake. `authorize` and `approve` both call it.
8. **Emergency.** `kind = "emergency"` with a reason is an apply with no approval, for whoever runs the nodes or an open lake, on every database, and it always needs its reason. Anyone else's use of the kind is refused (42501), so a follower behind on the setting can't let one through.
9. **A dirty tree is refused.** On a protected database an apply needs a commit: a tree with changes that aren't in one is refused (55000). An emergency, and a database that isn't protected yet, are let through as before.
10. **A spent approval.** A claim uses the approval up, whether the apply then succeeds or not. When the newest apply failed or stopped and was an approved one, the waiting answer and the refusal say so, and approving the new plan finishes the work.
11. **What is kept, and who reads it.** A kept plan's files are one object. `GET /files/…` and `files('…')` refuse a file under `files/.deploys/` to a caller who may not see code (42501), as they refuse a routine's code. `pondra.plans` (id, project, env, commit, caller, time, steps, approver, approval time, note) shows steps' SQL to whoever may see code, and others see what changes and its name. `pondra.applies` gains plan, kind, tag, run, change, reason and approver at its end.
12. **Format 39.** Turning `approval` on for the first time raises the lake's format to 39, as formats 9 to 12 were. The first use raises it; a lake never goes back. Every node must be upgraded before that, because an older node refuses a format it doesn't know. A lake that never turns `approval` on keeps its format.

## What changes for a lake and its users

- A protected database that gets `approval` moves to format 39. Upgrade every node of the cluster first.
- An apply to an approved database no longer runs in one go: the first `pondra apply prod` prints the plan and waits. Someone with APPROVE runs `pondra approve <id> --env prod` (or `CALL approve('<id>')`), then the apply runs again.
- Emergency applies are recorded with their reason, the approver's name is empty, and both are in `pondra.applies`.

## Consequences

- A production change is one that an approver accepted, for the plan as it was made. A changed file, value, test or secret needs a new approval.
- An approver who also made the plan is refused when `self_approval` is false.
- The approval is spent by the apply it starts. A failed apply needs a new approval for the new plan, which is the point.
- Tests: `applies` (the id, `keep`, the claim's refusals, the spent approval, the kept plan's deletion), `apply` (`protected_right`, `approve`), `protect` (the setting and its fields, a protection written before), `files` (a kept plan's files shown to code's readers only), `rights` and `users` (GRANT, SHOW GRANTS and REVOKE name APPROVE), `envs`, and the checks in `tools/project_check.py` (section "approval") and `tools/environments_check.py`.
- Left out, on purpose: the prod job in the CI workflow does not yet treat exit 3 as done with a notice. That is the CI workflow's part, and it comes with W4. Until then a CI job that applies to an approval database stops on exit 3 with its plan printed.
- Checked by `tools/project_check.py` on a live node: the approval, the failed-midway spend (§10), tag, change and run recorded, `pondra approve` printing the plan, and `--emergency` refused to an APPLY holder. Not checked there: an emergency from whoever runs the nodes (its operator's key is not in that check), and the kind and reason it records.
