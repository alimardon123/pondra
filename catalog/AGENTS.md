# catalog/: the catalog floor

The store and its log, tables' records, files and manifests, kinds, names and the key-value catalog in the bucket
(`catalog/src/`). It was cut from `src/` as its own crate at the redesign's step 16. The floors
lint is `tools/layers.py`: the catalog uses `base/`, never `src/`. The lake's on-disk layout is
`docs/lake-format.md`.

## Rules here

- Raising `format::FORMAT` (`catalog/src/format.rs`): move `FORMAT` and its comment in `tools/upgrade_check.py` too
  (its "later build" poses as FORMAT + 1), and run `python3 tools/upgrade_check.py format --new <binary>` (the upgrade
  job). A format a lake moves to by itself (`by_itself`) also moves where a new lake starts (`first()`):
  `tools/upgrade_check.py` and `tools/forms_check.py`'s `FIRST` expect that number. A new format is main's FORMAT + 1
  when it lands, and a format that waits for first use never moves on by itself.
- A new field on a record the catalog keeps (a table's entry, a `DataFile`, a commit) has serde defaults and
  `skip_serializing_if`: older nodes read it, and a missing one keeps the old meaning (the upgrade job, judgment).
- A new rights prefix (`kinds::RIGHTS` or another `records::Rights` entry): add it to the list in
  `src/built_tests.rs`'s `the_rights_are_marked_by_their_owners` (unit tests).
- Each kind of catalog entry has a prefix of its own (invariant 104; `harness.py registry`).

## Invariants, by topic

- `docs/agents/invariants/commits-and-reads.md` (34): the log and the sequencer, the catalog store, replicas, terms and the lease, the lake's format, the bucket's request budget (`store.rs`, `log.rs`, `terms.rs`, `format.rs`, `replica.rs`, `cluster.rs`, `budget.rs`)
- `docs/agents/invariants/files-and-tiering.md` (27): tiering rounds, folds, merges and compactions, manifests and sketches, a table's past, background work (`tier.rs`, `manifest.rs`, `sketch.rs`, `file_formats`, `past.rs`)
