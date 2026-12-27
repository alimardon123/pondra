# Raising DataFusion or Arrow, with our changes to them

Use this when a crate named under `[patch.crates-io]` in `Cargo.toml` gets a new version, or when our own change to one changes. Why we hold changes, and what they are: `docs/adr-099-datafusion-with-our-changes.md`, `docs/adr-102-the-parser-with-our-changes.md`, `docs/adr-150-hash-tables-of-half-the-size.md`, `docs/adr-157-a-plan-in-fewer-rounds.md`, `docs/adr-158-a-csvs-records-are-split-many-bytes-at-a-time.md` and `docs/adr-168-values-are-encoded-many-at-a-time.md`.

The changed crates are on a branch of this repository that shares no history with main and holds nothing else. Its first commit is the crates as crates.io publishes them (a crate that joins later comes in a commit of its own, as published), the ones after it are our changes, and both manifests (`Cargo.toml`, `web/Cargo.toml`) name the last commit in full. Never push to that branch again once main names its commit: a new version is a new branch, and a tag of its own holds each commit main has named, so an older checkout builds after the branch is gone.

1. See our changes: `git fetch origin LAST && git diff FIRST LAST`, where LAST is the commit the manifests name and FIRST is `git rev-list --max-parents=0 LAST`.
2. Make the new branch: `git switch --orphan`, the new versions' files from `~/.cargo/registry/src/*/CRATE-VERSION` (without `.cargo-ok`, `.cargo_vcs_info.json` and `Cargo.lock`), one commit that says "as published on crates.io". The licence and notice files stay.
3. Put our changes on top with `git cherry-pick`. A change the new version makes needless is left out. `built-once`, a crate of our own there, comes along as it is; a new type that a tree, a plan or a schema is reached through gets its mark.
4. Run the crates' own tests on the branch's files (a workspace of them all, with the same `[patch.crates-io]` by path), then check that nothing else differs: `python3 tools/crates.py patched --published` compares the files of the commit that each crate came with to the crate's own archive.
5. Name the new commit in both manifests, raise the versions, and run `cargo update -p CRATE` in the root and in `web/`.
6. `python3 tools/crates.py patched` says whether both lock files take the crates from there. When a version moved and the branch didn't, cargo takes crates.io's without a word, and our changes are gone: CI's plan runs this check.
7. The gates (`docs/agents/gates.md`), the program's size against main's, and an A/B (`docs/agents/ab-bench.md`).
