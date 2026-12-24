# The local gates before a pull request

Use this before a pull request opens, and again before each push to one that is open.

1. Build the release binary with `cargo build --release`. A green unit suite doesn't prove it builds, because dev-dependencies compile only into the tests.
2. Run the whole unit suite, as CI does, not only the tests of the module that changed. Use the release profile: a debug build's whole run overflows the stack on nested statements. The commands and the stack and seed settings are in the root `AGENTS.md` ("Build, test and the gates") and `src/AGENTS.md` ("Tests").
   While you still change the code, build and run its tests with `python3 tools/quick.py NAME…`: one place for every worktree, the compiler's work kept between builds. A rebuild takes 1 to 2 minutes, one after a change to `base/`, `catalog/` or `platform/` about 6. `--program FILE` builds the program itself, 2 to 4 minutes after a change, for harness sections (`PONDRA_BIN=FILE`) and A/B measures; its docstring has the times.
3. Keep the test rules in `tests/AGENTS.md` in mind. A filtered `cargo test` passes when nothing matches, so find the new test's own name in the output.
4. Run the five static gates on every branch of a stack, not only the top one:
   - `tools/layers.py` (the floors),
   - `tools/scope_check.py` (scope and node work),
   - `tools/per_node_check.py` (nothing outlives its node),
   - `tools/scans_check.py` (no new hand-written catalog scan),
   The root `AGENTS.md` gives each command and its `--baseline` form.
5. Read the whole output of `tools/layers.py`, and judge it by its exit code. A failure prints `new:` or `more:` lines, then a summary line, and exits 1. A hint to run `--write-baseline` prints only when uses went away. That hint is not a failure.
6. Fix a failure in the code, never in a baseline. Nest a new module under a gated one, or add a registry section. Never raise a baseline to pass. The rules are in `src/AGENTS.md` and `tools/AGENTS.md`.
7. Run the harness sections and checks that the change touches. `docs/agents/tests.md` says what each one covers; `tools/impact.py` decides which of them CI runs for the change.
8. Check what else the change moves. The rules for each case live in the file named, not here:
   - raising `format::FORMAT`, or a new rights prefix: `catalog/AGENTS.md`;
   - a new kind or part: `docs/AGENTS.md`;
   - a new harness section, or one 20 s longer: `tools/AGENTS.md`.
