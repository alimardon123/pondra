#!/usr/bin/env bash
# Builds the extensions `src/wasm.rs`'s tests load, to tests/fixtures/extensions/: tests/extensions/words (words-0.1.wasm,
# scalars and tables), tests/extensions/clocked (clocked-0.1.wasm, the clock and the log: E5), extensions/hello
# (hello-0.1.wasm, written with the kit, extensions/kit: E4; tools/smoke.py runs it on every platform), tests/extensions/widgets
# (widgets-0.1.wasm, a kind of object and its statements: step 15-5), tests/extensions/folds (folds-0.1.wasm, an aggregate: step
# 15-5c), tests/extensions/csvw (csvw-0.1.wasm, a file format: step 15-6), tests/extensions/fetched (fetched-0.1.wasm, requests:
# step 15-4), tests/extensions/tuned (tuned-0.1.wasm, settings, with the kit: step 15-4), tests/extensions/keyed
# (keyed-0.1.wasm, secrets, with the kit: step 15-4), tests/extensions/peeked (peeked-0.1.wasm, files, with the kit:
# step 15-4), tests/extensions/leans (leans-0.1.wasm, requirements, with the kit: P2), tests/extensions/chores (chores-0.1.wasm, jobs, with the
# kit: P3), tests/extensions/sessions (sessions-0.1.wasm, a clause, with the kit: P1), and needs-later.wasm from
# tests/extensions/needs-later.wat (a part needing a capability this Pondra doesn't offer). Needs the wasm32-unknown-unknown target
# (rustup target add wasm32-unknown-unknown) and wasm-tools (cargo install wasm-tools). Built for the bare target and made a
# component here, so a part imports only the capabilities it uses: no WASI, as ADR-075 §2 asks. It never writes `released/`:
# those parts were built for an earlier Pondra and stay as they were, so each build proves it still loads them
# (docs/extension-contract.md).
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
target="${CARGO_TARGET_DIR:-$root/target}/extensions"
out="$root/tests/fixtures/extensions"
mkdir -p "$out"
for crate in tests/extensions/words tests/extensions/clocked extensions/hello tests/extensions/widgets tests/extensions/folds tests/extensions/csvw tests/extensions/fetched tests/extensions/tuned tests/extensions/keyed tests/extensions/peeked tests/extensions/leans tests/extensions/chores tests/extensions/sessions; do
  part="$(basename "$crate")"
  (cd "$root/$crate" && CARGO_TARGET_DIR="$target" cargo build --release --target wasm32-unknown-unknown)
  wasm-tools component new "$target/wasm32-unknown-unknown/release/$part.wasm" -o "$out/$part-0.1.wasm"
  wasm-tools validate "$out/$part-0.1.wasm"
done
wasm-tools parse "$root/tests/extensions/needs-later.wat" -o "$out/needs-later.wasm"
wasm-tools validate "$out/needs-later.wasm"
ls -l "$out"
