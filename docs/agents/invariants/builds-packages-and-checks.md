# Builds, packages and the checks

The invariants to read before changing the release binary, the brand, sqllogictest exceptions, what 1.0 keeps, pinned paths (`tools/`, `brand/`, `docs/surface.json`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

48. **The Linux release binary needs nothing newer than glibc 2.17.** A dependency that links a
   newer glibc symbol stops the wheel from installing on older systems.
   `anywhere_check.py --docker` runs the binary on CentOS 7 and Ubuntu 22.04; check `objdump -T
   <pondra> | grep -o 'GLIBC_[0-9.]*' | sort -V | tail -1` after adding one.
144. **The brand has one source** (`brand/`): nothing else draws the mark or is a logo or favicon;
   the console and the site take it from there. `tools/brand_check.py` (the repository, `--node`,
   `--site`).
191. **sqllogictest exceptions are named, never a bucket** (`tools/slt_check.py` `EXCEPTIONS`): a
   failure left out of the pass rate matches a rule with its reason (plan text, a write explained,
   what the runner makes in Rust, the node's memory, microseconds, an order no query asked for).
   A new kind gets a name and a reason, or it is a failure.
371. **What 1.0 keeps is a file the build checks** (`docs/surface.json`, `tools/surface.py` in
   `build.yml`'s suite; ADR-068). The command line, HTTP routes, SQL functions and system tables,
   SQLSTATEs, kinds, metrics and the clients' names are read from the build. Until 1.0 the check
   reports (0.80.0 promises no compatibility: the owner, 11-02). From `--write --promise` on, a
   name added fails until the file lists it, and a name gone fails, unless it was deprecated and
   the release is a new major.
487. **Every pinned statement takes the path `tests/paths/choices.txt` says** (`chosen.rs`, P1, step 8). The phase that
   answered it (a key lookup, remembered, a run), here or spread (and the shuffle), and its plan's choices: each scan
   (hot, a file format, the log tail; filtered, a dynamic filter (a join's keys, a top n's bound), a first n), join (kind, partition mode, whether it
   filters its probe side), sort or top n, aggregate (its input's order) and operator of ours, without the numbers that
   move from run to run, as a warm node takes it (the statements run until two runs agree, the hot columns they started
   loading loaded and the answers they left remembered let go in between). Noted where each is made, only while `chosen::recorded` runs (one task-local lookup otherwise).
   A change that flips one fails `every_statement_takes_its_pinned_path`, showing the flipped statements; review them,
   then `PONDRA_BLESS=1` writes the file and its PR says why. New statements go in `tests/paths/statements.sql`.
