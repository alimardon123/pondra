# AGENTS.md: working on Pondra

Read this first, then `README.md` (what it does), `docs/adr-005-every-node-writes.md` (why it
works this way) and `docs/adr-028-one-vocabulary-and-open-writes.md` (the latest round;
`docs/adr-029-anyones-compute-one-catalog.md`, phase 1 built in round 27, phase 2 in round 28).
`docs/adr-068-what-1-0-keeps.md` says what 1.0 promises to keep, and `docs/adr-061-pondra-in-your-process.md`
how the crate is a library under the program. `docs/prototype-status.md` has the measured numbers and what's left.

Read this whole, the rest when a task needs it: the nearest `AGENTS.md` to a file speaks for it, and the long texts
are in `docs/agents/`. Each `CLAUDE.md` says only `@AGENTS.md`, so every agent reads the same files.

## What it is, and the principles

**Pondra** is one Rust binary: a streaming store, a lakehouse and a SQL engine. Object storage holds all the state;
the binary on several machines at one bucket is a cluster. The owner's principles (in full: `docs/agents/principles.md`):

1. One small binary that runs anywhere, and joins a cluster with almost no setup.
2. As serverless as possible: no always-on services besides the nodes themselves.
3. SPMD, not a driver and executors: every node runs the same code on its slice.
4. No JVM, no Spark, no Flink, no Fluss needed.
5. Short, simple, readable code, without losing what it does.
6. Scale-out is the point: no feature slows a cluster, adds a node everything depends on, or costs memory unused.
7. Within the bucket's limits at any size: bounded fan-outs, keys with a random start, no listing on a schedule.
8. Every round leaves it better on every angle, shown with numbers; what doesn't pay its way is off or out.
9. Easy to change, replace and extend: each thing defined once, a part behind a small surface, alike at every door.
10. Every feature through every door, or refused there by name (`harness.py doors`).

How it works, in one page: `docs/agents/model.md`.

## Where things are

| Folder | What it is | Its rules |
|---|---|---|
| `src/` | the engine: nodes, SQL, views, the doors (crate `pondra`) | `src/AGENTS.md` |
| `catalog/` | the catalog floor: the store and its log, tables' records, files, manifests | `catalog/AGENTS.md` |
| `base/`, `platform/` | the base floor (columns, types, errors, settings, traits); the native machine behind them | the floors: `tools/layers.txt` |
| `web/` | Pondra in a page, through wasm-bindgen | `web/AGENTS.md` |
| `tools/` | the checks, the harness, the gates and benches, CI's plan | `tools/AGENTS.md` |
| `tests/` | integration tests, the forms' sqllogictest files, pinned paths | `tests/AGENTS.md` |
| `python/`, `js/` | the clients | `python/AGENTS.md`, `js/AGENTS.md` |
| `deploy/` | the image, compose, the Helm chart | `deploy/AGENTS.md` |
| `docs/`, `site/` | ADRs and reports; the website | `docs/AGENTS.md` |

```
brand/    the logo (mark.svg), colours (colors.css) and fonts (fonts/: Geist and Geist Mono, SIL
          OFL): the only copies; tools/brand_check.py
capi/     `pondra_lib`: the C ABI (seven functions) and `napi.rs`, the same library as a Node-API module
launcher/ the packages' `pondra`: finds the library and runs it (ADR-061)
examples/ quickstart.ipynb (pip install to an as-of join, in the owner's notebook style),
          console-extension.js (what a console extension adds: a section, a tab, a view, an action)
install.sh, install.ps1   the one-line installers each release carries (ADR-024)
```

## Build, test and the gates

```bash
cargo build --release                     # the program: target/release/pondra
cargo test --release --lib [filter]       # the unit tests (the library's); the whole suite before a PR
python3 tools/quick.py [name…]            # the same tests in the loop of a change, or `--program FILE`: 1-4 min a rebuild, not 9-18
python3 tools/layers.py --baseline        # no new use across the floors (judge by its exit code, its new: lines)
python3 tools/scope_check.py --baseline   # no task-local of who asks, no new node work or whole scope by name
python3 tools/per_node_check.py           # nothing of a node outlives it in its process (a new `static` is classed there)
python3 tools/scans_check.py --baseline   # no new hand-written catalog scan
python3 tools/harness.py all [--only X]   # the harness, or one section of it
python3 tools/gates.py                    # sqllogictest, TPC-H against DuckDB and Postgres, Nexmark
python3 tools/docs_check.py --agents      # these files: the paths they name, their line budgets, the pointer files
```

What each check covers: `docs/agents/tests.md`. Which ones CI runs for a change: `tools/impact.py`.

## Rules that bite

Each names the check that holds it, or says it is judgment; the full rule is where the arrow points.

- `format::FORMAT` raised: `tools/upgrade_check.py`'s FORMAT and `tools/forms_check.py`'s FIRST move with it (the upgrade job) -> `catalog/AGENTS.md`.
- A new field on a serialized commit or record has serde defaults and `skip_serializing_if` (upgrade job, judgment) -> `catalog/AGENTS.md`.
- A new module has a floor in `tools/layers.txt` (layers.py) -> `src/AGENTS.md`.
- A new kind or part: the glossary written again, `docs_check.py --write-glossary` (the docs suite) -> `docs/AGENTS.md`.
- A new harness section, or one 20 s longer: its `SECS` in `tools/harness.py` (impact.py's parts drift) -> `tools/AGENTS.md`.
- The page's wasm bytes, the console's 70 KB and the shipped program's size line hold (the size gates) -> `tools/AGENTS.md`.
- No optimization makes any query slower: an A/B in both orders shows it (the gates, judgment) -> `docs/agents/ab-bench.md`.
- Nothing calls `std::env::set_var`, a test neither: the environment is the process's (per_node_check.py) -> `tests/AGENTS.md`.
- A filtered `cargo test` passes when nothing matches: find the new test's name in its output (judgment) -> `tests/AGENTS.md`.
- The logo and colours come from `brand/` only (brand_check.py).
- A design change is a new ADR, not an edit to an old one (judgment) -> `docs/AGENTS.md`.
- A new SQL feature joins `tools/random_sql.py` and gets a deep-nesting test before it merges; its PR names both (judgment) -> `docs/agents/work-order.md`.
- Work parked before the redesign (`<lane>-wip/`) is redone on main's layout, never landed; no release is tagged but by the owner; `release/0.80` takes only cheap fixes of a wrong answer, lost or exposed data, a crash or a hang (judgment) -> `docs/agents/work-order.md`.

## How-tos

- `docs/agents/gates.md`: run the local gates before a pull request.
- `docs/agents/train.md`: a pull request's labels, its own CI, and the merge train.
- `docs/agents/ab-bench.md`: an A/B measure that can say "no query slower".
- `docs/agents/worker-brief.md`: a brief a coding agent can do alone.
- `docs/agents/review-a-diff.md`: reviewing another agent's change.
- `docs/agents/raise-datafusion.md`: raising DataFusion or Arrow, which we take with changes of our own.

## Invariants

Break one and data goes missing or an answer is wrong. They are in `docs/agents/invariants/`, a file a topic, listed
in each area's `AGENTS.md`, with the numbers code and ADRs cite (`grep -rn '^15\. ' docs/agents/invariants/`). A new
one takes the next number after the highest there, goes in its topic, and comes with a test that fails without it.

## Conventions

- Comments explain *why*, in plain English; the code shows *what*. Keep functions small.
- No new dependencies without a real reason; no new always-on services, ever.
- A new module is one line in `lib.rs`: `#[cfg(feature = "lake")] mod x;` (what answers a statement, which a page
  builds too), `doors` for what listens or runs a node, or `pub mod x;` in the
  first block when it needs no lake and builds for WebAssembly. A new subcommand goes in `cli.rs`.
- Every new invariant gets a test in `tools/` that would fail without it.
- Docs live in `docs/`; a design change means a new ADR, not an edit to an old one.
- Backward compatibility is promised from the production-ready release (1.0) on (ADR-032 §8): the
  lake's format, SQL, the HTTP API, the clients and the command line. Before 1.0, change what makes
  the product better, and write each change in its ADR and the release notes.
- The owner's priorities, for every change: performance, simplicity, ease of use, ergonomics,
  a beautiful result, scalability, power, and versatility.
- The logo and colours come from `brand/` only; the console is extended through its registry
  (`window.pondra`), never by editing a copy of it.
- Every new concept is an object, a part or a pattern, and passes the checks for it: `docs/agents/new-kinds.md`.
- These files hold rules, not progress: what is done and next is in `docs/roadmap.md` and the release notes.
