# An A/B measure that can say "no query slower"

Use this when a change can move query times. The owner's rule is that no optimization makes any query slower. Measure the change before and after, on the builds at hand. Never quote an old number as current.

## TPC-H: use the tool

1. Build the old program (OLD_BIN) and the new one (NEW_BIN) the same way: both with `python3 tools/quick.py --program FILE` (the second takes 2 to 4 minutes), or both with `cargo build --release`. Never one of each, as a release's units are optimised together.
2. Run `tools/bench/ab_compare.py --a OLD_BIN --b NEW_BIN --data DIR`. Its docstring is the manual.
3. The tool already keeps the order fair. Each build gets its own node and lake. Each query runs on one build and then the other, with the order flipped each round. The whole run is done twice with the builds' places swapped.
4. Read the verdict, not the raw numbers. A query, or the total, is slower when its interval lies above the noise floor. The floor is `--min-effect` (default 0.03), or more where an A/A run's `--noise` file says so.
5. Read the exit code. 3 means slower. 1 means an answer differs. Treat both as a failed change.
6. Put a setting for one arm in `--a-env K=V` or `--b-env K=V`. Each is repeatable.

## Anything else: run the arms by hand

Use this for another benchmark, a cluster or a cloud run, which the tool doesn't cover.

1. Run the arms in ABBA order: A, B, B, A, then the same again.
2. Report every pair, both medians, how many pairs went each way, and whether the two arms overlap.

## Settings read from the environment

- A setting read from a `PONDRA_*` environment variable needs the nodes started again for each arm. A running node keeps the value it started with.
