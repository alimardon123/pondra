# Feldera beside Pondra and Flink again, 2026-12-19, after redesign step 11 (exit gate row G1)

This is the same round as `../feldera-n1/` (12-02), on the same kind of machine: one GCP e2-highmem-8 (8 vCPUs, 62 GB),
with every engine on it in turn.

- **Pondra:** #1844's CI build (main 6a9c994d3 + #1844, which main took as 86a7bc28a), 0.34.0, sha256 `61c6f717…`.
- **Feldera:** 0.392.0 with 8 workers.
- **Flink:** 2.3 with RocksDB state and parallelism 8.
- **DuckDB:** 2.0.1, as the reference.

The round was driven by `tools/cloud/feldera_round.sh` (phases), `tools/bench/nexmark.py` and `tools/bench/ivm_batches.py`.
Each engine's own processes are metered for CPU-seconds and peak resident memory. Feldera's compile is excluded (`compile_s`).

| File | What |
|---|---|
| `nx10-pondra+feldera+flink.json` | Nexmark, 10 M events, Feldera and Flink: all 20 at once, then each alone. Its first line is a Pondra run that failed at `import harness` (the kit sent to the machine lacked `tools/cover.py`), run again as `nx10-pondra.json` |
| `nx10-pondra.json` | the same for Pondra |
| `q5.json` | TPC-H Q5 at SF10 in 10 insert batches of 10%: DuckDB, then Pondra and Feldera kept (an incremental view), re-run (the query after each batch) and load only |
| `q5small.json` | the same at SF10, 99% at once, then ten batches of 0.1% (`--batches 1000 --first 990`), on this machine (12-02's ran SF1 on a 4-core container) |

Every answer of every engine equals DuckDB's in every batch, and Nexmark's answers match across engines (`wrong` and
`refused` are empty for all three).

## Nexmark, 10 M events

| | Pondra | Feldera | Flink |
|---|---|---|---|
| all 20 at once: wall s | **47.0** | 207.0 | 590.0 |
| CPU-s | **253.9** | 1,577.4 | 4,534.7 |
| peak MB | **5,324** | 13,505 | 25,426 |
| each alone, 20 runs: wall s summed | **158.3** | 579.1 | 363.8 |
| CPU-s summed | **494.5** | 2,190.2 | 2,644.7 |

Against 12-02: Pondra's all-at-once run went from 83.7 s to 47.0 s, and its alone runs summed from 199.6 s to 158.3 s.
Feldera's all-at-once run went from 306.7 s to 207.0 s (same version: the machine or the run). Flink's all-at-once run
failed on 12-02 and finished here.

Each query alone, wall seconds: Pondra is faster than Feldera on all 20 (2.5x on q19 to 5.4x on q16). Flink is
faster than Pondra on 6 queries that keep little or no state: q0 (5.4 s vs 7.3), q1 (4.8 vs 7.6), q2 (2.9 vs 4.7),
q8 (4.5 vs 6.8), q14 (3.8 vs 5.6) and q15 (7.7 vs 8.4). Pondra is faster on the other 14.

## TPC-H Q5 at SF10, ten batches of 10%

Per batch, the mean of the ten:

| | Pondra wall s | Pondra CPU-s | Feldera wall s | Feldera CPU-s |
|---|---|---|---|---|
| kept view | **11.8** | **22.4** | 49.3 | 82.8 |
| re-run after each batch | 6.8 | 18.0 | (failed: its manager broke the connection) | |
| load only | 5.7 | 15.5 | 42.0 | 55.9 |
| keeping the view, over load (kept minus load) | 6.1 | 6.9 | 7.3 | 26.9 |

Peak memory: Pondra kept 4,212 MB and Feldera kept 6,668 MB. For load only, Pondra 3,161 MB and Feldera 1,596 MB.
DuckDB: 23.1 s and 78.1 CPU-s for the whole run.

Against 12-02: Pondra's kept view was wrong then (the 6-table join view, gap F2) and took 623 s. It is right in every
batch now and takes 118 s. Re-running went from 167 s to 68 s, and load only from 72 s to 57 s.

## TPC-H Q5 at SF10, 99% at once and then ten batches of 0.1%

Per small batch, the mean of the ten:

| | Pondra wall s | Pondra CPU-s | Feldera wall s | Feldera CPU-s |
|---|---|---|---|---|
| kept view | 0.98 | 4.38 | **0.49** | **0.95** |
| re-run after each batch | 0.86 | 3.27 | 55.8 | 408.7 |
| load only | 0.28 | 0.32 | 0.48 | 0.58 |

Loading the first 99% took 115 s for Pondra kept and 418 s for Feldera kept.

**This is where Pondra loses.**

- Feldera keeps Q5 for 0.95 CPU-s a small batch, and Pondra needs 4.38.
- Pondra's kept view also costs more than re-running the query (4.38 vs 3.27 CPU-s).
- The cause: since #1844, an append to one table adds only its own rows' part of the view, but working that part out
  still reads every other table of the join whole. A supplier batch, for instance, reads all of lineitem. Feldera keeps
  each join input indexed by its key.
- Closing the gap needs kept join state (an index on the join keys), or a delta that starts from the changed rows and
  reads the others by key. That is a design decision, not a tuning one, and has not been started.

## Not run

- The gate's own wording also names Raki's `fraud_features` and a trickle of 1,000 rows. Neither has a tool in `tools/` yet.
- SF100 doesn't fit Feldera's in-memory state on 8 vCPUs and 62 GB.
- Feldera's own suite (`own10`/`own100`) wasn't run this round: it measures Feldera alone, and its 12-02 numbers stand.
