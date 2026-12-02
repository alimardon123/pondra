# Feldera beside Pondra and Flink, 2026-12-01/02 (review feld1202/N1)

One GCP e2-highmem-8 (8 vCPUs, 62 GB), every engine on it in turn: Pondra main 8ad5eeed, Feldera 0.392.0 (8
workers, pipeline-manager in Docker), Flink 2.3 (RocksDB state, parallelism 8), DuckDB 2.0.1 as the reference.
Driven by `tools/cloud/feldera_round.sh` (phases), `tools/bench/nexmark.py` and `tools/bench/ivm_batches.py`.
Each engine's own processes are metered (CPU-seconds, peak resident memory); Feldera's compile is excluded
(`compile_s`). To be run again after redesign step 11.

| File | What |
|---|---|
| `nx10-pondra.json` | Nexmark 10 M events, Pondra: all 20 at once, then each alone |
| `nx10.json` | the same for Feldera (same events over HTTP as Parquet) and Flink (alone only); its first line is a Pondra run refused for a cluster token, re-run as `nx10-pondra.json` |
| `nx10-flink-together.json` | Flink, all 20 at once |
| `own10.json`, `own100.json` | Feldera's own suite and generator at v0.392.0 (its best case: 19 queries, no q11, answers not checked), 10 M (and alone) and 100 M |
| `nx100-pondra+feldera.json` | 100 M events: Pondra (500,000 events a request); its Feldera line failed with a 503 (its manager gives up on a request after 30 s) |
| `nx100-feldera.json` | 100 M events, Feldera with its state on disk, 100,000 events a request |
| `q5.json` | TPC-H Q5 at SF10 in 10 insert batches: DuckDB, Pondra re-run (and Pondra's kept view, wrong: a 6-table join's view is the F2 gap) |
| `q5-feldera+duckdb.json` | the same for Feldera: kept, re-run (ad hoc), load only; each batch's insert part apart |
| `q5-pondra.json` | Pondra re-run and load only, with the insert part apart |
| `q5small-*.json` | Q5 at SF1, 99% at once then ten batches of 0.1% (`--batches 1000 --first 990`), on a 4-core container, not the VM |

Flink at 100 M events was not run (about 3 hours at its 10 M pace).
