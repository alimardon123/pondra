# Group commit, pgbench before and after (L3, 2026-12-02)

`tools/bench/group_commit.py`, one 4-core sandbox, pgbench at scale 16 (16 branches, 1.6 M accounts), 15 s a run, 1, 4,
8 and 16 clients, three scripts: pgbench's builtin simple-update and tpcb-like, and one account's UPDATE in a transaction.
The bucket is `tools/sim_r2.py` at 40 ms a write and 20 ms a read (p50). `pgbench-before.jsonl`: each COMMIT held the
lake's lock through its flush (the step-10 branch's binary of that morning, whose commit path for rows is main's);
`pgbench-after.jsonl`: group commit (`lake_lock::LakeLock`), and Postgres 16 (initdb defaults, fsync on) on the same box.
Per run: tps, average latency, and per transaction the bucket's writes (`pondra_object_requests_total{op="write"}`, and
the simulator's own count) and catalog records written.

At 16 clients: on disk 309-570 transactions a second became 550-2,265; in the bucket 18 became 76-151; bucket writes a
transaction 1.0-1.3 became 0.15-0.5. At 1 client nothing changes beyond the box's noise (±25% run to run): main's own
binary at the branch's base against group commit's, alternated twice, one UPDATE 219, 220 → 239, 237; tpcb-like 215,
201 → 250, 245. Postgres 16 is still 4-10x ahead at 16 clients: each transaction's own CPU, not its flush.
