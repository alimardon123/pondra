# Benchmarking a Pondra cluster in the cloud

Everything so far was measured on one 2-vCPU box. This kit runs the same binary on several
machines against one bucket, and measures what a cluster adds: ingest spread over nodes,
distributed queries and shuffles.

**No machines of your own?** `.github/workflows/cluster-bench.yml` runs the nodes on
GitHub-hosted runners joined by Tailscale, with the lake in your bucket, and times all 22 TPC-H
queries on one node and across the cluster (`actions/README.md`: the secrets it needs and what it
costs). The steps below are for VMs you run yourself (e.g. a Google Cloud trial).

1. **Machines.** N Linux VMs in one region with the bucket (e.g. 3 × 8 vCPU), plus one client
   VM with Python and `pyarrow`. Open ports 8080 (HTTP), 8815 (Flight) and 9092 (Kafka) between
   them.
2. **Binary.** `cargo build --profile dist` (target/dist/pondra, Linux x86-64 or arm64).
3. **Bucket.** An `env.sh` with `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT`,
   `AWS_REGION` and `LAKE=s3://bucket/bench-1`. Keep it out of version control.
4. **Start:** `tools/cloud/cluster.sh start hosts.txt env.sh --memory-gb 24` — `hosts.txt` has one
   `user@host private_ip` per line. The first node to start leads.
5. **Run:** from the client VM,
   `python3 tools/cloud/bench.py --nodes 10.0.0.1:8080:8815,10.0.0.2:8080:8815,10.0.0.3:8080:8815 --rows 1000000000 --writers 24`.
   It loads through Flight (writers round-robin over the nodes, exactly-once), waits until every
   row is Parquet, then runs each query on one node (`?spread=0`) and on the cluster
   (`?spread=1`), and writes `results.json` with every node's `/metrics`.
6. **Stop:** `tools/cloud/cluster.sh stop hosts.txt`, and delete the lake's prefix from the bucket.

Compare 1, 3 and 6 nodes at a fixed data size (does a query get faster?) and at data growing
with the nodes (does it stay as fast?). `bench.py` also runs against local nodes
(`127.0.0.1:8401:8431,…`) to check the kit itself.

## Round 34 on Google Cloud

TPC-H SF100 on 1, 3 and 6 nodes in one zone, time falling, and Spark on the same machines to
compare (`docs/roadmap.md`, round 34). Three scripts and a driver: `gcp.sh` (the machines),
`tpch_parts.sh` (the data, made and loaded in parts by every node), `spark.sh` (Spark on the
same VMs) and `scale.py` (the runs, into `scale.json`). Nothing touches the cloud until you run
it, and `gcp.sh … --dry-run` prints every command instead of running it.

**What you do first**

- A Google Cloud project with billing; `gcloud auth login`, `gcloud config set project <id>`, and
  the two APIs on: `gcloud services enable compute.googleapis.com storage.googleapis.com`.
- Quota in the region for N × 8 vCPUs of N2 (six nodes: 48) and 4 of E2 for the client, N + 1
  external addresses, and the disks (200 GB a node, 30 GB the client; `--local-ssd` adds 375 GB a
  node). A free-trial project's quota is far below that; ask for more, which may mean upgrading
  the account (the trial's credit still pays).
- An ssh key (`ssh-keygen -t ed25519`): the VMs trust its public key. `up` also makes
  `client_key`, which `sync` gives the client VM for its own ssh to the nodes.
- A Linux or macOS shell with `gcloud`, `ssh` and this repository: Google Cloud Shell has all
  three (WSL on Windows works too).
- The Linux binary: a release's (`curl -fsSL https://github.com/alimardon123/pondra/releases/latest/download/pondra-linux-x64.tar.gz | tar xz`,
  then `export PONDRA_BIN=$PWD/pondra`), a pull request's CI build (its `pr-linux-x64` artifact: the VMs are
  Ubuntu 24.04, whose glibc it needs), or `cargo build --profile dist` on Linux (`target/dist/pondra`).

**The commands, in order**

```
# on your machine
tools/cloud/gcp.sh up 6 --local-ssd      # 6 nodes + a client, a firewall, gs://<project>-pondra-bench;
                                         # writes hosts.txt, hosts.internal.txt, client.txt, env.sh
tools/cloud/gcp.sh sync                  # this kit, the queries and the binary, to the client VM
ssh "$(cut -d' ' -f1 client.txt)"        # and, on the client VM (it reaches the nodes' private ports):
cd pondra

# data: SF100 made in 6 parts, one per node (tpchgen-cli --parts 6 --part i), copied to the
# bucket for Spark, and loaded by every node at once (one INSERT per table); counts checked
tools/cloud/tpch_parts.sh hosts.internal.txt 100

# Spark's install (Java 17, Spark 4.0, the GCS connector) on every node, once
tools/cloud/spark.sh up hosts.internal.txt 6 && tools/cloud/spark.sh down hosts.internal.txt

# the runs: k = 1, 3, 6 nodes, then Spark with 1, 3, 6 workers; scale.json when done
tools/cloud/scale.py --hosts hosts.internal.txt --env env.sh --sf 100 --spark

# on your machine again
scp "$(cut -d' ' -f1 client.txt):pondra/scale.json" .
tools/cloud/gcp.sh down --bucket         # the VMs, the firewall rules and the bucket (without
                                         # --bucket the lake stays in the bucket, and costs)
```

`scale.py` starts the first k hosts with `cluster.sh` (the one lake `gs://…/lake`; the nodes read
it with the VM's own account, no key anywhere), waits until all k are in the cluster and one
leads, waits until the lake is settled, and times the 22 queries with `actions/driver.py`'s own
measures: on one node at k = 1, else as the cluster decides and spread anyway, best of `--runs`
(3). Every answer is compared with k = 1's. Spark runs with Pondra's nodes stopped. In
`scale.json`: per k `total_s`, `forced_s`, `spread` (queries that ran across the nodes),
`all_same`, and per query its time and how it ran; `speedup` and `time_falls` over the sizes;
`spark_over_pondra` (above 1: Pondra is faster) and `spark_rows_same` (row counts, as
`tools/bench/tpch.py` compares them). `--runs 2`, `--no-forced` and `--only 1,3,6` shorten it.

**What it costs** (on-demand, us-central1; look up current prices and your zone's)

| | each | |
|---|---|---|
| n2-standard-8 node | about $0.39 an hour | + $0.03 for its 200 GB disk, $0.04 for a local SSD |
| e2-standard-4 client | about $0.13 an hour | |
| the bucket | about $0.02 per GB-month | the lake and the Parquet: tens of GB |

Six nodes and the client are about $2.9 an hour. My guess at the hours, before the first run:
VMs up and data made and loaded about 1 h (loading is the unknown), Spark's install 0.1 h,
Pondra at three sizes 1 to 1.5 h, Spark at three sizes 1 to 2 h: 3 to 4.5 hours, so 18 to 27
node-hours and about $12 to $15. A VM that is forgotten deletes itself after `--max-hours`
(12; 0 turns it off). Run it in one sitting and `down` right after.

`gcp.sh up N` takes `--zone`, `--machine`, `--name`, `--project`, `--network`, `--ssh-pub-key`
and `--ssh-from` too (`gcp.sh` has the list). The nodes' serve flags are `--memory-gb 22
--cache-dir /mnt/ssd/pondra-cache` unless `$PONDRA_SERVE_FLAGS` (or `scale.py --serve-flags`)
says otherwise. To check the kit without a cloud, `tools/cloud/scale.py --local --nodes 3` runs
the same steps on this machine (nodes on 127.0.0.1, a small stand-in for the data; the binary
at `target/release/pondra`): it checks the plumbing, it is not a benchmark.

## Other engines on the same VMs

Each runs alone on the same hosts file, so every engine gets the same machines (the 12-01 report:
three e2-highmem-2 nodes). `--spark-cache` on `scale.py` (`spark_tpch.py --cache`) times Spark
with its tables cached first, the cache time apart. `clickhouse_cluster.sh up|load|run|down` is a
ClickHouse shard a node, Distributed tables over MergeTree, TPC-H into `ch_cluster.json`.
`flink.sh install|up|down` is a Flink standalone cluster (JobManager on the first host, REST on
7121) for `tools/bench/nexmark.py --flink-remote`; `fluss.sh install|up|down` a Fluss cluster
(ZooKeeper and coordinator on the first host, a tablet server on each) for
`tools/bench/fluss_bench.py --fluss-bootstrap`. Both bench scripts take `--pondra-nodes` for
Pondra's side on `cluster.sh`'s nodes. `round2.sh <phase>` is the order the report ran them in.
Their ports sit in 7100-7399, which `gcp.sh`'s firewall opens between the VMs.

`nx_views.sh` times Nexmark's views on 1 node against 3 (or any `NAME:K` runs), each run on a fresh lake, every
node's view-run counters and log kept: how 12-01's view runs on members were measured (catch-up is `done_s - sent_s`).

`steps_gate.sh` is step 11's speed gate: TPC-H's 22 and TPC-DS's 99 at SF10, every query spread from node 0 (its
shuffles' steps at once), from node 1 (started with `PONDRA_DEBUG_STEPPED=1`: one after another) and on one node
alone, the answer, best of 2 each in turns (`steps_gate.py`, which also runs on any nodes you give it). It passes
when no query is slower at once than one after another (past 10% and 0.2 s) and every answer is one node's.

## Failures on real machines (chaos.py)

`chaos.py` runs TPC-H queries on three nodes and, partway through each one, kills a member,
freezes one for `--stop-secs`, kills the leader, or kills the coordinator. Each answer must still
equal the one-node answer. A killed member is started again, and the cluster must form before the
next case. Each case is printed on one line as it finishes, and everything goes to `chaos.json`:
the baseline, then per case whether the fault landed while the query ran, whether the answer was
the same, the time, and how the nodes' counters moved (reruns, spread, shuffles).

On the client VM, with the data loaded as in Round 34 (`--sf` is the scale that `tpch_parts.sh`
made):

```
. ./env.sh      # (its PONDRA_ADMIN_TOKEN: the nodes answer only it, and the kit's scripts send it)
tools/cloud/chaos.py --hosts hosts.internal.txt --env env.sh --sf 10 --nodes 3
```

On this machine, with the stand-in data and the binary at `target/release/pondra`:
`tools/cloud/chaos.py --local --nodes 3 --rows 2000000 --only 3`. `--dry-run` prints the plan.

To move clocks, `cluster.sh` does it over ssh: `tools/cloud/cluster.sh clock hosts.txt +120` sets
every listed host's clock 120 s ahead (`-120` behind), with time sync stopped, and
`tools/cloud/cluster.sh clock hosts.txt sync` starts time sync again and steps the clock right. A
one-line hosts file shifts one host. `chaos.py` does not move clocks; run the shift between runs.

## A view's first fill, bigger than memory (fills.py)

B1's proof (li1130): a materialized view's first fill over a source far bigger than any node's
memory, on one node and spread over the cluster. On the client VM, with the same files as
scale.py:

```
tools/cloud/fills.py --hosts hosts.internal.txt --env env.sh --tb 1     # fills.json
tools/cloud/fills.py --local --gb 2                                    # the kit's plumbing, here
```

It makes `big` (208 bytes a row as rows, mostly md5 text) in chunks, every node at once, each chunk
an INSERT of its own job, so a run started again skips the chunks already in. Then for k = 3 and
k = 1 it times two first fills, a GROUP BY of 4M groups (spread at k > 1) and every other row
(streamed from the leader), with every node's peak resident memory (VmHWM over ssh) and each view
checked against its query. It passes when every fill ends `ok`, every view equals its query, no
query was stopped for memory, and the GROUP BY spread. A smaller `--tb` shows whether the peaks
stay flat as the source grows. The source stays in the bucket until `gcp.sh down --bucket`.

## One big by-key run, split over the members or not (split_run.py)

Step 11 J8's measure: whether J7's split (`rerun::split`) pays on real machines. On one box it
lost, 0.71 s against 0.57 s for 200,000 keys (#1584), so it is off until a measure says otherwise.
From the client, against a fresh lake:

```
tools/cloud/split_run.py --nodes ip:8080,ip:8080,ip:8080 [--sellers 4000000 --per 4 --touched 250000]
```

It loads `bids JOIN sellers` (bids in seller order, so the run weighs its change from the files'
spans), makes a view kept by key over it (`count(DISTINCT …)`, a daily SCHEDULE), gives
`--touched` sellers a bid each, and times the REFRESH that works them out again: one JSON line
with its wall time, its run's, its `why` (a split one names its parts), whether the view equals
its query, and each node's counters that moved. The arms are the nodes' setting: start every
node with `PONDRA_SPLIT_KEYS=1` (split) or without it (whole on the member that takes the run; nodes sharing one machine
split only with `PONDRA_SPLIT_ON_ONE_MACHINE=1` too, `rerun::one_a_machine`),
fresh nodes and lake per round, ABBA; `PONDRA_TRACE_RERUN=1` puts each phase's time in their logs.

## On a Google Cloud free trial, from a Claude session

The trial allows 8 vCPUs running at once and no quota increase, so SF100 on 6 nodes does not fit;
these do, in us-central1 by the bucket (about $0.40 an hour each, from the $300 credit):

| | `gcp.sh up …` | vCPUs |
|---|---|---|
| small cluster (forming, failures, shuffles, soak) | `3 --machine e2-highmem-2 --client-machine e2-standard-2 --disk-gb 60` | 3 × 2 + 2 |
| one box for single-node runs (SF10, ClickBench) | `1 --machine n2-highmem-4 --client-machine e2-standard-2 --disk-gb 200` | 4 + 2 |

The trial project's quotas in us-central1 (read 2026-11-30): E2 8 vCPUs, 4 external addresses (a
cluster of 3 and its client), 250 GB of SSD, which `pd-balanced` disks count against (the client
takes 30).

Once, the owner runs `gcp_setup.sh` in Cloud Shell: a project of its own, a service account
`pondra-claude` with only the VMs, firewall rules, buckets and IAP ssh of that project, one
`pondra-vm` the VMs run as (the buckets' objects only), a budget alert with credits not counted,
and `pondra-claude`'s key, which the owner puts in the cloud environment as `GCP_SA_KEY` (run again,
it makes a new key and the old one stops working). Then, in a session:

```
tools/cloud/gcp.sh login                       # gcloud as pondra-claude, its project, ssh and a key
unset CLOUDSDK_AUTH_ACCESS_TOKEN               # (a placeholder the session's proxy never fills; gcp.sh unsets it itself)
p=$(gcloud config get-value project)
tools/cloud/gcp.sh up 3 --iap --vm-account "pondra-vm@$p.iam.gserviceaccount.com" --max-hours 4 \
  --machine e2-highmem-2 --client-machine e2-standard-2 --disk-gb 60
tools/cloud/gcp.sh sync
ssh -F ssh_config "$(cut -d' ' -f1 client.txt)"   # on the client: PONDRA_SERVE_FLAGS='--memory-gb 12 --cache-dir /mnt/ssd/pondra-cache'
tools/cloud/gcp.sh down                        # always, when the run is over
```

`--iap` because a session reaches the internet only over HTTPS: ssh goes through Google's IAP
tunnel, and nothing but the tunnel may ssh in. The key never leaves the session's home
(`~/.config/pondra/gcp-key.json`) and the VMs hold none. Known gap: `storage.admin` and
`compute.instanceAdmin.v1` include setting a bucket's or a disk's IAM, so the key could share the
test data outside the project; nothing else is in it.
