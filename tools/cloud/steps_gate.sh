#!/usr/bin/env bash
# Step 11's speed gate on the cluster's machines: TPC-H then TPC-DS at SF $SF (10), each on a lake of its own, every
# query spread from node 0 (steps at once) and from node 1 (started with PONDRA_DEBUG_STEPPED=1: one after another),
# and on one node alone for the answer, best of 2 each in turns (tools/cloud/steps_gate.py).
#
#   nohup bash tools/cloud/steps_gate.sh > ~/out/gate.log 2>&1 &
#
# On the client VM in ~/pondra (gcp.sh sync; duckdb and pyarrow in $PY's venv). TPC-H is made on the nodes
# (tpch_parts.sh), TPC-DS on the client by DuckDB (tpcds_check.py prepare) while TPC-H runs. Results in ~/out/gate/
# (and the bucket's out/): gate-tpch.json and gate-tpcds.json, each node's log and the fallbacks it logged.
# Both lakes are removed at the end, so a rerun of some queries (steps_gate.py --only) loads its suite again (--load).
set -uo pipefail
cd ~/pondra
. ./env.sh; export PONDRA_ADMIN_TOKEN
PY=${PY:-$HOME/nx-venv/bin/python}
SF=${SF:-10}
FLAGS=${PONDRA_SERVE_FLAGS:---memory-gb 12 --cache-dir /mnt/ssd/pondra-cache}
BIN=${PONDRA_BIN:-target/dist/pondra}
H=hosts.internal.txt O=~/out/gate
mkdir -p "$O"
save() { gcloud storage cp --recursive ~/out "$BUCKET/" > /dev/null 2>&1 || true; }
nodes=$(awk '{ printf "%s%s:8080", (NR > 1 ? "," : ""), $2 }' "$H")
envs() {  # envs LAKE: /tmp/env-g.sh for the lake, /tmp/env-gs.sh the same with the node's shuffles stepped
  (umask 077; cp env.sh /tmp/env-g.sh; echo "LAKE=$1" >> /tmp/env-g.sh; cp /tmp/env-g.sh /tmp/env-gs.sh; echo "export PONDRA_DEBUG_STEPPED=1" >> /tmp/env-gs.sh)
}
start() {  # start LAKE: every node on it, the second host stepped
  bash tools/cloud/cluster.sh stop "$H" > /dev/null 2>&1
  envs "$1"
  sed -n 2p "$H" > /tmp/h-stepped.txt; sed 2d "$H" > /tmp/h-rest.txt
  # shellcheck disable=SC2086
  PONDRA_BIN=$BIN bash tools/cloud/cluster.sh start /tmp/h-rest.txt /tmp/env-g.sh $FLAGS
  # shellcheck disable=SC2086
  PONDRA_BIN=$BIN bash tools/cloud/cluster.sh start /tmp/h-stepped.txt /tmp/env-gs.sh $FLAGS
  sleep 30
}
logs() {  # logs NAME: each node's log, and the shuffles whose steps at once fell back to one after another
  for l in $(cut -d' ' -f1 "$H"); do ssh -n "$l" "cat /tmp/pondra.log" > "$O/$1-${l#*@}.log" 2>&1; done
  grep -h "its steps at once failed" "$O/$1"-*.log | sort | uniq -c | sort -rn | head -20 > "$O/$1-fallbacks.txt"
  wc -l < "$O/$1-fallbacks.txt" | sed "s/^/$1: fallback lines: /"
}

echo "#### tpcds data (client, DuckDB, in the background) $(date -u +%T)"
( [ -s ~/tpcds/store_sales.parquet ] || "$PY" tools/tpcds_check.py prepare --data ~/tpcds --sf "$SF" --db ~/tpcds-gen.duckdb; rm -f ~/tpcds-gen.duckdb* ) > "$O/tpcds-prepare.log" 2>&1 &
gen=$!

echo "#### tpch: made and loaded on the nodes $(date -u +%T)"
envs "$BUCKET/gate-h"
# shellcheck disable=SC2086
ENV=/tmp/env-g.sh PONDRA_BIN=$BIN bash tools/cloud/tpch_parts.sh "$H" "$SF" all $FLAGS > "$O/tpch-load.log" 2>&1; tail -12 "$O/tpch-load.log"
start "$BUCKET/gate-h"
echo "#### tpch: the gate $(date -u +%T)"
"$PY" tools/cloud/steps_gate.py --nodes "$nodes" --stepped-at 1 --suite tpch --out "$O/gate-tpch.json" > "$O/gate-tpch.log" 2>&1; tail -1 "$O/gate-tpch.log"
logs tpch; save

echo "#### tpcds: waiting for its data $(date -u +%T)"
wait $gen; tail -2 "$O/tpcds-prepare.log"
start "$BUCKET/gate-ds"
echo "#### tpcds: loaded from the client, then the gate $(date -u +%T)"
"$PY" tools/cloud/steps_gate.py --nodes "$nodes" --stepped-at 1 --suite tpcds --queries ~/tpcds/queries --load ~/tpcds --lake "$BUCKET/gate-ds" --bin "$BIN" \
  --out "$O/gate-tpcds.json" > "$O/gate-tpcds.log" 2>&1; tail -1 "$O/gate-tpcds.log"
logs tpcds
bash tools/cloud/cluster.sh stop "$H" > /dev/null 2>&1
gcloud storage rm --recursive "$BUCKET/gate-h" "$BUCKET/gate-ds" > /dev/null 2>&1 || true
echo "#### done $(date -u +%T)"; save
