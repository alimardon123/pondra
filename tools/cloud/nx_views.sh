#!/usr/bin/env bash
# Nexmark's views on the cluster's nodes, 1 node against k: tools/bench/nexmark.py with every view at once (10M events by
# default), each run on a fresh lake under the bucket, so one run's tables and terms don't meet the next's.
#
#   nx_views.sh [NAME:K ...]      default: nx1a:1 nx3a:3 nx1b:1 nx3b:3 (twice each: one pair varies)
#
# On the client VM in ~/pondra (gcp.sh sync; nexmark.py and tools/harness.py beside it, duckdb and pyarrow in ~/nx-venv),
# as `nohup bash tools/cloud/nx_views.sh > ~/out/nx.log 2>&1 &`. Per run in ~/out (and the bucket's out/): NAME.log, whose
# last line is nexmark.py's JSON (`done_s`: each view's last row, in s from the first send; `sent_s`: the last send);
# NAME-metrics.txt, each node's pondra_view_runs_* and spread counters read before the stop; NAME-<ip>.log, each node's log.
# 12-01 (L1's view runs): catch-up = done_s - sent_s, as sending 10M events takes ~105 s on either side.
set -uo pipefail
cd ~/pondra
. ./env.sh; export PONDRA_ADMIN_TOKEN
PY=${PY:-$HOME/nx-venv/bin/python}
FLAGS=${PONDRA_SERVE_FLAGS:---memory-gb 12 --cache-dir /mnt/ssd/pondra-cache}
H=hosts.internal.txt
mkdir -p ~/out
save() { gcloud storage cp --recursive ~/out "$BUCKET/" > /dev/null 2>&1 || true; }
run() {  # run NAME K: the first K hosts, on the lake $BUCKET/NAME
  local name=$1 hosts=/tmp/hosts-$1.txt
  head -"$2" "$H" > "$hosts"
  echo "#### $name, $2 node(s), $(date -u +%T)"
  bash tools/cloud/cluster.sh stop "$H" > /dev/null 2>&1
  for l in $(cut -d' ' -f1 "$H"); do ssh -n "$l" "rm -rf /mnt/ssd/pondra-cache /tmp/pondra.log"; done
  (umask 077; cp env.sh "/tmp/env-$name.sh"; echo "LAKE=$BUCKET/$name" >> "/tmp/env-$name.sh")
  # shellcheck disable=SC2086
  bash tools/cloud/cluster.sh start "$hosts" "/tmp/env-$name.sh" $FLAGS; sleep 30
  nodes=$(awk '{ printf "%s%s:8080", (NR > 1 ? "," : ""), $2 }' "$hosts")
  timeout 1800 "$PY" tools/bench/nexmark.py --engines pondra --pondra-nodes "$nodes" > ~/out/"$name".log 2>&1
  tail -1 ~/out/"$name".log
  for ip in $(cut -d' ' -f2 "$hosts"); do
    curl -s -H "Authorization: Bearer $PONDRA_ADMIN_TOKEN" "http://$ip:8080/metrics" | grep -E '^pondra_view_runs|^pondra_spread_queries_total' | sed "s/^/$ip /"
  done | tee ~/out/"$name"-metrics.txt
  for l in $(cut -d' ' -f1 "$hosts"); do ssh -n "$l" "cat /tmp/pondra.log" > ~/out/"$name"-"${l#*@}".log 2>&1; done
  bash tools/cloud/cluster.sh stop "$hosts" > /dev/null 2>&1
  gcloud storage rm --recursive "$BUCKET/$name" > /dev/null 2>&1 || true
  save
}
[ $# -gt 0 ] || set -- nx1a:1 nx3a:3 nx1b:1 nx3b:3
for r in "$@"; do run "${r%%:*}" "${r##*:}"; done
echo "#### done $(date -u +%T)"; save
