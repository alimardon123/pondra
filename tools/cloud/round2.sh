#!/usr/bin/env bash
# Round 2 of the 11-30 Google Cloud bench, on the client VM from ~/pondra: one phase at a time,
# its output in r2-<phase>.log, its exit code in r2-<phase>.done.
#   round2.sh setup|data|tpch|spark4|ch|flink|pondra-nx|fluss|pondra-fl|sn|spark3c   (all: every phase in turn)
set -uo pipefail
cd ~/pondra; . ./env.sh
H=hosts.internal.txt FL="--memory-gb 12 --cache-dir /mnt/ssd/pondra-cache"
export PONDRA_SERVE_FLAGS="$FL"
ips=($(cut -d' ' -f2 $H)); n1=${ips[0]}; me=$(hostname -I | cut -d' ' -f1)
nodes=$(printf '%s:8080,' "${ips[@]}"); nodes=${nodes%,}
venv() { [ -x "$1/bin/python" ] || python3 -m venv "$1"; "$1/bin/pip" install -q "${@:2}"; }
pondra_up() { bash tools/cloud/cluster.sh stop $H > /dev/null 2>&1; sleep 5; bash tools/cloud/cluster.sh start $H env.sh $FL && sleep 30; }
phase=${1:?phase}
{
set -x
case $phase in
setup) sudo apt-get update -qq && sudo apt-get install -y -qq python3.12-venv > /dev/null; venv ~/nx-venv duckdb pyarrow; venv ~/venv-flink 'apache-flink==2.3.0'; venv ~/fl-venv 'pyfluss==1.0.0' duckdb pyarrow ;;
data) tools/cloud/tpch_parts.sh $H 10 ;;
tpch) python3 tools/cloud/scale.py --hosts $H --env env.sh --sf 10 --ks 1,3 --runs 3 --no-forced --spark --spark-cache --serve-flags "$FL" --out scale2.json ;;
spark4)  # Spark's driver on this client VM (a 4th machine), workers on the 3 nodes, tables cached
  if [ ! -f /opt/spark/jars/gcs-connector-hadoop3-latest.jar ]; then
    sudo apt-get update -qq && sudo apt-get install -y -qq openjdk-17-jre-headless > /dev/null
    curl -fsSL https://archive.apache.org/dist/spark/spark-4.0.1/spark-4.0.1-bin-hadoop3.tgz -o /tmp/spark.tgz
    sudo tar -xzf /tmp/spark.tgz -C /opt && sudo ln -sfn /opt/spark-4.0.1-bin-hadoop3 /opt/spark && sudo chown -R $(id -un) /opt/spark-4.0.1-bin-hadoop3
    sudo curl -fsSL https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar
  fi
  bash tools/cloud/spark.sh up $H 3
  scp -q pondra@$n1:/opt/spark/conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
  sed -i "s/^spark.driver.host .*/spark.driver.host $me/; s/^spark.driver.memory .*/spark.driver.memory 4g/" /opt/spark/conf/spark-defaults.conf
  python3 -c "import sys, json; sys.path.insert(0, 'tools/cloud/actions'); import driver; print(json.dumps({str(i): q for i, q in driver.queries('tools/bench/tpch-queries').items()}))" > /tmp/tpch-queries.json
  /opt/spark/bin/spark-submit tools/cloud/spark_tpch.py --data $BUCKET/tpch-sf10 --queries /tmp/tpch-queries.json --runs 3 --cache > spark4.out
  tail -1 spark4.out > spark4.json
  bash tools/cloud/spark.sh down $H ;;
ch) bash tools/cloud/clickhouse_cluster.sh up $H 10 && bash tools/cloud/clickhouse_cluster.sh load $H 10 && bash tools/cloud/clickhouse_cluster.sh run $H 10 --runs 3 --out ch_cluster.json
    bash tools/cloud/clickhouse_cluster.sh down $H ;;
flink) bash tools/cloud/flink.sh install $H && bash tools/cloud/flink.sh up $H &&
       FLINK_PYTHON=~/venv-flink/bin/python ~/nx-venv/bin/python tools/bench/nexmark.py --engines flink --alone --flink-remote $n1:7121 --flink-parallelism 6 > nx_flink3.json
       bash tools/cloud/flink.sh down $H ;;
pondra-nx) pondra_up && ~/nx-venv/bin/python tools/bench/nexmark.py --engines pondra --pondra-nodes $nodes > nx_pondra3.json
       bash tools/cloud/cluster.sh stop $H ;;
fluss) export FLUSS_PY=~/fl-venv/bin/python; bash tools/cloud/fluss.sh install $H && bash tools/cloud/fluss.sh up $H &&
       ~/fl-venv/bin/python tools/bench/fluss_bench.py --engines fluss --fluss-bootstrap $n1:7161 > fl_fluss3.json
       bash tools/cloud/fluss.sh down $H ;;
pondra-fl) pondra_up && ~/fl-venv/bin/python tools/bench/fluss_bench.py --engines pondra --pondra-nodes $nodes > fl_pondra3.json
       bash tools/cloud/cluster.sh stop $H ;;
spark3c)  # Spark's driver on the first node (as spark.sh runs it), 3 workers, tables cached
  python3 -c "import sys, json; sys.path.insert(0, 'tools/cloud/actions'); import driver; print(json.dumps({str(i): q for i, q in driver.queries('tools/bench/tpch-queries').items()}))" > /tmp/tpch-queries.json
  scp -q /tmp/tpch-queries.json pondra@$n1:/tmp/tpch-queries.json
  bash tools/cloud/spark.sh up $H 3
  bash tools/cloud/spark.sh submit $H tools/cloud/spark_tpch.py --data $BUCKET/tpch-sf10 --queries /tmp/tpch-queries.json --runs 3 --cache > spark3c.out
  tail -1 spark3c.out > spark3c.json
  bash tools/cloud/spark.sh down $H ;;
sn)  # one node (the first), TPC-H SF10: Pondra vs DuckDB, ClickHouse, Polars, Bodo (kit.sh, from the bucket)
    ssh -n pondra@$n1 "cd ~ && rm -rf kit && gcloud storage cp -q $BUCKET/kit/kit.tgz . && tar xzf kit.tgz && kit/kit.sh sn-setup > kit/sn-setup.log 2>&1; kit/kit.sh sn-run > kit/sn.log 2>&1; r=\$?; cd kit && tar czf /tmp/sn-out.tgz sn.json sn.log sn-setup.log; gcloud storage cp -q /tmp/sn-out.tgz $BUCKET/results/sn-out.tgz; exit \$r" ;;
*) echo "phase?" >&2; false ;;
esac
} > r2-$phase.log 2>&1
echo $? > r2-$phase.done
