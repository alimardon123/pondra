#!/usr/bin/env bash
# Flink 2.3 on the same machines as the Pondra nodes, for Nexmark: a JobManager on the first host (it
# shares the host with a TaskManager), a TaskManager on each host, every slot a core. Run it while
# Pondra's and Spark's nodes are stopped: they would share the CPUs.
#
#   flink.sh install hosts.txt     Flink 2.3.0 under /opt/flink on every host, and its config (once; Java 17 as spark.sh's)
#   flink.sh up hosts.txt          down first, then the cluster; waits until every TaskManager is in, and prints the slots
#   flink.sh down hosts.txt
#
# hosts.txt: `user@host private_ip` per line, as for cluster.sh and spark.sh. gcp.sh's firewall opens tcp
# 7100-7399 between the VMs, so every port Flink opens is pinned into 7120-7126 (Spark has 7077-7300,
# ClickHouse 7380-7382, Fluss 7160-7179). Nexmark runs on the client VM, where PyFlink 2.3 is pip's
# apache-flink==2.3.0 in a venv, against the first host's REST port:
#   FLINK_PYTHON=~/venv-flink/bin/python python3 tools/bench/nexmark.py --flink-remote FIRST_IP:7121 --flink-parallelism SLOTS
set -euo pipefail

V=2.3.0
tgz=flink-$V-bin-scala_2.12.tgz
JAVA=/usr/lib/jvm/java-17-openjdk-amd64
rpc=7120 rest=7121 blob=7122 tm_rpc=7123 tm_data=7124
metrics=7125-7126  # (a range: the JobManager and the TaskManager on the first host read this one config)
cmd=${1:?usage: flink.sh install|up|down hosts.txt} hosts=${2:?hosts.txt}
read -r first master < "$hosts"
n=$(grep -c . "$hosts")

each_host() {  # each_host FUNCTION: FUNCTION's script (given the host's private address) on every host at once
  local i=0 pids= fail=0 login ip
  while read -r login ip; do
    [ -z "$login" ] && continue
    i=$((i + 1))
    ssh -n "$login" "$("$1" "$ip")" > >(sed "s/^/[$i] /") 2>&1 &
    pids="$pids $!"
  done < "$hosts"
  for p in $pids; do wait "$p" || fail=1; done
  return $fail
}

install_script() {  # Java 17 (if spark.sh has not), then Flink under /opt, once
  cat <<EOF2
set -euo pipefail
if [ ! -d $JAVA ]; then sudo apt-get update -qq && sudo apt-get install -y -qq openjdk-17-jre-headless > /dev/null; fi
if [ ! -d /opt/flink ]; then
  # (dlcdn keeps only the newest releases; archive.apache.org keeps all)
  curl -fsSL https://downloads.apache.org/flink/flink-$V/$tgz -o /tmp/flink.tgz ||
    curl -fsSL https://archive.apache.org/dist/flink/flink-$V/$tgz -o /tmp/flink.tgz
  sudo tar -xzf /tmp/flink.tgz -C /opt && sudo ln -sfn /opt/flink-$V /opt/flink
  rm -f /tmp/flink.tgz
fi
sudo chown -R \$(id -un) /opt/flink-$V  # (its conf and logs are ours to write)
EOF2
}

# Flink 2 reads conf/config.yaml (not flink-conf.yaml), nested as its shipped file is. Each host's file is the same
# but its own address (taskmanager.host). The JobManager's 2 GB and the TaskManager's 12 GB of a 16 GB host; slots
# are the cores; parallelism.default is all the slots. Checkpointing is off (no interval set, as the local bench runs).
conf_script() {  # $1 = this host's private address
  cat <<EOF2
set -euo pipefail
cores=\$(nproc)
mkdir -p /mnt/ssd/flink
cat > /opt/flink/conf/config.yaml <<CONF
env:
  java:
    home: $JAVA
jobmanager:
  bind-host: 0.0.0.0
  rpc:
    address: $master
    port: $rpc
  memory:
    process:
      size: 2g
rest:
  bind-address: 0.0.0.0
  address: $master
  port: $rest
blob:
  server:
    port: $blob
taskmanager:
  bind-host: 0.0.0.0
  host: $1
  rpc:
    port: $tm_rpc
  data:
    port: $tm_data
  numberOfTaskSlots: \$cores
  memory:
    process:
      size: 12g
io:
  tmp:
    dirs: /mnt/ssd/flink
metrics:
  internal:
    query-service:
      port: $metrics
state:
  backend:
    type: rocksdb
parallelism:
  default: \$(( $n * \$cores ))
CONF
EOF2
}

tm_script() { echo "export JAVA_HOME=$JAVA; /opt/flink/bin/taskmanager.sh start"; }
stop_script() { echo "/opt/flink/bin/taskmanager.sh stop 2>/dev/null || true"; }

down() {
  each_host stop_script
  ssh -n "$first" "/opt/flink/bin/jobmanager.sh stop 2>/dev/null || true"
}

joined() {  # "TaskManagers slots" as the JobManager's REST lists them now (fails until it answers)
  curl -fsS "http://$master:$rest/taskmanagers" | python3 -c 'import json, sys; t = json.load(sys.stdin)["taskmanagers"]; print(len(t), sum(m["slotsNumber"] for m in t))'
}

up() {
  down  # (so that exactly N TaskManagers are listed, whatever ran before)
  ssh -n "$first" "export JAVA_HOME=$JAVA; /opt/flink/bin/jobmanager.sh start"
  each_host tm_script
  for _ in $(seq 1 90); do
    if read -r got slots < <(joined 2>/dev/null) && [ "$got" -ge "$n" ]; then
      echo "flink: JobManager $master:$rest, $got TaskManagers, $slots slots"; return 0
    fi
    sleep 2
  done
  echo "not all $n TaskManagers joined" >&2; return 1
}

case $cmd in
  install) each_host install_script && each_host conf_script && echo "flink: $V on $n hosts, configured" ;;
  up) up ;;
  down) down ;;
  *) echo "usage: flink.sh install|up|down hosts.txt" >&2; exit 2 ;;
esac
