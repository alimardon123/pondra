#!/usr/bin/env bash
# Apache Fluss 1.0.0 on the machines Pondra's nodes run on, for fluss_bench.py --fluss-bootstrap:
# ZooKeeper and the coordinator on the first host, a tablet server on each.
#
#   fluss.sh install hosts.txt   Fluss unpacked to ~/engines/fluss-1.0.0 on each host, if missing
#   fluss.sh up      hosts.txt   clean start (an earlier run's data goes); waits until every tablet server is listed
#   fluss.sh down    hosts.txt   all stopped, /mnt/ssd/fluss deleted
#
# hosts.txt: `user@host private_ip` per line, as cluster.sh's. `up` waits through pyfluss's admin API:
# FLUSS_PY=~/venv/bin/python (default python3). Run it with Pondra's nodes stopped (spark.sh's rule).
# Java 11+: JAVA_HOME, else /usr/lib/jvm/java-17-openjdk-amd64 (Ubuntu 24.04).
#
# Ports, all in 7160-7179 (the firewall's 7100-7399 between VMs): ZooKeeper's client 7160, the
# coordinator's RPC 7161, each tablet server's RPC 7162. ZooKeeper's admin server is off (8080 is Pondra's).
#
# Replication 1: each bucket has one copy, on the tablet server leading it. An append is acknowledged once
# that copy has it: one machine's disk (no follower to wait for). Pondra acknowledges once the batch is
# committed to the lake, in object storage. Not the same durability; 3 replicas is the next thing to measure.
set -euo pipefail
V=1.0.0
cmd=${1:?usage: fluss.sh install|up|down hosts.txt} hosts=${2:?hosts.txt}
coord=$(awk 'NR == 1 { print $2 }' "$hosts")  # (host 1's private address: ZooKeeper and the coordinator)
hosts_n=$(grep -c . "$hosts")

vars() {  # the variables every script on a host reads: its number, its private address, the first host's
  printf '%s\n' "set -euo pipefail" "V=$V" "I=$1" "IP=$2" "COORD=$coord" \
    'FH=$HOME/engines/fluss-$V D=/mnt/ssd/fluss' \
    'export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64} FLUSS_CONF_DIR=$D/conf FLUSS_LOG_DIR=$D/log FLUSS_PID_DIR=$D/pid'
}

each_host() {  # each_host FUNCTION: FUNCTION's script (after vars), run on every host at once
  local i=0 pids= fail=0 login ip
  while read -r login ip; do
    [ -z "$login" ] && continue
    ssh -n "$login" "$(vars "$i" "$ip"; "$1")" > >(sed "s/^/[$i] /") 2>&1 &
    pids="$pids $!"; i=$((i + 1))
  done < "$hosts"
  for p in $pids; do wait "$p" || fail=1; done
  return $fail
}

install_script() {  # Fluss unpacked once; the archive is ours to delete
  cat <<'EOF'
set -euo pipefail
if [ ! -d "$HOME/engines/fluss-$V" ]; then
  mkdir -p "$HOME/engines" && cd "$HOME/engines"
  curl -fsSL "https://downloads.apache.org/fluss/fluss-$V/fluss-$V-bin.tgz" -o fluss.tgz
  tar -xzf fluss.tgz && rm fluss.tgz
fi
EOF
}

conf_script() {  # this host's conf: the shipped one, with its keys (a ZooKeeper's on the first host only)
  cat <<'EOF'
set -euo pipefail
[ -x "$JAVA_HOME/bin/java" ] || { echo "no Java at $JAVA_HOME (Fluss needs 11 or newer)" >&2; exit 1; }
sudo mkdir -p "$D" && sudo chown "$(id -un)" "$D"
rm -rf "$D/conf" && mkdir -p "$D/conf" "$D/log" "$D/pid" "$D/zookeeper"
cp -r "$FH/conf/." "$D/conf/"
cat > "$D/conf/server.yaml" <<YAML
zookeeper.address: $COORD:7160
default.bucket.number: 1
default.replication.factor: 1
data.dir: $D/data
remote.data.dir: $D/remote
bind.listeners: FLUSS://$IP:7162
advertised.listeners: FLUSS://$IP:7162
coordinator.port: 7161
tablet-server.id: $I
YAML
if [ "$I" = 0 ]; then
  cat > "$D/conf/zookeeper.properties" <<ZK
dataDir=$D/zookeeper
clientPort=7160
maxClientCnxns=0
admin.enableServer=false
ZK
fi
EOF
}

start_script() {  # the first host: ZooKeeper, then the coordinator; then this host's tablet server (the others wait for the coordinator)
  cat <<'EOF'
set -euo pipefail
if [ "$I" = 0 ]; then
  "$FH/bin/fluss-daemon.sh" start zookeeper "$D/conf/zookeeper.properties"
  "$FH/bin/coordinator-server.sh" start -Dbind.listeners=FLUSS://$IP:7161 -Dadvertised.listeners=FLUSS://$IP:7161
else
  for _ in $(seq 1 120); do (exec 3<>/dev/tcp/$COORD/7161) 2>/dev/null && break; sleep 1; done
fi
"$FH/bin/tablet-server.sh" start
EOF
}

stop_script() {  # the tablet server, then (first host) the coordinator and ZooKeeper; then the data goes
  cat <<'EOF'
set -euo pipefail
if [ -f "$D/conf/server.yaml" ]; then  # (the bin scripts read the conf: none yet on a first run)
  "$FH/bin/tablet-server.sh" stop || true
  if [ "$I" = 0 ]; then
    "$FH/bin/coordinator-server.sh" stop || true
    "$FH/bin/fluss-daemon.sh" stop zookeeper || true
  fi
fi
pkill -f '[o]rg.apache.fluss' || true  # (whatever a stop missed: its class names are Fluss's)
sudo rm -rf "$D"
EOF
}

wait_nodes() {  # until the coordinator lists $hosts_n tablet servers (pyfluss's admin API, 5 minutes at most)
  "${FLUSS_PY:-python3}" - "$coord:7161" "$hosts_n" <<'PY'
import asyncio, sys, time
import fluss

async def tablet_servers(bootstrap):
    conn = await fluss.FlussConnection.create(fluss.Config({"bootstrap.servers": bootstrap}))
    return sum(n.server_type == "TabletServer" for n in await conn.get_admin().get_server_nodes())

want, deadline, have = int(sys.argv[2]), time.time() + 300, 0
while time.time() < deadline:
    try:
        have = asyncio.run(tablet_servers(sys.argv[1]))
        if have >= want:
            sys.exit(print(f"fluss: {have} tablet servers in the cluster") or 0)
    except Exception as e:  # (still starting: the coordinator or a tablet server)
        have = f"{have} ({e})"
    time.sleep(2)
sys.exit(f"fluss: {want} tablet servers wanted, {have} listed")
PY
}

case $cmd in
  install) each_host install_script ;;
  up)
    each_host stop_script  # (a clean start)
    each_host conf_script
    each_host start_script
    wait_nodes
    echo "bootstrap: $coord:7161 (fluss_bench.py --fluss-bootstrap $coord:7161)" ;;
  down) each_host stop_script ;;
  *) echo "usage: fluss.sh install|up|down hosts.txt" >&2; exit 2 ;;
esac
