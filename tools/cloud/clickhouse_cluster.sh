#!/usr/bin/env bash
# TPC-H on open-source ClickHouse, on the same Google Cloud VMs as the Pondra cluster (round 34's
# comparison): a ClickHouse server on each node, one shard a node; the six big tables as MergeTree
# parts <t>_local under Distributed tables named <t>; nation and region whole on every node; the 22
# queries run from node 1 (the initiator), timed from the client VM, each best of --runs.
#
#   clickhouse_cluster.sh up|load|run|down hosts.txt [SF] [--runs 3] [--out ch_cluster.json] [--dry-run]
#
# hosts.txt: `user@ip private_ip` per line (hosts.internal.txt, on the client VM); env.sh beside it
# gives BUCKET (gs://…: nodes 2..N copy nation and region from it). The Parquet is tpch_parts.sh's.
# Ports: native 7380, HTTP 7381, interserver 7382, on 0.0.0.0 (the firewall opens 7100-7399).
set -euo pipefail

cmd=${1:?usage: clickhouse_cluster.sh up|load|run|down hosts.txt [SF] [--runs 3] [--out ch_cluster.json] [--dry-run]}
hosts=${2:?hosts.txt}
shift 2
sf=100 runs=3 out=ch_cluster.json dry=0
if [ $# -gt 0 ] && [ "${1#--}" = "$1" ]; then sf=$1; shift; fi
while [ $# -gt 0 ]; do
  case $1 in
    --runs) runs=$2; shift ;;
    --out) out=$2; shift ;;
    --dry-run) dry=1 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
env=$(dirname "$hosts")/env.sh
[ -f "$env" ] && . "$env"  # (BUCKET; the nodes get it in their scripts, as tpch_parts.sh does)
[ "$cmd" != load ] || : "${BUCKET:?$env sets no BUCKET (gs://…: gcp.sh up writes it)}"
n=$(grep -c . "$hosts")
read -r first _ < "$hosts"
shards=$(awk 'NF { printf "<shard><internal_replication>false</internal_replication><replica><host>%s</host><port>7380</port></replica></shard>", $2 }' "$hosts")

header() {  # what each node's script starts with: its number, the bucket, the scale, the shards (one line)
  printf "set -euo pipefail\nnode=%s bucket='%s' sf=%s shards='%s'\n" "$1" "${BUCKET:-}" "$sf" "$shards"
}

each() {  # each SCRIPT-FUNCTION: runs its script on every node at once (given its number), and waits for all
  local i=0 pids= fail=0 login _ip script
  while read -r login _ip; do
    [ -z "$login" ] && continue
    i=$((i + 1))
    script=$("$1" "$i")
    if [ "$dry" = 1 ]; then printf '== [%s] %s\n%s\n' "$i" "$login" "$script"; continue; fi
    ssh -n "$login" "$script" > >(sed "s/^/[$i] /") 2>&1 &
    pids="$pids $!"
  done < "$hosts"
  for p in $pids; do wait "$p" || fail=1; done
  return $fail
}

on_first() {  # a command on node 1 (a dry run prints it); its output is ours
  if [ "$dry" = 1 ]; then printf '== [1] %s\n%s\n' "$first" "$1"; else ssh -n "$first" "$1"; fi
}

up_script() {  # ClickHouse, its config, the cluster, and the server on 7380 (node $1)
  header "$1"; cat <<'SH'
mkdir -p ~/ch /mnt/ssd/ch/data /mnt/ssd/ch/tmp /mnt/ssd/ch/log /mnt/ssd/tpch ~/ch/etc/config.d
[ -x ~/ch/clickhouse ] || (cd ~/ch && curl -fsSL https://clickhouse.com/ | sh)
cat > ~/ch/etc/config.xml <<'XML'
<clickhouse>
  <logger>
    <level>information</level>
    <log>/mnt/ssd/ch/log/server.log</log>
    <errorlog>/mnt/ssd/ch/log/server.err.log</errorlog>
  </logger>
  <listen_host>0.0.0.0</listen_host>
  <tcp_port>7380</tcp_port>
  <http_port>7381</http_port>
  <interserver_http_port>7382</interserver_http_port>
  <path>/mnt/ssd/ch/data/</path>
  <tmp_path>/mnt/ssd/ch/tmp/</tmp_path>
  <!-- file() reads only under user_files_path, and the Parquet is in /mnt/ssd/tpch (tpch_parts.sh):
       that is the user_files_path itself, so no copy or symlink is needed -->
  <user_files_path>/mnt/ssd/tpch/</user_files_path>
  <max_server_memory_usage_to_ram_ratio>0.8</max_server_memory_usage_to_ram_ratio>
  <users_config>users.xml</users_config>
</clickhouse>
XML
cat > ~/ch/etc/users.xml <<'XML'
<clickhouse>
  <profiles><default/></profiles>
  <quotas><default/></quotas>
  <users>
    <default>
      <password></password>
      <networks><ip>::/0</ip><ip>0.0.0.0/0</ip></networks>
      <profile>default</profile>
      <quota>default</quota>
      <access_management>1</access_management>
    </default>
  </users>
</clickhouse>
XML
printf '<clickhouse><remote_servers><tpch>%s</tpch></remote_servers></clickhouse>\n' "$shards" > ~/ch/etc/config.d/cluster.xml
# (pkill -x: by process name. A pattern would also match this script's own text, which names the server)
pkill -x clickhouse || true
for _ in $(seq 1 60); do pgrep -x clickhouse > /dev/null || break; sleep 1; done
nohup ~/ch/clickhouse server --config-file ~/ch/etc/config.xml > ~/ch/server.out 2>&1 < /dev/null &
for _ in $(seq 1 60); do
  if ~/ch/clickhouse client --port 7380 -q 'SELECT 1' > /dev/null 2>&1; then echo "node $node: up"; exit 0; fi
  sleep 1
done
echo "node $node: no answer on port 7380" >&2; tail -n 5 ~/ch/server.out >&2; exit 1
SH
}

load_script() {  # node $1's part as MergeTree tables; nation and region whole; then the Distributed tables
  header "$1"; cat <<'SH'
ch() { ~/ch/clickhouse client --port 7380 --schema_inference_make_columns_nullable=0 -q "$1"; }
mkdir -p /mnt/ssd/tpch
for t in nation region; do  # (node 1 made them whole; the others copy them from the bucket)
  [ -d /mnt/ssd/tpch/$t ] || gcloud storage cp -r "$bucket/tpch-sf$sf/$t" /mnt/ssd/tpch/
done
for spec in supplier:s_suppkey customer:c_custkey part:p_partkey partsupp:ps_partkey orders:o_orderkey lineitem:l_orderkey; do
  t=${spec%%:*} key=${spec#*:}
  ch "DROP TABLE IF EXISTS $t SYNC"
  ch "DROP TABLE IF EXISTS ${t}_local SYNC"
  ch "CREATE TABLE ${t}_local ENGINE = MergeTree ORDER BY $key AS SELECT * FROM file('/mnt/ssd/tpch/$t/*.parquet', Parquet)"
done
ch "DROP TABLE IF EXISTS nation SYNC"
ch "CREATE TABLE nation ENGINE = MergeTree ORDER BY n_nationkey AS SELECT * FROM file('/mnt/ssd/tpch/nation/*.parquet', Parquet)"
ch "DROP TABLE IF EXISTS region SYNC"
ch "CREATE TABLE region ENGINE = MergeTree ORDER BY r_regionkey AS SELECT * FROM file('/mnt/ssd/tpch/region/*.parquet', Parquet)"
for t in supplier customer part partsupp orders lineitem; do
  ch "CREATE TABLE $t AS ${t}_local ENGINE = Distributed(tpch, default, ${t}_local, rand())"
done
for t in supplier customer part partsupp orders lineitem; do ch "OPTIMIZE TABLE ${t}_local FINAL"; done
echo "node $node: loaded"
SH
}

counts_script() {  # on node 1: the rows of the eight tables, the big ones through their Distributed tables
  cat <<'SH'
for t in region nation supplier customer part partsupp orders lineitem; do
  echo "$t $(~/ch/clickhouse client --port 7380 -q "SELECT count() FROM $t")"
done
SH
}

down_script() {  # the server stopped, its data removed (node $1)
  header "$1"; cat <<'SH'
pkill -x clickhouse || true
for _ in $(seq 1 60); do pgrep -x clickhouse > /dev/null || break; sleep 1; done
rm -rf /mnt/ssd/ch
echo "node $node: down"
SH
}

check() {  # the row counts are TPC-H's (copied from tpch_parts.sh): stdin is "table count" lines
  local t got want ok bad=0
  while read -r t got; do
    case $t in
      region) want=5 ;; nation) want=25 ;;
      supplier) want=10000 ;; customer) want=150000 ;; part) want=200000 ;; partsupp) want=800000 ;; orders) want=1500000 ;;
      *) want= ;;
    esac
    if [ -n "$want" ] && [ "$t" != region ] && [ "$t" != nation ]; then want=$(awk -v w=$want -v sf="$sf" 'BEGIN { printf "%d", w * sf + 0.5 }'); fi
    if [ -z "$want" ]; then
      ok=$(awk -v g="${got:-0}" -v sf="$sf" 'BEGIN { d = g - 6e6 * sf; print (d < 0 ? -d : d) <= 0.02 * 6e6 * sf }')
      want="about $(awk -v sf="$sf" 'BEGIN { printf "%d", 6e6 * sf }')"
    else
      ok=$([ "${got:-0}" = "$want" ] && echo 1 || echo 0)
    fi
    if [ "$ok" = 1 ]; then echo "  $t: $got rows"; else echo "  $t: $got rows, expected $want" >&2; bad=1; fi
  done
  return $bad
}

case $cmd in
  up)
    each up_script
    on_first "echo clickhouse \$(~/ch/clickhouse client --port 7380 -q 'SELECT version()')" ;;
  load)
    each load_script
    if [ "$dry" = 1 ]; then on_first "$(counts_script)"; else ssh -n "$first" "$(counts_script)" | check; fi
    echo "loaded $n nodes, SF $sf" ;;
  run)
    python3 - "$first" "$runs" "$out" "$dry" "$root" "$n" "$sf" <<'PY'
import base64, json, os, re, shlex, subprocess, sys
first, runs, out, dry, root, nodes, sf = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4] == "1", sys.argv[5], int(sys.argv[6]), float(sys.argv[7])
sf = int(sf) if sf.is_integer() else sf
sys.path.insert(0, os.path.join(root, "tools", "cloud", "actions"))
import driver  # (the 22 queries, q15's view a CTE; nothing runs on import)

CH = "~/ch/clickhouse client --port 7380"
qs = driver.queries(os.path.join(root, "tools", "bench", "tpch-queries"))

def ssh(cmd, timeout=660):  # (the node's own 600 s limit comes first)
    return subprocess.run(["ssh", "-n", first, cmd], capture_output=True, text=True, timeout=timeout)

def last(text):  # the server's error line ("Code: …") if there is one, else the last line
    lines = [x for x in text.strip().splitlines() if x.strip()]
    code = [x for x in lines if x.startswith("Code:")]
    return (code[0] if code else lines[-1] if lines else "")[:300]

# Settings as client flags. A setting this server version rejects is dropped, and printed.
settings = {}
for k, v in [("distributed_product_mode", "global"), ("prefer_global_in_and_join", 1),
             ("join_use_nulls", 1), ("allow_experimental_correlated_subqueries", 1)]:
    if dry:
        settings[k] = v
        continue
    r = ssh(f"{CH} --{k}={v} -q 'SELECT 1' > /dev/null")
    if r.returncode:
        print(f"setting {k} dropped: {last(r.stderr)}", flush=True)
    else:
        settings[k] = v
flags = " ".join(f"--{k}={v}" for k, v in settings.items())
version = "" if dry else ssh(f"{CH} -q 'SELECT version()'").stdout.strip()

res = {"times": {}, "all_times": {}, "rows": {}, "errors": {}}
if not dry:
    os.makedirs("ch_cluster_answers", exist_ok=True)
for i in sorted(qs):
    n = str(i)
    sql = qs[i]
    # (the runs: all but the last discard their rows; the last one's rows are the answer)
    body = "\n".join([sql + "\nFORMAT Null;"] * (runs - 1) + [sql + "\nFORMAT TSVWithNames;"])
    cmd = f"echo {base64.b64encode(body.encode()).decode()} | base64 -d | timeout 600 {CH} {flags} --time --multiquery"
    if dry:
        print(f"ssh -n {first} {shlex.quote(cmd)}")
        break
    try:
        r = ssh(cmd)
    except subprocess.TimeoutExpired:
        r = None
    if r is None:
        msg = "timed out after 660 s"
    elif r.returncode == 124:
        msg = "timed out after 600 s"
    elif r.returncode:
        msg = last(r.stderr) or f"exit {r.returncode}"
    else:
        msg = ""
    # (--time prints each statement's seconds on stderr, as singlenode.py's ClickHouse runner reads them)
    times = [float(x) for x in (r.stderr if r else "").split() if re.fullmatch(r"\d+\.\d+", x)][-runs:]
    if not msg and len(times) < runs:
        msg = "no timings in the output"
    if msg:
        res["errors"][n] = msg[:300]
        print(f"q{n:<3} FAIL {msg[:300]}", flush=True)
        continue
    rows = max(len(r.stdout.splitlines()) - 1, 0)
    with open(f"ch_cluster_answers/q{n}.tsv", "w") as f:
        f.write(r.stdout)
    res["times"][n], res["all_times"][n], res["rows"][n] = min(times), times, rows
    print(f"q{n:<3} clickhouse x{runs}   {min(times):.2f}s  {rows} rows", flush=True)

if not dry:
    doc = {"engine": "clickhouse-cluster", "version": version, "nodes": nodes, "sf": sf, "runs": runs,
           "settings": settings, **res, "total_s": round(sum(res["times"].values()), 2), "failed": len(res["errors"])}
    with open(out, "w") as f:
        json.dump(doc, f, indent=1)
    print(f"{out}: {len(res['times'])} ok, {doc['failed']} failed, total {doc['total_s']} s", flush=True)
PY
    ;;
  down)
    each down_script ;;
  *) echo "usage: clickhouse_cluster.sh up|load|run|down hosts.txt [SF] [--runs 3] [--out ch_cluster.json] [--dry-run]" >&2; exit 2 ;;
esac
