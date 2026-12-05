#!/usr/bin/env bash
# Start (or stop) a Pondra cluster on machines you can ssh into, all on one bucket.
#
#   cluster.sh start hosts.txt env.sh [extra serve flags…]
#   cluster.sh stop  hosts.txt
#   cluster.sh clock hosts.txt +120     every listed host's clock 120 s ahead (-120: behind), time sync off
#   cluster.sh clock hosts.txt sync     time sync back on, and the clock stepped to the right time
#   (a one-line hosts.txt shifts one host: chaos.py's clock experiments)
#
# hosts.txt: one "user@host private_ip" per line. env.sh: the bucket's credentials, sourced on
# each machine (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_ENDPOINT, AWS_REGION, and LAKE,
# e.g. s3://my-bucket/bench) and PONDRA_ADMIN_TOKEN (any long random text, `openssl rand -hex 24`,
# the same on every machine: the nodes listen on the network, and answer only it). The binary is target/dist/pondra (or $PONDRA_BIN), copied over.
# Each node serves HTTP on 8080, Flight on 8815 and Kafka on 9092.
set -euo pipefail
cmd=$1 hosts=$2 env=${3:-}
shift $(( $# < 3 ? $# : 3 ))
bin=${PONDRA_BIN:-$(dirname "$0")/../../target/dist/pondra}
if [ "$cmd" = clock ] && [ "$env" != sync ] && ! [[ $env =~ ^[+-]?[0-9]+$ ]]; then
  echo "usage: cluster.sh clock hosts.txt +N|-N|sync" >&2; exit 2
fi
while read -r login ip; do
  [ -z "$login" ] && continue
  case $cmd in
    clock)  # (time sync is chrony on one image, systemd-timesyncd on another: whichever there is)
      if [ "$env" = sync ]; then
        ssh -n "$login" "for u in chrony chronyd systemd-timesyncd; do sudo systemctl start \$u 2>/dev/null && break; done; sudo chronyc makestep 2>/dev/null || true"
        echo "synced $login"
      else
        ssh -n "$login" "for u in chrony chronyd systemd-timesyncd; do sudo systemctl stop \$u 2>/dev/null; done; sudo date -s \"@\$(( \$(date +%s) + $env ))\""
        echo "clock of $login moved by $env s"
      fi ;;
    start)
      # (the binary under its own name whatever $PONDRA_BIN calls it, put in place by a rename: a node still stopping
      # holds the old file open, which a copy over it fails on, "text file busy". 12-01: a binary named otherwise never ran)
      scp -q "$bin" "$login":/tmp/pondra.new
      scp -pq "$env" "$login":/tmp/  # (-p: env.sh keeps its 0600 mode on the node; it is only sourced there)
      ssh -n "$login" "mv -f /tmp/pondra.new /tmp/pondra; chmod +x /tmp/pondra; . /tmp/$(basename "$env"); nohup /tmp/pondra serve --dir \$LAKE --addr $ip:8080 \
        --flight 0.0.0.0:8815 --kafka 0.0.0.0:9092 --kafka-advertise $ip:9092 $* > /tmp/pondra.log 2>&1 &"
      echo "started $login ($ip)" ;;
    stop)
      # (until it has exited, its port freed: a node stopping drains first; past 30 s it is killed)
      ssh -n "$login" "pkill -x pondra || true; for i in \$(seq 30); do pgrep -x pondra > /dev/null || break; sleep 1; done; pkill -9 -x pondra || true"
      echo "stopped $login" ;;
  esac
done < "$hosts"
