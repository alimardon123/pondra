#!/usr/bin/env bash
# Feldera's open edition, pinned, on this machine: its pipeline-manager in Docker with its API on :8080, for the
# benches that run it beside Pondra (tools/bench/nexmark.py --engines feldera, ivm_batches.py), and Feldera's own
# Nexmark suite at the same tag (`src`: its tables and queries, for nexmark.py --engines feldera-own).
#   feldera.sh up | down | src
set -euo pipefail
V=0.392.0
case ${1:?usage: feldera.sh up | down | src} in
up)
  command -v docker > /dev/null || { sudo apt-get update -qq && sudo apt-get install -y -qq docker.io > /dev/null; }
  sudo docker rm -f feldera > /dev/null 2>&1 || true
  sudo docker run -d --name feldera --network host images.feldera.com/feldera/pipeline-manager:$V > /dev/null
  for _ in $(seq 1 150); do
    if curl -sf localhost:8080/healthz > /dev/null; then echo "Feldera $V on :8080"; exit 0; fi
    sleep 2
  done
  echo "Feldera did not answer on :8080" >&2; exit 1 ;;
down) sudo docker rm -f feldera ;;
src)  # (Feldera's own Nexmark tables and queries, checked out once; prints where)
  src=$HOME/feldera-$V
  [ -d "$src" ] || git clone -q --depth 1 --branch "v$V" --filter=blob:none --sparse https://github.com/feldera/feldera "$src"
  git -C "$src" sparse-checkout set benchmark/feldera-sql && echo "$src" ;;
*) echo "usage: feldera.sh up | down | src" >&2; exit 2 ;;
esac
