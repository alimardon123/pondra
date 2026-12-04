#!/usr/bin/env bash
# Feldera beside Pondra and Flink (review feld1202/N1), every engine on one machine (`gcp.sh up 0 --client-machine
# e2-highmem-8 …`, then `gcp.sh sync`), run there from ~/pondra one phase at a time: its output in fr-<phase>[-ENGINES].log,
# its exit code in fr-<phase>[-ENGINES].done.
#   feldera_round.sh setup     Python, Java, Docker; Flink 2.3, Feldera (feldera.sh up); a small run of each engine
#   feldera_round.sh nx10 [ENGINES]    Nexmark, 10M events: all queries at once, then each alone (nexmark.py --alone)
#   feldera_round.sh nx100 [ENGINES]   100M events, all at once (Feldera's state on disk: in memory it outgrows the machine;
#                                      100,000 events a request: with 500,000 Feldera's manager gave up on one after 30 s)
#   (ENGINES: nexmark.py's --engines, default pondra,feldera,flink; the answers in nx10-ENGINES.json, `,` as `+`)
#   feldera_round.sh own10 | own100   Feldera's own suite and generator (its best case): all at once (own10: then each alone)
#   feldera_round.sh q5 [ENGINES]      TPC-H Q5 at SF10 in 10 insert batches, view kept vs re-run (ivm_batches.py)
set -uo pipefail
cd ~/pondra
export PONDRA_BIN=~/pondra/target/dist/pondra FLINK_PYTHON=~/venv-flink/bin/python
unset PONDRA_ADMIN_TOKEN  # (no cluster here: a node started with it set asks every request for it, and nexmark.py's local node sends none)
PYTHON=~/nx-venv/bin/python nx="$PYTHON tools/bench/nexmark.py --flink-parallelism $(nproc)"
phase=${1:?phase} eng=${2:-pondra,feldera,flink}; tag=${eng//,/+}; name=$phase${2:+-$tag}
{
set -x
case $phase in
setup) sudo apt-get update -qq && sudo apt-get install -y -qq python3.12-venv openjdk-17-jre-headless docker.io > /dev/null
       python3 -m venv ~/nx-venv && ~/nx-venv/bin/pip install -q duckdb pyarrow tpchgen-cli
       python3 -m venv ~/venv-flink && ~/venv-flink/bin/pip install -q 'apache-flink==2.3.0'
       bash tools/cloud/feldera.sh up && $nx --events 100000 --engines pondra,feldera,flink --only q0,q5 ;;
nx10) $nx --events 10000000 --engines "$eng" --alone > nx10-$tag.json ;;
nx100) $nx --events 100000000 --engines "$eng" --feldera-storage --chunk 100000 > nx100-$tag.json ;;
own10) $nx --events 10000000 --engines feldera-own --feldera-own "$(bash tools/cloud/feldera.sh src)" --alone > own10.json ;;
own100) $nx --events 100000000 --engines feldera-own --feldera-own "$(bash tools/cloud/feldera.sh src)" > own100.json ;;
q5) $PYTHON tools/bench/ivm_batches.py --sf 10 --batches 10 --engines "${2:-pondra,feldera,duckdb}" > q5${2:+-$tag}.json ;;
*) echo "phase?" >&2; false ;;
esac
} > fr-$name.log 2>&1
echo $? > fr-$name.done
