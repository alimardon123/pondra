#!/usr/bin/env bash
# Feldera beside Pondra and Flink (review feld1202/N1), every engine on one machine (`gcp.sh up 0 --client-machine
# e2-highmem-8 …`, then `gcp.sh sync`), run there from ~/pondra one phase at a time: its output in fr-<phase>.log,
# its exit code in fr-<phase>.done.
#   feldera_round.sh setup     Python, Java, Docker; Flink 2.3, Feldera (feldera.sh up); a small run of each engine
#   feldera_round.sh nx10      Nexmark, 10M events: all queries at once, then each alone (nexmark.py --alone)
#   feldera_round.sh nx100     100M events, all at once, Pondra and Feldera (Feldera's state on disk: in memory it outgrows the machine)
#   feldera_round.sh nx100f    100M events, all at once, Flink
#   feldera_round.sh own10 | own100   Feldera's own suite and generator (its best case): all at once, then each alone
#   feldera_round.sh q5        TPC-H Q5 at SF10 in 10 insert batches, view kept vs re-run (ivm_batches.py)
set -uo pipefail
cd ~/pondra
export PONDRA_BIN=~/pondra/target/dist/pondra FLINK_PYTHON=~/venv-flink/bin/python
PYTHON=~/nx-venv/bin/python nx="$PYTHON tools/bench/nexmark.py --flink-parallelism $(nproc)"
phase=${1:?phase}
{
set -x
case $phase in
setup) sudo apt-get update -qq && sudo apt-get install -y -qq python3.12-venv openjdk-17-jre-headless docker.io > /dev/null
       python3 -m venv ~/nx-venv && ~/nx-venv/bin/pip install -q duckdb pyarrow tpchgen-cli
       python3 -m venv ~/venv-flink && ~/venv-flink/bin/pip install -q 'apache-flink==2.3.0'
       bash tools/cloud/feldera.sh up && $nx --events 100000 --engines pondra,feldera,flink --only q0,q5 ;;
nx10) $nx --events 10000000 --engines pondra,feldera,flink --alone > nx10.json ;;
nx100) $nx --events 100000000 --engines pondra,feldera --feldera-storage > nx100.json ;;
nx100f) $nx --events 100000000 --engines flink > nx100f.json ;;
own10) $nx --events 10000000 --engines feldera-own --feldera-own "$(bash tools/cloud/feldera.sh src)" --alone > own10.json ;;
own100) $nx --events 100000000 --engines feldera-own --feldera-own "$(bash tools/cloud/feldera.sh src)" --alone > own100.json ;;
q5) $PYTHON tools/bench/ivm_batches.py --sf 10 --batches 10 > q5.json ;;
*) echo "phase?" >&2; false ;;
esac
} > fr-$phase.log 2>&1
echo $? > fr-$phase.done
