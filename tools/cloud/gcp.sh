#!/usr/bin/env bash
# Machines on Google Cloud for the cluster benchmark (round 34): N node VMs and one client VM in a
# zone, a firewall that lets them reach each other and nobody else, and a bucket for the lake.
#
#   gcp.sh up N [--zone us-central1-a] [--machine n2-standard-8] [--client-machine e2-standard-4] [--client-disk-gb 30]
#               [--disk-gb 200] [--local-ssd] [--name pondra-bench] [--project P] [--network default]
#               [--vm-account EMAIL] [--ssh-pub-key FILE] [--ssh-from CIDR | --iap] [--max-hours 12] [--dry-run]
#   gcp.sh sync [--name pondra-bench] [--dry-run]     this kit, the benches, the binary and the host lists to the client VM
#   gcp.sh down [--name pondra-bench] [--zone Z] [--bucket] [--dry-run]
#   gcp.sh login                                      a session's gcloud and ssh key, from $GCP_SA_KEY (gcp_setup.sh)
#
# `up` writes, in this folder: hosts.txt (`user@external_ip private_ip` per node, what cluster.sh
# reads), hosts.internal.txt (the same over private addresses, for the client VM), client.txt
# (the client in the same form) and env.sh (`LAKE=gs://<project>-<name>/lake`, and a random
# PONDRA_ADMIN_TOKEN that the nodes answer). `up 0` makes the client alone: one machine for benches that run
# every engine on it (tools/cloud/feldera_round.sh). No cloud key is written anywhere: the VMs have the
# storage scope, and a node opens `gs://` with the VM's own account. `--dry-run` prints every command instead of running it.
#
# `--iap` is for a shell that can't reach port 22 (a cloud session's only way out is HTTPS): ssh goes
# through Google's IAP tunnel, the firewall lets in only the tunnel's addresses, the host lists name
# the VMs, and `up` writes ssh_config, which gcp.sh's own ssh and scp then use (yours: ssh -F ssh_config).
set -euo pipefail
# (a cloud session's environment sets a placeholder token for its proxy, which nothing fills for
# Google: it would stand in for the account `login` signed in as, and every call would be refused)
unset CLOUDSDK_AUTH_ACCESS_TOKEN

zone=us-central1-a machine=n2-standard-8 client_machine=e2-standard-4 name=pondra-bench
network=default ssh_from=0.0.0.0/0 pubkey= project= max_hours=12 disk_gb=200
ssd= dry=0 del_bucket=0 n= iap=0 vm_account= client_disk_gb=30
cmd=${1:?usage: gcp.sh up N | sync | down | login [options]}; shift
[ "$cmd" = up ] && { n=${1:?usage: gcp.sh up N [options]}; shift; }
while [ $# -gt 0 ]; do
  case $1 in
    --zone) zone=$2; shift ;;
    --machine) machine=$2; shift ;;
    --client-machine) client_machine=$2; shift ;;
    --client-disk-gb) client_disk_gb=$2; shift ;;
    --name) name=$2; shift ;;
    --project) project=$2; shift ;;
    --network) network=$2; shift ;;
    --ssh-pub-key) pubkey=$2; shift ;;
    --ssh-from) ssh_from=$2; shift ;;
    --max-hours) max_hours=$2; shift ;;
    --disk-gb) disk_gb=$2; shift ;;
    --vm-account) vm_account=$2; shift ;;
    --iap) iap=1 ;;
    --local-ssd) ssd=--local-ssd=interface=nvme ;;
    --bucket) del_bucket=1 ;;
    --dry-run) dry=1 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
case $n in *[!0-9]*) echo "up N: N is a number of nodes" >&2; exit 2 ;; esac

login() {  # gcloud as the key gcp_setup.sh made (base64, or the JSON itself), its project, and an ssh key
  : "${GCP_SA_KEY:?no GCP_SA_KEY: the owner runs gcp_setup.sh once and sets it in the environment}"
  key=$HOME/.config/pondra/gcp-key.json
  mkdir -p "$(dirname "$key")"
  (umask 077; case $GCP_SA_KEY in '{'*) printf '%s' "$GCP_SA_KEY" ;; *) printf '%s' "$GCP_SA_KEY" | base64 -d ;; esac > "$key")
  gcloud auth activate-service-account --key-file "$key" --quiet
  gcloud config set project "$(sed -n 's/.*"project_id": *"\([^"]*\)".*/\1/p' "$key")"
  if ! command -v ssh > /dev/null && [ "$(id -u)" = 0 ] && command -v apt-get > /dev/null; then  # (a session's image may have none)
    apt-get install -y -qq openssh-client > /dev/null 2>&1 || { apt-get update -qq && apt-get install -y -qq openssh-client > /dev/null; }
  fi
  command -v ssh > /dev/null || { echo "no ssh: install openssh-client" >&2; exit 1; }
  [ -f ~/.ssh/id_ed25519 ] || ssh-keygen -q -t ed25519 -N '' -f ~/.ssh/id_ed25519
}
[ "$cmd" = login ] && { login; exit; }

q() { case $1 in *[!A-Za-z0-9_./:=,@%+-]*) printf "'%s'" "$1" ;; *) printf '%s' "$1" ;; esac; }
run() {  # (a dry run shows the command, as it would be typed)
  if [ $dry = 1 ]; then printf '+'; for a in "$@"; do printf ' '; q "$a"; done; echo; else "$@"; fi
}
g() { run gcloud "$@" --project "$project"; }
there() { [ $dry = 0 ] && gcloud "$@" --project "$project" > /dev/null 2>&1; }  # (an `up` again, after a `down` that kept the bucket or an `up` that stopped half way)
say() { if [ $dry = 1 ]; then echo "  ($*)"; else echo "$*"; fi; }

# The project: asked of gcloud only on a real run (a dry run touches nothing, not even its config).
if [ -z "$project" ]; then
  if [ $dry = 1 ]; then project='<project>'; else project=$(gcloud config get-value project 2>/dev/null); fi
fi
[ -n "$project" ] || { echo "no project: gcloud config set project …, or --project" >&2; exit 2; }
bucket=$project-$name
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
user=pondra

cfg() { if [ -f ssh_config ]; then echo "-F ssh_config"; fi; }  # (up --iap's tunnel, for every ssh and scp here)

vm_names() {  # the VMs of this benchmark, found by label, so `down` needs no N
  gcloud compute instances list --project "$project" --filter "labels.pondra-bench=$name" --format 'value(name)'
}

up() {
  [ -n "$pubkey" ] || pubkey=$(ls ~/.ssh/id_ed25519.pub ~/.ssh/id_rsa.pub 2>/dev/null | head -1 || true)
  if [ -z "$pubkey" ]; then
    [ $dry = 1 ] && pubkey='<~/.ssh/id_ed25519.pub>' || { echo "no ssh key: ssh-keygen -t ed25519, or --ssh-pub-key FILE" >&2; exit 2; }
  fi
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  # /mnt/ssd is the local SSD when the machine has one, else a folder on the boot disk: the node's
  # cache, Spark's scratch and the generated data live there, and nothing else has to know which.
  cat > "$tmp/startup.sh" <<'EOF'
#!/bin/bash
set -eu
dev=/dev/disk/by-id/google-local-nvme-ssd-0
mkdir -p /mnt/ssd
if [ -e $dev ] && ! mountpoint -q /mnt/ssd; then mkfs.ext4 -q -F $dev; mount -o discard,noatime $dev /mnt/ssd; fi
chmod 777 /mnt/ssd
touch /var/lib/pondra-ready
EOF
  # (Google's IAP tunnel comes from these addresses: with --iap no other may ssh in)
  [ $iap = 1 ] && ssh_from=35.235.240.0/20
  if [ -f "$pubkey" ]; then echo "$user:$(cat "$pubkey")" > "$tmp/ssh-keys"; else echo "$user:<your public key>" > "$tmp/ssh-keys"; fi
  # The client VM's own key, for its ssh to the nodes (cluster.sh, scale.py): no agent to forward,
  # or to lose when your ssh to the client ends. `sync` puts it there, `down` deletes it.
  [ -f client_key ] || run ssh-keygen -q -t ed25519 -N '' -C "$name-client" -f client_key
  if [ -f client_key.pub ]; then echo "$user:$(cat client_key.pub)" >> "$tmp/ssh-keys"; else echo "$user:<client_key.pub>" >> "$tmp/ssh-keys"; fi
  [ $dry = 1 ] && { echo "# startup script:"; sed 's/^/#   /' "$tmp/startup.sh"; }

  # Between the benchmark's own VMs only (the source is their tag): Pondra's HTTP (8080), Flight (8815)
  # and Kafka (9092); Spark's master (7077), its web pages (8090, 8091: 8080 is Pondra's) and its
  # worker, driver and block manager ports, which spark.sh pins into 7100-7399; the ports an
  # executor picks for itself (Linux's 32768-60999); ssh from machine to machine.
  there compute firewall-rules describe "$name-internal" || g compute firewall-rules create "$name-internal" --network "$network" --direction INGRESS \
    --allow tcp:22,tcp:7077,tcp:7100-7399,tcp:8080,tcp:8090-8091,tcp:8815,tcp:9092,tcp:32768-60999,icmp \
    --source-tags "$name" --target-tags "$name"
  there compute firewall-rules describe "$name-ssh" || g compute firewall-rules create "$name-ssh" --network "$network" --direction INGRESS \
    --allow tcp:22 --source-ranges "$ssh_from" --target-tags "$name"
  # Soft delete off: by default GCS keeps a deleted object 7 days and bills it, and a lake deletes its log segments and
  # small files within minutes, so a run's cost and bytes would count a week of them (Cryo review S1, 12-07). A bucket
  # an earlier `up` made is turned off too.
  if there storage buckets describe "gs://$bucket"; then
    g storage buckets update "gs://$bucket" --soft-delete-duration=0
  else
    g storage buckets create "gs://$bucket" --location "${zone%-*}" --uniform-bucket-level-access --soft-delete-duration=0
  fi

  # A VM that nobody deletes costs money: it deletes itself after --max-hours (0: never).
  life=; [ "$max_hours" != 0 ] && life="--max-run-duration=${max_hours}h --instance-termination-action=DELETE"
  # shellcheck disable=SC2086  # ($ssd and $life are flags, or nothing)
  # Ubuntu 24.04 (glibc 2.39): runs a pull request's CI build (built on ubuntu-24.04) as well as a release's
  # (glibc 2.17); Debian 12's glibc 2.36 runs only the second.
  common="--zone $zone --image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud
    --boot-disk-type pd-balanced --scopes storage-rw --tags $name --labels pondra-bench=$name $life
    ${vm_account:+--service-account $vm_account}
    --metadata enable-oslogin=FALSE --metadata-from-file startup-script=$tmp/startup.sh,ssh-keys=$tmp/ssh-keys"
  names=; for i in $(seq 1 "$n"); do names="$names $name-$i"; done
  # shellcheck disable=SC2086
  if [ -n "$names" ]; then g compute instances create $names --machine-type "$machine" --boot-disk-size "${disk_gb}GB" $ssd $common; fi
  # shellcheck disable=SC2086
  g compute instances create "$name-client" --machine-type "$client_machine" --boot-disk-size "${client_disk_gb}GB" $common

  if [ $dry = 1 ]; then
    [ $iap = 1 ] && say "ssh_config: Host $name-*, ProxyCommand gcloud compute start-iap-tunnel %h 22 --listen-on-stdin"
    say "then: wait until each VM answers ssh, and write hosts.txt ($n lines), hosts.internal.txt, client.txt, env.sh"
    say "env.sh: LAKE=gs://$bucket/lake  BUCKET=gs://$bucket  PONDRA_ADMIN_TOKEN=<random>"
    return
  fi
  vms=$(gcloud compute instances list --project "$project" --filter "labels.pondra-bench=$name" \
    --format 'value(name,networkInterfaces[0].accessConfigs[0].natIP,networkInterfaces[0].networkIP)')
  if [ $iap = 1 ]; then
    printf 'Host %s-*\n  User %s\n  ProxyCommand env -u CLOUDSDK_AUTH_ACCESS_TOKEN gcloud compute start-iap-tunnel %%h 22 --listen-on-stdin --zone %s --project %s --verbosity warning\n' \
      "$name" "$user" "$zone" "$project" > ssh_config
  else
    rm -f ssh_config
  fi
  : > hosts.txt; : > hosts.internal.txt
  # (from here: the VM's address, or with --iap its name, which ssh_config's tunnel takes)
  at() { if [ $iap = 1 ]; then echo "$1"; else echo "$2"; fi; }
  for i in $(seq 1 "$n"); do
    read -r ext int <<< "$(echo "$vms" | awk -v v="$name-$i" '$1 == v { print $2, $3 }')"
    [ -n "$int" ] || { echo "VM $name-$i not found" >&2; exit 1; }
    echo "$user@$(at "$name-$i" "$ext") $int" >> hosts.txt; echo "$user@$int $int" >> hosts.internal.txt
  done
  read -r ext int <<< "$(echo "$vms" | awk -v v="$name-client" '$1 == v { print $2, $3 }')"
  echo "$user@$(at "$name-client" "$ext") $int" > client.txt
  # (the nodes listen on the network, so they answer only a token, the same on every node: cluster.sh sources
  # env.sh on each, and the kit's scripts send it; a new one each `up`)
  (umask 077; printf 'LAKE=gs://%s/lake\nBUCKET=gs://%s\nexport PONDRA_ADMIN_TOKEN=%s\n' "$bucket" "$bucket" "$(openssl rand -hex 24)" > env.sh)
  chmod 600 env.sh  # (0600: it holds the nodes' token; an env.sh from an older run keeps its 0644 otherwise)
  # The first ssh to each VM also puts its key in known_hosts (cluster.sh's ssh can't ask). Through
  # IAP the timeout covers gcloud's start and the tunnel's too.
  if [ $iap = 1 ]; then wait_s=30; else wait_s=5; fi
  for login in $(cut -d' ' -f1 hosts.txt client.txt); do
    ready=0
    for _ in $(seq 1 60); do
      # shellcheck disable=SC2046
      if ssh $(cfg) -n -o ConnectTimeout=$wait_s -o StrictHostKeyChecking=accept-new "$login" 'test -e /var/lib/pondra-ready' 2>/dev/null; then ready=1; break; fi
      sleep 5
    done
    [ $ready = 1 ] || { echo "$login does not answer ssh (gcp.sh down deletes the VMs)" >&2; exit 1; }
  done
  echo "up: $n nodes (hosts.txt), a client (client.txt), lake gs://$bucket/lake (env.sh)"
}

sync() {  # what the client VM needs to run scale.py: it runs inside the VPC, the nodes' ports are not open outside
  [ $dry = 1 ] || [ -f client.txt ] || { echo "no client.txt: gcp.sh up first" >&2; exit 2; }
  login=$(cut -d' ' -f1 client.txt 2>/dev/null || echo "$user@<client>")
  bin=${PONDRA_BIN:-$root/target/dist/pondra}
  # shellcheck disable=SC2046
  {
  run ssh $(cfg) "$login" 'mkdir -p pondra/tools/bench pondra/target/dist .ssh'
  run scp $(cfg) -q client_key "$login:.ssh/id_ed25519"
  run scp $(cfg) -rq "$here" "$login:pondra/tools/"
  run scp $(cfg) -rq "$root/tools/bench" "$root/tools/harness.py" "$root/tools/cover.py" "$login:pondra/tools/"  # (the benches, and the node harness they start Pondra with)
  run scp $(cfg) -q "$bin" "$login:pondra/target/dist/pondra"
  run scp $(cfg) -pq hosts.txt hosts.internal.txt env.sh "$login:pondra/"  # (-p: env.sh stays 0600 there)
  # (the client's ssh to the nodes over private addresses: its key, and their host keys asked for once)
  run ssh $(cfg) "$login" 'chmod 600 ~/.ssh/id_ed25519; [ ! -s pondra/hosts.txt ] || ssh-keyscan -H $(cut -d" " -f2 pondra/hosts.txt) >> ~/.ssh/known_hosts 2>/dev/null'
  }
  c=$(cfg); say "then: ssh ${c:+$c }$login, cd pondra"
}

down() {
  if [ $dry = 1 ]; then vms="<VMs-labelled-pondra-bench=$name>"; else vms=$(vm_names); fi
  # shellcheck disable=SC2086
  if [ -n "$vms" ]; then g compute instances delete $vms --zone "$zone" --quiet; fi || true
  g compute firewall-rules delete "$name-internal" "$name-ssh" --quiet || true
  if [ $del_bucket = 1 ]; then
    g storage rm --recursive "gs://$bucket" || true
  else
    say "the bucket gs://$bucket and the lake in it are kept (--bucket deletes them)"
  fi
  if [ $dry = 0 ] && [ -f hosts.txt ]; then
    for login in $(cut -d' ' -f1 hosts.txt client.txt 2>/dev/null); do ssh-keygen -R "${login#*@}" > /dev/null 2>&1 || true; done
  fi
  [ $dry = 1 ] || rm -f ssh_config client_key client_key.pub
}

"$cmd"
