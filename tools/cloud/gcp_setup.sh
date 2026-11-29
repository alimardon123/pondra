#!/usr/bin/env bash
# Once, by the account's owner, in Google Cloud Shell (signed in, gcloud there): a project for the
# test machines gcp.sh makes, and a key a Claude session drives them with.
#
#   bash gcp_setup.sh [PROJECT_ID] [--budget 300] [--dry-run]
#
# It makes (or, run again, reuses) the project on the open billing account, turns on what gcp.sh
# needs, and makes two service accounts, each with only what it needs:
#   pondra-claude  what a session runs gcp.sh as: VMs, their firewall rules, buckets and ssh through
#                  Google's IAP tunnel, in this project only; no billing, no IAM, no other project
#   pondra-vm      what the VMs run as (gcp.sh --vm-account): the objects in the project's buckets
# a budget alert mailed to the billing account's admins at 25, 50 and 90% of --budget (US dollars,
# credits not counted: counted, a trial spends $0 and the alert never fires), and a key for
# pondra-claude, base64 on one line in ~/pondra-gcp-key.txt, for the environment variable
# GCP_SA_KEY (`gcp.sh login` reads it). Run again, it keeps what exists and makes a new key; the
# old one stops working. `--dry-run` prints every command instead of running it.
#
# It is fetched and run on its own (curl … -o gcp_setup.sh), so it shares no code with gcp.sh.
set -euo pipefail

project='' budget=300 dry=0
while [ $# -gt 0 ]; do
  case $1 in
    --budget) budget=$2; shift ;;
    --dry-run) dry=1 ;;
    -*) echo "unknown option $1" >&2; exit 2 ;;
    *) project=$1 ;;
  esac
  shift
done

q() { case $1 in *[!A-Za-z0-9_./:=,@%+-]*) printf "'%s'" "$1" ;; *) printf '%s' "$1" ;; esac; }
run() { if [ $dry = 1 ]; then printf '+'; for a in "$@"; do printf ' '; q "$a"; done; echo; else "$@"; fi; }
there() { [ $dry = 0 ] && "$@" > /dev/null 2>&1; }
step() { echo; echo "== $*"; }
retry() {  # (a service account just made takes a few seconds before IAM knows it)
  [ $dry = 1 ] && { run "$@"; return; }
  for i in 1 2 3 4 5 6; do "$@" > /dev/null && return; sleep $((i * 5)); done
  echo "failed: $*" >&2; exit 1
}

step "the billing account"
if [ $dry = 1 ]; then ba='<billing-account>'; else
  ba=$(gcloud billing accounts list --filter open=true --format 'value(name.basename())' --limit 1)
fi
[ -n "$ba" ] || { echo "no open billing account: sign up for the free trial first (cloud.google.com/free)" >&2; exit 1; }
echo "$ba"

step "the project"
if [ -z "$project" ] && [ $dry = 0 ]; then  # (run again: the one made before, found by its label)
  project=$(gcloud projects list --filter labels.pondra=test --format 'value(projectId)' --limit 1)
fi
[ -n "$project" ] || project=pondra-test-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
there gcloud projects describe "$project" || run gcloud projects create "$project" --name "Pondra tests" --labels pondra=test
run gcloud billing projects link "$project" --billing-account "$ba"
run gcloud config set project "$project"
echo "$project"

step "the services (a minute or two), and the network's open doors closed"
run gcloud services enable --project "$project" compute.googleapis.com storage.googleapis.com \
  iap.googleapis.com iam.googleapis.com billingbudgets.googleapis.com
# A new project's network lets anyone try ssh and remote desktop on every VM; gcp.sh opens ssh
# itself, to its own VMs only (with --iap, only from Google's tunnel). The network comes a little
# after the API.
net=0
for _ in $(seq 1 12); do
  if [ $dry = 1 ] || there gcloud compute networks describe default --project "$project"; then net=1; break; fi
  sleep 5
done
[ $net = 1 ] || { echo "no default network yet: run this again in a minute, to close its ssh and remote desktop ports" >&2; exit 1; }
for rule in default-allow-ssh default-allow-rdp; do
  if [ $dry = 1 ] || there gcloud compute firewall-rules describe "$rule" --project "$project"; then
    run gcloud compute firewall-rules delete "$rule" --project "$project" --quiet
  else
    echo "$rule: none"
  fi
done

step "the service accounts and their rights"
claude=pondra-claude@$project.iam.gserviceaccount.com vm=pondra-vm@$project.iam.gserviceaccount.com
there gcloud iam service-accounts describe "$claude" --project "$project" ||
  run gcloud iam service-accounts create pondra-claude --project "$project" --display-name "Claude, for the Pondra test machines"
there gcloud iam service-accounts describe "$vm" --project "$project" ||
  run gcloud iam service-accounts create pondra-vm --project "$project" --display-name "Pondra test VMs"
# VMs and their disks; the firewall rules gcp.sh makes and deletes; buckets; ssh through IAP.
for role in compute.instanceAdmin.v1 compute.securityAdmin storage.admin iap.tunnelResourceAccessor; do
  retry gcloud projects add-iam-policy-binding "$project" --member "serviceAccount:$claude" --role "roles/$role" --condition None
done
# Starting a VM as pondra-vm, and as no other account (the project's default one is an editor).
retry gcloud iam service-accounts add-iam-policy-binding "$vm" --project "$project" \
  --member "serviceAccount:$claude" --role roles/iam.serviceAccountUser
retry gcloud projects add-iam-policy-binding "$project" --member "serviceAccount:$vm" --role roles/storage.objectAdmin --condition None
echo "$claude"; echo "$vm"

step "the budget alert"
if [ $dry = 0 ] && gcloud billing budgets list --billing-account "$ba" --format 'value(displayName)' 2>/dev/null | grep -qx 'Pondra trial'; then
  echo "kept: Pondra trial"
else
  run gcloud billing budgets create --billing-account "$ba" --display-name 'Pondra trial' --budget-amount "${budget}USD" \
    --credit-types-treatment exclude-all-credits \
    --threshold-rule percent=0.25 --threshold-rule percent=0.5 --threshold-rule percent=0.9 ||
    echo "not made (an account in another currency?): make it at https://console.cloud.google.com/billing/$ba/budgets, with credits unticked"
fi

step "the key"
key=$HOME/pondra-gcp-key.txt tmpd=$(mktemp -d) && tmp=$tmpd/key.json
trap 'rm -rf "$tmpd"' EXIT
run gcloud iam service-accounts keys create "$tmp" --iam-account "$claude" --project "$project"
if [ $dry = 0 ]; then
  new=$(sed -n 's/.*"private_key_id": *"\([^"]*\)".*/\1/p' "$tmp")
  (umask 077; base64 < "$tmp" | tr -d '\n' > "$key")
  for old in $(gcloud iam service-accounts keys list --iam-account "$claude" --project "$project" --managed-by user --format 'value(name.basename())'); do
    [ "$old" = "$new" ] || gcloud iam service-accounts keys delete "$old" --iam-account "$claude" --project "$project" --quiet
  done
fi
if command -v cloudshell > /dev/null && [ $dry = 0 ]; then cloudshell download "$key" || true; fi

step "done"
cat <<EOF
Project $project is ready. Next:
  1. Project settings → Cloud environment → the gear → Environment variables: add
     GCP_SA_KEY=<the whole one line in pondra-gcp-key.txt>   (it downloaded to your computer; or ⋮ → Download $key)
  2. Delete pondra-gcp-key.txt from your computer, and here: rm $key
EOF
