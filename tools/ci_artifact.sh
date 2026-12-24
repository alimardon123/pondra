#!/usr/bin/env bash
# One platform's packages from the build workflow's run of a commit, into dist/:
#   tools/ci_artifact.sh linux-x64 [SHA]
# For a workflow that tries what the build made, started apart from it (deploy-check.yml on a tag,
# a test started by hand), without building it again. The build uploads each platform's packages
# as soon as they are made, before its suite runs, so this waits for them while that run goes on
# (`WAIT_MINUTES`, 150: a release's program is built twice, ADR-110), or takes a passed run of the same tree
# (`ci_build.sh`: a merge or a tag whose code a pull request's run built). A pull request's `ci`
# run names its packages `pr-linux-x64` (the release profile, for the runner's glibc), so they are
# never taken for what ships. Needs `gh` with GH_TOKEN (actions: read) and GITHUB_REPOSITORY.
set -euo pipefail
platform=$1 sha=${2:-$GITHUB_SHA} repo=$GITHUB_REPOSITORY
artifact() { gh api "repos/$repo/actions/runs/$1/artifacts" --jq ".artifacts[] | select(.name == \"${2:-pondra-$platform}\" and (.expired | not)) | .id" 2>/dev/null | head -1; }
# (artifact $2 of run $1, named $3, unpacked into dist/: the end)
take() {
  mkdir -p dist
  gh api "repos/$repo/actions/artifacts/$2/zip" > "pondra-$platform.zip"
  # (Git Bash on windows-latest has had no unzip since its 12-07 image: there, the job's Python)
  if command -v unzip > /dev/null; then unzip -qo "pondra-$platform.zip" -d dist; else python -m zipfile -e "pondra-$platform.zip" dist; fi
  rm "pondra-$platform.zip"
  echo "$3 from https://github.com/$repo/actions/runs/$1:" && ls dist
  exit 0
}
# (a night's test or bench takes the packages of the merge train's own run of this commit, at once: `pr-…`, the release
# profile, what every pull request's tests take. The build of what ships starts as the merge ends and has its packages an
# hour and more later, past the nights' own hour, or is stopped by a newer merge: 12-23's and 12-24's R2 checks and cluster
# bench waited for it and tried nothing. Of a commit merged by hand, the newest merge before it that the train built.
# Only a schedule takes them, since nothing that ships runs on one)
if [ "${GITHUB_EVENT_NAME:-}" = schedule ]; then
  while read -r run head; do
    case $(gh api "repos/$repo/compare/$head...$sha" --jq .status 2>/dev/null || true) in identical | ahead) ;; *) continue ;; esac
    id=$(artifact "$run" "pr-$platform" || true)
    [ -n "$id" ] || continue
    [ "$head" = "$sha" ] || echo "::notice::the merge train built no packages of $sha: those of $head, a merge before it, stand in"
    take "$run" "$id" "pr-$platform"
  done < <(gh api "repos/$repo/actions/workflows/build.yml/runs?branch=train&status=success&per_page=30" --jq ".workflow_runs[] | select(.head_repository.full_name == \"$repo\") | \"\(.id) \(.head_sha)\"" 2>/dev/null || true)
fi
# (once a minute: every wait polls the API, and the repository's allowance is 1,000 calls an hour)
gone=0
for _ in $(seq ${WAIT_MINUTES:-150}); do
  # (the newest run that builds: one stopped by a newer push, or skipped for a label, has nothing; and how many were stopped)
  # (security pass 3: a fork's run never supplies what ships, so only runs whose head repository is this one)
  # (nor the night's, which builds macOS and Windows alone: `ci_build.sh` finds those by name)
  read -r run status stopped < <(gh api "repos/$repo/actions/workflows/build.yml/runs?head_sha=$sha&per_page=10" --jq "[.workflow_runs[] | select(.head_repository.full_name == \"$repo\" and .event != \"schedule\")] | ([.[] | select(.conclusion != \"cancelled\" and .conclusion != \"skipped\")][0]) as \$r | \"\(\$r.id) \(\$r.status) \([.[] | select(.conclusion == \"cancelled\")] | length)\"" 2>/dev/null || true) || true
  [ -n "${run:-}" ] && [ "$run" != null ] || { run=$(bash "$(dirname "$0")/ci_build.sh" "$sha" "pondra-$platform"); status=completed; }
  id=$([ -n "$run" ] && artifact "$run" || true)
  if [ -z "$id" ] && [ "$status" = completed ]; then # (a push to main that built nothing, reusing a pull request's run: that run's)
    reused=$(bash "$(dirname "$0")/ci_build.sh" "$sha" "pondra-$platform"); [ -z "$reused" ] || { run=$reused; id=$(artifact "$run" || true); }
  fi
  [ -z "$id" ] || take "$run" "$id" "pondra-$platform"
  # (a run that doesn't build this platform: a pull request's `ci` builds linux-x64 alone, its
  # `full-ci` all but macOS Intel, and main Linux alone but on a version commit or by hand.
  # build.yml's `plan` has made its jobs, and not this one)
  jobs=$([ -n "$run" ] && gh api "repos/$repo/actions/runs/$run/jobs" --jq '.jobs[] | "\(.name) \(.status)"' 2>/dev/null || true)
  if grep -qx 'plan completed' <<< "$jobs" && grep -q '^linux-x64' <<< "$jobs" && ! grep -q "^$platform " <<< "$jobs"; then
    # (a tag on a commit main built for Linux alone: release.yml starts a build of every platform on it, waited for here)
    if [ "${GITHUB_REF_TYPE:-}" = tag ]; then sleep 60; continue; fi
    echo "::error::build run $run doesn't build $platform: a pull request's full-ci builds all but macos-x64, and the build workflow started by hand builds every platform" && exit 1
  fi
  if [ -n "$run" ] && [ "$status" = completed ]; then
    echo "::error::build run $run of $sha ended without pondra-$platform's packages" && exit 1
  fi
  # (main builds only its newest commit: a run still waiting when a newer push comes is stopped, and that commit
  # never builds. Five minutes of nothing but stopped runs, and no passed run of its tree, is that: say so, rather
  # than wait out the 150 minutes. 10-26's soak was a few minutes from it)
  if [ -z "$run" ] && [ "${stopped:-0}" -gt 0 ]; then gone=$((gone + 1)); else gone=0; fi
  if [ "$gone" -ge 5 ]; then
    echo "::error::every build run of $sha was stopped (main builds only its newest commit, and a newer push came before this one's run started), so it has no packages: start this on a commit whose build runs, such as main's newest" && exit 1
  fi
  sleep 60
done
echo "::error::no pondra-$platform packages for $sha after ${WAIT_MINUTES:-150} minutes" && exit 1
