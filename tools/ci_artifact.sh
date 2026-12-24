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
# (once a minute: every wait polls the API, and the repository's allowance is 1,000 calls an hour)
gone=0
for _ in $(seq ${WAIT_MINUTES:-150}); do
  # (the newest run that builds: one stopped by a newer push, or skipped for a label, has nothing; and how many were stopped)
  # (security pass 3: a fork's run never supplies what ships, so only runs whose head repository is this one)
  # (nor the night's, which builds macOS and Windows alone: `ci_build.sh` finds those by name)
  read -r run status stopped branch < <(gh api "repos/$repo/actions/workflows/build.yml/runs?head_sha=$sha&per_page=10" --jq "[.workflow_runs[] | select(.head_repository.full_name == \"$repo\" and .event != \"schedule\")] | ([.[] | select(.conclusion != \"cancelled\" and .conclusion != \"skipped\")][0]) as \$r | \"\(\$r.id) \(\$r.status) \([.[] | select(.conclusion == \"cancelled\")] | length) \(\$r.head_branch)\"" 2>/dev/null || true) || true
  [ -n "${run:-}" ] && [ "$run" != null ] || { run=$(bash "$(dirname "$0")/ci_build.sh" "$sha" "pondra-$platform"); status=completed; branch=; }
  id=$([ -n "$run" ] && artifact "$run" || true)
  car=$run
  if [ -z "$id" ] && [ "$status" = completed ]; then # (a push to main that built nothing, reusing a pull request's run: that run's)
    reused=$(bash "$(dirname "$0")/ci_build.sh" "$sha" "pondra-$platform"); [ -z "$reused" ] || { run=$reused; id=$(artifact "$run" || true); }
  fi
  # (a scheduled test or bench of a commit whose own main build a newer merge stopped, as main builds only its newest
  # commit: the train's car built this very commit, and its packages, `pr-…` in the release profile, are what every pull
  # request's tests take. Only a schedule takes them, since nothing that ships runs on one. 12-20's nightly cluster-bench
  # found none twice: the car's run was the only one left)
  if [ -z "$id" ] && [ "$status" = completed ] && [ "${GITHUB_EVENT_NAME:-}" = schedule ] && [ "${branch:-}" = train ]; then
    id=$(artifact "$car" "pr-$platform" || true)
    if [ -n "$id" ]; then run=$car; echo "::notice::main's build of $sha was stopped by a newer merge: the train's build of it stands in (pr-$platform, the release profile)"; fi
  fi
  if [ -n "$id" ]; then
    mkdir -p dist
    gh api "repos/$repo/actions/artifacts/$id/zip" > "pondra-$platform.zip"
    # (Git Bash on windows-latest has had no unzip since its 12-07 image: there, the job's Python)
    if command -v unzip > /dev/null; then unzip -qo "pondra-$platform.zip" -d dist; else python -m zipfile -e "pondra-$platform.zip" dist; fi
    rm "pondra-$platform.zip"
    echo "pondra-$platform from https://github.com/$repo/actions/runs/$run:" && ls dist
    exit 0
  fi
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
