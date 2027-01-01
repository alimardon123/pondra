#!/usr/bin/env bash
# The build workflow's run whose packages are this commit's: `tools/ci_build.sh [SHA [NAMES]]` prints
# its id, or nothing. NAMES are the packages a caller needs (`pondra-linux-x64`: a soak, a bench; the
# ones a push to main would make: build.yml); without them, every platform's, which only a version
# commit's run or one started by hand has (macOS Intel is built there alone).
# A run of this very commit if it built (and passed), else a passed run of a commit with the same tree: a pull request's run, when the merge to main changed nothing in it (the branch was
# up to date with main), so main never builds it twice (build.yml's `reuse`), and a release
# (release.yml) or the cluster bench (cluster-bench.yml) takes the pull request's packages, which
# its suite tested. Needs `gh` with GH_TOKEN (actions: read) and GITHUB_REPOSITORY. Never fails:
# nothing found prints nothing.
set -u
sha=${1:-$GITHUB_SHA}
name=${2:-}
repo=$GITHUB_REPOSITORY
# GitHub's answer, asked up to three times, since one lost answer reads as "never built" and costs a build of four hours. What
# it said goes to the log.
ask() {
  local out why n
  why=$(mktemp)
  for n in 1 2 3; do
    out=$(gh api "$@" 2> "$why") && { rm -f "$why"; printf '%s\n' "$out"; return; }
    grep -qE 'HTTP (404|422)' "$why" && break # (it isn't there: an answer)
    [ "$n" = 3 ] || sleep $((n * 5))
  done
  echo "ci_build.sh: no answer to $1: $(head -c 300 "$why")" >&2
  rm -f "$why"
  return 1
}
tree_of() { ask "repos/$repo/commits/$1" --jq .commit.tree.sha; }
# (a run that built: the five platforms' packages and `pondra` itself, or NAMES', not yet expired)
built() {
  local live n
  live=$(ask "repos/$repo/actions/runs/$1/artifacts?per_page=100" --jq '[.artifacts[] | select(.name | startswith("pondra-")) | select(.expired | not) | .name] | join(" ")') || return 1
  if [ -z "$name" ]; then [ "$(wc -w <<< "$live")" -eq 6 ]; return; fi
  for n in $name; do [[ " $live " == *" $n "* ]] || return 1; done
}
# (security pass 3: a fork's run never supplies what ships, so only runs whose head repository is this one)
passed() { ask "repos/$repo/actions/workflows/build.yml/runs?$1" --jq ".workflow_runs[] | select(.head_repository.full_name == \"$repo\" and .conclusion == \"success\") | \"\(.id) \(.head_sha)\""; }
# This commit's own runs first, asked for by the commit, not looked for in the list of all that passed: 0.91.0's tag didn't find its
# run so, half an hour after its failed job, run again, had turned it green, and built everything once more.
while read -r run _; do
  [ -n "$run" ] || continue
  if built "$run"; then echo "$run"; exit 0; fi
  echo "ci_build.sh: run $run of this commit passed, without all the packages asked for" >&2
done <<< "$(passed "head_sha=$sha&per_page=20")"
tree=$(tree_of "$sha")
[ -n "$tree" ] || exit 0
declare -A trees=()
while read -r run head; do
  [ -n "$run" ] && [ "$head" != "$sha" ] || continue
  [ -n "${trees[$head]+x}" ] || trees[$head]=$(tree_of "$head")
  if [ "${trees[$head]}" = "$tree" ] && built "$run"; then echo "$run"; exit 0; fi
done <<< "$(passed "status=success&per_page=60")"
exit 0
