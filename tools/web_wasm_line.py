#!/usr/bin/env python3
"""Main's page module as CI last measured it, for the wasm line of `tools/web_check.mjs --sizes`.

  GH_TOKEN=… GITHUB_REPOSITORY=owner/repo python3 tools/web_wasm_line.py > main-wasm.json

The web job of every run that isn't a pull request's (the train's cars, main's own runs) keeps its module's size as an
artifact, `wasm-bytes`, of the commit it built. This walks the history of the commit being checked, first parents only
(a pull request's merge with main, main's landed cars), to the newest commit with one, and prints that size with what
`tools/web-wasm/` summed to there:

  {"sha": "…", "wasm_bytes": 62820867, "ledger": 62820883, "run": "https://…"}

The gate is then that size, plus the room a change has (`web_check.mjs`, ROOM), plus what files of `tools/web-wasm/`
were added since: each change measured by what it adds over main, so the room never runs out as main grows. `{}` when
none is found (a token that can't read the runs, or none in main's last 200 commits kept one): the gate is then the
folder's sum, as before.

The checked commit's own history, not main's tip: a run's checkout is main as its merge was made, and main may have
moved on by the time its web job runs. Main's newer files of `tools/web-wasm/` are then not in the checkout, and taken
off its line: #1199's run merged before #1192's 337 KB file and measured against main after it got a line 61 KB under
main's own module (12-04).
"""
import json, sys

from size_line import git, newest


def ledger(sha):
    """What `tools/web-wasm/`'s files summed to at `sha` (web_check's `budgetOf`)."""
    total = 0
    for name in sorted(git("ls-tree", "--name-only", sha, "tools/web-wasm/").split()):
        if name.endswith(".txt"):
            total += int(git("show", f"{sha}:{name}").split("\n")[0].strip().replace("_", "").replace(",", ""))
    return total


def main():
    found = newest("wasm-bytes")
    if not found:
        return {}
    sha, (size, *_), run = found
    return {"sha": sha, "wasm_bytes": size, "ledger": ledger(sha), "run": run}


if __name__ == "__main__":
    try:
        out = main()
    except Exception as e:  # (the gate falls back to the folder's sum: it never fails for want of main's size)
        print(f"web_wasm_line: main's module not found ({e})", file=sys.stderr)
        out = {}
    print(json.dumps(out))
