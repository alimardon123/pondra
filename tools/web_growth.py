#!/usr/bin/env python3
"""What a pull request adds to the page's download, against main's, and whether its own tools/web-budget/ file pays for it.

`python3 tools/web_growth.py web-sizes.json` (the JSON line `node tools/web_check.mjs --sizes` prints), in a pull
request's web job, on its merge commit (`HEAD^1` is main). It finds the newest main commit, from `HEAD^1` back, whose
build's web job passed, reads that module's brotli from its log, and fails when this one grew by more than the files
added to tools/web-budget/ since then, and 2 KB a change of layout alone moves it by.

Why: the budget is a sum, and each pull request checked on its own fits under it with main's room; six in one train
together did not, and the train halved down to them one by one (12-01: #1094, #1098, #1099, #1104 and #1105, each
+4 to +28 KB with no file). A pull request now learns on its own run what file to add, before it rides.
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

NOISE = 2048  # (tools/web-budget/README.md: a change of layout alone moves brotli by 1-2 KB)
BACK = 30  # main commits looked at for one whose web job ran (main builds the module only when the core or it changes)


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def gh(path):
    return subprocess.run(["gh", "api", path], check=True, capture_output=True, text=True).stdout


def number(line):
    return int(re.sub(r"[_,]", "", line.strip()))


def main_size(repo, sha):
    """The module's brotli bytes as main's build at `sha` measured it, or None when it didn't."""
    runs = json.loads(gh(f"repos/{repo}/actions/workflows/build.yml/runs?head_sha={sha}&per_page=20"))["workflow_runs"]
    for run in runs:
        if run["event"] not in ("push", "workflow_dispatch") or run["head_branch"] != "main":
            continue
        jobs = json.loads(gh(f"repos/{repo}/actions/runs/{run['id']}/jobs?per_page=100"))["jobs"]
        for job in jobs:
            if job["name"] == "web" and job["conclusion"] == "success":
                m = re.findall(r'"brotli_bytes":(\d+)', gh(f"repos/{repo}/actions/jobs/{job['id']}/logs"))
                if m:
                    return int(m[-1])
    return None


def paid(base):
    """The budget files added since `base`, and the bytes their first lines grant."""
    added = git("diff", "--name-only", "--diff-filter=A", base, "HEAD", "--", "tools/web-budget/").split()
    files = [f for f in added if f.endswith(".txt")]
    return files, sum(number(Path(f).read_text().splitlines()[0]) for f in files)


def say(text):
    print(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(text + "\n\n")


def main():
    sizes = re.findall(r'"brotli_bytes":(\d+)', Path(sys.argv[1]).read_text())
    if not sizes:
        say("Page size: the module's check said no size (it failed before measuring); nothing to compare.")
        return 0
    size = int(sizes[-1])
    repo = os.environ["GITHUB_REPOSITORY"]
    for sha in git("rev-list", "--first-parent", f"-{BACK}", "HEAD^1").split():
        base = main_size(repo, sha)
        if base is not None:
            break
    else:
        say(f"Page size: {size:,} B at brotli 11; no main build of the module in the last {BACK} commits to compare with.")
        return 0
    files, granted = paid(sha)
    growth = size - base
    head = f"Page size: {size:,} B at brotli 11, {growth:+,} B against main's {base:,} at {sha[:8]}"
    if growth <= granted + NOISE:
        say(f"{head}; budget files added: {granted:+,} B ({', '.join(files) or 'none'}). Fits.")
        return 0
    say(f"{head}: more than the {granted:+,} B that budget files added since then grant ({', '.join(files) or 'none'}), "
        f"with {NOISE:,} B for noise.\n\nAdd tools/web-budget/YYYY-MM-DD-what.txt with `+{growth - granted:,}` (or more) "
        "on its first line and what the bytes buy below it (tools/web-budget/README.md): without it, this pull request "
        "fits main's room alone but knocks a train of several over the budget.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
