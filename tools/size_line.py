#!/usr/bin/env python3
"""Main's program as CI last measured it, for the release line of `tools/size_check.py --main`.

  GH_TOKEN=… GITHUB_REPOSITORY=owner/repo python3 tools/size_line.py --platform linux-x64-release > main-size.json

The linux-x64 build of every train car (the release profile, as a pull request's own) keeps what it measured as an
artifact, `size-linux-x64-release`, of the commit it built; a car whose linux-x64 builds the dist profile (a change to the
lock file, a build script or that profile) keeps it from build.yml's `release-size`, and main's run measures it there
when its commit kept none, so the line never stays on an older commit while main grows (12-09: it did, for 8 hours, once
the crate cuts' cars had built the dist profile). This walks the history of the commit being checked, first
parents only (a pull request's merge with main, main's landed cars), to the newest commit with one, and prints it:

  {"sha": "…", "program": 351392296, "download": 103317289, "run": "https://…"}

The line is then the larger of tools/size-budget.txt's and that size plus the room a change has (`size_check.py`,
ROOM): each change measured by what it adds over main, so the line never runs out as main grows, as the page's wasm
line does since 12-04 (`web_wasm_line.py`, which takes `newest` from here). `{}` when none is found (a token that can't
read the runs, or none in the last 200 commits kept one): the line is then tools/size-budget.txt's alone, as before.
"""
import argparse, io, json, os, subprocess, sys, zipfile

DEPTH = 200


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def api(path, raw=False):
    """A GET of the repository's `path` through `gh` (GH_TOKEN): it follows an artifact's redirect without the token."""
    body = subprocess.run(["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"], check=True, capture_output=True).stdout
    return body if raw else json.loads(body)


def newest(name):
    """The newest commit on the checked commit's first-parent history whose run kept an artifact `name`: its sha, the
    numbers its one file starts with (one or two), and the run's link; None when none of the last DEPTH commits has one."""
    head = git("rev-parse", "HEAD").strip()
    git("fetch", "--quiet", "--no-tags", f"--depth={DEPTH}", "origin", head)  # (the checkout's own history: one commit)
    history = git("rev-list", "--first-parent", f"--max-count={DEPTH}", head).split()
    kept = {}
    for page in (1, 2, 3):
        listed = api(f"actions/artifacts?name={name}&per_page=100&page={page}")["artifacts"]
        for a in listed:
            if not a.get("expired"):
                kept.setdefault(a["workflow_run"]["head_sha"], a)
        if len(listed) < 100:
            break
    for sha in history:
        if sha in kept:
            a = kept[sha]
            with zipfile.ZipFile(io.BytesIO(api(f"actions/artifacts/{a['id']}/zip", raw=True))) as z:
                numbers = [int(n) for n in z.read(z.namelist()[0]).decode().split()[:2]]
            return sha, numbers, f"https://github.com/{os.environ['GITHUB_REPOSITORY']}/actions/runs/{a['workflow_run']['id']}"
    return None


def main(platform):
    found = newest(f"size-{platform}")
    if not found:
        return {}
    sha, (program, download, *_), run = found
    return {"sha": sha, "program": program, "download": download, "run": run}


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--platform", required=True)
    a = p.parse_args()
    try:
        out = main(a.platform)
    except Exception as e:  # (the check falls back to tools/size-budget.txt: it never fails for want of main's size)
        print(f"size_line: main's program not found ({e})", file=sys.stderr)
        out = {}
    print(json.dumps(out))
