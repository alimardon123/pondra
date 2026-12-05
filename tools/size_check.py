#!/usr/bin/env python3
"""One binary, kept small: the shipped program within its size budget (designs/redesign/redesign.md §10, step 0).

  size_check.py --bin PATH --platform linux-x64

Reads the budget for the platform from tools/size-budget.txt, which holds two numbers per platform: the
program's bytes as it ships (the dist profile, stripped), and the bytes it takes to download (gzip at level 6, as
the release's .tar.gz is made). Over either one, this fails and names both numbers. A change that needs more raises
the budget in tools/size-budget.txt in the same pull request, with a line saying why, so every byte added is a choice.
A pull request's own build, in the release profile, is checked as `linux-x64-release` (build.yml), so a pull request
that adds bytes fails itself, not main after it. A platform without a line is reported, not checked. One JSON line goes to stdout, and the numbers to the job's summary.

  size_check.py --bin PATH --platform linux-x64-release --main main-size.json [--out size.txt]

With --main (`tools/size_line.py`: main's program as CI last measured it), the line follows main: each number is the
larger of the file's and main's plus ROOM, so a change is held to what it adds over main, and main's own growth over
many changes doesn't stop every one after it (12-05: main's car measured 103,317,289 to download, 183 KB under the
file's line, and the next change of 244 KB failed for it; the line had been raised four times since 11-09 for main's
own growth). --out keeps this build's two numbers for the runs after it (build.yml's `size-<platform>` artifact).
"""
import argparse
import json
import os
import sys
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
BUDGET = os.path.join(HERE, "size-budget.txt")
ROOM = 0.02  # (over main's program and download: the 2% a line in tools/size-budget.txt leaves for growth)


def budgets(path=BUDGET):
    """Each platform's (program bytes, download bytes), from lines `platform program download` (`#` starts a comment)."""
    out = {}
    with open(path) as f:
        for line in f:
            line = line.split("#", 1)[0].split()
            if not line:
                continue
            platform, program, download = line
            out[platform] = (int(program), int(download))
    return out


def gzipped(path):
    """The program's bytes at gzip level 6, counted without keeping them."""
    z = zlib.compressobj(6, zlib.DEFLATED, 31)
    n = 0
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            n += len(z.compress(chunk))
    return n + len(z.flush())


def line(budget, main):
    """The two numbers a build is held to, and where each comes from: the file's (`budget`), or main's as CI last measured
    it plus ROOM where that is more (`main`, from `size_line.py`: {} when none was found)."""
    if not main:
        return budget, ("", "")
    followed = (int(main["program"] * (1 + ROOM)), int(main["download"] * (1 + ROOM)))
    said = f", main's {main['sha'][:8]} plus {ROOM:.0%}"  # (a change that needs more raises the file's number past it)
    return tuple(max(b, f) for b, f in zip(budget, followed)), tuple("" if b >= f else said for b, f in zip(budget, followed))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bin", required=True)
    p.add_argument("--platform", required=True)
    p.add_argument("--main", help="main's program as CI last measured it (size_line.py's JSON): the line follows it")
    p.add_argument("--out", help="write this build's program and download bytes here, for the runs after it")
    a = p.parse_args()
    program, download = os.path.getsize(a.bin), gzipped(a.bin)
    if a.out:
        with open(a.out, "w") as f:
            f.write(f"{program} {download}\n")
    budget = budgets().get(a.platform)
    out = {"platform": a.platform, "program": program, "download": download, "ok": True, "failed": []}
    whose = ("", "")
    if budget:
        main_size = json.load(open(a.main)) if a.main else {}
        budget, whose = line(budget, main_size)
        out["program_budget"], out["download_budget"] = budget
        if main_size:
            out["main"] = main_size
        if program > budget[0]:
            out["failed"].append(f"the program is {program:,} bytes, over its budget of {budget[0]:,}{whose[0]} (tools/size-budget.txt)")
        if download > budget[1]:
            out["failed"].append(f"its download is {download:,} bytes, over its budget of {budget[1]:,}{whose[1]} (tools/size-budget.txt)")
        out["ok"] = not out["failed"]
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as s:
            within = "no budget yet" if not budget else ("within its budget" if out["ok"] else "OVER its budget")
            held = f" of {budget[0] / 1e6:.1f} MB and {budget[1] / 1e6:.1f} MB{whose[1] or whose[0]}" if budget else ""
            s.write(f"Size ({a.platform}): the program {program / 1e6:.1f} MB, its download {download / 1e6:.1f} MB: {within}{held}.\n")
    print(json.dumps(out))
    for f in out["failed"]:
        print(f"::error title=Size budget::{f}")
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
