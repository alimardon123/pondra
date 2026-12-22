#!/usr/bin/env python3
"""Who a scope is for, counted (11-08 audit M8; design v2.1 §5, step 6).

What a request may see is its principal's scope, which its door passes to what it asks for, as an argument all the way
down: nothing reads who asks from the task it runs in (a spawned task would lose it, and then see nothing or everything).
Work no request asked for plans as the node's own (`Principal::node`), whose scope is whole. This counts, in src/ and the
crates (outside `#[cfg(test)] mod`s, comments and strings), by file:

  task   a task-local (or thread-local) that holds who asks: a `static` of a `Principal`, `Scope`, `Asker`, `Access` or
         `Role` in a `task_local!` or `thread_local!`. None: pass it instead.
  node   a place that runs work as the node's own: `spawn_node(` or `spawns::Node` (a task of the node's own,
         `spawns::Tasks`), or that plans or lists as the node's own, `Principal::node()` (a view's run, the lake's own
         definitions a column's move rewrites, a count over every row), outside auth.rs and spawns.rs, which define them.
         The baseline names each file's, so a new one shows in review.
  whole  a whole scope made by name: `Scope::everything()` outside rights.rs

With --baseline, a count above tools/scope-baseline.txt's, or a file the baseline doesn't name, fails: each may only fall.

  python3 tools/scope_check.py                  # report: every count
  python3 tools/scope_check.py --baseline       # CI: fail on a count that rose
  python3 tools/scope_check.py --write-baseline # after a change lowers one, record what is left
"""
import os, re, sys
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from layers import SOURCES, SHOWN, CRATE_FOLDER, SRC, strip_comments  # noqa: E402
BASELINE = os.path.join(ROOT, "tools", "scope-baseline.txt")

KINDS = {
    "node": (re.compile(r"\bspawn_node\(|\bspawns::Node\b|\bPrincipal::node\(\)"), {"auth.rs", "spawns.rs"}),
    "whole": (re.compile(r"\bScope::everything\(\)"), {"rights.rs"}),
}
LOCALS = re.compile(r"\b(?:task_local|thread_local)!\s*[{(](.*?)\n[})]", re.S)  # (a block, its closing brace at a line's start)
WHO = re.compile(r"\bstatic\s+\w+\s*:[^;]*\b(?:Principal|Scope|Asker|Access|Role)\b")
DESCRIBED = dict({k: p.pattern for k, (p, _) in KINDS.items()}, task="a task-local that holds who asks (pass it instead)")


def task(text):
    """The statics of `text`'s task- and thread-locals that hold who asks."""
    return sum(len(WHO.findall(block)) for block in LOCALS.findall(text))


def code_of(text, strings=False):
    """A file's text as code: its `#[cfg(test)] mod`s cut off, comments out, strings emptied (or kept, `strings=True`)."""
    m = re.search(r"#\[cfg\((?:all\()?test\b[^\]]*\]\s*mod\s", text)  # (`#[cfg(test)] mod`, `#[cfg(all(test, …))] mod`)
    return strip_comments(text[: m.start()] if m else text, strings)


def code(path):
    return code_of(open(path, encoding="utf-8").read())


def rust_files():
    """Each .rs file of the crates' folders (SOURCES) as (its path from the repository root, its full path). A crate's
    lib.rs is not counted (it only declares modules), except in src/."""
    for top in SOURCES:
        for dirpath, _, names in os.walk(top):
            for name in names:
                if name.endswith(".rs") and (top == SRC or name != "lib.rs"):
                    path = os.path.join(dirpath, name)
                    yield os.path.relpath(path, ROOT).replace(os.sep, "/"), path


def counts():
    out = Counter()
    for top in SOURCES:  # (the crates' folders: each file counted by its path in its folder, as src/'s are)
        for dirpath, _, names in os.walk(top):
            for name in names:
                if not name.endswith(".rs") or (top != SRC and name == "lib.rs"):
                    continue
                path = os.path.join(dirpath, name)
                rel = os.path.relpath(path, top).replace(os.sep, "/")
                text = code(path)
                for kind, (pattern, skip) in KINDS.items():
                    if rel not in skip:
                        n = len(pattern.findall(text))
                        if n:
                            out[(kind, rel)] += n
                n = task(text)
                if n:
                    out[("task", rel)] += n
    return out


def load(path=BASELINE):
    base = Counter()
    for line in open(path):
        line = line.split("#", 1)[0].strip()
        if line:
            kind, rel, n = line.split()
            base[(kind, rel)] = int(n)
    return base


def rose(now, path, kind):
    """The files whose count rose above the baseline at `path` (or that it doesn't name), as (rel, n, was), and how many
    fell below it. Each count may only fall."""
    base = {rel: n for (k, rel), n in load(path).items() if k == kind}
    up = [(rel, n, base.get(rel)) for rel, n in sorted(now.items()) if rel not in base or n > base[rel]]
    fell = sum(1 for rel, n in base.items() if now.get(rel, 0) < n)
    return up, fell


def write_baseline(path, kind, now, title):
    """Writes `now` as the baseline at `path`: its first line `title`, then the comment lines and notes it had."""
    head, of = notes(path)
    with open(path, "w") as f:
        f.write(f"{title}\n")
        f.writelines(f"{line}\n" for line in head)
        for rel, n in sorted(now.items()):
            f.write(f"{kind} {rel} {n}" + (f"  # {of[(kind, rel)]}" if (kind, rel) in of else "") + "\n")


def notes(path=BASELINE):
    """The baseline's own words, which --write-baseline keeps: its comment lines after the first, and each count's note
    (`reads python.rs 1  # why it stays`)."""
    head, of = [], {}
    for i, line in enumerate(open(path) if os.path.exists(path) else []):
        body, _, note = line.rstrip("\n").partition("#")
        if body.strip() and note.strip():
            kind, rel, _ = body.split()
            of[(kind, rel)] = note.strip()
        elif not body.strip() and i:
            head.append(line.rstrip("\n"))
    return head, of


def main():
    now = counts()
    if "--write-baseline" in sys.argv:
        head, of = notes()
        with open(BASELINE, "w") as f:
            f.write("# tools/scope_check.py's counts on main: each may only fall (`--write-baseline` after one does).\n")
            f.writelines(f"{line}\n" for line in head)
            for (kind, rel), n in sorted(now.items()):
                f.write(f"{kind} {rel} {n}" + (f"  # {of[(kind, rel)]}" if (kind, rel) in of else "") + "\n")
        print(f"wrote {len(now)} counts to {os.path.relpath(BASELINE, ROOT)}")
        return
    totals = Counter()
    for (kind, _), n in now.items():
        totals[kind] += n
    print(", ".join(f"{kind} {totals[kind]}" for kind in DESCRIBED))
    if "--baseline" not in sys.argv:
        for (kind, rel), n in sorted(now.items()):
            print(f"  {kind} {rel} {n}")
        return
    base = load()
    rose = [(k, r, n, base.get((k, r), 0)) for (k, r), n in sorted(now.items()) if n > base.get((k, r), 0)]
    for kind, rel, n, was in rose:
        print(f"{SHOWN[CRATE_FOLDER.get(rel, SRC)]}{rel}: {n} {kind}, the baseline has {was}: {DESCRIBED[kind]} may only fall (tools/scope_check.py)")
    fell = sum(1 for key, n in base.items() if now.get(key, 0) < n)
    if fell:
        print(f"({fell} counts fell below the baseline: --write-baseline records them)")
    sys.exit(1 if rose else 0)


if __name__ == "__main__":
    main()
