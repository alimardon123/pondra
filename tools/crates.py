#!/usr/bin/env python3
"""The workspace's crates, as CI reads them from the manifests (the floors cut into crates of their own, redesign step 16).

  crates.py cached   the crates CI caches by content (sccache, .github/actions/crate-cache): every crate of this
                     repository the program builds on, as `lib_name dir` lines. The program itself, which nearly every
                     change touches, and the crates over it are left to rustc.
  crates.py tests    the `-p` arguments of CI's unit tests (`cargo test --lib`, build.yml's `unit`), for the changed
                     files on stdin, one a line (or ALL): the default members a change reaches, which are the crates it
                     changes and every crate over one of those. A file outside every member's folder is the root
                     crate's; the root manifest or the lock file reaches every crate.
"""
import os
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def manifest(folder):
    return tomllib.loads((ROOT / folder / "Cargo.toml").read_text())


def workspace():
    """Each member's folder ('.' the root's) to its package name, library name and the members it uses."""
    root = manifest(".")
    ws = root["workspace"]
    inherited = ws.get("dependencies", {})
    folders = ["."] + ws["members"]
    crates = {}
    for folder in folders:
        m = manifest(folder)
        name = m["package"]["name"]
        tables = [m] + list(m.get("target", {}).values())
        uses = set()
        for t in tables:
            for kind in ("dependencies", "dev-dependencies", "build-dependencies"):
                for key, dep in t.get(kind, {}).items():
                    at = ROOT / folder
                    if isinstance(dep, dict) and dep.get("workspace"):
                        dep, at = inherited.get(key, {}), ROOT
                    if isinstance(dep, dict) and "path" in dep:
                        used = Path(os.path.relpath((at / dep["path"]).resolve(), ROOT)).as_posix()
                        if used in folders:
                            uses.add(used)
        lib = m.get("lib", {}).get("name", name.replace("-", "_"))
        crates[folder] = (name, lib, uses)
    default = ws.get("default-members", folders)
    return crates, default


def below(crates, folder):
    """Every member `folder`'s crate builds on, near or far."""
    seen, todo = set(), list(crates[folder][2])
    while todo:
        f = todo.pop()
        if f not in seen:
            seen.add(f)
            todo.extend(crates[f][2])
    return seen


def cached(crates):
    return [(crates[f][1], f) for f in sorted(below(crates, "."))]


def tests(crates, default, files):
    if "ALL" in files or {"Cargo.toml", "Cargo.lock"} & set(files):
        reached = set(crates)
    else:
        members = sorted((f for f in crates if f != "."), key=len, reverse=True)
        changed = {next((m for m in members if f.startswith(m + "/")), ".") for f in files}
        reached = {f for f in crates if f in changed or below(crates, f) & changed}
    return [crates[f][0] for f in default if f in reached]


def main():
    crates, default = workspace()
    if sys.argv[1:] == ["cached"]:
        for lib, folder in cached(crates):
            print(lib, folder)
    elif sys.argv[1:] == ["tests"]:
        files = [line.strip() for line in sys.stdin if line.strip()]
        print(" ".join(f"-p {name}" for name in tests(crates, default, files)))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
