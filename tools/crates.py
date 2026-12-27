#!/usr/bin/env python3
"""The workspace's crates, as CI reads them from the manifests (the floors cut into crates of their own, redesign step 16).

  crates.py cached   the crates CI caches by content (sccache, .github/actions/crate-cache): every crate of this
                     repository the program builds on, as `lib_name dir` lines. The program itself, which nearly every
                     change touches, and the crates over it are left to rustc.
  crates.py tests    the `-p` arguments of CI's unit tests (`cargo test --lib`, build.yml's `unit`): every default
                     member, whatever the change. Cargo tells rustc which crates a run names (CARGO_PRIMARY_PACKAGE), and
                     sccache keys a compile by every CARGO_ variable, so a crate below the program compiled for a run of
                     the program's tests alone is a different compile from main's, which names every crate, and is
                     never in the cache (12-13: each pull request's 3 misses beside main's 3 hits). Named in every run,
                     they are main's compiles; their own tests' builds (a test is a program, which sccache doesn't keep)
                     go beside the program's, and their tests take seconds.
  crates.py patched  whether the crates we take with changes of our own (`[patch.crates-io]`) are the ones both lock files
                     use, which `tests` asks too, so every run of CI does; `--published` also checks that they are the
                     published crates but for our changes (docs/agents/raise-datafusion.md).
"""
import io
import os
import subprocess
import sys
import tarfile
import tomllib
import urllib.request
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


def tests(crates, default):
    return [crates[f][0] for f in default]


def patches(folder="."):
    return manifest(folder).get("patch", {}).get("crates-io", {})


def patched():
    """What is wrong with the crates we take with changes of our own, or None: each comes from the commit both manifests name,
    in the program's lock file and in the page's. Cargo leaves a patch out with a warning alone when a version moved past it."""
    if patches("web") != patches():
        return "Cargo.toml and web/Cargo.toml name different [patch.crates-io]: a page is built from the program's crates"
    for lock in ("Cargo.lock", "web/Cargo.lock"):
        packages = tomllib.loads((ROOT / lock).read_text())["package"]
        for crate, at in patches().items():
            took = {p.get("source") for p in packages if p["name"] == crate}
            if took != {f"git+{at['git']}?rev={at['rev']}#{at['rev']}"}:
                return f"{lock} takes {crate} from {took or 'nowhere'}, not from [patch.crates-io]'s commit, so without our changes (docs/agents/raise-datafusion.md)"


def published():
    """What differs between the commit each patched crate came with and the crate as crates.io has it, or None."""
    git = lambda *a: subprocess.run(["git", "-C", ROOT, *a], check=True, capture_output=True).stdout
    for crate, at in patches().items():
        git("fetch", "-q", at["git"], at["rev"])
        first = git("rev-list", "--reverse", at["rev"], "--", crate).decode().split()[0]
        version = tomllib.loads(git("show", f"{first}:{crate}/Cargo.toml").decode())["package"]["version"]
        with urllib.request.urlopen(f"https://static.crates.io/crates/{crate}/{crate}-{version}.crate") as r:
            archive = tarfile.open(fileobj=io.BytesIO(r.read()))
        theirs = {f.name.split("/", 1)[1]: archive.extractfile(f).read() for f in archive if f.isfile()}
        for name in (".cargo_vcs_info.json", "Cargo.lock"):  # (left out: cargo reads neither)
            theirs.pop(name, None)
        ours = git("ls-tree", "-r", "--name-only", "-z", f"{first}:{crate}").decode().split("\0")[:-1]
        differ = sorted(set(ours) ^ set(theirs)) or [f for f in ours if git("show", f"{first}:{crate}/{f}") != theirs[f]]
        if differ:
            return f"{crate} {version}: {first[:12]} isn't the crate as published: {', '.join(differ[:5])}"


def main():
    crates, default = workspace()
    if sys.argv[1:2] in (["tests"], ["patched"]):
        wrong = patched() or ("--published" in sys.argv and published())
        if wrong:
            sys.exit(wrong)
    if sys.argv[1:] == ["cached"]:
        for lib, folder in cached(crates):
            print(lib, folder)
    elif sys.argv[1:2] == ["patched"]:
        print(f"{len(patches())} crates with our changes, from {', '.join(sorted({at['rev'][:12] for at in patches().values()})) or 'no commit'}")
    elif sys.argv[1:] == ["tests"]:
        print(" ".join(f"-p {name}" for name in tests(crates, default)))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
