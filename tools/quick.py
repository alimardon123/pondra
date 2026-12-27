#!/usr/bin/env python3
"""The unit tests and the program, built as fast as this machine can: for the loop of a change and its check. CI and the
gates build with the release profile, as before; this only answers sooner.

    python3 tools/quick.py                    # builds this worktree's unit tests as its files are now (nothing committed)
    python3 tools/quick.py name [name…]       # and runs the tests whose names hold one of these (`--exact`, … after `--`)
    python3 tools/quick.py --all              # and runs them all, the floors' too where Cargo's files or a floor changed
    python3 tools/quick.py --crate catalog …  # a floor crate's own tests (base, catalog, platform)
    python3 tools/quick.py --program FILE     # the program itself: PONDRA_BIN=FILE for the harness, or an arm of an A/B
    python3 tools/quick.py --small …          # the tests, built in less memory: for a machine of 16 GB

The compiler keeps its work between builds, reads the crate on every core, writes no debug information for the tests, and
makes the program's root crate in small units, each optimised alone. The root crate on four cores and 16 GB, 12-24:

                             the tests    --program    cargo build --release
    from nothing               6 min         8 min          10 to 16 min
    a line changed             55 s          87 s           the same
    a line more in write.rs                 3 min           the same
    a change of write.rs       2 min        3.5 min         the same

(The program's libraries once before, 11 minutes. A change to a floor, base/, catalog/ or platform/, starts from nothing.)
The program runs a tenth slower than a release's (TPC-H, each unit alone): an A/B takes two built this way, never one of each.

Every worktree is built in one place, a tree beside its target (`PONDRA_QUICK_DIR`, ~/.cache/pondra-quick; ~10 GB, 15 with
the program): only files that differ are written there, so what one worktree built the next one starts from, no file has to
be touched, and the worktree may be edited while it builds. One call at a time, its tests included (some read the sources):
the compiler takes up to 14 GB for the tests, 11 for the program. `--small` makes the tests from nothing in 12.4 GB and 460 s.
"""
import argparse, fcntl, glob, json, os, shutil, subprocess, sys, tempfile, time

AT = os.path.abspath(os.environ.get("PONDRA_QUICK_DIR") or os.path.expanduser("~/.cache/pondra-quick"))
TREE, TARGET, WRAPPER = (os.path.join(AT, x) for x in ("tree", "target", "rustc.py"))
MOST_GB = 14  # (what the root crate's tests take to build)
# `--small`: no work kept between builds, one thread before the units, 200 of those, and the compiler's allocator gives back
# what it has done with.
SMALL = {"PONDRA_QUICK_SMALL": "1", "CARGO_INCREMENTAL": "0", "CARGO_BUILD_JOBS": "2", "MALLOC_CONF": "narenas:2,dirty_decay_ms:0,muzzy_decay_ms:0,thp:never"}
FLOORS = ("base/", "catalog/", "platform/", "Cargo.")  # (what the root crate is built on)
# The program's root crate: optimised as a release's, in 256 units, so that a change makes few of them again, and each unit
# alone. (A release's pass over all of them, thin-local LTO, is half its build, and reads most again for a change in one.)
UNITS = "profile.release.package.pondra.codegen-units=256"


def rustc(args):
    """This file as cargo's wrapper of rustc: the root crate's front end runs on every core. (`-Zthreads` is a nightly option,
    which the stable compiler takes with RUSTC_BOOTSTRAP: for this crate alone, so no dependency sees a nightly one.)"""
    if any(a == "pondra" and b == "--crate-name" for b, a in zip(args, args[1:])) and "src/lib.rs" in args:
        os.environ["RUSTC_BOOTSTRAP"] = "1"
        args = args + (["-Ccodegen-units=200"] if "PONDRA_QUICK_SMALL" in os.environ else [f"-Zthreads={os.cpu_count()}"])
        if "opt-level=3" in args:
            args.append("-Clto=off")  # (the program's, `UNITS`: cargo sets it for every crate or none)
    os.execvp(args[0], args)


def git(where, *args, **env):
    return subprocess.run(["git", "-C", where, *args], check=True, capture_output=True, text=True, env={**os.environ, **env}).stdout.strip()


def sync(worktree):
    """Makes the build's tree the worktree as it is now, uncommitted and new files too (git's ignored ones left out)."""
    if not os.path.exists(os.path.join(TREE, ".git")):
        git(worktree, "worktree", "prune")
        git(worktree, "worktree", "add", "--detach", TREE, "HEAD")
    with tempfile.TemporaryDirectory() as d:
        index = os.path.join(d, "index")  # (a copy: the worktree's own stays as it is staged)
        with open(git(worktree, "rev-parse", "--path-format=absolute", "--git-path", "index"), "rb") as f, open(index, "wb") as to:
            to.write(f.read())
        git(worktree, "add", "-A", GIT_INDEX_FILE=index)
        now = git(worktree, "write-tree", GIT_INDEX_FILE=index)
    moved = git(TREE, "diff", "--name-only", git(TREE, "write-tree"), now).splitlines()
    git(TREE, "read-tree", "-u", "--reset", now)
    if any(p.startswith(FLOORS) for p in moved):
        # (the root crate reads all of a floor again: its kept work saves nothing then, and both in memory are 13 GB)
        for kept in glob.glob(os.path.join(TARGET, "*", "incremental", "pondra-*")):
            shutil.rmtree(kept, ignore_errors=True)


def free_gb():
    try:
        with open("/proc/meminfo") as f:
            return next(int(line.split()[1]) for line in f if line.startswith("MemAvailable")) / (1 << 20)
    except OSError:
        return MOST_GB


def built(command, **env):
    """The programs that cargo's `command` makes in the tree, each by its crate's name."""
    shutil.copyfile(__file__, WRAPPER)  # (not the tree's: an older worktree has none)
    os.chmod(WRAPPER, 0o755)
    env = {**os.environ, "CARGO_TARGET_DIR": TARGET, "CARGO_INCREMENTAL": "1", "RUSTC_WRAPPER": WRAPPER, **env}
    began, programs = time.monotonic(), {}
    p = subprocess.Popen(["cargo", *command, "--message-format=json-render-diagnostics"], cwd=TREE, env=env, stdout=subprocess.PIPE, text=True)
    for line in p.stdout:
        m = json.loads(line) if line.startswith("{") else {}
        if m.get("executable"):
            programs[m["target"]["name"]] = m["executable"]
    if p.wait() != 0 or not programs:
        sys.exit(p.returncode or "cargo named no program")
    print(f"built in {time.monotonic() - began:.0f} s: {', '.join(programs.values())}", file=sys.stderr)
    return programs


def run(program, where, names, more):
    """Runs the tests whose names hold one of `names` (all, for none): the test program's exit code."""
    # (a statement nested thousands deep takes more stack unoptimised than the 8 MB a test's thread has: `.cargo/config.toml`)
    env = {"PONDRA_SIM_SEEDS": "1", **os.environ, "RUST_MIN_STACK": str(64 << 20)}
    tests = subprocess.run([program, "--list"], env=env, check=True, capture_output=True, text=True).stdout.splitlines()
    for name in names:
        if not any(name in t for t in tests):
            sys.exit(f"no test's name holds {name}: nothing was run")  # (the test program itself says "ok, 0 passed")
    return subprocess.run([program, *names, *more], cwd=where, env=env).returncode


def changed(worktree):
    """What the root crate is built on (`FLOORS`) that the worktree changes since it left main."""
    try:
        since = git(worktree, "merge-base", "HEAD", "origin/main")
    except subprocess.CalledProcessError:
        return list(FLOORS)  # (a clone that knows no main)
    paths = git(worktree, "diff", "--name-only", since).splitlines()
    return [f for f in FLOORS if any(p.startswith(f) for p in paths)]


def tested(crates, a, theirs):
    """Builds the tests of `crates` ("": the root crate's) in one call and runs them, each crate's in its folder; stops at one that fails."""
    of = lambda c: "pondra" + (c and f"-{c}")
    doors = [] if "" in crates else ["--features", "doors"]  # (a floor as the program has it)
    tests = built(["test", "--lib", "--no-run", *(x for c in crates for x in ("-p", of(c))), *doors], CARGO_PROFILE_DEV_DEBUG="0", **(SMALL if a.small else {}))
    for c in crates if a.names or a.all or theirs else []:
        code = run(tests[of(c).replace("-", "_")], os.path.join(TREE, c), a.names, theirs)
        if code:
            sys.exit(code)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("names", nargs="*")
    a.add_argument("--all", action="store_true", help="run every test")
    a.add_argument("--program", metavar="FILE", help="the program itself, written to FILE")
    a.add_argument("--small", action="store_true", help="the tests in less memory, from nothing each time")
    a.add_argument("--crate", choices=["base", "catalog", "platform"], help="a floor crate's tests, not the root crate's")
    ours, theirs = (sys.argv[1:], []) if "--" not in sys.argv else (sys.argv[1:sys.argv.index("--")], sys.argv[sys.argv.index("--") + 1:])
    a = a.parse_args(ours)
    os.makedirs(AT, exist_ok=True)
    with open(os.path.join(AT, "lock"), "w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("another call builds or tests: waiting for it", file=sys.stderr)
            fcntl.flock(lock, fcntl.LOCK_EX)
        worktree = git(os.getcwd(), "rev-parse", "--show-toplevel")
        sync(worktree)
        if free_gb() < MOST_GB:
            print(f"only {free_gb():.1f} GB of memory is free: the build may take {MOST_GB}, and the kernel stops what is too much (--small takes less)", file=sys.stderr)
        if a.program:
            return shutil.copy(built(["build", "--release", "-p", "pondra", "--bin", "pondra", "--config", UNITS])["pondra"], a.program)
        if a.crate or not a.all:
            return tested([a.crate or ""], a, theirs)
        # (in one call with the root crate: alone, Cargo gives a floor's dependencies other features and builds them all again. So it
        # does for the platform's tests beside any crate's: only where that floor changed)
        floors = changed(worktree)
        tested([*(["base", "catalog"] if floors else []), ""], a, theirs)
        if "platform/" in floors:
            tested(["platform"], a, theirs)


if __name__ == "__main__":
    rustc(sys.argv[1:]) if len(sys.argv) > 1 and os.path.basename(sys.argv[1]).startswith("rustc") else main()
