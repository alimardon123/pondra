#!/usr/bin/env python3
"""The unit tests, built as fast as this machine can: for the loop of a change and its test. CI and the gates build with
the release profile, as before; this only answers sooner.

    python3 tools/quick.py                    # builds this worktree's unit tests as its files are now (nothing committed)
    python3 tools/quick.py name [name…]       # and runs the tests whose names hold one of these (`--exact`, … after `--`)
    python3 tools/quick.py --all              # and runs them all
    python3 tools/quick.py --crate catalog …  # a floor crate's own tests (base, catalog, platform)

What makes it fast (12-23, four cores, 16 GB): the root crate's tests built in 9 min 17 s from nothing and again after each
change. The compiler now keeps its work between builds (a change to `write.rs`: 117 s) and reads the crate on every core
(6 min 26 s from nothing, 55 s after a one-line change). No debug information: a 0.9 GB program where it was 2.1, with
smaller frames.

Every worktree is built in one place, a tree beside its target (`PONDRA_QUICK_DIR`, ~/.cache/pondra-quick; ~10 GB): only
files that differ are written there, so what one worktree built the next one starts from, no file has to be touched, and the
worktree may be edited while it builds. One call at a time, its tests included (some read the sources): the compiler takes up
to 11.5 GB.
"""
import argparse, fcntl, glob, json, os, shutil, subprocess, sys, tempfile, time

AT = os.path.abspath(os.environ.get("PONDRA_QUICK_DIR") or os.path.expanduser("~/.cache/pondra-quick"))
TREE, TARGET, WRAPPER = (os.path.join(AT, x) for x in ("tree", "target", "rustc.py"))
MOST_GB = 12  # (what the root crate's tests take to build, and a little)
FLOORS = ("base/", "catalog/", "platform/", "Cargo.")  # (what the root crate is built on)


def rustc(args):
    """This file as cargo's wrapper of rustc: the root crate's front end runs on every core. (`-Zthreads` is a nightly option,
    which the stable compiler takes with RUSTC_BOOTSTRAP: for this crate alone, so no dependency sees a nightly one.)"""
    if any(a == "pondra" and b == "--crate-name" for b, a in zip(args, args[1:])) and "src/lib.rs" in args:
        os.environ["RUSTC_BOOTSTRAP"] = "1"
        args = args + [f"-Zthreads={os.cpu_count()}"]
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
        for kept in glob.glob(os.path.join(TARGET, "debug", "incremental", "pondra-*")):
            shutil.rmtree(kept, ignore_errors=True)


def free_gb():
    try:
        with open("/proc/meminfo") as f:
            return next(int(line.split()[1]) for line in f if line.startswith("MemAvailable")) / (1 << 20)
    except OSError:
        return MOST_GB


def built(crate):
    """`crate`'s test program, built."""
    env = {**os.environ, "CARGO_TARGET_DIR": TARGET, "CARGO_INCREMENTAL": "1", "CARGO_PROFILE_DEV_DEBUG": "0", "RUSTC_WRAPPER": WRAPPER}
    shutil.copyfile(__file__, WRAPPER)  # (not the tree's: an older worktree has none)
    os.chmod(WRAPPER, 0o755)
    p = subprocess.Popen(["cargo", "test", "--lib", "--no-run", "--message-format=json-render-diagnostics", "-p", crate], cwd=TREE, env=env, stdout=subprocess.PIPE, text=True)
    program = None
    for line in p.stdout:
        m = json.loads(line) if line.startswith("{") else {}
        program = m.get("executable") or program
    if p.wait() != 0 or not program:
        sys.exit(p.returncode or "cargo named no test program")
    return program


def run(program, where, names, more):
    """Runs the tests whose names hold one of `names` (all, for none), and leaves with their answer."""
    # (a statement nested thousands deep takes more stack unoptimised than the 8 MB a test's thread has: `.cargo/config.toml`)
    env = {"PONDRA_SIM_SEEDS": "1", **os.environ, "RUST_MIN_STACK": str(64 << 20)}
    tests = subprocess.run([program, "--list"], env=env, check=True, capture_output=True, text=True).stdout.splitlines()
    for name in names:
        if not any(name in t for t in tests):
            sys.exit(f"no test's name holds {name}: nothing was run")  # (the test program itself says "ok, 0 passed")
    sys.exit(subprocess.run([program, *names, *more], cwd=where, env=env).returncode)


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("names", nargs="*")
    a.add_argument("--all", action="store_true", help="run every test")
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
        sync(git(os.getcwd(), "rev-parse", "--show-toplevel"))
        if free_gb() < MOST_GB:
            print(f"only {free_gb():.1f} GB of memory is free: the build may take {MOST_GB}, and the kernel stops what is too much", file=sys.stderr)
        began = time.monotonic()
        program = built(f"pondra-{a.crate}" if a.crate else "pondra")
        print(f"built in {time.monotonic() - began:.0f} s: {program}", file=sys.stderr)
        if a.names or a.all or theirs:
            run(program, os.path.join(TREE, a.crate or ""), a.names, theirs)


if __name__ == "__main__":
    rustc(sys.argv[1:]) if len(sys.argv) > 1 and os.path.basename(sys.argv[1]).startswith("rustc") else main()
