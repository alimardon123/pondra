"""Which code a check runs, for the impact map (tools/impact.py, .github/workflows/impact.yml).

With PONDRA_COVER_DIR set, `unit(name)` points LLVM_PROFILE_FILE at <dir>/<name>.<pid>/ for every process started inside it
(the program built with coverage, in continuous mode: a node killed with SIGKILL keeps the counts it had), and when it
ends merges what they counted into <dir>/<name>.profdata, with <dir>/<name>.json saying how long it took and whether it
passed. Without PONDRA_COVER_DIR it does nothing, so a check calls it always.
"""
import contextlib
import glob
import json
import os
import shutil
import subprocess
import time

DIR = os.environ.get("PONDRA_COVER_DIR")


def tool(name):
    """llvm-profdata or llvm-cov, the toolchain's own (rustup's llvm-tools: the LLVM the program was built with)."""
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], capture_output=True, text=True, check=True).stdout.strip()
    found = glob.glob(os.path.join(sysroot, "lib", "rustlib", "*", "bin", name))
    if not found:
        raise SystemExit(f"cover: no {name} in {sysroot} (rustup component add llvm-tools)")
    return found[0]


@contextlib.contextmanager
def unit(name):
    """The processes started inside count into unit `name`; the caller sets `said["ok"]` to whether the unit passed."""
    said = {"ok": None}
    if not DIR:
        yield said
        return
    d = os.path.join(DIR, f"{name}.{os.getpid()}")  # (this process's: two commands of a unit may run side by side, tools/together.py)
    os.makedirs(d, exist_ok=True)
    before = os.environ.get("LLVM_PROFILE_FILE")
    os.environ["LLVM_PROFILE_FILE"] = os.path.join(d, "%c%p.profraw")  # (%c: continuous, the counts are in the file as they go)
    t0 = time.time()
    try:
        yield said
    finally:
        if before is None:
            os.environ.pop("LLVM_PROFILE_FILE", None)
        else:
            os.environ["LLVM_PROFILE_FILE"] = before
        status = {"secs": round(time.time() - t0, 1), "ok": said["ok"]}
        with alone(name):
            merge(d, os.path.join(DIR, name), status)


@contextlib.contextmanager
def alone(name):
    """One process at a time adds to unit `name`'s counts."""
    import fcntl  # (where coverage is counted: Linux)
    with open(os.path.join(DIR, f".{name}.lock"), "w") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def merge(raw, d, status):
    """<raw>/*.profraw into <d>.profdata (only what ran: -sparse), and the unit's status beside it; the raw files go. A unit
    run again (a step's second command) adds to what it had."""
    raws = glob.glob(os.path.join(raw, "*.profraw"))
    status["processes"] = len(raws)
    if os.path.exists(d + ".json"):
        had = json.load(open(d + ".json"))
        status = {"secs": round(had.get("secs", 0) + status["secs"], 1), "processes": had.get("processes", 0) + len(raws),
                  "ok": None if had.get("ok") is None and status["ok"] is None else (had.get("ok") is not False and status["ok"] is not False)}
    if raws:
        had = [d + ".profdata"] if os.path.exists(d + ".profdata") else []
        r = subprocess.run([tool("llvm-profdata"), "merge", "-sparse", "-failure-mode=warn", *raws, *had, "-o", d + ".profdata.new"], capture_output=True, text=True)
        if r.returncode == 0:
            os.replace(d + ".profdata.new", d + ".profdata")
        else:
            status["merge"] = r.stderr[-500:]
    with open(d + ".json", "w") as f:
        json.dump({"unit": os.path.basename(d), **status}, f)
    shutil.rmtree(raw, ignore_errors=True)


if __name__ == "__main__":
    # `cover.py run <unit> -- <command…>`: a whole command as one unit (a workflow step's check), its exit status kept.
    import sys
    if len(sys.argv) < 4 or sys.argv[1] != "run" or sys.argv[3] != "--":
        sys.exit("usage: cover.py run <unit> -- <command…>")
    with unit(sys.argv[2]) as said:
        rc = subprocess.run(sys.argv[4:]).returncode
        said["ok"] = rc == 0
    sys.exit(rc)
