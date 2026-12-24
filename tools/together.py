#!/usr/bin/env python3
"""Runs several checks side by side on one machine, each apart from the others: most of ours wait on nodes far more than
they compute (two of the harness's six parts at once kept 4 cores about a quarter busy, 12-23), so a CI job for each
held a machine to wait on.

  together.py <<< "lane: a shell command
  lane: another, run after it in the same lane
  beside: python3 tools/x.py --port {port}"

One command a line, after its lane's name. Lanes run at once, and a lane's own commands one after the other, each whether
or not the one before it passed. A lane has a folder of its own as TMPDIR ($RUNNER_TEMP or /tmp, then together/<lane>: a
lake's branches are made beside it, so two checks in one folder would meet there), and `{port}` is its first port, 3,000
from the next lane's and below the ports the system hands out (a check uses up to 2,000 past its first). A command's
output is printed whole once it ends, never mixed with another's. One that goes past 25 minutes is
killed with all it started, and what it wrote is printed. When all have ended it exits 1 if any failed, naming them."""
import os, re, signal, subprocess, sys, tempfile, threading, time

FIRST, APART, LAST = 8000, 3000, 32768  # (the first lane's port, the room each has, and where Linux's own begin)
MOST = 25 * 60  # (seconds a command may take, over twice the longest: under its CI job's limit, so a hang says where it was)


def parse(text):
    """{lane: [command, …]}, as the lines say them."""
    lanes = {}
    for line in filter(None, map(str.strip, text.splitlines())):
        name, sep, command = line.partition(": ")
        if not sep or not re.fullmatch(r"[\w-]+", name):
            sys.exit(f"together.py: a line is `lane: command`, a lane's name of letters, digits, _ and -: {line!r}")
        lanes.setdefault(name, []).append(command)
    most = (LAST - FIRST) // APART
    if not 1 <= len(lanes) <= most:
        sys.exit(f"together.py: 1 to {most} lanes, not {len(lanes)}")
    return lanes


def shell(command, log, env, most):
    """The command's exit code, its output in `log`; past `most` seconds it is killed with all it started (124, as timeout(1))."""
    # (pipefail: a check piped to tee fails as the check does)
    p = subprocess.Popen(["bash", "-eo", "pipefail", "-c", command], stdout=log, stderr=subprocess.STDOUT,
                         stdin=subprocess.DEVNULL, env=env, start_new_session=True)
    try:
        return p.wait(most)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        p.wait()
        return 124


def run(lanes, folder, out=sys.stdout, most=MOST):
    """Every command to its end; those that failed, as `lane: command`."""
    failed, talk = [], threading.Lock()

    def lane(i, name, commands):
        tmp = os.path.join(folder, name)
        os.makedirs(tmp, exist_ok=True)
        for command in commands:
            t0 = time.time()
            with open(os.path.join(tmp, "output.txt"), "w+", errors="replace") as log:
                code = shell(command.replace("{port}", str(FIRST + APART * i)), log, {**os.environ, "TMPDIR": tmp}, most)
                log.seek(0)
                with talk:
                    if code:
                        failed.append(f"{name}: {command}")
                    out.write(f"::group::{name}: {'passed' if code == 0 else f'FAILED (exit {code})'} in {time.time() - t0:.0f} s: {command}\n")
                    out.writelines(log)
                    out.write("\n::endgroup::\n")
                    out.flush()

    def told(i, name, commands):
        try:
            lane(i, name, commands)
        except Exception as e:  # (a full disk: a thread's error would end it unsaid, and the run would pass)
            failed.append(f"{name}: {e!r}")

    threads = [threading.Thread(target=told, args=(i, *x)) for i, x in enumerate(lanes.items())]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return failed


if __name__ == "__main__":
    failed = run(parse(sys.stdin.read()), os.path.join(os.environ.get("RUNNER_TEMP") or tempfile.gettempdir(), "together"))
    for f in failed:
        print(f"FAILED {f}")
    sys.exit(1 if failed else 0)
