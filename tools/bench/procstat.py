"""A process tree's CPU-seconds and resident memory, from /proc (Linux): what the benches report for each
engine's own processes (`nexmark.py`, `flink_nexmark.py`, `ivm_batches.py`).

  cpu_s(pid)        user + system seconds of `pid` and its live descendants
  peak_mb(pid)      the most `pid` itself has held resident since it started (VmHWM)
  Peak(pid)         samples the tree's resident memory in a thread; .stop() gives the most seen, in MB
  Peak(read=f)      the same over `f()`, an engine's own figure in MB (Feldera's /stats: its pipeline runs elsewhere)
"""
import os, threading

TICK = os.sysconf("SC_CLK_TCK")


def _stat(pid):
    """`(ppid, utime + stime ticks)` of a process, or None once it's gone."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            rest = f.read().rsplit(")", 1)[1].split()  # (the name, in parentheses, may hold spaces)
        return int(rest[1]), int(rest[11]) + int(rest[12])
    except (OSError, IndexError, ValueError):
        return None


def tree(pid):
    """`pid` and every live process under it."""
    kids = {}
    for d in os.listdir("/proc"):
        if d.isdigit():
            s = _stat(d)
            if s:
                kids.setdefault(s[0], []).append(int(d))
    out, todo = [], [pid]
    while todo:
        p = todo.pop()
        out.append(p)
        todo += kids.get(p, [])
    return out


def cpu_s(pid):
    return sum((_stat(p) or (0, 0))[1] for p in tree(pid)) / TICK


def _status(pid, key):
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith(key + ":"):
                    return int(line.split()[1]) / 1024  # (kB)
    except OSError:
        pass
    return 0.0


def peak_mb(pid):
    return _status(pid, "VmHWM")


class Peak:
    """The most resident memory a process tree held while this ran (sampled every `every` seconds), or `read` gave."""
    def __init__(self, pid=None, every=0.25, read=None):
        self.read = read or (lambda: sum(_status(p, "VmRSS") for p in tree(pid)))
        self.every, self.most, self._end = every, 0.0, threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()

    def _run(self):
        while True:
            try:
                self.most = max(self.most, self.read())
            except Exception:  # (a sample that failed, as a request timing out: the next one counts)
                pass
            if self._end.wait(self.every):
                return

    def stop(self):
        self._end.set()
        self._t.join()
        return round(self.most, 1)
