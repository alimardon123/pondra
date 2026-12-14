#!/usr/bin/env python3
"""The sim's scenarios (src/sim/tests.rs) over a range of seeds, one process a seed, as the nightly run does (sim.yml).

    sim_seeds.py --bin <the library's test binary> --from N --count K [--timeout SECS] [--budget SECS] [--out failed.json]

Each seed runs every scenario once (`PONDRA_SIM_SEED`), in a test binary of its own, so a failing seed never stops the
seeds after it, and a seed that never ends is stopped at `--timeout` and named as hung, with the scenarios still
running then. A run that passes `--budget` stops there (the seed going is named unfinished, the seeds after it not
run), so it ends with its report before the job's own timeout would cancel it with none. What failed goes to `--out`
(JSON: each seed, its failed or hung scenarios, their first lines and what they printed last) and, under GitHub Actions, to the job's summary,
each as it comes, with the command that runs it again anywhere:
`PONDRA_SIM_SEED=<seed> cargo test --release --lib -p pondra sim::<scenario>`. The exit code is 1 when any seed failed,
hung, ran no scenario, or wasn't run.
"""
import argparse, json, os, re, signal, subprocess, sys, time

FAILED = re.compile(r"^test (sim::\S+) \.\.\. FAILED$", re.M)
RUNNING = re.compile(r"^test (sim::\S+) has been running for over", re.M)
PASSED = re.compile(r"^test sim::\S+ \.\.\. ok$", re.M)
RAN = re.compile(r"^test result: ok\. (\d+) passed", re.M)


TAIL = 80   # (a failure's own output kept in the JSON: its last lines, where the nodes said what they did)


def panics(out, test):
    """The lines of `test`'s panic in `out`: its first line and the next few (the sim's message names the seed and the faults)."""
    lines = out.splitlines()
    for i, line in enumerate(lines):
        if f"'{test}'" in line and "panicked at" in line:
            return lines[i:i + 4]
    return []


def captured(out, test):
    """The last `TAIL` lines of what `test` printed (libtest's `---- <test> stdout ----` section), or []."""
    lines, start = out.splitlines(), f"---- {test} stdout ----"
    if start not in lines:
        return []
    mine = lines[lines.index(start) + 1:]
    end = next((i for i, x in enumerate(mine) if x.startswith("---- ") or x == "failures:"), len(mine))
    return mine[:end][-TAIL:]


def one(bin_, seed, timeout, hung="hung"):
    """Seed `seed`'s run: ("ok" | "failed" | `hung`, the scenarios that failed or still ran, their panics' lines, seconds,
    and what they printed: each failed scenario's own output, else the run's last lines)."""
    env = {**os.environ, "PONDRA_SIM_SEED": str(seed)}
    env.pop("PONDRA_SIM_SEEDS", None), env.pop("PONDRA_SIM_FROM", None)
    t0 = time.time()
    p = subprocess.Popen([bin_, "sim::", "--test-threads", os.environ.get("RUST_TEST_THREADS", "4")], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace", start_new_session=True)
    try:
        out, _ = p.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)  # (the binary and anything it started)
        out, _ = p.communicate()
        done = {m.group(0).split(" ")[1] for m in PASSED.finditer(out)}
        still = sorted(set(RUNNING.findall(out)) - done - set(FAILED.findall(out)))
        return hung, still or ["(none named: every scenario ran under a minute)"], {}, time.time() - t0, out.splitlines()[-TAIL:]
    failed = sorted(set(FAILED.findall(out)))
    if p.returncode == 0:
        if not (ran := RAN.search(out)) or int(ran[1]) == 0:   # (a rename `sim::` no longer matches would pass so)
            return "failed", ["(no scenario ran: does `sim::` still name them?)"], {}, time.time() - t0, out.splitlines()[-TAIL:]
        return "ok", [], {}, time.time() - t0, []
    if not failed:  # (it died without a test's failure: a crash, an abort, an overflow)
        return "failed", ["(the binary)"], {"(the binary)": out.splitlines()[-6:]}, time.time() - t0, out.splitlines()[-TAIL:]
    return "failed", failed, {t: panics(out, t) for t in failed}, time.time() - t0, {t: captured(out, t) for t in failed}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bin", required=True, help="the library's test binary (cargo test --release --lib --no-run)")
    ap.add_argument("--from", dest="first", type=int, required=True, help="the first seed")
    ap.add_argument("--count", type=int, required=True, help="how many seeds, from --from")
    ap.add_argument("--timeout", type=float, default=600, help="a seed's run past this many seconds is stopped and named hung")
    ap.add_argument("--budget", type=float, default=float("inf"), help="the whole run's seconds: the seeds past it aren't run")
    ap.add_argument("--out", default="sim-failed.json", help="the failed and hung seeds, as JSON")
    a = ap.parse_args()
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    bad, secs, t0 = [], [], time.time()

    def report(b):   # (each as it comes: the JSON and the summary hold it whatever stops the run after)
        bad.append(b)
        print(f"seed {b['seed']}: {b['how']}: {', '.join(b['scenarios'])}", flush=True)
        with open(a.out, "w") as f:
            json.dump({"from": a.first, "count": a.count, "bad": bad}, f, indent=1)
        if summary:
            with open(summary, "a") as f:
                for t in b["scenarios"]:
                    name = t if t.startswith("sim::") else "sim::"
                    f.write(f"- seed {b['seed']} {b['how']}: `{t}`: `PONDRA_SIM_SEED={b['seed']} cargo test --release --lib -p pondra {name}`\n")
                    if b["lines"].get(t):
                        f.write("  ```\n" + "\n".join("  " + x for x in b["lines"][t]) + "\n  ```\n")

    with open(a.out, "w") as f:
        json.dump({"from": a.first, "count": a.count, "bad": bad}, f, indent=1)
    for seed in range(a.first, a.first + a.count):
        left = a.budget - (time.time() - t0)
        if left <= 0:
            report({"seed": seed, "how": "not run", "scenarios": [f"(the run's {a.budget:.0f} s were spent: "
                    f"seeds {seed} to {a.first + a.count - 1} not run)"], "lines": {}})
            break
        how, tests, lines, took, output = one(a.bin, seed, min(a.timeout, left), "hung" if left >= a.timeout else "unfinished")
        secs.append(took)
        if how != "ok":
            report({"seed": seed, "how": how, "scenarios": tests, "lines": lines, "output": output})
    secs.sort()
    said = (f"{len(secs)} of {a.count} seeds from {a.first} in {time.time() - t0:.0f} s (a seed's run: median "
            f"{secs[len(secs) // 2] if secs else 0:.1f} s, longest {secs[-1] if secs else 0:.1f} s): {len(bad)} not ok")
    print(said, flush=True)
    if summary:
        with open(summary, "a") as f:
            f.write(f"\n{said}\n")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
