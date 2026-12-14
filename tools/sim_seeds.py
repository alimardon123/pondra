#!/usr/bin/env python3
"""The sim's scenarios (src/sim/tests.rs) over a range of seeds, one process a seed, as the nightly run does (sim.yml).

    sim_seeds.py --bin <the library's test binary> --from N --count K [--timeout SECS] [--jobs J] [--out failed.json]

Each seed runs every scenario once (`PONDRA_SIM_SEED`), in a test binary of its own, so a failing seed never stops the
seeds after it, and a seed that never ends is stopped at `--timeout` and named as hung, with the scenarios still
running then. What failed goes to `--out` (JSON: each seed, its failed or hung scenarios and their first lines) and,
under GitHub Actions, to the job's summary, each with the command that runs it again anywhere:
`PONDRA_SIM_SEED=<seed> cargo test --release --lib -p pondra sim::<scenario>`. The exit code is 1 when any seed failed or hung.
"""
import argparse, concurrent.futures, json, os, re, signal, subprocess, sys, time

FAILED = re.compile(r"^test (sim::\S+) \.\.\. FAILED$", re.M)
RUNNING = re.compile(r"^test (sim::\S+) has been running for over", re.M)
PASSED = re.compile(r"^test sim::\S+ \.\.\. ok$", re.M)


def panics(out, test):
    """The lines of `test`'s panic in `out`: its first line and the next few (the sim's message names the seed and the faults)."""
    lines = out.splitlines()
    for i, line in enumerate(lines):
        if f"'{test}'" in line and "panicked at" in line:
            return lines[i:i + 4]
    return []


def one(bin_, seed, timeout):
    """Seed `seed`'s run: ("ok" | "failed" | "hung", the scenarios that failed or still ran, their lines, seconds)."""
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
        return "hung", still or ["(none named: every scenario ran under a minute)"], {}, time.time() - t0
    failed = sorted(set(FAILED.findall(out)))
    if p.returncode == 0:
        return "ok", [], {}, time.time() - t0
    if not failed:  # (it died without a test's failure: a crash, an abort, an overflow)
        return "failed", ["(the binary)"], {"(the binary)": out.splitlines()[-6:]}, time.time() - t0
    return "failed", failed, {t: panics(out, t) for t in failed}, time.time() - t0


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bin", required=True, help="the library's test binary (cargo test --release --lib --no-run)")
    ap.add_argument("--from", dest="first", type=int, required=True, help="the first seed")
    ap.add_argument("--count", type=int, required=True, help="how many seeds, from --from")
    ap.add_argument("--timeout", type=float, default=600, help="a seed's run past this many seconds is stopped and named hung")
    ap.add_argument("--jobs", type=int, default=1, help="seeds run at once")
    ap.add_argument("--out", default="sim-failed.json", help="the failed and hung seeds, as JSON")
    a = ap.parse_args()
    seeds = range(a.first, a.first + a.count)
    bad, secs, t0 = [], [], time.time()
    with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool:
        for seed, (how, tests, lines, took) in zip(seeds, pool.map(lambda s: one(a.bin, s, a.timeout), seeds)):
            secs.append(took)
            if how != "ok":
                bad.append({"seed": seed, "how": how, "scenarios": tests, "lines": lines})
                print(f"seed {seed}: {how}: {', '.join(tests)}", flush=True)
    secs.sort()
    said = (f"{a.count} seeds from {a.first} in {time.time() - t0:.0f} s (a seed's run: median {secs[len(secs) // 2]:.1f} s,"
            f" longest {secs[-1]:.1f} s): {len(bad)} failed or hung")
    print(said, flush=True)
    with open(a.out, "w") as f:
        json.dump({"from": a.first, "count": a.count, "bad": bad}, f, indent=1)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as f:
            f.write(f"{said}\n\n")
            for b in bad:
                for t in b["scenarios"]:
                    name = t if t.startswith("sim::") else ""
                    f.write(f"- seed {b['seed']} {b['how']}: `{t}`: `PONDRA_SIM_SEED={b['seed']} cargo test --release --lib -p pondra {name or 'sim::'}`\n")
                    if b["lines"].get(t):
                        f.write("  ```\n" + "\n".join("  " + x for x in b["lines"][t]) + "\n  ```\n")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
