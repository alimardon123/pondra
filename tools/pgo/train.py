#!/usr/bin/env python3
"""The work a release's program is tuned by (ADR-110): real work of every kind, run by a program built to count what runs.

  train.py COUNTING_PROGRAM OUT.profdata [--only hot,every] [--logs DIR]

COUNTING_PROGRAM is built with `-Cprofile-generate` (tools/pgo/build.sh count). The jobs are the repository's own benches
and checks, with no list of queries kept here: TPC-H from memory, from files, with too little memory and across three nodes,
TPC-DS, shuffles that spill or meet a hot key, short statements, transactions, streams, a kept view, files merged under a
writer, every function on every type (every.py), and each statement of the SQL forms. Three run at a time, as counts
don't mind the company. A process writes its counts as it ends, so the harness's nodes are stopped here where a
bench would kill them. A job that fails twice fails the training: a profile that lacks one would make what it covers slower.
"""
import argparse, os, runpy, shutil, subprocess, sys, tempfile, threading, time

HERE = os.path.dirname(os.path.abspath(__file__))
TOOLS = os.path.dirname(HERE)

# Three lines of work, about as long as each other: (name, tool, arguments), `{data}` a folder of this run's own. Ports are each its own.
LINES = [
    # (TPC-H with its money as DOUBLE, in memory; `spread` and `cold` have tpchgen's own DECIMALs)
    [("hot", "bench/ab_compare.py", "--a {bin} --b {bin} --data {data}/tpch-bench --port 21400 --rounds 2 --max-rounds 2 --min-effect 9 --out {data}/hot.json"),
     ("every", "pgo/every.py", "--port 23300"),
     ("spread", "spread_tpch.py", "--data {data}/tpch --queries {tools}/bench/tpch-queries --port 24100"),
     ("shuffles", "shuffle_spill.py", "--rows 2000000 --port 24300")],
    # (from files, no column held; the second node with too little memory for a big join, sort or group, which spill)
    [("cold", "bench/ab_compare.py", "--a {bin} --b {bin} --data {data}/tpch --port 25600 --rounds 2 --max-rounds 2 --min-effect 9 --hot-gb 0 --load ctas"
      " --b-env PONDRA_MEMORY_GB=0.3 --out {data}/cold.json"),
     ("tpcds", "tpcds_check.py", "run --hot --data {data}/tpcds --port 22600"),
     ("skew", "skew_check.py", "--port 24500")],
    [("short", "bench/statement_overhead.py", "--rounds 1 --port 20790"),
     ("pgbench", "bench/pgbench.py", "--secs 8 --port 28800"),
     ("nexmark", "bench/nexmark.py", "--engines pondra --events 1000000"),
     ("kept", "bench/ivm_batches.py", "--sf 1 --batches 1000 --first 990 --data {data}/parts --engines pondra --modes kept"),
     ("upkeep", "harness.py", "all --only upkeep --port 26600"),
     ("forms", "forms_check.py", "--form server,cluster --port 29500")],
]


def bench(tool, args):
    """In a process of its own: a bench as it is, its nodes asked to stop where it kills them."""
    sys.path.insert(0, TOOLS)
    import harness
    harness.Node.kill = lambda node: node.alive() and (node.stop(), True)[1] if node.p else False
    sys.argv = [tool, *args]
    sys.path.insert(0, os.path.dirname(os.path.join(TOOLS, tool)))
    runpy.run_path(os.path.join(TOOLS, tool), run_name="__main__")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("bin")
    ap.add_argument("out")
    ap.add_argument("--only", help="these jobs alone, comma-separated (to try one)")
    ap.add_argument("--logs", default=os.path.join(tempfile.gettempdir(), "pondra-pgo-logs"))
    ap.add_argument("--data", help="a folder that holds `tpch` and `tpcds` already, or keeps them (default: a new one, deleted at the end)")
    a = ap.parse_args()
    only = set(a.only.split(",")) if a.only else {name for line in LINES for name, *_ in line}
    binary, data = os.path.abspath(a.bin), os.path.abspath(a.data or tempfile.mkdtemp(prefix="pondra-pgo-"))
    counts = tempfile.mkdtemp(prefix="counts-", dir=data)
    os.makedirs(a.logs, exist_ok=True)
    # (%4m: four files the processes merge their counts into, not one a process: each is 50 MB)
    env = {**os.environ, "PONDRA_BIN": binary, "LLVM_PROFILE_FILE": os.path.join(counts, "%4m.profraw")}
    failed = []

    def run(name, *command):
        began = time.time()
        with open(os.path.join(a.logs, f"{name}.log"), "w") as log:
            code = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, env=env).returncode
        print(f"{name}: {'done' if code == 0 else f'failed ({code})'} in {time.time() - began:.0f} s", flush=True)
        if code:
            failed.append(name)
            print(open(os.path.join(a.logs, f"{name}.log")).read()[-3000:], flush=True)

    def job(name, tool, args):
        run(name, sys.executable, os.path.abspath(__file__), "bench", tool, *args.format(bin=binary, data=data, tools=TOOLS).split())

    def work(line):
        for of in line:
            if of[0] in only:
                job(*of)

    if only & {"hot", "cold", "spread"} and not os.path.exists(f"{data}/tpch/lineitem.parquet"):
        run("make-tpch", shutil.which("tpchgen-cli") or os.path.join(os.path.dirname(sys.executable), "tpchgen-cli"), "parquet", "-s", "1", "--output-dir", f"{data}/tpch")
    if "hot" in only and not failed and not os.path.exists(f"{data}/tpch-bench/lineitem.parquet"):
        run("prepare-tpch", sys.executable, os.path.join(TOOLS, "bench", "singlenode.py"), "prepare", "--data", f"{data}/tpch")
    if "tpcds" in only and not os.path.exists(f"{data}/tpcds/queries"):
        run("make-tpcds", sys.executable, os.path.join(TOOLS, "tpcds_check.py"), "prepare", "--data", f"{data}/tpcds")
    if not failed:
        lines = [threading.Thread(target=work, args=(line,)) for line in LINES]
        [t.start() for t in lines]
        [t.join() for t in lines]
        # (a check among them holds a speed too, which the other two lines and the counting can take from it: once more, alone)
        for of in [of for line in LINES for of in line if of[0] in failed]:
            failed.remove(of[0])
            job(*of)
    if not failed:
        sysroot = subprocess.run(["rustc", "--print", "sysroot"], capture_output=True, text=True, check=True).stdout.strip()
        host = next(line.split()[1] for line in subprocess.run(["rustc", "-vV"], capture_output=True, text=True, check=True).stdout.splitlines() if line.startswith("host: "))
        merge = os.path.join(sysroot, "lib/rustlib", host, "bin/llvm-profdata")  # (`rustup component add llvm-tools`)
        subprocess.run([merge, "merge", "-o", a.out, *(os.path.join(counts, f) for f in os.listdir(counts))], check=True)
        subprocess.run([merge, "show", "--topn=3", a.out], check=True)
    shutil.rmtree(counts if a.data else data, ignore_errors=True)
    sys.exit(f"the training failed: {', '.join(failed)}" if failed else 0)


if __name__ == "__main__":
    if sys.argv[1:2] == ["bench"]:
        bench(sys.argv[2], sys.argv[3:])
    else:
        main()
