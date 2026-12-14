#!/usr/bin/env python3
"""What tracing costs a statement: the same node, the same lake, with and without a traces endpoint (`OTEL_*`).

  statement_overhead.py [--bin target/release/pondra] [--rounds 3] [--statements 2000] [--rows 1000] [--port 20790]

Setting A has no OTEL endpoint (tracing off: a statement pays one state lookup and one `Option` check). Setting B sends
its spans to a local receiver that answers 200 (`OTEL_EXPORTER_OTLP_ENDPOINT`; the metrics push is held back by a long
export interval, so what B adds is the spans). Each round runs A, B, B, A: a fresh node on the same lake each time, so
what the machine does drifts over both settings alike. A node runs `--statements` statements over HTTP `/sql` one after
another: half `SELECT 1 AS k` (tiny), half `SELECT k, count(*) FROM t WHERE k > <n> GROUP BY k` (plain), each plain one with
its own literal so no remembered answer serves it. The table has `--rows` rows.

Prints the median and the 99th percentile of each statement kind per setting (pooled over the rounds, in ms), and what the
receiver took from B's nodes: the spans, and `pondra_spans_dropped_total` at the end of each B run.
"""
import argparse, http.server, json, os, statistics, sys, tempfile, threading, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
import harness
from harness import Node, call, metrics_of, sql, until


def p99(xs):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(0.99 * (len(xs) - 1))))]


def free_port(start):
    import socket
    for p in range(start, 32768):
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", p))
                return p
            except OSError:
                pass
    raise RuntimeError("no free port below 32768")


class Receiver(http.server.BaseHTTPRequestHandler):
    """Answers every POST with 200 and counts the spans it was sent (`ExportTraceServiceRequest`'s `spans`)."""
    spans = 0
    lock = threading.Lock()

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/v1/traces" and raw:
            n = sum(len(s["spans"]) for rs in json.loads(raw)["resourceSpans"] for s in rs["scopeSpans"])
            with Receiver.lock:
                Receiver.spans += n
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *a):
        pass


def run(bin, lake, port, env, statements, rows_n, settle):
    """One fresh node on `lake`: its statements' latencies (ms) by kind, and its dropped spans at the end. `settle`: wait one
    push (10 s) after the statements, so the spans they queued go out before the node stops."""
    node = Node(lake, port, env=env, bin=bin).start()
    try:
        tiny, plain = [], []
        for i in range(statements):
            t0 = time.perf_counter()
            if i % 2 == 0:
                sql(port, "SELECT 1 AS k")
                tiny.append((time.perf_counter() - t0) * 1000)
            else:
                n = (i // 2) % rows_n  # each plain statement its own literal (0 to rows_n - 1)
                sql(port, f"SELECT k, count(*) FROM t WHERE k > {n} GROUP BY k")
                plain.append((time.perf_counter() - t0) * 1000)
        if settle:
            time.sleep(11)
        dropped = metrics_of(port).get("pondra_spans_dropped_total", 0)
        return tiny, plain, dropped
    finally:
        node.stop()


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--bin", default=os.environ.get("PONDRA_BIN", os.path.join(HERE, "..", "..", "target", "release", "pondra")))
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--statements", type=int, default=2000)
    ap.add_argument("--rows", type=int, default=1000)
    ap.add_argument("--port", type=int, default=20790)
    args = ap.parse_args()
    harness.BIN = args.bin

    lake = tempfile.mkdtemp(prefix="pondra-overhead-")
    port = args.port
    node = Node(lake, port, env={"OTEL_EXPORTER_OTLP_ENDPOINT": "", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": ""}, bin=args.bin).start()
    values = ", ".join(f"({k})" for k in range(args.rows))
    sql(port, "CREATE TABLE t (k BIGINT)")
    sql(port, f"INSERT INTO t VALUES {values}")
    node.stop()
    port += 1

    rp = free_port(args.port + 100)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", rp), Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    off = {"OTEL_EXPORTER_OTLP_ENDPOINT": "", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": ""}
    on = {"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{rp}", "OTEL_METRIC_EXPORT_INTERVAL": "3600000", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": ""}
    samples = {"A": {"tiny": [], "plain": []}, "B": {"tiny": [], "plain": []}}
    b_runs = []
    schedule = ["A", "B", "B", "A"]
    for r in range(args.rounds):
        for setting in schedule:
            before = Receiver.spans
            tiny, plain, dropped = run(args.bin, lake, port, off if setting == "A" else on, args.statements, args.rows, setting == "B")
            port += 1
            samples[setting]["tiny"] += tiny
            samples[setting]["plain"] += plain
            if setting == "B":
                b_runs.append({"round": r, "spans_received": Receiver.spans - before, "spans_dropped_total": dropped})
            print(f"round {r} {setting}: tiny median {statistics.median(tiny):.3f} ms, plain median {statistics.median(plain):.3f} ms", flush=True)
    server.shutdown()

    print()
    print(f"{'setting':<10}{'kind':<8}{'n':>7}{'median ms':>12}{'p99 ms':>12}")
    for setting, label in (("A", "A (off)"), ("B", "B (on)")):
        for kind in ("tiny", "plain"):
            xs = samples[setting][kind]
            print(f"{label:<10}{kind:<8}{len(xs):>7}{statistics.median(xs):>12.3f}{p99(xs):>12.3f}")
    print()
    print("B's runs: spans the receiver took (the statements' and the node's startup and setup), and pondra_spans_dropped_total at the end")
    for run_ in b_runs:
        print(f"  round {run_['round']}: spans_received {run_['spans_received']}, spans_dropped_total {run_['spans_dropped_total']}")
    print(json.dumps({"rounds": args.rounds, "statements_per_run": args.statements, "rows": args.rows, "samples_ms": samples, "b_runs": b_runs}, default=str))


if __name__ == "__main__":
    main()
