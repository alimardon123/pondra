#!/usr/bin/env python3
"""Checks for a node as an object (ADR-061).

  node_check.py [--bin target/release/pondra] [--port 9690]

a. "a node stopped once it serves gives its term back: the next leads at once": a node makes a lake
   and is stopped by closing its standard input; a second node serves it, is stopped the same way and
   must exit 0; a third is started on the folder and must be ready in under 5 s (a joining node waits
   out a 30 s lease otherwise).
b. "a node stopped while it starts gives its term back too": a node is stopped as soon as its trace
   says `start: the lease` (its term taken, its lake not yet open). It must exit 0 without ever
   printing `serving`, and the next node on the folder must be ready in under 5 s. A try that serves
   before the stop lands is made again on a new folder, up to five times.
c. "a door whose port is taken stops the start, and gives the term back": a node started with `--pg` on
   a port this script holds must exit non-zero, never print `serving`, and name `--pg` and the address
   in what it says (beside a Postgres on 5432, psql would otherwise talk to that one). The start fails
   before any term is taken (cli.rs binds the ports before the node joins its cluster, so no
   `start: the lease` is printed); the next node on the folder must be ready in under 5 s.
d. "a takeover closes the halted node's door": a leader and a follower serve a lake; a connection kept
   alive to the leader is opened; the leader is frozen, the follower takes the lake over, and the leader
   wakes, is fenced and restarts in place. The kept connection is then closed by that restart, and never
   answered 503 by the node it was halted from (`drain::close_door`). Its ports are the host's, bound once
   (ADR-077): while the leader restarts in place, from the moment it wakes until it is ready again, a
   connection is made to its HTTP port and to its Postgres port every 50 ms, each sending a request and
   kept open. None may be refused. Once the log says `restarting the node in place`, every later one must
   be answered: `HTTP/` back from HTTP, the byte `N` back from Postgres's SSLRequest. The earlier ones may
   be closed by the old door's graceful close, as an idle connection is today.
e. "a restart runs the program again only when its file changed": as d, the leader run from a copy of
   the binary, which is replaced under it (another file renamed onto its path, as an upgrade puts one)
   before it is frozen. Fenced, it runs the file at its path again (exec, `node::Exe`), never restarts in
   place, and serves again (ADR-077).

Each node has a temporary folder of its own (TMPDIR), as on a machine of its own. Sharing one, a
term's lock file shows the next node that the stopped one is gone, and neither check could tell a
term given back from one kept.

Only the standard library. Every node is this script's child: it is stopped by its standard input,
and killed by its own pid if that doesn't end it. No other process is touched.
"""
import argparse, http.client, itertools, json, os, shutil, signal, socket, subprocess, sys, tempfile, threading, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # (this machine's own node: never a proxy)
WITHIN = 5.0  # seconds: a node ready this soon after another stopped got its term back
children, logs, folders = [], [], []  # the nodes, their log files and the folders this run made


def fresh(name):
    """A new folder for one check's lake (its own folder, so no lake is shared between checks)."""
    work = tempfile.mkdtemp(prefix=f"node-check-{name}-")
    folders.append(work)
    return os.path.join(work, "lake")


def launch(bin_, lake, port, trace=False, more=()):
    """A node on `lake` at `port`, stopped by its standard input. With `trace`, its start steps go to
    its standard error (read by the caller); otherwise its log goes to a file beside the lake."""
    env = dict(os.environ)
    env.pop("PONDRA_TRACE_START", None)
    # A temporary folder of its own, as if each node ran on a machine of its own: a term's lock file
    # there would tell the next node at once that a stopped node is gone, whether or not it gave its
    # term back. Each node then sees only the bucket, as on separate machines (invariant 17).
    own = os.path.join(os.path.dirname(lake), f"tmp-{port}-{len(children)}")
    os.makedirs(own, exist_ok=True)
    env.update(TMPDIR=own, TMP=own, TEMP=own)
    err = subprocess.PIPE
    if trace:
        env["PONDRA_TRACE_START"] = "1"  # (a line per start step: `start: the lease 0.01 s`)
    else:
        log = open(os.path.join(os.path.dirname(lake), f"node-{port}.log"), "w")
        logs.append(log)
        err = log
    node = subprocess.Popen([bin_, "serve", "--lake", lake, "--addr", f"127.0.0.1:{port}", "--stop-with-stdin", *more],
                            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=err, env=env)
    children.append(node)
    return node


def ready(port, secs):
    """Does GET /ready answer 200 within `secs`? (refused, or 503 while it starts, until then)"""
    t0 = time.time()
    while time.time() - t0 < secs:
        try:
            with direct.open(f"http://127.0.0.1:{port}/ready", timeout=2) as r:
                if r.status == 200:
                    return True
        except OSError:
            pass
        time.sleep(0.05)
    return False


def stop(node, secs=120):
    """Closes the node's standard input, as ending the program that started it does; returns its exit
    code. A node that doesn't end in `secs` is killed by its pid, and None is returned."""
    node.stdin.close()
    try:
        return node.wait(timeout=secs)
    except subprocess.TimeoutExpired:
        node.kill()
        node.wait()
        return None


def next_node_ready(bin_, lake, ports):
    """Starts the next node on `lake` and returns (ready in seconds, or None; its exit code)."""
    port = next(ports)
    t0 = time.time()
    node = launch(bin_, lake, port)
    up = ready(port, 60)
    secs = time.time() - t0
    code = stop(node)
    return (secs if up else None), code


def check_a(bin_, ports):
    lake = fresh("a")
    p1 = next(ports)
    first = launch(bin_, lake, p1)
    if not ready(p1, 60):
        return False, "the first node never answered /ready"
    if stop(first) != 0:
        return False, "the first node didn't exit 0 when stopped"
    port = next(ports)
    a = launch(bin_, lake, port)
    if not ready(port, 60):
        return False, "A never answered /ready"
    code = stop(a)
    if code != 0:
        return False, f"A exited with {code}, not 0"
    secs, code_b = next_node_ready(bin_, lake, ports)
    if secs is None:
        return False, "B never answered /ready in 60 s"
    if secs >= WITHIN:
        return False, f"B ready in {secs:.1f} s, not under {WITHIN:g} s: A didn't give its term back"
    return True, f"B ready in {secs:.1f} s"


def check_b(bin_, ports):
    for attempt in range(1, 6):
        lake = fresh(f"b{attempt}")
        port = next(ports)
        a = launch(bin_, lake, port, trace=True)
        closed = serving = False
        for raw in a.stderr:  # (read to the end: the node never waits on a full pipe)
            line = raw.decode(errors="replace")
            if not closed and line.startswith("start: the lease"):
                a.stdin.close()  # its term is taken, its lake not open yet: stop it now
                closed = True
            if line.startswith("pondra ") and " serving " in line:
                serving = True
        code = a.wait()
        if not closed:
            return False, f"A never printed `start: the lease` (exit {code})"
        if serving:
            continue  # the stop came after it served: try again, in a new folder
        if code != 0:
            return False, f"A stopped while it starts exited with {code}, not 0"
        secs, code_b = next_node_ready(bin_, lake, ports)
        if secs is None:
            return False, "B never answered /ready in 60 s"
        if secs >= WITHIN:
            return False, f"B ready in {secs:.1f} s, not under {WITHIN:g} s: A didn't give its term back"
        return True, f"A stopped at `start: the lease` exited 0 before serving (try {attempt}); B ready in {secs:.1f} s"
    return False, "A served before the stop landed, in five tries"


def check_c(bin_, ports):
    lake = fresh("c")
    held = socket.socket()
    held.bind(("127.0.0.1", 0))
    held.listen()
    taken = f"127.0.0.1:{held.getsockname()[1]}"
    try:
        a = launch(bin_, lake, next(ports), trace=True, more=("--pg", taken))
        out = []
        reader = threading.Thread(target=lambda: out.append(a.stderr.read()), daemon=True)  # (the node never waits on a full pipe)
        reader.start()
        try:
            code = a.wait(timeout=60)
        except subprocess.TimeoutExpired:
            code = stop(a)
            return False, f"the node was still running 60 s on, with its Postgres port taken (stopped: exit {code})"
        reader.join(10)
        said = b"".join(out).decode(errors="replace")
    finally:
        held.close()
    if code != 1:
        return False, f"the node exited {code} with its Postgres port taken, not 1"
    if " serving " in said:
        return False, "the node served with its Postgres port taken"
    if "start: the lease" in said:
        return False, "the node took its term before its Postgres port failed"
    if f"--pg {taken}" not in said:
        return False, f"its error doesn't name --pg {taken}: {said.strip().splitlines()[-1:]}"
    secs, _ = next_node_ready(bin_, lake, ports)
    if secs is None:
        return False, "B never answered /ready in 60 s"
    if secs >= WITHIN:
        return False, f"B ready in {secs:.1f} s, not under {WITHIN:g} s: A didn't give its term back"
    return True, f"exited {code} naming --pg {taken}; B ready in {secs:.1f} s"


def role(port):
    """The node's role as its /stats says it (`leader` or `follower`), or None while it doesn't answer."""
    try:
        with direct.open(f"http://127.0.0.1:{port}/stats", timeout=2) as r:
            return json.load(r).get("role")
    except (OSError, ValueError):
        return None


PROBE_EVERY = 0.05  # seconds: a probe, then the next
IN_PLACE = "restarting the node in place"  # the log's line once a halted node is starting again (`kept.rs`)
HTTP_PROBE = b"GET /healthz HTTP/1.0\r\n\r\n"
PG_PROBE = b"\x00\x00\x00\x08\x04\xd2\x16\x2f"  # Postgres's SSLRequest
PG_REPLY = b"N"  # (no TLS here: a Postgres door says so)


def said_in(path, text):
    """Is `text` in the log at `path` now? (False until the node has written the log)"""
    try:
        with open(path, errors="replace") as log:
            return text in log.read()
    except FileNotFoundError:
        return False


def probing(port, request, log, done):
    """Until `done` is set, a new connection to `port` every 50 ms, sent `request` and kept open. Returns what each
    one was, in order: (made after the log said IN_PLACE, the socket or the error's name when it was refused)."""
    tried = []
    while not done.is_set():
        after = said_in(log, IN_PLACE)  # (read before the connection: a probe made after the halt is one the next start answers)
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=5)
            try:
                s.sendall(request)
            except OSError:
                s.close()  # (a connection the door closed at once is one it took: no answer to read)
                s = None
            tried.append((after, s))
        except OSError as e:
            tried.append((after, type(e).__name__))  # (refused, when nothing listens on the port)
        time.sleep(PROBE_EVERY)
    return tried


def answer(s, n):
    """The first `n` bytes a kept probe's connection is answered with (30 s at most, then what came)."""
    s.settimeout(30)
    got = b""
    try:
        while len(got) < n:
            chunk = s.recv(n - len(got))
            if not chunk:
                break
            got += chunk
    except OSError:
        pass
    finally:
        s.close()
    return got


def judge(tried, reply):
    """(made, refused, later ones, later ones answered with `reply`) for one door's probes."""
    refused = sum(isinstance(s, str) for _, s in tried)
    later = [s for after, s in tried if after and s is not None and not isinstance(s, str)]
    for after, s in tried:
        if not after and s is not None and not isinstance(s, str):
            s.close()  # (an earlier one: only refusal counts against it)
    answered = sum(answer(s, len(reply)).startswith(reply) for s in later)
    return len(tried), refused, len(later), answered


def check_d(bin_, ports):
    lake = fresh("d")
    p1, p2, p3 = next(ports), next(ports), next(ports)  # (p3: the leader's Postgres port)
    leader = launch(bin_, lake, p1, more=("--pg", f"127.0.0.1:{p3}"))
    if not ready(p1, 60):
        return False, "the leader never answered /ready"
    follower = launch(bin_, lake, p2)
    if not ready(p2, 60):
        return False, "the follower never answered /ready"
    kept = http.client.HTTPConnection("127.0.0.1", p1, timeout=5)
    kept.request("GET", "/ready")
    first = kept.getresponse()
    first.read()
    if first.status != 200:
        return False, f"the leader's kept connection answered {first.status} before the takeover"
    os.kill(leader.pid, signal.SIGSTOP)  # (frozen, as by a partition: the follower takes the lake over)
    try:
        t0 = time.time()
        while role(p2) != "leader" and time.time() - t0 < 60:
            time.sleep(0.25)
        took = role(p2) == "leader"
    finally:
        os.kill(leader.pid, signal.SIGCONT)  # (it wakes up believing it leads: fenced, it rejoins in place)
    log = os.path.join(os.path.dirname(lake), f"node-{p1}.log")
    done = threading.Event()
    probes = {}  # (what each door's probes saw), filled by their threads as they end
    workers = []
    for name, port, request in (("http", p1, HTTP_PROBE), ("pg", p3, PG_PROBE)):
        def run(name=name, port=port, request=request):
            probes[name] = probing(port, request, log, done)
        workers.append(threading.Thread(target=run, daemon=True))
        workers[-1].start()
    try:
        seen, t0 = [], time.time()
        while took and time.time() - t0 < 60:
            time.sleep(0.25)
            try:
                kept.request("GET", "/ready")
                r = kept.getresponse()
                r.read()
            except (OSError, http.client.HTTPException) as e:
                seen.append(type(e).__name__)  # (the halted node closed the connection: the client's next one is new)
                break
            seen.append(r.status)
            if r.status == 503:
                break
        kept.close()
        back = took and ready(p1, 90)  # (ready again: the probes end here)
    finally:
        done.set()
        for w in workers:
            w.join(120)
    with open(log, errors="replace") as log_file:
        restarted = "restarting to rejoin the cluster" in log_file.read()
    in_place = said_in(log, IN_PLACE)
    if not took:
        return False, "the follower never took the lake over while the leader was frozen"
    if 503 in seen:
        return False, f"the kept connection was answered 503 by the node it was halted from (statuses {seen}, restarted in place: {restarted})"
    if not restarted or not seen or seen[-1] == 200:
        return False, f"the leader's restart in place wasn't seen closing the kept connection (statuses {seen}, restarted in place: {restarted})"
    if not in_place or not back:
        return False, f"the leader didn't restart in place and serve again (restarted in place: {in_place}, ready again: {back})"
    tally = {name: judge(probes.get(name, []), reply) for name, reply in (("http", b"HTTP/"), ("pg", PG_REPLY))}
    said = ", ".join(f"{name}: {made} made, {refused} refused, {later} after the restart began, {answered} answered" for name, (made, refused, later, answered) in tally.items())
    for name, (made, refused, later, answered) in tally.items():
        if refused:
            return False, f"{refused} of the {name} probes were refused ({said})"
        if later == 0 or answered != later:
            return False, f"the {name} probes made after the restart began weren't all answered ({said})"
    return True, f"the kept connection through the fenced leader's restart in place: {seen}; probes {said}"


def check_e(bin_, ports):
    lake = fresh("e")
    program = os.path.join(os.path.dirname(lake), "pondra-program")
    shutil.copy2(bin_, program)  # (the leader's own program file, replaced under it below)
    p1, p2 = next(ports), next(ports)
    leader = launch(program, lake, p1)
    if not ready(p1, 60):
        return False, "the leader never answered /ready"
    launch(bin_, lake, p2)
    if not ready(p2, 60):
        return False, "the follower never answered /ready"
    shutil.copy2(bin_, program + ".new")
    os.replace(program + ".new", program)  # (another file at its path: a new inode, as an upgrade's)
    os.kill(leader.pid, signal.SIGSTOP)  # (frozen: the follower takes the lake over, and the leader wakes fenced)
    try:
        t0 = time.time()
        while role(p2) != "leader" and time.time() - t0 < 60:
            time.sleep(0.25)
        took = role(p2) == "leader"
    finally:
        os.kill(leader.pid, signal.SIGCONT)
    said, t0 = "", time.time()
    while took and time.time() - t0 < 60:  # (until it finds it was fenced, and says how it starts again)
        with open(os.path.join(os.path.dirname(lake), f"node-{p1}.log"), errors="replace") as log:
            said = log.read()
        if "the node runs it again" in said or "restarting the node in place" in said:
            break
        time.sleep(0.25)
    again, in_place = "changed since it started: the node runs it again" in said, "restarting the node in place" in said
    back = again and ready(p1, 90)  # (it runs its program again, and rejoins as a follower)
    if not took:
        return False, "the follower never took the lake over while the leader was frozen"
    if not again or in_place:
        return False, f"the fenced leader whose program file changed didn't run it again (said it runs it again: {again}, restarted in place: {in_place})"
    if not back:
        return False, "the leader never served again after running its program again"
    return True, f"the fenced leader ran its changed program file again and serves as {role(p1)}"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bin", default=os.environ.get("PONDRA_BIN") or os.path.join(HERE, "..", "target", "release", "pondra"))
    ap.add_argument("--port", type=int, default=9690, help="the first port; each node takes the next one")
    A = ap.parse_args()
    bin_ = os.path.abspath(A.bin)
    if not os.path.exists(bin_):
        print(f"FAIL no binary at {bin_} (--bin, PONDRA_BIN, or target/release/pondra)")
        sys.exit(1)
    ports = itertools.count(A.port)
    labels = [("a", "a node stopped once it serves gives its term back: the next leads at once", check_a),
              ("b", "a node stopped while it starts gives its term back too", check_b),
              ("c", "a door whose port is taken stops the start, and gives the term back", check_c),
              ("d", "a takeover closes the halted node's door: a kept connection is never answered 503", check_d),
              ("e", "a restart runs the program again only when its file changed", check_e)]
    failed = False
    try:
        for _, label, fn in labels:
            ok, msg = fn(bin_, ports)
            print(f"{'ok' if ok else 'FAIL'} {label}: {msg}", flush=True)
            failed |= not ok
    finally:
        for node in children:
            if node.poll() is None:
                node.kill()  # (our own child, by its pid)
                node.wait()
        for log in logs:
            log.close()
        if not failed:
            for folder in folders:
                shutil.rmtree(folder, ignore_errors=True)
        else:
            print(f"(folders and node logs kept in {', '.join(folders)})", file=sys.stderr)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
