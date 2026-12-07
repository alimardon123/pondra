#!/usr/bin/env python3
"""Scan planning at scale: is planning on the server, from the catalog's own record, cheaper than a client reading the
written Iceberg metadata (metadata JSON, manifest list, manifests) itself?

  plan_bench.py [--files 100000] [--versions 1000] [--port 28500] [--iceberg-files round|asked|unpublished] [--out plan_bench.json] [--s3]

--s3: the lake in a fresh s3://$PONDRA_BUCKET/test-<id> prefix (AWS_* env vars: tools/sim_r2.py, R2, MinIO), as the
harness's --s3; PyIceberg's own planning then reads the bucket with its own settings (AWS_ENDPOINT_URL), and its error is
reported in place of its time where it can't.

A table `big` gets --files fake files, registered with the leader the way finished INSERT jobs are (`/cluster/files`),
each with min/max statistics on `id` (file i covers ids [i*1000, i*1000+999]). They don't exist in the bucket, so a plan
must not open them. Then --versions more versions, one file each, every one waiting until it is published as an Iceberg
snapshot. Measured, each the median of 5 runs in ms unless noted:

- server_plan_cold: the server's plan (`POST .../plan`, body {}) on a node restarted from the same lake, with every
  `plan-tasks` page fetched too (5 restarts); server_plan_warm: the same again on the running node;
- server_plan_filtered: a plan with `id < 5000`; server_plan_after_commit: one file more, then one plan (single run);
- native_plan_cold / native_plan_warm / native_plan_filtered: our own planner on the same table (`EXPLAIN SELECT *`, and
  with `WHERE id < 5000`), cold on a restarted node (5 restarts), for a side-by-side with the server's plan;
- pyiceberg_server / pyiceberg_client: `load_table().scan().plan_files()` with server planning and with the client's own,
  wall time including load_table;
- node RSS before and after the plans, and the objects and bytes one published version writes under data/big/metadata/
  (the folder's difference over 10 more versions, divided by 10), with the node's CPU a version.

--iceberg-files asked runs the node with PONDRA_ICEBERG_FILES=asked (step 14d): a round writes a version's manifests, and
its list and metadata are written when a client loads it. The 10 versions are waited for by their round's last object
appearing in the folder (a manifest, or round's metadata file), so no load runs or writes while they are measured.

--iceberg-files unpublished (step 14d-4) creates the table without WITH (publish = 'iceberg'), so it publishes no Iceberg
and the node gets no PONDRA_ICEBERG_FILES: a commit writes nothing. Its versions are waited for with the server's plan
(wait_planned), which reads the record and writes nothing, so no load runs while they are built, and the per-version
numbers show 0 written objects. The loads step then measures the first load of the last version (which derives its
objects and writes them under data/big/metadata/, named d-...), warm loads, and a load after a restart (which derives
the version from the record again, reading our manifests; its objects are there already), and counts the objects and
bytes the first load wrote.
"""
import argparse, json, os, statistics, subprocess, sys, time, uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness
from harness import Node, call, sql

TABLE = "big"
COLUMNS = [["id", "Int64"], ["k", "Int64"]]
JSON = {"content-type": "application/json"}
PLAN, TASKS = f"/v1/namespaces/default/tables/{TABLE}/plan", f"/v1/namespaces/default/tables/{TABLE}/tasks"
FILTER = {"filter": {"type": "lt", "term": "id", "value": 5000}}
NATIVE = f"EXPLAIN SELECT * FROM {TABLE}"  # (our own planner: the same scan planned, nothing run)


def fake(i):  # file i covers ids [i*1000, i*1000+999], with the statistics a finished INSERT records
    lo = i * 1000  # (10 million rows and 1 GiB claimed, as metadata_bench claims: a small file would be merged by tiering, and read)
    return {"path": f"data/{TABLE}/fake-{i:07d}.parquet", "rows": 10_000_000, "bytes": 1 << 30,
            "stats": {"id": [str(lo), str(lo + 999)], "k": [str(i % 10), str(i % 10)]}}


def record(port, files):
    call(port, "POST", "/cluster/files", json.dumps({"table": TABLE, "job": uuid.uuid4().hex, "columns": COLUMNS, "files": files}).encode(), timeout=600, headers=JSON)


def published(cat, total):
    """True once the table's current Iceberg snapshot counts `total` data files."""
    try:
        snap = cat.load_table(f"default.{TABLE}").current_snapshot()
        return snap is not None and int(snap.summary["total-data-files"]) == total
    except Exception:
        return False


def wait_published(cat, total, secs):
    deadline = time.time() + secs
    while time.time() < deadline:
        if published(cat, total):
            return
        time.sleep(0.2)
    raise RuntimeError(f"{TABLE} not published with {total} files within {secs} s")


def wait_planned(port, total, secs):
    """Until the server's plan (which reads the record and writes nothing) counts `total` files."""
    deadline = time.time() + secs
    while time.time() < deadline:
        try:
            if plan_all(port, {}) == total:
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"{TABLE} not planned with {total} files within {secs} s")


def plan_all(port, body):
    """The files of a server plan: its answer's tasks and those of every page, each fetched by its token."""
    answer = call(port, "POST", PLAN, json.dumps(body).encode(), timeout=600, headers=JSON)
    n = len(answer.get("file-scan-tasks", []))
    for token in answer.get("plan-tasks", []):
        page = call(port, "POST", TASKS, json.dumps({"plan-task": token}).encode(), timeout=600, headers=JSON)
        n += len(page.get("file-scan-tasks", []))
    return n


def pyiceberg_plan(cat):
    return len(list(cat.load_table(f"default.{TABLE}").scan().plan_files()))


def load_ms(cat):  # (one load_table, in ms)
    t = time.time()
    cat.load_table(f"default.{TABLE}")
    return round((time.time() - t) * 1000, 1)


def median_ms(f, runs=5):
    times, last = [], None
    for _ in range(runs):
        t = time.time()
        last = f()
        times.append((time.time() - t) * 1000)
    return round(statistics.median(times), 1), last


def rss_kb(pid):
    for line in open(f"/proc/{pid}/status"):
        if line.startswith("VmRSS:"):
            return int(line.split()[1])


def cpu_ms(pid):
    with open(f"/proc/{pid}/stat") as f:
        rest = f.read().rsplit(")", 1)[1].split()
    return (int(rest[11]) + int(rest[12])) * 1000 / os.sysconf("SC_CLK_TCK")


def wait_written(lake, before, secs, ending):
    """Until the metadata folder holds an object whose name ends with `ending` that `before` didn't: a round's last. (By
    name, not count: a round of a table published from its record writes `v{c}.metadata.json` and deletes the one before.)"""
    deadline = time.time() + secs
    while time.time() < deadline:
        if any(f.endswith(ending) and f not in before for f in metadata_objects(lake)):
            return
        time.sleep(0.05)
    raise RuntimeError(f"no new {ending} under {TABLE}'s metadata within {secs} s")


def metadata_objects(lake):
    if lake.startswith("s3://"):  # (the objects under data/big/metadata/, by name: their sizes)
        import boto3
        s3 = boto3.client("s3", endpoint_url=os.environ.get("AWS_ENDPOINT"), region_name=os.environ.get("AWS_REGION", "auto"))
        bucket, prefix = lake[5:].split("/", 1)
        out = {}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}/data/{TABLE}/metadata/"):
            out.update({o["Key"].rsplit("/", 1)[1]: o["Size"] for o in page.get("Contents", [])})
        return out
    root = os.path.join(lake, "data", TABLE, "metadata")
    if not os.path.isdir(root):  # (unpublished: nothing there before a load)
        return {}
    out = {}
    for f in os.listdir(root):
        try:
            out[f] = os.path.getsize(os.path.join(root, f))
        except FileNotFoundError:  # (a round deleted it while it was listed: the file before a version's own)
            pass
    return out


def main():
    from pyiceberg.catalog import load_catalog
    started = time.time()
    lake = harness.new_lake()
    port = A.port
    unpublished = A.iceberg_files == "unpublished"  # (the table publishes no Iceberg, so the node gets no PONDRA_ICEBERG_FILES)
    env = {} if unpublished else {"PONDRA_ICEBERG_FILES": A.iceberg_files}
    node = Node(lake, port, tier_secs=0.5, env=env).start()
    sql(port, f"CREATE TABLE {TABLE} (id BIGINT, k BIGINT)" + ("" if unpublished else " WITH (publish = 'iceberg')"))
    server = load_catalog("server", type="rest", uri=f"http://127.0.0.1:{port}")  # (the default: planned on the server)
    client = load_catalog("client", type="rest", uri=f"http://127.0.0.1:{port}", **{"scan-planning-mode": "client"})
    planning = {"server": server.supports_server_side_planning(), "client": client.supports_server_side_planning()}

    def settle(total, secs):  # (unpublished: the server's plan, which writes nothing; else the catalog's published snapshot)
        if unpublished:
            wait_planned(port, total, secs)
        else:
            wait_published(server, total, secs)

    # 1. The files, 50,000 per recorded job as a big INSERT would record them.
    n, t0, batch_ms = 0, time.time(), []
    while n < A.files:
        files = [fake(i) for i in range(n, min(n + 50_000, A.files))]
        s = time.time()
        record(port, files)
        batch_ms.append((time.time() - s) * 1000)
        n += len(files)
    settle(n, 900)
    build = {"files": n, "seconds": round(time.time() - t0, 1), "record_ms_per_50k_files_median": round(statistics.median(batch_ms))}
    print("built:", json.dumps(build), flush=True)

    # 2. Versions after it: one file each, every one published before the next.
    total, made, v0 = n, 0, time.time()
    while made < A.versions and time.time() - v0 < 1200:  # (20 minutes at most)
        record(port, [fake(total)])
        total += 1
        settle(total, 300)
        made += 1
        if made % 100 == 0:
            print(f"versions: {made} ({round(time.time() - v0)} s)", flush=True)
    versions = {"made": made, "requested": A.versions, "seconds": round(time.time() - v0, 1)}
    print("versions:", json.dumps(versions), flush=True)

    # 3. What one published version writes: 10 more versions, the metadata folder's objects and bytes, divided by 10.
    before, cpu0 = metadata_objects(lake), cpu_ms(node.p.pid)
    for _ in range(10):
        had = metadata_objects(lake)
        record(port, [fake(total)])
        total += 1
        # (no load while waiting, whose CPU would count, and which would write an asked version's list: its round's last object)
        if unpublished or A.iceberg_files == "asked":  # (a commit writes nothing: the server's plan, which writes nothing, says it is in)
            wait_planned(port, total, 300)
        else:
            wait_written(lake, had, 300, ".metadata.json")
    after, cpu1 = metadata_objects(lake), cpu_ms(node.p.pid)
    new = {f: s for f, s in after.items() if f not in before}  # (written: objects whose names are new; publishing also deletes old ones)
    per_version = {"written_objects": round(len(new) / 10, 2), "written_bytes": round(sum(new.values()) / 10),
                   "net_objects": round((len(after) - len(before)) / 10, 2), "net_bytes": round((sum(after.values()) - sum(before.values())) / 10),
                   "folder_objects_at_end": len(after), "folder_bytes_at_end": sum(after.values()), "node_cpu_ms": round((cpu1 - cpu0) / 10, 1)}
    print("per version:", json.dumps(per_version), flush=True)

    # 3b. Loads (unpublished only): the first load of the last version derives and writes its objects, warm loads re-read
    # them, and a load after a restart finds them already there. Loads write only at the first one, so count after it.
    loads = None
    if unpublished:
        first_load_ms = load_ms(server)
        warm_load_ms, _ = median_ms(lambda: server.load_table(f"default.{TABLE}"))
        loaded = {f: s for f, s in metadata_objects(lake).items() if f not in after}
        node.stop()
        node = Node(lake, port, tier_secs=0.5, env=env).start()
        first_load_after_restart_ms = load_ms(server)
        loads = {"first_load_ms": first_load_ms, "warm_load_ms": warm_load_ms, "first_load_after_restart_ms": first_load_after_restart_ms,
                 "objects_written_by_first_load": len(loaded), "bytes_written_by_first_load": sum(loaded.values())}
        print("loads:", json.dumps(loads), flush=True)

    # 4. Plans. Cold: a restarted node, nothing cached, five times; the node of the last restart serves the rest.
    cold, rss_before, cold_files = [], None, None
    for _ in range(5):
        node.stop()
        node = Node(lake, port, tier_secs=0.5, env=env).start()
        rss_before = rss_kb(node.p.pid)
        s = time.time()
        cold_files = plan_all(port, {})
        cold.append((time.time() - s) * 1000)
    cold_ms = round(statistics.median(cold), 1)
    native_cold = []
    for _ in range(5):
        node.stop()
        node = Node(lake, port, tier_secs=0.5, env=env).start()
        s = time.time()
        sql(port, NATIVE)
        native_cold.append((time.time() - s) * 1000)
    native_cold_ms = round(statistics.median(native_cold), 1)
    warm_ms, warm_files = median_ms(lambda: plan_all(port, {}))
    filtered_ms, filtered_files = median_ms(lambda: plan_all(port, FILTER))
    # (our own planner on the same table: EXPLAIN plans the scan, its files from the same record, and runs nothing)
    native_warm_ms, _ = median_ms(lambda: sql(port, NATIVE))
    native_filtered_ms, _ = median_ms(lambda: sql(port, NATIVE + " WHERE id < 5000"))
    pyi_server_ms, pyi_server_files = median_ms(lambda: pyiceberg_plan(server))
    try:
        pyi_client_ms, pyi_client_files = median_ms(lambda: pyiceberg_plan(client))
    except Exception as e:  # (PyIceberg reaching the bucket itself)
        pyi_client_ms, pyi_client_files = None, f"{type(e).__name__}: {str(e)[:200]}"

    record(port, [fake(total)])  # one commit, then one plan of the new version
    total += 1
    settle(total, 300)
    after_ms, after_files = median_ms(lambda: plan_all(port, {}), runs=1)
    rss_after = rss_kb(node.p.pid)

    out = {
        "commit": subprocess.run(["git", "-C", os.path.dirname(os.path.abspath(__file__)), "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip(),
        "iceberg_files": A.iceberg_files, "files": build["files"], "files_at_end": total, "versions_made": made, "versions_requested": A.versions, "versions_seconds": versions["seconds"],
        "extra_versions_for_per_version_bytes": 10, "build": build,
        "planning_mode_supported": planning,
        "server_plan_cold_ms": cold_ms, "server_plan_cold_runs_ms": [round(c, 1) for c in cold], "server_plan_cold_tasks": cold_files,
        "server_plan_warm_ms": warm_ms, "server_plan_warm_tasks": warm_files,
        "server_plan_filtered_ms": filtered_ms, "server_plan_filtered_tasks": filtered_files,
        "server_plan_after_commit_ms": after_ms, "server_plan_after_commit_tasks": after_files, "server_plan_after_commit_runs": 1,
        "native_plan_cold_ms": native_cold_ms, "native_plan_warm_ms": native_warm_ms, "native_plan_filtered_ms": native_filtered_ms,
        "pyiceberg_server_ms": pyi_server_ms, "pyiceberg_server_files": pyi_server_files,
        "pyiceberg_client_ms": pyi_client_ms, "pyiceberg_client_files": pyi_client_files,
        "node_rss_kb_before_plans": rss_before, "node_rss_kb_after_plans": rss_after,
        "per_version_metadata_written": per_version, "loads": loads,
        "run_seconds": round(time.time() - started, 1),
    }
    text = json.dumps(out, indent=1)
    print(text, flush=True)
    if A.out:
        with open(A.out, "w") as f:
            f.write(text + "\n")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--files", type=int, default=100_000)
    ap.add_argument("--versions", type=int, default=1000)
    ap.add_argument("--port", type=int, default=28500)
    ap.add_argument("--iceberg-files", default="round", choices=["round", "asked", "unpublished"], help="PONDRA_ICEBERG_FILES on the node (unpublished: a table that publishes no Iceberg)")
    ap.add_argument("--out", help="also write the numbers to this file")
    ap.add_argument("--s3", action="store_true", help="a lake in s3://$PONDRA_BUCKET (AWS_* env vars: sim_r2.py, R2, MinIO)")
    A = ap.parse_args()
    harness.A = A
    main()
