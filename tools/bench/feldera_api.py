"""Feldera's REST API, the calls the benches use (`nexmark.py --engines feldera`, `ivm_batches.py`), against a running
pipeline-manager (tools/cloud/feldera.sh: the open edition, pinned). Standard library only.

  p = Pipeline(api, name, sql, workers)   PUT the program and wait for its compile (p.compile_s)
  p.start(); p.push(table, parquet_bytes) -> token; p.wait(tokens); p.query(sql) -> rows; p.stats(); p.drop()

Learned on 0.392.0 (12-01): Parquet into `ingress` takes timestamps as microseconds whatever the file's unit says
(milliseconds read as 1970), so send `timestamp[us]`; an ingress POST answers a completion token, complete once the
rows it carried are in every view; ad-hoc queries (`/query`, Apache DataFusion over the materialized tables and views)
answer one JSON object a line; `/stats` global_metrics carry the pipeline process's `rss_bytes` and `cpu_msecs`."""
import json, time, urllib.parse, urllib.request

BUSY = ("Pending", "CompilingSql", "SqlCompiled", "CompilingRust")


def call(url, method="GET", body=None, timeout=600, ctype=None):
    req = urllib.request.Request(url, data=body, method=method, headers={"Content-Type": ctype} if ctype else {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


class Pipeline:
    def __init__(self, api, name, sql, workers, storage=False, compile_timeout=1800, udf_rust="", udf_toml=""):
        self.base, self.name = f"{api.rstrip('/')}/v0/pipelines/{name}", name
        try:  # (a pipeline left by an earlier run)
            self.drop()
        except Exception:
            pass
        cfg = {"name": name, "runtime_config": {"workers": workers, **({"storage": {}} if storage else {})}, "program_config": {}, "program_code": sql,
               "udf_rust": udf_rust, "udf_toml": udf_toml}  # (Rust functions the SQL calls, and their crates)
        call(self.base, "PUT", json.dumps(cfg).encode(), ctype="application/json")
        t0 = time.time()
        while True:
            info = self.info()
            if info["program_status"] not in BUSY:
                break
            if time.time() - t0 > compile_timeout:
                raise RuntimeError(f"{name}: still compiling after {compile_timeout} s")
            time.sleep(2)
        self.compile_s = round(time.time() - t0, 1)
        self.version = info.get("platform_version", "")
        if info["program_status"] != "Success":
            raise RuntimeError(f"{name}: {info['program_status']}: {json.dumps(info.get('program_error'))[:3000]}")

    def info(self):
        return json.loads(call(self.base))

    def _until(self, status, secs=300):
        t0 = time.time()
        while self.info()["deployment_status"] != status:
            if time.time() - t0 > secs:
                raise RuntimeError(f"{self.name}: not {status} after {secs} s: {self.info().get('deployment_error')}")
            time.sleep(0.5)

    def start(self):
        call(f"{self.base}/start", "POST")
        self._until("Running")

    def push(self, table, parquet):
        """Rows into `table`; the completion token for them."""
        return json.loads(call(f"{self.base}/ingress/{table}?format=parquet", "POST", parquet, ctype="application/octet-stream"))["token"]

    def wait(self, tokens, secs=7200):
        """Until every token's rows are processed."""
        t0 = time.time()
        for tok in tokens:
            while json.loads(call(f"{self.base}/completion_status?token={urllib.parse.quote(tok)}")).get("status") != "complete":
                if time.time() - t0 > secs:
                    raise RuntimeError(f"{self.name}: input not processed after {secs} s")
                time.sleep(0.05)

    def query(self, sql, timeout=600):
        body = call(f"{self.base}/query?" + urllib.parse.urlencode({"sql": sql, "format": "json"}), timeout=timeout)
        return [json.loads(line) for line in body.decode().splitlines() if line.strip()]

    def metrics(self):
        """The pipeline's own figures (/stats global_metrics): records processed, `pipeline_complete` (every input at its end
        and processed), memory, CPU."""
        return json.loads(call(f"{self.base}/stats"))["global_metrics"]

    def stats(self):
        """`(cpu seconds, resident MB)` of the pipeline's process so far."""
        g = self.metrics()
        return g.get("cpu_msecs", 0) / 1000, g.get("rss_bytes", 0) / 2**20

    def drop(self):
        try:
            call(f"{self.base}/stop?force=true", "POST")
            self._until("Stopped", 120)
        except Exception:
            pass
        call(f"{self.base}/clear", "POST")  # (a pipeline is deleted only once its storage is cleared)
        t0 = time.time()
        while self.info().get("storage_status") != "Cleared" and time.time() - t0 < 120:
            time.sleep(0.5)
        call(self.base, "DELETE")
