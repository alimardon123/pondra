# tools/: the checks, the harness, the gates

```
tools/    harness.py, cluster.py (tests), open_check.py (Delta + Iceberg readers == Pondra),
          keyed_bench.py (compaction cost), clean_bucket.py (keep a bucket to its newest lakes),
          kafka_bench.py (Kafka clients: throughput, latency), mcp_client.py (the MCP SDK),
          freshness.py (head-to-head freshness), clustering.py (what cluster_by buys),
          newuser_bench.py (first reads, new nodes), demo_lake.py (one of everything + the tree),
          serve_bench.py + loadgen.go (serving), bench/tpch.py (TPC-H vs DuckDB and Spark),
          sizes.py, sim_r2.py (local S3 with R2 latency), udf_server.py (a function of your own,
          in Python, over Arrow Flight), bench/singlenode.py (TPC-H and ClickBench vs DuckDB, Polars, Daft, Bodo), answers.py (an answer against DuckDB's: the same, a proven tie or rounding, or wrong),
          metadata_bench.py (a table with a million files), plan_bench.py (Iceberg scan plans of 100,000 files), flight_bench.py (Arrow Flight),
          shuffle_spill.py (a shuffle bigger than memory, and one that loses a node),
          join_order.py (the same queries written badly: same answers, no slower),
          spread_tpch.py (all 22 TPC-H queries across N nodes == one node, and why not),
          skew_check.py (a hot join key: same answers, the work shared out),
          formats_check.py (Delta and Iceberg tables by Spark 4, delta-rs and PyIceberg == Pondra's reads; attached,
          written, spread), sim_gcs.py and sim_iceberg_rest.py (a local GCS and an Iceberg REST catalog),
          bench/files_tpch.py (TPC-H from files outside the lake against the lake's tables),
          files_s3_check.py (files in a real bucket), slt_check.py (DataFusion's sqllogictest files: D1),
          forms_check.py (tests/forms/ on every form: each answers as a node does, or refuses as docs/forms.json lists),
          bench/nexmark.py (Nexmark's 20 queries, Pondra and Flink), frames_check.py (frames == Polars; SQL and
          Python mixed every way), spark_check.py (pondra.spark == PySpark), bench/tpch_frames.py (TPC-H as
          SQL, frames and PySpark code), asof_check.py (ASOF JOIN == DuckDB's, one node and three), stream_check.py (windows,
          sessions and an as-of view over one stream: every click once; rates and delays),
          cloud/ (a cluster on several machines; cloud/actions/ + .github/workflows/: on GitHub runners),
          bench/tpch-queries/ (the 22 TPC-H queries),
          pgo/ (a release's program built from a profile of itself at work, one for Linux and macOS, ADR-110 and ADR-133; pgo/every.py: every function on every type),
          r2_test.sh (run the suite against a real bucket), bench/ (vs Spark and Flink),
          fk_check.py (random foreign keys and statements, every answer and row as Postgres 16's),
          clients_check.py (dbt against Postgres 16, psql, SQLAlchemy, pgjdbc, psqlODBC, ADBC and
          Npgsql on the Postgres port), console_check.py (the console in headless Chromium, in parts:
          node, files, grid, layout, budget, tokens, server, extensions), console_shots.py (the
          website's pictures of it), docs_check.py (every
          example on the website), package.py (wheels, npm packages and the binary alone from a binary), try_packages.sh
          (them installed and tried as CI does on each OS: pip without and with pyarrow, npm, the
          installer; try_install.ps1 is Windows's), npm_publish.sh (the release's npm publish; CI dry-runs it), anywhere_check.py (the shell, local(),
          the packages, the notebook; old Linux in docker), bench/repeat.py (one query many times),
          cloud/gcp.sh, cloud/tpch_parts.sh, cloud/spark.sh and cloud/scale.py (VMs on Google Cloud,
          SF100 in parts, Spark beside, 1/3/6 nodes into scale.json), deploy_check.py (the image,
          compose, the chart on kind, pondra server), ci_artifact.sh (a platform's packages from a
          commit's build run), distribute.py (Homebrew's formula, Scoop's and winget's manifests from
          a release), sign.py (macOS and Windows signing once the certificates are set),
          upgrade_check.py (every release's lake opens, formats, the drain, rolling upgrades),
          soak.py (C4's soak; heap_report.py: a heap-profiled leg's dumps diffed), faulty_s3.py (an
          S3 proxy that errs, loses replies, slows, holds and goes down), resilience_check.py (every
          mode under failure), git_check.py (Git folders against fake_github.py, a stand-in for
          GitHub's REST API)
```

## Rules here

- A new harness section, or one made 20 s or more longer: set its `SECS` entry in `tools/harness.py` to its measured
  time (`harness.py all --only X` prints "took N s"), in the same pull request. A missing one counts 5 s, so it starts
  last on its machine and the suite's machines drift apart (`tools/impact.py`'s `machines()`).
- A section runs after whichever ones CI's lane took before it (`harness.py` `taken`), so nothing it starts outlives it:
  a process goes in `BESIDE`, a server in a thread ends with `server_close()`. One left listening fails by name.
- What a change runs is `tools/impact.py`'s plan: a new check names the files it reads in its map, and a file no
  check reads is `INERT` (`tools/impact_test.py`).
- The page's size: the gate is the page module's wasm bytes, a line that follows main (main's newest measured module,
  256 KB of room, and the `tools/web-wasm/` files added since); a pull request that grows past it adds its own file
  there (line 1 a signed byte count, the reason below). `tools/web-budget/` is a brotli ceiling only: a feature that
  fits the wasm gate may add its own +110,000 room file there (the owner's standing yes, 2026-12-07); its
  `BROTLI_BUDGET` is never edited (the size gates).
- The shipped program's line (`tools/size-budget.txt`), which a change to `Cargo.lock` is held to, is raised only with
  the owner's yes, asked with about 2% of room (the size gate). A crate added to `Cargo.toml` costs it: reach a
  dependency's crate another way where one exists.
- The console's budget: its scripts and style sheet at most 70 KB gzipped, measured after `console.rs`'s `lean()`
  strips comments and indentation (`tools/console_check.py`). Cut code bytes; never raise the line without the
  owner's yes.
- `forms_check.py` needs pyarrow and numpy: a venv (`python3 -m venv`, then `pip install pyarrow numpy`).
- A tool's per-run files that hold tokens (the cloud kit's hosts and env files) are never committed.

## Invariants

- `docs/agents/invariants/builds-packages-and-checks.md` (5): the release binary, the brand, sqllogictest exceptions, what 1.0 keeps, pinned paths (`tools/`, `brand/`, `docs/surface.json`)
