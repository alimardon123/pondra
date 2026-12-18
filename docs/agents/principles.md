# What Pondra is, and the owner's principles

**Pondra** is one Rust binary that is a streaming store, a lakehouse and a SQL engine at once.
Object storage (a local directory, S3, R2, MinIO) holds *all* the state: there is no Postgres, no
ZooKeeper, no Kafka, no JVM. Start the same binary on several machines pointed at the same bucket
and they form a cluster. Goal: replace Kafka + Flink + Spark + a metastore for the common jobs,
and compete with Databricks / Snowflake / Fluss on simplicity and cost.

The owner's design principles, which every change must respect:

1. **One small binary that runs anywhere**, DuckDB-like, and joins a cluster with almost no setup.
2. **As serverless as possible**: no always-on services besides the nodes themselves.
3. **SPMD, not driver/executor** (Bodo-style): every node runs the same code on its slice.
4. **No JVM, no Spark, no Flink, no Fluss needed.**
5. **Short, simple, readable code** — without losing functionality. ~82,000 lines of Rust total (the Kafka protocol is 1,300 of them; other engines' formats, Kafka's client side and files anywhere, round 23, 4,650; Python functions, procedures on workers, the run log and tasks, round 24, 1,400; outside appends, live queries, temporary tables, answers kept and changes across lakes, round 25, 1,200; other engines' changes as written, round 28, 1,300).
   If a change makes a file much longer, look for the simpler shape first.
6. **Scale-out is the point** (the owner, 2026-09-27): running across machines is what sets
   Pondra apart from single-node engines (DuckDB, Polars, Daft, Bodo) and makes it leaner than
   Spark and Flink. No feature may slow a cluster down, add a single node everything depends on,
   or cost memory when unused; the cluster bench (3 and 6 nodes) runs every round and must hold or
   improve.
7. **Within the bucket's limits at any size** (the owner, 2026-09-30: "at PB scale we should not
   hit rate limits of S3"). Nothing may count on a bucket taking more requests than it allows:
   - fan-outs are bounded (round 29 puts them all through one request budget per node);
   - keys that many writers add start with a random part, not a time or a counter;
   - nothing lists a whole table or the bucket on a schedule;
   - no key is written more than once a second.

   Round 29 builds the budget and fixes what breaks these today: log segments named by time,
   the hourly orphan sweep's full listing, and the inbox bell (C5: invariant 182).
8. **Every round leaves it better on every angle** (the owner, 2026-09-30): faster, more
   performant, simpler, easier to use, more functional, versatile, scalable and powerful — while
   staying lightweight and efficient. The gates hold each round to it (`logs/gates/`: speed and
   SQL never drop), and the console's budget keeps the page light. The owner, 2026-10-10: whatever
   we add must be really useful and pay its way, shown with numbers before it is called done;
   what doesn't is off by default or taken out.
9. **Easy to change, replace and extend** (the owner, 2026-10-01): the platform will grow tools of
   its own (ETL on a canvas, AI agents, reports, GPUs) and parts will be swapped. Every feature is
   a part with one job behind a small surface — a registry entry (`register.*` in the console, a
   kind of object, a door, a format), not a branch threaded through other code — and works the
   same from the UI, SQL, the clients and the HTTP API. Prefer a shape a new tool can plug into
   over one that has to be edited to admit it. The owner, 2026-10-09: everything, in the code and in
   the product, is flexible and easy to change and maintain. Each thing is defined once (one
   registry, one table of names, one check at every door), so a change made in that one place
   applies everywhere, with no copies to chase. Users customize and extend the whole product
   (their own objects, functions, settings, extensions: ADR-075) as fully as the core does.
   Reliability, simplicity, performance and efficiency stay the bar, and every review holds a change
   to this. The owner, 2026-10-10: code any developer can read, change, extend and maintain later;
   the simple shape first, plain names, and no cleverness a newcomer would have to decode.
10. **Every feature through every door** (the owner, 2026-10-09): what Pondra can do, it can do from
   SQL, Python, JavaScript, the command line, HTTP, Flight, the Postgres port, MCP and the console,
   as far as a door allows (Kafka's protocol carries rows, not statements). A door that can't take
   something refuses it by name, never quietly. A new feature adds its row to the doors matrix
   (`harness.py doors`), and the promises scorecard in `docs/roadmap.md` lists where the doors
   still differ and the round that closes each gap.
