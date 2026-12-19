# History and audit

The invariants to read before changing `pondra.history`, `pondra.audit`, the requests a statement made (`history.rs`, `audit.rs`, `requests.rs`).

Each keeps its number: code, tests and ADRs cite them so (`invariant 15`). How a new one is added: the root
`AGENTS.md`, "Invariants".

73. **`pondra_object_requests_total` counts what the store was asked to do** (`store::Counted`), not
   what SlateDB tried: a local disk refuses SlateDB's tagged PUT before writing, and it tries again
   untagged; the refusal isn't counted. Both of a lake's clients are counted (its store, and the
   bucket's client that scans and the SSD tier's misses use; a request goes through one of them),
   in the classes a bucket bills: writes (each part of a multipart upload too), lists, deletes and
   reads. `kafka_bench.py --steady` prices them against `sim_r2.py`'s own count (within 0.5%).
180. **Every statement a door is sent goes through `audit::statement`** (`audit.rs`): it is where a
   user's quota (`users::Quota`) is taken and where the audit log is written; a new door or a new
   statement path calls it, once (a nested call is its caller's). A statement that makes a user, a
   token or a secret is kept with its values as `'***'`; `pondra.audit` is a superuser's and is
   never answered from the result cache.
223. **Every statement a door was sent is one row of `pondra.history`, written off its path**
   (`history::ended`, from `audit::statement` only, ADR-048): a node's writer appends a second's
   rows through the log (one producer, a seq a batch), at most `PONDRA_HISTORY_RATE` a second, the
   rest of the fast, good ones counted in a `skipped` row; slow (`PONDRA_SLOW_MS`) and failed ones
   always, a slow one with its plan (`history::planned`) and each node's share (`spmd::timed`). An
   admin reads every row, anyone else their own (`history::visible`); a query naming it is never a
   remembered answer. Nothing a statement does may wait on it. `harness.py history`.
239. **Every request at the sharing door is a row of `pondra.audit`, refusals too** (`audit::shared`,
   door `sharing`, class `share`). An `ATTACH` naming a token or a profile is kept with them as
   `'***'`. `sharing_check.py`.
243. **A statement's history says what it ran, and its path pays nothing for it** (`history.rs`,
   ADR-050): its fingerprint and the tables it read and wrote are worked out by the node's writer
   from the statement as sent; its plan's shape and the commit it read at are noted as it runs; how
   far its joins were from what was expected only for queries of `PONDRA_LEARN_MS` or more. A plan
   shown or kept carries each operator's `expected_rows` before its metrics, which stay last (the
   console reads them there). The history table grows columns only at its end, and a lake's history
   made before gets them (`create_log`). `harness.py plans`.
484. **A statement says the bucket requests it made** (`requests.rs`, the catalog's measure, his 12-02 pick). The lake's
   store (`store::Counted`) counts each read (a HEAD too), list, write and delete into its node's metrics and into the
   counter of the statement whose task makes it: `history::noted` sets a door's statement's (`pondra.history`'s
   `object_reads`, `object_lists`, `object_writes`, `object_deletes`), and `App::run_query` a query's within it
   (`EXPLAIN ANALYZE`'s `Bucket requests` row, one node's). Each counter adds to the one it runs within. It rides with
   its task and the tasks DataFusion spawns (`oom`'s tracer); a multipart upload and a delete stream count to the
   statement that began them, wherever they are polled. Work the node does on its own is the node's alone: a commit's
   log flush (the sequencer's, one write for many statements' commits), the disk tier's fetches, the catalog store's
   flushes and compactions, a follower's poll. A read spread over the nodes says none (NULL, no row): each member's are
   its own. It also counts the bytes of the lake's files the statement read, by where they came from (`requests::From`: memory, the SSD tier, the bucket; `CachedStore::get_opts`): `pondra.history`'s `memory_bytes`, `ssd_bytes`, `bucket_bytes`, `EXPLAIN ANALYZE`'s `Bytes read` row. A statement fills at most a quarter of the SSD tier with files it reads for the first time (`CachedStore::admit`, lks1204/L1): past it they are read through and named in `seen`, and kept when another statement reads one; the node's own reads fill it as before. `cargo test --lib requests:: store::tests::a_request cache::tests::a_statement_fills explain::tests::explain_analyze node::tests::explain_analyze`
