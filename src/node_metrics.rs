//! A node's metrics as entries (O3, design §6): each one's name, kind, what it is and how to read its samples from the
//! lake a node runs, in the registry's metrics section. `GET /metrics` (`prometheus::render`) and `pondra.metrics` both
//! walk the section, so nothing lists a metric twice, and every form reads its own node's by SQL. An extension adds its
//! own (the `ai` extension's requests, the hosts' bucket turns). What only a served node has (its role, the cluster, its
//! leader's commits, jemalloc's count and the tables' lines) stays the door's.
use pondra_base::sorts::Sorts;
use crate::metrics::{RUNNING, WAITING};
use crate::registry::{Registry, Section};
use crate::store::Lake;
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Prometheus' two kinds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Counter,
    Gauge,
}

impl Kind {
    pub fn word(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
        }
    }
}

/// One sample: its labels, each a name and its value, and its value.
pub type Sample = (Vec<(&'static str, String)>, f64);

/// One metric, `pondra_<name>` in Prometheus' text.
pub struct Metric {
    pub name: &'static str,
    pub kind: Kind,
    /// The most series its samples may have. Each label set is one series; the bound is the entry's own label values (a
    /// fixed list's length, 1 for a lone value). `GET /metrics/tables` (prometheus.rs `tables`, per-table lines) is not an
    /// entry and is not capped: it is bounded on its own, a line set per table, at an endpoint of its own. 1 to 64.
    pub most: u16,
    pub help: &'static str,
    /// Its samples now, from the lake's node (`samples` cuts them to `most`).
    pub read: fn(&Lake) -> Vec<Sample>,
    /// Whether its samples are the whole process's, every lake it serves (a bucket's turns, the AI endpoint's requests,
    /// the queries' turns, its memory), not the lake's: both doors give them only to a reader `sees_process` names.
    pub process: bool,
}

/// The registry's metrics section: every metric a node says, each name once, in the order the extensions added them.
#[derive(Default)]
pub struct Entries(Vec<&'static Metric>);

impl Section for Entries {
    const NAME: &'static str = "metrics";

    fn check(&self, _: &Registry) -> Result<(), String> {
        if let Some((_, m)) = self.0.iter().enumerate().find(|(i, m)| self.0[..*i].iter().any(|n| n.name == m.name)) {
            return Err(format!("the metric {} is added twice", m.name));
        }
        match self.0.iter().find(|m| m.most == 0 || m.most > 64) {
            Some(m) => Err(format!("the metric {} says it has {} series: 1 to 64", m.name, m.most)),
            None => Ok(()),
        }
    }
}

impl Entries {
    /// Adds `metric`, before `series_cut` once that is in: it says what the reads before it cut, so a reader that reads the
    /// entries in order (both doors, the OTLP push) reads it last and gives each cut at the read that made it, an
    /// extension's too (12-13 audit L6).
    pub fn add(&mut self, metric: &'static Metric) {
        match self.0.last() {
            Some(last) if last.name == SERIES_CUT => self.0.insert(self.0.len() - 1, metric),
            _ => self.0.push(metric),
        }
    }

    pub fn all(&self) -> &[&'static Metric] {
        &self.0
    }
}

/// The entry that says which entries' samples were cut (`samples`), read after every other one (`Entries::add`).
const SERIES_CUT: &str = "series_cut";

/// One unlabelled sample.
fn one(v: f64) -> Vec<Sample> {
    vec![(vec![], v)]
}

fn get(c: &AtomicU64) -> f64 {
    c.load(Relaxed) as f64
}

/// A sample for each value of one label.
fn by<K: Into<String>>(label: &'static str, them: impl IntoIterator<Item = (K, f64)>) -> Vec<Sample> {
    them.into_iter().map(|(k, v)| (vec![(label, k.into())], v)).collect()
}

const fn counter(name: &'static str, most: u16, help: &'static str, read: fn(&Lake) -> Vec<Sample>) -> Metric {
    Metric { name, kind: Kind::Counter, most, help, read, process: false }
}

const fn gauge(name: &'static str, most: u16, help: &'static str, read: fn(&Lake) -> Vec<Sample>) -> Metric {
    Metric { name, kind: Kind::Gauge, most, help, read, process: false }
}

/// A metric's samples now, cut to its cap (`Metric::most`): past it, the first `most` are kept, and the number dropped is
/// recorded for its name in the node's `Metrics::cut` (`series_cut`), set at each read, cleared by a read within the cap.
/// Both doors read through here.
pub fn samples(m: &Metric, lake: &Lake) -> Vec<Sample> {
    let mut all = (m.read)(lake);
    let dropped = all.len().saturating_sub(m.most as usize) as u64;
    if dropped > 0 {
        all.order_by(|a, b| a.0.cmp(&b.0)); // (the same series kept at every read: a read's order may not be stable, a map's)
    }
    all.truncate(m.most as usize);
    let mut cut = lake.node.metrics.cut.lock().unwrap_or_else(|e| e.into_inner());
    match dropped {
        0 => cut.remove(m.name).unwrap_or_default(),
        n => cut.insert(m.name, n).unwrap_or_default(),
    };
    all
}

/// The same metric, its samples the whole process's (`Metric::process`).
const fn of_process(m: Metric) -> Metric { Metric { process: true, ..m } }

/// The core's metrics: the node's counters (`metrics::Metrics`), its queries' turns, its memory, hot columns and caches.
static CORE: &[Metric] = &[
    gauge("visible_segment", 1, "newest log segment readable here", |l| one(l.visible() as f64)),
    gauge("ack_copies", 1, "the copies of a write its acknowledgement waits for now, the leader's among them: 1 is the bucket's alone (`--ack durable`, or `auto` in a lake of fewer than 3 nodes), 2 or more that many nodes, the bucket a moment later (`replicated`); its label is the node's `--ack`", |l| {
        by("ack", [(l.log.ack().word(), l.log.copies() as f64)])
    }),
    counter("rows_in_total", 1, "rows taken into the log here", |l| one(get(&l.node.metrics.rows_in))),
    counter("queries_total", 1, "SQL queries run here", |l| one(get(&l.node.metrics.queries))),
    counter("query_errors_total", 1, "SQL queries that failed", |l| one(get(&l.node.metrics.query_errors))),
    of_process(gauge("queries_running", 1, "SQL queries running here now, each on one of PONDRA_QUERIES' turns", |_| one(get(&RUNNING)))),
    of_process(gauge("queries_waiting", 1, "SQL queries waiting here for a turn", |_| one(get(&WAITING)))),
    counter("query_seconds_total", 1, "time spent in SQL queries", |l| one(get(&l.node.metrics.query_us) / 1e6)),
    counter("spread_queries_total", 1, "queries run across the cluster from here", |l| one(get(&l.node.metrics.spread))),
    counter("shuffled_queries_total", 1, "queries run across the cluster from here with a shuffle", |l| one(get(&l.node.metrics.shuffled))),
    counter("view_runs_away_total", 2, "views' runs (windows, sessions, and views kept by key or run whole, which the leader then commits) run on another node than the leader: `sent`, the leader's handed to a member; `taken`, a member's taken from its leader", |l| {
        let m = &l.node.metrics;
        by("side", [("sent", get(&m.view_runs_sent)), ("taken", get(&m.view_runs_taken))])
    }),
    counter("ranged_queries_total", 1, "queries run across the cluster from here with their tables sliced by a key's ranges", |l| one(get(&l.node.metrics.ranged))),
    counter("spread_fewer_total", 3, "statements run from here over fewer members than are live: `release`, members running another release left out (a rolling upgrade); `needs`, members lacking a fact the statement's functions need left out (a Python function, on a member without Python); `planned`, a shuffle whose members planned it apart, run here instead", |l| {
        let m = &l.node.metrics;
        by("reason", [("release", get(&m.fewer_release)), ("needs", get(&m.fewer_needs)), ("planned", get(&m.fewer_planned))])
    }),
    counter("files_scanned_total", 1, "Parquet files queries read", |l| one(get(&l.node.metrics.files_scanned))),
    counter("catalog_records_total", 2, "catalog records this node read and wrote", |l| {
        let m = &l.node.metrics;
        by("op", [("read", get(&m.catalog_reads)), ("write", get(&m.catalog_writes))])
    }),
    counter("files_skipped_total", 1, "Parquet files queries skipped by min/max, unopened", |l| one(get(&l.node.metrics.files_skipped))),
    counter(
        "object_requests_total", 4,
        "requests this node made of its bucket, past the SSD tier: writes (a multipart upload's start, parts and end each one), lists, deletes and reads, as a bucket bills and rate-limits them",
        |l| {
            let m = &l.node.metrics;
            by("op", [("write", get(&m.object_writes)), ("list", get(&m.object_lists)), ("delete", get(&m.object_deletes)), ("read", get(&m.object_reads))])
        },
    ),
    counter("background_seconds_total", (crate::pace::KINDS.len() * 2) as u16, "time its merges, compactions and key counts ran (`ran`), and the rest they owed after running beside its statements and writes (`rested`: later ones waited it out), by kind; see PONDRA_BACKGROUND_SHARE", |l| {
        l.node.pacer.times().into_iter().flat_map(|(kind, ran, rested)| [(vec![("kind", kind.to_string()), ("spent", "ran".to_string())], ran), (vec![("kind", kind.to_string()), ("spent", "rested".to_string())], rested)]).collect()
    }),
    counter("merges_total", 3, "merges and compactions by how they met the lake's writes: run outside its lock and `swapped` in, or `let_go` because a file they read changed meanwhile (a purge's deletes, another merge) and done again by a later round; or run `under_lock`, writers waiting (a table with struct ids to check, a CHECKPOINT's). A `let_go` that keeps rising is a table whose upkeep never lands", |l| {
        let m = &l.node.metrics;
        by("outcome", [("swapped", get(&m.merges_swapped)), ("let_go", get(&m.merges_let_go)), ("under_lock", get(&m.merges_under_lock))])
    }),
    counter("background_failures_total", crate::metrics::JOBS.len() as u16, "background jobs (tiering, publishing, emission, tasks, checkpoints, the monitors' sweep, the telemetry pushes) that failed; a rising count is a stall to look at", |l| {
        by("job", l.node.metrics.failures().into_iter().map(|(k, n)| (k, n as f64)))
    }),
    counter("background_runs_total", crate::metrics::JOBS.len() as u16, "background jobs' runs (tiering, publishing, emission, tasks, checkpoints, the monitors' sweep, the telemetry pushes), failed or not", |l| {
        by("job", l.node.metrics.runs().into_iter().map(|(k, n, _)| (k, n as f64)))
    }),
    counter("background_run_seconds_total", crate::metrics::JOBS.len() as u16, "the time background jobs' runs took (tiering, publishing, emission, tasks, checkpoints, the monitors' sweep, the telemetry pushes), failed or not", |l| {
        by("job", l.node.metrics.runs().into_iter().map(|(k, _, s)| (k, s)))
    }),
    counter("shuffle_spilled_bytes_total", 1, "shuffle rows written to this node's disk", |l| one(get(&l.node.metrics.spilled))),
    counter("shuffle_kept_written_bytes_total", 1, "of them, a shuffle's kept buckets' rows written to disk because the node needed the memory back (they are read from there if a step runs again)", |l| one(get(&l.node.metrics.kept_written))),
    gauge("shuffle_disk_bytes", 1, "shuffle buckets on this node's disk now", |l| one(crate::spill::held_by(&l.node) as f64)),
    gauge("shuffle_skew", 1, "worst bucket vs the average one in a shuffle here (1 = even)", |l| one(get(&l.node.metrics.skew) / 100.0)),
    counter("skew_splits_total", 1, "hot partitions of shuffled joins shared out over the nodes", |l| one(get(&l.node.metrics.skew_splits))),
    counter("shuffle_join_filters_total", 1, "shuffled joins whose probe side's scans were given every member's build keys as one filter", |l| one(get(&l.node.metrics.join_filters))),
    counter("shuffle_joins_broadcast_total", 1, "shuffled joins gone broadcast after all: one side came out small, so it went whole to every node and the other stayed where it was hashed", |l| one(get(&l.node.metrics.joins_broadcast))),
    counter("shuffle_reruns_total", 2, "shuffles whose steps ran at once on every member, given up whole and run again one step after another: `out_of_room`, a step ran out of disk or memory (53xxx); `failed`, any other failure", |l| {
        let m = &l.node.metrics;
        by("reason", [("failed", get(&m.streamed_failed)), ("out_of_room", get(&m.streamed_out_of_room))])
    }),
    counter("shuffle_steps_rerun_total", 2, "shuffle steps run again: `lost`, a member gone's part, on the member or members that play it for it; a step counts once; `failed`, a live member's, after it failed (a second try, or it read from one gone)", |l| {
        let m = &l.node.metrics;
        by("reason", [("lost", get(&m.steps_rerun_lost)), ("failed", get(&m.steps_rerun_failed))])
    }),
    counter("shuffle_received_bytes_total", 1, "shuffle bytes this node's steps read", |l| one(get(&l.node.metrics.received))),
    counter("wire_bytes_total", 1, "bytes other nodes sent this node, compressed as sent", |l| one(get(&l.node.metrics.wire))),
    counter("shuffle_wait_seconds_total", 1, "time this node's steps waited for other nodes' buckets", |l| one(get(&l.node.metrics.wait_us) / 1e6)),
    counter(
        "queries_stopped_for_memory_total", 1,
        "queries stopped (answered 53200) because the node was nearly out of memory (PONDRA_MEMORY_MAX_GB); a first try stopped and run again frugally is not counted, one that can't be run again is",
        |l| one(get(&l.node.metrics.stopped_for_memory)),
    ),
    counter(
        "readings_past_a_day_total", 1,
        "statements still reading a day after they began, whose files expiry no longer keeps: a session kept by mistake, or a query a day long",
        |l| one(get(&l.node.metrics.readings_past_a_day)),
    ),
    gauge("memory_limit_bytes", 1, "query memory limit (spills beyond it)", |l| one(l.memory().1 as f64)),
    gauge("memory_reserved_bytes", 1, "query memory in use", |l| one(l.memory().0 as f64)),
    gauge("hot_bytes", 1, "decoded columns kept in memory (hot.rs)", |l| one(crate::hot::of(l).usage().0 as f64)),
    gauge("hot_limit_bytes", 1, "the most the hot columns may hold (PONDRA_HOT_GB)", |l| one(crate::hot::of(l).usage().1 as f64)),
    gauge("hot_loading_files", 1, "files whose columns are being decoded into memory, or wait to be", |l| one(crate::hot::of(l).usage().2 as f64)),
    counter("hot_batches_skipped_total", 1, "batches of hot columns scans skipped by their ranges", |l| one(get(&l.node.metrics.hot_skipped))),
    counter(
        "files_planned_from_footers_total", 1,
        "table files a plan read the footer of: ones written before their catalog entries kept their columns' sizes (others are planned from their entries)",
        |l| one(get(&l.node.metrics.footers_planned)),
    ),
    // (one line a cache the node's line counts, by its name: `Ledger::charge`)
    gauge(
        "cache_bytes", 64, // (one series per cache the node's memory ledger names, `Ledger::held_by_name`: those charged to it, not a list in code)
        "what each bounded cache holds now: objects' byte ranges, decoded log rows, tables' tails, row groups for lookups, the catalog's blocks, Parquet footers, files' statistics, remembered answers, planning facts' manifest lists, tables' manifests, Delta logs and Iceberg manifests read, answers kept for their pages, statements worked out as point queries, the log tails' keys lookups index, a shuffle's buckets kept in memory for a step run again",
        |l| by("cache", l.cached_bytes().into_iter().map(|(c, b)| (c, b as f64))),
    ),
    of_process(gauge("resident_bytes", 1, "resident memory of the process", |l| one(l.node.machine.resident().unwrap_or(0) as f64))),
    gauge(SERIES_CUT, 64, "series an entry's samples had past its cap at its last read, by metric: an extension whose labels keep growing; each metric's cap is its entry's `most`", |l| {
        by("metric", l.node.metrics.cut.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(k, v)| (*k, *v as f64)).collect::<Vec<_>>())
    }),
];

/// Adds the core's metrics, and `pondra.metrics` over the section (the engine's register).
pub fn register(r: &mut Registry) {
    for m in CORE {
        r.section_mut::<Entries>().add(m);
    }
    r.section_mut::<crate::lists::Lists>().add(crate::lists::List { name: "metrics", columns: COLUMNS, rows: crate::lists::Rows::Now(rows) });
}

/// `pondra.metrics`' columns: a metric's name (without `pondra_`), its kind, a sample's labels (`op=write`; null for
/// none), its value and what it is.
const COLUMNS: &[(&str, crate::lists::Cell)] = {
    use crate::lists::Cell::{Number, Text};
    &[("name", Text), ("kind", Text), ("labels", Text), ("value", Number), ("help", Text)]
};

/// Whether a reader (its `scope`) is given the whole process's samples (`Metric::process`): whoever runs the nodes (the
/// program that started them, one of their tokens: `Scope::operator`), or anyone at a lake nothing locks (no tokens, no
/// user who signs in: its caller is its admin and one of its nodes, as `users::across` reads it). A superuser of one
/// database the process serves is neither: the other databases' buckets and work are not theirs to see (11-30 audit
/// M7). The one test both doors ask: `GET /metrics` (`prometheus::render`) and `pondra.metrics` (`rows`).
pub async fn sees_process(lake: &Lake, scope: &crate::rights::Scope) -> bool {
    scope.operator() || !(crate::auth::tokens_on(&lake.node) || crate::users::any(lake).await)
}

/// The labels of a process's metric withheld from its reader (`sees_process`), in `pondra.metrics`: told apart from a
/// metric with no sample now.
const WITHHELD: &str = "withheld=process";

/// Every metric's samples now on `lake`, one row each, and one with a null value for a metric with none now: every metric
/// is listed. A reader not given the process's samples (`process`: `sees_process`) gets each of the process's metrics as
/// one row with a null value, labelled `withheld=process`: another database's bucket or work is not its to see (11-29
/// audit L4, 11-30 M7).
fn rows(lake: &dyn std::any::Any, process: bool) -> Vec<Value> {
    let Some(lake) = lake.downcast_ref::<Lake>() else { return vec![] };
    let mut out = vec![];
    for m in crate::registry::get().section::<Entries>().all() {
        if m.process && !process {
            out.push(serde_json::json!({"name": m.name, "kind": m.kind.word(), "labels": WITHHELD, "value": null, "help": m.help}));
            continue;
        }
        let samples = samples(m, lake);
        if samples.is_empty() {
            // (a metric with no sample now, such as a bucket's turns on a lake in a folder: listed, its value null)
            out.push(serde_json::json!({"name": m.name, "kind": m.kind.word(), "labels": null, "value": null, "help": m.help}));
        }
        for (labels, value) in samples {
            let labels: Value = match labels.is_empty() {
                true => Value::Null,
                false => labels.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join(", ").into(),
            };
            out.push(serde_json::json!({"name": m.name, "kind": m.kind.word(), "labels": labels, "value": value, "help": m.help}));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn lake() -> std::sync::Arc<Lake> {
        Lake::open(&format!("memory://metrics-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await.expect("a lake in memory")
    }

    /// `pondra.metrics` reads the node's own counters as they are now, one row a sample, labels as `name=value`.
    #[tokio::test]
    async fn the_list_reads_the_nodes_counters_now() {
        let lake = lake().await;
        crate::metrics::add(&lake.node.metrics.object_writes, 7);
        let list = crate::lists::all().iter().find(|l| l.name == "metrics").expect("pondra.metrics");
        let rows = crate::lists::rows_on(list, lake.as_ref(), true);
        let row = |name: &str, labels: Value| rows.iter().find(|r| r["name"] == name && r["labels"] == labels).unwrap_or_else(|| panic!("{name} {labels}")).clone();
        let writes = row("object_requests_total", "op=write".into());
        assert!(writes["value"].as_f64().is_some_and(|v| v >= 7.0) && writes["kind"] == "counter", "{writes}");
        assert_eq!(row("queries_running", Value::Null)["kind"], "gauge");
        assert!(rows.iter().any(|r| r["name"] == "ai_requests_total" && r["labels"] == "result=answered"), "an extension's metric is listed too");
        let b = crate::lists::batch(list, &rows).expect("its columns");
        assert_eq!(b.schema().field(0).name(), "node", "each row's member first (`each_node`)");
        assert_eq!(b.schema().field_with_name("value").unwrap().data_type(), &datafusion::arrow::datatypes::DataType::Float64);
        assert!(crate::lists::rows(list).is_empty(), "a docs page has no node's lake to read");
    }

    /// A reader not given the process's samples reads the lake's own counters, and each of the process's metrics (the
    /// queries' turns, the AI endpoint's requests, every bucket's turns, its memory) as one row labelled
    /// `withheld=process`, its value null (11-29 audit L4, 11-30 M7).
    #[tokio::test]
    async fn a_narrower_scope_reads_none_of_the_whole_process() {
        let lake = lake().await;
        crate::metrics::add(&lake.node.metrics.object_writes, 7);
        let list = crate::lists::all().iter().find(|l| l.name == "metrics").expect("pondra.metrics");
        let rows = crate::lists::rows_on(list, lake.as_ref(), false);
        let of = |name: &str| rows.iter().filter(|r| r["name"] == name).collect::<Vec<_>>();
        assert!(of("object_requests_total").iter().any(|r| r["labels"] == "op=write" && r["value"].as_f64().is_some_and(|v| v >= 7.0)), "the lake's own");
        for name in ["queries_running", "queries_waiting", "ai_requests_total", "bucket_turns", "bucket_turns_most", "resident_bytes"] {
            let them = of(name);
            assert!(them.len() == 1 && them[0]["value"].is_null() && them[0]["labels"] == WITHHELD, "{name}: {them:?}");
        }
        let whole = crate::lists::rows_on(list, lake.as_ref(), true);
        assert!(whole.iter().any(|r| r["name"] == "queries_running" && r["value"].as_f64().is_some()), "a reader given them reads them");
        assert!(!whole.iter().any(|r| r["labels"] == WITHHELD), "and none withheld");
        assert!(crate::lists::now("SELECT * FROM pondra.metrics") && !crate::lists::now("SELECT * FROM pondra.settings"), "an answer of its rows is never remembered");
    }

    /// A metric's name is one metric's.
    #[test]
    fn a_metric_is_added_once() {
        static TWICE: Metric = counter("rows_in_total", 1, "again", |_| one(0.0));
        let mut e = Entries::default();
        CORE.iter().for_each(|m| e.add(m));
        assert!(e.check(crate::registry::get()).is_ok());
        e.add(&TWICE);
        assert_eq!(e.check(crate::registry::get()), Err("the metric rows_in_total is added twice".to_string()));
    }

    /// The section refuses an entry that says it has no series, or more than 64; 1 and 64 are let through.
    #[test]
    fn the_series_bound_is_1_to_64() {
        let of = |most: u16| -> &'static Metric { Box::leak(Box::new(counter("test_most", most, "a test", |_| one(0.0)))) };
        for most in [0u16, 65] {
            let mut e = Entries::default();
            e.add(of(most));
            assert_eq!(e.check(crate::registry::get()), Err(format!("the metric test_most says it has {most} series: 1 to 64")));
        }
        for most in [1u16, 64] {
            let mut e = Entries::default();
            e.add(of(most));
            assert!(e.check(crate::registry::get()).is_ok(), "{most}");
        }
    }

    /// A metric past its `most` keeps the first `most` samples and records the rest for its name (`Metrics::cut`); a read
    /// within the cap takes that record back.
    #[tokio::test]
    async fn samples_past_the_cap_are_cut_and_recorded() {
        let lake = lake().await;
        // (its read gives one sample for each count in the node's `rows_in`, so the test sets how many it gives)
        let m: &'static Metric = Box::leak(Box::new(Metric {
            name: "test_cut",
            kind: Kind::Gauge,
            most: 2,
            help: "a test",
            read: |l| (0..l.node.metrics.rows_in.load(Relaxed)).rev().map(|i| (vec![("i", i.to_string())], 1.0)).collect(), // (last first: the cut sorts)
            process: false,
        }));
        lake.node.metrics.rows_in.store(3, Relaxed);
        let kept: Vec<String> = samples(m, &lake).into_iter().map(|(labels, _)| labels[0].1.clone()).collect();
        assert_eq!(kept, ["0", "1"], "a cut keeps the same series at every read: the first by their labels");
        assert_eq!(lake.node.metrics.cut.lock().unwrap().get("test_cut"), Some(&1));
        lake.node.metrics.rows_in.store(1, Relaxed);
        assert_eq!(samples(m, &lake).len(), 1);
        assert!(lake.node.metrics.cut.lock().unwrap().get("test_cut").is_none(), "a read within the cap takes the record back");
    }

    /// `series_cut` stays the last entry, whatever is added after the core's: an extension's cut is told at the same read.
    #[test]
    fn series_cut_is_read_after_every_other_entry() {
        let mut entries = Entries::default();
        for m in CORE {
            entries.add(m);
        }
        let late: &'static Metric = Box::leak(Box::new(Metric { name: "test_late", kind: Kind::Gauge, most: 1, help: "a test", read: |_| vec![], process: false }));
        entries.add(late);
        let names: Vec<&str> = entries.all().iter().map(|m| m.name).collect();
        assert_eq!(names.last(), Some(&SERIES_CUT), "{names:?}");
        assert_eq!(names[names.len() - 2], "test_late", "an entry added later goes just before it");
        assert_eq!(crate::registry::get().section::<Entries>().all().last().map(|m| m.name), Some(SERIES_CUT), "the build's, every extension's added");
    }

    /// On a test lake every core entry's samples are within its cap, and none is cut.
    #[tokio::test]
    async fn the_core_entries_are_within_their_caps() {
        // (an entry whose labels are a fixed list gives every one of them at every read, a fresh lake's too: its cap is that
        // list's length, so a label added to the list without its cap fails here; the two whose labels aren't a list in
        // code are held to their cap alone)
        const NOT_A_LIST: &[&str] = &["cache_bytes", "series_cut"];
        let lake = lake().await;
        for m in CORE {
            let n = samples(m, &lake).len().max((m.read)(&lake).len());
            match NOT_A_LIST.contains(&m.name) {
                true => assert!(n <= m.most as usize, "{}: {n} samples, {} the most", m.name, m.most),
                false => assert_eq!(n, m.most as usize, "{}: its labels are a fixed list, and its cap is that list's length", m.name),
            }
        }
        let cut = lake.node.metrics.cut.lock().unwrap().clone();
        assert!(cut.is_empty(), "{cut:?}");
    }
}
