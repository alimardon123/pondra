//! `GET /metrics` and `GET /metrics/tables`: a served node's metrics in Prometheus' text format. Every metric a node
//! keeps is an entry of the registry's metrics section (`node_metrics`), which `pondra.metrics` reads too; what only a
//! served node has (its role, the cluster, its leader's commits, jemalloc's count, the tables' lines) is said here alone.
use crate::app::App;
use crate::metrics::{allocator, label};
use crate::node_metrics::Entries;
use std::fmt::Write;
use std::sync::atomic::Ordering::Relaxed;

/// A sample's labels as Prometheus writes them: `{op="write"}`, each value escaped (a bucket's path may hold a `"` or a
/// `\`, 11-09 audit L7); nothing for none.
fn labelled(labels: &[(&str, String)]) -> String {
    match labels.is_empty() {
        true => String::new(),
        false => format!("{{{}}}", labels.iter().map(|(k, v)| format!("{k}=\"{}\"", label(v))).collect::<Vec<_>>().join(",")),
    }
}

/// `GET /metrics`: the node's role and the cluster, every entry of the metrics section, then what a leader and the
/// lake's tables add. `process`: whether its reader is given the whole process's samples (`node_metrics::sees_process`):
/// a reader who isn't gets none of the process's metrics (`Metric::process`) and not jemalloc's count (11-30 audit M7).
pub async fn render(app: &App, process: bool) -> anyhow::Result<String> {
    let mut out = String::new();
    let mut metric = |name: &str, kind: &str, help: &str, samples: &[(String, f64)]| {
        let _ = writeln!(out, "# HELP pondra_{name} {help}\n# TYPE pondra_{name} {kind}");
        for (labels, v) in samples {
            let _ = writeln!(out, "pondra_{name}{labels} {v}");
        }
    };
    let one = |v: f64| vec![(String::new(), v)];
    let role = if app.members.reader() { "reader" } else if app.seq.is_some() { "leader" } else { "follower" };
    metric("role", "gauge", "1 for this node's role", &[(format!("{{role=\"{role}\"}}"), 1.0)]);
    metric("nodes", "gauge", "live nodes in the cluster", &one(app.members.nodes().len() as f64));
    for m in crate::registry::get().section::<Entries>().all().iter().filter(|m| process || !m.process) {
        let samples: Vec<(String, f64)> = crate::node_metrics::samples(m, &app.lake).iter().map(|(labels, v)| (labelled(labels), *v)).collect();
        if !samples.is_empty() {
            metric(m.name, m.kind.word(), m.help, &samples);
        }
    }
    let held: Vec<(String, f64)> = allocator().into_iter().filter(|_| process).map(|(k, b)| (format!("{{kind=\"{k}\"}}"), b as f64)).collect();
    if !held.is_empty() {
        metric("allocator_bytes", "gauge", "jemalloc's own count: allocated (what the node holds), active (its pages), resident (those, its free pages not yet given back and its metadata), metadata, retained (address space kept, not resident); and in every build free (its free pages not yet given back to the OS, which the memory watch's purge hands back)", &held);
    }
    if let Some(seq) = &app.seq {
        metric("untiered_rows", "gauge", "rows in the log waiting to become Parquet", &one(app.lake.backlog.load(Relaxed) as f64));
        let mut ms = seq.commit_ms.lock().unwrap().clone();
        ms.sort_by(f64::total_cmp);
        let q = |p: f64| ms.get(((ms.len() as f64 * p) as usize).min(ms.len().saturating_sub(1))).copied().unwrap_or(0.0);
        metric("commit_ms", "gauge", "recent catalog commit latency", &[("{quantile=\"0.5\"}".into(), q(0.5)), ("{quantile=\"0.99\"}".into(), q(0.99))]);
        metric("catalog_unflushed_seconds", "gauge", "seconds the catalog has held commits that no flush has persisted yet (0 when it has none): an alarm, since a new leader replays that long a WAL", &one(app.lake.cat.unflushed_seconds()));
        // Producers' marks and the expiry keys that will remove them (`log::Producers`): flat under steady writes.
        if let Some((marks, expiries)) = app.lake.cat.tallies() {
            metric("producer_marks", "gauge", "producers' marks in the catalog (p/): one per producer with a commit kept, a job's or a transaction's or a COPY's", &one(marks as f64));
            metric("mark_expiries", "gauge", "expiry keys (g/) waiting: each goes with its mark once its window is up", &one(expiries as f64));
        }
    }
    // The tables' files, rows and sizes, from what this node knows of each (`tier::refresh`: the tables committed since
    // its last look, and every table once a minute), so a scrape's reads follow what changed, not how many tables the
    // lake holds. The lake's totals here, so a lake of thousands of tables is still a few series; a line for each table
    // is `GET /metrics/tables` (`tables`).
    let (count, [files, rows, bytes, entry, deleted]) = app.table_lines(false).await?;
    metric("tables", "gauge", "tables in the catalog", &one(count as f64));
    metric("table_files", "gauge", "Parquet files of the lake's tables: listed in the catalog entries, or in manifests (each table's: GET /metrics/tables)", &files);
    metric("table_rows", "gauge", "rows in the lake's tables' Parquet files", &rows);
    metric("table_bytes", "gauge", "bytes of the lake's tables' Parquet files", &bytes);
    metric("table_entry_bytes", "gauge", "size of the lake's tables' catalog entries (what every commit to one writes)", &entry);
    metric("table_deleted_rows", "gauge", "rows of the lake's tables' files (those their entries list) deleted by position: a merge takes them out of a file a tenth deleted", &deleted);
    Ok(out)
}

/// The `table` label value at the start of `labels` (`{table="…",…}`), still escaped as `label` escapes it.
fn table_label(labels: &str) -> Option<&str> {
    let rest = labels.strip_prefix("{table=\"")?;
    let bytes = rest.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => return Some(&rest[..i]),
            _ => i += 1,
        }
    }
    None
}

/// `GET /metrics/tables`: `render`'s table lines for each table, labelled `table` (as `/metrics` gave them before it
/// gave the lake's totals), and what publishing each table in an open format keeps. One scrape is six lines a table,
/// so it is an endpoint of its own, scraped by whoever wants each table's numbers. They come from the same map
/// (`tier::refresh`), except the published state, which reads each published table's record. A reader gets only the
/// tables it may list (12-01 audit M10).
pub async fn tables(app: &App, scope: &crate::rights::Scope) -> anyhow::Result<String> {
    let mut out = String::new();
    // (the tables the reader may list, escaped as their labels are; every table for a reader who sees the whole lake)
    let listed: Option<std::collections::HashSet<String>> = match scope.whole() {
        true => None,
        false => {
            let here = crate::ddl::lake_name(&app.lake);
            let all = crate::ddl::listed_for(&app.lake, scope).await?;
            Some(all.iter().filter(|o| o.lake == here && matches!(o.kind, "table" | "materialized view")).map(|o| label(&o.named(&here))).collect())
        }
    };
    let mut metric = |name: &str, help: &str, samples: &[(String, f64)]| {
        let _ = writeln!(out, "# HELP pondra_{name} {help}\n# TYPE pondra_{name} gauge");
        for (labels, v) in samples.iter().filter(|(labels, _)| match &listed {
            None => true,
            Some(names) => table_label(labels).is_some_and(|t| names.contains(t)),
        }) {
            let _ = writeln!(out, "pondra_{name}{labels} {v}");
        }
    };
    let (_, [files, rows, bytes, entry, deleted]) = app.table_lines(true).await?;
    metric("table_files", "Parquet files of each table: listed in the catalog entry, or in manifests", &files);
    metric("table_rows", "rows in each table's Parquet files", &rows);
    metric("table_bytes", "bytes of each table's Parquet files", &bytes);
    metric("table_entry_bytes", "size of each table's catalog entry (what every commit to it writes)", &entry);
    metric("table_deleted_rows", "rows of each table's files (those its entry lists) deleted by position", &deleted);
    // (publishing names manifests, not files: ADR-012)
    let mut published = vec![];
    for (format, prefix) in [("delta", "x/"), ("iceberg", "i/")] {
        for (key, v) in app.lake.cat.scan::<serde_json::Value>(prefix, &format!("{prefix}\u{10ffff}")).await? {
            published.push((format!("{{table=\"{}\",format=\"{format}\"}}", label(&key[prefix.len()..])), crate::store::json(&v).len() as f64));
        }
    }
    metric("published_state_bytes", "size of what the catalog keeps about a published table", &published);
    Ok(out)
}

