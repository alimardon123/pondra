//! The path a statement takes (P1, step 8): which phase answered it (a key lookup, a remembered answer, a run), whether
//! a run stayed here or spread and how, and what its plan chose: how each scan reads (the hot columns, a file format,
//! the log tail; with a filter pushed into it, and a join's filter), each join (its kind, how it is spread over the
//! partitions, whether it filters its probe side), each sort (whole or a top n), each aggregate (by hashing, or over
//! sorted input) and each operator of ours. Noted where each choice is made, and only while a statement is `recorded`:
//! the golden file `tests/paths/choices.txt` pins every statement's, so a change that flips one shows it for review,
//! never silently ("no optimization makes any query slower"). Anywhere else a note costs one task-local lookup.

use datafusion::datasource::source::DataSource;
use datafusion::physical_plan::ExecutionPlan;
use std::cell::RefCell;
use std::sync::Arc;

tokio::task_local! {
    /// The choices noted so far, while a statement is `recorded`.
    static CHOSEN: RefCell<Vec<String>>;
}

/// Notes a choice, made by `what` only while a statement is `recorded`.
pub(crate) fn note(what: impl FnOnce() -> String) {
    let _ = CHOSEN.try_with(|c| c.borrow_mut().push(what()));
}

/// `work`'s output, with the choices it noted in order.
#[cfg_attr(not(test), allow(dead_code))] // (the golden test's; a tool may record them later)
pub(crate) async fn recorded<T>(work: impl std::future::Future<Output = T>) -> (T, Vec<String>) {
    CHOSEN
        .scope(RefCell::new(vec![]), async {
            let out = work.await;
            (out, CHOSEN.with(|c| c.take()))
        })
        .await
}

/// Notes a run's plan (`plan`), walked only while a statement is `recorded`.
pub(crate) fn planned(plan: &Arc<dyn ExecutionPlan>) {
    if CHOSEN.try_with(|_| ()).is_ok() {
        let mut lines = vec![];
        walk(plan, 0, &mut lines);
        lines.into_iter().for_each(|l| note(|| l));
    }
}

/// The choices in `p` and below it, a line each, indented by how many choices are above it.
fn walk(p: &Arc<dyn ExecutionPlan>, depth: usize, out: &mut Vec<String>) {
    let below = match chose(p) {
        Some(what) => {
            out.push(format!("{}{what}", "  ".repeat(depth)));
            depth + 1
        }
        None => depth,
    };
    p.children().into_iter().for_each(|c| walk(c, below, out));
}

/// What `p` chose, in words without the numbers that move from run to run (files, partitions, rows); None for an
/// operator that chooses nothing (a projection, a filter, a repartition, a merge of partitions, a limit) or whose
/// choice is a partition count's (an aggregate's partial half).
fn chose(p: &Arc<dyn ExecutionPlan>) -> Option<String> {
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::physical_plan::sorts::sort::SortExec;
    if p.children().is_empty() {
        return Some(scan(p));
    }
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        let filters = if crate::join_filters::allowed(j) { ", filters its probe side" } else { "" };
        return Some(format!("hash join {:?}, {:?}{filters}", j.join_type(), j.partition_mode()));
    }
    if let Some(n) = p.downcast_ref::<SortExec>().and_then(|s| s.fetch()) {
        return Some(format!("top {n}"));
    }
    if let Some(a) = p.downcast_ref::<AggregateExec>() {
        return match a.mode() {
            AggregateMode::Partial => None,
            _ if a.group_expr().is_empty() => Some("aggregate".into()),
            _ => Some(format!("group by, {:?}", a.input_order_mode())),
        };
    }
    if p.downcast_ref::<crate::held::LeanExec>().is_some_and(|l| l.each().is_some()) {
        return (!crate::keys_once::exchange(p.children()[0])).then(|| "each key once".into()); // (again above an exchange, which the partitions decide)
    }
    let name = p.name();
    match name {
        "ProjectionExec" | "FilterExec" | "RepartitionExec" | "CoalesceBatchesExec" | "CoalescePartitionsExec" | "SlicesExec" | "SortPreservingMergeExec" | "UnionExec" | "CooperativeExec" | "GlobalLimitExec" | "LocalLimitExec" => None,
        "SortExec" => Some("sort".into()), // (`packed_sort` tells itself so too)
        _ => Some(name.trim_end_matches("Exec").to_string()),
    }
}

/// How a source reads, if it is a scan of one of these kinds: the hot columns, a file format, or memory (the log tail), and
/// the filter pushed into it (None: none). None for any other source, which `scan` names by its operator. Shared with
/// `idle_keys`, which asks whether a build side is a whole table.
pub(crate) fn reads(source: &dyn DataSource) -> Option<(String, Option<String>)> {
    use datafusion::datasource::physical_plan::FileScanConfig;
    match (crate::hot::filter(source), source.downcast_ref::<FileScanConfig>()) {
        (Some(filter), _) => Some(("hot".to_string(), filter)),
        (None, Some(files)) => Some((files.file_source().file_type().to_string(), files.file_source().filter().map(|f| f.to_string()))),
        (None, None) if crate::log_rows::in_memory(source).is_some() => Some(("memory".into(), None)),
        (None, None) => None,
    }
}

/// How a scan reads: the hot columns, a file format, the log tail (memory), or another leaf by its name; its columns (a
/// table's, which say which table it is), and whether a filter was pushed into it: a dynamic one (a join's build keys, a top
/// n's bound) or the query's.
fn scan(p: &Arc<dyn ExecutionPlan>) -> String {
    use datafusion::datasource::source::DataSourceExec;
    let (kind, filter) = p.downcast_ref::<DataSourceExec>().and_then(|s| reads(s.data_source().as_ref())).unwrap_or_else(|| (p.name().trim_end_matches("Exec").to_string(), None));
    let columns: Vec<String> = p.schema().fields().iter().map(|f| f.name().clone()).collect();
    let filter = match filter {
        Some(f) if f.contains("DynamicFilter") => ", with a dynamic filter", // (a join's build keys, or a top n's bound)
        Some(_) => ", filtered",
        None => "",
    };
    let fetch = p.fetch().map_or(String::new(), |n| format!(", first {n}"));
    format!("scan {kind} ({}){filter}{fetch}", columns.join(", "))
}
