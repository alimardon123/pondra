//! The monitors' sweep (step 12, Q2's second half): each hour, on the node that leads the lake, the newest version of
//! each table changed since, as `pondra.table_metrics` tells it (its rows, files and bytes, its columns' least and
//! greatest values and NULLs), kept in `pondra$monitors` for `PONDRA_MONITOR_DAYS`. A table's record tells only its newest
//! `stamps::MOMENTS` versions: these are the ones before, which `pondra.table_metrics` reads with them, and from which the
//! anomaly checks learn a table's usual hour of the week. Each column's row names it by its stored name too, so a renamed
//! column keeps its history and one dropped and added again starts anew.
//!
//! A job kind (`jobs.rs`), run every hour and once as its node starts to lead (an `Every` kind that never ran is due at
//! once). Its upkeep follows the commits, not the tables: a sweep looks only at the tables committed since the last one
//! (`Catalog::written`), and at every table once a day (`FULL`), as it first runs, and after a failure or a gap in what
//! the node was told. Which version of each table it kept last is in memory, read again from its own rows by a node that
//! starts to lead, so a version is kept once whichever node kept it. Its rows go in as the history's do (`history::writer`'s way: a
//! producer of its own, the table made by the leader the first time), and a commit of them alone is quiet (`store::quiet`).
use crate::store::{json, table_key, Lake, TableMeta};
use anyhow::Result;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

pub const TABLE: &str = crate::records::MONITORS;

/// How often a sweep looks at every table, not only the ones committed since (a table it missed waits at most that).
const FULL: Duration = Duration::from_secs(24 * 3600);

/// The sweep, every hour on the node that leads the lake.
pub(crate) const KIND: crate::jobs::Kind = crate::jobs::Kind {
    name: "monitors",
    wakes: crate::jobs::Wakes::Every(Duration::from_secs(3600)),
    on: crate::jobs::On::Leader,
    counted: "monitors",
    run: |a| Box::pin(sweep(a)),
    extension: "engine",
    backups: false,
    vital: false,
};

/// What the sweep keeps (its state, `lake_state.rs`): the version of each table it kept last (None: not read yet from its
/// rows), and the producer its rows go in under, with its last batch's number.
pub(crate) struct Kept {
    marks: Mutex<Option<HashMap<String, u64>>>,
    producer: String,
    seq: AtomicU64,
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "monitors";
    const ABOUT: &'static str = "the version of each table its monitors' sweep kept last in pondra$monitors, and the producer its rows go in under";
    fn make() -> Self { Kept { marks: Mutex::new(None), producer: format!("{}-{}", TABLE.trim_start_matches("pondra$"), crate::runs::new_id()), seq: AtomicU64::new(0) } }
}

/// One sweep: the newest version of each table looked at (`FULL`) whose record tells one newer than the one kept last. A
/// failure keeps nothing, and the next sweep looks at every table and reads which versions were kept from the rows again.
async fn sweep(app: crate::app::App) -> Result<()> {
    let done = Box::pin(sweep_tables(&app)).await;
    if done.is_err() {
        app.lake.cat.missed(KIND.name); // (what the failed sweep took isn't looked at again: the next one looks at every table)
    }
    done
}

async fn sweep_tables(app: &crate::app::App) -> Result<()> {
    let lake = &app.lake;
    let kept = lake.state::<Kept>()?;
    let taken = kept.marks.lock().unwrap_or_else(|e| e.into_inner()).take();
    let mut marks = match taken {
        Some(m) => m,
        None => Box::pin(marks(lake)).await?,
    };
    let names: Vec<String> = match lake.cat.written(KIND.name, FULL) {
        Some(written) => written.into_iter().collect(),
        None => lake.cat.scan_raw("t/", "t0").await?.into_keys().map(|k| k[2..].to_string()).collect(),
    };
    let mut rows = vec![];
    for name in names.iter().filter(|n| !crate::sys::hidden(n)) { // (Pondra's own: not a table of its users)
        let Some(meta) = lake.cat.meta(&table_key(name)).await? else { continue }; // (dropped since)
        let last = marks.get(name).copied();
        if meta.moments.last().is_none_or(|&(c, _)| last.is_some_and(|m| c <= m)) {
            continue; // (no version told, or none since the one kept last: no manifest read)
        }
        let Some((version, of)) = crate::table_metrics::newest(name, &meta, &crate::table_metrics::sealed(lake, &meta).await?) else { continue };
        if last.is_some_and(|m| version <= m) {
            continue; // (its newest moments' files can't be told: the one kept last is still its newest told)
        }
        rows.extend(of);
        marks.insert(name.clone(), version);
    }
    if !rows.is_empty() {
        let batch = kept_batch(&rows, None)?;
        let grow = match lake.cat.get::<TableMeta>(&table_key(TABLE)).await? {
            None => true,
            Some(mut meta) => crate::history::grown(&mut meta, &columns()), // (a table from before a column was added to `columns()`: it grows)
        };
        if grow {
            Box::pin(crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::MonitorsLog]), None, false, &crate::auth::Principal::node())).await?; // (the node's own; boxed: a big future)
        }
        let src = crate::log::Src { producer: kept.producer.clone(), seq: kept.seq.fetch_add(1, Relaxed) + 1, prev: None, door: false, for_table: None }; // (its own table: no other takes its name)
        Box::pin(app.log()?.append(TABLE.into(), src, batch)).await?;
    }
    *kept.marks.lock().unwrap_or_else(|e| e.into_inner()) = Some(marks);
    Ok(())
}

/// The version of each table the sweep kept last, as its rows say (a node that starts to lead: another kept them).
async fn marks(lake: &Lake) -> Result<HashMap<String, u64>> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    let Some(meta) = lake.cat.meta(&table_key(TABLE)).await? else { return Ok(HashMap::new()) };
    let node = crate::auth::Principal::node().scope; // (the node's own records)
    let ctx = crate::query::session_for(lake, "", "", None, &node).await?;
    ctx.register_table("__kept", crate::query::named(&ctx, crate::query::table_view(lake, &ctx, TABLE, &meta, false, None, &node).await?, &meta, false)?)?;
    let mut marks = HashMap::new();
    for b in crate::engine::sql(&ctx, "SELECT table_name, max(version) FROM __kept WHERE fact IS NULL GROUP BY table_name").await?.collect().await? {
        let names = datafusion::arrow::compute::cast(b.column(0), &DataType::Utf8)?; // (text is read as views)
        let (names, versions) = (names.as_string::<i32>(), b.column(1).as_primitive::<Int64Type>());
        for i in (0..b.num_rows()).filter(|&i| !names.is_null(i) && !versions.is_null(i)) {
            marks.insert(names.value(i).to_string(), versions.value(i) as u64);
        }
    }
    Ok(marks)
}

/// `pondra$monitors`' columns: `pondra.table_metrics`' (a version's row and its columns'), then `fact`, null on those:
/// on a row of its own, the key fact of `table_name` (a NOT ENFORCED UNIQUE, PRIMARY KEY or a view's FOREIGN KEY) its
/// `rows` break, counted at `version` and `at`. Then `stored`: a column's stored name, null on a version's row.
pub(crate) fn columns() -> Vec<(String, String)> {
    let mut all = crate::table_metrics::columns();
    all.push(("fact".into(), "Utf8".into()));
    all.push(("stored".into(), "Utf8".into()));
    all
}

/// Rows of `pondra.table_metrics`' shape as the monitors keep them: each with `fact` (None: a version's or a column's) and
/// its column's `stored` name (`rows`' `stored`).
fn kept_batch(rows: &[crate::table_metrics::Row], fact: Option<&str>) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{RecordBatch, StringArray};
    let facts = std::sync::Arc::new(std::iter::repeat_n(fact, rows.len()).collect::<StringArray>());
    let stored = std::sync::Arc::new(rows.iter().map(|r| r.stored.as_deref()).collect::<StringArray>());
    Ok(RecordBatch::try_new(crate::answer::schema(&columns())?, [crate::table_metrics::record_batch(rows)?.columns(), &[facts, stored]].concat())?)
}

/// Leader: the table, made the first time the sweep has rows for it (`Ddl::MonitorsLog`), and given the columns it lacks
/// since (a table made before a column was added to `columns()`), as `runs::create_log` gives its own.
pub async fn create_log(lake: &Lake) -> Result<serde_json::Value> {
    match lake.cat.get::<TableMeta>(&table_key(TABLE)).await? {
        None => {
            let days: u64 = crate::env::value("PONDRA_MONITOR_DAYS");
            let mut meta = TableMeta::with_columns(columns());
            (meta.ttl, meta.tiered) = (Some(("at".into(), days * 86400)), lake.visible());
            lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
        }
        Some(mut meta) => {
            if crate::history::grown(&mut meta, &columns()) {
                lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
            }
        }
    }
    Ok(serde_json::json!({"table": TABLE}))
}

/// Forgets which versions the sweep kept, as a node that starts to lead hasn't read them yet.
#[cfg(test)]
pub(crate) fn forget(lake: &Lake) {
    if let Ok(k) = lake.state::<Kept>() {
        *k.marks.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}
