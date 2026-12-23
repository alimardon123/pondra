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
//!
//! The sweep also counts the rows that break each key fact said NOT ENFORCED (K1): a table's or a view's UNIQUE and
//! PRIMARY KEY, and a view's FOREIGN KEY, through `constraints::violations`, as the node reads them. Only the objects that
//! declare one are counted (the tables among the ones it looks at, `Kept::holders`, and the stored views), and a fact
//! only when its object's version moved (a view's: the tables it reads; a FOREIGN KEY's: its parent's too), so this
//! upkeep follows the commits as well. It spends at most `KEY_BUDGET` a sweep; a fact it doesn't reach waits for the
//! next, and one whose count runs past `KEY_CAP` is kept as not counted at its version, never guessed. Each count is a
//! row of its own, `fact` naming it, which `pondra.health` reads. A count reads its whole object, so it is background work
//! (`pace::slice`, kind `keys`): beside the node's statements it takes their share of the cores, and once a count owes a
//! rest the facts left wait for a later sweep (one is counted each sweep, so none waits for ever).
use pondra_base::sorts::Sorts;
use crate::constraints::{Constraint, Kind};
use crate::store::{json, table_key, Lake, TableMeta};
use anyhow::Result;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

pub const TABLE: &str = crate::records::MONITORS;

/// How often a sweep looks at every table, not only the ones committed since (a table it missed waits at most that).
const FULL: Duration = Duration::from_secs(24 * 3600);

/// The most time a sweep spends counting key facts' rows.
const KEY_BUDGET: Duration = Duration::from_secs(300);

/// The most time one key fact's count may take: past it, it is not counted at that version (`count_keys`).
pub(crate) const KEY_CAP: Duration = Duration::from_secs(60);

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
    looks_at: &[],
};

/// What the sweep kept last, as its rows say: the version of each table, the version each key fact was counted at, and the
/// last key fact it wrote a count of (the next sweep starts after it, L2). Read from the rows by a node that starts to lead.
type Marks = (HashMap<String, u64>, HashMap<(String, String), u64>, Option<(String, String)>);

/// Objects with key facts to count: each name, its facts, and a stored view's tables (through the views it reads), so
/// its version is read from those alone (`version_of`).
type Objects = Vec<(String, Vec<Constraint>, Option<Vec<String>>)>;

/// What the sweep keeps (its state, `lake_state.rs`): what it kept last (None: not read yet from its rows), the tables
/// with a key fact to count (None: not known, so the next sweep looks at every table), and the producer its rows go in
/// under, with its last batch's number.
pub(crate) struct Kept {
    marks: Mutex<Option<Marks>>,
    holders: Mutex<Option<BTreeSet<String>>>,
    views: Mutex<Option<(u64, Objects)>>,
    warned: Mutex<HashMap<(String, String), u64>>, // (each key fact whose count failed, at the version its error was logged for)
    producer: String,
    seq: AtomicU64,
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "monitors";
    const ABOUT: &'static str = "the version of each table and key fact its monitors' sweep kept last in pondra$monitors, the tables with a key fact to count, and the producer its rows go in under";
    fn make() -> Self { Kept { marks: Mutex::new(None), holders: Mutex::new(None), views: Mutex::new(None), warned: Mutex::new(HashMap::new()), producer: format!("{}-{}", TABLE.trim_start_matches("pondra$"), crate::runs::new_id()), seq: AtomicU64::new(0) } }
}

/// One sweep: the newest version of each table looked at (`FULL`) whose record tells one newer than the one kept last. A
/// failure keeps nothing, and the next sweep looks at every table and reads which versions were kept from the rows again.
async fn sweep(app: crate::app::App) -> Result<()> { sweep_most(app, usize::MAX).await }

/// `sweep`, counting at most `most` key facts (the tests': one a sweep, to see the next one start after it).
pub(crate) async fn sweep_most(app: crate::app::App, most: usize) -> Result<()> {
    let done = Box::pin(sweep_tables(&app, most)).await;
    if done.is_err() {
        app.lake.cat.missed(KIND.name); // (what the failed sweep took isn't looked at again: the next one looks at every table)
    }
    done
}

async fn sweep_tables(app: &crate::app::App, most: usize) -> Result<()> {
    let lake = &app.lake;
    let kept = lake.state::<Kept>()?;
    let taken = kept.marks.lock().unwrap_or_else(|e| e.into_inner()).take();
    let (mut marks, mut counted, after) = match taken {
        Some(m) => m,
        None => Box::pin(marks(lake)).await?,
    };
    // (the tables it looks at: the ones committed since, else every one, which also learns which hold a key fact)
    let written = lake.cat.written(KIND.name, FULL);
    let held = kept.holders.lock().unwrap_or_else(|e| e.into_inner()).take();
    let (names, mut holders): (Vec<String>, BTreeSet<String>) = match (written, held) {
        (Some(written), Some(held)) => (written.into_iter().collect(), held),
        _ => (lake.cat.scan_raw("t/", "t0").await?.into_keys().map(|k| k[2..].to_string()).collect(), BTreeSet::new()),
    };
    let mut rows = vec![];
    for name in names.iter().filter(|n| !crate::sys::hidden(n)) { // (Pondra's own: not a table of its users)
        let Some(meta) = lake.cat.meta(&table_key(name)).await? else {
            holders.remove(name); // (dropped since)
            continue;
        };
        match meta.constraints.iter().any(countable) {
            true => holders.insert(name.clone()),
            false => holders.remove(name),
        };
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
    let (keys, reached) = Box::pin(count_keys(lake, &kept, &holders, &mut counted, after.clone(), most)).await?;
    let mut batches = vec![];
    if !rows.is_empty() {
        batches.push(kept_batch(&rows, None)?);
    }
    if !keys.is_empty() {
        batches.push(key_batch(&keys)?);
    }
    if let Some(first) = batches.first() {
        let batch = datafusion::arrow::compute::concat_batches(&first.schema(), &batches)?;
        let grow = match lake.cat.get::<TableMeta>(&table_key(TABLE)).await? {
            None => true,
            Some(mut meta) => crate::history::grown(&mut meta, &columns()), // (a table from before a column was added to `columns()`: it grows)
        };
        if grow {
            Box::pin(crate::write::on_node_as(app, crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::MonitorsLog]), None, false, &crate::auth::Principal::node())).await?; // (the node's own; boxed: a big future)
        }
        let src = crate::log::Src { producer: kept.producer.clone(), seq: kept.seq.fetch_add(1, Relaxed) + 1, prev: None, door: false, for_table: None, by: None, keys: None }; // (its own table: no other takes its name)
        Box::pin(app.log()?.append(TABLE.into(), src, batch)).await?; // (the rows are in before the sweep moves on: a failure reads them again)
    }
    *kept.marks.lock().unwrap_or_else(|e| e.into_inner()) = Some((marks, counted, reached.or(after)));
    *kept.holders.lock().unwrap_or_else(|e| e.into_inner()) = Some(holders);
    Ok(())
}

/// A key fact the sweep counts: said NOT ENFORCED (an enforced one, the write path holds), and a FOREIGN KEY only as a
/// fact (a view's, or one made before links): a table's link is checked as its rows are written (step 9).
pub(crate) fn countable(c: &Constraint) -> bool { !c.enforced && (c.kind != Kind::ForeignKey || c.on.is_none()) }

/// One key fact's count: its object, its name, the version it was counted at, when (µs), and the rows that break it
/// (None: not counted, its count ran past `KEY_CAP`, or it failed: then `note` says why).
struct Counted {
    object: String,
    fact: String,
    version: u64,
    at: i64,
    rows: Option<u64>,
    note: Option<String>,
}

/// The key facts of `holders` (tables) and of the stored views whose version moved since they were counted (`counted`,
/// which it moves on), each counted as the node reads it, while `KEY_BUDGET` lasts and at most `most` of them. They are
/// taken in one order from the one after `after` (the last key fact the previous sweep wrote, as its rows say: `marks`),
/// wrapping round, so a fact that comes late in the order is counted too (L2). It returns the counts and the last fact it
/// wrote one of (None: none). A count that fails is written as a row too, with its error (`note`), once per version, and
/// tried again at each sweep (an error may pass); a timeout is counted again when its version moves.
async fn count_keys(lake: &Lake, kept: &Kept, holders: &BTreeSet<String>, counted: &mut HashMap<(String, String), u64>, after: Option<(String, String)>, most: usize) -> Result<(Vec<Counted>, Option<(String, String)>)> {
    let mut objects: Objects = vec![];
    for name in holders {
        objects.extend(crate::facts::key_facts_in(lake, name).await?.map(|facts| (name.clone(), facts, None)));
    }
    // (the stored views with one, read again only once a commit changed more than tables: no scan of every view each hour)
    let rest = lake.cat.rest();
    let cached = kept.views.lock().unwrap_or_else(|e| e.into_inner()).take(); // (its guard let go before any await)
    let views = match cached {
        Some((seen, views)) if seen == rest => views,
        _ => {
            let mut views = vec![];
            for (k, v) in lake.cat.scan::<crate::ddl::StoredView>("q/", "q0").await?.into_iter().filter(|(_, v)| v.facts.iter().any(countable)) {
                let read = Box::pin(crate::spmd::read(lake, &v.sql, None)).await?.unwrap_or_default();
                views.push((k[2..].to_string(), v.facts, Some(read)));
            }
            views
        }
    };
    objects.extend(views.iter().cloned());
    *kept.views.lock().unwrap_or_else(|e| e.into_inner()) = Some((rest, views));
    // (each fact not counted at its version yet, in one order, from the one after the last one reached)
    let mut work: Vec<(String, Constraint, u64)> = vec![];
    let mut live: std::collections::HashSet<(String, String)> = std::collections::HashSet::new(); // (every key fact now: what `warned` keeps)
    for (object, facts, read) in objects {
        let own = Box::pin(version_of(lake, &object, read.as_deref())).await?;
        for c in facts.into_iter().filter(countable) {
            live.insert((object.clone(), c.name.clone()));
            let version = match &c.references {
                Some((parent, _)) => own.max(Box::pin(version_of(lake, parent, None)).await?),
                None => own,
            };
            if counted.get(&(object.clone(), c.name.clone())).is_some_and(|&k| version <= k) {
                continue; // (counted at this version already)
            }
            work.push((object.clone(), c, version));
        }
    }
    kept.warned.lock().unwrap_or_else(|e| e.into_inner()).retain(|k, _| live.contains(k)); // (a fact that is gone is forgotten)
    work.order_by(|a, b| (&a.0, &a.1.name).cmp(&(&b.0, &b.1.name)));
    let start = after.map_or(0, |(o, f)| work.partition_point(|w| (w.0.as_str(), w.1.name.as_str()) <= (o.as_str(), f.as_str())));
    work.rotate_left(start);
    let (deadline, mut out, mut reached, mut ran) = (crate::clock::Instant::now() + KEY_BUDGET, vec![], None, false);
    for (object, c, version) in work {
        if out.len() >= most || deadline.duration_since(crate::clock::Instant::now()) < KEY_CAP { // (saturating: zero once past it, here and in the page's clock)
            break; // (the rest wait for the next sweep, from the one reached last)
        }
        if ran && !lake.node.pacer.due() {
            break; // (a count owes a rest: the rest wait for a later sweep, as a tiering round leaves its merges)
        }
        let key = (object.clone(), c.name.clone());
        let count = tokio::time::timeout(KEY_CAP, Box::pin(crate::constraints::violations(lake, &object, &c, lake.visible())));
        let counted_now = crate::pace::slice(&lake.node, "keys", count).await; // (timed out too: it ran, and owes its rest)
        ran = true;
        let (rows, note) = match counted_now {
            Ok(Ok(Some(n))) => (Some(n), None),
            Ok(Ok(None)) => continue, // (a fact with no columns: nothing said)
            Ok(Err(e)) => {
                if kept.warned.lock().unwrap_or_else(|e| e.into_inner()).insert(key.clone(), version) == Some(version) {
                    // (written and logged at this version already: tried again as the order comes round to it, so an error that
                    // passes counts then; the next sweep starts after it, so one that keeps failing slowly holds back none of
                    // the facts after it, 12-13 audit L2)
                    reached = Some(key);
                    continue;
                }
                let note = format!("{e:#}");
                eprintln!("key fact {} of {object}: its count failed: {note}", c.name); // (once per version)
                (None, Some(note))
            }
            Err(_) => (None, None),
        };
        if note.is_none() {
            counted.insert(key.clone(), version); // (a failed count is not: the next sweep tries it again)
        }
        out.push(Counted { object: object.clone(), fact: c.name.clone(), version, at: crate::clock::wall_us() as i64, rows, note });
        reached = Some(key); // (the last one reached; the rows say the last written, so a node that starts to lead reads that back)
    }
    Ok((out, reached))
}

/// The version a key fact of `object` is counted at: a table's newest version (a commit that changed its files, as
/// `pondra.table_metrics` tells them: rows written reach one at the next tier round), a view's the newest of the tables
/// it reads (through the views it reads: `read`, when known already). 0: none told (a lake before moments were kept).
async fn version_of(lake: &Lake, object: &str, read: Option<&[String]>) -> Result<u64> {
    let newest = |m: &TableMeta| m.moments.last().map_or(0, |&(c, _)| c);
    if let Some(meta) = lake.cat.meta(&table_key(object)).await? {
        return Ok(newest(&meta));
    }
    let tables = match read {
        Some(read) => read.to_vec(),
        None => match lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(object)).await? {
            Some(view) => Box::pin(crate::spmd::read(lake, &view.sql, None)).await?.unwrap_or_default(), // (planning reads every stored view's record)
            None => return Ok(0),
        },
    };
    let mut version = 0;
    for t in tables {
        if let Some(meta) = lake.cat.meta(&table_key(&t)).await? {
            version = version.max(newest(&meta));
        }
    }
    Ok(version)
}

/// The key facts' counts as `pondra$monitors` keeps them: a row each, `fact` its name, the other columns null.
fn key_batch(counted: &[Counted]) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{new_null_array, ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
    let schema = crate::answer::schema(&columns())?;
    let column = |name: &str, ty: &datafusion::arrow::datatypes::DataType| -> ArrayRef {
        match name {
            "table_name" => std::sync::Arc::new(counted.iter().map(|c| Some(c.object.as_str())).collect::<StringArray>()),
            "fact" => std::sync::Arc::new(counted.iter().map(|c| Some(c.fact.as_str())).collect::<StringArray>()),
            "version" => std::sync::Arc::new(counted.iter().map(|c| Some(c.version as i64)).collect::<Int64Array>()),
            "rows" => std::sync::Arc::new(counted.iter().map(|c| c.rows.map(|n| n as i64)).collect::<Int64Array>()),
            "note" => std::sync::Arc::new(counted.iter().map(|c| c.note.as_deref()).collect::<StringArray>()),
            "at" => std::sync::Arc::new(counted.iter().map(|c| Some(c.at)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")),
            _ => new_null_array(ty, counted.len()),
        }
    };
    let columns = schema.fields().iter().map(|f| column(f.name(), f.data_type())).collect();
    Ok(datafusion::arrow::array::RecordBatch::try_new(schema, columns)?)
}

/// What the sweep kept last, as its rows say (a node that starts to lead: another kept them).
async fn marks(lake: &Lake) -> Result<Marks> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    let Some(meta) = lake.cat.meta(&table_key(TABLE)).await? else { return Ok(Marks::default()) };
    let node = crate::auth::Principal::node().scope; // (the node's own records)
    let ctx = crate::query::session_for(lake, "", "", None, &node).await?;
    ctx.register_table("__kept", crate::query::named(&ctx, crate::query::table_view(lake, &ctx, TABLE, &meta, false, None, &node).await?, &meta, false)?)?;
    let mut marks = Marks::default();
    // (a failed count's row, with its `note`, is no count: the sweep tries it again. A monitors table from before the
    // column holds no such row)
    let noted = ctx.table("__kept").await?.schema().has_column_with_unqualified_name("note");
    let counts = if noted { "SELECT table_name, fact, max(version) FROM __kept WHERE note IS NULL GROUP BY table_name, fact" } else { "SELECT table_name, fact, max(version) FROM __kept GROUP BY table_name, fact" };
    for b in crate::engine::sql(&ctx, counts).await?.collect().await? {
        let text = |i: usize| datafusion::arrow::compute::cast(b.column(i), &DataType::Utf8); // (text is read as views)
        let (names, facts) = (text(0)?, text(1)?);
        let (names, facts, versions) = (names.as_string::<i32>(), facts.as_string::<i32>(), b.column(2).as_primitive::<Int64Type>());
        for i in (0..b.num_rows()).filter(|&i| !names.is_null(i) && !versions.is_null(i)) {
            let (name, version) = (names.value(i).to_string(), versions.value(i) as u64);
            match facts.is_null(i) {
                true => marks.0.insert(name, version),
                false => marks.1.insert((name, facts.value(i).to_string()), version),
            };
        }
    }
    // (the last key fact written: the newest `at` of the fact rows, as the sweep reached it, L2)
    // (the newest `at` is the wall clock's: two leaders with skewed clocks may pick an older fact as the last reached; harmless, the rotation only starts elsewhere)
    for b in crate::engine::sql(&ctx, "SELECT table_name, fact FROM __kept WHERE fact IS NOT NULL AND at IS NOT NULL ORDER BY at DESC LIMIT 1").await?.collect().await? {
        let text = |i: usize| datafusion::arrow::compute::cast(b.column(i), &DataType::Utf8); // (text is read as views)
        let (names, facts) = (text(0)?, text(1)?);
        let (names, facts) = (names.as_string::<i32>(), facts.as_string::<i32>());
        if b.num_rows() > 0 && !names.is_null(0) && !facts.is_null(0) {
            marks.2 = Some((names.value(0).to_string(), facts.value(0).to_string()));
        }
    }
    Ok(marks)
}

/// `pondra$monitors`' columns: `pondra.table_metrics`' (a version's row and its columns'), then `fact`, null on those:
/// on a row of its own, the key fact of `table_name` (a NOT ENFORCED UNIQUE, PRIMARY KEY or a view's FOREIGN KEY) its
/// `rows` break, counted at `version` and `at`. Then `stored`: a column's stored name, null on a version's row. Then `note`:
/// why a key fact's count failed (its `rows` null), null otherwise (a nullable column: no format change, ADR-039 §3).
pub(crate) fn columns() -> Vec<(String, String)> {
    let mut all = crate::table_metrics::columns();
    all.push(("fact".into(), "Utf8".into()));
    all.push(("stored".into(), "Utf8".into()));
    all.push(("note".into(), "Utf8".into()));
    all
}

/// Rows of `pondra.table_metrics`' shape as the monitors keep them: each with `fact` (None: a version's or a column's) and
/// its column's `stored` name (`rows`' `stored`).
fn kept_batch(rows: &[crate::table_metrics::Row], fact: Option<&str>) -> Result<datafusion::arrow::array::RecordBatch> {
    use datafusion::arrow::array::{RecordBatch, StringArray};
    let facts = std::sync::Arc::new(std::iter::repeat_n(fact, rows.len()).collect::<StringArray>());
    let stored = std::sync::Arc::new(rows.iter().map(|r| r.stored.as_deref()).collect::<StringArray>());
    let note = std::sync::Arc::new(StringArray::new_null(rows.len()));
    Ok(RecordBatch::try_new(crate::answer::schema(&columns())?, [crate::table_metrics::record_batch(rows)?.columns(), &[facts, stored, note]].concat())?)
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
        *k.holders.lock().unwrap_or_else(|e| e.into_inner()) = None;
        *k.views.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}
