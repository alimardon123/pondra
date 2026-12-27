//! The query history (`pondra.history`, ADR-048): every statement a door was sent, a row each:
//! who ran it, through which door and from where, on which node and in which session, how long it
//! took, how many rows it answered and how it ended. Kept `PONDRA_HISTORY_DAYS` (7) in a table of
//! the lake's own (`pondra$history`, hidden); an admin reads every row, anyone else their own.
//!
//! A statement slower than `PONDRA_SLOW_MS` (1000) also keeps its plan, each operator with the rows
//! it expected beside the rows it got and its time, and its trace: the time each node took for its
//! share, a step at a time when it ran across the nodes. It writes one line to the node's log too
//! (the slow-query log). So does a query whose joins came out ten times off what was expected.
//!
//! Every row says what it ran (ADR-050): its `fingerprint` (the statement with its literals taken
//! out, so one query's runs group together), its `plan_id` (the shape of the plan that ran), the
//! `version` it read at (its answer again: `t AT (VERSION => n)`), the tables and views it `reads`
//! and those it `writes` (and their lasting ids, `read_ids` and `write_ids`), the `columns` its queries named, and, for a query of `PONDRA_LEARN_MS` (100) or more, its `misestimate`: how
//! many times its joins' rows were off what the planner expected, at the worst of them, and what it
//! `learned`: each filter on a table that kept 2× or more of its rows more or fewer than expected
//! (`learned.rs`, which adds them up as `pondra.learned`). And the bucket requests it made on its node, by kind
//! (`object_reads`, `object_lists`, `object_writes`, `object_deletes`: `requests.rs`), and the bytes of the lake's files it
//! read, by where they came from (`memory_bytes`, `ssd_bytes`, `bucket_bytes`).
//!
//! Nothing waits for any of it. Rows go to a writer on each node, which appends what came in a
//! second. At most `PONDRA_HISTORY_RATE` (500) rows a second are written a node: past that, the
//! fast statements that went well are counted in one row, not written one by one. A slow or failed
//! statement is always written. `PONDRA_HISTORY=off` keeps none.
use crate::app::App;
use crate::store::{json, table_key, Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, ListBuilder, RecordBatch, StringArray, StringBuilder, TimestampMicrosecondArray};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use std::sync::{Arc, Mutex, OnceLock};
use crate::clock::Instant;
use std::time::Duration;

pub const TABLE: &str = crate::records::HISTORY; // (commits only to it are quiet: `store::quiet`)

/// What a statement's work noted while it ran: what it answered, where, and how.
#[derive(Default)]
pub struct Note {
    rows: Option<u64>,
    nodes: Option<u64>,
    plan: Option<String>,
    trace: Vec<Span>,
    pub(crate) version: Option<u64>,
    plan_id: Option<String>,
    misestimate: Option<f64>,
    learned: Vec<crate::learned::Fact>,
    queries: u32, // (planned: a statement that ran more than one query, a script's or a procedure's, sums their costs)
    cost: (Option<i64>, Option<i64>), // (cpu_ms and bytes_read: `cost`, over the statement's queries)
    peak_memory: Option<i64>,
    wrote: Option<Wrote>, // (its door's parse of the statement, when the door noted one: `parsed`)
    requests: Option<crate::requests::Counts>, // (the bucket requests it made here: `requests.rs`)
    pub(crate) columns: Option<Columns>, // (each table's or view's columns its queries named: `named_columns`)
    pub(crate) ids: std::collections::BTreeMap<String, String>, // (each table's and view's lasting id, by its name here, as its reads found it: `resolved`)
    id: Option<String>, // (its id, made the first time it is asked for: its row's, and its rows' author's, W1 `statement_id`)
}

/// The columns a statement's queries name, each after its table's or view's name.
pub(crate) type Columns = Arc<std::collections::BTreeSet<(String, String)>>;

impl Note {
    /// The rows the statement answered with, when it said how many (its span's `db.response.returned_rows`).
    pub fn rows(&self) -> Option<u64> { self.rows }

    /// The note of a statement whose work came in several messages (`audit::Held`, a COPY FROM STDIN): its id, which its rows
    /// named as it wrote them (W1), and the table it wrote, once that was found.
    pub fn of_statement(id: String, table: Option<String>) -> Note {
        Note { id: Some(id), wrote: table.map(|t| Wrote { tables: vec![t], pure: true }), ..Default::default() }
    }
}

/// What a statement wrote, as `touched` keeps it: the tables it writes, changes or drops (`write::Stmt::wrote`), and whether it
/// only does that (`pure`: an INSERT's, an ALTER TABLE's), so that they aren't counted among what it read.
#[derive(Clone, Default)]
struct Wrote {
    tables: Vec<String>,
    pure: bool,
}

impl Wrote {
    fn of(stmt: Option<&crate::write::Stmt>) -> Wrote {
        let (tables, pure) = stmt.and_then(|s| s.wrote()).unwrap_or_default();
        Wrote { tables, pure }
    }
}

/// A part of a statement's work: what it was, on which node, from when and for how long (ms).
#[derive(serde::Serialize)]
struct Span {
    what: String,
    node: String,
    at: f64,
    ms: f64,
    /// The member whose part it played, when not `node`'s own: a stand-in for a member gone (`spmd::run`, step 11.5).
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<usize>,
    /// What was run again, and why (`what` is "rerun"): written as each rerun answers, so a query that fails half way
    /// still shows them.
    #[serde(skip_serializing_if = "Option::is_none")]
    rerun: Option<Rerun>,
}

/// A step of a shuffle run again (`rerun`): which, for which member's part (`Span::role`), and why.
#[derive(serde::Serialize)]
struct Rerun {
    step: usize,
    /// The plan's partitions run again; None: all of the part's (a stand-in plays a whole part).
    #[serde(skip_serializing_if = "Option::is_none")]
    partitions: Option<Vec<usize>>,
    why: String,
}

tokio::task_local! {
    static NOTE: (Instant, Arc<Mutex<Note>>);
}

/// Run `f` as one statement, noting what its work says (`rows`, `spread`, `planned`, `span`).
pub async fn noted<T>(f: impl std::future::Future<Output = T>) -> (T, Note) {
    let note = Arc::new(Mutex::new(Note::default()));
    let requests = crate::requests::Requests::within_current(); // (its bucket requests: `requests.rs`)
    let out = crate::requests::counting(requests.clone(), NOTE.scope((Instant::now(), note.clone()), f)).await;
    let mut note = std::mem::take(&mut *note.lock().unwrap());
    note.requests = Some(requests.counts());
    (out, note)
}

/// The id of the statement running here (`noted`), made the first time it is asked for: what its row in `pondra.history`
/// is under, and what the rows it writes name as theirs (`log::By::statement`, through `auth::Principal::author`, W1). None
/// outside a statement: a row door's rows (`/append`, DoPut, Kafka), the node's own work.
pub fn statement_id() -> Option<String> { NOTE.try_with(|(_, note)| note.lock().unwrap().id.get_or_insert_with(crate::runs::new_id).clone()).ok() }

fn with(f: impl FnOnce(Instant, &mut Note)) {
    let _ = NOTE.try_with(|(start, note)| f(*start, &mut note.lock().unwrap()));
}

/// The rows a query answered (its statement's last query, in a script or a procedure).
pub fn rows(n: u64) { with(|_, note| note.rows = Some(n)); }

/// It ran across `n` nodes.
pub fn spread(n: usize) { with(|_, note| note.nodes = Some(n as u64)); }

/// The statement its door parsed from the statement's own text (`write::parse`, in `routines::one_of`: every door's): the history
/// writer takes the table it wrote from here, and doesn't parse the text again (`touched`).
pub fn parsed(stmt: &crate::write::Stmt) { with(|_, note| note.wrote = Some(Wrote::of(Some(stmt)))); }

/// The table or view `name` (as this lake's catalog names it) that the statement reads has lasting id `id` (`store::ObjectId`),
/// as its read found its entry (`query::session_reading`'s, `named_records`'; the table it writes, as `Writer::with` and
/// `change::appends` found it): the history keeps the id beside the name it read (`read_ids`, `write_ids`), so lineage
/// follows the object whatever it is called later. A name no read found is looked up when its row is written (`ids`).
pub fn resolved(name: &str, id: &str) {
    if !id.is_empty() {
        with(|_, note| {
            if !note.ids.contains_key(name) {
                note.ids.insert(name.to_string(), id.to_string()); // (the first: what its statement found first)
            }
        });
    }
}

/// A part of its work on `node`, which began at `began`, has ended.
pub fn span(what: impl Into<String>, node: &str, began: Instant) { span_as(what, node, None, began) }

/// A part of its work on `node`, played for member `role` (a stand-in's: `Span::role`), which began at `began`, has ended.
pub fn span_as(what: impl Into<String>, node: &str, role: Option<usize>, began: Instant) {
    with(|start, note| {
        let (at, ms) = (began.duration_since(start), began.elapsed());
        note.trace.push(Span { what: what.into(), node: node.to_string(), at: at.as_secs_f64() * 1e3, ms: ms.as_secs_f64() * 1e3, role, rerun: None });
    });
}

/// A shuffle's step `step` of member `role`'s part ran again on `node`, for `why`, beginning at `began`.
pub fn rerun(node: &str, role: usize, step: usize, why: impl Into<String>, began: Instant) {
    with(|start, note| {
        let (at, ms) = (began.duration_since(start), began.elapsed());
        let rerun = Some(Rerun { step, partitions: None, why: why.into() });
        note.trace.push(Span { what: "rerun".into(), node: node.to_string(), at: at.as_secs_f64() * 1e3, ms: ms.as_secs_f64() * 1e3, role: Some(role), rerun });
    });
}

/// The commit its query read at (its statement's last query, as `rows`).
pub fn read_at(version: u64) { with(|_, note| note.version = Some(version)); }

/// A plan it ran (and the plan the planner made, `logical`): its shape always; how far its joins and
/// its tables' filters were from what was expected when it took `PONDRA_LEARN_MS` or more; the plan
/// itself, each operator's rows beside the rows it expected, when it is slow by now or that was ten
/// times off. And its cost (`cost`, read here: the plan itself is not kept, since the state its operators
/// hold, a join's built tables among it, would stay reserved until the writer wrote the row), with `peak`:
/// the most its statement's reservations held at once (`query::peak_pool`), read after the run.
pub fn planned(logical: &datafusion::logical_expr::LogicalPlan, plan: &Arc<dyn ExecutionPlan>, peak: usize) {
    with(|start, note| {
        note.plan_id = Some(plan_id(plan));
        let took = start.elapsed();
        note.misestimate = (took >= learn()).then(|| misestimate(plan)).flatten();
        note.learned = match took >= learn() {
            true => crate::learned::found(logical, plan),
            false => vec![],
        };
        crate::learned::note(&note.learned); // (the planner knows them here at once)
        if took >= slow() || note.misestimate.is_some_and(|m| m >= 10.0) {
            let text = datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan.as_ref()).set_show_statistics(true).indent(true).to_string();
            note.plan = Some(cut(crate::explain::expected(&text), 64 << 10));
        }
        let (cpu, bytes) = cost(plan);
        note.queries += 1;
        note.cost = match note.queries {
            1 => (cpu, bytes),
            _ => (note.cost.0.zip(cpu).map(|(a, b)| a + b), note.cost.1.zip(bytes).map(|(a, b)| a + b)),
        };
        note.peak_memory = match note.queries {
            1 => Some(peak as i64),
            _ => None, // (queries one after another each have a peak of their own: no one peak for the statement)
        };
    });
}

/// The columns a query names (`columns`), each with the table or view it is of: read off its plan as SQL made it, before
/// any rule moved a filter or a column, where a column still has the name its query gave its relation (the relation's own,
/// or its alias). `SELECT *` names every column its asker may read (`query::told_of`); `count(*)` none. A statement's
/// queries add theirs up: a read's (planned here, or as its share of a read spread over the nodes is planned here), and a
/// write's source query's (an INSERT's rows, a MERGE's source, a CREATE TABLE … AS's query, a staged INSERT's), each planned
/// by the node the statement asked, through the one call that plans a statement's own query (`engine::sql_from`, 12-11 audit L9).
/// Worked out only within a statement's note, and outside its lock (12-10 audit L7).
pub fn named_columns(logical: &datafusion::logical_expr::LogicalPlan) {
    if NOTE.try_with(|_| ()).is_err() {
        return;
    }
    let named = columns_of(logical);
    with(|_, note| Arc::make_mut(note.columns.get_or_insert_with(Default::default)).extend(named));
}

/// The same for a read whose plan was kept (`kept_plans`), with the columns it names.
pub(crate) fn named(columns: &Columns) {
    with(|_, note| match &mut note.columns {
        Some(before) => Arc::make_mut(before).extend(columns.iter().cloned()),
        None => note.columns = Some(columns.clone()),
    });
}

/// The same for a read with no plan (`serve::Point`): the columns it names, and the commit it read at.
pub(crate) fn looked_up(named: &Columns, at: u64) {
    with(|_, note| {
        match &mut note.columns {
            Some(before) => Arc::make_mut(before).extend(named.iter().cloned()),
            None => note.columns = Some(named.clone()), // (a key lookup's, thousands of times a second: no copy)
        }
        note.version = Some(at);
    });
}

pub(crate) fn columns_of(logical: &datafusion::logical_expr::LogicalPlan) -> std::collections::BTreeSet<(String, String)> {
    use datafusion::logical_expr::{Expr, LogicalPlan};
    use std::collections::HashMap;
    /// A table or view, its columns, and itself where its asker reads it in part (`query::in_part`).
    type Read = (String, datafusion::arrow::datatypes::SchemaRef, Option<Arc<dyn datafusion::catalog::TableProvider>>);
    // (a relation's name in the query: each table or view it may be, as an alias may be used twice in a query's parts)
    let mut relations: HashMap<datafusion::common::TableReference, Vec<Read>> = HashMap::new();
    let mut named = vec![];
    crate::optimize::any_step(logical, &mut |n| {
        let scan = match n {
            LogicalPlan::TableScan(s) => Some((&s.table_name, s)),
            LogicalPlan::SubqueryAlias(a) => match a.input.as_ref() {
                LogicalPlan::TableScan(s) => Some((&a.alias, s)),
                _ => None,
            },
            _ => None,
        };
        if let Some((by, s)) = scan {
            relations.entry(by.clone()).or_default().push((crate::learned::name(&s.table_name), s.source.schema(), crate::query::in_part(s)));
        }
        crate::optimize::any_expr(n, &mut |e| {
            if let Expr::Column(c) | Expr::OuterReferenceColumn(_, c) = e {
                named.push(c.clone());
            }
            false
        })
    });
    // (each reference once, and each relation's names looked up in a set: a wide table's `SELECT *` names every column)
    let named: std::collections::HashSet<datafusion::common::Column> = named.into_iter().collect();
    let has: HashMap<&datafusion::common::TableReference, Vec<(&Read, std::collections::HashSet<&str>)>> = relations.iter()
        .map(|(by, of)| (by, of.iter().map(|read| (read, read.1.fields().iter().map(|f| f.name().as_str()).collect())).collect()))
        .collect();
    named.into_iter().filter_map(|c| Some((has.get(c.relation.as_ref()?)?, c.name))).flat_map(|(of, column)| {
        // (what its asker may not read is looked for in their text only here, of the columns a plan names)
        let told = |read: &Read| read.2.as_ref().is_none_or(|table| crate::query::told_of(table, &column));
        of.iter().filter(|(read, names)| names.contains(column.as_str()) && told(read)).map(|(read, _)| (read.0.clone(), column.clone())).collect::<Vec<_>>()
    }).collect()
}

/// What a plan's operators measured, in one walk: their compute time in ms (`elapsed_compute`, summed over
/// every operator and partition), and the bytes its Parquet scans read (`bytes_scanned`). Hot columns and
/// the log tail are memory, not files, so their scans add no bytes. A scan of files that don't count their
/// bytes (CSV, JSON, Arrow, Avro) leaves the bytes unknown (None), not a part. Nothing measured (no operator
/// has metrics: a plan that never ran) is (None, None).
pub(crate) fn cost(plan: &Arc<dyn ExecutionPlan>) -> (Option<i64>, Option<i64>) {
    let (mut nanos, mut bytes, mut measured, mut counted) = (0usize, 0usize, false, true);
    let mut todo = vec![plan.clone()];
    while let Some(p) = todo.pop() {
        todo.extend(p.children().into_iter().cloned());
        if let Some(scan) = p.downcast_ref::<DataSourceExec>() {
            if let Some(files) = scan.data_source().downcast_ref::<FileScanConfig>() {
                counted &= files.file_source().file_type() == "parquet";
            }
        }
        let Some(m) = p.metrics() else { continue };
        measured = true;
        nanos += m.elapsed_compute().unwrap_or(0);
        bytes += m.sum_by_name("bytes_scanned").map_or(0, |v| v.as_usize());
    }
    if !measured {
        return (None, None);
    }
    (Some((nanos / 1_000_000) as i64), counted.then_some(bytes as i64))
}

/// The worst ratio between a join's expected and actual rows, where either is 1,000 or more: where a
/// join order or a build side went by a wrong guess. Joins only: a scan's rows also drop by the
/// filters a join or a top-N hands it as it runs (dynamic filters), which is no misestimate.
fn misestimate(plan: &Arc<dyn ExecutionPlan>) -> Option<f64> {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    let (mut worst, mut todo) = (None::<f64>, vec![plan.clone()]);
    while let Some(p) = todo.pop() {
        todo.extend(p.children().into_iter().cloned());
        if !p.name().contains("Join") {
            continue;
        }
        let (Some(actual), Ok(s)) = (p.metrics().and_then(|m| m.output_rows()), StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new())) else { continue };
        let Some(&expected) = s.num_rows.get_value() else { continue };
        let (most, least) = (actual.max(expected), actual.min(expected));
        if most >= 1000 {
            let off = most as f64 / least.max(1) as f64;
            worst = Some(worst.map_or(off, |w| w.max(off)));
        }
    }
    worst.map(|w| (w * 10.0).round() / 10.0)
}

/// A plan's shape, as a short hash: its operators in their places and the columns each table's read
/// gives, so a join order or a build side changed is another plan, while its literals, its files and
/// how a table is read (from files, the hot columns or the log tail, split or gathered: invariant 34)
/// are not. A part of the plan that only reads (leaves, round-robin splits, unions, projections,
/// filters, gathers) is one `Scan` of the columns it gives.
fn plan_id(plan: &Arc<dyn ExecutionPlan>) -> String {
    use datafusion::physical_plan::{repartition::RepartitionExec, Partitioning};
    fn reads(p: &Arc<dyn ExecutionPlan>) -> bool {
        let passes = match p.downcast_ref::<RepartitionExec>() {
            Some(r) => !matches!(r.partitioning(), Partitioning::Hash(..)),
            None => matches!(p.name(), "FilterExec" | "ProjectionExec" | "UnionExec" | "CoalesceBatchesExec" | "CoalescePartitionsExec" | "SlicesExec" | "CooperativeExec"),
        };
        p.children().is_empty() || passes && p.children().into_iter().all(reads)
    }
    fn shape(p: &Arc<dyn ExecutionPlan>, out: &mut String) {
        if reads(p) {
            out.push_str("Scan(");
            p.schema().fields().iter().for_each(|f| out.extend([f.name().as_str(), ","]));
            return out.push(')');
        }
        if matches!(p.name(), "CoalescePartitionsExec" | "SortPreservingMergeExec") {
            return p.children().into_iter().for_each(|k| shape(k, out));
        }
        out.push_str(p.name());
        out.push('(');
        p.children().into_iter().for_each(|k| {
            shape(k, out);
            out.push(';');
        });
        out.push(')');
    }
    let mut text = String::new();
    shape(plan, &mut text);
    format!("{:016x}", crate::text::fnv(text.as_bytes()))
}

/// A statement's fingerprint and its shape. The fingerprint is the statement as the same statement asked again: its literals
/// `?` (a list of them one `?`), its words lower-cased, its comments and spacing left out; a short hash of that. One query's
/// runs, whatever values they were asked with (Postgres's queryid, Snowflake's query hash). The shape is the fingerprint's
/// words before hashing with its strings kept as written (a string can name a relation: `FROM 'a.parquet'` reads that
/// file) and each number `?` (a number names none): statements of one shape differ only in their numbers.
fn prints(sql: &str) -> Option<(String, String)> {
    use datafusion::sql::sqlparser::tokenizer::Token;
    let tokens = crate::text::tokens(sql)?;
    let (mut words, mut shape): (Vec<String>, Vec<String>) = (vec![], vec![]);
    for t in tokens.solid_refs() {
        let (word, written) = match t {
            Token::Number(..) => ("?".to_string(), None),
            Token::SingleQuotedString(_) | Token::NationalStringLiteral(_) | Token::EscapedStringLiteral(_) | Token::HexStringLiteral(_) | Token::DollarQuotedString(_) | Token::SingleQuotedByteStringLiteral(_) | Token::DoubleQuotedByteStringLiteral(_) => ("?".to_string(), Some(t.to_string())),
            Token::Word(w) if w.quote_style.is_none() => (w.value.to_lowercase(), None),
            t => (t.to_string(), None),
        };
        shape.push(written.unwrap_or_else(|| word.clone()));
        if word == "?" && words.len() >= 2 && words[words.len() - 1] == "," && words[words.len() - 2] == "?" {
            words.pop(); // (`IN (1, 2, 3)` and `IN (1, 2)` are one query)
            continue;
        }
        words.push(word);
    }
    Some((format!("{:016x}", crate::text::fnv(words.join(" ").as_bytes())), shape.join(" ")))
}

fn learn() -> Duration {
    static L: OnceLock<Duration> = OnceLock::new();
    *L.get_or_init(|| Duration::from_millis(crate::env::value("PONDRA_LEARN_MS")))
}

fn slow() -> Duration {
    static S: OnceLock<Duration> = OnceLock::new();
    *S.get_or_init(|| Duration::from_millis(crate::env::value("PONDRA_SLOW_MS")))
}

pub(crate) fn on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| crate::env::get("PONDRA_HISTORY").map_or(true, |v| !v.eq_ignore_ascii_case("off")))
}

fn rate() -> u64 {
    static R: OnceLock<u64> = OnceLock::new();
    *R.get_or_init(|| crate::env::value("PONDRA_HISTORY_RATE"))
}

/// `text` at most `max` bytes, cut at a character's end.
pub fn cut(mut text: String, max: usize) -> String {
    if text.len() > max {
        let mut at = max;
        while !text.is_char_boundary(at) {
            at -= 1;
        }
        text.truncate(at);
        text.push('…');
    }
    text
}

/// One statement, ended.
struct Line {
    at: u64,
    id: String,
    user: String,
    door: &'static str,
    from: Option<String>,
    session: Option<String>,
    class: &'static str,
    statement: String,
    sql: String, // (as sent: its fingerprint and the tables it reads are worked out by the writer, off its path)
    outcome: &'static str,
    error: Option<String>,
    ms: i64,
    note: Note,
}

/// A statement a door ran has ended (`audit::statement`): its row, and a line in the node's log
/// when it was slow. A joined page keeps no rows: its statement goes to its node (`page_records::add`), which
/// keeps the row with the sign-in's name (`page_ended`).
pub fn ended(app: &App, by: Option<&crate::auth::Principal>, class: &'static str, sql: &str, outcome: &'static str, error: Option<String>, took: Duration, note: Note) {
    if !app.members.keeps_records() {
        return crate::page_records::add(&app.lake, sql, outcome, error, took);
    }
    record(app, by, class, sql, outcome, error, took, note, false)
}

/// A joined page's statement, as its node keeps it (`page_records::record`, under the sign-in's name): the row `ended`
/// keeps, with no line in the node's log for a slow one, and counted against the rate limit whatever its outcome.
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the node's half: `peers::records`)
pub(crate) fn page_ended(app: &App, by: &crate::auth::Principal, class: &'static str, sql: &str, outcome: &'static str, error: Option<String>, took: Duration) {
    record(app, Some(by), class, sql, outcome, error, took, Note::default(), true)
}

/// A row, as `by` did it (none: the node).
#[allow(clippy::too_many_arguments)]
fn record(app: &App, by: Option<&crate::auth::Principal>, class: &'static str, sql: &str, outcome: &'static str, error: Option<String>, took: Duration, mut note: Note, page: bool) {
    if !on() || app.log.is_none() || !app.members.keeps_records() {
        return; // (a read-only node writes nothing)
    }
    let Ok(history) = app.lake.state::<History>() else { return };
    let slow = took >= slow();
    if (page || !slow && outcome == "ok" && note.learned.is_empty()) && history.skipped() {
        return; // (counted: nothing else to do, on the path of every statement)
    }
    let (user, door, from) = by.map_or((String::new(), "node", None), |p| (p.name.clone(), p.door, p.from.map(|a| a.to_string())));
    let statement = crate::audit::redacted(sql, class);
    if slow && !page {
        // (a library's host or a `pondra sql` guest doesn't print it: `Lifecycle::say`. It is in pondra.history)
        app.lake.node.life.say(&format!("slow statement: {} ms, {user} by {door}{}: {}", took.as_millis(), note.nodes.map(|n| format!(" on {n} nodes")).unwrap_or_default(), cut(statement.replace('\n', " "), 300)));
    }
    let id = note.id.take().unwrap_or_else(crate::runs::new_id); // (the one its rows name, when it wrote any: `statement_id`)
    let line = Line { at: crate::log::now_ms(), id, user, door, from, session: crate::temp::current(), class, statement, sql: sql.to_string(), outcome, error, ms: took.as_millis() as i64, note };
    let tx = history.writer.get_or_init(|| writer(app, TABLE, crate::ddl::Ddl::HistoryLog, Duration::from_secs(1), batch));
    let _ = tx.send(line);
}

/// What a lake's history keeps (its state, `lake_state.rs`): the writer its rows go to, made with its first row; this
/// second's count, past which a statement is counted and not written (`PONDRA_HISTORY_RATE`); and the relations of the
/// statements' shapes it saw (`relations_by`).
pub struct History {
    writer: OnceLock<tokio::sync::mpsc::UnboundedSender<Line>>,
    second: Mutex<(u64, u64, u64)>, // (the second, rows written in it, statements skipped in it)
    seen: Mutex<lru::LruCache<String, Option<Vec<String>>>>,
}

impl crate::lake_state::LakeState for History {
    const NAME: &'static str = "history";
    const ABOUT: &'static str = "the writer of its pondra.history rows, this second's count of them, and the relations its statements' shapes name";

    fn make() -> Self {
        History { writer: OnceLock::new(), second: Mutex::new((0, 0, 0)), seen: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(1024).expect("non-zero"))) }
    }
}

impl History {
    /// Past this second's rate: this statement is counted, not written. The first statement of a
    /// second after one that skipped some writes a row saying how many.
    fn skipped(&self) -> bool {
        let now = crate::log::now_ms() / 1000;
        let mut s = self.second.lock().unwrap_or_else(|e| e.into_inner());
        if s.0 != now {
            let skipped = std::mem::replace(&mut *s, (now, 0, 0)).2;
            if let Some(tx) = self.writer.get().filter(|_| skipped > 0) {
                let statement = format!("({skipped} more statements that second, not written: PONDRA_HISTORY_RATE)");
                let _ = tx.send(Line { at: crate::log::now_ms(), id: crate::runs::new_id(), user: String::new(), door: "node", from: None, session: None, class: "skipped", statement, sql: String::new(), outcome: "ok", error: None, ms: 0, note: Note { rows: Some(skipped), ..Default::default() } });
            }
        }
        let full = s.1 >= rate();
        match full {
            true => s.2 += 1,
            false => s.1 += 1,
        }
        full
    }

    /// `relations`, kept by the statement's shape (`prints`): statements of one shape name the same relations (a shape
    /// keeps every name and every string as written), so a statement run again with other numbers isn't parsed again.
    /// Without a shape, or with a long one, parsed.
    fn relations_by(&self, shape: Option<&str>, sql: &str) -> Option<Vec<String>> {
        let Some(shape) = shape.filter(|s| s.len() <= 4096) else { return relations(sql) }; // (1,024 kept shapes: at most 4 MB)
        if let Some(r) = self.seen.lock().unwrap_or_else(|e| e.into_inner()).get(shape) {
            return r.clone();
        }
        let r = relations(sql);
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).put(shape.to_string(), r.clone());
        r
    }
}

/// The history's columns. The cost of a read: `cpu_ms` is its operators' compute time, and `bytes_read` the bytes
/// read from files (its Parquet scans; rows still in the log and hot columns held in memory count none). `peak_memory`
/// is the most its statement's own memory pool held at once, in bytes. `object_reads`, `object_lists`, `object_writes` and
/// `object_deletes` are the bucket requests it made on this node (`requests.rs`), and `memory_bytes`, `ssd_bytes` and
/// `bucket_bytes` the bytes of the lake's files it read, by where they came from: not its commit's log flush, which is the
/// node's (a group commit is many statements'), and none for a read spread over the nodes, whose members' are their own.
/// `columns` are the columns its queries named, each as `table.column` (`named_columns`): a read's, a spread read's and a
/// write's source query's (an INSERT's, a MERGE's, a CREATE TABLE … AS's); none for a statement that plans no query.
/// `read_ids` and `write_ids` are the lasting ids (`store::ObjectId`) of what `reads` and `writes` name, place by place: the
/// id its read found (`resolved`), else the one its entry has when the row is written (a second or so later: an object renamed
/// or replaced in between gives the id it has then, `ids`); null where the name is no object here (a table function's,
/// another lake's, one dropped).
fn columns() -> Vec<(String, String)> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    let ts = crate::answer::type_name(&DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())));
    let text = |n: &str| (n.to_string(), "Utf8".to_string());
    let int = |n: &str| (n.to_string(), "Int64".to_string());
    // (stored columns only grow, at the end: a lake's history made before keeps its rows, `create_log`)
    vec![("at".into(), ts), text("id"), text("user"), text("door"), text("from"), text("node"), text("session"), text("class"), text("statement"), text("outcome"), text("error"), int("ms"), int("rows"), int("nodes"), text("plan"), text("trace"),
         text("fingerprint"), text("plan_id"), int("version"), ("reads".into(), "Utf8[]".into()), ("misestimate".into(), "Float64".into()), ("writes".into(), "Utf8[]".into()), text("learned"),
         int("cpu_ms"), int("bytes_read"), int("peak_memory"), int("object_reads"), int("object_lists"), int("object_writes"), int("object_deletes"),
         int("memory_bytes"), int("ssd_bytes"), int("bucket_bytes"), ("columns".into(), "Utf8[]".into()), ("read_ids".into(), "Utf8[]".into()), ("write_ids".into(), "Utf8[]".into())]
}

/// Leader: the table, made the first time a node has a row for it (`Ddl::HistoryLog`), or given
/// the columns added since its lake's history was made.
pub async fn create_log(lake: &Lake) -> Result<serde_json::Value> {
    match lake.cat.get::<TableMeta>(&table_key(TABLE)).await? {
        None => {
            let days: u64 = crate::env::value("PONDRA_HISTORY_DAYS");
            let mut meta = TableMeta::with_columns(columns());
            (meta.ttl, meta.tiered) = (Some(("at".into(), days * 86400)), lake.visible());
            lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
        }
        Some(mut meta) => {
            if grown(&mut meta, &columns()) {
                lake.cat.commit(vec![(table_key(TABLE), json(&meta))], &[]).await?;
            }
        }
    }
    Ok(serde_json::json!({"table": "pondra.history"}))
}

/// A log table's entry given the columns its build adds, at the end (stored columns only grow): whether it was. One whose
/// columns aren't a start of these (another build's) is left as it is. (`pondra.history`'s and the run log's.)
pub(crate) fn grown(meta: &mut TableMeta, columns: &[(String, String)]) -> bool {
    let n = meta.columns().len();
    let grows = n < columns.len() && columns.starts_with(&meta.to_columns());
    if grows {
        meta.append_columns(columns[n..].to_vec());
    }
    grows
}

/// The note whose cost columns are kept: a read that ran here. A write, a DDL, a CALL or a DO has none (their
/// work is more than the plan a read ran, and only a read's plan is measured here), and a read spread over the
/// nodes has none too, since the other nodes' parts come back as rows, not as metrics.
fn costed(l: &Line) -> Option<&Note> { (l.class == "read" && l.note.nodes.is_none()).then_some(&l.note) }

fn batch<'a>(app: &'a App, lines: &'a [Line]) -> futures::future::BoxFuture<'a, Result<RecordBatch>> { Box::pin(batch_body(app, lines)) }

async fn batch_body(app: &App, lines: &[Line]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&Line) -> Option<String>| Arc::new(lines.iter().map(f).collect::<StringArray>()) as ArrayRef;
    let int = |f: &dyn Fn(&Line) -> Option<i64>| Arc::new(lines.iter().map(f).collect::<Int64Array>()) as ArrayRef;
    let node = app.members.me().to_string();
    let history = app.lake.state::<History>().ok();
    let (prints, looks): (Vec<Option<(String, String)>>, Vec<(Option<Vec<String>>, Wrote)>) = lines.iter().map(|l| looked(l, history.as_deref())).unzip();
    let arrays = vec![
        Arc::new(lines.iter().map(|l| Some(l.at as i64 * 1000)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")) as ArrayRef,
        text(&|l| Some(l.id.clone())),
        text(&|l| Some(l.user.clone())),
        text(&|l| Some(l.door.to_string())),
        text(&|l| l.from.clone()),
        text(&|_| Some(node.clone())),
        text(&|l| l.session.clone()),
        text(&|l| Some(l.class.to_string())),
        text(&|l| Some(l.statement.clone())),
        text(&|l| Some(l.outcome.to_string())),
        text(&|l| l.error.clone()),
        int(&|l| Some(l.ms)),
        int(&|l| l.note.rows.map(|r| r as i64)),
        int(&|l| l.note.nodes.map(|n| n as i64)),
        text(&|l| l.note.plan.clone()),
        text(&|l| (!l.note.trace.is_empty()).then(|| serde_json::to_string(&l.note.trace).unwrap_or_default())),
        Arc::new(prints.iter().map(|p| p.as_ref().map(|(print, _)| print.as_str())).collect::<StringArray>()) as ArrayRef,
        text(&|l| l.note.plan_id.clone()),
        int(&|l| l.note.version.map(|v| v as i64)),
    ];
    let (touched, names) = touched(app, &looks);
    let [reads, writes] = touched;
    let [read_ids, write_ids] = ids(&app.lake, lines, &names).await;
    let local = |n: &String| crate::ddl::local(&app.lake, n).unwrap_or_else(|| n.clone());
    let learned = text(&|l| (!l.note.learned.is_empty()).then(|| {
        let facts: Vec<_> = l.note.learned.iter().map(|f| crate::learned::Fact { object: local(&f.object), ..f.clone() }).collect();
        serde_json::to_string(&facts).unwrap_or_default()
    }));
    let misestimate = Arc::new(lines.iter().map(|l| l.note.misestimate).collect::<Float64Array>()) as ArrayRef;
    let costs: Vec<(Option<i64>, Option<i64>)> = lines.iter().map(|l| costed(l).map_or((None, None), |n| n.cost)).collect();
    let cpu_ms = Arc::new(costs.iter().map(|c| c.0).collect::<Int64Array>()) as ArrayRef;
    let bytes_read = Arc::new(costs.iter().map(|c| c.1).collect::<Int64Array>()) as ArrayRef;
    let peak_memory = int(&|l| costed(l).and_then(|n| n.peak_memory));
    let requests = |kind: fn(&crate::requests::Counts) -> u64| int(&|l| l.note.requests.filter(|_| l.note.nodes.is_none()).map(|c| kind(&c) as i64));
    let objects = vec![requests(|c| c.reads), requests(|c| c.lists), requests(|c| c.writes), requests(|c| c.deletes), requests(|c| c.memory), requests(|c| c.ssd), requests(|c| c.bucket)];
    let mut read = ListBuilder::new(StringBuilder::new());
    for l in lines {
        match &l.note.columns {
            Some(named) => {
                named.iter().for_each(|(table, column)| read.values().append_value(format!("{}.{column}", local(table))));
                read.append(true);
            }
            None => read.append(false),
        }
    }
    let arrays = [arrays, vec![reads, misestimate, writes, learned, cpu_ms, bytes_read, peak_memory], objects, vec![Arc::new(read.finish()) as ArrayRef, read_ids, write_ids]].concat();
    Ok(RecordBatch::try_new(crate::answer::schema(&columns())?, arrays)?)
}

/// A line's fingerprint and shape (`prints`), the relations it names and what it wrote (`touched`), looked at as one statement
/// (`context::sync_scope`): its text is tokenized once, for its fingerprint and for its parse (`parsed`), where each tokenized
/// it again (a 124 KB upsert's two tokenizes here were a twentieth of its work, 12-15). The door's parse of a write gives
/// what it wrote (`parsed`), else it is parsed here.
fn looked(l: &Line, history: Option<&History>) -> (Option<(String, String)>, (Option<Vec<String>>, Wrote)) {
    crate::context::sync_scope(|| {
        let print = (l.class != "skipped").then(|| prints(&l.sql)).flatten();
        let wrote = match matches!(l.class, "write" | "ddl") {
            true => l.note.wrote.clone().unwrap_or_else(|| Wrote::of(crate::write::parse(&l.sql).as_ref())),
            false => Wrote::default(),
        };
        let shape = print.as_ref().map(|(_, shape)| shape.as_str());
        let names = crate::text::control(&l.sql).is_none().then(|| match history { // (BEGIN, COMMIT and the like name none: no parse)
            _ if wrote.pure && only_rows(&l.sql) => Some(vec![]),
            Some(h) => h.relations_by(shape, &l.sql),
            None => relations(&l.sql),
        });
        (print, (names.flatten(), wrote))
    })
}

/// Whether an INSERT reads no relation, by its text alone: one statement of `VALUES`, with none of the words that a query of
/// a table has. A long one's rows are then not parsed again to find that they name none.
fn only_rows(sql: &str) -> bool {
    let sql = sql.trim_end().trim_end_matches(';');
    let has = |words: &[&str]| crate::text::has_word_ci(sql, words);
    sql.trim_start().get(..6).is_some_and(|w| w.eq_ignore_ascii_case("insert"))
        && ![";", "|>"].iter().any(|c| sql.contains(c))
        && has(&["values"])
        && !has(&["select", "from", "join", "table", "with", "pivot", "unpivot", "describe", "summarize"])
}

/// The tables and views each statement read, and the tables it changed, as this lake names them
/// (another lake's as `lake.schema.t`): every relation it names but an INSERT's or a CREATE TABLE …
/// AS's own; and the tables it writes, changes or drops (`looked`).
fn touched(app: &App, looked: &[(Option<Vec<String>>, Wrote)]) -> ([ArrayRef; 2], Vec<Named>) {
    let (mut reads, mut writes) = (ListBuilder::new(StringBuilder::new()), ListBuilder::new(StringBuilder::new()));
    let mut named = Vec::with_capacity(looked.len());
    let local = |n: &String| crate::ddl::local(&app.lake, n).unwrap_or_else(|| n.clone());
    for (names, w) in looked {
        let wrote: Vec<String> = w.tables.iter().map(local).collect();
        match names {
            Some(names) => {
                let read: Vec<String> = names.iter().map(local).filter(|n| !(w.pure && wrote.contains(n))).collect();
                read.iter().for_each(|n| reads.values().append_value(n));
                reads.append(true);
                named.push((Some(read), wrote.clone()));
            }
            None => {
                reads.append(false);
                named.push((None, wrote.clone()));
            }
        }
        wrote.iter().for_each(|t| writes.values().append_value(t));
        writes.append(!wrote.is_empty());
    }
    ([Arc::new(reads.finish()), Arc::new(writes.finish())], named)
}

/// What a row's `reads` and `writes` name (`touched`): the relations it read, if it says, and the tables it wrote.
type Named = (Option<Vec<String>>, Vec<String>);

/// `read_ids` and `write_ids`: the lasting id of each name `touched` gave, the one its statement's read found (`resolved`),
/// else the one the catalog has for it now, looked up once a batch (none where the lookup fails).
async fn ids(lake: &Lake, lines: &[Line], named: &[Named]) -> [ArrayRef; 2] {
    let mut now = std::collections::HashMap::<&str, Option<String>>::new();
    for (l, (read, wrote)) in lines.iter().zip(named) {
        for n in read.iter().flatten().chain(wrote) {
            if !l.note.ids.contains_key(n) && !now.contains_key(n.as_str()) {
                // (a lookup that fails gives no id: the id is a column beside the names, and the rows go in all the same)
                now.insert(n.as_str(), id_now(lake, n).await.ok().flatten());
            }
        }
    }
    let id = |l: &Line, n: &str| l.note.ids.get(n).cloned().or_else(|| now.get(n).cloned().flatten());
    let (mut reads, mut writes) = (ListBuilder::new(StringBuilder::new()), ListBuilder::new(StringBuilder::new()));
    for (l, (read, wrote)) in lines.iter().zip(named) {
        match read {
            Some(read) => {
                read.iter().for_each(|n| reads.values().append_option(id(l, n)));
                reads.append(true);
            }
            None => reads.append(false),
        }
        wrote.iter().for_each(|t| writes.values().append_option(id(l, t)));
        writes.append(!wrote.is_empty());
    }
    [Arc::new(reads.finish()), Arc::new(writes.finish())]
}

/// The lasting id the relation `name` (as `touched` names it) has in this lake's catalog now: a table's (a materialized
/// view's is its table's), a view's or a table function's; None for another lake's name or one this lake has none of.
pub(crate) async fn id_now(lake: &Lake, name: &str) -> Result<Option<String>> {
    let Some(local) = crate::ddl::local(lake, name) else { return Ok(None) };
    for prefix in ["t/", "q/", "r/"] {
        if let Some(raw) = lake.cat.get_raw(&format!("{prefix}{local}")).await? {
            return Ok(crate::store::carried_id(&raw).map(str::to_string));
        }
    }
    Ok(None)
}

/// Every relation one statement names (`spmd::relations`), none for a query that names none: the relations it has, if any.
fn relations(sql: &str) -> Option<Vec<String>> { crate::spmd::relations(sql).filter(|t| !t.is_empty()) }

/// A node's writer for a table of its own (the history, the audit log): what came in `every`,
/// appended exactly once (one producer, a seq a batch), the table made the first time.
pub fn writer<L: Send + Sync + 'static>(app: &App, table: &'static str, make: crate::ddl::Ddl, every: Duration, batch: for<'a> fn(&'a App, &'a [L]) -> futures::future::BoxFuture<'a, Result<RecordBatch>>) -> tokio::sync::mpsc::UnboundedSender<L> {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<L>();
    let app = app.clone();
    keep(&app.lake.clone(), async move {
        let producer = format!("{}-{}", table.trim_start_matches("pondra$"), crate::runs::new_id());
        let (mut seq, mut made) = (0, false);
        while let Some(first) = next(&app.lake, &mut rx).await {
            if !ending(&app.lake) {
                tokio::select! {
                    _ = tokio::time::sleep(every) => {}
                    _ = stopping(&app.lake) => {} // (a node stopping writes what it has at once: a close waited out the second)
                }
            }
            let mut lines = vec![first];
            while let Ok(l) = rx.try_recv() {
                lines.push(l);
            }
            if crate::backup::frozen(&app.lake) {
                continue; // (a backup keeps no history or audit of its own reads: ADR-070)
            }
            seq += 1;
            for attempt in 0.. {
                let append = async {
                    let app = through(&app);
                    let rows = batch(&app, &lines).await?;
                    if !made && app.lake.cat.get::<TableMeta>(&table_key(table)).await?.is_none_or(|m| m.columns().len() < rows.num_columns()) {
                        crate::write::on_node_as(&app, crate::write::Stmt::Ddl(vec![make.clone()]), None, false, &crate::auth::Principal::node()).await?; // (made, or given the columns this build adds)
                    }
                    made = true;
                    app.log()?.append(table.into(), crate::log::Src { producer: producer.clone(), seq, prev: None, door: false, for_table: None, by: None, keys: None }, rows).await
                };
                match append.await {
                    Ok(_) => break,
                    Err(e) if attempt >= 30 => {
                        eprintln!("{table} lost {} rows: {e:#}", lines.len());
                        break;
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
                }
            }
        }
    });
    tx
}

/// A lake's log writers (its state, `lake_state.rs`: the history, the audit log, the run log): each one's task,
/// how near its node's stop is (`Ending`), and the node beside it that serves in its place, if one does (`hand`). A
/// writer holds its lake until it ends: its node's stop ends it, or a stop with no drain aborts it (its node's list,
/// `Tasks::abort_all`).
pub struct Writers {
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    ending: tokio::sync::watch::Sender<Ending>,
    heir: std::sync::OnceLock<App>,
}

/// How near a node's stop is, to its log writers. `Soon`: they write each line as it comes, without waiting for more
/// (`hurry_writers`). `Now`: they write what they were sent, and end (`end_writers`).
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Ending { No, Soon, Now }

impl crate::lake_state::LakeState for Writers {
    const NAME: &'static str = "log_writers";
    const ABOUT: &'static str = "the tasks that write its node's own tables (pondra.history, the audit log, the run log), and whether its node is stopping";

    fn make() -> Self { Writers { tasks: Mutex::new(Vec::new()), ending: tokio::sync::watch::channel(Ending::No).0, heir: Default::default() } }
}

/// Starts one of `lake`'s log writers, kept for `end_writers`: the node's own work, whoever's lines
/// it writes.
pub(crate) fn keep(lake: &Lake, run: impl std::future::Future<Output = ()> + Send + 'static) {
    kept(lake, lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, run));
}

/// `keep`'s part that isn't its task's: one copy for every writer.
fn kept(lake: &Lake, task: tokio::task::JoinHandle<()>) {
    if let Ok(w) = lake.state::<Writers>() {
        w.tasks.lock().unwrap_or_else(|e| e.into_inner()).push(task);
    }
}

/// The node beside `old`'s serves in its place now, as `to` (ADR-077 part 2): what `old`'s log writers still hold, and what
/// its last statements send them, goes through `to`'s log. `old`'s own went to a leader that is gone: a statement that
/// ended between two leaders was in no history and no audit log.
pub(crate) fn hand(old: &Lake, to: &App) {
    if let Ok(w) = old.state::<Writers>() {
        let _ = w.heir.set(to.clone());
    }
}

/// The app one of `app`'s log writers appends through: its own, or the one that took its place (`hand`), or that one's.
pub(crate) fn through(app: &App) -> App {
    let heir = app.lake.state::<Writers>().ok().and_then(|w| w.heir.get().cloned());
    heir.map_or_else(|| app.clone(), |heir| through(&heir))
}

/// A log writer's next line: None once its node is stopping and every line sent before is taken.
pub(crate) async fn next<L>(lake: &Lake, rx: &mut tokio::sync::mpsc::UnboundedReceiver<L>) -> Option<L> {
    let mut ending = watching(lake);
    // (a node that starts late gives no line before a file of its own is in the log, or it leads the lake: a read's line waits for
    // the first write or the claim, and is let go when the node stops first, as `pondra sql`'s read leaves none: ADR-105)
    if let Some(late) = lake.cat.late() {
        tokio::select! {
            _ = late.wrote() => {}
            _ = nearer(&mut ending, Ending::Now) => {
                rx.close();
                return None;
            }
        }
    }
    tokio::select! {
        biased;
        line = rx.recv() => return line,
        _ = nearer(&mut ending, Ending::Now) => {}
    }
    rx.close(); // (what was sent before stays to be taken; nothing more comes)
    rx.recv().await
}

/// Is `lake`'s node stopping, now or soon (a log writer writes what it has at once, without waiting for more)?
pub(crate) fn ending(lake: &Lake) -> bool {
    lake.state::<Writers>().is_ok_and(|w| *w.ending.borrow() >= Ending::Soon)
}

/// Waits until `lake`'s node is stopping (`ending`).
async fn stopping(lake: &Lake) {
    nearer(&mut watching(lake), Ending::Soon).await
}

/// What says when `lake`'s node is stopping: a writer waits on it holding no more of its lake than it did.
fn watching(lake: &Lake) -> Option<tokio::sync::watch::Receiver<Ending>> {
    lake.state::<Writers>().ok().map(|w| w.ending.subscribe())
}

/// Waits until its node's stop is as near as `by`: never, with nothing to say it.
async fn nearer(ending: &mut Option<tokio::sync::watch::Receiver<Ending>>, by: Ending) {
    match ending {
        Some(e) => drop(e.wait_for(|e| *e >= by).await), // (its guard isn't Send: dropped here)
        None => std::future::pending().await,
    }
}

/// `lake`'s node stops soon: from here its log writers write each line as it comes, so their commit runs beside the node's
/// last work (`Node::finish`) and not after it. More lines may come until `end_writers`.
pub(crate) fn hurry_writers(lake: &Lake) {
    if let Ok(w) = lake.state::<Writers>() {
        w.ending.send_replace(Ending::Soon);
    }
}

/// Writes what `lake`'s log writers were sent, then ends them: `Node::stop`, while the node still
/// leads, since their rows go through the log, and `Node::retire`, whose rows go through the log of the node beside it
/// (`through`). 5 s at most; what is left then is lost, as at a kill.
pub(crate) async fn end_writers(lake: &Lake) {
    let Ok(w) = lake.state::<Writers>() else { return };
    w.ending.send_replace(Ending::Now);
    let all = std::mem::take(&mut *w.tasks.lock().unwrap_or_else(|e| e.into_inner()));
    drop(w);
    let _ = tokio::time::timeout(Duration::from_secs(5), futures::future::join_all(all)).await;
}

/// `pondra.history` as `scope` may read it (the planning session's, `query::session_reading`): every row for a superuser's,
/// its asker's own for any other (`Scope::asker`: "" is nobody's). A scope made without a principal names no one, and reads
/// none of it: refused, never every row.
pub fn visible(ctx: &datafusion::prelude::SessionContext, table: Arc<dyn datafusion::catalog::TableProvider>, scope: &crate::rights::Scope) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    use datafusion::prelude::{col, lit};
    if scope.superuser() {
        return Ok(table);
    }
    let Some(me) = scope.asker() else { anyhow::bail!("permission denied: pondra.history is read as who signed in, and this statement names no one") };
    Ok(ctx.read_table(table)?.filter(col("user").eq(lit(me)))?.into_view())
}

/// `pondra.history` before its first row: the columns, no rows.
pub fn empty() -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    Ok(Arc::new(datafusion::datasource::MemTable::try_new(crate::query::read_schema(&columns())?, vec![vec![]])?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a row's `writes` name: the tables a statement writes, changes or drops, whatever kind of statement does it, and
    /// none for a view, a grant or a comment; and what is only written isn't read.
    #[test]
    fn a_statements_writes_are_the_tables_it_changes() {
        for (sql, writes, pure) in [
            ("INSERT INTO a VALUES (1)", "a", true),
            ("CREATE TABLE a AS SELECT 1 AS x", "a", true),
            ("UPDATE a SET x = 1", "a", false),
            ("DELETE FROM a", "a", false),
            ("MERGE INTO a USING b ON a.x = b.x WHEN MATCHED THEN DELETE", "a", false),
            ("TRUNCATE a, s.b", "a s.b", true),
            ("COPY INTO a FROM 'f.csv'", "a", true),
            ("ALTER TABLE a ADD COLUMN y TEXT", "a", true),
            ("ALTER TABLE s.a ADD COLUMN y INT NOT NULL DEFAULT 1", "s.a", true),
            ("ALTER TABLE a DROP COLUMN y", "a", true),
            ("ALTER TABLE a RENAME COLUMN x TO y", "a", true),
            ("ALTER TABLE a ALTER COLUMN x TYPE BIGINT", "a", true),
            ("ALTER TABLE a ADD PRIMARY KEY (x)", "a", true),
            ("ALTER TABLE a ADD CONSTRAINT c FOREIGN KEY (x) REFERENCES p (id)", "a", true),
            ("ALTER TABLE a DROP CONSTRAINT c", "a", true),
            ("ALTER TABLE a SET (partition_by = 'x')", "a", true),
            ("ALTER TABLE s.a RENAME TO b", "s.a s.b", true),
            ("ALTER TABLE a SWAP WITH b", "a b", true),
            ("CREATE INDEX i ON a (x)", "a", true),
            ("DROP TABLE a, b", "a b", true),
            ("UNDROP TABLE a", "a", true),
            ("CREATE TABLE a CLONE b", "a", true),
            ("CREATE VIEW v AS SELECT x FROM a", "", false),
            ("DROP VIEW v", "", false),
            ("GRANT SELECT ON a TO u", "", false),
            ("COMMENT ON TABLE a IS 'x'", "", false),
        ] {
            let wrote = Wrote::of(crate::write::parse(sql).as_ref());
            assert_eq!((wrote.tables.join(" ").as_str(), wrote.pure), (writes, pure), "{sql}");
        }
        assert_eq!(relations("CREATE TABLE a CLONE b"), Some(vec!["a".into(), "b".into()]), "a clone's rows are the other table's");
    }

    /// A statement's id is made the first time it is asked for, stays the same for the rest of it, and is the note's, under
    /// which its row is written; outside a statement there is none (W1: what its rows name, `Principal::author`).
    #[tokio::test]
    async fn a_statement_has_one_id_its_rows_and_its_row_share() {
        assert_eq!(statement_id(), None, "no statement here");
        let ((first, again), note) = noted(async { (statement_id(), statement_id()) }).await;
        assert!(first.is_some() && first == again, "{first:?} {again:?}");
        assert_eq!(note.id, first, "its row is written under it (`record`)");
        assert_eq!(noted(async {}).await.1.id, None, "a statement nobody asked made none: its row makes its own");
        assert_eq!(Note::of_statement("x".into(), None).id.as_deref(), Some("x"));
    }
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    /// `pondra.history` and `pondra.audit` answer by whom the planning session's scope is for (M8 piece 3d-3b), never the
    /// task. A scope made without a principal names no one and is no superuser's: both refuse it. A read token's scope is
    /// whole and still no superuser's. Two users with the same grants (one cache key) read their own rows each.
    #[tokio::test]
    async fn history_and_audit_answer_by_whom_the_scope_is_for() -> Result<()> {
        use crate::auth::{Principal, Role};
        use crate::rights::Scope;
        let ctx = datafusion::prelude::SessionContext::new();
        let schema = Arc::new(Schema::new(vec![Field::new("user", DataType::Utf8, false)]));
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["ann", "bob", "bob", "reader", ""]))])?;
        let table: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![rows]])?);
        let read = |scope: Scope| {
            let (ctx, table) = (ctx.clone(), table.clone());
            async move { anyhow::Ok(ctx.read_table(visible(&ctx, table, &scope)?)?.count().await?) }
        };
        let audit = |scope: Scope| crate::audit::check("SELECT * FROM pondra.audit", &scope);
        for no_one in [Scope::everything(), Scope::granted(Default::default())] {
            assert!(read(no_one.clone()).await.is_err(), "a scope made without a principal reads no history");
            assert!(audit(no_one).is_err(), "and no audit");
        }
        let grants = Arc::new(crate::users::Access::default());
        let user = |name: &str| Principal { name: name.into(), scope: Scope::granted(grants.clone()), ..Principal::of(Role::Read) }.asking();
        let (ann, bob) = (user("ann"), user("bob"));
        assert_eq!(ann.scope.key(), bob.scope.key(), "the same grants: one key");
        assert_eq!((read(ann.scope.clone()).await?, read(bob.scope.clone()).await?), (1, 2), "each its own rows");
        assert!(audit(ann.scope).is_err(), "a user reads no audit");
        let reader = Principal::token(Role::Read);
        assert!(reader.scope.whole() && audit(reader.scope.clone()).is_err(), "a read token's scope is whole, and no superuser's");
        assert_eq!(read(reader.scope).await?, 1, "its own rows (its name's)");
        assert_eq!(read(Principal::node().scope).await?, 5, "the node's own: every row");
        assert!(audit(Principal::node().scope)?, "and the audit");
        let raised = Principal { role: Role::Admin, scope: Scope::everything(), ..bob.clone() };
        assert!(audit(raised.scope.clone()).is_err(), "a scope swapped in names no one until its principal asks again");
        assert!(audit(raised.asking().scope)?, "an applier raised to admin (`apply::admin_for`) reads it, as it did");
        Ok(())
    }

    /// The columns a query names, each with its table or view: through aliases (one used twice, in two parts), joins,
    /// filters, groups, orders, subqueries (a correlated one's outer column too) and `*`; `count(*)` names none, and a
    /// derived table's or a CTE's columns are their tables'.
    #[tokio::test]
    async fn a_query_names_its_columns_with_their_tables() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t (k INT, x INT, y INT, z INT)").await?.collect().await?;
        ctx.sql("CREATE SCHEMA s").await?.collect().await?;
        ctx.sql("CREATE TABLE s.u (k INT, v INT, w INT)").await?.collect().await?;
        let named = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let plan = ctx.state().create_logical_plan(sql).await?;
                anyhow::Ok(columns_of(&plan).into_iter().map(|(t, c)| format!("{t}.{c}")).collect::<Vec<_>>())
            }
        };
        assert_eq!(named("SELECT a.x FROM t AS a JOIN s.u ON a.k = u.k WHERE u.v > 1 ORDER BY a.y").await?, ["s.u.k", "s.u.v", "t.k", "t.x", "t.y"]);
        assert_eq!(named("SELECT count(*) FROM t").await?, Vec::<String>::new(), "count(*) names no column");
        assert_eq!(named("SELECT * FROM s.u").await?, ["s.u.k", "s.u.v", "s.u.w"], "* names them all");
        assert_eq!(named("SELECT k, sum(z) FROM t GROUP BY k HAVING max(y) > 0").await?, ["t.k", "t.y", "t.z"]);
        assert_eq!(named("SELECT x FROM t WHERE EXISTS (SELECT 1 FROM s.u WHERE u.k = t.k AND u.w > 0)").await?, ["s.u.k", "s.u.w", "t.k", "t.x"], "a correlated subquery's outer column");
        assert_eq!(named("WITH c AS (SELECT k, x FROM t) SELECT d.x FROM c JOIN (SELECT k FROM s.u) d2 ON c.k = d2.k, (SELECT x FROM t) d").await?, ["s.u.k", "t.k", "t.x"], "a CTE's and a derived table's are their tables'");
        assert_eq!(named("SELECT a.x FROM (SELECT a.x FROM t a) q JOIN (SELECT a.v FROM s.u a) r ON true, t a").await?, ["s.u.v", "t.x"], "an alias used in two parts: each column with the table that has it");
        Ok(())
    }

    #[test]
    fn a_statements_relations_are_kept_by_its_shape() {
        use crate::lake_state::LakeState as _;
        let history = History::make();
        let relations_by = |shape: Option<&str>, sql: &str| history.relations_by(shape, sql);
        let shape = |sql: &str| prints(sql).map(|(_, shape)| shape);
        let fingerprint = |sql: &str| prints(sql).map(|(print, _)| print);
        let (a, b) = ("SELECT * FROM t JOIN s.u ON t.k = u.k WHERE t.v = 1", "select * from T join s.u on t.k = u.k where t.v = 22");
        assert_eq!(shape(a), shape(b), "the same statement but for its numbers");
        assert_eq!(relations_by(shape(a).as_deref(), a), Some(vec!["t".to_string(), "s.u".to_string()]));
        assert_eq!(relations_by(shape(b).as_deref(), b), relations(b), "kept, and the same as parsed");
        assert_eq!(history.seen.lock().unwrap().len(), 1, "one shape, kept once");
        // (a string can name what's read: one fingerprint, two shapes)
        let (f, g) = ("SELECT * FROM 'a.parquet' WHERE v = 1", "SELECT * FROM 'b.parquet' WHERE v = 2");
        assert_eq!(fingerprint(f), fingerprint(g));
        assert_ne!(shape(f), shape(g));
        assert_eq!(relations_by(shape(f).as_deref(), f), relations(f));
        assert_eq!(relations_by(shape(g).as_deref(), g), relations(g));
        assert_ne!(relations(f), relations(g), "{:?}", relations(f));
        let quoted = "SELECT * FROM \"T\" WHERE v = 1";
        assert_ne!(shape(quoted), shape("SELECT * FROM t WHERE v = 1"), "a quoted name is another statement");
        assert_eq!(relations_by(shape(quoted).as_deref(), quoted), Some(vec!["T".to_string()]));
        assert_eq!(relations_by(None, "SELECT 1"), None);
        // (the fingerprint is the one it was: lists of values one `?`, strings `?`)
        assert_eq!(fingerprint("SELECT * FROM t WHERE k IN (1, 2, 3) AND n = 'x'"), fingerprint("select * from t where k in (4, 5) and n = 'y'"));
    }
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;

    #[test]
    fn a_plan_that_never_ran_has_no_cost() {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        assert_eq!(cost(&plan), (None, None));
    }

    /// A query over a Parquet file, run to its end as `App::run_query` runs it: its cost is measured, and its
    /// statement's pool kept the peak of what the aggregate reserved.
    #[tokio::test]
    async fn a_query_over_a_parquet_file_has_its_cpu_its_bytes_and_its_peak() {
        let dir = std::env::temp_dir().join(format!("pondra-cost-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema.clone(), None).unwrap();
        writer.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..10_000))]).unwrap()).unwrap();
        writer.close().unwrap();
        let ctx = SessionContext::new();
        ctx.register_parquet("t", path.to_str().unwrap(), Default::default()).await.unwrap();
        let peak = crate::query::peak_pool(&ctx);
        let df = ctx.sql("SELECT a % 7 AS k, sum(a) AS s FROM t GROUP BY 1 ORDER BY 1").await.unwrap();
        let (state, logical) = df.into_parts();
        let logical = state.optimize(&logical).unwrap();
        let plan = state.query_planner().create_physical_plan(&logical, &state).await.unwrap();
        let task = crate::query::task_with_peak(&state, &peak, &plan).unwrap();
        datafusion::physical_plan::collect(plan.clone(), task).await.unwrap();
        let (cpu, bytes) = cost(&plan);
        assert!(cpu.is_some_and(|c| c >= 0), "cpu_ms: {cpu:?}");
        assert!(bytes.is_some_and(|b| b > 0), "bytes_read: {bytes:?}");
        assert!(peak.peak_reserved() > 0, "the aggregate's reservations didn't go through the statement's pool");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A statement's task has a memory pool of its own; everything else in its runtime is the lake's, shared.
    #[test]
    fn a_tasks_pool_is_its_statements_and_the_rest_of_its_runtime_is_shared() {
        let ctx = SessionContext::new();
        let peak = crate::query::peak_pool(&ctx);
        let empty: Arc<dyn datafusion::physical_plan::ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::new(Schema::empty())));
        let task = crate::query::task_with_peak(&ctx.state(), &peak, &empty).unwrap();
        let (lake, mine) = (ctx.runtime_env(), task.runtime_env());
        assert!(Arc::ptr_eq(&lake.disk_manager, &mine.disk_manager));
        assert!(Arc::ptr_eq(&lake.object_store_registry, &mine.object_store_registry));
        assert!(Arc::ptr_eq(&lake.cache_manager.get_file_metadata_cache(), &mine.cache_manager.get_file_metadata_cache()));
        assert!(!Arc::ptr_eq(&lake.memory_pool, &mine.memory_pool));
        assert_eq!(peak.peak_reserved(), 0);
    }
    /// An INSERT taken for one that reads no relation by its text alone names its own table and no other in its parse.
    #[test]
    fn an_insert_of_rows_alone_names_no_other_relation() {
        let alone = ["INSERT INTO t VALUES (1, 'a'), (2, NULL)", " insert into s.t (a, b) values (1, now());", "INSERT INTO t DEFAULT VALUES"];
        for sql in alone {
            assert!(only_rows(sql), "{sql}");
            assert_eq!(relations(sql).map(|r| r.len()), Some(1), "{sql}");
        }
        for sql in [
            "INSERT INTO t SELECT * FROM s", "INSERT INTO t FROM s", "INSERT INTO t VALUES ((SELECT max(x) FROM s))",
            "INSERT INTO t WITH x AS (VALUES (1)) SELECT * FROM x", "INSERT INTO t VALUES (1); UPDATE s SET a = 1", "UPDATE t SET a = 1", "INSERT INTO t VALUES ('from here')",
            "INSERT INTO t PIVOT s ON a USING sum(b)", "INSERT INTO t SUMMARIZE s", "INSERT INTO t VALUES (1) |> JOIN s ON true",
        ] {
            assert!(!only_rows(sql), "{sql}");
        }
        assert!(!only_rows(&format!("INSERT INTO t {}", "TABLE s")));
    }
}
