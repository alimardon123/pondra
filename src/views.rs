//! Inline views: SQL over each flush of new rows, run by the node that received the rows, whose
//! output commits in the SAME catalog write as its input. No lag behind the source, no progress
//! to track, exactly-once for free, and the work spreads over every node that ingests.
//!
//! * A view without GROUP BY appends its rows to its table: filter, reshape, enrich (it may join
//!   any other table, as of each row's time too: `asof.rs`).
//! * A view with GROUP BY is a merge table: each flush adds partial aggregates per key, and reads
//!   combine them (sum, min, max; counts are summed); compaction folds them into one row per key.
//!   So any number of nodes add to the same keys at once, without coordinating.
//!
//! Two kinds of view also emit what is final, once, when the source's event time has moved past
//! it. The watermark is the newest event time the source holds, less the lateness allowed (rows
//! may arrive that much out of order): as Flink's bounded out-of-orderness, from the data itself.
//! Emission is exactly-once: its progress is a producer's seq, committed with what it emits.
//!
//! * A window view (GROUP BY a `date_bin(…)` window column, with `emit`) emits each window to
//!   `{view}_final` once the watermark passes its end. Rows arriving later still update the
//!   view, not what was emitted.
//! * A session view (`sessions`) holds each key's sessions, a session being its rows with no gap
//!   of `gap_secs` between them, each emitted once, when the watermark passes its last row plus
//!   the gap. A row that falls inside a session already emitted is late, and left out.
use crate::codes::coded;
use crate::records::Of;
use crate::query::{first_table, over, session_for};
use crate::store::*;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::{Expr, LogicalPlan};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

tokio::task_local! {
    /// Set while a write holds the lake's lock (`change::run`, `txn::commit_here`): only then is no commit between the one
    /// its rows are read as of and its own, so only then does a write to a table a GROUP BY view joins work the groups it
    /// touches out again (`derive`, M18b). One that doesn't (an append door's) leaves those groups as they were.
    pub static LOCKED: bool;
}

#[derive(Serialize, Deserialize, Clone)]
pub struct View {
    /// Its lasting id (`store::ObjectId`): the catalog's write gives it, and a rename and UNDROP carry it.
    #[serde(default, skip_serializing_if = "crate::store::ObjectId::is_empty")]
    pub object_id: crate::store::ObjectId,
    pub source: String, // the first table in FROM: the stream the view follows
    pub sql: String,
    #[serde(default)]
    pub emit: Option<Emit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions: Option<Sessions>,
    /// Row by row over its source alone: each of its rows carries its source row's `_row_id` and
    /// `_created_at`, so it follows that row's changes (views made from Pondra 0.19 on).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ids: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join: Option<Join>,
    /// Filled from the rows its source had when it was made (views made from Pondra 0.21 on).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill: Option<Fill>,
    /// What each of its rows should meet (ADR-036 §2).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expect: Vec<Expect>,
    /// `… GROUP BY <a time bucket> EMIT FINAL`: each group once, when it's over (ADR-052).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub once: Option<Once>,
    /// Its query as it was written, when `sql` is what its table keeps of it (`finish.rs`: avg,
    /// HAVING, …, finished as the table is read).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written: Option<String>,
    /// Kept current by key (ADR-056): the groups new and changed rows touch, worked out again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun: Option<crate::rerun::Rerun>,
    /// A MATCH_RECOGNIZE with EMIT FINAL (`matches.rs`): each match written once, when it is decided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matches: Option<Matches>,
    /// The tables a GROUP BY view joins besides its source (`joined`, M18b): a write to one, and a change under its source,
    /// works the groups it touches out again in its commit (`rework`), as a change it can't take from its rows does
    /// (M18a). Each is `TableMeta::looked_up`, so its INSERTs are carried out as changes. (A view made before M18b has none:
    /// it looks them up as each write of its source arrives.)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub looks_up: Vec<String>,
    /// The plain views (`CREATE VIEW`) written into its query when it was made (`written_in`): while it reads them, they
    /// can't be replaced or dropped (`made_from`), or it would go on with their old query.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub from: Vec<String>,
    /// Its query as its author wrote it, comments and line breaks kept (`authored.rs`): `SHOW CREATE` gives it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authored: Option<crate::authored::Authored>,
    /// Its query as written, when an extension keeps another (M8: a query with measures, whose `sql` is its grain's GROUP
    /// BY): SHOW CREATE and the listings show it, and the extension reads it back (its measures).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub defined: Option<String>,
    /// Its id (step 11 J5): its positions are keyed by it (`job_id`), so a rename moves none. The id its kind made
    /// (`Rerun::id`, `Matches::id`, `Fill::id`), or a fresh one; None for a view made before (or while a node from before runs:
    /// `format::JOB_IDS`), whose entry's name stands in until its first rename writes it here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// How it is kept, node by node, top down, as made found its way (G1f, `rules_of_change::told`):
    /// `pondra.flows.how` and EXPLAIN CREATE's `node` rows. Empty for a view of sessions, a stream join, EMIT FINAL or
    /// `MATCH_RECOGNIZE` (kept by their own rules), and for one an older Pondra made.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub how: Vec<String>,
}

/// The state of a view made from a MATCH_RECOGNIZE with EMIT FINAL: the id of this view (one made again under the name is
/// another), the time column the watermark follows and its lateness and idle time, P (the most rows a PREV reaches back),
/// the PARTITION BY columns, whether the pattern has WITHIN, and the query in open mode (`inner`) and over the matches
/// (`outer`, None when there is nothing to do over them).
#[derive(Serialize, Deserialize, Clone)]
pub struct Matches {
    pub id: String,
    pub time: String,
    pub lateness_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_secs: Option<u64>,
    pub look: u64,
    pub part: Vec<String>,
    pub within: bool,
    pub inner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outer: Option<String>,
}

impl Matches {
    pub(crate) fn held_of(name: &str) -> String { format!("{name}$held") }

    pub(crate) fn resume_of(name: &str) -> String { format!("{name}$resume") }

    /// The producers a matches view's rows and progress are written under by its id (`views::job_id`; what goes when it is dropped or
    /// detached): its matches, its held rows, its resume rows and its late rows. (The state tables are keyed: their deletes are rows of theirs.)
    pub fn producers(job: &str) -> Vec<String> {
        ["", "$held", "$resume", "$late"].iter().map(|p| format!("match:{job}{p}")).collect()
    }

    /// The state tables a matches view keeps besides its own: its held rows and its resume rows.
    pub fn tables(name: &str) -> Vec<String> { vec![Self::held_of(name), Self::resume_of(name)] }
}

/// A view that keeps each group once, when it's over (`EMIT FINAL`). Its GROUP BY has one
/// expression that only grows with a timestamp column of its source (`time`): `bucket`, with that
/// column written `"time"`, which is its table's column `column`. A group is over once the bucket
/// of the watermark is past it, so any such expression works, not a list of window functions. The
/// view's entry and its partial rows are `{into}$open`; the groups that are over go to `into`, the
/// name it was given, once (producer `emit:{id}`, its seq the watermark they were cut at).
#[derive(Serialize, Deserialize, Clone)]
pub struct Once {
    pub into: String,
    pub column: String,
    pub time: String,
    pub bucket: String,
    pub lateness_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_secs: Option<u64>,
    /// `GROUP BY …, HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes')`: windows `size_secs` long, a new one every `slide_secs`
    /// (`once::hop`). Its bucket is then the slide (`date_bin`), each a pane; a window is the panes it covers, added up once
    /// its last is over.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop: Option<Hop>,
}

/// A sliding window of an `EMIT FINAL` view (`Once::hop`), and the query as it was written, with its `HOP(…)`.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Hop {
    pub slide_secs: u64,
    pub size_secs: u64,
    /// The view's column of each window's end (a key, as its start, `Once::column`, is).
    pub end: String,
    pub written: String,
}

pub use crate::table_record::{Expect, History, OnViolation};

/// The column a history view's stored rows say a delete by (its `delete_when`): readers don't see it. Its home, with
/// each version's `START` and `END`, is `table_record`.
pub use crate::table_record::DELETE;

/// A history view's table as it is read: its versions, each with `__start_at` and `__end_at`. Its versions are read
/// under a name of their own for the moment it is planned: the context's catalog is the query's, so one query that
/// reads two history views (one entity's history from several sources) would name them both.
pub async fn history_view(ctx: &datafusion::prelude::SessionContext, base: std::sync::Arc<dyn datafusion::catalog::TableProvider>, h: &History, sys: bool) -> Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> {
    let versions = format!("__versions_{}", uuid::Uuid::new_v4().simple());
    let aux = datafusion::prelude::SessionContext::new_with_state(ctx.state());
    aux.register_table(versions.as_str(), base.clone())?;
    let keep: Vec<String> = base.schema().fields().iter().map(|f| f.name().clone()).filter(|n| n != DELETE && (sys || !crate::text::NAMES.contains(&n.as_str()))).map(|n| crate::text::quoted(&n)).collect();
    let key = h.key.iter().map(|k| crate::text::quoted(k)).collect::<Vec<_>>().join(", ");
    let seq = crate::text::quoted(&h.sequence_by);
    let shown = if h.deletes { format!("WHERE NOT coalesce(\"{DELETE}\", false)") } else { String::new() };
    let (start, end) = (crate::versions::START, crate::versions::END);
    let sql = format!("SELECT {}, \"{start}\", \"{end}\" FROM (SELECT *, {seq} AS \"{start}\", lead({seq}) OVER (PARTITION BY {key} ORDER BY {seq}) AS \"{end}\" FROM \"{versions}\") AS __h {shown}", keep.join(", "));
    let view = crate::engine::sql(&aux, &sql).await.map(|d| d.into_view()); // (its plan holds the table: the name can go)
    aux.deregister_table(versions.as_str())?;
    view
}

/// Where expectations' failed rows are counted: a merge table, a row per view, expectation and
/// flush that had any (its key), combined as it is read.
pub const EXPECTED: &str = "pondra$expectations";

/// A view's filling (ADR-022). Its rows are its source's rows up to commit `upto`, run through
/// its SQL once (by the leader: `fill_all`, producer `fill:{id}`), and the rows every flush
/// after it derives as it is packed. `upto` is set by the sequencer, in the first commit from
/// which it holds every flush to the view (`inline`), so no row counts twice or never.
#[derive(Serialize, Deserialize, Clone, Default)]
pub struct Fill {
    pub id: String, // (this view, not an earlier one of its name)
    pub upto: Option<u64>,
}

/// A join of two streams (`join = 'streams'`): a row of either table pairs with the other's rows
/// when it arrives, and with those that arrive after it. The leader keeps it up to date right after
/// commits (`join_all`). `time` and `within_secs` bound what a new row is paired against: the
/// other table's rows at most that far from it in time (so only their files are read).
#[derive(Serialize, Deserialize, Clone)]
pub struct Join {
    pub tables: Vec<String>,
    pub time: Vec<String>, // one column both tables have, or one per table
    pub within_secs: Option<u64>,
}

/// Emit-once windows: `window` is the view's window-start column (a key), cut from the source's
/// event-time column `time`; windows are `size_secs` long and take rows up to `lateness_secs` late.
/// Sliding windows (`slide_secs`, a divisor of `size_secs`): a new window every `slide_secs`, each
/// `size_secs` long. The view then keeps `slide_secs`-long panes (its `date_bin` is the slide), and
/// each window emitted combines the panes it covers (sums and counts added, min of mins, max of
/// maxes): a row is added once, not once per window it falls in. Retired (M16): `HOP(…)` in an EMIT FINAL view's GROUP BY, `Once::hop`.
#[derive(Serialize, Deserialize, Clone)]
pub struct Emit {
    pub window: String,
    pub size_secs: u64,
    pub lateness_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<String>, // (None in views made before round 16: found from the SQL)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slide_secs: Option<u64>,
}

/// Session windows over the source's event-time column `time`, per value of `keys` (the view's
/// GROUP BY), rows up to `lateness_secs` late.
#[derive(Serialize, Deserialize, Clone)]
pub struct Sessions {
    pub time: String,
    pub gap_secs: u64,
    pub lateness_secs: u64,
    #[serde(default)]
    pub keys: Vec<String>,
    /// `WITH (idle = '1 minute')`: once no row has come for that long, time moves on with the clock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_secs: Option<u64>,
}

/// A materialized view (`View`): its query's result, kept current.
pub const VIEWS: Of<View> = Of::new("v/");
pub fn view_key(name: &str) -> String { VIEWS.key(name) }

/// The table a materialized view keeps beside its own, `entry` being its entry (`v/{entry}`): an EMIT FINAL view's groups
/// (`Once::into`; its entry is `{into}$open`), or a window view's `{entry}_final` (`emit`: a view made with the options M16
/// retired; `made` makes the table, `emit` appends to it). None for any other view: a table named `{entry}_final` beside one is
/// a table of its own. Every place that asks which table a view keeps asks here (`ddl::view_tables`, `final_of`).
pub(crate) fn kept_table(entry: &str, view: &View) -> Option<String> {
    match (&view.once, &view.emit) {
        (Some(o), _) => Some(o.into.clone()),
        (None, Some(_)) => Some(format!("{entry}_final")),
        (None, None) => None,
    }
}

/// The window view whose `_final` table `table` is (`kept_table`), if one is. It is read from the view's record, never guessed
/// from the name, so a user's `x_final` beside a plain view `x` belongs to no view.
pub(crate) async fn final_of(lake: &Lake, table: &str) -> Result<Option<String>> {
    let Some(owner) = table.strip_suffix("_final") else { return Ok(None) };
    let kept = lake.cat.get::<View>(&view_key(owner)).await?.and_then(|v| kept_table(owner, &v));
    Ok((kept.as_deref() == Some(table)).then(|| owner.to_string()))
}

impl View {
    /// Its name as it was given (an `EMIT FINAL` view's entry is `{name}$open`).
    pub fn shown<'a>(&'a self, name: &'a str) -> &'a str { self.once.as_ref().map_or(name, |o| o.into.as_str()) }
    /// Its query as it was written, as it runs (CTEs and plain views by name): what SHOW CREATE shows is `definition`.
    pub fn query(&self) -> &str { self.written.as_deref().unwrap_or(&self.sql) }
    /// Its query as SHOW CREATE and the listings show it: as written, when an extension keeps another (`defined`), else `query`.
    pub fn definition(&self) -> &str { self.defined.as_deref().unwrap_or_else(|| self.query()) }
    /// Does this view follow `table`'s rows (its source, either side of a stream join, or a table
    /// its windows join when kept by key)?
    pub fn follows(&self, table: &str) -> bool {
        self.source == table || self.join.as_ref().is_some_and(|j| j.tables.iter().any(|t| t == table)) || self.rerun.as_ref().is_some_and(|r| r.joins.iter().any(|t| t == table)) || self.looks_up.iter().any(|t| t == table)
    }
    /// This view with the names it reads moved (`name_of`) and the texts it writes edited (`edit`), for a RENAME of the tables it
    /// follows (`ddl::carried_readers`): its source, its joins, its lookups and the tables a run by key or a full run reads; its
    /// query as written and as it runs, its SHOW CREATE text, its EMIT FINAL window's HOP text, and a MATCH_RECOGNIZE's inner and
    /// outer queries. None when `edit` can't move one of them. `authored` is the caller's to prove again, and `from` (the plain
    /// views it was made from) is left as it is.
    pub(crate) fn tables_renamed(&self, edit: &dyn Fn(&str) -> Option<String>, name_of: &dyn Fn(&str) -> String) -> Option<View> {
        // (a text that isn't there stays absent; one that is, edited)
        fn text(t: &Option<String>, edit: &dyn Fn(&str) -> Option<String>) -> Option<Option<String>> {
            match t {
                Some(t) => edit(t).map(Some),
                None => Some(None),
            }
        }
        // (a MATCH_RECOGNIZE's written query ends with its EMIT FINAL, which isn't SQL: it is taken off, edited, and put back)
        let written = |w: &str| match w.strip_suffix("\nEMIT FINAL") {
            Some(q) => edit(q).map(|q| format!("{q}\nEMIT FINAL")),
            None => edit(w),
        };
        let names = |ts: &mut Vec<String>| ts.iter_mut().for_each(|t| *t = name_of(t.as_str()));
        let mut v = self.clone();
        v.source = name_of(&self.source);
        if let Some(j) = v.join.as_mut() {
            names(&mut j.tables);
        }
        names(&mut v.looks_up);
        if let Some(r) = v.rerun.as_mut() {
            names(&mut r.joins);
            if let Some(f) = r.full.as_mut() {
                names(&mut f.reads);
            }
        }
        v.sql = edit(&self.sql)?;
        v.written = text(&self.written, &written)?;
        v.defined = text(&self.defined, edit)?;
        if let Some(h) = v.once.as_mut().and_then(|o| o.hop.as_mut()) {
            h.written = edit(&h.written)?;
        }
        if let Some(m) = v.matches.as_mut() {
            m.inner = edit(&m.inner)?;
            m.outer = text(&m.outer, edit)?;
        }
        Some(v)
    }

    /// Are its rows derived as flushes are packed (`derive`)? Sessions are cut as they close,
    /// stream joins and views kept by key run once rows commit.
    pub fn inline(&self) -> bool { self.sessions.is_none() && self.join.is_none() && self.rerun.is_none() && self.matches.is_none() }
}

/// A view's stored text as it was written, with the extensions' rewrites taken back (`TakenBack`: the measures', then
/// MATCH_RECOGNIZE's): what every door that shows a definition shows.
pub fn shown(sql: &str) -> String {
    let taken = crate::registry::get().find::<TakenBack>().map_or(&[][..], |t| &t.0[..]);
    let mut s = Cow::Borrowed(sql);
    for (_, back) in taken {
        if let Cow::Owned(o) = back(&s) {
            s = Cow::Owned(o);
        }
    }
    s.into_owned()
}

/// What a caller may see of a view's query, or of a name or expression taken from it: `text`, for a caller whose `scope` may see
/// code (`rights::Scope::shows_code`), and nothing for any other user. A view's query names the tables under it and the filters
/// that keep rows out, so a user granted only the view is not shown them, as a routine's code is not (S27).
pub fn code_for_caller<T>(scope: &crate::rights::Scope, text: impl FnOnce() -> T) -> Option<T> { scope.shows_code().then(text) }

/// The producers a view's rows are written under by its id (`job_id`; what goes when it is dropped or detached): its filling's
/// counts and rejects too (`fill_one`), or a view made again under the name would have them refused as the earlier one's, sent again.
pub fn producers(job: &str) -> Vec<String> {
    let mut p: Vec<String> = ["emit", "cut", "join", "fill"].iter().map(|p| format!("{p}:{job}")).collect();
    p.extend(["expect", "rejects"].map(|kept| format!("fill:{job}:{kept}")));
    p.extend([crate::rerun::producer(job), format!("{}:deleted", crate::rerun::producer(job)), crate::rerun::tick_mark(job), crate::rerun::exact_mark(job)]);
    p.extend(Matches::producers(job));
    p
}

/// What an extension keeps of a materialized view's query as written, when not the query itself (M8): a query with
/// measures keeps its grain's GROUP BY (the semantic extension's `measures::kept`). Each answers None for a query it
/// leaves alone; a build with none keeps every query as written.
#[derive(Default)]
pub struct Keeps(pub Vec<fn(&str) -> Result<Option<String>>>);

impl crate::registry::Section for Keeps {
    const NAME: &'static str = "materialized view queries";
}

/// What the match_recognize part does for the lake (ADR-073; `matches.rs`, `pattern.rs`): one, or none.
pub struct Matching {
    /// Whether a text may hold a MATCH_RECOGNIZE: a look before anything is parsed (`pattern::wanted`).
    pub wanted: fn(&str) -> bool,
    /// An EMIT FINAL view's statement without its EMIT FINAL: None with no MATCH_RECOGNIZE, else whether a subquery stands
    /// before one (`pattern::under_emit_final`).
    pub under_emit_final: fn(&str) -> Option<bool>,
    /// Registers the pattern's window functions with a session, last (`matcher::register`).
    pub register: fn(&datafusion::prelude::SessionContext),
    /// CREATE MATERIALIZED VIEW … MATCH_RECOGNIZE … EMIT FINAL, as `once::create` hands it over (`matches::create`).
    pub create: for<'a> fn(&'a Lake, &'a str, &'a str, Options, &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<()>>,
    /// One run of a matches view, on the leader (`matches::run`).
    pub run: for<'a> fn(&'a Lake, &'a std::sync::Arc<crate::log::Sequencer>, &'a std::sync::Arc<crate::lake_lock::LakeLock>, &'a str, &'a View, &'a Matches) -> futures::future::BoxFuture<'a, Result<crate::runs::Did>>,
    /// The state of the matches views `views` no longer has (`matches::forget`).
    pub forget: fn(&Lake, &[(String, View)]),
}

/// The registry's match_recognize part: one, or none.
#[derive(Default)]
pub struct Matchings(Option<&'static Matching>);

impl crate::registry::Section for Matchings {
    const NAME: &'static str = "match_recognize";
}

impl Matchings {
    pub fn set(&mut self, m: &'static Matching) { self.0 = Some(m) }
    /// This build's match_recognize part, if it has one.
    pub fn get() -> Option<&'static Matching> { crate::registry::get().find::<Matchings>().and_then(|m| m.0) }
}

/// Each extension's reverse of its own rewrite of a stored view's text (`shown`), applied lowest order first, whatever the
/// registration order (MATCH_RECOGNIZE registers before SEMANTIC, lib.rs ~428).
#[derive(Default)]
pub struct TakenBack(Vec<(u8, for<'a> fn(&'a str) -> Cow<'a, str>)>);

impl crate::registry::Section for TakenBack {
    const NAME: &'static str = "view text as written";
}

impl TakenBack {
    pub fn add(&mut self, order: u8, back: for<'a> fn(&'a str) -> Cow<'a, str>) {
        let at = self.0.partition_point(|(o, _)| *o <= order);
        self.0.insert(at, (order, back));
    }
}

/// `CREATE MATERIALIZED VIEW … WITH (lateness = '10 seconds', idle = '1 minute') AS … EMIT FINAL`,
/// `SCHEDULE '5 minutes'`, `(PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at)` or
/// `WITH (join = 'streams', time = 'ts', within_secs = 600)`, as `POST /views/{v}?…` takes them too;
/// a view made before keeps the retired ones it was made with (`retired`). A materialized view's
/// options (`options`).
#[derive(Default)]
pub struct Options {
    pub emit: Option<Emit>,
    pub sessions: Option<Sessions>,
    pub join: Option<Join>,
    pub expect: Vec<Expect>,
    pub history: Option<History>,
    pub delete_when: Option<String>,
    /// `EMIT FINAL` (`emit = 'final'`): each group once, when it's over (`once::create`).
    pub once: bool,
    pub lateness_secs: u64,
    pub idle_secs: Option<u64>,
    /// What `once::create` found: the view keeps its groups in `{v}$open` and each once in `v`.
    pub keep: Option<Once>,
    /// `lag = '1 minute'`: a view that runs its query again runs at most once a lag.
    pub lag_secs: Option<u64>,
    /// `SCHEDULE 'cron …'` or `AFTER task, …` (M17, `view_clauses.rs`): when it moves (`SCHEDULE '1 minute'` is a lag).
    pub moves: crate::rerun::Moves,
    /// The plain views (`CREATE VIEW`) its query reads, written in (`create` finds them): what the view keeps as `View::from`.
    pub from: Vec<String>,
    /// Its query as written, when that differs from the one it runs (`create` sets it): what a plain view keeps as `View::written`.
    pub written: Option<String>,
    /// `(PRIMARY KEY (id)) [WITH (scd = 1, sequence_by = …, delete_when = …)]`: each key's newest row (M10a).
    pub newest: Option<crate::rerun::Newest>,
    /// `WITH (scd = 2[, track = (…)])` without `sequence_by`, or `scd = 0`: each key's versions of that newest row, from
    /// the commits that changed it, or its first (M10b).
    pub versions: Option<crate::versions::Versions>,
    /// Its query as written, when an extension keeps another (`Keeps`): `create` sets it.
    pub defined: Option<String>,
}

/// A time a view's option gives (`lateness = '10 seconds'`, `idle = '1 minute'`, or a number of seconds), in seconds.
fn seconds(k: &str, v: &str) -> Result<u64> {
    match v.trim().parse::<u64>() {
        Ok(n) => Ok(n),
        Err(_) if v.split_whitespace().next().is_some_and(|n| n.parse() == Ok(0u64)) => Ok(0),
        Err(_) => crate::layout::seconds(v).with_context(|| format!("{k}")),
    }
}

/// How a materialized view is kept that `ALTER MATERIALIZED VIEW v SET (…) | RESET (…)` changes in place (M5): what it
/// holds changes with `CREATE OR REPLACE`.
pub const KEPT: [&str; 2] = ["lateness", "idle"];

/// `ALTER MATERIALIZED VIEW name SET (lateness = '30 seconds', idle = '1 minute') | RESET (lateness, idle)` (M5): a view that
/// keeps what is over (EMIT FINAL: groups, sessions, matches; or a window made before, M16) waits that much longer, or less,
/// for late rows from its next round, and moves time on with the clock after that long quiet (`idle`). What it kept stays
/// kept; RESET takes the lateness to none and idle off. Any other view keeps its rows as they come: refused, 0A000.
pub async fn keep(lake: &Lake, name: &str, set: &[(String, String)], reset: &[String]) -> Result<serde_json::Value> {
    let key = match lake.cat.get::<View>(&view_key(&crate::once::open(name))).await? {
        Some(_) => view_key(&crate::once::open(name)),
        None => view_key(name),
    };
    let mut lateness = set.iter().find(|(k, _)| k == "lateness").map(|(k, v)| seconds(k, v)).transpose()?;
    let mut idle = set.iter().find(|(k, _)| k == "idle").map(|(k, v)| seconds(k, v)).transpose()?.map(|s| (s > 0).then_some(s));
    if reset.iter().any(|k| k == "lateness") {
        lateness = Some(0);
    }
    if reset.iter().any(|k| k == "idle") {
        idle = Some(None);
    }
    let kept = "keeps its rows as they come: lateness and idle are for a view that keeps what is over, its query ending EMIT FINAL";
    lake.cat.amend(&key, |old| {
        let Some(old) = old else { return Err(coded("42P01", format!("no materialized view {name}"))) };
        let mut v: View = serde_json::from_slice(old)?;
        let (late, quiet): (&mut u64, Option<&mut Option<u64>>) = match (&mut v.once, &mut v.sessions, &mut v.matches, &mut v.emit) {
            (Some(o), ..) => (&mut o.lateness_secs, Some(&mut o.idle_secs)),
            (_, Some(s), ..) => (&mut s.lateness_secs, Some(&mut s.idle_secs)),
            (_, _, Some(m), _) => (&mut m.lateness_secs, Some(&mut m.idle_secs)),
            (_, _, _, Some(e)) => (&mut e.lateness_secs, None),
            _ => return Err(coded("0A000", format!("{name} {kept}"))),
        };
        if let Some(l) = lateness {
            *late = l;
        }
        match (idle, quiet) {
            (Some(i), Some(q)) => *q = i,
            (Some(_), None) => return Err(coded("0A000", format!("{name} keeps windows made with the older options: idle is for a view whose query ends EMIT FINAL (make it again so)"))),
            (None, _) => {}
        }
        Ok(Some(json(&v)))
    }).await?;
    forget(lake);
    let said: Vec<String> = set.iter().map(|(k, _)| k.clone()).chain(reset.iter().cloned()).collect();
    Ok(serde_json::json!({"view": name, "changed": said}))
}

/// The options a user writes in a materialized view's `WITH (…)`, as the docs list them: the others `options` reads are
/// its own (`emit`, from EMIT FINAL; `expect`, from its CONSTRAINTs) or retired (`retired`), kept for
/// the views made with them.
pub const WRITTEN: [&str; 9] = ["scd", "sequence_by", "delete_when", "track", "lateness", "idle", "join", "time", "within_secs"];

/// The option its list's `PRIMARY KEY (…)` gives (M10): not one a user writes in WITH.
pub const KEY: &str = "__key";

/// A materialized view's options as a user writes them (SQL's `WITH (…)`, `POST /views/{v}?…`), refused where an older
/// form is retired (M16), naming the form that took its place. A view made with one before keeps working: `options` still
/// reads them, as a view's DDL from another node does.
pub fn retired(kv: &std::collections::BTreeMap<String, String>) -> Result<()> {
    let secs = |k: &str, d: u64| kv.get(k).and_then(|v| v.trim().parse::<u64>().ok()).map_or_else(|| crate::objects::span(d), crate::objects::span);
    let refused = |m: String| Err(coded("0A000", m));
    if kv.contains_key("lateness_secs") {
        return refused(format!("lateness_secs is retired: lateness = '{}'", secs("lateness_secs", 10)));
    }
    if kv.contains_key("session") || kv.contains_key("gap_secs") {
        let time = kv.get("session").map_or("ts", |t| t.trim());
        return refused(format!("session and gap_secs are retired: put the session in the GROUP BY and end the query EMIT FINAL, each session then written once, when it's over: SELECT user_id, count(*) AS n FROM t GROUP BY user_id, SESSION({time}, INTERVAL '{}') EMIT FINAL", secs("gap_secs", 1800)));
    }
    if kv.contains_key("slide_secs") {
        let w = kv.get("window").map_or("w", |w| w.trim());
        return refused(format!("window, size_secs and slide_secs are retired: put the sliding window in the GROUP BY and end the query EMIT FINAL, each window then written once, when it's over, with its window_start and window_end (SELECT window_start AS {w}, count(*) AS n FROM t GROUP BY HOP(ts, INTERVAL '{}', INTERVAL '{}') EMIT FINAL)", secs("slide_secs", 60), secs("size_secs", 60)));
    }
    if kv.contains_key("window") || kv.contains_key("size_secs") {
        let w = kv.get("window").map_or("w", |w| w.trim());
        return refused(format!("window and size_secs are retired: end the query EMIT FINAL, its window the GROUP BY's (SELECT date_bin(INTERVAL '{}', ts) AS {w}, count(*) AS n FROM t GROUP BY 1 EMIT FINAL), each window then written once, when it's over (lateness = '10 seconds' waits for late rows); without EMIT FINAL the view keeps each window's rows as they come", secs("size_secs", 60)));
    }
    if let Some(l) = kv.get("lag") {
        let l = crate::text::literal(l);
        return refused(format!("lag is retired: when a view moves goes before AS, CREATE MATERIALIZED VIEW v SCHEDULE {l} AS …"));
    }
    if kv.contains_key("refresh") {
        return refused("refresh is retired: how a view is kept comes from its query, and EXPLAIN CREATE MATERIALIZED VIEW v AS … shows how and why; to have it move at ticks, worked out by key or whole, write SCHEDULE '1 hour' or AFTER task before AS".into());
    }
    if kv.contains_key("expect") {
        return refused("expect is retired: name each check before AS: CREATE MATERIALIZED VIEW v (CONSTRAINT positive CHECK (amount > 0) ON VIOLATION DROP ROW) AS …".into());
    }
    if let Some(k) = kv.get("history") {
        let by = kv.get("sequence_by").map_or("at".to_string(), |s| crate::objects::ident(s.trim()));
        let gone = kv.get("delete_when").map_or(String::new(), |d| format!(", delete_when = {}", crate::text::literal(d)));
        return refused(format!("history is retired: give the view its key and SCD type 2, every version of each key kept: CREATE MATERIALIZED VIEW v (PRIMARY KEY ({})) WITH (scd = 2, sequence_by = {by}{gone}) AS …", k.trim()));
    }
    if kv.contains_key(KEY) {
        return refused(format!("{KEY} is no option: the key goes in the view's list, CREATE MATERIALIZED VIEW v (PRIMARY KEY (id)) WITH (scd = 2, …) AS …"));
    }
    Ok(())
}

/// Do these options make a view that takes each row once, in runs that append (EMIT FINAL, windows, sessions, a stream join)?
pub(crate) fn appending(kv: &std::collections::BTreeMap<String, String>) -> bool { ["emit", "window", "session", "join"].iter().any(|k| kv.contains_key(*k)) }

pub fn options(kv: &std::collections::BTreeMap<String, String>) -> Result<Options> {
    const KNOWN: [&str; 23] = ["lateness", "idle", "emit", "window", "size_secs", "slide_secs", "lateness_secs", "session", "gap_secs", "join", "time", "within_secs", "expect", "history", "sequence_by", "delete_when", "refresh", "lag", "scd", "track", KEY, "schedule", "after"];
    if let Some(k) = kv.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        bail!(coded("22023", format!("{k}: a materialized view's options are {}", WRITTEN.join(", "))));
    }
    let num = |k: &str, d: u64| kv.get(k).map_or(Ok(d), |v| v.parse::<u64>().map_err(|_| coded("22023", format!("{k} is a number of seconds"))));
    // (`lateness = '10 seconds'`, `idle = '1 minute'`: times as SQL writes them; `lateness_secs` the older form)
    let time = |k: &str| kv.get(k).map(|v| seconds(k, v)).transpose();
    ensure!(!(kv.contains_key("lateness") && kv.contains_key("lateness_secs")), coded("22023", "lateness and lateness_secs say the same: give one"));
    let lateness_secs = match time("lateness")? { Some(l) => l, None => num("lateness_secs", 0)? };
    let idle_secs = time("idle")?.filter(|&s| s > 0);
    let once = match kv.get("emit").map(|e| e.to_lowercase()) {
        Some(e) if e == "final" => true,
        Some(e) => bail!(coded("22023", format!("emit = '{e}': a view's query ends EMIT FINAL to keep each group once, when it's over"))),
        None => false,
    };
    if once && kv.contains_key("window") {
        return Err(coded("0A000", "EMIT FINAL finds its window in the GROUP BY: leave out window = '…' and size_secs"));
    }
    ensure!(idle_secs.is_none() || once || kv.contains_key("session"), coded("22023", "idle moves time on for a view that keeps what is over: its query ends EMIT FINAL"));
    let slide_secs = kv.get("slide_secs").map(|_| num("slide_secs", 0)).transpose()?;
    let emit = kv.get("window").map(|w| Ok::<_, anyhow::Error>(Emit { window: w.clone(), size_secs: num("size_secs", 60)?, lateness_secs, time: None, slide_secs })).transpose()?;
    if let Some(e) = &emit {
        ensure!(e.slide_secs.is_none_or(|s| s > 0 && s < e.size_secs && e.size_secs % s == 0), coded("22023", "slide_secs: a divisor of size_secs, less than it"));
    }
    ensure!(emit.is_some() || slide_secs.is_none(), coded("22023", "slide_secs slides a window: window = '…', size_secs = …"));
    let join = match kv.get("join").map(String::as_str) {
        Some("streams") => Some(Join { tables: vec![], time: kv.get("time").map(|t| crate::text::names(t)).unwrap_or_default(), within_secs: kv.get("within_secs").map(|_| num("within_secs", 0)).transpose()? }),
        Some(other) => bail!(coded("22023", format!("join = '{other}': join = 'streams' pairs the rows of two tables as they arrive on either side"))),
        None => None,
    };
    ensure!(join.as_ref().is_none_or(|j| j.within_secs.is_none() || !j.time.is_empty()), coded("22023", "within_secs needs time = '…': the column (or one per table) it bounds"));
    let sessions = kv.get("session").map(|t| Ok::<_, anyhow::Error>(Sessions { time: t.clone(), gap_secs: num("gap_secs", 1800)?, lateness_secs, keys: vec![], idle_secs })).transpose()?;
    let expect: Vec<Expect> = match kv.get("expect") {
        Some(e) => crate::from_json::read(e).context("expect: a JSON list of {\"name\", \"check\", \"on\": \"keep\" | \"drop\" | \"fail\"}")?,
        None => vec![],
    };
    let scd = scd_key(kv)?;
    // (type 2 with sequence_by: its rows are its versions, `History`; else the answer each key's newest row, type 1's, and
    // for types 2 and 0 the versions of it its runs keep, M10b)
    let rows_are_versions = scd.as_ref().is_some_and(|(_, t)| *t == 2) && kv.contains_key("sequence_by");
    let versions = scd.as_ref().filter(|(_, t)| *t != 1 && !rows_are_versions).map(|(_, t)| crate::versions::Versions { scd: *t, track: kv.get("track").map(|t| crate::text::items(t).into_iter().map(crate::text::object_of).collect()).unwrap_or_default() });
    let newest = scd.as_ref().filter(|(_, t)| *t != 2 || !rows_are_versions).map(|(k, _)| crate::rerun::Newest { key: crate::text::names(k), sequence_by: kv.get("sequence_by").map(|s| crate::text::object_of(s.trim())), delete_when: kv.get("delete_when").cloned() });
    let key = scd.filter(|_| rows_are_versions).map(|(k, _)| k).or_else(|| kv.get("history").cloned()); // (`history = 'id'`: a view made before M10)
    let history = key.map(|k| Ok::<_, anyhow::Error>(History {
        key: crate::text::names(&k),
        sequence_by: kv.get("sequence_by").map(|s| crate::text::object_of(s.trim())).context("scd = 2 keeps each key's versions in an order: sequence_by = a column (a time, or a number that grows)")?,
        deletes: kv.contains_key("delete_when"),
    })).transpose()?;
    ensure!(history.is_some() || newest.is_some() || (!kv.contains_key("sequence_by") && !kv.contains_key("delete_when")), coded("22023", "sequence_by and delete_when go with a key: CREATE MATERIALIZED VIEW v (PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at) AS …"));
    let mut lag_secs = time("lag")?.filter(|&s| s > 0); // (retired, `retired`: a view's DDL from another node may still say it, as it may say refresh, which is read past: the way is chosen, M17)
    // (`SCHEDULE '…'` and `AFTER …`, read before AS: `view_clauses.rs`)
    let mut moves = crate::rerun::Moves { cron: None, after: kv.get("after").map(|a| crate::text::names(a)).unwrap_or_default() };
    if let Some(text) = kv.get("schedule") {
        ensure!(lag_secs.is_none(), coded("42601", "SCHEDULE and lag say the same: give SCHEDULE '…' alone"));
        match crate::runs::every(text).map_err(|e| coded("22023", format!("SCHEDULE {}: {e:#}", crate::text::literal(text))))? {
            crate::runs::Every::Seconds(s) => lag_secs = Some(s),
            crate::runs::Every::Cron(..) => moves.cron = Some(text.trim().to_string()),
        }
    }
    ensure!(moves.cron.is_none() && lag_secs.is_none() || moves.after.is_empty(), coded("42601", "SCHEDULE or AFTER: a view moves at a schedule's ticks or after tasks, not both"));
    let delete_when = kv.get("delete_when").cloned().filter(|_| newest.is_none()); // (a history view's; a view of each key's newest row keeps its own)
    Ok(Options { emit, sessions, join, expect, history, delete_when, once, lateness_secs, idle_secs, keep: None, lag_secs, moves, from: vec![], written: None, newest, versions, defined: None })
}

/// A view's key and SCD type (M10, approved 12-02 02:11): `(PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at, delete_when
/// = gone)` keeps every version of each key, as `history = 'id'` did; type 1, the default once there is a key, its newest
/// row (M10a: `rerun::Newest`); type 2 without `sequence_by`, a version from each commit that changed it (`track`: only
/// a change to these columns opens one), and type 0, its first row (M10b: `versions`).
fn scd_key(kv: &std::collections::BTreeMap<String, String>) -> Result<Option<(String, u8)>> {
    let Some(key) = kv.get(KEY) else {
        if kv.contains_key("scd") || kv.contains_key("track") {
            return Err(coded("42601", "scd says how much of each key's past a view keeps: give it its key, CREATE MATERIALIZED VIEW v (PRIMARY KEY (id)) WITH (scd = 2) AS …"));
        }
        return Ok(None);
    };
    if kv.contains_key("history") {
        return Err(coded("42601", "history and a PRIMARY KEY say the same: give the key alone, with scd = 2"));
    }
    let t = match kv.get("scd").map(|s| s.trim()) {
        None | Some("1") => 1,
        Some("0") => 0,
        Some("2") => 2,
        Some(other) => return Err(coded("22023", format!("scd = {other}: 0 (each key's first row), 1 (its newest) or 2 (every version)"))),
    };
    if kv.contains_key("track") {
        if t != 2 {
            return Err(coded("42601", "track says which columns open a new version: it goes with scd = 2, which keeps every version"));
        }
        if kv.contains_key("sequence_by") {
            return Err(coded("0A000", "track with sequence_by comes later: with sequence_by each row is a version; leave track out, or sequence_by (a version from each commit that changed a tracked column)"));
        }
    }
    Ok(Some((key.clone(), t)))
}

/// A view of each key's newest row (M10a): its query `sql` wrapped to rank each key's rows newest first and keep the first
/// (`rerun::Newest::query`), by `sequence_by`, else by the commit that changed each (`rerun::with_changed`; a query that
/// can't say it, or its tables can't, ranks none: each of its keys has one row); each key's first row for `scd = 0`. What it then keeps is chosen as for any
/// query: by key, its newest rows kept from the change while rows are only added (`top.rs`), or whole.
pub(crate) async fn newest_query(lake: &Lake, sql: &str, n: &crate::rerun::Newest, versions: Option<&crate::versions::Versions>, scope: &crate::rights::Scope) -> Result<String> {
    let planned = crate::sys::planned(sql)?;
    let ctx = session_for(lake, &planned, "", None, scope).await?;
    let columns: Vec<String> = crate::engine::sql(&ctx, &planned).await?.schema().fields().iter().map(|f| f.name().clone()).collect();
    let has = |c: &str| columns.iter().any(|n| n == c);
    let said = || format!("PRIMARY KEY ({}){}", n.key.iter().map(|k| crate::objects::ident(k)).collect::<Vec<_>>().join(", "), n.sequence_by.as_ref().map_or(String::new(), |s| format!(" and sequence_by = {}", crate::objects::ident(s))));
    if let Some(c) = n.key.iter().chain(n.sequence_by.iter()).find(|c| !has(c)) {
        bail!(coded("42703", format!("{c}: {} name columns the view's query gives", said())));
    }
    if let Some(c) = columns.iter().find(|c| [crate::rerun::CHANGED, "__newest", "__ended", DELETE].contains(&c.as_str()) || c.starts_with(crate::rerun::PLACED)) {
        bail!(coded("42701", format!("{c} is a name a view of each key's newest row keeps for itself: name your column something else")));
    }
    if let Some(v) = versions {
        // (M10b: its tracked columns are kept ones, and a version's times are its own)
        let gone = n.delete_when.as_deref().map(|d| crate::text::object_of(d.trim()));
        if let Some(c) = v.track.iter().find(|c| !has(c) || gone.as_ref() == Some(*c)) {
            bail!(coded("42703", format!("track = ({c}): name columns the view keeps")));
        }
        if let Some(c) = v.columns().iter().map(|(c, _)| c).find(|c| has(c)) {
            bail!(coded("42701", format!("{c} is a version's own column: name yours something else")));
        }
    }
    // (each in a session of its own: the commit column reads the tables' system columns)
    let plans = |q: String| async move {
        let planned = crate::sys::planned(&q).ok()?;
        let ctx = session_for(lake, &planned, "", None, scope).await.ok()?;
        crate::engine::sql(&ctx, &planned).await.ok().map(|_| q)
    };
    let first = versions.is_some_and(|v| v.scd == 0);
    if n.sequence_by.is_none() {
        if let Some((changed, tables)) = crate::rerun::with_changed(sql, first) {
            if let Some(q) = plans(n.query(sql, &columns, Some((&changed, tables)), first)).await {
                return Ok(q);
            }
        }
    }
    plans(n.query(sql, &columns, None, first)).await.with_context(|| format!("{}: the query that keeps each key's newest row doesn't plan", said()))
}

/// A session view's bound (by its id, `job_id`): no session still open starts before this (µs).
pub(crate) fn open_key(job: &str) -> String { format!("w/{job}") }

/// The views' own records beside their kind's `v/` (`records`).
pub const PREFIXES: &[crate::records::Prefix] = &[crate::records::Prefix { prefix: "w/", owner: "views", holds: "a session view's bound: no open session starts before it (open_key)" }];

/// The refusal of a view that takes each row once (`what`: sessions, stream joins, pattern views with EMIT FINAL)
/// over `source`, whose rows are replaced: `kept`, a view kept by key, or a view that follows one row by row
/// (`replaced`). Its rows are replaced as their groups are worked out again (0A000).
pub(crate) fn kept_by_key(source: &str, kept: &str, name: &str, what: &str) -> anyhow::Error {
    coded("0A000", format!("{}: its rows are replaced as their groups are worked out again, and {what} take each row once. Make {name} from {kept}'s own source", replaced_said(source, kept)))
}

/// `source`, whose rows `kept`'s replace, in words: "a is kept by key", or "b follows a, which is kept by key".
pub(crate) fn replaced_said(source: &str, kept: &str) -> String {
    match source == kept {
        true => format!("{source} is kept by key"),
        false => format!("{source} follows {kept}, which is kept by key"),
    }
}

/// The view kept by key whose replaced rows reach `table`'s: itself, or one it follows through views that derive their
/// rows from it as they come (`View::inline`: row by row, or adding up). Their rows are replaced, or taken back, as its
/// groups are worked out again, so what takes each row once (sessions, stream joins, pattern views, windows) can't
/// follow any of them. None for a table, or for a view whose rows are its own (sessions, a stream join, matches: none
/// of which follows such a view).
pub(crate) async fn replaced(lake: &Lake, table: &str) -> Result<Option<String>> {
    let mut t = table.to_string();
    for _ in 0..64 {
        // (64: views follow views in a chain that ends; a loop can't be made, as a view follows a table that exists)
        let Some(v) = lake.cat.get::<View>(&view_key(&t)).await? else { return Ok(None) };
        if v.rerun.is_some() {
            return Ok(Some(t));
        }
        if !v.inline() {
            return Ok(None);
        }
        t = v.source;
    }
    Ok(None)
}

/// A view's query with its CTEs (`WITH t AS (…) … FROM t`) and the plain views it reads (`CREATE VIEW`) written in where
/// they are read, as subqueries `(…) AS t`: the form a view follows its table through (`first_table`), and that its
/// rows are kept by, as Postgres, Databricks and Snowflake take both. A plain view is read as it is now: the view keeps
/// that text. A recursive CTE stays as written (a view can't follow one), and so does a query that isn't one SELECT; a
/// write in a WITH (`WITH m AS (DELETE … RETURNING *)`), which runs once, is refused (0A000). A query with a
/// MATCH_RECOGNIZE stays as written too: `pattern.rs` reads its input as written (a CTE, or a subquery it refuses by name).
// (`create` takes `writing_in`'s plain views too; EXPLAIN ANALYZE and the tests take the text)
pub(crate) async fn written_in(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<String> { Ok(writing_in(lake, sql, scope).await?.0) }

/// `written_in`, with the plain views written in, by their names in the catalog (each once, in order).
async fn writing_in(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<(String, Vec<String>)> {
    let (text, read) = reads_in(lake, sql, scope).await?;
    Ok((first_said(lake, &text, scope).await.unwrap_or(text), read))
}

/// `sql` with the DISTINCT ON it is, or reads through columns alone, said as the window it means (`top::placed`): None without one, or where the
/// planner doesn't read both alike (`top::same_first`), and the view then keeps it as it is.
async fn first_said(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Option<String> {
    if !crate::text::contains_ci(sql, "distinct") {
        return None;
    }
    let mut q = crate::expander::parse_query(sql).ok()?;
    let on = crate::top::distinct_on(&mut q)?;
    let (was, new) = (crate::text::print(on), crate::top::placed(on)?);
    let ctx = session_for(lake, &was, "", None, scope).await.ok()?;
    let plan = |sql: String| {
        let ctx = ctx.clone();
        async move { Some(crate::engine::sql(&ctx, &crate::sys::planned(&sql).ok()?).await.ok()?.into_unoptimized_plan()) }
    };
    let (was, now) = (plan(was).await?, plan(crate::text::print(&new)).await?);
    if !crate::top::same_first(&was, &now) {
        return None;
    }
    *on = new;
    Some(crate::text::print(&q))
}

/// `writing_in`'s first half: the CTEs and the plain views as subqueries.
async fn reads_in(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<(String, Vec<String>)> {
    use datafusion::sql::sqlparser::ast::{Query, Statement, TableAlias, TableFactor, VisitorMut};
    use std::collections::HashMap;
    use std::ops::ControlFlow;
    if crate::text::contains_ci(sql, "match_recognize") {
        return Ok((sql.to_string(), vec![])); // (written in, its CTE would be a subquery before the pattern: `pattern::refused`'s case)
    }
    let Ok(mut parsed) = crate::parsed::once(sql) else { return Ok((sql.to_string(), vec![])) };
    let [Statement::Query(q)] = &mut parsed[..] else { return Ok((sql.to_string(), vec![])) };
    let views: HashMap<String, String> = crate::query::stored_views(lake, sql, false, scope).await?.into_iter().collect();
    if q.with.is_none() && views.is_empty() {
        return Ok((sql.to_string(), vec![])); // (nothing to write in: the text as written)
    }
    /// The CTEs in scope (innermost last), each its query (written in already) and its columns' names; the plain views by
    /// name; and, for each query entered, whether it opened a scope.
    struct In<'a> {
        scopes: Vec<HashMap<String, (Query, Vec<datafusion::sql::sqlparser::ast::TableAliasColumnDef>)>>,
        opened: Vec<bool>,
        views: &'a HashMap<String, String>,
        depth: usize,
        read: &'a std::cell::RefCell<Vec<String>>,
    }
    impl VisitorMut for In<'_> {
        type Break = anyhow::Error;
        fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<anyhow::Error> {
            // (a write in a WITH runs once, as a statement: a view that reruns its query can't hold one)
            if let Some((cte, write)) = q.with.as_ref().and_then(|w| w.cte_tables.iter().find_map(|c| crate::text::write_of(&c.query).map(|w| (c, w)))) {
                let name = crate::text::ident(&cte.alias.name);
                return ControlFlow::Break(coded("0A000", format!("WITH {name} AS ({write} …): a view can't hold a write, which runs once: run it in a statement of its own, and make the view over the table it writes")));
            }
            let open = q.with.as_ref().is_some_and(|w| !w.recursive);
            if let Some(with) = q.with.take_if(|w| !w.recursive) {
                let mut scope = HashMap::new();
                for cte in with.cte_tables {
                    let mut body = *cte.query;
                    self.scopes.push(scope.clone()); // (a CTE reads those before it)
                    let walked = crate::walk::visit_mut(&mut body, self);
                    self.scopes.pop();
                    walked?;
                    scope.insert(crate::text::ident(&cte.alias.name), (body, cte.alias.columns));
                }
                self.scopes.push(scope);
            }
            self.opened.push(open);
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<anyhow::Error> {
            if self.opened.pop() == Some(true) {
                self.scopes.pop();
            }
            ControlFlow::Continue(())
        }
        // (after its children: what it is replaced by is walked already, so a table inside a CTE that has the CTE's name is the table)
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<anyhow::Error> {
            let TableFactor::Table { name, alias, args: None, .. } = t else { return ControlFlow::Continue(()) };
            let n = crate::text::object(name);
            let shown = || name.0.last().and_then(|p| p.as_ident()).map_or_else(|| n.clone(), crate::text::ident);
            let cte = (name.0.len() == 1).then(|| self.scopes.iter().rev().find_map(|s| s.get(&n))).flatten();
            let (q, columns) = match cte {
                Some((q, columns)) => (q.clone(), columns.clone()),
                None => {
                    let Some((stored, text)) = self.views.get_key_value(&n).or_else(|| self.views.get_key_value(n.strip_prefix("public.").unwrap_or(&n))) else { return ControlFlow::Continue(()) };
                    if !self.read.borrow().contains(stored) {
                        self.read.borrow_mut().push(stored.clone());
                    }
                    if self.depth > 16 {
                        return ControlFlow::Break(coded("54001", format!("{n}: views read each other more than 16 deep")));
                    }
                    let mut q = match crate::expander::parse_query(text) {
                        Ok(q) => q,
                        Err(e) => return ControlFlow::Break(e.context(format!("the view {n}"))),
                    };
                    // (a plain view sees no CTE of the query that reads it)
                    let mut inner = In { scopes: vec![], opened: vec![], views: self.views, depth: self.depth + 1, read: self.read };
                    crate::walk::visit_mut(&mut q, &mut inner)?;
                    (q, vec![])
                }
            };
            // (a CTE's own column names, `WITH t(a, b) AS …`, go with it under whatever name it is read by)
            let alias = match alias.clone() {
                Some(a) if a.columns.is_empty() => Some(TableAlias { columns, ..a }),
                Some(a) => Some(a),
                None => Some(TableAlias { explicit: true, name: datafusion::sql::sqlparser::ast::Ident::new(shown()), columns, at: None }),
            };
            *t = TableFactor::Derived { lateral: false, subquery: Box::new(q), alias, sample: None };
            ControlFlow::Continue(())
        }
    }
    let read = std::cell::RefCell::new(vec![]);
    if let ControlFlow::Break(e) = crate::walk::visit_mut(q.as_mut(), &mut In { scopes: vec![], opened: vec![], views: &views, depth: 0, read: &read }) {
        return Err(e);
    }
    Ok((crate::text::print(q.as_ref()), read.into_inner()))
}

/// The table a view follows, by its name in this lake (`ddl::resolve`): refused 0A000 when it names another lake's.
pub(crate) async fn followed(lake: &Lake, table: &str) -> Result<String> {
    let (other, source) = crate::ddl::resolve(lake, table).await?;
    if other.is_some() {
        return Err(coded("0A000", "a view follows a table of this lake: name a table here, or make the view on that database's node"));
    }
    if let Some(f) = lake.cat.get::<TableMeta>(&table_key(&source)).await?.as_ref().and_then(|m| m.kept_by()) {
        return Err(TableMeta::kept_elsewhere(&source, f, "a view doesn't follow it: its rows aren't in Pondra's log"));
    }
    Ok(source)
}

/// The table a view's query follows: its first (`first_table`), or the first one whose changes or whose past that reads.
pub(crate) async fn source(lake: &Lake, sql: &str) -> Result<String> {
    let mut first = first_table(sql)?;
    while let Some(a) = apart(&first) {
        first = a.tables.into_iter().next().with_context(|| format!("a view follows a table: {} reads none", a.said))?;
    }
    followed(lake, &first).await
}

/// What a name of a view's query reads that isn't a table's rows as they come (`apart`).
pub(crate) struct Apart {
    /// The tables it reads, by their names there (each may be read apart too: a query read at a moment, of a table's changes).
    pub tables: Vec<String>,
    said: String,
    /// What it was read at; None for a table's changes.
    at: Option<crate::past_names::Spec>,
}

impl Apart {
    /// Whether what it gives may change with no row of the table the view follows: a table's changes, a moment worked out from the
    /// clock, or one still to come.
    pub(crate) async fn moves(&self, lake: &Lake, scope: &crate::rights::Scope) -> bool {
        match &self.at {
            None => true,
            Some(at) => crate::app::moves(&self.said) || crate::past::ahead(lake, at, scope).await,
        }
    }
}

/// `name` as the front names `changes(t)`, `t AT (…)` and `(SELECT …) AT (…)`: None for a table read as it is.
pub(crate) fn apart(name: &str) -> Option<Apart> {
    if let Some(t) = name.strip_prefix(crate::change_feed::PREFIX) {
        return Some(Apart { tables: vec![t.into()], said: format!("changes({t})"), at: None });
    }
    let spec = crate::past_names::Spec::of(name.starts_with("at:").then_some(name)?).ok()?;
    let said = crate::past_names::spelled(&format!("\"{name}\""));
    let tables = match &spec.query {
        Some(q) => crate::spmd::tables(q).unwrap_or_default(), // (its `table` is its alias)
        None => vec![spec.table.clone()],
    };
    Some(Apart { tables, said, at: Some(spec) })
}

/// Why no write's rows say what the query `sql` gives next: it follows a table's changes, or a table as it was, not its
/// rows as they come, or reads such beside them whose rows move (a join of `changes(t)`, of `t AT (OFFSET => …)`).
async fn reads_apart(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Option<String> {
    let (first, through) = crate::query::first_read(sql).ok()?;
    match through {
        // (the other side's rows would be added at every write)
        Some(crate::query::Through::Set) => return Some(format!("it reads {first} through a UNION, EXCEPT or INTERSECT, whose other side's rows are not {first}'s")),
        Some(crate::query::Through::Recursion) => return Some(format!("it reads {first} through a WITH RECURSIVE, whose rows come of its own rounds")),
        // (a row of them that meets none of the table's is one of the view's own under a LEFT JOIN)
        Some(crate::query::Through::Made) => return Some(format!("it reads {first} beside rows that no table keeps, which its FROM starts with")),
        None => {}
    }
    // (the rows that such a function made for the write before it are not the next one's)
    if let Some(f) = crate::rerun::moving_rows(lake, sql) {
        return Some(format!("{f}() answers otherwise as time passes"));
    }
    for n in crate::spmd::tables(sql)? {
        let Some(a) = apart(&n) else { continue };
        if n == first || a.moves(lake, scope).await {
            return Some(format!("it reads {}, not a table's rows as they come", a.said));
        }
    }
    None
}

/// A view's feed (ADR-026): the record a materialized view over another Kafka cluster's topic keeps beside its table
/// (`fd/{view}`). The statements keep it with its view (made, replaced, dropped, detached: `ddl`); the kafka extension
/// makes it (`Feeder`) and runs it (`feeds.rs`).
#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub struct Feed {
    pub topic: String, // the topic's table (an `ext:` name)
    pub sql: String,   // the view's query, over that table
    #[serde(default)]
    pub latest: bool, // start from the records written after the view was made (else the earliest kept)
    /// Held still until `ALTER MATERIALIZED VIEW … RESUME`: no node reads the topic for it. A clone's are (`branch::make`), and one
    /// made in a branch.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub suspended: bool,
    /// Its place in the topic was let go (`RESUME FROM …`): how many times, so a reader from before the last one ends, and where it
    /// started then. Beside `latest`, which its statement says: a project's plan would make the view again if RESUME changed that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub again: Option<(u64, ReadFrom)>,
}

impl Feed {
    /// Where it starts in a partition it took nothing of.
    pub fn starts(&self) -> ReadFrom { self.again.map_or(if self.latest { ReadFrom::Latest } else { ReadFrom::Earliest }, |(_, at)| at) }
}

pub const FEEDS: Of<Feed> = Of::new("fd/"); // (`f/` is the functions')
pub fn feed_key(view: &str) -> String { FEEDS.key(view) }

/// Where a feed resumed reads on from (`ALTER MATERIALIZED VIEW … RESUME FROM EARLIEST | LATEST`), not where it stopped.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum ReadFrom {
    Earliest,
    Latest,
}

/// A feed's record as a copy of its lake keeps it, a clone's or a restored backup's: suspended. None when it is already.
pub(crate) fn held(record: &[u8]) -> Result<Option<Vec<u8>>> {
    let feed: Feed = serde_json::from_slice(record)?;
    Ok((!feed.suspended).then(|| json(&Feed { suspended: true, ..feed })))
}

/// The format a lake with a suspended feed is at (`format::HELD_FEEDS`): a node from before would read the topic.
pub(crate) async fn feeds_may_hold(lake: &Lake) -> Result<()> {
    crate::format::require(lake, crate::format::HELD_FEEDS, "a suspended view of a topic").await.map_err(|e| coded("0A000", format!("{e:#}")))
}

/// Leader: `ALTER MATERIALIZED VIEW v SUSPEND | RESUME [FROM …]` of topic's view `name`, whose feed is `feed`. Resumed, it reads on
/// after the last record it took of each partition (one it took none of: from where it was made to start); with `from`, from there instead (its rows stay as they are).
pub(crate) async fn hold_feed(lake: &Lake, name: &str, mut feed: Feed, suspended: bool, from: Option<ReadFrom>) -> Result<serde_json::Value> {
    let sql = crate::objects::name_sql(name);
    ensure!(from.is_none() || feed.suspended, coded("55000", format!("{sql} is reading its topic: ALTER MATERIALIZED VIEW {sql} SUSPEND first, then RESUME FROM where it should start")));
    if suspended {
        feeds_may_hold(lake).await?;
    }
    feed.suspended = suspended;
    let offsets = match from {
        Some(at) => {
            feed.again = Some((feed.again.map_or(0, |(n, _)| n) + 1, at));
            crate::ddl::feed_offsets(lake, name).await?
        }
        None => vec![],
    };
    lake.cat.commit(vec![FEEDS.put(name, &feed)], &offsets).await?;
    crate::log::forget_producers(lake, offsets.into_iter().map(|k| k[2..].to_string())); // (`p/…`: an append from before is refused, and the first from here isn't)
    crate::jobs::records_changed(lake, FEEDS.prefix);
    Ok(serde_json::json!({"view": name, "suspended": suspended}))
}

/// What makes a topic's view: its table and its feed (`CREATE MATERIALIZED VIEW` over a topic, and a replace's trial).
/// Its extension adds it (`Feeders`); a build without it refuses such a view by name.
pub struct Feeder {
    #[allow(clippy::type_complexity)]
    pub create: for<'a> fn(&'a Lake, &'a str, &'a str, &'a str, &'a BTreeMap<String, String>) -> futures::future::BoxFuture<'a, Result<()>>,
}

/// The registry's maker of topics' views: one, or none.
#[derive(Default)]
pub struct Feeders(Option<&'static Feeder>);

impl crate::registry::Section for Feeders {
    const NAME: &'static str = "topics' views";
}

impl Feeders {
    pub fn set(&mut self, f: &'static Feeder) { self.0 = Some(f) }
}

/// The maker of topics' views, or why there is none.
pub fn feeder() -> Result<&'static Feeder> {
    crate::registry::get().find::<Feeders>().and_then(|f| f.0).ok_or_else(|| crate::registry::left_out("a view of a Kafka topic needs the Kafka door"))
}

/// The Kafka topic a materialized view's query reads, when the view is that topic's feed (`feeds::create`): its one
/// name outside the lake.
pub(crate) fn topic(sql: &str) -> Option<String> {
    match &crate::ext_names::names(sql)[..] {
        [t] if crate::ext_names::spec(t).is_some_and(|s| s.format == "kafka") => Some(t.clone()),
        _ => None,
    }
}

/// What a materialized view's query can't be, before it is planned (CREATE, EXPLAIN CREATE and a replace's try,
/// `explain_view::plans`): a call to nextval or setval, or a read of files outside the lake (a topic's feed is read
/// before this, `feeds::create`).
pub(crate) fn followable(sql: &str) -> Result<()> {
    numbers_nothing(sql)?;
    ensure!(crate::ext_names::names(sql).is_empty(), coded("0A000", "a materialized view follows the rows its tables take in, and files outside the lake take none: read them into a table (CREATE TABLE … AS, INSERT … SELECT) and follow that, or make a stored view (CREATE VIEW)"));
    Ok(())
}

/// No call to nextval or setval in a materialized view's query, nor in a plain view it reads (`create`, once those are written in):
/// the node works its rows out as itself, so it would move a sequence its maker may not.
fn numbers_nothing(sql: &str) -> Result<()> {
    ensure!(!crate::seq::calls(sql), coded("0A000", "a materialized view can't call nextval or setval: its rows are worked out again as its tables change, and would be numbered again (number the rows where they are written: an identity column, or DEFAULT nextval('s'))"));
    Ok(())
}

/// Register view `name` (leader only): its table gets the query's output columns; a GROUP BY
/// query makes it a merge table keyed by the group columns.
pub async fn create(lake: &Lake, name: &str, sql: &str, mut o: Options, scope: &crate::rights::Scope) -> Result<()> {
    // (a query an extension keeps another way, M8: one with measures keeps its grain's GROUP BY, and shows as written)
    let mut kept = None;
    for keep in crate::registry::get().find::<Keeps>().map_or(&[][..], |k| &k.0[..]) {
        if let Some(q) = keep(sql)? {
            kept = Some(q);
            break;
        }
    }
    if kept.is_some() {
        if o.emit.is_some() || o.sessions.is_some() || o.join.is_some() || o.once || o.history.is_some() || o.delete_when.is_some() || o.newest.is_some() || o.versions.is_some() {
            return Err(coded("0A000", "a materialized view with measures keeps them by its grain (its other columns): not with windows, sessions, a stream join, a key's newest row or history"));
        }
        o.defined = Some(sql.to_string());
    }
    let sql = kept.as_deref().unwrap_or(sql);
    // (planned in the node's time zone, as its rows are worked out: `derive_hook`)
    let (written_in, from) = crate::set::of_node(Box::pin(writing_in(lake, sql, scope))).await?; // (its CTEs and the plain views it reads, as subqueries: a view follows a table)
    numbers_nothing(&written_in)?;
    o.from = from.clone(); // (made with what `as_written` sets after it, so the view is whole in its first commit)
    o.written = (written_in != sql).then(|| sql.to_string());
    crate::set::of_node(Box::pin(made(lake, name, &written_in, sql, o, scope))).await?;
    if written_in != sql {
        as_written(lake, name, sql, from).await?;
    }
    Ok(())
}

/// What a view was made from, kept once it is made (audit 11-01 M5): the plain views written into its query, which can't
/// be replaced or dropped while it reads them (`made_from`), and its query as written, which `SHOW CREATE` and the listings
/// show (`View::query`). (A view that keeps each group or match once, or sessions, shows its query its own way: `once::written`.)
async fn as_written(lake: &Lake, name: &str, sql: &str, from: Vec<String>) -> Result<()> {
    let mut picked = None; // (the first of the two keys with an entry)
    for key in [view_key(name), view_key(&crate::once::open(name))] {
        if lake.cat.get::<View>(&key).await?.is_some() {
            picked = Some(key);
            break;
        }
    }
    let Some(key) = picked else { return Ok(()) };
    lake.cat.amend(&key, |old| {
        let Some(old) = old else { return Ok(None) }; // (gone)
        let mut v: View = serde_json::from_slice(old)?;
        let plain = v.once.is_none() && v.sessions.is_none() && v.matches.is_none();
        if v.from == from && (!plain || v.written.as_deref() == Some(sql)) {
            return Ok(None); // (made again, the same)
        }
        v.from = from;
        if plain {
            v.written = Some(sql.to_string());
        }
        Ok(Some(json(&v)))
    }).await?;
    forget(lake);
    Ok(())
}

/// The materialized views made from plain view `name` (`View::from`), as a refusal names them.
pub(crate) async fn made_from(lake: &Lake, name: &str) -> Result<Vec<String>> {
    Ok(VIEWS.all(&lake.cat).await?.into_iter().filter(|(_, v)| v.from.iter().any(|f| f == name)).map(|(view, _)| format!("materialized view {}", view.strip_suffix("$open").unwrap_or(&view))).collect())
}

/// `create`'s view, of its query with its CTEs and plain views written in (`sql`); `as_written` is the query as written.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn made<'a>(lake: &'a Lake, name: &'a str, sql: &'a str, as_written: &'a str, o: Options, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(made_body(lake, name, sql, as_written, o, scope))
}

/// `made`'s body, as its box polls it.
async fn made_body(lake: &Lake, name: &str, sql: &str, as_written: &str, o: Options, scope: &crate::rights::Scope) -> Result<()> {
    use crate::rules_of_change::{Rule, Step};
    if o.once {
        return crate::once::create(lake, name, sql, o, scope).await; // (`EMIT FINAL`)
    }
    let Options { mut emit, sessions, join, mut expect, history, delete_when, keep, lag_secs, moves, from, written: query_written, newest, versions, defined, .. } = o;
    // (a history view's deletes: a column of its rows saying which versions end their key; a view of each key's newest
    // row, its query ranking them, M10a: kept as its query as written says, `View::written`)
    let wrapped;
    let (sql, query_written) = match (&delete_when, &newest) {
        (_, Some(n)) => {
            ensure!(emit.is_none() && sessions.is_none() && join.is_none() && keep.is_none(), coded("0A000", "a view of each key's newest row keeps its query's rows as they change: not with windows, sessions or a stream join"));
            if !expect.is_empty() {
                return Err(coded("0A000", "checks on a view of each key's newest row come later: put them on a view of the rows before it, which it then follows"));
            }
            wrapped = newest_query(lake, sql, n, versions.as_ref(), scope).await?;
            (wrapped.as_str(), query_written.or_else(|| Some(as_written.to_string())))
        }
        (Some(w), None) => {
            wrapped = crate::objects::history_wrapped(w, &sql);
            (wrapped.as_str(), query_written)
        }
        (None, None) => (sql, query_written),
    };
    if let Some(v) = lake.cat.get::<View>(&view_key(name)).await? {
        let windows = |e: &Option<Emit>| e.as_ref().map(|e| (e.window.clone(), e.size_secs, e.lateness_secs, e.slide_secs));
        let gaps = |s: &Option<Sessions>| s.as_ref().map(|s| (s.time.clone(), s.gap_secs, s.lateness_secs, s.idle_secs));
        let joins = |j: &Option<Join>| j.as_ref().map(|j| (j.time.clone(), j.within_secs));
        let onces = |o: &Option<Once>| o.as_ref().map(|o| (o.bucket.clone(), o.lateness_secs, o.idle_secs, o.hop.clone()));
        let rules = |r: &[Expect]| r.iter().map(|e| (e.name.clone(), e.check.clone(), e.on)).collect::<Vec<_>>(); // (a whole-table rule's id is the view's own)
        let same = [sql, as_written].iter().any(|q| crate::headings::same(v.query(), q)) && windows(&v.emit) == windows(&emit) && gaps(&v.sessions) == gaps(&sessions) && joins(&v.join) == joins(&join) && rules(&v.expect) == rules(&expect) && onces(&v.once) == onces(&keep)
            && v.rerun.as_ref().and_then(|r| r.lag_secs) == lag_secs && v.rerun.as_ref().map(|r| &r.moves).unwrap_or(&Default::default()) == &moves
            && v.rerun.as_ref().and_then(|r| r.newest.as_ref()) == newest.as_ref() && v.rerun.as_ref().and_then(|r| r.versions.as_ref()) == versions.as_ref() && v.defined == defined;
        ensure!(same, coded("42P07", format!("view {name} already exists, with other SQL or options")));
        return Ok(()); // (asked again, the same: a notebook cell run twice)
    }
    ensure!(lake.cat.get::<TableMeta>(&table_key(name)).await?.is_none(), coded("42P07", format!("table {name} already exists")));
    crate::ddl::unclaimed(lake, name).await?;
    let (source, apart) = (source(lake, sql).await?, reads_apart(lake, sql, scope).await);
    if let Some(what) = apart.as_ref().filter(|_| sessions.is_some() || join.is_some()) {
        return Err(coded("0A000", format!("{what}, which a view that cuts sessions or joins streams needs: make {name} from the table itself, or without them")));
    }
    let src: TableMeta = lake.cat.get::<TableMeta>(&table_key(&source)).await?.with_context(|| format!("no table {source}"))?.logical(); // (SQL's names: ADR-022)
    // A view of a view: a flow (ADR-036 §1's pipeline). Its rows are derived from the other's in the
    // same flush, so in the same commit (`derive`). A GROUP BY view's table keeps partial rows,
    // combined as they are read: what follows it must combine them too (`merges`: a rollup).
    let upstream = lake.cat.get::<View>(&view_key(&source)).await?;
    let partial = upstream.is_some() && !src.merge.is_empty();
    ensure!(history.is_none() || (sessions.is_none() && join.is_none() && emit.is_none()), coded("0A000", "a history view keeps each version as it comes: not with windows, sessions or a stream join"));
    ensure!(expect.is_empty() || (sessions.is_none() && join.is_none() && emit.is_none()), coded("0A000", "checks test a view's rows as it writes them: a view that emits windows or sessions, or joins streams, writes them later. Put them on a view before it"));
    // (a view kept by key, or one that follows such a view row by row: its rows are replaced as their groups are worked out again)
    let replaced_by = replaced(lake, &source).await?;
    if let (Some(k), Some(_)) = (&replaced_by, &sessions) {
        return Err(kept_by_key(&source, k, name, "sessions"));
    }
    if let Some(s) = sessions {
        ensure!(emit.is_none() && join.is_none(), coded("0A000", "a view emits windows or sessions, or joins streams: keep one of them"));
        ensure!(!partial, coded("0A000", format!("{source} is a GROUP BY view, whose table keeps partial rows: sessions are cut from rows, so make {name} from {source}'s own source")));
        return create_sessions(lake, name, sql, source, &src, s, from, scope).await;
    }
    if let Some(j) = join {
        ensure!(emit.is_none(), coded("0A000", "a view emits windows or joins streams, not both: keep one of them"));
        ensure!(!partial, coded("0A000", format!("{source} is a GROUP BY view, whose table keeps partial rows: streams are joined row by row, so make {name} from {source}'s own source")));
        ensure!(lag_secs.is_none() && moves.is_empty(), coded("0A000", "a stream join pairs rows as they arrive: not on a schedule or after tasks"));
        return create_join(lake, name, sql, source, j, from, query_written, scope).await;
    }
    let planned = crate::sys::planned(sql)?;
    let ctx = session_for(lake, &planned, "", None, scope).await?;
    let plan = crate::star_names::made(crate::engine::sql(&ctx, &planned)).await?.logical_plan().clone();
    // (a table's columns are the types the query runs with, not the planner's: it types `1e15` as a negative scale)
    let typed = |p: &LogicalPlan| -> Result<Vec<(String, String)>> { Ok(crate::query::run_schema(&ctx, p)?.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect()) };
    let shown = typed(&plan)?; // (the view's columns, as it is read)
    if shown.is_empty() {
        return Err(coded("42P16", format!("materialized view {name} must have at least one column: its query gives none"))); // (`SELECT FROM t`)
    }
    crate::friendly::planned_twice(shown.iter().map(|(n, _)| n.as_str()))?; // (one of each name, 42701)
    let written = sql;
    // Its query run again (ADR-056, ADR-059) when the rows alone can't keep it, or when it moves at ticks: by
    // key when it can be (`median`, …), else whole (`ORDER BY … LIMIT`, a window, `now()`, …).
    let plain = emit.is_none() && keep.is_none() && history.is_none() && expect.is_empty();
    let rerun = |rule: Rule, why: Option<String>, how: Vec<String>| crate::rerun::create(lake, name, written, &source, &src, upstream.as_ref(), &plan, rule, why.unwrap_or_default(), how, lag_secs, moves.clone(), from.clone(), query_written.clone(), newest.clone(), versions.clone(), defined.clone(), scope); // (`way` says why whenever it runs the query again)
    // (a view that keeps a distinct count's or a percentile's sketch needs every node to know format::SKETCHES or
    // format::QUANTILES: one from before can't plan its functions. Until then it is made as before, its query run again, and CREATE says so; as JOINED_KEYS, 12-13 audit L11)
    let unsketched = match crate::rules_of_change::ChangeRules::get().sketched(&plan) {
        Some(needs) if !crate::format::reached(lake, needs).await.map_err(|e| coded("0A000", format!("{e:#}")))? => Some(needs),
        _ => None,
    };
    if let Some(needs) = unsketched {
        crate::routines::heard(crate::answer::Notice::notice(format!("{name} keeps {} once every node runs a release that knows the lake's format {needs}; until then its query runs again as changes come. Make it again then to keep its sketches", match needs {
            crate::format::SKETCHES => "a distinct count's sketch (approx_distinct, hll_accumulate, hll_combine)",
            _ => "a percentile's sketch (approx_percentile_cont, approx_median, approx_percentile_accumulate, approx_percentile_combine)",
        })));
    }
    // A GROUP BY whose answers need a last step (avg, HAVING, …): its table keeps the partial
    // query's rows, and reads finish them (`finish.rs`).
    let kept = async {
        ensure!(unsketched.is_none(), "{name} keeps sketches once every node knows the lake's format {}", unsketched.unwrap_or_default());
        let (sql, planned, plan, finish) = match finished(lake, &ctx, sql, &plan, scope).await? {
            Some((partial_sql, partial_plan, f, ordered)) => {
                ensure!(!partial, coded("0A000", format!("{source} is a GROUP BY view, whose table keeps partial rows: a view of it adds up its sums and counts (a rollup), or make {name} from {source}'s own source")));
                ensure!(emit.is_none(), coded("0A000", "a window view of avg, HAVING or an expression over aggregates: write it as GROUP BY <a time bucket> … EMIT FINAL"));
                ensure!(keep.is_none() || !ordered, coded("0A000", "EMIT FINAL keeps each group as it ends: ORDER BY and LIMIT when you read it"));
                (partial_sql.clone(), crate::sys::planned(&partial_sql)?.to_string(), partial_plan, Some(f))
            }
            None => (sql.to_string(), planned.to_string(), plan.clone(), None),
        };
        let (key, merge) = merges(&plan, partial.then_some((source.as_str(), &src)))?;
        Ok::<_, anyhow::Error>((sql, planned, plan, finish, key, merge))
    }.await;
    // (a keyed table's read folds each key's rows into its newest (`query::upsert_view`), out of its files and its log once
    // it has both, which is the table's own: how the view is kept is read off the query over the table's rows as they are
    // (B2), or a view made after the table's first flush ran whole, and one made before it didn't. A query that reads a
    // column of the system's isn't planned over those: read as it is)
    let plain_read = match (&kept, crate::rerun::unfollow(&src)) {
        (Ok((sql, ..)), Some(crate::rerun::Unfollow::Keyed)) if upstream.is_none() => over_plain(lake, sql, &source, &src, scope).await.ok(),
        _ => None,
    };
    // (its way: from a walk of its plan and what it reads of its source, kept from each change, by key or run whole, and
    // why, `rules_of_change::way`; made refuses an option where the check that picked it says)
    let mut seen = crate::rules_of_change::Source {
        name: source.clone(), meta: src.clone(), upstream: upstream.clone(), replaced_by: replaced_by.clone(),
        joins: crate::rerun::joins(lake, &plan, written, &source, scope).await.map(|_| ()).map_err(|e| format!("{e:#}")),
        ticks: moves.words(lag_secs).is_some(),
        apart,
        looked: false, // (below: a keyed source's)
        unfollowed: None, // (below, once its way is known)
        kept: kept.as_ref().map(|(_, _, p, _, _, m)| (plain_read.as_ref().unwrap_or(p).clone(), m.clone())).map_err(|e| e.to_string()),
    };
    // (a GROUP BY over joins kept by key at its ticks needs every node to know format::JOINED_KEYS (`rerun::create`): until
    // then it runs whole at each tick, as it did before #1651, and CREATE says so; 12-13 audit L11)
    let waits = seen.ticks && crate::rerun::over_joins(&plan) && crate::rules_of_change::fits_by_key(&plan, &seen)
        && !crate::format::reached(lake, crate::format::JOINED_KEYS).await.map_err(|e| coded("0A000", format!("{e:#}")))?;
    seen.ticks &= !waits;
    if let Some(words) = moves.words(lag_secs).filter(|_| waits) {
        crate::routines::heard(crate::answer::Notice::notice(format!("{name} reads more than one table: it is worked out by key at each tick ({words}) once every node runs a release that knows the lake's format {}; until then its whole query runs again at each tick. Make it again then to work it out by key", crate::format::JOINED_KEYS)));
    }
    let can = !partial && replaced_by.is_none() && upstream.as_ref().is_none_or(|u| u.ids) && emit.is_none() && history.is_none();
    if let (true, Ok((_, planned, _, _, _, merge)), Ok((read, _)), None) = (can && newest.is_none(), &kept, &seen.kept, &upstream) {
        seen.looked = looked(lake, Some(name), written, planned, &source, &src, read, merge, can, !expect.is_empty(), scope).await?;
    }
    let mut way = crate::rules_of_change::way(&plan, &seen);
    if let Some(o) = &keep {
        crate::once::by_its_time(&plan, o, &source)?;
    }
    if let (Some(o), Some(u)) = (&keep, upstream.as_ref().filter(|u| by_source(u, &src))) {
        return Err(coded("0A000", format!("{source} joins {}, so a write to {} changes rows {source} has, and EMIT FINAL keeps each group once: write that join in {}'s own query (SELECT … FROM a JOIN b ON … GROUP BY … EMIT FINAL), whose open groups take such a write", u.looks_up.join(", "), if u.looks_up.len() == 1 { "it" } else { "one of them" }, o.into)));
    }
    // (a view kept from each change that reads a table beside its source no write's rows reach runs whole (`Source::unfollowed`),
    // and `way` is asked again with that. Only for a plain view that isn't a newest-row one (`looks_up_of` mustn't plan its
    // query) and isn't scheduled: a view with history, checks, EMIT FINAL or windows looks such a table up as each row
    // arrives, which the view says once; EMIT FINAL's only one no write's rows reach, as a view's or another lake's table)
    if way.step.is_none() && newest.is_none() && moves.words(lag_secs).is_none() {
        if let Ok((_, planned, _, _, _, merge)) = &kept {
            if plain {
                if let Some(why) = crate::views::unfollowed(lake, Some(name), written, planned, &source, merge, can, !expect.is_empty(), scope, &plan).await? {
                    seen.unfollowed = Some(why);
                    way = crate::rules_of_change::way(&plan, &seen);
                }
            } else {
                for t in crate::views::unread_beside(lake, Some(name), written, planned, &source, merge, can, !expect.is_empty(), scope, &plan).await? {
                    crate::routines::heard(crate::answer::Notice::notice(format!("{name} looks {t} up as each row of {source} arrives: a later change of {t} doesn't reach the rows it has")));
                }
            }
        }
    }
    let how = crate::rules_of_change::told(&way.nodes); // (G1f: its nodes' rules, as pondra.flows and EXPLAIN say them)
    // (a schedule on a view kept from each change: by key where it can be, else whole; made asks for it below, before `plan` is shadowed)
    let scheduled = moves.words(lag_secs).filter(|_| way.step.is_none()).map(|w| (w, crate::rules_of_change::fits_by_key(&plan, &seen), crate::rules_of_change::said(&plan, &source)));
    let cause = way.cause.clone().unwrap_or_default();
    if way.step == Some(Step::Source) {
        if !plain {
            return Err(coded("0A000", format!("{cause}: make {name} from {source}'s own source, or let it run its query again (no windows, history or checks)")));
        }
        return rerun(way.view, way.reason, how).await;
    }
    if way.step == Some(Step::Keyed) {
        if !plain {
            return Err(coded("0A000", format!("{cause}: let {name} run its query again (no windows, history or checks)")));
        }
        return rerun(way.view, way.reason, how).await;
    }
    let (sql, planned, plan, finish, key, merge) = match kept {
        Ok(k) => k,
        // (what the rows alone can't keep: by key, if it can be; else run whole: `way`'s Step::Kept)
        Err(_) if plain => return rerun(way.view, way.reason, how).await,
        Err(e) => return Err(e),
    };
    // (a query that looks across its source's rows, which each write's rows alone can't answer)
    if way.step == Some(Step::Across) {
        if !plain {
            return Err(coded("0A000", format!("{cause}: a view kept from each write's rows can't answer it, and one that runs its query again can't have windows, EMIT FINAL, history or checks")));
        }
        return rerun(way.view, way.reason, how).await;
    }
    ensure!(newest.is_none(), coded("0A000", format!("{name}: a view of each key's newest row ranks its rows, so it is kept by key or run whole")));
    if let Some((words, by_key, said)) = scheduled {
        // (M17: one kept from each change that moves at ticks or after tasks: by key where it can be, else whole; a tick reads
        // at most what a run of the whole query reads)
        if !plain {
            return Err(coded("0A000", format!("{words}: {name} would be worked out again at each tick, by key or whole, which can't keep history or checks")));
        }
        let (rule, why) = match by_key {
            true => (Rule::ByKey, format!("{words}: the groups the commits since its last tick touched are worked out again")),
            false => {
                // (12-11 audit L4: no key to work out by, so each tick reruns the whole query and compares its rows: said at
                // CREATE, not only in EXPLAIN and pondra.flows)
                if !waits {
                    crate::routines::heard(crate::answer::Notice::notice(format!("{name} has no key to work out by: at each tick ({words}) its whole query is run again and its rows compared; a GROUP BY gives it keys")));
                }
                (Rule::Whole, format!("{words}: the whole query is run again at each tick"))
            }
        };
        return rerun(rule, Some(why), said).await;
    }
    let sql = sql.as_str();
    let columns = typed(&plan)?;
    if let Some((c, _)) = columns.iter().find(|(c, _)| crate::text::NAMES.contains(&c.as_str())) {
        bail!(coded("42701", format!("{c} is a system column of the view's own table: name it something else ({c} AS source{c})")));
    }
    // (row by row over a table, or over a view that is, or one kept by key, or a row view of the tables it joins (M18c),
    // whose rows change: then a row keeps its first source row's id)
    let ids = keeps_ids(plain_read.as_ref().unwrap_or(&plan), &merge, upstream.as_ref(), &src);
    // (its rows are replaced as their groups are worked out again: what follows must take them back: `way`'s
    // Step::Replaced when it can't)
    if let Some(k) = &replaced_by {
        let again = crate::rules_of_change::again(&source, k);
        if way.step == Some(Step::Replaced) && plain {
            return rerun(way.view, way.reason, how).await;
        }
        // (Step::Replaced is exactly "neither keeps ids nor takes rows back from sums and counts": `chosen`'s check)
        if way.step == Some(Step::Replaced) || emit.is_some() || keep.is_some() || history.is_some() {
            return Err(coded("0A000", format!("{again}: its rows are replaced as it works them out, so a view of it takes rows back: row by row, or a GROUP BY of sums and counts (with count(*)), or one without windows, EMIT FINAL, history or checks, which runs its query again itself")));
        }
    }
    if !expect.is_empty() && !merge.is_empty() {
        return Err(crate::codes::coded("0A000", format!("{name} is a GROUP BY view: its table keeps partial rows, so checks can't test its totals. Put them on the rows before it (a view of {source} without GROUP BY, which {name} then follows)")));
    }
    if let Some(h) = &history {
        ensure!(merge.is_empty(), coded("0A000", "a history view keeps every version of each key as it comes: no GROUP BY"));
        let has = |c: &str| columns.iter().any(|(n, _)| n == c);
        if let Some(c) = h.key.iter().chain([&h.sequence_by]).find(|c| !has(c)) {
            bail!(coded("42703", format!("{c}: PRIMARY KEY ({}) and sequence_by = {} name columns the view's query gives", h.key.join(", "), h.sequence_by)));
        }
        let (start, end) = (crate::versions::START, crate::versions::END);
        ensure!(!has(start) && !has(end), coded("42701", format!("{start} and {end} are a history view's own columns: name yours something else")));
    }
    if finish.is_some() {
        // (0.32 would read its partial rows as the view's: ADR-055)
        crate::format::require(lake, 2, "a materialized view that works its answers out as it is read (avg, stddev, HAVING, …)").await?;
    }
    // (a uuid, json or jsonb column, as CREATE TABLE … AS keeps it; a view with a last step (DISTINCT, avg, HAVING) keeps the
    // columns of its partial query, `sql`, which its table names: their types are that query's, so its keys keep theirs too)
    let sql_types = {
        let names: Vec<String> = columns.iter().map(|(c, _)| c.clone()).collect();
        let query = if finish.is_none() { written } else { sql };
        crate::write::query_types(lake, query, &names, crate::query::run_schema(&ctx, &plan)?.fields(), scope).await
    };
    let mut meta = { let mut entry = TableMeta::made(crate::store::Made { columns, sql_types: sql_types.clone(), ..Default::default() }); entry.key = key; entry.merge = merge; entry.publish = default_publish(); entry.ids = true; entry.struct_ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry.marks = Some(crate::log::new_marks()); entry.history = history; entry.finish = finish.clone(); entry.null_sums = null_sums(&not_null_read(lake, &plan).await?); entry };
    meta.publish = meta.publish.iter().filter(|f| crate::outside::refused(&meta, f).is_none()).cloned().collect(); // (said by `ddl`: `outside::left_out`)
    if !expect.is_empty() {
        // (a whole-table rule's running totals follow a view whose rows only come and go: not one that replaces them)
        let replaces = match () {
            _ if keep.is_some() => Some("EMIT FINAL writes each group once, as it ends"),
            _ if meta.history.is_some() => Some("a history view works its rows' __start_at and __end_at out as it is read"),
            _ if !meta.key.is_empty() => Some("its rows are kept by key, a key's new row replacing its old one"),
            _ => None,
        };
        expectations(lake, name, &source, &planned, &meta, &expect, replaces, scope).await?;
        for e in expect.iter_mut().filter(|e| crate::rules::whole::is_whole(e)) {
            e.id = uuid::Uuid::new_v4().to_string(); // (its running totals' table: the view's other checks count under its filling's id)
        }
        crate::format::require(lake, crate::rules::whole::format(&expect), "a view's EXPECT or ON VIOLATION DROP ROW checks").await?;
    }
    // (the tables it looks up as writes arrive, once `way` keeps it from each change: a row view of joins and a GROUP BY
    // view of any joins, M18b, M18c, F2. Never read before: a view run again may read what no plan of its tables holds)
    let (rows, looks_up) = looks_up_of(lake, Some(name), written, &planned, &source, &meta.merge, can, !expect.is_empty(), scope).await?;
    if !looks_up.is_empty() {
        crate::format::require(lake, crate::format::RESETS, "a view that joins tables").await?;
        meta.resets = !rows;
    }
    // (a row view of the tables it joins, or a row view of one, has its `$deleted` from the start, as a change makes an
    // append table's (`change::companion`): the rows a write takes back go there, whichever table it writes)
    let mut deleted = None;
    if (rows && !looks_up.is_empty()) || (ids && upstream.as_ref().is_some_and(|u| by_source(u, &src))) {
        let mut d = TableMeta::with_list(crate::store::Stored::replaced(meta.list()));
        d.starts_at(lake.visible(), crate::log::now_ms()); d.ids = true;
        (meta.changed, meta.past_from) = (true, meta.past_from.or(Some((0, 0))));
        deleted = Some((table_key(&crate::sys::deleted(name)), json(&d)));
    }
    let mut puts: Vec<_> = std::iter::once((table_key(name), json(&meta))).chain(deleted).collect();
    // (the tables it joins: their INSERTs carried out as changes, under the lake's lock; a keyed table it follows: its changes
    // carried out on the leader, which hands the view the rows they replace)
    let keyed = matches!(crate::rerun::unfollow(&src), Some(crate::rerun::Unfollow::Keyed)) && upstream.is_none();
    if keyed && !src.taken_back {
        crate::format::require(lake, crate::format::TAKEN_BACK, "a view of a keyed table kept from each change").await?;
    }
    let flagged: std::collections::BTreeSet<&String> = looks_up.iter().chain(keyed.then_some(&source)).collect();
    for t in flagged {
        let mut m: TableMeta = lake.cat.get(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
        let (joins, follows) = (looks_up.contains(t), keyed && *t == source);
        if (joins && !m.looked_up) || (follows && !m.taken_back) {
            (m.looked_up, m.taken_back) = (m.looked_up || joins, m.taken_back || follows);
            puts.push((table_key(t), json(&m)));
        }
    }
    puts.extend(checked_tables(lake, &expect, meta.retention_secs, Some(&meta.schema()?)).await?); // (with its whole-table rules' totals, empty: its filling adds the rows there)
    if let Some(e) = &mut emit {
        let is_time = meta.columns().any(|(c, t)| *c == e.window && t.starts_with("Timestamp"));
        ensure!(meta.key.contains(&e.window) && is_time, coded("42P17", format!("emit: the window column must be a GROUP BY timestamp (date_bin(…) AS {})", e.window)));
        e.time = event_time(&plan, &e.window).filter(|t| timestamp(&src, t));
        ensure!(e.time.is_some(), coded("42P17", format!("emit: the window must be cut from a timestamp column of {source}: date_bin(INTERVAL '1 minute', ts) AS {}", e.window)));
        let columns = meta.columns().filter(|(c, _)| *c != "_deleted").map(|(c, t)| (c.to_string(), t.to_string())).collect();
        puts.push((table_key(&format!("{name}_final")), json(&{ let mut entry = TableMeta::made(crate::store::Made { columns, sql_types: sql_types.clone(), ..Default::default() }); entry.publish = default_publish(); entry.ids = true; entry.struct_ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry })));
    }
    if let Some(o) = &keep {
        // (`EMIT FINAL`: its groups kept here, as any GROUP BY view's; each once in `o.into`, made with it)
        ensure!(!partial, coded("0A000", format!("{source} is a GROUP BY view, whose table keeps partial rows: make {} from {source}'s own source", o.into)));
        ensure!(meta.key.contains(&o.column), coded("42P17", format!("EMIT FINAL: {} is the view's window, so it is one of its GROUP BY columns", o.column)));
        if o.hop.is_some() {
            // (each window added up from its panes, `once::windows`)
            let adds = |c: &str| meta.key.iter().any(|k| k == c) || matches!(meta.merge.get(c).map(String::as_str), Some("count" | "sum" | "min" | "max" | "hll_combine" | "approx_percentile_combine"));
            if !(finish.is_none() && meta.columns().all(|(c, _)| c == "_deleted" || adds(c))) {
                return Err(coded("0A000", "HOP adds each window up from its panes: count, sum, min, max, hll_accumulate and approx_percentile_accumulate (an average: its sum and count, divided as you read it; approx_distinct: hll_estimate of its hll_accumulate; a percentile: approx_percentile_estimate of its approx_percentile_accumulate)"));
            }
        }
        let columns: Vec<(String, String)> = shown.iter().filter(|(c, _)| c != "_deleted").cloned().collect(); // (finished, if it is)
        let shown_names: Vec<String> = shown.iter().map(|(c, _)| c.clone()).collect();
        let sql_types = crate::write::query_types(lake, written, &shown_names, crate::query::run_schema(&ctx, &plan)?.fields(), scope).await;
        puts.push((table_key(&o.into), json(&{ let mut entry = TableMeta::made(crate::store::Made { columns, sql_types, ..Default::default() }); entry.publish = default_publish(); entry.ids = true; entry.struct_ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry })));
        if lake.cat.get::<TableMeta>(&table_key(EXPECTED)).await?.is_none() && !puts.iter().any(|(k, _)| *k == table_key(EXPECTED)) {
            puts.push((table_key(EXPECTED), json(&expected_table(lake))));
        }
    }
    let made_id = uuid::Uuid::new_v4().to_string();
    let id = new_id(lake, &made_id).await?;
    let fill = Some(Fill { id: made_id.clone(), upto: None }); // (from the rows already there)
    // (a plain view keeps its query as written, as `as_written` sets it; a view that finishes its answers as it reads them keeps the whole query)
    let written = match query_written {
        Some(w) if keep.is_none() => Some(w),
        _ => finish.is_some().then(|| written.to_string()),
    };
    puts.push((view_key(name), json(&View { object_id: Default::default(), source, sql: sql.into(), emit, sessions: None, ids, join: None, fill, expect, once: keep, written, rerun: None, matches: None, from, authored: None, looks_up, defined, id, how })));
    lake.cat.commit(puts, &[]).await
}

/// The tables view `name` (its query as written, `written`, as `planned` plans it, and the columns `merge` adds up) looks
/// up as each write arrives (`View::looks_up`, M18b), with `rows`: whether it is a row view of joins (M18c,
/// `rules_of_change::plain_joins`). Else none: `can` is false when something else stops it (a source of partial rows or
/// worked out as it is read, a view kept by key, one of each key's newest row, a view without ids, windows or
/// history: never a view run again, whose query's shape this reads), and `checks` says it has EXPECT checks, which only a
/// row view's rows can test. Each of this lake, not a view's, read whole (`followable_tables`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn looks_up_of(lake: &Lake, name: Option<&str>, written: &str, planned: &str, source: &str, merge: &BTreeMap<String, String>, can: bool, checks: bool, scope: &crate::rights::Scope) -> Result<(bool, Vec<String>)> {
    if !can {
        return Ok((false, vec![])); // (nor is its query's shape read: a source worked out as it is read has columns no table holds)
    }
    let rows = merge.is_empty() && match crate::rerun::shape(lake, planned, source, None, scope).await? {
        Some(p) => crate::rules_of_change::plain_joins(&p, Some(source)),
        None => false,
    };
    if (merge.is_empty() && !rows) || (checks && !rows) {
        return Ok((rows, vec![]));
    }
    Ok((rows, followable_tables(lake, written, source, name).await?))
}

/// Whether a view of the keyed table `source` (`src`) joined to others is kept as one of a table with no key is (`Source::looked`):
/// it follows the tables it joins, and its joins say which of its rows a write changes (`plain_joins`), so that no write of a row has
/// every group worked out again. `kept`: the plan its table keeps; a view of `source` alone needs none of this. One whose query has no
/// shape of its own (it reads the source's system columns, say) runs whole.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn looked(lake: &Lake, name: Option<&str>, written: &str, planned: &str, source: &str, src: &TableMeta, kept: &LogicalPlan, merge: &BTreeMap<String, String>, can: bool, checks: bool, scope: &crate::rights::Scope) -> Result<bool> {
    if !matches!(crate::rerun::unfollow(src), Some(crate::rerun::Unfollow::Keyed)) || alone(kept, true) {
        return Ok(false);
    }
    let Some(shape) = crate::rerun::shape(lake, planned, source, None, scope).await.ok().flatten() else { return Ok(false) };
    if !crate::rules_of_change::plain_joins(&shape, merge.is_empty().then_some(source)) {
        return Ok(false);
    }
    Ok(!looks_up_of(lake, name, written, planned, source, merge, can, checks, scope).await?.1.is_empty())
}

/// The tables view `name` (its query `sql`) reads besides its source: each of this lake, not a view's, read whole (no
/// partial rows, history or last step), with row ids or a key, by which a write's old rows are matched, and no TTL, past which a
/// row goes without a write. Else none (it reads anything else: a file, another lake's table, a view).
pub(crate) async fn followable_tables(lake: &Lake, sql: &str, source: &str, name: Option<&str>) -> Result<Vec<String>> {
    let (read, elsewhere) = crate::rerun::reads(lake, sql, source).await?;
    let mut joined: Vec<String> = read.into_iter().filter(|t| t != source && Some(t.as_str()) != name).collect();
    joined.sort();
    joined.dedup();
    if elsewhere {
        return Ok(vec![]);
    }
    for t in &joined {
        let Some(m) = lake.cat.get::<TableMeta>(&table_key(t)).await? else { return Ok(vec![]) };
        let whole = m.merge.is_empty() && m.finish.is_none() && m.history.is_none() && m.ttl.is_none() && (m.ids || !m.key.is_empty());
        if !whole || lake.cat.get::<View>(&view_key(t)).await?.is_some() {
            return Ok(vec![]);
        }
    }
    Ok(joined)
}

/// The tables a view reads beside its source that no write's rows reach, so a change of one says nothing of the rows it
/// changes here (`Source::unfollowed`): this lake's tables it reads (`rerun::moving_reads`, through stored views, and not at a
/// moment gone by), less the source, the view itself, the tables `looks_up_of` follows, and those read only under the right
/// side of an as-of join (`asof_only`).
pub(crate) async fn unread_beside(lake: &Lake, name: Option<&str>, written: &str, planned: &str, source: &str, merge: &BTreeMap<String, String>, can: bool, checks: bool, scope: &crate::rights::Scope, plan: &LogicalPlan) -> Result<Vec<String>> {
    let (read, _) = crate::rerun::moving_reads(lake, written, source, scope).await?;
    let (_, looks_up) = looks_up_of(lake, name, written, planned, source, merge, can, checks, scope).await?;
    Ok(read.into_iter().filter(|t| t != source && Some(t.as_str()) != name && !looks_up.contains(t) && !asof_only(plan, t)).collect())
}

/// Why a view kept from each change can't follow a table it reads beside its source (`Source::unfollowed`): the first one
/// `unread_beside` finds, in words that say what it is. None when every table it reads is followed.
pub(crate) async fn unfollowed(lake: &Lake, name: Option<&str>, written: &str, planned: &str, source: &str, merge: &BTreeMap<String, String>, can: bool, checks: bool, scope: &crate::rights::Scope, plan: &LogicalPlan) -> Result<Option<String>> {
    let left = unread_beside(lake, name, written, planned, source, merge, can, checks, scope, plan).await?;
    Ok(left.first().map(|t| format!("{t} is read in a subquery, or is a view, a table with a TTL or one no write's rows can be matched in, so a change of it says nothing of the rows it changes here")))
}

/// Whether `plan` reads table `t` only under the right side of an as-of join (`asof::marked`), and in no subquery: such rows
/// are looked up as they are, which the docs say (the late quotes an as-of join counts), so `t` is not left to run whole for.
fn asof_only(plan: &LogicalPlan, t: &str) -> bool {
    use datafusion::common::tree_node::Transformed;
    use datafusion::logical_expr::EmptyRelation;
    let of = crate::query::table_ref(t);
    let reads = |p: &LogicalPlan| crate::optimize::any_step(p, &mut |x| crate::rerun::names(x, &of));
    // (the plan with each as-of join's right side emptied: what is left reads `t` outside those sides, or not at all)
    let Ok(outside) = crate::optimize::plans_up(plan.clone(), &mut |p| {
        Ok(match p {
            LogicalPlan::Join(mut j) if crate::asof::marked(&j) => {
                let schema = j.right.schema().clone();
                j.right = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation { produce_one_row: false, schema }));
                Transformed::yes(LogicalPlan::Join(j))
            }
            p => Transformed::no(p),
        })
    }) else { return false };
    reads(plan) && !reads(&outside)
}

/// The entries of the tables view `name` joined (`View::looks_up`) that no other view joins, and of the keyed table it followed
/// (`TableMeta::taken_back`) if no other view kept from each change follows it, once it is dropped or detached: their INSERTs,
/// and that table's changes, are plain appends again.
pub(crate) async fn unlooked(lake: &Lake, name: &str, v: &View) -> Result<Vec<(String, Vec<u8>)>> {
    let source: Option<TableMeta> = lake.cat.get::<TableMeta>(&table_key(&v.source)).await?.filter(|m| m.taken_back);
    if v.looks_up.is_empty() && source.is_none() {
        return Ok(vec![]);
    }
    let views = VIEWS.all(&lake.cat).await?;
    let others = || views.iter().filter(|(view, _)| view != name).map(|(_, o)| o);
    let mut puts = vec![];
    for t in v.looks_up.iter().filter(|t| !others().any(|o| o.looks_up.contains(t))) {
        if let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(t)).await? {
            m.looked_up = false;
            puts.push((table_key(t), json(&m)));
        }
    }
    if let Some(mut m) = source.filter(|_| !others().any(|o| o.inline() && o.source == v.source)) {
        if let Some(at) = puts.iter().position(|(k, _)| *k == table_key(&v.source)) {
            m.looked_up = false; // (it joined it too: one entry)
            puts.remove(at);
        }
        m.taken_back = false;
        puts.push((table_key(&v.source), json(&m)));
    }
    Ok(puts)
}

/// Whether two of a split's `keys` are one expression once planned: the first `keys` of the first GROUP BY on the partial
/// query's way down (a projection over it; the planner adds after them what they determine).
fn keys_repeat(plan: &LogicalPlan, keys: usize) -> bool {
    match plan {
        LogicalPlan::Aggregate(a) => a.group_expr.iter().take(keys).collect::<std::collections::HashSet<_>>().len() < keys,
        _ => plan.inputs().first().is_some_and(|p| keys_repeat(p, keys)),
    }
}

/// A GROUP BY query whose answers need a last step, split (`finish.rs`): the query its table keeps,
/// planned; how reads finish it, each column as the query types it; and whether it orders or cuts
/// its answers (ORDER BY, LIMIT).
pub(crate) async fn finished(lake: &Lake, ctx: &datafusion::prelude::SessionContext, sql: &str, plan: &LogicalPlan, scope: &crate::rights::Scope) -> Result<Option<(String, LogicalPlan, crate::finish::Finish, bool)>> {
    let names: Vec<String> = plan.schema().fields().iter().map(|f| f.name().clone()).collect();
    let aggregates = ctx.state().aggregate_functions().keys().cloned().collect();
    use datafusion::sql::sqlparser::ast;
    // (which column of its FROM a name of the query is)
    let from = top_aggregate(plan).map(|a| a.inputs()[0].schema().clone());
    let place = |e: &ast::Expr| {
        let part = crate::text::ident;
        let (table, column) = match e {
            ast::Expr::Identifier(i) => (None, part(i)),
            ast::Expr::CompoundIdentifier(p) => {
                let (column, table) = p.split_last()?;
                (Some(crate::query::table_ref(&table.iter().map(part).collect::<Vec<_>>().join("."))), part(column))
            }
            _ => return None,
        };
        from.as_ref()?.index_of_column_by_name(table.as_ref(), &column)
    };
    let Some(mut split) = crate::finish::split(sql, &names, &aggregates, true, &place)? else { return Ok(None) };
    // (an average or a variance kept as its query's own state needs the lake's format 7, which a node from before can't
    // merge: while one runs, the view keeps a sum and a count, or moments, as before, and answers as views did then)
    if split.parts && crate::format::require(lake, crate::fvar::PARTS_FORMAT, "a materialized view that keeps avg, var or stddev as its query's own state").await.is_err() {
        split = crate::finish::split(sql, &names, &aggregates, false, &place)?.context("the view's query, split again")?;
    }
    let planned = crate::sys::planned(&split.partial)?;
    let partial = crate::engine::sql(&session_for(lake, &planned, "", None, scope).await?, &planned).await?.logical_plan().clone();
    // (one column written two ways (`q, b.q`; `q, Q`) is two keys of the split and one value: a table with it twice would keep
    // a hidden count and refuse every DELETE, so the view is kept whole, as a query that can't be split is)
    if keys_repeat(&partial, split.keys) {
        return Ok(None);
    }
    let schema = std::sync::Arc::new(crate::query::run_schema(ctx, &partial)?.as_arrow().clone());
    // (planned over an empty table of the partial rows: a column typed otherwise than the query's is cast)
    let aux = datafusion::prelude::SessionContext::new_with_state(ctx.state());
    aux.register_table(crate::finish::PARTIAL, std::sync::Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![]])?))?;
    let mut sql = split.finish(&schema, &[]);
    let answers = aux.sql(&sql).await.with_context(|| format!("the view's answers from its partial rows: {sql}"))?;
    // (a day or a text of a TIMESTAMPTZ, `max(at)::DATE`, would be worked out as the view is read, in each reader's time zone: a view's rows are
    // the node's, so its query runs again whole or by key)
    if crate::zones::clocked(answers.logical_plan(), &aux.state())? {
        return Ok(None);
    }
    let got = crate::query::run_schema(&aux, answers.logical_plan())?;
    let want = crate::query::run_schema(ctx, plan)?;
    let casts: Vec<Option<String>> = got.fields().iter().zip(want.fields()).map(|(g, w)| (g.data_type() != w.data_type()).then(|| w.data_type().to_string())).collect();
    if casts.iter().any(Option::is_some) {
        sql = split.finish(&schema, &casts);
    }
    let columns = want.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    Ok(Some((split.partial.clone(), partial, crate::finish::Finish { sql, columns, ..Default::default() }, split.ordered)))
}

/// `pondra$expectations`: what each view's expectations failed, and its late rows (`once::late`).
/// The entries a commit that makes an object with `expect` puts too, where they aren't yet: `pondra$expectations`, which
/// counts the rows that broke them, and `pondra$rejects` (with `secs` of retention at least), which keeps the rows a check
/// left out (`rejects::made`). A view's and a table's alike; a table's (`rows`, its rows' schema) whole-table rules' hidden
/// tables too, which its writes add their running totals to (`rules::whole::kept_in`).
pub(crate) async fn checked_tables(lake: &Lake, expect: &[Expect], secs: Option<u64>, rows: Option<&datafusion::arrow::datatypes::SchemaRef>) -> Result<Vec<(String, Vec<u8>)>> {
    let mut puts = vec![];
    if !expect.is_empty() && lake.cat.get::<TableMeta>(&table_key(EXPECTED)).await?.is_none() {
        puts.push((table_key(EXPECTED), json(&expected_table(lake))));
    }
    if expect.iter().any(|e| e.on != OnViolation::Keep) {
        puts.extend(crate::rejects::made(lake, secs).await?); // (the rows they drop are kept there)
    }
    if let Some(rows) = rows {
        for e in expect {
            puts.extend(rule_table(lake, e, rows, None).await?);
        }
    }
    Ok(puts)
}

/// A whole-table rule's hidden table (`rules::whole::kept_in`), for a table of rows `rows`; None for a rule over its rows.
/// With `from`, the table it is added to, its totals start at the rows that table has now (a file of their partial row),
/// which the caller reads with no write to it in flight (`locks::close`).
pub(crate) async fn rule_table(lake: &Lake, e: &Expect, rows: &datafusion::arrow::datatypes::SchemaRef, from: Option<&str>) -> Result<Option<(String, Vec<u8>)>> {
    use crate::rules::whole;
    let base = crate::defaults::base();
    let Some(w) = (e.on == OnViolation::Keep).then(|| whole::of(&e.check, base)).transpose()?.flatten() else { return Ok(None) };
    let p = whole::Partials::plan(base, rows, &w)?;
    let name = whole::table(&e.id);
    let mut meta = whole::kept_in(&w, &p, lake.visible())?;
    if let Some(from) = from {
        let sql = format!("WITH {} AS (SELECT * FROM {}) {}", whole::SOURCE, crate::write::sql_name(from), w.split.partial);
        let totals = crate::engine::sql(&crate::constraints::every_row(lake, &sql, lake.visible()).await?, &sql).await?.collect().await?;
        if let Some(t) = totals.iter().find(|b| b.num_rows() > 0) {
            meta.files.extend(crate::tier::write_file(lake, &name, &[p.started(t)?], &meta.key).await?); // (none for an empty table)
        }
    }
    Ok(Some((table_key(&name), json(&meta))))
}

pub(crate) fn expected_table(lake: &Lake) -> TableMeta {
    let s = |c: &str| (c.to_string(), "Utf8".to_string());
    let columns = vec![s("view"), s("id"), s("expectation"), s("action"), ("failed".into(), "Int64".into())];
    let key = ["view", "id", "expectation", "action"].map(String::from).to_vec();
    { let mut entry = TableMeta::with_columns(columns); entry.key = key; entry.merge = [("failed".to_string(), "sum".to_string())].into(); entry.tiered = lake.visible(); entry }
}

/// A new view's expectations: each a condition over its columns; and one that fails a write
/// (`FAIL`) refuses the view if rows already there break it (they would fill it).
/// A whole-table rule (an EXPECT over the view's aggregates, `rules::whole`) is planned over its columns, and refused, saying
/// why, where the view `replaces` its rows.
#[allow(clippy::too_many_arguments)]
async fn expectations(lake: &Lake, name: &str, source: &str, planned: &str, meta: &TableMeta, expect: &[Expect], replaces: Option<&str>, scope: &crate::rights::Scope) -> Result<()> {
    let empty = RecordBatch::new_empty(meta.typed_schema()?); // (as `expected` plans them)
    let base = crate::defaults::base();
    let mut names = std::collections::HashSet::new();
    for e in expect {
        ensure!(names.insert(e.name.to_lowercase()), coded("42710", format!("{name} has two checks named {}", e.name)));
        let what = || format!("check {} of {name}: EXPECT ({})", e.name, e.check);
        if let (OnViolation::Keep, Some(w)) = (e.on, crate::rules::whole::of(&e.check, base).with_context(what)?) {
            if let Some(why) = replaces {
                return Err(crate::codes::coded("0A000", format!("EXPECT ({}) on {name}: {why}, so a whole-table rule's running totals can't follow it. Put the rule on a row-by-row view of it", e.check)));
            }
            crate::rules::whole::Partials::plan(base, &empty.schema(), &w).with_context(what)?;
            continue;
        }
        if let Some(err) = crate::rules::not_a_row_rule(&e.check, "check constraint") {
            return Err(err.context(format!("check {} of {name}", e.name)));
        }
        crate::rules::fit::breaking(crate::defaults::base(), &empty, &e.check).with_context(|| format!("check {} of {name}: CHECK ({})", e.name, e.check))?;
        if e.on == OnViolation::Fail {
            let sql = format!("SELECT count(*) AS n FROM ({planned}) AS _v WHERE NOT ({})", e.check);
            let rows = crate::engine::sql(&session_for(lake, &sql, "", None, scope).await?, &sql).await?.collect().await?;
            let n = rows.first().and_then(|b| b.column(0).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>()).map_or(0, |c| c.value(0));
            if n != 0 {
                // (Postgres's check_violation, as a row a write adds that breaks it is refused)
                return Err(crate::codes::coded("23514", format!("{n} of the rows {source} has now would break check {} of {name}, CHECK ({}): fix them first, or make it ON VIOLATION DROP ROW", e.name, e.check)));
            }
        }
    }
    Ok(())
}

/// Was this error a row refused by a CHECK or an expectation?
fn refused(e: &anyhow::Error) -> bool { crate::codes::violates(e) }

/// A row-by-row view's rows taken back (`{view}$deleted`), less those its expectations never let
/// in: a view that adds them up must not take back what it never had.
fn let_in(v: &View, meta: &TableMeta, rows: RecordBatch) -> Result<RecordBatch> {
    let mut keep = vec![true; rows.num_rows()];
    let typed = meta.typed_rows(rows.clone())?; // (as `expected` reads them)
    for e in v.expect.iter().filter(|e| e.on != OnViolation::Keep) {
        let bad = crate::rules::fit::breaking(crate::defaults::base(), &typed, &e.check)?;
        keep.iter_mut().zip(bad.values().iter()).for_each(|(k, b)| *k &= !b);
    }
    Ok(match keep.iter().all(|k| *k) {
        true => rows,
        false => datafusion::arrow::compute::filter_record_batch(&rows, &keep.into())?,
    })
}

/// A view's new rows through its expectations (`rules::expected`): the rows it keeps; the parts that commit with them, a row
/// of `pondra$expectations` per expectation some broke and each whole-table rule's partial row (`totals`); and the rows it
/// left out, as `pondra$rejects` keeps them (`checked_rows`; `run`, the job that brought them). A `FAIL` one refuses the
/// write (`filling`: rows that were there when the view was made can't be refused any more: they are dropped, and kept as
/// rejects too). Planned over `typed`, its table's columns with their types (`TableMeta::typed_schema`): a jsonb compares as the view's reader has it.
fn expected(view: &str, v: &View, typed: &datafusion::arrow::datatypes::SchemaRef, rows: RecordBatch, filling: bool, run: &str) -> Result<(RecordBatch, Vec<(String, RecordBatch)>, Option<RecordBatch>)> {
    let (kept, found) = crate::rules::expected(&v.expect, view, rows, filling, crate::defaults::base(), Some((&Default::default(), typed)))?;
    let id = v.fill.as_ref().map_or("", |f| f.id.as_str());
    let (counts, rejected) = checked_rows(view, &|_| id.to_string(), v.shown(view), id, run, &found)?;
    Ok((kept, counts.map(|c| (EXPECTED.to_string(), c)).into_iter().chain(totals(&found)).collect(), rejected))
}

/// Each whole-table rule's partial row in `found`, as a part of its hidden table (`rules::whole::table`).
fn totals(found: &crate::rules::Expected) -> impl Iterator<Item = (String, RecordBatch)> + '_ {
    found.wholes.iter().map(|(e, row)| (crate::rules::whole::table(&e.id), row.clone()))
}

/// The partial rows that take `rows` back from a view's whole-table rules (rows it had, going to `{view}$deleted`).
fn taken_back(v: &View, meta: &TableMeta, rows: &RecordBatch) -> Result<Vec<(String, RecordBatch)>> {
    if rows.num_rows() == 0 || !v.expect.iter().any(|e| !e.id.is_empty()) {
        return Ok(vec![]); // (a view's whole-table rules alone have ids)
    }
    let rows = meta.typed_rows(rows.clone())?; // (as `expected` reads them)
    let plans = crate::rules::whole::planned(&v.expect, crate::defaults::base(), &rows.schema(), &Default::default())?;
    let mut found = crate::rules::Expected::default();
    crate::rules::whole::add(&mut found, &v.expect, &plans, &rows, true)?;
    Ok(totals(&found).collect())
}

/// What a write's checks found (`rules::Expected`), as the rows that commit with it: a row of `pondra$expectations` per
/// check some row broke, under `object` (its `view` column) and the check's `id_of` (a view's filling's id, a table's
/// rule's own), and the rows left out as `pondra$rejects` keeps them, under `shown` (the object as `pondra.rejects` names
/// it) and `owner` (the id `rejects::shown` finds its object's rows by), each with the first check that left it out and
/// `run`, the write that brought them.
pub(crate) fn checked_rows(object: &str, id_of: &dyn Fn(&Expect) -> String, shown: &str, owner: &str, run: &str, found: &crate::rules::Expected) -> Result<(Option<RecordBatch>, Option<RecordBatch>)> {
    use datafusion::arrow::array::{Int64Array, StringArray};
    if found.counts.is_empty() {
        return Ok((None, None)); // (no row broke one: a whole-table rule's totals alone, `table_checked`)
    }
    let text = |f: &dyn Fn(&(Expect, i64)) -> String| std::sync::Arc::new(found.counts.iter().map(f).map(Some).collect::<StringArray>()) as datafusion::arrow::array::ArrayRef;
    let counts = RecordBatch::try_from_iter(vec![
        ("view", text(&|_| object.to_string())),
        ("id", text(&|(e, _)| id_of(e))),
        ("expectation", text(&|(e, _)| e.name.clone())),
        ("action", text(&|(e, _)| e.on.word().to_string())),
        ("failed", std::sync::Arc::new(found.counts.iter().map(|(_, n)| *n).collect::<Int64Array>())),
    ])?;
    let rejected = match &found.dropped {
        Some((rows, why)) => {
            let reasons: Vec<(&str, String)> = why.iter().map(|e| (e.name.as_str(), crate::rules::reason(e))).collect();
            let reasons: Vec<(&str, &str)> = reasons.iter().map(|(r, c)| (*r, c.as_str())).collect();
            Some(crate::rejects::keep(shown, owner, run, &reasons, rows)?)
        }
        None => None,
    };
    Ok((Some(counts), rejected))
}

/// A table's checks' findings (`rules::Expected`) as the rows that commit with its write (`log::Append::also`): the counts
/// under its name and each check's own id, the rows left out under its name and its id (`TableMeta::marks`), from
/// `producer`'s write; and each whole-table rule's partial row, to its hidden table (`rules::whole::table`).
pub(crate) fn table_checked(meta: &TableMeta, table: &str, producer: &str, found: &crate::rules::Expected) -> Result<Vec<(String, RecordBatch)>> {
    let (counts, rejected) = checked_rows(table, &|e| e.id.clone(), table, meta.marks.as_deref().unwrap_or_default(), crate::rejects::run(producer), found)?;
    Ok(counts.map(|c| (EXPECTED.to_string(), c)).into_iter().chain(rejected.map(|r| (crate::rejects::TABLE.to_string(), r))).chain(totals(found)).collect())
}

/// A session view: the SQL runs over each closed session's rows, grouped by session too, so its
/// table gets the SQL's columns and `session_start`, `session_end`.
async fn create_sessions(lake: &Lake, name: &str, sql: &str, source: String, src: &TableMeta, mut s: Sessions, from: Vec<String>, scope: &crate::rights::Scope) -> Result<()> {
    ensure!(timestamp(src, &s.time), coded("42703", format!("sessions: {} is not a timestamp column of {source}", s.time)));
    ensure!(s.gap_secs > 0, coded("22023", "sessions: the gap must be at least a second"));
    holds_joined(lake, name, &source, src).await?;
    let with = sessionized(sql)?;
    let ctx = crate::query::over_ctx(lake, &source, extended(src, &s.time)?, vec![], &with, scope).await?;
    let plan = crate::engine::sql(&ctx, &with).await?.logical_plan().clone();
    let Some(LogicalPlan::Aggregate(agg)) = top_aggregate(&plan) else { bail!(coded("42P17", format!("a session view is SELECT … FROM {source} GROUP BY <its key columns>"))) };
    for g in &agg.group_expr {
        match g {
            Expr::Column(c) if c.name == "session_start" || c.name == "session_end" => {}
            Expr::Column(c) if src.columns().any(|(n, _)| *n == c.name) => s.keys.push(c.name.clone()),
            other => bail!(coded("42P17", format!("a session view groups by columns of {source}, not {other}"))),
        }
    }
    ensure!(!s.keys.is_empty(), coded("42P17", "a session view groups by a key: GROUP BY user"));
    let out = crate::query::run_schema(&ctx, &plan)?;
    ensure!(s.keys.iter().all(|k| out.field_with_unqualified_name(k).is_ok()), coded("42P17", "a session view SELECTs its GROUP BY columns, as they are named"));
    let columns: Vec<(String, String)> = out.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    let names: Vec<String> = columns.iter().map(|(c, _)| c.clone()).collect();
    let sql_types = crate::write::query_types(lake, &with, &names, out.fields(), scope).await;
    let meta = { let mut entry = TableMeta::made(crate::store::Made { columns, sql_types, ..Default::default() }); entry.publish = default_publish(); entry.ids = true; entry.struct_ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry };
    let id = new_id(lake, &uuid::Uuid::new_v4().to_string()).await?;
    let view = View { object_id: Default::default(), source, sql: sql.into(), emit: None, sessions: Some(s), ids: false, join: None, fill: None, expect: vec![], once: None, written: None, rerun: None, matches: None, from, authored: None, looks_up: vec![], defined: None, id, how: vec![] };
    lake.cat.commit(vec![(view_key(name), json(&view)), (table_key(name), json(&meta))], &[]).await
}

fn timestamp(meta: &TableMeta, column: &str) -> bool { meta.columns().any(|(c, t)| c == column && t.starts_with("Timestamp")) }

/// The source's columns and the two a session view's SQL also sees: `session_start`, `session_end`.
fn extended(src: &TableMeta, time: &str) -> Result<datafusion::arrow::datatypes::SchemaRef> {
    use datafusion::arrow::datatypes::{Field, Schema};
    let s = src.typed_schema()?;
    let t = s.field_with_name(time)?.data_type().clone();
    let mut fields = s.fields().to_vec();
    fields.extend(["session_start", "session_end"].map(|n| std::sync::Arc::new(Field::new(n, t.clone(), true))));
    Ok(std::sync::Arc::new(Schema::new(fields)))
}

/// Of `all` (`extended`), the columns a session view's run reads: those `sql`, its query, does, its keys and its time, and the two of
/// the session. A run holds its rows whole while it cuts them, and a wide one's other columns were most of what it held.
async fn columns_read(lake: &Lake, source: &str, s: &Sessions, all: &datafusion::arrow::datatypes::SchemaRef, sql: &str, scope: &crate::rights::Scope) -> Result<datafusion::arrow::datatypes::SchemaRef> {
    use datafusion::common::tree_node::TreeNodeRecursion;
    let ctx = crate::query::over_ctx(lake, source, all.clone(), vec![], sql, scope).await?;
    let plan = crate::engine::sql(&ctx, sql).await?.into_optimized_plan()?;
    let mut read: std::collections::HashSet<String> = s.keys.iter().chain([&s.time]).cloned().chain(["session_start", "session_end"].map(String::from)).collect();
    let mut scans = 0;
    crate::optimize::steps_seen(&plan, &mut |node| {
        if let LogicalPlan::TableScan(t) = node {
            scans += 1;
            read.extend(t.projected_schema.fields().iter().map(|f| f.name().clone()));
            read.extend(t.filters.iter().flat_map(|f| f.column_refs()).map(|c| c.name.clone())); // (one it only filters by)
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(match scans {
        0 => all.clone(), // (the plan says nothing of its table)
        _ => std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(all.fields().iter().filter(|f| read.contains(f.name())).cloned().collect::<Vec<_>>())),
    })
}

/// A session view's SQL grouped by session too: `session_start` and `session_end` join its
/// SELECT and its GROUP BY (where it doesn't name them itself).
fn sessionized(sql: &str) -> Result<String> {
    use datafusion::sql::sqlparser::ast;
    let mut stmts = crate::parsed::once(sql)?;
    let plain = "a session view is one SELECT … GROUP BY <its key columns>";
    let [ast::Statement::Query(q)] = &mut stmts[..] else { bail!(plain) };
    let ast::SetExpr::Select(s) = q.body.as_mut() else { bail!(plain) };
    let ast::GroupByExpr::Expressions(by, _) = &mut s.group_by else { bail!(plain) };
    for c in ["session_start", "session_end"] {
        let e = ast::Expr::Identifier(ast::Ident::new(c));
        if !s.projection.iter().any(|p| p.to_string() == c) {
            s.projection.push(ast::SelectItem::UnnamedExpr(e.clone()));
        }
        if !by.iter().any(|b| b.to_string() == c) {
            by.push(e);
        }
    }
    Ok(crate::text::sql(&stmts[0]))
}

/// The source column a window column is cut from: the one column its GROUP BY expression reads.
fn event_time(plan: &LogicalPlan, window: &str) -> Option<String> {
    let LogicalPlan::Projection(p) = plan else { return None };
    let LogicalPlan::Aggregate(a) = p.input.as_ref() else { return None };
    let i = plan.schema().fields().iter().position(|f| f.name() == window)?;
    let Expr::Column(c) = p.expr[i].clone().unalias_nested().data else { return None };
    let columns = a.group_expr.get(a.schema.index_of_column(&c).ok()?)?.column_refs();
    let [c] = columns.into_iter().collect::<Vec<_>>()[..] else { return None };
    Some(c.name.clone())
}

/// What a lake's views keep (its state, `lake_state.rs`): each view's runs here (`turn`), the slots their background runs
/// take (`slot`), its tables' newest event times (`newest_parts`, `watermark`), and its inline views as its sequencer holds
/// flushes to them (`inline`), and what follows each table a change of its rows was let through for (`followed`, `can_follow`).
#[derive(Default)]
pub struct Kept {
    runs: crate::jobs::Turns<Option<crate::clock::Instant>>, // (by view; its own: the next run not before, its failures' backoff, on a page's clock too)
    slots: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>>,
    seen: std::sync::Mutex<std::collections::HashMap<String, (u64, BTreeMap<String, i64>)>>, // (by `kept_as|time`)
    since: std::sync::Mutex<std::collections::HashMap<String, (i64, u64)>>, // (by `kept_as|time|part`)
    inline: std::sync::Mutex<Option<std::sync::Arc<Inline>>>,
    forgotten: std::sync::atomic::AtomicU64, // (how many times `inline` was let go: a list read across one isn't kept)
    bounded: std::sync::Mutex<std::collections::HashMap<String, u64>>, // (the fills its sequencer set `upto` for, by id: the end it set)
    next: std::sync::atomic::AtomicUsize, // (the member the next run handed out goes to first: `placed`)
    passes: std::sync::Mutex<(Option<crate::clock::Instant>, Option<crate::clock::Instant>)>, // (when the leader's last filling pass began and ended: `fill_all`, for `waits`)
    followed: std::sync::Mutex<std::collections::HashMap<String, Seen>>, // (by table: what `can_follow` let through, and what kept it)
}

#[cfg(test)]
impl Kept {
    /// Is `can_follow`'s answer for `table` kept, and does it still hold?
    pub(crate) fn follows_kept(&self, cat: &Catalog, table: &str) -> bool { self.followed.lock().unwrap().get(table).is_some_and(|s| cat.still(s)) }
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "views";
    const ABOUT: &'static str = "its views' runs here and the slots they take, its tables' newest event times for their watermarks, its inline views as its sequencer holds flushes to them, and what follows each table a change of its rows was let through for";

    fn make() -> Self {
        Kept::default()
    }
}

/// A view's turn to run here (`jobs::Turn`), given back by `ended` as its run ends, or by `drop` when it stops unfinished,
/// noted as a failure: either way its next run waits out its failures' backoff.
struct Turn {
    job: crate::jobs::Turn<Option<crate::clock::Instant>>,
    what: &'static str,
}

/// `view`'s turn to run in `kept` for the view `of` (`identity`), if it has none running and its backoff is over; the run is
/// then its own. A view made again under the name has another identity: it starts afresh, once the old one's run has ended.
fn turn_of(kept: &Kept, view: &str, of: &str, what: &'static str) -> Option<Turn> {
    let job = kept.runs.take(view, of, |_| None, |run| !run.own.is_some_and(|t| t > crate::clock::Instant::now()))?;
    Some(Turn { job, what })
}

/// The turn of view `view` on `lake` to run, as `turn_of`.
fn turn(lake: &Lake, view: &str, of: &str, what: &'static str) -> Option<Turn> {
    let kept = lake.state::<Kept>().ok()?;
    turn_of(&kept, view, of, what)
}

/// Holds view `view`'s runs here (`of`: its identity) while a RENAME moves it (`ddl::rename_view`): waits up to 5 s for a run
/// of it to end, and none starts until the hold is dropped. Its positions stay under its id, so a run that began under the old
/// name must not append after the rename: its rows would land in a table made under that name meanwhile. None: still running.
pub(crate) async fn hold_runs(lake: &Lake, view: &str, of: &str) -> Result<Option<crate::jobs::Turn<Option<crate::clock::Instant>>>> {
    let kept = lake.state::<Kept>()?;
    for _ in 0..200 {
        if let Some(t) = kept.runs.take(view, of, |_| None, |_| true) {
            return Ok(Some(t));
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    Ok(None)
}

impl Kept {
    /// How long `view`'s run on a member may take before the leader asks whether the member still beats, and tries it
    /// elsewhere if not (`placed`): twice its last there, at least 30 s. Up to `WAITS` of them while it beats.
    fn bound(&self, view: &str) -> std::time::Duration {
        run_bound(self.runs.with(view, |run| run.took).unwrap_or_default())
    }

    /// Why `view`'s runs keep failing, if they do (two in a row), for the view `of`.
    fn failing(&self, view: &str, of: &str) -> Option<String> {
        self.runs.failing(view, of)
    }
}

impl Turn {
    /// The run ended with `out`.
    fn ended(mut self, out: &Result<()>) {
        self.end(out.as_ref().err().map(|e| format!("{e:#}")));
    }

    /// Ends the run (once): `error` noted (None: it worked), and the next run not before its backoff.
    fn end(&mut self, error: Option<String>) {
        let what = format!("{} {}", self.what, self.job.job());
        self.job.end(|run| {
            run.failed.note(&what, error);
            run.own = (run.failed.failures > 0).then(|| crate::clock::Instant::now() + run.failed.backoff());
        });
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.end(Some("its run stopped unfinished (a panic, or its node stopped)".into())); // (ended already: nothing)
    }
}

/// Whether `view`'s runs (as `failing`) have kept failing for longer than `hold`.
fn failing_longer_than(lake: &Lake, view: &str, of: &str, hold: std::time::Duration) -> bool {
    lake.state::<Kept>().is_ok_and(|k| k.runs.failing_longer_than(view, of, hold))
}

/// How long a filling that keeps failing holds its keyed source's tiering back (`fill_end`): failures that pass, such as a
/// 53200 or a timeout, are tried again within it, and its source's log grows meanwhile.
const FILL_HOLD: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// Which view of its name `v` is: the id it was made with (its rerun's first, as rerun's runs know it by: `rerun::turn`;
/// else its pattern's or its fill's), else its query (a session view, a stream join, a view made before Pondra 0.21: none
/// has an id). A view made again under the same name has another, unless it is one without an id made again with the same
/// query, which may keep the old one's failures.
pub(crate) fn identity(v: &View) -> &str {
    v.rerun.as_ref().map(|r| r.id.as_str()).or(v.matches.as_ref().map(|m| m.id.as_str())).or(v.fill.as_ref().map(|f| f.id.as_str())).unwrap_or(v.sql.as_str())
}

/// The id a view's positions are keyed by (`View::id`; for a view made before, `entry`, the name its marks were made under).
pub(crate) fn job_id<'a>(entry: &'a str, v: &'a View) -> &'a str { v.id.as_deref().unwrap_or(entry) }

/// A new view's id (`View::id`), `made` being the one its kind made (or a fresh one): kept once the lake is at
/// `format::JOB_IDS`, else None (its positions keyed by its name, as a node from before reads them). Never None at `JOB_IDS`:
/// a view renamed away from a name keeps that name as its id, and a new one under it must not share its marks.
pub(crate) async fn new_id(lake: &Lake, made: &str) -> Result<Option<String>> {
    Ok(crate::format::reached_now(lake, crate::format::JOB_IDS).await?.then(|| made.to_string()))
}

/// Why view `view` (the view `of`: its `identity`) isn't filled yet, as far as this node knows: when the leader's last
/// filling pass began and ended (`fill_all`), and its turn (`ddl::filled` logs it when a CREATE waits long).
pub(crate) fn waits(lake: &Lake, view: &str, of: &str) -> String {
    let Ok(k) = lake.state::<Kept>() else { return "no views here".into() };
    let ago = |t: Option<crate::clock::Instant>| t.map_or("never".to_string(), |t| format!("{} ms ago", t.elapsed().as_millis()));
    let (began, ended) = *k.passes.lock().unwrap_or_else(|e| e.into_inner());
    let run = k.runs.with(view, |r| match (r.of() == of, r.running) {
        (false, true) => "the view dropped under its name still runs (it waits for that run to end)".to_string(),
        (false, false) => "not started (only an old view's runs under its name)".to_string(),
        (true, true) => "its filling runs".to_string(),
        (true, false) if r.failed.failures > 0 => format!("{} failed in a row, backing off", r.failed.failures),
        (true, false) => "its turn is free".to_string(),
    });
    format!("the leader's last filling pass began {}, ended {}; its run: {}", ago(began), ago(ended), run.unwrap_or_else(|| "none here yet".into()))
}

/// Why view `view`'s runs on `lake` keep failing, if they do: `pondra.flows`' `error`. `of`: the view's `identity`.
pub fn failing(lake: &Lake, view: &str, of: &str) -> Option<String> {
    lake.state::<Kept>().ok()?.failing(view, of)
}

/// Forgets the runs of views `lake` no longer has: `views` is every view it scans now (stream joins' too, so they are kept
/// whatever their kind). Only names are compared here: a view made again under a name starts afresh at its next turn, as
/// `turn_of` sees that its identity differs.
fn forget_runs(lake: &Lake, views: &[(String, View)]) {
    let names: std::collections::HashSet<&str> = views.iter().map(|(name, _)| name.as_str()).collect();
    if let Ok(k) = lake.state::<Kept>() {
        k.runs.retain(|name| names.contains(name));
    }
}

/// A slot for one of `lake`'s background view runs: waits until one is free. As many go at once as `PONDRA_VIEW_RUNS` says
/// (half its node's cores, at least 2), rerun's included. Taken inside a run's own task (a Semaphore is first come first
/// served: every view gets its turn).
pub(crate) async fn slot(lake: &Lake) -> tokio::sync::OwnedSemaphorePermit { slots(lake).acquire_owned().await.expect("never closed") }

/// A slot for a run the leader hands this node (`taken`), if one is free now: none, and the leader asks another node.
fn free_slot(lake: &Lake) -> Option<tokio::sync::OwnedSemaphorePermit> { slots(lake).try_acquire_owned().ok() }

/// The bounds a view's run on a member that still beats is waited for, at most (`placed`): past them it is taken to be
/// stuck (a deadlock, a bucket call that never returns) and tried elsewhere, 5 min at the 30 s floor (L7's review, 12-01).
const WAITS: u32 = 10;

fn slots(lake: &Lake) -> std::sync::Arc<tokio::sync::Semaphore> {
    let made = || std::sync::Arc::new(tokio::sync::Semaphore::new(crate::env::value::<usize>("PONDRA_VIEW_RUNS").max(1)));
    lake.state::<Kept>().map(|k| k.slots.get_or_init(made).clone()).unwrap_or_else(|_| made())
}

/// A background view run, stopped as a statement is once it has run `PONDRA_VIEW_RUN_SECS` (3600; 0: none): its future
/// dropped, its stop flag set (`audit::stoppable`), so a MATCH_RECOGNIZE search still running ends too; 57014. A panic in it
/// is its error (`spawns::erring`): the view shows why it stands still, and a CREATE or a REFRESH says it instead of waiting.
/// The run goes on the heap here: it is a future of 100s of KB, and its time, its row in the run log and its task each held
/// it twice, so starting one took more than a page's 1 MB stack (`memory access out of bounds`, 12-23).
pub(crate) fn bounded<T>(f: impl std::future::Future<Output = Result<T>>) -> impl std::future::Future<Output = Result<T>> {
    let f = Box::pin(f);
    async move { bounded_by(crate::env::secs("PONDRA_VIEW_RUN_SECS"), f).await }
}

async fn bounded_by<T>(most: std::time::Duration, f: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    let (flag, f) = (std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)), crate::spawns::erring(f));
    if most.is_zero() {
        return crate::audit::stoppable(flag, f).await;
    }
    let secs = most.as_secs_f64();
    tokio::time::timeout(most, crate::audit::stoppable(flag, f))
        .await
        .unwrap_or_else(|_| Err(coded("57014", format!("a run went past {secs} s (PONDRA_VIEW_RUN_SECS) and was stopped; it is tried again later, and stopped again if it takes as long: a view whose whole run takes longer needs PONDRA_VIEW_RUN_SECS raised (0: no limit)"))))
}

/// Start `name`'s run if it is its turn here: in a task of its own on the queries' runtime (invariant 231), once a slot is
/// free; the view read again then (dropped meanwhile: nothing; made again: the new one), the run bounded, how it went noted,
/// and its row in the run log when it committed something or failed (`runs::recorded`: its kind `kind`, its job `job`).
fn hand_out<F, Fut>(app: &crate::app::App, name: &str, of: &str, what: &'static str, kind: &'static str, job: String, run: F)
where
    F: FnOnce(Arc<Lake>, String, View) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<crate::runs::Did>> + Send + 'static,
{
    let lake = &app.lake;
    let Some(turn) = turn(lake, name, of, what) else { return };
    let how = crate::runs::Started { by: Some(format!("commit {}", lake.visible())), ..crate::runs::Started::of(kind) };
    let (held, name) = (app.clone(), name.to_string());
    aside(lake, turn, async move {
        let _slot = slot(&held.lake).await;
        crate::runs::recorded(&held, how, &name, &job, async {
            match held.lake.cat.get::<View>(&view_key(&name)).await {
                Ok(Some(v)) => bounded(run(held.lake.clone(), name.clone(), v)).await,
                Ok(None) => Ok(crate::runs::Did::Nothing),
                Err(e) => Err(e),
            }
        })
        .await
    });
}

/// A view's run (its `turn`) in a task of its own on the queries' runtime; how it went noted as it ends.
fn aside(lake: &Arc<Lake>, turn: Turn, run: impl std::future::Future<Output = Result<()>> + Send + 'static) {
    // (on the heap at once: a view's run is a future of 100s of KB, which each frame of a spawn held a copy of, past a
    // page's 1 MB stack: M8c's fill crashed one, `memory access out of bounds`)
    let run = Box::pin(run);
    // (a view's run is the node's own work, as its refresh is, whoever reads it after)
    lake.node.tasks.aside(crate::spawns::Node, async move {
        turn.ended(&run.await);
    });
}

/// Leader: start the runs of the views that emit windows, sessions, once or matches, each whose turn it is: in a task of
/// its own, once a slot is free, bounded, and backed off after failures (a run that keeps failing shows its error in
/// `pondra.flows`). A matches view's run writes through `seq`, under `lock`, here; a window's or a session's goes to
/// another node with a free slot where there is one (`hand_out_away`).
pub async fn emit_all(app: &crate::app::App) -> Result<()> {
    let (lake, Some(log), Some(seq)) = (&app.lake, &app.log, &app.seq) else { return Ok(()) };
    let views = VIEWS.all(&lake.cat).await?;
    forget_runs(lake, &views);
    if let Some(m) = Matchings::get() {
        (m.forget)(lake, &views)
    }
    for (view, v) in views {
        if v.matches.is_none() && v.once.is_none() {
            if v.emit.is_some() || v.sessions.is_some() {
                hand_out_away(app, &view, identity(&v), format!("emit:{}", job_id(&view, &v)));
            }
            continue;
        }
        let (log, seq, lock) = (log.clone(), seq.clone(), app.lock.clone());
        let job = format!("{}:{}", if v.matches.is_some() { "match" } else { "emit" }, job_id(&view, &v));
        hand_out(app, &view, identity(&v), "emission of", "view.emit", job, move |lake, name, v| async move {
            match (&v.matches, &v.once) {
                (Some(m), _) => match Matchings::get() {
                    Some(h) => (h.run)(&lake, &seq, &lock, &name, &v, m).await,
                    None => Err(coded("0A000", format!("{name}: a MATCH_RECOGNIZE view runs only in a build with the match_recognize part"))),
                },
                (_, Some(o)) => crate::once::emit(&lake, &log, &name, &v, o).await,
                _ => Ok(crate::runs::Did::Nothing),
            }
        });
    }
    Ok(())
}

/// A view's run, worked out where its turn is (the leader: `due`) and run there or on another node (`placed`), so a
/// cluster's nodes share its views' work. `of`: the view's `identity`; `at`: the leader's commit it was worked out at,
/// which the node that runs it reads as far as first.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Away {
    pub view: String,
    of: String,
    at: u64,
    run: Run,
}

impl Away {
    /// A view kept by key's run (`rerun::run`): what commits (`done`, `now`] changed in it, worked out as of `now`.
    /// `due`: a timed view's turn though nothing it reads changed. `at`: the leader's commit `now` is in.
    pub(crate) fn rerun(view: &str, v: &View, at: u64, done: Option<u64>, now: u64, due: bool) -> Away {
        Away { view: view.to_string(), of: identity(v).to_string(), at, run: Run::Rerun { done, now, due } }
    }

    /// A member's part of a split run (`rerun::split`): the keys `keys` (a batch), worked out as of `now`; `at`: the leader's
    /// commit the run is at.
    pub(crate) fn part(view: &str, v: &View, at: u64, now: u64, keys: &RecordBatch) -> Result<Away> {
        let keys = crate::answer::ipc(std::slice::from_ref(keys))?.into();
        Ok(Away { view: view.to_string(), of: identity(v).to_string(), at, run: Run::Part { now, keys } })
    }
}

/// What a run away does.
#[derive(Serialize, Deserialize, Clone, Debug)]
enum Run {
    /// A window view's or a session view's: what ended by the watermark `upto` (µs), its view having emitted up to `done`,
    /// so it emits the same rows wherever it runs, once (its producer's seq: `emit`).
    Emit { upto: i64, done: u64 },
    /// A view kept by key's: its rows that come out different, worked out there and committed by the leader under its
    /// lock when the view's rows still stand as that node read them (`rerun::worked`, `rerun::commit`).
    Rerun { done: Option<u64>, now: u64, due: bool },
    /// One member's part of a view kept by key's run, split by key range on the member that took the run (`rerun::worked`):
    /// the keys it works out (an Arrow IPC stream, base64 text in JSON as a change's are), as of `now`, which it reads at
    /// the run's version `at` first. It answers a `Changed` for those keys alone, which the member that split the run hands
    /// on with its own.
    Part {
        now: u64,
        #[serde(with = "crate::rerun::as_text")]
        keys: bytes::Bytes,
    },
}

/// What a run did (`Away`): the rows it appended, and a session view's bound for its next read (`open_key`), which only
/// the leader writes; or a view kept by key's change, which only the leader commits (None: nothing to commit).
#[derive(Serialize, Deserialize, Default, Debug)]
pub struct Ran {
    pub rows: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) changed: Option<crate::rerun::Changed>,
}

/// Start `name`'s run if it is its turn, as `hand_out` does: what it emits worked out here (`due`), then run where a slot
/// is free (`placed`), and a session view's bound written here after.
fn hand_out_away(app: &crate::app::App, name: &str, of: &str, job: String) {
    let Some(turn) = turn(&app.lake, name, of, "emission of") else { return };
    let how = crate::runs::Started { by: Some(format!("commit {}", app.lake.visible())), ..crate::runs::Started::of("view.emit") };
    let (held, name) = (app.clone(), name.to_string());
    aside(&app.lake, turn, async move {
        let app = held;
        crate::runs::recorded(&app, how, &name, &job, bounded(async {
            let lake = &app.lake;
            let Some(v) = lake.cat.get::<View>(&view_key(&name)).await? else { return Ok(crate::runs::Did::Nothing) }; // (dropped meanwhile: nothing)
            let Some((upto, done)) = due(lake, &name, &v).await? else { return Ok(crate::runs::Did::Nothing) };
            // (as of a commit after the one its watermark read: the rows of every window it ends are there)
            let away = Away { view: name.clone(), of: identity(&v).to_string(), at: lake.cat.committed(), run: Run::Emit { upto, done } };
            let ran = match placed(&app, &away, &v.sql, lake.state::<Kept>()?.bound(&name)).await? {
                Some(ran) => ran,
                None => {
                    let _slot = slot(lake).await;
                    run_here(&app, &away).await?
                }
            };
            if let Some(reach) = ran.open {
                lake.cat.commit(vec![(open_key(job_id(&name, &v)), json(&reach))], &[]).await?; // (a lower bound: stale is safe, only slower)
            }
            // (the rows it appended; an emission that appended none and moved no watermark wrote nothing: no row)
            anyhow::Ok(match (ran.rows, ran.open) {
                (0, None) => crate::runs::Did::Nothing,
                (n, _) => crate::runs::Did::Wrote(n as u64),
            })
        }))
        .await
    });
}

/// Where the leader's run `a` of a view whose text is `sql` goes: the next live member of its release that offers what its
/// functions need (`spmd::offering`) in turn (`Kept::next`) that takes it, else None and the caller runs it here once a slot
/// of its own is free (the leader also takes every write and commit, so its members go first; with no member offering what
/// a function needs, its run here refuses it by name). A member that is busy or behind (53300: 429), stopping or catching up (503), or not reached is
/// passed by, and so is one past `bound` (`Kept::bound`) that no longer beats (it left the live members); one that
/// still beats is waited for, up to `WAITS` bounds, since a run started over elsewhere does its work again (L7's
/// Nexmark on GCP, 12-01: q18's first run on a member took over 30 s, was started over on another, and ended last). Any
/// other failure is the run's, tried again at its next turn. A run passed by after it began is safe to do again: its
/// rows go in once (its producer's seq and prev), so of two that both finish, one fails.
pub(crate) async fn placed(app: &crate::app::App, a: &Away, sql: &str, bound: std::time::Duration) -> Result<Option<Ran>> {
    let lake = &app.lake;
    let me = app.members.me().to_string();
    let alike: Vec<String> = app.members.alike(app.members.nodes()).into_iter().filter(|n| *n != me).collect();
    if alike.is_empty() {
        return Ok(None); // (alone: nothing to hand it to, and no function's needs read)
    }
    let (others, ..) = crate::spmd::offering(&*app.members, lake, sql, None, alike).await?;
    let kept = lake.state::<Kept>()?;
    let first = kept.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    for i in 0..others.len() {
        let (node, began) = (&others[(first + i) % others.len()], crate::clock::Instant::now());
        if let Some(ran) = handed(app, node, a, bound).await {
            if let Some(ran) = ran? {
                crate::metrics::add(&lake.node.metrics.view_runs_sent, 1);
                kept.runs.with(&a.view, |run| run.took = began.elapsed());
                return Ok(Some(ran));
            }
        }
    }
    Ok(None)
}

/// `a` handed to `node`, waited for up to `bound`, and again while `node` still beats, up to `WAITS` bounds (`placed`).
/// None when it took longer (the node stopped beating, or `WAITS` bounds); else the node's answer (an Err: refused).
async fn handed(app: &crate::app::App, node: &str, a: &Away, bound: std::time::Duration) -> Option<Result<Option<Ran>>> {
    let hand = crate::tier::hand(&app.lake, node, a.clone());
    tokio::pin!(hand);
    let mut waited = 1;
    loop {
        match tokio::time::timeout(bound, &mut hand).await {
            Ok(ran) => return Some(ran),
            Err(_) if waited < WAITS && app.members.nodes().iter().any(|n| n == node) => {
                if waited == 1 {
                    eprintln!("{}'s run on {node} is past {bound:?}: waited for, as the node still beats", a.view);
                }
                waited += 1;
            }
            Err(_) => {
                eprintln!("{}'s run on {node} took over {:?} (the node stopped beating, or {WAITS} times its bound): not waited for", a.view, bound * waited);
                return None;
            }
        }
    }
}

/// The parts of one run handed out at once (J7, and J8's ΔA by key): each `(node, part)` to its node (`handed`, each with
/// `bound`). Each answer in order: Some(ran) when its node worked it out, None when it refused (busy, behind: 53300),
/// wasn't reached, or took too long: the caller works that part out itself. A late answer is dropped with its future,
/// so no part's answer is taken for another run's.
pub(crate) async fn fanned(app: &crate::app::App, parts: Vec<(String, Away)>, bound: std::time::Duration) -> Vec<Option<Ran>> {
    let answers = futures::future::join_all(parts.iter().map(|(node, part)| handed(app, node, part, bound))).await;
    parts
        .iter()
        .zip(answers)
        .map(|((node, part), answer)| {
            let why = match answer {
                Some(Ok(Some(ran))) => {
                    crate::metrics::add(&app.lake.node.metrics.view_runs_sent, 1);
                    return Some(ran);
                }
                Some(Ok(None)) => "refused or not reached".to_string(),
                Some(Err(e)) => format!("{e:#}"),
                None => "took too long".to_string(),
            };
            eprintln!("{}'s part on {node} was not worked out there ({why}): worked out here", part.view);
            None
        })
        .collect()
}

/// How long a run on a member may take (`placed`), its last having taken `took`: twice that, at least 30 s.
pub(crate) fn run_bound(took: std::time::Duration) -> std::time::Duration { (took * 2).max(std::time::Duration::from_secs(30)) }

/// How long a split run's part may take on a member (`fanned`): the view's `run_bound` from its last run there (`Kept::bound`).
pub(crate) fn part_bound(lake: &Lake, view: &str) -> std::time::Duration {
    match lake.state::<Kept>() {
        Ok(k) => k.bound(view),
        Err(_) => run_bound(Default::default()),
    }
}

/// `POST /cluster/job`'s view run (`tier::hand`): the leader's `a`, run here when one of this node's view slots is
/// free now and its reads hold the leader's commit `a.at` within a few seconds. Else refused 53300, and the leader asks
/// another node or runs it itself (`placed`).
pub async fn taken(app: &crate::app::App, a: Away) -> Result<Ran> {
    let busy = |why: &str| coded("53300", format!("{why}: the leader runs {}'s turn elsewhere", a.view));
    if matches!(a.run, Run::Part { .. }) && crate::env::is_set("PONDRA_TEST_REFUSE_PARTS") {
        return Err(busy("this node refuses parts (PONDRA_TEST_REFUSE_PARTS)")); // (a test's: the part is worked out where the run was split)
    }
    let (Some(_), Some(_slot)) = (&app.log, free_slot(&app.lake)) else { return Err(busy("no view slot free here")) };
    if !crate::write::holds(&app.lake, a.at, std::time::Duration::from_secs(5)).await {
        return Err(busy("this node is behind the leader"));
    }
    crate::metrics::add(&app.lake.node.metrics.view_runs_taken, 1);
    run_here(app, &a).await // (the node's own work, as on the leader: `aside`)
}

/// `a`'s run here: its view read again (dropped or made again since: nothing), its rows appended through the app's log.
async fn run_here(app: &crate::app::App, a: &Away) -> Result<Ran> {
    let lake = &app.lake;
    let log = app.log.as_ref().context("read-only node")?;
    let Some(v) = lake.cat.get::<View>(&view_key(&a.view)).await?.filter(|v| identity(v) == a.of) else { return Ok(Ran::default()) };
    match (&a.run, &v.emit, &v.sessions) {
        (&Run::Emit { upto, done }, Some(e), _) => Ok(Ran { rows: emit(lake, log, &a.view, job_id(&a.view, &v), e, upto, done).await?, ..Default::default() }),
        (&Run::Emit { upto, done }, _, Some(s)) => sessions(lake, log, &a.view, &v, s, upto, done, SESSION_ROWS).await.map(|(rows, open)| Ran { rows, open, ..Default::default() }),
        (&Run::Rerun { done, now, due }, _, _) => {
            let changed = crate::rerun::worked(app, &a.view, &v, done, now, due, a.at).await?;
            Ok(Ran { rows: changed.as_ref().map_or(0, |c| c.rows), changed, ..Default::default() })
        }
        (Run::Part { now, keys }, _, _) => {
            let changed = crate::rerun::worked_part(lake, &a.view, &v, *now, keys).await?;
            Ok(Ran { rows: changed.rows, changed: Some(changed), ..Default::default() })
        }
        _ => Ok(Ran::default()),
    }
}

/// What `view`'s next run emits, worked out where its turn is (`hand_out_away`): its watermark (a window view's with the
/// window's size and lateness as its lateness: a window starting at or before it has ended), and how far it has emitted
/// (`emit:{id}`'s seq). None when nothing new has ended since.
async fn due(lake: &Lake, view: &str, v: &View) -> Result<Option<(i64, u64)>> {
    let upto = match (&v.emit, &v.sessions) {
        (Some(e), _) => {
            let time = match &e.time {
                Some(t) => t.clone(),
                None => event_time(crate::engine::sql(&session_for(lake, &v.sql, "", None, &crate::auth::Principal::node().scope.upkeep()).await?, &crate::sys::planned(&v.sql)?).await?.logical_plan(), &e.window).context("a window view whose window has no event-time column")?,
            };
            watermark(lake, &v.source, &time, e.size_secs + e.lateness_secs, None).await?
        }
        (_, Some(s)) => watermark(lake, &v.source, &s.time, s.lateness_secs, s.idle_secs).await?, // (rows at or before it are late)
        _ => None,
    };
    let Some(upto) = upto else { return Ok(None) };
    let done: u64 = lake.cat.get(&producer_key(&format!("emit:{}", job_id(view, v)))).await?.unwrap_or(0);
    Ok((upto > done as i64).then_some((upto, done)))
}

/// The part of a table a row's progress is counted in, for the watermark: each part's newest time is kept apart, and the
/// watermark is the least of them (`watermark`). Today a table is one part, `""`. After 1.0 a feed's rows are counted per
/// Kafka partition (its producer `feed:{view}:{p}`, ADR-073 step 9), so a partition behind holds the watermark back
/// rather than seeing its rows counted late; this is where that goes.
fn part_of(_producer: Option<&str>) -> &'static str { "" }

/// The name a table's watermark state is kept under (`Kept.seen`, `since`): its own `marks` (new with each table made, and kept by
/// a RENAME), so a renamed table keeps its state and a table made under a dropped one's name starts afresh; its name for a table
/// made before marks were kept.
fn kept_as<'a>(meta: &'a TableMeta, table: &'a str) -> &'a str { meta.marks.as_deref().unwrap_or(table) }

/// The newest event time of each part of `table` in `time` (`part_of`), in µs: what its files' ranges say, then each
/// log row after them, read once (kept in memory per table; each part only grows, as a watermark does). Empty when the
/// table has no time yet. Also the prefix its state is kept under (`kept_as`), which `watermark` keys `since` by.
async fn newest_parts(lake: &Lake, table: &str, time: &str) -> Result<(String, BTreeMap<String, i64>)> {
    use datafusion::arrow::{array::AsArray, compute::{cast, max}, datatypes::{DataType, TimeUnit, TimestampMicrosecondType}};
    use datafusion::common::ScalarValue;
    let kept = lake.state::<Kept>()?;
    let meta: TableMeta = lake.cat.get(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    let id = kept_as(&meta, table).to_string();
    let key = format!("{id}|{time}");
    let stored = meta.stored(time).unwrap_or(time).to_string(); // (files' ranges know it by its stored name: ADR-022)
    let upto = lake.visible();
    let (mut seen, mut parts) = kept.seen.lock().unwrap().get(&key).cloned().unwrap_or((0, BTreeMap::new()));
    let us = DataType::Timestamp(TimeUnit::Microsecond, None);
    let part = part_of(None);
    if seen < meta.tiered {
        // (rows went into files since: their ranges say how new they were)
        let s = meta.schema()?;
        let ranges = crate::manifest::ranges(&crate::manifest::list(lake, &meta).await?, &meta.files, &s);
        if let Some((_, hi)) = ranges.get(&stored) {
            if let ScalarValue::TimestampMicrosecond(Some(v), _) = hi.cast_to(&us)? {
                parts.entry(part.to_string()).and_modify(|n| *n = (*n).max(v)).or_insert(v);
            }
        }
        seen = meta.tiered;
    }
    if upto > seen {
        for b in crate::query::tail(lake, table, seen, Some(upto), false).await? {
            if let Some(c) = b.column_by_name(time) {
                if let Some(v) = max(cast(c, &us)?.as_primitive::<TimestampMicrosecondType>()) {
                    parts.entry(part.to_string()).and_modify(|n| *n = (*n).max(v)).or_insert(v);
                }
            }
        }
        seen = upto;
    }
    // (views run side by side: the state that read further is kept, and its parts with it)
    let mut known = kept.seen.lock().unwrap();
    let kept = known.entry(key).or_insert((seen, parts.clone()));
    if seen > kept.0 {
        *kept = (seen, parts);
    }
    let out = kept.1.clone();
    drop(known);
    Ok((id, out))
}

/// The least watermark over `parts` (`newest_parts`), in µs: each part's newest time less the lateness, and with `idle_secs`
/// moved on by how long that part has been quiet (`since`: the clock, in ms, from when its newest time was first seen, as
/// `watermark` keeps it). None when there are no parts.
fn least_of(parts: &BTreeMap<String, i64>, lateness_secs: u64, idle_secs: Option<u64>, since: impl Fn(&str, i64) -> u64, now: u64) -> Option<i64> {
    parts.iter().map(|(part, &newest)| {
        let wm = newest - (lateness_secs * 1_000_000) as i64;
        let Some(idle) = idle_secs else { return wm };
        let quiet = now.saturating_sub(since(part.as_str(), newest));
        if quiet >= idle * 1000 { wm + (quiet * 1000) as i64 } else { wm }
    }).min()
}

/// The watermark of a view over `table`'s `time`, in µs: its newest event time less the lateness.
/// With `idle`, once no newer row has come for that long, it moves on with the clock from there
/// (the leader's clock, from when it first saw that newest time), so a quiet source's last groups
/// are kept too; off by default, since a table loaded in batches of older rows would see its next
/// batch counted as late. With several parts (`part_of`), each part's newest time less the lateness,
/// moved on by `idle` as above, and the least of them (`least_of`).
pub(crate) async fn watermark(lake: &Lake, table: &str, time: &str, lateness_secs: u64, idle_secs: Option<u64>) -> Result<Option<i64>> {
    let kept = lake.state::<Kept>()?;
    let (id, parts) = newest_parts(lake, table, time).await?;
    let now = crate::log::now_ms();
    Ok(least_of(&parts, lateness_secs, idle_secs, |part, newest| {
        let mut seen = kept.since.lock().unwrap();
        let e = seen.entry(format!("{id}|{time}|{part}")).or_insert((newest, now));
        if newest > e.0 {
            *e = (newest, now);
        }
        e.1
    }, now))
}

/// A timestamp column's values in µs.
fn micros(b: &RecordBatch, column: &str) -> Result<datafusion::arrow::array::TimestampMicrosecondArray> {
    use datafusion::arrow::{array::AsArray, compute::cast, datatypes::{DataType, TimeUnit, TimestampMicrosecondType}};
    let c = b.column_by_name(column).with_context(|| format!("no column {column}"))?;
    Ok(cast(c, &DataType::Timestamp(TimeUnit::Microsecond, None))?.as_primitive::<TimestampMicrosecondType>().clone())
}

/// The windows of `view` that ended in (`done`, `upto`] (µs: `due`), appended to `{view}_final` with `upto` as the
/// producer's seq (`prev`: `done`), so each window is emitted exactly once, whichever node runs it (`Away`). The rows
/// appended.
async fn emit(lake: &Lake, log: &crate::log::Log, view: &str, job: &str, e: &Emit, upto: i64, done: u64) -> Result<usize> {
    let (producer, final_table) = (format!("emit:{job}"), format!("{view}_final"));
    let w = crate::text::quoted(&e.window);
    let sql = match e.slide_secs {
        None => format!("SELECT * FROM {} WHERE {w} > to_timestamp_micros({done}) AND {w} <= to_timestamp_micros({upto}) ORDER BY {w}", crate::text::quoted(view)),
        // Each window (starting on a pane) is the panes it covers: every pane, shifted back by
        // each offset a window can start before it, grouped by where that window starts.
        Some(slide) => {
            let meta: TableMeta = lake.cat.get(&table_key(view)).await?.with_context(|| format!("no table {view}"))?;
            let offsets = (0..e.size_secs / slide).map(|i| format!("(INTERVAL '{} seconds')", i * slide)).collect::<Vec<_>>().join(", ");
            let cols = meta.columns().filter(|(c, _)| *c != "_deleted").map(|(c, _)| match (c == e.window, meta.merge.get(c).map(String::as_str)) {
                (true, _) => format!("{w} - __o AS {w}"),
                (_, Some("count" | "sum")) => format!("sum({0}) AS {0}", crate::text::quoted(c)),
                (_, Some(f)) => format!("{f}({0}) AS {0}", crate::text::quoted(c)),
                (_, None) => crate::text::quoted(c),
            });
            let keys = meta.key.iter().map(|k| if k == &e.window { format!("{w} - __o") } else { crate::text::quoted(k) }).collect::<Vec<_>>().join(", ");
            format!("SELECT {} FROM {} CROSS JOIN (VALUES {offsets}) AS __offsets(__o) WHERE {w} - __o > to_timestamp_micros({done}) AND {w} - __o <= to_timestamp_micros({upto}) GROUP BY {keys} ORDER BY 1",
                    cols.collect::<Vec<_>>().join(", "), crate::text::quoted(view))
        }
    };
    let rows = crate::engine::sql(&session_for(lake, &sql, "", None, &crate::auth::Principal::node().scope.upkeep()).await?, &sql).await?.collect().await?;
    let n = rows.iter().map(RecordBatch::num_rows).sum();
    append(lake, log, &final_table, crate::log::Src { producer, seq: upto as u64, prev: Some(done), door: false, for_table: None, by: None, keys: None }, rows).await?;
    Ok(n)
}

/// `rows` into `table` (as its columns), with `src`: output and progress commit together. (A
/// conflict: another leader emitted first; the next round catches up.) Its ack says what the lake did with them.
pub(crate) async fn append(lake: &Lake, log: &crate::log::Log, table: &str, src: crate::log::Src, rows: Vec<RecordBatch>) -> Result<crate::log::Ack> {
    let meta: TableMeta = lake.cat.get(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    let s = meta.schema()?;
    let rows = datafusion::arrow::compute::concat_batches(&s, &rows.iter().map(|b| crate::query::conform(b, &s)).collect::<Result<Vec<_>>>()?)?;
    Ok(log.append(table.to_string(), src, rows).await?)
}

/// Waits until this node's reads include commit `at`, which its leader has answered for.
pub(crate) async fn seen(lake: &Lake, at: u64) -> Result<()> {
    let mut hwm = lake.hwm.subscribe();
    tokio::time::timeout(std::time::Duration::from_secs(5), hwm.wait_for(|h| *h >= at)).await.context("this node is behind the leader")??;
    Ok(())
}

/// About the most rows one step of a session view's run cuts into sessions. A run far behind (after a load, or a node's start) goes in
/// steps, so its memory is bounded at any backlog, as a match view's is.
const SESSION_ROWS: u64 = 4_000_000;

/// The sessions of `view` the watermark `wm` (µs: `due`) has passed: each key's rows cut where a gap of
/// `gap_secs` falls, over the rows that may still be in a session not yet emitted (from the
/// earliest start of those still open), leaving out rows inside a session already emitted. The
/// closed ones run through the view's SQL and are appended to its table, with the time they were decided up to as
/// the producer's seq (`prev`: `done`), as windows are. It goes in steps of about `most` new rows, each decided
/// up to a time as a run is up to its watermark, back to back for as long as a match view's (`time_steps`). The rows appended,
/// and where its next run reads from (`open_key`): None where that stands as it is.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn sessions(lake: &Lake, log: &crate::log::Log, view: &str, v: &View, s: &Sessions, wm: i64, mut done: u64, most: u64) -> Result<(usize, Option<i64>)> {
    let job = job_id(view, v);
    let mut from: Option<i64> = lake.cat.get(&open_key(job)).await?;
    let (t, by, at) = (crate::text::quoted(&s.time), s.keys.iter().map(|k| crate::text::quoted(k)).collect::<Vec<_>>().join(", "), |us: i64| format!("to_timestamp_micros({us})"));
    let on = s.keys.iter().map(|k| format!("(e.{0} IS NOT DISTINCT FROM l.{0})", crate::text::quoted(k))).collect::<Vec<_>>().join(" AND ");
    let gap = format!("INTERVAL '{} seconds'", s.gap_secs);
    let (view_, source) = (crate::text::quoted(view), crate::text::quoted(&v.source));
    let src: TableMeta = lake.cat.get::<TableMeta>(&table_key(&v.source)).await?.context("a session view without its source")?.logical();
    let time_type = src.schema()?.field_with_name(&s.time)?.data_type().clone();
    let (with, (_, node)) = (sessionized(&v.sql)?, own_work(lake));
    let read = columns_read(lake, &v.source, s, &extended(&src, &s.time)?, &with, &node).await?;
    let columns = read.fields()[..read.fields().len() - 2].iter().map(|f| format!("e.{}", crate::text::quoted(f.name()))).collect::<Vec<_>>().join(", "); // (the source's own)
    let (mut n, mut points, began) = (0, vec![], crate::clock::Instant::now());
    loop {
        let whole = format!("SELECT {t} FROM {source}");
        let table = session_for(lake, &whole, "", None, &node).await?.table(crate::query::table_ref(&v.source)).await?;
        let upto = crate::time_steps::next_cut(&mut points, &table, &s.time, &time_type, done, wm, most).await?;
        let (recent, since) = from.map_or_else(Default::default, |f| (format!(" WHERE session_end > {}", at(f)), format!(" AND e.{t} >= {}", at(f))));
        let sql = format!(
            "WITH _last AS (SELECT {by}, max(session_end) AS _end FROM {view_}{recent} GROUP BY {by}), \
             _rows AS (SELECT {columns} FROM {source} e LEFT JOIN _last l ON {on} WHERE e.{t} <= {upto}{since} AND (l._end IS NULL OR e.{t} >= l._end)), \
             _gaps AS (SELECT *, CASE WHEN lag({t}) OVER (PARTITION BY {by} ORDER BY {t}) > {t} - {gap} THEN 0 ELSE 1 END AS _new FROM _rows), \
             _ids AS (SELECT *, sum(_new) OVER (PARTITION BY {by} ORDER BY {t} ROWS UNBOUNDED PRECEDING) AS _sid FROM _gaps) \
             SELECT * EXCLUDE (_new, _sid), min({t}) OVER (PARTITION BY {by}, _sid) AS session_start, max({t}) OVER (PARTITION BY {by}, _sid) + {gap} AS session_end FROM _ids",
            upto = at(upto),
        );
        let rows = crate::engine::sql(&session_for(lake, &sql, "", None, &node).await?, &sql).await?.collect().await?;
        let (mut closed, mut open) = (vec![], upto);
        for b in rows {
            let (start, end) = (micros(&b, "session_start")?, micros(&b, "session_end")?);
            let keep: datafusion::arrow::array::BooleanArray = end.iter().map(|e| e.map(|e| e > done as i64 && e <= upto)).collect();
            open = start.iter().zip(end.iter()).filter_map(|(s, e)| s.filter(|_| e.is_some_and(|e| e > upto))).fold(open, i64::min);
            closed.push(datafusion::arrow::compute::filter_record_batch(&b, &keep)?);
        }
        let out = crate::engine::sql(&crate::query::over_ctx(lake, &v.source, read.clone(), closed, &with, &node).await?, &with).await?.collect().await?;
        let rows = out.iter().map(RecordBatch::num_rows).sum::<usize>();
        let ack = append(lake, log, view, crate::log::Src { producer: format!("emit:{job}"), seq: upto as u64, prev: Some(done), door: false, for_table: None, by: None, keys: None }, out).await?;
        // (another run emitted from here first, up to a time of its own: this step's sessions aren't in, and a bound of its would leave
        // them behind for good. The one that stands is safe)
        if ack.conflict {
            return Ok((n, None));
        }
        n += rows;
        // Read from a gap before the earliest open session: a row that comes later, behind the
        // watermark, still belongs to a session that ends after it (its own, or an open one it reaches
        // back to), as Flink's rule has it. From the open session's start, a new key's such row was
        // never read, or read only when it beat the round that moved the bound. The leader writes it
        // (`hand_out_away`): a member's catalog takes no writes.
        let reach = open - s.gap_secs as i64 * 1_000_000;
        if upto >= wm || began.elapsed() >= crate::time_steps::STEPS_FOR {
            return Ok((n, Some(reach)));
        }
        // (the next step reads the sessions this one emitted: a member sees them once its leader's commit is here)
        seen(lake, ack.seg).await?;
        (from, done) = (Some(reach), upto as u64);
    }
}

/// Can what follows `table` take its rows' changes (UPDATE, DELETE, MERGE)? A view over the table
/// alone takes the old rows back: one that adds up (sum and count, with a count to drop the groups
/// a change empties) subtracts them; one that is row by row (`View::ids`) drops their rows. Views
/// that emit windows or sessions once, or read other tables too without following them (which a
/// change would find as they are now, not as they were), and streaming tasks can't, so a change is
/// refused while they follow the table. (A keyed table's change hands them the rows it replaces as an append table's does,
/// its upserts' new rows and the old rows as `{t}$deleted`'s: `change::appends`, `Append::followed`.)
/// The GROUP BY views among them that can't subtract what the change takes back (`subtracts`), and those that join the
/// table (`View::looks_up`), have the groups it touches worked out again in its commit (`rework`): they are marked to take
/// markers first (`marked`).
/// Its answer is kept (`Kept::followed`) while nothing it was worked out from changes (`Catalog::seen`): the entries of the
/// table and of the views it walked, and anything else a commit may change (a view, a task). A loader's batch writes the log
/// alone, which changes none of them, so a keyed table's loaders work out what follows it once, not under the lock per batch.
pub async fn can_follow(lake: &Lake, table: &str) -> Result<()> {
    let kept = lake.state::<Kept>().ok();
    if kept.as_ref().is_some_and(|k| k.followed.lock().unwrap().get(table).is_some_and(|s| lake.cat.still(s))) {
        return Ok(());
    }
    let at = lake.cat.version(); // (before anything the answer is made from)
    let mut read = vec![table.to_string()];
    let (not, reworked) = follows(lake, table, true, true, &mut read).await?;
    ensure!(not.is_empty(), coded("2BP01", format!("{table}'s rows can't change while these follow it: {}. Drop them first, or change a copy of the table", not.join("; "))));
    marked(lake, &reworked).await?;
    if let Some(k) = kept {
        // (a view marked just now wrote its entry after `at`: the next answer is kept)
        match at.and_then(|at| lake.cat.seen(read, Part::Entries, at)) {
            Some(s) => k.followed.lock().unwrap().insert(table.to_string(), s),
            None => k.followed.lock().unwrap().remove(table),
        };
    }
    Ok(())
}

/// What the views of `table` (`meta`) take from a TTL it is given: those that run whole run as time passes too (`Full::timed`), as one
/// made after it does: their entries, for its commit. Refused while a view is kept from each change of it, or joins it so
/// (`followable_tables`, `rules_of_change::chosen`: made after it, they run whole).
pub(crate) async fn given_a_ttl(lake: &Lake, table: &str, meta: &TableMeta) -> Result<Vec<(String, Vec<u8>)>> {
    let mut views = VIEWS.all(&lake.cat).await?;
    if meta.taken_back || meta.looked_up {
        let kept: Vec<&str> = views.iter().filter(|(_, v)| (v.inline() && v.source == table) || v.looks_up.iter().any(|t| t == table)).map(|(name, _)| name.as_str()).collect();
        let them = kept.join(", ");
        ensure!(kept.is_empty(), coded("0A000", format!("{table}: a TTL takes rows away without a write, and {them} would go on counting them, kept from each write to {table}: DROP MATERIALIZED VIEW {them}, change the TTL, then make each again (it runs its whole query when {table} changes)")));
    }
    let mut puts = vec![];
    for (name, v) in &mut views {
        if let Some(full) = v.rerun.as_mut().and_then(|r| r.full.as_mut()).filter(|f| !f.timed && f.reads.iter().any(|t| t == table)) {
            full.timed = true;
            puts.push((view_key(name), json(v)));
        }
    }
    Ok(puts)
}

/// Another engine's change to `table` (`adopt`): refused, naming them, where views kept from each change follow it (a keyed
/// table's `TableMeta::taken_back`), whose rows its leader looks up by key as they land (`constraints::append`). Its rows aren't,
/// so the views couldn't take back the rows it replaces (keyed views B3).
pub async fn not_taken_back(lake: &Lake, table: &str, meta: &TableMeta) -> Result<()> {
    if !meta.taken_back {
        return Ok(());
    }
    let names: Vec<String> = VIEWS.all(&lake.cat).await?.into_iter().filter(|(_, v)| v.inline() && v.source == table).map(|(view, v)| v.shown(&view).to_string()).collect();
    Err(crate::codes::coded("0A000", format!("{table} is keyed, and views kept from each change follow it ({}): another engine's change to it doesn't reach them, which take back the rows each change replaces. Write its rows through Pondra (INSERT, MERGE, COPY or a loader)", names.join(", "))))
}

/// An INSERT into `table`, which GROUP BY views join (`TableMeta::looked_up`, M18b): they work the groups it touches out
/// again, so what follows them takes a change of their rows, as `can_follow` asks of a change (and marks those that rework).
pub async fn can_follow_joined(lake: &Lake, table: &str) -> Result<()> {
    let (mut not, mut reworked) = (vec![], vec![]);
    for (view, _) in VIEWS.all(&lake.cat).await?.into_iter().filter(|(_, v)| v.inline() && v.looks_up.iter().any(|t| t == table)) {
        let (n, r) = follows(lake, &view, true, true, &mut vec![]).await?;
        not.extend(n);
        reworked.extend(r);
    }
    ensure!(not.is_empty(), coded("0A000", format!("{table}'s rows change the groups of the views that join it, and these follow those views: {}. Drop them first, or write a copy of the table", not.join("; "))));
    marked(lake, &reworked).await
}

/// A run that takes rows back out of `table` (a view's own run, `rerun::commit`) marks the GROUP BY views that rework
/// groups of it to take markers first, as `can_follow` does for a change. Unlike `can_follow` it doesn't refuse what can't
/// follow: a run can't wait for a streaming task to stop following the view, and every run would fail for good.
pub(crate) async fn mark_followers(lake: &Lake, table: &str) -> Result<()> {
    let (_, reworked) = follows(lake, table, true, true, &mut vec![]).await?;
    marked(lake, &reworked).await
}

/// What follows `table` and can't take its rows' changes, and why: its views, what follows them
/// (a flow: a row-by-row view's rows change as its source's do; a GROUP BY view's partial rows
/// taken back arrive as new ones), and its tasks.
#[cfg(test)]
pub(crate) async fn cannot_follow(lake: &Lake, table: &str) -> Result<Vec<String>> { Ok(follows(lake, table, true, true, &mut vec![]).await?.0) }

/// `cannot_follow`'s list, and the GROUP BY views a change of `table`'s rows works groups of out again (`rework`), with
/// what follows them: a view of such a view takes those groups' rows as they were and as they are now, a change of rows.
/// `append`: `table` keeps rows as they come (a table's; a view's that isn't a GROUP BY's partial rows, or that works the groups a
/// change touches out again); `old`: the change hands its followers the rows it takes back (a table's `$deleted`, a
/// keyed table's as `Append::followed` gives them; a view's, as `append`). `read`: the views whose entries it read, added to.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn follows<'a>(lake: &'a Lake, table: &'a str, append: bool, old: bool, read: &'a mut Vec<String>) -> futures::future::BoxFuture<'a, Result<(Vec<String>, Vec<String>)>> {
    Box::pin(follows_body(lake, table, append, old, read))
}

/// `follows`'s body, as its box polls it.
async fn follows_body(lake: &Lake, table: &str, append: bool, old: bool, read: &mut Vec<String>) -> Result<(Vec<String>, Vec<String>)> {
    let (mut not, mut reworked) = (vec![], vec![]);
    for (view, v, meta) in tabled(lake, &|v| v.follows(table), read).await? {
        let name = view.as_str();
        // (EMIT FINAL's view takes the writes to the tables it joins: the groups still open are worked out again, and those kept
        // stay as they were)
        let joined = v.once.is_some() && v.source != table;
        match if joined { None } else { unfollowable(lake, &v, &meta, append).await? } {
            Some(w) => not.push(format!("view {} ({w})", v.shown(name))),
            None => {
                let rework = v.inline() && !meta.merge.is_empty() && (v.looks_up.iter().any(|t| t == table) || (old && !subtracts(&meta)));
                if rework {
                    reworked.push(name.to_string());
                }
                let followed = rework || meta.merge.is_empty();
                let (n, r) = follows(lake, name, followed, followed, read).await?;
                not.extend(n);
                reworked.extend(r);
                // (it takes rows back, but for those whose parts are `too_large`)
                if old && !followed && floats(&meta) {
                    reworked.push(name.to_string());
                    reworked.extend(follows(lake, name, true, true, read).await?.1);
                }
            }
        }
    }
    for (task, t) in crate::tasks::STREAMS.all(&lake.cat).await? {
        if t.source == table {
            not.push(format!("task {task} (streaming tasks see new rows only)"));
        }
    }
    Ok((not, reworked))
}

/// GROUP BY views a change works groups of out again take markers from now on (`TableMeta::resets`): their entries say
/// so before the change commits its first, so every read takes a marker for one. The writer holds the lake's lock (no
/// tiering round or other change between), and a view marked so reads as it did until a marker comes.
async fn marked(lake: &Lake, views: &[String]) -> Result<()> {
    let mut puts = vec![];
    for v in views {
        let Some(mut m) = lake.cat.get::<TableMeta>(&table_key(v)).await? else { continue };
        if m.resets {
            continue;
        }
        if puts.is_empty() {
            crate::format::require(lake, crate::format::RESETS, "a change of rows that a GROUP BY view with a min or max, or without count(*), follows").await?;
        }
        m.resets = true;
        puts.push((table_key(v), json(&m)));
    }
    if !puts.is_empty() {
        lake.cat.commit(puts, &[]).await?;
    }
    Ok(())
}

/// A view of sessions or of matches (`name`) over a row view of joined tables (`source`, `by_source`) takes each of its rows once: from
/// then on a write to a table that view joins, which changes rows it has, is refused (`can_follow_joined`). Said as it is made.
pub(crate) async fn holds_joined(lake: &Lake, name: &str, source: &str, src: &TableMeta) -> Result<()> {
    if let Some(u) = lake.cat.get::<View>(&view_key(source)).await?.filter(|u| by_source(u, src)) {
        crate::routines::heard(crate::answer::Notice::notice(format!("{source} joins {0}, and {name} takes each row of {source} once: from now on a write to {0} is refused while {name} is there. A join of two streams (WITH (join = 'streams', time = …, within_secs = …)) takes both tables' writes", u.looks_up.join(", "))));
    }
    Ok(())
}

/// A row view of the tables it joins (`View::looks_up` on an append table, M18c): its rows carry their source row's
/// `_row_id` and `_created_at` (one source row's as many as the rows it matched), and a change under its source or a write
/// to a table it joins works the source rows it touches out again in its commit (`rework_rows`).
pub(crate) fn by_source(v: &View, meta: &TableMeta) -> bool { !v.looks_up.is_empty() && meta.merge.is_empty() }

/// Can a GROUP BY view's table take its source's old rows back from them alone: their sums and counts subtracted, its
/// count(*) dropping the groups they empty? Else a change works the groups it touches out again (`rework`): a min or a
/// max, no count(*), an unsigned sum (which can't go below what it holds), a sum of what may be NULL (`null_sums`), or a
/// plain sum of DOUBLEs or REALs, whose rounding would stay behind (`rounds`).
pub(crate) fn subtracts(meta: &TableMeta) -> bool {
    !meta.null_sums && !rounds(meta) && meta.merge.values().all(|f| ["sum", "count"].contains(&f.as_str()) || crate::finish::parts(f))
        && meta.merge.values().any(|f| f == "count")
        && !meta.columns().any(|(c, t)| meta.merge.contains_key(c) && t.starts_with("UInt"))
}

/// Does `meta`, a GROUP BY view's table, keep a sum of DOUBLEs or REALs as one number (or a variance's `finish::MOMENTS`)?
/// 1e16 + 0.75 is 1e16: with the 1e16 taken back the sum was 0.
fn rounds(meta: &TableMeta) -> bool {
    meta.columns().any(|(c, t)| meta.merge.get(c).is_some_and(|m| m == crate::finish::MOMENTS || (m == "sum" && t.starts_with("Float"))))
}

/// Does it keep an average's or a variance's parts over DOUBLEs? They hold twice a DOUBLE's digits, so what they take back
/// is taken whole, unless it is `too_large`: so such a view may work groups out again too.
fn floats(meta: &TableMeta) -> bool {
    use datafusion::arrow::datatypes::DataType;
    meta.schema().is_ok_and(|s| s.fields().iter().any(|f| match f.data_type() {
        DataType::Struct(parts) => meta.merge.get(f.name()).is_some_and(|m| crate::finish::parts(m)) && parts.iter().any(|f| f.data_type().is_floating()),
        _ => false,
    }))
}

/// The largest sum (of squares, for a variance) that parts take back: what is left keeps what is above 2^50 * 2^-105, 3e-17.
const TAKEN_BACK: f64 = (1u64 << 50) as f64;

/// Has one of `rows`, a view's partial rows of a change's old rows, parts too large to take back: past `TAKEN_BACK`, scaled
/// as the sums of 1e150 are, or a NaN or an infinity, which stays one whatever is taken from it?
pub(crate) fn too_large(rows: &[RecordBatch], meta: &TableMeta) -> bool {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::{DataType, Float64Type};
    let part = |c: &datafusion::arrow::array::ArrayRef| match c.data_type() {
        DataType::Float64 => c.as_primitive::<Float64Type>().iter().flatten().any(|x| x.is_nan() || x.abs() > TAKEN_BACK),
        DataType::Boolean => c.as_boolean().true_count() > 0,
        _ => false,
    };
    rows.iter().any(|b| b.schema().fields().iter().zip(b.columns()).any(|(f, c)| {
        meta.merge.contains_key(f.name()) && c.as_struct_opt().is_some_and(|s| s.columns().iter().any(part))
    }))
}

/// Why view `v` (its table `meta`) can't take a change of the rows of the table it follows, which keeps partial rows unless
/// `append`; None when it can (or what follows it might not: `cannot_follow`). `EXPLAIN CREATE` says it before (M11).
pub(crate) async fn unfollowable(lake: &Lake, v: &View, meta: &TableMeta, append: bool) -> Result<Option<&'static str>> {
    Ok(match () {
        _ if v.emit.is_some() || v.sessions.is_some() || v.once.is_some() || v.matches.is_some() => Some("emits windows, sessions or matches once"),
        _ if v.join.is_some() => Some("pairs two streams' rows as they arrive"),
        _ if v.rerun.is_some() => None, // (it works the groups a change touches out again)
        _ if !append => None,
        _ if !v.looks_up.is_empty() => None, // (a GROUP BY view of the tables it joins: the groups a change touches are worked out again, M18b)
        _ if meta.merge.is_empty() && !v.ids => Some("isn't row by row over the table alone or its joins to it (a subquery, …), or was made before Pondra could follow it: make it again"),
        _ if meta.merge.is_empty() => None,
        _ if !alone(&plan(lake, v).await?, true) => Some("reads other tables too"),
        _ => None, // (what it can't subtract, the change works out again in its commit: `subtracts`, `rework`)
    })
}

/// The views that keep the rows of `table` row by row, over it alone (`View::ids`) or over the tables it is joined to
/// (`by_source`), and theirs, each once with its table: a change of its rows changes theirs.
pub async fn row_views(lake: &Lake, table: &str) -> Result<Vec<(String, TableMeta)>> {
    let (mut out, mut next) = (vec![], vec![table.to_string()]);
    let mut seen = std::collections::HashSet::new();
    while let Some(t) = next.pop() {
        let over = |v: &View| v.source == t && v.ids || v.inline() && !v.looks_up.is_empty() && (v.source == t || v.looks_up.contains(&t));
        for (name, v, meta) in tabled(lake, &over, &mut vec![]).await? {
            if (v.ids || by_source(&v, &meta)) && seen.insert(name.clone()) {
                next.push(name.clone());
                out.push((name, meta));
            }
        }
    }
    Ok(out)
}

/// The views that `wanted` takes, each with its table; their names join `read`. A swap of views in one commit (`Ddl::Remade`) or a
/// DROP between the list's read and a table's takes that table away: what the list says of the others is as old then, so it is read
/// again. A view with no table in three lists has none to change.
pub(crate) async fn tabled(lake: &Lake, wanted: &(dyn Fn(&View) -> bool + Send + Sync), read: &mut Vec<String>) -> Result<Vec<(String, View, TableMeta)>> {
    let mut found = vec![];
    for _ in 0..3 {
        let (views, mut gone) = (VIEWS.all(&lake.cat).await?, false);
        found.clear();
        for (name, v) in views.into_iter().filter(|(_, v)| wanted(v)) {
            read.push(name.clone());
            match lake.cat.get(&table_key(&name)).await? {
                Some(meta) => found.push((name, v, meta)),
                None => gone = true,
            }
        }
        if !gone {
            break;
        }
    }
    Ok(found)
}

/// The view's query as planned, its source read as a plain table (how the source keeps its rows, a GROUP BY view's
/// combining read with its markers, is the source's own): what it reads is its definition's, whoever asks (the node's
/// own scope), so the lake's tables, whatever the session that changes one has under a name of theirs (`set::of_node`).
async fn plan(lake: &Lake, v: &View) -> Result<LogicalPlan> {
    let src: TableMeta = lake.cat.get(&table_key(&v.source)).await?.with_context(|| format!("no table {}", v.source))?;
    crate::set::of_node(Box::pin(over_plain(lake, &v.sql, &v.source, &src, &crate::auth::Principal::node().scope.upkeep()))).await
}

/// Query `sql` planned over its source `source` (`src`) read as a plain table of its columns, the other tables it reads as
/// they are (`plan`'s reading).
async fn over_plain(lake: &Lake, sql: &str, source: &str, src: &TableMeta, scope: &crate::rights::Scope) -> Result<LogicalPlan> {
    let planned = crate::sys::planned(sql)?;
    let ctx = crate::query::over_ctx(lake, source, src.sql_schema()?, vec![], &planned, scope).await?;
    Ok(crate::engine::sql(&ctx, &planned).await?.into_unoptimized_plan())
}

/// Does a view keep each row's source row id (`View::ids`): row by row (`alone`) over a table, over a view that keeps
/// them, one kept by key, or a row view of the tables it joins (M18c), whose rows change: then a row keeps its first
/// source row's id. `plan`: the plan its table keeps; `merge`: how its aggregates merge (none: row by row).
pub(crate) fn keeps_ids(plan: &LogicalPlan, merge: &BTreeMap<String, String>, upstream: Option<&View>, src: &TableMeta) -> bool {
    merge.is_empty() && alone(plan, false) && upstream.is_none_or(|u| u.ids || u.rerun.is_some() || by_source(u, src))
}

/// Does a view read its source alone, row by row: projections and filters over one table, no
/// subquery (`grouped`: under a GROUP BY too)? Only then can it take a changed row back, since
/// anything else it read would be as it is when the change comes, not as it was.
pub(crate) fn alone(p: &LogicalPlan, grouped: bool) -> bool {
    use datafusion::logical_expr::LogicalPlan::*;
    let node = matches!(p, Projection(_) | Filter(_) | SubqueryAlias(_) | TableScan(_)) || (grouped && matches!(p, Aggregate(_)));
    let subquery = |e: &Expr| crate::optimize::any_in(e, &mut |e| matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)));
    node && !p.expressions().iter().any(subquery) && p.inputs().len() <= 1 && p.inputs().iter().all(|i| alone(i, grouped))
}

/// The rows every view derives from a flush's new rows, per view table. A change's old rows
/// (`{source}$deleted`, `change.rs`) are taken back: subtracted from a view that adds up, and, for
/// a row-by-row view, its rows of them go to `{view}$deleted` (whose rows reads leave out).
/// A view of a view takes the rows that view derives here (ADR-036 §1: a flow, bronze → silver
/// → gold, in one flush, so in one commit): views go after the views they follow (`in_order`).
/// Expectations keep, drop or refuse each view's new rows (`expected`), counted in
/// `pondra$expectations`; the rows they drop go to `pondra$rejects` with the run that brought them.
/// `runs` names each batch of `new` (same table, same place): its producer, whose job it names (`rejects::run`).
/// A view that drops rows works out each run's rows on their own, so each reject names its own; any
/// other view takes a table's new rows at once, as it did, and its rows name the runs it had.
/// `views`: the lake's, `in_order` (`derive_hook` reads them).
async fn derive(lake: &Lake, new: &BTreeMap<String, Vec<RecordBatch>>, runs: &BTreeMap<String, Vec<String>>, views: Vec<(String, View)>) -> Result<Vec<(String, RecordBatch)>> {
    let (mut out, mut made) = (vec![], BTreeMap::<String, Vec<(RecordBatch, String)>>::new());
    let fed = |t: &str| -> Option<Vec<(RecordBatch, String)>> {
        let named = runs.get(t);
        new.get(t).map(|b| b.iter().enumerate().map(|(i, b)| (b.clone(), named.and_then(|r| r.get(i)).map_or(String::new(), |p| crate::rejects::run(p).to_string()))).collect())
    };
    let followed: std::collections::HashSet<String> = views.iter().map(|(_, v)| v.source.clone()).collect();
    for (target, v) in views {
        if !v.inline() {
            continue; // (sessions are cut as they close; stream joins and views kept by key run once rows commit)
        }
        let gone_from = crate::sys::deleted(&v.source);
        let rows: Vec<Vec<(RecordBatch, String)>> = [fed(&v.source), made.get(&v.source).cloned()].into_iter().flatten().collect();
        let gone: Vec<Vec<RecordBatch>> = [fed(&gone_from), made.get(&gone_from).cloned()].into_iter().flatten().map(|r| r.into_iter().map(|(b, _)| b).collect()).collect();
        // (a GROUP BY view's writes to the tables it joins, each's old rows and new: M18b)
        let looked: Vec<(String, Vec<RecordBatch>, Vec<RecordBatch>)> = v.looks_up.iter().filter_map(|t| {
            let some = |b: Option<Vec<(RecordBatch, String)>>| b.into_iter().flatten().map(|(b, _)| b).filter(|b| b.num_rows() > 0).collect::<Vec<_>>();
            let (old, new) = (some(fed(&crate::sys::deleted(t))), some(fed(t)));
            (!old.is_empty() || !new.is_empty()).then(|| (t.clone(), old, new))
        }).collect();
        if rows.is_empty() && gone.is_empty() && looked.is_empty() {
            continue;
        }
        let apart = looked.is_empty(); // (no write to a table it joins came with these)
        if !v.looks_up.is_empty() {
            crate::rerun::note_reads(lake, &v, None, &own_work(lake).1).await; // (the files written meanwhile keep those columns)
        }
        let meta: TableMeta = lake.cat.get(&table_key(&target)).await?.context("view without table")?;
        // (worked out again only by a write under the lake's lock, no commit between the one it reads as of and its own; else
        // as before, the groups left as they were: the view is owed a part of the flush all the same, `Inline::by_source`)
        let joined = match LOCKED.try_with(|l| *l).unwrap_or(false) && (meta.resets || by_source(&v, &meta)) {
            true => looked,
            false => vec![],
        };
        if rows.is_empty() && gone.is_empty() && joined.is_empty() {
            out.push((target.clone(), RecordBatch::new_empty(meta.schema()?)));
            continue;
        }
        // (a view made before `pondra$rejects` was keeps them once the table is there: `rejects::made`)
        let takes = match v.expect.iter().any(|e| e.on != OnViolation::Keep) {
            true => crate::rejects::takes(lake).await?,
            false => None,
        };
        let keeps = takes.is_some();
        let old: Vec<RecordBatch> = gone.iter().flatten().filter(|b| b.num_rows() > 0).cloned().collect();
        if by_source(&v, &meta) && (!joined.is_empty() || !old.is_empty()) {
            // A change under its source, or a write to a table it joins: the source rows it touches worked out again (M18c).
            // The views that follow it take those rows as they were and as they are now: a change of its rows.
            let run = by_run(rows.iter().flatten().cloned().collect(), false).into_iter().map(|(r, _)| r).collect::<Vec<_>>().join(", ");
            let new: Vec<RecordBatch> = rows.into_iter().flatten().map(|(b, _)| b).filter(|b| b.num_rows() > 0).collect();
            let (now, was) = rework_rows(lake, &target, &v, &meta, &old, &new, joined).await?;
            let (kept, also, rejected) = expected(&target, &v, &meta.typed_schema()?, now, false, &run)?;
            out.push((target.clone(), kept.clone()));
            out.push((crate::sys::deleted(&target), was.clone()));
            out.extend(also);
            out.extend(taken_back(&v, &meta, &was)?);
            if let (Some(r), Some(with_id)) = (rejected, takes) {
                out.push((crate::rejects::TABLE.to_string(), crate::rejects::as_taken(r, with_id)?));
            }
            made.entry(target.clone()).or_default().push((kept, run));
            made.entry(crate::sys::deleted(&target)).or_default().push((was, String::new()));
            continue;
        }
        // A write to one table the view inner-joins (or the kept side of an outer join) says by itself which rows its query gains
        // and loses (`rules_of_change::appends_alone`): `by_itself`, taken by its difference below. An append's rows are all new
        // (`alone`): their partial rows are added, as its source's appends' are, and no group is worked out again. Rows of it that
        // match nothing yet give no part; the source's appends wait while it is packed and sequenced (`views::holding`), as for
        // M18b, and a flush whose view rows read the source as it was goes back to be packed again (catalog log.rs
        // `reworks && since(source)`).
        let by_itself: Option<crate::rerun::Written> = match joined.as_slice() {
            [(t, old_rows, new_rows)] if !meta.merge.is_empty() && !by_source(&v, &meta) && rows.iter().flatten().all(|(b, _)| b.num_rows() == 0) && old.is_empty() => {
                let written = lake.cat.get::<TableMeta>(&table_key(t)).await?.filter(|m| m.merge.is_empty());
                let shaped = match crate::rerun::shape(lake, &crate::sys::planned(&v.sql)?, &v.source, None, &own_work(lake).1).await? {
                    Some(p) => crate::rules_of_change::appends_alone(&p, t),
                    None => false,
                };
                written.filter(|_| shaped).map(|meta| crate::rerun::Written { table: t.clone(), meta, old: old_rows.clone(), new: new_rows.clone() })
            }
            _ => None,
        };
        let alone: Option<String> = by_itself.as_ref().filter(|w| w.meta.key.is_empty() && w.old.is_empty()).map(|w| w.table.clone());
        // (the plain loop below runs over the joined table's rows, with their runs, as the view's own rows then)
        let rows = match &alone {
            Some(t) => vec![fed(t).unwrap_or_default().into_iter().filter(|(b, _)| b.num_rows() > 0).collect()],
            None => rows,
        };
        // (the partial rows it takes back, where it can: `subtracts`)
        let mut taken = vec![];
        if joined.is_empty() && !meta.merge.is_empty() && (old.is_empty() || subtracts(&meta)) {
            for gone in &gone {
                taken.push(view_rows(lake, &v, &meta, gone, false).await?);
            }
        }
        let again = !old.is_empty() && (!subtracts(&meta) || (meta.resets && floats(&meta) && too_large(&taken, &meta)));
        if alone.is_none() && !meta.merge.is_empty() && (!joined.is_empty() || again) {
            // A change it can't take from its rows, or a write to a table it joins: the groups it touches worked out again
            // (M18a, M18b). The views that follow it take those groups' rows as they were and as they are now: a change of its rows.
            let run = by_run(rows.iter().flatten().cloned().collect(), false).into_iter().map(|(r, _)| r).collect::<Vec<_>>().join(", ");
            let new: Vec<RecordBatch> = rows.into_iter().flatten().map(|(b, _)| b).filter(|b| b.num_rows() > 0).collect();
            // (by its difference, where that and the view's own rows show what stays: not for a view that another follows, which takes
            // the groups as they were and as they are; nor where more than one of the tables it reads changed)
            let (part, parts) = match &by_itself {
                _ if followed.contains(&target) || crate::by_difference::takes(&v, &meta)?.is_none() => (None, vec![]),
                Some(w) => {
                    let (old, new) = w.rows(lake, own_work(lake).0).await?;
                    crate::by_difference::rows(lake, &target, &v, &meta, &w.table, &old, &new).await?
                }
                None if apart && !subtracts(&meta) => crate::by_difference::rows(lake, &target, &v, &meta, &v.source, &old, &new).await?,
                None => (None, vec![]),
            };
            if let Some(part) = part {
                out.push((target.clone(), part));
                continue;
            }
            let (marks, now, was) = rework(lake, &target, &v, &meta, &old, &new, parts, joined, followed.contains(&target)).await?;
            if let Some(o) = &v.once {
                // (its source's rows for groups kept already, or, in a commit with none, the groups kept that this write changes)
                let late = match crate::once::late(lake, &target, &v, o, &new).await? {
                    Some(l) => Some(l),
                    None => crate::once::late_groups(lake, &target, &v, o, &now, Some(&marks)).await?,
                };
                out.extend(late.map(|l| (EXPECTED.to_string(), l)));
            }
            let (kept, also, rejected) = expected(&target, &v, &meta.typed_schema()?, now, false, &run)?;
            out.push((target.clone(), datafusion::arrow::compute::concat_batches(&marks.schema(), &[marks.clone(), crate::query::conform(&kept, &marks.schema())?])?));
            out.extend(also);
            if let (Some(r), Some(with_id)) = (rejected, takes) {
                out.push((crate::rejects::TABLE.to_string(), crate::rejects::as_taken(r, with_id)?));
            }
            made.entry(target.clone()).or_default().push((kept, run));
            made.entry(crate::sys::deleted(&target)).or_default().extend(was.map(|w| (w, String::new())));
            continue;
        }
        let mut parts = vec![];
        for rows in rows {
            for (run, rows) in by_run(rows, keeps) {
                let rows_now = match &alone {
                    Some(t) => partial_rows(lake, &v, &meta, t, &rows).await?,
                    None => view_rows(lake, &v, &meta, &rows, false).await?,
                };
                let (kept, also, rejected) = expected(&target, &v, &meta.typed_schema()?, rows_now, false, &run)?;
                if let (Some(o), Some(_)) = (&v.once, &alone) {
                    parts.extend(crate::once::late_groups(lake, &target, &v, o, &kept, None).await?.map(|l| (EXPECTED.to_string(), l, String::new())));
                }
                parts.push((target.clone(), kept, run.clone()));
                parts.extend(also.into_iter().map(|(t, b)| (t, b, String::new())));
                if let (Some(r), Some(with_id)) = (rejected, takes) {
                    parts.push((crate::rejects::TABLE.to_string(), crate::rejects::as_taken(r, with_id)?, String::new()));
                }
                if let (Some(o), None) = (&v.once, &alone) {
                    parts.extend(crate::once::late(lake, &target, &v, o, &rows).await?.map(|l| (EXPECTED.to_string(), l, String::new()))); // (rows for groups already kept)
                }
            }
        }
        for back in taken {
            parts.push((target.clone(), negated(&back, &meta)?, String::new()));
        }
        for gone in gone.iter().filter(|_| meta.merge.is_empty()) {
            match () {
                _ if v.ids => {
                    let back = let_in(&v, &meta, view_rows(lake, &v, &meta, gone, true).await?)?;
                    parts.extend(taken_back(&v, &meta, &back)?.into_iter().map(|(t, b)| (t, b, String::new())));
                    parts.push((crate::sys::deleted(&target), back, String::new()));
                }
                _ => {}
            }
        }
        for (t, b, run) in parts {
            if b.num_rows() > 0 && t != EXPECTED && t != crate::rejects::TABLE && !t.starts_with(crate::rules::whole::PREFIX) {
                made.entry(t.clone()).or_default().push((b.clone(), run)); // (for the views that follow this one)
            }
            out.push((t, b));
        }
    }
    Ok(out)
}

/// The views a write worked out again (`rework`), by lake: `rules_of_change::appends_alone` holds for the append that took the
/// rows as partial rows instead (tests say which views must be reworked, and which never).
#[cfg(test)]
pub(crate) static REWORKED: std::sync::Mutex<std::collections::BTreeSet<String>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// A change a GROUP BY view can't take from its rows alone (`subtracts`), worked out again in the change's commit (M18a):
/// the groups its source's old and new rows touch, from the source as of now without the old rows and with the new
/// (`rerun::after_change`; `parts`: the partial rows of the old rows and of the new, where `by_difference` made them). A view of the tables it joins (`View::looks_up`, M18b) takes the writes to them (`joined`:
/// each's old rows and new) and its source's alike (`rerun::after_writes`). Returns its table's markers, one a group (`_reset`, that commit: the group's rows up to it
/// are gone, `query::latest_sql`; rows that land past it stay, being past it), with the table's other columns NULL; the
/// groups' rows now, one a group that still has rows; and, when a view follows it (`followed`), the groups' rows as they
/// were.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn rework(lake: &Lake, target: &str, v: &View, meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch], parts: Vec<RecordBatch>, joined: Vec<(String, Vec<RecordBatch>, Vec<RecordBatch>)>, followed: bool) -> Result<(RecordBatch, RecordBatch, Option<RecordBatch>)> {
    use datafusion::arrow::array::{new_null_array, Int64Array};
    use datafusion::arrow::compute::{concat_batches, filter_record_batch, not};
    #[cfg(test)]
    REWORKED.lock().unwrap().insert(format!("{}/{target}", lake.url));
    ensure!(meta.resets, "{target} doesn't take markers yet (`views::can_follow` marks it before the change)");
    let (at, node) = own_work(lake);
    let src: TableMeta = lake.cat.get(&table_key(&v.source)).await?.with_context(|| format!("no table {}", v.source))?;
    let schema = meta.schema()?;
    let key_at = meta.key.iter().map(|k| schema.index_of(k)).collect::<std::result::Result<Vec<_>, _>>()?;
    let (keys, now) = match v.looks_up.is_empty() {
        true => {
            // (the groups, as the view's table keys them: its rows of the old rows and of the new)
            let mut touched = parts;
            if touched.is_empty() {
                for rows in [old, new].into_iter().filter(|r| r.iter().any(|b| b.num_rows() > 0)) {
                    touched.push(view_rows(lake, v, meta, rows, false).await?);
                }
            }
            let keys = concat_batches(&schema, &touched)?.project(&key_at)?;
            let rows = crate::rerun::after_change(lake, v, &src, old, new, at, &node).await?;
            let rows = rows.iter().map(|b| crate::query::cast_as(b, &schema)).collect::<Result<Vec<_>>>()?;
            (keys, concat_batches(&schema, &rows)?)
        }
        false => {
            let mut writes = vec![];
            if old.iter().chain(new).any(|b| b.num_rows() > 0) {
                writes.push(crate::rerun::Written { table: v.source.clone(), meta: src, old: old.to_vec(), new: new.to_vec() });
            }
            for (table, old, new) in joined {
                let meta = lake.cat.get(&table_key(&table)).await?.with_context(|| format!("no table {table}"))?;
                writes.push(crate::rerun::Written { table, meta, old, new });
            }
            let (touched, rows) = crate::rerun::after_writes(lake, target, v, &meta.key, &writes, at, &node, &[]).await?;
            let key_schema: datafusion::arrow::datatypes::SchemaRef = Arc::new(schema.project(&key_at)?);
            let keys = touched.iter().map(|b| {
                let at = meta.key.iter().map(|k| b.schema().index_of(k)).collect::<std::result::Result<Vec<_>, _>>()?;
                crate::query::cast_as(&b.project(&at)?, &key_schema)
            }).collect::<Result<Vec<_>>>()?;
            let rows = rows.iter().map(|b| crate::query::cast_as(b, &schema)).collect::<Result<Vec<_>>>()?;
            (concat_batches(&key_schema, &keys)?, concat_batches(&schema, &rows)?)
        }
    };
    // (the keys and the rows they're matched against marked as the table holds them, so a jsonb key compares by value; the rows
    // kept are `b`'s own, as they were)
    let keys = meta.typed_rows(keys)?;
    let among = |b: &RecordBatch| -> Result<RecordBatch> { Ok(filter_record_batch(b, &not(&crate::constraints::absent(&meta.typed_rows(b.clone())?, &keys, &meta.key)?)?)?) };
    let now = among(&now)?;
    // (each group once: a group the old and the new rows both touch is one marker)
    let marks = {
        let mut seen = std::collections::HashSet::new();
        let once = datafusion::arrow::array::BooleanArray::from(group_bytes(&keys)?.into_iter().map(|k| Some(seen.insert(k))).collect::<Vec<_>>());
        markers(meta, &filter_record_batch(&keys, &once)?, at)?
    };
    let was = match followed {
        true => Some(among(&cast_rows(lake, target, meta, at, &node).await?)?),
        false => None,
    };
    Ok((marks, now, was))
}

/// The groups of `keys` (a view's key columns, marked as its table holds them, `TableMeta::typed_rows`), each as bytes that only its
/// equals share: -0.0 and 0.0 are one group, and 24 hours and a day.
pub(crate) fn group_bytes(keys: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    let converter = datafusion::arrow::row::RowConverter::new(keys.columns().iter().map(|c| datafusion::arrow::row::SortField::new(c.data_type().clone())).collect())?;
    let rows = converter.convert_columns(&keys.columns().iter().zip(keys.schema().fields().iter()).map(|(c, f)| crate::sql_order::one_spelling(f, c)).collect::<datafusion::common::Result<Vec<_>>>()?)?;
    Ok((0..keys.num_rows()).map(|i| rows.row(i).as_ref().to_vec()).collect())
}

/// A marker for each group of `keys` (each once), as `meta`'s table takes them (`_reset`): the group's rows up to commit `at` are gone.
pub(crate) fn markers(meta: &TableMeta, keys: &RecordBatch, at: u64) -> Result<RecordBatch> {
    use datafusion::arrow::array::{new_null_array, Int64Array};
    let marked = meta.reading().schema()?;
    let columns = marked.fields().iter().map(|f| Ok(match f.name().as_str() {
        RESET => std::sync::Arc::new(Int64Array::from(vec![at as i64; keys.num_rows()])) as datafusion::arrow::array::ArrayRef,
        c if meta.key.iter().any(|k| k == c) => keys.column_by_name(c).with_context(|| format!("no key column {c}"))?.clone(),
        _ => new_null_array(f.data_type(), keys.num_rows()),
    })).collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(marked, columns)?)
}

/// A rework's commit and scope: as of what the lake holds now (under its lock), read as the view's own work, whoever
/// wrote (the node's scope, as its definition reads).
pub(crate) fn own_work(lake: &Lake) -> (u64, crate::rights::Scope) { (lake.visible(), crate::auth::Principal::node().scope.upkeep()) }

/// A row view of the tables it joins (`by_source`, M18c), after a change under its source or a write to a table it joins
/// (`joined`: each's old rows and new): the source rows it touches worked out again in the write's commit. Those are the
/// source's written rows and the ones the joined tables' old and new rows match (`rerun::after_writes`, keyed by the
/// `_row_id` the view's rows carry); a write to the source alone touches its own rows. Returns their rows after the write, with their source rows' `_row_id` and
/// `_created_at`; and every row the view holds of them as of the write's snapshot, as `{view}$deleted` keeps them, each by
/// the version it has (a version is never guessed from the source's: a row worked out again has its own).
async fn rework_rows(lake: &Lake, target: &str, v: &View, meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch], joined: Vec<(String, Vec<RecordBatch>, Vec<RecordBatch>)>) -> Result<(RecordBatch, RecordBatch)> {
    use crate::text::{CREATED, ROW_ID};
    use datafusion::arrow::array::{AsArray, Int64Array};
    use datafusion::arrow::datatypes::Int64Type;
    let (at, node) = own_work(lake);
    let (touched, rows) = match joined.is_empty() {
        // (its source's rows alone: the new ones through the view's query, beside the tables it joins as they are)
        true if new.is_empty() => (vec![], vec![]),
        true => (vec![], vec![view_rows(lake, v, meta, new, false).await?]),
        false => {
            // (the source always, written or not: its rows carry their ids through the view's query)
            let src: TableMeta = lake.cat.get(&table_key(&v.source)).await?.with_context(|| format!("no table {}", v.source))?;
            let mut writes = vec![crate::rerun::Written { table: v.source.clone(), meta: src, old: old.to_vec(), new: new.to_vec() }];
            for (table, old, new) in joined {
                let meta = lake.cat.get(&table_key(&table)).await?.with_context(|| format!("no table {table}"))?;
                writes.push(crate::rerun::Written { table, meta, old, new });
            }
            crate::rerun::after_writes(lake, target, v, &[ROW_ID.to_string()], &writes, at, &node, &[ROW_ID, CREATED]).await?
        }
    };
    // (the source's written rows are touched whatever they match: the rows held of them go, so none outlives its row)
    let mut ids: Vec<i64> = touched.iter().chain(old).chain(new).filter_map(|b| b.column_by_name(ROW_ID)).flat_map(|c| c.as_primitive::<Int64Type>().iter().flatten().collect::<Vec<_>>()).collect();
    ids.sort_unstable();
    ids.dedup();
    let carried = [meta.to_columns(), vec![(ROW_ID.to_string(), "Int64".to_string()), crate::sys::columns()[2].clone()]].concat();
    let now_schema = crate::answer::schema(&carried)?;
    let was_schema = crate::answer::schema(&[carried, vec![("_old_version".to_string(), "Int64".to_string())]].concat())?;
    let now = rows.iter().map(|b| crate::query::conform(b, &now_schema)).collect::<Result<Vec<_>>>()?;
    let now = datafusion::arrow::compute::concat_batches(&now_schema, &now)?;
    if ids.is_empty() {
        return Ok((now, RecordBatch::new_empty(was_schema)));
    }
    // (the rows it holds of those source rows, with their system columns: `_version` as `_old_version`)
    let ctx = crate::query::session_for(lake, &format!("SELECT {ROW_ID} FROM {}", crate::write::sql_name(target)), "", Some(at), &node).await?;
    let held = ctx.table(crate::query::table_ref(target)).await?;
    let s = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![datafusion::arrow::datatypes::Field::new("__id", datafusion::arrow::datatypes::DataType::Int64, false)]));
    let of = ctx.read_batch(RecordBatch::try_new(s, vec![Arc::new(Int64Array::from(ids))])?)?;
    let held = held.join(of, datafusion::logical_expr::JoinType::LeftSemi, &[ROW_ID], &["__id"], None)?.collect().await?;
    let was = held.iter().map(|b| crate::query::conform(&crate::change::as_deleted(b)?, &was_schema)).collect::<Result<Vec<_>>>()?;
    Ok((now, datafusion::arrow::compute::concat_batches(&was_schema, &was)?))
}

/// A view's rows as of commit `at`, in its table's columns.
async fn cast_rows(lake: &Lake, view: &str, meta: &TableMeta, at: u64, scope: &crate::rights::Scope) -> Result<RecordBatch> {
    let sql = format!("SELECT * FROM {}", crate::write::sql_name(view));
    let ctx = session_for(lake, &sql, "", Some(at), scope).await?;
    let rows = ctx.sql(&sql).await?.collect().await?;
    let schema = meta.schema()?;
    let rows = rows.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
    Ok(datafusion::arrow::compute::concat_batches(&schema, &rows)?)
}

/// A table's new rows as a view works them out: each run's on its own for a view that drops rows
/// (`apart`), so each reject names its run; else all at once, named by the runs they came from.
fn by_run(rows: Vec<(RecordBatch, String)>, apart: bool) -> Vec<(String, Vec<RecordBatch>)> {
    let mut runs = BTreeMap::<String, Vec<RecordBatch>>::new();
    match apart && !rows.is_empty() {
        true => rows.into_iter().for_each(|(b, r)| runs.entry(r).or_default().push(b)),
        false => {
            let named: std::collections::BTreeSet<String> = rows.iter().map(|(_, r)| r.clone()).filter(|r| !r.is_empty()).collect();
            runs.insert(named.into_iter().collect::<Vec<_>>().join(", "), rows.into_iter().map(|(b, _)| b).collect());
        }
    }
    runs.into_iter().collect()
}

/// Views, each after the view it follows (by table name, without the `v/`).
fn in_order(views: Vec<(String, View)>) -> Vec<(String, View)> {
    let names: std::collections::HashSet<String> = views.iter().map(|(name, _)| name.clone()).collect();
    let (mut done, mut out, mut left) = (std::collections::HashSet::new(), vec![], views);
    while !left.is_empty() {
        let (ready, rest): (Vec<_>, Vec<_>) = left.into_iter().partition(|(_, v)| !names.contains(&v.source) || done.contains(&v.source));
        if ready.is_empty() {
            out.extend(rest); // (a loop: none can be made, as a view follows a table that exists)
            break;
        }
        done.extend(ready.iter().map(|(name, _)| name.clone()));
        out.extend(ready);
        left = rest;
    }
    out
}

/// The views whose rows are derived as flushes are packed (`derive`): the sequencer holds every
/// flush to them (`log::commit`, through `hook`). A flush carrying rows of a table such views follow must carry a
/// part for each (empty if it derived none), and none for a view it doesn't know: else its node
/// packs it again, with the views as they are now. So a view made (or dropped) mid-stream never
/// misses a flush's rows or gets them from a flush packed without it. Kept in the leader's
/// memory; `forget` after a view is made or dropped.
#[derive(Default)]
pub struct Inline {
    pub by_source: std::collections::HashMap<String, Vec<String>>, // table -> its views (and the GROUP BY views that join it)
    pub tables: std::collections::HashSet<String>,                  // the views' tables (and `$deleted`s)
    pub unbounded: Vec<(String, View)>,                             // views whose filling doesn't end yet
    pub joins: std::collections::HashMap<String, (String, Vec<String>)>, // a GROUP BY view's table -> its source, the tables it joins and their `$deleted`s (M18b)
    pub cuts: std::collections::HashMap<String, String>, // the open groups of a view that keeps each once -> the table that keeps them (`once::emit`)
    pub ids: std::collections::HashMap<String, String>,             // each view's id (`own_id`)
}

/// Is a view still being filled from its source's rows (`fill`, no `fill:{id}` mark yet)? A fill reads its source by name
/// (`fill_all`), so a RENAME of that source would have it read under a name that's gone: `ddl::carried_readers` waits for it.
pub(crate) async fn unfilled(lake: &Lake, entry: &str, v: &View) -> Result<bool> {
    Ok(v.fill.is_some() && lake.cat.get::<u64>(&producer_key(&format!("fill:{}", job_id(entry, v)))).await?.is_none())
}

/// The mark that view `v` (`entry`) has its first rows: its filling's, or, kept by key, its first run's, which works every group
/// out. None: it has none to wait for.
pub(crate) fn first_mark(entry: &str, v: &View) -> Option<String> {
    let job = job_id(entry, v);
    match (&v.fill, &v.rerun) {
        (Some(_), _) => Some(producer_key(&format!("fill:{job}"))),
        (None, Some(_)) => Some(producer_key(&crate::rerun::producer(job))),
        (None, None) => None,
    }
}

/// Lets go of the inline views (`inline`): a view was made, dropped or changed, so the next commit reads them again, and
/// the jobs that start from the views look at once (`jobs::records_changed`: a new view waited up to a second for its first run).
pub fn forget(lake: &Lake) {
    if let Ok(k) = lake.state::<Kept>() {
        k.forget();
    }
    crate::jobs::records_changed(lake, VIEWS.prefix);
}

impl Kept {
    fn forget(&self) {
        let mut cache = self.inline.lock().unwrap();
        *cache = None;
        self.forgotten.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// `i`, read from the catalog since the `seen`th `forget`, kept for the commits after, unless a `forget` came while it
    /// was read: a view made then isn't in it, and kept it would stay out for good, its filling never bounded and its
    /// source's rows never derived into it (a CREATE that waited forever, CI 12-09). The next look reads them again.
    fn keep(&self, seen: u64, i: &std::sync::Arc<Inline>) {
        let mut cache = self.inline.lock().unwrap();
        if self.forgotten.load(std::sync::atomic::Ordering::SeqCst) == seen {
            *cache = Some(i.clone());
        }
    }
}

/// Whether an inline view follows one of `tables`: a transaction's commit that writes one takes the lake's whole lock, not a
/// turn of it (`txn::commit_here`), since a change a GROUP BY view can't take back works its groups out again from what the
/// lake holds (`rework`), and a turn doesn't see the commits in flight (group commit, `lake_lock`).
pub(crate) async fn any_followed(lake: &Lake, tables: &[String]) -> Result<bool> {
    let inline = inline(lake).await?;
    Ok(tables.iter().any(|t| inline.by_source.contains_key(t)))
}

/// The inline views, as the sequencer holds flushes to them.
pub async fn inline(lake: &Lake) -> Result<std::sync::Arc<Inline>> {
    let kept = lake.state::<Kept>()?;
    let seen = {
        let cache = kept.inline.lock().unwrap();
        if let Some(i) = cache.clone() {
            return Ok(i);
        }
        kept.forgotten.load(std::sync::atomic::Ordering::SeqCst)
    };
    let mut i = Inline::default();
    // (a table's checks' counts and the rows they leave out come with its appends, as parts no producer names: `Append::also`)
    i.tables.extend([EXPECTED.to_string(), crate::rejects::TABLE.to_string()]);
    for (name, v) in VIEWS.all(&lake.cat).await? {
        if !v.inline() {
            continue;
        }
        let t = name.clone();
        i.ids.insert(t.clone(), own_id(&v).to_string());
        for read in std::iter::once(&v.source).chain(&v.looks_up) {
            i.by_source.entry(read.clone()).or_default().push(t.clone()); // (a GROUP BY view is owed the rows of the tables it joins too: M18b)
        }
        i.tables.extend([crate::sys::deleted(&t), t.clone()]);
        if !v.looks_up.is_empty() {
            i.joins.insert(t.clone(), (v.source.clone(), v.looks_up.iter().flat_map(|j| [j.clone(), crate::sys::deleted(j)]).collect()));
        }
        if let Some(o) = &v.once {
            i.cuts.insert(t.clone(), o.into.clone());
        }
        if v.fill.as_ref().is_some_and(|f| f.upto.is_none()) {
            i.unbounded.push((t, v)); // (one this sequencer bounded already gets the same end again: `bound`)
        }
    }
    let i = std::sync::Arc::new(i);
    kept.keep(seen, &i);
    Ok(i)
}

/// At each commit (`commit_hook`): where the fillings of views made since the last commit end (this commit's puts):
/// every row before `next` is theirs to fill; every flush from this commit on derives their rows. A filling bounded once
/// keeps that end: read again without it (its commit still in flight, or its entry written since from a copy read before
/// it, as `ddl::written_as` writes a view's text: CI 12-14, a CREATE that waited forever), it is written with it again.
/// The end is a change to the entry (`Catalog::write_with`): it sets the end on the entry as the write order has it, and
/// only when the fill there is still this one and unbounded, so it never writes a field another write set since.
fn bound(lake: &Lake, inline: &Inline, next: u64) -> Vec<(String, Change<'static>)> {
    let kept = lake.state::<Kept>().ok();
    let mut changes: Vec<(String, Change<'static>)> = vec![];
    for (t, v) in &inline.unbounded {
        let Some(f) = v.fill.as_ref() else { continue };
        let (id, upto) = (f.id.clone(), kept.as_ref().map_or(next - 1, |k| *k.bounded.lock().unwrap().entry(f.id.clone()).or_insert(next - 1)));
        let change: Change<'static> = Box::new(move |old: Option<&[u8]>| -> Result<Option<Vec<u8>>> {
            let Some(old) = old else { return Ok(None) }; // (gone)
            let mut w: View = serde_json::from_slice(old)?;
            let fill = w.fill.as_mut().filter(|f| f.id == id && f.upto.is_none());
            let Some(f) = fill else { return Ok(None) }; // (replaced by another fill, or its end is set already)
            f.upto = Some(upto);
            Ok(Some(json(&w)))
        });
        changes.push((view_key(t), change));
    }
    if let Some(k) = kept.filter(|_| !changes.is_empty()) {
        let mut cache = k.inline.lock().unwrap();
        if cache.as_ref().is_some_and(|c| std::ptr::eq(c.as_ref(), inline)) {
            // (unless a view was made or dropped meanwhile: then the next commit reads them all again)
            let bounded = Inline { by_source: inline.by_source.clone(), tables: inline.tables.clone(), unbounded: vec![], joins: inline.joins.clone(), cuts: inline.cuts.clone(), ids: inline.ids.clone() };
            *cache = Some(std::sync::Arc::new(bounded));
        }
    }
    changes
}

/// The log's hook for views (`log::CommitHooks`, which the engine adds it to): their rows derived as their sources' are
/// packed, refused by their expectations, and each commit's flushes held to the views as they are as it starts.
pub fn hook() -> crate::log::CommitHook {
    crate::log::CommitHook { name: "views", derive: derive_hook, refused, commit: commit_hook, led: forget }
}

/// Every flush's: `derive`'s future, big and moved into its box whole, is made only for a flush whose rows feed an inline view,
/// directly (a view of a view takes only what one fed this way derives: `derive`'s `made`). A view's rows are the node's work,
/// planned by its settings, in its time zone and over the lake's tables whoever's write brings them (`set::of_node`): a writer in another zone would put
/// its days in the view, and in the plans kept for the next writer (`fresh::Plans`).
///
/// A view replaced while its rows are worked out has them read one's query and the other's columns: they are worked out again by the views
/// as they are now. Replaced once they are made: the sequencer sends the flush back, by what made them (`Flush::made_by`).
fn derive_hook<'a>(lake: &'a Lake, new: &'a BTreeMap<String, Vec<RecordBatch>>, by: &'a BTreeMap<String, Vec<String>>) -> futures::future::BoxFuture<'a, Result<(Vec<(String, RecordBatch)>, crate::log::MadeBy)>> {
    Box::pin(async move {
        let mut views = in_order(VIEWS.all(&lake.cat).await?);
        loop {
            let feeds = fed(&views, new);
            if feeds.is_empty() {
                return Ok((vec![], feeds));
            }
            let made = crate::set::of_node(Box::pin(derive(lake, new, by, views))).await;
            if made.is_err() {
                views = in_order(VIEWS.all(&lake.cat).await?);
                if fed(&views, new) != feeds {
                    continue;
                }
            }
            return Ok((made?, feeds));
        }
    })
}

/// The inline ones of `views` (`in_order`) that a flush of `new` feeds, itself or through others of them, each with its id.
fn fed(views: &[(String, View)], new: &BTreeMap<String, Vec<RecordBatch>>) -> crate::log::MadeBy {
    let mut feeds: crate::log::MadeBy = vec![];
    for (name, v) in views.iter().filter(|(_, v)| v.inline()) {
        let feeds_it = |t: &String| new.contains_key(t) || new.contains_key(&crate::sys::deleted(t)) || feeds.iter().any(|(f, _)| f == t);
        if std::iter::once(&v.source).chain(&v.looks_up).any(feeds_it) {
            feeds.push((name.clone(), own_id(v).to_string()));
        }
    }
    feeds
}

/// The id no other view has, one made again under the name neither (its query, for a view made before ids were kept).
fn own_id(v: &View) -> &str { v.id.as_deref().unwrap_or(&v.sql) }

fn commit_hook(lake: &Lake, next: u64) -> futures::future::BoxFuture<'_, Result<(Arc<dyn crate::log::Owes>, Vec<(String, Vec<u8>)>, Vec<(String, Change<'static>)>)>> {
    Box::pin(async move {
        let held = inline(lake).await?;
        let changes = bound(lake, &held, next);
        Ok((held as Arc<dyn crate::log::Owes>, vec![], changes))
    })
}

impl crate::log::Owes for Inline {
    fn id(&self, name: &str) -> Option<&str> { self.ids.get(name).map(String::as_str) }
    fn owed(&self, table: &str) -> &[String] {
        self.by_source.get(table).map_or(&[], |v| v.as_slice())
    }
    fn derives(&self, table: &str) -> bool {
        self.tables.contains(table) || table.starts_with(crate::rules::whole::PREFIX) // (a whole-table rule's totals come with its table's appends too)
    }
    fn joins(&self, table: &str) -> Option<(&str, &[String])> {
        self.joins.get(table).map(|(s, j)| (s.as_str(), j.as_slice()))
    }
    fn marked(&self, table: &str) -> Option<&str> { self.cuts.get(table).map(String::as_str) }
}

/// A write under the lake's lock (`LOCKED`) to a table GROUP BY views join (`pending`'s, M18b): it works their groups out
/// again from their sources as of the commit it is packed as of, so their sources' appends are held from then until it is
/// sequenced (`log::Flush::hold`); none lands between, read as the joined table was. None when it writes no such table.
pub async fn holding(lake: &Lake, seq: &crate::log::Sequencer, pending: &[crate::log::Append]) -> Result<Option<crate::log::Hold>> {
    if !LOCKED.try_with(|l| *l).unwrap_or(false) {
        return Ok(None);
    }
    let inline = inline(lake).await?;
    let writes = |t: &String| pending.iter().any(|a| a.table == *t);
    let sources: std::collections::BTreeSet<String> = inline.joins.values().filter(|(_, joins)| joins.iter().any(writes)).map(|(s, _)| s.clone()).collect();
    match sources.is_empty() {
        true => Ok(None),
        false => Ok(Some(seq.hold(&sources.into_iter().collect::<Vec<_>>()).await?)),
    }
}

/// A view still filling from its source's rows, if one follows `table` (changes of it wait).
pub async fn filling(lake: &Lake, table: &str) -> Result<Option<String>> {
    for (name, v) in VIEWS.all(&lake.cat).await? {
        if (v.source == table || v.looks_up.iter().any(|t| t == table)) && v.fill.is_some() && lake.cat.get::<u64>(&producer_key(&format!("fill:{}", job_id(&name, &v)))).await?.is_none() {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

/// The earliest commit up to which a view of `table` not filled yet reads its rows (`Fill::upto`),
/// and that view, if any. `tier::tier_table` folds a keyed table's log no further meanwhile: its
/// files hold one row per key, as of the last commit folded in, so a key's rows folded from both
/// sides of that end read as after it, and the filling lacked the ones before (a rollup of a GROUP
/// BY view, made while rows streamed in, came out short whenever a tiering round ran between the
/// commit that set its end and its filling). A filling that fails holds it back too, as its tries
/// go on (audit 11-02 M12: two failures that passed, a 53200 or a timeout, let the source be folded
/// past its end, and the view could never be filled). One that keeps failing for `FILL_HOLD` holds
/// nothing back: the log would grow until backpressure stopped every writer. Its table is tiered
/// on, and once it works the filling refuses a source folded past its end (`fill_one`).
pub async fn fill_end(lake: &Lake, table: &str) -> Result<Option<(String, u64)>> {
    let mut end: Option<(String, u64)> = None;
    for (name, v) in VIEWS.all(&lake.cat).await? {
        let Some(upto) = v.fill.as_ref().and_then(|f| f.upto) else { continue }; // (one whose end isn't set: it is set past every commit there is)
        if v.source == table && end.as_ref().is_none_or(|e| upto < e.1) && !failing_longer_than(lake, &name, identity(&v), FILL_HOLD) && lake.cat.get::<u64>(&producer_key(&format!("fill:{}", job_id(&name, &v)))).await?.is_none() {
            end = Some((name, upto));
        }
    }
    Ok(end)
}

/// The test hook `PONDRA_TEST_FILL_PAUSE_MS` (read once): the leader waits this long before it fills the views waiting
/// for it, outside the lake's lock, so tiering rounds run between the commit that set a filling's end and the filling
/// (`tools/harness.py fill_while_tiering`).
static FILL_PAUSE: std::sync::LazyLock<Option<std::time::Duration>> = std::sync::LazyLock::new(|| crate::env::parse::<u64>("PONDRA_TEST_FILL_PAUSE_MS").map(std::time::Duration::from_millis));

/// Leader: fill the views made since, from their sources' rows up to where their filling ends,
/// once each (producer `fill:{id}`, seq 1). One whose end isn't set yet gets a commit to set it.
/// Under the lake's lock: a view dropped (and made again) meanwhile would get another's rows. A filling that streams
/// (`Streamed`) runs on its own, off this loop and outside the lock, which it takes again only to record its files. Each
/// filling is a run in `pondra.runs` (`runs::Run::job`): the view its routine, `fill` its caller, `fill:{id}` its job,
/// what it wrote its notice (rows, files, bytes), or its error.
pub async fn fill_all(app: &crate::app::App) -> Result<()> {
    let kept = app.lake.state::<Kept>().ok();
    let mark = |i: usize| if let Some(k) = &kept {
        let mut p = k.passes.lock().unwrap_or_else(|e| e.into_inner());
        if i == 0 { p.0 = Some(crate::clock::now()) } else { p.1 = Some(crate::clock::now()) }
    };
    mark(0);
    let out = fill_pass(app).await;
    mark(1);
    out
}

/// `fill_all`'s pass.
async fn fill_pass(app: &crate::app::App) -> Result<()> {
    let (lake, lock) = (&app.lake, &app.lock);
    let (Some(seq), Some(log)) = (&app.seq, &app.log) else { return Ok(()) }; // (the leader's)
    let (mut waiting, mut ended) = (vec![], false);
    for (name, v) in VIEWS.all(&lake.cat).await? {
        if v.fill.is_some() && lake.cat.get::<u64>(&producer_key(&format!("fill:{}", job_id(&name, &v)))).await?.is_none() {
            ended |= v.fill.as_ref().is_some_and(|f| f.upto.is_some());
            waiting.push(name);
        }
    }
    if waiting.is_empty() {
        return Ok(());
    }
    if let (Some(pause), true) = (*FILL_PAUSE, ended) {
        tokio::time::sleep(pause).await;
    }
    let _guard = lock.lock().await;
    for name in &waiting {
        let Some(v) = lake.cat.get::<View>(&view_key(name)).await? else { continue }; // (dropped meanwhile)
        let producer = format!("fill:{}", job_id(name, &v));
        if lake.cat.get::<u64>(&producer_key(&producer)).await?.is_some() { continue } // (filled meanwhile)
        let Some(fill) = &v.fill else { continue };
        let Some(upto) = fill.upto else {
            forget(lake); // (read again: an end set and then written over is set again, the same: `bound`)
            seq.number().await?; // (a commit: the sequencer sets `upto` in it)
            continue;
        };
        // (a filling that fails is tried again after its backoff, and its error is the view's in `pondra.flows`, and
        // `ddl::settle`'s: CREATE says so instead of waiting for it; the views after it are filled meanwhile)
        let Some(turn) = turn(lake, name, identity(&v), "filling materialized view") else { continue };
        let run = crate::runs::Run::job(app, "fill", name, &producer, serde_json::json!({"upto": upto}),
            crate::runs::Started { by: Some(format!("commit {upto}")), ..crate::runs::Started::of("view.fill") });
        match crate::spawns::erring(Box::pin(fill_one(lake, log, name, &v, upto, producer))).await { // (boxed: every commit wakes `fill_all`; only a view still filling gets here)
            // (a long one: the leader's loop goes on, and tiering, DDL and writes take the lock meanwhile. One at a time
            // per view (its turn), in a view run's slot, with no time limit: a filling takes as long as its source)
            Ok(Filling::Streams(filling)) => {
                let (app, lake) = (app.clone(), app.lake.clone());
                aside(&lake, turn, async move {
                    let (seq, log) = (app.seq.as_ref().expect("the leader's"), app.log.as_ref().expect("the leader's"));
                    let out = crate::spawns::erring(filling.run(&app, seq, log)).await; // (a panic is its error, as a run's: `bounded`)
                    let ended = out.as_ref().map(|_| ()).map_err(|e| anyhow::anyhow!("{e:#}"));
                    run.finish(&app, out.map(|f| f.map_or_else(|| vec!["nothing recorded: its view was dropped, made again or filled meanwhile".into()], |f| f.said())));
                    ended
                });
            }
            out => {
                turn.ended(&out.as_ref().map(|_| ()).map_err(|e| anyhow::anyhow!("{e:#}")));
                run.finish(app, out.map(|f| match f { Filling::Done(f) => f.said(), Filling::Streams(_) => vec![] }));
            }
        }
    }
    Ok(())
}

/// What a filling wrote: its rows, and the files and bytes it wrote them into (none, through the log).
#[derive(Default)]
struct Filled {
    rows: u64,
    files: usize,
    bytes: u64,
}

impl Filled {
    /// Its run's notice (`pondra.runs`).
    fn said(&self) -> Vec<String> {
        vec![match self.files {
            0 => format!("{} rows, through the log", self.rows),
            n => format!("{} rows, {n} files, {} bytes", self.rows, self.bytes),
        }]
    }
}

/// A filling done (through the log, `fill_one`), or one that streams, to run (`Streamed::run`).
enum Filling {
    Done(Filled),
    Streams(Streamed),
}

/// Fills view `name` (`v`) from its source's rows up to `upto`, once: its rows appended under `producer` (`fill:{id}`),
/// seq 1, the counts of the rows its expectations refused under `{producer}:expect`, and those rows under `{producer}:rejects`.
/// One that streams (`streams`) is given back to run (`Streamed::run`).
async fn fill_one(lake: &Lake, log: &crate::log::Log, name: &str, v: &View, upto: u64, producer: String) -> Result<Filling> {
    // The source as it was at `upto`: its rows (and changes) from then, none from after.
    // (with each row's `_version`: a row-by-row view's row keeps its source row's, so a change
    // of that row later takes this one back — `{view}$deleted` names the source's version)
    // (a keyed source's files fold each key's rows into one, and its read combines a key's rows: one in a file past
    // `upto` (`DataFile::ord`), which only a filling that kept failing lets happen (`fill_end`), reads as after it
    // with the key's rows from before. Under the lake's lock, as tiering is: none is folded meanwhile)
    let src: Option<TableMeta> = lake.cat.get(&table_key(&v.source)).await?;
    if src.is_some_and(|m| !m.key.is_empty() && m.files.iter().any(|f| f.ord > upto)) {
        bail!("{} was tiered past where {name}'s filling ends while the filling failed: its rows from before that end are folded with later ones now, so DROP {name} and make it again", v.source);
    }
    let sql = format!("SELECT *, \"{}\", \"{}\", \"{v2}\" FROM {} WHERE \"{v2}\" <= {upto}", crate::text::ROW_ID, crate::text::CREATED, crate::write::sql_name(&v.source), v2 = crate::text::VERSION);
    let meta: TableMeta = lake.cat.get(&table_key(name)).await?.context("view without table")?;
    let node = crate::auth::Principal::node().scope.upkeep(); // (the view's own work: its source read whoever wrote it)
    if streams(lake, name, v, &meta).await? {
        return Ok(Filling::Streams(Streamed { name: name.to_string(), v: v.clone(), meta, sql, upto, producer, node }));
    }
    let rows = crate::engine::sql(&session_for(lake, &sql, "", Some(upto), &node).await?, &crate::sys::planned(&sql)?).await?.collect().await?;
    let out = match rows.iter().any(|b| b.num_rows() > 0) {
        true => view_rows(lake, v, &meta, &rows, false).await?,
        false => RecordBatch::new_empty(meta.schema()?),
    };
    let run = v.fill.as_ref().map_or(String::new(), |f| format!("fill:{}", f.id)); // (the rows already there, brought by the view's filling)
    let (out, also, rejected) = expected(name, v, &meta.typed_schema()?, out, true, &run)?;
    for (t, rows) in also {
        // (once each, as the filling is: its counts, and each whole-table rule's partial row)
        let part = if t == EXPECTED { "expect".to_string() } else { t.clone() };
        log.append(t, crate::log::Src { producer: format!("{producer}:{part}"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, rows).await?;
    }
    if let Some(rejected) = rejected.filter(|r| r.num_rows() > 0) {
        if let Some(with_id) = crate::rejects::takes(lake).await? {
            log.append(crate::rejects::TABLE.into(), crate::log::Src { producer: format!("{producer}:rejects"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, crate::rejects::as_taken(rejected, with_id)?).await?;
        }
    }
    let rows = out.num_rows() as u64;
    log.append(name.to_string(), crate::log::Src { producer, seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, out).await?;
    Ok(Filling::Done(Filled { rows, ..Default::default() }))
}

/// Whether view `name` (its table `meta`) is filled by streaming its query into files (`Streamed`) rather than
/// through the log in one batch: a GROUP BY view's table (keyed, its rows combined as read: each file may hold any of its
/// groups) or one without a key (row by row), with nothing following it (whatever follows a table derives from the rows
/// a file commit gives it, read whole: `adopt::file`), no history (its versions are kept by key as they come) and no
/// windows emitted once (`emit_all`; they keep the log until `harness.py windows` and `finals` run them this way too).
async fn streams(lake: &Lake, name: &str, v: &View, meta: &TableMeta) -> Result<bool> {
    let kind = meta.key.is_empty() || !meta.merge.is_empty();
    Ok(kind && meta.history.is_none() && v.emit.is_none() && !crate::write::follows(lake, name).await?)
}

/// A view's filling that streams (`streams`), as `fill_one` gives it to run: the view, its table, the source's rows to
/// read (`sql`, to `upto`) and the producer its record goes under (`fill:{id}`).
struct Streamed {
    name: String,
    v: View,
    meta: TableMeta,
    sql: String,
    upto: u64,
    producer: String,
    node: crate::rights::Scope,
}

impl Streamed {
    /// Fills the view from `sql` as a stream: the view's query runs over the source read where it is (not collected), its
    /// rows are checked by the view's expectations a batch at a time and written into the view's files by each partition
    /// as they come (`tier::write_stream`), outside the lake's lock. Then, under it: if the view is still the one this
    /// filling began for and not filled meanwhile, the expectations' counts and rejects are appended (once each) and the
    /// files recorded in one commit under `producer`, which says the view is filled. A filling that fails, or whose view
    /// was dropped or made again meanwhile, leaves files no commit names (the sweep takes them, a day on: `tier.rs`);
    /// one that fails is tried again. The source holds still meanwhile: a keyed one's log isn't folded past `upto`
    /// (`fill_end`), changes of it wait (`filling`), and the files it lists stay while it is read (`readings.rs`).
    /// Memory: the query's (it spills) and a file being written per partition; the rows the expectations drop are held
    /// until the end (`{producer}:rejects`, once).
    async fn run(self, app: &crate::app::App, seq: &crate::log::Sequencer, log: &crate::log::Log) -> Result<Option<Filled>> {
        let lake = &app.lake;
        let began = lake.bucket_ms();
        let Streamed { name, v, meta, sql, upto, producer, node } = self;
        // (a row view of the tables it joins carries its source rows' ids, as `written` writes them: M18c)
        let spread_files = match by_source(&v, &meta) {
            true => None,
            false => spread(app, &name, &v, upto, &node).await?,
        };
        let (files, failed, rejected) = match spread_files {
            Some(files) => (files, vec![], vec![]), // (no expectations: `spread` takes only a view without them)
            None => written(lake, &name, &v, &meta, &sql, upto, &node).await?,
        };
        let _guard = app.lock.lock().await;
        let now: Option<View> = lake.cat.get(&view_key(&name)).await?;
        let id = |v: &View| v.fill.as_ref().map(|f| f.id.clone());
        if now.is_none_or(|now| id(&now) != id(&v)) || lake.cat.get::<u64>(&producer_key(&producer)).await?.is_some() {
            return Ok(None); // (dropped, made again or filled meanwhile: this filling's files are no one's)
        }
        let table: Option<TableMeta> = lake.cat.get(&table_key(&name)).await?;
        ensure!(table.is_some_and(|t| t.to_columns() == meta.to_columns()), "{name}'s columns changed while it was filled: it is filled again");
        // (a row per expectation that failed, a batch: summed as read; each whole-table rule's partial rows, a batch each,
        // combined into one)
        let mut parts: BTreeMap<String, Vec<RecordBatch>> = BTreeMap::new();
        for (t, rows) in failed {
            parts.entry(t).or_default().push(rows);
        }
        for (t, rows) in parts {
            let all = datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?;
            let (part, all) = match t == EXPECTED {
                true => ("expect".to_string(), all),
                false => (t.clone(), crate::rules::whole::combined(&all)?),
            };
            log.append(t, crate::log::Src { producer: format!("{producer}:{part}"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, all).await?;
        }
        if let (Some(first), Some(with_id)) = (rejected.first(), crate::rejects::takes(lake).await?) {
            let all = datafusion::arrow::compute::concat_batches(&first.schema(), &rejected)?;
            log.append(crate::rejects::TABLE.into(), crate::log::Src { producer: format!("{producer}:rejects"), seq: 1, prev: None, door: false, for_table: None, by: None, keys: None }, crate::rejects::as_taken(all, with_id)?).await?;
        }
        let job = v.fill.as_ref().map_or_else(|| name.clone(), |f| format!("fill-{}", f.id));
        let filled = Filled { rows: files.iter().map(|f| f.rows).sum(), files: files.len(), bytes: files.iter().map(|f| f.bytes).sum() };
        let commit = crate::adopt::FileCommit { table: name, job, added: files, producer: Some(producer), began: Some(began), ..Default::default() };
        crate::adopt::file(lake, seq, &[commit]).await?;
        Ok(Some(filled))
    }
}

/// `Streamed::run`'s files, written from `sql` (the source's rows to `upto`): the view's query over them, a stream per
/// partition, each into files; and the parts that commit with them (the counts of the expectations some row broke, each
/// whole-table rule's partial rows), and the rows of those that refused (rejects).
#[allow(clippy::type_complexity)]
async fn written(lake: &Lake, name: &str, v: &View, meta: &TableMeta, sql: &str, upto: u64, node: &crate::rights::Scope) -> Result<(Vec<crate::store::DataFile>, Vec<(String, RecordBatch)>, Vec<RecordBatch>)> {
    use futures::StreamExt;
    // (the source as `fill_one` reads it, at `upto`; a view that isn't row by row reads it without its system columns, as
    // `over` gives them. The view's query itself is planned as `fresh::run` plans it: the other tables it reads as they are.
    // A row view of the tables it joins keeps its source rows' ids from the start, as each write's rows give them: else a
    // write to a joined table, taking back the rows of the source rows it touches, would find none of the filled ones, 12-05)
    let ids = v.ids || by_source(v, meta);
    let sql = match ids {
        true => sql.to_string(),
        false => format!("SELECT * FROM {} WHERE \"{}\" <= {upto}", crate::write::sql_name(&v.source), crate::text::VERSION),
    };
    let rows = crate::engine::sql(&session_for(lake, &sql, "", Some(upto), node).await?, &crate::sys::planned(&sql)?).await?;
    let ctx = session_for(lake, &v.sql, &v.source, None, node).await?;
    ctx.register_table(crate::query::table_ref(&v.source), rows.into_view())?;
    let df = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?;
    let (df, target) = match ids {
        false => (df, meta.schema()?),
        true => {
            let ids = vec![(crate::text::ROW_ID.to_string(), "Int64".to_string()), crate::sys::columns()[2].clone(), (crate::text::VERSION.into(), "Int64".into())];
            let names: Vec<&str> = ids.iter().map(|(c, _)| c.as_str()).collect();
            let (state, plan) = df.into_parts();
            let df = datafusion::prelude::DataFrame::new(state, carry(plan, &names, &v.source)?);
            let target = crate::answer::schema(&[meta.to_columns(), ids.clone()].concat())?;
            (df.select_columns(&target.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>())?, target)
        }
    };
    let run = v.fill.as_ref().map_or(String::new(), |f| format!("fill:{}", f.id));
    let (failed, rejected, typed) = (Arc::new(std::sync::Mutex::new(vec![])), Arc::new(std::sync::Mutex::new(vec![])), meta.typed_schema()?);
    let streams = df.execute_stream_partitioned().await?.into_iter().map(|rows| {
        let (v, name, run, target, out) = (v.clone(), name.to_string(), run.clone(), target.clone(), target.clone());
        let (failed, rejected, typed) = (failed.clone(), rejected.clone(), typed.clone());
        let kept = rows.map(move |b| -> datafusion::error::Result<RecordBatch> {
            let to = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
            let b = crate::query::cast_as(&b?, &target).map_err(to)?;
            let (b, f, r) = expected(&name, &v, &typed, b, true, &run).map_err(to)?;
            failed.lock().unwrap().extend(f);
            rejected.lock().unwrap().extend(r.filter(|r| r.num_rows() > 0));
            Ok(b)
        });
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(out, kept)) as datafusion::execution::SendableRecordBatchStream
    });
    let mut files = crate::tier::write_streams(lake, name, streams, 4_000_000, crate::tier::file_keys(meta), meta.partition.as_deref()).await?;
    files.iter_mut().for_each(|f| f.spec = meta.spec);
    let failed = std::mem::take(&mut *failed.lock().unwrap());
    let rejected = std::mem::take(&mut *rejected.lock().unwrap());
    Ok((files, failed, rejected))
}

/// `Streamed::run`'s files written by every node of the cluster (`spmd::insert`, every node reading the tables as of
/// `upto`), where that writes what `written` would here: a view without row ids or expectations, whose query reads its
/// source as of `upto` (`spread_text`). None: it is written here (one node, a plan that doesn't split or wouldn't pay,
/// a text that can't be rewritten, or a spread that failed, which is logged: what it wrote is no commit's, the sweep's).
async fn spread(app: &crate::app::App, name: &str, v: &View, upto: u64, node: &crate::rights::Scope) -> Result<Option<Vec<crate::store::DataFile>>> {
    if v.ids || !v.expect.is_empty() {
        return Ok(None);
    }
    let Some(sql) = spread_text(&v.sql, &v.source, upto) else { return Ok(None) };
    let text = match crate::sys::planned(&sql) {
        Ok(text) => text.into_owned(), // (it names `_version`: read with the system columns)
        Err(_) => return Ok(None),
    };
    // (refused by name, before any work, where a function it calls needs a fact this member lacks: the view's run fails, as its
    // statement would)
    let over = crate::spmd::Over::of(&*app.members, &app.lake, &text, None).await?;
    // (not `write::settled`'s: a view's table has no links, so no self-reference to check over the nodes' rows)
    let insert = crate::spmd::insert(&app.lake, &over, app.members.me(), &text, name, None, Some(upto), node);
    // (spread where it pays, as an INSERT … SELECT is; a test's however small: `harness.py fills`' `fill_spread`)
    let forced = crate::env::is_set("PONDRA_TEST_FILL_SPREAD");
    let out = if forced { crate::spmd::SPREAD.scope(true, insert).await } else { insert.await };
    Ok(match out {
        Ok(Some(w)) => Some(w.files), // (a view's table has no checks of its own: its expectations are the view's, and `spread` takes none)
        Ok(None) => None,
        Err(e) => {
            eprintln!("filling {name} across the nodes failed, filling it from here: {e:#}");
            None
        }
    })
}

/// A view's query (`sql`) as a text every node runs (`spread`): each reference to its source read as
/// `(SELECT * FROM source WHERE "_version" <= upto) AS source`, so the rows tiered into files after `upto` stay out, as
/// `written`'s filter keeps them out. Its columns go into the table's by place, as `written`'s do (`query::cast_as`). None:
/// a text that doesn't parse as one query, or that names its source nowhere.
fn spread_text(sql: &str, source: &str, upto: u64) -> Option<String> {
    use datafusion::sql::sqlparser::ast::{Ident, Statement, TableAlias, TableFactor, VisitorMut};
    use std::ops::ControlFlow;
    let [Statement::Query(mut q)] = <[Statement; 1]>::try_from(crate::parsed::generic(sql).ok()?).ok()? else { return None };
    let read = format!("SELECT * FROM {} WHERE \"{}\" <= {upto}", crate::write::sql_name(source), crate::text::VERSION);
    let source = crate::text::object_of(source);
    let [Statement::Query(as_of)] = <[Statement; 1]>::try_from(crate::parsed::generic(&read).ok()?).ok()? else { return None };
    struct AsOf<'a> {
        source: &'a str,
        as_of: &'a datafusion::sql::sqlparser::ast::Query,
        replaced: usize,
    }
    impl VisitorMut for AsOf<'_> {
        type Break = ();
        // (after its children: the subquery put in its place names the source again, and is not walked)
        fn post_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, alias, args: None, version: None, .. } = t {
                let named = crate::text::object(name);
                if named == self.source || named.strip_prefix("public.") == Some(self.source) {
                    let last = name.0.last().and_then(|p| p.as_ident()).map_or_else(|| Ident::new(self.source), |i| i.clone());
                    let alias = alias.take().unwrap_or(TableAlias { explicit: true, name: last, columns: vec![], at: None }); // (so `source.c` still means it)
                    *t = TableFactor::Derived { lateral: false, subquery: Box::new(self.as_of.clone()), alias: Some(alias), sample: None };
                    self.replaced += 1;
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut each = AsOf { source: &source, as_of: &as_of, replaced: 0 };
    let _ = crate::walk::visit_mut(&mut *q, &mut each);
    if each.replaced == 0 {
        return None;
    }
    Some(crate::text::sql(&Statement::Query(q)))
}

/// What `rows` of `table`, the source of the GROUP BY view `v` or a table its query joins to it, add to it: its query's partial rows
/// with `table` holding only them, in its table's columns.
pub(crate) async fn partial_rows(lake: &Lake, v: &View, meta: &TableMeta, table: &str, rows: &[RecordBatch]) -> Result<RecordBatch> {
    crate::query::cast_as(&over(lake, table, rows.to_vec(), &v.sql).await?, &meta.schema()?)
}

/// A view's rows of `rows`, in its table's columns; a row-by-row view's with their source rows'
/// `_row_id` and `_created_at` after them (and `old`: `_old_version`, as `{view}$deleted` holds;
/// rows that have a `_version`, as a view's filling reads them: that too, which the log keeps).
pub(crate) async fn view_rows(lake: &Lake, v: &View, meta: &TableMeta, rows: &[RecordBatch], old: bool) -> Result<RecordBatch> {
    use crate::query::cast_as;
    use crate::answer::schema;
    if !v.ids && !by_source(v, meta) {
        return partial_rows(lake, v, meta, &v.source, rows).await;
    }
    let mut ids = vec![(crate::text::ROW_ID.to_string(), "Int64".to_string()), crate::sys::columns()[2].clone()];
    if old {
        ids.push(("_old_version".into(), "Int64".into()));
    } else if rows.first().is_some_and(|b| b.schema().index_of(crate::text::VERSION).is_ok()) {
        ids.push((crate::text::VERSION.into(), "Int64".into()));
    }
    let src: TableMeta = lake.cat.get::<TableMeta>(&table_key(&v.source)).await?.with_context(|| format!("no table {}", v.source))?.logical();
    let sql = crate::sys::planned(&v.sql)?;
    let names: Vec<&str> = ids.iter().map(|(c, _)| c.as_str()).collect();
    let (_, batches) = crate::fresh::run(lake, &v.source, crate::answer::schema_and(&src.typed_schema()?, &ids)?, rows, &sql, &names.join(","), |p| carry(p, &names, &v.source)).await?;
    let target = schema(&[meta.to_columns(), ids].concat())?;
    let Some(first) = batches.first() else { return Ok(RecordBatch::new_empty(target)) };
    let all = datafusion::arrow::compute::concat_batches(&first.schema(), &batches)?;
    let picked = target.fields().iter().map(|f| all.schema().index_of(f.name())).collect::<Result<Vec<_>, _>>()?;
    cast_as(&all.project(&picked)?, &target)
}

/// `plan` with columns `names` of its table `source` carried through every projection above the table's scan, as they
/// are. Only there: another table's rows, or a view of one the plan inlined, may have columns of those names too (each
/// table's `_row_id`), and they aren't the source's (12-05: a joined table's rows read with them, then cut to its
/// columns, gained them on one side of its union and not the other).
pub(crate) fn carry(plan: LogicalPlan, names: &[&str], source: &str) -> Result<LogicalPlan> {
    use datafusion::common::tree_node::Transformed;
    let of = crate::query::table_ref(source);
    fn go(plan: LogicalPlan, names: &[&str], of: &datafusion::common::TableReference) -> datafusion::common::Result<(LogicalPlan, bool)> {
        if let LogicalPlan::TableScan(_) = &plan {
            let read = crate::rerun::names(&plan, of);
            return Ok((plan, read));
        }
        let mut above = crate::rerun::names(&plan, of); // (the source's own plan, inlined: its alias)
        let plan = crate::optimize::inputs_mapped(plan, &mut |c| {
            let (c, read) = go(c, names, of)?;
            above |= read;
            Ok(Transformed::yes(c))
        })?.data;
        let LogicalPlan::Projection(p) = plan else { return Ok((plan.recompute_schema()?, above)) };
        let mut expr = p.expr.clone();
        for n in names.iter().filter(|_| above) {
            if p.schema.field_with_unqualified_name(n).is_err() {
                // (a projection over another table alone, a join's other side, has none to carry)
                if let Ok((q, f)) = p.input.schema().qualified_field_with_unqualified_name(n) {
                    expr.push(Expr::Column(datafusion::common::Column::new(q.cloned(), f.name())));
                }
            }
        }
        Ok((LogicalPlan::Projection(datafusion::logical_expr::Projection::try_new(expr, p.input)?), above))
    }
    let (carried, _) = go(plan, names, &of)?;
    for n in names {
        carried.schema().field_with_unqualified_name(n)?; // (the source's, carried to the top)
    }
    Ok(carried)
}

/// Partial aggregates taken back: their sums and counts negated.
pub(crate) fn negated(b: &RecordBatch, meta: &TableMeta) -> Result<RecordBatch> {
    let columns = b.schema().fields().iter().zip(b.columns()).map(|(f, c)| match meta.merge.get(f.name()).map(String::as_str) {
        Some("sum" | "count") => Ok(datafusion::arrow::compute::kernels::numeric::neg(c)?),
        Some(crate::finish::MOMENTS) => crate::finish::negated(c),
        Some(f) if crate::finish::parts(f) => crate::fvar::negated_parts(c),
        _ => Ok(c.clone()),
    }).collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(b.schema(), columns)?)
}

/// For a GROUP BY query: its key columns and how each aggregate column merges. Only aggregates
/// that combine from partial results qualify.
pub(crate) fn merges(plan: &LogicalPlan, up: Option<(&str, &TableMeta)>) -> Result<(Vec<String>, BTreeMap<String, String>)> {
    let (mut key, mut merge) = (vec![], BTreeMap::new());
    // (`up`: a GROUP BY view this one follows, whose partial rows only a rollup combines right)
    let rollup = |source: &str, m: &TableMeta| {
        format!("{source} is a GROUP BY view: its table keeps partial rows, a few per key, combined as they are read. A view of it must combine them the same way: GROUP BY some of its keys ({}), a WHERE on those only, and sum() of its sums and counts, min() of its mins, max() of its maxes, hll_combine() or approx_percentile_combine() of its sketches. Or read it as it is: CREATE VIEW … AS SELECT … FROM {source}", m.key.join(", "))
    };
    let Some(LogicalPlan::Aggregate(agg)) = top_aggregate(plan) else {
        if let Some((source, m)) = up {
            bail!(rollup(source, m));
        }
        return Ok((key, merge)); // no GROUP BY: rows are appended
    };
    if let Some((source, m)) = up {
        // (its keys only, no subquery; below its GROUP BY, filters, then the view's table — whose
        // reading, which combines its rows, the plan shows inlined under its name)
        let keys = |e: &Expr| of_keys(e, m);
        // (DataFusion adds to a GROUP BY the columns its keys determine: read while it holds
        // partial rows, the view's table is grouped by its key, which then determines its sums.
        // Grouping by those too splits nothing; a rollup's own keys are checked below.)
        let input = agg.input.schema();
        let named: Vec<String> = agg.group_expr.iter().filter(|e| keys(e)).map(|e| e.schema_name().to_string()).collect();
        let implied = datafusion::common::get_target_functional_dependencies(input, &named).unwrap_or_default();
        let added = |e: &Expr| matches!(e, Expr::Column(c) if input.index_of_column(c).is_ok_and(|i| implied.contains(&i)));
        let mut ok = agg.group_expr.iter().all(|e| keys(e) || added(e));
        let mut below = agg.input.as_ref();
        loop {
            match below {
                LogicalPlan::Filter(f) => (ok, below) = (ok && keys(&f.predicate), f.input.as_ref()),
                LogicalPlan::SubqueryAlias(_) | LogicalPlan::TableScan(_) => break,
                _ => break ok = false,
            }
        }
        ensure!(ok, rollup(source, m));
    }
    let asks = |e: &Expr| crate::optimize::any_in(e, &mut |e| matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)));
    let mut above = std::iter::successors(Some(plan), |p| p.inputs().first().copied()).take_while(|p| !matches!(p, LogicalPlan::Aggregate(_)));
    let plain = match above.any(|p| p.expressions().iter().any(asks)) {
        true => "a subquery among its answers, in its HAVING or its ORDER BY reads other rows than its groups'",
        false => "an aggregating view must be a plain SELECT … GROUP BY (no HAVING, ORDER BY or LIMIT)",
    };
    let LogicalPlan::Projection(p) = plan else { bail!(plain) };
    ensure!(matches!(p.input.as_ref(), LogicalPlan::Aggregate(_)), plain);
    let mut shown = std::collections::HashSet::new();
    for (e, f) in p.expr.iter().zip(plan.schema().fields()) {
        let Expr::Column(c) = e.clone().unalias_nested().data else { bail!("column {} must be a group key or one aggregate: {e}", f.name()) };
        let i = agg.schema.index_of_column(&c)?;
        if i < agg.group_expr.len() {
            shown.insert(i);
            if let Some((source, m)) = up {
                ensure!(of_keys(&agg.group_expr[i], m), rollup(source, m)); // (a rollup's keys are its source's)
            }
            key.push(f.name().clone());
            continue;
        }
        let Expr::AggregateFunction(a) = agg.aggr_expr[i - agg.group_expr.len()].clone().unalias() else { bail!("unexpected aggregate") };
        ensure!(!a.params.distinct, coded("0A000", "DISTINCT aggregates can't be combined from partial results: leave DISTINCT out"));
        // (count(*), as DataFusion plans it: count(1). Not count(x) or a FILTER's, whose 0 says nothing of the group's rows)
        let rows = a.params.filter.is_none() && match &a.params.args[..] {
            [] => true,
            [Expr::Literal(v, _)] => !v.is_null(),
            _ => false,
        };
        // (its column as the change rules' table keeps it: an average or a variance is a split's, `finish::split`, whose
        // partial query keeps its states, each merged under its own name)
        let rules = crate::rules_of_change::ChangeRules::get();
        let mut m = match rules.aggregate(a.func.name()).map(|r| (r.names[0], r.kept)) {
            Some((_, crate::rules_of_change::Partial::Merged("count"))) if !rows => "sum", // (count(x) adds up like a sum: a group of rows whose x is all NULL has 0, and stays)
            Some((_, crate::rules_of_change::Partial::Merged(kind))) => kind, // (count(*) added up like a sum; a group whose count is 0 is gone: a change emptied it)
            Some((state, crate::rules_of_change::Partial::State)) => state,
            _ => bail!(coded("0A000", format!("{}() can't be combined from partial results here: write one of {}, grouped by plain expressions", a.func.name(), rules.kept()))),
        };
        if let Some((source, up)) = up {
            let of = match &a.params.args[..] {
                [Expr::Column(c)] if a.params.filter.is_none() => up.merge.get(&c.name).map(String::as_str),
                _ => None,
            };
            m = match (m, of) {
                ("sum", Some("sum")) => "sum",
                ("sum", Some("count")) => "count", // (counts added up are a count: a group they empty is gone)
                ("min", Some("min")) => "min",
                ("max", Some("max")) => "max",
                ("hll_combine", Some("hll_combine")) if a.func.name() == "hll_combine" => "hll_combine", // (sketches union; hll_accumulate would hash the states)
                ("approx_percentile_combine", Some("approx_percentile_combine")) if a.func.name() == "approx_percentile_combine" => "approx_percentile_combine",
                _ => bail!(rollup(source, up)),
            };
        }
        merge.insert(f.name().clone(), m.to_string());
    }
    ensure!(!key.is_empty(), coded("42P17", "an aggregating view needs GROUP BY columns in its SELECT"));
    // (a key the table wouldn't hold would make its groups one: only a column its keys determine, the planner's own, may be missing)
    let named: Vec<String> = shown.iter().map(|i| agg.group_expr[*i].schema_name().to_string()).collect();
    let implied = datafusion::common::get_target_functional_dependencies(agg.input.schema(), &named).unwrap_or_default();
    if let Some((_, e)) = agg.group_expr.iter().enumerate().find(|(i, e)| !shown.contains(i) && !matches!(e, Expr::Column(c) if agg.input.schema().index_of_column(c).is_ok_and(|i| implied.contains(&i)))) {
        bail!("GROUP BY's key {e} must be among the view's columns");
    }
    Ok((key, merge))
}

/// Whether `e` reads only `m`'s keys (and no subquery).
fn of_keys(e: &Expr, m: &TableMeta) -> bool {
    e.column_refs().iter().all(|c| m.key.contains(&c.name)) && !crate::optimize::any_in(e, &mut |e| matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)))
}

/// Does a GROUP BY view's query sum what may be NULL (`TableMeta::null_sums`)? A sum of a nullable value, or one with a
/// FILTER, which can leave a group with rows and no value: taken back to 0, its sum would read 0 for SQL's NULL.
pub(crate) fn null_sums(plan: &LogicalPlan) -> bool {
    let Some(LogicalPlan::Aggregate(agg)) = top_aggregate(plan) else { return false };
    let input = agg.input.schema();
    agg.aggr_expr.iter().any(|e| match e.clone().unalias() {
        Expr::AggregateFunction(a) if a.func.name() == "sum" => a.params.filter.is_some() || a.params.args.iter().any(|x| datafusion::logical_expr::ExprSchemable::nullable(x, input.as_ref()).unwrap_or(true)),
        _ => false,
    })
}

/// The GROUP BY views that may sum NULL once a column of table `table` may be NULL (`ALTER COLUMN … DROP NOT NULL`,
/// `defaults::changed`): each that reads it, or a view of it, and sums, with its table's `null_sums` set, to go in the ALTER's
/// own commit, so a change from then on works the groups it touches out again (`subtracts`), never taking a sum to 0 where
/// SQL gives NULL (12-10 audit H1). Not asked which column it sums: one summing another column of `table` works its groups
/// out again too after this rare ALTER, slower on a change of old rows, never wrong. A view of a materialized view reads its
/// table's columns as nullable already (`not_null_read`), so the walk follows plain views alone (`ddl::readers_through`).
pub(crate) async fn sums_nullable(lake: &Lake, table: &str) -> Result<Vec<(String, Vec<u8>)>> {
    let mut puts = vec![];
    for view in crate::ddl::readers_through(lake, table, &["q/"]).await?.iter().filter_map(|k| k.strip_prefix("v/")) {
        let at = table_key(view);
        if let Some(mut m) = lake.cat.get::<TableMeta>(&at).await?.filter(|m| !m.null_sums && m.merge.values().any(|f| f == "sum")) {
            m.null_sums = true;
            puts.push((at, json(&m)));
        }
    }
    Ok(puts)
}

/// `plan` with each scan's columns that its table declares NOT NULL read as never NULL, and every node above worked out again
/// (an outer join's NULL side may still be): a table's provider says each column may be NULL, NOT NULL being the catalog's
/// rule, checked as rows are written. A keyed table, or one with a column renamed, is read so where its own plan stands inlined
/// under its name (`rules_of_change::inlined`), over a scan of no name. For what the plan's nodes may give (`null_sums`), never to
/// run it. A scan of no table of this lake is left as it is.
async fn not_null_read(lake: &Lake, plan: &LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::common::{tree_node::{Transformed, TreeNodeRecursion}, DFSchema};
    let table = |p: &LogicalPlan| match p {
        LogicalPlan::TableScan(s) => Some(s.table_name.to_string()),
        LogicalPlan::SubqueryAlias(s) if crate::rules_of_change::inlined(p) => Some(s.alias.to_string()),
        _ => None,
    };
    let mut names = std::collections::BTreeSet::new();
    crate::optimize::own_steps_seen(plan, &mut |p| {
        names.extend(table(p));
        Ok(TreeNodeRecursion::Continue)
    })?;
    let mut held: std::collections::HashMap<String, std::collections::HashSet<String>> = std::collections::HashMap::new(); // (each table's NOT NULL columns, by SQL name)
    for name in names {
        if let Some(m) = lake.cat.get::<TableMeta>(&table_key(&name)).await? {
            let not_null = m.sql_columns().into_iter().map(|(c, _)| c).filter(|c| m.stored(c).and_then(|s| m.col(s)).is_some_and(|col| col.not_null)).collect();
            held.insert(name, not_null);
        }
    }
    let read_so = |schema: &DFSchema, not_null: &std::collections::HashSet<String>| -> datafusion::common::Result<Arc<DFSchema>> {
        let fields = schema.iter().map(|(q, f)| (q.cloned(), Arc::new(f.as_ref().clone().with_nullable(f.is_nullable() && !not_null.contains(f.name()))))).collect();
        Ok(Arc::new(DFSchema::new_with_metadata(fields, schema.metadata().clone())?))
    };
    let mut read = |p: LogicalPlan| -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let not_null = table(&p).and_then(|name| held.get(&name)).filter(|n| !n.is_empty());
        // (a node above a scan read so: its schema worked out again)
        let mut p = if matches!(p, LogicalPlan::TableScan(_)) { p } else { p.recompute_schema()? };
        match (&mut p, not_null) {
            (LogicalPlan::TableScan(s), Some(not_null)) => s.projected_schema = read_so(&s.projected_schema, not_null)?,
            (LogicalPlan::SubqueryAlias(s), Some(not_null)) => s.schema = read_so(&s.schema, not_null)?,
            _ => {}
        }
        Ok(Transformed::yes(p))
    };
    Ok(crate::optimize::own_plans_up(plan.clone(), &mut read)?.data)
}

/// The query's own GROUP BY, if any: the first Aggregate below its top-level projection, sort,
/// limit and filter nodes (aggregates inside joined tables don't count).
pub(crate) fn top_aggregate(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::Aggregate(_) => Some(plan),
        LogicalPlan::Projection(_) | LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Filter(_) => top_aggregate(plan.inputs()[0]),
        _ => None,
    }
}

/// A stream join view: its two tables (both of this lake, append tables), its columns from the
/// query, and where it starts (rows written from now on, paired with whatever the other side has).
async fn create_join(lake: &Lake, name: &str, sql: &str, source: String, mut j: Join, from: Vec<String>, written: Option<String>, scope: &crate::rights::Scope) -> Result<()> {
    let planned = crate::sys::planned(sql)?;
    let ctx = session_for(lake, &planned, "", None, scope).await?;
    let plan = crate::engine::sql(&ctx, &planned).await?.into_unoptimized_plan();
    let mut scans = vec![];
    crate::optimize::own_steps_seen(&plan, &mut |p| {
        if let LogicalPlan::TableScan(t) = p {
            scans.push(t.table_name.to_string());
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    let mut tables = vec![];
    for t in scans {
        let (other, t) = crate::ddl::resolve(lake, &t).await?;
        let meta: Option<TableMeta> = lake.cat.get(&table_key(&t)).await?;
        if other.is_none() && meta.is_some_and(|m| m.key.is_empty()) && !tables.contains(&t) {
            tables.push(t);
        }
    }
    let named = if tables.is_empty() { "none".to_string() } else { tables.join(", ") };
    ensure!(tables.len() == 2 && tables[0] == source, coded("0A000", format!("join = 'streams': the query joins {source} with one other append table of this lake (the append tables it reads: {named})")));
    for t in &tables {
        if let Some(k) = replaced(lake, t).await? {
            return Err(kept_by_key(t, &k, name, "stream joins"));
        }
    }
    for (i, t) in tables.iter().enumerate() {
        if let Some(c) = j.time.get(i).or(j.time.first()) {
            let meta: TableMeta = lake.cat.get(&table_key(t)).await?.context("no table")?;
            ensure!(timestamp(&meta, c), coded("42703", format!("time: {c} isn't a timestamp column of {t}")));
        }
    }
    let planned = crate::query::run_schema(&ctx, &plan)?;
    let columns: Vec<(String, String)> = planned.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    j.tables = tables;
    let now = lake.visible();
    let names: Vec<String> = columns.iter().map(|(c, _)| c.clone()).collect();
    let sql_types = crate::write::query_types(lake, sql, &names, planned.fields(), scope).await;
    let meta = { let mut entry = TableMeta::made(crate::store::Made { columns, sql_types, ..Default::default() }); entry.publish = default_publish(); entry.ids = true; entry.struct_ids = true; entry.starts_at(now, crate::log::now_ms()); entry };
    let id = new_id(lake, &uuid::Uuid::new_v4().to_string()).await?;
    let view = View { object_id: Default::default(), source, sql: sql.into(), emit: None, sessions: None, ids: false, join: Some(j), fill: None, expect: vec![], once: None, written, rerun: None, matches: None, from, authored: None, looks_up: vec![], defined: None, id, how: vec![] };
    lake.cat.commit(vec![(table_key(name), json(&meta)), (view_key(name), json(&view)), (producer_key(&format!("join:{}", job_id(name, &view))), json(&now))], &[]).await
}

/// Leader, right after commits: every stream join view brought up to date, each whose turn it is in a task of its own
/// (`hand_out`: a slot, bounded, backed off after failures).
pub async fn join_all(app: &crate::app::App) -> Result<()> {
    let (lake, log) = (&app.lake, app.log.as_ref().ok_or_else(|| coded("25006", "read-only node"))?);
    let views = VIEWS.all(&lake.cat).await?;
    forget_runs(lake, &views);
    for (view, v) in views {
        if v.join.is_none() {
            continue;
        }
        let log = log.clone();
        let job = format!("join:{}", job_id(&view, &v));
        hand_out(app, &view, identity(&v), "stream join", "view.join", job, move |lake, name, v| async move {
            match &v.join {
                Some(j) => join(&lake, &log, &name, &v, j).await,
                None => Ok(crate::runs::Did::Nothing),
            }
        });
    }
    Ok(())
}

/// The pairs commits (done, now] made: the new rows of one table against the other's as of now,
/// and the other's new rows against the first's as of `done` — Δa ⋈ b ∪ a(done) ⋈ Δb, so each pair
/// comes once. `_version` (the commit that wrote a row, `sys.rs`) tells new rows from old. The
/// pairs and the progress (`join:{id}`) commit together: none lost, none twice.
async fn join(lake: &Lake, log: &crate::log::Log, view: &str, v: &View, j: &Join) -> Result<crate::runs::Did> {
    use crate::text::VERSION;
    use datafusion::prelude::{ident, lit};
    let producer = format!("join:{}", job_id(view, v));
    let done: u64 = lake.cat.get(&producer_key(&producer)).await?.unwrap_or(0);
    let now = lake.visible();
    if now <= done {
        return Ok(crate::runs::Did::Nothing);
    }
    let (a, b, node) = (&j.tables[0], &j.tables[1], crate::auth::Principal::node().scope.upkeep()); // (the view's own work)
    let rows = session_for(lake, &format!("SELECT {VERSION} FROM {a}, {b}"), "", Some(now), &node).await?; // (with their system columns)
    let (new_a, new_b) = (versions(&rows, a, Some(done), now).await?.collect().await?, versions(&rows, b, Some(done), now).await?.collect().await?);
    if new_a.iter().chain(&new_b).all(|b| b.num_rows() == 0) {
        return Ok(crate::runs::Did::Nothing); // (nothing new on either side: no run, no commit)
    }
    // What the new rows of one side pair with: the other's rows up to a commit, and, bounded,
    // those within `within_secs` of the new rows' times.
    let time = |i: usize| j.time.get(i).or(j.time.first()).cloned();
    let bound = |i: usize, fresh: &[RecordBatch]| match (time(i), time(1 - i), j.within_secs) {
        (Some(mine), Some(theirs), Some(w)) => span(fresh, &theirs, w).map(|range| (mine, range)),
        _ => None,
    };
    let (for_a, for_b) = (bound(1, &new_a), bound(0, &new_b));
    let mut other_b = versions(&rows, b, None, now).await?;
    let mut other_a = versions(&rows, a, None, done).await?;
    for (df, bound) in [(&mut other_b, for_a), (&mut other_a, for_b)] {
        if let Some((c, (lo, hi))) = bound {
            let dt = df.schema().field_with_unqualified_name(&c)?.data_type().clone();
            let at = |us: i64| datafusion::common::ScalarValue::TimestampMicrosecond(Some(us), None).cast_to(&dt);
            *df = df.clone().filter(ident(c.as_str()).gt_eq(lit(at(lo)?)).and(ident(c.as_str()).lt_eq(lit(at(hi)?))))?;
        }
    }
    let mut out = vec![];
    for (fresh, other) in [(0usize, other_b), (1, other_a)] {
        let (fresh_rows, other_i) = if fresh == 0 { (&new_a, 1) } else { (&new_b, 0) };
        if fresh_rows.iter().all(|b| b.num_rows() == 0) {
            continue;
        }
        // The view's SQL over the fresh rows of one table and the other's rows, each with its own
        // columns only (the system columns stay out of the view's `*`).
        let ctx = session_for(lake, &v.sql, "", Some(now), &node).await?;
        for (i, df) in [(fresh, rows.read_batches(fresh_rows.clone())?), (other_i, other.clone())] {
            let t = &j.tables[i];
            let meta: TableMeta = lake.cat.get(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
            let df = df.select_columns(&meta.columns().map(|(c, _)| c).collect::<Vec<_>>())?;
            ctx.deregister_table(crate::query::table_ref(t))?;
            ctx.register_table(crate::query::table_ref(t), df.into_view())?;
        }
        out.extend(crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.collect().await?);
    }
    let meta: TableMeta = lake.cat.get(&table_key(view)).await?.with_context(|| format!("no table {view}"))?;
    let s = meta.schema()?;
    let out = out.iter().map(|b| crate::query::cast_as(b, &s)).collect::<Result<Vec<_>>>()?;
    let n = out.iter().map(RecordBatch::num_rows).sum::<usize>() as u64;
    let ack = append(lake, log, view, crate::log::Src { producer, seq: now, prev: Some(done), door: false, for_table: None, by: None, keys: None }, out).await?;
    Ok(crate::runs::Did::of(&ack, n))
}

/// Table `t`'s rows (in `ctx`, with system columns) written by commits (after, upto].
async fn versions(ctx: &datafusion::prelude::SessionContext, t: &str, after: Option<u64>, upto: u64) -> Result<datafusion::prelude::DataFrame> {
    use datafusion::prelude::{col, lit};
    let upto = col(crate::text::VERSION).lt_eq(lit(upto as i64));
    let cond = match after {
        Some(after) => col(crate::text::VERSION).gt(lit(after as i64)).and(upto),
        None => upto,
    };
    Ok(ctx.table(crate::query::table_ref(t)).await?.filter(cond)?)
}

/// The time range (µs) `within_secs` around the values of column `c` in `rows` (None: no rows).
fn span(rows: &[RecordBatch], c: &str, within_secs: u64) -> Option<(i64, i64)> {
    use datafusion::arrow::compute::{max, min};
    let (mut lo, mut hi) = (None::<i64>, None::<i64>);
    for b in rows.iter().filter(|b| b.num_rows() > 0) {
        let us = micros(b, c).ok()?;
        lo = lo.min(min(&us)).or(min(&us)).or(lo);
        hi = hi.max(max(&us));
    }
    let w = (within_secs * 1_000_000) as i64;
    Some((lo? - w, hi? + w))
}

/// The columns of `table` that `scope`, granted some of them, may not read, by SQL's names (`shown`: the table's, as a grant
/// names it).
async fn unread(lake: &Lake, table: &str, shown: &str, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let Some(these) = scope.columns(shown).flatten() else { return Ok(vec![]) };
    let columns = lake.cat.meta(&table_key(table)).await?.map_or_else(Vec::new, |m| m.sql_columns());
    Ok(columns.into_iter().map(|(c, _)| c).filter(|c| !these.contains(c)).collect())
}

/// `flows`, and a row for each view a topic feeds that `scope` sees: its kind `topic`, following it, a record at a time. The columns
/// only a query over tables has are NULL.
async fn with_feeds(lake: &Lake, flows: RecordBatch, scope: &crate::rights::Scope) -> Result<RecordBatch> {
    use datafusion::arrow::array::{new_null_array, ArrayRef, BooleanArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::Schema;
    let mut feeds = FEEDS.all(&lake.cat).await?;
    feeds.retain(|(name, _)| scope.sees(crate::rights::Object::Table(name)) && !crate::sys::staged_view(name));
    if feeds.is_empty() {
        return Ok(flows);
    }
    let text = |f: &dyn Fn(&str, &Feed) -> Option<String>| std::sync::Arc::new(feeds.iter().map(|(n, x)| f(n, x)).collect::<StringArray>()) as ArrayRef;
    let schema = std::sync::Arc::new(Schema::new(flows.schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>()));
    let columns = schema.fields().iter().map(|f| match f.name().as_str() {
        "name" => text(&|n, _| Some(n.to_string())),
        "follows" => text(&|_, x| code_for_caller(scope, || crate::ext_names::readable(&format!("\"{}\"", x.topic)))),
        "kind" => text(&|_, _| Some("topic".into())),
        "refresh" => text(&|_, _| Some("incremental".into())),
        "suspended" => std::sync::Arc::new(feeds.iter().map(|(_, x)| Some(x.suspended)).collect::<BooleanArray>()),
        "checks" => std::sync::Arc::new(feeds.iter().map(|_| 0i64).collect::<Int64Array>()),
        "definition" => text(&|_, x| code_for_caller(scope, || crate::ext_names::readable(&x.sql))),
        _ => new_null_array(f.data_type(), feeds.len()),
    });
    let fed = RecordBatch::try_new(schema.clone(), columns.collect())?;
    Ok(datafusion::arrow::compute::concat_batches(&schema, [&flows, &fed])?)
}

/// `pondra.flows` (a row per materialized view: what it follows, its kind, what else it reads,
/// its checks, and `error`: the last error of its runs on the node that runs them, once two
/// in a row failed; NULL while they work; `why`: its newest run's pick (by key, whole, a span…) on the node that paces
/// its runs, as `error` is: NULL elsewhere, and until its first run since that node started) and `pondra.checks` (a row
/// per check of each view: its object, rule, condition, on_violation and the rows that broke it: `counts`, the rows of `pondra$expectations`; `object`, so a
/// table's checks can be listed there too). What a user may read only. A row per check of each view, and per check, link
/// and FOREIGN KEY of each table (one no write checks: 'unchecked').
pub async fn system(lake: &Lake, counts: Vec<RecordBatch>, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Vec<(&'static str, std::sync::Arc<dyn datafusion::catalog::TableProvider>)>> {
    use datafusion::arrow::array::{Array, AsArray, Int64Array, StringArray};
    use datafusion::datasource::MemTable;
    let mut views = in_order(VIEWS.all(&lake.cat).await?);
    views.retain(|(name, v)| scope.sees(crate::rights::Object::Table(v.shown(name))) && !crate::sys::staged_view(name)); // (a staged view is a leftover's or a replace's: not listed)
    let (mut kinds, mut histories) = (vec![], std::collections::HashSet::new());
    for (name, v) in &views {
        let meta = lake.cat.meta(&table_key(name)).await?;
        let merged = meta.as_ref().is_some_and(|m| !m.merge.is_empty());
        if meta.as_ref().is_some_and(|m| m.history.is_some()) {
            histories.insert(name.clone());
        }
        kinds.push(match () {
            _ if v.matches.is_some() => "matches",
            _ if v.emit.is_some() || v.once.is_some() => "window",
            _ if v.sessions.is_some() => "sessions",
            _ if v.join.is_some() => "stream join",
            _ if merged || v.rerun.as_ref().is_some_and(|r| !r.keys.is_empty()) => "aggregate",
            _ if histories.contains(name) => "history",
            _ => "rows",
        });
    }
    let mut failed: std::collections::HashMap<(String, String), i64> = Default::default();
    for b in &counts {
        let col = |n: &str| b.column_by_name(n).map(|c| datafusion::arrow::compute::cast(c, &datafusion::arrow::datatypes::DataType::Utf8)).transpose();
        let (Some(id), Some(e), Some(n)) = (col("id")?, col("expectation")?, b.column_by_name("failed")) else { continue };
        let n = datafusion::arrow::compute::cast(n, &datafusion::arrow::datatypes::DataType::Int64)?;
        let n = n.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        for i in (0..b.num_rows()).filter(|&i| n.is_valid(i)) {
            let k = (id.as_string::<i32>().value(i).to_string(), e.as_string::<i32>().value(i).to_string());
            *failed.entry(k).or_default() += n.value(i);
        }
    }
    let s = |f: &dyn Fn(usize, &(String, View)) -> Option<String>| std::sync::Arc::new(views.iter().enumerate().map(|(i, x)| f(i, x)).collect::<StringArray>()) as datafusion::arrow::array::ArrayRef;
    let reads = |v: &View| crate::spmd::tables(&v.sql).map(|t| t.into_iter().filter(|t| *t != v.source).collect::<Vec<_>>().join(", ")).filter(|r| !r.is_empty());
    // (a view's late rows are counted under its fill's id; a matches view's, under its own)
    // (a count of rows is shown to a caller who reads the whole view: one under a row filter would learn of rows it can't see)
    let counted = |n: &str, v: &View| scope.whole() || scope.reads_all(v.shown(n));
    let late = |v: &View| {
        let id = v.matches.as_ref().map(|m| m.id.clone()).or_else(|| v.fill.as_ref().map(|f| f.id.clone())).unwrap_or_default();
        failed.get(&(id, crate::once::LATE.to_string())).copied().unwrap_or(0)
    };
    let flows = RecordBatch::try_from_iter(vec![
        ("name", s(&|_, (n, v)| Some(v.shown(n).to_string()))),
        ("follows", s(&|_, (_, v)| code_for_caller(scope, || v.join.as_ref().map_or_else(|| crate::rerun::follows(v).join(", "), |j| j.tables.join(", "))))),
        ("kind", s(&|i, _| Some(kinds[i].to_string()))),
        ("refresh", s(&|_, (_, v)| Some(v.rerun.as_ref().map_or("incremental", |r| if r.full.is_some() { "full" } else { "by key" }).to_string()))),
        ("reason", s(&|_, (_, v)| code_for_caller(scope, || v.rerun.as_ref().map(|b| b.reason.clone())).flatten())), // (it names what the query reads, as `how` does)
        ("how", { // (G1f: each node of its plan, top down, with its rule; NULL for a view with none, and for a reader who can't see its code: the plan's shape is its code's, 12-11 audit L7)
            let mut how = datafusion::arrow::array::ListBuilder::new(datafusion::arrow::array::StringBuilder::new());
            for (_, v) in &views {
                let shown = code_for_caller(scope, || &v.how).filter(|h| !h.is_empty());
                shown.into_iter().flatten().for_each(|n| how.values().append_value(n));
                how.append(shown.is_some());
            }
            std::sync::Arc::new(how.finish()) as datafusion::arrow::array::ArrayRef
        }),
        ("why", s(&|_, (n, v)| code_for_caller(scope, || v.rerun.as_ref().and_then(|_| crate::rerun::why(lake, n, identity(v)))).flatten())), // (its newest run's pick, on the node that paces its runs: `rerun::why`)
        ("moves", s(&|_, (_, v)| v.rerun.as_ref().and_then(|b| b.moves.words(b.lag_secs)))), // (SCHEDULE '…' or AFTER …: M17)
        ("suspended", std::sync::Arc::new(views.iter().map(|(_, v)| Some(v.rerun.as_ref().is_some_and(|b| b.suspended))).collect::<datafusion::arrow::array::BooleanArray>())),
        ("reads", s(&|_, (_, v)| code_for_caller(scope, || reads(v)).flatten())),
        ("checks", std::sync::Arc::new(views.iter().map(|(_, v)| v.expect.len() as i64).collect::<Int64Array>())),
        ("late_rows", std::sync::Arc::new(views.iter().map(|(n, v)| (counted(n, v) && (v.once.is_some() || v.matches.is_some())).then(|| late(v))).collect::<Int64Array>())),
        ("error", s(&|_, (n, v)| code_for_caller(scope, || if v.rerun.is_some() { crate::rerun::failing(lake, n, identity(v)) } else { failing(lake, n, identity(v)) }).flatten())), // (an error names tables and keys: S27)
        ("definition", s(&|_, (_, v)| code_for_caller(scope, || shown(v.definition())))),
    ])?;
    let flows = with_feeds(lake, flows, scope).await?;
    // (a check's row: its object, the check, and the rows that broke it, None to a caller who may not count them)
    let count = |id: &str, x: &Expect| failed.get(&(id.to_string(), x.name.clone())).copied().unwrap_or(0);
    // (a check's row, last: does a whole-table rule hold, None for a check of rows or to a caller who may not read them all;
    // last: the `on_violation` word (the rule's `on`, or 'unchecked'))
    type Row = (String, Expect, Option<i64>, Option<bool>, &'static str);
    let mut all: Vec<Row> = vec![];
    for (n, v) in &views {
        let gone = unread(lake, n, v.shown(n), scope).await?;
        for x in v.expect.iter().filter(|x| !crate::rights::names_any(&x.check, &gone)) {
            let whole = !x.id.is_empty(); // (a view's whole-table rules alone have ids: its other checks count under its filling's)
            let holds = match whole && counted(n, v) {
                true => whole_holds(lake, n, x, upto, scope).await?,
                false => None,
            };
            all.push((n.to_string(), x.clone(), (counted(n, v) && !whole).then(|| count(&v.fill.as_ref().map_or(String::new(), |f| f.id.clone()), x)), holds, x.on.word()));
        }
    }
    // (a table's checks: those that must hold, which no row written breaks, then those that keep or leave out a row, each
    // counted under its own id, and its whole-table rules, which count no rows but hold or not)
    let tables = crate::store::TABLES.all(&lake.cat).await?.into_iter().filter(|(_, m)| !m.expect.is_empty() || !m.checks.is_empty() || m.constraints.iter().any(|c| c.kind == crate::constraints::Kind::ForeignKey));
    for (n, m) in tables.filter(|(n, _)| !crate::sys::hidden(n) && scope.sees(crate::rights::Object::Table(n))) {
        let counts = scope.whole() || scope.reads_all(&n);
        // (one that names a column its reader may not read, or a table they may not, is in no listing: its name says it too)
        let gone = unread(lake, &n, &n, scope).await?;
        let reads = |t: &str| scope.sees(crate::rights::Object::Table(&crate::text::join(crate::text::split(t).0, crate::text::split(t).1)));
        let unseen: Vec<&str> = m.constraints.iter().filter(|c| c.references.as_ref().is_some_and(|(parent, _)| !reads(parent))).map(|c| c.name.as_str()).collect();
        let told = |x: &Expect| !crate::rights::names_any(&x.check, &gone) && !unseen.contains(&x.name.as_str());
        let must = m.checks.iter().map(|(name, check)| (Expect { name: name.clone(), check: check.clone(), on: OnViolation::Fail, id: String::new() }, 0));
        for (x, c) in must.chain(m.expect.iter().map(|x| (x.clone(), count(&x.id, x)))).filter(|(x, _)| told(x)) {
            let whole = crate::rules::whole::is_whole(&x);
            let holds = match whole && counts {
                true => whole_holds(lake, &n, &x, upto, scope).await?,
                false => None,
            };
            let on = x.on.word();
            all.push((n.clone(), x, (counts && !whole).then_some(c), holds, on));
        }
        // (its links, each counted under its own id, its condition its clause: as a write sees them, `to_rules`)
        if m.links().next().is_some() {
            for x in m.to_rules()?.links.into_iter().map(|l| l.rule).filter(&told) {
                let (c, on) = (count(&x.id, &x), x.on.word());
                all.push((n.clone(), x, counts.then_some(c), None, on));
            }
        }
        // (a FOREIGN KEY made before links (`on` None, Q1): 'unchecked', no count; a materialized view's are its facts,
        // never checked by design, and not listed)
        let unchecked: Vec<Expect> = m.constraints.iter().filter(|c| c.kind == crate::constraints::Kind::ForeignKey && c.on.is_none()).map(|c| Expect { name: c.name.clone(), check: m.clause_of(c), on: OnViolation::Keep, id: String::new() }).filter(&told).collect();
        if !unchecked.is_empty() && !crate::facts::is_view(lake, &n).await? {
            all.extend(unchecked.into_iter().map(|x| (n.clone(), x, None, None, "unchecked")));
        }
    }
    let e = |f: &dyn Fn(&Row) -> String| std::sync::Arc::new(all.iter().map(|x| Some(f(x))).collect::<StringArray>()) as datafusion::arrow::array::ArrayRef;
    let checks = RecordBatch::try_from_iter(vec![
        ("object", e(&|(n, ..)| n.clone())),
        ("rule", e(&|(_, x, ..)| x.name.clone())),
        ("condition", std::sync::Arc::new(all.iter().map(|(_, x, ..)| code_for_caller(scope, || x.check.clone())).collect::<StringArray>()) as datafusion::arrow::array::ArrayRef),
        ("on_violation", e(&|(.., on)| on.to_string())),
        ("failed_rows", std::sync::Arc::new(all.iter().map(|(_, _, n, ..)| *n).collect::<Int64Array>())),
        ("holds", std::sync::Arc::new(all.iter().map(|(_, _, _, h, _)| *h).collect::<datafusion::arrow::array::BooleanArray>())),
    ])?;
    let mem = |b: RecordBatch| -> Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> { Ok(std::sync::Arc::new(MemTable::try_new(b.schema(), vec![vec![b]])?)) };
    Ok(vec![("flows", mem(flows)?), ("checks", mem(checks)?)])
}

/// Does `table`'s whole-table rule `e` hold as of `upto`, for `pondra.checks`: its hidden table's finish (`holds`) over the
/// totals its commits kept; or, with none yet (an empty table) or once a change took back rows a min or a max kept
/// (`whole::TAKEN`), the rule over the table itself, a read, never a commit (an empty table's aggregates as SQL gives them).
async fn whole_holds(lake: &Lake, table: &str, e: &Expect, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<bool>> {
    use crate::rules::whole;
    use datafusion::arrow::array::{Array, AsArray};
    let first = |b: &[RecordBatch], c: &str| b.iter().find(|b| b.num_rows() > 0).and_then(|b| b.column_by_name(c).cloned());
    let name = whole::table(&e.id);
    let Some(meta) = lake.cat.meta(&table_key(&name)).await? else { return Ok(None) };
    let ctx = lake.session();
    let kept = ctx.read_table(crate::query::table_view(lake, &ctx, &name, &meta, false, upto, scope).await?)?.collect().await?;
    // (a min or a max can't be taken back, nor a REAL or DOUBLE sum exactly (its rounding): once a row was, the rule is worked
    // out from the table)
    let floats = meta.columns().any(|(c, t)| c.starts_with("__sum") && t.starts_with("Float"));
    let picks = floats || whole::of(&e.check, crate::defaults::base())?.is_some_and(|w| w.picks);
    let taken = first(&kept, whole::TAKEN).and_then(|c| datafusion::arrow::compute::cast(&c, &datafusion::arrow::datatypes::DataType::Int64).ok()).map_or(0, |c| c.as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0));
    if let Some(h) = first(&kept, whole::HOLDS).filter(|_| !picks || taken == 0) {
        return Ok(h.as_boolean_opt().filter(|h| h.is_valid(0)).map(|h| h.value(0)));
    }
    // (the table under the name its rule's partial query reads, its columns as SQL names them: no session of the query's own,
    // whose planning reads pondra.checks)
    let Some(rows) = lake.cat.meta(&table_key(table)).await? else { return Ok(None) };
    ctx.register_table(whole::SOURCE, crate::query::named(crate::query::table_view(lake, &ctx, table, &rows, false, upto, scope).await?, &rows, false)?)?;
    let sql = format!("SELECT (({}) IS NOT FALSE) AS {} FROM {}", e.check, whole::HOLDS, whole::SOURCE);
    let got = crate::engine::sql(&ctx, &sql).await?.collect().await?;
    Ok(first(&got, whole::HOLDS).and_then(|h| h.as_boolean_opt().filter(|h| h.is_valid(0)).map(|h| h.value(0))))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A list of the inline views read across a `forget` (a view made while it was read) isn't kept: the next commit's look
    /// reads them again, so a view made then is bounded and derived into (CI 12-09: a CREATE OR REPLACE waited forever).
    #[test]
    fn inline_views_read_across_a_forget_are_read_again() {
        let k = Kept::default();
        let read = |k: &Kept| k.forgotten.load(std::sync::atomic::Ordering::SeqCst);
        let seen = read(&k);
        k.forget(); // (a view made while the list was read)
        k.keep(seen, &std::sync::Arc::new(Inline::default()));
        assert!(k.inline.lock().unwrap().is_none(), "read across a forget: not kept");
        let seen = read(&k);
        k.keep(seen, &std::sync::Arc::new(Inline::default()));
        assert!(k.inline.lock().unwrap().is_some(), "read with no forget meanwhile: kept");
    }

    /// A filling's end, set once by the sequencer, is set again, the same, when its view's entry is written over from a copy
    /// read before it (`ddl::written_as`'s text, CI 12-14: a CREATE right after a DROP waited forever, its end never set again).
    #[tokio::test]
    async fn a_fillings_end_written_over_is_set_again_the_same() -> Result<()> {
        let lake = Lake::open(&crate::memory_lake::place(":memory:"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let made = View { object_id: Default::default(), source: "t".into(), sql: "SELECT * FROM t".into(), emit: None, sessions: None, ids: true, join: None, fill: Some(Fill { id: "f9".into(), upto: None }), once: None, written: None, rerun: None, matches: None, from: vec![], authored: None, looks_up: vec![], defined: None, id: None, how: vec![], expect: vec![] };
        lake.cat.commit(vec![(view_key("v"), json(&made))], &[]).await?;
        let end = |v: Option<View>| v.and_then(|v| v.fill).and_then(|f| f.upto);
        forget(&lake);
        let (_, puts, changes) = commit_hook(&lake, 10).await?;
        assert!(puts.is_empty(), "the end is a change, not a put");
        lake.cat.write_with(puts, &[], changes).await?.expect("a bounded view is written").await?;
        assert_eq!(end(lake.cat.get::<View>(&view_key("v")).await?), Some(9), "bounded at its first commit");
        let (_, _, changes) = commit_hook(&lake, 11).await?;
        assert!(changes.is_empty(), "once bounded, the commits after write nothing");
        lake.cat.commit(vec![(view_key("v"), json(&made))], &[]).await?; // (its entry, from the copy read before: no end)
        forget(&lake);
        let (_, _, changes) = commit_hook(&lake, 20).await?;
        lake.cat.write_with(vec![], &[], changes).await?.expect("the end is set again").await?;
        assert_eq!(end(lake.cat.get::<View>(&view_key("v")).await?), Some(9), "read again without its end: the same end again, not this commit's");
        Ok(())
    }

    /// `as_written` changes the entry as the write order holds it: an end written in flight (its commit not awaited) is kept,
    /// where the copy it read first (committed, with no end) had none.
    #[tokio::test]
    async fn a_change_keeps_an_end_still_in_flight() -> Result<()> {
        let lake = Lake::open(&crate::memory_lake::place(":memory:"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let made = View { object_id: Default::default(), source: "t".into(), sql: "SELECT * FROM t".into(), emit: None, sessions: None, ids: true, join: None, fill: Some(Fill { id: "f9".into(), upto: None }), once: None, written: None, rerun: None, matches: None, from: vec![], authored: None, looks_up: vec![], defined: None, id: None, how: vec![], expect: vec![] };
        lake.cat.commit(vec![(view_key("v"), json(&made))], &[]).await?;
        let ended = View { fill: Some(Fill { id: "f9".into(), upto: Some(9) }), ..made.clone() };
        let _in_flight = lake.cat.write(vec![(view_key("v"), json(&ended))], &[]).await?; // (not awaited)
        as_written(&lake, "v", "SELECT * FROM t", vec!["p".to_string()]).await?;
        let got = lake.cat.get::<View>(&view_key("v")).await?.expect("the view");
        assert_eq!(got.fill.as_ref().and_then(|f| f.upto), Some(9), "the end written in flight is kept");
        assert_eq!(got.from, vec!["p".to_string()]);
        assert_eq!(got.written.as_deref(), Some("SELECT * FROM t"));
        Ok(())
    }

    /// `bound`'s end is a change too: one written in flight, then `as_written`'s, both kept (the end and the text). A change for
    /// a fill that is no longer the entry's writes nothing.
    #[tokio::test]
    async fn bounds_end_and_text_written_are_both_kept() -> Result<()> {
        let lake = Lake::open(&crate::memory_lake::place(":memory:"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let made = View { object_id: Default::default(), source: "t".into(), sql: "SELECT * FROM t".into(), emit: None, sessions: None, ids: true, join: None, fill: Some(Fill { id: "f9".into(), upto: None }), once: None, written: None, rerun: None, matches: None, from: vec![], authored: None, looks_up: vec![], defined: None, id: None, how: vec![], expect: vec![] };
        lake.cat.commit(vec![(view_key("v"), json(&made))], &[]).await?;
        forget(&lake);
        let (_, _, bounding) = commit_hook(&lake, 10).await?;
        let _in_flight = lake.cat.write_with(vec![], &[], bounding).await?; // (the end, not awaited)
        as_written(&lake, "v", "SELECT * FROM t", vec!["p".to_string()]).await?;
        let got = lake.cat.get::<View>(&view_key("v")).await?.expect("the view");
        assert_eq!(got.fill.as_ref().and_then(|f| f.upto), Some(9), "the end bounded in flight is kept");
        assert_eq!((got.from.clone(), got.written.clone()), (vec!["p".to_string()], Some("SELECT * FROM t".to_string())), "and the text written");
        let other = View { fill: Some(Fill { id: "f10".into(), upto: None }), ..made.clone() };
        lake.cat.commit(vec![(view_key("v"), json(&other))], &[]).await?;
        forget(&lake);
        let (_, _, stale) = commit_hook(&lake, 20).await?; // (a change for f10)
        let third = View { fill: Some(Fill { id: "f11".into(), upto: None }), ..made.clone() };
        lake.cat.commit(vec![(view_key("v"), json(&third))], &[]).await?; // (its fill is another now)
        assert!(lake.cat.write_with(vec![], &[], stale).await?.is_none(), "a change for a fill that is no longer the entry's writes nothing");
        let kept = lake.cat.get::<View>(&view_key("v")).await?.expect("the view");
        assert_eq!(kept.fill.map(|f| (f.id, f.upto)), Some(("f11".to_string(), None)));
        Ok(())
    }

    /// The older options a user writes are refused, each naming the form that took its place (M16, M17); a view made with them
    /// before is still read from them (`options`), as a sliding window still is.
    #[test]
    fn the_older_options_are_refused_by_name() {
        let kv = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<std::collections::BTreeMap<_, _>>();
        let said = |pairs: &[(&str, &str)]| retired(&kv(pairs)).map_or_else(|e| format!("{e:#}"), |()| String::new());
        let window = said(&[("window", "w"), ("size_secs", "300")]);
        assert!(window.contains("window and size_secs are retired") && window.contains("date_bin(INTERVAL '5 minutes', ts) AS w") && window.contains("EMIT FINAL"), "{window}");
        let session = said(&[("session", "at"), ("gap_secs", "30")]);
        assert!(session.contains("SESSION(at, INTERVAL '30 seconds') EMIT FINAL"), "{session}");
        assert!(said(&[("gap_secs", "30")]).contains("SESSION(ts, INTERVAL '30 seconds')"));
        assert!(said(&[("lateness_secs", "10")]).contains("lateness = '10 seconds'"));
        assert!(said(&[("expect", "[]")]).contains("CONSTRAINT positive CHECK (amount > 0) ON VIOLATION DROP ROW"));
        assert!(said(&[("refresh", "full"), ("lag", "5 minutes")]).contains("SCHEDULE '5 minutes' AS"), "lag is a schedule (M17)");
        let e = retired(&kv(&[("window", "w")])).unwrap_err();
        assert_eq!(e.chain().find_map(|c| c.downcast_ref::<crate::codes::Coded>()).map(|c| c.0), Some("0A000"));
        let sliding = said(&[("window", "w"), ("size_secs", "300"), ("slide_secs", "60")]);
        assert!(sliding.contains("HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes') EMIT FINAL") && sliding.contains("window_start AS w"), "{sliding}");
        for fine in [&[("lateness", "10 seconds"), ("idle", "1 minute")][..], &[("schedule", "5 minutes")]] {
            assert_eq!(said(fine), "", "{fine:?}");
        }
        let old = options(&kv(&[("window", "w"), ("size_secs", "60"), ("lateness_secs", "10")])).unwrap();
        assert!(old.emit.is_some_and(|e| (e.size_secs, e.lateness_secs) == (60, 10)) && options(&kv(&[("session", "ts")])).unwrap().sessions.is_some());
        assert!(format!("{:#}", options(&kv(&[("windw", "w")])).err().unwrap()).contains("options are scd, sequence_by, delete_when, track, lateness, idle, join, time, within_secs"));
        assert_eq!(options(&kv(&[("refresh", "full"), ("lag", "5 minutes")])).unwrap().lag_secs, Some(300), "a view made with lag still reads it, and refresh is read past");
        let refresh = said(&[("refresh", "full")]);
        assert!(refresh.starts_with("refresh is retired:") && refresh.contains("EXPLAIN CREATE MATERIALIZED VIEW") && refresh.contains("SCHEDULE"), "{refresh}");
        assert_eq!(crate::codes::of(&retired(&kv(&[("refresh", "by key")])).unwrap_err()), "0A000", "refused for every value (M17)");
        let cron = options(&kv(&[("schedule", "cron 0 2 * * * UTC")])).unwrap();
        assert_eq!((cron.lag_secs, cron.moves.cron.as_deref()), (None, Some("cron 0 2 * * * UTC")));
        assert_eq!(options(&kv(&[("schedule", "90 seconds")])).unwrap().lag_secs, Some(90));
        assert_eq!(options(&kv(&[("after", "load, nightly.prep")])).unwrap().moves.after, ["load", "nightly.prep"]);
    }

    /// M10: a view's PRIMARY KEY with scd = 2 and sequence_by keeps every version of each key, as `history = 'id'` did (still read from a view made with it); what step 11 brings is refused by code,
    /// and the older option names the new form.
    #[test]
    fn a_views_key_with_scd_2_keeps_every_version() {
        let kv = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<std::collections::BTreeMap<_, _>>();
        let h = options(&kv(&[(KEY, "id, region"), ("scd", "2"), ("sequence_by", "at"), ("delete_when", "op = 'D'")])).unwrap().history.unwrap();
        assert_eq!((h.key, h.sequence_by.as_str(), h.deletes), (vec!["id".to_string(), "region".to_string()], "at", true));
        assert_eq!(options(&kv(&[(KEY, "id"), ("scd", "2"), ("sequence_by", "\"At\"")])).unwrap().history.unwrap().sequence_by, "At", "a name in quotes");
        assert_eq!(options(&kv(&[(KEY, "id"), ("scd", "2"), ("sequence_by", "At")])).unwrap().history.unwrap().sequence_by, "at", "one without, as SQL reads it (12-04 audit L6)");
        let old = options(&kv(&[("history", "id"), ("sequence_by", "at")])).unwrap().history.unwrap();
        assert_eq!(old.key, ["id"], "a view made with history = 'id' is read as before");
        // (M10a: type 1, the default with a key, each key's newest row: by sequence_by, else by commit; delete_when its own)
        for (pairs, seq) in [(&[(KEY, "user")][..], None), (&[(KEY, "user"), ("scd", "1"), ("sequence_by", "Ts")], Some("ts"))] {
            let o = options(&kv(pairs)).unwrap();
            assert!(o.history.is_none() && o.delete_when.is_none(), "{pairs:?}");
            assert_eq!(o.newest, Some(crate::rerun::Newest { key: vec!["user".into()], sequence_by: seq.map(String::from), delete_when: None }), "{pairs:?}");
        }
        let o = options(&kv(&[(KEY, "id"), ("sequence_by", "at"), ("delete_when", "gone")])).unwrap();
        assert_eq!((o.newest.unwrap().delete_when.as_deref(), o.delete_when, o.versions), (Some("gone"), None, None));
        // (M10b: type 2 without sequence_by, its versions from commits of type 1's answer, tracking some columns or all;
        // type 0, its first row)
        let o = options(&kv(&[(KEY, "id"), ("scd", "2"), ("track", "City, \"Zip\"")])).unwrap();
        assert!(o.history.is_none() && o.newest.as_ref().is_some_and(|n| n.key == ["id"] && n.sequence_by.is_none()));
        assert_eq!(o.versions, Some(crate::versions::Versions { scd: 2, track: vec!["city".into(), "Zip".into()] }));
        let o = options(&kv(&[(KEY, "id"), ("scd", "0"), ("sequence_by", "at")])).unwrap();
        assert_eq!((o.newest.unwrap().sequence_by.as_deref(), o.versions.map(|v| v.scd)), (Some("at"), Some(0)));
        let code = |pairs: &[(&str, &str)]| {
            let e = options(&kv(pairs)).err().expect("refused");
            (e.chain().find_map(|c| c.downcast_ref::<crate::codes::Coded>()).map(|c| c.0), format!("{e:#}"))
        };
        for (pairs, want, says) in [
            (&[("scd", "2"), ("sequence_by", "at")][..], "42601", "give it its key"),
            (&[(KEY, "id"), ("history", "id"), ("scd", "2"), ("sequence_by", "at")], "42601", "say the same"),
            (&[(KEY, "id"), ("track", "city")], "42601", "scd = 2"),
            (&[(KEY, "id"), ("scd", "0"), ("track", "city")], "42601", "scd = 2"),
            (&[(KEY, "id"), ("scd", "3")], "22023", "0 (each key's first row)"),
            (&[(KEY, "id"), ("scd", "2"), ("sequence_by", "at"), ("track", "city")], "0A000", "track"),
        ] {
            let (got, text) = code(pairs);
            assert!(got == Some(want) && text.contains(says), "{pairs:?}: {got:?} {text}");
        }
        let said = retired(&kv(&[("history", "id"), ("sequence_by", "at"), ("delete_when", "op = 'D'")])).unwrap_err();
        assert!(format!("{said:#}").contains("CREATE MATERIALIZED VIEW v (PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at, delete_when = 'op = ''D''')"), "{said:#}");
        assert!(retired(&kv(&[(KEY, "id")])).is_err(), "the key goes in the list, not WITH");
    }

    /// A history view's columns as the catalogs list them (`TableMeta::as_read`: `pg_catalog`, `information_schema`,
    /// `pondra.parts`) are the ones its readers get (`history_view`, through the SQL door's session): the same names and
    /// types in the same order, so the two can't drift.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_history_views_listing_is_what_it_reads() -> Result<()> {
        let lake = Lake::open(&format!("memory://history-listed-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "changes_in", r#"{"columns": [["id", "Int64"], ["name", "Utf8"], ["op", "Utf8"], ["at", "Int64"]]}"#).await?;
        let made = "CREATE MATERIALIZED VIEW people (PRIMARY KEY (id)) WITH (scd = 2, sequence_by = at, delete_when = 'op = ''D''') AS SELECT id, name, op, at FROM changes_in";
        let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(made) else { panic!("{made}") };
        crate::ddl::apply(&lake, ds.into_iter().next().unwrap(), &crate::auth::Principal::node()).await?;
        let meta = lake.cat.meta(&table_key("people")).await?.expect("people's entry");
        assert!(meta.history.is_some(), "a history view");
        // (each type by its one name, as a listing names it: a scan reads text as Utf8View, which is text too)
        let listed: Vec<(String, String)> = meta.as_read().list().columns.iter().map(|c| (c.name.clone(), crate::type_names::named(&c.dtype))).collect();
        let ctx = session_for(&lake, "SELECT * FROM people", "", None, &crate::rights::Scope::everything()).await?;
        let read: Vec<(String, String)> = ctx.table("people").await?.schema().fields().iter().map(|f| (f.name().clone(), crate::type_names::name(f.data_type()))).collect();
        assert_eq!(listed, read, "listed as it is read");
        let names: Vec<&str> = read.iter().map(|(c, _)| c.as_str()).collect();
        assert_eq!(names, ["id", "name", "op", "at", crate::versions::START, crate::versions::END], "no {DELETE}");
        Ok(())
    }

    /// One query reads two history views (an entity's history from several sources: the flows guide): each is read under
    /// a name of its own, which goes once it is planned, so the second isn't refused as the first's.
    #[tokio::test]
    async fn one_query_reads_two_history_views() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let ctx = datafusion::prelude::SessionContext::new();
        let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("at", DataType::Int64, false)]));
        let rows = RecordBatch::try_new(s.clone(), vec![Arc::new(Int64Array::from(vec![1, 1, 2])), Arc::new(Int64Array::from(vec![1, 3, 2]))]).unwrap();
        let h = History { key: vec!["id".into()], sequence_by: "at".into(), deletes: false };
        for name in ["a", "b"] {
            let base = Arc::new(datafusion::datasource::MemTable::try_new(s.clone(), vec![vec![rows.clone()]]).unwrap());
            ctx.register_table(name, history_view(&ctx, base, &h, false).await.unwrap()).unwrap();
        }
        let got = ctx.sql("SELECT count(*) AS n, count(__end_at) AS ended FROM (SELECT * FROM a UNION ALL SELECT * FROM b)").await.unwrap().collect().await.unwrap();
        let n = |c: usize| got[0].column(c).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
        assert_eq!((n(0), n(1)), (6, 2), "three versions each, one of each ended");
        let names = ctx.catalog("datafusion").unwrap().schema("public").unwrap().table_names();
        assert!(!names.iter().any(|t| t.starts_with("__versions")), "no name left behind: {names:?}");
    }
    use crate::auth::{Principal, Role};

    /// A view's whole-table rule (step 9 Q1b-3) adds up the rows the view keeps, after its row rules leave rows out, as a part
    /// of its hidden table; rows it takes back (`{view}$deleted`'s) take theirs away and are counted taken.
    #[test]
    fn a_views_whole_rule_adds_up_the_rows_it_keeps_and_takes_them_back() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let e = |name: &str, check: &str, on, id: &str| Expect { name: name.into(), check: check.into(), on, id: id.into() };
        let v = View { object_id: Default::default(), source: "t".into(), sql: String::new(), emit: None, sessions: None, ids: true, join: None, fill: Some(Fill { id: "f1".into(), upto: None }), once: None, written: None, rerun: None, matches: None, from: vec![], authored: None, looks_up: vec![], defined: None, id: None, how: vec![],
            expect: vec![e("positive", "amount > 0", OnViolation::Drop, ""), e("balanced", "sum(amount) < 100", OnViolation::Keep, "w1")] };
        let rows = RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef), ("amount", Arc::new(Int64Array::from(vec![-1, 5, 50])) as ArrayRef)])?;
        let meta = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("amount".into(), "Int64".into())]);
        let (kept, also, _) = expected("v", &v, &meta.typed_schema()?, rows, false, "")?;
        let value = |also: &[(String, RecordBatch)], prefix: &str| -> i64 {
            let b = &also.iter().find(|(t, _)| t == "pondra$rule$w1").expect("the rule's partial row").1;
            let c = b.schema().fields().iter().position(|f| f.name().starts_with(prefix)).expect("its column");
            datafusion::arrow::compute::cast(b.column(c), &datafusion::arrow::datatypes::DataType::Int64).unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0)
        };
        assert_eq!((kept.num_rows(), value(&also, "__sum"), value(&also, "__taken")), (2, 55, 0), "the rows it keeps: 5 + 50");
        assert!(also.iter().any(|(t, _)| t == EXPECTED), "and the count of the row rule some row broke");
        let back = taken_back(&v, &meta, &kept)?;
        assert_eq!((value(&back, "__sum"), value(&back, "__taken")), (-55, 2), "taken back: negated, two rows taken");
        let plain = View { expect: vec![e("positive", "amount > 0", OnViolation::Drop, "")], ..v.clone() };
        assert!(taken_back(&plain, &meta, &kept)?.is_empty(), "a view without a whole-table rule takes nothing back");
        Ok(())
    }

    /// A view's expectations leave rows out, and each is kept as a reject (`rejects::keep`) naming the first rule that left
    /// it out, its condition and the run; one that keeps its rows counts them and keeps no reject. A view that drops rows
    /// works out each run's rows on their own; any other view all at once, named by the runs they came from.
    #[test]
    fn a_dropped_row_is_kept_naming_its_first_rule_and_its_run() -> Result<()> {
        use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
        let e = |name: &str, check: &str, on| Expect { name: name.into(), check: check.into(), on, id: String::new() };
        let v = View { object_id: Default::default(), source: "t".into(), sql: String::new(), emit: None, sessions: None, ids: false, join: None, fill: Some(Fill { id: "f1".into(), upto: None }), once: None, written: None, rerun: None, matches: None, from: vec![], authored: None, looks_up: vec![], defined: None, id: None, how: vec![],
            expect: vec![e("positive", "amount > 0", OnViolation::Drop), e("small", "amount < 10", OnViolation::Drop), e("seen", "amount <> 5", OnViolation::Keep)] };
        let rows = RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef), ("amount", Arc::new(Int64Array::from(vec![-1, 5, 50, 2])) as ArrayRef)])?;
        let (kept, counts, rejected) = expected("v", &v, &rows.schema(), rows.clone(), false, "load-1")?;
        let ids = |b: &RecordBatch| b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec();
        assert_eq!(ids(&kept), [2, 4], "-1 and 50 left out, 5 kept and counted");
        let text = |b: &RecordBatch, c: &str| b.column_by_name(c).unwrap().as_any().downcast_ref::<StringArray>().unwrap().iter().map(|v| v.unwrap_or_default().to_string()).collect::<Vec<_>>();
        assert!(counts.len() == 1 && counts[0].0 == EXPECTED, "the counts alone: no whole-table rule");
        assert_eq!(text(&counts[0].1, "expectation"), ["positive", "small", "seen"]);
        let rejected = rejected.expect("rows left out");
        assert_eq!(text(&rejected, "object"), ["v", "v"]);
        assert_eq!(text(&rejected, "rule"), ["positive", "small"]);
        assert_eq!(text(&rejected, "reason"), ["CHECK (amount > 0)", "CHECK (amount < 10)"]);
        assert_eq!(text(&rejected, "row"), [r#"{"id":1,"amount":-1}"#, r#"{"id":3,"amount":50}"#]);
        assert_eq!(text(&rejected, "run"), ["load-1", "load-1"]);
        assert_eq!(text(&rejected, "view_id"), ["f1", "f1"], "the view's own, by its id: none of an earlier one of its name");
        let both = RecordBatch::try_from_iter(vec![("id", Arc::new(Int64Array::from(vec![9])) as ArrayRef), ("amount", Arc::new(Int64Array::from(vec![-20])) as ArrayRef)])?;
        let (_, _, rejected) = expected("v", &v, &rows.schema(), both, false, "")?;
        assert_eq!(text(&rejected.unwrap(), "rule"), ["positive"], "a row that broke two rules names the first");
        let keeps = View { expect: vec![e("seen", "amount <> 5", OnViolation::Keep)], ..v.clone() };
        let (kept, counts, rejected) = expected("v", &keeps, &rows.schema(), rows.clone(), false, "")?;
        assert!(kept.num_rows() == 4 && counts.len() == 1 && rejected.is_none(), "an expectation that keeps its rows keeps no reject");
        let fed = vec![(rows.clone(), "a".to_string()), (rows.clone(), "b".to_string()), (rows.clone(), "a".to_string())];
        let apart: Vec<(String, usize)> = by_run(fed.clone(), true).into_iter().map(|(r, b)| (r, b.len())).collect();
        assert_eq!(apart, [("a".to_string(), 2), ("b".to_string(), 1)]);
        let together: Vec<(String, usize)> = by_run(fed, false).into_iter().map(|(r, b)| (r, b.len())).collect();
        assert_eq!(together, [("a, b".to_string(), 3)]);
        assert_eq!(by_run(vec![], true).len(), 1, "no rows: one part all the same, as a flush carries one for each view");
        Ok(())
    }

    /// A view's CTEs and the plain views it reads are written in as subqueries, so it follows their table: a CTE read by
    /// another, its column names under any alias, a table inside a CTE that has the CTE's name, a plain view over a plain
    /// view; a recursive CTE and a query with neither stay as written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_views_ctes_and_plain_views_are_written_in() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-written-in-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let view = |sql: &str| json(&crate::ddl::StoredView { object_id: Default::default(), sql: sql.into(), external: false, facts: vec![], authored: None, about: Default::default(), own: Default::default(), questions: vec![] });
        lake.cat.commit(vec![(crate::ddl::query_key("vx"), view("SELECT x FROM a WHERE x > 1")), (crate::ddl::query_key("vy"), view("SELECT x FROM vx"))], &[]).await?;
        let node = crate::auth::Principal::node().scope;
        let w = |sql: &'static str| written_in(&lake, sql, &node);
        assert_eq!(w("SELECT x FROM a").await?, "SELECT x FROM a");
        assert_eq!(w("WITH t AS (SELECT x FROM a) SELECT count(*) AS n FROM t").await?, "SELECT count(*) AS n FROM (SELECT x FROM a) AS t");
        assert_eq!(first_table(&w("WITH t AS (SELECT x FROM a) SELECT count(*) AS n FROM t").await?)?, "a");
        assert_eq!(w("WITH t AS (SELECT x FROM a), u AS (SELECT x FROM t) SELECT x FROM u").await?, "SELECT x FROM (SELECT x FROM (SELECT x FROM a) AS t) AS u");
        assert_eq!(w("WITH t (y) AS (SELECT x FROM a) SELECT y FROM t AS s").await?, "SELECT y FROM (SELECT x FROM a) AS s (y)");
        assert_eq!(w("WITH a AS (SELECT x FROM a) SELECT x FROM a").await?, "SELECT x FROM (SELECT x FROM a) AS a", "inside it, a is the table");
        assert_eq!(w("SELECT x FROM vy").await?, "SELECT x FROM (SELECT x FROM (SELECT x FROM a WHERE x > 1) AS vx) AS vy");
        assert_eq!(first_table(&w("SELECT x FROM vy").await?)?, "a");
        assert_eq!(writing_in(&lake, "SELECT x FROM vy JOIN vx USING (x)", &crate::auth::Principal::node().scope).await?.1, ["vy", "vx"], "the plain views written in, each once");
        assert!(writing_in(&lake, "WITH vx AS (SELECT 1 AS x) SELECT x FROM vx", &crate::auth::Principal::node().scope).await?.1.is_empty(), "a CTE is no plain view");
        let recursive = "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r";
        assert_eq!(w(recursive).await?, recursive);
        // (its first term's table, or one its rounds join; a set operation's right side where its left reads none; by its own name, never)
        use crate::query::{first_read, Through};
        for (sql, read) in [
            ("WITH RECURSIVE r AS (SELECT x FROM a UNION ALL SELECT r.x + 1 FROM r WHERE r.x < 3) SELECT x FROM r", ("a", Some(Through::Recursion))),
            ("WITH RECURSIVE r AS (SELECT 1 AS x UNION ALL SELECT a.x FROM r JOIN a ON a.x = r.x + 1) SELECT count(*) AS n FROM (SELECT x FROM r) AS s", ("a", Some(Through::Recursion))),
            ("SELECT 1 AS x UNION ALL SELECT x FROM a", ("a", Some(Through::Set))),
            ("SELECT a.x FROM a JOIN (SELECT 1 AS x UNION ALL SELECT 2) AS s ON s.x = a.x", ("a", None)),
            ("SELECT s, a.x FROM generate_series(1, 3) AS g(s) LEFT JOIN a ON a.x = g.s", ("a", Some(Through::Made))),
            ("SELECT v.s FROM (VALUES (1), (2)) AS v(s), b JOIN a ON a.x = b.x", ("b", Some(Through::Made))),
            ("SELECT s FROM (SELECT s FROM generate_series(1, 3) AS g(s)) AS d LEFT JOIN a ON a.x = d.s", ("a", Some(Through::Made))),
            ("SELECT a.x FROM a JOIN generate_series(1, 3) AS g(s) ON a.x = g.s", ("a", None)),
            ("SELECT a.x FROM (a JOIN b ON a.x = b.x) JOIN c ON c.x = a.x", ("a", None)),
            ("SELECT s FROM (generate_series(1, 3) AS g(s) LEFT JOIN a ON a.x = g.s)", ("a", Some(Through::Made))),
            ("SELECT s, (SELECT count(*) FROM a WHERE a.x = g.s) FROM generate_series(1, 3) AS g(s)", ("a", Some(Through::Made))),
            ("SELECT s FROM generate_series(1, 3) AS g(s) WHERE EXISTS (SELECT 1 FROM a WHERE a.x = g.s)", ("a", Some(Through::Made))),
        ] {
            let (table, through) = first_read(sql)?;
            assert_eq!((table.as_str(), through), read, "{sql}");
        }
        assert_eq!(crate::codes::of(&first_read(recursive).unwrap_err()), "0A000", "no table to follow");
        let pattern = "WITH t AS (SELECT * FROM a WHERE x > 1) SELECT * FROM t MATCH_RECOGNIZE (ORDER BY x PATTERN (b+) DEFINE b AS true) m";
        assert_eq!(w(pattern).await?, pattern, "a pattern reads its CTE as written");
        let write = w("WITH m AS (DELETE FROM a WHERE x > 1 RETURNING *) SELECT x FROM m").await.unwrap_err();
        assert_eq!(crate::codes::of(&write), "0A000", "{write:#}");
        assert!(write.to_string().starts_with("WITH m AS (DELETE …): a view can't hold a write"), "{write:#}");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn a_view_query_is_shown_to_a_caller_who_may_see_code_only() {
        // a user granted tables (no APPLY, no CLONE) is shown no view's query; an admin is shown it
        let reader = Principal { scope: crate::rights::Scope::granted(Default::default()), ..Principal::of(Role::Read) };
        let query = |who: Principal| code_for_caller(&who.scope, || "SELECT id FROM t WHERE region = 'EU'".to_string());
        assert_eq!(query(reader), None);
        assert_eq!(query(Principal::of(Role::Admin)).as_deref(), Some("SELECT id FROM t WHERE region = 'EU'"));
    }

    /// What wraps a view's run (its time, its row, its task) holds a pointer to it, not the run: starting one takes little stack.
    #[test]
    fn a_views_run_is_held_on_the_heap() {
        let run = async {
            let held = std::hint::black_box([0u8; 100_000]);
            tokio::task::yield_now().await;
            Ok(held.len())
        };
        assert!(std::mem::size_of_val(&run) > 100_000);
        let bounded = bounded(run);
        assert!(std::mem::size_of_val(&bounded) < 4096, "{} bytes", std::mem::size_of_val(&bounded));
    }

    #[tokio::test]
    async fn a_run_past_its_deadline_is_stopped_with_its_statement_flag_set() {
        let flag = std::sync::Arc::new(std::sync::Mutex::new(None));
        let seen = flag.clone();
        let started = std::time::Instant::now();
        let err = bounded_by(std::time::Duration::from_secs(1), async move {
            *seen.lock().unwrap() = crate::audit::stop();
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            Ok(())
        })
        .await
        .unwrap_err();
        assert_eq!(crate::codes::of(&err), "57014");
        assert!(err.to_string().contains("needs PONDRA_VIEW_RUN_SECS raised (0: no limit)"), "{err:#}"); // (11-01 audit L10: says what to do)
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "stopped at its deadline, not when it would end");
        assert!(flag.lock().unwrap().as_ref().is_some_and(|f| f.load(std::sync::atomic::Ordering::SeqCst)));
        assert!(bounded_by(std::time::Duration::ZERO, async { Ok(()) }).await.is_ok(), "0: no limit");
        for most in [0, 60] {
            let err = bounded_by::<()>(std::time::Duration::from_secs(most), async { panic!("boom") }).await.expect_err("a panic is its error");
            assert!(err.to_string().contains("boom"), "{err}");
        }
    }

    /// A session view's run holds, of its source's rows, the columns its query reads, its keys and its time: not the wide ones no
    /// one asked for.
    #[tokio::test]
    async fn a_session_views_run_reads_the_columns_its_query_does() -> Result<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        let lake = Lake::open(&crate::memory_lake::place(":memory:"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let time = DataType::Timestamp(TimeUnit::Microsecond, None);
        let fields = [("bidder", DataType::Int64), ("Price", DataType::Int64), ("url", DataType::Utf8), ("extra", DataType::Utf8), ("at", time.clone()), ("session_start", time.clone()), ("session_end", time)];
        let all = Arc::new(Schema::new(fields.map(|(n, t)| Field::new(n, t, true)).to_vec()));
        let s = Sessions { time: "at".into(), gap_secs: 10, lateness_secs: 0, keys: vec!["bidder".into()], idle_secs: None };
        for (sql, reads) in [
            ("SELECT bidder, count(*) AS n FROM bid GROUP BY bidder", &["bidder", "at"][..]),
            (r#"SELECT b.bidder, sum(b."Price") AS s FROM bid b WHERE b.url LIKE 'a%' GROUP BY b.bidder"#, &["bidder", "Price", "url", "at"]),
        ] {
            let read = columns_read(&lake, "bid", &s, &all, &sessionized(sql)?, &own_work(&lake).1).await?;
            assert_eq!(read.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), [reads, &["session_start", "session_end"]].concat(), "{sql}");
        }
        lake.cat.close().await
    }

    /// A view not filled yet says why: no pass of the leader's has begun or ended here, and no run of `v` is here yet.
    #[tokio::test]
    async fn a_view_not_filled_says_why() -> Result<()> {
        let lake = Lake::open(&crate::memory_lake::place(":memory:"), true, false, crate::node_state::NodeState::unhosted()).await?;
        let said = waits(&lake, "v", "x");
        assert!(said.contains("began never, ended never") && said.contains("its run: none here yet"), "{said}");
        Ok(())
    }

    #[tokio::test]
    async fn a_views_runs_take_turns_back_off_and_forget_a_run_that_stopped() {
        let kept = std::sync::Arc::new(Kept::default());
        let key = "registry_a";
        let t = turn_of(&kept, key, "", "emission of").expect("its first turn");
        assert!(turn_of(&kept, key, "", "emission of").is_none(), "one run at a time");
        t.ended(&Err(anyhow::anyhow!("boom")));
        assert!(turn_of(&kept, key, "", "emission of").is_none(), "after a failure, its backoff");
        assert_eq!(kept.failing(key, ""), None, "one failure is not yet failing");
        kept.runs.with(key, |run| run.own = Some(crate::clock::Instant::now())).unwrap();
        let t = turn_of(&kept, key, "", "emission of").expect("its backoff is over");
        t.ended(&Err(anyhow::anyhow!("boom")));
        assert_eq!(kept.failing(key, "").as_deref(), Some("boom"));
        kept.runs.with(key, |run| run.own = None).unwrap();
        drop(turn_of(&kept, key, "", "emission of").expect("a turn"));
        assert_eq!(kept.runs.with(key, |r| r.running), Some(false), "a turn dropped unfinished is given back");
        assert_eq!(kept.failing(key, "").as_deref(), Some("its run stopped unfinished (a panic, or its node stopped)"), "and noted as its failure");
    }

    #[test]
    fn a_spread_fills_text_reads_its_source_as_of_its_end() {
        let as_of = |sql: &str| spread_text(sql, "src", 7);
        let shown = as_of("SELECT k, count(*) AS n FROM src GROUP BY k").expect("rewritten");
        assert!(shown.contains(r#"FROM (SELECT * FROM "src" WHERE "_version" <= 7) AS src GROUP BY k"#), "{shown}");
        let joined = as_of("SELECT s.k, d.name, sum(s.v) AS v FROM public.src AS s JOIN dims d ON s.k = d.k GROUP BY s.k, d.name").expect("rewritten");
        assert!(joined.contains(r#"FROM (SELECT * FROM "src" WHERE "_version" <= 7) AS s JOIN dims"#) && !joined.contains("FROM dims") && joined.matches("_version").count() == 1, "its alias kept, the other table as it is: {joined}");
        let twice = as_of("SELECT k, count(*) AS n FROM src WHERE k IN (SELECT k FROM src WHERE v > 1) GROUP BY k").expect("rewritten");
        assert_eq!(twice.matches(r#""_version" <= 7"#).count(), 2, "each reference: {twice}");
        assert_eq!(as_of("SELECT k FROM other GROUP BY k"), None, "a text that names the source nowhere: filled here");
        assert_eq!(as_of("not sql"), None);
    }

    #[tokio::test]
    async fn a_view_made_again_under_its_name_starts_afresh() {
        let kept = std::sync::Arc::new(Kept::default());
        let key = "registry_again";
        let t = turn_of(&kept, key, "a", "emission of").expect("a's first turn");
        assert!(turn_of(&kept, key, "b", "emission of").is_none(), "while a's run is going, b's waits for it to end");
        t.ended(&Err(anyhow::anyhow!("boom")));
        kept.runs.with(key, |run| run.own = Some(crate::clock::Instant::now())).unwrap();
        let t = turn_of(&kept, key, "a", "emission of").expect("a's backoff is over");
        t.ended(&Err(anyhow::anyhow!("boom")));
        assert_eq!(kept.failing(key, "a").as_deref(), Some("boom"));
        assert_eq!(kept.failing(key, "b"), None, "a's failures are not b's");
        let t = turn_of(&kept, key, "b", "emission of").expect("b's first turn: no backoff of a's");
        assert_eq!(kept.failing(key, "a"), None, "a is gone: its failures went with it");
        t.ended(&Ok(()));
        // (a's run still going as a is dropped and its runs forgotten (`forget_runs`), and b made: a's run ending leaves b's be)
        let old = turn_of(&kept, key, "a", "filling materialized view").expect("a's turn");
        kept.runs.retain(|_| false);
        let new = turn_of(&kept, key, "b", "filling materialized view").expect("b's turn");
        old.ended(&Err(anyhow::anyhow!("a was dropped")));
        assert!(turn_of(&kept, key, "b", "filling materialized view").is_none(), "b's run is still going");
        assert_eq!(kept.failing(key, "b"), None, "and a's failure is not b's");
        new.ended(&Ok(()));
    }

    #[test]
    fn the_watermark_is_the_least_of_its_parts() {
        fn parts(v: &[(&str, i64)]) -> BTreeMap<String, i64> { v.iter().map(|(p, t)| (p.to_string(), *t)).collect() }
        let nothing = |_: &str, _: i64| 0u64;
        assert_eq!(least_of(&BTreeMap::new(), 0, None, nothing, 0), None, "no parts, no watermark");
        assert_eq!(least_of(&parts(&[("", 100_000_000)]), 10, None, nothing, 0), Some(90_000_000), "one part: its newest less the lateness");
        assert_eq!(least_of(&parts(&[("a", 100_000_000), ("b", 50_000_000)]), 0, None, nothing, 0), Some(50_000_000), "the least of two");
        // (idle 5 s: b has been quiet for 7 s, so it moves on by 7 s; a has just moved)
        let now: u64 = 1_000_000;
        let since = |part: &str, _: i64| if part == "b" { now - 7_000 } else { now };
        assert_eq!(least_of(&parts(&[("a", 100_000_000), ("b", 50_000_000)]), 0, Some(5), since, now), Some(57_000_000));
    }

    /// A RENAME of `src_t` moves every name a view reads and every text it writes (`tables_renamed`), each field set: its
    /// source, joins, lookups, run's reads, query, as written, SHOW CREATE text and HOP window's text.
    #[test]
    fn tables_renamed_moves_every_name_and_text() {
        let to = |w: &str| (w == "src_t").then(|| "src_u".to_string());
        let edit = |text: &str| crate::rules::alter::relations_renamed(text, &to);
        let name_of = |n: &str| if n == "src_t" { "src_u".to_string() } else { n.to_string() };
        let sql = "SELECT k, sum(x) AS s FROM src_t GROUP BY k";
        let v = View {
            object_id: Default::default(),
            source: "src_t".into(), sql: sql.into(), emit: None, sessions: None, ids: false,
            join: Some(Join { tables: vec!["src_t".into(), "cust".into()], time: vec![], within_secs: None }),
            fill: Some(Fill { id: "f1".into(), upto: None }), expect: vec![],
            once: Some(Once { into: "w".into(), column: "ts".into(), time: "ts".into(), bucket: "b".into(), lateness_secs: 0, idle_secs: None, hop: Some(Hop { slide_secs: 60, size_secs: 300, end: "e".into(), written: "SELECT k FROM src_t".into() }) }),
            written: Some(sql.into()),
            rerun: Some(crate::rerun::Rerun { id: "r1".into(), keys: vec![], full: Some(crate::rerun::Full { reads: vec!["src_t".into()], timed: false }), reason: String::new(), asked: false, lag_secs: None, moves: Default::default(), suspended: false, joins: vec!["src_t".into()], newest: None, versions: None, top: None, counted: None, renamed: None }),
            matches: None, from: vec![], authored: None, looks_up: vec!["src_t".into()], defined: Some(sql.into()), id: None, how: vec![],
        };
        let r = v.tables_renamed(&edit, &name_of).expect("every text is moved");
        assert_eq!(r.source, "src_u");
        assert_eq!(r.join.as_ref().unwrap().tables, ["src_u", "cust"]);
        assert_eq!(r.looks_up, ["src_u"]);
        let run = r.rerun.as_ref().unwrap();
        assert_eq!((run.joins.clone(), run.full.as_ref().unwrap().reads.clone()), (vec!["src_u".to_string()], vec!["src_u".to_string()]));
        for text in [&r.sql, r.written.as_ref().unwrap(), r.defined.as_ref().unwrap(), &r.once.as_ref().unwrap().hop.as_ref().unwrap().written] {
            assert!(text.contains("src_u") && !text.contains("src_t"), "{text}");
        }
    }
}
