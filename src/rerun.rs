//! Materialized views kept current by running their query again (ADR-056, ADR-059): what the
//! rows alone can't keep.
//!
//! **By key**: a `GROUP BY` whose answers can't be added up as rows arrive (`median`, percentiles,
//! `count(DISTINCT …)`, `string_agg`, `array_agg`, …), windows that all partition by columns the
//! view selects (each key's rows come from that key's source rows alone: the latest bid of each
//! bidder, the top ten of each auction), over one table or tables joined on those columns (each
//! auction's winning bid), or one kept from each change that moves at ticks (`SCHEDULE`, `AFTER`). Windows and `GROUP BY`s may be
//! stacked over one table (a `MATCH_RECOGNIZE`'s stack, with projections, filters and unnests between)
//! when every node keeps a key's rows apart. After commits the leader
//! finds the keys that the new, changed and deleted rows of what it reads touch, works out those
//! keys again as of then, and puts their rows in place of the view's old ones, which go to
//! `{view}$deleted` as a change's do (ADR-020).
//!
//! **Full**: any other query (`ORDER BY … LIMIT`, a window over every row, a subquery over its own
//! table, `now()`, …), or one that moves at ticks and can't be kept by key: run whole again once a table it
//! reads has changed (or, calling `now()` or reading outside the lake, every `lag`), at most so
//! often that its runs take a tenth of the time.
//!
//! Either way, rows that came out the same stay; a group that came out different keeps its row's
//! id, so the view's change feed shows an update. That is one commit with the view's progress
//! (producer `rerun:{id}`, seq the commit it read up to, `prev` the one before): a run is
//! applied once, whichever leader runs it. Nothing is held between runs.
use crate::codes::coded;
use crate::counted::Counted;
use crate::query::{session_for, table_ref};
use crate::rules_of_change::{Change, Pick, Rule};
use crate::store::*;
use crate::text::{CREATED, ROW_ID, VERSION};
use crate::goes_on::{Adds, GoesOn};
use crate::top::Top;
use crate::views::View;
use anyhow::{bail, ensure, Context, Result};
use bytes::Bytes;
use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{TreeNodeRecursion, Transformed};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion::logical_expr::{Aggregate, Expr, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, Volatility};
use datafusion::prelude::{cast, ident, lit, DataFrame, SessionContext};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use crate::clock::Instant;
use std::time::Duration;

/// How a view that runs its query again is kept.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Rerun {
    /// This view's own (one made again under its name is another, and never gets this one's rows).
    pub id: String,
    /// Its columns that are its `GROUP BY`, or that its windows all partition by, in that order (a
    /// run by key works these keys out; a full run keeps the id of the row of each it had). None:
    /// rows are matched whole.
    pub keys: Vec<String>,
    /// Run whole, not by key (`pondra.flows.refresh` says `full`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full: Option<Full>,
    /// Why it isn't kept from each write's rows (`pondra.flows`).
    pub reason: String,
    /// Asked for by the retired `refresh` option (M17), not chosen: a view made before keeps it, and is made again with its way chosen (SHOW CREATE no longer says it; `ddl::reordered_in_place`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub asked: bool,
    /// At most one run a lag (`SCHEDULE '1 minute'`, or the older `lag = '1 minute'`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lag_secs: Option<u64>,
    /// When it moves, if not as its tables change (M17): at a schedule's ticks, or after tasks.
    #[serde(default, skip_serializing_if = "Moves::is_empty")]
    pub moves: Moves,
    /// `ALTER MATERIALIZED VIEW … SUSPEND` (M17): no run until RESUME, but one `REFRESH` asks for.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub suspended: bool,
    /// The tables of this lake a view kept by key joins under its windows, its source among them
    /// (each auction's winning bid: auction and bid), when it does. A change to one starts a run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub joins: Vec<String>,
    /// Each key's newest row of its query (`(PRIMARY KEY (id)) AS …`, SCD type 1, M10a), which its `sql` picks
    /// (`Newest::query`): what `SHOW CREATE`, `EXPLAIN` and `pondra.flows` say of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newest: Option<Newest>,
    /// Each key's versions from the commits that changed it, or its first row (`scd = 2 | 0`, M10b): its runs fold the
    /// answer (`newest`'s) into them (`versions::run`) instead of putting it in place of the view's rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub versions: Option<crate::versions::Versions>,
    /// Whether CREATE found that this view's runs may add to the last one's rows (`fitting`: first rows, or windows that go on):
    /// `Some(false)` runs skip planning the query for it (`added`). None: a view from before, which plans as it always did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top: Option<bool>,
    /// Whether CREATE found that this view counts distinct values in a way that is kept from the rows its table gains (`Counted`). None:
    /// a view from before, whose runs ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counted: Option<bool>,
    /// The log's end at a RENAME of a table it follows that came while it had changes still to run (`ddl::carried_readers`): those
    /// changes are in the log under the old name, which its runs don't read, so a run from a commit before it works every key out
    /// (`ran_before`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renamed: Option<u64>,
}

/// A view of each key's newest row (SCD type 1, the default once a view has a key: M10a, approved 12-02 02:11): `(PRIMARY
/// KEY (user)) [WITH (sequence_by = ts, delete_when = gone)] AS <any query>`. Newest by `sequence_by`, else by the commit
/// that changed the row (`CHANGED`); a key that leaves the answer leaves the view, and one whose newest row `delete_when`
/// holds for is gone (the column itself isn't kept). It is that query, kept as any query is: by key, its newest rows kept
/// from the change while rows are only added (`top.rs`), or whole.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Newest {
    pub key: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence_by: Option<String>,
    /// A column of the query, or a condition over its columns, as written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_when: Option<String>,
}

/// The column a view of each key's newest row orders them by when it has no `sequence_by`: the commit that changed the
/// row (the greatest `_version` of the rows it was made of), carried under the window and never kept.
pub const CHANGED: &str = "__changed";
/// Beside `CHANGED`, the `_row_id` of the row each table gave, with the table's place in the FROM (from 1): of two rows of
/// one key that one commit wrote, the one inserted later is the newest.
pub const PLACED: &str = "__row_";

/// The rank a view of each key's newest row keeps the first of.
const NEWEST: &str = "__newest";
/// How many of a key's rows from this one on delete it (`scd = 0` with `delete_when`).
const ENDED: &str = "__ended";

impl Rerun {
    /// What this view is kept from, its query planned as `plan`, where it counts distinct values and is kept from the rows its table gains.
    fn counts(&self, plan: &LogicalPlan) -> Option<Counted> { self.may_count().then(|| Counted::of(peeled(plan))).flatten().filter(|c| c.by == self.keys) }

    fn may_count(&self) -> bool { self.counted != Some(false) && self.full.is_none() && self.joins.is_empty() && self.newest.is_none() && self.versions.is_none() }
}

/// Is `v` a view whose rows a run leaves exactly as of its commit, for the next to add to them what came since (`exact_mark`): one
/// that counts distinct values (`Rerun::counts`), or keeps first rows (`fitting`)?
async fn adds_on(lake: &Lake, v: &View, r: &Rerun, now: u64) -> Result<bool> {
    // (first rows are never added to where every table read replaces its rows (`added`), so none is read as of a commit: one that keeps
    // no past, a GROUP BY view's, can't be once its files hold a later commit's rows)
    let first = r.top != Some(false) && {
        let mut grows = false;
        for t in follows(v) {
            let meta: Option<TableMeta> = lake.cat.get(&table_key(&t)).await?;
            grows |= meta.is_none_or(|m| unfollow(&m).is_none()); // (None: another lake's)
        }
        grows
    };
    match (r.counted.or((!r.may_count()).then_some(false)), r.top.filter(|_| first)) {
        (Some(true), _) | (_, Some(true)) => Ok(true),
        (Some(false), _) if !first => Ok(false),
        _ => {
            let ctx = run_session(lake, v, now).await?;
            let plan = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.into_unoptimized_plan();
            Ok(r.counts(&plan).is_some() || first && fitting(&plan, r.full.is_some(), &r.keys, &r.joins).is_some())
        }
    }
}

/// Are `view`'s rows exactly those of its last run, as of `done` (`exact_mark`)?
async fn exactly(lake: &Lake, view: &str, v: &View, done: u64) -> Result<bool> {
    Ok(lake.cat.get::<u64>(&producer_key(&exact_mark(crate::views::job_id(view, v)))).await? == Some(done))
}

impl Newest {
    /// The query that keeps each key's newest row of `sql` (the view's query, its columns `columns`), as the view's table
    /// keeps it: `sql`'s rows ranked within each key, newest first, the first of each kept, without its `delete_when`
    /// column. `changed`: `sql` with `CHANGED` and each table's `PLACED` added, and how many tables it reads
    /// (`with_changed`), when there is no `sequence_by`. `first` (`scd = 0`): each key's first row instead, of those since
    /// `delete_when` last held for it.
    pub fn query(&self, sql: &str, columns: &[String], changed: Option<(&str, usize)>, first: bool) -> String {
        let q = |c: &str| crate::objects::ident(c);
        let gone = self.delete_when.as_deref().map(|d| d.trim());
        // (a column of the query isn't kept; a condition keeps every column)
        let kept: Vec<String> = columns.iter().filter(|c| gone.is_none_or(|g| crate::text::object_of(g) != **c)).map(|c| format!("\"__keyed\".{}", q(c))).collect();
        let inner = match (gone, changed) {
            (Some(g), _) => crate::objects::history_wrapped(g, changed.map_or(sql, |(c, _)| c)),
            (None, Some((c, _))) => c.to_string(),
            (None, None) => sql.to_string(),
        };
        let by = self.key.iter().map(|k| format!("\"__rows\".{}", q(k))).collect::<Vec<_>>().join(", ");
        let order = |way: &str| match (&self.sequence_by, changed) {
            // (a row without its value is neither the newest nor the first while another has one)
            (Some(s), _) => format!(" ORDER BY \"__rows\".{} {way} NULLS LAST", q(s)),
            (None, Some((_, tables))) => format!(" ORDER BY \"__rows\".\"{CHANGED}\" {way}{}", (1..=tables).map(|i| format!(", \"__rows\".\"{PLACED}{i}\" {way}")).collect::<String>()),
            (None, None) => String::new(),
        };
        let ranked = |rows: &str, way: &str| format!("SELECT *, row_number() OVER (PARTITION BY {by}{}) AS \"{NEWEST}\" FROM ({rows}) AS \"__rows\"", order(way));
        let (rows, but) = match (first, gone.is_some()) {
            (false, false) => (ranked(&inner, "DESC"), ""),
            (false, true) => (ranked(&inner, "DESC"), " AND NOT \"__keyed\".\"__delete\""),
            (true, false) => (ranked(&inner, "ASC"), ""),
            // (the rows with none deleting their key from them on)
            (true, true) => {
                let since = format!("SELECT *, count(*) FILTER (WHERE \"__rows\".\"__delete\") OVER (PARTITION BY {by}{} ROWS UNBOUNDED PRECEDING) AS \"{ENDED}\" FROM ({inner}) AS \"__rows\"", order("DESC"));
                (ranked(&format!("SELECT * FROM ({since}) AS \"__since\" WHERE \"{ENDED}\" = 0"), "ASC"), "")
            }
        };
        format!("SELECT {} FROM ({rows}) AS \"__keyed\" WHERE \"__keyed\".\"{NEWEST}\" = 1{but}", kept.join(", "))
    }

    /// `WITH (…)` as `SHOW CREATE` says it (scd = 1 is the default with a key): none for neither option.
    pub fn with(&self) -> Vec<String> {
        let mut with = vec![];
        with.extend(self.sequence_by.as_ref().map(|s| format!("sequence_by = {}", crate::objects::ident(s))));
        with.extend(self.delete_when.as_ref().map(|d| format!("delete_when = {}", match crate::text::object_of(d.trim()) == d.trim() {
            true => crate::objects::ident(d.trim()),
            false => crate::text::literal(d),
        })));
        with
    }
}

/// `sql` (a view's query) with the commit that changed each of its rows as one more column, `CHANGED`: the greatest
/// `_version` of the tables its FROM names, or with `first` when the row came to be, the greatest `_created_at`, which an
/// UPDATE of it leaves; then each table's `_row_id` (`PLACED`); and how many tables those are. None when
/// it is not one SELECT of rows (a UNION, a GROUP BY, DISTINCT: each of its keys has one row, or no commit says which is
/// newer) or names no table.
pub fn with_changed(sql: &str, first: bool) -> Option<(String, usize)> {
    use datafusion::sql::sqlparser::ast::{Expr as AstExpr, Ident, ObjectName, SelectItem, SetExpr, TableFactor, TableWithJoins};
    let mut stmts = crate::parsed::once(sql).ok()?;
    let [datafusion::sql::sqlparser::ast::Statement::Query(q)] = &mut stmts[..] else { return None };
    if q.with.is_some() || q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let SetExpr::Select(s) = q.body.as_mut() else { return None };
    let grouped = !matches!(&s.group_by, datafusion::sql::sqlparser::ast::GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty());
    if s.distinct.is_some() || grouped || s.having.is_some() {
        return None;
    }
    let mut named = vec![];
    let mut froms: Vec<&TableWithJoins> = s.from.iter().rev().collect();
    while let Some(t) = froms.pop() {
        for f in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
            match f {
                TableFactor::Table { name, alias, args: None, .. } => named.push(match alias {
                    Some(a) => ObjectName::from(vec![a.name.clone()]),
                    None => name.clone(),
                }),
                // (`(a JOIN b ON …) JOIN c ON …`; under a name of its own its tables' columns can't be asked for)
                TableFactor::NestedJoin { table_with_joins, alias: None } => froms.push(table_with_joins),
                TableFactor::NestedJoin { .. } => return None,
                _ => {}
            }
        }
    }
    let of = |n: &ObjectName, column: &str| {
        let mut parts: Vec<Ident> = n.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
        parts.push(Ident::with_quote('"', column));
        AstExpr::CompoundIdentifier(parts)
    };
    let versions: Vec<AstExpr> = named.iter().map(|n| of(n, if first { CREATED } else { VERSION })).collect();
    let changed = match versions.len() {
        0 => return None,
        1 => versions.into_iter().next()?,
        _ => AstExpr::Function(datafusion::sql::sqlparser::ast::Function {
            name: ObjectName::from(vec![Ident::new("greatest")]),
            uses_odbc_syntax: false,
            parameters: datafusion::sql::sqlparser::ast::FunctionArguments::None,
            args: datafusion::sql::sqlparser::ast::FunctionArguments::List(datafusion::sql::sqlparser::ast::FunctionArgumentList {
                duplicate_treatment: None,
                args: versions.into_iter().map(|e| datafusion::sql::sqlparser::ast::FunctionArg::Unnamed(datafusion::sql::sqlparser::ast::FunctionArgExpr::Expr(e))).collect(),
                clauses: vec![],
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: vec![],
        }),
    };
    s.projection.push(SelectItem::ExprWithAlias { expr: changed, alias: Ident::with_quote('"', CHANGED) });
    s.projection.extend(named.iter().enumerate().map(|(i, n)| SelectItem::ExprWithAlias { expr: of(n, ROW_ID), alias: Ident::with_quote('"', format!("{PLACED}{}", i + 1)) }));
    Some((stmts[0].to_string(), named.len()))
}

/// When a view that runs its query again moves, if not as its tables change (M17): `SCHEDULE 'cron 0 2 * * * UTC'`, at
/// each tick (when something it reads changed since its last run, or it is timed), or `AFTER load [, …]`, once the
/// tasks it follows have each ended well in a run of their graph. Neither: as its tables change (at most once a lag).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
pub struct Moves {
    /// The schedule as written (`runs::every`), a cron one: one of seconds is a lag.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    /// The tasks it runs after, this lake's.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<String>,
}

impl Moves {
    pub fn is_empty(&self) -> bool { self.cron.is_none() && self.after.is_empty() }

    /// The words that say it, as CREATE takes them (`SCHEDULE '…'`, `AFTER a, b`), with a lag's: None for neither.
    pub fn words(&self, lag_secs: Option<u64>) -> Option<String> {
        match (&self.cron, &self.after[..], lag_secs) {
            (Some(c), _, _) => Some(format!("SCHEDULE {}", crate::text::literal(c))),
            (None, [_, ..], _) => Some(format!("AFTER {}", self.after.iter().map(|a| crate::objects::ident(a)).collect::<Vec<_>>().join(", "))),
            (None, [], Some(s)) => Some(format!("SCHEDULE '{}'", crate::objects::span(s))), // (a lag as a schedule says it)
            (None, [], None) => None,
        }
    }
}

/// What a full run reads.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Full {
    /// This lake's tables it reads: a commit that changes one starts a run.
    pub reads: Vec<String>,
    /// Its answer changes with nothing of this lake changing (`now()`, another lake's table, a
    /// file, a table with a TTL): it runs every lag too (a minute unless given).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub timed: bool,
}

/// How often a timed view runs when nothing it reads here changed, unless given a lag.
const TIMED: Duration = Duration::from_secs(60);

/// The producer a view's runs commit under (`{…}:deleted`: its old rows').
pub fn producer(job: &str) -> String { format!("rerun:{job}") }

/// The mark of the tick a view last moved for (`p/…`, u64 ms), committed with the run that moved for it, so a restart or a
/// new leader doesn't move it again for that tick (`seen_tick`). Its producer name is also the view's (`views::producers`).
pub fn tick_mark(job: &str) -> String { format!("rerun-tick:{job}") }

/// The mark of the commit that a view's rows are the answer as of exactly: that of its last run, where the run read its table so. A
/// run keeps counts of distinct values from the rows that came only on such rows (`counted.rs`); one of an older build leaves it behind.
pub(crate) fn exact_mark(job: &str) -> String { format!("rerun-exact:{job}") }

/// The table the touched groups' keys are read from, as `__k0`, `__k1`, ….
const TOUCHED: &str = "__touched";

/// What a view needs to be kept by key: a stack of windows and `GROUP BY`s over one table of this lake
/// read alone, or `GROUP BY`s over a join of its tables (J8 piece 2, `over_joins`: what `rerun::joins` and
/// `rules_of_change::fits_by_key` take further) (the module doc's rule: each node keeps a key's rows apart, and nothing in it answers
/// otherwise as time passes). Its key columns by the view's names, or why not (a clause that reads
/// after "can't be kept by key: ").
pub fn keys(plan: &LogicalPlan) -> Result<Vec<String>> {
    if joined_windows(plan).is_some() {
        return window_keys(plan);
    }
    stack_keys(plan)
}

/// `keys` of a stack of windows and GROUP BYs (`keyed`): over one table, or, under GROUP BYs, over the rows of their
/// first join (J8 piece 2).
fn stack_keys(plan: &LogicalPlan) -> Result<Vec<String>> {
    let top = peeled(plan);
    let k = keyed(plan)?;
    let names = k.by.iter().map(|key| {
        (0..top.schema().fields().len()).find(|&j| to_base(top, &column_at(top.schema(), j)).as_ref() == Some(key)).map(|j| top.schema().field(j).name().clone())
    });
    let why = if k.grouped { "a GROUP BY expression isn't selected, so a row doesn't say which group it is" } else { "a column its windows partition by isn't selected as it is, so a row doesn't say which window it is in" };
    let names = names.collect::<Option<Vec<_>>>().context(why)?;
    if let Some(f) = changing(plan) {
        bail!("{f}() answers otherwise as time passes");
    }
    Ok(names)
}

/// Is `plan` a GROUP BY over joins (J8 piece 2): a stack whose GROUP BYs stand over a join, where `stacked` stops?
pub(crate) fn over_joins(plan: &LogicalPlan) -> bool {
    matches!(stacked(peeled(plan), &mut vec![]), Ok(LogicalPlan::Join(_)))
}

/// What a view of windows over tables joined on their keys needs to be kept by key (`joined`): each
/// table read alone under them, and each column the windows partition by selected as it is (so a row
/// says which key it is). Those columns, by the view's names, in the first window's order.
fn window_keys(plan: &LogicalPlan) -> Result<Vec<String>> {
    let w = window(plan).context("a window over all its rows, or windows that share no PARTITION BY column, look across every row")?;
    let (by, input) = partitioned(w).context("a window over all its rows, or windows that share no PARTITION BY column, look across every row")?;
    let mut scans = 0;
    crate::optimize::steps_seen(plan, &mut |n| {
        scans += matches!(n, LogicalPlan::TableScan(_)) as usize;
        Ok(TreeNodeRecursion::Continue)
    })?;
    let tables = joined(input, &by).map_or(1, |t| t.len());
    ensure!(scans == tables, "its windows read a GROUP BY, a subquery, a keyed table or an outer join, or tables not joined on every column they partition by");
    let top = peeled(plan);
    let names = by.iter().map(|c| {
        let i = input.schema().index_of_column(c).ok()?; // (a window keeps its input's columns first, at their places)
        (0..top.schema().fields().len()).find(|&j| traced(top, j) == Some(i)).map(|j| top.schema().field(j).name().clone())
    });
    let names = names.collect::<Option<Vec<_>>>().context("a column its windows partition by isn't selected as it is, so a row doesn't say which window it is in")?;
    if let Some(f) = changing(plan) {
        bail!("{f}() answers otherwise as time passes");
    }
    Ok(names)
}

/// The tables of a view of windows over tables joined on their keys (`joined`), when it is one: its
/// own path (`window_keys`, `restrict_joined`, the joins `touched` reads).
fn joined_windows(plan: &LogicalPlan) -> Option<Vec<(LogicalPlan, Vec<Column>)>> {
    window(plan).and_then(partitioned).and_then(|(by, input)| joined(input, &by))
}

/// The plan under a top ORDER BY with no LIMIT: rows are a set, so the order doesn't change what a
/// key's rows are.
fn peeled(plan: &LogicalPlan) -> &LogicalPlan {
    match plan {
        LogicalPlan::Sort(s) if s.fetch.is_none() => peeled(&s.input),
        _ => plan,
    }
}

/// Whether an expression reads rows other than its own node's: a subquery, or an outer reference
/// into one. A node with such an expression isn't key-local.
fn reads_other_rows(e: &Expr) -> bool {
    crate::optimize::any_in(e, &mut |e| matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::OuterReferenceColumn(_, _)))
}

/// The view's windows, under its projections, filters and aliases.
fn window(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    let plan = peeled(plan);
    match plan {
        LogicalPlan::Window(_) => Some(plan),
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => window(plan.inputs()[0]),
        _ => None,
    }
}

/// The columns every window of a stack partitions by, in the first's order, and the rows under
/// them. None if they share none.
fn partitioned(plan: &LogicalPlan) -> Option<(Vec<Column>, &LogicalPlan)> {
    let (mut by, mut p) = (None::<Vec<Column>>, plan);
    while let LogicalPlan::Window(w) = p {
        for e in &w.window_expr {
            let Expr::WindowFunction(f) = e.clone().unalias_nested().data else { return None };
            let cols: Vec<Column> = f.params.partition_by.iter().filter_map(|e| match e { Expr::Column(c) => Some(c.clone()), _ => None }).collect();
            by = Some(match by {
                None => cols,
                Some(b) => b.into_iter().filter(|c| cols.contains(c)).collect(),
            });
        }
        p = &w.input;
    }
    by.filter(|b| !b.is_empty()).map(|b| (b, p))
}

/// Rows under windows that come from inner joins of tables joined on the windows' keys: each table
/// read (under its alias) and its column equal to each key, through the joins' conditions and the
/// filters over them (`a.id = b.auction`), of the key's type (strings of any kind alike: a table
/// read from files has string views, one from the log plain strings). A key's rows then come from
/// that key's rows of each table alone. Over the joins, projections and aliases that select each key
/// as it is (`under`). None if a table has no such column, or the rows come any other way (one table,
/// an outer join, a key worked out, a subquery, a keyed table's query).
fn joined(input: &LogicalPlan, by: &[Column]) -> Option<Vec<(LogicalPlan, Vec<Column>)>> {
    fn equal(e: &Expr, pairs: &mut Vec<(Column, Column)>) -> Option<()> {
        if reads_other_rows(e) {
            return None;
        }
        for c in datafusion::logical_expr::utils::split_conjunction(e) {
            if let Expr::BinaryExpr(b) = c {
                if let (Operator::Eq, Expr::Column(l), Expr::Column(r)) = (b.op, &*b.left, &*b.right) {
                    pairs.push((l.clone(), r.clone()));
                }
            }
        }
        Some(())
    }
    fn walk(p: &LogicalPlan, tables: &mut Vec<LogicalPlan>, pairs: &mut Vec<(Column, Column)>) -> Option<()> {
        match p {
            LogicalPlan::Join(j) if j.join_type == JoinType::Inner => {
                for (l, r) in &j.on {
                    if let (Expr::Column(l), Expr::Column(r)) = (l, r) {
                        pairs.push((l.clone(), r.clone()));
                    }
                }
                if let Some(f) = &j.filter {
                    equal(f, pairs)?;
                }
                walk(&j.left, tables, pairs)?;
                walk(&j.right, tables, pairs)
            }
            LogicalPlan::Filter(f) => {
                equal(&f.predicate, pairs)?;
                walk(&f.input, tables, pairs)
            }
            _ => {
                scanned(p)?;
                tables.push(p.clone());
                Some(())
            }
        }
    }
    let (input, by) = under(input, by)?;
    let by = &by[..];
    let (mut tables, mut pairs) = (vec![], vec![]);
    walk(input, &mut tables, &mut pairs)?;
    if tables.len() < 2 {
        return None;
    }
    let classes: Vec<Vec<Column>> = by.iter().map(|c| class_of(c.clone(), &pairs)).collect();
    let typed = |c: &Column, s: &datafusion::common::DFSchema| s.qualified_field_from_column(c).ok().map(|(_, f)| key_kind(f.data_type()));
    tables.into_iter().map(|t| {
        let cols = by.iter().zip(&classes).map(|(k, class)| class.iter().find(|c| t.schema().has_column(c) && typed(c, t.schema()) == typed(k, input.schema())).cloned());
        Some((t.clone(), cols.collect::<Option<Vec<_>>>()?))
    }).collect()
}

/// A key column's type as keys compare: strings of any kind alike (a table read from files has string views, one from
/// the log plain strings), and binaries alike.
pub(crate) fn key_kind(t: &DataType) -> DataType {
    match t {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
        t => t.clone(),
    }
}

/// The columns equal to `root` through `pairs` (each an equality of two columns), `root` first.
fn class_of(root: Column, pairs: &[(Column, Column)]) -> Vec<Column> {
    let mut class = vec![root];
    while let Some(more) = pairs.iter().find_map(|(l, r)| match (class.contains(l), class.contains(r)) {
        (true, false) => Some(r.clone()),
        (false, true) => Some(l.clone()),
        _ => None,
    }) {
        class.push(more);
    }
    class
}

/// `input` past the projections and aliases over a join, and `by` as the columns under them: a view of
/// each key's newest row selects its query's columns and the commit that wrote each over it
/// (`Newest::query`), and a query may select its join's columns as it likes. None when a key is worked
/// out there, not selected, or a projection reads other rows.
fn under<'a>(mut input: &'a LogicalPlan, by: &[Column]) -> Option<(&'a LogicalPlan, Vec<Column>)> {
    let mut by = by.to_vec();
    loop {
        let at = |c: &Column| input.schema().index_of_column(c).ok();
        by = match input {
            LogicalPlan::Projection(p) if !p.expr.iter().any(reads_other_rows) => by.iter().map(|c| match p.expr.get(at(c)?)?.clone().unalias_nested().data {
                Expr::Column(c) => Some(c),
                _ => None,
            }).collect::<Option<_>>()?,
            LogicalPlan::SubqueryAlias(a) => by.iter().map(|c| Some(Column::from(a.input.schema().qualified_field(at(c)?)))).collect::<Option<_>>()?,
            _ => return Some((input, by)),
        };
        input = input.inputs()[0];
    }
}

/// The table a plan reads, if it is one table under its aliases.
fn scanned(p: &LogicalPlan) -> Option<&TableReference> {
    match p {
        LogicalPlan::TableScan(t) => Some(&t.table_name),
        LogicalPlan::SubqueryAlias(s) => scanned(&s.input),
        _ => None,
    }
}

/// Which of `tables` (this lake's names) `t` is: the same name, else the same once resolved
/// (`public.t` is `t`).
fn named<'a>(t: &TableReference, tables: &'a [String]) -> Option<&'a String> {
    tables.iter().find(|n| table_ref(n) == *t).or_else(|| tables.iter().find(|n| t.resolved_eq(&table_ref(n))))
}

/// Where output column `i` comes from, unchanged, in the windows' columns (through projections,
/// filters and aliases).
fn traced(plan: &LogicalPlan, i: usize) -> Option<usize> {
    match plan {
        LogicalPlan::Projection(p) => match p.expr.get(i)?.clone().unalias_nested().data {
            Expr::Column(c) => traced(&p.input, p.input.schema().index_of_column(&c).ok()?),
            _ => None,
        },
        LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => traced(plan.inputs()[0], i),
        LogicalPlan::Window(_) => Some(i),
        _ => None,
    }
}

/// The stack a view kept by key works out a key at a time over: its key nodes (windows and `GROUP BY`s,
/// top down), and the keys `by`: each key node's keys over the table that every key node has too, in
/// the lowest node's order. `low`: the lowest key node's input, and `low_by`: `by` as that node writes
/// them over `low` (what `touched` reads: only the rows under the lowest node). `grouped`: a `GROUP BY`
/// is a node.
/// Over joins (a GROUP BY's, J8 piece 2: `stacked`), the keys are over the rows of the first join under the key nodes,
/// as it gives them (`to_base`), and `low` holds that join.
struct Keyed {
    low: LogicalPlan,
    by: Vec<Expr>,
    low_by: Vec<Expr>,
    grouped: bool,
}

/// The keys of `plan`'s stack (its top past an ORDER BY with no LIMIT), over one table or, under GROUP BYs, over the
/// first join's rows (`stacked`): `Keyed`, or why it isn't key-local.
fn keyed(plan: &LogicalPlan) -> Result<Keyed> {
    let top = peeled(plan);
    let mut nodes = vec![];
    stacked(top, &mut nodes)?;
    ensure!(!nodes.is_empty(), "ORDER BY, LIMIT, DISTINCT or a window over its groups looks across groups");
    let grouped = nodes.iter().any(|n| matches!(n, LogicalPlan::Aggregate(_)));
    let low = nodes.last().context("a key node")?.inputs()[0].clone();
    let lists: Vec<Vec<(Expr, Expr)>> = nodes.iter().map(|n| node_keys(n)).collect();
    let (lowest, above) = lists.split_last().context("a key node")?;
    let (mut by, mut low_by): (Vec<Expr>, Vec<Expr>) = (vec![], vec![]);
    for (raw, base) in lowest {
        if !by.contains(base) && above.iter().all(|l| l.iter().any(|(_, b)| b == base)) {
            by.push(base.clone());
            low_by.push(raw.clone());
        }
    }
    let why = if grouped { "its GROUP BYs and windows share no column of the table, so a key's rows don't come from its own rows alone" } else { "a window over all its rows, or windows that share no PARTITION BY column, look across every row" };
    ensure!(!by.is_empty(), "{why}");
    Ok(Keyed { low, by, low_by, grouped })
}

/// A stack from its top down to its table, which it returns: each node key-local (a projection, filter,
/// alias, unnest, window or GROUP BY, with no expression that reads other rows), with the key nodes
/// pushed to `nodes`, top down. A LIMIT or a DISTINCT looks across keys, and so does a join with no GROUP
/// BY over it, or under a window. Under GROUP BYs it stops at the first join, which it returns: their keys
/// are over its rows, and what is under it (a lake table's query, inlined in a run's plan: a keyed table's
/// newest rows) is the join's to read, never a key node (J8 piece 2, F4 item 1: `cuts`).
fn stacked<'a>(plan: &'a LogicalPlan, nodes: &mut Vec<&'a LogicalPlan>) -> Result<&'a LogicalPlan> {
    ensure!(!plan.expressions().iter().any(reads_other_rows), "a subquery or an outer reference reads other rows than a key's");
    match plan {
        LogicalPlan::TableScan(_) => Ok(plan),
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Unnest(_) => stacked(plan.inputs()[0], nodes),
        LogicalPlan::Window(w) => {
            nodes.push(plan);
            stacked(&w.input, nodes)
        }
        LogicalPlan::Aggregate(a) => {
            ensure!(!a.group_expr.is_empty() && !a.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_))), "it has no GROUP BY, or GROUPING SETS, ROLLUP or CUBE");
            nodes.push(plan);
            stacked(&a.input, nodes)
        }
        LogicalPlan::Limit(_) => bail!("a LIMIT looks across every key (ORDER BY … LIMIT keeps the first rows of all of them)"),
        LogicalPlan::Sort(s) if s.fetch.is_some() => bail!("a LIMIT looks across every key (ORDER BY … LIMIT keeps the first rows of all of them)"),
        LogicalPlan::Sort(_) => bail!("an ORDER BY under the view's top looks across its rows"),
        LogicalPlan::Distinct(_) => bail!("DISTINCT looks across its rows"),
        LogicalPlan::Join(_) if nodes.iter().any(|n| matches!(n, LogicalPlan::Window(_))) => {
            bail!("it reads more than one table: windows over a join are kept by key only over tables joined on every column they partition by, with no keyed table or outer join")
        }
        LogicalPlan::Join(_) if !nodes.is_empty() => Ok(plan),
        LogicalPlan::Join(_) => bail!("it reads more than one table"),
        _ => bail!("it reads its rows another way than a key's own"),
    }
}

/// The keys one key node has, each as the node writes it over its input (`raw`) and over the table
/// (`base`): a window's partition columns that every one of its functions partitions by, or a `GROUP
/// BY`'s expressions. Those that trace to the table only.
fn node_keys(n: &LogicalPlan) -> Vec<(Expr, Expr)> {
    match n {
        LogicalPlan::Window(w) => {
            let mut shared: Option<Vec<Column>> = None;
            for e in &w.window_expr {
                let cols: Vec<Column> = match e.clone().unalias_nested().data {
                    Expr::WindowFunction(f) => f.params.partition_by.iter().filter_map(|p| match p {
                        Expr::Column(c) => Some(c.clone()),
                        _ => None,
                    }).collect(),
                    _ => vec![],
                };
                shared = Some(match shared {
                    None => cols,
                    Some(s) => s.into_iter().filter(|c| cols.contains(c)).collect(),
                });
            }
            shared.unwrap_or_default().into_iter().map(Expr::Column).filter_map(|raw| to_base(&w.input, &raw).map(|base| (raw, base))).collect()
        }
        LogicalPlan::Aggregate(a) => a.group_expr.iter().map(|g| g.clone().unalias_nested().data).filter_map(|raw| to_base(&a.input, &raw).map(|base| (raw, base))).collect(),
        _ => vec![],
    }
}

/// `e`, an expression over `p`'s output, as one over the table's columns: through the nodes under `p`,
/// down to its table or to the first join (whose rows a GROUP BY over joins is keyed over, `stacked`).
/// None where a column isn't carried unchanged from there (a window's or GROUP BY's result, an
/// unnested column).
fn to_base(p: &LogicalPlan, e: &Expr) -> Option<Expr> {
    match p {
        LogicalPlan::TableScan(_) | LogicalPlan::Join(_) => Some(e.clone()),
        LogicalPlan::Filter(f) => to_base(&f.input, e),
        LogicalPlan::Projection(pr) => subst(e, p.schema(), &|j: usize| to_base(&pr.input, &pr.expr.get(j)?.clone().unalias_nested().data)),
        LogicalPlan::SubqueryAlias(s) => subst(e, p.schema(), &|j: usize| to_base(&s.input, &column_at(s.input.schema(), j))),
        LogicalPlan::Window(w) => subst(e, p.schema(), &|j: usize| if j < w.input.schema().fields().len() { to_base(&w.input, &column_at(w.input.schema(), j)) } else { None }),
        LogicalPlan::Aggregate(a) => subst(e, p.schema(), &|j: usize| to_base(&a.input, &a.group_expr.get(j)?.clone().unalias_nested().data)),
        LogicalPlan::Unnest(u) => subst(e, p.schema(), &|j: usize| {
            let d = *u.dependency_indices.get(j)?;
            let unnested = u.list_type_columns.iter().any(|(i, _)| *i == d) || u.struct_type_columns.contains(&d) || u.exec_columns.iter().any(|c| u.input.schema().index_of_column(c).ok() == Some(d));
            if unnested { None } else { to_base(&u.input, &column_at(u.input.schema(), d)) }
        }),
        _ => None,
    }
}

/// Whether what gives the keys a change touches (the lowest key node's keys, and the filters and joins under it:
/// `Keyed::low`) reads a system column that a change can't give as it was: a row taken away comes with the version and time
/// of the commit that took it, never its own (`jobs::change`), and a GROUP BY over joins reads its change without any
/// (`moved_rows`). So the change can't say which keys such a view must work out again. (`_row_id` and `_created_at` are a row's own from its first version on.)
pub(crate) fn picks_by_system_columns(plan: &LogicalPlan) -> bool {
    let unknown: &[&str] = if over_joins(plan) { &crate::text::NAMES } else { &ITS_COMMIT };
    let is = |e: &Expr| names_one(e, unknown);
    let reads = |input: &LogicalPlan, e: &Expr| reads_one(input, e, unknown);
    let Ok(k) = keyed(plan) else {
        // (windows over a join: the change gives the keys alone, `touched_in`)
        return window(plan).and_then(partitioned).is_some_and(|(by, input)| by.into_iter().any(|c| reads(input, &Expr::Column(c))));
    };
    // (what is over the lowest key node reads a key's rows as they are, worked out again)
    k.low_by.iter().any(|e| reads(&k.low, e))
        || crate::optimize::any_own_step(&k.low, &mut |p| match p {
            LogicalPlan::Filter(f) => reads(&f.input, &f.predicate),
            LogicalPlan::Unnest(u) => u.exec_columns.iter().any(|c| reads(&u.input, &Expr::Column(c.clone()))),
            LogicalPlan::Join(j) => j.on.iter().any(|(l, r)| reads(&j.left, l) || reads(&j.right, r)) || j.filter.iter().any(is),
            _ => false,
        })
}

/// What a row taken away has of the commit that took it.
const ITS_COMMIT: [&str; 2] = [VERSION, crate::text::UPDATED];

/// Does `e`, over `input`, read what a row taken away doesn't bring as it was (`picks_by_system_columns`)?
pub(crate) fn by_its_commit(input: &LogicalPlan, e: &Expr) -> bool { reads_one(input, e, &ITS_COMMIT) }

fn names_one(e: &Expr, of: &[&str]) -> bool { e.column_refs().iter().any(|c| of.contains(&c.name.as_str())) }

/// Does `e` read one of a table's columns `of`, through `input`? (Each column on its own: an unnested one beside it doesn't hide it.)
fn reads_one(input: &LogicalPlan, e: &Expr, of: &[&str]) -> bool {
    e.column_refs().into_iter().any(|c| to_base(input, &Expr::Column(c.clone())).is_some_and(|e| names_one(&e, of)))
}

/// `e` with each column of `schema` replaced by what `f` gives its place; None if one has nothing.
fn subst(e: &Expr, schema: &DFSchema, f: &dyn Fn(usize) -> Option<Expr>) -> Option<Expr> {
    let mut whole = true;
    let out = crate::optimize::expr_up(e.clone(), &mut |x| {
        if let Expr::Column(c) = &x {
            match schema.index_of_column(c).ok().and_then(|j| f(j)) {
                Some(r) => return Ok(Transformed::yes(r)),
                None => whole = false,
            }
        }
        Ok(Transformed::no(x))
    });
    let out = out.ok()?;
    whole.then_some(out.data)
}

/// Column `j` of `schema`, as an expression.
fn column_at(schema: &DFSchema, j: usize) -> Expr {
    let (q, f) = schema.qualified_field(j);
    Expr::Column(Column::new(q.cloned(), f.name()))
}

/// `plan` with its table's scan replaced by `f` of it, the nodes over it as they are.
fn cut_scan(plan: &LogicalPlan, f: &dyn Fn(&LogicalPlan) -> Result<LogicalPlan>) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::TableScan(_) => f(plan),
        _ => Ok(plan.with_new_exprs(plan.expressions(), vec![cut_scan(plan.inputs()[0], f)?])?),
    }
}

/// The first join under `p`'s single-input nodes, if there is one (the join `stacked` stops at).
fn join_under(p: &LogicalPlan) -> Option<&LogicalPlan> {
    match p {
        LogicalPlan::Join(_) => Some(p),
        _ => match p.inputs()[..] {
            [one] => join_under(one),
            _ => None,
        },
    }
}

/// Where a GROUP BY over joins is cut to the groups a run works out again (J8 piece 2, F4 item 3), worked out on the
/// view's shape (`shape`: each table an empty scan): `join`, the first join under its key nodes; `leaves`, the tables
/// under the GROUP BY (each read once), in order; `cuts`; `links` and `padded`.
struct Cuts {
    join: LogicalPlan,
    leaves: Vec<TableReference>,
    cuts: Vec<Cut>,
    /// Two tables' columns an equality of the join holds equal, each `(its leaf's place in leaves, its SQL name)`: an
    /// inner equality's, or an outer join's ON between a column of each side (a row of one side meets only the other's
    /// rows with its value), each pair of one kind, as `pairs` are kept (`meets`).
    links: Vec<[(usize, String); 2]>,
    /// Per leaf: how many joins pad it with NULLs (`nulled`).
    padded: Vec<u32>,
    /// Per leaf, its rows by the records (`held`: files and the rest), where a run's work-out filled them (`work_plan`): an
    /// uncut join is built from its side with fewer (`cut_leaves`). Empty from `cuts`: joins as written.
    rows: Vec<u64>,
}

/// Table `leaf` read at its rows whose `column` is a touched value of key `key` (`IS NOT DISTINCT FROM`).
struct Cut {
    leaf: TableReference,
    key: usize,
    column: Expr,
}

/// `Cuts` of `shape`, a GROUP BY over joins as `shape` plans it, or why there are none. Each key cuts its own table (the
/// one it is worked out of) unless a join pads that table with NULLs, whose group NULL would then hold rows without one of
/// its rows; and, when the key is a column, every table with a column equal to it through inner equalities
/// (`under_joins`): each row out holds that column equal to the key, so the table's other rows meet only other groups'
/// rows. Such a table may be on a padded side: the inner equality over it drops what cutting it pads.
fn cuts(shape: &LogicalPlan) -> Result<Cuts> {
    let k = keyed(shape)?;
    let join = join_under(&k.low).context("it reads one table")?;
    let (mut leaves, mut pairs, mut outer) = (vec![], vec![], vec![]);
    under_joins(&k.low, &mut leaves, &mut pairs, &mut outer)?;
    let mut tables: Vec<TableReference> = vec![];
    for l in &leaves {
        let LogicalPlan::TableScan(s) = l else { bail!("a join of tables") };
        ensure!(leaves.iter().filter(|o| names(o, &s.table_name)).count() == 1, "it reads {} twice: a change to it would meet itself", s.table_name);
        tables.push(s.table_name.clone());
    }
    // (an equality of two types makes no class: a key's values are of its own type, as `joined` reads them)
    let typed = |c: &Column| leaves.iter().find_map(|l| l.schema().qualified_field_from_column(c).ok()).map(|(_, f)| key_kind(f.data_type()));
    pairs.retain(|(l, r)| typed(l).is_some() && typed(l) == typed(r));
    // (links: two tables' columns held equal, inner or outer, of one kind as `pairs` are, `meets`)
    outer.retain(|(l, r)| typed(l).is_some() && typed(l) == typed(r));
    let leaf = |c: &Column| leaves.iter().position(|l| l.schema().has_column(c));
    let links = pairs.iter().chain(&outer).filter_map(|(l, r)| {
        let (a, b) = (leaf(l)?, leaf(r)?);
        (a != b).then(|| [(a, l.name.clone()), (b, r.name.clone())])
    }).collect();
    let padded = leaves.iter().map(|l| nulled(&k.low, l)).collect();
    let mut cuts = vec![];
    for (i, by) in k.by.iter().enumerate() {
        let Some(base) = on_leaf(join, by) else { continue };
        let refs = base.column_refs();
        let of: Vec<usize> = (0..leaves.len()).filter(|&t| refs.iter().any(|c| leaves[t].schema().has_column(c))).collect();
        // (a key of no table, or worked out of two, cuts none; nor one of a table a join pads with NULLs)
        let &[t] = of.as_slice() else { continue };
        if nulled(&k.low, leaves[t]) > 0 {
            continue;
        }
        cuts.push(Cut { leaf: tables[t].clone(), key: i, column: base.clone() });
        let Expr::Column(root) = base else { continue };
        for c in class_of(root, &pairs).into_iter().skip(1) {
            if let Some(t) = leaves.iter().position(|l| l.schema().has_column(&c)) {
                cuts.push(Cut { leaf: tables[t].clone(), key: i, column: Expr::Column(c) });
            }
        }
    }
    ensure!(!cuts.is_empty(), "none of its tables can be cut to the groups a change touches: each key is worked out of two tables, or of one a join pads with NULLs");
    Ok(Cuts { join: join.clone(), leaves: tables, cuts, links, padded, rows: vec![] })
}

/// View `v`'s `Cuts` (a GROUP BY over joins kept by key), worked out on its shape as of `now` (`shape`, from the text
/// `work_plan` plans, `sys::planned`), and the name of each of their tables (`Cuts::leaves`' order) among those it
/// follows (`follows`). Planned in `scope`, the run's.
async fn joined_cuts(lake: &Lake, v: &View, now: u64, scope: &crate::rights::Scope) -> Result<(Cuts, Vec<String>)> {
    let sql = crate::sys::planned(&v.sql)?;
    let shape = shape(lake, &sql, &v.source, Some(now), scope).await?.context("a GROUP BY over joins reads only this lake's tables")?;
    note_reads(lake, v, Some(&shape), scope).await;
    let c = cuts(&shape)?;
    let names = names_in(&c, &follows(v))?;
    Ok((c, names))
}

/// The names of `c`'s tables (`Cuts::leaves`' order) among `tables`, those its view follows.
fn names_in(c: &Cuts, tables: &[String]) -> Result<Vec<String>> {
    c.leaves.iter().map(|t| named(t, tables).cloned().with_context(|| format!("it reads {t}, which it doesn't follow"))).collect()
}

/// `Cuts::rows` of the tables `names`: their rows by the records as of `at`.
async fn rows_held(lake: &Lake, names: &[String], at: u64) -> Result<Vec<u64>> {
    Ok(held(lake, &names.iter().map(String::as_str).collect::<Vec<_>>(), at).await?.iter().map(|h| h.filed + h.rest).collect())
}

/// What of table `j` of `c` may meet a change to table `i` (J8 piece 2), whose spans are `spans` (`Spans`): each column
/// of `j` an equality of the join holds equal to one of `i` (`Cuts::links`), kept to that column's span in the change. A
/// row of `j` outside meets no changed row: no row the change gives or takes away holds it (an outer join's padded rows
/// only gain from its absence: `rules_of_change::join_delta`).
fn meets(c: &Cuts, i: usize, j: usize, spans: &Spans) -> Vec<Near> {
    c.links.iter().filter_map(|[a, b]| match (a.0, b.0) {
        (x, y) if x == i && y == j => Some((&a.1, &b.1)),
        (x, y) if x == j && y == i => Some((&b.1, &a.1)),
        _ => None,
    }).filter_map(|(on_i, on_j)| {
        let (lo, hi) = spans.get(on_i)?;
        Some(Near { column: on_j.clone(), lo, hi })
    }).collect()
}

/// Of what `held` says table `t` holds, the rows a read of it kept to `near` reads, from the records: those of the files
/// whose bounds meet it (`manifest::lists_kept`, then `manifest::may_match`, as a scan keeps them; a sealed manifest kept
/// counts whole), and the rest (`Held::rest`), which no bound rules out. A keyed table's every row, its past too: its
/// files merge by key. A near on a column `t` hasn't, or whose values won't cast to its type, says nothing.
pub(crate) async fn overlapping(lake: &Lake, t: &str, held: &Held, near: &[Near]) -> Result<u64> {
    let all = held.filed + held.rest;
    if held.keyed {
        return Ok(all + held.past);
    }
    if near.is_empty() {
        return Ok(all);
    }
    let meta = lake.cat.meta(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
    let facts = crate::query::facts(lake, &meta, false).await?;
    let filters: Vec<Expr> = near.iter().filter_map(|n| {
        let stored = meta.stored(&n.column)?;
        kept_within(ident(stored), facts.schema.field_with_name(stored).ok()?, &n.lo, &n.hi)
    }).collect();
    if filters.is_empty() {
        return Ok(all);
    }
    let lists = crate::manifest::lists_kept(&facts.manifests, &filters, &facts.schema);
    let listed_out: u64 = facts.manifests.iter().zip(lists).filter(|(_, k)| !k).map(|(m, _)| m.rows).sum();
    let files: Vec<_> = meta.files.iter().collect();
    let kept = crate::manifest::may_match(&meta, &files, &filters, &facts.schema);
    let filed_out: u64 = meta.files.iter().zip(kept).filter(|(_, k)| !k).map(|(f, _)| f.rows).sum();
    Ok(all.saturating_sub(listed_out + filed_out))
}

/// What a run of a GROUP BY over joins from its change reads besides the change (J8 piece 2, F5), from the records:
/// - `others`: for each table whose change has a row, its step: each other table at the rows that may meet it (`meets`);
///   where `d` joins pad the table (`Cuts::padded`), `5^d` times that and `5^d - 1` times the table whole
///   (`rules_of_change::join_delta` reads, at each such join, what is under it up to three times, and the table's side as
///   it was and as it is);
/// - `at_keys`: each table as the work-out reads it (`work_plan`, `semi_at`): at a span of each column a key cuts it by,
///   where every changed table holds a column of that key's class with a span (each step's keys of it are that column's
///   values, so the touched keys' range lies within the widest); every other table whole.
/// `names`, `held` and `spans` (each table's change, `Spans`: None where it put no row in or out) are in `c.leaves`'
/// order. With no change, (0, 0): its steps touch no key. Sums saturate. Each count only grows as a span widens or goes
/// None (`overlapping`), so spans that hold the change's rows' (`of_records`) count at least what those do.
async fn joined_reads(lake: &Lake, c: &Cuts, names: &[String], held: &[Held], spans: &[Option<Spans>]) -> Result<(u64, u64)> {
    let changed: Vec<(usize, &Spans)> = spans.iter().enumerate().filter_map(|(i, s)| Some((i, s.as_ref()?))).collect();
    if changed.is_empty() {
        return Ok((0, 0));
    }
    let mut others = 0_u64;
    for &(i, change) in &changed {
        let m = 5_u64.saturating_pow(c.padded[i]);
        if m > 1 {
            others = others.saturating_add((m - 1).saturating_mul(overlapping(lake, &names[i], &held[i], &[]).await?));
        }
        for j in (0..names.len()).filter(|&j| j != i) {
            others = others.saturating_add(m.saturating_mul(overlapping(lake, &names[j], &held[j], &meets(c, i, j, change)).await?));
        }
    }
    let mut at_keys = 0_u64;
    for (l, name) in names.iter().enumerate() {
        let mut near = vec![];
        for cut in c.cuts.iter().filter(|x| x.leaf == c.leaves[l]) {
            let Expr::Column(on) = &cut.column else { continue }; // (`semi_at` keeps only a column to a range)
            let class: Vec<(usize, &str)> = c.cuts.iter().filter(|x| x.key == cut.key).filter_map(|x| match &x.column {
                Expr::Column(col) => Some((c.leaves.iter().position(|t| *t == x.leaf)?, col.name.as_str())),
                _ => None,
            }).collect();
            let of = changed.iter().map(|&(i, change)| widest(class.iter().filter(|(t, _)| *t == i).map(|(_, col)| change.get(col))));
            if let Some((lo, hi)) = widest(of) {
                near.push(Near { column: on.name.clone(), lo, hi });
            }
        }
        at_keys = at_keys.saturating_add(overlapping(lake, name, &held[l], &near).await?);
    }
    Ok((others, at_keys))
}

/// The tables under `p` (a GROUP BY's input over joins, in `shape`'s plan: each a scan), in order, to `leaves`; and to
/// `pairs`, the columns its inner equalities hold equal, each as its table's (`on_leaf`): `a = b` of two columns in an
/// inner join's `on` (unless it matches NULL to NULL) or filter, or in a filter. Never an outer join's ON (a row that
/// fails it comes out padded) nor `IS NOT DISTINCT FROM` (NULL equals NULL); an outer join's ON goes to `outer`, the
/// columns it holds equal, a column of each side, where its sides meet (`Cuts::links`). Each node is a plain join's
/// (`rules_of_change::plain_join_node`).
pub(crate) fn under_joins<'a>(p: &'a LogicalPlan, leaves: &mut Vec<&'a LogicalPlan>, pairs: &mut Vec<(Column, Column)>, outer: &mut Vec<(Column, Column)>) -> Result<()> {
    ensure!(crate::rules_of_change::plain_join_node(p, None), "under its join it works rows out (a GROUP BY, a window, a DISTINCT, a UNION, a subquery): only a plain join's tables are cut to a key's rows");
    match p {
        LogicalPlan::TableScan(_) => leaves.push(p),
        LogicalPlan::Filter(f) => equal_pairs(&f.predicate, &f.input, pairs),
        LogicalPlan::Join(j) if j.join_type == JoinType::Inner => {
            if j.null_equality == datafusion::common::NullEquality::NullEqualsNothing {
                for (l, r) in &j.on {
                    if let (Some(Expr::Column(l)), Some(Expr::Column(r))) = (on_leaf(&j.left, l), on_leaf(&j.right, r)) {
                        pairs.push((l, r));
                    }
                }
            }
            if let Some(f) = &j.filter {
                equal_pairs(f, p, pairs);
            }
        }
        LogicalPlan::Join(j) if matches!(j.join_type, JoinType::Left | JoinType::Right | JoinType::Full) => {
            // (an outer join's ON makes no class (a row that fails it comes out padded), but its sides meet only on it:
            // an equality of a column of each side; one of two columns of one side holds for no padded row)
            if j.null_equality == datafusion::common::NullEquality::NullEqualsNothing {
                for (l, r) in &j.on {
                    if let (Some(Expr::Column(l)), Some(Expr::Column(r))) = (on_leaf(&j.left, l), on_leaf(&j.right, r)) {
                        outer.push((l, r));
                    }
                }
            }
            let n = j.left.schema().fields().len();
            let left = |e: &Expr| Some(p.schema().index_of_column(e.try_as_col()?).ok()? < n);
            for c in j.filter.iter().flat_map(datafusion::logical_expr::utils::split_conjunction) {
                if let Expr::BinaryExpr(b) = c {
                    if b.op == Operator::Eq && left(b.left.as_ref()).zip(left(b.right.as_ref())).is_some_and(|(x, y)| x != y) {
                        equal_pairs(c, p, outer);
                    }
                }
            }
        }
        _ => {}
    }
    for input in p.inputs() {
        under_joins(input, leaves, pairs, outer)?;
    }
    Ok(())
}

/// To `pairs`, the `a = b` of two columns among `e`'s conjuncts (over `over`'s rows), each column as its table's.
fn equal_pairs(e: &Expr, over: &LogicalPlan, pairs: &mut Vec<(Column, Column)>) {
    for c in datafusion::logical_expr::utils::split_conjunction(e) {
        if let Expr::BinaryExpr(b) = c {
            if b.op == Operator::Eq {
                if let (Some(Expr::Column(l)), Some(Expr::Column(r))) = (on_leaf(over, &b.left), on_leaf(over, &b.right)) {
                    pairs.push((l, r));
                }
            }
        }
    }
}

/// `e`, an expression over `p`'s rows (under a GROUP BY over joins), as one over its tables' columns: through
/// projections, filters, aliases and joins (each column to its side's). None where a column isn't carried unchanged.
fn on_leaf(p: &LogicalPlan, e: &Expr) -> Option<Expr> {
    match p {
        LogicalPlan::TableScan(_) => Some(e.clone()),
        LogicalPlan::Filter(f) => on_leaf(&f.input, e),
        LogicalPlan::Projection(pr) => subst(e, p.schema(), &|j: usize| on_leaf(&pr.input, &pr.expr.get(j)?.clone().unalias_nested().data)),
        LogicalPlan::SubqueryAlias(s) => subst(e, p.schema(), &|j: usize| on_leaf(&s.input, &column_at(s.input.schema(), j))),
        LogicalPlan::Join(j) => {
            let n = j.left.schema().fields().len();
            subst(e, p.schema(), &|i: usize| match i < n {
                true => on_leaf(&j.left, &column_at(j.left.schema(), i)),
                false => on_leaf(&j.right, &column_at(j.right.schema(), i - n)),
            })
        }
        _ => None,
    }
}

/// How many joins under `p` pad `leaf`, a node of `p`, with NULLs: each where `leaf` is on a side that comes out padded (a
/// LEFT JOIN's right, a RIGHT JOIN's left, either side of a FULL JOIN: `rules_of_change::null_side`'s rule). By the node,
/// not its name: an alias may name another table.
pub(crate) fn nulled(p: &LogicalPlan, leaf: &LogicalPlan) -> u32 {
    let holds = |side: &LogicalPlan| crate::optimize::any_own_step(side, &mut |n| std::ptr::eq(n, leaf));
    let here = match p {
        LogicalPlan::Join(j) => match j.join_type {
            JoinType::Left => holds(j.right.as_ref()),
            JoinType::Right => holds(j.left.as_ref()),
            JoinType::Full => holds(j.left.as_ref()) || holds(j.right.as_ref()),
            _ => false,
        },
        _ => false,
    };
    u32::from(here) + p.inputs().into_iter().map(|i| nulled(i, leaf)).sum::<u32>()
}

/// Is `p` table `of`'s own read: the lowest node that names it (`names`), its scan or the alias of the view `query::named`
/// reads it through?
pub(crate) fn lowest(p: &LogicalPlan, of: &TableReference) -> bool {
    names(p, of) && !p.inputs().iter().any(|i| crate::optimize::any_own_step(i, &mut |x| names(x, of)))
}

/// `plan` with its read of table `of` replaced by `f` of it, the nodes over it as they are: the lowest node that names the
/// table (`names`), its scan or, where its columns were renamed, dropped, moved or relabeled, the alias of the view
/// `query::named` reads it through, whose columns are SQL's (the scan under it holds the stored ones). What takes its
/// place in SQL's columns (a change's rows, `in_place_of`) takes the alias's.
fn cut_read(plan: &LogicalPlan, of: &TableReference, f: &dyn Fn(&LogicalPlan) -> Result<LogicalPlan>) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::TableScan(_) => f(plan),
        _ if lowest(plan, of) => f(plan),
        _ => {
            // (a join's other side stays as it is)
            let reads = |i: &LogicalPlan| crate::optimize::any_own_step(i, &mut |x| names(x, of));
            let inputs = plan.inputs().into_iter().map(|i| if reads(i) { cut_read(i, of, f) } else { Ok(i.clone()) }).collect::<Result<Vec<_>>>()?;
            Ok(plan.with_new_exprs(plan.expressions(), inputs)?)
        }
    }
}

/// The columns of a projection over `agg` that are its `GROUP BY` expressions, in their order, if
/// every one is.
pub(crate) fn selected(plan: &LogicalPlan, agg: &Aggregate) -> Option<Vec<String>> {
    let LogicalPlan::Projection(p) = plan else { return None };
    let mut keys = vec![None; agg.group_expr.len()];
    for (e, f) in p.expr.iter().zip(plan.schema().fields()) {
        if let Expr::Column(c) = e.clone().unalias_nested().data {
            match agg.schema.index_of_column(&c) {
                Ok(i) if i < keys.len() && keys[i].is_none() => keys[i] = Some(f.name().clone()),
                _ => {}
            }
        }
    }
    keys.into_iter().collect()
}

/// A full run's keys: the query's own `GROUP BY` columns under its `ORDER BY` and `LIMIT`, when it
/// selects them all (so a group whose answer changed keeps its row's id), else none.
fn group_keys(plan: &LogicalPlan) -> Vec<String> {
    match plan {
        LogicalPlan::Sort(_) | LogicalPlan::Limit(_) => group_keys(plan.inputs()[0]),
        _ => aggregate(plan).filter(|a| !a.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_)))).and_then(|a| selected(plan, a)).unwrap_or_default(),
    }
}

/// The query's own `GROUP BY`, under its projection and `HAVING`.
pub(crate) fn aggregate(plan: &LogicalPlan) -> Option<&Aggregate> {
    match plan {
        LogicalPlan::Aggregate(a) => Some(a),
        LogicalPlan::Projection(p) => aggregate(&p.input),
        LogicalPlan::Filter(f) => aggregate(&f.input),
        _ => None,
    }
}

/// The first function in `plan` whose answer may change with nothing else changing (`now()`,
/// `random()`, a Python function not declared IMMUTABLE).
fn changing(plan: &LogicalPlan) -> Option<String> {
    first_changing(plan, &|_| false)
}

/// The first function in `plan` whose answer may change with nothing else changing (`changing`), in what decides which rows
/// are in and what they count: every node's expressions but those of the projections it gives its rows through, above any
/// node that decides (`now() AS seen` stamps a row as it arrives). A projection below a filter, a join or a GROUP BY may
/// decide (`SELECT … FROM (SELECT ts > now() - INTERVAL '1 day' AS fresh …) WHERE fresh`: 12-10 audit L2).
pub(crate) fn deciding(plan: &LogicalPlan) -> Option<String> {
    let (mut given, mut at) = (vec![], plan);
    loop {
        match at {
            LogicalPlan::Projection(p) => {
                given.push(at as *const LogicalPlan);
                at = &p.input;
            }
            LogicalPlan::SubqueryAlias(s) => at = &s.input,
            _ => break,
        }
    }
    first_changing(plan, &|n| given.contains(&(n as *const LogicalPlan)))
}

/// The walk `changing` and `deciding` share: the expressions of each node `skip` doesn't pass over.
fn first_changing(plan: &LogicalPlan, skip: &dyn Fn(&LogicalPlan) -> bool) -> Option<String> {
    let mut found = None;
    let _ = crate::optimize::steps_seen(plan, &mut |node| {
        if skip(node) {
            return Ok(TreeNodeRecursion::Continue);
        }
        for e in node.expressions() {
            let _ = crate::optimize::expr_seen(&e, &mut |x| {
                if let Expr::ScalarFunction(f) = x {
                    if f.func.signature().volatility != Volatility::Immutable {
                        found = Some(f.func.name().to_string());
                        return Ok(TreeNodeRecursion::Stop);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(if found.is_some() { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    found
}

/// Does `e` call no function that may answer otherwise with nothing else changing (`changing`'s kind: `now()`, `random()`)?
fn steady(e: &Expr) -> bool {
    !crate::optimize::any_in(e, &mut |x| matches!(x, Expr::ScalarFunction(f) if f.func.signature().volatility != Volatility::Immutable))
}

/// Does bound `e` only rise as time passes, its only time `now()` or `current_date` (`ages_out` folds it at a run's
/// start, before the run's own now())? The time, a cast of it to a time type, `date_trunc` of it, or it plus or minus
/// what is fixed (no column, no function but an immutable one). Anything else (a CASE, `current_time`, `date_part`, a
/// stable function that reads anything but the time) is not.
fn rising(e: &Expr) -> bool {
    let fixed = |x: &Expr| steady(x) && !x.any_column_refs();
    match e {
        Expr::ScalarFunction(f) => match f.func.name() {
            "now" | "current_date" => true,
            "date_trunc" => matches!(&f.args[..], [unit, t] if fixed(unit) && rising(t)),
            _ => false,
        },
        Expr::Cast(c) => matches!(c.field.data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) && rising(&c.expr),
        Expr::BinaryExpr(b) => match b.op {
            Operator::Plus => rising(&b.left) && fixed(&b.right) || fixed(&b.left) && rising(&b.right),
            Operator::Minus => rising(&b.left) && fixed(&b.right),
            _ => false,
        },
        _ => false,
    }
}

/// Is conjunct `c` of a filter over `input` a time bound (`time_bounds`): `col < e` (`<=`, `>`, `>=`, either way round) or
/// `col BETWEEN e1 AND e2`, `col` a column of a time type of `source`'s own read (`lowest`, under the filter through
/// filters and aliases alone, so it holds the table's values under its names) and each `e` `rising`? Its bounds go to
/// `out` (a BETWEEN gives two).
fn bound_of(c: &Expr, input: &LogicalPlan, source: &TableReference, out: &mut Vec<(String, Expr)>) -> bool {
    let (col, es): (&Column, Vec<&Expr>) = match c {
        Expr::BinaryExpr(b) if matches!(b.op, Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) => match (b.left.as_ref(), b.right.as_ref()) {
            (Expr::Column(col), e) | (e, Expr::Column(col)) => (col, vec![e]),
            _ => return false,
        },
        Expr::Between(b) if !b.negated => match b.expr.as_ref() {
            Expr::Column(col) => (col, vec![b.low.as_ref(), b.high.as_ref()]),
            _ => return false,
        },
        _ => return false,
    };
    let time = input.schema().qualified_field_from_column(col).is_ok_and(|(_, f)| matches!(f.data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64));
    let mut under = input;
    while !lowest(under, source) {
        match under {
            LogicalPlan::Filter(f) => under = &f.input,
            LogicalPlan::SubqueryAlias(a) => under = &a.input,
            _ => return false,
        }
    }
    if !time || !es.iter().all(|e| rising(e)) {
        return false;
    }
    out.extend(es.into_iter().map(|e| (col.name.clone(), e.clone())));
    true
}

/// The bounds a view's answer turns on as time passes, when that is all it turns on (12-10 audit M5): each time bound of
/// its filters (`bound_of`), as (its column's name, the bound). None where `plan` (its subqueries too) holds a function
/// that isn't immutable anywhere else, an extension node, or no time bound.
fn time_bounds(plan: &LogicalPlan, source: &TableReference) -> Option<Vec<(String, Expr)>> {
    let (mut bounds, mut whole) = (vec![], true);
    let _ = crate::optimize::steps_seen(plan, &mut |node| {
        whole = match node {
            LogicalPlan::Extension(_) => false,
            LogicalPlan::Filter(f) => datafusion::logical_expr::utils::split_conjunction(&f.predicate).into_iter().all(|c| steady(c) || bound_of(c, &f.input, source, &mut bounds)),
            _ => node.expressions().iter().all(steady),
        };
        Ok(if whole { TreeNodeRecursion::Continue } else { TreeNodeRecursion::Stop })
    });
    (whole && !bounds.is_empty()).then_some(bounds)
}

/// Bound `e` (no column) as a query that began at `ms` (wall ms) folds it, in a session of `options`: a non-null value of
/// a time type, else None.
fn bound_at(e: &Expr, ms: u64, options: &Arc<datafusion::config::ConfigOptions>) -> Option<ScalarValue> {
    use datafusion::logical_expr::simplify::SimplifyContext;
    use datafusion::optimizer::simplify_expressions::ExprSimplifier;
    let start = chrono::DateTime::from_timestamp_millis(i64::try_from(ms).ok()?)?;
    let context = SimplifyContext::builder().with_config_options(Arc::clone(options)).with_query_execution_start_time(Some(start)).build();
    match ExprSimplifier::new(context).simplify(e.clone()).ok()? {
        Expr::Literal(v, _) if !v.is_null() && matches!(v.data_type(), DataType::Timestamp(..) | DataType::Date32 | DataType::Date64) => Some(v),
        _ => None,
    }
}

/// Whether view `v`'s answer may have moved between its run whose `now()` read `ran_ms` (its session's start, `worked_out_at`)
/// and `now_ms` (wall ms) with nothing it reads written since (12-10 audit M5): false (skip) only where its query reads its
/// source alone, a plain table of this lake, in UTC, and turns on time only through `time_bounds`, its source's log holds no
/// row past its files' mark, and for each bound no file whose bounds meet the span from the bound then to the bound now
/// holds a row. `upto`: the commit the run is as of. True (run) at every doubt. (`now_ms` is Pondra's clock, never behind
/// the machine's that a run's `now()` reads: at worst a wider span, so a run, 12-12 audit L9.)
pub(crate) async fn ages_out(lake: &Lake, v: &View, upto: u64, ran_ms: u64, now_ms: u64) -> Result<bool> {
    let alone = read_through(lake, &v.sql).await?.is_some_and(|r| !r.unread && !r.views && matches!(&r.objects[..], [(None, t)] if *t == v.source));
    let plain = lake.cat.meta(&table_key(&v.source)).await?.is_some_and(|m| unfollow(&m).is_none());
    if now_ms <= ran_ms || !alone || !plain {
        return Ok(true); // (a clock that stepped back; another table, a file, a stored view; rows worked out as it is read)
    }
    let ctx = run_session(lake, v, upto).await?;
    let plan = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.into_unoptimized_plan(); // (the plan its whole run runs)
    let options = Arc::new(datafusion::config::ConfigOptions::clone(ctx.state_ref().read().config_options()));
    if !crate::zones::is_utc(options.execution.time_zone.as_deref()) {
        return Ok(true); // (a zone's wall clock reads a plain TIMESTAMP otherwise than its files' bounds hold it)
    }
    let Some(bounds) = time_bounds(&plan, &table_ref(&v.source)) else { return Ok(true) };
    let held = held(lake, &[v.source.as_str()], upto).await?[0];
    if held.logged > 0 {
        return Ok(true); // (log rows: no bound rules them out)
    }
    let filed = Held { rest: 0, ..held }; // (its files alone: `{t}$deleted`'s rows only take rows out of a read)
    for (column, e) in &bounds {
        let (Some(a), Some(b)) = (bound_at(e, ran_ms, &options), bound_at(e, now_ms, &options)) else { return Ok(true) };
        let Some(order) = a.partial_cmp(&b) else { return Ok(true) };
        let (lo, hi) = if order.is_le() { (a, b) } else { (b, a) };
        if overlapping(lake, &v.source, &filed, &[Near { column: column.clone(), lo, hi }]).await? > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Why a view can't follow its source's rows as they come, or by key: the table is a GROUP BY view's table, keyed, or a
/// history view's (`create`'s refusals, and `matches::create`'s).
#[derive(Clone, Copy)]
pub enum Unfollow {
    Keyed,
    Partial,
    History,
}

/// The reason a view can't follow `src`, in the order the refusals check them; None when it can.
pub fn unfollow(src: &TableMeta) -> Option<Unfollow> {
    if !src.merge.is_empty() || src.finish.is_some() {
        Some(Unfollow::Partial) // (a GROUP BY view's table is keyed by its groups: named for what it is)
    } else if !src.key.is_empty() {
        Some(Unfollow::Keyed)
    } else if src.history.is_some() {
        Some(Unfollow::History)
    } else {
        None
    }
}

impl Unfollow {
    /// What the table is, as the refusal names it; the view's own words follow it.
    pub fn said(self, source: &str) -> String {
        match self {
            Unfollow::Keyed => format!("{source} is keyed: a new row replaces its key's row, which says nothing of the group that row was in"),
            Unfollow::Partial => format!("{source} is a GROUP BY view, whose table keeps partial rows"),
            Unfollow::History => format!("{source} is a history view, whose __start_at and __end_at are worked out as it is read"),
        }
    }
}

/// A view's columns as its plan runs them, and the SQL types its query keeps (`query_types`). None of the columns may be a
/// system column's name: the view's own table has those.
pub(crate) async fn table_columns(lake: &Lake, sql: &str, ctx: &datafusion::prelude::SessionContext, plan: &LogicalPlan, scope: &crate::rights::Scope) -> Result<(Vec<(String, String)>, std::collections::BTreeMap<String, String>)> {
    let run = crate::query::run_schema(ctx, plan)?;
    let columns: Vec<(String, String)> = run.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
    if let Some((c, _)) = columns.iter().find(|(c, _)| crate::text::NAMES.contains(&c.as_str())) {
        bail!("{c} is a system column of the view's own table: name it something else ({c} AS source{c})");
    }
    let names: Vec<String> = columns.iter().map(|(c, _)| c.clone()).collect();
    let sql_types = crate::write::query_types(lake, sql, &names, run.fields(), scope).await;
    Ok((columns, sql_types))
}

/// Make view `name` run again by key or whole (leader only): its table gets the query's columns,
/// and its first run works every group out (`ddl::settle` waits for it). `why`: what `pondra.flows.reason` says.
#[allow(clippy::too_many_arguments)]
pub async fn create(lake: &Lake, name: &str, sql: &str, source: &str, src: &TableMeta, upstream: Option<&View>, plan: &LogicalPlan, how: Rule, why: String, nodes: Vec<String>, lag_secs: Option<u64>, mut moves: Moves, from: Vec<String>, written: Option<String>, newest: Option<Newest>, versions: Option<crate::versions::Versions>, defined: Option<String>, scope: &crate::rights::Scope) -> Result<()> {
    for a in moves.after.iter_mut() {
        *a = crate::ddl::local(lake, a).ok_or_else(|| coded("0A000", format!("AFTER {a}: not this lake's: name one of its own")))?;
        if lake.cat.get::<crate::runs::Task>(&crate::runs::task_key(a)).await?.is_none() {
            return Err(coded("42704", format!("AFTER {a}: no task {a} (CREATE TASK {a} SCHEDULE … AS …)")));
        }
    }
    if !moves.after.is_empty() {
        let all: HashMap<String, crate::runs::Task> = crate::runs::tasks(lake).await?.iter().cloned().collect();
        crate::runs::one_start(&all, &moves.after)?;
    }
    if !moves.is_empty() {
        crate::format::require(lake, crate::format::MOVES, "a view that moves at a schedule's ticks or after tasks (SCHEDULE, AFTER)").await.map_err(|e| coded("0A000", format!("{e:#}")))?;
    }
    if newest.is_some() || versions.is_some() {
        crate::format::require(lake, crate::format::KEYED, "a materialized view kept by key (PRIMARY KEY …), or its versions (scd = 0 or 2)").await.map_err(|e| coded("0A000", format!("{e:#}")))?;
    }
    let (keys, joins, full, reason) = match how {
        Rule::ByKey => {
            // (guards: `rules_of_change::fits_by_key` picks ByKey only where none of these holds)
            let keys = keys(plan).map_err(|e| anyhow::anyhow!("{name} can't be kept by key: {e:#}"))?;
            if let Some(u) = unfollow(src) {
                return Err(coded("0A000", match u {
                    Unfollow::Keyed => format!("{}, so a view of it can't be kept by key", u.said(source)),
                    Unfollow::Partial => format!("{}: make {name} from {source}'s own source", u.said(source)),
                    Unfollow::History => format!("{}, so a view of it can't be kept by key", u.said(source)),
                }));
            }
            if upstream.is_some_and(|u| u.sessions.is_some() && u.rerun.is_none()) {
                return Err(coded("0A000", format!("{source} cuts sessions as they close: make {name} from {source}'s own source")));
            }
            let joins = joins(lake, plan, sql, source, scope).await.map_err(|e| anyhow::anyhow!("{name} can't be kept by key: {e:#}"))?;
            if over_joins(plan) {
                // (a node from before runs its ticks as windows over a join, and refuses each: J8 piece 2)
                crate::format::require(lake, crate::format::JOINED_KEYS, "a GROUP BY over joins kept by key at its ticks (SCHEDULE, AFTER)").await.map_err(|e| coded("0A000", format!("{e:#}")))?;
            }
            (keys, joins, None, why)
        }
        Rule::Whole => {
            let (reads, timed) = moving_reads(lake, sql, source, scope).await?;
            let timed = timed || changing(plan).is_some() || expires(lake, &reads).await?;
            (group_keys(plan), vec![], Some(Full { reads, timed }), why)
        }
        Rule::OnChange | Rule::AddsUp | Rule::Join | Rule::Top => bail!(coded("55000", format!("{name} is kept from each change: it isn't run again"))),
    };
    crate::format::require(lake, 2, "a materialized view that runs its query again (median, count(DISTINCT …), ORDER BY … LIMIT, …)").await?;
    let ctx = crate::query::session_for(lake, sql, "", None, scope).await?; // (the table's columns are the types the query runs with)
    let (mut columns, sql_types) = table_columns(lake, sql, &ctx, plan, scope).await?;
    columns.extend(versions.iter().flat_map(|v| v.columns())); // (a version's times, M10b)
    let meta = { let mut entry = TableMeta::made(crate::store::Made { columns, sql_types, ..Default::default() }); entry.publish = default_publish(); entry.ids = true; entry.starts_at(lake.visible(), crate::log::now_ms()); entry };
    let top = Some(fitting(plan, full.is_some(), &keys, &joins).is_some());
    // (the way is always chosen now, M17: a view asked for by key or whole before keeps its own `asked`)
    let mut r = Rerun { id: uuid::Uuid::new_v4().to_string(), keys, full, reason, asked: false, lag_secs, moves, suspended: false, joins, newest, versions, top, counted: None, renamed: None };
    r.counted = Some(r.counts(plan).is_some());
    let id = crate::views::new_id(lake, &r.id).await?;
    let view = View { object_id: Default::default(), source: source.into(), sql: sql.into(), emit: None, sessions: None, ids: false, join: None, fill: None, expect: vec![], once: None, written, rerun: Some(r), matches: None, from, authored: None, looks_up: vec![], defined, id, how: nodes };
    lake.cat.commit(vec![(table_key(name), json(&meta)), (crate::views::view_key(name), json(&view))], &[]).await
}

/// The tables of this lake a view kept by key joins, its source among them, each one whose changes it can follow by key;
/// or why not. Under its windows, on their keys; or under its GROUP BYs (J8 piece 2, `over_joins`): every table its
/// shape reads (`shape`, planned in `scope`; `cuts`: each read once, one at least cut to a key's rows), a keyed one
/// too, unless it keeps no past to be read as it was at a run's last commit (a ttl, an order: F1 item 7). A stored
/// view among them is refused: it is planned as its session opens, so a step's change of its tables never reaches it.
/// None when it joins none, or reads one table (a keyed table's newest rows are a join of its own).
pub async fn joins(lake: &Lake, plan: &LogicalPlan, sql: &str, source: &str, scope: &crate::rights::Scope) -> Result<Vec<String>> {
    let windows = joined_windows(plan);
    if windows.is_none() && !over_joins(plan) {
        return Ok(vec![]);
    }
    let (here, elsewhere) = reads(lake, sql, source).await?;
    let (tables, why): (Vec<Option<TableReference>>, &'static str) = match &windows {
        Some(tables) => (tables.iter().map(|(t, _)| scanned(t).cloned()).collect(), "its windows join a view or another lake's table"),
        None => {
            ensure!(!elsewhere && !read_through(lake, sql).await?.is_some_and(|w| w.views), "it joins a stored view, another lake's table, a file or a system table");
            let shape = shape(lake, &crate::sys::planned(sql)?, source, None, scope).await?.context("it joins a table this lake doesn't have")?;
            if join_under(&keyed(&shape)?.low).is_none() {
                return Ok(vec![]); // (one keyed table: its newest rows are a join of the run's plan alone)
            }
            (cuts(&shape)?.leaves.into_iter().map(Some).collect(), "it joins a table this lake doesn't have")
        }
    };
    let mut joins: Vec<String> = vec![];
    for t in &tables {
        let name = t.as_ref().and_then(|t| named(t, &here)).filter(|_| !elsewhere).context(why)?;
        if joins.contains(name) {
            continue;
        }
        if name == source {
            joins.push(name.clone()); // (checked as the source)
            continue;
        }
        let meta: TableMeta = lake.cat.get(&table_key(name)).await?.with_context(|| format!("no table {name}"))?;
        let view = lake.cat.get::<View>(&crate::views::view_key(name)).await?;
        ensure!(meta.key.is_empty() || windows.is_none(), "{name} is keyed: a new row replaces its key's row, which says nothing of the key that row joined");
        ensure!(meta.key.is_empty() || (meta.ttl.is_none() && meta.order.is_none()), "{name} is keyed with a ttl or an order: it keeps no past to be read as it was at a run's last commit");
        ensure!(meta.merge.is_empty() && meta.finish.is_none() && meta.history.is_none(), "{name} keeps partial rows, or is a history view");
        ensure!(view.is_none_or(|u| u.sessions.is_none() || u.rerun.is_some()), "{name} cuts sessions as they close");
        joins.push(name.clone());
    }
    Ok(joins)
}

/// The tables of this lake a view's query reads (through stored views too), and whether it reads
/// anything else (another lake's table, a file, a system table). From the statement's names, not
/// its plan, where a keyed table is a query of its own.
pub(crate) async fn reads(lake: &Lake, sql: &str, source: &str) -> Result<(Vec<String>, bool)> { of_here(lake, read_through(lake, sql).await?, source).await }

/// `reads`, without the tables of this lake that the query reads as they were at a moment gone by (`t AT (VERSION => 3)`): no
/// commit changes that, and no time does, so a view run whole doesn't run again for it (12-22 audit L10).
pub(crate) async fn moving_reads(lake: &Lake, sql: &str, source: &str, scope: &crate::rights::Scope) -> Result<(Vec<String>, bool)> { of_here(lake, walk(lake, sql, Some(scope)).await?, source).await }

/// Whether `local` is a table of this lake whose commits are its own (not a stored view, nor one another catalog keeps).
async fn own_table(lake: &Lake, local: &str) -> Result<bool> { Ok(lake.cat.get::<TableMeta>(&table_key(local)).await?.is_some_and(|m| m.kept_by().is_none())) }

/// Whether one of `tables` has a TTL: its rows go as time passes, with no commit.
async fn expires(lake: &Lake, tables: &[String]) -> Result<bool> {
    for t in tables {
        if lake.cat.meta(&table_key(t)).await?.is_some_and(|m| m.ttl.is_some()) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `a` gives the same rows whatever comes: tables of this lake, at a moment gone by.
async fn stands_still(lake: &Lake, a: &crate::views::Apart, scope: &crate::rights::Scope) -> Result<bool> {
    for t in &a.tables {
        match crate::ddl::resolve(lake, t).await {
            Ok((None, local)) if own_table(lake, &local).await? => {}
            _ => return Ok(false),
        }
    }
    Ok(!a.moves(lake, scope).await)
}

async fn of_here(lake: &Lake, walked: Option<ReadThrough>, source: &str) -> Result<(Vec<String>, bool)> {
    let Some(walked) = walked else { return Ok((vec![source.to_string()], true)) };
    let (mut here, mut elsewhere) = (vec![], walked.unread);
    for (other, local) in walked.objects {
        match other.is_none() && own_table(lake, &local).await? {
            true => here.push(local),
            false => elsewhere = true,
        }
    }
    Ok((here, elsewhere))
}

/// What a query reads, by its names (`spmd::tables`), walked through the stored views of this lake it reads: each object
/// once, as `ddl::resolve` gives it (another lake's with its lake), the views walked into and not listed themselves.
pub(crate) struct ReadThrough {
    pub objects: Vec<(Option<Arc<Lake>>, String)>,
    /// A name that resolves to nothing, a view whose names can't be read, a table read other than as it is (`views::apart`), or rows
    /// that are others as time passes (`moving_rows`).
    pub unread: bool,
    /// A stored view of this lake among them, walked into (a GROUP BY over joins kept by key can't read through one:
    /// `joins`).
    pub views: bool,
}

/// The first function that says which rows a FROM's function makes in `sql` and whose answer may change with nothing else changing
/// (`changing`'s kind, which a plan holds no more: `query::made_in`).
pub(crate) fn moving_rows(lake: &Lake, sql: &str) -> Option<String> {
    let asked = crate::query::made_in(sql).1;
    let ctx = (!asked.is_empty()).then(|| lake.session())?;
    let state = ctx.state();
    let other = |f: &String| state.aggregate_functions().contains_key(f) || state.higher_order_functions().contains_key(f);
    let same = |f: &String| state.scalar_functions().get(f).map_or_else(|| other(f), |f| f.signature().volatility == Volatility::Immutable);
    asked.into_iter().find(|f| !same(f))
}

/// `ReadThrough` of `sql`; None when its names can't be read. The one walk from a view to its tables: a view's reruns
/// (`reads`) and `pondra.describe`'s `reads` rows take it (12-02 audit L10).
pub(crate) async fn read_through(lake: &Lake, sql: &str) -> Result<Option<ReadThrough>> { walk(lake, sql, None).await }

/// `read_through`; `moving`: only what can change for a view made in this scope, so not what stands still (`stands_still`).
async fn walk(lake: &Lake, sql: &str, moving: Option<&crate::rights::Scope>) -> Result<Option<ReadThrough>> {
    let Some(mut names) = crate::spmd::tables(sql) else { return Ok(None) };
    let (mut objects, mut unread, mut views, mut seen) = (vec![], moving_rows(lake, sql).is_some(), false, std::collections::BTreeSet::new());
    while let Some(n) = names.pop() {
        if let Some(a) = crate::views::apart(&n) {
            if let Some(scope) = moving {
                if stands_still(lake, &a, scope).await? {
                    continue;
                }
            }
            names.extend(a.tables); // (a table's changes, or its rows as they were: read, and not as its rows are)
            unread = true;
            continue;
        }
        let Ok((other, inner)) = crate::ddl::resolve(lake, &n).await else {
            unread = true;
            continue;
        };
        let lake_name = other.as_deref().map_or_else(|| crate::ddl::lake_name(lake), crate::ddl::lake_name);
        if !seen.insert((lake_name, inner.clone())) {
            continue;
        }
        if other.is_none() {
            // (a FROM's `generate_series(1, 9)`: its rows are its arguments', which nothing changes but the clock, `moving_rows`)
            if crate::pg_functions::SERIES.contains(&inner.as_str()) && lake.cat.get::<TableMeta>(&table_key(&inner)).await?.is_none() {
                continue;
            }
            if let Some(v) = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&inner)).await? {
                views = true;
                unread |= moving_rows(lake, &v.sql).is_some();
                match crate::spmd::tables(&v.sql) {
                    Some(t) => names.extend(t), // (a stored view: the tables it reads)
                    None => unread = true,
                }
                continue;
            }
        }
        objects.push((other, inner));
    }
    Ok(Some(ReadThrough { objects, unread, views }))
}

// ---------------------------------------------------------------- the runs (the leader's)

/// When each view last ran, how long it worked, and how many runs in a row failed: a view runs again
/// only once that long has passed since its run ended (nine times that for a full run, and its lag),
/// so its runs take at most half the time (a tenth for a full run), and one that keeps failing waits
/// longer each time (up to a minute). Its waits for the lake's lock and for its commit aren't work:
/// counted, a run behind a tiering round waited ten times that again.
///
/// A run slowed by the node's other work still counts as long, and its view then waited ten times
/// that after the other work was done: Nexmark's q5, 40 ms of work once the stream had ended, took
/// 0.3 s while it ran, and so waited three seconds more. So once what a view reads has been still for
/// `STILL` since a change its last run didn't see, it runs then, if that keeps its runs to half the
/// time (as a by-key view's): a burst's last rows are answered a moment after it. Such a run comes
/// once a wait (a stream sent in batches is still between them, and running at each slowed its
/// writes), and again only if a change overtook it while it ran: q5's came as the stream's last
/// windows were still being emitted, and its answer then came four seconds after it.
#[derive(Default)]
struct Pace {
    started: Option<Instant>,
    /// When a timed view last ran whatever changed.
    timed: Option<Instant>,
    /// The mark (`done`) its last run here that read its query left its table at, and when (wall ms, `log::now_ms`) that run
    /// began, before it planned its now(): a timed run with nothing it reads written since, its table still at that mark, is
    /// skipped while no row aged across a bound (`ages_out`). None before such a run here (a new leader's first runs). It is
    /// set only where a run's answer is in the table (f below), never at a run's start: a run that fails, is cut off or loses
    /// its commit leaves the older answer.
    ran: Option<(u64, u64)>,
    /// The commit its last run that worked was as of, whether that run came early (its tables still
    /// before its wait was over), and when it ended (ms).
    upto: u64,
    early: bool,
    ended: u64,
    /// Those waiting in `REFRESH MATERIALIZED VIEW` (`refresh_here`): its next run starts at once, past its pace,
    /// and tells each how it went.
    asked: Vec<Asked>,
    /// A look saw more for it to do while its run was going: another follows as it ends (`Turn`'s Drop).
    again: bool,
    /// The tick (ms), or run of the graph it follows, it last moved for (`Moves`; 0: none here yet).
    tick: u64,
    /// Its newest run's pick here, as `to_run` said it (`pondra.flows.why`; the run log keeps each run's).
    why: Option<String>,
}

/// How an asked run went, for its `REFRESH`.
type Asked = tokio::sync::oneshot::Sender<std::result::Result<(), String>>;

const STILL: Duration = Duration::from_secs(1);

/// What a lake's views that run their query again keep (its state, `lake_state.rs`): each one's pace here (`turn`), each
/// GROUP BY over joins' runs' times here (`timing`), and its tables with the newest commit that changed each and when it
/// was made, as far as the log has been looked at (`look`): brought up to date from the commits since the last look (the
/// first look starts at the log's end, and it is let go while no view runs again).
#[derive(Default)]
pub struct Kept {
    pace: crate::jobs::Turns<Pace>, // (by view)
    changed: Mutex<Option<(u64, HashMap<String, (u64, u64)>)>>,
    timings: Mutex<HashMap<String, (String, Timings)>>, // (by view: its run's id, and how long its runs took here: `timing`)
}

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "rerun";
    const ABOUT: &'static str = "the pace of each of its views that runs its query again, and its tables' newest changes as far as the log has been looked at";

    fn make() -> Self {
        Kept::default()
    }
}

/// How long a GROUP BY over joins kept by key's runs took here (J8 piece 2, F5 item 4b, Q10): its last from its steps'
/// keys, its last whole one, and the whole runs since that one from its keys (`timing`, `slower`).
#[derive(Clone, Copy, Debug, Default)]
struct Timings {
    keys: Option<Duration>,
    whole: Option<Duration>,
    since: u32,
    /// Runs left that run whole without weighing their change (`skips`), and how many the next weighing that still runs
    /// whole sets (`weighed`).
    unweighed: u32,
    backoff: u32,
    /// The last weighing that read: its time and the rows of its log it read (`by_steps`' second stage), so its cost a row
    /// (`costly`); and
    /// this run's where it sent the run whole, till `timing` takes it out of that whole run's time (that run's own work is
    /// what a weighing is held to).
    weighing: Option<(Duration, u64)>,
    this_run: Option<Duration>,
}

impl Timings {
    /// Whether this run skips planning and weighing its change (`to_run`): one of the runs left after a weighing that ran
    /// whole (`weighed`), counted down.
    fn skips(&mut self) -> bool {
        let skip = self.unweighed > 0;
        self.unweighed = self.unweighed.saturating_sub(1);
        skip
    }

    /// Why this run runs whole without planning its query or weighing its change (`to_run`, before either): one of the runs
    /// a weighing that ran whole holds off (`skips`: its records and planning, 5 ms a tick on q5's 40 ms run, aren't
    /// spent). A weighing reads no row but its log's (`by_steps`, J8 P9), so `costly` is asked there, of those.
    fn unweighed(&mut self) -> Option<String> {
        self.skips().then(|| format!("its last weighing ran whole: run whole without weighing it (weighed again within {AGAIN} runs)"))
    }

    /// Notes how a weighing ended: whole, the next 1, 2, 4 … up to `AGAIN` runs skip it, each such weighing in a row doubling
    /// it (its planning and reads are lost each time: P8); from its keys, none do. `read`: the time and rows of the read
    /// that weighed it, where it read.
    fn weighed(&mut self, whole: bool, read: Option<(Duration, u64)>) {
        self.backoff = if whole { (self.backoff * 2).clamp(1, AGAIN) } else { 0 };
        self.unweighed = self.backoff;
        if read.is_some() {
            (self.weighing, self.this_run) = (read, read.filter(|_| whole).map(|(took, _)| took));
        }
    }

    /// Notes what a run took (`timing`): from its keys, or whole (its weighing that sent it whole taken out), counted once a
    /// run from its keys was noted; at `AGAIN` of those that run is let go.
    fn ran(&mut self, work: &Work, took: Duration) {
        match work {
            Work::Keys(..) => (self.keys, self.since, self.this_run) = (Some(took), 0, None),
            Work::Every => {
                self.whole = Some(took.saturating_sub(self.this_run.take().unwrap_or_default()));
                self.since += self.keys.is_some() as u32;
                if self.since >= AGAIN {
                    (self.keys, self.since) = (None, 0);
                }
            }
            Work::Span(..) | Work::Top(..) | Work::Counted(..) | Work::On(_) => {}
        }
    }

    /// Why a weighing of `rows` isn't read: at the last one's cost a row it would take more than half the last whole run's
    /// time, or, after one that ran whole (`backoff`), more than a fifth (P8: dims' weighings read at 13 times a whole run's
    /// cost a row, so a fifth of its rows took 3.75 times its run; order's ran whole at 1.55 times), and at least `WEIGHED`.
    /// With none here, read.
    fn costly(&self, rows: u64) -> Option<String> {
        let ((took, read), whole) = (self.weighing?, self.whole?);
        let would = Duration::try_from_secs_f64(took.as_secs_f64() * rows as f64 / read.max(1) as f64).unwrap_or(Duration::MAX);
        let (part, said) = if self.backoff > 0 { (5, "a fifth of") } else { (2, "half") };
        (would > (whole / part).max(WEIGHED)).then(|| format!("its last weighing read {read} rows in {} ms: this one's {rows} would take about {} ms, more than {said} its last whole run's {} ms: run whole", took.as_millis(), would.as_millis(), whole.as_millis()))
    }
}

/// `f` over view `view`'s `Timings` here; a view made again (another run id) starts afresh. None without the lake's state.
fn timings<T>(lake: &Lake, view: &str, r: &Rerun, f: impl FnOnce(&mut Timings) -> T) -> Option<T> {
    let kept = lake.state::<Kept>().ok()?;
    let mut all = kept.timings.lock().unwrap_or_else(|e| e.into_inner());
    let (id, t) = all.entry(view.to_string()).or_default();
    if *id != r.id {
        (*id, *t) = (r.id.clone(), Timings::default());
    }
    Some(f(t))
}

/// The least time `Timings::costly` holds a weighing to: one that would take less is read (a small view's weighings and
/// runs, milliseconds either way, never turn on the clock).
const WEIGHED: Duration = Duration::from_millis(10);

/// Whole runs after which a view `slower` sent whole takes its keys again (Q10).
const AGAIN: u32 = 8;

/// The least slack `slower` allows a run from its keys over its last whole run (a tenth of the whole run, at least this):
/// a small view's runs, milliseconds apart either way, never turn on the clock.
const SLOWER: Duration = Duration::from_millis(50);

/// Notes what a run of view `view` (`r`: a GROUP BY over joins kept by key, by its run's id) took here, `work` its kind
/// (`Timings`): from its keys, or whole, counted once a run from its keys was noted; at `AGAIN` of those that run is let
/// go, so the next pick that reads the change takes its keys again. A view made again (another id) starts afresh.
pub(crate) fn timing(lake: &Lake, view: &str, r: &Rerun, work: &Work, took: Duration) {
    if r.full.is_some() || r.joins.is_empty() {
        return;
    }
    timings(lake, view, r, |t| t.ran(work, took));
}

/// Forgets view `view`'s `Timings` here, as a node that has run it none: a test's pick is then decided by its rules alone, not
/// by a busy runner's clock (the weighing gate, `Timings::unweighed`, answers before the rules otherwise).
#[cfg(test)]
pub(crate) fn forget_timings(lake: &Lake, view: &str) {
    if let Ok(kept) = lake.state::<Kept>() {
        kept.timings.lock().unwrap_or_else(|e| e.into_inner()).remove(view);
    }
}

/// Why a GROUP BY over joins kept by key runs whole though its pick would read its change (`to_run`, F5 item 4b, Q10):
/// its last run here from its steps' keys took a tenth more than its last whole one (at least `SLOWER` more), fewer than `AGAIN` whole runs ago.
/// None otherwise, or with no such runs here.
fn slower(lake: &Lake, view: &str, r: &Rerun) -> Option<String> {
    let kept = lake.state::<Kept>().ok()?;
    let all = kept.timings.lock().unwrap_or_else(|e| e.into_inner());
    let (id, t) = all.get(view)?;
    let (keys, whole) = (t.keys?, t.whole?);
    (*id == r.id && keys >= whole + (whole / 10).max(SLOWER)).then(|| format!("its last run from its steps' keys took {} ms here, its last whole run {} ms: run whole (from its keys again after {AGAIN} whole runs)", keys.as_millis(), whole.as_millis()))
}

/// A view's turn to run, given back when the run ends (or panics). `due`: a timed view's time to
/// run though nothing it reads here changed.
struct Turn {
    job: crate::jobs::Turn<Pace>,
    runner: Arc<crate::jobs::Runner>, // (asked to look again as it ends: `Pace::again`)
    due: bool,
    waited: std::sync::atomic::AtomicU64, // µs: the run's waits (`waiting`), left out of what it took
    upto: std::sync::atomic::AtomicU64, // the commit the run is as of
    took: Duration, // what its last run took (`views::run_bound`)
    asked: Mutex<Vec<Asked>>, // (the REFRESHes it answers: told when it ends; dropped, by a panic too, they hear it stopped)
    why: Mutex<Option<String>>, // (its pick's why, noted by `here` once `to_run` answers: a run that fails after keeps it in its row)
    tick: Option<u64>, // (the tick it moved for, a view with a schedule or AFTER: its run's commit keeps it, `tick_mark`)
}

impl Drop for Turn {
    fn drop(&mut self) {
        let waited = Duration::from_micros(self.waited.load(std::sync::atomic::Ordering::Relaxed));
        let mut again = false;
        self.job.end(|runs| {
            // (what it took, its waits left out; no failure noted: a panic's REFRESHes hear it stopped)
            runs.took = runs.own.started.map_or(Duration::ZERO, |s| s.elapsed().saturating_sub(waited));
            runs.own.ended = crate::log::now_ms();
            again = std::mem::take(&mut runs.own.again);
        });
        if again {
            self.runner.ask(LOOK); // (a commit, a REFRESH, a RESUME or a task's end while it ran: that look found the turn taken)
        }
    }
}

/// `f`, its time added to what a run waited.
pub(crate) async fn waiting<T>(waited: &std::sync::atomic::AtomicU64, f: impl std::future::Future<Output = T>) -> T {
    let start = Instant::now();
    let out = f.await;
    waited.fetch_add(start.elapsed().as_micros() as u64, std::sync::atomic::Ordering::Relaxed);
    out
}

impl Turn {
    /// How the run went: an error is logged when it is new, not at every try.
    fn ended(&self, r: &Result<()>) {
        let what = format!("materialized view {}", self.job.job());
        self.job.with(|runs| {
            runs.failed.note(&what, r.as_ref().err().map(|e| format!("{e:#}")));
            if r.is_ok() {
                runs.own.upto = runs.own.upto.max(self.upto.load(std::sync::atomic::Ordering::Relaxed));
            }
            for asked in std::mem::take(&mut *self.asked.lock().unwrap()) {
                let _ = asked.send(r.as_ref().map(|_| ()).map_err(|e| format!("{e:#}")));
            }
        });
    }
}

/// `changed`: the newest commit that changed a table the view follows, and when it was made. `tick`, for a view that moves
/// at a schedule's ticks or after tasks (`Moves`): the latest tick, or run of their graph, that it may move for. `first`:
/// such a view has never run, so it runs now, filling it as CREATE waits for (`ddl::filled`), with every tick up to now.
fn turn(lake: &Lake, view: &str, r: &Rerun, changed: Option<(u64, u64)>, tick: Option<u64>, first: bool) -> Option<Turn> {
    let kept = lake.state::<Kept>().ok()?;
    let runner = lake.state::<crate::jobs::Runner>().ok()?;
    // (its run is going: another look as it ends, where this one saw what that run didn't start for. Not at any look: idle views,
    // whose spacing alone starts them, would each ask as they end the look that starts the others, with no commit, for good)
    kept.pace.with(view, |runs| {
        let p = &runs.own;
        let moved = || tick.is_some_and(|t| t > p.tick) || r.moves.is_empty() && changed.is_some_and(|(n, _)| n > p.upto);
        let left = runs.of() != r.id || !p.asked.is_empty() || !r.suspended && moved();
        runs.own.again |= runs.running && left;
    });
    let (mut due, mut took, mut asks, mut next, mut moved_for) = (false, Duration::ZERO, Vec::new(), None, 0);
    let job = kept.pace.take(view, &r.id, |p| Pace { asked: std::mem::take(&mut p.asked), ..Default::default() }, |runs| {
        let p = &mut runs.own;
        let least = Duration::from_secs(r.lag_secs.unwrap_or(0)).max(runs.failed.backoff());
        let spaced = if r.full.is_some() { runs.took * 10 } else { runs.took * 2 }; // (from its start; a full run reads everything)
        let since = p.started.map(|s| s.elapsed());
        let paced = since.is_none_or(|s| s >= spaced.max(least));
        let soonest = (runs.took * 2).max(least);
        let overtaken = |ms: u64| !p.early || ms <= p.ended; // (after an early run, a change made while it ran)
        let behind = changed.filter(|&(n, ms)| n > p.upto && overtaken(ms)).map(|(_, ms)| STILL.saturating_sub(Duration::from_millis(crate::log::now_ms().saturating_sub(ms)))); // (how long until its tables have been still)
        p.asked.retain(|a| !a.is_closed()); // (a REFRESH that stopped waiting asks nothing)
        let asked = !p.asked.is_empty(); // (REFRESH: now, past its lag, its pace and its schedule)
        let ticked = tick.filter(|&t| t > p.tick); // (a tick, or a run of the graph it follows, it hasn't moved for)
        let moves = match r.moves.is_empty() {
            _ if r.suspended => asked, // (held still: only a REFRESH runs it)
            true => asked || paced || behind == Some(Duration::ZERO) && since.is_none_or(|s| s >= soonest),
            false => asked || ticked.is_some() || first && since.is_none_or(|s| s >= least), // (then only: never as its tables change)
        };
        if !moves {
            if first && !r.suspended {
                next = since.map(|s| Instant::now() + least.saturating_sub(s)); // (its first run failed: again once its backoff is over)
            }
            // (a change its last run didn't read waits for its spacing, not for the runner's next look)
            if let (true, false, Some(s), Some((n, _))) = (r.moves.is_empty(), r.suspended, since, changed) {
                let paced = spaced.max(least).saturating_sub(s);
                next = (n > p.upto).then(|| Instant::now() + behind.map_or(paced, |b| paced.min(b.max(soonest.saturating_sub(s)))));
            }
            return false;
        }
        p.early = !paced;
        p.tick = match first {
            // (a cron view's first run reads all there is now: a tick from before it existed never moves it)
            true if r.moves.cron.is_some() => tick.unwrap_or(0).max(p.tick).max(crate::log::now_ms()),
            true => tick.map_or(p.tick, |t| t.max(p.tick)), // (its first run reads every tick's rows there are now)
            false => ticked.unwrap_or(p.tick),
        };
        moved_for = p.tick;
        let every = r.lag_secs.map_or(TIMED, Duration::from_secs);
        let timely = match r.moves.is_empty() {
            true => p.timed.is_none_or(|t| t.elapsed() >= every),
            false => ticked.is_some(),
        };
        due = r.full.as_ref().is_some_and(|f| f.timed) && (asked || timely);
        p.started = Some(Instant::now());
        if due {
            p.timed = p.started;
        }
        (took, asks) = (runs.took, std::mem::take(&mut p.asked));
        true
    });
    if let Some(at) = next {
        crate::jobs::ask_at(lake, LOOK, at);
    }
    let tick = (!r.moves.is_empty() && moved_for > 0).then_some(moved_for);
    Some(Turn { job: job?, runner, due, waited: Default::default(), upto: Default::default(), took, asked: Mutex::new(asks), why: Mutex::new(None), tick })
}

/// Why a view's runs keep failing on this node (two in a row), if they do: making it says so
/// instead of waiting for a first run that won't come. `of`: the view's `identity`.
pub fn failing(lake: &Lake, view: &str, of: &str) -> Option<String> {
    lake.state::<Kept>().ok()?.pace.failing(view, of)
}

/// View `name`'s look failed before its turn (its schedule): noted on its pace, logged when new, and the other views go on.
fn failed(kept: &Kept, name: &str, e: anyhow::Error) {
    let what = format!("materialized view {name}");
    kept.pace.with_new(name, |runs| runs.failed.note(&what, Some(format!("{e:#}"))));
}

/// Why `view`'s newest run here went its way (`to_run`'s pick: by key and which keys, whole, a span…), as `pondra.flows`
/// says it: kept by the node that paces its runs, as `failing` is, so none on another node, or before its first run since
/// this one started. `pondra.runs` keeps every run's. `of`: the view's `identity`.
pub fn why(lake: &Lake, view: &str, of: &str) -> Option<String> {
    lake.state::<Kept>().ok()?.pace.with(view, |runs| (runs.of() == of).then(|| runs.own.why.clone()).flatten()).flatten()
}

/// The job kind that looks which views are due a run (`run_all`): woken by commits, and asked for by what makes a view due
/// without one: a view made (`views::forget`), a REFRESH, a RESUME, the end of a task that views follow, the end of a run
/// during which a look saw more for it to do (`Pace::again`), and the end of a view's spacing (`turn`). (Unasked, each waited for the next commit, or
/// up to the node's `task_ms`: a REFRESH took 0.9 s over a run of 18 ms, 12-22.)
pub(crate) const LOOK: &str = "views kept by key";

/// Leader: start a run of every view that runs its query again whose turn it is, each in a task of
/// its own on the queries' runtime (a run that reads many rows never holds up the others, the
/// leader's other work, or appends and commits), or on a member of the cluster (`run`). A run is no
/// loop: one that fails or panics is tried again at a later turn.
pub async fn run_all(app: &crate::app::App, seq: &Arc<crate::log::Sequencer>) -> Result<()> {
    let lake = &app.lake;
    let views: Vec<(String, View)> = lake.cat.scan::<View>("v/", "v0").await?.into_iter().filter(|(_, v)| v.rerun.is_some()).map(|(k, v)| (k[2..].to_string(), v)).collect();
    let kept = lake.state::<Kept>()?;
    {
        // (a dropped view's pace goes too, before the early return below)
        let names: std::collections::HashSet<&str> = views.iter().map(|(name, _)| name.as_str()).collect();
        kept.pace.retain(|view| names.contains(view));
        kept.timings.lock().unwrap_or_else(|e| e.into_inner()).retain(|view, _| names.contains(view.as_str()));
    }
    if views.is_empty() {
        *kept.changed.lock().unwrap() = None;
        return Ok(());
    }
    look(lake).await?;
    for (name, v) in views {
        let r = v.rerun.as_ref().expect("filtered");
        let job = crate::views::job_id(&name, &v).to_string();
        if kept.pace.with(&name, |runs| runs.of() != r.id || runs.own.started.is_none()).unwrap_or(true) && waits_for_first_rows(lake, &name, &v).await? {
            continue; // (the filling's commit, or that view's first run's, is the next look)
        }
        let tick = match (&r.moves.cron, &r.moves.after[..]) {
            (Some(cron), _) => match cron_tick(lake, &name, &job, cron).await {
                Ok(t) => t,
                Err(e) => {
                    failed(&kept, &name, e);
                    continue;
                }
            },
            (None, [_, ..]) if !r.suspended => match after_tick(lake, &name, &job, &v, &r.moves.after).await {
                Ok(t) => t,
                Err(e) => {
                    failed(&kept, &name, e);
                    continue;
                }
            },
            _ => None, // (as its tables change; or held still, which no task moves)
        };
        let first = !r.moves.is_empty() && lake.cat.get::<u64>(&producer_key(&producer(&job))).await?.is_none();
        let Some(turn) = turn(lake, &name, r, last_change(lake, &follows(&v)), tick, first) else { continue };
        // (its row in the run log: a REFRESH asked it, a tick moved it, or the commit it is as of)
        let by = match (turn.asked.lock().unwrap().is_empty(), tick) {
            (false, _) => "asked".to_string(),
            (true, Some(t)) if !r.moves.is_empty() => format!("tick {t}"),
            _ => format!("commit {}", lake.visible()),
        };
        let how = crate::runs::Started { by: Some(by), ..crate::runs::Started::of("view.rerun") };
        let (app, seq, id) = (app.clone(), seq.clone(), r.id.clone());
        lake.node.tasks.aside(crate::spawns::Node, async move { // (the node's own work, as a view's refresh is)
            let ran = async {
                let out = crate::views::bounded(run(&app, &seq, &name, &v, &turn)).await;
                match out {
                    Ok((did, why)) => {
                        if let (Some(t), true) = (turn.tick, did == crate::runs::Did::Nothing) {
                            if let Err(e) = mark_tick(&app, &name, &job, &id, t).await {
                                eprintln!("materialized view {name}: tick {t}'s mark ({e:#}): a restart moves it for that tick again");
                            }
                        }
                        if let Some(why) = &why {
                            turn.job.with(|runs| runs.own.why = Some(why.clone())); // (`pondra.flows.why`: `why`)
                        }
                        (Ok(did), why)
                    }
                    // (a run that failed after its pick: its row says the pick it failed on, 12-11 audit L5)
                    Err(e) => (Err(e), turn.why.lock().unwrap_or_else(|e| e.into_inner()).take()),
                }
            };
            let r = crate::runs::recorded_why(&app, how, &name, &producer(&job), ran).await;
            turn.ended(&r);
        });
    }
    Ok(())
}

/// A run that ended well and committed nothing, with a tick it moved for: that tick's mark alone, under the lake's lock, while
/// the view is still the one the run was for (`id`). A restart reads it, and doesn't move the view for the tick again.
async fn mark_tick(app: &crate::app::App, view: &str, job: &str, id: &str, tick: u64) -> Result<()> {
    let lake = &app.lake;
    let _guard = app.lock.lock().await;
    if lake.cat.get::<View>(&crate::views::view_key(view)).await?.and_then(|v| v.rerun).is_none_or(|x| x.id != id) {
        return Ok(());
    }
    lake.cat.commit(vec![(producer_key(&tick_mark(job)), json(&tick))], &[]).await
}

/// The tick a view last moved for: the greater of its tick here and its mark (`tick_mark`), 0 for neither. Read each time, as
/// `cron_tick` and `after_tick` count from it.
async fn seen_tick(lake: &Lake, view: &str, job: &str) -> Result<u64> {
    let here = lake.state::<Kept>()?.pace.with(view, |runs| runs.own.tick).unwrap_or(0);
    let mark = lake.cat.get::<u64>(&producer_key(&tick_mark(job))).await?.unwrap_or(0);
    Ok(here.max(mark))
}

/// As a new leader has it: the view forgotten, its pace and its tick with it, as a restart has it (`after_tick` reads the mark
/// its run's commit kept, and the commits after it).
#[cfg(test)]
pub(crate) fn led_anew(lake: &Lake, view: &str) {
    if let Ok(kept) = lake.state::<Kept>() {
        kept.pace.retain(|v| v != view);
    }
    crate::jobs::ask(lake, LOOK);
}

/// The runs of view `view`, the one `of`, held here until this is let go (a set's old views, while the ones beside them catch up:
/// `ddl::swapped_together`), after the one that is going, if it ends within 5 s; then the runner looks at once.
pub(crate) struct HeldRuns<'a>(&'a Lake, Option<crate::jobs::Turn<Pace>>);

pub(crate) async fn hold_runs<'a>(lake: &'a Lake, view: &str, of: &str) -> Result<HeldRuns<'a>> {
    let kept = lake.state::<Kept>()?;
    for _ in 0..200 {
        if let Some(t) = kept.pace.take(view, of, |p| Pace { asked: std::mem::take(&mut p.asked), ..Default::default() }, |_| true) {
            return Ok(HeldRuns(lake, Some(t)));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Ok(HeldRuns(lake, None))
}

impl Drop for HeldRuns<'_> {
    fn drop(&mut self) {
        self.1.take();
        crate::jobs::ask(self.0, LOOK);
    }
}

/// Whether a run of `view` is going here: taken by `run_all` and not yet ended (a test that counts what a later write
/// leaves to its next run waits for it: a run works out the commits up to the one visible as it starts).
#[cfg(test)]
pub(crate) fn running(lake: &Lake, view: &str) -> bool {
    lake.state::<Kept>().is_ok_and(|k| k.pace.with(view, |runs| runs.running).unwrap_or(false))
}

/// `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name`: the name, or why the words are wrong (M17).
pub fn refresh_of(sql: &str) -> Option<Result<String>> {
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
    if crate::text::head(sql) != "refresh" {
        return None;
    }
    let named = || -> Result<String> {
        let mut p = Parser::new(&GenericDialect {}).try_with_sql(sql)?;
        let word = |p: &mut Parser, w: &str| crate::routines::word(p, w);
        ensure!(word(&mut p, "refresh") && word(&mut p, "materialized") && word(&mut p, "view"), coded("42601", "REFRESH MATERIALIZED VIEW name"));
        let _ = word(&mut p, "concurrently"); // (Postgres's: readers never wait here either)
        let name = crate::text::object(&p.parse_object_name(false)?);
        while p.consume_token(&Token::SemiColon) {}
        ensure!(p.peek_token().token == Token::EOF, coded("42601", "REFRESH MATERIALIZED VIEW name: nothing after the name"));
        Ok(name)
    };
    Some(named().map_err(|e| coded("42601", format!("{e:#}"))))
}

/// `REFRESH MATERIALIZED VIEW name` (M17). A view kept in each write's commit is current: it answers at once. One that
/// runs its query again runs now, past its lag and its pace, and the statement waits for that run and says how it went.
/// Asking a run is defining's (DEFINE), as Postgres asks the view's owner.
pub async fn refresh(app: &crate::app::App, name: &str, who: crate::routines::Who) -> Result<crate::answer::Answer> {
    let lake = &app.lake;
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    let l = other.as_deref().unwrap_or(lake);
    let (schema, view) = crate::text::split(&local);
    let here = crate::ddl::lake_name(l);
    let kind = crate::ddl::listed_for(l, &who.scope).await?.into_iter().find(|t| t.lake == here && t.schema == schema && t.name == view).map(|t| t.kind);
    match kind.as_deref() {
        Some("materialized view") => {}
        Some(other) => return Err(coded("42809", format!("REFRESH MATERIALIZED VIEW {name}: {name} is a {other}, not a materialized view"))),
        None => return Err(coded("42P01", format!("REFRESH MATERIALIZED VIEW {name}: there is no materialized view of that name"))),
    }
    let done = || Ok(crate::answer::Answer::done(serde_json::json!({"command": "REFRESH MATERIALIZED VIEW"})));
    if l.cat.get::<View>(&crate::views::view_key(&local)).await?.is_none_or(|v| v.rerun.is_none()) {
        return done(); // (kept in each write's commit: current)
    }
    if other.is_some() {
        return Err(coded("0A000", format!("REFRESH MATERIALIZED VIEW {name}: another database's view runs where that database is led: refresh it there")));
    }
    if crate::backup::frozen(lake) {
        return Err(coded("0A000", format!("REFRESH MATERIALIZED VIEW {name}: a backup's views follow nothing (RESTORE DATABASE makes a lake where they run)")));
    }
    let ask = crate::write::Stmt::Ddl(vec![crate::ddl::Ddl::RefreshView { name: local }]);
    crate::rights::may_write(&who.asker(), &ask)?;
    app.keeping(crate::write::on_node_as(app, ask, None, who.files, &who.asker())).await?;
    done()
}

/// Leader: `ALTER MATERIALIZED VIEW name SUSPEND | RESUME` (M17). A view that runs its query again holds still, as a task
/// does: its pace stays (the same view, its id kept), and a `REFRESH` still runs it. One kept in each write's commit moves
/// with every commit: refused (0A000) until the lake's versions are its kept state.
pub async fn suspend(lake: &Lake, name: &str, suspended: bool) -> Result<serde_json::Value> {
    let key = crate::views::view_key(name);
    let v = lake.cat.get::<View>(&key).await?.ok_or_else(|| coded("42P01", format!("no materialized view {name}")))?;
    let kept_by_write = || coded("0A000", format!("{name} is kept from each write's rows, in its commit, so it moves with every commit; make it with SCHEDULE or AFTER to have it move at ticks, which SUSPEND holds"));
    if v.rerun.is_none() {
        return Err(kept_by_write());
    }
    if suspended {
        crate::format::require(lake, crate::format::SUSPENDED, "a suspended view").await.map_err(|e| coded("0A000", format!("{e:#}")))?;
    }
    lake.cat.amend(&key, |old| {
        let Some(old) = old else { return Err(coded("42P01", format!("no materialized view {name}"))) };
        let mut w: View = serde_json::from_slice(old)?;
        let Some(r) = w.rerun.as_mut() else { return Err(kept_by_write()) };
        r.suspended = suspended;
        Ok(Some(json(&w)))
    }).await?;
    if !suspended {
        crate::jobs::ask(lake, LOOK); // (one let go catches up now)
    }
    Ok(serde_json::json!({"view": name, "suspended": suspended}))
}

/// Leader: `REFRESH MATERIALIZED VIEW name`'s ask (`Ddl::RefreshView`). The view's next run starts at once, and this waits
/// for it, outside the lake's lock (a run takes it). A view kept in each write's commit is current: nothing to wait for.
pub async fn refresh_here(lake: &Lake, name: &str) -> Result<serde_json::Value> {
    let name = crate::ddl::local(lake, name).ok_or_else(|| coded("0A000", format!("{name}: not this lake's")))?;
    let v = lake.cat.get::<View>(&crate::views::view_key(&name)).await?.with_context(|| format!("no materialized view {name}"))?;
    if v.rerun.is_none() {
        return Ok(serde_json::json!({"view": name}));
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    lake.state::<Kept>()?.pace.with_new(&name, |runs| runs.own.asked.push(tx));
    crate::jobs::ask(lake, LOOK);
    match rx.await {
        Ok(Ok(())) => Ok(serde_json::json!({"view": name})),
        Ok(Err(why)) => bail!("REFRESH MATERIALIZED VIEW {name}: its run failed: {why}"),
        Err(_) => bail!("REFRESH MATERIALIZED VIEW {name}: its run stopped (the view was dropped or made again, or another node leads the lake now): try again"),
    }
}

/// The latest tick of a view's cron schedule it may move for: one after the tick it last moved for here, or, first seen
/// here (made, or led here since), after the commit its last run was as of, so a tick that fell as the leader changed
/// is run late rather than lost.
async fn cron_tick(lake: &Lake, view: &str, job: &str, cron: &str) -> Result<Option<u64>> {
    let seen = seen_tick(lake, view, job).await?;
    let since = match seen {
        0 => match lake.cat.get::<u64>(&producer_key(&producer(job))).await? {
            Some(d) => lake.cat.segments(&seg_key(d), &seg_key(d + 1)).await?.first().map_or(0, |(_, s)| s.ts_ms),
            None => crate::log::now_ms(),
        },
        t => t,
    };
    Ok(crate::runs::latest(&crate::runs::every(cron)?, since, crate::log::now_ms()))
}

/// The latest run of the graph that `after` (the tasks a view `v` follows, `runs::ended_well`) may move the view for. A view
/// first seen here (made, or led here since: its in-memory tick is 0) doesn't move for a run its last commit is later
/// than, unless a table it reads changed after that commit and before the run ended: it moved for that run already, and has
/// its rows (one filled or refreshed while the run went, before its rows were in, moves for it; a change after the run's end
/// waits for the next). The run it has moved for is kept as its tick, so the log is read for this once.
async fn after_tick(lake: &Lake, view: &str, job: &str, v: &View, after: &[String]) -> Result<Option<u64>> {
    let Some((at, ended)) = crate::runs::ended_well(lake, after).await? else { return Ok(None) };
    let kept = lake.state::<Kept>()?;
    let seen = seen_tick(lake, view, job).await?;
    if seen > 0 {
        return Ok((at > seen).then_some(at)); // (a run it moved for, here or by its mark: only a later one moves it)
    }
    let Some(d) = lake.cat.get::<u64>(&producer_key(&producer(job))).await? else { return Ok(Some(at)) };
    let since = lake.cat.segments(&seg_key(d), &seg_key(lake.visible() + 1)).await?;
    let committed = since.first().filter(|(k, _)| *k == seg_key(d)).map_or(0, |(_, s)| s.ts_ms);
    let follows = follows(v);
    let behind = since.iter().skip_while(|(k, _)| *k == seg_key(d)).any(|(_, s)| (ended == 0 || s.ts_ms <= ended) && follows.iter().any(|t| moved(s, t)));
    if committed <= at || behind {
        return Ok(Some(at));
    }
    kept.pace.with_new(view, |runs| runs.own.tick = at);
    Ok(None)
}

/// Brings `lake`'s tables' newest changes up to date (`Kept::changed`).
async fn look(lake: &Lake) -> Result<()> {
    let kept = lake.state::<Kept>()?;
    let now = lake.visible();
    let from = kept.changed.lock().unwrap().get_or_insert_with(|| (now, HashMap::new())).0;
    if now <= from {
        return Ok(());
    }
    let segments = lake.cat.segments(&seg_key(from + 1), &seg_key(now + 1)).await?;
    let mut seen = kept.changed.lock().unwrap();
    let (upto, at) = seen.as_mut().context("let go meanwhile")?;
    for (key, s) in segments {
        let n: u64 = key[2..].parse()?;
        for t in s.parts.keys().chain(s.files.keys()).filter(|t| moved(&s, t)) {
            at.insert(t.clone(), (n, s.ts_ms));
        }
    }
    *upto = (*upto).max(now);
    Ok(())
}

/// The newest commit that changed any of `tables` (`moved`), and when it was made.
fn last_change(lake: &Lake, tables: &[String]) -> Option<(u64, u64)> {
    let kept = lake.state::<Kept>().ok()?;
    let seen = kept.changed.lock().unwrap();
    let at = &seen.as_ref()?.1;
    tables.iter().flat_map(|t| [at.get(t), at.get(&crate::sys::deleted(t))]).flatten().max().copied()
}

/// The views run again as readers of the log (`pins`): one learns there what changed since its last run, and one kept by
/// key reads there what other engines' commits took out of its source.
pub fn readers() -> crate::pins::Pin {
    crate::pins::Pin { name: "views run again", held: |_| Box::pin(async { Ok(None) }), lapse: None, sweep: None, floor: Some(|l, f| Box::pin(floor(l, f))) }
}

async fn floor(lake: &Lake, mut floor: u64) -> Result<u64> {
    for (key, v) in lake.cat.scan::<View>("v/", "v0").await?.into_iter().filter(|(_, v)| v.rerun.is_some()) {
        let done = lake.cat.get(&crate::store::producer_key(&producer(crate::views::job_id(&key[2..], &v)))).await?.unwrap_or(0);
        let follows = follows(&v);
        floor = crate::pins::behind(lake, done, floor, |s| follows.iter().any(|t| moved(s, t))).await?;
    }
    Ok(floor)
}

/// Has a log segment changed `source`'s rows: rows in (the log's, or a file commit's), old versions
/// out (`{t}$deleted`), files taken out or rows deleted from them (another engine's change)?
pub fn moved(s: &Segment, source: &str) -> bool {
    s.rows_of(source) > 0 || s.rows_of(&crate::sys::deleted(source)) > 0 || s.files.get(source).is_some_and(|f| !f.removed.is_empty() || !f.deleted.is_empty())
}

/// The tables whose changes a view's runs follow: its source and the tables its windows join, or
/// every table of this lake a full run reads.
pub fn follows(v: &View) -> Vec<String> {
    match v.rerun.as_ref() {
        Some(Rerun { full: Some(f), .. }) => f.reads.clone(),
        r => {
            let mut tables = vec![v.source.clone()];
            tables.extend(r.iter().flat_map(|r| &r.joins).filter(|t| **t != v.source).cloned());
            tables
        }
    }
}

/// Whether `v`'s first run waits: a materialized view it reads has yet to get its own first rows, and a run before them would say
/// that view is empty. Those made one at a time find what they read filled; `pondra apply` makes a set at once (`ddl::remake`).
/// One whose filling or first run fails, or that is held still, is not waited for.
async fn waits_for_first_rows(lake: &Lake, name: &str, v: &View) -> Result<bool> {
    let there = |mark: String| async move { lake.cat.get::<u64>(&mark).await.map(|m| m.is_some()) };
    let Some(own) = crate::views::first_mark(name, v) else { return Ok(false) };
    if there(own).await? {
        return Ok(false);
    }
    for t in follows(v) {
        let Some((entry, on)) = crate::ddl::materialized_entry(lake, &t).await? else { continue };
        let id = crate::views::identity(&on);
        let stuck = on.rerun.as_ref().is_some_and(|r| r.suspended) || failing(lake, &entry, id).or_else(|| crate::views::failing(lake, &entry, id)).is_some();
        if let (false, Some(mark)) = (stuck, crate::views::first_mark(&entry, &on)) {
            if !there(mark).await? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Did commits (after, upto] change any of `tables`?
pub(crate) async fn moved_since(lake: &Lake, after: u64, upto: u64, tables: &[String]) -> Result<bool> {
    Ok(lake.cat.segments(&seg_key(after + 1), &seg_key(upto + 1)).await?.iter().any(|(_, s)| tables.iter().any(|t| moved(s, t))))
}

/// What table `t` holds as of a commit, in rows, from the lake's records (`held`): in its files, sealed ones too, as
/// `tier::Brief` counts them (`filed`); the rest a read of it reads, which no file's bounds rule out (`rest`: its log rows
/// past its files' mark, and, changed, its old versions, `{t}$deleted`, in their files and log); and, keyed, its past
/// (`past`: `TableMeta::versions`, which a read as of an earlier commit reads). `logged`: the part of `rest` in its own log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Held {
    pub(crate) filed: u64,
    pub(crate) rest: u64,
    pub(crate) past: u64,
    pub(crate) keyed: bool,
    pub(crate) logged: u64,
}

/// `Held` of each of `tables`, in their order, as of commit `upto`: no data file read.
pub(crate) async fn held(lake: &Lake, tables: &[&str], upto: u64) -> Result<Vec<Held>> {
    let mut out = vec![Held::default(); tables.len()];
    // (each table, then its old versions when changed: the rows in its files, and the commit its files hold the log to)
    let mut each: Vec<(String, usize, bool, u64, u64)> = vec![]; // (name, of which table, its own, its files' mark, rows in its files)
    for (i, t) in tables.iter().enumerate() {
        let meta = lake.cat.meta(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
        (out[i].past, out[i].keyed) = (meta.versions.iter().map(|f| f.rows).sum::<u64>(), !meta.key.is_empty());
        let deleted = match meta.changed {
            true => lake.cat.meta(&table_key(&crate::sys::deleted(t))).await?,
            false => None,
        };
        for (name, own, m) in [(t.to_string(), true, Some(meta)), (crate::sys::deleted(t), false, deleted)] {
            if let Some(m) = m {
                let filed = m.files.iter().map(|f| f.rows).sum::<u64>() + m.sealed.as_ref().map_or(0, |s| s.rows);
                each.push((name, i, own, m.tiered.max(m.begins()), filed));
            }
        }
    }
    // (and their rows in the log past those marks)
    let from = each.iter().map(|e| e.3).min().unwrap_or(upto);
    let logged = crate::tier::waiting(lake, from, Some(upto), |t: &str| Some(each.iter().find(|e| e.0 == t).map_or(u64::MAX, |e| e.3))).await?;
    for (name, i, own, _, filed) in &each {
        let log = logged.get(name).copied().unwrap_or(0);
        match own {
            true => {
                (out[*i].filed, out[*i].rest) = (out[*i].filed + filed, out[*i].rest + log);
                out[*i].logged += log;
            }
            false => out[*i].rest += filed + log,
        }
    }
    Ok(out)
}

/// What commits (after, upto] did to `tables` (those a view kept by key follows) and what its run reads, from the lake's
/// records (`rules_of_change::Change`, G1d), and whether one of them moved (`moved_since`'s answer, from the same
/// segments: when none did, that is all it reads). Else the entries of the tables and the view's, and their log rows past
/// their files' marks (`tier::waiting`), which reads of them read anyway (`query::tail_segments`). No data file, no row.
/// And whether another engine's file commit in that range took files out of one of `tables` or deleted rows of their files
/// by position (`filed_out`): those rows go to no `$deleted`, so a read as of `after` (`query::session_as_of`) lacks them, and
/// a run of a GROUP BY over joins works every key out (`to_run`, J8 piece 2 F1 item 6). And, when one moved, what each of
/// `tables` holds (`held`, in their order): the run reads it here once, and its pick and work-out take it from there
/// (`by_steps`, `Work::Keys`).
pub(crate) async fn sized(lake: &Lake, view: &str, tables: &[String], after: u64, upto: u64) -> Result<(bool, Change, bool, Vec<Held>)> {
    let (mut moved_any, mut c, mut filed_out) = (false, Change::default(), false);
    for (_, s) in lake.cat.segments(&seg_key(after + 1), &seg_key(upto + 1)).await? {
        for t in tables {
            moved_any |= moved(&s, t);
            c.wrote += s.rows_of(t);
            // (old versions out, and the rows of files taken out or deleted from: what `change` reads of them)
            let out = s.files.get(t).map_or(0, |f| f.removed.iter().chain(f.deleted.iter().map(|(d, _)| d)).map(|d| d.rows).sum::<u64>());
            filed_out |= s.files.get(t).is_some_and(|f| !f.removed.is_empty() || !f.deleted.is_empty());
            c.took += out + s.rows_of(&crate::sys::deleted(t));
        }
    }
    if !moved_any {
        return Ok((false, c, filed_out, vec![])); // (nothing it reads changed: no run, and no entry read)
    }
    // (what a whole run reads: each table, then the view's table, each with its old versions when changed, `held`)
    let names: Vec<&str> = tables.iter().map(String::as_str).chain([view]).collect();
    let mut held = held(lake, &names, upto).await?;
    let all = |h: &Held| h.filed + h.rest;
    c.view = held.pop().as_ref().map_or(0, all);
    c.tables = held.iter().map(all).sum();
    Ok((true, c, filed_out, held))
}

/// One run: the groups commits (done, now] touched (or every row, run whole), worked out again as
/// of `now`, in place of theirs. The first run works every group out, and so does one from before a rename it hasn't run since
/// (`ran_before`), and one whose changes its source no longer holds whole (`past::kept_since`). `due`: a timed view runs though
/// nothing changed here, and commits only if its answer did. A run with something new to read goes
/// to a member of the cluster when one takes it (`views::placed`): the member works out what comes
/// out different (`worked`), and only its commit is here (`commit_away`), so a busy view's reads and
/// sorts leave the leader, which takes every write. Else it runs here once a slot is free (`here`).
/// A run of first rows far behind goes there in steps (`step`), each a commit, until one reaches the commit that was the newest as it
/// began; only that one marks the tick the view moves for.
async fn run(app: &crate::app::App, seq: &crate::log::Sequencer, view: &str, v: &View, turn: &Turn) -> Result<(crate::runs::Did, Option<String>)> {
    use crate::runs::Did;
    let (goal, mut wrote) = (app.lake.visible(), 0);
    loop {
        let (last, did, why) = run_step(app, seq, view, v, turn, goal).await?;
        match did {
            Did::Wrote(n) if !last => wrote += n,
            Did::Ran if !last => {}
            Did::Wrote(n) => return Ok((Did::Wrote(wrote + n), why)),
            // (another run committed first, and the next one reads on from it)
            did => return Ok((if wrote > 0 { Did::Wrote(wrote) } else { did }, why)),
        }
    }
}

/// About the most of its source's rows one step of a run of first rows takes in (`step`); a thousand in tests, so that theirs go in steps.
pub(crate) const STEP_ROWS: u64 = if cfg!(test) { 1_000 } else { 2_000_000 };

/// The commit up to which `view`'s next step goes, where it keeps first rows from the rows added since its last run (`Work::Top`) and
/// there are more than `most` of them: the first by which that many came. A run holds what it reads whole, every column of it, so one far
/// behind (a load beside it, a node's start) held as much as had come. None: all there is, as every other run goes.
async fn step(lake: &Lake, view: &str, v: &View, most: u64) -> Result<Option<u64>> {
    let r = v.rerun.as_ref().context("not run again")?;
    if r.top != Some(true) || r.versions.is_some() || r.full.as_ref().is_some_and(|f| f.timed) {
        return Ok(None);
    }
    let done: Option<u64> = lake.cat.get(&producer_key(&producer(crate::views::job_id(view, v)))).await?;
    let Some(done) = done.filter(|_| !ran_before(r, done)) else { return Ok(None) };
    if !whole(lake, std::slice::from_ref(&v.source), done, false).await? {
        return Ok(None); // (every key worked out again: once)
    }
    let src: TableMeta = lake.cat.get(&table_key(&v.source)).await?.with_context(|| format!("no table {}", v.source))?;
    if unfollow(&src).is_some() {
        return Ok(None); // (`added` takes none of its rows: the whole query, once)
    }
    let others: Vec<String> = follows(v).into_iter().filter(|t| *t != v.source).collect();
    let (mut rows, mut to, mut more) = (0, None, false);
    for (n, s) in lake.segments_after(done).await? {
        if s.files.get(&v.source).is_some_and(|f| !f.removed.is_empty() || !f.deleted.is_empty()) || s.rows_of(&crate::sys::deleted(&v.source)) > 0 {
            return Ok(None); // (not only added: its keys are worked out from the table, in one go)
        }
        if others.iter().any(|t| moved(&s, t)) {
            return Ok(None); // (its rows meet those of a table that changed too: one go)
        }
        more |= to.is_some() && s.rows_of(&v.source) > 0;
        rows += s.rows_of(&v.source);
        to = to.or((rows >= most).then_some(n));
    }
    let Some(to) = to.filter(|_| more) else {
        return Ok(None); // (nothing after it: all there is, so that no step finds nothing to do)
    };
    if timings(lake, view, r, |t| t.unweighed > 0) == Some(true) {
        return Ok(None); // (`added` takes nothing from the next run's change either, after late rows: the whole query, once)
    }
    if !others.is_empty() {
        if !whole(lake, &others, to, true).await? {
            return Ok(None); // (one can't be read as of the step: a GROUP BY view's table, which keeps no past)
        }
        // (a run of rows that don't only add goes over the whole query: once, not a step at a time)
        let ctx = run_session(lake, v, done).await?;
        let plan = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.into_unoptimized_plan();
        return Ok(Some(to).filter(|_| crate::top::grows_by(&plan, &table_ref(&v.source))));
    }
    Ok(Some(to))
}

/// One step of `run`, which ends with the one that reaches commit `goal`: whether this is that one (it alone marks the turn's
/// tick), and what it did.
async fn run_step(app: &crate::app::App, seq: &crate::log::Sequencer, view: &str, v: &View, turn: &Turn, goal: u64) -> Result<(bool, crate::runs::Did, Option<String>)> {
    let lake = &app.lake;
    let r = v.rerun.as_ref().context("not run again")?;
    let job = crate::views::job_id(view, v);
    let done: Option<u64> = lake.cat.get(&producer_key(&producer(job))).await?;
    let ends = |to: Option<u64>| to.is_none_or(|to| to >= goal);
    let to = step(lake, view, v, STEP_ROWS).await?;
    let now = to.unwrap_or(lake.visible());
    if now > 0 && done.is_none_or(|d| d < now) && r.versions.is_none() {
        // (`at`: a commit after the one `now` is in, which the member's reads take in first)
        let away = crate::views::Away::rerun(view, v, lake.cat.committed(), done, now, turn.due);
        if let Some(ran) = crate::views::placed(app, &away, &v.sql, crate::views::run_bound(turn.took)).await? {
            turn.upto.store(now, std::sync::atomic::Ordering::Relaxed);
            let (did, why) = match ran.changed {
                Some(c) => commit_away(lake, seq, &app.lock, view, v, r, done, now, c, &turn.waited, turn.tick.filter(|_| ends(to))).await?,
                None => (crate::runs::Did::Nothing, None), // (nothing it reads changed there: no commit)
            };
            return Ok((ends(to), did, why));
        }
    }
    let _slot = waiting(&turn.waited, crate::views::slot(lake)).await; // (waiting for a slot is not the run's time)
    // (the step again, from what is there now: beside a load, rows for several steps come while a run waits for its slot)
    let to = step(lake, view, v, STEP_ROWS).await?;
    let (did, why) = here(lake, seq, &app.lock, view, v, turn, to, turn.tick.filter(|_| ends(to))).await?;
    Ok((ends(to), did, why))
}

/// The views (by their run's id) whose first rows a run kept from the change (`Work::Top`): what a test reads to know
/// the table wasn't read.
#[cfg(test)]
pub(crate) static FROM_CHANGE: std::sync::Mutex<std::collections::BTreeSet<String>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// What a run works out.
pub(crate) enum Work {
    /// Every group (a first run, a full run, changes no longer whole, or a run from before a rename it hasn't run since).
    Every,
    /// The keys commits touched (`touched`); for a GROUP BY over joins, also each table it joins' rows by the records as of
    /// the run's commit, in `joined_cuts`' order, as its pick read them (`by_steps`), which its work-out builds each join
    /// by (`work_plan`) without reading them again.
    Keys(Vec<RecordBatch>, Option<Vec<u64>>),
    /// The keys commits touched, their rows read and worked out only within the span their window's frame reaches from
    /// the changed rows (`Span`, G1e).
    Span(Vec<RecordBatch>, Span),
    /// First rows kept from the change (`top.rs`): the view's query over the rows commits added, alone.
    Top(Top, Vec<RecordBatch>),
    /// Counts of distinct values kept from the rows commits added (`counted.rs`): what came to each group.
    Counted(Counted, Vec<RecordBatch>),
    /// The view's new rows, which go on from its last ones (`goes_on.rs`).
    On(Vec<RecordBatch>),
}

impl Work {
    /// The keys whose rows of view `r` a run of this work reads and replaces: its own, or those its first rows are kept by (a view run
    /// whole has none of its own).
    fn by<'a>(&'a self, r: &'a Rerun) -> &'a [String] {
        match self {
            Work::Top(t, _) => &t.by,
            _ => &r.keys,
        }
    }
}

/// Do `tables` still hold whole what commits after `d` changed (none of it compacted away since: `past::kept_since`)? For a
/// GROUP BY over joins (`joined`), whose steps read each table as of `d` (`query::session_as_of`), each must also be
/// readable as of `d` (`past::as_of`: not made since, and, keyed, keeping its past), else its run works every key out.
pub(crate) async fn whole(lake: &Lake, tables: &[String], d: u64, joined: bool) -> Result<bool> {
    for t in tables {
        let meta: TableMeta = lake.cat.get(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
        if crate::past::kept_since(&meta).is_some_and(|(kept, _)| kept > d) || (joined && !crate::past::as_of(&meta, d)) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Is a view kept by key behind its changes at `at` (the log's end a RENAME takes) in the tables it reads that `renamed` names
/// (its old names): its last run (`done`, its producer's mark) is below `at` and one of those tables changed since? Such a view's
/// rename is carried, and its rewritten view works every key out once (`ran_before`, `Rerun::renamed`).
pub(crate) async fn behind(lake: &Lake, entry: &str, v: &View, at: u64, renamed: &[&str]) -> Result<bool> {
    if v.rerun.is_none() {
        return Ok(false);
    }
    let done: Option<u64> = lake.cat.get(&producer_key(&producer(crate::views::job_id(entry, v)))).await?;
    if done.is_some_and(|d| d >= at) {
        return Ok(false);
    }
    let tables: Vec<String> = follows(v).into_iter().filter(|t| renamed.contains(&t.as_str())).collect();
    if tables.is_empty() {
        return Ok(false);
    }
    moved_since(lake, done.unwrap_or(0), at, &tables).await
}

/// Is a run's last `done` before a RENAME it hasn't run since (`Rerun::renamed`)? Its changes then are under the old name, which
/// it doesn't read, so it works every key out (`to_run`, `versions::run`). A first run (`done` None) works every key out anyway.
pub(crate) fn ran_before(r: &Rerun, done: Option<u64>) -> bool {
    r.renamed.is_some_and(|n| done.is_some_and(|d| d < n))
}

/// What a run as of `now` has to work out, from its last run's `done`: None when nothing (no run, no
/// commit); else what commits (done, now] call for (`Work`), and why, as the run says it: a view kept by key whose change
/// keeps no first rows goes from the change or whole by what each reads (`rules_of_change::pick`, G1d); a GROUP BY over joins
/// from the keys its steps touch, or whole where they can't read its change exactly or would read past three quarters of a
/// whole run (`by_steps`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn to_run(lake: &Lake, view: &str, v: &View, r: &Rerun, done: Option<u64>, now: u64, fresh: bool, due: bool) -> Result<Option<(Work, String)>> {
    if ran_before(r, done) {
        // (its changes are under the old name)
        return Ok(Some((Work::Every, "its last run came before a rename it hasn't run since: every key worked out again".into())));
    }
    let added_to = |w: Work| {
        let how = if let Work::On(_) = &w { "they go on from the last ones" } else { "first rows kept from the change" };
        (w, format!("rows only added since its last run: {how}"))
    };
    Ok(Some(match (done, &r.full) {
        (Some(d), Some(f)) if !fresh => {
            if !due && !moved_since(lake, d, now, &f.reads).await? {
                return Ok(None); // (nothing it reads changed: no run, no commit)
            }
            let top = match !f.timed && r.top != Some(false) && whole(lake, &f.reads, d, false).await? {
                true => added(lake, view, v, r, d, now).await?,
                false => None,
            };
            match top {
                Some(w) => added_to(w),
                None => (Work::Every, r.reason.clone()), // (its way: whole)
            }
        }
        (Some(d), None) => {
            let tables = follows(v);
            if !whole(lake, &tables, d, false).await? {
                return Ok(Some((Work::Every, "what changed since its last run is no longer whole in its tables (compacted since): every key worked out again".into())));
            }
            // (what changed, and what each way reads, from the records: `moved_since`'s segments first)
            let (moved, change, filed_out, holds) = sized(lake, view, &tables, d, now).await?;
            if !moved {
                return Ok(None); // (nothing it reads changed: no run, no commit)
            }
            let kept = match added(lake, view, v, r, d, now).await? {
                Some(w) => Some(added_to(w)),
                None => counted(lake, view, v, r, d, now, &change).await.unwrap_or_else(|e| {
                    eprintln!("materialized view {view}: {e:#}: its groups are worked out from its table"); // (which says so again where it can't be read)
                    None
                }).map(|w| (w, "its counts of distinct values kept from the rows that came and went since its last run".to_string())),
            };
            match kept {
                Some(w) => w,
                None => {
                    // (a WHERE under its keys may leave the rows written out of every key: then they count once,
                    // `Change::cut`, from a plan made only when the change would run whole)
                    let change = match crate::rules_of_change::pick(&change).0 {
                        Pick::Whole => Change { cut: cuts_keys(lake, v, now).await?, ..change },
                        Pick::Change => change,
                    };
                    // (a GROUP BY over joins whose weighing is held off, or whose change alone would cost more to weigh than it
                    // may: whole, its query not planned nor its change weighed, P8: `Timings::unweighed`)
                    let picked = crate::rules_of_change::pick(&change);
                    let held = match picked.0 {
                        Pick::Change if !r.joins.is_empty() => timings(lake, view, r, Timings::unweighed).flatten(),
                        _ => None,
                    };
                    match (picked, held) {
                        ((Pick::Whole, why), _) => (Work::Every, why),
                        (_, Some(held)) => (Work::Every, held),
                        ((Pick::Change, why), None) => {
                            let ctx = run_session(lake, v, now).await?;
                            let plan = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.into_unoptimized_plan();
                            if over_joins(&plan) {
                                // (a GROUP BY over joins: its change taken a table a step, J8 piece 2; the scope is bound
                                // first, so no lock on the session's state is held across the await)
                                let scope = crate::rights::Scope::of_session(ctx.state_ref().read().config());
                                // (its last run here from its keys a tenth slower than its last whole one: whole, until
                                // `AGAIN` whole runs since, F5 item 4b)
                                match slower(lake, view, r) {
                                    Some(why) => (Work::Every, why),
                                    None => Box::pin(by_steps(lake, view, v, r, d, now, filed_out, change, &holds, &scope)).await?,
                                }
                            } else {
                                match or_whole(touched_in(lake, v, &ctx, &plan, d, now, true).await)? {
                                    // (a table it reads moved past `d` as the run read it, and keeps no past to read it as it was:
                                    // whole, never an empty change, F1 item 5)
                                    None => (Work::Every, "a table it reads could not be read as of its last run (it moved meanwhile): every key worked out again".into()),
                                    Some((keys, Some(s))) => {
                                        let why = format!("{why}; {}", s.said());
                                        (Work::Span(keys, s), why)
                                    }
                                    Some((keys, None)) => (Work::Keys(keys, None), why),
                                }
                            }
                        }
                    }
                }
            }
        }
        (None, _) => (Work::Every, "its first run: every row worked out".into()),
        (Some(_), Some(_)) => (Work::Every, "a timed run, nothing new here: run whole".into()),
    }))
}

/// What a run of a GROUP BY over joins kept by key works out once its change is picked (J8 piece 2): the keys its steps
/// touch (`touched_joined`), or every key, and why. Every key where its steps can't read its change exactly: it follows
/// no table it joins, one can't be read as it was at its last run (`whole`: made since, or keyed with no past kept),
/// another engine's commit took rows out of one since (`filed_out`, F1 item 6), one moved as the run read it (40001,
/// F1 item 5), or the join rule can't take a step (`step_keys`). And where a run from its keys would read past three
/// quarters of a whole run (`rules_of_change::pick`, F5): besides `change` (`sized`'s), a keyed table's change, read whole as it was
/// and as it is (`moved_rows`); then what its steps read beside it and its work-out (`joined_reads`), from its change's
/// spans as the records bound them (`of_records`, J8 P9), no row read. The change is read once, by the run from
/// its keys; a run sent whole reads none of it to weigh it but its log's part, and that only where it is little.
#[allow(clippy::too_many_arguments)]
async fn by_steps(lake: &Lake, view: &str, v: &View, r: &Rerun, d: u64, now: u64, filed_out: bool, change: Change, holds: &[Held], scope: &crate::rights::Scope) -> Result<(Work, String)> {
    let every = |w: &str| (Work::Every, format!("{w}: every key worked out again"));
    if r.joins.is_empty() {
        return Ok(every("its query reads a join of tables it wasn't made to follow"));
    }
    let tables = follows(v);
    if !whole(lake, &tables, d, true).await? {
        return Ok(every("a table it joins can't be read as it was at its last run (made since, or keyed with no past kept)"));
    }
    if filed_out {
        // (another engine took files out of a table it joins, or rows out of their files: those rows are in no
        // `$deleted`, so a step's read as of `d` lacks them, F1 item 6)
        return Ok(every("another engine's commit took rows out of a table it joins since its last run"));
    }
    // (what a run from its keys reads besides the change, from the records: first without reading the change, a keyed
    // table's change counted whole as it was and as it is)
    // (cuts that can't be worked out on the view's shape as of now, say a table it reads that it doesn't follow: whole, as
    // a change it can't read is; `work_plan` keeps failing the run, and the next pick lands here)
    let (c, names) = match joined_cuts(lake, v, now, scope).await {
        Ok(cut) => cut,
        Err(e) => return Ok(every(&format!("its joins can't be cut as it was made ({e:#})"))),
    };
    // (each one's `held` as `sized` read it for this run, `holds`, in `tables`' order: `joined_cuts` names only tables it follows)
    let counts = names.iter().map(|n| tables.iter().position(|t| t == n).and_then(|i| holds.get(i).copied())).collect::<Option<Vec<_>>>()
        .context("a table it joins that its run's sizes miss")?;
    let segments = lake.cat.segments(&seg_key(d + 1), &seg_key(now + 1)).await?;
    let steps = steps_in(v, &segments);
    let mut keyed = 0_u64;
    for (l, name) in names.iter().enumerate() {
        if counts[l].keyed && steps.order.contains(name) {
            keyed = keyed.saturating_add(2_u64.saturating_mul(overlapping(lake, name, &counts[l], &[]).await?));
        }
    }
    let first = Change { others: keyed, cut: true, ..change };
    if let (Pick::Whole, why) = crate::rules_of_change::pick(&first) {
        timings(lake, view, r, |t| t.weighed(true, None));
        return Ok((Work::Every, why));
    }
    // (J8 P9: weighed from the change's spans as the records bound them, no row read. Stage 1 says nothing of the log's
    // rows; a pick from its keys there stands (the rows' spans are within, so their reads are too), and the change is read
    // once, as the run's own. Stage 2, where stage 1 runs whole and the log holds some of the change: the log's rows spanned
    // from this node's kept tail, which the whole run reads next, unless reading them costs more than it may (`weighable`,
    // `Timings::costly`).)
    let weigh = |spans: Vec<Option<Spans>>| {
        let (c, names, counts) = (&c, &names, &counts);
        async move {
            let (others, at_keys) = joined_reads(lake, c, names, counts, &spans).await?;
            anyhow::Ok(Change { others: keyed.saturating_add(others), at_keys, ..first })
        }
    };
    let spans = |tail: bool| change_spans(lake, &c, &names, &segments, &steps, d, now, tail);
    let (first_spans, logged) = spans(false).await?;
    let (mut pick, mut why) = crate::rules_of_change::pick(&weigh(first_spans).await?);
    let mut read = None;
    if pick == Pick::Whole && logged > 0 {
        let held_off = timings(lake, view, r, |t| t.costly(logged)).flatten().or_else(|| match crate::rules_of_change::weighable(logged, &first) {
            (Pick::Whole, why) => Some(why),
            (Pick::Change, _) => None,
        });
        match held_off {
            Some(held) => why = held,
            None => {
                let took = Instant::now();
                (pick, why) = crate::rules_of_change::pick(&weigh(spans(true).await?.0).await?);
                read = Some((took.elapsed(), logged));
            }
        }
    }
    timings(lake, view, r, |t| t.weighed(pick == Pick::Whole, read));
    if pick == Pick::Whole {
        return Ok((Work::Every, why));
    }
    let Some(moved) = or_whole(moved_of(lake, &steps, d, now, scope).await)? else {
        return Ok(every("a table it reads could not be read as of its last run (it moved meanwhile)"));
    };
    Ok(match or_whole(stepped(lake, v, d, now, &steps, moved, &c, &names, scope).await)? {
        None => every("a table it reads could not be read as of its last run (it moved meanwhile)"),
        Some(None) => every("a step of its change can't be taken through its joins (a table read on both sides of one)"),
        Some(Some(keys)) => (Work::Keys(keys, Some(counts.iter().map(|h| h.filed + h.rest).collect())), why),
    })
}

/// Each of `c`'s tables' change (`done`, `now`] as its records bound it (`of_records`, its log's part from the kept
/// tail where `tail`), in `names`' order: None where it takes no step (`steps_in`: no commit of `segments` moved it, and with
/// no file taken out, `filed_out`, a commit that moved it put rows of it in or out); and
/// the rows of their logs a second stage spans (`of_records`').
#[allow(clippy::too_many_arguments)]
async fn change_spans(lake: &Lake, c: &Cuts, names: &[String], segments: &[(String, Arc<Segment>)], steps: &Steps, done: u64, now: u64, tail: bool) -> Result<(Vec<Option<Spans>>, u64)> {
    let (mut spans, mut logged) = (vec![], 0_u64);
    for (l, name) in names.iter().enumerate() {
        spans.push(match steps.order.contains(name) {
            true => {
                let (s, rows) = of_records(lake, name, &asked(c, l), done, now, segments, tail).await?;
                logged = logged.saturating_add(rows);
                Some(s)
            }
            false => None,
        });
    }
    Ok((spans, logged))
}

/// Each of `c`'s tables' change as `moved_of` read it (`moved`, in `steps`' order), spanned from its rows (`Spans::of_rows`),
/// in `names`' order: None where it has no row. What the records' spans are held to (J8 P9).
#[cfg(test)]
fn rows_spans(c: &Cuts, names: &[String], steps: &Steps, moved: &[Vec<RecordBatch>]) -> Vec<Option<Spans>> {
    names.iter().enumerate().map(|(l, n)| {
        let rows = steps.order.iter().position(|t| t == n).map_or(&[][..], |i| &moved[i][..]);
        rows.iter().any(|b| b.num_rows() > 0).then(|| Spans::of_rows(rows, &asked(c, l)))
    }).collect()
}

/// J8 P9 (tests): what a weighing of view `view`'s change (`done`, `now`] makes of it, as `by_steps` does: its joins'
/// tables (`joined_cuts`' order); their changes' spans from the records at stage 1 and stage 2 (`change_spans`) and from
/// the rows (`rows_spans`), and what each weighs (`joined_reads`: others, at_keys); and the change's rows in the log.
#[cfg(test)]
pub(crate) struct Weighed {
    pub(crate) tables: Vec<String>,
    pub(crate) spans: [Vec<Option<Spans>>; 3],
    pub(crate) reads: [(u64, u64); 3],
    pub(crate) logged: u64,
}

#[cfg(test)]
pub(crate) async fn weighed_ways(lake: &Lake, view: &str, done: u64, now: u64, scope: &crate::rights::Scope) -> Result<Weighed> {
    let v: View = lake.cat.get(&crate::views::view_key(view)).await?.context("no view")?;
    let (c, names) = joined_cuts(lake, &v, now, scope).await?;
    let counts = held(lake, &names.iter().map(String::as_str).collect::<Vec<_>>(), now).await?;
    let segments = lake.cat.segments(&seg_key(done + 1), &seg_key(now + 1)).await?;
    let steps = steps_in(&v, &segments);
    let (first, logged) = change_spans(lake, &c, &names, &segments, &steps, done, now, false).await?;
    let second = change_spans(lake, &c, &names, &segments, &steps, done, now, true).await?.0; // (before any read keeps a tail)
    let moved = moved_of(lake, &steps, done, now, scope).await?;
    let spans = [first, second, rows_spans(&c, &names, &steps, &moved)];
    let mut reads = [(0, 0); 3];
    for (read, s) in reads.iter_mut().zip(&spans) {
        *read = joined_reads(lake, &c, &names, &counts, s).await?;
    }
    Ok(Weighed { tables: names, spans, reads, logged })
}

/// The tables whose change a GROUP BY over joins kept by key takes a step each (`Steps`, F3): those it follows that a
/// commit of `segments` moved, in `follows`' order, its source first.
fn steps_in(v: &View, segments: &[(String, Arc<Segment>)]) -> Steps {
    Steps { order: follows(v).into_iter().filter(|t| segments.iter().any(|(_, s)| moved(s, t))).collect() }
}

/// The columns of table `i` of `c` whose spans its weighing and its steps take (`meets`, `joined_reads`): those
/// `Cuts::links` hold equal to another table's, and those a key cuts it by.
fn asked(c: &Cuts, i: usize) -> Vec<String> {
    let mut out: Vec<String> = c.links.iter().flatten().filter(|(t, _)| *t == i).map(|(_, col)| col.clone()).collect();
    out.extend(c.cuts.iter().filter(|x| x.leaf == c.leaves[i]).filter_map(|x| match &x.column {
        Expr::Column(col) => Some(col.name.clone()),
        _ => None,
    }));
    out.sort();
    out.dedup();
    out
}

/// A changed table's change as a GROUP BY over joins weighs and steps it (`joined_reads`, `meets`): for each column asked
/// (its SQL name), the least and greatest of its values, or None where that is no range a scan prunes by (`spanned`'s
/// rule: a NULL, a float, no order, no row) or can't be told. From the change's rows (`of_rows`), or bounded from the
/// records (`of_records`, J8 P9): each column's span then holds its rows' span or is None, so a weighing from the records
/// reads at least what one from the rows does (`overlapping` only grows as a near widens, and is most with none).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Spans(HashMap<String, Option<(ScalarValue, ScalarValue)>>);

impl Spans {
    /// `columns`' spans in a change's `rows` (`spanned`).
    fn of_rows(rows: &[RecordBatch], columns: &[String]) -> Spans { Spans(columns.iter().map(|c| (c.clone(), spanned(rows, c))).collect()) }

    /// Column `column`'s span, None where it has none or wasn't asked.
    pub(crate) fn get(&self, column: &str) -> Option<(ScalarValue, ScalarValue)> { self.0.get(column).cloned().flatten() }

    /// Whether these spans hold `rows`' (the bound, tests): each column's span holds theirs or is None, and is None where
    /// theirs is.
    #[cfg(test)]
    pub(crate) fn holds(&self, rows: &Spans) -> bool {
        rows.0.keys().all(|c| match (self.get(c), rows.get(c)) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some((lo, hi)), Some((a, b))) => lo <= a && b <= hi,
        })
    }
}

/// Table `t`'s change (done, now] bounded from the records, no data file opened (J8 P9): each asked column's span over the
/// parts that may hold its rows, or None as the rows' would be or the parts can't tell (one that may hold a NULL in it,
/// `nulls` None or naming it; one with no range of it; a float, or a type of no order). A read as of `now` reads its files
/// now with its log to `now` (`past::in_snapshot`), so the parts are: its files and sealed manifests now whose `_version`
/// range meets (done, now] (an adopted file: its lineage's version; one with no versions kept, any); `{t}$deleted`'s alike
/// from `done` on, the old versions taken out in the window and those of rows a commit since `now` took out, which that read
/// brings back from there; and each one's log past its files' mark, which at stage 1 (`tail` false) says nothing, each
/// column None, no row read, and at stage 2 is this node's kept tail's rows of those commits (`query::kept_tail`, which a
/// whole run's read takes next), or where it keeps none, those commits' rows as the log holds them (`log_rows`).
///
/// A part that may also hold rows from before `done` (a tier round filed them with the change's, a merge rewrote files
/// together) is at stage 2 spanned from what put the change there instead: the window's segments a tier round filed, as the
/// log holds them, and the files its commits added, by their bounds. A view run again holds the log from its last run on
/// (`floor`), so those segments are there. Where no tier round filed any of the window's rows, the files its commits added
/// hold them all (a merge put one with older files), so stage 1 sets such a part aside too, nothing read.
///
/// A keyed table's change is its commits' rows in the window, file commits' too, whose keys `moved_rows` takes: the files its
/// commits added and, where a tier round filed some of the window, the files whose versions meet it, by their bounds; its log
/// past its files' mark as an append table's. Its other columns None (`overlapping` reads a keyed table whole whatever its
/// near; an old row's other values lie outside the change's range). No file of a table is read.
///
/// And the log rows that stage 2 spans (by the segments' counts, none read): what `weighable` and `Timings::costly` price.
async fn of_records(lake: &Lake, t: &str, columns: &[String], done: u64, now: u64, segments: &[(String, Arc<Segment>)], tail: bool) -> Result<(Spans, u64)> {
    type Span = Option<(ScalarValue, ScalarValue)>;
    let meta = lake.cat.meta(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
    let types = crate::answer::schema(&meta.sql_columns())?;
    let typed: Vec<(&String, Option<DataType>)> = columns.iter().map(|c| {
        let ty = types.field_with_name(c).ok().map(|f| f.data_type().clone());
        (c, ty.filter(|ty| crate::manifest::orderable(ty) && !ty.is_floating()))
    }).collect();
    let mut parts: Vec<Vec<Span>> = vec![vec![]; columns.len()];
    let keyed: Vec<&str> = meta.key.iter().map(|c| meta.name_of(c)).collect();
    // (each table its rows come from, the last commit whose rows count, and the log's segments after `now` it reads too)
    let mut tables = vec![(t.to_string(), meta.clone(), now, vec![])];
    if meta.changed && keyed.is_empty() {
        if let Some(gone) = lake.cat.meta(&table_key(&crate::sys::deleted(t))).await? {
            let later = lake.cat.segments(&seg_key(now + 1), "s0").await?; // ("s0" sorts right after every "s/…")
            tables.push((crate::sys::deleted(t), gone, u64::MAX, later));
        }
    }
    let numbered = |k: &str| k.get(2..).and_then(|n| n.parse::<u64>().ok());
    let rows_in = |s: &Segment, name: &str| s.parts.get(name).map_or(0, |p| p.iter().map(|x| x.2).sum::<u64>());
    let mut logged = 0_u64;
    for (name, m, end, later) in &tables {
        let one = |part: &dyn crate::bounds::Ranged, nulls: Option<&Vec<String>>, i: usize| -> Span {
            let (c, ty) = &typed[i];
            let stored = m.stored(c)?;
            nulls.filter(|n| !n.iter().any(|x| x == stored))?;
            part.range(stored, ty.as_ref()?).filter(|(lo, hi)| !lo.is_null() && !hi.is_null())
        };
        let push = |parts: &mut Vec<Vec<Span>>, part: &dyn crate::bounds::Ranged, nulls: Option<&Vec<String>>| {
            for (i, p) in parts.iter_mut().enumerate() {
                p.push(one(part, nulls, i));
            }
        };
        // (the window's commits, and of them those a tier round has filed, below its files' mark, and those past it)
        let window = || segments.iter().chain(later).filter(|(k, _)| numbered(k.as_str()).is_some_and(|n| n <= *end));
        let filed = || window().filter(|(k, _)| numbered(k.as_str()).is_some_and(|n| n <= m.tiered));
        let logs = || window().filter(|(k, _)| numbered(k.as_str()).is_some_and(|n| n > m.tiered));
        // (a part may also hold rows from before `done`, filed with the change's: a tier round files the log past an older
        // mark, a merge rewrites files together. Its bounds then are wider than the change's: at stage 2 its share of the
        // change is spanned from what put it there, the segments of the window a tier round filed (log rows, read as the
        // log holds them) and the files its commits added (their bounds), which between them hold every row the window
        // wrote, L1 12-13 M1. One with no versions kept may be such a part)
        let across = |part: &dyn crate::bounds::Ranged| part.longs(VERSION).is_none_or(|(lo, _)| lo <= done as i64);
        // (such a part is set aside at stage 2, and at stage 1 too where no tier round filed any of the window's rows: then
        // the files its commits added hold them all, a merge having put them there, and bound it with no read, L1 12-13)
        let filed_count: u64 = filed().map(|(_, s)| rows_in(s, name)).sum();
        let aside = tail || filed_count == 0;
        let mut straddled = false;
        if keyed.is_empty() {
            for f in &m.files {
                let (meets, wide) = match &f.lineage {
                    Some(l) => (l.version > done && l.version <= *end, false),
                    None => (in_window(f, done, *end), across(f)),
                };
                if meets {
                    straddled |= wide;
                    if !(wide && aside) {
                        push(&mut parts, f, f.nulls.as_ref());
                    }
                }
            }
            if m.sealed.is_some() {
                for man in crate::query::facts(lake, m, false).await?.manifests.iter().filter(|x| in_window(*x, done, *end)) {
                    let wide = across(man);
                    straddled |= wide;
                    if !(wide && aside) {
                        push(&mut parts, man, man.nulls.as_ref());
                    }
                }
            }
        } else if filed_count > 0 {
            // (a keyed table's commits a tier round has filed: their keys within the files whose versions meet the window,
            // by those files' bounds, no row of them read, L1 12-13 M2)
            for f in m.files.iter().filter(|f| f.lineage.as_ref().map_or(in_window(*f, done, *end), |l| l.version > done && l.version <= *end)) {
                push(&mut parts, f, f.nulls.as_ref());
            }
        }
        // (the files the window's commits added: their bounds, as a keyed table's keys or a part filed across the window's)
        if straddled || !keyed.is_empty() {
            for d in window().filter_map(|(_, s)| s.files.get(name.as_str())).flat_map(|f| &f.added) {
                push(&mut parts, d, d.nulls.as_ref());
            }
        }
        let filed_rows: u64 = if straddled { filed_count } else { 0 };
        let past: u64 = logs().map(|(_, s)| rows_in(s, name)).sum();
        logged = logged.saturating_add(past).saturating_add(filed_rows);
        // (the log's rows: past its files' mark from this node's kept tail, which a whole run's read takes next, or where
        // it keeps none, as the log holds them; and the ones a tier round filed into a part across the window, as the log
        // holds them. Nothing read at stage 1)
        let mut reads: Vec<Vec<RecordBatch>> = vec![];
        if past > 0 {
            reads.push(match tail {
                false => vec![],
                true => {
                    let upto = logs().filter_map(|(k, _)| numbered(k.as_str())).max().unwrap_or(now).max(now);
                    match crate::query::kept_tail(lake, m, name, done.max(m.tiered), upto).await? {
                        Some(rows) => rows,
                        None => log_rows(lake, name, logs()).await?,
                    }
                }
            });
        }
        if filed_rows > 0 && tail {
            // (at stage 1 the part across the window, pushed above, bounds them)
            reads.push(log_rows(lake, name, filed()).await?);
        }
        for rows in reads {
            let rows: Vec<RecordBatch> = rows.into_iter().filter(|b| b.num_rows() > 0).collect();
            for (i, p) in parts.iter_mut().enumerate() {
                let (c, ty) = &typed[i];
                let span = match (rows.is_empty(), m.stored(c), ty) {
                    (false, Some(column), Some(ty)) => spanned(&rows, column).and_then(|(lo, hi)| Some((lo.cast_to(ty).ok()?, hi.cast_to(ty).ok()?))),
                    _ => None,
                };
                p.push(span);
            }
        }
    }
    let spans = Spans(columns.iter().zip(parts).enumerate().map(|(i, (c, p))| {
        let key = keyed.is_empty() || keyed.contains(&c.as_str());
        (c.clone(), (key && !p.is_empty() && typed[i].1.is_some()).then(|| widest(p)).flatten())
    }).collect());
    Ok((spans, logged))
}

/// Table `name`'s rows in `segments`' parts as the log holds them, to span them where this node keeps no tail of them, or
/// where a tier round filed them across the window (`of_records`): decoded (`Lake::segments_rows`, which keeps those past the
/// table's files' mark, the ones a whole run reads next), in their stored names, never conformed into a tail, which a whole
/// run it may send them to builds once itself.
async fn log_rows<'a>(lake: &Lake, name: &str, segments: impl Iterator<Item = &'a (String, Arc<Segment>)>) -> Result<Vec<RecordBatch>> {
    let segs: Vec<(u64, &Segment)> = segments.filter_map(|(k, s)| Some((k.get(2..)?.parse::<u64>().ok()?, s.as_ref()))).collect();
    let rows = lake.segments_rows(&segs, name, None).await?;
    Ok(rows.iter().flat_map(|r| r.iter().filter(|b| b.num_rows() > 0).cloned()).collect())
}

/// Whether a part (a file, a sealed manifest) may hold rows commits (`done`, `end`] wrote: its `_version` range meets that.
/// One with no versions kept may hold any.
fn in_window(part: &dyn crate::bounds::Ranged, done: u64, end: u64) -> bool {
    match part.longs(VERSION) {
        Some((lo, hi)) => hi > done as i64 && lo <= i64::try_from(end).unwrap_or(i64::MAX),
        None => true,
    }
}

/// `read`'s answer, or None where a table it read could not be read as of a run's last one (40001, `past::in_snapshot`: a
/// purge, a tier round or a file commit moved it meanwhile, and it keeps no past to read it as it was): that run works every
/// key out (`to_run`), never taking the change it couldn't read for an empty one (J8 piece 2, F1 item 5). Any other error
/// is the run's.
fn or_whole<T>(read: Result<T>) -> Result<Option<T>> {
    match read {
        Err(e) if crate::codes::of(&e) == "40001" => Ok(None),
        read => read.map(Some),
    }
}

/// What a view's run reads as: the node's own work, no request's.
fn own_work() -> crate::rights::Scope {
    crate::auth::Principal::node().scope.upkeep()
}

/// A session for view `v`'s query as of commit `now`.
async fn run_session(lake: &Lake, v: &View, now: u64) -> Result<SessionContext> {
    session_for(lake, &v.sql, "", Some(now), &own_work()).await
}

/// `plan`'s rows; under `PONDRA_TRACE_RERUN`, with each of its operators' rows and bytes on stderr as it ends (DataFusion's
/// own metrics, as `EXPLAIN ANALYZE` has them): the peaks a run's `peak_memory` is made of (J9), what each spilled and read,
/// and the rows its scans read in all (`scans_read`), which tools/bench/ivm_batches.py adds up over a run (J8's P8).
async fn collected(node: &crate::node_state::NodeState, ctx: &SessionContext, plan: LogicalPlan) -> Result<Vec<RecordBatch>> {
    Ok(rows_at(node, ctx, plan).await?.0)
}

/// `collected`'s rows, and the wall ms its `now()` read (`worked_out_at`). A run that ran out of memory runs once more
/// frugally, as a query does (`query::frugally`: hash joins as sort-merge joins, a ranking's top K by a sort, which spill),
/// so a view whose run outgrows the pool is not stale at every run (L7's 12-20 gate: Nexmark q9's top-N). The retry
/// reads at its own start, so its `now()` and its rows agree. A streaming window's refusal is not retried (`held.rs`).
async fn rows_at(node: &crate::node_state::NodeState, ctx: &SessionContext, plan: LogicalPlan) -> Result<(Vec<RecordBatch>, Option<u64>)> {
    crate::query::frugally(node, ctx, |ctx| {
        let plan = plan.clone();
        async move {
            let (state, plan) = ctx.execute_logical_plan(plan).await?.into_parts(); // (its state read, not copied)
            let at = state.execution_props().query_execution_start_time.and_then(|t| u64::try_from(t.timestamp_millis()).ok());
            Ok((rows_of(DataFrame::new(state, plan)).await?, at))
        }
    })
    .await
}

/// `collected`'s rows of a frame made.
async fn rows_of(frame: datafusion::prelude::DataFrame) -> Result<Vec<RecordBatch>> {
    if !crate::env::is_set("PONDRA_TRACE_RERUN") {
        return Ok(frame.collect().await?);
    }
    let task = Arc::new(frame.task_ctx());
    let physical = frame.create_physical_plan().await?;
    let rows = datafusion::physical_plan::collect(physical.clone(), task).await?;
    use datafusion::common::format::MetricCategory;
    let shown = Some(vec![MetricCategory::Rows, MetricCategory::Bytes]);
    eprintln!("rerun: a statement's operators, their rows and bytes\n{}", datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(physical.as_ref()).set_metric_categories(shown).indent(true));
    eprintln!("rerun: its scans read {} rows", scans_read(&physical));
    Ok(rows)
}

/// The rows `plan`'s leaves gave as it ran (their `output_rows`): what its scans read, past the files and batches they
/// skipped. A leaf that counts none (DataFusion's memory scan: a change held as batches, `VALUES`) reads what it holds.
fn scans_read(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
    match &plan.children()[..] {
        [] => plan.metrics().and_then(|m| m.output_rows()).unwrap_or_else(|| {
            use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
            StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new()).ok().and_then(|s| s.num_rows.get_value().copied()).unwrap_or(0)
        }),
        children => children.iter().map(|c| scans_read(c)).sum(),
    }
}

/// What a run of a view adds to the last one's rows by its query (`Adds::of`), when it fits the run: anything for a view run whole
/// (`whole`), which has no keys of its own; by its keys (`keys`) otherwise, and not through the tables they join (`joins`), each cut to
/// them already. The same answer at CREATE and at every run, so CREATE keeps it (`Rerun::top`).
fn fitting(plan: &LogicalPlan, whole: bool, keys: &[String], joins: &[String]) -> Option<Adds> {
    Adds::of(plan).filter(|a| whole || a.by() == keys && joins.is_empty())
}

/// A run's rows kept from the change (`Work::Top`, `Work::On`): the view's query over the rows commits (done, now] added to the one
/// table of those it reads that they changed, the others read as they are, when the view keeps first rows, or windows that go on
/// (`Adds::of`), that the table's new rows only add to (`top::grows_by`) and those commits only added rows. None when they deleted or replaced one, when
/// two tables changed (a new row of each may meet the other), when the view's rows aren't exactly its last run's (`exact_mark`:
/// a row there already would be added again), or the view is another.
async fn added(lake: &Lake, view: &str, v: &View, r: &Rerun, done: u64, now: u64) -> Result<Option<Work>> {
    if r.top == Some(false) || !exactly(lake, view, v, done).await? {
        return Ok(None); // (CREATE found nothing that fits: nothing to plan)
    }
    if timings(lake, view, r, Timings::skips) == Some(true) {
        return Ok(None); // (late rows lately, below)
    }
    let tables = follows(v);
    let segments = lake.cat.segments(&seg_key(done + 1), &seg_key(now + 1)).await?;
    let mut changed = tables.iter().filter(|t| segments.iter().any(|(_, s)| moved(s, t)));
    let (Some(table), None) = (changed.next(), changed.next()) else { return Ok(None) };
    let src: TableMeta = lake.cat.get(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    if unfollow(&src).is_some() {
        return Ok(None);
    }
    // (the tables it joins are read exactly as of this run: a row of a later commit there would be met again by the next one)
    let (sql, of) = (crate::sys::planned(&v.sql)?, table_ref(table));
    let ctx = match tables.len() {
        1 => run_session(lake, v, now).await?,
        _ => match or_whole(crate::query::session_as_of(lake, &sql, now, &own_work()).await)? {
            Some(ctx) => ctx,
            None => return Ok(None),
        },
    };
    let plan = crate::engine::sql(&ctx, &sql).await?.into_unoptimized_plan();
    let Some(adds) = fitting(&plan, r.full.is_some(), &r.keys, &r.joins).filter(|_| crate::top::grows_by(&plan, &of)) else { return Ok(None) };
    if changing(&plan).is_some() && crate::optimize::any_own_step(&plan, &mut |p| matches!(p, LogicalPlan::Join(_))) {
        return Ok(None); // (what is joined may differ from what it was)
    }
    let (rows, gone) = crate::jobs::change(lake, &crate::jobs::Input::commits(table, done, now)).await?;
    if let Some(g) = gone {
        if g.count().await? > 0 {
            return Ok(None); // (a row deleted or replaced: the next one up is in the table alone)
        }
    }
    let rows = rows.into_unoptimized_plan();
    let over_rows = |p: &LogicalPlan| cut_read(p, &of, &|read: &LogicalPlan| in_place_of(read, &rows));
    let top = match adds {
        Adds::First(top) => top,
        Adds::On(on) => {
            let Some(new) = gone_on(lake, view, &on, (&ctx, &plan), over_rows(crate::goes_on::beneath(&plan).context("windows")?)?).await? else {
                timings(lake, view, r, |t| t.weighed(true, None)); // (late rows: the next runs don't look, 1, 2, 4 … of them)
                return Ok(None);
            };
            timings(lake, view, r, |t| t.weighed(false, None));
            #[cfg(test)]
            FROM_CHANGE.lock().unwrap().insert(r.id.clone());
            return Ok(Some(Work::On(new)));
        }
    };
    let first = match Top::beneath(&plan) {
        // (a window's: the rows under it read, and each key's first counted from them, not sorted whole by the window)
        Some((under, shown)) => {
            let input = collected(&lake.node, &ctx, over_rows(&under)?).await?;
            vec![top.rows(&Arc::new(peeled(&plan).schema().as_arrow().clone()), &input, &shown)?]
        }
        None => collected(&lake.node, &ctx, over_rows(&plan)?).await?,
    };
    #[cfg(test)]
    FROM_CHANGE.lock().unwrap().insert(r.id.clone());
    Ok(Some(Work::Top(top, first)))
}

/// The rows a view that goes on (`on`, its query planned as `plan` in `ctx`) gains by `came`, the rows that came under its windows: read
/// with the last few of their keys' in the view. None where one is not past its key's last.
async fn gone_on(lake: &Lake, view: &str, on: &GoesOn, (ctx, plan): (&SessionContext, &LogicalPlan), came: LogicalPlan) -> Result<Option<Vec<RecordBatch>>> {
    let came = collected(&lake.node, ctx, LogicalPlanBuilder::from(came).project(on.came(plan)?)?.build()?).await?;
    if came.iter().all(|b| b.num_rows() == 0) {
        return Ok(Some(vec![]));
    }
    let touched = match on.by.is_empty() {
        true => None,
        false => Some(scan(distinct_keys(&on.by, &on.keys(plan, &came)?).await?)?),
    };
    let (rows, theirs) = kept_rows(lake, view, &on.by, touched.as_ref(), lake.visible()).await?;
    let last = collected(&lake.node, &rows, on.last(plan, theirs)?).await?;
    let Some(both) = on.both(plan, &came, &last)? else { return Ok(None) };
    let sum = datafusion::execution::FunctionRegistry::udaf(ctx, "sum")?;
    let next = on.next(plan, ctx.read_batches(both)?.into_unoptimized_plan(), &sum)?;
    Ok(Some(collected(&lake.node, ctx, next).await?))
}

/// A run's counts of distinct values kept from the change (`counted.rs`): what the rows commits (done, now] added and took away come
/// to in each group. None when the view is another, when its rows aren't exactly its last run's (`exact_mark`), when so many moved that
/// its groups are as well worked out from the table (`counted::pays`), or when rows went that it can't take back.
async fn counted(lake: &Lake, view: &str, v: &View, r: &Rerun, done: u64, now: u64, change: &Change) -> Result<Option<Work>> {
    if r.counted == Some(false) || r.full.is_some() || !crate::counted::pays(change.wrote + change.took, change.tables, 1) {
        return Ok(None);
    }
    if !exactly(lake, view, v, done).await? {
        return Ok(None);
    }
    let scope = own_work();
    let (sql, input) = (crate::sys::planned(&v.sql)?, crate::jobs::Input::commits(&v.source, done, now));
    let ctx = crate::query::session_as_of(lake, &sql, now, &scope).await?;
    kept_as_written(&ctx);
    let plan = crate::engine::sql(&ctx, &sql).await?.into_unoptimized_plan();
    let Some(c) = r.counts(&plan).filter(|c| crate::counted::pays(change.wrote + change.took, change.tables, c.sets.len())) else { return Ok(None) };
    let partial = c.partial(&lake.cat.get(&table_key(view)).await?.context("view without table")?);
    // (what came and went is read exactly: a row of a later commit would count as one that was there. A row that came and went in
    // between is in both where the log's commits are read one by one, and in one of them where files are)
    let few = crate::jobs::few(lake, &input).await?;
    if change.took > 0 && !(few && crate::views::subtracts(&partial) && !filed(lake, &v.source, done, now).await?) {
        return Ok(None);
    }
    let (rows, gone) = match few {
        true => crate::jobs::change(lake, &input).await?,
        false => self::change(lake, &v.source, done, now, &scope).await?,
    };
    let (rows, gone, of) = (rows.into_unoptimized_plan(), gone.map(DataFrame::into_unoptimized_plan), table_ref(&v.source));
    let over = async |rows: &LogicalPlan, p: &LogicalPlan| -> Result<Vec<RecordBatch>> {
        let p = cut_read(p, &of, &|read: &LogicalPlan| in_place_of(read, rows))?;
        Ok(collected(&lake.node, &ctx, p).await?.into_iter().filter(|b| b.num_rows() > 0).collect())
    };
    let mut moved = over(&rows, &c.rest).await?;
    if let Some(gone) = &gone {
        let took = over(gone, &c.rest).await?;
        if !took.is_empty() && change.took == 0 {
            return Ok(None); // (its records said none)
        }
        moved.extend(took.iter().map(|b| crate::views::negated(b, &partial)).collect::<Result<Vec<_>>>()?);
    }
    for set in &c.sets {
        let came = over(&rows, &set.pairs).await?;
        let went = match &gone {
            Some(gone) => over(gone, &set.pairs).await?,
            None => vec![],
        };
        let keys = came.iter().chain(&went).map(|b| Ok(b.project(&(0..=c.by.len()).collect::<Vec<_>>())?)).collect::<Result<Vec<_>>>()?;
        if !keys.is_empty() {
            let now = collected(&lake.node, &ctx, to_touched(&set.pairs, &of, &scan(keys)?)?).await?;
            moved.extend(set.news(lake, &c.by, came, went, now).await?);
        }
    }
    #[cfg(test)]
    FROM_CHANGE.lock().unwrap().insert(r.id.clone());
    Ok(Some(Work::Counted(c, moved)))
}

/// Did commits (done, now] put files in `table` or take rows out of its files, past what the log holds of them?
async fn filed(lake: &Lake, table: &str, done: u64, now: u64) -> Result<bool> {
    Ok(lake.cat.segments(&seg_key(done + 1), &seg_key(now + 1)).await?.iter().any(|(_, s)| s.files.contains_key(table)))
}

/// The touched keys as a scan (`scan`), and whether there are none (only the run's progress moves). A run of first rows
/// kept from the change touches the keys of the rows the change added (all of the view's rows, kept without a key).
pub(crate) async fn as_scan(work: &Work) -> Result<(Option<Touched>, bool)> {
    let keys = match work {
        Work::Every => return Ok((None, false)),
        Work::Keys(t, _) | Work::Span(t, _) => t.clone(),
        Work::Top(_, came) | Work::Counted(_, came) if came.iter().all(|b| b.num_rows() == 0) => return Ok((None, true)),
        Work::On(new) => return Ok((None, new.iter().all(|b| b.num_rows() == 0))),
        Work::Top(t, _) if t.by.is_empty() => return Ok((None, false)),
        // (no key is there twice: 2 million of them were made distinct at every step beside a load, 0.2 to 2 s)
        Work::Top(t, added) if t.one_a_key() => added.iter().map(|b| as_keys(&t.by, b)).collect::<Result<Vec<_>>>()?,
        Work::Top(t, added) => distinct_keys(&t.by, added).await?,
        Work::Counted(c, came) => distinct_keys(&c.by, came).await?,
    };
    let scanned = match keys.iter().all(|b| b.num_rows() == 0) {
        true => None,
        false => Some(scan(keys)?),
    };
    // (a span's run reads and works out its keys' rows within it: `restrict`, `old_rows`)
    let scanned = scanned.map(|t| match work {
        Work::Span(_, s) => Touched { span: Some(s.clone()), ..t },
        Work::Keys(_, rows) => Touched { rows: rows.clone(), ..t },
        _ => t,
    });
    let none = scanned.is_none();
    Ok((scanned, none))
}

/// The columns `by` of `rows` as a run's touched keys are named, each with its mark (a JSONB's `1.0` and `1` are one key).
fn as_keys(by: &[String], rows: &RecordBatch) -> Result<RecordBatch> {
    let b = rows.project(&by.iter().map(|k| rows.schema().index_of(k)).collect::<Result<Vec<_>, _>>()?)?;
    let fields = b.schema().fields().iter().enumerate().map(|(i, f)| f.as_ref().clone().with_name(format!("__k{i}")).with_nullable(true)).collect::<Vec<_>>();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec())?)
}

/// The keys `by` of `rows`, each once, as a run's touched ones are named.
async fn distinct_keys(by: &[String], rows: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let rows = rows.iter().filter(|b| b.num_rows() > 0).map(|b| as_keys(by, b)).collect::<Result<Vec<_>>>()?;
    Ok(SessionContext::new().read_batches(rows)?.distinct()?.collect().await?)
}

/// What a run as of `now` changes: the rows worked out, the version of the view's rows it compared
/// them with (`seen`), the view's table then, what came out different (`diff`), and the wall ms its work-out's `now()`
/// read, where it worked rows out (`worked_out_at`).
#[allow(clippy::too_many_arguments)]
async fn changes(lake: &Lake, view: &str, v: &View, r: &Rerun, now: u64, work: &Work, scanned: Option<&Touched>, none: bool, tr: &(dyn Fn(&str) + Sync)) -> Result<(Vec<RecordBatch>, u64, TableMeta, (RecordBatch, RecordBatch), Option<u64>)> {
    let (new, at_ms) = match (none, work) {
        (true, _) | (_, Work::Top(..) | Work::Counted(..)) => (vec![], None), // (first rows, counts kept: worked out from the view's rows, below)
        (_, Work::On(new)) => (new.clone(), None),
        _ => worked_out_at(lake, v, now, scanned).await?,
    };
    tr(&format!("worked out {} rows", new.iter().map(|b| b.num_rows()).sum::<usize>()));
    let seen = lake.visible();
    let before: TableMeta = lake.cat.get(&table_key(view)).await?.context("view without table")?;
    let read = match none {
        true => vec![],
        false => replaced(lake, view, r, work, scanned, seen).await?,
    };
    tr(&format!("old rows {}", read.iter().map(|b| b.num_rows()).sum::<usize>()));
    let changed = kept_diff(lake, &before, r, work, none, &read, &new).await?;
    tr("diff");
    Ok((new, seen, before, changed, at_ms))
}

/// What a run changes in the view's rows `read` (`diff`): to `new` as worked out, or for first rows kept from the change
/// (`Work::Top`) to each touched key's first of `read` and the rows the change added. A new key's rows are new rows,
/// compared with nothing (most of a stream's, each bidder's last bid on each auction).
async fn kept_diff(lake: &Lake, meta: &TableMeta, r: &Rerun, work: &Work, none: bool, read: &[RecordBatch], new: &[RecordBatch]) -> Result<(RecordBatch, RecordBatch)> {
    if let (false, Work::Counted(c, came)) = (none, work) {
        return diff(meta, &r.keys, read, &c.added_up(lake, meta, read, came).await?);
    }
    let (none, Work::Top(t, added)) = (none, work) else { return diff(meta, &r.keys, read, new) };
    if none {
        return diff(meta, &r.keys, read, new);
    }
    let (fresh, first) = t.kept(&meta.typed_schema()?, read, added)?; // (marked: a jsonb key compares by value; `diff` gives the plain schema back)
    let (old, new) = diff(meta, &r.keys, read, &[first])?;
    let mut columns = fresh.columns().to_vec();
    for f in &new.schema().fields()[columns.len()..] {
        columns.push(datafusion::arrow::array::new_null_array(f.data_type(), fresh.num_rows())); // (no old row's id or time)
    }
    let fresh = RecordBatch::try_new(new.schema(), columns)?;
    Ok((old, datafusion::arrow::compute::concat_batches(&new.schema(), [&new, &fresh])?))
}

/// A run's change worked out on a member of the cluster (`worked`) for its leader to commit
/// (`commit_away`): the view's rows it replaces and the rows in their place (`diff`), each as an
/// Arrow IPC stream, and the version of the view's rows it read them from (`seen`).
/// A member answers it in a frame (`tier::framed`): its JSON without the streams, then the streams as they are (`streams`).
/// In JSON alone, as an answer that isn't framed has it, a stream is base64 text (`as_text`).
#[derive(Serialize, Deserialize, Debug)]
pub struct Changed {
    seen: u64,
    /// Its rows, old and new, its `more` parts' too.
    pub rows: usize,
    #[serde(with = "as_text")]
    old: Bytes,
    #[serde(with = "as_text")]
    new: Bytes,
    /// The pick's words (`to_run`) for the run this change is of (a member from before sends none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// A split run's other parts (`split`), each as it was worked out, read with this one (`parts`): the member that split
    /// the run hands them on without reading and writing them again. Only a member of the leader's release works its runs
    /// (`views::placed`, `Members::alike`), so the leader that reads this change knows the field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    more: Vec<Changed>,
}

impl Changed {
    fn of(seen: u64, (old, new): (RecordBatch, RecordBatch), why: Option<String>) -> Result<Changed> {
        let rows = old.num_rows() + new.num_rows();
        Ok(Changed { seen, rows, old: crate::answer::ipc(&[old])?.into(), new: crate::answer::ipc(&[new])?.into(), why, more: vec![] })
    }

    /// Its streams taken out, in order: its own old and new, then each `more` part's (a frame carries them after its JSON:
    /// `tier::framed`). `refill` puts them back.
    #[cfg(feature = "doors")]
    pub(crate) fn streams(&mut self) -> Vec<Bytes> {
        let mut all = vec![std::mem::take(&mut self.old), std::mem::take(&mut self.new)];
        all.extend(self.more.iter_mut().flat_map(Changed::streams));
        all
    }

    /// Its streams put back, in the order `streams` took them out (`tier::read_framed`).
    pub(crate) fn refill(&mut self, streams: &mut impl Iterator<Item = Bytes>) -> Result<()> {
        for stream in [&mut self.old, &mut self.new] {
            *stream = streams.next().context("a run's change came without all of its rows")?;
        }
        self.more.iter_mut().try_for_each(|part| part.refill(streams))
    }

    /// A split run's one change (`split`): its parts, each as it was worked out, the first carrying the others (`more`).
    fn joined(mut parts: Vec<Changed>, why: String) -> Option<Changed> {
        let mut first = (!parts.is_empty()).then(|| parts.remove(0))?;
        first.rows += parts.iter().map(|p| p.rows).sum::<usize>();
        first.why = Some(why);
        first.more = parts;
        Some(first)
    }

    /// The view's rows it replaces and the rows in their place, a batch of each for every part (its own, then its `more`
    /// parts', in order: `commit` writes them in one go), and the oldest version of the view's rows any part read (`seen`).
    fn parts(self) -> Result<(u64, Vec<RecordBatch>, Vec<RecordBatch>)> {
        let (mut seen, mut olds, mut news) = (self.seen, vec![read_batch(&self.old)?], vec![read_batch(&self.new)?]);
        for part in self.more {
            let (s, old, new) = part.parts()?;
            seen = seen.min(s);
            olds.extend(old);
            news.extend(new);
        }
        Ok((seen, olds, news))
    }
}

/// A change's stream as JSON writes it (`Changed`, and a part's keys: `views::Away::part`): base64 text, as every release
/// has written it.
pub(crate) mod as_text {
    use base64::Engine;
    use serde::Deserialize;

    pub fn serialize<S: serde::Serializer>(stream: &bytes::Bytes, s: S) -> Result<S::Ok, S::Error> { s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(stream)) }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bytes::Bytes, D::Error> {
        let text = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD.decode(text).map(bytes::Bytes::from).map_err(serde::de::Error::custom)
    }
}

/// One batch of a run's change, from its Arrow IPC stream (`Changed::of`) or a part's keys (`views::Away::part`).
fn read_batch(stream: &[u8]) -> Result<RecordBatch> {
    let mut batches = crate::query::read_ipc(stream)?;
    ensure!(batches.len() == 1, "a run's change came as {} batches", batches.len());
    Ok(batches.remove(0))
}

/// A by-key run whose touched keys are at least this many splits by key range over the members that work runs
/// (`split`): under it nothing changes, the run is worked out whole on the member that took it. `PONDRA_SPLIT_KEYS` (a
/// test setting) sets another line.
/// Where it pays, measured on 3 machines (3 x e2-highmem-2 on a bucket, tools/cloud/split_run.py, ABBA twice, nodes started
/// again for each arm): since its parts are handed on as they came (#1819), every split run beat every whole one at 250,000
/// keys (run 1.48 against 1.86 s by median, -20%; REFRESH -19%), 500,000 (-21%, REFRESH -27%) and 1,000,000 (-15% before
/// #1819). At 100,000 the run is still faster in every pair (0.71 against 0.88 s), but a REFRESH, its run under a second,
/// is not: one pair was slower and one a tie, so the line stays where a user's REFRESH is faster every time
/// (l7-wip/gcp-2026-12-18-split{100k,250k,500k}/results.md). On one box split loses (0.71 against 0.57 s at 200,000, #1584;
/// at 250,000 on 12-18, split 0.73-0.76 s against whole 0.66-0.72 s), so a run splits only over members on machines of
/// their own (`one_a_machine`; the owner's pick 12-19).
pub(crate) const SPLIT_KEYS: usize = 250_000;

fn split_line() -> usize { crate::env::parse::<usize>("PONDRA_SPLIT_KEYS").unwrap_or(SPLIT_KEYS) }

/// Of `members`, the first on each machine, `me` for its own: a split run's parts go to machines of their own, as members
/// sharing one box share its cores and a split run there loses to a whole one (`SPLIT_KEYS`). A machine is the host of a
/// member's address, every loopback name one; members in containers of one host, each with an address of its own, count
/// as machines of their own. `PONDRA_SPLIT_ON_ONE_MACHINE=1` (a test switch) keeps them all (`split`).
fn one_a_machine(members: Vec<String>, me: &str) -> Vec<String> {
    let host = |m: &str| -> String {
        let h = m.rsplit_once(':').map_or(m, |(h, _)| h).trim_start_matches('[').trim_end_matches(']');
        match h.eq_ignore_ascii_case("localhost") || h.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
            true => "loopback".to_string(),
            false => h.to_ascii_lowercase(),
        }
    };
    let mut taken = std::collections::HashSet::from([host(me)]);
    members.into_iter().filter(|m| m == me || taken.insert(host(m))).collect()
}

/// A member's part of the leader's run of `view` (`views::taken`, `run`): what commits (`done`,
/// `now`] change in its rows, worked out here, or None when nothing (no commit). The leader commits
/// it (`commit_away`). `at`: the leader's commit the run is at (`Away.at`), which a split run's parts read at.
pub(crate) async fn worked(app: &crate::app::App, view: &str, v: &View, done: Option<u64>, now: u64, due: bool, at: u64) -> Result<Option<Changed>> {
    let lake = &app.lake;
    let r = v.rerun.as_ref().context("not run again")?;
    if lake.visible() < now {
        return Err(coded("53300", format!("this node's reads are behind the leader's version {now}: the leader runs {view}'s turn elsewhere")));
    }
    let t0 = Instant::now();
    let tr = |w: &str| if crate::env::is_set("PONDRA_TRACE_RERUN") { eprintln!("rerun {view} (for the leader): {w} {:.3} s", t0.elapsed().as_secs_f64()) };
    let Some((work, why)) = to_run(lake, view, v, r, done, now, false, due).await? else { return Ok(None) };
    tr(&why);
    if let Work::Keys(keys, rows) = &work {
        if let Split::Done(changed) = split(app, view, v, at, now, keys, rows.as_deref(), &why).await? {
            timing(lake, view, r, &work, t0.elapsed());
            return Ok(changed);
        }
    }
    let (scanned, none) = as_scan(&work).await?;
    let (_, seen, _, changed, _) = changes(lake, view, v, r, now, &work, scanned.as_ref(), none, &tr).await?;
    timing(lake, view, r, &work, t0.elapsed()); // (its read and work-out, for J8 piece 2's guard: `slower`)
    Ok(Some(Changed::of(seen, changed, Some(why))?))
}

/// What `split` did: the run doesn't split (worked out whole, as before), or it split and here is its one change (None:
/// the view was dropped or made again meanwhile, so nothing commits, as a whole run of it would find).
enum Split { Whole, Done(Option<Changed>) }

/// A big run's touched keys split by key range over the members that work runs (`Ranges` over the alike members but the
/// leader that offer what its functions need, `spmd::offering`, dealt once for the whole run, so a member that joins or
/// leaves meanwhile can't split one key two ways): each other member's keys handed to it (`views::fanned`), this member's
/// own and every part not worked out there worked out here in one go, and the parts handed on as they came in the one
/// `Changed` the leader commits (`Changed::joined`: none read and written again here). `Split::Whole` when the run doesn't split:
/// fewer keys than the line (`split_line`), or fewer than two machines to split over (`one_a_machine`).
#[allow(clippy::too_many_arguments)]
async fn split(app: &crate::app::App, view: &str, v: &View, at: u64, now: u64, keys: &[RecordBatch], rows: Option<&[u64]>, why: &str) -> Result<Split> {
    let n: usize = keys.iter().map(|b| b.num_rows()).sum();
    if n == 0 || n < split_line() {
        return Ok(Split::Whole);
    }
    let me = app.members.me();
    let leader = app.members.leader().addr.clone();
    // (and of those, the ones that offer what its functions need, `spmd::offering`: a member without it can't work out its part)
    let alike: Vec<String> = app.members.alike(app.members.nodes()).into_iter().filter(|m| *m != leader).collect();
    let (over, ..) = crate::spmd::offering(&*app.members, &app.lake, &v.sql, None, alike).await?;
    let over = if crate::env::flag("PONDRA_SPLIT_ON_ONE_MACHINE") { over } else { one_a_machine(over, me) };
    if over.len() < 2 || !over.iter().any(|m| m == me) {
        return Ok(Split::Whole);
    }
    let t0 = Instant::now();
    let tr = |w: &str| if crate::env::is_set("PONDRA_TRACE_RERUN") { eprintln!("rerun {view} (split): {w} {:.3} s", t0.elapsed().as_secs_f64()) };
    let job = crate::views::job_id(view, v);
    let ranges = crate::place::Ranges::of(job, &over)?;
    let all = datafusion::arrow::compute::concat_batches(&keys[0].schema(), keys)?;
    let cols: Vec<usize> = (0..all.num_columns()).collect();
    let parts = ranges.split(&all, &cols)?;
    let (mut away, mut sent, mut own) = (vec![], vec![], vec![]);
    for (i, part) in parts.into_iter().enumerate() {
        if part.num_rows() == 0 {
            continue;
        }
        let node = ranges.members()[i].clone();
        if node == me {
            own.push(part);
        } else {
            away.push((node.clone(), crate::views::Away::part(view, v, at, now, &part)?));
            sent.push((node, part));
        }
    }
    let (own_is_empty, parts_count) = (own.is_empty(), own.len() + sent.len());
    let bound = crate::views::part_bound(&app.lake, view);
    tr("dealt");
    let own_part = async {
        let part = if own.is_empty() { Ok(None) } else { worked_part_of(&app.lake, view, v, now, own, rows.map(<[u64]>::to_vec)).await.map(Some) };
        tr("this member's part worked out");
        part
    };
    let fanned = async {
        let answers = crate::views::fanned(app, away, bound).await;
        tr("the other members' parts back");
        answers
    };
    let (answers, own_changed) = tokio::join!(fanned, own_part);
    let mut got = vec![];
    if let Some(c) = own_changed? {
        got.push(c);
    }
    let (mut back, mut here) = (vec![], usize::from(!own_is_empty));
    for (answer, (_, part)) in answers.into_iter().zip(sent) {
        match answer {
            Some(ran) => match ran.changed {
                Some(c) => got.push(c),
                None => return Ok(Split::Done(None)), // (the view was dropped or made again there: nothing commits, as a whole run of it finds)
            },
            None => {
                back.push(part); // (refused, or late: worked out here)
                here += 1;
            }
        }
    }
    if !back.is_empty() {
        got.push(worked_part_of(&app.lake, view, v, now, back, rows.map(<[u64]>::to_vec)).await?);
    }
    let why = format!("{why}; its {n} keys split over {} members, {here} of {parts_count} parts worked out on this one", over.len());
    Ok(Changed::joined(got, why).map_or(Split::Whole, |c| Split::Done(Some(c))))
}

/// A member's part of a split run (`views::Run::Part`): the keys given, worked out as of `now`, without a `to_run` of its own.
pub(crate) async fn worked_part(lake: &Lake, view: &str, v: &View, now: u64, keys: &[u8]) -> Result<Changed> {
    worked_part_of(lake, view, v, now, vec![read_batch(keys)?], None).await
}

/// `keys` worked out as of `now` (a split run's part, `worked_part`, or the keys a refused part left here, `split`): the
/// same checks and steps as `worked` after its `to_run`, with its joined tables' rows where this node's pick read them (`Work::Keys`).
async fn worked_part_of(lake: &Lake, view: &str, v: &View, now: u64, keys: Vec<RecordBatch>, rows: Option<Vec<u64>>) -> Result<Changed> {
    let r = v.rerun.as_ref().context("not run again")?;
    if lake.visible() < now {
        return Err(coded("53300", format!("this node's reads are behind the leader's version {now}: the leader runs {view}'s turn elsewhere")));
    }
    let t0 = Instant::now();
    let tr = |w: &str| if crate::env::is_set("PONDRA_TRACE_RERUN") { eprintln!("rerun {view} (a part for the leader): {w} {:.3} s", t0.elapsed().as_secs_f64()) };
    let work = Work::Keys(keys, rows);
    let (scanned, none) = as_scan(&work).await?;
    let (_, seen, _, changed, _) = changes(lake, view, v, r, now, &work, scanned.as_ref(), none, &tr).await?;
    Changed::of(seen, changed, None)
}

/// The leader's part of a run a member worked out (`worked`): under the lake's lock, committed when
/// the view is still the one the run is for and its rows still stand as the member read them (no
/// commit has changed its table since `seen`, and its columns are the same). Else the run fails, and
/// is tried again at its next turn (only another run of its own moves those rows: a leader's before
/// this one, after a failover).
async fn commit_away(lake: &Lake, seq: &crate::log::Sequencer, lock: &crate::lake_lock::LakeLock, view: &str, v: &View, r: &Rerun, done: Option<u64>, now: u64, c: Changed, waited: &std::sync::atomic::AtomicU64, tick: Option<u64>) -> Result<(crate::runs::Did, Option<String>)> {
    let why = c.why.clone();
    let t0 = Instant::now();
    let (seen, old, new) = c.parts()?; // (its bytes dropped here, before the lock is waited for)
    if crate::env::is_set("PONDRA_TRACE_RERUN") {
        eprintln!("rerun {view} (the leader): its change read, {} parts {:.3} s", old.len(), t0.elapsed().as_secs_f64());
    }
    let exact = adds_on(lake, v, r, now).await?;
    let _guard = waiting(waited, lock.lock()).await;
    let job = crate::views::job_id(view, v);
    if lake.cat.get::<View>(&crate::views::view_key(view)).await?.and_then(|v| v.rerun).is_none_or(|x| x.id != r.id) {
        return Ok((crate::runs::Did::Nothing, why));
    }
    let meta: TableMeta = lake.cat.get(&table_key(view)).await?.context("view without table")?;
    crate::change::companion(lake, view, &meta).await?; // (its `$deleted`, which every run names)
    let meta = lake.cat.meta(&table_key(view)).await?.context("view without table")?;
    let (old_shape, new_shape) = diff(&meta, &r.keys, &[], &[])?; // (the shapes its change has, by its columns now)
    let like = |parts: &[RecordBatch], shape: &RecordBatch| parts.iter().all(|b| b.schema().fields() == shape.schema().fields());
    let shaped = like(&old, &old_shape) && like(&new, &new_shape); // (every part's: a member's or the splitter's)
    ensure!(shaped && !moved_since(lake, seen, lake.visible(), &[view.to_string()]).await?, "materialized view {view}: its rows moved while a member worked out its run; the next run works them out again");
    Ok((commit(lake, seq, view, job, &meta, old, new, done, now, waited, tick, exact).await?, why))
}

/// A run's change (`diff`) committed as of `now`, following its last run's `done`: its old rows out
/// and the new ones in as upserts, and its progress (`rerun:{id}`'s seq, `job`: the view's id) with them, whether or not
/// anything came out different. Under the lake's lock.
/// What it did (`runs::Did`): the rows it put in, unless another run committed first (Nothing).
pub(crate) async fn commit(lake: &Lake, seq: &crate::log::Sequencer, view: &str, job: &str, meta: &Arc<TableMeta>, old: Vec<RecordBatch>, new: Vec<RecordBatch>, done: Option<u64>, now: u64, waited: &std::sync::atomic::AtomicU64, tick: Option<u64>, exact: bool) -> Result<crate::runs::Did> {
    let producer = producer(job);
    // (the tick it moved for, in this commit: a restart reads it, and the rows it moved for are there with it)
    let mut marks: Vec<(String, Vec<u8>)> = tick.map(|t| (producer_key(&tick_mark(job)), json(&t))).into_iter().collect();
    marks.extend(exact.then(|| (producer_key(&exact_mark(job)), json(&now))));
    let rows = new.iter().map(|b| b.num_rows() as u64).sum();
    // (a run that takes rows back is a change to the view's followers as a write's is: the GROUP BY views that work
    // groups of it out again take markers before its rows go, or they would read the rows it takes back as they were)
    if old.iter().any(|b| b.num_rows() > 0) {
        crate::views::mark_followers(lake, view).await?;
    }
    let (mut pending, _) = crate::change::appends(lake, seq, view, meta, old, new, &producer, false, crate::change::Looked::No, None, None).await?; // (a view's rows: upserts, each side's batches made one there)
    let progress_only = pending.is_empty();
    if progress_only {
        // (nothing came out different: only its progress moves, both parts' together)
        let empty = |table: String, s: SchemaRef| crate::log::Append { table, src: crate::log::Src { producer: String::new(), seq: 0, prev: None, door: false, for_table: None, by: None, keys: None }, batch: RecordBatch::new_empty(s), ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None };
        let s = meta.schema()?;
        pending = vec![empty(view.to_string(), s.clone()), empty(crate::sys::deleted(view), s)];
    }
    // Both parts under the same seq and `prev`: they always move together, so a run that lost
    // the race (another leader's, or a retry) is refused whole.
    for a in &mut pending {
        let name = if a.table == view { producer.clone() } else { format!("{producer}:deleted") };
        a.src = crate::log::Src { producer: name, seq: now, prev: Some(done.unwrap_or(0)), door: false, for_table: None, by: None, keys: None };
    }
    match waiting(waited, crate::change::submit_with(lake, seq, &pending, &crate::change::With { puts: marks, ..Default::default() })).await? {
        crate::log::Outcome::Acks(acks) => {
            if acks.iter().any(|a| a.conflict) {
                eprintln!("materialized view {view}: another run committed first; the next one reads on from it");
            }
            Ok(match acks.first().map(|a| crate::runs::Did::of(a, rows)) {
                Some(crate::runs::Did::Wrote(_)) if progress_only => crate::runs::Did::Ran, // (no rows came out different: a commit of its progress)
                Some(did) => did,
                None => crate::runs::Did::Nothing,
            })
        }
        _ => Ok(crate::runs::Did::Nothing),
    }
}

/// A run here (`run_step`).
#[allow(clippy::too_many_arguments)]
async fn here(lake: &Lake, seq: &crate::log::Sequencer, lock: &crate::lake_lock::LakeLock, view: &str, v: &View, turn: &Turn, to: Option<u64>, tick: Option<u64>) -> Result<(crate::runs::Did, Option<String>)> {
    let (due, waited) = (turn.due, &turn.waited);
    let r = v.rerun.as_ref().context("not run again")?;
    // (each step's time since the run began, to stderr: where a slow view's runs go)
    let t0 = Instant::now();
    let began_ms = crate::log::now_ms();
    let tr = |w: &str| if crate::env::is_set("PONDRA_TRACE_RERUN") { eprintln!("rerun {view}: {w} {:.3} s", t0.elapsed().as_secs_f64()) };
    let done: Option<u64> = lake.cat.get(&producer_key(&producer(crate::views::job_id(view, v)))).await?;
    let mut now = to.unwrap_or(lake.visible());
    if now == 0 {
        // (a lake with no commit yet: its first, so the run has one to be as of. The run goes on as of it: one that ended
        // here counted as run, and a view with a lag waited that long for its first, its CREATE with it)
        now = seq.number().await?.version;
    }
    turn.upto.store(now, std::sync::atomic::Ordering::Relaxed);
    let mut fresh = done.is_some_and(|d| d >= now); // (nothing committed since its last run)
    if fresh && !due {
        return Ok((crate::runs::Did::Nothing, None));
    }
    if let Some(vs) = &r.versions {
        // (each key's versions come from the commits since its last run, one by one: a timed run with none does nothing)
        let mut did = crate::runs::Did::Nothing;
        if !fresh {
            if let Some((upto, moved)) = crate::versions::run(lake, seq, lock, view, v, r, vs, done, now, waited, tick).await? {
                turn.upto.store(upto, std::sync::atomic::Ordering::Relaxed);
                did = moved;
            }
        }
        return Ok((did, None));
    }
    // (12-10 audit M5: a timed run of a view that decides by now(), nothing it reads written since its last run here, no
    // REFRESH waiting, and its table still at the mark that run left: skipped while no row's compared column lies between
    // its bound then and now, `ages_out`; an error there runs it)
    let asked = !turn.asked.lock().unwrap_or_else(|e| e.into_inner()).is_empty();
    let ran = turn.job.with(|runs| runs.own.ran).flatten();
    if let (true, false, Some(d), Some(f), Some((mark, ran_ms))) = (due, asked, done, &r.full, ran) {
        if mark == d && f.timed && !ran_before(r, done) && (fresh || !moved_since(lake, d, now, &f.reads).await?) && matches!(ages_out(lake, v, now, ran_ms, began_ms).await, Ok(false)) {
            tr("a timed run: no row crossed its now() bound since its last run, skipped");
            return Ok((crate::runs::Did::Nothing, None));
        }
    }
    let Some((work, why)) = to_run(lake, view, v, r, done, now, fresh, due).await? else { return Ok((crate::runs::Did::Nothing, None)) };
    *turn.why.lock().unwrap_or_else(|e| e.into_inner()) = Some(why.clone()); // (a failure from here on keeps it in its row)
    let rows = |bs: &[RecordBatch]| bs.iter().map(|b| b.num_rows()).sum::<usize>();
    let what = match &work {
        Work::Every => "every group".to_string(),
        Work::Keys(t, _) | Work::Span(t, _) => format!("touched {} keys", rows(t)),
        Work::Top(_, added) => format!("first rows of the change {}", rows(added)),
        Work::Counted(_, came) => format!("what came to its groups, {} rows", rows(came)),
        Work::On(new) => format!("{} rows that go on from the last ones", rows(new)),
    };
    tr(&format!("{what} ({why})"));
    let (scanned, none) = as_scan(&work).await?;
    loop {
        // The view's rows as they are, and what came out different, worked out before the lake's
        // lock: a by-key run's take a second or two, and every other view's run waited for them.
        // Under the lock they stand when no commit has changed the view's table since (only its own
        // runs write it), else they are worked out again there.
        let (new, seen, before, changed, at_ms) = changes(lake, view, v, r, now, &work, scanned.as_ref(), none, &tr).await?;
        // (the run's mark keeps when its answer's `now()` was read, `ages_out`: its work-out's, else its start's)
        let ran_ms = at_ms.unwrap_or(began_ms);
        timing(lake, view, r, &work, t0.elapsed()); // (its read and work-out, for J8 piece 2's guard: `slower`)
        // Under the lake's lock, as a change is (invariant 56): this view still the one this run is
        // for (dropped and made again meanwhile, it's another), and its rows as they are.
        let exact = adds_on(lake, v, r, now).await?;
        let guard = waiting(waited, lock.lock()).await;
        tr("locked");
        if lake.cat.get::<View>(&crate::views::view_key(view)).await?.and_then(|v| v.rerun).is_none_or(|x| x.id != r.id) {
            return Ok((crate::runs::Did::Nothing, Some(why.clone())));
        }
        let meta: TableMeta = lake.cat.get(&table_key(view)).await?.context("view without table")?;
        crate::change::companion(lake, view, &meta).await?; // (its `$deleted`, which every run names)
        let meta = lake.cat.meta(&table_key(view)).await?.context("view without table")?;
        let at = lake.visible();
        let stands = none || meta.columns().eq(before.columns()) && !moved_since(lake, seen, at, &[view.to_string()]).await?;
        let (old, new) = match stands {
            true => changed,
            false => {
                // (first rows kept from the change are worked out from the view's rows: again, from them as they are)
                let read = replaced(lake, view, r, &work, scanned.as_ref(), at).await?;
                kept_diff(lake, &meta, r, &work, none, &read, &new).await?
            }
        };
        if fresh {
            if old.num_rows() == 0 && new.num_rows() == 0 {
                turn.job.with(|runs| runs.own.ran = done.map(|d| (d, ran_ms))); // (the table holds this run's answer, at its mark)
                return Ok((crate::runs::Did::Nothing, Some(why.clone()))); // (a timed run, nothing new here, and the same answer: nothing to say)
            }
            // (its answer moved with time alone: a commit of its own to be as of, and again)
            drop(guard);
            (now, fresh) = (waiting(waited, seq.number()).await?.version, false);
            turn.upto.store(now, std::sync::atomic::Ordering::Relaxed);
            continue;
        }
        tr("appends");
        let did = commit(lake, seq, view, crate::views::job_id(view, v), &meta, vec![old], vec![new], done, now, waited, tick, exact).await?;
        tr("committed");
        if did != crate::runs::Did::Nothing {
            turn.job.with(|runs| runs.own.ran = Some((now, ran_ms))); // (its commit landed: the table holds this run's answer, at mark `now`)
        }
        return Ok((did, Some(why)));
    }
}

/// The keys commits (done, now] touched: the view's `GROUP BY` (or its windows' key) over the rows
/// they changed (new ones, the old versions they replaced or deleted, the rows other engines took
/// out), under its `WHERE`, each key once.
pub(crate) async fn touched(lake: &Lake, v: &View, done: u64, now: u64) -> Result<Vec<RecordBatch>> {
    let ctx = run_session(lake, v, now).await?;
    let plan = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.into_unoptimized_plan();
    Ok(touched_in(lake, v, &ctx, &plan, done, now, false).await?.0)
}

/// `touched`, and with `spanned` the span its windows' frames reach from the changed rows (`Frame`, G1e), from the same
/// read: a GROUP BY of the keys with their values' least and greatest. None when the view has no such frame, a changed
/// row has no ORDER BY value (a NULL's frame is its NULL peers; and a row of a table joined to the one the value is read
/// from changes every row of its key), or a bound passes the type's range.
/// `ctx` and `plan`: the run's session (`run_session`) and the view's query planned there.
async fn touched_in(lake: &Lake, v: &View, ctx: &SessionContext, plan: &LogicalPlan, done: u64, now: u64, spanned: bool) -> Result<(Vec<RecordBatch>, Option<Span>)> {
    use datafusion::logical_expr::ExprSchemable;
    const AT: &str = "__at"; // (the frames' ORDER BY value)
    let joins = v.rerun.as_ref().map_or(&[][..], |r| &r.joins);
    let f = spanned.then(|| Frame::of(plan)).flatten();
    // (the changed rows' keys, `__k0`…, and with a frame their ORDER BY value; and the session that reads them)
    // (the join rule's case on the keys, `Rerun::joins`: each joined table's changed rows give the keys, no other table read; a GROUP BY or row view of a join reads the others, `after_writes`)
    let (ctx, changed, n) = if !joins.is_empty() {
        // (windows over a join: each table's changed rows' columns equal to the keys, as the keys' types)
        let (by, input) = window(plan).and_then(partitioned).context("a view kept by key over a join is windows within keys")?;
        let tables = joined(input, &by).context("its windows' join is no longer on the columns they partition by: make it again")?;
        let mut all: Option<DataFrame> = None;
        for (t, cols) in tables {
            let name = scanned(&t).and_then(|t| named(t, joins)).context("its windows join a table the view doesn't follow")?;
            let k = cols.iter().zip(&by).enumerate().map(|(i, (c, k))| Ok(cast(ident(&c.name), input.schema().qualified_field_from_column(k)?.1.data_type().clone()).alias(format!("__k{i}"))));
            // (the value a column of this table, or NULL where another's: see above)
            let at = f.as_ref().map(|f| Ok(cast(column_of(&f.at, &t).map_or(lit(ScalarValue::Null), |c| ident(&c.name)), f.order.get_type(input.schema())?).alias(AT)));
            let k = crate::jobs::changed(lake, &crate::jobs::Input::commits(name, done, now)).await?.select(k.chain(at).collect::<Result<Vec<_>>>()?)?;
            all = Some(match all {
                Some(all) => all.union(k)?,
                None => k,
            });
        }
        let (state, rows) = all.context("no table")?.into_parts();
        (SessionContext::new_with_state(state), rows, by.len())
    } else {
        // (the lowest key node's keys over the changed rows, through the nodes under it alone: a filter there,
        // the view's WHERE under a GROUP BY, cuts the keys as it cuts the view's rows)
        let k = keyed(plan).context("a view kept by key is a GROUP BY or windows within keys")?;
        let rows = crate::jobs::changed(lake, &crate::jobs::Input::commits(&v.source, done, now)).await?.into_unoptimized_plan();
        let low = cut_read(&k.low, &table_ref(&v.source), &|read: &LogicalPlan| in_place_of(read, &rows))?;
        let keys = k.low_by.iter().enumerate().map(|(i, g)| g.clone().alias(format!("__k{i}")));
        let rows = LogicalPlanBuilder::from(low).project(keys.chain(f.as_ref().map(|f| f.order.clone().alias(AT))))?.build()?;
        (ctx.clone(), rows, k.low_by.len())
    };
    let Some(f) = f else {
        return Ok((collected(&lake.node, &ctx, LogicalPlanBuilder::from(changed).distinct()?.build()?).await?, None));
    };
    use datafusion::arrow::array::AsArray;
    use datafusion::functions_aggregate::expr_fn::{bool_or, max, min};
    let values = [min(ident(AT)).alias("__lo"), max(ident(AT)).alias("__hi"), bool_or(ident(AT).is_null()).alias("__none")];
    let p = LogicalPlanBuilder::from(changed).aggregate((0..n).map(|i| ident(format!("__k{i}"))), values)?.build()?;
    let got = collected(&lake.node, &ctx, p).await?;
    let touched = got.iter().map(|b| b.project(&(0..n).collect::<Vec<_>>())).collect::<Result<Vec<_>, _>>()?;
    let column = |i: usize| got.iter().map(|b| b.column(i).clone()).collect::<Vec<ArrayRef>>();
    let none = got.iter().any(|b| b.column(n + 2).as_boolean().true_count() > 0);
    let span = match (none, crate::sketch::min_max(&column(n)), crate::sketch::min_max(&column(n + 1))) {
        (false, Some((lo, _)), Some((_, hi))) => f.span(&lo, &hi),
        _ => None,
    };
    Ok((touched, span))
}

#[cfg(test)]
/// The keys commits (done, now] touched in a GROUP BY over joins kept by key (J8 piece 2, F3): its tables' changes taken
/// a table a step (`Steps`: those that moved, in `follows`' order, its source first). A step reads the tables before it
/// exactly as of `now`, those after it as of `done` (`query::session_as_of`, F1), and its own as its rows gone and added
/// (`moved_rows`, one table, `fresh::changed`, F3 item 6). Its keys are its lowest GROUP BY's (`Keyed::low_by`) over the rows of the
/// join under it (`Keyed::low`) that its change gives or takes away (`step_keys`). None where the join rule can't take
/// a step: the run works every key out. A table that can't be read so refuses (40001, `or_whole`). Read in `scope`, the
/// run's: `steps_in`, `moved_of`, then `stepped` (`by_steps` calls the three, between its picks; the tests call this).
pub(crate) async fn touched_joined(lake: &Lake, v: &View, done: u64, now: u64, scope: &crate::rights::Scope) -> Result<Option<Vec<RecordBatch>>> {
    let (c, names) = joined_cuts(lake, v, now, scope).await?;
    let steps = steps_in(v, &lake.cat.segments(&seg_key(done + 1), &seg_key(now + 1)).await?);
    let moved = moved_of(lake, &steps, done, now, scope).await?;
    stepped(lake, v, done, now, &steps, moved, &c, &names, scope).await
}

/// Each of `steps`' tables' change (done, now], in their order: its rows gone, then those added (`moved_rows`, in its SQL
/// columns); none where commits moved it without a row in or out.
async fn moved_of(lake: &Lake, steps: &Steps, done: u64, now: u64, scope: &crate::rights::Scope) -> Result<Vec<Vec<RecordBatch>>> {
    let mut moved = vec![];
    for t in &steps.order {
        let Moved { added, gone } = moved_rows(lake, t, done, now, scope).await?;
        moved.push(gone.into_iter().chain(added).collect());
    }
    Ok(moved)
}

/// `touched_joined`'s keys from its change as `moved_of` read it (`moved`, in `steps`' order). Each table beside a change is
/// read at the rows that may meet it (`bounded`, `meets` over `c`'s links; `names`: `c`'s tables, as they are followed).
#[allow(clippy::too_many_arguments)]
async fn stepped(lake: &Lake, v: &View, done: u64, now: u64, steps: &Steps, moved: Vec<Vec<RecordBatch>>, c: &Cuts, names: &[String], scope: &crate::rights::Scope) -> Result<Option<Vec<RecordBatch>>> {
    let sql = crate::sys::planned(&v.sql)?;
    let tables = follows(v);
    let then = crate::query::session_as_of(lake, &sql, done, scope).await?;
    let ctx = crate::query::session_as_of(lake, &sql, now, scope).await?;
    kept_as_written(&ctx);
    // (each table as it was and as it is, in its SQL columns as its change is: `rules_of_change::reading` puts these where
    // the change is read, by its columns' places)
    let mut read = vec![];
    for t in &tables {
        let meta: TableMeta = lake.cat.get(&table_key(t)).await?.with_context(|| format!("no table {t}"))?;
        let schema = meta.sql_schema()?;
        let (was, is) = (as_read(&then, t, &schema).await?, as_read(&ctx, t, &schema).await?);
        read.push((t, schema, was, is));
    }
    let mut touched = vec![];
    for (i, (t, rows)) in steps.order.iter().zip(moved).enumerate() {
        let (_, schema, was, is) = read.iter().find(|(n, ..)| *n == t).context("a table it follows")?;
        if rows.is_empty() {
            continue; // (no row in or out: it reads alike as it was and as it is)
        }
        // (each table beside the change read at the rows that may meet it (`meets`, `bounded`): its scans skip the other
        // files. Never the change's own table as it was or as it is: `join_delta` reads those whole for padded rows)
        let at = names.iter().position(|n| n == t);
        let spans = at.map(|a| Spans::of_rows(&rows, &asked(c, a)));
        let beside: Vec<Vec<Near>> = read.iter().map(|(o, ..)| match (at.zip(spans.as_ref()), names.iter().position(|n| n == *o)) {
            (Some((a, spans)), Some(b)) if a != b => meets(c, a, b, spans),
            _ => vec![],
        }).collect();
        let changed = crate::fresh::changed(schema.clone(), rows);
        for ((o, _, o_was, o_is), near) in read.iter().zip(&beside) {
            let _ = ctx.deregister_table(table_ref(o));
            ctx.register_table(table_ref(o), match steps.read(i, o) {
                Read::Change => changed.clone(),
                Read::Now => bounded(o_is, near)?,
                Read::Done => bounded(o_was, near)?,
            })?;
        }
        let plan = crate::engine::sql(&ctx, &sql).await?.into_unoptimized_plan();
        let k = keyed(&plan)?;
        let by: Vec<Expr> = k.low_by.iter().enumerate().map(|(i, g)| g.clone().alias(format!("__k{i}"))).collect();
        let Some(keys) = step_keys(&lake.node, ctx.state(), k.low, &by, t, &changed, was, is).await? else { return Ok(None) };
        touched.extend(keys);
    }
    Ok(Some(touched))
}

/// May a row commits write to view `v`'s source touch no key of it (`rules_of_change::Change::cut`): a WHERE or an unnest
/// under its lowest key node, through which `touched` reads the changed rows' keys, or a join under its GROUP BYs (J8
/// piece 2: a row may meet no row of the tables it joins; what its steps and work-out read `by_steps` counts apart)? A
/// view over joined windows takes its keys from each table's changed rows whole: no.
async fn cuts_keys(lake: &Lake, v: &View, now: u64) -> Result<bool> {
    let ctx = run_session(lake, v, now).await?;
    let plan = crate::engine::sql(&ctx, &crate::sys::planned(&v.sql)?).await?.into_unoptimized_plan();
    if v.rerun.as_ref().is_some_and(|r| !r.joins.is_empty()) {
        return Ok(over_joins(&plan));
    }
    Ok(keyed(&plan).map_or(true, |k| crate::optimize::any_own_step(&k.low, &mut |p| matches!(p, LogicalPlan::Filter(_) | LogicalPlan::Unnest(_)))))
}

/// Where a RANGE frame reaches from a row's ORDER BY value, in the values' own order (G1e): below it, it, above it.
#[derive(Clone, Debug)]
enum Reach {
    Down(ScalarValue),
    Still,
    Up(ScalarValue),
}

impl Reach {
    /// `x` moved by it as DataFusion's RANGE frame moves a value; None past the type's range.
    fn moved(&self, x: &ScalarValue) -> Option<ScalarValue> {
        match self {
            Reach::Down(d) => x.sub_checked(d).ok(),
            Reach::Still => Some(x.clone()),
            Reach::Up(d) => x.add_checked(d).ok(),
        }
    }

    /// The same distance the other way.
    fn back(&self) -> Reach {
        match self {
            Reach::Down(d) => Reach::Up(d.clone()),
            Reach::Still => Reach::Still,
            Reach::Up(d) => Reach::Down(d.clone()),
        }
    }
}

/// The frames whose span alone a run reads (G1e): the view's one key node is a window (no GROUP BY, no window over it),
/// over a table or over tables joined on its keys (`joined`), whose functions are count, min, max, or a sum or an avg that
/// comes out the same whatever rows a sliding frame passed (a sum of no float, an avg of a DECIMAL), each over a RANGE frame
/// of offsets or CURRENT ROW (the last day, week and month beside each other), all ordered by one table column the view
/// selects: an integer, a date or a timestamp.
struct Frame {
    /// The ORDER BY column over the window's input, over its table's scan, and the view's column that selects it.
    order: Expr,
    at: Expr,
    name: String,
    /// Each function's frame of a row of value v, widened to hold v (a change adds or takes out its row): from how far
    /// below v to how far above it.
    reaches: Vec<(Reach, Reach)>,
}

impl Frame {
    /// `plan`'s frames, when a run may read only their span; else None (its keys' rows read whole, as before).
    fn of(plan: &LogicalPlan) -> Option<Frame> {
        use datafusion::logical_expr::{ExprSchemable, SortExpr, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition};
        let top = peeled(plan);
        let mut nodes = vec![];
        let w = match joined_windows(top) {
            Some(_) => window(top)?,
            None => {
                stacked(top, &mut nodes).ok()?;
                let &[w] = nodes.as_slice() else { return None };
                w
            }
        };
        let LogicalPlan::Window(w) = w else { return None };
        if matches!(&*w.input, LogicalPlan::Window(_)) {
            return None; // (over a join, windows of two orders)
        }
        let schema: &DFSchema = w.input.schema();
        let mut one: Option<SortExpr> = None;
        let mut frames = vec![];
        for e in &w.window_expr {
            let Expr::WindowFunction(f) = e.clone().unalias_nested().data else { return None };
            // (rank, lag, lead, nth_value count rows, not values; a float's sum and the rest may round by the rows before)
            let WindowFunctionDefinition::AggregateUDF(a) = &f.fun else { return None };
            let args: Vec<DataType> = f.params.args.iter().map(|x| x.get_type(schema)).collect::<Result<_, _>>().ok()?;
            let same = match a.name() {
                "count" | "min" | "max" => true,
                "sum" => !args.iter().any(DataType::is_floating),
                "avg" => args.iter().all(DataType::is_decimal),
                _ => false,
            };
            let [order] = &f.params.order_by[..] else { return None };
            if !same || one.as_ref().is_some_and(|o| o != order) || f.params.window_frame.units != WindowFrameUnits::Range {
                return None; // (ROWS and GROUPS count rows: a row added or taken out moves every frame after it)
            }
            one = Some(order.clone());
            frames.push(f.params.window_frame.clone());
        }
        let sort = one?;
        let Expr::Column(c) = &sort.expr else { return None };
        // (a system column isn't one: a row taken out comes with the commit that took it out as its `_version`, not its own)
        let at = to_base(&w.input, &sort.expr).filter(|e| e.try_as_col().is_some_and(|c| !crate::text::NAMES.contains(&c.name.as_str())))?;
        let i = schema.index_of_column(c).ok()?;
        let name = (0..top.schema().fields().len()).find(|&j| traced(top, j) == Some(i)).map(|j| top.schema().field(j).name().clone())?;
        let ty = schema.field(i).data_type();
        distance(ty)?; // (a frame of CURRENT ROW alone too: only these types' spans are read)
        let reach = |b: &WindowFrameBound| -> Option<Reach> {
            Some(match b {
                WindowFrameBound::CurrentRow => Reach::Still,
                WindowFrameBound::Preceding(v) => Reach::Down(offset(v, ty)?),
                WindowFrameBound::Following(v) => Reach::Up(offset(v, ty)?),
            })
        };
        // (descending, PRECEDING is above a row's value and the frame ends below it)
        let reaches = frames.iter().map(|frame| {
            let (low, high) = match sort.asc {
                true => (reach(&frame.start_bound)?, reach(&frame.end_bound)?),
                false => (reach(&frame.end_bound)?.back(), reach(&frame.start_bound)?.back()),
            };
            let low = match low { Reach::Up(_) => Reach::Still, r => r };
            Some((low, match high { Reach::Down(_) => Reach::Still, r => r }))
        }).collect::<Option<Vec<_>>>()?;
        Some(Frame { order: sort.expr.clone(), at, name, reaches })
    }

    /// The span of a run whose changed rows' values go from `lo` to `hi`: a row of value o moves when low from o ≤ c ≤
    /// high from o for a changed c, so `out` is lo back by high to hi back by low; their frames `read` from out's first by
    /// low to its last by high. The widest of each frame's (`widest`). None past the type's range.
    fn span(&self, lo: &ScalarValue, hi: &ScalarValue) -> Option<Span> {
        let out = widest(self.reaches.iter().map(|(low, high)| Some((high.back().moved(lo)?, low.back().moved(hi)?))))?;
        let read = widest(self.reaches.iter().map(|(low, high)| Some((low.moved(&out.0)?, high.moved(&out.1)?))))?;
        Some(Span { at: self.at.clone(), name: self.name.clone(), out, read })
    }
}

/// The type DataFusion's analyzer gives a RANGE offset over an ORDER BY of type `ty`, for the types a run reads only the
/// span of (G1e): a signed integer its own, a date or a timestamp an interval. None for any other (an unsigned integer, a
/// float, a decimal, a string: their keys' rows read whole, as a float's files keep no exact range, `Touched::ranges`).
fn distance(ty: &DataType) -> Option<DataType> {
    match ty {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Some(ty.clone()),
        DataType::Date32 | DataType::Timestamp(..) => Some(DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano)),
        _ => None,
    }
}

/// A RANGE bound's offset for an ORDER BY of type `ty`, typed as DataFusion's analyzer types it (`distance`), when a fixed
/// distance of zero or more: an integer, or an interval of no months, no days over a timestamp with a time zone (23 or 25
/// hours), a whole number of the timestamp's unit (arrow rounds a part of one down), only days over a date. None:
/// UNBOUNDED, or any other.
fn offset(v: &ScalarValue, ty: &DataType) -> Option<ScalarValue> {
    use datafusion::arrow::datatypes::TimeUnit;
    let target = distance(ty)?;
    let v = match v {
        ScalarValue::Utf8(Some(s)) => ScalarValue::try_from_string(s.clone(), &target).ok()?,
        v if v.data_type() == target => v.clone(),
        _ => return None,
    };
    let fixed = match (&v, ty) {
        (ScalarValue::IntervalMonthDayNano(Some(i)), DataType::Date32) => i.months == 0 && i.days >= 0 && i.nanoseconds == 0,
        (ScalarValue::IntervalMonthDayNano(Some(i)), DataType::Timestamp(unit, tz)) => {
            let step: i64 = match unit {
                TimeUnit::Second => 1_000_000_000,
                TimeUnit::Millisecond => 1_000_000,
                TimeUnit::Microsecond => 1_000,
                TimeUnit::Nanosecond => 1,
            };
            i.months == 0 && i.days >= 0 && i.nanoseconds >= 0 && i.nanoseconds % step == 0 && (i.days == 0 || tz.is_none())
        }
        (v, _) => !v.is_null() && ScalarValue::new_zero(&target).is_ok_and(|zero| *v >= zero),
    };
    fixed.then_some(v)
}

/// Where a run of a view with a `Frame` reads and works out its touched keys' rows (G1e): one span for all of them, from
/// their changed rows' least value to their greatest. The view's rows outside stay: neither read nor compared.
#[derive(Clone, Debug)]
pub(crate) struct Span {
    /// The ORDER BY column over its table's scan, and the view's column that selects it.
    at: Expr,
    name: String,
    /// The values of the rows a change may move: worked out and compared.
    pub(crate) out: (ScalarValue, ScalarValue),
    /// The values their frames read: read.
    pub(crate) read: (ScalarValue, ScalarValue),
}

impl Span {
    /// How a run says it (`to_run`'s why).
    fn said(&self) -> String {
        format!("their rows read only where the frames of the rows changed reach: {} from {} to {}", self.name, self.read.0, self.read.1)
    }
}

/// `rows` in the place of the table's `scan` (or of the alias over it, `cut_read`): its columns by name and type (NULL
/// where `rows` has none, as a system column), under its name, so the nodes over it read them as they read the table.
/// (A view registered under the table's name would be planned inline, as a union under the stack.)
fn in_place_of(scan: &LogicalPlan, rows: &LogicalPlan) -> Result<LogicalPlan> {
    let name = match scan {
        LogicalPlan::TableScan(t) => t.table_name.clone(),
        LogicalPlan::SubqueryAlias(a) => a.alias.clone(),
        _ => bail!("the view's table is read another way"),
    };
    Ok(LogicalPlanBuilder::from(rows.clone()).project(as_fields(rows, scan.schema().fields())?)?.alias(name)?.build()?)
}

/// `p`'s columns as `fields` has them, by name: each of its type and marked as it is (`column_types::mark`: a jsonb stays
/// one), NULL for one `p` lacks.
fn as_fields(p: &LogicalPlan, fields: &datafusion::arrow::datatypes::Fields) -> Result<Vec<Expr>> {
    fields.iter().map(|f| -> Result<Expr> {
        let e = match p.schema().has_column_with_unqualified_name(f.name()) {
            true => cast(ident(f.name()), f.data_type().clone()),
            false => lit(ScalarValue::try_from(f.data_type())?),
        };
        Ok(match f.metadata().is_empty() {
            true => e.alias(f.name()),
            false => e.alias_with_metadata(f.name(), Some(FieldMetadata::from(f.as_ref()))),
        })
    }).collect()
}

/// The rows commits (after, upto] wrote to `source`, and those they took away (old versions, rows taken out of files),
/// when the table may have any, the table read exactly as of `upto` (`query::session_as_of`) in `scope`: a step of a
/// GROUP BY over joins reads an append table's change so (`moved_rows`). (A run by key's change: `jobs::change`.)
async fn change(lake: &Lake, source: &str, after: u64, upto: u64, scope: &crate::rights::Scope) -> Result<(DataFrame, Option<DataFrame>)> {
    let ctx = crate::query::session_as_of(lake, &crate::jobs::version_of(source), upto, scope).await?;
    crate::jobs::by_version(lake, &ctx, source, after, upto, scope).await
}

/// What a GROUP BY over joins reads of one of its tables as a step's change (J8 piece 2, F2): the rows commits (done,
/// now] added to it and those they took away, in its SQL columns (`TableMeta::sql_columns`), as a run puts them in one
/// table (`fresh::changed`, F3 item 6).
pub(crate) struct Moved {
    pub(crate) added: Vec<RecordBatch>,
    pub(crate) gone: Vec<RecordBatch>,
}

/// `Moved` of `table` over commits (done, now], each read exactly as of its commit (`query::session_as_of`): an append
/// table's rows as `change` reads them; a keyed table's rows of the keys those commits wrote (a delete's too: the log's
/// upserts, `query::tail`), as of `done` (gone: each key's old row) and as of `now` (added: its new row, none for a key
/// deleted), so a row that moved its key to another group leaves the old one. A table that can't be read so refuses
/// (40001: the run works every key out, `or_whole`), never an empty change. Read in `scope`, the run's.
pub(crate) async fn moved_rows(lake: &Lake, table: &str, done: u64, now: u64, scope: &crate::rights::Scope) -> Result<Moved> {
    let meta: TableMeta = lake.cat.get(&table_key(table)).await?.with_context(|| format!("no table {table}"))?;
    let schema = meta.sql_schema()?;
    let shaped = |b: Vec<RecordBatch>| -> Result<Vec<RecordBatch>> { b.iter().filter(|b| b.num_rows() > 0).map(|b| crate::query::conform(b, &schema)).collect() };
    if meta.key.is_empty() {
        let (wrote, gone) = change(lake, table, done, now, scope).await?;
        let own = |df: DataFrame| df.select(schema.fields().iter().map(|f| ident(f.name())).collect::<Vec<_>>()); // (no system column: read for nothing)
        let (wrote, gone) = (own(wrote)?, gone.map(own).transpose()?);
        let gone = match gone {
            Some(g) => frame_rows(&lake.node, g).await?,
            None => vec![],
        };
        return Ok(Moved { added: shaped(frame_rows(&lake.node, wrote).await?)?, gone: shaped(gone)? });
    }
    let by: Vec<String> = meta.key.iter().map(|c| meta.name_of(c).to_string()).collect(); // (SQL's names, as the log's rows have them)
    let written = crate::query::tail(lake, table, done, Some(now), false).await?;
    // (marked as the table holds them: the keys' jsonb compare by value with the table's rows, as `typed_rows` marks them)
    let keys = written.iter().filter(|b| b.num_rows() > 0).map(|b| meta.typed_rows(b.project(&by.iter().map(|c| b.schema().index_of(c)).collect::<std::result::Result<Vec<_>, _>>()?)?)).collect::<Result<Vec<_>>>()?;
    if keys.is_empty() {
        return Ok(Moved { added: vec![], gone: vec![] });
    }
    let named: Vec<Expr> = by.iter().enumerate().map(|(i, c)| ident(c).alias(format!("__k{i}"))).collect();
    let keys = scan(SessionContext::new().read_batches(keys)?.select(named)?.distinct()?.collect().await?.into_iter().filter(|b| b.num_rows() > 0).collect())?;
    Ok(Moved { gone: shaped(of_keys(lake, table, &by, &keys, done, scope).await?)?, added: shaped(of_keys(lake, table, &by, &keys, now, scope).await?)? })
}

/// `table`'s rows of the touched `keys` (`scan`'s, `__k0`, … in key column `by`'s order) exactly as of commit `at`, as a
/// run by key reads them (`semi`): each key first kept to the keys' range, which DataFusion pushes under a keyed
/// table's past (its window partitions by the key).
async fn of_keys(lake: &Lake, table: &str, by: &[String], keys: &Touched, at: u64, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    let ctx = crate::query::session_as_of(lake, &format!("SELECT * FROM {}", crate::write::sql_name(table)), at, scope).await?;
    kept_as_written(&ctx);
    let rows = ctx.table(table_ref(table)).await?.into_unoptimized_plan();
    collected(&lake.node, &ctx, semi(&rows, &by.iter().map(|c| ident(c)).collect::<Vec<_>>(), keys)?).await
}

/// A frame's rows, read as `collected` reads them.
async fn frame_rows(node: &crate::node_state::NodeState, df: DataFrame) -> Result<Vec<RecordBatch>> {
    let (state, plan) = df.into_parts();
    collected(node, &SessionContext::new_with_state(state), plan).await
}

/// The keys a run works out again: a table of them to join with, and each key's least and
/// greatest value, when it holds no NULL and is of a type files keep ranges of (not a float).
pub(crate) struct Touched {
    plan: LogicalPlan,
    /// How many there are.
    keys: usize,
    ranges: Vec<Option<(ScalarValue, ScalarValue)>>,
    /// With its windows' frames, the span of its keys' rows a run reads and works out (`Span`, G1e).
    span: Option<Span>,
    /// A GROUP BY over joins: each table it joins' rows as its run's pick read them (`Work::Keys`), else read in `work_plan`.
    rows: Option<Vec<u64>>,
}

impl Touched {
    /// Is a read of `table`'s rows of these keys quicker where it finds them by their keys first, and unpacks their other columns
    /// then? It is where that leaves most of the file packed, as its largest file's pages tell (`keys_first::LEFT`). Each key is
    /// taken to have one row, and with more than one in `keys_first::APART` rows every page has one: nothing is asked.
    pub(crate) async fn first_by_key(&self, lake: &Lake, table: &TableMeta, keys: &[String]) -> Result<bool> {
        use crate::keys_first::{APART, LEFT};
        let rows: u64 = table.files.iter().map(|f| f.rows).sum();
        let Some(largest) = table.files.iter().max_by_key(|f| f.rows).filter(|_| self.keys as u64 * APART as u64 <= rows) else { return Ok(false) };
        let here = (self.keys as u64 * largest.rows).div_ceil(rows.max(1)) as usize;
        let by: Vec<&str> = keys.iter().map(String::as_str).collect();
        Ok(crate::serve::share_of(lake, largest, &by, here).await?.is_some_and(|s| s <= LEFT))
    }
}

/// The touched keys as a table to join with: one batch of their own (a `DISTINCT`'s batches are
/// slices that each count the whole of what it held).
pub(crate) fn scan(rows: Vec<RecordBatch>) -> Result<Touched> {
    let rows = datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows)?;
    let ranges = rows.columns().iter().map(|c| prunes(c).then(|| crate::sketch::min_max(std::slice::from_ref(c))).flatten()).collect();
    let keys = rows.num_rows();
    let t = datafusion::datasource::MemTable::try_new(rows.schema(), vec![vec![rows]])?;
    Ok(Touched { plan: LogicalPlanBuilder::scan(TOUCHED, datafusion::datasource::provider_as_source(Arc::new(t)), None)?.build()?, keys, ranges, span: None, rows: None })
}

/// Do a column's values make a range a scan prunes files by (`Touched::ranges`, `spanned`): no NULL, and an order a file's
/// bounds keep exactly (not a float).
fn prunes(c: &ArrayRef) -> bool { c.null_count() == 0 && crate::manifest::orderable(c.data_type()) && !c.data_type().is_floating() }

/// A read kept to `column`'s values (its SQL name) between `lo` and `hi` (J8 piece 2): its scans skip the files whose
/// bounds lie outside (`overlapping` counts what it reads).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Near {
    pub(crate) column: String,
    pub(crate) lo: ScalarValue,
    pub(crate) hi: ScalarValue,
}

/// `column`, a column of field `f`, within `lo` and `hi`: the filter by which a scan under it skips files. None where `lo` or `hi`
/// won't cast to its type, and for one that SQL orders otherwise than its files' bounds and `min_max` do: '10' is before '9' there and
/// a jsonb's 10 after its 9, so a filter from '10' to '9' kept no row, and a view lost each group two of which one write touched.
fn kept_within(column: Expr, f: &Field, lo: &ScalarValue, hi: &ScalarValue) -> Option<Expr> {
    if crate::sql_order::keyed(f) {
        return None;
    }
    Some(column.between(lit(lo.cast_to(f.data_type()).ok()?), lit(hi.cast_to(f.data_type()).ok()?)))
}

/// The least and greatest of `column`'s values in `rows`, as `Touched::ranges` takes a key's (`prunes`): None where
/// `rows` lack the column or a row, or it holds a NULL or a float.
fn spanned(rows: &[RecordBatch], column: &str) -> Option<(ScalarValue, ScalarValue)> {
    let cols: Vec<ArrayRef> = rows.iter().map(|b| b.column_by_name(column).cloned()).collect::<Option<_>>()?;
    cols.iter().all(prunes).then(|| crate::sketch::min_max(&cols)).flatten().filter(|(lo, hi)| !lo.is_null() && !hi.is_null())
}

/// The least span holding each of `spans`: None where there is none, one is None, or two are of different types.
fn widest(spans: impl IntoIterator<Item = Option<(ScalarValue, ScalarValue)>>) -> Option<(ScalarValue, ScalarValue)> {
    spans.into_iter().try_fold(None, |w: Option<(ScalarValue, ScalarValue)>, s| {
        let (lo, hi) = s?;
        Some(Some(match w {
            None => (lo, hi),
            Some((a, b)) => (
                if lo.partial_cmp(&a)?.is_lt() { lo } else { a },
                if hi.partial_cmp(&b)?.is_gt() { hi } else { b },
            ),
        }))
    })?
}

fn key(i: usize) -> Expr { Expr::Column(Column::new(Some(TOUCHED), format!("__k{i}"))) }

/// The view's rows as of `now`: of the touched keys only (their rows, and nothing else, go into
/// the `GROUP BY` or the windows), or of every key.
pub(crate) async fn worked_out(lake: &Lake, v: &View, now: u64, touched: Option<&Touched>) -> Result<Vec<RecordBatch>> {
    Ok(worked_out_at(lake, v, now, touched).await?.0)
}

/// `worked_out`, and the wall ms its `now()` read: its session's `query_execution_start_time`, as `write::write_rows_as`
/// takes it, on the machine's clock, which DataFusion reads (Pondra's runs ahead of it in a test build under paused time,
/// `clock::wall_us`). A timed run's mark keeps it (`ages_out`).
pub(crate) async fn worked_out_at(lake: &Lake, v: &View, now: u64, touched: Option<&Touched>) -> Result<(Vec<RecordBatch>, Option<u64>)> {
    let (ctx, plan) = work_plan(lake, v, now, touched).await?;
    rows_at(&lake.node, &ctx, plan).await
}

/// `worked_out`'s plan in its session, before it runs (a test reads the window's rows from its metrics, G1e). A GROUP BY
/// over joins cut to its touched keys (J8 piece 2) is read exactly as of `now` (`query::session_as_of`, as its steps
/// read it: no group of a state that never was, Q7) and cut where its shape's `cuts` say, its shape planned from the
/// same text; a view whose next run adds to its rows is too (`adds_on`), whole or cut.
pub(crate) async fn work_plan(lake: &Lake, v: &View, now: u64, touched: Option<&Touched>) -> Result<(SessionContext, LogicalPlan)> {
    let sql = crate::sys::planned(&v.sql)?;
    // (rows that the next run adds to are its table's as of `now`, and of no later commit)
    let exact = match &v.rerun {
        Some(r) => adds_on(lake, v, r, now).await?,
        None => false,
    };
    let ctx = match exact {
        true => crate::query::session_as_of(lake, &sql, now, &own_work()).await?,
        false => run_session(lake, v, now).await?,
    };
    let plan = crate::engine::sql(&ctx, &sql).await?.into_unoptimized_plan();
    if let (true, Some(t)) = (exact, touched) {
        kept_as_written(&ctx);
        let plan = to_touched(&plan, &table_ref(&v.source), t)?;
        return Ok((ctx, plan));
    }
    let Some(t) = touched else { return Ok((ctx, plan)) };
    if !over_joins(&plan) {
        kept_as_written(&ctx);
        let plan = restrict(&plan, t, None)?;
        return Ok((ctx, plan));
    }
    let scope = crate::rights::Scope::of_session(ctx.state_ref().read().config()); // (the run's: the node's own work)
    let ctx = crate::query::session_as_of(lake, &sql, now, &scope).await?;
    kept_as_written(&ctx);
    let plan = crate::engine::sql(&ctx, &sql).await?.into_unoptimized_plan();
    let (mut c, names) = joined_cuts(lake, v, now, &scope).await?;
    // (each table's rows by the records: a join neither side of which is cut is built from the side with fewer; as the run's
    // pick read them, else read here)
    c.rows = match &t.rows {
        Some(rows) if rows.len() == names.len() => rows.clone(),
        _ => rows_held(lake, &names, now).await?,
    };
    let plan = restrict(&plan, t, Some(&c))?;
    Ok((ctx, plan))
}

/// `plan` with its table's scan read at the touched keys' rows only: a semi join on the keys
/// (`IS NOT DISTINCT FROM`: a NULL key is a group too), directly over the scan under every node. Each
/// node then sees a touched key's rows whole, so each comes out as it would over every row. A GROUP BY
/// over joins (J8 piece 2) is cut where its shape's `cuts` say, each table before the join (`cut_leaves`),
/// and the join's rows are then kept to the touched keys, all of them: a table cut by one key holds other
/// keys' groups too.
fn restrict(plan: &LogicalPlan, touched: &Touched, cuts: Option<&Cuts>) -> Result<LogicalPlan> {
    let plan = peeled(plan); // (rows are a set: the order is left out)
    // (G1e: the keys' rows within the span read, a filter the scan prunes files by, and of the rows worked out only those
    // within the span out, whose frames they hold whole)
    let within_span = |cut: LogicalPlan| match &touched.span {
        Some(s) => cut_to(&cut, &ident(&s.name), &s.out),
        None => Ok(cut),
    };
    if joined_windows(plan).is_some() {
        return within_span(restrict_joined(plan, touched)?);
    }
    let k = keyed(plan).context("a view kept by key is a GROUP BY or windows within keys")?;
    if let Some(c) = cuts {
        ensure!(touched.span.is_none(), "a GROUP BY over joins reads no window's span");
        return at_join(plan, &|join: &LogicalPlan| semi(&cut_leaves(join, &c.join, c, touched)?.0, &k.by, touched));
    }
    ensure!(join_under(&k.low).is_none(), "a GROUP BY over joins is cut only where its shape's cuts say");
    within_span(cut_scan(plan, &|scan: &LogicalPlan| semi(&spanning(scan, touched)?, &k.by, touched))?)
}

/// `restrict` of a view of one table's rows, `of`, that a session reads as they were (`session_as_of`): such a read may be a query of its
/// own (its rows and those changed since), with a join in it, so the view's keys are found over a table of its columns in its place.
fn to_touched(plan: &LogicalPlan, of: &TableReference, touched: &Touched) -> Result<LogicalPlan> {
    ensure!(touched.span.is_none(), "rows read as they were have no span");
    let bare = |read: &LogicalPlan| {
        let name = read.schema().iter().find_map(|(q, _)| q.cloned()).unwrap_or(of.clone());
        let columns = datafusion::datasource::empty::EmptyTable::new(Arc::new(read.schema().as_arrow().clone()));
        Ok(LogicalPlanBuilder::scan(name, datafusion::datasource::provider_as_source(Arc::new(columns)), None)?.build()?)
    };
    let plan = peeled(plan); // (rows are a set: the order is left out)
    let by = keyed(&cut_read(plan, of, &bare)?).context("a view kept by key is a GROUP BY or windows within keys")?.by;
    cut_read(plan, of, &|read: &LogicalPlan| semi(read, &by, touched))
}

/// `table` read where the run's span reads it (G1e): whole with no span, and where the span's column is another table's
/// that it is joined to.
fn spanning(table: &LogicalPlan, touched: &Touched) -> Result<LogicalPlan> {
    match &touched.span {
        Some(s) if column_of(&s.at, table).is_some() => cut_to(table, &s.at, &s.read),
        _ => Ok(table.clone()),
    }
}

/// The column `at` is, where it is `table`'s, one of those a window's rows are joined from (`Frame::at`, `Span::at`).
fn column_of<'a>(at: &'a Expr, table: &LogicalPlan) -> Option<&'a Column> { at.try_as_col().filter(|c| table.schema().has_column(c)) }

/// `plan` with its first join under its single-input nodes replaced by `f` of it.
fn at_join(plan: &LogicalPlan, f: &dyn Fn(&LogicalPlan) -> Result<LogicalPlan>) -> Result<LogicalPlan> {
    if let LogicalPlan::Join(_) = plan {
        return f(plan);
    }
    let [input] = plan.inputs()[..] else { bail!("a GROUP BY over joins reads a join under its nodes") };
    Ok(plan.with_new_exprs(plan.expressions(), vec![at_join(input, f)?])?)
}

/// `real`, a run's plan from its first join under a GROUP BY down, with each table `cuts` names read at the touched
/// keys' rows (`semi_at`). It is walked beside `shape`, the same from the view's shape (`rerun::shape`), where `cuts`
/// were worked out: a table is the node of `real` that stands where `shape` scans it (a lake table's query, inlined
/// there, is never walked into). A join is built from its right input where that alone is cut, or where neither is and
/// fewer rows are under it (`Cuts::rows`; DataFusion hashes the left input: `kept_as_written`), its columns put back in
/// J's order. And whether a table under `real` was cut.
fn cut_leaves(real: &LogicalPlan, shape: &LogicalPlan, c: &Cuts, touched: &Touched) -> Result<(LogicalPlan, bool)> {
    if let LogicalPlan::TableScan(s) = shape {
        let at: Vec<(usize, Expr)> = c.cuts.iter().filter(|x| x.leaf == s.table_name).map(|x| (x.key, x.column.clone())).collect();
        return Ok(match at.is_empty() {
            true => (real.clone(), false),
            false => (semi_at(real, &at, touched)?, true),
        });
    }
    ensure!(std::mem::discriminant(real) == std::mem::discriminant(shape) && real.inputs().len() == shape.inputs().len(), "the run's plan isn't its shape's under the join");
    let (mut inputs, mut cut) = (vec![], vec![]);
    for (r, s) in real.inputs().into_iter().zip(shape.inputs()) {
        let (p, k) = cut_leaves(r, s, c, touched)?;
        inputs.push(p);
        cut.push(k);
    }
    let any = cut.contains(&true);
    let LogicalPlan::Join(j) = real else { return Ok((real.with_new_exprs(real.expressions(), inputs)?, any)) };
    let [left, right]: [LogicalPlan; 2] = inputs.try_into().map_err(|_| anyhow::anyhow!("a join of two inputs"))?;
    let (left, right) = (Arc::new(left), Arc::new(right));
    // (built from its right input where that alone is cut, or, neither cut, where fewer rows are under it (`rows_under`))
    let s = shape.inputs();
    let from_right = match (cut[0], cut[1]) {
        (false, true) => true,
        (false, false) => matches!((rows_under(c, s[1]), rows_under(c, s[0])), (Some(r), Some(l)) if r < l),
        _ => false,
    };
    let joined = match from_right {
        // (J's columns put back in their order)
        true => {
            let cols = j.schema.columns().into_iter().map(Expr::Column).collect();
            let turned = crate::rules_of_change::built(j, right, left, true, j.join_type.swap())?;
            LogicalPlan::Projection(datafusion::logical_expr::Projection::try_new(cols, Arc::new(turned))?)
        }
        false => crate::rules_of_change::built(j, left, right, false, j.join_type)?,
    };
    Ok((joined, any))
}

/// The rows of the tables under `p`, a part of a GROUP BY over joins' shape, by `c.rows`: None where one isn't counted.
fn rows_under(c: &Cuts, p: &LogicalPlan) -> Option<u64> {
    match p {
        LogicalPlan::TableScan(s) => c.rows.get(c.leaves.iter().position(|l| *l == s.table_name)?).copied(),
        _ => p.inputs().into_iter().try_fold(0_u64, |n, i| Some(n.saturating_add(rows_under(c, i)?))),
    }
}

/// `restrict` for windows over tables joined on their keys: each table under the join cut to the
/// touched keys (`within`), and the one their frames are ordered by to the span (`spanning`).
fn restrict_joined(plan: &LogicalPlan, touched: &Touched) -> Result<LogicalPlan> {
    Ok(match plan {
        LogicalPlan::Window(_) => {
            let (by, _) = partitioned(plan).context("windows kept by key share a PARTITION BY column")?;
            within(plan, &by.into_iter().map(Expr::Column).collect::<Vec<_>>(), touched)?
        }
        LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::SubqueryAlias(_) => plan.with_new_exprs(plan.expressions(), vec![restrict_joined(plan.inputs()[0], touched)?])?,
        _ => bail!("a view kept by key is a GROUP BY or windows within keys"),
    })
}

/// A stack of windows over only the touched keys' rows: each table a join under them reads cut to
/// them before it is joined, or the rows under them as they come.
fn within(plan: &LogicalPlan, by: &[Expr], touched: &Touched) -> Result<LogicalPlan> {
    Ok(match plan {
        LogicalPlan::Window(w) => LogicalPlan::Window(datafusion::logical_expr::Window::try_new(w.window_expr.clone(), Arc::new(within(&w.input, by, touched)?))?),
        _ => match by.iter().map(|e| e.try_as_col().cloned()).collect::<Option<Vec<_>>>().and_then(|by| joined(plan, &by)) {
            Some(tables) => cut(plan, &tables, touched)?,
            None => semi(plan, by, touched)?,
        },
    })
}

/// `plan` with each of `tables` cut to its rows of the touched keys.
fn cut(plan: &LogicalPlan, tables: &[(LogicalPlan, Vec<Column>)], touched: &Touched) -> Result<LogicalPlan> {
    if let Some((_, by)) = tables.iter().find(|(t, _)| t == plan) {
        return semi(&spanning(plan, touched)?, &by.iter().cloned().map(Expr::Column).collect::<Vec<_>>(), touched);
    }
    let inputs = plan.inputs().into_iter().map(|i| cut(i, tables, touched)).collect::<Result<Vec<_>>>()?;
    Ok(plan.with_new_exprs(plan.expressions(), inputs)?)
}

/// `input`'s rows whose `by` is a touched key. The touched keys are the side the join holds, and
/// `input`'s rows stream past them as they are read. A key column is first kept to the touched
/// keys' range: the join can't skip anything, but the scans below skip the files and batches a
/// filter rules out (the newest auctions' bids, not every bid), and every row the join keeps is
/// in that range.
fn semi(input: &LogicalPlan, by: &[Expr], touched: &Touched) -> Result<LogicalPlan> {
    semi_at(input, &by.iter().cloned().enumerate().collect::<Vec<_>>(), touched)
}

/// `semi` for columns `at`, each `(i, column)` equal to touched key `i` (a table under a GROUP BY over joins may be cut
/// by some keys only, or by one key through two of its columns, `cut_leaves`): each such column first kept to its key's
/// range, then `input`'s rows streamed past the touched keys.
fn semi_at(input: &LogicalPlan, at: &[(usize, Expr)], touched: &Touched) -> Result<LogicalPlan> {
    let on: Vec<Expr> = at.iter().map(|(i, g)| same(g.clone().unalias(), key(*i))).collect();
    let ranged = at.iter().filter_map(|(i, g)| {
        let (c, (lo, hi)) = (g.clone().unalias().try_as_col()?.clone(), touched.ranges.get(*i)?.as_ref()?);
        let (_, field) = input.schema().qualified_field_from_column(&c).ok()?;
        kept_within(Expr::Column(c), field, lo, hi)
    });
    let ranged = ranged.reduce(Expr::and);
    let mut input = LogicalPlanBuilder::from(input.clone());
    if let Some(f) = ranged {
        input = input.filter(f)?;
    }
    Ok(LogicalPlanBuilder::from(touched.plan.clone()).join_on(input.build()?, JoinType::RightSemi, on)?.build()?)
}

/// `input`'s rows whose `at` is within `range` (G1e): a filter, by which a scan under it skips files and batches.
fn cut_to(input: &LogicalPlan, at: &Expr, (lo, hi): &(ScalarValue, ScalarValue)) -> Result<LogicalPlan> {
    Ok(LogicalPlanBuilder::from(input.clone()).filter(at.clone().between(lit(lo.clone()), lit(hi.clone())))?.build()?)
}

/// A run by key's session joins as `semi` says. DataFusion would swap the sides by its estimates,
/// which count a table by its files' compressed bytes, and so held the whole table instead: every
/// batch out of the join then pointed into all of it, and a window's sort above it counted
/// gigabytes and failed (Nexmark's q18 at 2M events). The view's own joins (windows over tables
/// joined on their key) are then run as written too.
fn kept_as_written(ctx: &SessionContext) {
    ctx.state_ref().write().config_mut().options_mut().optimizer.join_reordering = false;
}

/// The view's rows that a run's work replaces, or works its own out from (`old_rows`): none for rows that only go on.
async fn replaced(lake: &Lake, view: &str, r: &Rerun, work: &Work, touched: Option<&Touched>, at: u64) -> Result<Vec<RecordBatch>> {
    match work {
        Work::On(_) => Ok(vec![]),
        _ => old_rows(lake, view, work.by(r), touched, at).await,
    }
}

/// The view's rows of the touched groups (or all of them) as of commit `at`, with their `_row_id`,
/// `_created_at` and `_version`.
pub(crate) async fn old_rows(lake: &Lake, view: &str, keys: &[String], touched: Option<&Touched>, at: u64) -> Result<Vec<RecordBatch>> {
    let (ctx, plan) = kept_rows(lake, view, keys, touched, at).await?;
    collected(&lake.node, &ctx, plan).await
}

/// `old_rows`, planned.
async fn kept_rows(lake: &Lake, view: &str, keys: &[String], touched: Option<&Touched>, at: u64) -> Result<(SessionContext, LogicalPlan)> {
    let sql = format!("SELECT *, {ROW_ID}, {CREATED}, {VERSION} FROM {}", crate::write::sql_name(view));
    let ctx = session_for(lake, &sql, "", Some(at), &own_work()).await?;
    let mut plan = ctx.sql(&crate::sys::hide(&sql)).await?.into_unoptimized_plan(); // (`*` without the system columns)
    if let Some(t) = touched {
        kept_as_written(&ctx);
        if let Some(s) = &t.span {
            plan = cut_to(&plan, &ident(&s.name), &s.out)?; // (G1e: the rows a run of the span works out; the rest stay)
        }
        plan = semi(&plan, &keys.iter().map(|k| ident(k)).collect::<Vec<_>>(), t)?;
        let first = match lake.cat.meta(&table_key(view)).await? { Some(m) => t.first_by_key(lake, &m, keys).await?, None => false };
        if first {
            ctx.state_ref().write().config_mut().options_mut().execution.parquet.pushdown_filters = true; // (their keys first)
        }
    }
    Ok((ctx, plan))
}

/// The rows of GROUP BY view `view` (its table `meta`) of the groups `keys`, a batch of its key's columns, as of commit `at`: its
/// partial rows merged as a read merges them, and not finished (`finish::PARTS`), in its table's columns.
pub(crate) async fn parts_of(lake: &Lake, view: &str, meta: &TableMeta, keys: RecordBatch, at: u64, scope: &crate::rights::Scope) -> Result<RecordBatch> {
    let sql = format!("SELECT * FROM {}", crate::text::quoted(&format!("{}{view}", crate::finish::PARTS)));
    let ctx = session_for(lake, &sql, "", Some(at), scope).await?;
    kept_as_written(&ctx);
    let plan = crate::engine::sql(&ctx, &sql).await?.into_unoptimized_plan();
    let by: Vec<Expr> = meta.key.iter().map(|k| ident(k)).collect();
    let schema = meta.schema()?;
    let keys = scan(vec![as_keys(&meta.key, &meta.typed_rows(keys)?)?])?;
    let rows = collected(&lake.node, &ctx, semi(&plan, &by, &keys)?).await?;
    Ok(datafusion::arrow::compute::concat_batches(&schema, &rows.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?)?)
}

/// The view's rows `old` as a run reads them (`old_rows`), in one batch of its table's columns, then `_row_id`,
/// `_created_at` and `_version`.
pub(crate) fn conformed(meta: &TableMeta, old: &[RecordBatch]) -> Result<RecordBatch> {
    let mut fields = meta.schema()?.fields().to_vec();
    fields.extend([Field::new(ROW_ID, DataType::Int64, true), Field::new(CREATED, crate::sys::time(), true), Field::new(VERSION, DataType::Int64, true)].map(Arc::new));
    let olds = Arc::new(Schema::new(fields));
    Ok(datafusion::arrow::compute::concat_batches(&olds, &old.iter().map(|b| crate::query::conform(b, &olds)).collect::<Result<Vec<_>>>()?)?)
}

/// What a run changes: the old rows (with their system columns) that aren't among the new ones,
/// and the new rows that aren't among the old, each with the id and time of the old row of its
/// key it replaces (an update in the change feed), or none (a new group). Rows compared whole, by
/// Arrow's row format: NULLs equal, as a key's are. No `keys`: a row's key is all of it.
fn diff(meta: &TableMeta, keys: &[String], old: &[RecordBatch], new: &[RecordBatch]) -> Result<(RecordBatch, RecordBatch)> {
    use datafusion::arrow::compute::{concat_batches, filter_record_batch, take, take_record_batch};
    use datafusion::arrow::row::{RowConverter, SortField};
    let s = meta.schema()?;
    let old = conformed(meta, old)?;
    let olds = old.schema();
    let new = concat_batches(&s, &new.iter().map(|b| crate::query::cast_as(b, &s)).collect::<Result<Vec<_>>>()?)?;
    let all: Vec<usize> = (0..s.fields().len()).collect();
    let at: Vec<usize> = match keys.is_empty() {
        true => all.clone(), // (no keys: rows matched whole)
        false => keys.iter().map(|k| s.index_of(k)).collect::<Result<_, _>>()?,
    };
    // (one converter per pair, so the rows of old and new compare)
    // (a key as `=` has it, -0.0 as 0.0 and 24 hours as a day; the rest of a row is another where an interval is written another way)
    let typed = meta.typed_schema()?; // (a jsonb key compares by value: its field is marked)
    let spelled = |i: usize, c: &ArrayRef| if at.contains(&i) && !keys.is_empty() { crate::sql_order::one_spelling(typed.field(i), c) } else { Ok(crate::order_keys::zeroed(c)) };
    let pair = |cols: &[usize], new: &RecordBatch| -> Result<(datafusion::arrow::row::Rows, datafusion::arrow::row::Rows)> {
        let c = RowConverter::new(cols.iter().map(|&i| SortField::new(s.field(i).data_type().clone())).collect())?;
        let get = |b: &RecordBatch| cols.iter().map(|&i| spelled(i, b.column(i))).collect::<datafusion::common::Result<Vec<ArrayRef>>>();
        Ok((c.convert_columns(&get(&old)?)?, c.convert_columns(&get(new)?)?))
    };
    let (old_key, new_key) = pair(&at, &new)?;
    let mut by_key: HashMap<&[u8], Vec<usize>> = HashMap::new();
    for i in 0..old.num_rows() {
        by_key.entry(old_key.row(i).data()).or_default().push(i);
    }
    // (a new row whose key has no old row is new, so its whole row is never converted)
    let matched: Vec<usize> = (0..new.num_rows()).filter(|&j| by_key.contains_key(new_key.row(j).data())).collect();
    // (no keys: the key is the whole row, so a row found by it is the same)
    let whole = match keys.is_empty() {
        true => None,
        false => Some(pair(&all, &take_record_batch(&new, &UInt32Array::from(matched.iter().map(|&j| j as u32).collect::<Vec<_>>()))?)?),
    };
    let mut gone = vec![true; old.num_rows()];
    let mut kept = vec![false; new.num_rows()];
    for (m, &j) in matched.iter().enumerate() {
        let same = by_key[new_key.row(j).data()].iter().copied().find(|&i| gone[i] && whole.as_ref().is_none_or(|(o, n)| o.row(i) == n.row(m)));
        if let Some(i) = same {
            gone[i] = false; // (came out the same: stays as it is)
            kept[j] = true;
        }
    }
    let put: Vec<usize> = (0..new.num_rows()).filter(|&j| !kept[j]).collect();
    let mut replaced = vec![false; old.num_rows()];
    let mut prior: Vec<Option<u32>> = vec![];
    for &j in &put {
        let i = by_key.get(new_key.row(j).data()).and_then(|is| is.iter().copied().find(|&i| gone[i] && !replaced[i]));
        if let Some(i) = i {
            replaced[i] = true;
        }
        prior.push(i.map(|i| i as u32));
    }
    let from_old = UInt32Array::from(prior);
    let mut columns: Vec<ArrayRef> = match put.len() == new.num_rows() {
        true => new.columns().to_vec(), // (every new row, in order: nothing to take)
        false => {
            let picked = UInt32Array::from(put.iter().map(|&j| j as u32).collect::<Vec<_>>());
            new.columns().iter().map(|c| take(c, &picked, None)).collect::<Result<_, _>>()?
        }
    };
    let mut out_fields = s.fields().to_vec();
    for c in [ROW_ID, CREATED] {
        let i = olds.index_of(c)?;
        columns.push(take(old.column(i), &from_old, None)?);
        out_fields.push(olds.fields()[i].clone());
    }
    let new = RecordBatch::try_new(Arc::new(Schema::new(out_fields)), columns)?;
    let old = filter_record_batch(&old, &datafusion::arrow::array::BooleanArray::from(gone))?;
    Ok((old, new))
}

/// The rows of view `v` after a change it can't take from its rows alone (`views::rework`, M18a), as of commit `at`, of the
/// groups the change's old and new rows touch: its query over its source then without `old` (by `_row_id`; by key when the
/// source is a GROUP BY view's table, whose old rows are its groups as they were) and with `new`, cut to those groups as
/// a run by key cuts them (`semi`). The source's rows stream through it: a group may hold most of the table. A key that
/// doesn't trace to the table cuts nothing, so these may hold more groups: the caller keeps the touched ones.
pub(crate) async fn after_change(lake: &Lake, v: &View, src: &TableMeta, old: &[RecordBatch], new: &[RecordBatch], at: u64, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    // (the view over its source as a plain table: how the source keeps its rows, a GROUP BY view's combining read with
    // its markers, is the source's own, read below as of `at`)
    let planned = crate::sys::planned(&v.sql)?;
    let ctx = crate::query::over_ctx(lake, &v.source, src.sql_schema()?, vec![], &planned, scope).await?;
    kept_as_written(&ctx);
    let plan = crate::engine::sql(&ctx, &planned).await?.into_unoptimized_plan();
    let k = keyed(peeled(&plan)).context("a GROUP BY view's groups")?;
    let table = scan_of(&k.low).context("a GROUP BY view of one table")?;
    let LogicalPlan::TableScan(t) = table else { bail!("a GROUP BY view of one table") };
    let some = |b: &[RecordBatch]| b.iter().filter(|b| b.num_rows() > 0).cloned().collect::<Vec<_>>();
    let shaped = |p: LogicalPlan| in_place_of(table, &p);
    let rows = |b: &[RecordBatch]| -> Result<Option<LogicalPlan>> {
        let b = some(b);
        if b.is_empty() {
            return Ok(None);
        }
        Ok(Some(shaped(ctx.read_batches(b)?.into_unoptimized_plan())?))
    };
    let union = |a: LogicalPlan, b: LogicalPlan| -> Result<LogicalPlan> { Ok(LogicalPlanBuilder::from(a).union(b)?.alias(t.table_name.clone())?.build()?) };
    // (the groups: the lowest key node's keys over the change's rows, through the nodes under it, as `touched` reads them)
    let Some(changed) = [rows(old)?, rows(new)?].into_iter().flatten().try_fold(None, |all: Option<LogicalPlan>, p| -> Result<_> {
        Ok(Some(match all {
            Some(a) => union(a, p)?,
            None => p,
        }))
    })?
    else {
        return Ok(vec![]);
    };
    let low = cut_scan(&k.low, &|_: &LogicalPlan| Ok(changed.clone()))?;
    let keys: Vec<Expr> = k.low_by.iter().enumerate().map(|(i, g)| g.clone().alias(format!("__k{i}"))).collect();
    let touched = some(&collected(&lake.node, &ctx, LogicalPlanBuilder::from(low).project(keys)?.distinct()?.build()?).await?);
    if touched.is_empty() {
        return Ok(vec![]);
    }
    let touched = scan(touched)?;
    // (the source as of `at`, with its system columns, but the old rows; then the new ones)
    let sys = session_for(lake, &format!("SELECT {ROW_ID} FROM {}", crate::write::sql_name(&v.source)), "", Some(at), scope).await?;
    let then = sys.table(table_ref(&v.source)).await?.alias("__then")?;
    let by: Vec<String> = match src.merge.is_empty() {
        true => vec![ROW_ID.to_string()],
        false => src.key.clone(),
    };
    let gone = some(old);
    let kept = match gone.is_empty() {
        true => then,
        false => {
            let ids = sys.read_batches(gone)?.select(by.iter().map(|c| ident(c)).collect::<Vec<_>>())?.alias("__old")?;
            without(then, ids, &by)?
        }
    };
    let after = shaped(kept.into_unoptimized_plan())?;
    let after = match rows(new)? {
        Some(n) => union(after, n)?,
        None => after,
    };
    let after = semi(&after, &k.by, &touched)?;
    collected(&lake.node, &ctx, cut_scan(&plan, &|_: &LogicalPlan| Ok(after.clone()))?).await
}

/// `then`'s rows (`__then`) but those `gone` (`__old`) names by `by`. The rows gone are the side the join holds, as `semi`'s
/// touched keys are: the table's stream past them.
fn without(then: DataFrame, gone: DataFrame, by: &[String]) -> Result<DataFrame> {
    let on: Vec<Expr> = by.iter().map(|c| same(Expr::Column(Column::new(Some("__old"), c)), Expr::Column(Column::new(Some("__then"), c)))).collect();
    Ok(gone.join_on(then, JoinType::RightAnti, on)?)
}

/// A table a write changed, as a GROUP BY view that reads it works its groups out again (M18b, `views::rework`): its
/// entry, the rows the write took back (old versions, deleted ones) and those it added.
pub(crate) struct Written {
    pub table: String,
    pub meta: TableMeta,
    pub old: Vec<RecordBatch>,
    pub new: Vec<RecordBatch>,
}

impl Written {
    /// What a row of the table is known by: its key, else its id. (SQL's names, as the rows have them)
    fn by(&self) -> Vec<String> {
        match self.meta.key.is_empty() {
            true => vec![ROW_ID.to_string()],
            false => self.meta.key.iter().map(|c| self.meta.name_of(c).to_string()).collect(),
        }
    }

    /// `rows` by what they are known by alone, by name (a write's batches may differ in their other columns), marked as the table
    /// holds them, so a jsonb key matches the table's rows by value.
    fn named(&self, rows: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
        let by = self.by();
        rows.iter().filter(|b| b.num_rows() > 0).map(|b| {
            let at = by.iter().map(|c| b.schema().index_of(c)).collect::<std::result::Result<Vec<_>, _>>()?;
            self.meta.typed_rows(b.project(&at)?)
        }).collect()
    }

    /// The table as of commit `at`, named `__then`, with its system columns (the ids its old rows are matched by), and the
    /// session that reads it.
    async fn then(&self, lake: &Lake, at: u64, scope: &crate::rights::Scope) -> Result<(SessionContext, DataFrame)> {
        let sys = session_for(lake, &format!("SELECT {ROW_ID} FROM {}", crate::write::sql_name(&self.table)), "", Some(at), scope).await?;
        let then = sys.table(table_ref(&self.table)).await?.alias("__then")?;
        Ok((sys, then))
    }

    /// The rows the write takes from its table as of commit `at` and those it gives it: an append table's as they came; a keyed
    /// table's new ones are its upserts the table keeps, one a key and none of a key they delete, and its old ones the rows of those
    /// keys they replace (`change::kept_and_replaced`: a row with an older `order_by` than its key's replaces nothing), found as a
    /// load's are (`txn::replaced_by`: by the key, where a join would read the whole table).
    pub(crate) async fn rows(&self, lake: &Lake, at: u64) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
        let some = |b: &[RecordBatch]| b.iter().filter(|b| b.num_rows() > 0).cloned().collect::<Vec<_>>();
        if self.meta.key.is_empty() {
            return Ok((some(&self.old), some(&self.new)));
        }
        let keys = [self.named(&self.new)?, self.named(&self.old)?].concat();
        let Some(keys) = crate::rules::concat_conformed(&keys)? else { return Ok((vec![], vec![])) };
        let meta = self.meta.logical_ref();
        let had = crate::rules::concat_conformed(&crate::txn::replaced_by(lake, &self.table, &meta, &keys, at).await?)?;
        let columns = crate::change::with_ids(&crate::answer::schema(&self.meta.logical_columns())?);
        let new = datafusion::arrow::compute::concat_batches(&columns, &self.new.iter().map(|b| crate::query::conform(b, &columns)).collect::<Result<Vec<_>>>()?)?;
        let (kept, replaced) = crate::change::kept_and_replaced(&meta, &new, had.as_ref())?;
        Ok((some(&Vec::from_iter(replaced)), some(&[kept])))
    }
}

/// How a step of a change taken one table a step reads a table (F3, J8 piece 2): as it is after the change (`Now`), as
/// its change (`Change`), or as it was before (`Done`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Read {
    Now,
    Change,
    Done,
}

/// The order a change of the tables a view joins is taken in, one table a step (F3, J8 piece 2): step i reads the
/// tables before it in `order` as they are now, its own as its change, and the ones after it as they were, so the steps
/// add up to the whole change. A table not in `order` didn't change: it reads as it is now. `after_writes` takes its
/// writes in their order; a step run on another node carries it (`Run::Delta`), so each reads alike.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Steps {
    pub(crate) order: Vec<String>,
}

impl Steps {
    pub(crate) fn read(&self, step: usize, table: &str) -> Read {
        match self.order.iter().position(|t| t == table).map(|i| i.cmp(&step)) {
            Some(std::cmp::Ordering::Equal) => Read::Change,
            Some(std::cmp::Ordering::Less) | None => Read::Now,
            Some(std::cmp::Ordering::Greater) => Read::Done,
        }
    }
}

/// The keys `by` one step of a change touches (F3): `plan`, the view's query with its tables read as `Steps::read` says
/// and `table` read as `changed` (its change), made by the join rule to give the rows the change adds or takes away
/// (`rules_of_change::delta`; `was` and `is`, `table` as it was and as it is, for an outer join's NULL-padded rows), and
/// `by` over them, each once. None when the rule can't (`table` read on both sides of a join): the caller works every
/// group out. `changed` is the very provider `plan` scans (`fresh::changed`): `delta` finds its scan by that pointer, and a
/// `ViewTable` is inlined, so no scan would hold it. Its rows are read as `collected` reads them (`frame_rows`).
pub(crate) async fn step_keys(node: &crate::node_state::NodeState, state: datafusion::execution::SessionState, plan: LogicalPlan, by: &[Expr], table: &str, changed: &Arc<dyn datafusion::catalog::TableProvider>, was: &Arc<dyn datafusion::catalog::TableProvider>, is: &Arc<dyn datafusion::catalog::TableProvider>) -> Result<Option<Vec<RecordBatch>>> {
    let Some(plan) = crate::rules_of_change::delta(plan, table, changed, was, is)? else {
        return Ok(None);
    };
    Ok(Some(frame_rows(node, DataFrame::new(state, plan).select(by.to_vec())?.distinct()?).await?))
}

/// `p`'s rows as a table's columns (`schema`), by name: what it lacks is NULL.
fn shaped(p: LogicalPlan, schema: &Schema) -> Result<LogicalPlan> {
    let cols = as_fields(&p, schema.fields())?;
    Ok(LogicalPlanBuilder::from(p).project(cols)?.build()?)
}

/// Table `t` as `ctx` reads it, in `schema`'s columns (`shaped`): a view of its plan there, which a plan made in another
/// session inlines where it scans `t`.
async fn as_read(ctx: &SessionContext, t: &str, schema: &Schema) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    let rows = ctx.table(table_ref(t)).await?.into_unoptimized_plan();
    Ok(Arc::new(datafusion::datasource::ViewTable::new(shaped(rows, schema)?, None)))
}

/// `p`, a table as a step reads it (`as_read`: a view of its plan), at its rows within `near`, each column between its
/// bounds (J8 piece 2, `meets`): a view of the same plan under a filter, by which the scan under it skips the files whose
/// bounds lie outside (`manifest::pruned`). A near on a column `p` hasn't, or whose values won't cast to its type, says
/// nothing; `p` itself where nothing is said.
fn bounded(p: &Arc<dyn datafusion::catalog::TableProvider>, near: &[Near]) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    let schema = p.schema();
    let kept = near.iter().filter_map(|n| kept_within(ident(&n.column), schema.field_with_name(&n.column).ok()?, &n.lo, &n.hi)).reduce(Expr::and);
    let Some(f) = kept else { return Ok(p.clone()) };
    let rows = p.get_logical_plan().context("a table as a step reads it is a view of its plan (`as_read`)")?.into_owned();
    Ok(Arc::new(datafusion::datasource::ViewTable::new(LogicalPlanBuilder::from(rows).filter(f)?.build()?, None)))
}

/// A write to tables a GROUP BY view reads besides its source alone (the tables it joins: M18b): the groups it touches
/// and those groups' rows after it, as of commit `at`. The groups: the view's `keys` over the rows its query gives or
/// loses as each written table, in turn, goes from its rows as of `at` to its rows after (the tables before it read as
/// they are after, those after it as of `at`, every other one as of `at`: one table's write each step), the join rule's
/// (`rules_of_change::delta`, outer joins' NULL-padded rows too). Right for inner and outer joins with no subquery and no
/// table read on both sides of a join (`rules_of_change::plain_joins`; `delta` says None for the last); else
/// `whole`: every group the view (`target`) holds as of `at` and every group it would. Their rows: the query
/// over the tables after the write (each written one as of `at` without its old rows, plus its new ones), cut to those
/// groups. `carried`: system columns of the view's source that its query carries through (a row view of the tables it
/// joins, M18c: its rows keep their source row's `_row_id` and `_created_at`, its `keys` then), its source read with them.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn after_writes(lake: &Lake, target: &str, v: &View, keys: &[String], writes: &[Written], at: u64, scope: &crate::rights::Scope, carried: &[&str]) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>)> {
    use datafusion::datasource::{MemTable, ViewTable};
    let sql = crate::sys::planned(&v.sql)?;
    let some = |b: &[RecordBatch]| b.iter().filter(|b| b.num_rows() > 0).cloned().collect::<Vec<_>>();
    let columns = |w: &Written| -> Result<SchemaRef> {
        let schema = w.meta.sql_schema()?;
        if w.table == v.source {
            let more: Vec<(String, String)> = crate::sys::columns().into_iter().filter(|(c, _)| carried.contains(&c.as_str())).collect();
            return crate::answer::schema_and(&schema, &more);
        }
        Ok(schema)
    };
    let union = |a: LogicalPlan, b: Option<LogicalPlan>| -> Result<LogicalPlan> {
        Ok(match b {
            Some(b) => LogicalPlanBuilder::from(a).union(b)?.build()?,
            None => a,
        })
    };
    let mut after = vec![]; // (each written table: as it is after the write (`kept`), as it was (`was`, as of `at`); its old rows and new)
    for w in writes {
        let schema = columns(w)?;
        let (sys, then) = w.then(lake, at, scope).await?;
        let (old, new) = w.rows(lake, at).await?;
        let new_plan = match new.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()? {
            n if n.is_empty() => None,
            n => Some(shaped(sys.read_batches(n)?.into_unoptimized_plan(), &schema)?),
        };
        let kept = match old.is_empty() {
            true => then.clone(),
            false => without(then.clone(), sys.read_batches(w.named(&old)?)?.alias("__old")?, &w.by())?,
        };
        let was = shaped(then.into_unoptimized_plan(), &schema)?;
        let kept = union(shaped(kept.into_unoptimized_plan(), &schema)?, new_plan)?;
        after.push((w, schema, kept, was, old, new));
    }
    // (a session for the view's query with tables read as `read` gives them)
    let with = |read: Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)>| {
        let sql = sql.clone();
        async move {
            let ctx = session_for(lake, &sql, "", Some(at), scope).await?;
            kept_as_written(&ctx);
            for (t, provider) in read {
                let _ = ctx.deregister_table(table_ref(&t));
                ctx.register_table(table_ref(&t), provider)?;
            }
            let df = crate::engine::sql(&ctx, &sql).await?;
            anyhow::Ok(match carried.is_empty() {
                true => df,
                false => DataFrame::new(ctx.state(), crate::views::carry(df.into_unoptimized_plan(), carried, &v.source)?),
            })
        }
    };
    let view = |p: &LogicalPlan| -> Arc<dyn datafusion::catalog::TableProvider> { Arc::new(ViewTable::new(p.clone(), None)) };
    let now = with(after.iter().map(|(w, _, a, ..)| (w.table.clone(), view(a))).collect()).await?;
    // (read off the view's own shape: `now`'s plan holds each written table's rows then and now inlined, a union)
    let drawn = shape(lake, &sql, &v.source, Some(at), scope).await?;
    let mut plain = drawn.as_ref().is_some_and(|p| crate::rules_of_change::plain_joins(p, (!carried.is_empty()).then_some(v.source.as_str())));
    let mut touched: Vec<RecordBatch> = vec![];
    if plain {
        // (each written table in turn: the ones before it as they are now, the ones after it as they were: one table's
        // write each step, which the join rule takes exactly, `Steps`, `step_keys`. The written tables are distinct, so a
        // table's place in `order` is its place in `after`)
        let steps = Steps { order: after.iter().map(|(w, ..)| w.table.clone()).collect() };
        let by: Vec<Expr> = keys.iter().map(|k| ident(k)).collect();
        let as_of = |i: usize, rows: Arc<dyn datafusion::catalog::TableProvider>| -> Vec<(String, Arc<dyn datafusion::catalog::TableProvider>)> {
            after.iter().map(|(o, _, kept, was, ..)| (o.table.clone(), match steps.read(i, &o.table) {
                Read::Change => rows.clone(),
                Read::Now => view(kept),
                Read::Done => view(was),
            })).collect()
        };
        for (i, (w, schema, kept, was, old, new)) in after.iter().enumerate() {
            let rows: Vec<RecordBatch> = old.iter().chain(new).map(|b| crate::query::conform(b, schema)).collect::<Result<_>>()?;
            if rows.is_empty() {
                continue; // (a table read as it was, written by none of these rows: a row view's source, always listed)
            }
            let written = crate::fresh::changed(schema.clone(), rows);
            let (state, plan) = with(as_of(i, written.clone())).await?.into_parts();
            let Some(found) = step_keys(&lake.node, state, plan, &by, &w.table, &written, &view(was), &view(kept)).await? else {
                plain = false; // (its rows meet themselves: every group, below)
                touched.clear();
                break;
            };
            touched.extend(found);
        }
    }
    #[cfg(test)]
    if !plain {
        WHOLE.lock().unwrap().insert(format!("{}/{target}", lake.url));
    }
    if !plain {
        // (every group: the ones it holds, and the ones its query gives now)
        let named = keys.iter().map(|k| format!("\"{}\"", k.replace('"', "\"\""))).collect::<Vec<_>>().join(", ");
        let held = match crate::sys::hidden(target) {
            true => crate::once::opened(lake, target, Some(at)).await?.0.sql(&format!("SELECT {named} FROM __open")).await?, // (no session finds it by name)
            false => {
                let held = format!("SELECT {named} FROM {}", crate::write::sql_name(target));
                session_for(lake, &held, "", Some(at), scope).await?.sql(&held).await?
            }
        };
        let held = frame_rows(&lake.node, held).await?;
        for b in held.iter().chain(&frame_rows(&lake.node, now.clone()).await?) {
            let idx = keys.iter().map(|k| b.schema().index_of(k)).collect::<std::result::Result<Vec<_>, _>>()?;
            touched.push(b.project(&idx)?);
        }
    }
    let touched = some(&touched);
    if touched.is_empty() {
        return Ok((vec![], vec![]));
    }
    let rows = match plain {
        false => frame_rows(&lake.node, now).await?,
        true => {
            let ctx = session_for(lake, &sql, "", Some(at), scope).await?;
            // (few of its groups: each table is read at their rows where the view's shape says which, before it is joined. The join of
            // every row, cut to them once made, costs what the view's whole query does)
            // (a shape it can't cut after all is worked out whole: never the write's to fail for)
            let few = Box::pin(async {
                let Some((mut c, t)) = drawn.as_ref().filter(|_| carried.is_empty()).and_then(|p| Some((cuts(p).ok()?, groups_of(p, keys, &touched)?))) else { return Ok(None) };
                if (t.keys as u64).saturating_mul(FEW_GROUPS) > rows_held(lake, &[target.to_string()], at).await?[0] {
                    return Ok(None);
                }
                let read: Vec<String> = std::iter::once(&v.source).chain(&v.looks_up).cloned().collect();
                c.rows = rows_held(lake, &names_in(&c, &read)?, at).await?;
                restrict(now.logical_plan(), &t, Some(&c)).map(Some)
            });
            let plan = match few.await.unwrap_or_else(|_: anyhow::Error| None) {
                Some(plan) => {
                    #[cfg(test)]
                    AT_GROUPS.lock().unwrap().insert(format!("{}/{target}", lake.url));
                    kept_as_written(&ctx);
                    plan
                }
                None => {
                    let t = MemTable::try_new(touched[0].schema(), vec![touched.clone()])?;
                    let groups = LogicalPlanBuilder::scan("__touched", datafusion::datasource::provider_as_source(Arc::new(t)), None)?.build()?;
                    let on: Vec<Expr> = keys.iter().map(|k| same(Expr::Column(Column::new(Some("__now"), k)), Expr::Column(Column::new(Some("__touched"), k)))).collect();
                    LogicalPlanBuilder::from(now.into_unoptimized_plan()).alias("__now")?.join_on(groups, JoinType::LeftSemi, on)?.build()?
                }
            };
            collected(&lake.node, &ctx, plan).await?
        }
    };
    Ok((touched, rows))
}

/// The views a write's groups of were worked out from its tables' rows of those groups (`after_writes`), by lake.
#[cfg(test)]
pub(crate) static AT_GROUPS: std::sync::Mutex<std::collections::BTreeSet<String>> = std::sync::Mutex::new(std::collections::BTreeSet::new());

/// The groups a view holds for each a write touches, at least, for its tables to be read at those groups' rows (`after_writes`).
const FEW_GROUPS: u64 = 4;

/// `touched`, groups of the view shaped so (`shape`), whose columns are its `keys`, as the keys `restrict` reads its tables by: a column for
/// each expression of its GROUP BY, in their order (`keyed`). None where one isn't among the keys, or stands there twice.
fn groups_of(shape: &LogicalPlan, keys: &[String], touched: &[RecordBatch]) -> Option<Touched> {
    let LogicalPlan::Projection(p) = peeled(shape) else { return None };
    let LogicalPlan::Aggregate(a) = p.input.as_ref() else { return None };
    let group = |k: &String| {
        let (e, _) = p.expr.iter().zip(p.schema.fields()).find(|(_, f)| f.name() == k)?;
        a.schema.index_of_column(e.clone().unalias_nested().data.try_as_col()?).ok()
    };
    let groups: Vec<usize> = keys.iter().map(group).collect::<Option<_>>()?;
    let order: Vec<usize> = (0..a.group_expr.len()).map(|g| groups.iter().position(|k| *k == g)).collect::<Option<_>>()?;
    if order.len() != keys.len() || keyed(shape).ok()?.by.len() != keys.len() {
        return None;
    }
    let named = |b: &RecordBatch| {
        let b = b.project(&order).ok()?;
        let fields: Vec<Field> = b.schema().fields().iter().enumerate().map(|(i, f)| f.as_ref().clone().with_name(format!("__k{i}"))).collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec()).ok()
    };
    scan(touched.iter().map(named).collect::<Option<_>>()?).ok()
}

/// Does `plan` read table `table`: a scan of it, or a view of it the plan inlined (DataFusion names it as the table)?
pub(crate) fn scans(plan: &LogicalPlan, table: &str) -> bool {
    let of = crate::query::table_ref(table);
    crate::optimize::any_own_step(plan, &mut |p| names(p, &of))
}

/// Is `p` a scan of table `of`, or the alias of its plan inlined?
pub(crate) fn names(p: &LogicalPlan, of: &datafusion::common::TableReference) -> bool {
    let named = |t: &datafusion::common::TableReference| t.table() == of.table() && match (t.schema(), of.schema()) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    };
    match p {
        LogicalPlan::TableScan(s) => named(&s.table_name),
        LogicalPlan::SubqueryAlias(a) => named(&a.alias),
        _ => false,
    }
}

/// A view's query planned over an empty table of the columns of each table it reads: its shape alone, which `rules_of_change::plain_joins`
/// reads. A lake's table is planned as the query over its files and log, and `after_writes` reads a written one as its
/// rows then and now; DataFusion inlines each such plan where it scans it, so read off the real plan no view of a join was
/// ever plain, and each write worked its view out whole (12-05). None when it reads anything but this lake's tables.
pub(crate) async fn shape(lake: &Lake, sql: &str, source: &str, at: Option<u64>, scope: &crate::rights::Scope) -> Result<Option<LogicalPlan>> {
    let (read, elsewhere) = reads(lake, sql, source).await?;
    if elsewhere {
        return Ok(None);
    }
    let ctx = session_for(lake, sql, "", at, scope).await?;
    for t in &read {
        let Some(m) = lake.cat.get::<TableMeta>(&table_key(t)).await? else { return Ok(None) };
        let empty = datafusion::datasource::MemTable::try_new(m.sql_schema()?, vec![vec![]])?;
        let _ = ctx.deregister_table(table_ref(t));
        ctx.register_table(table_ref(t), Arc::new(empty))?;
    }
    Ok(Some(crate::engine::sql(&ctx, sql).await?.into_unoptimized_plan()))
}

/// Notes with the hot columns what the changes of view `v` read of the tables it joins (`Hot::note`), unless it is noted
/// (nothing, where that can't be told: no write fails for it). `shape`: its query's (`shape`), where the caller has it.
pub(crate) async fn note_reads(lake: &Lake, v: &View, shape: Option<&LogicalPlan>, scope: &crate::rights::Scope) {
    let hot = crate::hot::of(lake);
    if !hot.noted(&v.sql) {
        hot.note(&v.sql, Box::pin(read_by(lake, v, shape, scope)).await.unwrap_or_default());
    }
}

/// The columns a view's query scans of each table of this lake it reads, by the table's folder, each as its files are read.
async fn read_by(lake: &Lake, v: &View, planned: Option<&LogicalPlan>, scope: &crate::rights::Scope) -> Result<std::collections::HashMap<String, Vec<datafusion::arrow::datatypes::FieldRef>>> {
    let sql = crate::sys::planned(&v.sql)?;
    let plan = match planned {
        Some(p) => p.clone(),
        None => shape(lake, &sql, &v.source, None, scope).await?.context("it reads this lake's tables")?,
    };
    let plan = lake.session().state().optimize(&plan)?;
    let mut read = std::collections::HashMap::new();
    for t in reads(lake, &sql, &v.source).await?.0 {
        let meta = lake.cat.meta(&table_key(&t)).await?.with_context(|| format!("no table {t}"))?;
        let (of, files) = (table_ref(&t), meta.reading().read_schema()?);
        let mut columns = std::collections::BTreeSet::new();
        crate::optimize::any_step(&plan, &mut |p| {
            if let LogicalPlan::TableScan(s) = p {
                if names(p, &of) {
                    columns.extend(s.projected_schema.fields().iter().map(|f| f.name().clone()));
                }
            }
            false
        });
        // (a keyed table's newest rows are found by its key and its delete markers, whatever a query asks of it: `query::newest_frame`)
        let by = meta.key.iter().map(String::as_str).chain(["_deleted"]).filter(|_| !meta.key.is_empty());
        let stored: std::collections::BTreeSet<&str> = columns.iter().filter_map(|c| meta.stored(c)).chain(by).collect();
        read.insert(meta.folder(&t).to_string(), stored.into_iter().filter_map(|c| files.fields().find(c).map(|(_, f)| f.clone())).collect());
    }
    Ok(read)
}

/// The views a write worked out whole, by lake: `rules_of_change::plain_joins` didn't hold (tests say which views must never be).
#[cfg(test)]
pub(crate) static WHOLE: Mutex<std::collections::BTreeSet<String>> = Mutex::new(std::collections::BTreeSet::new());

/// The table scan a stack of single-input nodes reads.
fn scan_of(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::TableScan(_) => Some(plan),
        _ => match plan.inputs()[..] {
            [one] => scan_of(one),
            _ => None,
        },
    }
}

/// `l IS NOT DISTINCT FROM r`: a NULL key is a group of its own.
fn same(l: Expr, r: Expr) -> Expr {
    Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(Box::new(l), datafusion::logical_expr::Operator::IsNotDistinctFrom, Box::new(r)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::tree_node::TreeNode;
    use datafusion::arrow::array::{Array, AsArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray};
    use datafusion::arrow::datatypes::{Int64Type, TimeUnit, TimestampMicrosecondType};

    /// A view's run that ran out of memory runs once more frugally, as a query does (`rows_at`, `query::frugally`): a plan the
    /// pool refuses on its first try answers on the frugal retry, and a plan refused for another reason is not run again.
    #[tokio::test]
    async fn a_runs_rows_are_worked_out_again_frugally_when_memory_ran_out() -> Result<()> {
        use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature};
        /// Refused as the pool refuses (`frugal`) or with another error (not), except in a frugal session; its calls counted.
        #[derive(Debug)]
        struct Tight(Signature, bool, std::sync::atomic::AtomicUsize);
        impl PartialEq for Tight {
            fn eq(&self, other: &Self) -> bool { self.1 == other.1 }
        }
        impl Eq for Tight {}
        impl std::hash::Hash for Tight {
            fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.1.hash(h) }
        }
        impl ScalarUDFImpl for Tight {
            fn name(&self) -> &str { if self.1 { "pondra_tight" } else { "pondra_wrong" } }
            fn signature(&self) -> &Signature { &self.0 }
            fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> { Ok(DataType::Int64) }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue> {
                self.2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                match (crate::frugal::is_on(&args.config_options), self.1) {
                    (true, _) => Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1)))),
                    (false, true) => Err(datafusion::error::DataFusionError::ResourcesExhausted("Failed to allocate additional 64.0 MB for a test".into())),
                    (false, false) => Err(datafusion::error::DataFusionError::Execution("division by zero".into())),
                }
            }
        }
        let node = crate::node_state::NodeState::unhosted();
        for memory in [true, false] {
            let ctx = SessionContext::new();
            let udf = Arc::new(Tight(Signature::nullary(Volatility::Volatile), memory, Default::default()));
            ctx.register_udf(ScalarUDF::new_from_shared_impl(udf.clone() as Arc<dyn ScalarUDFImpl>));
            let plan = ctx.sql(&format!("SELECT {}() AS n", udf.name())).await?.into_unoptimized_plan();
            let got = rows_at(&node, &ctx, plan.clone()).await;
            let calls = udf.2.load(std::sync::atomic::Ordering::Relaxed);
            match memory {
                true => {
                    let (rows, at) = got?;
                    assert_eq!((rows[0].column(0).as_primitive::<Int64Type>().value(0), calls), (1, 2), "answered on the frugal retry");
                    assert!(at.is_some(), "the retry's own start");
                    assert!(!crate::frugal::is_on(ctx.state().config().options()), "the run's session is as it was");
                }
                false => assert!(got.is_err_and(|e| format!("{e:#}").contains("division by zero")) && calls == 1, "another error: not run again"),
            }
        }
        Ok(())
    }

    /// `scans_read` adds up what each scan of a plan read: a file's scan its `output_rows`, past the row groups its filter
    /// rules out; a memory scan, which counts none, the rows it holds. What J8's P8 measure adds up from the trace.
    #[tokio::test]
    async fn scans_read_adds_up_its_scans_rows() -> Result<()> {
        let batch = RecordBatch::try_from_iter([("v", Arc::new(Int64Array::from_iter_values(0..64)) as ArrayRef)])?;
        let path = std::env::temp_dir().join(format!("pondra-scans-read-{}.parquet", uuid::Uuid::new_v4()));
        let props = datafusion::parquet::file::properties::WriterProperties::builder().set_max_row_group_size(16).build();
        let mut w = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), Some(props))?;
        w.write(&batch)?;
        w.close()?;
        let ctx = SessionContext::new();
        ctx.register_parquet("t", path.to_str().context("a path")?, Default::default()).await?;
        ctx.register_batch("m", batch)?;
        let plan = ctx.sql("SELECT v FROM t WHERE v < 10 UNION ALL SELECT v FROM m WHERE v < 10").await?.create_physical_plan().await?;
        let rows: usize = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await?.iter().map(|b| b.num_rows()).sum();
        std::fs::remove_file(&path)?;
        assert_eq!(rows, 20);
        assert_eq!(scans_read(&plan), 16 + 64, "the file's one row group of 0..16, and every row the memory scan holds");
        Ok(())
    }

    #[test]
    fn refresh_names_its_view_and_nothing_more() {
        let named = |sql: &str| refresh_of(sql).map(|r| r.map_err(|e| crate::codes::of(&e).to_string()));
        assert_eq!(named("REFRESH MATERIALIZED VIEW sales.daily"), Some(Ok("sales.daily".into())));
        assert_eq!(named("refresh materialized view concurrently daily ;"), Some(Ok("daily".into())));
        for wrong in ["REFRESH daily", "REFRESH MATERIALIZED VIEW daily WITH NO DATA", "REFRESH MATERIALIZED VIEW"] {
            assert_eq!(named(wrong), Some(Err("42601".into())), "{wrong}");
        }
        assert_eq!(named("ALTER DATABASE b REFRESH"), None); // (a branch's REFRESH: `core_statements.rs`)
        assert_eq!(named("SELECT 1"), None);
    }

    /// The batch's column names.
    fn names(b: &RecordBatch) -> Vec<String> {
        b.schema().fields().iter().map(|f| f.name().clone()).collect()
    }

    /// The batch's rows as text, one per row: values as they are, NULL as `NULL`, timestamps as micros.
    fn text(b: &RecordBatch) -> Vec<String> {
        (0..b.num_rows())
            .map(|r| {
                b.columns()
                    .iter()
                    .map(|c| match c.is_null(r) {
                        true => "NULL".to_string(),
                        false => match c.data_type() {
                            DataType::Utf8 => c.as_string::<i32>().value(r).to_string(),
                            DataType::Int64 => c.as_primitive::<Int64Type>().value(r).to_string(),
                            DataType::Timestamp(_, _) => c.as_primitive::<TimestampMicrosecondType>().value(r).to_string(),
                            t => panic!("no text for {t}"),
                        },
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .collect()
    }

    /// A view's rows as the table holds them: (k, v) and the system columns.
    fn old_batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3), Some(5), Some(5), None])) as ArrayRef),
            ("v", Arc::new(StringArray::from(vec!["a", "b", "c", "p", "q", "n"])) as ArrayRef),
            (ROW_ID, Arc::new(Int64Array::from(vec![10, 20, 30, 50, 51, 60])) as ArrayRef),
            (CREATED, Arc::new(TimestampMicrosecondArray::from(vec![100, 200, 300, 500, 510, 600]).with_timezone("UTC")) as ArrayRef),
            (VERSION, Arc::new(Int64Array::from(vec![1_i64; 6])) as ArrayRef),
        ])
        .unwrap()
    }

    /// A run's rows: (k, v) only. (5, q) is the old (5, q) again; the two (5, r) rows are equal to each other, not to any old row.
    fn new_batch() -> RecordBatch {
        RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(vec![Some(4), Some(1), Some(2), Some(5), Some(5), Some(5), None])) as ArrayRef),
            ("v", Arc::new(StringArray::from(vec!["d", "a", "x", "q", "r", "r", "m"])) as ArrayRef),
        ])
        .unwrap()
    }

    #[test]
    fn diff_compares_whole_rows_only_for_old_keys() {
        let meta = TableMeta::with_columns(vec![("k".into(), "Int64".into()), ("v".into(), "Utf8".into())]);
        let (old, new) = (vec![old_batch()], vec![new_batch()]);

        let (gone, put) = diff(&meta, &["k".to_string()], &old, &new).unwrap();
        assert_eq!(names(&gone), ["k", "v", ROW_ID, CREATED, VERSION]);
        assert_eq!(text(&gone), ["2,b,20,200,1", "3,c,30,300,1", "5,p,50,500,1", "NULL,n,60,600,1"]);
        assert_eq!(names(&put), ["k", "v", ROW_ID, CREATED]);
        assert_eq!(text(&put), ["4,d,NULL,NULL", "2,x,20,200", "5,r,50,500", "5,r,NULL,NULL", "NULL,m,60,600"]);

        let (gone, put) = diff(&meta, &[], &old, &new).unwrap();
        assert_eq!(names(&gone), ["k", "v", ROW_ID, CREATED, VERSION]);
        assert_eq!(text(&gone), ["2,b,20,200,1", "3,c,30,300,1", "5,p,50,500,1", "NULL,n,60,600,1"]);
        assert_eq!(names(&put), ["k", "v", ROW_ID, CREATED]);
        assert_eq!(text(&put), ["4,d,NULL,NULL", "2,x,NULL,NULL", "5,r,NULL,NULL", "5,r,NULL,NULL", "NULL,m,NULL,NULL"]);
    }

    /// A run's -0.0 is its view's 0.0, by key and whole, as `=` has them: the row stays as it is (audit 12-21 L4: by their
    /// bytes, the view's row went and the run's came in its place, a change for nothing).
    #[test]
    fn diff_takes_the_two_zeros_as_one() {
        let meta = TableMeta::with_columns(vec![("k".into(), "Float64".into()), ("v".into(), "Float64".into())]);
        let old = RecordBatch::try_from_iter([
            ("k", Arc::new(Float64Array::from(vec![0.0, 1.0])) as ArrayRef),
            ("v", Arc::new(Float64Array::from(vec![2.0, 0.0])) as ArrayRef),
            (ROW_ID, Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
            (CREATED, Arc::new(TimestampMicrosecondArray::from(vec![100, 200]).with_timezone("UTC")) as ArrayRef),
            (VERSION, Arc::new(Int64Array::from(vec![1_i64; 2])) as ArrayRef),
        ])
        .unwrap();
        let new = RecordBatch::try_from_iter([("k", Arc::new(Float64Array::from(vec![-0.0, 1.0])) as ArrayRef), ("v", Arc::new(Float64Array::from(vec![2.0, -0.0])) as ArrayRef)]).unwrap();
        for keys in [vec!["k".to_string()], vec![]] {
            let (gone, put) = diff(&meta, &keys, &[old.clone()], &[new.clone()]).unwrap();
            assert_eq!((gone.num_rows(), put.num_rows()), (0, 0), "keys {keys:?}: {:?} {:?}", text(&gone), text(&put));
        }
    }

    /// Step i of a change reads the tables before it as they are now, its own as its change, the ones after it as they
    /// were; a table that didn't change, as it is now (F3, J8 piece 2). `Steps` goes over the wire as written.
    #[test]
    fn steps_read_before_now_after_done_and_unmoved_now() {
        let steps = Steps { order: vec!["o".into(), "c".into(), "k".into()] };
        let reads = |step: usize| ["o", "c", "k", "m"].map(|t| steps.read(step, t));
        assert_eq!(reads(0), [Read::Change, Read::Done, Read::Done, Read::Now]);
        assert_eq!(reads(1), [Read::Now, Read::Change, Read::Done, Read::Now]);
        assert_eq!(reads(2), [Read::Now, Read::Now, Read::Change, Read::Now]);
        assert_eq!(reads(3), [Read::Now, Read::Now, Read::Now, Read::Now], "past the last step, every table as it is now");
        let json = serde_json::to_string(&steps).unwrap();
        assert_eq!(json, r#"{"order":["o","c","k"]}"#);
        assert_eq!(serde_json::from_str::<Steps>(&json).unwrap(), steps);
    }

    /// `sql`'s plan as a view's query is planned, over `ticker` (symbol,
    /// day, price), `other` (symbol), `events` (ts) and `trips` (rider, ts, ts_utc, sec, d, fare, f, n: the time columns
    /// as `TIMESTAMP`, a time zone's, one in seconds, a `DATE`, and the integer, float and unsigned orders), all empty.
    async fn planned(sql: &str) -> Result<LogicalPlan> {
        let ctx = SessionContext::new();
        let ticker = Arc::new(Schema::new(vec![Field::new("symbol", DataType::Utf8, true), Field::new("day", DataType::Int64, true), Field::new("price", DataType::Int64, true)]));
        let other = Arc::new(Schema::new(vec![Field::new("symbol", DataType::Utf8, true)]));
        let events = Arc::new(Schema::new(vec![Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true), Field::new(VERSION, DataType::Int64, true)]));
        let trips = Arc::new(Schema::new(vec![
            Field::new("rider", DataType::Utf8, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("ts_utc", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
            Field::new("sec", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new("d", DataType::Date32, true),
            Field::new("fare", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("n", DataType::UInt64, true),
        ]));
        for (name, schema) in [("ticker", ticker), ("other", other), ("events", events), ("trips", trips)] {
            let table = datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![RecordBatch::new_empty(schema)]])?;
            ctx.register_table(name, Arc::new(table))?;
        }
        let stmts = crate::parsed::read(sql)?;
        Ok(ctx.sql(&stmts.iter().map(crate::text::print).collect::<Vec<_>>().join("; ")).await?.into_unoptimized_plan())
    }

    /// An as-of join gives each row of its source the other table's row as of the source row's own time, looked up as it
    /// arrives: a row view of one keeps that lookup, never working its rows out again for the other table's writes (a LEFT
    /// JOIN under the marker, which no other join kind can run).
    #[tokio::test]
    async fn an_asof_join_is_never_a_plain_join() -> Result<()> {
        let ctx = SessionContext::new();
        crate::asof::register(&ctx);
        let trades = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("sym", DataType::Utf8, true), Field::new("ts", DataType::Int64, true)]));
        let prices = Arc::new(Schema::new(vec![Field::new("sym", DataType::Utf8, true), Field::new("ts", DataType::Int64, true), Field::new("price", DataType::Float64, true)]));
        for (name, schema) in [("trades", trades), ("prices", prices)] {
            ctx.register_table(name, Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![RecordBatch::new_empty(schema)]])?))?;
        }
        let plan = |sql: String| {
            let ctx = &ctx;
            async move { Ok::<_, anyhow::Error>(ctx.sql(&sql).await?.into_unoptimized_plan()) }
        };
        let asof = crate::asof::as_of("SELECT t.id, p.price FROM trades t ASOF JOIN prices p MATCH_CONDITION (t.ts >= p.ts) ON t.sym = p.sym")?.into_owned();
        assert!(!crate::rules_of_change::plain_joins(&plan(asof).await?, Some("trades")), "an as-of join keeps its lookup");
        assert!(crate::rules_of_change::plain_joins(&plan("SELECT t.id, p.price FROM trades t LEFT JOIN prices p ON t.sym = p.sym".into()).await?, Some("trades")), "a LEFT JOIN to the source is plain (M18d)");
        assert!(!crate::rules_of_change::plain_joins(&plan("SELECT t.id, p.price FROM trades t RIGHT JOIN prices p ON t.sym = p.sym".into()).await?, Some("trades")), "a row view's source on a RIGHT JOIN's NULL side is not");
        assert!(crate::rules_of_change::plain_joins(&plan("SELECT p.sym, count(t.id) FROM trades t FULL JOIN prices p ON t.sym = p.sym GROUP BY p.sym".into()).await?, None), "a GROUP BY over a FULL JOIN is (F2)");
        Ok(())
    }

    #[test]
    fn a_run_from_before_a_rename_it_hasnt_run_since_works_every_key_out() {
        let r = |renamed: Option<u64>| Rerun { id: "r".into(), keys: vec![], full: None, reason: String::new(), asked: false, lag_secs: None, moves: Moves::default(), suspended: false, joins: vec![], newest: None, versions: None, top: None, counted: None, renamed };
        assert!(!ran_before(&r(None), None), "no rename, no first run");
        assert!(!ran_before(&r(None), Some(5)), "no rename: its runs go by key as they did");
        assert!(!ran_before(&r(Some(10)), None), "a first run works every key out anyway");
        assert!(ran_before(&r(Some(10)), Some(5)), "its last run came before the rename");
        assert!(!ran_before(&r(Some(10)), Some(10)), "a run from the rename's end has seen every change");
        assert!(!ran_before(&r(Some(10)), Some(12)), "a run after the rename has seen it");
    }

    /// J8 piece 2, F1 item 5: a 40001 as a run reads its change (a table it reads moved past its last run as it read it,
    /// `past::in_snapshot`) makes that run whole (`or_whole` gives None): it is never taken for an empty change. Any other
    /// error is the run's.
    #[test]
    fn a_40001_reading_the_change_runs_whole() {
        assert_eq!(or_whole(Ok::<u8, anyhow::Error>(3)).unwrap(), Some(3));
        assert_eq!(or_whole::<u8>(Err(coded("40001", "could not serialize access to t"))).unwrap(), None);
        assert_eq!(or_whole::<u8>(Err(coded("40001", "could not serialize access to t").context("a step"))).unwrap(), None, "under a context too");
        assert!(or_whole::<u8>(Err(anyhow::anyhow!("boom"))).is_err(), "any other error fails the run");
    }

    /// `sql`'s plan as `rerun::shape` plans a view (J8 piece 2), unoptimized, over empty tables: o (o_id, c_id, amt, day),
    /// c (c_id, seg), k (c_id, tier), l, p and q (k, v), m (c_id INT), kf0 and kf1 (c_id, tier) and kh (c_id, tier, v),
    /// strings `Utf8` and the rest `BIGINT`. `views` first (`CREATE OR REPLACE VIEW …`: one may take a table's name, as a
    /// run's real plan has a lake table's query inlined where the shape scans it).
    async fn joined_plan(sql: &str, views: &[&str]) -> Result<LogicalPlan> {
        let ctx = SessionContext::new();
        let (i, s) = (DataType::Int64, DataType::Utf8);
        let tables: Vec<(&str, Vec<(&str, DataType)>)> = vec![
            ("o", vec![("o_id", i.clone()), ("c_id", i.clone()), ("amt", i.clone()), ("day", i.clone())]),
            ("c", vec![("c_id", i.clone()), ("seg", s.clone())]),
            ("k", vec![("c_id", i.clone()), ("tier", s.clone())]),
            ("l", vec![("k", i.clone()), ("v", i.clone())]),
            ("p", vec![("k", i.clone()), ("v", i.clone())]),
            ("q", vec![("k", i.clone()), ("v", i.clone())]),
            ("m", vec![("c_id", DataType::Int32)]),
            ("kf0", vec![("c_id", i.clone()), ("tier", s.clone())]),
            ("kf1", vec![("c_id", i.clone()), ("tier", s.clone())]),
            ("kh", vec![("c_id", i.clone()), ("tier", s.clone()), ("v", i.clone())]),
        ];
        for (name, fields) in tables {
            let schema = Arc::new(Schema::new(fields.into_iter().map(|(f, t)| Field::new(f, t, true)).collect::<Vec<_>>()));
            ctx.register_table(name, Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![RecordBatch::new_empty(schema)]])?))?;
        }
        for v in views {
            ctx.sql(v).await?;
        }
        Ok(ctx.sql(sql).await?.into_unoptimized_plan())
    }

    /// `c`'s cuts as `table:key:column`, sorted.
    fn cut_said(c: &Cuts) -> Vec<String> {
        let mut said: Vec<String> = c.cuts.iter().map(|c| format!("{}:{}:{}", c.leaf, c.key, c.column)).collect();
        said.sort();
        said
    }

    /// A keyed table k's query as a lake inlines it (`query::newest_frame`): of its parts kf0 and kf1 (the newer), each key's
    /// row of the newest part that has it.
    const K_NEWEST: &str = "CREATE OR REPLACE VIEW k AS SELECT a.c_id, a.tier FROM (SELECT c_id, tier, 0 AS part FROM kf0 UNION ALL SELECT c_id, tier, 1 AS part FROM kf1) a LEFT ANTI JOIN (SELECT c_id, max(part) AS part FROM (SELECT c_id, 0 AS part FROM kf0 UNION ALL SELECT c_id, 1 AS part FROM kf1) u GROUP BY c_id) b ON a.c_id = b.c_id AND a.part < b.part";

    /// k read as of a commit (`past::keyed`): each key's newest version in kh.
    const K_PAST: &str = "CREATE OR REPLACE VIEW k AS SELECT c_id, tier FROM (SELECT c_id, tier, row_number() OVER (PARTITION BY c_id ORDER BY v DESC) AS rn FROM kh) h WHERE rn = 1";

    /// J8 piece 2, F4 items 1 and 3: a GROUP BY over an inner join is keyed over the join's rows, and each key cuts its own
    /// table and every table with a column equal to it (`o.c_id = c.c_id`), however the equality is written; never a
    /// column of another type (risk 9).
    #[tokio::test]
    async fn a_keys_class_cuts_each_table_joined_on_it() -> Result<()> {
        for sql in [
            "SELECT o.c_id, c.seg, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY o.c_id, c.seg",
            "SELECT o.c_id, c.seg, count(*) AS n FROM o, c WHERE o.c_id = c.c_id GROUP BY o.c_id, c.seg",
            "SELECT o.c_id, c.seg, count(*) AS n FROM o JOIN c USING (c_id) GROUP BY o.c_id, c.seg",
        ] {
            let c = cuts(&joined_plan(sql, &[]).await?)?;
            assert_eq!(cut_said(&c), ["c:0:c.c_id", "c:1:c.seg", "o:0:o.c_id"], "{sql}");
            assert_eq!(c.leaves, [TableReference::bare("o"), TableReference::bare("c")], "{sql}");
            assert!(matches!(&c.join, LogicalPlan::Join(j) if j.join_type == JoinType::Inner), "{sql}: the join the keys are over");
        }
        let c = cuts(&joined_plan("SELECT o.c_id, count(*) AS n FROM o JOIN m ON o.c_id = m.c_id GROUP BY o.c_id", &[]).await?)?;
        assert_eq!(cut_said(&c), ["o:0:o.c_id"], "m's INT column is no BIGINT key's");
        Ok(())
    }

    /// J8 piece 2, F4 item 3 (risks 4 and 5): an outer join's padded side is never cut by a key of its own (its group NULL
    /// holds padded rows) nor through the outer join's ON: a LEFT or a RIGHT JOIN cuts its preserved side only, and a key
    /// of the padded side alone cuts nothing.
    #[tokio::test]
    async fn an_outer_joins_null_side_is_never_cut_by_its_own_key_or_its_on() -> Result<()> {
        for sql in [
            "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5",
            "SELECT c.c_id, count(o.o_id) AS n FROM o RIGHT JOIN c ON o.c_id = c.c_id GROUP BY c.c_id",
        ] {
            assert_eq!(cut_said(&cuts(&joined_plan(sql, &[]).await?)?), ["c:0:c.c_id"], "{sql}");
        }
        let sql = "SELECT o.c_id, count(c.seg) AS n FROM o LEFT JOIN c ON c.c_id = o.c_id GROUP BY o.c_id";
        assert_eq!(cut_said(&cuts(&joined_plan(sql, &[]).await?)?), ["o:0:o.c_id"], "c isn't cut through the LEFT JOIN's ON");
        let sql = "SELECT c.c_id, count(*) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id WHERE o.c_id = c.c_id GROUP BY c.c_id";
        assert_eq!(cut_said(&cuts(&joined_plan(sql, &[]).await?)?), ["c:0:c.c_id", "o:0:o.c_id"], "o cut through the WHERE's equality above the LEFT JOIN");
        // (swapped aliases: `nulled` goes by the plan node, never by a name)
        let sql = "SELECT c.c_id, count(*) AS n FROM o AS c LEFT JOIN c AS o ON o.c_id = c.c_id GROUP BY c.c_id";
        assert_eq!(cut_said(&cuts(&joined_plan(sql, &[]).await?)?), ["o:0:o.c_id"], "table o, as c, is the preserved side");
        let sql = "SELECT c.c_id, count(*) AS n FROM c AS o LEFT JOIN o AS c ON c.c_id = o.c_id GROUP BY c.c_id";
        assert!(cuts(&joined_plan(sql, &[]).await?).is_err(), "table o, as c, is the padded side: never cut by its own key");
        let sql = "SELECT c.seg, count(*) AS n FROM o LEFT JOIN c ON o.c_id = c.c_id GROUP BY c.seg";
        let e = cuts(&joined_plan(sql, &[]).await?).err().expect("a key of the padded side alone cuts nothing");
        assert!(format!("{e:#}").contains("none of its tables can be cut"), "{e:#}");
        Ok(())
    }

    /// J8 piece 2, F4 item 3: a FULL JOIN pads both its sides, so a key of one cuts nothing; under an inner join, a table
    /// on its side is cut through the inner equality above it, as every row out holds the key there.
    #[tokio::test]
    async fn a_full_join_is_cut_only_through_an_inner_equality_above_it() -> Result<()> {
        let sql = "SELECT p.k, count(*) AS n FROM p FULL JOIN q ON p.k = q.k GROUP BY p.k";
        assert!(cuts(&joined_plan(sql, &[]).await?).is_err(), "{sql}");
        let sql = "SELECT l.k, count(*) AS n FROM p FULL JOIN q ON p.k = q.k JOIN l ON l.k = p.k GROUP BY l.k";
        assert_eq!(cut_said(&cuts(&joined_plan(sql, &[]).await?)?), ["l:0:l.k", "p:0:p.k"], "{sql}");
        Ok(())
    }

    /// J8 piece 2, F4 item 3 (risk 21): a null-safe equality makes no class. `l.k IS NOT DISTINCT FROM p.k`, or a join
    /// matching NULL to NULL, holds for a padded p row and l's NULL key, so p cut by l's keys would lose group NULL's rows.
    #[tokio::test]
    async fn a_null_safe_equality_makes_no_class() -> Result<()> {
        let sql = |on: &str| format!("SELECT l.k, count(*) AS n FROM q LEFT JOIN p ON q.k = p.k JOIN l ON {on} GROUP BY l.k");
        assert_eq!(cut_said(&cuts(&joined_plan(&sql("l.k IS NOT DISTINCT FROM p.k"), &[]).await?)?), ["l:0:l.k"]);
        assert_eq!(cut_said(&cuts(&joined_plan(&sql("l.k = p.k"), &[]).await?)?), ["l:0:l.k", "p:0:p.k"]);
        // (the join's pairs as `on`, matching NULL to NULL or not: what the optimizer makes of the two)
        let qp = joined_plan("SELECT * FROM q LEFT JOIN p ON q.k = p.k", &[]).await?;
        let l = joined_plan("SELECT * FROM l", &[]).await?;
        for (nulls, said) in [(datafusion::common::NullEquality::NullEqualsNull, vec!["l:0:l.k"]), (datafusion::common::NullEquality::NullEqualsNothing, vec!["l:0:l.k", "p:0:p.k"])] {
            let on = (vec![Column::new(Some("p"), "k")], vec![Column::new(Some("l"), "k")]);
            let plan = LogicalPlanBuilder::from(qp.clone()).join_detailed(l.clone(), JoinType::Inner, on, None, nulls)?.aggregate(vec![Expr::Column(Column::new(Some("l"), "k"))], Vec::<Expr>::new())?.build()?;
            assert_eq!(cut_said(&cuts(&plan)?), said, "{said:?}");
        }
        Ok(())
    }

    /// J8 piece 2, F4 items 1 and 3: a key worked out of two tables cuts neither; one worked out of one table cuts it, by
    /// its expression, with no class. A GROUP BY under the join, or a table read twice (risk 10), isn't cut at all.
    #[tokio::test]
    async fn a_key_cuts_only_the_one_table_it_is_worked_out_of() -> Result<()> {
        let sql = "SELECT o.c_id + c.c_id AS s, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY o.c_id + c.c_id";
        assert!(cuts(&joined_plan(sql, &[]).await?).is_err(), "{sql}");
        let sql = "SELECT o.c_id + 1 AS s, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY o.c_id + 1";
        let c = cuts(&joined_plan(sql, &[]).await?)?;
        assert!(c.cuts.len() == 1 && c.cuts[0].leaf == TableReference::bare("o") && !matches!(c.cuts[0].column, Expr::Column(_)), "{:?}", cut_said(&c));
        let sql = "SELECT x.c_id, count(*) AS n FROM (SELECT c_id, sum(amt) AS s FROM o GROUP BY c_id) x JOIN c ON x.c_id = c.c_id GROUP BY x.c_id";
        let e = cuts(&joined_plan(sql, &[]).await?).err().expect("a GROUP BY under the join");
        assert!(format!("{e:#}").contains("plain join"), "{e:#}");
        let sql = "SELECT a.c_id, count(*) AS n FROM o a JOIN o b ON a.c_id = b.c_id GROUP BY a.c_id";
        let e = cuts(&joined_plan(sql, &[]).await?).err().expect("o read twice");
        assert!(format!("{e:#}").contains("twice"), "{e:#}");
        Ok(())
    }

    /// J8 piece 2, F4 item 1 (risk 7): the keys are the lowest GROUP BY's, read at its input, the join; a HAVING or an
    /// ORDER BY over the groups is above it. A GROUP BY over another's groups keeps the keys both have.
    #[tokio::test]
    async fn keys_are_read_at_the_lowest_group_bys_input() -> Result<()> {
        let plan = joined_plan("SELECT c.c_id, count(o.o_id) AS n FROM c JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) >= 2 ORDER BY n", &[]).await?;
        assert!(matches!(keyed(&plan)?.low, LogicalPlan::Join(_)), "the lowest GROUP BY's input");
        assert_eq!(cut_said(&cuts(&plan)?), ["c:0:c.c_id", "o:0:o.c_id"]);
        let sql = "SELECT seg, max(n) AS m FROM (SELECT c.seg, c.c_id, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg, c.c_id) x GROUP BY seg";
        assert_eq!(cut_said(&cuts(&joined_plan(sql, &[]).await?)?), ["c:0:c.seg"], "{sql}");
        Ok(())
    }

    /// J8 piece 2, F4 item 1 (risk 22): in a run's real plan a keyed table is its query inlined under the join (its parts'
    /// newest rows: a UNION, an anti join and a GROUP BY; or, read as of a commit, a window). The view's keys stop at the
    /// join, so that query is one table's, never taken for the view's GROUP BY.
    #[tokio::test]
    async fn a_keyed_tables_query_under_the_join_is_one_table() -> Result<()> {
        const SQL: &str = "SELECT k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier";
        for view in [K_NEWEST, K_PAST] {
            let plan = joined_plan(SQL, &[view]).await?;
            let inlined = plan.exists(|p| Ok(matches!(p, LogicalPlan::Window(_)) || matches!(p, LogicalPlan::Join(j) if j.join_type == JoinType::LeftAnti)))?;
            assert!(inlined, "k's query is inlined: {view}");
            let k = keyed(&plan)?;
            let Some(LogicalPlan::Join(j)) = join_under(&k.low) else { panic!("the join of o and k: {view}") };
            assert!(super::names(&j.right, &TableReference::bare("k")), "{view}");
            assert_eq!(k.by, [Expr::Column(Column::new(Some("k"), "tier"))], "{view}");
            assert!(k.low.schema().has_column(&Column::new(Some("o"), "amt")), "the lowest GROUP BY reads the join's rows: {view}");
            assert_eq!(keys(&plan)?, ["tier"], "{view}: k's query is one table under the join");
        }
        assert_eq!(cut_said(&cuts(&joined_plan(SQL, &[]).await?)?), ["k:0:k.tier"], "on the shape, k is a table");
        Ok(())
    }

    /// J8 piece 2 (P7): a GROUP BY over joins is kept by key: `keys`, which `create` and
    /// `rules_of_change::fits_by_key` read, gives its keys by the view's names, as for a GROUP BY of one table (`fits_by_key` then asks that it move at
    /// ticks, Q6).
    #[tokio::test]
    async fn a_group_by_over_joins_is_kept_by_key() -> Result<()> {
        for (sql, want) in [
            ("SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", vec!["seg"]),
            ("SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", vec!["c_id", "seg"]),
            ("SELECT k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier", vec!["tier"]),
            ("SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5", vec!["c_id"]),
        ] {
            let plan = joined_plan(sql, &[]).await?;
            assert_eq!(keys(&plan)?, want, "{sql}");
            assert!(cuts(&plan).is_ok(), "{sql}");
        }
        assert_eq!(keys(&joined_plan("SELECT c_id, sum(amt) AS s FROM o GROUP BY c_id", &[]).await?)?, ["c_id"]);
        Ok(())
    }

    /// J8 piece 2 (P6): a change's span of a column (`spanned`) is a range a scan prunes files by, as `Touched::ranges`
    /// takes one: none with a NULL, a float or no row; the widest of several (`widest`) none where one has none, or two
    /// are of different types.
    #[test]
    fn a_span_is_a_range_a_scan_prunes_by() {
        use datafusion::arrow::array::Float64Array;
        let batch = |c: ArrayRef| RecordBatch::try_from_iter([("c", c)]).unwrap();
        let int = |lo: i64, hi: i64| Some((ScalarValue::Int64(Some(lo)), ScalarValue::Int64(Some(hi))));
        let ints = [batch(Arc::new(Int64Array::from(vec![5, 3]))), batch(Arc::new(Int64Array::from(vec![9])))];
        assert_eq!(spanned(&ints, "c"), int(3, 9));
        assert_eq!(spanned(&ints, "d"), None, "no such column");
        assert_eq!(spanned(&[], "c"), None, "no row");
        assert_eq!(spanned(&[batch(Arc::new(Int64Array::from(vec![Some(1), None])))], "c"), None, "a NULL");
        assert_eq!(spanned(&[batch(Arc::new(Float64Array::from(vec![1.0])))], "c"), None, "a float");
        let words = spanned(&[batch(Arc::new(StringArray::from(vec!["b", "a"])))], "c");
        assert_eq!(words, Some((ScalarValue::Utf8(Some("a".into())), ScalarValue::Utf8(Some("b".into())))));
        assert_eq!(widest([int(3, 9), int(1, 4)]), int(1, 9));
        assert_eq!(widest([int(3, 9), None]), None, "one without a range");
        assert_eq!(widest([int(3, 9), words]), None, "two types");
        assert_eq!(widest(std::iter::empty()), None);
    }

    /// J8 piece 2 (P6): a join's equal columns link its tables (`Cuts::links`), an outer join's ON too, only pairs of one
    /// type; how many joins pad each table with NULLs (`Cuts::padded`).
    #[tokio::test]
    async fn a_joins_equal_columns_link_its_tables() -> Result<()> {
        let said = |c: &Cuts| c.links.iter().map(|[a, b]| format!("{}.{}={}.{}", c.leaves[a.0], a.1, c.leaves[b.0], b.1)).collect::<Vec<_>>();
        let c = cuts(&joined_plan("SELECT c.seg, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", &[]).await?)?;
        assert_eq!((said(&c), c.padded.clone()), (vec!["o.c_id=c.c_id".to_string()], vec![0, 0]));
        let c = cuts(&joined_plan("SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON c.c_id = o.c_id GROUP BY c.c_id", &[]).await?)?;
        assert_eq!((said(&c), c.padded.clone()), (vec!["c.c_id=o.c_id".to_string()], vec![0, 1]));
        // (p padded by both outer joins over it, o by the RIGHT JOIN's, c by none)
        let c = cuts(&joined_plan("SELECT c.c_id, count(o.o_id) AS n FROM o LEFT JOIN p ON o.amt = p.k RIGHT JOIN c ON o.c_id = c.c_id GROUP BY c.c_id", &[]).await?)?;
        assert_eq!(c.padded, [1, 2, 0], "{:?}", c.leaves);
        // (m.c_id is an INT, c.c_id a BIGINT: no link)
        let c = cuts(&joined_plan("SELECT c.seg, count(*) AS n FROM c JOIN m ON c.c_id = m.c_id GROUP BY c.seg", &[]).await?)?;
        assert!(c.links.is_empty(), "{:?}", said(&c));
        Ok(())
    }

    /// J8 piece 2 (P6): a table beside a step's change is read at the rows that may meet it (`bounded`): its rows within
    /// each `Near`, an INT span cast to its BIGINT column; itself where nothing is said, or only of a column it hasn't.
    #[tokio::test]
    async fn a_table_beside_a_change_is_read_within_its_span() -> Result<()> {
        let rows = RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(vec![1, 5, 9, 12])) as ArrayRef)])?;
        let mem = datafusion::datasource::MemTable::try_new(rows.schema(), vec![vec![rows]])?;
        let scan = LogicalPlanBuilder::scan("t", datafusion::datasource::provider_as_source(Arc::new(mem)), None)?.build()?;
        let p: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(datafusion::datasource::ViewTable::new(scan, None));
        let near = |column: &str| [Near { column: column.into(), lo: ScalarValue::Int32(Some(5)), hi: ScalarValue::Int32(Some(10)) }];
        assert!(Arc::ptr_eq(&bounded(&p, &[])?, &p), "nothing said: itself");
        assert!(Arc::ptr_eq(&bounded(&p, &near("nothing"))?, &p), "a column it hasn't: itself");
        let ctx = SessionContext::new();
        ctx.register_table("b", bounded(&p, &near("k"))?)?;
        assert_eq!(ran(&ctx, ctx.sql("SELECT k FROM b").await?.into_unoptimized_plan()).await?, ["5", "9"]);
        Ok(())
    }

    /// J8 piece 2 (P6, the design's P3 item 4): a join under a GROUP BY over joins neither side of which is cut is built
    /// from the side with fewer rows under it (`Cuts::rows`; DataFusion hashes the left input, `kept_as_written`); with no
    /// counts, as written.
    #[tokio::test]
    async fn a_join_neither_side_cut_is_built_from_the_side_with_fewer_rows() -> Result<()> {
        const SQL: &str = "SELECT c.seg, count(*) AS n FROM o JOIN p ON o.amt = p.k JOIN c ON o.c_id = c.c_id GROUP BY c.seg";
        fn tables(p: &LogicalPlan) -> Vec<String> {
            let mut t = vec![];
            p.apply(|n| {
                if let LogicalPlan::TableScan(s) = n {
                    t.push(s.table_name.to_string());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            t
        }
        let plan = joined_plan(SQL, &[]).await?;
        let touched = scan(vec![RecordBatch::try_from_iter([("__k0", Arc::new(StringArray::from(vec!["a"])) as ArrayRef)])?])?;
        // (the tables the join of o and p is built from: its left input's)
        let built_from = |rows: Vec<u64>| -> Result<Vec<String>> {
            let mut c = cuts(&plan)?;
            assert_eq!(c.leaves.iter().map(|t| t.to_string()).collect::<Vec<_>>(), ["o", "p", "c"]);
            c.rows = rows;
            let mut from = vec![];
            restrict(&plan, &touched, Some(&c))?.apply(|n| {
                if let LogicalPlan::Join(j) = n {
                    if tables(n).len() == 2 && tables(n).iter().all(|t| t == "o" || t == "p") {
                        from = tables(&j.left);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(from)
        };
        assert_eq!(built_from(vec![])?, ["o"], "no counts: as written");
        assert_eq!(built_from(vec![100, 10, 50])?, ["p"], "p has fewer rows");
        assert_eq!(built_from(vec![10, 100, 50])?, ["o"]);
        Ok(())
    }

    /// `joined_plan`'s o and c with rows, and kf0 and kf1 (k's parts: `K_NEWEST` reads them as k); then `views`.
    /// o (o_id, c_id, amt, day): (10,1,5,1) (11,1,7,2) (12,2,3,1) (13,3,4,2) (14,3,6,1) (15,5,2,2) (16,9,1,1);
    /// c (c_id, seg): (1,a) (2,b) (3,b) (4,c) (5,NULL); kf0 (c_id, tier): (1,gold) (2,gold); kf1: (1,silver) (2,silver)
    /// (3,bronze).
    async fn filled(views: &[&str]) -> Result<SessionContext> {
        let ctx = SessionContext::new();
        let int = |v: &[i64]| Arc::new(Int64Array::from(v.to_vec())) as ArrayRef;
        let txt = |v: &[Option<&str>]| Arc::new(StringArray::from(v.to_vec())) as ArrayRef;
        let o = RecordBatch::try_from_iter([
            ("o_id", int(&[10, 11, 12, 13, 14, 15, 16])),
            ("c_id", int(&[1, 1, 2, 3, 3, 5, 9])),
            ("amt", int(&[5, 7, 3, 4, 6, 2, 1])),
            ("day", int(&[1, 2, 1, 2, 1, 2, 1])),
        ])?;
        let c = RecordBatch::try_from_iter([("c_id", int(&[1, 2, 3, 4, 5])), ("seg", txt(&[Some("a"), Some("b"), Some("b"), Some("c"), None]))])?;
        let kf0 = RecordBatch::try_from_iter([("c_id", int(&[1, 2])), ("tier", txt(&[Some("gold"), Some("gold")]))])?;
        let kf1 = RecordBatch::try_from_iter([("c_id", int(&[1, 2, 3])), ("tier", txt(&[Some("silver"), Some("silver"), Some("bronze")]))])?;
        for (name, b) in [("o", o), ("c", c), ("kf0", kf0), ("kf1", kf1)] {
            ctx.register_table(name, Arc::new(datafusion::datasource::MemTable::try_new(b.schema(), vec![vec![b]])?))?;
        }
        for v in views {
            ctx.sql(v).await?;
        }
        Ok(ctx)
    }

    /// `plan`'s rows in `ctx`, as text (`text`), sorted.
    async fn ran(ctx: &SessionContext, plan: LogicalPlan) -> Result<Vec<String>> {
        let mut rows: Vec<String> = ctx.execute_logical_plan(plan).await?.collect().await?.iter().flat_map(text).collect();
        rows.sort();
        Ok(rows)
    }

    /// `sql` over `filled(views)`, its joins built as written (`kept_as_written`, as a run's): the whole query's rows of the
    /// `touched` keys (`__k0`, … in the order of its first columns), as text; its plan cut to them (`restrict`, with the
    /// cuts of its shape: `sql` over `joined_plan`'s empty tables); and that plan's rows.
    async fn restricted(sql: &str, views: &[&str], touched: RecordBatch) -> Result<(Vec<String>, LogicalPlan, Vec<String>)> {
        let ctx = filled(views).await?;
        kept_as_written(&ctx);
        let (n, keys) = (touched.num_columns(), text(&touched));
        let whole = ran(&ctx, ctx.sql(sql).await?.into_unoptimized_plan()).await?;
        let want = whole.into_iter().filter(|r| keys.contains(&r.split(',').take(n).collect::<Vec<_>>().join(","))).collect();
        let c = cuts(&joined_plan(sql, &[]).await?)?;
        let plan = restrict(&ctx.sql(sql).await?.into_unoptimized_plan(), &scan(vec![touched])?, Some(&c))?;
        let got = ran(&ctx, plan.clone()).await?;
        Ok((want, plan, got))
    }

    /// How many joins of type `t` `plan` holds.
    fn joins_of(plan: &LogicalPlan, t: JoinType) -> usize {
        let mut n = 0;
        plan.apply(|p| {
            if matches!(p, LogicalPlan::Join(j) if j.join_type == t) {
                n += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        n
    }

    /// J8 piece 2, F4 item 4 (risk 8): a GROUP BY over an inner join cut by its keys gives the touched groups' rows as the
    /// whole query does, group NULL among them (`same`'s IS NOT DISTINCT FROM); o is cut too, through `o.c_id = c.c_id`.
    #[tokio::test]
    async fn a_join_cut_to_its_keys_gives_their_groups_null_too() -> Result<()> {
        let touched = RecordBatch::try_from_iter([("__k0", Arc::new(Int64Array::from(vec![1, 3, 5])) as ArrayRef), ("__k1", Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])) as ArrayRef)])?;
        let (want, plan, got) = restricted("SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", &[], touched).await?;
        assert_eq!(want, ["1,a,2,12", "3,b,2,10", "5,NULL,1,2"]);
        assert_eq!(got, want);
        assert_eq!(joins_of(&plan, JoinType::RightSemi), 3, "c and o each cut, and the join's rows kept to the touched groups");
        Ok(())
    }

    /// J8 piece 2, F4 item 4 (risk 6): c cut by its key and o by its own read the touched groups' rows and others' too
    /// ((a, 2), (b, 1)): the first join under the GROUP BY is kept to the touched groups on every key.
    #[tokio::test]
    async fn a_join_cut_by_two_tables_keys_keeps_only_the_touched_groups() -> Result<()> {
        let touched = RecordBatch::try_from_iter([("__k0", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef), ("__k1", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])?;
        let (want, plan, got) = restricted("SELECT c.seg, o.day, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg, o.day", &[], touched).await?;
        assert_eq!(want, ["a,1,1,5", "b,2,1,4"]);
        assert_eq!(got, want, "only (a, 1) and (b, 2)");
        let Some(LogicalPlan::Join(top)) = join_under(&plan) else { panic!("a join under the GROUP BY") };
        let on = format!("{:?} {:?}", top.on, top.filter);
        assert!(top.join_type == JoinType::RightSemi && on.contains("__k0") && on.contains("__k1"), "{on}");
        Ok(())
    }

    /// J8 piece 2, F4 items 3 and 4 (risk 4): a LEFT JOIN, or a RIGHT JOIN, is cut on its preserved side only (c), its
    /// padded side (o) read whole: c's row with no o row, (4, 0), comes out as the whole query has it.
    #[tokio::test]
    async fn an_outer_join_is_cut_on_its_preserved_side_only() -> Result<()> {
        for sql in [
            "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5",
            "SELECT c.c_id, count(o.o_id) AS n FROM o RIGHT JOIN c ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5",
        ] {
            let touched = RecordBatch::try_from_iter([("__k0", Arc::new(Int64Array::from(vec![1, 4, 9])) as ArrayRef)])?;
            let (want, plan, got) = restricted(sql, &[], touched).await?;
            assert_eq!(want, ["1,2", "4,0"], "{sql}");
            assert_eq!(got, want, "{sql}");
            let mut outer = None;
            plan.apply(|p| {
                if let LogicalPlan::Join(j) = p {
                    if j.join_type == JoinType::Left {
                        outer = Some(j.clone());
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            let j = outer.expect("the outer join, c on its left");
            assert!(matches!(j.left.as_ref(), LogicalPlan::Join(s) if s.join_type == JoinType::RightSemi), "c cut: {sql}");
            assert!(matches!(j.right.as_ref(), LogicalPlan::TableScan(s) if s.table_name == TableReference::bare("o")), "o read whole: {sql}");
        }
        Ok(())
    }

    /// J8 piece 2, F4 item 4: with only J's right input cut (c, by seg), the join is built from it (DataFusion hashes the
    /// left input, `kept_as_written`: the cut rows are held, not o), its columns put back in order; its rows are the whole
    /// query's, group NULL too.
    #[tokio::test]
    async fn a_join_cut_on_its_right_side_only_is_built_from_it() -> Result<()> {
        let touched = RecordBatch::try_from_iter([("__k0", Arc::new(StringArray::from(vec![Some("b"), None])) as ArrayRef)])?;
        let (want, plan, got) = restricted("SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", &[], touched).await?;
        assert_eq!(want, ["NULL,1,2", "b,3,13"]);
        assert_eq!(got, want);
        let mut inner = None;
        plan.apply(|p| {
            if let LogicalPlan::Join(j) = p {
                if j.join_type == JoinType::Inner {
                    inner = Some(j.clone());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let j = inner.expect("the inner join");
        assert!(matches!(j.left.as_ref(), LogicalPlan::Join(s) if s.join_type == JoinType::RightSemi), "c's cut rows built");
        assert!(matches!(j.right.as_ref(), LogicalPlan::TableScan(s) if s.table_name == TableReference::bare("o")), "o probed");
        Ok(())
    }

    /// J8 piece 2, F4 item 3 (risk 4): o, on a LEFT JOIN's padded side, is cut through the inner equality above it
    /// (`kf1.c_id = o.c_id`), which drops the rows its cut pads; the LEFT JOIN, its right input alone cut, is built from
    /// it (a RIGHT JOIN); c, joined to o through the outer ON only, is read whole.
    #[tokio::test]
    async fn a_padded_side_is_cut_through_an_inner_equality_above_it() -> Result<()> {
        let touched = RecordBatch::try_from_iter([("__k0", Arc::new(Int64Array::from(vec![1, 3])) as ArrayRef)])?;
        let (want, plan, got) = restricted("SELECT kf1.c_id, count(*) AS n, count(o.o_id) AS m FROM c LEFT JOIN o ON o.c_id = c.c_id JOIN kf1 ON kf1.c_id = o.c_id GROUP BY kf1.c_id", &[], touched).await?;
        assert_eq!(want, ["1,2,2", "3,2,2"]);
        assert_eq!(got, want);
        assert_eq!(joins_of(&plan, JoinType::RightSemi), 3, "kf1 and o each cut, and the join's rows kept to the touched groups");
        assert_eq!((joins_of(&plan, JoinType::Left), joins_of(&plan, JoinType::Right)), (0, 1), "the LEFT JOIN built from o's cut rows");
        Ok(())
    }

    /// J8 piece 2, F4 item 1c (risk 22): a keyed table's query inlined under the join (`K_NEWEST`) is cut over its rows, each
    /// key's newest, never inside: its anti join still reads every part whole, and the touched groups come out as the
    /// whole query's.
    #[tokio::test]
    async fn a_keyed_table_under_the_join_is_cut_over_its_query() -> Result<()> {
        let touched = RecordBatch::try_from_iter([("__k0", Arc::new(Int64Array::from(vec![1, 3])) as ArrayRef), ("__k1", Arc::new(StringArray::from(vec!["silver", "bronze"])) as ArrayRef)])?;
        let (want, plan, got) = restricted("SELECT k.c_id, k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.c_id, k.tier", &[K_NEWEST], touched).await?;
        assert_eq!(want, ["1,silver,2,12", "3,bronze,2,10"]);
        assert_eq!(got, want);
        assert_eq!(joins_of(&plan, JoinType::LeftAnti), 1, "k's own anti join, as it was");
        let over_k = |p: &LogicalPlan| matches!(p, LogicalPlan::SubqueryAlias(a) if a.alias == TableReference::bare("k"));
        let cut_k = plan.exists(|p| {
            Ok(match p {
                LogicalPlan::Join(j) if j.join_type == JoinType::RightSemi => match j.right.as_ref() {
                    LogicalPlan::Filter(f) => over_k(f.input.as_ref()),
                    r => over_k(r),
                },
                _ => false,
            })
        })?;
        assert!(cut_k, "k cut over its query");
        Ok(())
    }

    /// J8 piece 2: a GROUP BY over joins is cut only where its shape's cuts say. `restrict` without them refuses it,
    /// never cutting one table of the join alone.
    #[tokio::test]
    async fn a_join_without_its_cuts_is_refused() -> Result<()> {
        let ctx = filled(&[]).await?;
        let plan = ctx.sql("SELECT c.seg, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg").await?.into_unoptimized_plan();
        let touched = scan(vec![RecordBatch::try_from_iter([("__k0", Arc::new(StringArray::from(vec!["b"])) as ArrayRef)])?])?;
        let e = restrict(&plan, &touched, None).err().expect("refused");
        assert!(format!("{e:#}").contains("cuts"), "{e:#}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_view_made_again_under_its_name_starts_afresh() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-rerun-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let made = |id: &str| Rerun { id: id.into(), keys: vec![], full: None, reason: String::new(), asked: false, lag_secs: None, moves: Moves::default(), suspended: false, joins: vec![], newest: None, versions: None, top: None, counted: None, renamed: None };
        let (a, b) = (made("a"), made("b"));
        let t = turn(&lake, "v", &a, None, None, false).expect("a's first turn");
        assert!(turn(&lake, "v", &b, None, None, false).is_none(), "while a's run is going, b's waits for it to end");
        t.ended(&Err(anyhow::anyhow!("boom")));
        drop(t);
        lake.state::<Kept>()?.pace.with("v", |runs| runs.own.started = None).expect("a's pace"); // (past a's pace)
        let t = turn(&lake, "v", &a, None, None, false).expect("a's next turn");
        t.ended(&Err(anyhow::anyhow!("boom")));
        drop(t);
        assert_eq!(failing(&lake, "v", "a").as_deref(), Some("boom"));
        let t = turn(&lake, "v", &b, None, None, false).expect("b's first turn, with none of a's backoff");
        assert_eq!(failing(&lake, "v", "a"), None, "a is gone: its failures went with it");
        drop(t);
        assert_eq!(lake.state::<Kept>()?.pace.with("v", |runs| (runs.running, runs.failed.failures)), Some((false, 0)), "dropped unfinished: freed, and no failure noted");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A look while a view's run goes asks another at its end only for what that run didn't start for: a later change, a
    /// REFRESH, a later tick. With nothing new, none: idle views kept waking each other so (#1980's review). A view held still
    /// asks for a REFRESH alone, and a first run that failed waits its backoff out.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_views_run_asks_no_other_look() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-rerun-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let made = |id: &str, moves: Moves, suspended: bool| Rerun { id: id.into(), keys: vec![], full: None, reason: String::new(), asked: false, lag_secs: None, moves, suspended, joins: vec![], newest: None, versions: None, top: None, counted: None, renamed: None };
        let nightly = || Moves { cron: Some("0 2 * * *".into()), ..Default::default() };
        // (whether a run as of commit 7, for tick 7, over which a look sees `changed` and `tick`, asks another as it ends)
        let asks = |r: &Rerun, changed: u64, tick: Option<u64>, refresh: bool| -> Result<bool> {
            let kept = lake.state::<Kept>()?;
            let ((one, _heard), (two, _too)) = (tokio::sync::oneshot::channel(), tokio::sync::oneshot::channel());
            kept.pace.with_new(&r.id, |runs| runs.own.asked = vec![one]); // (a REFRESH starts it, whatever moves it)
            let t = turn(&lake, &r.id, r, None, None, false).expect("asked: its turn");
            kept.pace.with(&r.id, |runs| (runs.own.upto, runs.own.tick, runs.own.asked) = (7, 7, refresh.then_some(two).into_iter().collect()));
            assert!(turn(&lake, &r.id, r, Some((changed, 0)), tick, false).is_none(), "its run is going");
            crate::jobs::asked_for(&lake, LOOK);
            drop(t);
            Ok(crate::jobs::asked_for(&lake, LOOK))
        };
        let live = made("live", Moves::default(), false);
        assert!(!asks(&live, 7, None, false)?, "nothing new");
        assert!(asks(&live, 8, None, false)? && asks(&live, 7, None, true)?, "a later change, a REFRESH");
        let daily = made("daily", nightly(), false);
        assert!(!asks(&daily, 8, Some(7), false)? && asks(&daily, 8, Some(8), false)?, "its ticks alone move it");
        let held = made("held", Moves::default(), true);
        assert!(!asks(&held, 8, None, false)? && asks(&held, 8, None, true)?, "held still: a REFRESH alone");

        let new = made("new", nightly(), false);
        let t = turn(&lake, "new", &new, None, None, true).expect("its first run");
        t.ended(&Err(anyhow::anyhow!("boom")));
        drop(t);
        assert!(turn(&lake, "new", &new, None, None, true).is_none(), "it failed: not again at once");
        lake.state::<Kept>()?.pace.with("new", |runs| runs.own.started = runs.own.started.and_then(|s| s.checked_sub(runs.failed.backoff())));
        assert!(turn(&lake, "new", &new, None, None, true).is_some(), "its backoff over");
        lake.cat.close().await?;
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// M10a: a view of each key's newest row with no sequence_by ranks its rows by the commit that changed each: the greatest
    /// `_version` of the tables its FROM names. A query that isn't one SELECT of rows has none.
    #[test]
    fn a_rows_commit_is_its_tables_newest_version() {
        assert_eq!(with_changed("SELECT u, page FROM clicks WHERE page <> 'x'", false).unwrap(), ("SELECT u, page, clicks.\"_version\" AS \"__changed\", clicks.\"_row_id\" AS \"__row_1\" FROM clicks WHERE page <> 'x'".to_string(), 1));
        assert_eq!(with_changed("SELECT c.id, a.city FROM s.customers c JOIN addresses AS a ON a.customer_id = c.id", false).unwrap(),
            ("SELECT c.id, a.city, greatest(c.\"_version\", a.\"_version\") AS \"__changed\", c.\"_row_id\" AS \"__row_1\", a.\"_row_id\" AS \"__row_2\" FROM s.customers c JOIN addresses AS a ON a.customer_id = c.id".to_string(), 2));
        assert_eq!(with_changed("SELECT a.k FROM (a JOIN b ON b.k = a.k) JOIN c ON c.id = a.cid", true).unwrap(), // (tables in brackets count too)
            ("SELECT a.k, greatest(c.\"_created_at\", a.\"_created_at\", b.\"_created_at\") AS \"__changed\", c.\"_row_id\" AS \"__row_1\", a.\"_row_id\" AS \"__row_2\", b.\"_row_id\" AS \"__row_3\" FROM (a JOIN b ON b.k = a.k) JOIN c ON c.id = a.cid".to_string(), 3));
        for none in ["SELECT * FROM (a JOIN b ON b.k = a.k) AS j", "SELECT g, count(*) FROM t GROUP BY g", "SELECT DISTINCT g FROM t", "SELECT 1 UNION ALL SELECT 2", "SELECT * FROM (SELECT 1 AS x) AS s", "SELECT * FROM t LIMIT 3"] {
            assert_eq!(with_changed(none, false), None, "{none}");
        }
        let n = Newest { key: vec!["u".into()], sequence_by: None, delete_when: Some("gone".into()) };
        let q = n.query("Q", &["u".into(), "page".into(), "gone".into()], Some(("Q2", 1)), false);
        assert_eq!(q, "SELECT \"__keyed\".u, \"__keyed\".page FROM (SELECT *, row_number() OVER (PARTITION BY \"__rows\".u ORDER BY \"__rows\".\"__changed\" DESC, \"__rows\".\"__row_1\" DESC) AS \"__newest\" FROM (SELECT *, coalesce((gone), false) AS \"__delete\" FROM (Q2) AS __history) AS \"__rows\") AS \"__keyed\" WHERE \"__keyed\".\"__newest\" = 1 AND NOT \"__keyed\".\"__delete\"");
        // (scd = 0: its first row, of those since it was last deleted)
        let q = n.query("Q", &["u".into(), "gone".into()], Some(("Q2", 1)), true);
        assert!(q.contains("count(*) FILTER (WHERE \"__rows\".\"__delete\") OVER (PARTITION BY \"__rows\".u ORDER BY \"__rows\".\"__changed\" DESC, \"__rows\".\"__row_1\" DESC ROWS UNBOUNDED PRECEDING) AS \"__ended\""), "{q}");
        assert!(q.contains("row_number() OVER (PARTITION BY \"__rows\".u ORDER BY \"__rows\".\"__changed\" ASC, \"__rows\".\"__row_1\" ASC) AS \"__newest\"") && !q.contains("NOT \"__keyed\""), "{q}");
        assert_eq!(n.with(), ["delete_when = gone"]);
    }

    #[tokio::test]
    async fn keys_of_nested_windows_are_their_partition() {
        let plan = planned("SELECT symbol, day, rank() OVER (PARTITION BY symbol ORDER BY day) AS r FROM (SELECT *, sum(price) OVER (PARTITION BY symbol) AS total FROM ticker) AS s").await.unwrap();
        assert_eq!(keys(&plan).unwrap(), ["symbol"]);
    }

    #[tokio::test]
    async fn keys_of_windows_with_a_projection_between_are_their_partition() {
        let plan = planned("SELECT symbol, day, r, sum(price) OVER (PARTITION BY symbol) AS total FROM (SELECT symbol, day, price, rank() OVER (PARTITION BY symbol ORDER BY day) AS r FROM ticker) AS w").await.unwrap();
        assert_eq!(keys(&plan).unwrap(), ["symbol"]);
    }

    #[tokio::test]
    async fn keys_of_a_group_by_are_its_groups_as_before() {
        let plan = planned("SELECT symbol, count(*) AS n FROM ticker GROUP BY symbol").await.unwrap();
        assert_eq!(keys(&plan).unwrap(), ["symbol"]);
        let plan = planned("SELECT day % 2 AS parity, symbol, count(*) AS n FROM ticker GROUP BY symbol, day % 2").await.unwrap();
        assert_eq!(keys(&plan).unwrap(), ["symbol", "parity"]);
        let plan = planned("SELECT symbol, count(*) AS n FROM ticker GROUP BY symbol, day").await.unwrap();
        assert!(keys(&plan).unwrap_err().to_string().contains("isn't selected"));
    }

    #[tokio::test]
    async fn a_window_over_a_group_by_that_doesnt_hold_its_key_is_refused() {
        let plan = planned("SELECT symbol, n, rank() OVER (PARTITION BY day ORDER BY n) AS r FROM (SELECT symbol, max(day) AS day, count(*) AS n FROM ticker GROUP BY symbol) AS g").await.unwrap();
        let err = keys(&plan).expect_err("a refusal");
        assert!(err.to_string().contains("share no column of the table"), "{err}");
    }

    #[tokio::test]
    async fn a_subquery_in_a_filter_is_refused() {
        for sql in [
            "SELECT symbol, count(*) AS n FROM ticker WHERE symbol IN (SELECT symbol FROM other) GROUP BY symbol",
            "SELECT symbol, day, rank() OVER (PARTITION BY symbol ORDER BY day) AS r FROM ticker WHERE symbol IN (SELECT symbol FROM other)",
        ] {
            let err = keys(&planned(sql).await.unwrap()).expect_err(sql);
            assert!(err.to_string().contains("subquery"), "{sql}: {err}");
        }
    }

    #[tokio::test]
    async fn a_limit_is_refused() {
        for sql in [
            "SELECT symbol, count(*) AS n FROM ticker GROUP BY symbol LIMIT 5",
            "SELECT symbol, day, rank() OVER (PARTITION BY symbol ORDER BY day) AS r FROM (SELECT * FROM ticker LIMIT 10) AS l",
        ] {
            let err = keys(&planned(sql).await.unwrap()).expect_err(sql);
            assert!(err.to_string().contains("a LIMIT looks across every key"), "{sql}: {err}");
        }
    }

    #[tokio::test]
    async fn a_top_order_by_is_not_a_limit() {
        let plan = planned("SELECT symbol, count(*) AS n FROM ticker GROUP BY symbol ORDER BY symbol").await.unwrap();
        assert_eq!(keys(&plan).unwrap(), ["symbol"]);
    }

    /// A GROUP BY under a WHERE: the lowest key node's input holds the filter, and the keys touched are read through it.
    #[tokio::test]
    async fn touched_keys_are_read_under_the_lowest_key_node() {
        let plan = planned("SELECT symbol, count(*) AS n FROM ticker WHERE price > 5 GROUP BY symbol").await.unwrap();
        let k = keyed(&plan).unwrap();
        assert!(matches!(k.low, LogicalPlan::Filter(_)), "{}", k.low);
        assert_eq!(k.low_by, [Expr::Column(Column::new(Some("ticker"), "symbol"))]);
        assert_eq!(k.low_by, k.by);
    }

    /// A GROUP BY expression is a key as the node writes it, and as the table holds it: `by` and `low_by` agree.
    #[tokio::test]
    async fn a_group_by_expression_is_a_key_in_both_halves() {
        let plan = planned("SELECT date_trunc('day', ts) AS d, count(*) AS n FROM events GROUP BY 1").await.unwrap();
        let k = keyed(&plan).unwrap();
        assert_eq!(k.by.len(), 1);
        assert!(matches!(k.by[0], Expr::ScalarFunction(_)), "{}", k.by[0]);
        assert_eq!(k.low_by, k.by);
        assert_eq!(keys(&plan).unwrap(), ["d"]);
    }

    /// G1e: the frame whose span alone a run reads, and the span; every other frame read whole.
    #[tokio::test]
    async fn a_frames_span_is_where_its_range_reaches() {
        let frame = |sql: &str| {
            let sql = sql.to_string();
            async move { Frame::of(&planned(&sql).await.unwrap()) }
        };
        let int = |i: i64| ScalarValue::Int64(Some(i));
        let over = |order: &str, bound: &str| format!("SELECT rider, {order}, sum(fare) OVER (PARTITION BY rider ORDER BY {order} RANGE BETWEEN {bound} PRECEDING AND CURRENT ROW) AS s FROM trips");
        let t = |f: &str| format!("SELECT symbol, day, {f} FROM ticker");
        let w = "OVER (PARTITION BY symbol ORDER BY day RANGE BETWEEN 3 PRECEDING AND 2 FOLLOWING)";
        let f = frame(&t(&format!("sum(price) {w} AS s, count(*) {w} AS n"))).await.expect("a frame");
        let s = f.span(&int(10), &int(20)).unwrap();
        assert_eq!((s.name.as_str(), s.out, s.read), ("day", (int(8), int(23)), (int(5), int(25))), "3 below to 2 above");
        let f = frame(&t("max(price) OVER (PARTITION BY symbol ORDER BY day DESC RANGE BETWEEN 1 FOLLOWING AND 4 FOLLOWING) AS hi")).await.expect("a frame");
        let s = f.span(&int(10), &int(20)).unwrap();
        assert_eq!((s.out, s.read), ((int(10), int(24)), (int(6), int(24))), "descending: 4 to 1 below, widened to the row");
        assert!(f.span(&int(i64::MIN + 2), &int(0)).is_none(), "past BIGINT's range");
        let two = "sum(price) OVER (PARTITION BY symbol ORDER BY day RANGE BETWEEN 7 PRECEDING AND CURRENT ROW) AS a, avg(CAST(price AS DECIMAL(10, 2))) OVER (PARTITION BY symbol ORDER BY day RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) AS b";
        let s = frame(&t(two)).await.expect("a frame").span(&int(10), &int(20)).unwrap();
        assert_eq!((s.out, s.read), ((int(8), int(27)), (int(1), int(29))), "two frames: the widest of each");
        let us = |minutes: i64| ScalarValue::TimestampMicrosecond(Some(minutes * 60_000_000), None);
        let s = frame(&over("ts", "INTERVAL '1 hour'")).await.expect("a frame").span(&us(120), &us(121)).unwrap();
        assert_eq!((s.out, s.read), ((us(120), us(181)), (us(60), us(181))), "an hour back");
        for (order, bound) in [("ts", "INTERVAL '1 day'"), ("ts_utc", "INTERVAL '1 hour'"), ("sec", "INTERVAL '2 seconds'"), ("d", "INTERVAL '2 days'"), ("fare", "5")] {
            assert!(frame(&over(order, bound)).await.is_some(), "{order} {bound}");
        }
        let r3 = "RANGE BETWEEN 3 PRECEDING AND CURRENT ROW";
        let win = |func: &str, order: &str, frame: &str| t(&format!("{func} OVER (PARTITION BY symbol ORDER BY {order} {frame}) AS a"));
        for (why, sql) in [
            ("a month", over("ts", "INTERVAL '1 month'")),
            ("a day in a time zone", over("ts_utc", "INTERVAL '1 day'")),
            ("an hour over a date", over("d", "INTERVAL '1 hour'")),
            ("a part of a second over seconds", over("sec", "INTERVAL '500 milliseconds'")),
            ("a float order", over("f", "1.5")),
            ("a float order, its peers alone", "SELECT rider, f, count(*) OVER (PARTITION BY rider ORDER BY f RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS c FROM trips".into()),
            ("an unsigned order", over("n", "3")),
            ("a float's sum", format!("SELECT rider, fare, sum(f) OVER (PARTITION BY rider ORDER BY fare {r3}) AS s FROM trips")),
            ("ROWS", win("sum(price)", "day", "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW")),
            ("GROUPS", win("sum(price)", "day", "GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW")),
            ("a running total", win("sum(price)", "day", "")),
            ("UNBOUNDED FOLLOWING", win("sum(price)", "day", "RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING")),
            ("a system column", "SELECT ts, _version AS v, count(*) OVER (PARTITION BY ts ORDER BY _version RANGE BETWEEN 3 PRECEDING AND CURRENT ROW) AS n FROM events".into()),
            ("two orders", t(&format!("sum(price) OVER (PARTITION BY symbol ORDER BY day {r3}) AS a, sum(price) OVER (PARTITION BY symbol ORDER BY day DESC {r3}) AS b"))),
            ("a frame and a running total", t(&format!("sum(price) OVER (PARTITION BY symbol ORDER BY day {r3}) AS a, sum(price) OVER (PARTITION BY symbol ORDER BY day) AS b"))),
            ("a rank", win("rank()", "day", "")),
            ("lag", win("lag(price)", "day", "")),
            ("an integer's avg", win("avg(price)", "day", r3)),
            ("an order worked out", win("sum(price)", "day + 1", r3)),
            ("its order not selected", format!("SELECT symbol, sum(price) OVER (PARTITION BY symbol ORDER BY day {r3}) AS s FROM ticker")),
            ("over a GROUP BY", "SELECT symbol, d, sum(n) OVER (PARTITION BY symbol ORDER BY d RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM (SELECT symbol, day AS d, count(*) AS n FROM ticker GROUP BY symbol, day) AS g".into()),
        ] {
            assert!(frame(&sql).await.is_none(), "{why}: {sql}");
        }
    }

    #[tokio::test]
    async fn time_bounds_takes_only_a_plain_columns_rising_bound() -> Result<()> {
        let source = table_ref("trips");
        for (sql, want) in [
            ("SELECT rider, median(fare) FROM trips WHERE ts > now() - INTERVAL '1 day' GROUP BY rider", Some(vec!["ts"])),
            ("SELECT count(*) FROM trips WHERE ts BETWEEN now() - INTERVAL '2 days' AND now()", Some(vec!["ts", "ts"])),
            ("SELECT count(*) FROM trips t WHERE now() - INTERVAL '1 day' < t.ts AND rider = 'a'", Some(vec!["ts"])),
            ("SELECT count(*) FROM trips WHERE d >= current_date - INTERVAL '7 days' AND ts >= date_trunc('month', now())", Some(vec!["d", "ts"])),
            ("SELECT count(*) FROM trips WHERE date_trunc('day', ts) > now()", None),
            ("SELECT count(*) FROM trips WHERE ts > now() - INTERVAL '1 day' OR rider = 'a'", None),
            ("SELECT count(*) FROM trips WHERE random() < 0.5", None),
            ("SELECT count(*) FROM trips WHERE rider > now() - INTERVAL '1 day'", None),
            ("SELECT count(*) FROM trips WHERE ts > CASE WHEN date_part('hour', now()) < 12 THEN now() ELSE now() - INTERVAL '1 day' END", None),
            ("SELECT rider, now() AS seen FROM trips WHERE ts > now() - INTERVAL '1 day'", None),
            ("SELECT count(*) FROM trips JOIN other ON trips.rider = other.symbol WHERE trips.ts > now() - INTERVAL '1 day'", None),
            ("SELECT rider FROM trips GROUP BY rider HAVING max(ts) > now() - INTERVAL '1 day'", None),
            ("SELECT count(*) FROM (SELECT ts + INTERVAL '30 days' AS ts FROM trips) AS trips WHERE ts > now() - INTERVAL '1 day'", None),
        ] {
            let got = time_bounds(&planned(sql).await?, &source).map(|b| b.into_iter().map(|(c, _)| c).collect::<Vec<String>>());
            assert_eq!(got, want.map(|w| w.iter().map(|s| s.to_string()).collect::<Vec<String>>()), "{sql}");
        }
        Ok(())
    }

    /// A split run's parts go one to a machine: of the members sharing a host, the first (this member for its own);
    /// loopback names are one machine, and the order dealt over is the members' own.
    #[test]
    fn a_split_run_takes_one_member_a_machine() {
        let of = |m: &[&str], me: &str| one_a_machine(m.iter().map(|m| m.to_string()).collect(), me);
        let three = ["10.0.0.1:8090", "10.0.0.2:8090", "10.0.0.3:8090"];
        assert_eq!(of(&three, "10.0.0.2:8090"), three, "three machines: all three");
        assert_eq!(of(&["127.0.0.1:9721", "127.0.0.1:9722", "localhost:9723", "[::1]:9724"], "127.0.0.1:9722"), ["127.0.0.1:9722"], "one box: this member alone");
        assert_eq!(of(&["10.0.0.1:1", "10.0.0.1:2", "10.0.0.2:1", "10.0.0.2:2"], "10.0.0.1:2"), ["10.0.0.1:2", "10.0.0.2:1"], "two boxes: one each, this one on its own");
        assert_eq!(of(&["Box-A:1", "box-a:2", "box-b:1"], "box-b:1"), ["Box-A:1", "box-b:1"], "a host name is one machine whatever its case");
    }

    #[test]
    fn a_split_runs_keys_go_to_one_member_each() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("region", DataType::Utf8, false)]));
        let ids: Vec<i64> = (0..1000).collect();
        let regions: Vec<String> = ids.iter().map(|i| format!("r{}", i % 7)).collect();
        let columns = vec![Arc::new(Int64Array::from(ids.clone())) as ArrayRef, Arc::new(StringArray::from(regions)) as ArrayRef];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let members: Vec<String> = ["a", "b", "c"].iter().map(|m| m.to_string()).collect();
        let ranges = crate::place::Ranges::of("v:1", &members).unwrap();
        let cols: Vec<usize> = (0..batch.num_columns()).collect(); // (as `split` deals them: over all columns)
        let parts = ranges.split(&batch, &cols).unwrap();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts.iter().map(|p| p.num_rows()).sum::<usize>(), 1000);
        assert!(parts.iter().all(|p| p.num_rows() > 0));
        let all = datafusion::arrow::compute::concat_batches(&schema, &parts).unwrap();
        let mut back: Vec<i64> = all.column(0).as_primitive::<Int64Type>().values().to_vec();
        back.sort_unstable();
        assert_eq!(back, ids);
    }

    /// J8 piece 2 (P8): a weighing that ran whole skips the next 1, 2, 4 … up to `AGAIN` runs' weighing, each such weighing in
    /// a row doubling it; one from its keys starts it over.
    #[test]
    fn a_weighing_run_whole_skips_the_next_reads_doubling() {
        let mut t = Timings::default();
        let skipped = |t: &mut Timings| std::iter::from_fn(|| Some(t.skips())).take_while(|s| *s).count();
        assert_eq!(skipped(&mut t), 0, "none noted");
        for want in [1, 2, 4, 8, 8] {
            t.weighed(true, None);
            assert_eq!(skipped(&mut t), want);
        }
        t.weighed(false, None);
        assert_eq!(skipped(&mut t), 0, "from its keys: none skipped");
        t.weighed(true, None);
        assert_eq!(skipped(&mut t), 1, "and the next starts over");
    }

    /// J8 piece 2 (P8, dims, order): a weighing is read only where, at the last one's cost a row, it takes at most half the
    /// last whole run's time (which doesn't count the weighing that sent it whole), a fifth after one that ran whole.
    #[test]
    fn a_weighing_dearer_than_a_fifth_of_a_whole_run_is_not_read() {
        let ms = Duration::from_millis;
        let mut t = Timings::default();
        assert_eq!(t.costly(1_000_000), None, "no weighing noted: read");
        assert_eq!(t.unweighed(), None, "nor held off");
        t.ran(&Work::Every, ms(36));
        t.weighed(true, Some((ms(99), 340_000)));
        t.ran(&Work::Every, ms(135));
        assert_eq!(t.whole, Some(ms(36)), "the whole run's time, its weighing taken out");
        let why = t.costly(340_000).expect("99 ms against a fifth of 36");
        let held = format!("its last weighing ran whole: run whole without weighing it (weighed again within {AGAIN} runs)");
        let mut early = t;
        assert_eq!(early.unweighed().as_deref(), Some(held.as_str()), "the run after a weighing that ran whole is held off");
        assert_eq!(early.unweighed(), None, "and that one alone: the next weighs from its records, `costly` asked of its log's rows");
        assert!(why.contains("read 340000 rows in 99 ms: this one's 340000 would take about 99 ms, more than a fifth of its last whole run's 36 ms"), "{why}");
        assert_eq!(t.costly(20_000), None, "20,000 rows: about 6 ms, within 7");
        t.weighed(false, Some((ms(5), 20_000)));
        assert_eq!(t.costly(60_000), None, "after one from its keys: 15 ms, within half of 36");
        let why = t.costly(200_000).expect("50 ms against half of 36");
        assert!(why.ends_with("this one's 200000 would take about 50 ms, more than half its last whole run's 36 ms: run whole"), "{why}");
        let mut small = Timings::default();
        small.ran(&Work::Every, ms(10));
        small.weighed(true, Some((ms(8), 1_000)));
        small.ran(&Work::Every, ms(18));
        assert_eq!((small.whole, small.costly(1_000)), (Some(ms(10)), None), "8 ms: under `WEIGHED`, read");
        small.weighed(false, Some((ms(3), 1_000)));
        small.ran(&Work::Every, ms(12));
        assert_eq!(small.whole, Some(ms(12)), "a weighing that ran from its keys isn't taken out of a whole run after it");
    }

    /// A split run's change (`Changed::joined`) carries its parts as they were worked out, and the leader reads them as one
    /// (`parts`): every part's rows, unioned, the oldest version any part read, and the rows of all; through JSON, as a
    /// member hands it back. A change with no other parts writes no `more`, as before it was.
    #[test]
    fn a_split_runs_change_hands_its_parts_on_as_they_came() -> Result<()> {
        let rows = |k: &[i64]| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(k.to_vec())) as ArrayRef)]).unwrap();
        let part = |seen, old: &[i64], new: &[i64]| Changed::of(seen, (rows(old), rows(new)), None).unwrap();
        let one = part(7, &[1], &[1, 2]);
        assert!(!serde_json::to_string(&one)?.contains("more"), "a whole run's change is written as before");
        let joined = Changed::joined(vec![one, part(5, &[3, 4], &[3]), part(9, &[], &[6])], "split".into()).context("parts")?;
        assert_eq!((joined.rows, joined.why.as_deref()), (7, Some("split")));
        let back: Changed = serde_json::from_str(&serde_json::to_string(&joined)?)?;
        let (seen, old, new) = back.parts()?;
        let ks = |b: &[RecordBatch]| b.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<_>>();
        assert_eq!((seen, ks(&old), ks(&new)), (5, vec![1, 3, 4], vec![1, 2, 3, 6]));
        assert!(Changed::joined(vec![], "none".into()).is_none());
        Ok(())
    }

    #[test]
    fn a_changes_json_is_the_one_every_release_writes() -> Result<()> {
        use base64::Engine;
        let rows = |k: &[i64]| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(k.to_vec())) as ArrayRef)]).unwrap();
        let text = |k: &[i64]| base64::engine::general_purpose::STANDARD.encode(crate::answer::ipc(&[rows(k)]).unwrap());
        // (as a release whose streams were base64 text wrote it)
        let before = serde_json::json!({"seen": 7, "rows": 6, "old": text(&[1]), "new": text(&[1, 2]), "why": "split",
            "more": [{"seen": 5, "rows": 3, "old": text(&[3, 4]), "new": text(&[3])}]});
        let read: Changed = serde_json::from_value(before.clone())?;
        assert_eq!(serde_json::to_value(&read)?, before, "read and written again: the same JSON");
        let now = Changed::joined(vec![Changed::of(7, (rows(&[1]), rows(&[1, 2])), None)?, Changed::of(5, (rows(&[3, 4]), rows(&[3])), None)?], "split".into());
        assert_eq!(serde_json::to_value(now.context("parts")?)?, before, "written now: the same JSON");
        Ok(())
    }

    #[cfg(feature = "doors")]
    #[test]
    fn a_framed_answer_carries_a_split_runs_parts_as_they_came() -> Result<()> {
        let rows = |k: &[i64]| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(k.to_vec())) as ArrayRef)]).unwrap();
        let part = |seen, old: &[i64], new: &[i64]| Changed::of(seen, (rows(old), rows(new)), None).unwrap();
        let ks = |b: &[RecordBatch]| b.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<_>>();
        let ran = |changed: Option<Changed>| -> Result<crate::views::Ran> {
            let mut ran: crate::views::Ran = serde_json::from_value(serde_json::json!({"rows": changed.as_ref().map_or(3, |c| c.rows)}))?;
            ran.changed = changed;
            Ok(ran)
        };
        let joined = Changed::joined(vec![part(7, &[1], &[1, 2]), part(5, &[3, 4], &[3]), part(9, &[], &[6])], "split".into()).context("parts")?;
        let json = serde_json::to_value(&joined)?;
        let body = crate::tier::framed(ran(Some(joined))?)?;
        assert_eq!(crate::request_body::read(&body)?.1.len(), 6, "each part's old and new rows, a stream each");
        let back = crate::tier::read_framed(body.clone())?;
        let changed = back.changed.context("its change")?;
        assert_eq!((back.rows, serde_json::to_value(&changed)?), (7, json), "the same change");
        let (seen, old, new) = changed.parts()?;
        assert_eq!((seen, ks(&old), ks(&new)), (5, vec![1, 3, 4], vec![1, 2, 3, 6]));
        assert!(crate::tier::read_framed(body.slice(..body.len() - 1)).is_err(), "an answer cut short");
        // (a run that changed nothing, or appended rows: its JSON alone; a stream more than its change has is refused)
        let plain = crate::tier::read_framed(crate::tier::framed(ran(None)?)?)?;
        assert_eq!((plain.rows, plain.changed.is_none()), (3, true));
        let one_more = crate::request_body::write(&serde_json::to_vec(&ran(None)?)?, &[vec![1u8]]);
        assert!(crate::tier::read_framed(one_more).is_err());
        Ok(())
    }
}
