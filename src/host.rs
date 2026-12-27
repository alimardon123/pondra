//! A node as the SQL front's host (`front.rs`): what the front asks, answered from the lake.

use crate::ext_names::Attached;
use crate::front::{Host, Own, Relation};
use crate::measure_views::{Definition, Stored};
use crate::pg_trace::Ty;
use crate::rights::Scope;
use crate::store::{Lake, TableMeta};
use crate::ddl;
use anyhow::Result;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex};

/// A lake as the front's host for one statement: what it keeps is the lake's, and what the front's passes ask before they
/// can write theirs (`Host::ask`: a PIVOT's values, the columns `COLUMNS(…)` reads), and the node's own statements it
/// answers (`SHOW CREATE`, `pondra.find`), are planned and listed for `scope`, the statement's asker, as the statement is.
/// The front names no scope (it runs where there is none, `front.rs`): the host carries it.
#[derive(Clone)]
pub struct Asking {
    pub lake: Arc<Lake>,
    pub scope: Scope,
    /// Reading stored SQL for its reader (a view's query, `routines::expand_stored`): its author's text, not the asker's,
    /// so the checks on what a query says (semantic S3-7) tell it nothing. A measure view's own query is its measures'
    /// hand form (`sum(list_price) AS MEASURE stock_value` over `products` alone), and under ERROR every read of the view,
    /// and `pondra.find`'s plan of it, was refused (12-18, the agent bench's meaning lane).
    stored: bool,
}

impl Asking {
    /// `lake` as the host of a statement planned for `scope`.
    pub fn of(lake: &Lake, scope: &Scope) -> Asking { Asking { lake: lake.arc(), scope: scope.clone(), stored: false } }

    /// `of`, reading stored SQL for `scope` (`stored`).
    pub fn stored(lake: &Lake, scope: &Scope) -> Asking { Asking { stored: true, ..Asking::of(lake, scope) } }
}

impl Asking {
    /// Whether the asker may read a table or view by the name a statement gives it: an attached lake's (`l.v`, `l.s.v`) by
    /// grants naming it as its reads ask (`Scope::sees_named`, 12-04 audit L4), the lake's own by its grants.
    fn sees(&self) -> impl Fn(&str) -> bool + '_ {
        let attached: Vec<String> = self.lake.attached.read().unwrap().iter().map(|(n, _)| format!("{n}.")).collect();
        move |name: &str| {
            self.scope.whole()
                || match attached.iter().find_map(|a| name.strip_prefix(a.as_str()).map(|v| (a, v))) {
                    Some((a, v)) => self.scope.sees_named(&format!("{a}{}", v.strip_prefix("public.").unwrap_or(v))), // (`l.public.v` is `l.v`)
                    None => self.scope.sees(crate::rights::Object::Table(name.strip_prefix("public.").unwrap_or(name))),
                }
        }
    }

    /// Whether the asker is told the columns `types::declared_of` and `types_of` give of `name`: its own temporary table's (which
    /// takes a lake table's name), else a table's it may read (one it may not: its columns are told by no door).
    fn told(&self, name: &str) -> bool { crate::temp::columns_of(name).is_some() || (self.sees())(name) }
}

impl Host for Asking {
    fn name(&self) -> String { crate::ddl::lake_name(&self.lake) }

    // (A free function, not the method's body: its awaits reach the front again through queries, and
    // a method's future is checked against the trait's `+ Send` while its own type is still being made,
    // which the compiler reports as a cycle (E0391). `own` below is the same pass.)
    // (`own` is boxed where it is made; this block only awaits the box, so the lifetimes of `self` and `sql` stay apart)
    fn own(&self, sql: &str) -> impl Future<Output = Result<Own>> + Send { async move { own(&self.lake, sql, &self.scope).await } }

    async fn routines(&self) -> Result<crate::front::Routines> {
        let lake = crate::routines::listed(&self.lake).await?;
        Ok(crate::front::Routines { own: crate::temp::routines(lake.clone()), lake }) // (the session's temporary ones over the lake's, for the statement's own text)
    }

    async fn attached(&self) -> Result<Vec<(String, Attached)>> { crate::ext::attached(&self.lake).await }

    async fn formats(&self) -> Result<Vec<crate::ext_names::FormatAdded>> { crate::ext_names::installed_formats(&self.lake).await }

    async fn columns(&self, tables: BTreeSet<String>) -> Result<HashMap<String, Vec<String>>> {
        let mut out = HashMap::new();
        for n in tables {
            if let Some(m) = self.lake.cat.meta(&crate::store::table_key(&n)).await? {
                out.insert(n, m.sql_order().into_iter().chain(crate::text::NAMES.map(String::from)).collect()); // (SQL's order, as `*` reads them)
            }
        }
        Ok(out)
    }

    async fn measure_views(&self, sql: &str) -> Result<Arc<HashMap<String, Arc<Definition>>>> {
        let mut all = with_temporary(measure_views(&self.lake, sql).await?, sql);
        // (a materialized view's parts answer for its measures only as its base rows would for this asker now: not in a
        // transaction, whose writes they don't hold yet, nor for an asker whose grant isn't whole, M8b/M8c)
        if all.values().any(|d| d.stored.is_some()) && (crate::txn::open() || !self.scope.whole()) {
            all = Arc::new(all.iter().map(|(k, d)| (k.clone(), if d.stored.is_some() { Arc::new(Definition { stored: None, ..(**d).clone() }) } else { d.clone() })).collect());
        }
        if self.scope.whole() {
            return Ok(all);
        }
        // (only the views the asker may read: one it may not is no view with measures to it, so a read of it, a
        // `pondra.measures` or a `pondra.rows_behind` of it is answered as any read of it is, 42P01 or 42501, and never
        // rewritten over its tables, which would show its measures and rows its own rights hide: 12-02 audit M1)
        // (an attached lake's, `l.v` or `l.s.v`, by grants naming it as its reads ask, `Scope::sees_named`: 12-04 audit L4)
        let sees = self.sees();
        Ok(Arc::new(all.iter().filter(|(name, _)| sees(name)).map(|(k, d)| (k.clone(), d.clone())).collect()))
    }

    // (the checks the asker's role and this session set on measures: the strictest, `set::measure_checks`; none on stored SQL)
    fn measure_checks(&self) -> crate::users::Checks {
        match self.stored {
            true => crate::users::Checks::Off,
            false => crate::set::measure_checks(self.scope.limits().as_ref()),
        }
    }

    async fn key_facts(&self, tables: BTreeSet<String>) -> Result<HashMap<String, Vec<crate::table_record::Constraint>>> {
        let (mut out, sees) = (HashMap::new(), self.sees());
        // (a name the asker may not read has none here: a refusal naming its keys would show them, M20)
        for n in tables.into_iter().filter(|n| sees(n)) {
            // (a name in an attached lake, as a session's path writes one of the branch it is on (`bot_agent.public.t`), in
            // that lake's, as `relation` reads it)
            let Ok((other, local)) = crate::ddl::resolve(&self.lake, &n).await else { continue };
            if let Some(facts) = crate::facts::key_facts_in(other.as_deref().unwrap_or(&self.lake), &local).await? {
                out.insert(n, facts);
            }
        }
        Ok(out)
    }

    async fn relation(&self, name: &str) -> Option<Relation<Self>> {
        Some(match relation(&self.lake, name).await? {
            Relation::Columns(c) => Relation::Columns(c),
            Relation::View { sql, lake } => Relation::View { sql, lake: lake.map(|lake| Arc::new(Asking { lake, scope: self.scope.clone(), stored: self.stored })) }, // (another lake's view: traced there, for the same asker)
        })
    }

    // (a stored text's unquoted names are lower-case ones whatever the setting says: made before it, they were read so; made since,
    // the others were kept with their quotes)
    async fn schemas(&self) -> Result<Option<Vec<String>>> {
        if self.stored {
            return Ok(None);
        }
        Ok(crate::name_case::in_use(&self.lake).await?.map(|here| here.schemas()))
    }

    async fn stored(&self, name: &str) -> Option<Vec<String>> {
        if let Some(own) = crate::temp::in_any_letters(name) {
            // (a session's own, which hides the lake's of its name)
            return Some(if crate::temp::bare(name) == name { vec![own] } else { vec![crate::text::TEMP.to_string(), own] });
        }
        relation(&self.lake, name).await?; // (there is one)
        let (other, local) = crate::ddl::resolve(&self.lake, name).await.ok()?;
        let (schema, table) = crate::text::split(&local);
        let lake = other.and_then(|_| name.split('.').next()).map(str::to_string);
        Some(lake.into_iter().chain([schema.to_string(), table.to_string()]).collect())
    }

    async fn rules(&self, name: &str) -> Vec<String> {
        let Ok((other, local)) = crate::ddl::resolve(&self.lake, name).await else { return vec![] };
        let Ok(Some(m)) = other.as_deref().unwrap_or(&self.lake).cat.meta(&crate::store::table_key(&local)).await else { return vec![] };
        let key = (!m.key.is_empty()).then(|| m.key_called(&local));
        key.into_iter().chain(crate::constraints::names(&m).cloned()).collect()
    }

    async fn enum_labels(&self, name: &str) -> Option<Vec<String>> { crate::types::labels(&self.lake, name).await }

    async fn declared(&self, name: &str) -> HashMap<String, crate::front::Declared> {
        match self.told(name) {
            true => crate::types::declared_of(&self.lake, name).await,
            false => HashMap::new(),
        }
    }

    async fn types(&self, name: &str) -> HashMap<String, String> {
        match self.told(name) {
            true => crate::types::types_of(&self.lake, name).await,
            false => HashMap::new(),
        }
    }

    fn rollups(&self, sql: &str) -> impl Future<Output = Result<Arc<HashMap<String, crate::front::Rolled>>>> + Send { rollups(&self.lake, &self.scope, self.stored, sql) }

    // (The one below wraps a free function for the same reason as `own`: its pass asks queries.)
    fn ask(&self, sql: &str) -> impl Future<Output = Result<datafusion::prelude::DataFrame>> + Send { ask_of(&self.lake, sql, &self.scope) }

    // (a node's watch is its own, `oom.rs`: the frame is collected as it is)
    async fn collect(&self, frame: datafusion::prelude::DataFrame) -> Result<Vec<datafusion::arrow::record_batch::RecordBatch>> { Ok(frame.collect().await?) }
}

/// The words an aggregate a rollup answers is called by (`rollups.rs`): a statement with none of them is asked nothing more.
const ROLLED_UP: [&str; 10] = ["sum", "count", "avg", "min", "max", "approx_distinct", "hll_accumulate", "approx_percentile_cont", "approx_median", "approx_percentile_accumulate"];

/// The words that make or read a TIMESTAMPTZ where no column of a table is one (`date_trunc('day', ts AT TIME ZONE 'UTC')`).
const CLOCKED: [&str; 14] = ["timestamptz", "zone", "timezone", "now", "current_timestamp", "current_date", "to_timestamp", "to_timestamp_seconds", "to_timestamp_millis", "to_timestamp_micros", "to_timestamp_nanos", "from_unixtime", "make_timestamptz", "make_timestamp"];

/// Whether a session in a time zone of its own reads another clock in `t` than a view of it, whose rows are worked out in
/// the node's zone (`views::derive_hook`): it holds a TIMESTAMPTZ, whose day, hour or text is the session's. (Asked of such
/// a session alone.)
fn clocked(t: &TableMeta) -> bool {
    crate::set::zone().is_some() && t.list().columns.iter().any(|c| !c.dropped && c.dtype.contains("Timestamp(") && c.dtype.contains('"'))
}

/// Whether a statement may read rollups at all: not with `SET rollups = off`; not stored SQL (a stored view's query: its
/// expansion must read the same for every reader, and rollups depend on the reader's scope and session); not a statement
/// with rows bound by name (`query::SENT`: a request's own tables, a writable CTE's rows), which shadow the lake's
/// (invariant 87), nor in a REPEATABLE READ transaction (which reads as of its snapshot, a view's rows newer than it).
fn may_roll_up(stored: bool) -> bool {
    let off = crate::set::shown("rollups").is_some_and(|v| crate::settings::on(&v) == Some(false));
    !off && !stored && !crate::query::sent() && crate::txn::repeatable().is_none()
}

/// The rollups of the tables a statement names (`Host::rollups`, S2): of each table it may name that the asker reads whole,
/// that no open transaction of the session wrote (its views take its rows only at COMMIT) and that only Pondra's own
/// commits change, its inline views (`views::inline`, the commit hook's own list) plain enough that their rows, read by
/// name, are the table's aggregated at the version a statement reads (L1's C2 for S2-1): one that follows the table, alone
/// or joined to tables that pass the same checks (`rollup`), a GROUP BY kept by merging its rows, filled, with no EMIT,
/// no MATCH_RECOGNIZE, no measures, no EXPECT that drops or fails rows, and no history, versions or time to live; one the
/// asker reads whole too. A statement that calls no aggregate a rollup answers pays one look at its text. A statement
/// `may_roll_up` refuses (stored SQL, rows bound by name, REPEATABLE READ, `SET rollups = off`) reads its
/// tables, and pays no look more; so does one in a session in a time zone of its own that reads a clock (`clocked`, `CLOCKED`).
/// A lake with no inline view pays one look more.
async fn rollups(lake: &Lake, scope: &Scope, stored: bool, sql: &str) -> Result<Arc<HashMap<String, crate::front::Rolled>>> {
    if !crate::text::has_word_ci(sql, &ROLLED_UP) || !may_roll_up(stored) || (crate::set::zone().is_some() && crate::text::has_word_ci(sql, &CLOCKED)) {
        return Ok(Arc::default());
    }
    let inline = crate::views::inline(lake).await?;
    if inline.by_source.is_empty() {
        return Ok(Arc::default());
    }
    let mut out = HashMap::new();
    let temporary = crate::temp::views(sql);
    let mut seen = Followed::new();
    for (table, names) in &inline.by_source {
        if !crate::text::mentions(sql, table) {
            continue;
        }
        let Some(t) = look(lake, scope, &temporary, &mut seen, table).await? else { continue };
        let mut views = Vec::new();
        for name in names {
            if let Some(r) = rollup(lake, scope, &inline, table, name, sql, &temporary, &mut seen).await? {
                views.push(r);
            }
        }
        // (a view whose query names none of a column of the table the text names can't answer it, so the text isn't parsed
        // for it: a statement no view answers pays no parse, C6. A word that is a column's name and isn't one leaves a view
        // out, and the table is read as it would be)
        if !views.is_empty() {
            let said = crate::text::words_of(sql);
            let named: Vec<String> = t.list().columns.iter().filter(|c| !c.dropped).map(|c| c.name.to_lowercase()).filter(|c| said.contains(c)).collect();
            views.retain(|r| {
                let kept = crate::text::words_of(&r.sql);
                named.iter().all(|c| kept.contains(c))
            });
        }
        if !views.is_empty() {
            // (each table the views join, as `followed` answered it: a view is kept only where all of them are)
            let mut types = HashMap::from([(table.clone(), types_of(&t))]);
            for j in views.iter().flat_map(|r| r.joins.iter()) {
                if let Some(Some(m)) = seen.get(j) {
                    types.entry(j.clone()).or_insert_with(|| types_of(m));
                }
            }
            out.insert(table.clone(), crate::front::Rolled { rows: rows_of(&t), views, types });
        }
    }
    Ok(Arc::new(out))
}

/// The tables a statement's rollups looked at, by name, as `followed` answered each (a table a view and another join is
/// looked at once).
type Followed = HashMap<String, Option<Arc<TableMeta>>>;

/// `followed`, once per table a statement's rollups look at (`seen`).
async fn look(lake: &Lake, scope: &Scope, temporary: &[(String, String)], seen: &mut Followed, table: &str) -> Result<Option<Arc<TableMeta>>> {
    if let Some(m) = seen.get(table) {
        return Ok(m.clone());
    }
    let m = followed(lake, scope, temporary, table).await?;
    seen.insert(table.to_string(), m.clone());
    Ok(m)
}

/// Whether a rollup may follow `table` (the source of a view, or a table one joins): the asker reads it whole, no open
/// transaction of the session wrote it, no temporary table or view of its name shadows it (as `relation` reads it), and
/// only Pondra's own commits change it: its meta, unless another engine or a folder of files changes it (`registered`,
/// `outside`, `ext`), it publishes it, or its rows leave it by their age (`ttl`, with no commit); nor does it hold a time
/// the session reads otherwise than the view (`clocked`). (A joined table is never
/// a view's: `views::followable_tables` keeps none in `looks_up`.)
async fn followed(lake: &Lake, scope: &Scope, temporary: &[(String, String)], table: &str) -> Result<Option<Arc<TableMeta>>> {
    if crate::txn::touched(table) || !scope.reads_all(table) {
        return Ok(None);
    }
    if crate::temp::columns_of(table).is_some() || temporary.iter().any(|(n, _)| n == table) {
        return Ok(None);
    }
    let Some(t) = lake.cat.meta(&crate::store::table_key(table)).await? else { return Ok(None) };
    if t.registered || t.outside.is_some() || t.ext.is_some() || !t.publish.is_empty() || t.ttl.is_some() || clocked(&t) {
        return Ok(None);
    }
    Ok(Some(t))
}

/// A table's columns now (not dropped), each with its Arrow type as text (`rollups`'s `Rolled::types`).
fn types_of(t: &TableMeta) -> HashMap<String, String> {
    t.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.name.clone(), c.sql_type().to_string())).collect()
}

/// One inline view of `table` as a rollup (`rollups`), or None where it isn't one. A view that joins tables is one only where
/// each of them is followed too (`followed`).
async fn rollup(lake: &Lake, scope: &Scope, inline: &crate::views::Inline, table: &str, name: &str, sql: &str, temporary: &[(String, String)], seen: &mut Followed) -> Result<Option<crate::front::Rollup>> {
    if !scope.reads_all(name) || inline.unbounded.iter().any(|(n, _)| n == name) {
        return Ok(None);
    }
    let Some(v) = crate::views::VIEWS.get(&lake.cat, name).await? else { return Ok(None) };
    let keeps = |e: &crate::views::Expect| matches!(e.on, crate::views::OnViolation::Keep);
    let plain = v.inline() && v.source == table && v.defined.is_none() && v.emit.is_none() && v.once.is_none() && v.expect.iter().all(keeps);
    if !plain || crate::views::unfilled(lake, name, &v).await? {
        return Ok(None);
    }
    // (a view over a join of a table the text never names can't answer the query, and each joined table costs a catalog read)
    if v.looks_up.iter().any(|j| !crate::text::mentions(sql, j)) {
        return Ok(None);
    }
    let mut joins = v.looks_up.clone();
    for j in &v.looks_up {
        // (each way J's rows change reaches the view in J's own commit, L1 12-19: INSERT, COPY, loaders and files committed
        // into it as new rows or rework, UPDATE, DELETE, MERGE, TRUNCATE and a keyed upsert by rework, a door's rows on the
        // leader's checked path; SWAP and DROP of J are refused while the view reads it. So `followed` is all J needs)
        if look(lake, scope, temporary, seen, j).await?.is_none() {
            return Ok(None);
        }
    }
    joins.sort();
    let Some(m) = lake.cat.meta(&crate::store::table_key(name)).await? else { return Ok(None) };
    if m.merge.is_empty() || m.key.is_empty() || m.history.is_some() || !m.versions.is_empty() || m.ttl.is_some() {
        return Ok(None);
    }
    // (a view that finishes its answers as it reads them (avg, approx_distinct, …): its partial query, the one its table keeps,
    // read from its parts, which a transaction or a grant with row rules doesn't read: the table answers those, as before)
    let parts = m.finish.is_some();
    if parts && (crate::txn::open() || !scope.whole()) {
        return Ok(None);
    }
    let sql = if parts { v.sql.clone() } else { v.written.clone().unwrap_or_else(|| v.sql.clone()) };
    let columns = m.list().columns.iter().filter(|c| !c.dropped).map(|c| (c.name.clone(), c.sql_type().to_string(), m.merge.get(c.stored_name()).cloned())).collect();
    Ok(Some(crate::front::Rollup { view: name.to_string(), sql, columns, rows: rows_of(&m), joins, parts }))
}

/// A table's rows as its entry counts them: its recent files' and its sealed ones' (the log's newest rows aren't counted).
pub(crate) fn rows_of(m: &TableMeta) -> u64 { m.files.iter().map(|f| f.rows).sum::<u64>() + m.sealed.as_ref().map_or(0, |s| s.rows) }

/// What the front's passes ask, planned as the node plans a query: expanded, ASOF JOIN's marker, for the statement's asker.
async fn ask_of(lake: &Lake, sql: &str, scope: &Scope) -> Result<datafusion::prelude::DataFrame> {
    let sql = crate::routines::expand(lake, sql, scope).await?;
    let sql = crate::sys::planned(&sql)?.into_owned();
    let ctx = crate::pg_catalog::session_for_ask(lake, &sql, scope).await?;
    crate::engine::sql(&ctx, &sql).await
}

/// An extension's own table function, written as its rows where SQL comes in, as the front's own are (`find`,
/// `describe`): each call of it replaced by a subquery of VALUES (`pondra.parameters('etl/orders.sql')`,
/// `pondra.git_status('sales')`), or the text as it was.
pub type TableCall = for<'a> fn(&'a Lake, &'a str) -> futures::future::BoxFuture<'a, Result<Option<String>>>;

/// The registry's table calls, run in `own` in the order added.
#[derive(Default)]
pub struct TableCalls(Vec<TableCall>);

impl crate::registry::Section for TableCalls {
    const NAME: &'static str = "table calls";
}

impl TableCalls {
    pub fn add(&mut self, f: TableCall) { self.0.push(f) }
}

/// The node's own statements, asked before anything else (`Host::own`): the six passes of the
/// front, in their order.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn own<'a>(lake: &'a Lake, sql: &'a str, scope: &'a Scope) -> futures::future::BoxFuture<'a, Result<Own>> {
    Box::pin(own_body(lake, sql, scope))
}

/// `own`'s body, as its box polls it.
async fn own_body(lake: &Lake, sql: &str, scope: &Scope) -> Result<Own> {
    // (each call's rows written in where it has one, the text as it was where it has none: a bulk INSERT's text is copied
    // once, as it goes on, not once a look)
    let mut sql = std::borrow::Cow::Borrowed(sql);
    if let Some(s) = crate::find::functions_in(lake, &sql, scope).await? {
        sql = std::borrow::Cow::Owned(s); // (`pondra.find('revenue')`: the catalog searched, as rows)
    }
    if let Some(s) = crate::describe::functions_in(lake, &sql, scope).await? {
        sql = std::borrow::Cow::Owned(s); // (`pondra.describe('sales.revenue')`: all that is known of it, as rows)
    }
    // (an extension's own table functions, as rows: `pondra.parameters('etl/orders.sql')`, a file's parameters; `pondra.git_status('sales')`, a Git folder's local changes)
    for f in crate::registry::get().find::<TableCalls>().map(|s| s.0.as_slice()).unwrap_or_default() {
        if let Some(s) = f(lake, &sql).await? {
            sql = std::borrow::Cow::Owned(s);
        }
    }
    if let Some(s) = crate::view_check::calls_in(lake, &sql).await? {
        sql = std::borrow::Cow::Owned(s); // (`view_check('v')`: where a materialized view and its query differ, M3)
    }
    let sql = &*sql;
    if crate::runs::execute_of(sql).is_some() {
        // (`EXECUTE TASK s.t (n => 1)`: sqlparser reads a prepared statement `task` given the call `s.t(…)`, a dot call to `friendly`)
        return Ok(Own::Answer(sql.to_string()));
    }
    if let Some(q) = crate::routines::show(sql) {
        crate::set::may_show(lake, sql, scope).await?;
        return Ok(Own::Answer(q));
    }
    if let Some(q) = crate::explain_view::answer(lake, sql, scope).await? {
        return Ok(Own::Answer(q)); // (`EXPLAIN CREATE MATERIALIZED VIEW …`: how it would be kept, making nothing, M11)
    }
    if let Some(q) = crate::routines::explained_drop(lake, sql, scope).await? {
        return Ok(Own::Answer(q)); // (`EXPLAIN DROP … CASCADE`: the drops it would make, dropping nothing, M13b)
    }
    if let Some(q) = crate::objects::show_create(lake, sql, scope).await? {
        return Ok(Own::Answer(q)); // (`SHOW CREATE TABLE t`: the statements that make it again)
    }
    let sql = crate::past::restore(lake, sql).await?.unwrap_or_else(|| sql.to_string()); // (`RESTORE TABLE t TO VERSION AS OF n`: a MERGE, ADR-043)
    Ok(Own::Go(sql))
}

// The lake's views with measures: what `measure_views` answers.

/// The lake's views with measures, as of a catalog version (`own_measure_views`).
#[derive(Default)]
pub struct MeasureViews(Mutex<Option<(u64, Arc<HashMap<String, Arc<Definition>>>)>>);

impl crate::lake_state::LakeState for MeasureViews {
    const NAME: &'static str = "measure_views";
    const ABOUT: &'static str = "its measure views, as of a catalog version";
    fn make() -> Self { MeasureViews::default() }
}

/// The views with measures a lake holds, by local name (`sales`, or `crm.sales`). Read again only after a commit, as
/// `routines::listed` is: every query asks.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn own_measure_views<'a>(lake: &'a Lake) -> futures::future::BoxFuture<'a, Result<Arc<HashMap<String, Arc<Definition>>>>> {
    Box::pin(own_measure_views_body(lake))
}

/// `own_measure_views`'s body, as its box polls it.
async fn own_measure_views_body(lake: &Lake) -> Result<Arc<HashMap<String, Arc<Definition>>>> {
    let seen = lake.state::<MeasureViews>()?;
    let version = lake.cat.version();
    if let (Some(v), Some((at, all))) = (version, seen.0.lock().unwrap().as_ref()) {
        if *at == v {
            return Ok(all.clone());
        }
    }
    let mut out = HashMap::new();
    for (key, raw) in lake.cat.scan_raw("q/", "q0").await? {
        let Some(local) = key.strip_prefix("q/") else { continue };
        // (a view whose entry has no measure's mark has no measure, as `Definition::parse` finds: only those with one are
        // read. Every statement after a commit read them all, a DDL's 7% of its CPU among 300 views: 12-01 dbt bench)
        if !Definition::marked(&raw) {
            continue;
        }
        let view: ddl::StoredView = serde_json::from_slice(&raw)?;
        // A stored view that won't parse can't be read either way: it is skipped, not a failure of every query.
        if let Ok(Some(mut d)) = Definition::parse(&view.sql) {
            // (its time column is what its entry says: `ALTER VIEW v SET (time = 'day')`)
            d.time = view.own.get("time").and_then(|t| t.as_str()).map(str::to_string);
            // (and how each semi-additive measure adds up over it: `WITH (over_time = 'last')`)
            d.over_time = d.measures.iter().filter_map(|(m, _)| Some((m.clone(), view.about.get(m)?.get("over_time")?.as_str()?.to_string()))).collect();
            // (and its private measures, which only its other measures read: `WITH (private = true)`)
            d.private = crate::about::hidden(&view.about).into_iter().filter(|c| d.measures.iter().any(|(m, _)| m == c)).collect();
            // (and the keys its dimensions link to, by its key facts: what a drill-across joins on, `across.rs`)
            d.linked(local, &view.facts);
            out.insert(local.to_string(), Arc::new(d));
        }
    }
    // A materialized view with measures (M8b): its rows keep each measure at its grain in every commit, so a measure that adds
    // up is read from them, once it is filled. A view kept by key or on a schedule lags its commits: its measures read the base.
    for (key, raw) in lake.cat.scan_raw("v/", "v0").await? {
        let Some(local) = key.strip_prefix("v/") else { continue };
        if !Definition::marked(&raw) || key.ends_with("$open") {
            continue;
        }
        let Ok(v) = serde_json::from_slice::<crate::views::View>(&raw) else { continue }; // (one bad entry must not fail every query)
        let Some(defined) = v.defined.as_deref() else { continue };
        if let Ok(Some(mut d)) = Definition::parse(defined) {
            // (kept by its own rows, once filled and not re-run: its table's parts answer, M8c; one whose table won't read reads the base)
            if v.rerun.is_none() && v.fill.as_ref().is_none_or(|f| f.upto.is_some()) {
                if let Some(meta) = lake.cat.meta(&crate::store::table_key(local)).await.ok().flatten().filter(|m| !m.merge.is_empty()) {
                    d.stored = Some(Arc::new(Stored { table: local.to_string(), meta }));
                }
            }
            if !out.contains_key(local) {
                out.insert(local.to_string(), Arc::new(d));
            }
        }
    }
    let all = Arc::new(out);
    if let Some(v) = version {
        *seen.0.lock().unwrap() = Some((v, all.clone()));
    }
    Ok(all)
}

/// The session's temporary views a statement names over the lake's views of their names (M20): one holding measures is a
/// view with measures to the session, and one without hides a lake view with measures of its name, as it hides it from a
/// read. The session's own, so every asker may read them; a statement naming none gets the lake's map as it is.
fn with_temporary(all: Arc<HashMap<String, Arc<Definition>>>, sql: &str) -> Arc<HashMap<String, Arc<Definition>>> {
    let temporary = crate::temp::views(sql);
    if temporary.is_empty() {
        return all;
    }
    let mut out: HashMap<String, Arc<Definition>> = (*all).clone();
    for (name, view) in temporary {
        match Definition::parse(&view) {
            Ok(Some(d)) => out.insert(name, Arc::new(d)),
            _ => out.remove(&name),
        };
    }
    Arc::new(out)
}

/// The views with measures a lake can read: its own by local name, and those of the lakes attached to it (`lake.sales`).
/// A statement that names no attached lake gets its own map as it is: every statement asks, so it is not copied.
async fn measure_views(lake: &Lake, sql: &str) -> Result<Arc<HashMap<String, Arc<Definition>>>> {
    // (another lake's only when the statement names it: its catalog has no version to keep them by, so each look reads it)
    let attached: Vec<(String, Arc<Lake>)> = lake.attached.read().unwrap().iter().filter(|(name, _)| crate::text::mentions(sql, name)).cloned().collect();
    if attached.is_empty() {
        return own_measure_views(lake).await;
    }
    let mut out: HashMap<String, Arc<Definition>> = own_measure_views(lake).await?.iter().map(|(k, d)| (k.clone(), d.clone())).collect();
    for (name, other) in attached {
        for (local, d) in own_measure_views(&other).await?.iter() {
            // (another lake's parts are its own table's: here its measures read its base, as the parts are not read here)
            let d = Arc::new(Definition { stored: None, ..(**d).clone() });
            if !local.contains('.') {
                out.insert(format!("{name}.public.{local}"), d.clone());
            }
            out.insert(format!("{name}.{local}"), d);
        }
    }
    Ok(Arc::new(out))
}

// What a name is to a node (`Host::relation`): the columns of a table, or a stored view's query. The front's traces read
// them (`pg_trace`), so a node answers as it answered when the trace was the node's own.

/// What `name` is to this node: a session's temporary table, a session's temporary view, or a table or stored view of
/// this lake (or of the lake attached under its first part).
async fn relation(lake: &Lake, name: &str) -> Option<Relation<Lake>> {
    if let Some(cols) = crate::temp::columns_of(name) {
        // (a session's temporary table shadows a lake table of its name, and the catalog's, as Postgres searches pg_temp
        // first: so its own columns and types come first)
        return Some(Relation::Columns(cols.into_iter().map(|(c, t)| (c, t.as_deref().and_then(Ty::of), None)).collect()));
    }
    // (a session's temporary view: its query, traced as a stored view's is)
    if let Some(sql) = crate::temp::view(name) {
        return Some(Relation::View { sql, lake: None });
    }
    // (then the catalog's own tables, as Postgres reads `pg_catalog` before the search path: a whole row of one, as
    // `to_jsonb(a)` of `pg_attribute a`, is made of its columns)
    if let Some(cols) = crate::pg_catalog::columns_of(name) {
        return Some(Relation::Columns(cols.into_iter().map(|c| (c, None, None)).collect()));
    }
    let (other, local) = crate::ddl::resolve(lake, name).await.ok()?;
    let lake = other.as_deref().unwrap_or(lake);
    let own = crate::txn::own_in(lake, &local); // (made, altered or dropped by the session's open transaction)
    let meta = match own {
        Some(own) => own,
        None => lake.cat.meta(&crate::store::table_key(&local)).await.ok()?,
    };
    if let Some(m) = meta {
        if m.finish.is_some() {
            // (a view that finishes its answers shows the columns it answers, SQL's names as `SELECT *` shows them, not its partial ones)
            let l = m.described();
            return Some(Relation::Columns(l.list().columns.iter().filter(|c| !l.marker(&c.name)).map(|c| (c.name.clone(), held(c), None)).collect()));
        }
        return Some(Relation::Columns(typed_columns(&m)));
    }
    let view = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&local)).await.ok()??;
    Some(Relation::View { sql: view.sql, lake: other })
}

/// A table's columns as SQL sees them, in order, without an upsert table's delete markers, each with the type the port names it
/// by: from its column list, each column's facts by its stored name.
fn typed_columns(m: &Arc<TableMeta>) -> crate::pg_trace::Cols {
    m.cols().sql().filter(|c| !m.marker(&c.stored)).map(|c| (c.name.clone(), m.col(&c.stored).and_then(held), None)).collect()
}

/// The type the port names a table's column by: the type it is held as (`Col::held`: uuid, json, jsonb, varchar(n)), or
/// the named enum type it is of (an `ENUM('a', 'b')` written in the column has no type of its own: text). The trace's
/// columns and a key lookup's (`serve::Point::types`) both read it.
pub(crate) fn held(c: &crate::store::Col) -> Option<Ty> {
    c.held.as_deref().and_then(Ty::of).or_else(|| c.labels.as_ref()?.of.as_deref().map(|name| Ty::Enum(name.into())))
}
