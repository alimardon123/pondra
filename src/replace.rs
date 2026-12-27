//! CREATE OR REPLACE TABLE: the new table is made under a staged name, filled, and the leader puts it in the old
//! one's place in one commit (invariant 425). In steps:
//! - the statement makes `t$new-<job>` (`sys::staged`: hidden, its `made_by` the job) and fills it, as any table's rows
//!   go in; `t` is as it was until then, so a failed or stopped statement leaves it so (`replacing`);
//! - the leader, in one commit (`Ddl::ReplaceTable` into `replace`), moves the staged table's entries to `t`, keeping the
//!   folder they have so the published copies stay where other engines read them, and sets the old `t` aside as a drop
//!   does, so UNDROP brings it back, and the new `t` names it (`in_place_of`): `t AT (…)` before the replace reads it, while it
//!   is kept (I2);
//! - the formats the new table publishes go on from the old state (Iceberg's snapshots are let go: `iceberg::reset`) and
//!   are published after the commit; a format the new table can't publish is taken out of `t`'s copies, so no engine
//!   reads the old rows as `t`;
//! - a staged table a node left behind is let go once older than `PONDRA_STAGED_SECS` (`drop_stale_staged`).
//! CREATE OR REPLACE MATERIALIZED VIEW is staged too, in its own steps (`view_staged`, `Ddl::Staged`).

use crate::ddl::{drop_table, drop_view, keeps, left_shares, links_kept, mark, move_entry, no_followers, publishes_alone, query_key, set_aside, still, table_only, Change, Ddl, Filled, Removal, StoredView, Step};
use crate::store::{table_key, Lake, TableMeta};
use crate::write::{create_spec, made_by_job, undo_made, Stmt};
use anyhow::{ensure, Result};
use datafusion::sql::sqlparser::ast;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};

/// CREATE OR REPLACE TABLE: the new table is made under a staged name (`sys::staged`), its rows go in, and the leader puts it
/// in `name`'s place in one commit (`Ddl::ReplaceTable`). Until then `name` is as it was, so a failed or stopped statement
/// leaves it so. A retry whose replace went through answers as a duplicate; a retry whose rows went into a table that was let
/// go is refused by name (its job's rows are recorded, so they would not be written again).
pub(crate) async fn replacing<F>(run: &F, lake: &Lake, c: &ast::CreateTable, name: &str, job: &str, files: bool, armed: &mut (dyn FnMut(&str) + Send), scope: &crate::rights::Scope) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    // (its query reads the table it replaces, `CREATE OR REPLACE TABLE t AS SELECT DISTINCT * FROM t`: what lands in `t`
    // while it runs would be gone with the old one, so the replace is refused then, as a rewrite's is)
    let itself = match &c.query {
        Some(q) => rewrites_itself(lake, name, &crate::text::print(&**q)).await?,
        None => None,
    };
    let fill = |staged: String| -> futures::future::BoxFuture<'static, Option<Result<Value>>> {
        let insert = c.query.as_ref().map(|q| run(Stmt::Insert(staged, crate::write::filling(q))));
        Box::pin(async move { Some(insert?.await) })
    };
    replacing_with(run, lake, New::Create(c, itself), name, job, files, armed, scope, fill).await
}

/// What the leader checks of a replace of `name` whose `query` reads `name` itself, by its name or through a view: that nothing
/// landed in it since now. None: it reads other tables, or there is no such table yet.
async fn rewrites_itself(lake: &Lake, name: &str, query: &str) -> Result<Option<Rewrite>> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    let Some(m) = lake.cat.get::<TableMeta>(&table_key(&local)).await?.filter(|_| other.is_none()) else { return Ok(None) };
    let read_at = lake.visible(); // (before the query is planned: a commit it reads too is refused then, never lost)
    let (reads, _) = crate::rerun::reads(lake, query, &local).await?;
    Ok(reads.contains(&local).then(|| Rewrite { read_at, was: definition(&local, &m.logical()), of: Some(m.itself(&local)), anew: true, filled: None, retyped: false, cascade: false }))
}

/// What a replace makes in the table's place: a CREATE OR REPLACE TABLE's table, or the table itself made again with
/// another definition (`add_key`, `add_filled`): its spec, and what the replace checks of it (`Rewrite`).
pub(crate) enum New<'a> {
    Create(&'a ast::CreateTable, Option<Rewrite>),
    Rewrite(String, Rewrite),
}

impl New<'_> {
    /// The statement, as its refusals name it.
    fn said(&self) -> &'static str {
        match self {
            New::Create(..) => "CREATE OR REPLACE TABLE",
            New::Rewrite(_, r) => r.said(),
        }
    }
}

/// A rewrite's replace (`ALTER TABLE … ADD PRIMARY KEY`, `add_key`; `… ADD COLUMN … DEFAULT`, `add_filled`): its rows were
/// read from the table as of commit `read_at`, when its definition was `was` (`definition`). The leader refuses the replace
/// (40001) if a commit since wrote rows into the table or took rows out of it, or its definition changed: the new table would
/// be without that change. Rows on their way meanwhile wait for the replace, and go into the new table (`ddl::still`), or back
/// to be shaped with the column it adds (`filled`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Rewrite {
    pub read_at: u64,
    pub was: String,
    /// Which table it read, asked before `read_at`: one put in its place since has the same definition, and its rows are in the
    /// log by the name they were staged under. (None: from a node that didn't say.)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub of: Option<crate::store::Itself>,
    /// A CREATE OR REPLACE TABLE whose query reads the table it replaces: checked alike, and nothing of the old table is taken
    /// over, since the statement says all of the new one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub anew: bool,
    /// An ADD COLUMN's, or an ALTER COLUMN … TYPE's: the id its table's entry has of it from the replace on (`TableMeta::filled`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled: Option<String>,
    /// An ALTER COLUMN … TYPE's (`retyped`): `filled` too, so that rows shaped by the old type are sent back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retyped: bool,
    /// A `DROP CONSTRAINT … CASCADE`'s (`Lost`): the FOREIGN KEYs that rest on what the new table hasn't go in the same commit. Its
    /// `was` says so too (`CASCADES`): a leader from before, which doesn't read this and would leave them resting on nothing, finds
    /// another definition than the table's and refuses it (40001).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cascade: bool,
}

/// What `Rewrite::was` begins with where it is a CASCADE's, as no definition does.
const CASCADES: &str = "CASCADE of ";

/// The constraint an ALTER that makes its table again takes off it (`add_key`), and whether the FOREIGN KEYs that rest on it go too.
#[derive(Clone, Debug, PartialEq)]
pub struct Lost {
    pub name: String,
    pub cascade: bool,
}

impl Rewrite {
    /// The statement, as its refusals name it.
    fn said(&self) -> &'static str {
        match (self.anew, self.retyped, &self.filled) {
            (true, _, _) => "CREATE OR REPLACE TABLE",
            (_, true, _) => "ALTER TABLE … ALTER COLUMN … TYPE",
            (_, _, Some(_)) => "ALTER TABLE … ADD COLUMN",
            _ => "ALTER TABLE … ADD PRIMARY KEY",
        }
    }
}

/// What a rewrite reads the table as: its CREATE TABLE (`objects::table_sql`) and its other engines' properties. Its columns'
/// comments and tags are taken over at the replace itself, as they are then.
fn definition(name: &str, m: &TableMeta) -> String { format!("{}\n{}", crate::objects::definition(name, m), serde_json::to_string(&m.properties).unwrap_or_default()) }

/// `ALTER TABLE t ADD [CONSTRAINT n] PRIMARY KEY (…)` (step 10, his pick 12-01 21:18): the table is made again as a keyed table,
/// as `CREATE TABLE t (…, PRIMARY KEY (…))` makes one, with its rows. Postgres builds a unique index beside the rows; here a
/// table's key is how its rows are kept (upserts and deletes by key, a key looked up, a stream keyed by it), so the rows are
/// written again under it, once. Its rows must give each key once and no key column NULL (23505, 23502), as Postgres's
/// checks them: both asked of the table as of one commit, before anything is made. Then, as a CREATE OR REPLACE TABLE
/// (`replacing_with`), a staged table with the new definition takes the rows, streamed in sets as a COPY's are (`copy_rows`),
/// and the leader puts it in the table's place in one commit, refused if the table changed since (`Rewrite`). The new table is
/// the old one in all but its key: its columns, defaults, checks, constraints, partitions, clustering, publishing, retention
/// and file format, its identity columns numbered on by their own sequences (`write::table_def`), and its columns' comments
/// and tags (`replace`). Its grants, comment, indexes and stored views go by its name, so they stay. The old one is set aside
/// as a CREATE OR REPLACE sets it, so `t AT (…)` before the ALTER reads it while it is kept. A table in a share, or followed by
/// a materialized view or a task, is refused by name (`replaceable`): take it out, add the key, then put it back.
///
/// `gone`: a constraint dropped with it, in the same copy (`DROP CONSTRAINT t_pkey, ADD PRIMARY KEY (…)`); with no `key`, the table's own,
/// dropped alone: the table is made again as one with no key, whose rows are kept as they come. A key's columns stay NOT NULL, as in
/// Postgres 16, and a constraint that a FOREIGN KEY rests on is refused (2BP01), or takes it along where it says CASCADE: in the replace's
/// own commit, so a statement refused at any step leaves it there.
pub(crate) async fn add_key<F>(run: &F, app: &crate::app::App, name: &str, (key, named, gone): (&[String], &str, Option<&Lost>), job: &str, armed: &mut (dyn FnMut(&str) + Send), by: &crate::auth::Principal) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    let lake = &app.lake;
    let (local, stored) = entry_to_rewrite(lake, name, if key.is_empty() { "DROP CONSTRAINT" } else { "ADD PRIMARY KEY" }).await?;
    let read_at = lake.visible(); // (the rows checked, and the rows copied: those of this commit)
    let name = local.as_str();
    if made_again(&stored, job) {
        return Ok(j!({"table": name, "duplicate": true})); // (sent again: a run of it made this table)
    }
    let was = stored.logical(); // (as SQL names it)
    let m = match gone {
        Some(gone) => without(lake, name, &stored, gone).await?,
        None => was.clone(),
    };
    let short = name.rsplit('.').next().unwrap_or(name);
    if !m.key.is_empty() || m.constraints.iter().any(|c| c.kind == crate::constraints::Kind::PrimaryKey) {
        return Err(crate::codes::coded("42P16", format!("multiple primary keys for table \"{short}\" are not allowed")));
    }
    for (i, c) in key.iter().enumerate() {
        if !m.live().any(|(_, n, _)| n == c) {
            return Err(crate::codes::coded("42703", format!("column \"{c}\" of relation \"{short}\" does not exist")));
        }
        if key[..i].contains(c) {
            return Err(crate::codes::coded("42701", format!("column \"{c}\" appears twice in primary key constraint")));
        }
    }
    if !named.is_empty() && crate::constraints::taken(name, &m, named) {
        return Err(crate::rules::create::name_taken(short, named, crate::constraints::index_named(name, &m, named)));
    }
    // (one given no name goes past the names the table's constraints have, as a CREATE TABLE's does)
    let called = crate::table_record::pkey("", name);
    let past = crate::rules::free_name(&called, &|n| crate::constraints::taken(name, &m, n));
    let named = if named.is_empty() && past != called { past.as_str() } else { named };
    if !key.is_empty() && m.live().any(|(_, n, _)| n == "_deleted") {
        return Err(crate::codes::coded("42701", format!("{name} has a column _deleted, which a keyed table keeps its deletes in: rename it (ALTER TABLE {name} RENAME COLUMN _deleted TO …), then add the key")));
    }
    if let Some(s) = crate::ddl::share_of(lake, name).await? {
        return Err(crate::codes::coded("0A000", format!("{name} is in share {s}, whose recipients read its files: take it out of the share (ALTER SHARE {s} REMOVE TABLE {name}), add the key, and add it to the share again")));
    }
    replaceable(lake, name).await?; // (a view, a hidden table, one followed: refused before any row is read)
    if !key.is_empty() {
        Box::pin(keyable(lake, name, &crate::write::sql_name(name), key, &crate::table_record::pkey(named, name), read_at)).await?;
    }
    let cascade = gone.is_some_and(|g| g.cascade);
    let said = format!("{}{}", if cascade { CASCADES } else { "" }, definition(name, &was));
    let rewrite = Rewrite { read_at, was: said, of: Some(was.itself(name)), anew: false, filled: None, retyped: false, cascade };
    let copied = Copied { at: read_at, without: None, in_order: false, worked: None };
    let mut out = rewritten(run, app, name, New::Rewrite(rewrite_spec(&m, key, named), rewrite), copied, job, armed, by).await?;
    if out["duplicate"] != true {
        match (key, gone) {
            ([], Some(gone)) => (out["constraint"], out["dropped"]) = (j!(gone.name), j!(true)),
            _ => out["key"] = j!(key),
        }
    }
    Ok(out)
}

/// The entry `stored` of table `name`, by SQL's names, without its constraint `gone` (`add_key`).
async fn without(lake: &Lake, name: &str, stored: &TableMeta, Lost { name: gone, cascade }: &Lost) -> Result<TableMeta> {
    let (mut m, keyed) = (stored.logical(), crate::constraints::is_key(name, stored, gone));
    if keyed || m.constraints.iter().any(|c| c.name == *gone && c.is_checked_unique()) {
        let uses = crate::links::rest_on(lake, name, stored, gone).await?;
        if !uses.is_empty() && !cascade {
            return Err(crate::ddl::constraint_used(gone, name, &uses));
        }
        for (constraint, child) in uses.iter().filter_map(|label| crate::ddl::link_of(label)) {
            crate::routines::heard(crate::answer::Notice::notice(&format!("drop cascades to constraint {constraint} on table {child}")));
            if child == name {
                crate::constraints::unruled(&mut m, constraint); // (its own to itself; another table's goes in the replace's commit)
            }
        }
    }
    if !keyed {
        return match crate::constraints::unruled(&mut m, gone) {
            Some(_) => Ok(m),
            None => Err(crate::constraints::no_constraint(name, gone)),
        };
    }
    if !m.merge.is_empty() || m.order.is_some() {
        return Err(crate::codes::coded("0A000", format!("{name} keeps one row of each key ({}), so its key isn't dropped: a table without one is made of its rows (CREATE TABLE … AS SELECT * FROM {})", if m.merge.is_empty() { "SEQUENCE BY" } else { "MERGE" }, crate::write::sql_name(name))));
    }
    for column in std::mem::take(&mut m.key) {
        let stored = m.stored(&column).unwrap_or(&column).to_string();
        m.set_not_null(&stored, true);
    }
    m.key_name.clear();
    m.drop_column("_deleted"); // (the mark of a keyed table's deletes: a plain one shows every column it has)
    Ok(m)
}

/// The job a run of an ALTER that makes its table again goes by (`add_key`, `add_filled`): one of its own, under its statement's
/// (`{job}:run-…`), which names its staged table and marks the sets it copies. A run that was refused, or whose node died, leaves
/// its marks: under the same ones, the statement sent again would find its first sets written already, into a table that is
/// gone, and put one without them in the table's place.
pub(crate) fn run_of(job: &str) -> String { format!("{job}:run-{}", crate::log::new_marks()) }

/// The job of the statement a run is one of (`run_of`).
fn statement_of(run: &str) -> &str { run.rsplit_once(":run-").map_or(run, |(job, _)| job) }

/// Did a run of the statement that `run` is one of make the table `m` is? Then it is done, and was sent again.
pub(crate) fn made_again(m: &TableMeta, run: &str) -> bool { m.made_by.as_deref().is_some_and(|by| statement_of(by) == statement_of(run)) }

/// The table an ALTER (`what`) makes again, `add_key`'s or `add_filled`'s: its name as its lake keeps it (`public.t` is `t`,
/// with any search_path), and its entry now.
async fn entry_to_rewrite(lake: &Lake, name: &str, what: &str) -> Result<(String, TableMeta)> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    if other.is_some() {
        return Err(crate::codes::coded("0A000", format!("ALTER TABLE {name} {what}: another database's table is changed from a node of that database")));
    }
    match lake.cat.get::<TableMeta>(&table_key(&local)).await? {
        Some(m) => Ok((local, m)),
        None => Err(crate::codes::coded("42P01", format!("relation \"{local}\" does not exist"))),
    }
}

/// `name` made again as `new` says, its rows copied into the staged table (`copy_rows`): the last steps of `add_key` and
/// `add_filled`. How many rows went in, in the answer.
#[allow(clippy::too_many_arguments)] // (a replace's steps, as `replacing_with` takes them)
async fn rewritten<F>(run: &F, app: &crate::app::App, name: &str, new: New<'_>, copied: Copied, job: &str, armed: &mut (dyn FnMut(&str) + Send), by: &crate::auth::Principal) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    let (on, as_by, from, at_job) = (app.clone(), by.clone(), name.to_string(), job.to_string());
    let fill = move |staged: String| -> futures::future::BoxFuture<'static, Option<Result<Value>>> {
        Box::pin(async move {
            let rows = copy_rows(&on, &from, &staged, &copied, &at_job, &as_by).await;
            Some(rows.map(|rows| j!({"table": staged, "rows": rows})))
        })
    };
    Box::pin(replacing_with(run, &app.lake, new, name, job, false, armed, &by.scope, fill)).await
}

/// `ALTER TABLE t ALTER COLUMN c TYPE type [USING expr]` whose rows are written again (`r`), as `add_filled` makes its table again:
/// the table's entry and its refusals first (`ddl::retypable`, the USING's own, `using_checks`), then the copy. The new table is the
/// old one with the column's type, held type and labels changed (as `rewrite_spec` takes them); its rows are copied with the column's value as `copied_value` gives it, and a keyed table's new keys are looked at first.
#[allow(clippy::too_many_arguments)] // (`add_filled`'s, and what the column becomes)
pub(crate) async fn retyped<F>(run: &F, app: &crate::app::App, name: &str, r: &crate::ddl::Retyped, job: &str, armed: &mut (dyn FnMut(&str) + Send), by: &crate::auth::Principal) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    let lake = &app.lake;
    let (local, m) = entry_to_rewrite(lake, name, "ALTER COLUMN … TYPE").await?;
    if made_again(&m, job) || crate::write::ran_apart(lake, statement_of(job)).await? {
        return Ok(j!({"table": local, "duplicate": true})); // (sent again: a run of it wrote the rows)
    }
    let (name, c) = (local.as_str(), r.column.as_str());
    if let Some(held) = held_by_others(lake, name).await? {
        return Err(crate::codes::coded("0A000", format!("{name} {held}, so {c} isn't written again with its new type: ALTER TABLE {name} ADD COLUMN new with the type, then UPDATE {name} SET new = …, then DROP COLUMN {c}, then RENAME new TO {c}")));
    }
    crate::ddl::retypable(lake, name, &m, r).await?;
    let (planned, held, enumerated) = crate::write::column_type(lake, &r.sql_type).await?;
    let value = copied_value(r, held.as_deref(), enumerated.is_some())?;
    using_checks(lake, name, &value, r.using.as_deref()).await?;
    let m = m.logical(); // (as SQL names it)
    let stored = m.stored(c).map(str::to_string).ok_or_else(|| anyhow::anyhow!(crate::rules::alter::no_column(name, c)))?;
    if let Some(default) = m.col(&stored).filter(|c| c.identity.is_none()).and_then(|c| c.default.clone()) {
        crate::defaults::validate(c, &planned, &default).await.map_err(|_| crate::codes::coded("42804", format!("default for column \"{c}\" cannot be cast automatically to type {}: ALTER TABLE {name} ALTER COLUMN {c} DROP DEFAULT first", r.sql_type)))?;
    }
    let mut to = m.clone(); // (the entry the table is made with: the column's type, held type and labels as the ALTER says)
    to.retype_column(&stored, planned);
    to.hold_column(&stored, None);
    to.label_column(&stored, enumerated);
    if held.is_some() {
        to.hold_column(&stored, held);
    }
    let read_at = lake.visible(); // (the rows copied, and the keys looked at: those of this commit)
    let keyed = m.key.iter().any(|k| k == c);
    if keyed {
        let cols = m.key.iter().map(|k| if k == c { format!("{value} AS {}", quoted(k)) } else { quoted(k) }).collect::<Vec<_>>().join(", ");
        let from = format!("(SELECT {cols} FROM {}) AS {}", crate::write::sql_name(name), quoted(name));
        Box::pin(keyable(lake, name, &from, &m.key, &crate::table_record::pkey(&m.key_name, name), read_at)).await?;
    }
    replaceable(lake, name).await?; // (a view, a hidden table, one another format keeps: refused before any row is read)
    let rewrite = Rewrite { read_at, was: definition(name, &m), of: Some(m.itself(name)), anew: false, filled: Some(crate::log::new_marks()), retyped: true, cascade: false };
    let copied = Copied { at: read_at, without: None, in_order: false, worked: Some((c.to_string(), value)) };
    rewritten(run, app, name, New::Rewrite(rewrite_spec(&to, &to.key, &to.key_name), rewrite), copied, job, armed, by).await
}

/// The part of an ALTER COLUMN … TYPE's copy that gives the column its value (`CAST((x) AS T)`, x the USING or the column), as the
/// staged table's writer takes it: a moment's digits rounded to them (`meant::ROUNDED`), a uuid, JSON or JSONB checked by its own
/// function, text for a length or an enum (the staged table checks it as an INSERT does: 22001, 22P02), else the type as written.
fn copied_value(r: &crate::ddl::Retyped, held: Option<&str>, enumerated: bool) -> Result<String> {
    let x = r.using.clone().unwrap_or_else(|| crate::objects::ident(&r.column));
    if let Some(declared) = crate::types::declared(&r.sql_type)? {
        if let Some(p) = crate::type_names::rounded_to(&declared) {
            let plain = crate::rules::create::plain_moment(&declared).map(|t| t.to_string()).unwrap_or_default();
            return Ok(format!("{}(CAST(({x}) AS {plain}), {p})", crate::meant::ROUNDED));
        }
    }
    Ok(match held {
        Some(h @ ("uuid" | "json" | "jsonb")) => format!("pondra_{h}(CAST(({x}) AS TEXT))"),
        _ if held.is_some() || enumerated => format!("CAST(({x}) AS TEXT)"),
        _ => format!("CAST(({x}) AS {})", r.sql_type),
    })
}

/// What an ALTER COLUMN … TYPE's USING may not be, before anything is made, in Postgres's words: a subquery, a window call, an
/// aggregate, a call that gives rows (`not_a_row_rule`); then the copy's value planned over the table, reading no row: a name
/// that isn't there (42703), a cast that can't be planned.
async fn using_checks(lake: &Lake, name: &str, value: &str, using: Option<&str>) -> Result<()> {
    if let Some(e) = using.and_then(|u| crate::rules::not_a_row_rule(u, "transform expression")) {
        return Err(e);
    }
    let sql = format!("SELECT {value} FROM {}", crate::write::sql_name(name));
    crate::engine::sql(&crate::constraints::every_row(lake, &sql, lake.visible()).await?, &sql).await?;
    Ok(())
}

/// Why `name` can't be made again by an ALTER that writes its rows (`add_filled`, `retyped`): it is in a share, whose recipients read
/// its files, or a materialized view, a task or a stream follows it, which keep rows derived from it. None: it can be.
async fn held_by_others(lake: &Lake, name: &str) -> Result<Option<String>> {
    let followers = crate::ddl::followed_by(lake, name).await?;
    Ok(match crate::ddl::share_of(lake, name).await? {
        Some(s) => Some(format!("is in share {s}, whose recipients read its files")),
        None => (!followers.is_empty()).then(|| format!("is followed by {}", followers.join(", "))),
    })
}

/// A name as SQL quotes it: in double quotes, a quote in it doubled.
fn quoted(c: &str) -> String { format!("\"{}\"", c.replace('"', "\"\"")) }

/// `ALTER TABLE t ADD [COLUMN] c type` with a value for the rows there (`f`): NOT NULL, a DEFAULT, or an identity
/// (`identity`), ADR-090. Postgres keeps a constant beside the table and reads it in the rows from before; here a file without a
/// column reads as NULL in it, everywhere it is read, so the value is written into the rows:
/// - a table with no rows takes the column in its entry alone, by the leader, in one commit that finds it empty still
///   (`defaults::fill`; 40001 where a row came, and then as below). An identity's sequence is made with a table, so not it;
/// - one with rows is made again with them, as `add_key` makes it: what that keeps, and refuses, holds here too, and one in a
///   share, or followed by a materialized view or a task, is told of the other way to the same end. The copy leaves the column
///   out, so each row takes its DEFAULT as an INSERT that leaves it out does: one value for all of them where it is constant or
///   `now()`, one a row where it is `random()` or `nextval('s')`, the numbers in the order the rows were written. NOT NULL with
///   no DEFAULT has no value for them: 23502, as in Postgres.
#[allow(clippy::too_many_arguments)] // (`add_key`'s, and what the column is)
pub(crate) async fn add_filled<F>(run: &F, app: &crate::app::App, name: &str, f: &Filled, identity: Option<&crate::seq::Identity>, if_not_exists: bool, job: &str, armed: &mut (dyn FnMut(&str) + Send), by: &crate::auth::Principal) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
{
    let lake = &app.lake;
    let (local, m) = entry_to_rewrite(lake, name, "ADD COLUMN").await?;
    let (name, c) = (local.as_str(), f.column.as_str());
    if m.stored(c).is_some() {
        if made_again(&m, job) || crate::write::ran_apart(lake, statement_of(job)).await? {
            return Ok(j!({"table": name, "duplicate": true})); // (sent again: a run of it added the column)
        }
        ensure!(if_not_exists, crate::rules::alter::has_column(name, c));
        return Ok(j!({"table": name, "unchanged": true}));
    }
    let f = Filled { id: crate::log::new_marks(), ..f.clone() };
    if identity.is_none() && !crate::write::holds_rows(lake, name).await? {
        let alter = Ddl::AlterColumn { table: name.to_string(), column: c.to_string(), change: Change::Fill(Box::new(f.clone())) };
        match run(Stmt::Ddl(vec![alter])).await {
            Err(e) if crate::codes::of(&e) == "40001" => crate::write::seen_here(app).await, // (a row came meanwhile: read here, and written again below)
            out => return out,
        }
    }
    let (_, m) = entry_to_rewrite(lake, name, "ADD COLUMN").await?;
    let read_at = lake.visible(); // (the rows copied: those of this commit)
    let mut to = m.clone();
    crate::defaults::column_filled(lake, name, &mut to, &f).await?; // (refused here as an empty table's is: its type, its DEFAULT, its place)
    if let (Some(i), Some(stored)) = (identity, to.stored(c).map(str::to_string)) {
        to.set_identity(&stored, i.clone()); // (its sequence is made with the staged table: `write::table_def`)
    } else {
        crate::defaults::owed(name, &f)?;
    }
    if let Some(held) = held_by_others(lake, name).await? {
        return Err(crate::codes::coded("0A000", format!("{name} {held}, so it isn't made again with a value for {c} in each row: ALTER TABLE {name} ADD COLUMN {c} with its type alone, then UPDATE {name} SET {c} = …, then ALTER COLUMN {c} SET DEFAULT … and SET NOT NULL")));
    }
    replaceable(lake, name).await?; // (a view, a hidden table, one another format keeps: refused before any row is read)
    let (m, to) = (m.logical(), to.logical()); // (as SQL names them)
    let rewrite = Rewrite { read_at, was: definition(name, &m), of: Some(m.itself(name)), anew: false, filled: Some(f.id.clone()), retyped: false, cascade: false };
    let counts = identity.is_some() || f.default.as_deref().is_some_and(crate::seq::calls);
    let copied = Copied { at: read_at, without: Some(c.to_string()), in_order: counts && m.ids, worked: None };
    rewritten(run, app, name, New::Rewrite(rewrite_spec(&to, &to.key, &to.key_name), rewrite), copied, job, armed, by).await
}

/// …its rows put in the staged table by `fill` (none: no rows, as a replace without a query): another engine's files
/// (`iceberg_rest`, a replace through the Iceberg catalog), or the statement's query (`replacing`).
#[allow(clippy::too_many_arguments)] // (a replace's steps, as `replacing` takes them, and how its rows go in)
pub(crate) async fn replacing_with<F, G>(run: &F, lake: &Lake, new: New<'_>, name: &str, job: &str, files: bool, armed: &mut (dyn FnMut(&str) + Send), scope: &crate::rights::Scope, fill: G) -> Result<Value>
where
    F: Fn(Stmt) -> futures::future::BoxFuture<'static, Result<Value>>,
    G: FnOnce(String) -> futures::future::BoxFuture<'static, Option<Result<Value>>>,
{
    if crate::ddl::resolve(lake, name).await?.0.is_some() {
        return Err(crate::codes::coded("0A000", format!("{} {name}: another database's table is replaced from a node of that database", new.said())));
    }
    if lake.cat.get::<TableMeta>(&table_key(name)).await?.is_some_and(|m| m.made_by.as_deref() == Some(job)) {
        return Ok(j!({"table": name, "duplicate": true})); // (a retry: the replace this job sent went through)
    }
    replaceable(lake, name).await?; // (refused before any query runs)
    if let New::Create(c, _) = &new {
        if crate::links::enforced_in(c) {
            return Err(crate::codes::coded("0A000", format!("CREATE OR REPLACE TABLE {name}: a FOREIGN KEY Pondra enforces isn't taken there yet: ALTER TABLE {name} ADD it after, or write NOT ENFORCED")));
        }
        if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
            crate::links::in_no_key(lake, name, &m, "replaced").await?; // (before its query runs; the leader asks again: `replace`)
        }
    }
    let staged = crate::sys::staged(name, job);
    let fills = matches!(&new, New::Create(c, _) if c.query.is_some()); // (a CREATE OR REPLACE … AS: its rows follow under the job)
    let (spec, rewrite) = match new {
        New::Create(c, itself) => (create_spec(c, lake, files, scope).await?, itself),
        New::Rewrite(spec, rewrite) => (spec, Some(rewrite)),
    };
    let spec = made_by_job(spec, job, fills)?;
    let mut out = run(Stmt::Define(staged.clone(), spec)).await.map_err(|e| named(e, &staged, name))?;
    armed(&staged);
    if let Some(inserted) = fill(staged.clone()).await {
        out = match inserted.map_err(|e| named(e, &staged, name)) {
            Ok(v) => v,
            Err(e) => {
                undo_made(run, &staged, job).await; // (nothing replaced: `name` is as it was)
                return Err(e);
            }
        };
    }
    let replace = crate::ddl::Ddl::ReplaceTable { name: name.to_string(), staged: staged.clone(), rewrite };
    if let Err(e) = run(Stmt::Ddl(vec![replace])).await {
        undo_made(run, &staged, job).await;
        return Err(named(e, &staged, name));
    }
    if let Some(t) = out.get_mut("table") {
        *t = Value::from(name); // (the staged table's answer names the table it replaced)
    }
    Ok(out)
}

/// Can `key` be `name`'s key, named `called`, by its rows as of commit `at` (read from `from`, the table's FROM item: the table
/// itself, or the copy's values for a column changed, `retyped`)? No row without a key column's value (23502), and no key given
/// twice (23505)? Asked as Postgres's ADD PRIMARY KEY asks, in its words; read as the node, every row, as a constraint's check
/// is (`constraints::apply`).
async fn keyable(lake: &Lake, name: &str, from: &str, key: &[String], called: &str, at: u64) -> Result<()> {
    let q = quoted;
    let short = name.rsplit('.').next().unwrap_or(name);
    let rows = |sql: String| async move {
        let ctx = crate::constraints::every_row(lake, &sql, at).await?;
        anyhow::Ok(crate::engine::sql(&ctx, &sql).await?.collect().await?)
    };
    let nulls = key.iter().map(|c| format!("{} IS NULL", q(c))).collect::<Vec<_>>();
    let found = rows(format!("SELECT {} FROM {from} WHERE {} LIMIT 1", nulls.join(", "), nulls.join(" OR "))).await?;
    if let Some(b) = found.iter().find(|b| b.num_rows() > 0) {
        let first = (0..key.len()).find(|i| b.column(*i).as_any().downcast_ref::<datafusion::arrow::array::BooleanArray>().is_some_and(|n| n.value(0))).unwrap_or(0);
        let e = crate::codes::coded("23502", format!("column \"{}\" of relation \"{short}\" contains null values", key[first]));
        return Err(crate::codes::About::column(name, &key[first]).on(e));
    }
    let cols = key.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ");
    let found = rows(format!("SELECT {cols} FROM {from} GROUP BY {cols} HAVING count(*) > 1 LIMIT 1")).await?;
    if let Some(b) = found.iter().find(|b| b.num_rows() > 0) {
        let twice = crate::rules::keys::shown(b.columns(), 0);
        return Err(crate::rules::keys::duplicated(name, called, key, twice));
    }
    Ok(())
}

/// The definition of `m` (as SQL names it) made again with `key` as its key, `named` as its statement names it: what `write::table_def`
/// takes, as a CREATE TABLE's spec gives it (`write::spec_planned`), with `_deleted` for a keyed one's deletes. Its columns in SQL's order, each with its type as
/// stored, its NOT NULL, DEFAULT, enum labels and held type; an identity column keeps its sequence, so its numbers go on.
fn rewrite_spec(m: &TableMeta, key: &[String], named: &str) -> String {
    // (its checks that keep or leave out a row, counted from 0 in the table made again: its rows are written into it again;
    // its links likewise, each given a new id (`constraints::link_to`), and the copy (`copy_rows`, How::Load) runs the table's
    // rules again, as it does a DROP ROW check's: the same rows, the same answer; but a DROP ROW link's, whose parents may have gone)
    let fresh = |e: &[crate::rules::Expect]| e.iter().map(|e| crate::rules::Expect { id: String::new(), ..e.clone() }).collect::<Vec<_>>();
    let cols: Vec<&crate::store::Col> = m.star_cols().collect();
    let mut columns: Vec<(&str, &str)> = cols.iter().map(|c| (c.name.as_str(), c.dtype.as_str())).collect();
    if !key.is_empty() {
        columns.push(("_deleted", "Boolean"));
    }
    let identity: std::collections::BTreeMap<&str, &crate::seq::Identity> = cols.iter().filter_map(|c| Some((c.name.as_str(), c.identity.as_ref()?))).collect();
    let defaults: std::collections::BTreeMap<&str, &str> = cols.iter().filter(|c| c.identity.is_none()).filter_map(|c| Some((c.name.as_str(), c.default.as_deref()?))).collect();
    let not_null: Vec<&str> = cols.iter().filter(|c| c.not_null).map(|c| c.name.as_str()).collect();
    let enums: std::collections::BTreeMap<&str, &crate::types::Enum> = cols.iter().filter_map(|c| Some((c.name.as_str(), c.labels.as_ref()?))).collect();
    let sql_types: std::collections::BTreeMap<&str, &str> = cols.iter().filter_map(|c| Some((c.name.as_str(), c.held.as_deref()?))).collect();
    let retention = m.retention_secs.map(|s| format!("{s} seconds"));
    let ttl = m.ttl.as_ref().map(|(c, secs)| format!("{c}:{secs}"));
    j!({"columns": columns, "key": key, "key_name": named, "publish": m.publish, "cluster_by": m.cluster, "partition_by": m.partition, "ttl": ttl, "order_by": m.order, "not_null": not_null, "defaults": defaults,
        "properties": m.properties, "checks": m.checks, "expect": fresh(&m.expect), "retention": retention, "file_format": (!m.file_format.is_empty()).then_some(&m.file_format),
        "identity": identity, "constraints": m.constraints.iter().map(|c| crate::constraints::Constraint { id: String::new(), ..c.clone() }).collect::<Vec<_>>(), "enums": enums, "sql_types": sql_types})
    .to_string()
}

/// Which rows a rewrite copies (`copy_rows`): the table's as of commit `at`, `without` the column it adds, which each row takes
/// its DEFAULT in; `in_order`, as they were written, where that counts them.
struct Copied {
    at: u64,
    without: Option<String>,
    in_order: bool,
    /// A column whose values are given by SQL (an ALTER COLUMN … TYPE's): its name, and the expression that gives it.
    worked: Option<(String, String)>,
}

/// A rewrite's rows (`add_key`, `add_filled`): `from`'s (`copied`), every column, into the staged table `to`, as a load's (a
/// COPY's) go in: a set of about `REWRITE_SET` bytes at a time, each one commit, through `to`'s writer, so a table of any size is
/// streamed, not held. Each set is the run's producer's next (`rewrite:{job}`, `run_of`). Rows of one key replace each other in a
/// keyed table, and `keyable` found none. Its identity columns keep their values, which a load gives as it is. `now()` in a
/// DEFAULT is one instant in every set, the statement's. Returns how many rows.
async fn copy_rows(app: &crate::app::App, from: &str, to: &str, copied: &Copied, job: &str, by: &crate::auth::Principal) -> Result<u64> {
    use futures::StreamExt;
    let lake = &app.lake;
    let now = Some(crate::clock::wall());
    let writer = crate::writer::Writer::open(app, by.clone(), to, crate::rules::How::Load, crate::writer::Ask::Sql(vec![])).await?.copying(now);
    let given: Vec<String> = writer.rules().order.iter().filter(|c| !writer.rules().marker(c) && copied.without.as_ref() != Some(*c)).cloned().collect();
    let order = if copied.in_order { " ORDER BY \"_created_at\", \"_row_id\"" } else { "" }; // (each node gives ids from blocks of its own: the time first)
    let list = given.iter().map(|c| match &copied.worked {
        Some((w, value)) if w == c => format!("{value} AS {}", quoted(c)), // (a column whose values SQL gives: `retyped`)
        _ => quoted(c),
    });
    let sql = format!("SELECT {} FROM {}{order}", list.collect::<Vec<_>>().join(", "), crate::write::sql_name(from));
    let ctx = crate::constraints::every_row(lake, &sql, copied.at).await?;
    if writer.rules().key.is_empty() && !copied.in_order {
        // (its files read one after another: rows that came in order of time stay so in the new files, so a filter skips as many.
        // A keyed table's rows are folded by key on their way to files, and an ORDER BY gives its own order: both read on every core)
        ctx.state_ref().write().config_mut().options_mut().execution.target_partitions = 1;
    }
    let mut stream = crate::engine::sql(&ctx, &sql).await?.execute_stream().await?;
    let schema = stream.schema();
    let (mut set, mut bytes, mut seq, mut rows) = (vec![], 0, 0, 0);
    loop {
        let next = stream.next().await.transpose()?;
        let end = next.is_none();
        if let Some(b) = next.filter(|b| b.num_rows() > 0) {
            bytes += b.get_array_memory_size();
            set.push(b);
        }
        if set.is_empty() && end {
            break;
        }
        if !end && bytes < REWRITE_SET {
            continue;
        }
        let batch = datafusion::arrow::compute::concat_batches(&schema, &std::mem::take(&mut set))?;
        (bytes, seq, rows) = (0, seq + 1, rows + batch.num_rows() as u64);
        let src = crate::log::Src { producer: format!("rewrite:{job}"), seq, prev: None, door: false, for_table: None, by: None, keys: None };
        writer.put(crate::rules::Rows::Named(batch, crate::rules::left_out(writer.rules(), &given)), src).await?.ack.await?;
        if end {
            break;
        }
    }
    if copied.worked.as_ref().is_some_and(|(c, _)| writer.rules().key.contains(c)) {
        // (a keyed table keeps one row of a key: two values given apart that are stored as one, a CHAR(n)'s, would lose a row)
        let kept = crate::constraints::counted(lake, &format!("SELECT count(*) FROM {}", crate::write::sql_name(to)), lake.visible()).await?;
        if kept < rows {
            return Err(crate::codes::coded("23505", format!("could not create unique index \"{to}\": {rows} rows give {kept} keys")));
        }
    }
    Ok(rows)
}

/// How many bytes of rows a rewrite writes in one commit (`copy_rows`): a COPY's set (`pg.rs`) is up to 32 MB of text.
const REWRITE_SET: usize = 16 << 20;

/// An error of a replace's steps (or a transaction's CREATE TABLE … AS's, `txn::made_as`), said of the table the statement named: the staged name (`t$new-…`) becomes `t`, and its code
/// and what it is about (`codes::About`) stay. An error that doesn't name the staged table goes on as it is.
pub(crate) fn named(e: anyhow::Error, staged: &str, name: &str) -> anyhow::Error {
    // (by the names' last parts, so that a key's name, which has no schema, is said of the table too: `t$new-…_pkey`)
    let [staged, name] = [staged, name].map(|n| crate::text::split(n).1);
    let said = |text: &str| text.replace(staged, name);
    let about = crate::codes::about(&e).map(|a| crate::codes::About { table: said(&a.table), constraint: a.constraint.as_deref().map(said), ..a.clone() });
    let text = format!("{e:#}");
    let e = match (text.contains(staged), crate::codes::of(&e)) {
        (false, _) => e,
        (true, "XX000") => anyhow::anyhow!(said(&text)),
        (true, code) => crate::codes::coded(code, said(&text)),
    };
    match about {
        Some(about) => about.on(e),
        None => e,
    }
}

/// CREATE OR REPLACE MATERIALIZED VIEW (`d`, a `Ddl::Replacing` whose `then` is a `CreateMaterialized`), in steps (`Ddl::Staged`): the new
/// view is made under a staged name while `here` stands (`Make`), filled outside the lake's lock (`ddl::staged_filled`), and swapped in
/// in one commit (`Swap`). Each step is sent through `send` (`write::sent_one`). A failed step lets the staged view go (`Drop`). A
/// `Make` that answers no `staged` took today's path (`staged_fits` said no) and its answer is returned as it is. Otherwise the answer
/// is returned with every mention of the staged name said as `here`, the name the statement gave: its `view` and any notice.
pub(crate) async fn view_staged<F, Fut>(app: &crate::app::App, d: Ddl, job: &str, send: F) -> Result<Value>
where
    F: Fn(Ddl) -> Fut,
    Fut: std::future::Future<Output = Result<Value>>,
{
    let Ddl::Replacing { name, .. } = &d else { anyhow::bail!("a staged replace makes a CREATE OR REPLACE MATERIALIZED VIEW") };
    let (name, job) = (name.clone(), job.to_string());
    let step = |what: Step| Ddl::Staged { name: name.clone(), job: job.clone(), step: what };
    let mut made = match send(step(Step::Make(Box::new(d)))).await {
        Ok(made) => made,
        Err(e) => {
            let _ = send(step(Step::Drop)).await; // (harmless when nothing was made; the leader said its error of the view replaced)
            return Err(e);
        }
    };
    // (the staged name is the leader's, as it answered it: this node's mapping of the name may differ from the leader's)
    let Some(staged) = made["staged"].as_str().map(str::to_string) else { return Ok(made) }; // (today's path ran: no staged view)
    let here = crate::sys::next_for(&staged).unwrap_or(&name).to_string();
    if let Err(e) = app.keeping(crate::ddl::staged_filled(&app.lake, &staged)).await {
        let _ = send(step(Step::Drop)).await;
        return Err(named(e, &staged, &here));
    }
    if let Err(e) = send(step(Step::Swap)).await {
        let _ = send(step(Step::Drop)).await; // (`here` is as it was: the swap made nothing)
        return Err(named(e, &staged, &here));
    }
    if let Some(o) = made.as_object_mut() {
        o.remove("staged");
    }
    // (every mention of the staged name said as `here`: the answer's `view`, and a notice. The names are plain text in the JSON)
    Ok(serde_json::from_str(&made.to_string().replace(&staged, &here))?)
}

/// What CREATE OR REPLACE TABLE refuses to replace (the leader, and a node before it runs the statement's query): a view, a
/// table `table_only` leaves alone, a hidden table, or a table that a materialized view or a task keeps rows derived from (drop
/// those first). Stored views read a table by name, so they keep working, as after a rename.
pub(crate) async fn replaceable(lake: &Lake, name: &str) -> Result<()> {
    ensure!(lake.cat.get::<StoredView>(&query_key(name)).await?.is_none(), "{name} is a view: CREATE OR REPLACE VIEW changes a view");
    if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
        if let Some(f) = m.kept_by() {
            return Err(TableMeta::kept_elsewhere(name, f, "its rows are Iceberg's: a key or a replace would change only Pondra's record"));
        }
    }
    table_only(lake, name, "replaced").await?;
    ensure!(!crate::sys::hidden(name), crate::codes::coded("42809", format!("{name} is written by Pondra alone")));
    no_followers(lake, name, "they keep rows derived from what it holds").await
}

/// The lasting id a replacing table carries (`replace`): the old one's, as the same object written anew, so its lineage
/// goes on, as a view's replace keeps it. A table not written since ids has none yet: its id is its marks, what the
/// catalog's write would give it (`Catalog::stamped`), not the new marks the replace makes.
fn carried(old: &TableMeta) -> Option<crate::store::ObjectId> {
    match old.object_id.is_empty() {
        true => old.marks.clone().map(crate::store::ObjectId),
        false => Some(old.object_id.clone()),
    }
}

/// `CREATE OR REPLACE TABLE`'s last step (leader, under the lock): the staged table, filled, takes `name`'s place in one commit.
/// `name`'s entries are set aside as a drop by `by` sets them, so UNDROP brings them back; the kept copy is unpublished, since its
/// published copies are the new table's now. The staged table's entries move under its name with the folder they have (the old
/// one's, `create_table`), so the published copies stay where other engines read them. A format the new table publishes too
/// continues its state: the same log and metadata, as Delta's own CREATE OR REPLACE does (Iceberg's snapshots are let go, as
/// its schema is the old one's: `iceberg::reset`). The other formats' states go in the commit, their objects after it. All of
/// them take the largest `tiered` mark: the log between two marks holds rows of the other table, already in files (as
/// `exchange` does). The new table was made now, so `name AT (…)` before this is refused rather than answered with the staged
/// rows (`past_from`). A staged table is never published: the new table publishes after the commit, and a format it can't
/// publish (or whose round fails) is taken out, so no engine reads the old rows as `name`.
pub(crate) async fn replace(lake: &Lake, name: &str, staged: &str, rewrite: Option<&Rewrite>, by: &str) -> Result<Value> {
    if lake.cat.get::<TableMeta>(&table_key(staged)).await?.is_none() {
        // (a repeat of a replace that committed, or the staged table was let go: the job that made `name` says which)
        let job = lake.cat.get::<TableMeta>(&table_key(name)).await?.and_then(|m| m.made_by);
        ensure!(job.is_some_and(|j| crate::sys::staged(name, &j) == staged), "{name}: its new table is gone (its statement failed or expired): run the statement again");
        return Ok(j!({"table": name, "replaced": true}));
    }
    replaceable(lake, name).await?;
    let (old_deleted, staged_deleted) = (crate::sys::deleted(name), crate::sys::deleted(staged));
    let _held = still(lake, &[name.to_string(), old_deleted.clone(), staged.to_string(), staged_deleted.clone()]).await?;
    let old = lake.cat.get::<TableMeta>(&table_key(name)).await?;
    let old_del = lake.cat.get::<TableMeta>(&table_key(&old_deleted)).await?;
    let new_del = lake.cat.get::<TableMeta>(&table_key(&staged_deleted)).await?;
    let new = lake.cat.get::<TableMeta>(&table_key(staged)).await?.ok_or_else(|| anyhow::anyhow!("no table {staged}"))?;
    links_kept(lake, name, old.as_ref(), &new).await?;
    if let (true, Some(m)) = (rewrite.is_none_or(|r| r.anew), &old) {
        crate::links::in_no_key(lake, name, m, "replaced").await?;
    }
    let mut resting = std::collections::BTreeMap::new(); // (the FOREIGN KEYs that go with it: `Rewrite::cascade`)
    if let Some(r) = rewrite {
        // (after `still`: what was on its way into the table is in, and what comes now waits for this commit)
        let changed = match &old {
            Some(m) => definition(name, m) != r.was.strip_prefix(CASCADES).unwrap_or(&r.was) || r.of.as_ref().is_some_and(|of| *of != m.itself(name)) || written_since(lake, name, m, r.read_at).await?,
            None => true,
        };
        if let (Some(m), false) = (&old, r.anew) {
            resting = crate::links::left_by(lake, name, m, &new).await?;
        }
        // (a FOREIGN KEY made since that rests on a key or a UNIQUE the new table hasn't: 2BP01 once it is run again)
        if changed || !resting.is_empty() && !r.cascade {
            return Err(crate::codes::coded("40001", format!("could not serialize access due to concurrent update of {name}: it changed while {} ran. Run it again, and pause what loads {name} if it is loaded all the time", r.said())));
        }
    }
    // (one whose query reads the table it replaces has its rows, and what loaded them: another starts with no file loaded)
    let loads_since = match (rewrite, &old) {
        (Some(_), Some(m)) => m.loads_since,
        _ => new.loads_since,
    };
    let rewrite = rewrite.filter(|r| !r.anew);
    // (a rewrite's table keeps what its columns mean, as they are now: the old one's comments and tags)
    let abouts: Vec<(String, crate::store::About)> = match (rewrite, &old) {
        (Some(_), Some(m)) => m.logical_ref().star_cols().filter_map(|c| Some((c.name.clone(), (**c.about.as_ref()?).clone()))).collect(),
        _ => vec![],
    };
    // The new table's files are in the folder it was given when the statement started: the old table's, or a free one. A
    // rename or drop of `name` since then would leave them elsewhere: refused, the statement runs again.
    let folder = new.folder(staged).to_string();
    let same_place = match &old {
        Some(m) => folder == m.folder(name),
        None => !crate::ddl::folder_used(lake, &folder).await?.iter().any(|(user, _)| user != staged), // (live or kept)
    };
    ensure!(same_place, "{name} changed while its statement ran: run it again");
    if !new.publish.is_empty() {
        publishes_alone(lake, name, &folder, &[name, staged]).await?;
    }
    let mark = mark([old.as_ref(), old_del.as_ref(), new_del.as_ref(), Some(&new)]);
    let (at, now) = (lake.visible(), crate::log::now_ms());
    let kept = old.as_ref().is_some_and(|m| keeps(name, m, false));
    let (mut puts, shares, aside) = match &old {
        // (a keyed table published since it began to keep its past let versions go unkept (`tier::keeps_past`): set aside
        // unpublished, its past isn't whole, so AT before the replace refuses it)
        // Its lasting id goes on in the replacing table (below), so the copy kept aside gets a new one: an UNDROP of it once
        // the name is free again (the replacement renamed) brings back another object, not a second of the same id.
        Some(m) => set_aside(lake, name, &{ let mut entry = m.clone(); if !m.key.is_empty() && !m.publish.is_empty() { entry.past_from = None; } entry.publish = vec![]; entry.object_id = crate::store::ObjectId(uuid::Uuid::new_v4().simple().to_string()); entry }, kept, false, false, by).await?,
        None => (vec![], vec![], None),
    };
    let stamp = |m: &mut TableMeta| {
        m.tiered = mark;
        m.made = Some((at, now));
        m.loads_since = loads_since;
        m.past_from = (!crate::tier::upsert(m)).then_some((at, now)); // (a keyed one's begins at its first round: `tier::keeps_past`)
        m.in_place_of = aside.clone(); // (its past before `made` is the old one's, while that is kept: `past::table`)
        if let Some(id) = old.as_ref().and_then(carried) {
            m.object_id = id;
        }
        if !abouts.is_empty() {
            m.listed_now(); // (what its columns mean is held in the list alone)
        }
        for (column, about) in &abouts {
            m.set_about(column, about.clone()); // (a rewrite's columns are stored under their names in SQL)
        }
        if let (Some(r), Some(old)) = (rewrite, &old) {
            m.kept_for = old.kept_for.clone(); // (the keys that name the table name it still: a rewrite copies the rows of a table that hasn't changed)
            m.about = old.about.clone(); // (what the table itself means, likewise)
            m.filled = r.filled.clone().or_else(|| old.filled.clone()); // (rows on their way without the column go back: `TableMeta::filled`)
        }
    };
    let (moved, mut gone) = move_entry(lake, staged, name, stamp).await?;
    puts.extend(moved);
    gone.extend([table_key(name), table_key(&old_deleted)]); // (the old's, where the moved ones don't go over them)
    if let (false, Some(m)) = (kept, &old) {
        gone.extend(crate::rules::whole::tables_of(&m.expect)); // (its whole-table rules' totals: set aside, expiry takes them)
    }
    if let (Some(_), Some(m)) = (rewrite, &old) {
        // (a column's comment is kept by its stored name, `objects::comment_key`, and an index names it so: a renamed column's go under
        // its name in SQL, which a rewrite's column is stored under)
        if m.live().any(|(s, n, _)| s != n) {
            puts.extend(crate::index::rewritten(lake, name, m).await?);
        }
        for (stored, sql, _) in m.live().filter(|(s, n, _)| s != n) {
            let from = crate::objects::comment_key("column", &format!("{name}/{stored}"));
            if let Some(text) = lake.cat.get::<String>(&from).await? {
                puts.push((crate::objects::comment_key("column", &format!("{name}/{sql}")), crate::store::json(&text)));
                gone.push(from);
            }
        }
    }
    let dropped: Vec<String> = crate::outside::all().into_iter().map(|v| v.name.to_string()).filter(|f| !new.publish.contains(f)).collect();
    let dropped = crate::outside::Copies::of(lake, name, &folder, &dropped).await?; // (the formats the new table doesn't publish)
    gone.extend(dropped.keys());
    let mut stale: Vec<String> = vec![]; // (the objects a format's reset let go, Iceberg's snapshots: deleted once the new version is written)
    for view in crate::outside::all().into_iter().filter(|v| new.publish.iter().any(|f| f == v.name)) {
        let Some(reset) = view.reset else { continue };
        let key = crate::outside::state_key(name, view);
        if let Some((state, objects)) = reset(lake, name, lake.cat.get_raw(&key).await?.as_deref(), old.as_ref(), &folder)? {
            puts.push((key, state));
            stale.extend(objects);
        }
    }
    let mut had = vec![]; // (the entries that lose a FOREIGN KEY, as they were)
    for (child, keys) in &resting {
        let Some(was) = lake.cat.get::<TableMeta>(&table_key(child)).await?.filter(|_| child != name) else { continue };
        let mut m = was.clone();
        for key in keys {
            crate::constraints::unruled(&mut m, key);
        }
        puts.push((table_key(child), crate::store::json(&m)));
        had.push(was);
    }
    gone.retain(|k| !puts.iter().any(|(p, _)| p == k));
    let swaps = crate::seq::again(lake, &[name], &mut puts, &gone).await?; // (its identity takes the old one's sequence's name)
    crate::seq::commit(lake, puts, &gone, &swaps).await?;
    if let (false, Some(m)) = (kept, &old) {
        crate::seq::drop_owned(lake, m, &swaps).await?; // (after the commit: the new table's identity sequences are its own now)
    }
    // After the commit each step is logged, not returned: the replace has happened.
    for was in &had {
        crate::links::let_off(lake, was).await;
    }
    dropped.delete(lake).await;
    if let Some(m) = &old {
        crate::hot::of(lake).forget(&m.files.iter().map(|f| (f.path.clone(), f.bytes)).chain(m.garbage.iter().cloned()).collect::<Vec<_>>()); // (the old's columns held as its types: the new files share the folder)
    }
    // The formats the new table publishes: their copies go out now. One left as it was (the round failed, or the new table can't be
    // published yet: a keyed table with several generations) still shows the old table's rows as `name`, and is taken out.
    let mut before = vec![];
    for format in &new.publish {
        before.push((format.clone(), state_bytes(lake, name, format).await));
    }
    let round = crate::outside::publish_all(lake).await;
    if let Err(e) = &round {
        eprintln!("publishing {name}, which was replaced: {e:#}"); // (the replace has happened: the next round publishes it)
    }
    let unpublishable = crate::outside::publishable(lake, &new).await.map_or(true, |p| p.is_none());
    for (format, was) in before {
        if (round.is_err() || unpublishable) && state_bytes(lake, name, &format).await == was {
            if let Err(e) = crate::outside::unpublish(lake, name, &format).await {
                eprintln!("replacing {name}: taking its {format} copy out: {e:#}");
            }
        }
    }
    for object in &stale {
        lake.delete(object).await; // (after the round: until its version is written, readers find the old one's)
    }
    Ok(left_shares(j!({"table": name, "replaced": true}), shares))
}

/// Did a commit after `at` write rows into `name` (its entry `m`, every row in its files: `ddl::still`) or take rows out of it:
/// its rows in the log, its replaced rows', or a file commit's files? Tiering and merging files write no segment
/// (`Segment::files`), so they don't count.
///
/// The log lets a segment go a minute after its rows are in files (`tier::expire`), and a big table's copy takes longer. It
/// lets its oldest go first, so while one from `at` or before is there, none after `at` is gone. Where none is, the entries
/// answer, as they do for a snapshot's read (`query::table_read`): rows from before `at` sent to files since count then too,
/// so a long statement may be refused with nothing written meanwhile (run again, it isn't), and never loses a row.
pub(crate) async fn written_since(lake: &Lake, name: &str, m: &TableMeta, at: u64) -> Result<bool> {
    let deleted = crate::sys::deleted(name);
    if lake.segments_after(at).await?.iter().any(|(_, s)| s.rows_of(name) > 0 || s.rows_of(&deleted) > 0 || s.files.contains_key(name)) {
        return Ok(true);
    }
    if !lake.cat.scan_page(&crate::store::seg_key(0), &crate::store::seg_key(at + 1), 1, |_| true).await?.0.is_empty() {
        return Ok(false);
    }
    let since = |m: &TableMeta| m.rows_at > at || m.purged() > at;
    Ok(since(m) || lake.cat.get::<TableMeta>(&table_key(&deleted)).await?.is_some_and(|d| since(&d)))
}

/// A table's published state in `format` as the catalog holds it now (None: none).
async fn state_bytes(lake: &Lake, table: &str, format: &str) -> Option<Vec<u8>> {
    let view = crate::outside::named(format)?;
    lake.cat.get_raw(&crate::outside::state_key(table, view)).await.ok().flatten().map(|b| b.to_vec())
}

/// Staged tables a node left behind (killed between its definition and its replace) are let go once older than
/// `PONDRA_STAGED_SECS` (`sys::stale_staged`), purged as a failed replace's are. `tables` is the table entries the caller
/// has just read (`tier::expire`'s scan, so no second one); the tables let go are taken out of it.
pub async fn drop_stale_staged(lake: &Lake, tables: &mut Vec<(String, TableMeta)>) -> Result<()> {
    let (now, ms) = (crate::log::now_ms(), crate::env::secs("PONDRA_STAGED_SECS").as_millis() as u64);
    let stale: Vec<String> = tables
        .iter()
        .filter(|(key, m)| m.made.is_some_and(|(_, made_ms)| crate::sys::stale_staged(&key[2..], made_ms, now, ms)))
        .map(|(key, _)| key[2..].to_string())
        .collect();
    for name in &stale {
        if crate::sys::staged_view(name) {
            drop_view(lake, name, true, Removal::Together).await?; // (a staged view: its entries and tables, as a replace's drop takes them; a set's follow each other, and all go)
        } else {
            drop_table(lake, name, true, true, None, &[], crate::auth::NODE_USER).await?;
        }
    }
    tables.retain(|(key, _)| !stale.iter().any(|name| name.as_str() == &key[2..]));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A replacing table keeps the old one's lasting id; a table not written since ids, which has marks and no id yet,
    /// gives its marks, the id the catalog's write would have given it.
    #[test]
    fn a_replace_carries_the_old_tables_id_else_its_marks() {
        let mut old = TableMeta::default();
        old.marks = Some("old-marks".into());
        assert_eq!(carried(&old).map(|id| id.0), Some("old-marks".into()), "from before ids: its marks");
        old.object_id = crate::store::ObjectId("its-id".into());
        assert_eq!(carried(&old).map(|id| id.0), Some("its-id".into()), "its own, where it has one");
        assert!(carried(&TableMeta::default()).is_none(), "neither (made before 12-01): the write gives one");
    }

    /// A staged table's error is said of the table the statement named, and so is what it is about (`codes::About`): its key's
    /// name has no schema. One that names no staged table goes on as it is.
    #[test]
    fn a_staged_tables_error_is_about_the_table_it_is_for() {
        use crate::codes::{about, coded, of, About};
        let (staged, key) = ("s.t$new-0a1b2c3d", "t$new-0a1b2c3d_pkey");
        let e = named(About::constraint(staged, key).on(coded("23505", format!("\"{key}\" is given twice"))), staged, "s.t");
        assert_eq!((of(&e), about(&e), format!("{e:#}")), ("23505", Some(&About::constraint("s.t", "t_pkey")), "\"t_pkey\" is given twice".to_string()));
        let e = named(About::column("s.u", "id").on(coded("23502", "no value for id")), staged, "s.t");
        assert_eq!((of(&e), about(&e), format!("{e:#}")), ("23502", Some(&About::column("s.u", "id")), "no value for id".to_string()));
    }
}
