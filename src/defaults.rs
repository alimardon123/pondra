//! `NOT NULL` and `DEFAULT` (round 26). A column a write leaves out takes its default, worked out
//! for each row as the row is written (`now()`, `uuid()`): an INSERT that doesn't name it (or says
//! `DEFAULT`), a JSON row without the key, an Arrow batch or a `COPY` without the column. A NULL
//! in a `NOT NULL` column (a key's columns are) is refused, naming the column, whichever door the
//! write came in by: SQL, append, Kafka, Flight, `COPY`, `UPDATE`, `MERGE`.
use crate::ddl::{Change, Filled};
use crate::constraints::Rule;
use crate::store::{Lake, TableMeta};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::prelude::SessionContext;
use serde_json::{json, Value};

/// The session CHECKs, DEFAULTs and expectations are planned in: every function a query's session has but the lake's
/// (`engine::session`, Postgres's JSON operators among them), so a condition that works in a query works here, and one
/// that doesn't is refused at CREATE, as Postgres refuses it. Built once: `rules::fit::evaluate` and `rules::fit::breaking`
/// run it as it is; `values` and `validate` take a copy (`copy`), so what they register is theirs alone. Each is kept as
/// `text::print` wrote it, and read in the generic dialect like every text Pondra keeps (`set::language_named`).
static BASE: std::sync::LazyLock<SessionContext> = std::sync::LazyLock::new(|| crate::engine::session(datafusion::prelude::SessionConfig::new(), std::sync::Arc::new(Default::default())));

/// The session a node plans a CHECK in (`BASE`), for the write rules' callers (`rules::checked`).
pub fn base() -> &'static SessionContext { &BASE }

/// A session with BASE's functions, for what registers functions of its own (`nextval`): what holds the lake must never
/// go into BASE, which every check shares (invariants 199, 301).
fn copy() -> SessionContext { SessionContext::new_with_state(BASE.state()) }

/// A table's DEFAULTs and CHECKs, checked as its CREATE checks them: a default gives one value of its column's type,
/// and a CHECK is a condition over the table's columns. A lake table's CREATE (`write::create_table`) and a temporary
/// table's (`temp::create`) make the same calls, so both refuse the same definitions.
pub async fn definition(columns: &[(String, String)], defaults: &std::collections::BTreeMap<String, String>, checks: &[(String, String)]) -> Result<()> {
    for (c, expr) in defaults {
        let t = &columns.iter().find(|(n, _)| n == c).with_context(|| format!("column \"{c}\" does not exist"))?.1;
        validate(c, t, expr).await?;
    }
    let empty = RecordBatch::new_empty(crate::answer::schema(columns)?);
    for (n, c) in checks {
        if let Some(e) = crate::rules::not_a_row_rule(c, "check constraint") {
            return Err(e.context(format!("CONSTRAINT {n}"))); // (an aggregate, a window, a subquery: in Postgres's codes)
        }
        crate::rules::fit::breaking(base(), &empty, c).with_context(|| format!("CONSTRAINT {n} CHECK ({c})"))?;
    }
    Ok(())
}

/// A DEFAULT's text parsed and analyzed in BASE (`fit::alone`), once a text: a load asks for each batch, and BASE never
/// changes. Not simplified, so `now()` is each call's own instant (`fit::values_of`).
fn alone(expr: &str) -> Option<datafusion::logical_expr::Expr> {
    type Kept = std::collections::HashMap<String, Option<datafusion::logical_expr::Expr>>;
    static KEPT: std::sync::LazyLock<std::sync::Mutex<Kept>> = std::sync::LazyLock::new(Default::default);
    if let Some(e) = KEPT.lock().unwrap_or_else(|e| e.into_inner()).get(expr) {
        return e.clone();
    }
    let e = crate::rules::fit::alone(&BASE, expr);
    let mut kept = KEPT.lock().unwrap_or_else(|e| e.into_inner());
    if kept.len() >= 1024 {
        kept.clear(); // (a bound: a lake's DEFAULTs are few)
    }
    kept.insert(expr.to_string(), e.clone());
    e
}

/// A node as the write rules' host (`rules::Host`): a CHECK is planned in `BASE`, and a DEFAULT's values in a session of the
/// lake's own, where `nextval` is the lake's sequence.
pub struct Node<'a> {
    lake: &'a crate::store::Lake,
    asked: Option<(&'a crate::store::Lake, &'a str)>, // (the lake a write into another database's table came to, and the name it has that one attached under)
    scope: crate::rights::Scope, // (whom a DEFAULT's `nextval` moves a sequence for: the writer's, `seq::may_move`)
    at: Option<chrono::DateTime<chrono::Utc>>,
    spans: bool,
    copies: bool, // (`copying`)
    had: Option<&'a crate::links::Had>, // (`over`)
}

/// The node's own work's scope (`Principal::node`: whole, asked as an admin's). Kept here once, so `Node::of_node` and the
/// probe of `count_nulls` make it the same way.
fn node_scope() -> crate::rights::Scope { crate::auth::Principal::node().scope }

impl<'a> Node<'a> {
    /// The host of a write on `lake` for whom `scope` is: `now()` in a DEFAULT is the time its values are worked out, and a
    /// DEFAULT's `nextval` moves a sequence for `scope` (`Scope::onto`, `seq::may_move`).
    pub fn new(lake: &'a crate::store::Lake, scope: &crate::rights::Scope) -> Self { Node { lake, asked: None, scope: scope.clone(), at: None, spans: false, copies: false, had: None } }

    /// `new`, for the node's own work (what no request asked for): its DEFAULTs move sequences as the node.
    pub fn of_node(lake: &'a crate::store::Lake) -> Self { Node { lake, asked: None, scope: node_scope(), at: None, spans: false, copies: false, had: None } }

    /// `new`, with `now()` in a DEFAULT `at` (when given): an INSERT … SELECT's query's start, so a left-out column's
    /// `DEFAULT now()` is the `now()` its SELECT gives, as in Postgres, where both are the statement's.
    pub fn at(lake: &'a crate::store::Lake, scope: &crate::rights::Scope, at: Option<chrono::DateTime<chrono::Utc>>) -> Self { Node { at, ..Node::new(lake, scope) } }

    /// `new`'s, for a table of a database attached to `here` as `db`, by a write that came to `here`: its DEFAULTs' numbers are that
    /// database's, asked for by their sequences' names on `here`, whose grants and session the writer has (`seq::in_database`).
    pub fn of_database(self, here: &'a crate::store::Lake, db: &'a str) -> Self { Node { asked: Some((here, db)), ..self } }

    /// `at`'s, for a bulk write's batches: `rules::Host::spans`.
    pub fn spanning(self) -> Self { Node { spans: true, ..self } }

    /// `at`'s, for rows copied from the table their own is made of (`replace::copy_rows`), when `copies`: a FOREIGN KEY that leaves a
    /// row out (ON VIOLATION DROP ROW) did so as each was written, so one there stays though its parent has gone since.
    pub fn copying(self, copies: bool) -> Self { Node { copies, ..self } }

    /// `new`'s, for a change's new rows, over the old ones they replace: `rules::Host::left`.
    pub(crate) fn over(self, had: Option<&'a crate::links::Had>) -> Self { Node { had, ..self } }
}

impl crate::rules::Host for Node<'_> {
    fn base(&self) -> &SessionContext { &BASE }

    fn spans(&self) -> bool { self.spans }

    fn waits(&self, name: &str, link: &crate::rules::Link) -> bool {
        self.copies && link.rule.on == crate::rules::OnViolation::Drop
            || link.enforced && (crate::txn::waits(&crate::links::mark(name, &link.rule.id), link.held.defer) || crate::txn::switched_off(name))
    }

    fn left(&self, link: &crate::rules::Link, rows: &datafusion::arrow::record_batch::RecordBatch) -> Result<Option<datafusion::arrow::array::BooleanArray>> {
        self.had.map_or(Ok(None), |had| had.left(&link.columns, rows))
    }

    // (the smaller: the snapshot is the session's lake's, `lake` may be another database's)
    fn reads_at(&self) -> u64 { let now = self.lake.visible(); crate::txn::snapshot().map_or(now, |s| s.min(now)) }

    /// A node behind its leader waits for what the leader has, and says whether it reads a later commit than `seen` now: a
    /// transaction's snapshot, or a leader's own catalog, has nothing to wait for.
    async fn caught_up(&self, seen: u64) -> Result<bool> {
        if crate::txn::snapshot().is_some() || self.lake.cat.is_writer() {
            return Ok(false);
        }
        match self.lake.to.get() {
            Some(crate::log::To::Leader(leader, ..)) => crate::write::holds_leaders(self.lake, leader).await,
            _ => self.lake.refresh().await?, // (another database's: its bucket read now)
        }
        Ok(self.lake.visible() > seen)
    }

    async fn values(&self, expr: &str, n: usize, t: &datafusion::arrow::datatypes::DataType) -> Result<ArrayRef> {
        let calls = crate::seq::calls(expr);
        // (most DEFAULTs run alone, without a query: `fit::values_of`)
        if !calls {
            if let Some(values) = alone(expr).map(|e| crate::rules::fit::values_of(&BASE, e, n, self.at)).transpose()?.flatten() {
                return crate::rules::fit::of_type(values, n, t);
            }
        }
        let ctx = copy();
        let mut expr = std::borrow::Cow::Borrowed(expr);
        if calls {
            self.scope.onto(&ctx); // (whom its `nextval` moves for: `seq::register` hands the session's scope to its functions, `Asking`)
            let lake = match self.asked {
                Some((here, db)) => {
                    expr = std::borrow::Cow::Owned(crate::seq::in_database(db, &expr)?);
                    here
                }
                None => self.lake,
            };
            crate::seq::register(&ctx, lake.arc()); // (an identity's `nextval('t_id_seq')`)
        }
        let batches = ctx.sql(&format!("SELECT {expr} AS v FROM range({n})")).await?.collect().await?;
        let rows: Vec<ArrayRef> = batches.iter().map(|b| b.column(0).clone()).collect();
        crate::rules::fit::strict(&datafusion::arrow::compute::concat(&rows.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?, t)
    }

    /// Which rows of `values` (its columns named as `keys`, the parent's names) a live row of `parent` holds: a FOREIGN KEY's
    /// probe, one query as this node. A REPEATABLE READ transaction reads at its snapshot, and `query::session_for` lays its
    /// own rows over the table, so a parent it inserted earlier is held.
    async fn held(&self, parent: &str, keys: &[String], values: datafusion::arrow::record_batch::RecordBatch) -> Result<datafusion::arrow::array::BooleanArray> {
        // (a parent that is gone (a child undropped after it went: `ddl::undrop`), or has no such column (dropped or renamed, before 2d), holds nothing: every value is an orphan)
        // (as this session's transaction has it: one it made, altered or renamed is held by its own entry, one it dropped by none)
        let there = match crate::txn::own_in(self.lake, parent) {
            Some(own) => own,
            None => self.lake.cat.meta(&crate::store::table_key(parent)).await?,
        };
        let there = there.filter(|m| keys.iter().all(|k| m.logical_columns().iter().any(|(n, _)| n == k)));
        let Some(m) = there else { return Ok(datafusion::arrow::array::BooleanArray::from(vec![false; values.num_rows()])) };
        match crate::txn::snapshot() {
            Some(at) => crate::constraints::held_of(self.lake, parent, &values, keys, at, false).await, // (its own rows laid over the table's)
            None => crate::constraints::held_now(self.lake, parent, &m, &values, keys, false).await,
        }
    }
}

/// A default's expression checked when the table is made: it gives one value of the column's type.
pub async fn validate(column: &str, sql_type: &str, expr: &str) -> Result<()> {
    if let Some(e) = crate::rules::who_asks(&format!("{column} DEFAULT {expr}: a default"), expr) {
        return Err(e);
    }
    let ctx = copy();
    let one = |_: &[datafusion::logical_expr::ColumnarValue]| Ok(datafusion::logical_expr::ColumnarValue::Scalar(datafusion::common::ScalarValue::Int64(Some(1))));
    let int = datafusion::arrow::datatypes::DataType::Int64;
    ctx.register_udf(datafusion::prelude::create_udf("nextval", vec![datafusion::arrow::datatypes::DataType::Utf8], int, datafusion::logical_expr::Volatility::Volatile, std::sync::Arc::new(one))); // (its type: the sequence itself is looked for by `seq::named_exist`)
    let got = ctx.sql(&format!("SELECT {expr} AS v")).await;
    let batches = match got {
        Ok(df) => df.collect().await,
        Err(e) => Err(e),
    };
    match batches {
        Ok(b) if b.iter().map(|b| b.num_rows()).sum::<usize>() == 1 => {
            crate::query::strict(b[0].column(0), &crate::answer::dtype(sql_type)?).map(|_| ()).map_err(|e| anyhow::anyhow!("{column} DEFAULT {expr}: {}", crate::codes::words(&anyhow::Error::from(e))))
        }
        Ok(_) => bail!("{column} DEFAULT {expr}: a default is one value, not a query's rows (DEFAULT 0, DEFAULT now(), DEFAULT nextval('s'))"),
        Err(e) => bail!("{column} DEFAULT {expr}: {e} (a default is an expression of constants and built-in functions, such as now() or uuid())"),
    }
}

pub use crate::rules::alter::is_null; // (`DEFAULT NULL` is no default: the core reads it for every form)

/// `ALTER TABLE t ALTER COLUMN c SET DEFAULT e | DROP DEFAULT | SET NOT NULL | DROP NOT NULL`
/// (leader, under the lake's lock), with Postgres's meanings: a default is worked out for the rows
/// written from now on, not for the rows there; SET NOT NULL is refused while a row there is NULL.
/// Neither changes a name or a type, so a view that reads the table doesn't stop them.
pub async fn alter(lake: &Lake, table: &str, column: &str, change: Change) -> Result<Value> {
    if let Change::Fill(f) = &change {
        return fill(lake, table, f).await;
    }
    let key = crate::store::table_key(table);
    let mut m: TableMeta = lake.cat.get(&key).await?.with_context(|| format!("no table {table}"))?;
    if let Change::NotNull(true) = change {
        let stored = column_of(table, &m, column)?;
        return set_not_null(lake, table, column, &stored, m).await;
    }
    if let Change::Identity { always, declared, sequence } = change {
        let identity = crate::seq::Identity { always, declared, ..Default::default() };
        return numbered(lake, table, column, m, identity, sequence).await;
    }
    let with = changed(lake, table, &mut m, column, change).await?;
    lake.cat.commit(std::iter::once((key, crate::store::json(&m))).chain(with).collect(), &[]).await?;
    Ok(json!({"table": table, "column": column}))
}

/// `ADD COLUMN` with a value for the rows there (`f`), of a table that has none (leader, under the lake's lock): its entry alone
/// changes, in one commit. 40001 where it has some: the node that asked makes the table again (`replace::add_filled`).
async fn fill(lake: &Lake, table: &str, f: &Filled) -> Result<Value> {
    let _held = unwritten(lake, table, f.read).await?;
    let key = crate::store::table_key(table);
    let mut m: TableMeta = lake.cat.get(&key).await?.with_context(|| format!("no table {table}"))?; // (read once its appends are held)
    let (puts, readers) = column_filled(lake, table, &mut m, f).await?;
    lake.cat.commit(std::iter::once((key, crate::store::json(&m))).chain(puts).collect(), &[]).await?;
    crate::write::published(lake, &m, &readers).await?;
    Ok(json!({"table": table, "publish": m.publish}))
}

/// Table `table`'s appends held (`ddl::still`), and no row in it as they are, or with `read` none written since that commit, whose
/// rows a transaction gave the value itself (40001 otherwise): what an ADD COLUMN that owes the rows there a value needs to change
/// the entry alone, at once (`fill`) and at a transaction's COMMIT (`txn::write_changes`). A row that comes meanwhile waits for the
/// commit, and then goes back to be shaped with the column (`TableMeta::filled`).
pub(crate) async fn unwritten(lake: &Lake, table: &str, read: Option<u64>) -> Result<crate::log::Hold> {
    let held = crate::ddl::still(lake, &[table.to_string(), crate::sys::deleted(table)]).await?;
    let came = match (read, lake.cat.get::<TableMeta>(&crate::store::table_key(table)).await?) {
        (Some(at), Some(m)) => crate::replace::written_since(lake, table, &m, at).await?,
        _ => crate::write::holds_rows(lake, table).await?,
    };
    if came {
        return Err(crate::codes::coded("40001", format!("could not serialize the ALTER TABLE {table}: rows came into it while it ran. Run it again")));
    }
    Ok(held)
}

/// `ADD COLUMN` with a value for the rows there (`f`) made to table `table`'s entry `m`, and written by the caller, who sees to
/// the rows (`Filled`): the column as `write::column_added` adds one, with its DEFAULT and its NOT NULL. Gives what that one
/// gives: the puts that go with it, and what reads the table by position.
pub(crate) async fn column_filled(lake: &Lake, table: &str, m: &mut TableMeta, f: &Filled) -> Result<(Vec<(String, Vec<u8>)>, Vec<String>)> {
    let (mut puts, readers) = crate::write::column_added(lake, table, m, &f.column, &f.sql_type, f.place.as_ref()).await?;
    if f.default.is_some() {
        puts.extend(changed(lake, table, m, &f.column, Change::Default(f.default.clone())).await?);
    }
    let stored = column_of(table, m, &f.column)?;
    m.set_not_null(&stored, f.not_null);
    m.filled = Some(f.id.clone());
    Ok((puts, readers))
}

/// Refused (23502): an ADD COLUMN that is NOT NULL with no DEFAULT (`f`), of table `table`, whose rows would have no value for it.
pub(crate) fn owed(table: &str, f: &Filled) -> Result<()> {
    if !f.not_null || f.default.is_some() {
        return Ok(());
    }
    let e = crate::codes::coded("23502", format!("column \"{}\" of relation \"{}\" contains null values", f.column, crate::text::split(table).1));
    Err(crate::codes::About::column(table, &f.column).on(e))
}

/// The stored name of table `table`'s `column` (entry `m`), whose DEFAULT or NOT NULL changes: not an identity column's.
pub(crate) fn column_of(table: &str, m: &TableMeta, column: &str) -> Result<String> {
    let stored = m.stored(column).map(str::to_string).with_context(|| format!("column \"{column}\" of relation \"{table}\" does not exist"))?;
    ensure!(!m.col(&stored).is_some_and(|c| c.identity.is_some()), "{column} is an identity column: its values come from its sequence, not a DEFAULT or NULL");
    Ok(stored)
}

/// `alter`'s SET DEFAULT, DROP DEFAULT or DROP NOT NULL, made to table `table`'s entry `m` and written by the caller: `alter`
/// at once, or a transaction's commit (step 10, T3: `txn::kept_ddl` keeps it, the leader makes it again in `write_changes`).
/// Returns what goes in that commit with it: a DROP NOT NULL's views that sum what may now be NULL (`views::sums_nullable`).
pub async fn changed(lake: &Lake, table: &str, m: &mut TableMeta, column: &str, change: Change) -> Result<Vec<(String, Vec<u8>)>> {
    let stored = column_of(table, m, column)?;
    match change {
        Change::Default(None) => {
            m.set_default(&stored, None); // (none there is no error)
        }
        Change::Default(Some(expr)) => {
            let sql_type = m.col(&stored).map(|c| c.dtype.clone()).unwrap_or_default();
            validate(column, &sql_type, &expr).await?;
            crate::seq::named_exist(lake, &expr, false).await?; // (DEFAULT nextval('s'): s is there)
            m.set_default(&stored, Some(expr));
        }
        Change::NotNull(false) => {
            ensure!(!m.key.contains(&stored), "{column} is {table}'s key: a key is never NULL");
            m.set_not_null(&stored, false);
            return crate::views::sums_nullable(lake, table).await;
        }
        Change::NotNull(true) => crate::constraints::ruled(table, m, &crate::constraints::Rule::NotNull(column.to_string()))?,
        _ => unreachable!("alter_column sends only defaults and NOT NULL here (ddl.rs), and Identity and Fill to their own arms"),
    }
    Ok(vec![])
}

/// ADD GENERATED … AS IDENTITY (how pg_dump makes a column an identity), of a column Postgres takes it of: a whole number, NOT
/// NULL already, and with no DEFAULT. Its sequence is made as a CREATE TABLE's is (`seq::owned`), under the name given, if one
/// is, and counts from its own start, whatever the rows there hold (a dump's `setval` follows).
async fn numbered(lake: &Lake, table: &str, column: &str, mut m: TableMeta, mut identity: crate::seq::Identity, sequence: Option<String>) -> Result<Value> {
    let (stored, as_type) = numberable(table, column, &m)?;
    let options = [vec![crate::seq::Opt::As(as_type.into())], identity.declared.clone()].concat();
    identity.sequence = crate::seq::owned(lake, table, &stored, sequence.as_deref(), options).await?;
    let counts = identity.sequence.clone();
    m.set_identity(&stored, identity);
    lake.cat.commit(vec![(crate::store::table_key(table), crate::store::json(&m))], &[]).await?;
    Ok(json!({"table": table, "column": column, "sequence": counts}))
}

/// The stored name of table `table`'s `column` (entry `m`), which an ALTER makes an identity, and the type its sequence counts in; or why
/// it can't be one.
pub(crate) fn numberable(table: &str, column: &str, m: &TableMeta) -> Result<(String, &'static str)> {
    use crate::codes::coded;
    let stored = m.stored(column).map(str::to_string).with_context(|| format!("column \"{column}\" of relation \"{table}\" does not exist"))?;
    let refused = |why: &str| Err(coded("55000", format!("column \"{column}\" of relation \"{table}\" {why}")));
    let c = m.col(&stored).cloned().unwrap_or_default();
    match () {
        _ if c.identity.is_some() => return refused("is already an identity column"),
        _ if c.default.is_some() => return refused("already has a default value"),
        _ if !c.not_null && !m.key.contains(&stored) => return refused("must be declared NOT NULL before identity can be added"),
        _ => {}
    }
    let as_type = match c.dtype.as_str() {
        "Int16" => "smallint",
        "Int32" => "integer",
        "Int64" => "bigint",
        _ => return Err(coded("22023", "identity column type must be smallint, integer, or bigint")),
    };
    Ok((stored, as_type))
}

/// SET NOT NULL (`constraints::held_from_now`): refused with a NULL among the rows there.
async fn set_not_null(lake: &Lake, table: &str, column: &str, stored: &str, mut m: TableMeta) -> Result<Value> {
    let before = m.clone();
    let rule = Rule::NotNull(column.to_string()); // (every row, as the node's own reads them: `constraints::broken`)
    crate::constraints::ruled(table, &mut m, &rule)?;
    let was = stored.to_string();
    match crate::constraints::held_rule(lake, table, (&before, &m), move |m| m.set_not_null(&was, false), &rule).await? {
        None => Ok(json!({"table": table, "column": column, "not_null": true})),
        Some(refused) => Err(refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::sql::sqlparser::{ast, dialect::GenericDialect, parser::Parser};

    fn expr(sql: &str) -> ast::Expr { Parser::new(&GenericDialect {}).try_with_sql(sql).unwrap().parse_expr().unwrap() }

    fn column(def: &str) -> ast::ColumnDef {
        match &Parser::parse_sql(&GenericDialect {}, &format!("CREATE TABLE t ({def})")).unwrap()[0] {
            ast::Statement::CreateTable(c) => c.columns[0].clone(),
            _ => unreachable!("a CREATE TABLE"),
        }
    }

    /// A FOREIGN KEY whose parent is gone, or has no such column, holds nothing: each of its values is an orphan (R1).
    #[tokio::test]
    async fn a_missing_parent_holds_nothing() -> Result<()> {
        use crate::rules::Host;
        let dir = std::env::temp_dir().join(format!("pondra-held-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let mut other = TableMeta::with_columns(vec![("code".into(), "Utf8".into())]);
        other.key = vec!["code".into()];
        lake.cat.commit(vec![(crate::store::table_key("other"), crate::store::json(&other))], &[]).await?;
        let values = RecordBatch::try_from_iter([("id", std::sync::Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)])?;
        let node = Node::of_node(&lake);
        let all_false = |held: datafusion::arrow::array::BooleanArray| held.len() == 3 && (0..held.len()).all(|i| !held.value(i));
        assert!(all_false(node.held("gone", &["id".to_string()], values.clone()).await?), "a parent that isn't there");
        assert!(all_false(node.held("other", &["id".to_string()], values.clone()).await?), "a parent with no such column");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// The node's own DEFAULTs move sequences as the node: a whole admin's scope, asked as one (`Node::of_node`), where a
    /// writer's `Node::new` carries the writer's.
    #[tokio::test]
    async fn the_nodes_defaults_are_whole() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-node-{}", uuid::Uuid::new_v4()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let node = Node::of_node(&lake);
        assert!(node.scope.whole() && node.scope.writer() && node.scope.asker().is_some(), "the node's own: whole, and as a writer");
        let read = Node::new(&lake, &crate::auth::Principal::token(crate::auth::Role::Read).scope);
        assert!(!read.scope.writer(), "a writer's DEFAULT carries the writer's scope, not the node's");
        lake.cat.close().await?;
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[test]
    fn null_defaults() {
        // (Postgres's NULL spellings: no default at all, so ADD COLUMN owes the rows nothing)
        for e in ["NULL", "NULL::text", "CAST(NULL AS varchar(200))", "(NULL)"] {
            assert!(is_null(&expr(e)), "{e}");
        }
        for e in ["'z'", "0", "NULL + 1", "now()"] {
            assert!(!is_null(&expr(e)), "{e}");
        }
        assert!(!crate::rules::alter::fills_existing(&column("c varchar(200) DEFAULT NULL")));
        assert!(!crate::rules::alter::fills_existing(&column("c INT DEFAULT CAST(NULL AS INT)")));
        assert!(crate::rules::alter::fills_existing(&column("c INT DEFAULT 0")));
        assert!(crate::rules::alter::fills_existing(&column("c INT NOT NULL")));
        assert!(crate::rules::alter::fills_existing(&column("c INT NOT NULL DEFAULT NULL")));
    }

    /// A DEFAULT's values worked out alone (`fit::values_of`) are what `SELECT expr FROM range(n)` answers, in its types:
    /// the same values for a fixed one, a value of each row's own for `uuid()` and `random()`, one instant for `now()`; and
    /// what doesn't plan alone (a subquery, `nextval`) is left to that query.
    #[tokio::test]
    async fn a_defaults_values_alone_are_its_querys() {
        use datafusion::arrow::array::AsArray;
        let worked = |e: &str| alone(e).and_then(|x| crate::rules::fit::values_of(base(), x, 3, None).unwrap().map(|v| v.into_array(3).unwrap()));
        let queried = |e: String| async move {
            let b = copy().sql(&format!("SELECT {e} AS v FROM range(3)")).await.unwrap().collect().await.unwrap();
            datafusion::arrow::compute::concat(&b.iter().map(|b| b.column(0).as_ref()).collect::<Vec<_>>()).unwrap()
        };
        for e in ["0", "1.5", "'none'", "'a' || 'b'", "2 * 3 + 1", "CAST(2.5 AS INT)", "7 / 2", "'2026-01-01'::date", "'{\"a\": 1}'", "ARRAY[1, 2]", "NULL", "true", "lower('AB')", "'10.0.0.1'::inet"] {
            let (a, q) = (worked(e).unwrap_or_else(|| panic!("{e} plans alone")), queried(e.to_string()).await);
            assert_eq!((a.data_type(), &a), (q.data_type(), &q), "{e}");
        }
        for e in ["uuid()", "random()", "gen_random_uuid()"] {
            let a = worked(e).unwrap_or_else(|| panic!("{e} plans alone"));
            let shown = datafusion::arrow::util::display::ArrayFormatter::try_new(a.as_ref(), &Default::default()).unwrap();
            let seen: std::collections::HashSet<String> = (0..3).map(|i| shown.value(i).to_string()).collect();
            assert_eq!(seen.len(), 3, "{e}: a value of each row's own");
        }
        let now = worked("now()").expect("now() plans alone");
        let now = now.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>();
        assert!(now.null_count() == 0 && now.value(0) == now.value(2), "now(): one instant");
        assert_eq!(now.data_type(), queried("now()".into()).await.data_type());
        for e in ["(SELECT 1)", "nextval('s')"] {
            assert!(worked(e).is_none(), "{e}: left to a query");
        }
    }

    #[test]
    fn the_shared_base_plans_postgres_json_operators() {
        // (CHECK, DEFAULT and expectations are planned in BASE: its `->>` comes from the JSON functions, as a session's does)
        let doc: ArrayRef = std::sync::Arc::new(datafusion::arrow::array::StringArray::from(vec!["{\"a\": 1}"]));
        let rows = RecordBatch::try_from_iter(vec![("doc", doc)]).unwrap();
        assert!(crate::rules::fit::evaluate(base(), &rows, "doc ->> 'a'").unwrap().is_some());
    }
}
