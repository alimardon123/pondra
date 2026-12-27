//! `INSERT`, `UPDATE` and `DELETE … RETURNING …`, as Postgres answers them: the rows the write wrote (an INSERT's and an
//! UPDATE's new rows, a DELETE's old ones), as its RETURNING list asks, at every door that answers rows (Postgres, HTTP,
//! MCP, Flight SQL). ORMs write this way to learn a new row's key: Django, Rails, Prisma and SQLAlchemy all send
//! `INSERT … RETURNING id`.
//!
//! The rows are the ones the write worked out, answered from before it lands (`wrote`), never read back after it: other writes
//! may have changed the table by then, and an item that fails on a row (`RETURNING CAST(s AS INT)`) refuses the write whole,
//! as Postgres refuses it. Each path that works its rows out on this node hands them over: an INSERT through the log
//! (`write::run_listed`), a keyed table's write on its own (`txn::autocommit`), a statement in a transaction
//! (`txn::statement`) and a temporary table's write (`temp::statement`). A change the leader would work out (an append
//! table's UPDATE or DELETE, a MERGE or ON CONFLICT that isn't a one-row upsert of one key, a table with a UNIQUE:
//! `write::changes`) runs as a transaction of its own instead (`txn::alone`), so its rows are worked out here, where they
//! can be returned, and still land in one commit. A job sent again writes nothing, and its first answer's rows aren't kept,
//! so it is refused by name (55000) rather than answered with no rows.

use crate::app::App;
use crate::write::Stmt;
use anyhow::{bail, Context, Result};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast::{self, Expr, SelectItem, Statement};
use serde_json::Value;
use std::future::Future;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

/// The name the written rows go by in a query over them (`answer`).
const ROWS: &str = "__returning";

/// Postgres's column of a row's last locker: 0 in a row an INSERT adds, and no 0 in one its ON CONFLICT DO UPDATE changes, so
/// `RETURNING (xmax = 0) AS inserted` tells an upsert's two outcomes apart. RETURNING alone has it here.
const XMAX: &str = "xmax";

/// A write with RETURNING, taken apart.
pub struct Returning {
    /// The write without its RETURNING.
    pub write: String,
    items: Vec<SelectItem>,
    /// What its items may call the table: its name's last parts as written (`t`, `public.t`), and its alias.
    names: Vec<Vec<String>>,
    kind: Kind,
    /// Does it read a table beside its own, an UPDATE's FROM or a DELETE's USING?
    joined: bool,
    /// The columns an INSERT's ON CONFLICT names.
    conflict: Vec<String>,
}

#[derive(Clone, Copy)]
enum Kind {
    Insert,
    Update,
    Delete,
}

/// A RETURNING whose write is being run: what it asks of the written rows, and its answer once they are known (`wrote`).
struct Waiting {
    app: App,
    items: Vec<SelectItem>,
    shown: SchemaRef,
    scope: crate::rights::Scope,
    kind: Kind,
    /// Where the items ask for `xmax`: the columns that tell a row, by which one written is found among those it replaced.
    key: Option<Vec<String>>,
    answer: Mutex<Option<RecordBatch>>,
}

tokio::task_local! {
    /// The RETURNING that waits for the rows of the write being run.
    static WAITING: Arc<Waiting>;
    /// What the client of a prepared write was told its RETURNING answers (`promised`).
    static PROMISED: Promise;
}

/// Are the columns a RETURNING would answer those its client was told?
pub type Promise = Arc<dyn Fn(&Schema) -> bool + Send + Sync>;

/// Runs `go`, a prepared write whose client was told its RETURNING's columns: one that would answer others now (its table
/// altered since) is refused before it writes anything.
pub fn promised<F: Future>(told: Promise, go: F) -> impl Future<Output = F::Output> { PROMISED.scope(told, go) }

/// What the client of the prepared write being run was told, if it was (`with_writes::run` asks it of a whole WITH).
pub fn promise() -> Option<Promise> { PROMISED.try_with(Clone::clone).ok() }

/// The refusal of a prepared statement whose columns changed since its client was told them, in Postgres's words.
pub fn changed() -> anyhow::Error { crate::codes::coded("0A000", "cached plan must not change result type") }

/// Does a RETURNING wait for the rows of the write being run? (An INSERT then goes through the log: `write::run_listed`.)
pub fn asked() -> bool { WAITING.try_with(|_| ()).is_ok() }

/// The rows a write worked out here, answered as its RETURNING asks, if one waits: those it replaces (`old`) and adds (`new`).
/// Every path that writes rows it worked out on this node calls it before they land, so an item that fails on one of them
/// refuses the write; a statement worked out again answers its last rows.
pub async fn wrote(old: &[RecordBatch], new: &[RecordBatch]) -> Result<()> {
    let Ok(w) = WAITING.try_with(Arc::clone) else { return Ok(()) };
    let rows = match w.kind {
        Kind::Delete => old,
        Kind::Insert | Kind::Update => new,
    };
    let whole = |rows: &[RecordBatch]| -> Result<RecordBatch> {
        let rows = rows.iter().map(|b| crate::query::conform(b, &w.shown)).collect::<Result<Vec<_>>>()?;
        Ok(concat_batches(&w.shown, &rows)?)
    };
    let mut rows = whole(rows)?;
    if let Some(key) = &w.key {
        let replaced = matches!(w.kind, Kind::Insert).then(|| whole(old)).transpose()?.filter(|r| r.num_rows() > 0);
        rows = with_xmax(rows, replaced, key)?;
    }
    let answered = Box::pin(answer(&w.app, &w.items, rows, &w.scope)).await?;
    *w.answer.lock().unwrap() = Some(answered);
    Ok(())
}

/// `rows` with an `xmax`: 1 in one whose `key` is a row's of `replaced`, else 0.
fn with_xmax(rows: RecordBatch, replaced: Option<RecordBatch>, key: &[String]) -> Result<RecordBatch> {
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::row::{RowConverter, SortField};
    let xmax = match replaced {
        None => Int64Array::from(vec![0; rows.num_rows()]),
        Some(_) if key.is_empty() => return Err(crate::codes::coded("0A000", "RETURNING xmax of a table with no PRIMARY KEY: write the UNIQUE columns in ON CONFLICT (…)")),
        Some(old) => {
            let changed = old.num_rows();
            let columns = |b: &RecordBatch| key.iter().map(|k| Ok(b.column(b.schema().index_of(k)?).clone())).collect::<Result<Vec<ArrayRef>>>();
            let (new, old) = (columns(&rows)?, columns(&old)?);
            let by = RowConverter::new(new.iter().map(|c| SortField::new(c.data_type().clone())).collect())?;
            let (new, old) = (by.convert_columns(&new)?, by.convert_columns(&old)?);
            let old: std::collections::HashSet<_> = old.iter().collect();
            let xmax: Int64Array = new.iter().map(|r| Some(i64::from(old.contains(&r)))).collect();
            // (a change that moved its own key: which of the rows it was isn't told by the key)
            if xmax.values().iter().sum::<i64>() != changed as i64 {
                return Err(crate::codes::coded("0A000", format!("RETURNING xmax of a change of {}: use DO UPDATE without setting it", key.join(", "))));
            }
            xmax
        }
    };
    let schema = with_field(&rows.schema());
    Ok(RecordBatch::try_new(schema, rows.columns().iter().cloned().chain([Arc::new(xmax) as ArrayRef]).collect())?)
}

/// `shown` with an `xmax` after its columns.
fn with_field(shown: &Schema) -> SchemaRef {
    let xmax = Arc::new(Field::new(XMAX, DataType::Int64, false));
    Arc::new(Schema::new(shown.fields().iter().cloned().chain([xmax]).collect::<Vec<_>>()))
}

/// `sql` as a write with RETURNING, if it is one.
pub fn of(sql: &str) -> Option<Returning> {
    if !sql.as_bytes().windows(9).any(|w| w.eq_ignore_ascii_case(b"returning")) {
        return None; // (nearly every statement: not parsed here)
    }
    let mut statement = crate::pg_types::one(sql)?; // (read as the port's traces read it: Postgres's JSON operators too)
    let alias = |a: &Option<ast::TableAlias>| a.as_ref().map(|a| vec![crate::text::ident(&a.name)]);
    let joined = matches!(&statement, Statement::Update(ast::Update { from: Some(_), .. }) | Statement::Delete(ast::Delete { using: Some(_), .. }));
    let mut conflict = vec![];
    let (kind, items, name, alias) = match &mut statement {
        Statement::Insert(i) => {
            if let Some(ast::OnInsert::OnConflict(ast::OnConflict { conflict_target: Some(ast::ConflictTarget::Columns(c)), .. })) = &i.on {
                conflict = c.iter().map(crate::text::ident).collect();
            }
            let ast::TableObject::TableName(n) = &i.table else { return None };
            let alias = i.table_alias.as_ref().map(|a| vec![crate::text::ident(&a.alias)]);
            (Kind::Insert, i.returning.take()?, n.clone(), alias)
        }
        Statement::Update(u) => {
            let ast::TableFactor::Table { name, alias: a, .. } = &u.table.relation else { return None };
            (Kind::Update, u.returning.take()?, name.clone(), alias(a))
        }
        Statement::Delete(d) => {
            let (ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t)) = &d.from;
            let ast::TableFactor::Table { name, alias: a, .. } = &t.first()?.relation else { return None };
            (Kind::Delete, d.returning.take()?, name.clone(), alias(a))
        }
        _ => return None,
    };
    let parts: Vec<String> = crate::text::object(&name).split('.').map(String::from).collect();
    let mut names: Vec<Vec<String>> = (0..parts.len()).map(|i| parts[i..].to_vec()).collect();
    names.extend(alias);
    Some(Returning { write: crate::text::sql(&statement), items, names, kind, joined, conflict })
}

impl Returning {
    /// The command's words, which Postgres's command tag starts with (`INSERT 0 3` is `prefix` of INSERT, then the count).
    pub fn kind(&self) -> crate::answer::Kind {
        crate::answer::Kind::new(match self.kind {
            Kind::Insert => "INSERT",
            Kind::Update => "UPDATE",
            Kind::Delete => "DELETE",
        })
    }

    fn word(&self) -> &'static str {
        match self.kind {
            Kind::Insert => "INSERT",
            Kind::Update => "UPDATE",
            Kind::Delete => "DELETE",
        }
    }

    /// The items, with every column the table's name (or alias) qualifies read from the rows instead: `t.id` is
    /// `__returning.id`, `t.*` is `*`. A subquery naming the table reads the table.
    fn items(&self) -> Vec<SelectItem> {
        let ours = |q: &[ast::Ident]| self.names.iter().any(|n| n.len() == q.len() && n.iter().zip(q).all(|(a, b)| *a == crate::text::ident(b)));
        let mut items = self.items.clone();
        for item in &mut items {
            let star = match item {
                SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                    let q: Option<Vec<ast::Ident>> = n.0.iter().map(|p| p.as_ident().cloned()).collect();
                    q.is_some_and(|q| ours(&q)).then(|| o.clone())
                }
                _ => None,
            };
            if let Some(o) = star {
                *item = SelectItem::Wildcard(o);
            }
        }
        let _ = crate::walk::visit_expressions_mut(&mut items, |e| {
            if let Expr::CompoundIdentifier(parts) = e {
                if parts.len() >= 2 && ours(&parts[..parts.len() - 1]) {
                    *e = Expr::CompoundIdentifier(vec![ast::Ident::new(ROWS), parts[parts.len() - 1].clone()]);
                }
            }
            ControlFlow::<()>::Continue(())
        });
        items
    }
}

impl Returning {
    /// The items as `items` gives them, and, where one asks for `xmax` and the table (`shown`) has no such column, the columns that
    /// tell its rows: its PRIMARY KEY (`key`), or those ON CONFLICT names. A `*` leaves `xmax` out, as Postgres's does.
    fn asked(&self, shown: &Schema, key: Vec<String>) -> (Vec<SelectItem>, Option<Vec<String>>) {
        let mut items = self.items();
        let asks = |e: &Expr| match e {
            Expr::Identifier(i) => crate::text::ident(i) == XMAX,
            Expr::CompoundIdentifier(p) => p.len() == 2 && p[0].value == ROWS && crate::text::ident(&p[1]) == XMAX,
            _ => false,
        };
        let found = crate::walk::visit_expressions_mut(&mut items, |e| if asks(e) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) });
        if found.is_continue() || shown.index_of(XMAX).is_ok() {
            return (items, None);
        }
        for item in &mut items {
            if let SelectItem::Wildcard(o) = item {
                let mut out = match o.opt_exclude.take() {
                    None => vec![],
                    Some(ast::ExcludeSelectItem::Single(one)) => vec![one],
                    Some(ast::ExcludeSelectItem::Multiple(all)) => all,
                };
                out.push(ast::ObjectName::from(vec![ast::Ident::new(XMAX)]));
                o.opt_exclude = Some(ast::ExcludeSelectItem::Multiple(out));
            }
        }
        (items, Some(if key.is_empty() { self.conflict.clone() } else { key }))
    }
}

/// What a write sent again under its job is refused with: it wrote its rows, and they went with its first answer. A script's
/// statement whose rows nobody takes isn't stopped by it (`script.rs`).
pub(crate) const EARLIER: &str = "was applied already, by an earlier send of it";

/// Runs the write and answers its rows as its RETURNING asks. Everything that can refuse it is checked before anything is
/// written: the write itself, the table, the items, that the caller may read the table's rows, and the items over the rows
/// themselves (`wrote`).
pub async fn run(app: &App, r: &Returning, files: bool, by: &crate::auth::Principal, job: Option<String>) -> Result<RecordBatch> {
    let stmt = parsed(r)?;
    crate::rights::may_write(by, &stmt)?;
    let Target { table, shown, key } = target(app, r, &stmt).await?;
    let (items, key) = r.asked(&shown, key);
    let empty = answer(app, &items, nothing(&shown, &key)?, &by.scope).await?; // (a wrong item refuses the write, as Postgres refuses it)
    if PROMISED.try_with(|told| !told(&empty.schema())).unwrap_or(false) {
        return Err(changed());
    }
    // (RETURNING reads the rows it wrote: SELECT on every column, as Postgres asks; as SQL's own write, which MAX_ROWS doesn't
    // refuse as a stream: `rights::uncut`. A session's own table is its session's to read)
    if !crate::temp::own(&stmt) {
        crate::rights::may_via(by, crate::rights::Action::SelectAll, crate::rights::Object::Table(&table), crate::rights::Via::Sql)?;
    }
    let waiting = Arc::new(Waiting { app: app.clone(), items, shown, scope: by.scope.clone(), kind: r.kind, key, answer: Mutex::new(None) });
    let out = WAITING.scope(waiting.clone(), write(app, r, &table, stmt, job.clone(), files, by)).await?;
    if out["duplicate"] == true {
        // A job sent again writes nothing, and its first answer's rows aren't kept: no rows would read as nothing written.
        return Err(crate::codes::coded("55000", format!("{} … RETURNING with job {} {EARLIER}: its rows went with that answer and aren't kept, so read them with a SELECT", r.word(), job.unwrap_or_default())));
    }
    crate::landing::ended(); // (its rows are all that is left: "canceled" would be said of a write that is in, however long its client takes to read them; nothing where a transaction holds it)
    let answered = waiting.answer.lock().unwrap().take();
    answered.with_context(|| format!("{} into {table} landed, but its rows weren't handed to its RETURNING: read them with a SELECT", r.word()))
}

/// The columns the answer will have, worked out without writing (a Postgres Describe).
pub async fn columns(app: &App, r: &Returning, scope: &crate::rights::Scope) -> Result<SchemaRef> {
    let stmt = parsed(r)?;
    let Target { shown, key, .. } = target(app, r, &stmt).await?;
    let (items, key) = r.asked(&shown, key);
    Ok(answer(app, &items, nothing(&shown, &key)?, scope).await?.schema())
}

/// No rows of a table whose columns are `shown`, as the items read them.
fn nothing(shown: &SchemaRef, key: &Option<Vec<String>>) -> Result<RecordBatch> {
    let none = RecordBatch::new_empty(shown.clone());
    match key {
        Some(key) => with_xmax(none, None, key),
        None => Ok(none),
    }
}

fn parsed(r: &Returning) -> Result<Stmt> {
    match crate::write::parse(&r.write) {
        Some(Stmt::Invalid(why)) => bail!(why),
        Some(Stmt::Refused(code, why)) => Err(crate::codes::coded(code, why)),
        Some(stmt) => Ok(stmt),
        None => bail!("{} … RETURNING: not a write Pondra takes", r.word()),
    }
}

/// The write, run where its rows are worked out on this node: as it always runs, or, for a change the leader would work out
/// (`write::changes`; a one-row upsert of one key is not one, an UPDATE or DELETE of more rows than row locks are taken for is,
/// `locks::Wide`), as a transaction of its own (`txn::alone`).
async fn write(app: &App, r: &Returning, table: &str, stmt: Stmt, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let leaders = match &stmt {
        s if crate::temp::own(s) => None, // (its session's own: worked out and kept here, `temp::statement`)
        Stmt::InsertInto(t, ..) => crate::write::changes(&app.lake, &Stmt::Insert(t.clone(), String::new()), &by.scope).await?, // (its columns don't decide it)
        s => crate::write::changes(&app.lake, s, &by.scope).await?,
    };
    // (sent with others and no BEGIN, whose transaction doesn't hold such a change: `write::together`)
    if leaders.is_some() {
        crate::txn::apart(app).await?;
    }
    let stmt = match leaders.is_none() || crate::txn::open() {
        true => match crate::write::on_node_as(app, stmt, job.clone(), files, by).await {
            Err(e) if e.is::<crate::locks::Wide>() => parsed(r)?, // (more rows than row locks are taken for: the leader's too)
            out => return out,
        },
        false => stmt,
    };
    if let Some(j) = &job {
        if crate::txn::committed(&app.lake, j, table).await? {
            return Ok(serde_json::json!({"duplicate": true})); // (asked first: run again, a row it wrote may refuse it, a key it holds)
        }
    }
    crate::txn::alone(app, &r.write, stmt, job, files, by).await
}

/// The table a write changes: its name in the lake, its columns as RETURNING sees them (`shown`), and its PRIMARY KEY's.
struct Target {
    table: String,
    shown: SchemaRef,
    key: Vec<String>,
}

/// A write's table, its columns as SQL names them, with no system columns and no `_deleted`, as `*` reads them. What it can't
/// answer for is refused by name.
async fn target(app: &App, r: &Returning, stmt: &Stmt) -> Result<Target> {
    let table = stmt.table();
    if r.joined && r.items.iter().any(|i| matches!(i, SelectItem::Wildcard(_))) {
        // (Postgres's `*` is both tables' columns, and the rows a write hands over (`wrote`) are its own table's alone)
        return Err(crate::codes::coded("0A000", format!("{} … RETURNING * answers the other table's columns too, which isn't supported yet: write RETURNING {table}.* for {table}'s own", r.word())));
    }
    // (SQL's order)
    let shown = |meta: &crate::store::TableMeta| -> Result<SchemaRef> { Ok(Arc::new(Schema::new(meta.sql_schema()?.fields().iter().filter(|f| f.name().as_str() != "_deleted").cloned().collect::<Vec<_>>()))) };
    if crate::temp::own(stmt) {
        let own = crate::temp::listed().0.into_iter().find(|(name, _)| *name == table).with_context(|| format!("no temporary table {table}"))?;
        return Ok(Target { table, shown: shown(&own.1)?, key: own.1.key });
    }
    let (other, name) = crate::ddl::resolve(&app.lake, &table).await?;
    if other.is_some() {
        return Err(crate::codes::coded("0A000", format!("{} … RETURNING into {table}, another database's table, isn't supported yet: read its rows with a SELECT after the write", r.word())));
    }
    let Some(meta) = crate::write::entry_as_read(&app.lake, None, &name).await? else { // (one its transaction made too)
        return Err(crate::codes::coded("42P01", format!("no table {table} (RETURNING answers for this database's own tables)")));
    };
    Ok(Target { table: name, shown: shown(&meta)?, key: meta.key.clone() })
}

/// `rows` as the items ask. Columns and `*` are picked from them; anything else is a query over them, run here and never
/// remembered (`query::SENT`, beside the tables the request sent).
async fn answer(app: &App, items: &[SelectItem], rows: RecordBatch, scope: &crate::rights::Scope) -> Result<RecordBatch> {
    if let Some(picks) = picks(items, &rows.schema()) {
        let schema = Schema::new(picks.iter().map(|(i, n)| rows.schema().field(*i).clone().with_name(n)).collect::<Vec<_>>());
        return Ok(RecordBatch::try_new(Arc::new(schema), picks.iter().map(|(i, _)| rows.column(*i).clone()).collect())?);
    }
    let sql = format!("SELECT {} FROM {ROWS}", items.iter().map(crate::text::print).collect::<Vec<_>>().join(", ")); // (as written: `text::print`)
    let sql = crate::expander::named_apart(&sql).unwrap_or(sql); // (`id::text` is named `id`, and stands beside `id`, as in a SELECT)
    let schema = rows.schema();
    let mut sent = crate::query::SENT.try_with(|t| t.as_ref().clone()).unwrap_or_default();
    sent.push((ROWS.to_string(), vec![rows]));
    let batches = crate::query::SENT.scope(Arc::new(sent), app.query(&sql, None, scope)).await
        .map_err(|e| anyhow::anyhow!("RETURNING: {}", e.to_string().replace(&format!("{ROWS}."), "")))?; // (its errors name the table's columns, not ours)
    let Some(first) = batches.first() else { bail!("RETURNING over {schema:?}: no columns") };
    let all = concat_batches(&first.schema(), &batches)?;
    let ours = format!("{ROWS}."); // (nor does an unnamed item's column: `v + 1`)
    let fields: Vec<_> = all.schema().fields().iter().map(|f| f.as_ref().clone().with_name(f.name().replace(&ours, ""))).collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), all.columns().to_vec())?)
}

/// The columns `items` pick, by place in `shown`, and each one's name in the answer: when every item is a `*` or a column of
/// the table, perhaps renamed. None: an item is anything else (a query works it out).
fn picks(items: &[SelectItem], shown: &Schema) -> Option<Vec<(usize, String)>> {
    let mut out = vec![];
    for item in items {
        let (e, alias) = match item {
            SelectItem::Wildcard(o) if o.to_string().trim().is_empty() => {
                out.extend(shown.fields().iter().enumerate().map(|(i, f)| (i, f.name().clone())));
                continue;
            }
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(crate::text::ident(alias))),
            _ => return None,
        };
        let column = match e {
            Expr::Identifier(i) => crate::text::ident(i),
            Expr::CompoundIdentifier(p) if p.len() == 2 && p[0].value == ROWS => crate::text::ident(&p[1]),
            _ => return None,
        };
        let i = shown.index_of(&column).ok()?; // (not a column: `current_date`, say, which a query answers or refuses)
        out.push((i, alias.unwrap_or(column)));
    }
    Some(out)
}
