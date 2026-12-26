//! `INSERT`, `UPDATE`, `DELETE` and `MERGE … RETURNING …`, as Postgres answers them: the rows the write wrote (an INSERT's and an
//! UPDATE's new rows, a DELETE's old ones, each row of a MERGE as what was done with it), as its RETURNING list asks, at every
//! door that answers rows (Postgres, HTTP, MCP, Flight SQL). ORMs write this way to learn a new row's key: Django, Rails,
//! Prisma and SQLAlchemy all send `INSERT … RETURNING id`.
//!
//! An UPDATE … FROM, a DELETE … USING and a MERGE read other tables beside their own, whose columns the list may name too
//! (`RETURNING merge_action(), s.id, t.*`): the change that joins them reads those columns beside its rows (`beside`), and
//! hands them over apart (`read_beside`), each by the id of the row it changed, and a MERGE's inserted rows' in their order.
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
use crate::text::{quoted, ROW_ID};
use datafusion::arrow::array::{ArrayRef, AsArray, StringArray, UInt32Array};
use datafusion::arrow::compute::{concat_batches, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::sql::sqlparser::ast::{self, Expr, SelectItem, Statement};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

/// The name the written rows go by in a query over them (`answer`).
const ROWS: &str = "__returning";
/// What a column of a table beside the write's own is called in those rows: this, the table's place, `_` and its name.
const BESIDE: &str = "__beside";
/// What was done with a MERGE's row, as `merge_action()` says it, in those rows.
const ACTION: &str = "__beside_merge_action";

/// A write with RETURNING, taken apart.
pub struct Returning {
    /// The write without its RETURNING.
    pub write: String,
    items: Vec<SelectItem>,
    /// What its items may call the table: its name's last parts as written (`t`, `public.t`), and its alias.
    names: Vec<Vec<String>>,
    kind: Kind,
    /// What it reads beside its table: an UPDATE's FROM, a DELETE's and a MERGE's USING.
    beside: Vec<Beside>,
}

/// A table (or a query, a function) that a write reads beside its own.
struct Beside {
    /// As a FROM reads it.
    sql: String,
    /// What its columns are named with (`s`, `public.s`): its alias, or its name's last parts. None: by their names alone.
    names: Vec<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Insert,
    Update,
    Delete,
    Merge,
}

/// The rows a RETURNING's items read (`Returning::read`): its table's columns, the columns of the tables beside it that they
/// name, and what a MERGE did.
struct Read {
    items: Vec<SelectItem>,
    /// The table's own columns.
    own: SchemaRef,
    /// The columns beside them: each as the change's query reads it (`"s"."id"`), and its field under its name in the rows.
    beside: Vec<(String, FieldRef)>,
    /// Is `merge_action()` asked?
    action: bool,
    /// How many tables stand beside (`heading`).
    tables: usize,
}

impl Read {
    fn schema(&self) -> SchemaRef {
        let action = self.action.then(|| Arc::new(Field::new(ACTION, DataType::Utf8, false)));
        Arc::new(Schema::new(self.own.fields().iter().chain(self.beside.iter().map(|(_, f)| f)).cloned().chain(action).collect::<Vec<_>>()))
    }
}

/// A RETURNING whose write is being run: what it asks of the written rows, and its answer once they are known (`wrote`).
struct Waiting {
    app: App,
    read: Read,
    scope: crate::rights::Scope,
    kind: Kind,
    /// The columns of the tables beside, of the rows the change read last (`read_beside`).
    beside: Mutex<Vec<RecordBatch>>,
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

/// The columns a waiting RETURNING names of the tables beside its write's own: each as the change's query reads it (`"s"."id"`),
/// and the name it gives it.
pub(crate) fn beside() -> Vec<(String, String)> { WAITING.try_with(|w| w.read.beside.iter().map(|(sql, f)| (sql.clone(), f.name().clone())).collect()).unwrap_or_default() }

/// Those columns of the rows a change read, by their names, after each row's `_row_id`: NULL for a row a MERGE inserts, whose
/// batches come in its new rows' order. A change worked out again hands them over again.
pub(crate) fn read_beside(rows: Vec<RecordBatch>) { let _ = WAITING.try_with(|w| *w.beside.lock().unwrap() = rows); }

/// The rows a write worked out here, answered as its RETURNING asks, if one waits: those it replaces (`old`) and adds (`new`).
/// Every path that writes rows it worked out on this node calls it before they land, so an item that fails on one of them
/// refuses the write; a statement worked out again answers its last rows.
pub async fn wrote(old: &[RecordBatch], new: &[RecordBatch]) -> Result<()> {
    let Ok(w) = WAITING.try_with(Arc::clone) else { return Ok(()) };
    let rows = w.rows(old, new)?;
    let answered = Box::pin(answer(&w.app, &w.read, rows, &w.scope)).await?;
    *w.answer.lock().unwrap() = Some(answered);
    Ok(())
}

impl Waiting {
    /// The written rows as the items read them (`Read::schema`).
    fn rows(&self, old: &[RecordBatch], new: &[RecordBatch]) -> Result<RecordBatch> {
        let ids = |b: &RecordBatch| -> Vec<Option<i64>> { b.column_by_name(ROW_ID).and_then(|c| c.as_primitive_opt::<Int64Type>()).map_or_else(|| vec![None; b.num_rows()], |c| c.iter().collect()) };
        let gone; // (a MERGE's old rows with no new version: the ones it deleted)
        let written: Vec<(&[RecordBatch], bool)> = match self.kind {
            Kind::Delete => vec![(old, true)],
            Kind::Insert | Kind::Update => vec![(new, false)],
            Kind::Merge => {
                let kept: HashSet<i64> = new.iter().flat_map(ids).flatten().collect();
                let left = |b: &RecordBatch| filter_record_batch(b, &ids(b).iter().map(|id| Some(id.is_none_or(|id| !kept.contains(&id)))).collect());
                gone = old.iter().map(left).collect::<Result<Vec<_>, _>>()?;
                vec![(new, false), (&gone, true)]
            }
        };
        let own = written.iter().flat_map(|(rows, _)| *rows).map(|b| crate::query::conform(b, &self.read.own)).collect::<Result<Vec<_>>>()?;
        let own = concat_batches(&self.read.own, &own)?;
        if self.read.beside.is_empty() && !self.read.action {
            return Ok(own);
        }
        // (each written row's id, and whether it was deleted: a new row without one is a row the MERGE inserted)
        let each: Vec<(Option<i64>, bool)> = written.iter().flat_map(|(rows, gone)| rows.iter().flat_map(ids).map(|id| (id, *gone))).collect();
        let mut columns = own.columns().to_vec();
        columns.extend(self.beside_of(&each)?);
        if self.read.action {
            columns.push(Arc::new(StringArray::from_iter_values(each.iter().map(|(id, gone)| match (id, gone) {
                (_, true) => "DELETE",
                (Some(_), _) => "UPDATE",
                (None, _) => "INSERT",
            }))));
        }
        Ok(RecordBatch::try_new_with_options(self.read.schema(), columns, &RecordBatchOptions::new().with_row_count(Some(each.len())))?)
    }

    /// The columns beside each written row (`each`: its id, and whether it was deleted).
    fn beside_of(&self, each: &[(Option<i64>, bool)]) -> Result<Vec<ArrayRef>> {
        if self.read.beside.is_empty() {
            return Ok(vec![]);
        }
        let read = self.beside.lock().unwrap();
        let (mut at, mut inserted, mut rows) = (HashMap::new(), vec![], 0u32);
        for b in read.iter() {
            for id in b.column(0).as_primitive_opt::<Int64Type>().context("a row's id?")? {
                match id {
                    Some(id) => _ = at.entry(id).or_insert(rows), // (a row that a DELETE's USING matches twice: its first match)
                    None => inserted.push(rows),
                }
                rows += 1;
            }
        }
        // (the checks that leave a row out (`ON VIOLATION DROP ROW`) don't say which row of the source it came from)
        if each.iter().filter(|(id, _)| id.is_none()).count() != inserted.len() {
            return Err(crate::codes::coded("0A000", "MERGE … RETURNING a column of its source isn't supported where a check of the table left out a row: use RETURNING t.*, the table's own columns, for the rows that are in"));
        }
        let mut inserted = inserted.into_iter();
        let take: UInt32Array = each.iter().map(|(id, _)| match id {
            Some(id) => at.get(id).copied(), // (a row no source row matches has none beside it: WHEN NOT MATCHED BY SOURCE)
            None => inserted.next(),
        }).collect();
        let schema = Arc::new(Schema::new(self.read.beside.iter().map(|(_, f)| f.clone()).collect::<Vec<_>>()));
        let parts = read.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
        let all = concat_batches(&schema, &parts)?;
        Ok(all.columns().iter().map(|c| datafusion::arrow::compute::take(c, &take, None)).collect::<Result<_, _>>()?)
    }
}

/// `sql` as a write with RETURNING, if it is one.
pub fn of(sql: &str) -> Option<Returning> {
    if !sql.as_bytes().windows(9).any(|w| w.eq_ignore_ascii_case(b"returning")) {
        return None; // (nearly every statement: not parsed here)
    }
    let mut statement = crate::pg_types::one(sql)?; // (read as the port's traces read it: Postgres's JSON operators too)
    let named = |t: &ast::TableFactor| match t {
        ast::TableFactor::Table { name, alias, args: None, .. } => Some((name.clone(), alias.clone())),
        _ => None,
    };
    let mut beside = vec![];
    let (kind, items, (name, alias)) = match &mut statement {
        Statement::Insert(i) => {
            let ast::TableObject::TableName(n) = &i.table else { return None };
            let alias = i.table_alias.as_ref().map(|a| ast::TableAlias { explicit: false, name: a.alias.clone(), columns: vec![], at: None });
            (Kind::Insert, i.returning.take()?, (n.clone(), alias))
        }
        Statement::Update(u) => {
            if let Some(ast::UpdateTableFromKind::BeforeSet(from) | ast::UpdateTableFromKind::AfterSet(from)) = &u.from {
                from.iter().for_each(|t| relations(t, &mut beside));
            }
            (Kind::Update, u.returning.take()?, named(&u.table.relation)?)
        }
        Statement::Delete(d) => {
            let (ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t)) = &d.from;
            d.using.iter().flatten().for_each(|t| relations(t, &mut beside));
            (Kind::Delete, d.returning.take()?, named(&t.first()?.relation)?)
        }
        Statement::Merge(m) => {
            let Some(ast::OutputClause::Returning { select_items, .. }) = m.output.take_if(|o| matches!(o, ast::OutputClause::Returning { .. })) else { return None };
            relations(&ast::TableWithJoins { relation: m.source.clone(), joins: vec![] }, &mut beside);
            (Kind::Merge, select_items, named(&m.table)?)
        }
        _ => return None,
    };
    let mut names = suffixes(&name);
    names.extend(alias.map(|a| vec![crate::text::ident(&a.name)]));
    Some(Returning { write: crate::text::sql(&statement), items, names, kind, beside })
}

/// What a table's columns may be named with: its name's last parts, `t` and `public.t`.
fn suffixes(name: &ast::ObjectName) -> Vec<Vec<String>> {
    let parts: Vec<String> = crate::text::object(name).split('.').map(String::from).collect();
    (0..parts.len()).map(|i| parts[i..].to_vec()).collect()
}

/// Each table of a FROM's item, a nested join's too.
fn relations(t: &ast::TableWithJoins, out: &mut Vec<Beside>) {
    for r in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
        let names = match r {
            ast::TableFactor::NestedJoin { table_with_joins, alias: None } => {
                relations(table_with_joins, out);
                continue;
            }
            ast::TableFactor::Table { name, alias: None, .. } => suffixes(name),
            r => called(r).map(|a| vec![a]).into_iter().collect(),
        };
        out.push(Beside { sql: crate::text::print(r), names });
    }
}

/// The alias of a FROM's table, query or function, if it has one.
fn called(t: &ast::TableFactor) -> Option<String> {
    use ast::TableFactor as T;
    match t {
        T::Table { alias, .. } | T::Derived { alias, .. } | T::TableFunction { alias, .. } | T::Function { alias, .. } | T::UNNEST { alias, .. } | T::NestedJoin { alias, .. } => alias.as_ref().map(|a| crate::text::ident(&a.name)),
        _ => None,
    }
}

impl Returning {
    /// The command's words, which Postgres's command tag starts with (`INSERT 0 3` is `prefix` of INSERT, then the count).
    pub fn kind(&self) -> crate::answer::Kind {
        crate::answer::Kind::new(self.word())
    }

    fn word(&self) -> &'static str {
        match self.kind {
            Kind::Insert => "INSERT",
            Kind::Update => "UPDATE",
            Kind::Delete => "DELETE",
            Kind::Merge => "MERGE",
        }
    }

    /// The items as they read the rows, whose table's own columns are `own` and whose tables beside hold `beside`, each name
    /// read from the rows instead: `t.id` is `__returning.id`, `s.id` `__returning.__beside0_id` (headed `id` in the answer,
    /// `heading`), `merge_action()` what was done with the row, and `*` every table's columns, in Postgres's order. A
    /// subquery that reads a table of that name itself keeps its names.
    fn read(&self, own: SchemaRef, beside: &[SchemaRef]) -> Result<Read> {
        let mut names = Names { r: self, own: &own, tables: beside, used: vec![], action: false, inner: vec![], lambdas: 0, refused: None };
        let (mut items, plain) = (vec![], ast::WildcardAdditionalOptions::default());
        for item in &self.items {
            let mut stars: Vec<(Option<usize>, &ast::WildcardAdditionalOptions)> = match item {
                SelectItem::Wildcard(o) if beside.is_empty() => {
                    items.push(SelectItem::Wildcard(o.clone()));
                    continue;
                }
                SelectItem::Wildcard(o) => (0..=beside.len()).map(Some).zip(std::iter::repeat(o)).collect(),
                SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                    let q: Option<Vec<ast::Ident>> = n.0.iter().map(|p| p.as_ident().cloned()).collect();
                    match q.and_then(|q| self.table(&q)) {
                        Some(0) if beside.is_empty() => {
                            items.push(SelectItem::Wildcard(o.clone()));
                            continue;
                        }
                        table => vec![(table, o)],
                    }
                }
                _ => vec![(None, &plain)],
            };
            // (a MERGE's `*` is its source's columns and then its target's, an UPDATE's and a DELETE's their own first: Postgres's)
            if self.kind == Kind::Merge && stars.len() > 1 {
                stars.rotate_left(1);
            }
            for (table, o) in stars {
                let Some(table) = table else {
                    items.push(names.item(item.clone()));
                    continue;
                };
                if !o.to_string().trim().is_empty() {
                    return Err(crate::codes::coded("0A000", format!("{} … RETURNING {item} isn't supported where another table is read beside: name the columns", self.word())));
                }
                let columns = if table == 0 { &own } else { &beside[table - 1] };
                items.extend(columns.fields().iter().map(|f| SelectItem::UnnamedExpr(names.column(table, f.name()))));
            }
        }
        if let Some(e) = names.refused {
            return Err(e);
        }
        let read = names.used.iter().map(|(table, c)| {
            let field = beside[table - 1].field_with_name(c)?.clone().with_name(under(table - 1, c)).with_nullable(true);
            let from = self.beside[table - 1].names.last().map_or(String::new(), |n| format!("{}.", quoted(&n[n.len() - 1]))); // (as the change's query reads it: by its last name)
            Ok((format!("{from}{}", quoted(c)), Arc::new(field)))
        }).collect::<Result<_>>()?;
        Ok(Read { items, own: own.clone(), beside: read, action: names.action, tables: beside.len() })
    }

    /// The table a qualifier names: 0 the write's own, 1 the first beside it, and so on.
    fn table(&self, q: &[ast::Ident]) -> Option<usize> {
        let of = |names: &[Vec<String>]| names.iter().any(|n| n.len() == q.len() && n.iter().zip(q).all(|(a, b)| *a == crate::text::ident(b)));
        std::iter::once(&self.names).chain(self.beside.iter().map(|b| &b.names)).position(|names| of(names))
    }
}

/// What the column `c` of the table beside at `table` is called in the rows.
fn under(table: usize, c: &str) -> String { format!("{BESIDE}{table}_{c}") }

/// A column's heading: its name, less what the rows call it (`under`, `ROWS`), wherever it stands in an unnamed item's.
fn heading(name: &str, tables: usize) -> String {
    let mut name = name.replace(&format!("{ROWS}."), "").replace(ACTION, "merge_action");
    for table in 0..tables {
        name = name.replace(&under(table, ""), "");
    }
    name
}

/// The names of a RETURNING's items, read from the rows (`Returning::read`).
struct Names<'a> {
    r: &'a Returning,
    own: &'a Schema,
    tables: &'a [SchemaRef],
    /// The columns named of the tables beside: the table (from 1) and its column.
    used: Vec<(usize, String)>,
    action: bool,
    /// The tables that the subqueries around a name read, by the names they give them.
    inner: Vec<HashSet<String>>,
    lambdas: usize,
    refused: Option<anyhow::Error>,
}

impl Names<'_> {
    fn item(&mut self, mut item: SelectItem) -> SelectItem {
        let _ = crate::walk::visit_mut(&mut item, self);
        item
    }

    /// The column `c` of a table (`Returning::table`), as the rows have it.
    fn column(&mut self, table: usize, c: &str) -> Expr {
        let name = match table {
            0 => c.to_string(),
            table => {
                if self.tables[table - 1].field_with_name(c).is_err() {
                    let of = self.r.beside[table - 1].names.last().map_or(String::new(), |n| n.join("."));
                    self.refused.get_or_insert_with(|| crate::codes::coded("42703", format!("column {of}.{c} does not exist")));
                }
                let one = (table, c.to_string());
                if !self.used.contains(&one) {
                    self.used.push(one);
                }
                under(table - 1, c)
            }
        };
        Expr::CompoundIdentifier(vec![ast::Ident::new(ROWS), ast::Ident::with_quote('"', name)])
    }

    /// The tables that have a column of a bare name.
    fn having(&self, c: &str) -> Vec<usize> { std::iter::once(self.own).chain(self.tables.iter().map(|t| &**t)).enumerate().filter(|(_, t)| t.field_with_name(c).is_ok()).map(|(i, _)| i).collect() }

    /// A bare name: the one table's that has it. The table's own where the write reads no other, as the rows have it.
    fn bare(&mut self, i: &ast::Ident) -> Option<Expr> {
        let c = crate::text::ident(i);
        match self.having(&c)[..] {
            [] if self.r.kind == Kind::Merge && c == "merge_action" => Some(self.done()), // (DuckDB's: a column, not a call)
            [] | [0] => None,
            [table] => Some(self.column(table, &c)),
            _ => {
                self.refused.get_or_insert_with(|| crate::codes::coded("42702", format!("column reference \"{c}\" is ambiguous")));
                None
            }
        }
    }

    fn done(&mut self) -> Expr {
        self.action = true;
        Expr::CompoundIdentifier(vec![ast::Ident::new(ROWS), ast::Ident::new(ACTION)])
    }
}

impl ast::VisitorMut for Names<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
        struct Read(HashSet<String>);
        impl ast::Visitor for Read {
            type Break = ();
            fn pre_visit_table_factor(&mut self, t: &ast::TableFactor) -> ControlFlow<()> {
                let name = called(t).or_else(|| if let ast::TableFactor::Table { name, .. } = t { name.0.last()?.as_ident().map(crate::text::ident) } else { None });
                self.0.extend(name);
                ControlFlow::Continue(())
            }
        }
        let mut read = Read(HashSet::new());
        let _ = crate::walk::visit(q, &mut read);
        self.inner.push(read.0);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.inner.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        self.lambdas += matches!(e, Expr::Lambda(_)) as usize;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        let read = match e {
            Expr::Lambda(_) => {
                self.lambdas -= 1;
                None
            }
            // (a bare name in a subquery or a lambda may be its own)
            Expr::Identifier(i) if self.inner.is_empty() && self.lambdas == 0 => self.bare(&i.clone()),
            Expr::CompoundIdentifier(parts) if parts[0].value != ROWS => {
                let (q, last) = parts.split_at(parts.len() - 1);
                let theirs = q.last().is_some_and(|q| self.inner.iter().any(|read| read.contains(&crate::text::ident(q))));
                match self.r.table(q).filter(|_| !theirs) {
                    Some(table) => Some(self.column(table, &crate::text::ident(&last[0]))),
                    // (a field of a column: `doc.name`)
                    None if self.inner.is_empty() && self.lambdas == 0 => self.bare(&parts[0].clone()).map(|column| {
                        let Expr::CompoundIdentifier(mut to) = column else { unreachable!("a column of the rows") };
                        to.extend(parts[1..].iter().cloned());
                        Expr::CompoundIdentifier(to)
                    }),
                    None => None,
                }
            }
            Expr::Function(f) if self.r.kind == Kind::Merge && crate::text::object(&f.name) == "merge_action" && matches!(&f.args, ast::FunctionArguments::List(l) if l.args.is_empty()) => Some(self.done()),
            _ => None,
        };
        if let Some(read) = read {
            *e = read;
        }
        ControlFlow::Continue(())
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
    let (table, shown) = target(app, r, &stmt).await?;
    let read = r.read(shown, &tables_beside(app, r, &by.scope).await?)?;
    let empty = answer(app, &read, RecordBatch::new_empty(read.schema()), &by.scope).await?; // (a wrong item refuses the write, as Postgres refuses it)
    if PROMISED.try_with(|told| !told(&empty.schema())).unwrap_or(false) {
        return Err(changed());
    }
    // (RETURNING reads the rows it wrote: SELECT on every column, as Postgres asks; as SQL's own write, which MAX_ROWS doesn't
    // refuse as a stream: `rights::uncut`. A session's own table is its session's to read)
    if !crate::temp::own(&stmt) {
        crate::rights::may_via(by, crate::rights::Action::SelectAll, crate::rights::Object::Table(&table), crate::rights::Via::Sql)?;
    }
    let waiting = Arc::new(Waiting { app: app.clone(), read, scope: by.scope.clone(), kind: r.kind, beside: Mutex::new(vec![]), answer: Mutex::new(None) });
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
    let (_, shown) = target(app, r, &stmt).await?;
    let read = r.read(shown, &tables_beside(app, r, scope).await?)?;
    Ok(answer(app, &read, RecordBatch::new_empty(read.schema()), scope).await?.schema())
}

/// The columns of each table the write reads beside its own, worked out without reading them.
async fn tables_beside(app: &App, r: &Returning, scope: &crate::rights::Scope) -> Result<Vec<SchemaRef>> {
    let mut tables = vec![];
    for b in &r.beside {
        let none = Box::pin(app.query(&format!("SELECT * FROM {} LIMIT 0", b.sql), None, scope)).await?;
        tables.push(none.first().with_context(|| format!("{}: no columns", b.sql))?.schema());
    }
    Ok(tables)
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

/// The table a write changes, as the lake names it, and its columns as RETURNING sees them: as SQL names them, with no
/// system columns and no `_deleted`, as `*` reads them. What it can't answer for is refused by name.
async fn target(app: &App, r: &Returning, stmt: &Stmt) -> Result<(String, SchemaRef)> {
    let table = stmt.table();
    // (SQL's order)
    let shown = |meta: &crate::store::TableMeta| -> Result<SchemaRef> { Ok(Arc::new(Schema::new(meta.sql_schema()?.fields().iter().filter(|f| f.name().as_str() != "_deleted").cloned().collect::<Vec<_>>()))) };
    if crate::temp::own(stmt) {
        let own = crate::temp::listed().0.into_iter().find(|(name, _)| *name == table).with_context(|| format!("no temporary table {table}"))?;
        return Ok((table, shown(&own.1)?));
    }
    let (other, name) = crate::ddl::resolve(&app.lake, &table).await?;
    if other.is_some() {
        return Err(crate::codes::coded("0A000", format!("{} … RETURNING into {table}, another database's table, isn't supported yet: read its rows with a SELECT after the write", r.word())));
    }
    let Some(meta) = crate::write::entry_as_read(&app.lake, None, &name).await? else { // (one its transaction made too)
        return Err(crate::codes::coded("42P01", format!("no table {table} (RETURNING answers for this database's own tables)")));
    };
    Ok((name, shown(&meta)?))
}

/// `rows` as the items ask. Columns and `*` are picked from them; anything else is a query over them, run here and never
/// remembered (`query::SENT`, beside the tables the request sent).
async fn answer(app: &App, read: &Read, rows: RecordBatch, scope: &crate::rights::Scope) -> Result<RecordBatch> {
    let (items, tables) = (&read.items, read.tables);
    if let Some(picks) = picks(items, &rows.schema()) {
        let schema = Schema::new(picks.iter().map(|(i, n)| rows.schema().field(*i).clone().with_name(heading(n, tables))).collect::<Vec<_>>());
        return Ok(RecordBatch::try_new(Arc::new(schema), picks.iter().map(|(i, _)| rows.column(*i).clone()).collect())?);
    }
    let sql = format!("SELECT {} FROM {ROWS}", items.iter().map(crate::text::print).collect::<Vec<_>>().join(", ")); // (as written: `text::print`)
    let sql = crate::expander::named_apart(&sql).unwrap_or(sql); // (`id::text` is named `id`, and stands beside `id`, as in a SELECT)
    let schema = rows.schema();
    let mut sent = crate::query::SENT.try_with(|t| t.as_ref().clone()).unwrap_or_default();
    sent.push((ROWS.to_string(), vec![rows]));
    let batches = crate::query::SENT.scope(Arc::new(sent), app.query(&sql, None, scope)).await
        .map_err(|e| anyhow::anyhow!("RETURNING: {}", heading(&e.to_string(), tables)))?; // (its errors name the table's columns, not ours)
    let Some(first) = batches.first() else { bail!("RETURNING over {schema:?}: no columns") };
    let all = concat_batches(&first.schema(), &batches)?;
    let fields: Vec<_> = all.schema().fields().iter().map(|f| f.as_ref().clone().with_name(heading(f.name(), tables))).collect(); // (nor does an unnamed item's column: `v + 1`)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn table(columns: &[&str]) -> SchemaRef { Arc::new(Schema::new(columns.iter().map(|c| Field::new(*c, DataType::Int64, false)).collect::<Vec<_>>())) }

    /// What the items of `sql`'s RETURNING read of the rows of `t (id, v)`, beside `s (id, w)`; or its refusal.
    fn read(sql: &str) -> String {
        let r = of(sql).unwrap();
        let beside = vec![table(&["id", "w"]); r.beside.len()];
        match r.read(table(&["id", "v"]), &beside) {
            Ok(read) => {
                let items: Vec<String> = read.items.iter().map(|i| i.to_string().replace(BESIDE, "_").replace(ROWS, "r")).collect();
                let beside: Vec<&str> = read.beside.iter().map(|(c, _)| &**c).collect();
                format!("{} <- {}{}", items.join(", "), beside.join(" "), if read.action { " +action" } else { "" })
            }
            Err(e) => format!("{} {e}", crate::codes::of(&e)),
        }
    }

    #[test]
    fn a_name_is_read_from_the_table_that_has_it() {
        let merge = "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE RETURNING ";
        for (sql, want) in [
            // (a table alone: as it is)
            ("DELETE FROM t RETURNING *, id + 1".to_string(), "*, id + 1 <- "),
            ("INSERT INTO t VALUES (1, 2) RETURNING t.*".into(), "* <- "),
            // (its own columns first, but a MERGE's source's: Postgres's order of a `*`)
            ("DELETE FROM t USING s WHERE t.id = s.id RETURNING *".into(), r#"r."id", r."v", r."_0_id", r."_0_w" <- "s"."id" "s"."w""#),
            (format!("{merge}*"), r#"r."_0_id", r."_0_w", r."id", r."v" <- "s"."id" "s"."w""#),
            (format!("{merge}t.*, s.w"), r#"r."id", r."v", r."_0_w" <- "s"."w""#),
            // (a name only one of them has needs no table's name; the target's stays as it is)
            (format!("{merge}v, w, merge_action()"), r#"v, r."_0_w", r.__merge_action <- "s"."w" +action"#),
            // (a name that a subquery's own table has is that table's)
            (format!("{merge}(SELECT max(s.w) FROM s), s.w"), r#"(SELECT max(s.w) FROM s), r."_0_w" <- "s"."w""#),
        ] {
            assert_eq!(read(&sql), want, "{sql}");
        }
        for (items, code) in [("id", "42702"), ("s.nope", "42703"), ("* EXCLUDE (w)", "0A000")] {
            assert!(read(&format!("{merge}{items}")).starts_with(code), "{items}: {}", read(&format!("{merge}{items}")));
        }
    }
}
