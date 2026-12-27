//! A RETURNING that shows a table beside the one written: `UPDATE orders SET … FROM users u WHERE u.id = orders.user_id RETURNING orders.id,
//! u.name`, `DELETE FROM orders USING users … RETURNING *`. The rows a write hands over (`super::wrote`) are its own table's alone, so it
//! runs as the WITH that reads both (`with_writes.rs`), in one transaction:
//!
//! ```text
//! WITH pondra_beside AS (SELECT orders.id AS pondra_k0, u.name AS pondra_x0 FROM orders, users u WHERE u.id = orders.user_id FOR UPDATE OF orders),
//!      pondra_wrote AS (UPDATE orders SET … FROM pondra_beside WHERE orders.id = pondra_beside.pondra_k0 RETURNING orders.*)
//! SELECT pondra_wrote.id, pondra_beside.pondra_x0 FROM pondra_wrote JOIN pondra_beside ON pondra_wrote.id = pondra_beside.pondra_k0
//! ```
//!
//! The first part locks the rows to be written and keeps what the statement reads of the other tables, as they are under those locks; the
//! write is then a change of rows by their keys; and what is answered is put together by the key.

use super::Returning;
use crate::app::App;
use crate::text::{ident, object};
use anyhow::{bail, Context, Result};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast::{self, Expr, Ident, ObjectName, Query, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor, TableWithJoins, UpdateTableFromKind, VisitorMut};
use std::ops::ControlFlow;
use std::sync::Arc;

/// What the parts of the WITH go by: the rows read beside the table's, with its keys, and the rows written.
const BESIDE: &str = "pondra_beside";
const WROTE: &str = "pondra_wrote";

/// The WITH that answers it, what it does to the rows it locks first, and what its columns are called.
pub(crate) struct Joined {
    with: String,
    to: crate::rights::Action,
    headings: Arc<Vec<String>>,
}

impl Joined {
    /// `schema`, the WITH's columns, as the RETURNING calls them.
    fn called(headings: &[String], schema: &Schema) -> SchemaRef { Arc::new(Schema::new_with_metadata(schema.fields().iter().zip(headings).map(|(f, n)| f.as_ref().clone().with_name(n)).collect::<Vec<_>>(), schema.metadata().clone())) }

    /// Runs it: its rows, one a row written.
    pub(crate) async fn run(self, app: &App, who: crate::routines::Who, job: Option<String>) -> Result<RecordBatch> {
        let mut with = crate::with_writes::of(&self.with).context("a WITH that writes")??;
        with.locks_to = self.to;
        let run = crate::with_writes::run(app, &with, who, job);
        let answer = match super::promise() {
            // (its client was told these names, not the WITH's)
            Some(told) => {
                let headings = self.headings.clone();
                super::promised(Arc::new(move |s| told(&Joined::called(&headings, s))), run).await?
            }
            None => run.await?,
        };
        let schema = answer.schema.clone();
        let rows = concat_batches(&schema, &answer.whole().await?.rows)?;
        Ok(RecordBatch::try_new(Joined::called(&self.headings, &rows.schema()), rows.columns().to_vec())?)
    }

    /// The columns it answers, worked out without writing.
    pub(crate) async fn columns(self, app: &App, scope: &crate::rights::Scope) -> Result<SchemaRef> {
        let with = crate::with_writes::of(&self.with).context("a WITH that writes")??;
        let schema = crate::with_writes::columns(app, &with, scope).await?.context("a WITH that answers rows")?;
        Ok(Joined::called(&self.headings, &schema))
    }
}

/// `r` as the WITH that answers it. None: it shows its own table's columns alone, which the write hands over.
pub(crate) async fn of(app: &App, r: &Returning, scope: &crate::rights::Scope) -> Result<Option<Joined>> {
    let mut stmt = crate::pg_types::one(&r.write).context("a write")?;
    let Some((table, from, filter)) = parts(&stmt) else { return Ok(None) };
    let TableFactor::Table { name, alias, .. } = &table else { return Ok(None) };
    let own = alias.as_ref().map_or_else(|| name.0.last().and_then(|p| p.as_ident()).cloned(), |a| Some(a.name.clone())).context("a table's name")?;
    let theirs: Vec<Vec<String>> = from.iter().flat_map(tables).collect();
    let parsed = super::parsed(r)?;
    let (stored, shown) = super::target_of(app, r, &parsed).await?;
    let columns: Vec<String> = shown.fields().iter().map(|f| f.name().clone()).collect();
    if !shows(&r.items, &r.names, &columns, &theirs) {
        return Ok(None);
    }
    let refused = |why: &str| crate::codes::coded("0A000", format!("{} … RETURNING another table's columns {why}: write RETURNING {own}.* and read the other table in a statement after it", r.word()));
    if crate::temp::own(&parsed) {
        return Err(refused("isn't answered for a temporary table"));
    }
    let key = crate::write::entry_as_read(&app.lake, None, &stored).await?.map(|m| m.sql_key()).unwrap_or_default();
    if key.is_empty() {
        return Err(refused("isn't answered for a table without a PRIMARY KEY"));
    }
    if sets(&stmt).iter().any(|c| key.contains(c)) {
        return Err(refused("isn't answered where the key is set"));
    }
    let all = std::iter::once(crate::text::print(&table)).chain(from.iter().map(crate::text::print)).collect::<Vec<_>>().join(", ");
    // (what the tables beside it call their columns: a bare name that both have says neither)
    let beside = crate::with_writes::planned(app, &format!("SELECT * FROM {all}"), scope).await?;
    let both: Vec<&String> = beside.fields().iter().skip(columns.len()).map(|f| f.name()).filter(|n| columns.contains(n)).collect();
    let mut read = Read { own: &r.names, columns: &columns, theirs: &theirs, both: &both, item: true, inner: vec![], lambdas: vec![], twice: None, beside: vec![] };

    // The items: each column of a `*` by itself, and what each is called.
    let (mut items, mut headings) = (vec![], vec![]);
    for item in &r.items {
        let stars = match item {
            SelectItem::Wildcard(o) if o.to_string().trim().is_empty() && !from.iter().any(|t| merges(t) || unnamed(t)) => {
                let mut stars = vec![format!("{own}.*")];
                stars.extend(theirs.iter().filter(|q| q.len() == 1).map(|q| format!("{}.*", Ident::with_quote('"', &q[0]))));
                stars
            }
            SelectItem::Wildcard(_) => return Err(refused("as this * reads them isn't answered yet")),
            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(_), _) => vec![crate::text::print(item)],
            SelectItem::QualifiedWildcard(..) | SelectItem::ExprWithAliases { .. } => return Err(refused("as these items ask isn't answered yet")),
            SelectItem::UnnamedExpr(e) => {
                headings.push(crate::headings::name(e));
                items.push(read.asked(e));
                continue;
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                headings.push(ident(alias));
                items.push(read.asked(expr));
                continue;
            }
        };
        for star in stars {
            let table = star.rsplit_once(".*").map(|(t, _)| t.to_string()).context("a table's *")?;
            for f in crate::with_writes::planned(app, &format!("SELECT {star} FROM {all}"), scope).await?.fields() {
                headings.push(f.name().clone());
                items.push(read.asked(&expr(&format!("{table}.{}", Ident::with_quote('"', f.name())))?));
            }
        }
    }

    // The write, of the rows the first part locked: what its SET reads of the other tables is that part's too.
    read.item = false;
    if let Statement::Update(u) = &mut stmt {
        for a in &mut u.assignments {
            let _ = crate::walk::visit_mut(&mut a.value, &mut read);
        }
    }
    if let Some(name) = read.twice {
        return Err(crate::codes::coded("42702", format!("column reference \"{name}\" is ambiguous")));
    }
    let on = |table: &str| key.iter().enumerate().map(|(i, k)| format!("{table}.{} = {BESIDE}.pondra_k{i}", Ident::with_quote('"', k))).collect::<Vec<_>>().join(" AND ");
    let by_key = Some(expr(&on(&own.to_string()))?);
    let beside = vec![TableWithJoins { relation: factor(BESIDE)?, joins: vec![] }];
    match &mut stmt {
        Statement::Update(u) => (u.from, u.selection) = (Some(UpdateTableFromKind::AfterSet(beside)), by_key),
        Statement::Delete(d) => (d.using, d.selection) = (Some(beside), by_key),
        _ => bail!("{}: not a write that reads a table beside its own", r.word()),
    }
    let kept: Vec<String> = key.iter().enumerate().map(|(i, k)| format!("{own}.{} AS pondra_k{i}", Ident::with_quote('"', k)))
        .chain(read.beside.iter().enumerate().map(|(i, e)| format!("{} AS pondra_x{i}", crate::text::print(e)))).collect();
    let filter = filter.map(|f| format!(" WHERE {}", crate::text::print(&f))).unwrap_or_default();
    let items: Vec<String> = items.iter().enumerate().map(|(i, e)| format!("{} AS c{i}", crate::text::print(e))).collect();
    // (a row written answers once, whatever number of rows beside it matched: beside one of them, as in Postgres. A SET that reads two is refused, 21000)
    let once = key.iter().map(|k| format!("{WROTE}.{}", Ident::with_quote('"', k))).collect::<Vec<_>>().join(", ");
    let with = format!(
        "WITH {BESIDE} AS (SELECT {} FROM {all}{filter} FOR UPDATE OF {own}), {WROTE} AS ({} RETURNING {own}.*) SELECT DISTINCT ON ({once}) {} FROM {WROTE} JOIN {BESIDE} ON {}",
        kept.join(", "), crate::text::sql(&stmt), items.join(", "), on(WROTE)
    );
    let to = if matches!(stmt, Statement::Delete(_)) { crate::rights::Action::Delete } else { crate::rights::Action::Update };
    Ok(Some(Joined { with, to, headings: Arc::new(headings) }))
}

/// The table an UPDATE or DELETE writes, those it reads beside it, and its WHERE. None: it has none beside it, or says more than this module
/// reads (an ORDER BY, a LIMIT).
fn parts(stmt: &Statement) -> Option<(TableFactor, Vec<TableWithJoins>, Option<Expr>)> {
    match stmt {
        Statement::Update(u) if u.table.joins.is_empty() && u.order_by.is_empty() && u.limit.is_none() => {
            let (UpdateTableFromKind::AfterSet(from) | UpdateTableFromKind::BeforeSet(from)) = u.from.as_ref()?;
            Some((u.table.relation.clone(), from.clone(), u.selection.clone()))
        }
        Statement::Delete(d) if d.order_by.is_empty() && d.limit.is_none() => {
            let (ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t)) = &d.from;
            match t.as_slice() {
                [one] if one.joins.is_empty() => Some((one.relation.clone(), d.using.clone()?, d.selection.clone())),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The columns an UPDATE sets.
fn sets(stmt: &Statement) -> Vec<String> {
    let Statement::Update(u) = stmt else { return vec![] };
    let last = |n: &ObjectName| n.0.last().and_then(|p| p.as_ident()).map(ident);
    u.assignments.iter().flat_map(|a| match &a.target {
        ast::AssignmentTarget::ColumnName(n) => vec![last(n)],
        ast::AssignmentTarget::Tuple(all) => all.iter().map(last).collect(),
    }).flatten().collect()
}

/// What each table of a FROM may be called: its alias, or its name's last parts as written (`t`, `public.t`).
fn tables(from: &TableWithJoins) -> Vec<Vec<String>> { std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)).flat_map(called).collect() }

fn called(t: &TableFactor) -> Vec<Vec<String>> {
    match t {
        TableFactor::Table { alias: Some(a), .. } | TableFactor::Derived { alias: Some(a), .. } | TableFactor::Function { alias: Some(a), .. } | TableFactor::UNNEST { alias: Some(a), .. } => vec![vec![ident(&a.name)]],
        TableFactor::Table { name, .. } => {
            let parts: Vec<String> = object(name).split('.').map(String::from).collect();
            (0..parts.len()).rev().map(|i| parts[i..].to_vec()).collect()
        }
        TableFactor::NestedJoin { alias: Some(a), .. } => vec![vec![ident(&a.name)]],
        TableFactor::NestedJoin { table_with_joins, alias: None } => tables(table_with_joins),
        _ => vec![],
    }
}

/// Has one of its tables no name, so that nothing can ask for its columns?
fn unnamed(from: &TableWithJoins) -> bool {
    std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation)).any(|t| match t {
        TableFactor::NestedJoin { table_with_joins, alias: None } => unnamed(table_with_joins),
        t => called(t).is_empty(),
    })
}

/// Does a join of it show a column of both tables once (`USING`, NATURAL)?
fn merges(from: &TableWithJoins) -> bool {
    from.joins.iter().any(|j| match &j.join_operator {
        ast::JoinOperator::Join(c) | ast::JoinOperator::Inner(c) | ast::JoinOperator::Left(c) | ast::JoinOperator::LeftOuter(c) | ast::JoinOperator::Right(c) | ast::JoinOperator::RightOuter(c) | ast::JoinOperator::FullOuter(c) => !matches!(c, ast::JoinConstraint::On(_) | ast::JoinConstraint::None),
        ast::JoinOperator::CrossJoin(_) => false,
        _ => true,
    })
}

/// Do the items show a column of the tables beside the written one?
fn shows(items: &[SelectItem], own: &[Vec<String>], columns: &[String], theirs: &[Vec<String>]) -> bool {
    let mut read = Read { own, columns, theirs, both: &[], item: false, inner: vec![], lambdas: vec![], twice: None, beside: vec![] };
    items.iter().any(|item| match item {
        SelectItem::Wildcard(_) => true,
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) => theirs.contains(&object(n).split('.').map(String::from).collect::<Vec<_>>()),
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
            read.asked(e);
            !read.beside.is_empty()
        }
        _ => false,
    })
}

fn expr(text: &str) -> Result<Expr> {
    match crate::parsed::generic(&format!("SELECT {text}"))?.pop() {
        Some(Statement::Query(q)) => match *q.body {
            SetExpr::Select(mut s) => match s.projection.pop() {
                Some(SelectItem::UnnamedExpr(e)) => Ok(e),
                _ => bail!("not an expression: {text}"),
            },
            _ => bail!("not an expression: {text}"),
        },
        _ => bail!("not an expression: {text}"),
    }
}

fn factor(name: &str) -> Result<TableFactor> {
    match crate::parsed::generic(&format!("SELECT * FROM {name}"))?.pop() {
        Some(Statement::Query(q)) => match *q.body {
            SetExpr::Select(mut s) => Ok(s.from.pop().context("a table")?.relation),
            _ => bail!("not a table: {name}"),
        },
        _ => bail!("not a table: {name}"),
    }
}

/// Reads an expression of the statement in the WITH: what it asks of the other tables is a column of the first part's rows (`beside`).
struct Read<'a> {
    /// What the written table may be called, and its columns.
    own: &'a [Vec<String>],
    columns: &'a [String],
    /// What the tables beside it may be called.
    theirs: &'a [Vec<String>],
    /// The columns that both have.
    both: &'a [&'a String],
    /// Is it a RETURNING's item, which reads the written table's own columns from the rows written? (A SET reads the table.)
    item: bool,
    /// What the FROM of each subquery around calls its tables, which mean those there.
    inner: Vec<Vec<Vec<String>>>,
    /// The parameters of each lambda around, which mean those there.
    lambdas: Vec<Vec<String>>,
    /// A bare name of a column that both have.
    twice: Option<String>,
    beside: Vec<Expr>,
}

impl Read<'_> {
    fn asked(&mut self, e: &Expr) -> Expr {
        let mut e = e.clone();
        let _ = crate::walk::visit_mut(&mut e, self);
        e
    }

    /// The column of the first part's rows that holds `e`.
    fn kept(&mut self, e: &Expr) -> Expr {
        let i = self.beside.iter().position(|b| b == e).unwrap_or_else(|| {
            self.beside.push(e.clone());
            self.beside.len() - 1
        });
        Expr::CompoundIdentifier(vec![Ident::new(BESIDE), Ident::new(format!("pondra_x{i}"))])
    }
}

/// The name of `names` that `parts` start with, by how many of them it takes.
fn led(names: &[Vec<String>], parts: &[Ident]) -> Option<usize> { names.iter().filter(|n| n.len() < parts.len() && n.iter().zip(parts).all(|(n, p)| *n == ident(p))).map(Vec::len).max() }

impl VisitorMut for Read<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        fn from(e: &SetExpr, out: &mut Vec<Vec<String>>) {
            match e {
                SetExpr::Select(s) => out.extend(s.from.iter().flat_map(tables)),
                SetExpr::SetOperation { left, right, .. } => [left, right].into_iter().for_each(|e| from(e, out)),
                _ => {}
            }
        }
        let mut names = vec![];
        from(&q.body, &mut names);
        self.inner.push(names);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.inner.pop();
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if matches!(e, Expr::Lambda(_)) {
            self.lambdas.pop();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::Lambda(l) = e {
            self.lambdas.push(l.params.iter().map(|p| ident(&p.name)).collect());
        }
        let wrote = |rest: &[Ident]| Expr::CompoundIdentifier(std::iter::once(Ident::new(WROTE)).chain(rest.iter().cloned()).collect());
        let read = match &*e {
            Expr::CompoundIdentifier(parts) if self.inner.iter().any(|names| led(names, parts).is_some()) => None,
            // (the table written, aliased, may stand beside itself by its name)
            Expr::CompoundIdentifier(parts) if led(self.theirs, parts).is_some() => Some(self.kept(&e.clone())),
            Expr::CompoundIdentifier(parts) => led(self.own, parts).filter(|_| self.item).map(|n| wrote(&parts[n..])),
            // (in a subquery, a bare name is its own tables' first; `SET n = DEFAULT` names no column)
            Expr::Identifier(i) if !self.inner.is_empty() || i.quote_style.is_none() && i.value.eq_ignore_ascii_case("default") => None,
            Expr::Identifier(i) => match ident(i) {
                name if self.lambdas.iter().any(|l| l.contains(&name)) => None,
                name if self.columns.contains(&name) => {
                    self.twice = self.twice.take().or(self.both.contains(&&name).then_some(name));
                    self.item.then(|| wrote(std::slice::from_ref(i)))
                }
                // (the table's own name: its whole row)
                name if self.own.iter().any(|n| *n == [name.as_str()]) && !self.theirs.iter().any(|n| *n == [name.as_str()]) => self.item.then(|| Expr::Identifier(Ident::new(WROTE))),
                _ => Some(self.kept(&e.clone())),
            },
            _ => None,
        };
        if let Some(read) = read {
            *e = read;
        }
        ControlFlow::Continue(())
    }
}
