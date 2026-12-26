//! The headings of an answer's columns: an item of a door's SELECT list that is no column and has no AS is headed by its own
//! text, as it was written (`1 + 1`, `sum(amount)`, `s[1]`), as DuckDB heads it. DataFusion heads it by its plan
//! (`Int64(1) + Int64(1)`, `sum(t.amount)`), which no one wrote. Only an answer's names change, where a door's query ends
//! (`App::run_query`): what is planned, kept or matched is as it was. The Postgres door names them as Postgres does
//! (`pg_names`). The columns of a table or a view made of a query are named the same way, each by an AS that the front puts
//! into the statement (`tree_pass`).

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::physical_plan::{expressions::Column, projection::ProjectionExec, ExecutionPlan, PhysicalExpr};
use datafusion::sql::sqlparser::ast::{AccessExpr, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, Query, SelectItem, SetExpr, SetQuantifier, Statement};

use crate::text::ident;

/// How an item of a SELECT list is headed.
#[derive(Debug, Clone, PartialEq)]
enum Heading {
    /// As the plan names it: an item with an AS.
    Plan,
    /// As the plan names this column (`a`, or `a_1` for the second `a`), and a field of one by its own name.
    Column(String),
    /// By its own text.
    Text(String),
    /// An `unnest`: a list's by its own text, a struct's as the plan names its fields.
    Unnest(String),
    /// Any number of columns (`*`, `COLUMNS(…)`), as the plan names them.
    Spread,
}

/// The headings of a query's columns, item by item.
#[derive(Debug, PartialEq)]
pub struct Headings(Vec<Heading>);

impl Headings {
    /// Those of a script's one statement, a query. None: its plan's names are its headings.
    pub fn of(stmts: &[Statement]) -> Option<Arc<Headings>> {
        let [Statement::Query(q)] = stmts else { return None };
        let items: Vec<Heading> = list(q)?.iter().map(heading).collect();
        let other = |h: &Heading| matches!(h, Heading::Column(_) | Heading::Text(_) | Heading::Unnest(_));
        items.iter().any(other).then(|| Arc::new(Headings(items)))
    }

    /// What tells two queries of one text by their headings: a front may write two spellings alike (`nvl(a, b)`, `ifnull(a, b)`).
    pub fn key(&self) -> String {
        let texts = self.0.iter().filter_map(|h| match h {
            Heading::Column(name) | Heading::Text(name) | Heading::Unnest(name) => Some(name.as_str()),
            Heading::Plan | Heading::Spread => None,
        });
        format!("{:?}", texts.collect::<Vec<_>>())
    }

    /// `schema` under these headings, no two alike (`1`, `1_1`: a JSON row is keyed by them). None: they are its own names, or
    /// the items don't fit its columns.
    fn schema(&self, schema: &Schema) -> Option<SchemaRef> {
        let widths: Vec<Width> = self.0.iter().map(|h| match h {
            Heading::Spread => Width::Any,
            Heading::Unnest(_) => Width::Unnest,
            Heading::Plan | Heading::Column(_) | Heading::Text(_) => Width::One,
        }).collect();
        let places = places(schema, &widths)?;
        let wanted: Vec<Option<&str>> = schema.fields().iter().zip(places).map(|(f, place)| match place.map(|i| &self.0[i]) {
            // (a field, which the plan names by its whole path: `t.s[f]`, `(s).f`)
            Some(Heading::Column(name)) => (f.name().ends_with(&format!("[{name}]")) || f.name().ends_with(&format!(".{name}"))).then_some(name.as_str()),
            Some(Heading::Text(text) | Heading::Unnest(text)) => Some(text.as_str()),
            Some(Heading::Plan | Heading::Spread) => None,
            // (a struct's, unnested by `recursive := true`: `pondra_unnest_deep(t.s).f`)
            None => f.name().strip_prefix("pondra_unnest_deep(").and_then(|n| n.rsplit_once(").")).map(|(_, field)| field),
        }).collect();
        let mut taken: HashSet<String> = schema.fields().iter().zip(&wanted).filter(|(_, w)| w.is_none()).map(|(f, _)| f.name().clone()).collect();
        let fields: Vec<Arc<Field>> = schema.fields().iter().zip(wanted).map(|(f, wanted)| {
            let Some(name) = wanted else { return f.clone() };
            let name = free(name, &taken);
            taken.insert(name.clone());
            Arc::new(f.as_ref().clone().with_name(name))
        }).collect();
        let same = fields.iter().zip(schema.fields()).all(|(new, old)| new.name() == old.name());
        (!same).then(|| Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())))
    }

    /// An answer's schema under these headings.
    pub fn of_schema(&self, schema: SchemaRef) -> SchemaRef { self.schema(&schema).unwrap_or(schema) }

    /// An answer's batches under these headings.
    pub fn on(&self, batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
        let Some(schema) = batches.first().and_then(|b| self.schema(b.schema_ref())) else { return batches };
        batches.into_iter().map(|b| {
            let rows = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            RecordBatch::try_new_with_options(schema.clone(), b.columns().to_vec(), &rows).unwrap_or(b)
        }).collect()
    }

    /// `plan` with its columns under these headings, for an answer that goes to its door as the plan makes it.
    pub fn over(&self, plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let from = plan.schema();
        let Some(to) = self.schema(&from) else { return plan };
        let columns = from.fields().iter().zip(to.fields()).enumerate();
        let columns = columns.map(|(i, (f, t))| (Arc::new(Column::new(f.name(), i)) as Arc<dyn PhysicalExpr>, t.name().clone()));
        ProjectionExec::try_new(columns, plan.clone()).map_or(plan, |p| Arc::new(p))
    }
}

/// How many columns an item of a SELECT list is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Width {
    One,
    /// Any number: a `*`, `COLUMNS(…)`.
    Any,
    /// A list's `unnest`, one column, or a struct's, one for each field: the plan's names tell which.
    Unnest,
}

/// Which item of a list (`items`: how many columns each is) each of an answer's columns is, None for one that is of a spread.
/// None when the places can't be known (`placed`).
pub fn places(columns: &Schema, items: &[Width]) -> Option<Vec<Option<usize>>> {
    let n = columns.fields().len();
    // (the plan names a list's `unnest` by its call, `UNNEST(t.l)`, as these headings do, `(unnest(l))`: the Postgres port places an
    // answer that has them already. A struct's has the names of the struct's fields)
    let called = |f: &Field| f.name().trim_start_matches(['(', '"']).split_at_checked(6).is_some_and(|(n, rest)| n.eq_ignore_ascii_case("unnest") && rest.starts_with(['(', '"']));
    let lists = |p: &Vec<Option<usize>>| p.iter().zip(columns.fields()).all(|(place, f)| place.is_none_or(|i| items[i] != Width::Unnest || called(f)));
    let spreads = |of: &dyn Fn(Width) -> bool| items.iter().map(|w| of(*w)).collect::<Vec<bool>>();
    placed(n, &spreads(&|w| w == Width::Any)).filter(lists).or_else(|| placed(n, &spreads(&|w| w != Width::One)))
}

/// `places` where an item is a spread or one column: an item that is no spread is one column, and the spreads cover what those
/// leave. None for a count that doesn't fit, or two runs of spreads with another item between them.
fn placed(columns: usize, spreads: &[bool]) -> Option<Vec<Option<usize>>> {
    // (a run of spreads starts at a spread that is first or follows another item)
    let runs = spreads.windows(2).filter(|w| matches!(w, [false, true])).count() + usize::from(spreads.first() == Some(&true));
    let width = columns.checked_sub(spreads.iter().filter(|s| !**s).count())?;
    if runs > 1 || (runs == 0 && width != 0) {
        return None;
    }
    let mut out = Vec::with_capacity(columns);
    for (i, spread) in spreads.iter().enumerate() {
        match spread {
            false => out.push(Some(i)),
            true if i == 0 || !spreads[i - 1] => out.extend(std::iter::repeat_n(None, width)),
            true => {}
        }
    }
    Some(out)
}

/// The headings of a statement by its text: its parse's, which its statement keeps for its plan. None too for a text whose parse
/// isn't kept: it is not parsed once more for this.
pub fn written(sql: &str) -> Option<Arc<Headings>> {
    if !crate::parsed::keeps(sql) {
        return None;
    }
    Headings::of(crate::parsed::shared(sql).as_ref().as_ref().ok()?)
}

/// The SELECT list that names a query's columns: a UNION's first; none BY NAME, which puts its sides together by theirs, and
/// none before a pipe (`|> SELECT …`), whose columns may be others.
fn list(q: &Query) -> Option<&[SelectItem]> {
    fn of(body: &SetExpr) -> Option<&[SelectItem]> {
        match body {
            SetExpr::Select(s) => Some(&s.projection),
            SetExpr::Query(q) => list(q),
            SetExpr::SetOperation { set_quantifier: SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName, .. } => None,
            SetExpr::SetOperation { left, .. } => of(left),
            _ => None,
        }
    }
    if q.pipe_operators.is_empty() { of(&q.body) } else { None }
}

/// `list`'s, to change.
fn list_mut(q: &mut Query) -> Option<&mut Vec<SelectItem>> {
    fn of(body: &mut SetExpr) -> Option<&mut Vec<SelectItem>> {
        match body {
            SetExpr::Select(s) => Some(&mut s.projection),
            SetExpr::Query(q) => of(&mut q.body),
            SetExpr::SetOperation { left, .. } => of(left),
            _ => None,
        }
    }
    list(q)?; // (none: as `list` says)
    of(&mut q.body)
}

/// The look of `tree_pass`: a CREATE with a SELECT in it.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "headings.made", order: 3, words: vec!["^create"], marks: vec![], literals: false, run: crate::passes::Run::Wants(made_of_a_query) }
}

fn made_of_a_query(sql: &str) -> bool {
    crate::text::first_word(sql).get(..6).is_some_and(|w| w.eq_ignore_ascii_case("create")) && crate::text::contains_any_ci(sql, &["select"])
}

/// The front's tree pass of this module (`front::Trees`), before any that writes an item otherwise.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "headings.made", order: 1, looks: &["headings.made"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    Box::pin(std::future::ready(Ok(made(stmts))))
}

/// The columns of each table and view that `stmts` make of a query named (`named`). Whether any was.
pub(crate) fn made(stmts: &mut [Statement]) -> bool {
    stmts.iter_mut().fold(false, |changed, stmt| items_made(stmt).is_some_and(|items| named(items)) || changed)
}

/// The SELECT list that names the columns of a table or a view that `stmt` makes of a query with no list of its own.
fn items_made(stmt: &mut Statement) -> Option<&mut Vec<SelectItem>> {
    let query = match stmt {
        Statement::CreateTable(c) if c.columns.is_empty() => c.query.as_deref_mut(),
        Statement::CreateView(v) if v.columns.is_empty() => Some(&mut *v.query),
        _ => None,
    };
    query.and_then(list_mut)
}

/// The names `made` gave the columns of `stmt`, given to those of `again`, the same statement read with its names in lower case.
pub(crate) fn kept(stmt: &mut Statement, again: &mut Statement) {
    for (was, now) in items_made(stmt).into_iter().flatten().zip(items_made(again).into_iter().flatten()) {
        if let (SelectItem::ExprWithAlias { alias, .. }, SelectItem::UnnamedExpr(expr)) = (was, &*now) {
            *now = SelectItem::ExprWithAlias { expr: expr.clone(), alias: alias.clone() };
        }
    }
}

/// Does the door that makes a view of `query` name a column of it (`name_of`): made again at another, it may have another name.
#[cfg(feature = "lake")]
pub(crate) fn by_door(query: &Query) -> bool {
    crate::pg_catalog::speaks() && list(query).is_some_and(|items| items.iter().any(|i| matches!(heading(i), Heading::Text(_))))
}

/// The name of an expression `e` whose text is `text`: that, or what a Postgres client expects of it (`sum`, `?column?`).
fn name_of(e: &Expr, text: String) -> String {
    #[cfg(feature = "lake")]
    if crate::pg_catalog::speaks() {
        return Some(crate::pg_names::colname(e)).filter(|name| !name.is_empty()).unwrap_or(text); // (none: one only its table tells)
    }
    let _ = e;
    text
}

/// `sql`, a query's text, with its columns named as a table's made of it would be: what DESCRIBE and SUMMARIZE name them.
/// `sql` as it is where nothing is named, or it is no plain query.
pub(crate) fn spelled(sql: &str) -> String {
    let Ok(mut stmts) = crate::parsed::generic(sql) else { return sql.to_string() };
    let query = match stmts.as_mut_slice() {
        [Statement::Query(q)] => list_mut(q).is_some_and(|items| named(items)),
        _ => false,
    };
    if query { crate::text::print(&stmts[0]) } else { sql.to_string() }
}

/// Are two views' queries one, but for the names `named` gave their columns: a door's own, or none by an earlier build?
#[cfg(feature = "lake")]
pub(crate) fn same(old: &str, new: &str) -> bool { old == new || unnamed(old).is_some_and(|old| unnamed(new) == Some(old)) }

/// `sql`, a query's text, its names read in lower case (`text::folded`), without those that `named` gives its columns, at
/// whichever door it did. None: no plain query.
#[cfg(feature = "lake")]
fn unnamed(sql: &str) -> Option<String> {
    let mut stmts = crate::parsed::generic(crate::text::folded(sql).as_deref().unwrap_or(sql)).ok()?;
    let [Statement::Query(q)] = stmts.as_mut_slice() else { return None };
    for item in list_mut(q)? {
        if let SelectItem::ExprWithAlias { expr, alias } = item {
            let numbered = |k: &str| k.is_empty() || k.strip_prefix('_').is_some_and(|k| k.bytes().all(|b| b.is_ascii_digit()));
            let given = |name: String| alias.quote_style == Some('"') && alias.value.get(..name.len()).is_some_and(|k| k.eq_ignore_ascii_case(&name)) && numbered(&alias.value[name.len()..]);
            if given(crate::text::print(expr)) || given(crate::pg_names::colname(expr)) {
                *item = SelectItem::UnnamedExpr(expr.clone());
            }
        }
    }
    Some(crate::text::print(&stmts[0]))
}

/// Gives each item its heading with an AS, where the plan would name it otherwise: an expression by its text, no two alike.
fn named(items: &mut [SelectItem]) -> bool {
    let headings: Vec<Heading> = items.iter().map(heading).collect();
    let mut taken: HashSet<String> = items.iter().zip(&headings).filter_map(|(item, h)| match (item, h) {
        (SelectItem::ExprWithAlias { alias, .. }, _) => Some(ident(alias)),
        (_, Heading::Column(name)) => Some(name.clone()),
        _ => None,
    }).collect();
    let mut changed = false;
    for (item, heading) in items.iter_mut().zip(headings) {
        let (SelectItem::UnnamedExpr(e), Heading::Text(text)) = (&*item, heading) else { continue };
        let name = free(&name_of(e, text), &taken);
        taken.insert(name.clone());
        if name == "count(*)" {
            continue; // (the plan's own name for it)
        }
        *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', name) };
        changed = true;
    }
    changed
}

/// Is `e` an `unnest`: of a struct, more columns than one.
pub(crate) fn unnests(e: &Expr) -> bool {
    match e {
        Expr::Nested(e) => unnests(e),
        Expr::Function(f) => called(f, "unnest"),
        _ => false,
    }
}

/// `name`, or the first of `name_1`, `name_2`… that is not `taken`.
fn free(name: &str, taken: &HashSet<String>) -> String {
    std::iter::once(name.to_string()).chain((1..).map(|k| format!("{name}_{k}"))).find(|n| !taken.contains(n)).expect("a free name")
}

fn heading(item: &SelectItem) -> Heading {
    match item {
        SelectItem::ExprWithAlias { .. } => Heading::Plan,
        SelectItem::UnnamedExpr(e) if of_columns(e) => Heading::Spread,
        SelectItem::UnnamedExpr(e) if unnests(e) => Heading::Unnest(crate::text::print(e)),
        SelectItem::UnnamedExpr(e) => column(e).map_or_else(|| Heading::Text(crate::text::print(e)), Heading::Column),
        _ => Heading::Spread,
    }
}

/// The function that a front's text writes for another language's generator (Spark's `explode`, `sparksql/generate.rs`), which a
/// later pass writes as its columns, each with its name (`col`; `pos`, `col`).
pub(crate) const GENERATOR: &str = "spark_generator";

/// Is `e` a generator, or DuckDB's `COLUMNS(…)`, or an expression over one: as many columns as it finds.
pub(crate) fn of_columns(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |e| match e {
        Expr::Function(f) if called(f, "columns") || called(f, GENERATOR) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

pub(crate) fn called(f: &datafusion::sql::sqlparser::ast::Function, name: &str) -> bool { f.name.0.len() == 1 && f.name.0[0].as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case(name)) }

/// The name of the column that `e` is, or of the field of one, or of the measure (`MEASURE(revenue)`); a cast of it has its name.
fn column(e: &Expr) -> Option<String> {
    if let Some(name) = crate::text::column_of(e) {
        return Some(ident(name));
    }
    match e {
        Expr::CompoundFieldAccess { access_chain, .. } => match access_chain.last() {
            Some(AccessExpr::Dot(Expr::Identifier(i))) => Some(ident(i)),
            _ => None,
        },
        Expr::Nested(e) | Expr::Cast { expr: e, .. } => column(e),
        Expr::Function(f) if called(f, "measure") => match &f.args {
            FunctionArguments::List(l) => match l.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(e))] => column(e),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::DataType;

    /// Each statement, the plan's names for it, and its headings.
    #[test]
    fn an_item_is_headed_as_it_was_written() {
        let cases: &[(&str, &[&str], &[&str])] = &[
            ("SELECT 1 + 1", &["Int64(1) + Int64(1)"], &["1 + 1"]),
            ("SELECT 'a', upper('x')", &["Utf8(\"a\")", "upper(Utf8(\"x\"))"], &["'a'", "upper('x')"]),
            ("SELECT a, sum(b) FROM t GROUP BY a", &["a", "sum(t.b)"], &["a", "sum(b)"]),
            ("SELECT a AS x, a + 1 FROM t", &["x", "t.a + Int64(1)"], &["x", "a + 1"]),
            ("SELECT a::text, t.a, (a) FROM t", &["a", "a_1", "a_2"], &["a", "a_1", "a_2"]), // (a column's cast has its name, and the plan tells three of one name apart)
            ("SELECT st.f, (st).g, st.h.i FROM t", &["t.st[f]", "(st).g", "t.st[h][i]"], &["f", "g", "i"]),
            ("SELECT t.user FROM t", &["user"], &["user"]), // (which the parser reads as a call of `user`)
            ("SELECT l[1], j->'k' FROM t", &["t.l[Int64(1)]", "j -> 'k'"], &["l[1]", "j -> 'k'"]),
            ("SELECT x::int, * FROM t", &["x::INT", "x"], &["x::INT", "x"]), // (named so beside a column of its name: `friendly`)
            ("SELECT 1, 1, 1", &["Int64(1)", "1", "1_1"], &["1", "1_1", "1_2"]),
            ("SELECT a + 1, * FROM t", &["t.a + Int64(1)", "a", "b"], &["a + 1", "a", "b"]),
            ("SELECT *, a + 1 FROM t", &["a", "a + 1", "t.a + Int64(1)"], &["a", "a + 1", "a + 1_1"]), // (a table's own column of that name keeps it)
            ("SELECT 1 UNION ALL SELECT 2", &["Int64(1)"], &["1"]),
            ("SELECT MEASURE(revenue) FROM v", &["revenue"], &["revenue"]),
            // (as the plan names them: sides put together by name, columns found by COLUMNS, no list, lists that don't fit)
            ("SELECT 1 UNION ALL BY NAME SELECT 2", &["Int64(1)"], &["Int64(1)"]),
            ("SELECT max(COLUMNS(*)) FROM t", &["a", "b"], &["a", "b"]),
            ("SELECT a + 1, spark_generator('explode', make_array(), l) FROM t", &["t.a + Int64(1)", "col"], &["a + 1", "col"]),
            ("VALUES (1)", &["column1"], &["column1"]),
            // (a list's unnest is a column, a struct's its fields)
            ("SELECT unnest(l), a + 1, * FROM t", &["UNNEST(t.l)", "t.a + Int64(1)", "a"], &["unnest(l)", "a + 1", "a"]),
            ("SELECT *, (unnest(l)) FROM t", &["a", "UNNEST(t.l)"], &["a", "(unnest(l))"]),
            ("SELECT unnest(s), a + 1 FROM t", &["x", "y", "t.a + Int64(1)"], &["x", "y", "a + 1"]),
            ("SELECT unnest(s), a + 1 FROM t", &["x", "t.a + Int64(1)"], &["x", "a + 1"]),
            ("SELECT unnest(s), a + 1, * FROM t", &["x", "y", "t.a + Int64(1)", "a"], &["x", "y", "t.a + Int64(1)", "a"]),
            (
                "SELECT unnest(s, recursive := true), upper(a) FROM t",
                &["pondra_unnest_deep(t.s).x", "pondra_unnest_deep(t.s).y", "upper(t.a)"],
                &["x", "y", "upper(a)"],
            ),
            ("SELECT unnest(l, recursive := true), a + 1 FROM t", &["UNNEST(pondra_unnest_deep(t.l))", "t.a + Int64(1)"], &["unnest(l, recursive := true)", "a + 1"]),
            ("SELECT *, unnest(s), a + 1 FROM t", &["a", "x", "y", "t.a + Int64(1)"], &["a", "x", "y", "a + 1"]),
            // (a pipe's columns are its own)
            ("SELECT a + 1, b FROM t |> SELECT b, 7 AS y", &["b", "y"], &["b", "y"]),
            ("(SELECT a + 1 FROM t |> SELECT 5 AS z)", &["z"], &["z"]),
            ("SELECT 1 + 1", &["one", "two"], &["one", "two"]),
            ("SELECT *, 1 + 1, * FROM t", &["a", "Int64(1) + Int64(1)", "a_1"], &["a", "Int64(1) + Int64(1)", "a_1"]),
        ];
        for (sql, plan, want) in cases {
            let schema = Arc::new(Schema::new(plan.iter().map(|n| Field::new(*n, DataType::Int64, true)).collect::<Vec<_>>()));
            let batch = RecordBatch::new_empty(schema);
            let got = match Headings::of(&crate::parsed::pondra(sql).unwrap()) {
                Some(h) => h.on(vec![batch]),
                None => vec![batch],
            };
            assert_eq!(got[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), *want, "{sql}");
        }
    }

    /// A view asked again is the one there is, whichever door or build named its columns.
    #[cfg(feature = "lake")]
    #[test]
    fn two_queries_that_differ_in_made_names_alone_are_the_same() {
        let old = "SELECT k, sum(v), 1 + 1, 1 + 1 FROM t GROUP BY k";
        let here = "SELECT k, sum(v) AS \"sum(v)\", 1 + 1 AS \"1 + 1\", 1 + 1 AS \"1 + 1_1\" FROM t GROUP BY k";
        let postgres = "SELECT k, sum(v) AS \"sum\", 1 + 1 AS \"?column?\", 1 + 1 AS \"?column?_1\" FROM t GROUP BY k";
        assert_eq!(spelled(old), here);
        for (a, b) in [(old, here), (here, old), (old, postgres), (here, postgres), (here, here)] {
            assert!(same(a, b), "{a} | {b}");
        }
        assert!(same("SELECT K, Sum(V) FROM t GROUP BY K", "SELECT k, sum(v) AS \"Sum(V)\" FROM t GROUP BY k"));
        for other in ["SELECT k, sum(v) AS total, 1 + 1, 1 + 1 FROM t GROUP BY k", "SELECT k, sum(v), 1 + 1, 1 + 2 FROM t GROUP BY k", "SELECT k, sum(v), 1 + 1, 1 + 1 FROM t WHERE v > 0 GROUP BY k"] {
            assert!(!same(here, other), "{other}");
        }
    }

    /// The columns of a table and a view made of a query, each named with an AS.
    #[test]
    fn a_made_tables_columns_are_named_as_they_were_written() {
        for (sql, want) in [
            ("CREATE TABLE m AS SELECT a, sum(b), 1+1, 1 + 1, count(*), a::text, b AS x FROM t", "CREATE TABLE m AS SELECT a, sum(b) AS \"sum(b)\", 1 + 1 AS \"1 + 1\", 1 + 1 AS \"1 + 1_1\", count(*), a::TEXT, b AS x FROM t"),
            ("CREATE VIEW m AS (SELECT a + 1 FROM t UNION ALL SELECT 2 + 2)", "CREATE VIEW m AS (SELECT a + 1 AS \"a + 1\" FROM t UNION ALL SELECT 2 + 2)"),
            ("CREATE MATERIALIZED VIEW m AS SELECT upper('a\"b')", "CREATE MATERIALIZED VIEW m AS SELECT upper('a\"b') AS \"upper('a\"\"b')\""),
            // (as they are: names of its own, a column's, a struct's fields, no query)
            ("CREATE VIEW m (x) AS SELECT a + 1 FROM t", "CREATE VIEW m (x) AS SELECT a + 1 FROM t"),
            ("CREATE TABLE m AS SELECT spark_generator('explode', make_array(), l) FROM t", "CREATE TABLE m AS SELECT spark_generator('explode', make_array(), l) FROM t"),
            ("CREATE VIEW m AS SELECT t.user FROM t", "CREATE VIEW m AS SELECT t.user FROM t"),
            ("CREATE TABLE m AS SELECT unnest(s), * FROM t", "CREATE TABLE m AS SELECT unnest(s), * FROM t"),
            ("CREATE TABLE m AS SELECT a + 1 FROM t |> SELECT 5 AS z", "CREATE TABLE m AS SELECT a + 1 FROM t |> SELECT 5 AS z"),
            ("CREATE TABLE m (a INT)", "CREATE TABLE m (a INT)"),
            ("SELECT a + 1 FROM t", "SELECT a + 1 FROM t"),
        ] {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let changed = made(&mut stmts);
            assert_eq!((crate::text::print(&stmts[0]).as_str(), changed), (want, want != crate::text::print(&crate::parsed::pondra(sql).unwrap()[0])), "{sql}");
        }
    }
}
