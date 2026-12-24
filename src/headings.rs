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
use datafusion::sql::sqlparser::ast::{AccessExpr, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, SelectItem, SetExpr, SetQuantifier, Statement};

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
        let items: Vec<Heading> = list(&q.body)?.iter().map(heading).collect();
        let other = |h: &Heading| matches!(h, Heading::Column(_) | Heading::Text(_));
        items.iter().any(other).then(|| Arc::new(Headings(items)))
    }

    /// What tells two queries of one text by their headings: a front may write two spellings alike (`nvl(a, b)`, `ifnull(a, b)`).
    pub fn key(&self) -> String {
        let texts = self.0.iter().filter_map(|h| match h {
            Heading::Column(name) | Heading::Text(name) => Some(name.as_str()),
            Heading::Plan | Heading::Spread => None,
        });
        format!("{:?}", texts.collect::<Vec<_>>())
    }

    /// `schema` under these headings, no two alike (`1`, `1_1`: a JSON row is keyed by them). None: they are its own names, or
    /// the items don't fit its columns.
    fn schema(&self, schema: &Schema) -> Option<SchemaRef> {
        let spreads: Vec<bool> = self.0.iter().map(|h| *h == Heading::Spread).collect();
        let places = places(schema.fields().len(), &spreads)?;
        let wanted: Vec<Option<&String>> = schema.fields().iter().zip(places).map(|(f, place)| match &self.0[place?] {
            // (a field, which the plan names by its whole path: `t.s[f]`, `(s).f`)
            Heading::Column(name) => (f.name().ends_with(&format!("[{name}]")) || f.name().ends_with(&format!(".{name}"))).then_some(name),
            Heading::Text(text) => Some(text),
            Heading::Plan | Heading::Spread => None,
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

/// Which item of a list each of an answer's `columns` is, None for one that a spread covers (`spreads`: whether an item is any
/// number of columns). An item that is no spread is one column, and the spreads cover what those leave. None when the places
/// can't be known: a count that doesn't fit, or two runs of spreads with another item between them.
pub fn places(columns: usize, spreads: &[bool]) -> Option<Vec<Option<usize>>> {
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

/// The SELECT list that names a query's columns: a UNION's first; none BY NAME, which puts its sides together by theirs.
fn list(body: &SetExpr) -> Option<&[SelectItem]> {
    match body {
        SetExpr::Select(s) => Some(&s.projection),
        SetExpr::Query(q) => list(&q.body),
        SetExpr::SetOperation { set_quantifier: SetQuantifier::ByName | SetQuantifier::AllByName | SetQuantifier::DistinctByName, .. } => None,
        SetExpr::SetOperation { left, .. } => list(left),
        _ => None,
    }
}

/// `list`'s, to change.
fn list_mut(body: &mut SetExpr) -> Option<&mut Vec<SelectItem>> {
    list(body)?; // (none: as `list` says)
    match body {
        SetExpr::Select(s) => Some(&mut s.projection),
        SetExpr::Query(q) => list_mut(&mut q.body),
        SetExpr::SetOperation { left, .. } => list_mut(left),
        _ => None,
    }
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
fn made(stmts: &mut [Statement]) -> bool {
    let mut changed = false;
    for stmt in stmts {
        let query = match stmt {
            Statement::CreateTable(c) if c.columns.is_empty() => c.query.as_deref_mut(),
            Statement::CreateView(v) if v.columns.is_empty() => Some(&mut *v.query),
            _ => None,
        };
        changed |= query.and_then(|q| list_mut(&mut q.body)).is_some_and(|items| named(items));
    }
    changed
}

/// Does the door that makes a view of `query` name a column of it (`name_of`): made again at another, it may have another name.
#[cfg(feature = "lake")]
pub(crate) fn by_door(query: &datafusion::sql::sqlparser::ast::Query) -> bool {
    crate::pg_catalog::speaks() && list(&query.body).is_some_and(|items| items.iter().any(|i| matches!(heading(i), Heading::Text(_))))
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
        if spreads(e) || name == "count(*)" {
            continue; // (a struct's `unnest` is its fields; the plan's own name for it)
        }
        *item = SelectItem::ExprWithAlias { expr: e.clone(), alias: Ident::with_quote('"', name) };
        changed = true;
    }
    changed
}

/// May `e` be more columns than one: an `unnest`, of a struct.
fn spreads(e: &Expr) -> bool { matches!(e, Expr::Function(f) if called(f, "unnest")) }

/// `name`, or the first of `name_1`, `name_2`… that is not `taken`.
fn free(name: &str, taken: &HashSet<String>) -> String {
    std::iter::once(name.to_string()).chain((1..).map(|k| format!("{name}_{k}"))).find(|n| !taken.contains(n)).expect("a free name")
}

fn heading(item: &SelectItem) -> Heading {
    match item {
        SelectItem::ExprWithAlias { .. } => Heading::Plan,
        SelectItem::UnnamedExpr(e) if of_columns(e) => Heading::Spread,
        SelectItem::UnnamedExpr(e) => column(e).map_or_else(|| Heading::Text(crate::text::print(e)), Heading::Column),
        _ => Heading::Spread,
    }
}

/// The function that a front's text writes for another language's generator (Spark's `explode`, `sparksql/generate.rs`), which a
/// later pass writes as its columns, each with its name (`col`; `pos`, `col`).
pub(crate) const GENERATOR: &str = "spark_generator";

/// Is `e` a generator, or DuckDB's `COLUMNS(…)`, or an expression over one: as many columns as it finds.
fn of_columns(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |e| match e {
        Expr::Function(f) if called(f, "columns") || called(f, GENERATOR) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

fn called(f: &datafusion::sql::sqlparser::ast::Function, name: &str) -> bool { f.name.0.len() == 1 && f.name.0[0].as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case(name)) }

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
            ("CREATE TABLE m (a INT)", "CREATE TABLE m (a INT)"),
            ("SELECT a + 1 FROM t", "SELECT a + 1 FROM t"),
        ] {
            let mut stmts = crate::parsed::pondra(sql).unwrap();
            let changed = made(&mut stmts);
            assert_eq!((crate::text::print(&stmts[0]).as_str(), changed), (want, want != crate::text::print(&crate::parsed::pondra(sql).unwrap()[0])), "{sql}");
        }
    }
}
