//! The headings of an answer's columns: an item of a door's SELECT list that is no column and has no AS is headed by its own
//! text, as it was written (`1 + 1`, `sum(amount)`, `s[1]`), as DuckDB heads it. DataFusion heads it by its plan
//! (`Int64(1) + Int64(1)`, `sum(t.amount)`), which no one wrote. Only an answer's names change, where a door's query ends
//! (`App::run_query`): what is planned, kept or matched is as it was. The Postgres door names them as Postgres does
//! (`pg_names`), and a table made of a query, or a view's columns, keep the plan's names.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::physical_plan::{expressions::Column, projection::ProjectionExec, ExecutionPlan, PhysicalExpr};
use datafusion::sql::sqlparser::ast::{AccessExpr, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, SelectItem, SetExpr, SetQuantifier, Statement};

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
            let free = std::iter::once(name.clone()).chain((1..).map(|k| format!("{name}_{k}"))).find(|n| !taken.contains(n)).expect("a free name");
            taken.insert(free.clone());
            Arc::new(f.as_ref().clone().with_name(free))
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

fn heading(item: &SelectItem) -> Heading {
    match item {
        SelectItem::ExprWithAlias { .. } => Heading::Plan,
        SelectItem::UnnamedExpr(e) if of_columns(e) => Heading::Spread,
        SelectItem::UnnamedExpr(e) => column(e).map_or_else(|| Heading::Text(crate::text::print(e)), Heading::Column),
        _ => Heading::Spread,
    }
}

/// Is `e` DuckDB's `COLUMNS(…)`, or an expression over one: as many columns as it finds.
fn of_columns(e: &Expr) -> bool {
    crate::walk::visit_expressions(e, |e| match e {
        Expr::Function(f) if called(f, "columns") => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    }).is_break()
}

fn called(f: &datafusion::sql::sqlparser::ast::Function, name: &str) -> bool { f.name.0.len() == 1 && f.name.0[0].as_ident().is_some_and(|i| i.value.eq_ignore_ascii_case(name)) }

/// The name of the column that `e` is, or of the field of one, or of the measure (`MEASURE(revenue)`); a cast of it has its name.
fn column(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(ident(i)),
        Expr::CompoundIdentifier(parts) => parts.last().map(ident),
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
}
