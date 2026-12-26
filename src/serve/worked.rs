//! What a statement makes of a few rows of one table: a bill's total (`SELECT sum(amount) FROM lines WHERE bill = 7`), or a customer's
//! orders counted by their status. Its rows are found as a point's by another column are (`by_column`), and the rest of it, the
//! statement without its WHERE, is planned once over rows of their columns, kept, and run over each statement's own.
//!
//! The plan is kept as a view's over a flush's rows is (`fresh`). It is of a text and the columns it reads, never of a session or user: so
//! this takes the functions of `KNOWN` alone, whose values are their arguments' and nothing else's, and a statement of a session in the
//! lake's own settings (`statement::worked`).

use super::{column, point_asked, Point, Read};
use crate::headings::Headings;
use crate::ledger::Charged;
use crate::store::{Lake, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::sql::sqlparser::ast::{DataType, Expr, FunctionArguments, Ident, ObjectName, Query, SelectItem, SetExpr, Statement, TableAlias, TableFactor, Value};
use std::ops::ControlFlow;
use std::sync::Arc;

/// The functions it takes, each the same for the same arguments whoever asks, whenever.
const KNOWN: [&str; 24] = [
    "abs", "avg", "bool_and", "bool_or", "btrim", "ceil", "ceiling", "char_length", "coalesce", "count", "every", "floor", "greatest", "least", "length", "lower",
    "max", "min", "nullif", "round", "sum", "trim", "trunc", "upper",
];

/// A statement worked out over the few rows its WHERE asks for.
pub struct Worked {
    /// The rows it reads: every column its rest names, of those that meet the WHERE.
    pub rows: Arc<Point>,
    read: SchemaRef, // (those columns as a scan reads them, which a plan of the whole statement is made over)
    rest: String,    // (its table written as the lake calls it)
    headings: Option<Arc<Headings>>,
}

impl Worked {
    /// `stmt`, a SELECT of `read`'s table alone, if it is one: rows asked for by another column than the key, and nothing in the rest of it but
    /// the table's columns, constants and what is worked out from them.
    pub(super) fn of(read: Read, stmt: &Statement, filter: &Expr) -> Option<Worked> {
        let Statement::Query(q) = stmt else { return None };
        let Read { table, from, meta } = read;
        let asked = point_asked(&meta, &from, filter)?;
        if !asked.key.is_empty() {
            return None;
        }
        let mut rest = q.clone();
        let SetExpr::Select(s) = rest.body.as_mut() else { return None };
        s.selection = None;
        let [t] = s.from.as_mut_slice() else { return None };
        let TableFactor::Table { name, alias, .. } = &mut t.relation else { return None };
        *name = ObjectName::from(table.split('.').map(|p| Ident::with_quote('"', p)).collect::<Vec<_>>());
        alias.get_or_insert_with(|| TableAlias { explicit: true, name: Ident::with_quote('"', from.last().cloned().unwrap_or_default()), columns: vec![], at: None });
        let mut columns = reads(&meta, &from, &rest)?;
        if columns.is_empty() {
            columns.push(meta.key.first()?.clone()); // (`count(*) * 2`: the rows are told by a column all the same)
        }
        let all = meta.read_schema().ok()?;
        let read = all.project(&columns.iter().map(|c| all.index_of(c)).collect::<std::result::Result<Vec<_>, _>>().ok()?).ok()?;
        let rows = Point::new(table, meta, columns.clone(), columns, asked, vec![]).ok()?;
        Some(Worked { rows: Arc::new(rows), read: Arc::new(read), rest: rest.to_string(), headings: Headings::of(std::slice::from_ref(stmt)) })
    }

    /// It, its rows asked for with `asked` in place of what they are.
    pub(super) fn with(&self, asked: super::Asked) -> Worked {
        Worked { rows: Arc::new(Point { asked, ..self.rows.as_ref().clone() }), read: self.read.clone(), rest: self.rest.clone(), headings: self.headings.clone() }
    }

    pub(super) fn bytes(&self) -> usize { self.rows.bytes() + super::schema_bytes(&self.read) + self.rest.len() }

    /// Its answer, of the rows found. None: its working out went wrong, which a plan of the whole of it says as it would (so a statement that
    /// always fails, a cast of a text that is no number, is worked out twice each time).
    pub async fn over(&self, lake: &Lake, rows: RecordBatch) -> Result<Option<RecordBatch>> {
        let rests = lake.state::<Rests>()?;
        let Ok((schema, out)) = crate::fresh::run_in(&rests.0, lake, &self.rows.table, (self.read.clone(), &[rows]), &self.rest, "", Ok).await else { return Ok(None) };
        let answer = concat_batches(&schema, &out)?;
        Ok(match &self.headings { Some(h) => h.on(vec![answer]).pop(), None => Some(answer) })
    }
}

/// The columns of `meta`'s table that `rest` names, each once. None: something in it that isn't a column, a constant or worked out from
/// them alone (`KNOWN`), or that is told a value with the statement (`$1`).
fn reads(meta: &TableMeta, from: &[String], rest: &Query) -> Option<Vec<String>> {
    let SetExpr::Select(s) = rest.body.as_ref() else { return None };
    let called = |i: &SelectItem| match i { SelectItem::ExprWithAlias { alias, .. } => Some(crate::text::ident(alias)), _ => None };
    let shown: Vec<String> = s.projection.iter().filter_map(called).collect();
    if !s.projection.iter().all(|i| matches!(i, SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. })) {
        return None;
    }
    let mut columns: Vec<String> = vec![];
    let walked = crate::walk::visit_expressions(rest, |e| {
        let taken = match e {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => column(from, e).is_some_and(|c| {
                let stored = c != "_deleted" && meta.columns().any(|(n, _)| n == c);
                if stored && !columns.contains(&c) {
                    columns.push(c.clone());
                }
                stored || (matches!(e, Expr::Identifier(_)) && shown.contains(&c)) // (`ORDER BY total`: the answer's own)
            }),
            Expr::Function(f) => {
                let [name] = f.name.0.as_slice() else { return ControlFlow::Break(()) };
                let known = name.as_ident().is_some_and(|n| n.quote_style.is_none() && KNOWN.contains(&n.value.to_ascii_lowercase().as_str()));
                known && f.over.is_none() && f.within_group.is_empty() && matches!(f.args, FunctionArguments::List(_))
            }
            Expr::Value(v) => !matches!(v.value, Value::Placeholder(_)),
            Expr::Cast { data_type, .. } => !matches!(data_type, DataType::Custom(..) | DataType::Regclass), // (a type or a table's number: the catalog's to say)
            Expr::BinaryOp { .. } | Expr::UnaryOp { .. } | Expr::Nested(_) | Expr::Case { .. } | Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::Between { .. } | Expr::InList { .. }
            | Expr::Floor { .. } | Expr::Ceil { .. } | Expr::Trim { .. } => true,
            _ => false,
        };
        if taken { ControlFlow::Continue(()) } else { ControlFlow::Break(()) }
    });
    walked.is_continue().then_some(columns)
}

/// The plans of what statements make of the rows found, kept to run again: apart from the views' (`fresh::Plans`), so that many texts of
/// these never push out one of theirs.
pub struct Rests(Arc<crate::fresh::Kept>);

impl crate::lake_state::LakeState for Rests {
    const NAME: &'static str = "found_rests";
    const ABOUT: &'static str = "the plans of what statements make of a few rows found, kept to run again";

    fn make() -> Self { Rests(Arc::new(crate::fresh::kept())) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self.0.clone()) }
}
