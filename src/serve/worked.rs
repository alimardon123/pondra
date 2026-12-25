//! What a statement makes of a few rows: a bill's total (`SELECT sum(amount) FROM lines WHERE bill = 7`), a customer's orders counted by
//! their status, or a bill's total by its products' prices. Its rows are found as a point's by another column are (`by_column`), with
//! those joined to them by key (`joined`), and the rest of it, the statement without what they were found by, is planned once over rows
//! of their columns as one table's, kept, and run over each statement's own.
//!
//! The plan is kept as a view's over a flush's rows is (`fresh`). It is of a text and the columns it reads, never of a session or user: so
//! this takes the functions of `KNOWN` alone, whose values are their arguments' and nothing else's, and a statement of a session in the
//! lake's own settings (`statement::worked`).

use super::joined::{all, place, Way};
use super::{Asked, Plan, Point, Read};
use crate::headings::Headings;
use crate::ledger::Charged;
use crate::store::Lake;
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
    /// The rows it reads (`Point`, `Joined`): every column its rest names, of those that meet what of the WHERE a point can ask.
    pub rows: Plan,
    read: SchemaRef, // (those columns as a scan reads them, which a plan of the whole statement is made over)
    rest: String,    // (what it makes of them, its first table's name standing for them)
    headings: Option<Arc<Headings>>,
}

impl Worked {
    /// `stmt`, a SELECT of the tables read by `way`, if it is one: rows of one table asked for by another column than its key, or rows joined,
    /// and nothing in the rest of it but the tables' columns, constants and what is worked out from them.
    pub(super) fn of(way: &Way, stmt: &Statement) -> Result<Option<Worked>> {
        let (Statement::Query(q), alone) = (stmt, way.reads.len() == 1) else { return Ok(None) };
        if alone && !way.asked[0].key.is_empty() {
            return Ok(None);
        }
        let mut rest = q.as_ref().clone();
        let Some((columns, called)) = over_rows(&way.reads, &way.left, &mut rest) else { return Ok(None) };
        let (rows, read) = if alone {
            let Read { table, meta, .. } = &way.reads[0];
            let whole = meta.read_schema()?;
            let read = whole.project(&called.iter().map(|c| whole.index_of(c)).collect::<std::result::Result<Vec<_>, _>>()?)?;
            let Ok(point) = Point::new(table.clone(), meta.clone(), called.clone(), called, way.asked[0].clone(), vec![]) else { return Ok(None) };
            (Plan::Point(Arc::new(point)), Arc::new(read))
        } else {
            let Some(joined) = way.giving(columns, called, vec![], (None, None))? else { return Ok(None) };
            let read = joined.schema();
            (Plan::Joined(Arc::new(joined)), read)
        };
        Ok(Some(Worked { rows, read, rest: rest.to_string(), headings: Headings::of(std::slice::from_ref(stmt)) }))
    }

    /// It, its rows asked for with `asked` in place of what they are.
    pub(super) fn with(&self, asked: Asked) -> Worked { Worked { rows: self.rows.with(asked), read: self.read.clone(), rest: self.rest.clone(), headings: self.headings.clone() } }

    pub(super) fn bytes(&self) -> usize { self.rows.bytes() + super::schema_bytes(&self.read) + self.rest.len() }

    /// Its answer, of the rows found. None: its working out went wrong, which a plan of the whole of it says as it would (so a statement that
    /// always fails, a cast of a text that is no number, is worked out twice each time).
    pub async fn over(&self, lake: &Lake, rows: RecordBatch) -> Result<Option<RecordBatch>> {
        let rests = lake.state::<Rests>()?;
        let Ok((schema, out)) = crate::fresh::run_in(&rests.0, lake, &self.rows.first().table, (self.read.clone(), &[rows]), &self.rest, "", Ok).await else { return Ok(None) };
        let answer = concat_batches(&schema, &out)?;
        Ok(match &self.headings { Some(h) => h.on(vec![answer]).pop(), None => Some(answer) })
    }
}

/// `rest` made a statement of one table, the rows of `reads` that are found, with `left` its WHERE: the columns of theirs that it names, each
/// once, and what each is called there: its own name, after its table's where two tables have it. None: something in it that isn't a column,
/// a constant or worked out from them alone (`KNOWN`), or that is told a value with the statement (`$1`).
fn over_rows(reads: &[Read], left: &[Expr], rest: &mut Query) -> Option<(Vec<(usize, String)>, Vec<String>)> {
    let SetExpr::Select(s) = rest.body.as_mut() else { return None };
    s.selection = all(&left.iter().map(|e| Expr::Nested(Box::new(e.clone()))).collect::<Vec<_>>()); // (written out below: an OR among them keeps its brackets)
    s.from.truncate(1);
    let t = s.from.first_mut()?;
    t.joins.clear();
    let TableFactor::Table { name, alias, .. } = &mut t.relation else { return None };
    *name = ObjectName::from(reads[0].table.split('.').map(|p| Ident::with_quote('"', p)).collect::<Vec<_>>());
    let rows = Ident::with_quote('"', reads[0].from.last()?);
    *alias = Some(TableAlias { explicit: true, name: rows.clone(), columns: vec![], at: None });
    if !s.projection.iter().all(|i| matches!(i, SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. })) {
        return None;
    }
    let shown: Vec<String> = s.projection.iter().filter_map(|i| match i { SelectItem::ExprWithAlias { alias, .. } => Some(crate::text::ident(alias)), _ => None }).collect();
    let (mut columns, mut called): (Vec<(usize, String)>, Vec<String>) = Default::default();
    let mut read = |c: (usize, String)| {
        let i = columns.iter().position(|had| *had == c).unwrap_or(columns.len());
        if i == columns.len() {
            called.push(if called.contains(&c.1) { reads[c.0].from.iter().chain([&c.1]).map(String::as_str).collect::<Vec<_>>().join(".") } else { c.1.clone() });
            columns.push(c);
        }
        called[i].clone()
    };
    let walked = crate::walk::visit_expressions_mut(rest, |e| {
        let taken = match e {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => match place(reads, e) {
                Some(c) => {
                    let c = read(c);
                    if matches!(e, Expr::CompoundIdentifier(_)) {
                        *e = Expr::CompoundIdentifier(vec![rows.clone(), Ident::with_quote('"', c)]); // (a bare one is of one table alone, and may be the answer's: SQL says)
                    }
                    true
                }
                None => matches!(e, Expr::Identifier(n) if shown.contains(&crate::text::ident(n))), // (`ORDER BY total`: the answer's own)
            },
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
    if walked.is_break() || hidden(rest) {
        return None;
    }
    if columns.is_empty() {
        columns.push((0, reads[0].meta.key[0].clone())); // (`count(*) * 2`: the rows are told by a column all the same)
        called.push(columns[0].1.clone());
    }
    Some((columns, called))
}

/// Whether `rest`, a SELECT of one table, sorts by a column that something else it shows has the name of: DataFusion refuses it
/// (`upper(t.name) AS name … ORDER BY t.name`) until the front has renamed one, which a plan of the whole statement goes through.
fn hidden(rest: &Query) -> bool {
    let SetExpr::Select(s) = rest.body.as_ref() else { return true };
    let column = |e: &Expr, n: &Ident| matches!(e, Expr::CompoundIdentifier(c) if c.last().is_some_and(|c| crate::text::ident(c) == crate::text::ident(n)));
    let shown = |e: &Expr| s.projection.iter().any(|i| matches!(i, SelectItem::ExprWithAlias { expr, alias } if column(e, alias) && !column(expr, alias)));
    crate::walk::visit_expressions(&rest.order_by, |e| if shown(e) { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }).is_break()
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
