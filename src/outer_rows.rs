//! The outer rows a subquery that reads them runs for (`pushed` runs it once for all of them), and what tells one from
//! another. `pushed` reads the values the subquery needs of them a second time and joins its answers back by those values.
//! That is enough where the same value gives the same answer, and is there both times. It isn't, and the rows are told
//! apart by more (`Outer::tells`), where
//! - the subquery calls a function that gives another value each time (`nextval`, `random()`): Postgres and DuckDB call it for
//!   each outer row, two that hold the same values too;
//! - two values are one to `=` and still not the same (`loose`: 0.0 and -0.0, a month and thirty days, `1` and `1.0` in a
//!   JSONB), and the subquery does more with them than compare them;
//! - a value may be another when it is read again (`steady`): a sum of floats, the rows a LIMIT keeps of a tie.
//!
//! Where nothing tells those last, the rows are held, and read from there both times (`Outer::held`).
//!
//! What tells them: the columns no two rows share, where the plan says which (`steady::keyed`: a key, what a GROUP BY
//! groups by); or their values' exact bytes (`exact`), with a count of the rows alike in all.

use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{ArrayRef, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, Result};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::logical_plan::Window;
use datafusion::logical_expr::{BinaryExpr, ColumnarValue, Expr, ExprFunctionExt, Filter, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};

use crate::optimize::{any_expr, any_step, expr_seen, exprs_seen, steps_seen};
use crate::pushed::{name, open, project, subquery, Names};
use crate::steady::{all, keyed, steady, Columns};

/// What a step's subqueries read of its rows.
#[derive(Default)]
pub(crate) struct Read {
    cols: Columns,
    /// Whether one does more than compare a value two of which may be one and not the same.
    loosely: bool,
    /// Whether one calls a function that gives another value each time.
    volatile: bool,
}

impl Read {
    /// What those of `exprs` read of `base`'s rows, a value one is compared with (`x IN (SELECT …)`) too.
    pub fn of<'e>(exprs: impl IntoIterator<Item = &'e Expr>, base: &LogicalPlan) -> Result<Read> {
        let mut read = Read::default();
        for e in exprs {
            expr_seen(e, &mut |e| {
                if let Some(s) = subquery(e) {
                    read.subquery(s, base)?;
                    read.cols.extend(e.column_refs().into_iter().filter(|c| base.schema().has_column(c)).cloned());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(read)
    }

    /// `s`, a subquery, too.
    pub fn subquery(&mut self, s: &LogicalPlan, base: &LogicalPlan) -> Result<()> {
        let mine: Vec<_> = open(s)?.into_iter().filter(|(c, _)| base.schema().has_column(c)).collect();
        if !mine.is_empty() {
            let used = used(s)?;
            self.loosely |= mine.iter().any(|(c, f)| used.contains(c) && loose(f));
            self.volatile |= volatile(s);
            self.cols.extend(mine.into_iter().map(|(c, _)| c));
        }
        Ok(())
    }
}

/// Whether two values of `f`'s type may be one to `=` and not the same.
pub(crate) fn loose(f: &Field) -> bool { f.data_type().is_floating() || crate::sql_order::split(f) }

/// Whether `s` calls a function that gives another value each time. A `Once` (a WITH query named more than once) holds its rows,
/// the same at each read, so its calls are not looked into, as `steady` does not look into one.
pub(crate) fn volatile(s: &LogicalPlan) -> bool {
    let mut any = false;
    let _ = steps_seen(s, &mut |p| {
        if crate::named_once::is_once(p) {
            return Ok(TreeNodeRecursion::Jump);
        }
        any = any_expr(p, &mut |e| e.is_volatile_node());
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// The columns of the rows outside it that `s`, a subquery, does more with than compare them.
pub(crate) fn used(s: &LogicalPlan) -> Result<Columns> {
    let mut out = Columns::new();
    let mut seen = |e: &Expr| {
        if let Expr::OuterReferenceColumn(_, c) = e {
            out.insert(c.clone());
        }
    };
    any_step(s, &mut |p| {
        let _ = exprs_seen(p, &mut |whole| {
            seen(whole);
            expr_seen(whole, &mut |e| {
                let compares = matches!(e, Expr::BinaryExpr(BinaryExpr { op, .. }) if op.negate().is_some()) || matches!(e, Expr::Between(_) | Expr::InList(_) | Expr::InSubquery(_) | Expr::SetComparison(_) | Expr::IsNull(_) | Expr::IsNotNull(_));
                if !compares {
                    e.apply_children(|e| {
                        seen(e);
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                }
                Ok(TreeNodeRecursion::Continue)
            })
        });
        false
    });
    Ok(out)
}

/// The outer rows of a step's subqueries.
pub(crate) struct Outer {
    /// The plan that gives them, with the columns that tell them where it has none of its own.
    pub plan: LogicalPlan,
    /// The columns that tell them apart, the same each time they are read; None where the values a subquery reads do.
    pub tells: Option<Columns>,
    /// Whether `tells` tells each row, and not only the rows that differ in what is read of them.
    pub each: bool,
    /// Whether nothing tells them that has to.
    unknown: bool,
}

impl Outer {
    /// `base`, for subqueries that read `read` of it.
    pub fn of(base: &LogicalPlan, read: &Read, names: &Names) -> Result<Outer> {
        let same = !read.volatile && steady(base, &read.cols)?;
        let own = |tells, each, unknown| Outer { plan: base.clone(), tells, each, unknown };
        if same && !read.loosely {
            return Ok(own(None, false, false));
        }
        // (where the values' bytes do, they do better: a key runs the subquery for each row, not for each value)
        if let Some(key) = (!same).then(|| keyed(base)).flatten() {
            if steady(base, &key)? {
                return Ok(own(Some(key), true, false));
            }
        }
        let columns = if read.volatile { all(base.schema()) } else { read.cols.clone() };
        if !(same || read.volatile && steady(base, &columns)?) {
            let outer = own(None, false, true);
            return match outer.held(base, names)? {
                Some(held) => Outer::of(&held, read, names),
                None => Ok(outer),
            };
        }
        let (alike, copy) = (name(names, "alike"), name(names, "copy"));
        let form = Expr::ScalarFunction(ScalarFunction::new_udf(EXACT.clone(), columns.into_iter().map(Expr::Column).collect()));
        let plan = project(base.clone(), base.schema().columns().into_iter().map(Expr::Column).chain([form.alias(&alike)]).collect())?;
        let alike = Column::new_unqualified(alike);
        if !read.volatile {
            return Ok(Outer { plan, tells: Some([alike].into()), each: false, unknown: false });
        }
        // (rows alike in every byte are counted: whichever is the first of them, the counts are the same)
        let count = row_number().partition_by(vec![Expr::Column(alike.clone())]).build()?.alias(&copy);
        let plan = LogicalPlan::Window(Window::try_new(vec![count], Arc::new(plan))?);
        Ok(Outer { plan, tells: Some([alike, Column::new_unqualified(copy)].into()), each: true, unknown: false })
    }

    /// Those of them that `by` holds for, in `now`: their plan, or it with more columns beside theirs. For subqueries that
    /// read `read`, what these were made for or less.
    pub fn which(&self, by: Expr, now: &LogicalPlan, read: &Read) -> Result<Outer> {
        let plan = LogicalPlan::Filter(Filter::try_new(by, Arc::new(now.clone()))?);
        let (tells, each) = match &self.tells {
            _ if self.unknown => (None, false),
            Some(tells) => (Some(tells.clone()), self.each),
            None if steady(&plan, &read.cols)? => return Ok(Outer { plan, tells: None, each: false, unknown: false }),
            None => (keyed(&plan), true),
        };
        let known = tells.as_ref().map(|t| steady(&plan, t)).transpose()?.unwrap_or(false);
        Ok(Outer { plan, tells: tells.filter(|_| known), each, unknown: !known })
    }

    /// `rows`, those a statement goes on with, held for both times they are read (`named_once::held`), where nothing tells these
    /// of them. None where something does; and in a recursive query, or where they are read for each of the rows of a query
    /// further out: there they stay untold.
    pub fn held(&self, rows: &LogicalPlan, names: &Names) -> Result<Option<LogicalPlan>> {
        if !self.unknown || names.rounds || !open(rows)?.is_empty() {
            return Ok(None);
        }
        Ok(Some(crate::named_once::held(rows.clone())))
    }

    /// Refuses rows that `s`, a subquery, needs told apart, where nothing does: an answer could be another row's, or missing.
    pub fn told(&self, s: &LogicalPlan, cols: &BTreeSet<Column>) -> Result<()> {
        if !self.unknown {
            return Ok(());
        }
        let read = cols.iter().map(|c| c.flat_name()).collect::<Vec<_>>().join(", ");
        let why = "that a LIMIT, a window function or a sum of floats may give otherwise each time they are read: order those rows by a column that tells them apart, or keep them in a table first";
        match volatile(s) {
            true => datafusion::common::not_impl_err!("a subquery with a function that gives another value each time runs for each row outside it, and reads {read} of rows {why}"),
            false => datafusion::common::not_impl_err!("a subquery reads {read} of rows {why}"),
        }
    }
}

/// Values' exact form as bytes, all of a row's in one: two rows share it where each value is the other's, byte for byte.
/// Not registered in any session, as `one_row`'s isn't: no SQL names it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Exact(Signature);

static EXACT: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Exact(Signature::variadic_any(Volatility::Immutable)))));

/// The columns whose exact form `e` is; None where it is anything else.
pub(crate) fn exactly(e: &Expr) -> Option<Columns> {
    match e {
        Expr::Alias(a) => exactly(&a.expr),
        Expr::ScalarFunction(f) if f.func == *EXACT => Some(f.args.iter().filter_map(|a| a.try_as_col().cloned()).collect()),
        _ => None,
    }
}

impl ScalarUDFImpl for Exact {
    fn name(&self) -> &str { "pondra_exact" }

    fn signature(&self) -> &Signature { &self.0 }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> { Ok(DataType::Binary) }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let columns = args.args.iter().map(|a| a.to_array(args.number_rows)).collect::<Result<Vec<ArrayRef>>>()?;
        let rows = RowConverter::new(columns.iter().map(|c| SortField::new(c.data_type().clone())).collect())?.convert_columns(&columns)?;
        Ok(ColumnarValue::Array(Arc::new(BinaryArray::from_iter_values(rows.iter()))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, AsArray, Float64Array, IntervalMonthDayNanoArray, StringArray};
    use datafusion::arrow::datatypes::IntervalMonthDayNano;

    /// The exact forms of two columns' three rows: whether the first two rows share one.
    fn alike(columns: Vec<ArrayRef>) -> bool {
        let fields = columns.iter().map(|c| Arc::new(Field::new("x", c.data_type().clone(), true))).collect();
        let args = ScalarFunctionArgs {
            number_rows: columns[0].len(),
            args: columns.into_iter().map(ColumnarValue::Array).collect(),
            arg_fields: fields,
            return_field: Arc::new(Field::new("e", DataType::Binary, false)),
            config_options: Default::default(),
        };
        let out = EXACT.invoke_with_args(args).unwrap().into_array(3).unwrap();
        out.as_binary::<i32>().value(0) == out.as_binary::<i32>().value(1)
    }

    #[test]
    fn values_that_equal_and_are_not_the_same_have_two_forms() {
        let texts = |v: [Option<&str>; 3]| Arc::new(StringArray::from(v.to_vec())) as ArrayRef;
        let floats = |v: [f64; 3]| Arc::new(Float64Array::from(v.to_vec())) as ArrayRef;
        let spans = |v: [(i32, i32); 3]| Arc::new(IntervalMonthDayNanoArray::from(v.map(|(m, d)| IntervalMonthDayNano::new(m, d, 0)).to_vec())) as ArrayRef;
        assert!(!alike(vec![floats([0.0, -0.0, 1.0])]));
        assert!(!alike(vec![spans([(1, 0), (0, 30), (0, 0)])]));
        assert!(!alike(vec![texts([Some("1"), Some("1.0"), None])]));
        assert!(!alike(vec![texts([None, Some(""), None])]));
        // (where one value ends and the next begins is told too)
        assert!(!alike(vec![texts([Some("ab"), Some("a"), None]), texts([Some("c"), Some("bc"), None])]));
        assert!(alike(vec![texts([Some("a"), Some("a"), None]), floats([2.0, 2.0, 3.0])]));
        assert!(alike(vec![texts([None, None, Some("a")])]));
    }
}
