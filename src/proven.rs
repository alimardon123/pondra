//! A condition that the files prove for every row is taken out of its filter while the plan is made: `WHERE day = '2024-06-01'`
//! over the files of that day alone (the others were passed over), `WHERE ts >= '2020-01-01'` over a table that begins later,
//! `WHERE id IS NOT NULL` over a column without a NULL. A file's least and greatest value and its count of NULLs are in the
//! catalog (`scan::Files`), so this reads nothing. The condition's column then isn't read for it, no row is compared, and where
//! no condition is left DataFusion answers `count(*)`, `min` and `max` from the same statistics.
//!
//! Only what is exact is believed: `Precision::Exact` of a column whose values order as the comparison kernels order them
//! (`or_ranges::ordered`: no floats, whose NaN is in no file's least and greatest). A filter over a UNION, a table's files
//! beside its rows not yet in one, is told apart by its inputs: each keeps the conditions its own rows need.

use crate::or_ranges::{compare, ordered};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{ColumnStatistics, Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::conjunction;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, IsNotNullExpr, Literal};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::cmp::Ordering;
use std::sync::Arc;

/// Each filter without the conditions its input's statistics prove (the module's doc). The first rule of all: the filters are as
/// they were written, and the rules after it see a plan that never had them.
#[derive(Debug)]
pub struct Proven;

impl crate::optimize::PhysicalLooks for Proven {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| p.downcast_ref::<FilterExec>().is_some_and(|f| split_conjunction(f.predicate()).into_iter().any(asks)))
    }
}

impl PhysicalOptimizerRule for Proven {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |p| {
            let Some(f) = p.downcast_ref::<FilterExec>() else { return Ok(Transformed::no(p)) };
            Ok(match without(f, f.input())? {
                Some(less) => Transformed::yes(less),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str { "proven_filters" }

    fn schema_check(&self) -> bool { true }
}

/// `f` over `input`, one of its input's parts or all of it, without the conditions proven there: None where none is.
fn without(f: &FilterExec, input: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let conditions = split_conjunction(f.predicate());
    if f.projection().is_some() || f.fetch().is_some() || !conditions.iter().any(|c| asks(c)) {
        return Ok(None);
    }
    if let Some(u) = input.downcast_ref::<UnionExec>() {
        let parts = u.inputs().iter().map(|part| without(f, part)).collect::<Result<Vec<_>>>()?;
        if parts.iter().all(Option::is_none) {
            return Ok(None);
        }
        let parts = parts.into_iter().zip(u.inputs()).map(|(less, part)| match less {
            Some(less) => Ok(less),
            None => over(f, f.predicate().clone(), part),
        });
        return UnionExec::try_new(parts.collect::<Result<_>>()?).map(Some);
    }
    let known = input.partition_statistics(None)?;
    let left: Vec<_> = conditions.iter().filter(|c| !met(c, &known.column_statistics)).map(|c| Arc::clone(c)).collect();
    Ok(match left.len() {
        n if n == conditions.len() => None,
        0 => Some(Arc::clone(input)),
        _ => Some(over(f, conjunction(left), input)?),
    })
}

/// `f` with `predicate` over `input`.
fn over(f: &FilterExec, predicate: Arc<dyn PhysicalExpr>, input: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(FilterExecBuilder::from(f).with_predicate(predicate).with_input(Arc::clone(input)).build()?))
}

/// Whether `e` is of a form that `met` can prove.
fn asks(e: &Arc<dyn PhysicalExpr>) -> bool {
    if let Some(b) = e.downcast_ref::<BinaryExpr>().filter(|b| matches!(b.op(), Operator::And | Operator::Or)) {
        return asks(b.left()) || asks(b.right());
    }
    compare(e).is_some() || column_of(e).is_some()
}

/// The column that `e` says something of on its own: `c IS NOT NULL`, `c IN (…)`.
fn column_of(e: &Arc<dyn PhysicalExpr>) -> Option<&Column> {
    match (e.downcast_ref::<IsNotNullExpr>(), e.downcast_ref::<InListExpr>()) {
        (Some(n), _) => n.arg(),
        (_, Some(l)) if !l.negated() => l.expr(),
        _ => return None,
    }
    .downcast_ref::<Column>()
}

/// Whether every row of an input with `columns` meets `e`.
fn met(e: &Arc<dyn PhysicalExpr>, columns: &[ColumnStatistics]) -> bool {
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        match b.op() {
            Operator::And => return met(b.left(), columns) && met(b.right(), columns),
            Operator::Or => return met(b.left(), columns) || met(b.right(), columns),
            _ => {}
        }
    }
    let ends = |c: &Column| columns.get(c.index()).filter(|s| s.null_count == Precision::Exact(0));
    if let Some((c, op, v)) = compare(e) {
        let Some((Precision::Exact(least), Precision::Exact(greatest))) = ends(&c).map(|s| (&s.min_value, &s.max_value)) else { return false };
        if v.is_null() || !ordered(&v.data_type()) {
            return false;
        }
        let (least, greatest) = (order(least, &v), order(greatest, &v));
        return match op {
            Operator::Gt => least == Some(Ordering::Greater),
            Operator::GtEq => matches!(least, Some(Ordering::Greater | Ordering::Equal)),
            Operator::Lt => greatest == Some(Ordering::Less),
            Operator::LtEq => matches!(greatest, Some(Ordering::Less | Ordering::Equal)),
            Operator::Eq => least == Some(Ordering::Equal) && greatest == Some(Ordering::Equal),
            Operator::NotEq => least == Some(Ordering::Greater) || greatest == Some(Ordering::Less),
            _ => false,
        };
    }
    let Some(known) = column_of(e).and_then(ends) else { return false };
    let Some(list) = e.downcast_ref::<InListExpr>() else { return true }; // (IS NOT NULL)
    let (Precision::Exact(least), Precision::Exact(greatest)) = (&known.min_value, &known.max_value) else { return false };
    let equals = |v: &ScalarValue| !v.is_null() && ordered(&v.data_type()) && order(least, v) == Some(Ordering::Equal) && order(greatest, v) == Some(Ordering::Equal);
    list.list().iter().any(|v| v.downcast_ref::<Literal>().is_some_and(|v| equals(v.value())))
}

/// A file's value beside a condition's: of one type, or both texts, whichever way each is held.
fn order(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    match (a.try_as_str().flatten(), b.try_as_str().flatten()) {
        (Some(a), Some(b)) => Some(a.cmp(b)),
        _ if a.is_null() => None,
        _ => a.partial_cmp(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Statistics;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::ExprSchemable;
    use datafusion::prelude::*;

    fn schema() -> Arc<Schema> {
        let f = |n: &str, t| Field::new(n, t, true);
        Arc::new(Schema::new(vec![f("a", DataType::Int64), f("gaps", DataType::Int64), f("t", DataType::Utf8View), f("d", DataType::Float64), f("b", DataType::Boolean), f("guess", DataType::Int64)]))
    }

    /// A scan of files that hold `a` from 10 to 20, `gaps` the same with a NULL, `t` from b to b, `d` from 1 to 2, `b` true alone, and
    /// `guess` from 10 to 20 as an estimate.
    fn scan(rows: usize) -> Arc<dyn ExecutionPlan> {
        let ends = |least: ScalarValue, greatest: ScalarValue, nulls| ColumnStatistics { null_count: Precision::Exact(nulls), min_value: Precision::Exact(least), max_value: Precision::Exact(greatest), ..ColumnStatistics::new_unknown() };
        let text = |s: &str| ScalarValue::Utf8(Some(s.into())); // (a file's text beside a column held as views)
        let yes = ScalarValue::Boolean(Some(true));
        let guess = ends(10i64.into(), 20i64.into(), 0).to_inexact();
        let columns = vec![ends(10i64.into(), 20i64.into(), 0), ends(10i64.into(), 20i64.into(), 1), ends(text("b"), text("b"), 0), ends(1.0.into(), 2.0.into(), 0), ends(yes.clone(), yes, 0), guess];
        let stats = Statistics { num_rows: Precision::Exact(rows), total_byte_size: Precision::Absent, column_statistics: columns };
        DataSourceExec::from_data_source(FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(ParquetSource::new(schema()))).with_statistics(stats).build())
    }

    fn unknown() -> Arc<dyn ExecutionPlan> {
        DataSourceExec::from_data_source(FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(ParquetSource::new(schema()))).build())
    }

    fn filter(e: Expr, input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let df = datafusion::common::DFSchema::try_from(schema()).unwrap();
        assert_eq!(e.get_type(&df).unwrap(), DataType::Boolean, "{e}");
        let e = SessionContext::new().state().create_physical_expr(e, &df).unwrap();
        Arc::new(FilterExec::try_new(e, input).unwrap())
    }

    /// What is left of a filter by `e` over `scan`, as text: "" for none.
    fn left(e: Expr) -> String {
        let done = crate::optimize::PhysicalLooked(Arc::new(Proven)).optimize(filter(e, scan(5)), &ConfigOptions::new()).unwrap();
        done.downcast_ref::<FilterExec>().map_or(String::new(), |f| f.predicate().to_string())
    }

    #[test]
    fn a_condition_every_row_meets_is_gone() {
        let a = || col("a");
        for e in [
            a().gt(lit(9i64)),
            a().gt_eq(lit(10i64)),
            a().lt(lit(21i64)),
            a().lt_eq(lit(20i64)),
            lit(9i64).lt(a()),
            a().not_eq(lit(9i64)),
            a().not_eq(lit(21i64)),
            a().is_not_null(),
            a().between(lit(10i64), lit(20i64)),
            a().gt(lit(15i64)).or(a().lt(lit(30i64))),
            col("t").eq(lit("b")),
            col("t").gt_eq(lit("a")),
            col("t").in_list(vec![lit("a"), lit("b"), lit("c"), lit("d"), lit("e")], false),
        ] {
            assert_eq!(left(e.clone()), "", "{e}");
        }
    }

    #[test]
    fn a_condition_a_row_may_fail_stays() {
        let a = || col("a");
        for e in [
            a().gt(lit(10i64)),
            a().gt_eq(lit(11i64)),
            a().lt(lit(20i64)),
            a().lt_eq(lit(19i64)),
            a().eq(lit(10i64)),
            a().not_eq(lit(15i64)),
            a().not_eq(lit(10i64)),
            a().gt(lit(ScalarValue::Int64(None))),
            col("gaps").gt(lit(0i64)),
            col("gaps").is_not_null(),
            col("t").eq(lit("a")),
            col("t").not_eq(lit("b")),
            col("t").in_list(vec![lit("a"), lit("c"), lit("d"), lit("e"), lit("f")], false),
            col("t").in_list(vec![lit("a"), lit("c"), lit("d"), lit("e"), lit("f")], true), // (true of every row, and not a form that is read)
            col("d").lt(lit(5.0)), // (a NaN is greater, and in no file's greatest)
            col("guess").gt(lit(0i64)),
            a().gt(lit(15i64)).or(a().lt(lit(20i64))),
        ] {
            assert_ne!(left(e.clone()), "", "{e}");
        }
    }

    #[test]
    fn the_others_of_a_filter_stay() {
        assert_eq!(left(col("a").gt(lit(9i64)).and(col("a").lt(lit(15i64))).and(col("t").eq(lit("b")))), "a@0 < 15");
        assert_eq!(left(col("d").gt(lit(1.5)).and(col("a").is_not_null())), "d@3 > 1.5");
    }

    #[test]
    fn each_input_of_a_union_keeps_what_its_rows_need() {
        let both = |e: Expr| {
            let plan = crate::optimize::PhysicalLooked(Arc::new(Proven)).optimize(filter(e, UnionExec::try_new(vec![scan(5), unknown()]).unwrap()), &ConfigOptions::new()).unwrap();
            plan.children().iter().map(|c| c.is::<FilterExec>()).collect::<Vec<_>>()
        };
        assert_eq!(both(col("a").gt(lit(9i64))), [false, true], "the union, and a filter over the rows nothing is known of");
        assert_eq!(both(col("a").gt(lit(10i64))), [false], "the filter over the union");
    }
}
