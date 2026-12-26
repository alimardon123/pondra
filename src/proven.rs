//! What the catalog says of a table's files isn't read from them: each file's row count, its columns' least and greatest values,
//! and which of them hold no NULL (`scan::own`), all of it known while the plan is made.
//!
//! **A condition that every row meets goes out of its filter** (`without`): `WHERE day = '2024-06-01'` over the files of that day
//! alone (the others were passed over), `WHERE ts >= '2020-01-01'` over a table that begins later, `WHERE id IS NOT NULL`. Its
//! column isn't read for it, and no row is compared.
//!
//! **`count`, `min` and `max` of no GROUP BY take those files' answers as they stand** (`told`), and read only the others: the
//! file in which `WHERE ts >= x` begins, a file with deleted rows, the rows no file holds yet. (DataFusion's own rule answers
//! from statistics only where they tell all of it, so one fresh row, or any filter, had it read every file.)
//!
//! Only what is exact is believed: `Precision::Exact` of a column whose values order as the comparison kernels order them
//! (`or_ranges::ordered`: no floats, whose NaN is in no file's least and greatest). A filter over a UNION, a table's files
//! beside its rows not yet in one, is told apart by its inputs: each keeps the conditions its own rows need. A table held in
//! memory says the same of its rows (`hot::HotSource`), so a query is as short the tenth time as the first.

use crate::or_ranges::{compare, ordered};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::{ColumnStatistics, Result, ScalarValue, Statistics};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::{Operator, StatisticsArgs};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::conjunction;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, IsNotNullExpr, Literal};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::statistics::{StatisticsArgs as Asked, StatisticsContext};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::cmp::Ordering;
use std::sync::Arc;

/// Each filter without the conditions its input's statistics prove, and each count, min and max with its files' own answers (the
/// module's doc). The first rule of all: the filters are as they were written, and the rules after it see a plan that never had more.
#[derive(Debug)]
pub struct Proven;

impl crate::optimize::PhysicalLooks for Proven {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| match (p.downcast_ref::<FilterExec>(), p.downcast_ref::<AggregateExec>()) {
            (Some(f), _) => split_conjunction(f.predicate()).into_iter().any(asks),
            (_, Some(a)) => ends_of(a),
            _ => false,
        })
    }
}

impl PhysicalOptimizerRule for Proven {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |p| {
            let less = match (p.downcast_ref::<FilterExec>(), p.downcast_ref::<AggregateExec>()) {
                (Some(f), _) => without(f, f.input())?,
                (_, Some(a)) if ends_of(a) => told(&p, a)?,
                _ => None,
            };
            Ok(match less {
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
    let Some(known) = scanned(input).then(|| known(input)).transpose()? else { return Ok(None) };
    let left: Vec<_> = conditions.iter().filter(|c| !met(c, &known.column_statistics)).map(|c| Arc::clone(c)).collect();
    Ok(match left.len() {
        n if n == conditions.len() => None,
        0 => Some(Arc::clone(input)),
        _ => Some(over(f, conjunction(left), input)?),
    })
}

/// Is `plan` a scan, or columns of one? What any other step says of its rows is an estimate, and costs a walk.
fn scanned(plan: &Arc<dyn ExecutionPlan>) -> bool { plan.is::<DataSourceExec>() || plan.downcast_ref::<ProjectionExec>().is_some_and(|p| scanned(p.input())) }

/// What is known of `plan`'s rows before they are read.
fn known(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<Statistics>> { StatisticsContext::new().compute(plan.as_ref(), &Asked::new()) }

/// Whether `a` is the first half of counts, mins and maxes of all its rows, no GROUP BY, no FILTER: what files can tell.
fn ends_of(a: &AggregateExec) -> bool {
    *a.mode() == AggregateMode::Partial
        && a.group_expr().is_true_no_grouping()
        && !a.aggr_expr().is_empty()
        && a.filter_expr().iter().all(Option::is_none)
        && a.aggr_expr().iter().all(|f| !f.is_distinct() && matches!(f.fun().name(), "count" | "min" | "max") && f.state_fields().is_ok_and(|s| s.len() == 1))
}

/// `a` with the answers of the files whose statistics tell them as one row of its states, beside the aggregate of what is left.
/// None where no file's do, or where they tell all of it: DataFusion's own rule then answers.
fn told(plan: &Arc<dyn ExecutionPlan>, a: &AggregateExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let whole = known(a.input())?;
    if a.aggr_expr().iter().all(|f| answer(f, &whole).is_some()) {
        return Ok(None);
    }
    let schema = a.input().schema();
    let mut files = Files { asked: a.aggr_expr(), told: vec![] };
    let columns: Vec<usize> = (0..schema.fields().len()).collect();
    let left = files.taken(a.input(), &columns, &[])?;
    if files.told.is_empty() {
        return Ok(None);
    }
    let all = Statistics::try_merge_iter(&files.told, &schema)?;
    let named = a.schema();
    let states = a.aggr_expr().iter().zip(named.fields()).map(|(f, state)| {
        let value = answer(f, &all).and_then(|v| v.cast_to(state.data_type()).ok());
        value.map(|v| ProjectionExpr { expr: Arc::new(Literal::new(v)), alias: state.name().clone() })
    });
    let Some(states) = states.collect::<Option<Vec<_>>>() else { return Ok(None) };
    let row: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(states, Arc::new(PlaceholderRowExec::new(a.schema())))?);
    Ok(Some(match left {
        Some(left) => UnionExec::try_new(vec![row, Arc::clone(plan).with_new_children(vec![left])?])?,
        None => row,
    }))
}

/// `f` of the rows `s` is of, where it says it.
fn answer(f: &AggregateFunctionExpr, s: &Statistics) -> Option<ScalarValue> {
    f.fun().value_from_stats(&StatisticsArgs { statistics: s, return_type: f.field().data_type(), is_distinct: false, exprs: &f.expressions() })
}

/// The files of an aggregate's input whose own statistics answer it.
struct Files<'a> {
    asked: &'a [Arc<AggregateFunctionExpr>],
    /// Each one's, of the aggregate's input's columns.
    told: Vec<Statistics>,
}

impl Files<'_> {
    /// What is left to read of `plan` once the files that tell their answers are out of it, None for nothing; `columns`: which of its
    /// columns each of the aggregate's input is, and `conditions`, of its columns, those its rows still have to meet.
    fn taken(&mut self, plan: &Arc<dyn ExecutionPlan>, columns: &[usize], conditions: &[Arc<dyn PhysicalExpr>]) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let same = || Ok(Some(Arc::clone(plan)));
        let one = |left: Option<Arc<dyn ExecutionPlan>>| left.map(|l| Arc::clone(plan).with_new_children(vec![l])).transpose();
        if let Some(f) = plan.downcast_ref::<FilterExec>() {
            if f.projection().is_some() || f.fetch().is_some() {
                return same();
            }
            let all: Vec<_> = conditions.iter().chain(split_conjunction(f.predicate())).cloned().collect();
            return one(self.taken(f.input(), columns, &all)?);
        }
        if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
            // (a list of columns: what an earlier step needs of this one)
            let of = |i: usize| p.expr().get(i).and_then(|e| e.expr.downcast_ref::<Column>()).cloned();
            let below = columns.iter().map(|&i| of(i).map(|c| c.index())).collect::<Option<Vec<_>>>();
            let mut known = true;
            let conditions = conditions.iter().map(|e| {
                crate::optimize::values_up(Arc::clone(e), &mut |e| {
                    let Some(c) = e.downcast_ref::<Column>() else { return Ok(Transformed::no(e)) };
                    let c = of(c.index());
                    known &= c.is_some();
                    Ok(c.map_or(Transformed::no(e), |c| Transformed::yes(Arc::new(c) as _)))
                })
                .data()
            });
            let conditions = conditions.collect::<Result<Vec<_>>>()?;
            return match below {
                Some(below) if known => one(self.taken(p.input(), &below, &conditions)?),
                _ => same(),
            };
        }
        if let Some(u) = plan.downcast_ref::<UnionExec>() {
            let left = u.inputs().iter().map(|part| self.taken(part, columns, conditions)).collect::<Result<Vec<_>>>()?;
            let mut left: Vec<_> = left.into_iter().flatten().collect();
            return match left.len() {
                0 => Ok(None),
                1 => Ok(left.pop()),
                _ => UnionExec::try_new(left).map(Some),
            };
        }
        let Some(source) = plan.downcast_ref::<DataSourceExec>().map(|d| d.data_source()) else { return same() };
        if let Some(files) = source.downcast_ref::<FileScanConfig>() {
            return self.of_scan(plan, files, columns, conditions);
        }
        // (rows held in memory: all of them or none)
        let of: Vec<usize> = (0..plan.schema().fields().len()).collect();
        match source.fetch().is_none().then(|| known(plan)).transpose()?.and_then(|s| self.of_file(&s, &of, columns, conditions)) {
            Some(answers) => {
                self.told.push(answers);
                Ok(None)
            }
            None => same(),
        }
    }

    /// `taken` of a scan of files.
    fn of_scan(&mut self, plan: &Arc<dyn ExecutionPlan>, scan: &FileScanConfig, columns: &[usize], conditions: &[Arc<dyn PhysicalExpr>]) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let source = scan.file_source();
        // (which column of the files each of the scan's is)
        let of = match source.projection() {
            Some(p) => p.as_ref().iter().map(|e| e.expr.downcast_ref::<Column>().map(Column::index)).collect::<Option<Vec<_>>>(),
            None => Some((0..plan.schema().fields().len()).collect()),
        };
        let (Some(of), None, None) = (of, source.filter(), scan.limit) else { return Ok(Some(Arc::clone(plan))) };
        let had = self.told.len();
        let mut left = vec![];
        for group in &scan.file_groups {
            let mut kept = vec![];
            for file in group.files() {
                match file.statistics.as_ref().and_then(|s| self.of_file(s, &of, columns, conditions)) {
                    Some(answers) => self.told.push(answers),
                    None => kept.push(file.clone()),
                }
            }
            if !kept.is_empty() {
                left.push(FileGroup::new(kept));
            }
        }
        if self.told.len() == had {
            return Ok(Some(Arc::clone(plan)));
        }
        if left.is_empty() {
            return Ok(None);
        }
        let known: Vec<_> = left.iter().flat_map(|g| g.files()).filter_map(|f| f.statistics.clone()).collect();
        let schema = source.table_schema().table_schema();
        let stats = match known.len() == left.iter().map(FileGroup::len).sum::<usize>() {
            true => Statistics::try_merge_iter(known.iter().map(|s| s.as_ref()), schema)?,
            false => Statistics::new_unknown(schema),
        };
        Ok(Some(DataSourceExec::from_data_source(FileScanConfigBuilder::from(scan.clone()).with_file_groups(left).with_statistics(stats).build())))
    }

    /// What one file says of the aggregate's input's columns, where every row of it meets `conditions` and it answers all that is asked.
    fn of_file(&self, s: &Statistics, of: &[usize], columns: &[usize], conditions: &[Arc<dyn PhysicalExpr>]) -> Option<Statistics> {
        let column = |i: usize| of.get(i).and_then(|&i| s.column_statistics.get(i)).cloned();
        let scanned = (0..of.len()).map(column).collect::<Option<Vec<_>>>()?;
        let own = Statistics { num_rows: s.num_rows, total_byte_size: Precision::Absent, column_statistics: columns.iter().map(|&i| scanned.get(i).cloned()).collect::<Option<_>>()? };
        let whole = conditions.iter().all(|c| met(c, &scanned)) && self.asked.iter().all(|f| answer(f, &own).is_some());
        whole.then_some(own)
    }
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

    /// A text in a condition, held as the planner's folding leaves it beside a column of views.
    fn text(s: &str) -> Expr { lit(ScalarValue::Utf8View(Some(s.into()))) }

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
            col("t").eq(text("b")),
            col("t").gt_eq(text("a")),
            col("t").in_list(vec![text("a"), text("b"), text("c"), text("d"), text("e")], false),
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
            col("t").eq(text("a")),
            col("t").not_eq(text("b")),
            col("t").in_list(vec![text("a"), text("c"), text("d"), text("e"), text("f")], false),
            col("t").in_list(vec![text("a"), text("c"), text("d"), text("e"), text("f")], true), // (true of every row, and not a form that is read)
            col("d").lt(lit(5.0)), // (a NaN is greater, and in no file's greatest)
            col("guess").gt(lit(0i64)),
            a().gt(lit(15i64)).or(a().lt(lit(20i64))),
        ] {
            assert_ne!(left(e.clone()), "", "{e}");
        }
    }

    #[test]
    fn the_others_of_a_filter_stay() {
        assert_eq!(left(col("a").gt(lit(9i64)).and(col("a").lt(lit(15i64))).and(col("t").eq(text("b")))), "a@0 < 15");
        assert_eq!(left(col("d").gt(lit(1.5)).and(col("a").is_not_null())), "d@3 > 1.5");
    }

    /// A plan of `SELECT count(*), max(a) FROM …` as the planner makes it, `input` its rows.
    fn count_and_max(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;
        use datafusion::physical_plan::aggregates::PhysicalGroupBy;
        let schema = input.schema();
        let one = |f, e, alias: &str| Arc::new(AggregateExprBuilder::new(f, vec![e]).schema(schema.clone()).alias(alias).build().unwrap());
        let star = Arc::new(Literal::new(datafusion::common::utils::expr::COUNT_STAR_EXPANSION));
        let a = datafusion::physical_expr::expressions::col("a", &schema).unwrap();
        let asked = vec![one(datafusion::functions_aggregate::count::count_udaf(), star, "n"), one(datafusion::functions_aggregate::min_max::max_udaf(), a, "most")];
        let first = AggregateExec::try_new(AggregateMode::Partial, PhysicalGroupBy::default(), asked.clone(), vec![None, None], input, schema.clone()).unwrap();
        Arc::new(AggregateExec::try_new(AggregateMode::Final, PhysicalGroupBy::default(), asked, vec![None, None], Arc::new(first), schema).unwrap())
    }

    /// A scan of a file for each of `files`, its rows' `a` from the first to the second value.
    fn files(files: &[(i64, i64)]) -> Arc<dyn ExecutionPlan> {
        let one = |&(least, greatest): &(i64, i64)| {
            let mut s = Statistics::new_unknown(&schema());
            s.num_rows = Precision::Exact((greatest - least + 1) as usize);
            s.column_statistics[0] = ColumnStatistics { null_count: Precision::Exact(0), min_value: Precision::Exact(least.into()), max_value: Precision::Exact(greatest.into()), ..ColumnStatistics::new_unknown() };
            datafusion::datasource::listing::PartitionedFile::new(format!("f{least}"), 1).with_statistics(Arc::new(s))
        };
        let groups = files.iter().map(|f| FileGroup::new(vec![one(f)])).collect();
        DataSourceExec::from_data_source(FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(ParquetSource::new(schema()))).with_file_groups(groups).build())
    }

    fn shown(plan: Arc<dyn ExecutionPlan>) -> String {
        let done = crate::optimize::PhysicalLooked(Arc::new(Proven)).optimize(plan, &ConfigOptions::new()).unwrap();
        let text = datafusion::physical_plan::displayable(done.as_ref()).indent(false).to_string();
        text
    }

    #[test]
    fn files_that_tell_their_counts_and_ends_are_not_read() {
        let plan = shown(count_and_max(filter(col("a").gt_eq(lit(15i64)), files(&[(1, 10), (11, 20), (21, 30), (31, 35)]))));
        assert!(plan.contains("15 as n[count], 35 as most[") && plan.contains("FilterExec: a@0 >= 15"), "two files told whole: {plan}");
        assert!(plan.contains("f1") && plan.contains("f11") && !plan.contains("f21") && !plan.contains("f31"), "the two the condition cuts are read: {plan}");
        let fresh = shown(count_and_max(UnionExec::try_new(vec![files(&[(1, 10), (11, 20)]), unknown()]).unwrap()));
        assert!(fresh.contains("20 as n[count], 20 as most[") && !fresh.contains("f1"), "the files beside fresh rows: {fresh}");
    }

    #[test]
    fn an_aggregate_the_files_cannot_tell_reads_them() {
        for input in [filter(col("gaps").gt(lit(1i64)), files(&[(1, 10), (11, 20)])), filter(col("a").gt(lit(100i64)), files(&[(1, 10), (11, 20)])), unknown()] {
            let plan = shown(count_and_max(input));
            assert!(!plan.contains("PlaceholderRowExec") && !plan.contains("UnionExec"), "{plan}");
        }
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
