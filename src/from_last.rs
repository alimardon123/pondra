//! The newest rows of a table whose rows came oldest first: `ORDER BY id DESC LIMIT 20`. The scan under such a top-N hands
//! up its newest batch first (`hot::TopFirst`, or the last row group of the newest file), but each row of that batch is
//! better than all before it and takes a place among the first, 2 ms for 8,192 rows and the most of the statement. So a
//! batch whose rows climb so, each better than the one before it, is handed to the top-N from its last row to its first: its
//! first few rows are then the best it has, and the bound they make leaves the others out unread.
//!
//! Nine rows tell whether a batch climbs, and it is turned only where its last row is better than any before it (the batches
//! of a row group read from its first climb one after another). The first one that doesn't climb ends the looking: rows in no
//! order give nothing here, and pay for one look. Only rows of plain columns are turned, which a copy costs little: no
//! texts laid end to end, no lists.
use crate::optimize::{any_exec, execs_up, PhysicalLooks};
use crate::shown::{Runs, ShownExec};
use datafusion::arrow::array::{make_comparator, ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{take, take_record_batch, SortOptions};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::StreamExt;
use std::sync::Arc;

/// The most rows a top-N may ask for: of one that keeps most of a batch, most rows take a place whichever comes first.
const FEW: usize = 1024;

/// A batch of fewer rows goes as it is.
const LEAST: usize = 64;

/// The rule (the module's doc): last of all, but for a WITH query held for its uses.
#[derive(Debug)]
pub struct FromLast;

/// How the input of `plan`, a top-N, hands up its rows; None where they go as they are, and where it runs another way (over its
/// scan's best pages first: `best_pages`).
fn turned(plan: &Arc<dyn ExecutionPlan>) -> Option<(&Arc<dyn ExecutionPlan>, Turned)> {
    let sort = plan.downcast_ref::<SortExec>().filter(|s| ShownExec::as_is(plan) && s.fetch().is_some_and(|n| n <= FEW))?;
    let (by, input) = (sort.expr().first(), sort.input());
    let plain = |t: &DataType| t.is_primitive() || matches!(t, DataType::Boolean | DataType::Utf8View | DataType::BinaryView);
    // (rows said to be in some order stay in it)
    let may = input.properties().output_ordering().is_none() && input.schema().fields().iter().all(|f| plain(f.data_type()));
    let turned = Turned { key: by.expr.downcast_ref::<Column>()?.index(), options: by.options, of: input.clone() };
    (may && ShownExec::is(input).is_none_or(|s| !s.runs_as::<Turned>())).then_some((input, turned))
}

impl PhysicalLooks for FromLast {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| turned(p).is_some()) }
}

impl PhysicalOptimizerRule for FromLast {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let Some((input, runs)) = turned(&p) else { return Ok(Transformed::no(p)) };
            let input = ShownExec::over(input.clone(), Some(Arc::new(runs)));
            Ok(Transformed::yes(replace_children_if_necessary(p, vec![input])?))
        })
        .data()
    }
    fn name(&self) -> &str { "from_last" }
    fn schema_check(&self) -> bool { true }
}

/// A top-N's input, by the first key and its order; `of` runs as it is.
#[derive(Debug)]
struct Turned {
    key: usize,
    options: SortOptions,
    of: Arc<dyn ExecutionPlan>,
}

impl Runs for Turned {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        Ok(Some(Arc::new(Turned { of: plan.clone(), ..*self })))
    }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let rows = shown.execute(p, ctx)?;
        let mut climb = Some(Climb { key: self.key, options: self.options, best: None });
        Ok(Box::pin(RecordBatchStreamAdapter::new(rows.schema(), rows.map(move |b| {
            let b = b?;
            match &mut climb {
                Some(c) if b.num_rows() >= LEAST => {
                    let last_first = c.next(&b)?;
                    if last_first.is_none() {
                        climb = None;
                    }
                    Ok(last_first.unwrap_or(b))
                }
                _ => Ok(b),
            }
        }))))
    }

    fn metrics(&self) -> Option<MetricsSet> { self.of.metrics() }
}

/// The batches of a partition as long as they climb.
struct Climb {
    key: usize,
    options: SortOptions,
    /// The best key so far: the last batch's last.
    best: Option<ArrayRef>,
}

impl Climb {
    /// `b` from its last row to its first, where it climbs.
    fn next(&mut self, b: &RecordBatch) -> Result<Option<RecordBatch>> {
        let rows = b.num_rows();
        let some = UInt32Array::from_iter_values((0..=8).map(|i| ((rows - 1) * i / 8) as u32));
        let keys = take(b.column(self.key), &some, None)?;
        let after = make_comparator(&keys, &keys, self.options)?;
        let beats = match &self.best {
            Some(best) => make_comparator(&keys, best, self.options)?(8, 0).is_lt(),
            None => true,
        };
        if !beats || !(1..=8).all(|i| after(i - 1, i).is_gt()) {
            return Ok(None);
        }
        self.best = Some(keys.slice(8, 1));
        Ok(Some(take_record_batch(b, &UInt32Array::from_iter_values((0..rows as u32).rev()))?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{AsArray, Int64Array, StringViewArray};
    use datafusion::arrow::datatypes::Int64Type;

    /// A batch whose rows climb is turned, and each after it as long as they go on climbing: not one whose rows lie in the
    /// order, in none, all alike, or that is no better than the last.
    #[test]
    fn a_batch_that_climbs_is_turned() {
        let batch = |v: Vec<Option<i64>>| RecordBatch::try_from_iter([("k", Arc::new(Int64Array::from(v)) as ArrayRef), ("s", Arc::new(StringViewArray::from_iter_values((0..100).map(|i| i.to_string()))) as ArrayRef)]).unwrap();
        let climb = |desc: bool| Climb { key: 0, options: SortOptions { descending: desc, nulls_first: desc }, best: None };
        let from = |at: i64| (at..at + 100).map(Some).collect::<Vec<_>>();
        let back = |mut v: Vec<Option<i64>>| {
            v.reverse();
            v
        };
        let mut c = climb(true);
        for at in [0, 100, 250] {
            let b = c.next(&batch(from(at))).unwrap().expect("it climbs");
            assert_eq!((b.column(0).as_primitive::<Int64Type>().value(0), b.column(1).as_string_view().value(0)), (at + 99, "99"));
            assert_eq!(b.column(0).as_primitive::<Int64Type>().value(99), at);
        }
        assert!(c.next(&batch(from(200))).unwrap().is_none(), "it climbs, but not past the last");
        assert!(climb(false).next(&batch(back(from(0)))).unwrap().is_some(), "the least first");
        for (v, desc) in [(from(0), false), (back(from(0)), true), ((0..100).map(|i| Some(i * 37 % 100)).collect(), true), (vec![Some(1); 100], true), (vec![None; 100], true)] {
            assert!(climb(desc).next(&batch(v.clone())).unwrap().is_none(), "{v:?} {desc}");
        }
    }
}
