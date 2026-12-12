//! A filter's conditions in turn: each is worked out only on the rows the ones before it kept, as DuckDB's selection
//! vectors do. DataFusion works a filter's AND out a level at a time, and copies a batch for the next level only where
//! one condition alone keeps a fifth of the rows or fewer; otherwise every condition runs on every row, and where it
//! does copy, it copies all of the batch's columns, not the next condition's. TPC-H q6's five conditions
//! (`l_shipdate >= … AND l_shipdate < … AND l_discount >= … AND l_discount <= … AND l_quantity < 24`) took 12.4 ns a
//! row at SF10, more than the rest of the query: the first two keep 15% of the rows, and the last three need run on
//! no others. Worked out in turn, a filter's conditions run on the whole batch while they keep more than a fifth of
//! its rows (a mask, ANDed), then on the rows left (their indices), each on only the columns it reads.
//!
//! A row's answer is the same: a filter keeps a row where every condition is true, and a condition is worked out on
//! no row it wasn't before. DataFusion works a condition out on every row, or on the rows one condition before it
//! kept; here, on the rows all the conditions before it kept, or every row. So no error a row would raise (a division
//! by a zero an earlier condition rules out) shows up that the written order hid, and the conditions keep their
//! written order.
//!
//! `InTurnExec` runs the filter it was made from with `InTurn` for its predicate, and is that filter to everything
//! that looks at a plan: its downcasts (`downcast_delegate`), its name, its text in EXPLAIN, its properties (the
//! constants and equal columns a filter's `=`s give) and its estimates. `Turns` wraps each filter of two or more
//! conditions, last of the physical rules, where the filters are where they will run.

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::buffer::{BooleanBuffer, MutableBuffer};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{internal_err, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::{collect_columns, split_conjunction};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::filter_pushdown::{ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, InputDistributionRequirements, PhysicalExpr, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, Statistics, StatisticsArgs,
};
use datafusion::physical_expr::OrderingRequirements;
use std::any::Any;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// A condition, and what it needs to run on fewer rows: the columns it reads (by their places in the batch), and
/// itself over those columns alone.
#[derive(Debug)]
struct Term {
    whole: Arc<dyn PhysicalExpr>,
    reads: Vec<usize>,
    narrow: Arc<dyn PhysicalExpr>,
}

impl Term {
    fn new(whole: Arc<dyn PhysicalExpr>) -> Result<Self> {
        let mut reads: Vec<usize> = collect_columns(&whole).iter().map(|c| c.index()).collect();
        reads.sort_unstable();
        reads.dedup();
        let narrow = whole
            .clone()
            .transform(|e| {
                Ok(match e.downcast_ref::<Column>() {
                    Some(c) => Transformed::yes(Arc::new(Column::new(c.name(), reads.binary_search(&c.index()).expect("a column it reads"))) as _),
                    None => Transformed::no(e),
                })
            })
            .data()?;
        Ok(Term { whole, reads, narrow })
    }
}

/// A filter's conditions, ANDed, worked out in turn (the module's doc). Its value is a row's: true where every
/// condition is, false elsewhere (a NULL is false, as a filter takes it).
#[derive(Debug)]
pub struct InTurn {
    terms: Vec<Term>,
}

impl InTurn {
    pub fn new(terms: Vec<Arc<dyn PhysicalExpr>>) -> Result<Self> {
        Ok(InTurn { terms: terms.into_iter().map(Term::new).collect::<Result<_>>()? })
    }
}

impl PartialEq for InTurn {
    fn eq(&self, other: &Self) -> bool {
        self.terms.len() == other.terms.len() && self.terms.iter().zip(&other.terms).all(|(a, b)| a.whole.eq(&b.whole))
    }
}

impl Eq for InTurn {}

impl Hash for InTurn {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.terms.iter().for_each(|t| t.whole.hash(state));
    }
}

impl std::fmt::Display for InTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        for (i, t) in self.terms.iter().enumerate() {
            write!(f, "{}{}", if i > 0 { " AND " } else { "" }, t.whole)?;
        }
        Ok(())
    }
}

/// The rows `value` (a condition's, `rows` long) is true on: its values where it isn't NULL.
fn trues(value: ColumnarValue, rows: usize) -> Result<BooleanBuffer> {
    let array = value.into_array(rows)?;
    let Some(b) = array.as_boolean_opt() else { return internal_err!("a filter's condition gave {}, not a boolean", array.data_type()) };
    Ok(match b.nulls() {
        Some(n) => b.values() & n.inner(),
        None => b.values().clone(),
    })
}

impl PhysicalExpr for InTurn {
    fn data_type(&self, _: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let rows = batch.num_rows();
        let none = || Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(BooleanBuffer::new_unset(rows), None))));
        // (the rows kept so far: a mask while they are many, their indices once a fifth or fewer are left)
        let mut kept: Option<BooleanBuffer> = None;
        let mut left: Option<UInt32Array> = None;
        for (i, t) in self.terms.iter().enumerate() {
            if let Some(at) = &left {
                let columns: Vec<ArrayRef> = t.reads.iter().map(|&c| take(batch.column(c), at, None)).collect::<std::result::Result<_, _>>()?;
                let schema = Arc::new(batch.schema().project(&t.reads)?);
                let some = RecordBatch::try_new_with_options(schema, columns, &RecordBatchOptions::new().with_row_count(Some(at.len())))?;
                let these = trues(t.narrow.evaluate(&some)?, at.len())?;
                let still: UInt32Array = these.set_indices().map(|j| at.value(j)).collect();
                if still.is_empty() {
                    return none();
                }
                left = Some(still);
                continue;
            }
            let these = trues(t.whole.evaluate(batch)?, rows)?;
            let all = match kept.take() {
                Some(k) => &k & &these,
                None => these,
            };
            let count = all.count_set_bits();
            if count == 0 {
                return none();
            }
            if count * 5 <= rows && i + 1 < self.terms.len() {
                left = Some(all.set_indices().map(|j| j as u32).collect());
            } else {
                kept = Some(all);
            }
        }
        let mask = match (kept, left) {
            (Some(k), _) => k,
            (None, Some(at)) => {
                let mut bits = MutableBuffer::from_len_zeroed(rows.div_ceil(8));
                at.values().iter().for_each(|&j| datafusion::arrow::util::bit_util::set_bit(bits.as_slice_mut(), j as usize));
                BooleanBuffer::new(bits.into(), 0, rows)
            }
            (None, None) => BooleanBuffer::new_set(rows), // (no conditions: `Turns` makes none such)
        };
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(mask, None))))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.terms.iter().map(|t| &t.whole).collect()
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(InTurn::new(children)?))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (i, t) in self.terms.iter().enumerate() {
            if i > 0 {
                write!(f, " AND ")?;
            }
            t.whole.fmt_sql(f)?;
        }
        Ok(())
    }
}

/// A filter run with its conditions in turn, and shown as the filter it was made from (the module's doc).
#[derive(Debug)]
pub struct InTurnExec {
    shown: Arc<dyn ExecutionPlan>,
    runs: Arc<dyn ExecutionPlan>,
}

impl InTurnExec {
    /// `filter` (a `FilterExec`) with its conditions in turn; None for one of fewer than two conditions.
    pub fn of(filter: Arc<dyn ExecutionPlan>) -> Result<Option<Self>> {
        let Some(f) = filter.downcast_ref::<FilterExec>() else { return Ok(None) };
        let terms: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(f.predicate()).into_iter().cloned().collect();
        if terms.len() < 2 {
            return Ok(None);
        }
        let runs = Arc::new(FilterExecBuilder::from(f).with_predicate(Arc::new(InTurn::new(terms)?)).build()?);
        Ok(Some(InTurnExec { shown: filter, runs }))
    }
}

impl DisplayAs for InTurnExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.shown.fmt_as(t, f)
    }
}

impl ExecutionPlan for InTurnExec {
    fn name(&self) -> &str {
        self.shown.name()
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.shown.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.shown.properties()
    }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        self.shown.apply_expressions(f)
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.shown.input_distribution_requirements()
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        self.shown.required_input_ordering()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.shown.maintains_input_order()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.shown.benefits_from_input_partitioning()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.shown.children()
    }

    /// The filter over `children`, in turn again (a fresh run's metrics too: `reset_state` comes here).
    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let filter = self.shown.clone().replace_children(children, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))?;
        Ok(match InTurnExec::of(filter.clone())? {
            Some(again) => Arc::new(again),
            None => filter,
        })
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.runs.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.runs.metrics()
    }

    #[allow(deprecated)]
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.shown.partition_statistics(partition)
    }

    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        self.shown.statistics_from_inputs(input_stats, args)
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.shown.child_stats_requests(partition)
    }

    fn supports_limit_pushdown(&self) -> bool {
        self.shown.supports_limit_pushdown()
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let filter = self.shown.with_fetch(limit)?;
        Some(match InTurnExec::of(filter.clone()).ok()? {
            Some(again) => Arc::new(again),
            None => filter,
        })
    }

    fn fetch(&self) -> Option<usize> {
        self.shown.fetch()
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.shown.cardinality_effect()
    }

    /// A filter offered from above goes on to the scans below as through the filter it is (a join's filter within a
    /// spread step, `spmd::filtered`: DataFusion's Post pushdown, after this module's rule), and the filter's own
    /// conditions as the filter's go.
    fn gather_filters_for_pushdown(&self, phase: FilterPushdownPhase, parent_filters: Vec<Arc<dyn PhysicalExpr>>, config: &ConfigOptions) -> Result<FilterDescription> {
        self.shown.gather_filters_for_pushdown(phase, parent_filters, config)
    }

    /// As the filter takes what its input took; a filter it then makes anew runs in turn again.
    fn handle_child_pushdown_result(&self, phase: FilterPushdownPhase, child_pushdown_result: ChildPushdownResult, config: &ConfigOptions) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut done = self.shown.handle_child_pushdown_result(phase, child_pushdown_result, config)?;
        if let Some(node) = done.updated_node.take() {
            done.updated_node = Some(match InTurnExec::of(node.clone())? {
                Some(again) => Arc::new(again),
                None => node,
            });
        }
        Ok(done)
    }
}

/// Each filter of two or more conditions runs them in turn (the module's doc).
#[derive(Debug)]
pub struct Turns;

/// It turns a filter of two or more terms and nothing else (`InTurnExec::of`).
impl crate::optimize::PhysicalLooks for Turns {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        crate::optimize::any_exec(plan, &mut |p| !(p.as_ref() as &dyn Any).is::<InTurnExec>() && p.downcast_ref::<FilterExec>().is_some_and(|f| split_conjunction(f.predicate()).len() > 1))
    }
}

impl PhysicalOptimizerRule for Turns {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|p| {
            if (p.as_ref() as &dyn Any).is::<InTurnExec>() {
                return Ok(Transformed::no(p));
            }
            Ok(match InTurnExec::of(p.clone())? {
                Some(t) => Transformed::yes(Arc::new(t) as Arc<dyn ExecutionPlan>),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        "turns"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Date32Array, Float64Array, Int32Array, StringArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{col, lit, BinaryExpr};
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// 2,000 rows: `a` 0..2000, `n` with NULLs, `d` dates, `p` prices, `s` strings with NULLs.
    fn table() -> RecordBatch {
        let rows = 0..2000i32;
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("n", DataType::Int32, true),
            Field::new("d", DataType::Date32, false),
            Field::new("p", DataType::Float64, false),
            Field::new("s", DataType::Utf8, true),
        ]);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(rows.clone().collect::<Vec<_>>())),
            Arc::new(Int32Array::from(rows.clone().map(|i| (i % 7 != 0).then_some(i * 31 % 50)).collect::<Vec<_>>())),
            Arc::new(Date32Array::from(rows.clone().map(|i| 19_000 + i * 17 % 900).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.clone().map(|i| (i * 13 % 101) as f64 / 10.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.map(|i| (i % 5 != 0).then(|| ["x", "y", "xz"][i as usize % 3])).collect::<Vec<_>>())),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// A session as the engine's, in 100-row batches, with `Turns` or without it.
    fn session(turns: bool) -> SessionContext {
        let rules = crate::optimize::physical_rules().into_iter().filter(|r| turns || r.name() != "turns").collect();
        let state = SessionStateBuilder::new()
            .with_config(crate::optimize::config(SessionConfig::new().with_target_partitions(2).with_batch_size(100)))
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(rules)
            .build();
        let ctx = SessionContext::new_with_state(state);
        let t = table();
        let parts: Vec<Vec<RecordBatch>> = (0..4).map(|i| vec![t.slice(i * 500, 500)]).collect();
        ctx.register_table("t", Arc::new(datafusion::datasource::MemTable::try_new(t.schema(), parts).unwrap())).unwrap();
        ctx
    }

    fn in_turn_filters(plan: &Arc<dyn ExecutionPlan>) -> usize {
        let here = usize::from((plan.as_ref() as &dyn Any).is::<InTurnExec>());
        here + plan.children().into_iter().map(in_turn_filters).sum::<usize>()
    }

    /// The query's plan text, its rows (sorted), and how many of its filters work their conditions out in turn.
    async fn run(ctx: SessionContext, sql: &str) -> (String, String, usize) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let turns = in_turn_filters(&plan);
        let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        (text, datafusion::arrow::util::pretty::pretty_format_batches(&rows).unwrap().to_string(), turns)
    }

    /// A filter of two or more conditions works them out in turn, and keeps the rows the filter did, with the same
    /// plan text: NULLs, conditions that keep every row or none, ones that cut to a fifth early or late, and ones
    /// that aren't plain comparisons. A condition that would fail on rows an earlier one drops (a division by zero)
    /// isn't worked out on them. One condition is left as it was.
    #[tokio::test]
    async fn conditions_in_turn_keep_the_rows_the_filter_did() {
        for (sql, turns) in [
            ("SELECT a FROM t WHERE a >= 200 AND a < 1500 AND p > 1.0 AND s IS NOT NULL AND d < DATE '2024-03-01' ORDER BY a", 1),
            ("SELECT a, n FROM t WHERE n > 20 AND a < 1500 AND p > 2.5 ORDER BY a", 1),
            ("SELECT a FROM t WHERE a < 100 AND n IS NULL AND s LIKE 'x%' ORDER BY a", 1),
            ("SELECT a FROM t WHERE a > 1900 AND 1000 / (a - 50) > 0 AND p < 9.0 ORDER BY a", 1),
            ("SELECT a FROM t WHERE p > 5.0 AND s = 'y' AND n <> 4 AND a % 3 = 1 ORDER BY a", 1),
            ("SELECT a FROM t WHERE a > 5000 AND p > 1.0 ORDER BY a", 1),
            ("SELECT a FROM t WHERE a >= 0 AND p >= 0 ORDER BY a", 1),
            ("SELECT count(*) FROM t WHERE d >= DATE '2022-01-01' AND d < DATE '2023-01-01' AND p BETWEEN 2.0 AND 4.0 AND n < 24", 1),
            ("SELECT a FROM t WHERE a > 1900 ORDER BY a", 0),
        ] {
            let ((text, rows, n), (plain_text, plain_rows, plain_n)) = (run(session(true), sql).await, run(session(false), sql).await);
            assert_eq!((n, plain_n), (turns, 0), "{sql}: {text}");
            assert_eq!(text, plain_text, "{sql}");
            assert_eq!(rows, plain_rows, "{sql}");
        }
    }

    /// `InTurn`'s value is the AND's where that is true, and false elsewhere (a NULL too), whichever way the rows
    /// are kept: every condition on every row, or on the rows left.
    #[test]
    fn in_turn_is_the_and_a_filter_takes() {
        let batch = table();
        let schema = batch.schema();
        let cmp = |c: &str, op: Operator, v: datafusion::common::ScalarValue| -> Arc<dyn PhysicalExpr> { Arc::new(BinaryExpr::new(col(c, &schema).unwrap(), op, lit(v))) };
        let i = |v: i32| datafusion::common::ScalarValue::Int32(Some(v));
        let f = |v: f64| datafusion::common::ScalarValue::Float64(Some(v));
        let cases: Vec<Vec<Arc<dyn PhysicalExpr>>> = vec![
            vec![cmp("a", Operator::Lt, i(300)), cmp("n", Operator::Gt, i(10)), cmp("p", Operator::Lt, f(6.0))], // (a fifth left after one)
            vec![cmp("n", Operator::Gt, i(10)), cmp("p", Operator::Lt, f(6.0)), cmp("a", Operator::Lt, i(300)), cmp("n", Operator::Lt, i(40))], // (late)
            vec![cmp("a", Operator::GtEq, i(0)), cmp("n", Operator::GtEq, i(0))], // (every row, then the NULLs out)
            vec![cmp("a", Operator::Gt, i(5000)), cmp("n", Operator::Gt, i(1))], // (none)
            vec![cmp("a", Operator::Lt, i(10)), cmp("n", Operator::Gt, i(1000))], // (none, from the rows left)
            vec![cmp("p", Operator::Gt, f(1.0)), cmp("a", Operator::Lt, i(100))], // (a fifth or fewer only at the last)
        ];
        for terms in cases {
            let and = terms.iter().cloned().reduce(|l, r| Arc::new(BinaryExpr::new(l, Operator::And, r))).unwrap();
            let want = trues(and.evaluate(&batch).unwrap(), batch.num_rows()).unwrap();
            let got = InTurn::new(terms).unwrap().evaluate(&batch).unwrap().into_array(batch.num_rows()).unwrap();
            assert_eq!(got.null_count(), 0, "{and}");
            assert_eq!(got.as_boolean().values(), &want, "{and}");
        }
    }

    /// The wrapped filter is the filter to whatever looks: its downcast, name, properties and text; a new input, a
    /// limit or a reset keeps it in turn, and `Turns` doesn't wrap it twice.
    #[tokio::test]
    async fn it_is_the_filter_it_was_made_from() {
        let ctx = session(false);
        let plan = ctx.sql("SELECT a FROM t WHERE a = 3 AND p > 1.0").await.unwrap().create_physical_plan().await.unwrap();
        let mut found = None;
        plan.apply(|p| {
            if p.downcast_ref::<FilterExec>().is_some() {
                found = Some(p.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let found = found.expect("a filter");
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(InTurnExec::of(found.clone()).unwrap().expect("two conditions"));
        assert!(wrapped.downcast_ref::<FilterExec>().is_some());
        assert_eq!(wrapped.name(), "FilterExec");
        assert!(Arc::ptr_eq(wrapped.properties(), found.properties()));
        assert_eq!(displayable(wrapped.as_ref()).one_line().to_string(), displayable(found.as_ref()).one_line().to_string());
        let is_turn = |p: &Arc<dyn ExecutionPlan>| (p.as_ref() as &dyn Any).is::<InTurnExec>();
        assert!(is_turn(&wrapped.clone().reset_state().unwrap()));
        let children = found.children().into_iter().cloned().collect();
        assert!(is_turn(&wrapped.clone().replace_children(children, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute)).unwrap()));
        assert!(is_turn(&wrapped.with_fetch(Some(5)).unwrap()));
        let again = Turns.optimize(wrapped.clone(), &ConfigOptions::default()).unwrap();
        assert!(Arc::ptr_eq(&again, &wrapped), "not wrapped twice");
        // (a filter offered from above goes on to its input as through the filter, in either phase: a join's filter in a
        // spread step reaches its scans, 12-02 train run 46832844431)
        let offered: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        for phase in [FilterPushdownPhase::Pre, FilterPushdownPhase::Post] {
            let (theirs, ours) = (found.gather_filters_for_pushdown(phase, vec![offered.clone()], &ConfigOptions::default()).unwrap(), wrapped.gather_filters_for_pushdown(phase, vec![offered.clone()], &ConfigOptions::default()).unwrap());
            assert_eq!(format!("{:?}", ours.parent_filters()), format!("{:?}", theirs.parent_filters()), "{phase:?}");
            assert_eq!(format!("{:?}", ours.self_filters()), format!("{:?}", theirs.self_filters()), "{phase:?}");
        }
    }

    /// The wrapped filter's statistics are the filter's, by DataFusion 55's walk (`StatisticsContext::compute`, which calls
    /// `statistics_from_inputs` with its children's), whole and per partition, so a join above it sizes its sides as above
    /// the filter: none are lost to the deprecated `partition_statistics` answering unknown (L2's #1616 finding).
    #[tokio::test]
    async fn its_statistics_are_the_filters() {
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
        let ctx = session(false);
        let plan = ctx.sql("SELECT a FROM t WHERE a < 500 AND p > 1.0").await.unwrap().create_physical_plan().await.unwrap();
        let mut found = None;
        plan.apply(|p| {
            if p.downcast_ref::<FilterExec>().is_some() {
                found = Some(p.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let found = found.expect("a filter");
        let wrapped: Arc<dyn ExecutionPlan> = Arc::new(InTurnExec::of(found.clone()).unwrap().expect("two conditions"));
        let walk = |p: &Arc<dyn ExecutionPlan>, part: Option<usize>| StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new().with_partition(part)).unwrap();
        let whole = walk(&wrapped, None);
        assert!(whole.num_rows.get_value().is_some(), "its rows are known: {whole:?}");
        assert_eq!(whole, walk(&found, None));
        for part in 0..found.properties().partitioning.partition_count() {
            assert_eq!(walk(&wrapped, Some(part)), walk(&found, Some(part)), "partition {part}");
        }
    }
}
