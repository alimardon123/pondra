//! `SELECT user_id, phrase, count(*) FROM hits GROUP BY user_id, phrase LIMIT 10`, with no ORDER BY: any ten groups answer it.
//!
//! DataFusion makes every group, 1.2 million of them, and gives the first ten that come out. So where a LIMIT stands right above a
//! GROUP BY, and more rows are expected than a look at them costs, the groups are picked first (`AnyGroupsExec`, below the
//! grouping's first step): of the first batch any partition reads, the `n` groups whose last row there is the longest ago. Every
//! row of those goes up, and no row of another, so each group's aggregates are whole, and the grouping holds `n` groups. (The ones
//! left behind, as a group with many rows still to come was mostly just met: the empty text of a column that is mostly empty, a
//! tenant that has just come.)
//!
//! Where the groups are few, looking each row up would cost what the grouping does, so every row goes up as before. The batch tells:
//! its second half brings hardly a group that its first hadn't (`coming`: its first 1,024 rows say so already, where they are very
//! few), or it has fewer than `n`, or more than one row in `SHARE` of it is of the `n`. All it cost then is that one look.
//!
//! One node's plan alone: over a spread query's slices each node would pick its own (`optimize::spread`; and `spmd::spread` refuses
//! an `AnyGroupsExec`). A key a row isn't told apart by at its bytes (a float, jsonb: `row_keys::tells_apart`) or that is another when
//! asked again (`random()`) stays as it was.
use crate::optimize::{any_exec, execs_down, expected, PhysicalLooks};
use crate::row_keys::{met_by, tells_apart, RowKeys};
use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{filter_record_batch, take_arrays};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::group_values::new_group_values;
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{replace_children_if_necessary, CardinalityEffect};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, InputOrderMode, PhysicalExpr, PlanProperties, StatisticsArgs};
use futures::{StreamExt, TryStreamExt};
use std::sync::{Arc, OnceLock};

/// The most groups a LIMIT asks for that are picked first: their keys are looked up for every row.
const MOST: usize = 1024;
/// The rows from which on it pays, by the planner's estimate: fewer are grouped in the time a look takes.
const ROWS: usize = 1 << 17;
/// The groups there must be for each one picked, by the planner's estimate; and the rows of the first batch for each of a picked group.
const SHARE: usize = 8;

/// The rows of the first batch that tell first whether the groups are few.
const LOOK: usize = 1024;

/// Picks the groups a LIMIT gives before they are made (the module's doc). After the rules that place the grouping's steps.
#[derive(Debug)]
pub struct AnyGroups;

impl PhysicalLooks for AnyGroups {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| limit(p).is_some_and(|n| picked(p, n).is_some())) }
}

impl PhysicalOptimizerRule for AnyGroups {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        execs_down(plan, &mut |p| {
            let Some((n, by)) = limit(&p).and_then(|n| Some((n, picked(&p, n)?))) else { return Ok(Transformed::no(p)) };
            Ok(Transformed::yes(over(&p, n, by)?))
        })
        .data()
    }

    fn name(&self) -> &str { "any_groups" }

    fn schema_check(&self) -> bool { true }
}

/// How many rows `plan` is asked for, where it is a LIMIT with no order.
fn limit(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    match plan.name() {
        "GlobalLimitExec" => plan.downcast_ref::<GlobalLimitExec>().and_then(|l| l.fetch()?.checked_add(l.skip())),
        "LocalLimitExec" | "CoalescePartitionsExec" => plan.fetch(),
        _ => None,
    }
    .filter(|n| (1..=MOST).contains(n))
}

/// The one step under `plan` that gives a row for each of its rows, or takes what a grouping's first step made to its second.
fn next(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    // (no GlobalLimitExec: one that skips rows needs more groups than the LIMIT above it, and is asked by itself)
    let through = matches!(plan.name(), "LocalLimitExec" | "CoalescePartitionsExec" | "ProjectionExec" | "CooperativeExec" | "RepartitionExec");
    if through { plan.children().first().copied() } else { None }
}

/// The grouping's step that reads the rows, under `plan`: its only one, or the first of its two.
fn reads(plan: &Arc<dyn ExecutionPlan>, whole: bool) -> Option<&AggregateExec> {
    let Some(a) = plan.downcast_ref::<AggregateExec>() else { return reads(next(plan)?, whole) };
    // (one over rows in the order of its groups stops by itself)
    let plain = a.group_expr().is_single() && !a.group_expr().is_empty() && a.limit_options().is_none() && *a.input_order_mode() == InputOrderMode::Linear;
    match a.mode() {
        _ if !plain => None,
        AggregateMode::Final | AggregateMode::FinalPartitioned if !whole => reads(a.input(), true),
        AggregateMode::Partial if whole => Some(a),
        AggregateMode::Single | AggregateMode::SinglePartitioned if !whole => Some(a),
        _ => None,
    }
}

/// The keys that `n` groups of the GROUP BY under `plan` are picked by, where that pays.
fn picked(plan: &Arc<dyn ExecutionPlan>, n: usize) -> Option<Keys> {
    let a = reads(plan, false).filter(|a| !a.input().is::<AnyGroupsExec>())?;
    let schema = a.input().schema();
    // (asked here and by the grouping: the same answer twice)
    let told = |e: &Arc<dyn PhysicalExpr>| !is_volatile(e) && e.return_field(&schema).is_ok_and(|f| tells_apart(&f));
    let by = a.group_expr().expr().iter().map(|(e, _)| Some(e.clone()).filter(told)).collect::<Option<_>>()?;
    let pays = expected(a.input().as_ref())? >= ROWS && expected(a)? >= n * SHARE;
    pays.then_some(by)
}

/// `plan` with `n` groups picked below the step that reads the rows (`reads`).
fn over(plan: &Arc<dyn ExecutionPlan>, n: usize, by: Keys) -> Result<Arc<dyn ExecutionPlan>> {
    let a = plan.downcast_ref::<AggregateExec>();
    let below = match a.filter(|a| !matches!(a.mode(), AggregateMode::Final | AggregateMode::FinalPartitioned)) {
        Some(a) => Arc::new(AnyGroupsExec::new(a.input().clone(), n, by)),
        None => over(plan.children()[0], n, by)?,
    };
    replace_children_if_necessary(plan.clone(), vec![below])
}

/// What a row is grouped by.
type Keys = Arc<[Arc<dyn PhysicalExpr>]>;

/// The rows of `n` groups of its input, the same ones in every partition, picked as the first rows come; or all rows, where
/// the groups are few.
#[derive(Debug)]
struct AnyGroupsExec {
    input: Arc<dyn ExecutionPlan>,
    n: usize,
    by: Keys,
    /// (None: every row; made anew with each copy of the step, as a recursive query runs its step again)
    picked: Arc<OnceLock<Option<RowKeys>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl AnyGroupsExec {
    fn new(input: Arc<dyn ExecutionPlan>, n: usize, by: Keys) -> Self { AnyGroupsExec { input, n, by, picked: Arc::default(), metrics: ExecutionPlanMetricsSet::new() } }
}

/// Do rows of these groups, each group's number the more the later it was met, still meet new ones: does their second half bring
/// one in `SHARE` of them all?
fn coming(at: &[usize]) -> bool {
    let met = |at: &[usize]| at.iter().max().map_or(0, |g| g + 1);
    let (all, half) = (met(at), met(&at[..at.len() / 2]));
    (all - half) * SHARE > all
}

/// The `n` groups that rows of these keys left the longest ago; None where the groups are few, or the rows of those are many.
fn pick(key: &[ArrayRef], schema: SchemaRef, n: usize) -> Result<Option<RowKeys>> {
    let (mut groups, mut at, mut rest) = (new_group_values(schema, &GroupOrdering::None)?, vec![], vec![]);
    let (rows, first) = (key[0].len(), key[0].len().min(LOOK));
    let part = |from, len| key.iter().map(|c| c.slice(from, len)).collect::<Vec<_>>();
    groups.intern(&part(0, first), &mut at)?;
    if !coming(&at) {
        return Ok(None);
    }
    groups.intern(&part(first, rows - first), &mut rest)?;
    at.append(&mut rest);
    if groups.len() < n || !coming(&at) {
        return Ok(None);
    }
    let mut last = vec![0; groups.len()]; // (the last row of each)
    at.iter().enumerate().for_each(|(row, g)| last[*g] = row as u32);
    let mut left = last.clone();
    left.sort_unstable();
    left.truncate(n);
    if at.iter().filter(|g| last[**g] <= left[n - 1]).count() * SHARE > rows {
        return Ok(None);
    }
    RowKeys::of(vec![take_arrays(key, &UInt32Array::from(left), None)?], None).map(Some)
}

/// The rows of `batch` that count.
fn counted(batch: RecordBatch, n: usize, by: &[Arc<dyn PhysicalExpr>], picked: &OnceLock<Option<RowKeys>>) -> Result<RecordBatch> {
    let key = || by.iter().map(|e| e.evaluate(&batch)?.into_array(batch.num_rows())).collect::<Result<Vec<_>>>();
    let first = || {
        let fields = by.iter().map(|e| e.return_field(batch.schema_ref())).collect::<Result<Vec<_>>>()?;
        pick(&key()?, Arc::new(Schema::new(fields)), n)
    };
    // (a key that can't be made, or isn't grouped here, is the GROUP BY's to refuse)
    let Some(keys) = picked.get_or_init(|| first().unwrap_or(None)) else { return Ok(batch) };
    Ok(filter_record_batch(&batch, &BooleanArray::new(met_by(&[keys], &key()?, true)?, None))?)
}

impl DisplayAs for AnyGroupsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "AnyGroupsExec: groups={}, by=[{}]", self.n, self.by.iter().map(|e| e.to_string()).collect::<Vec<_>>().join(", "))
    }
}

impl ExecutionPlan for AnyGroupsExec {
    fn name(&self) -> &str { "AnyGroupsExec" }

    fn properties(&self) -> &Arc<PlanProperties> { self.input.properties() }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![&self.input] }

    fn maintains_input_order(&self) -> Vec<bool> { vec![true] }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> { vec![false] }

    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { Ok(TreeNodeRecursion::Continue) }

    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(AnyGroupsExec::new(children.swap_remove(0), self.n, self.by.clone())))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> { vec![ChildStats::At(partition)] }

    /// (Its input's: every row may count.)
    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> { Ok(Arc::new(input[0].as_ref().clone().to_inexact())) }

    fn cardinality_effect(&self) -> CardinalityEffect { CardinalityEffect::LowerEqual }

    fn metrics(&self) -> Option<MetricsSet> { Some(self.metrics.clone_inner()) }

    fn execute(&self, p: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (n, by, picked, time) = (self.n, self.by.clone(), self.picked.clone(), BaselineMetrics::new(&self.metrics, p));
        let rows = self.input.execute(p, ctx)?.try_filter(|b| std::future::ready(b.num_rows() > 0)).map(move |b| {
            let batch = b?;
            let _time = time.elapsed_compute().timer();
            let batch = counted(batch, n, &by, &picked)?;
            time.record_output(batch.num_rows());
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows.try_filter(|b| std::future::ready(b.num_rows() > 0)))))
    }
}

#[cfg(all(test, feature = "lake"))]
mod tests {
    use super::*;
    use crate::unread::tests::{ran, rows_of, session_of};
    use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::SessionContext;
    use std::collections::HashSet;

    /// 200,000 rows: `u` of 40,000 users, `s` of 400 texts (most of them empty) and `f` of 100 each NULL here and there, `few` of 20.
    fn table(without: &str) -> SessionContext {
        let rows = |from: i64| {
            let all = || from..from + 8000;
            RecordBatch::try_from_iter(vec![
                ("u", Arc::new(all().map(|i| (i % 101 != 0).then_some(i * 7919 % 40_000)).collect::<Int64Array>()) as ArrayRef),
                ("s", Arc::new(all().map(|i| (i % 103 != 0).then(|| if i % 5 > 0 { String::new() } else { format!("a longer phrase, {}", i % 2000) })).collect::<StringArray>())),
                ("f", Arc::new(all().map(|i| (i % 97 != 0).then_some((i % 100) as f64)).collect::<Float64Array>())),
                ("few", Arc::new(all().map(|i| Some(i % 20)).collect::<Int64Array>())),
                ("v", Arc::new(all().map(Some).collect::<Int64Array>())),
            ])
            .unwrap()
        };
        session_of(&(0..25).map(|b| rows(b * 8000)).collect::<Vec<_>>(), without)
    }

    fn picks(plan: &Arc<dyn ExecutionPlan>) -> bool { any_exec(plan, &mut |p| p.is::<AnyGroupsExec>()) }

    /// The table's lines of a printed answer, without the padding that follows its widest value.
    fn lines(rows: &str) -> HashSet<String> { rows.lines().filter(|l| l.starts_with("| ")).map(|l| l.split_whitespace().collect::<Vec<_>>().join(" ")).collect() }

    #[tokio::test]
    async fn a_limit_with_no_order_gives_whole_groups() {
        let (ctx, plain) = (table(""), table("any_groups"));
        for (sql, limit, picked) in [
            ("SELECT u, count(*) AS n, sum(v) AS v, min(s) AS s FROM t GROUP BY u", " LIMIT 10", 10),
            ("SELECT u, s, count(*) AS n, count(DISTINCT v) AS v FROM t GROUP BY u, s", " LIMIT 10 OFFSET 7", 10),
            ("SELECT s, sum(v) * 2 AS v, count(*) FILTER (WHERE few = 1) AS n FROM t GROUP BY s", " LIMIT 3", 3),
            ("SELECT u, s, sum(v) AS v FROM t GROUP BY s, u", " LIMIT 200", 200),
            ("SELECT u % 30000 AS u, coalesce(s, '-') AS s, count(*) AS n FROM t GROUP BY u % 30000, coalesce(s, '-')", " LIMIT 10", 10),
        ] {
            let (plan, some) = ran(&ctx, &format!("{sql}{limit}")).await;
            assert!(picks(&plan), "{sql}: {}", displayable(plan.as_ref()).indent(true));
            let (plan_of_all, all) = ran(&plain, sql).await;
            assert!(!picks(&plan_of_all));
            let (some, all) = (lines(&some), lines(&all));
            assert_eq!(some.len(), picked + 1, "{sql}: that many groups, and the names"); // (each group once: a set)
            assert!(some.is_subset(&all), "{sql}: {:?}", some.difference(&all).collect::<Vec<_>>());
            // (run anew it picks anew)
            let anew = rows_of(&ctx, datafusion::physical_plan::execution_plan::reset_plan_states(plan).unwrap()).await;
            assert!(lines(&anew).is_subset(&all) && lines(&anew).len() == picked + 1, "{sql}");
        }
    }

    #[tokio::test]
    async fn every_row_counts_where_the_groups_are_few() {
        let (ctx, plain) = (table(""), table("any_groups"));
        for (sql, groups) in [("SELECT few, count(*) AS n, sum(v) AS v FROM t GROUP BY few", 20), ("SELECT s, few, count(u) AS n FROM t GROUP BY s, few", 436)] {
            for limit in [1, 15, 30] {
                let (plan, some) = ran(&ctx, &format!("{sql} LIMIT {limit}")).await;
                assert!(picks(&plan), "no estimate says they are few");
                let all = ran(&plain, sql).await.1;
                assert!(lines(&some).is_subset(&lines(&all)), "{sql} LIMIT {limit}");
                assert_eq!(lines(&some).len(), groups.min(limit) + 1, "{sql} LIMIT {limit}");
            }
        }
    }

    #[test]
    fn few_groups_are_told_by_the_rows_that_bring_no_new_one() {
        let at = |of: fn(usize) -> usize, rows: usize| (0..rows).map(of).collect::<Vec<_>>();
        assert!(coming(&at(|i| i, 1024)) && coming(&at(|i| i / 10, 1024)) && coming(&[0, 1]));
        assert!(!coming(&at(|i| i % 500, 1024)) && !coming(&at(|_| 0, 1024)) && !coming(&[]));
        // (picked: the ones left longest ago; none where they are few, or most rows are theirs)
        let key = |of: fn(usize) -> i64| vec![Arc::new((0..8192).map(of).map(Some).collect::<Int64Array>()) as ArrayRef];
        let picked = |of, n| {
            let key = key(of);
            let schema = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new("k", key[0].data_type().clone(), true)]));
            pick(&key, schema, n).unwrap().map(|keys| met_by(&[&keys], &key, true).unwrap().count_set_bits())
        };
        assert_eq!(picked(|i| i as i64 / 2, 10), Some(20));
        assert_eq!(picked(|i| i as i64 / 100, 10), Some(1000), "82 groups, still coming");
        assert_eq!(picked(|i| if i % 9 == 0 { -1 } else { i as i64 }, 10), Some(10), "not the one that comes again and again");
        assert_eq!(picked(|i| i as i64 / 100, 20), None, "one row in four");
        assert_eq!(picked(|i| i as i64 % 700, 10), None, "all met by the half");
        assert_eq!(picked(|i| i as i64, 9000), None, "fewer than asked for");
    }

    #[tokio::test]
    async fn a_query_that_says_which_groups_is_left_as_it_is() {
        let ctx = table("");
        for sql in [
            "SELECT u, count(*) AS n FROM t GROUP BY u ORDER BY n DESC LIMIT 10",
            "SELECT u, count(*) AS n FROM t GROUP BY u HAVING count(*) > 4 LIMIT 10",
            "SELECT u, count(*) AS n FROM t GROUP BY u",
            "SELECT u, count(*) AS n FROM t GROUP BY u LIMIT 5000",
            "SELECT u, s, count(*) AS n FROM t GROUP BY ROLLUP (u, s) LIMIT 10",
            "SELECT f, count(*) AS n FROM t GROUP BY f LIMIT 10", // (-0.0 is 0.0)
            "SELECT (random() * 1000000)::BIGINT AS u, count(*) AS n FROM t GROUP BY 1 LIMIT 10", // (another key when asked again)
            "SELECT count(*) AS n FROM t LIMIT 10",
            "SELECT u, count(*) AS n FROM (SELECT * FROM t LIMIT 1000) AS t GROUP BY u LIMIT 10", // (few rows)
        ] {
            let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
            assert!(!picks(&plan), "{sql}: {}", displayable(plan.as_ref()).indent(true));
        }
    }
}
