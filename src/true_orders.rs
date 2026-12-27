//! Rows are in the order their plan says. Each step of a physical plan says of its rows which columns hold one value, are
//! equal, a key or in order (`EquivalenceProperties`), and a sort made needless by that is left out, and a GROUP BY or a
//! window takes its rows as they come. Three of DataFusion's steps say more than is so (55.1), and rows came out of order,
//! with the ranks that went by it, without a word (12-22):
//!
//! - GROUPING SETS, ROLLUP and CUBE make several rows of one of their input's, with columns NULL in some, and say what
//!   their input says: `GROUP BY ROLLUP (email, one) ORDER BY one`, `one` a constant, wasn't sorted at all;
//! - an outer join says of the side it fills with NULLs what that side says: `a LEFT JOIN b ON b.k = a.id AND b.kind = 'x'
//!   ORDER BY b.kind, a.v` came back in the order of `a.v`, `b.kind` taken to be one value;
//! - a join of two sides in order says its rows are in the one's order and then the other's: so they are for one row of
//!   the first, not for two that are tied. `r JOIN l … ORDER BY r.g, l.x` came back by `r.g` alone.
//!
//! `holds` is what each may say. Such a step says that and no more, and is the same to all that looks at it (`shown`).
//!
//! A UNION ALL says only what is so, and the rule that places the sorts takes it for more (12-27). Where each branch writes a
//! label of its own (`SELECT 'east' AS r, x FROM a UNION ALL SELECT 'west', x FROM b`), `r` is one value in each partition
//! and not in all. `ORDER BY r, x LIMIT 5` had each partition sorted by `x` alone, and a top-N's partitions share one bound:
//! the least `x` of the west cut off all rows of the east. So while the sorts of a query that takes the first rows of
//! something are placed (`Placed`), and no longer, such a union says nothing of its labels. (That a merge of partitions is
//! in no order but the one it merges by is mended in the copy of DataFusion itself, whose rule makes the merges as it
//! places the sorts.)
//!
//! The other way round, DataFusion's rules can lose sight of an order that is there, and then left a plan without a sort
//! it needs: over `SELECT s AS a, s AS b FROM p UNION ALL SELECT x, y FROM u ORDER BY b, a` the first branch is sorted by
//! `b` alone (its `a` is the same column), so the union says no order by both, and `SanityCheckPlan` refused the query.
//! They lose sight of where rows are in the same way: over a table of two parts (`UnionExec`) a GROUP BY of a window's
//! rows by the window's own key, each its own `(s).y`, has them in the right partitions already, and says so until the two
//! names of that key go below the union, which knows no equal columns. `Met` stands where that check does, and puts in
//! the sorts and the exchanges a refused plan misses.

use crate::optimize::{any_exec, PhysicalLooks};
use crate::shown::{Runs, ShownExec};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{plan_err, JoinType, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::equivalence::{join_equivalence_properties, EquivalenceClass, EquivalenceGroup, ProjectionMapping};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{AcrossPartitions, ConstExpr, EquivalenceProperties, LexOrdering};
use datafusion::physical_optimizer::enforce_distribution::{adjust_input_keys_ordering, reorder_join_keys_to_inputs, PlanWithKeyRequirements};
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::utils::build_join_schema;
use datafusion::physical_plan::joins::{HashJoinExec, JoinOnRef, NestedLoopJoinExec, PiecewiseMergeJoinExec, SortMergeJoinExec, SymmetricHashJoinExec};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ChildSatisfactionOptions, Distribution, ExecutionPlan, ExecutionPlanProperties, PlanProperties};
use std::sync::Arc;

/// A join of two inputs: them, its kind, its equalities, and the columns it puts out where not all.
struct Join<'a> {
    sides: [&'a Arc<dyn ExecutionPlan>; 2],
    kind: JoinType,
    on: JoinOnRef<'a>,
    projection: Option<&'a [usize]>,
}

impl<'a> Join<'a> {
    fn of(plan: &'a Arc<dyn ExecutionPlan>) -> Option<Self> {
        if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
            return Some(Join { sides: [j.left(), j.right()], kind: *j.join_type(), on: j.on(), projection: j.projection.as_deref() });
        }
        if let Some(j) = plan.downcast_ref::<NestedLoopJoinExec>() {
            return Some(Join { sides: [j.left(), j.right()], kind: *j.join_type(), on: &[], projection: j.projection().as_deref() });
        }
        if let Some(j) = plan.downcast_ref::<PiecewiseMergeJoinExec>() {
            return Some(Join { sides: [&j.buffered, &j.streamed], kind: j.join_type, on: &[], projection: None }); // (its `on` is a `<`)
        }
        if let Some(j) = plan.downcast_ref::<SymmetricHashJoinExec>() {
            return Some(Join { sides: [j.left(), j.right()], kind: *j.join_type(), on: j.on(), projection: None });
        }
        plan.downcast_ref::<SortMergeJoinExec>().map(|j| Join { sides: [j.left(), j.right()], kind: j.join_type(), on: j.on(), projection: None })
    }

    /// Which of its sides it fills with NULLs.
    fn filled(&self) -> [bool; 2] {
        [matches!(self.kind, JoinType::Right | JoinType::Full), matches!(self.kind, JoinType::Left | JoinType::Full)]
    }

    /// Whether it says too much: of a side it fills, or of the order of the rows that one row of its other side meets.
    fn doubtful(&self, keeps: &[bool]) -> bool {
        let ordered = self.sides.iter().all(|s| !s.equivalence_properties().oeq_class().is_empty()) && keeps.contains(&true);
        ordered || self.sides.iter().zip(self.filled()).any(|(s, fills)| fills && !only_equal(s))
    }

    /// What holds of its rows: worked out as DataFusion does, of what holds of its sides, and with one side's order only.
    fn holds(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<EquivalenceProperties> {
        let of = |i: usize| if self.filled()[i] { with_nulls(self.sides[i]) } else { Ok(self.sides[i].equivalence_properties().clone()) };
        let schema = Arc::new(build_join_schema(&self.sides[0].schema(), &self.sides[1].schema(), &self.kind).0);
        let held = join_equivalence_properties(of(0)?, of(1)?, &self.kind, schema.clone(), &plan.maintains_input_order(), None, self.on)?;
        Ok(match self.projection {
            Some(columns) => held.project(&ProjectionMapping::from_indices(columns, &schema)?, plan.schema()),
            None => held,
        })
    }
}

/// Whether `side` says no more of its columns than which are equal, which holds with NULLs in all of them too.
fn only_equal(side: &Arc<dyn ExecutionPlan>) -> bool {
    let says = side.equivalence_properties();
    says.constants().is_empty() && says.eq_group().iter().all(|c| c.iter().all(|e| e.is::<Column>()))
}

/// What holds of a side's rows with rows of NULLs among them. A constant is none any more, and a column no longer equals
/// what is worked out of others (`coalesce(x, 0)`).
fn with_nulls(side: &Arc<dyn ExecutionPlan>) -> Result<EquivalenceProperties> {
    let says = side.equivalence_properties();
    let columns = |c: &EquivalenceClass| EquivalenceClass::new(c.iter().filter(|e| e.is::<Column>()).cloned());
    let mut held = EquivalenceProperties::new(side.schema());
    held.add_equivalence_group(EquivalenceGroup::new(says.eq_group().iter().map(columns)))?;
    held.add_orderings(says.oeq_class().iter().cloned());
    Ok(held)
}

/// Whether `plan` makes several rows of one of its input's.
fn of_sets(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.downcast_ref::<AggregateExec>().is_some_and(|a| a.group_expr().has_grouping_set())
}

/// Whether `plan` is a step that may say too much (the module's doc) and still does.
fn doubtful(plan: &Arc<dyn ExecutionPlan>) -> bool {
    ShownExec::is(plan).is_none() && (of_sets(plan) || doubtful_join(plan).is_some())
}

/// Whether `plan` is a union with a column that is one value in each of its partitions and not the same in all.
fn labelled(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let label = |c: &ConstExpr| c.across_partitions == AcrossPartitions::Heterogeneous;
    plan.is::<UnionExec>() && plan.equivalence_properties().constants().iter().any(label)
}

/// What holds of the rows of `plan`, a step that may say more; None for any other.
fn holds(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<EquivalenceProperties>> {
    if of_sets(plan) {
        return Ok(Some(EquivalenceProperties::new(plan.schema())));
    }
    if labelled(plan) {
        let mut held = plan.equivalence_properties().clone();
        held.clear_per_partition_constants();
        return Ok(Some(held));
    }
    doubtful_join(plan).map(|j| j.holds(plan)).transpose()
}

/// `plan` as a join that says too much. (A PiecewiseMergeJoinExec says that the two it compares by `<` are equal.)
fn doubtful_join(plan: &Arc<dyn ExecutionPlan>) -> Option<Join<'_>> {
    Join::of(plan).filter(|j| plan.is::<PiecewiseMergeJoinExec>() || j.doubtful(&plan.maintains_input_order()))
}

/// A step as it is but for what it says of its rows.
#[derive(Debug)]
struct Less {
    plan: Arc<dyn ExecutionPlan>,
    says: Arc<PlanProperties>,
    /// Kept where the step says what holds as it is, too: what is below it may change (`Placed`).
    watched: bool,
}

/// `plan` saying what `holds` and no more; None where it does as it is, and isn't `watched`.
fn less(plan: &Arc<dyn ExecutionPlan>, watched: bool) -> Result<Option<Arc<dyn Runs>>> {
    let says = match holds(plan)? {
        Some(held) => Arc::new(PlanProperties::clone(plan.properties()).with_eq_properties(held)),
        None if watched && Join::of(plan).is_some() => plan.properties().clone(),
        None => return Ok(None),
    };
    Ok(Some(Arc::new(Less { plan: plan.clone(), says, watched })))
}

impl Runs for Less {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        less(plan, self.watched)
    }

    fn over_alike(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> {
        Ok(Some(Arc::new(Less { plan: plan.clone(), says: self.says.clone(), watched: self.watched })))
    }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        shown.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.plan.metrics()
    }

    fn properties(&self) -> Option<&Arc<PlanProperties>> {
        Some(&self.says)
    }
}

/// The rule: each such step says what holds. Last but for the check, since a rule before may have made a step anew, and
/// a GROUP BY takes its rows by this.
#[derive(Debug)]
pub struct TrueOrders;

impl PhysicalLooks for TrueOrders {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        any_exec(plan, &mut |p| doubtful(p))
    }
}

impl PhysicalOptimizerRule for TrueOrders {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::shown::each(plan, &|p| if doubtful(p) { less(p, false) } else { Ok(None) })
    }

    fn name(&self) -> &str {
        "true_orders"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `EnsureRequirements`, which places the sorts, over steps that say what holds, and still do once a sort is placed below
/// them: a join of two sides that a window has sorted is in doubt only then. A sort left out by what a step says wrongly
/// can't be put in after: a top-N's is a LIMIT by then, over other rows.
///
/// The rule first puts a join's keys in the order its parent has them, and makes that join anew, so that is done before.
#[derive(Debug)]
pub struct Placed(pub Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for Placed {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let asks = |p: &Arc<dyn ExecutionPlan>| !p.is::<OutputRequirementExec>() && p.required_input_ordering().iter().any(Option::is_some);
        let sorts = any_exec(&plan, &mut |p| Join::of(p).is_some()) && any_exec(&plan, &mut |p| asks(p));
        // (a sort of all rows does without the label: only a top-N's partitions share a bound, which a LIMIT over a window's sort makes it later)
        let labels = any_exec(&plan, &mut |p| labelled(p)) && any_exec(&plan, &mut |p| p.fetch().is_some() || asks(p));
        if !sorts && !labels && !TrueOrders.looks(&plan, config) {
            return crate::cut_first::placed(self.0.as_ref(), plan, config);
        }
        let plan = match config.optimizer.top_down_join_key_reordering {
            true => PlanWithKeyRequirements::new_default(plan).transform_down(adjust_input_keys_ordering).data()?.plan,
            false => crate::optimize::execs_up(plan, &mut |p| reorder_join_keys_to_inputs(p).map(Transformed::yes)).data()?,
        };
        let plan = crate::shown::each(plan, &|p| if ShownExec::is(p).is_none() { less(p, sorts) } else { Ok(None) })?;
        let placed = crate::cut_first::placed(self.0.as_ref(), plan, config)?;
        if crate::env::front_checked() && TrueOrders.looks(&placed, config) {
            return plan_err!("sorts were placed by what a step says that the rule made anew: {}", datafusion::physical_plan::displayable(placed.as_ref()).indent(true));
        }
        // (a union's own word holds, and a LIMIT by its labels alone reads no more than its first rows by it)
        crate::optimize::execs_up(placed, &mut |p| {
            Ok(match ShownExec::is(&p).filter(|s| s.shown().is::<UnionExec>()) {
                Some(union) => Transformed::yes(union.shown().clone()),
                None => Transformed::no(p),
            })
        })
        .data()
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// `SanityCheckPlan`, which a plan that misses only a sort or an exchange now passes, with it (the module's doc). A plan
/// that passes is only checked, as it was; one that doesn't even so is refused in the first words.
#[derive(Debug)]
pub struct Met(pub Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for Met {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let refused = match self.0.optimize(plan.clone(), config) {
            Ok(plan) => return Ok(plan),
            Err(e) => e,
        };
        let met = crate::optimize::execs_up(plan, &mut |node| sent_below(node)?.transform_data(sorted_below))?;
        match met.transformed {
            true => self.0.optimize(met.data, config).map_err(|_| refused),
            false => Err(refused),
        }
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// `node` with its rows where it asks for them: an input whose partitions don't keep a key's rows together is sent anew by
/// that key, into as many partitions, in the order it has. A join's other side goes with it: the two are cut alike.
fn sent_below(node: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let (asked, any_part) = (node.input_distribution_requirements(), ChildSatisfactionOptions::new().with_allow_subset(true));
    let children: Vec<_> = node.children().into_iter().cloned().collect();
    let mut lost = false;
    for (i, child) in children.iter().enumerate() {
        lost |= !asked.child_satisfaction(i, child.as_ref(), any_part)?.is_satisfied();
    }
    if !lost {
        return Ok(Transformed::no(node));
    }
    let parts = children.iter().map(|c| c.output_partitioning().partition_count()).max().unwrap_or(1);
    let sent = children.into_iter().zip(asked.per_child_distributions()).map(|(child, by)| match by {
        Distribution::KeyPartitioned(_) => {
            let sent = RepartitionExec::try_new(child, by.clone().create_partitioning(parts))?;
            Ok(Arc::new(sent.with_preserve_order()) as Arc<dyn ExecutionPlan>)
        }
        _ => Ok(child),
    });
    let sent = sent.collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(node, sent).map(Transformed::yes)
}

/// `node` with a sort over each input that isn't in the order it asks for (each partition as it is: the order is asked of
/// every one).
fn sorted_below(node: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let mut changed = false;
    let children = node.children().into_iter().zip(node.required_input_ordering()).map(|(child, asked)| {
        let Some(asked) = asked.map(|a| a.into_single()) else { return Ok(child.clone()) };
        if child.equivalence_properties().ordering_satisfy_requirement(asked.clone())? {
            return Ok(child.clone());
        }
        changed = true;
        let apart = child.output_partitioning().partition_count() > 1;
        Ok(Arc::new(SortExec::new(LexOrdering::from(asked), child.clone()).with_preserve_partitioning(apart)) as Arc<dyn ExecutionPlan>)
    });
    let children = children.collect::<Result<Vec<_>>>()?;
    match changed {
        true => replace_children_if_necessary(node, children).map(Transformed::yes),
        false => Ok(Transformed::no(node)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
    use datafusion::physical_optimizer::join_selection::JoinSelection;
    use datafusion::physical_optimizer::sanity_checker::SanityCheckPlan;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
    use datafusion::prelude::{SessionConfig, SessionContext};

    fn text(plan: &Arc<dyn ExecutionPlan>) -> String {
        displayable(plan.as_ref()).indent(false).to_string()
    }

    /// The rows of `sql` in their order, each as its columns' text joined by commas, and its plan.
    async fn answered(ctx: &SessionContext, sql: &str) -> (Vec<String>, String) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let batches = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap();
        let row = |b: &datafusion::arrow::record_batch::RecordBatch, r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join(",");
        (batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| row(b, r))).collect(), text(&plan))
    }

    /// Whether some sort of `plan` is by `n` columns.
    fn sorts_by(plan: &str, n: usize) -> bool {
        plan.lines().any(|l| l.contains("SortExec") && l.matches(" ASC").count() + l.matches(" DESC").count() >= n)
    }

    /// One query for each thing said too much. DataFusion's own session leaves a sort key out of each: the day it doesn't,
    /// that step can go from the rule.
    #[tokio::test]
    async fn a_sort_is_left_out_only_where_the_rows_are_in_order() {
        const SORTED: &str = "(SELECT id, v FROM (VALUES (1, 40), (2, 10), (3, 30), (4, 20)) AS t(id, v) ORDER BY v LIMIT 9) a";
        const LABELLED: &str = "(SELECT 'west' AS r, x FROM (VALUES (1), (2), (3)) AS t(x) UNION ALL SELECT 'east', x FROM (VALUES (8), (9)) AS t(x))";
        const KIND: &str = "(SELECT k, kind FROM (VALUES (1, 'x'), (3, 'x'), (4, 'y')) AS t(k, kind) WHERE kind = 'x') b";
        let mut config = SessionConfig::new().with_target_partitions(1);
        config.options_mut().optimizer.enable_piecewise_merge_join = true; // (off by default; a `<` alone joins by it)
        let theirs = SessionContext::new_with_config(config.clone());
        let ours = crate::engine::session(config, Arc::new(RuntimeEnv::default()));
        for (sql, keys, want) in [
            ("SELECT s, one FROM (SELECT s, 1 AS one FROM (VALUES ('k'), ('b')) AS t(s)) q GROUP BY ROLLUP (s, one) ORDER BY one, s".to_string(), 2, &["b,1", "k,1", "b,", "k,", ","][..]),
            ("SELECT x, y FROM (VALUES (3, 3), (1, 1), (4, 5)) AS t(x, y) WHERE x = y GROUP BY ROLLUP (x, y) ORDER BY y, x".to_string(), 2, &["1,1", "3,3", "1,", "3,", ","]),
            (format!("SELECT b.kind, a.v FROM {SORTED} LEFT JOIN {KIND} ON b.k = a.id ORDER BY b.kind, a.v"), 2, &["x,30", "x,40", ",10", ",20"]),
            (format!("SELECT b.kind, a.v, rank() OVER (ORDER BY b.kind, a.v) AS r FROM {SORTED} LEFT JOIN {KIND} ON b.k = a.id ORDER BY a.v"), 2, &[",10,3", ",20,4", "x,30,1", "x,40,2"]),
            // (each side is in order only once the sort its window asks for is placed; and the first two rows are asked for)
            ("SELECT g, x FROM (SELECT r.g, l.x, l.s + r.s AS s FROM (SELECT x, y, avg(y) OVER (ORDER BY x) AS s FROM (VALUES (1, 2), (2, 3)) AS t(x, y)) l JOIN (SELECT g, v, avg(v) OVER (ORDER BY g) AS s FROM (VALUES (1, 3), (1, 2), (0, 2)) AS t(g, v)) r ON l.y = r.v ORDER BY r.g, l.x LIMIT 2) q WHERE s > 0".to_string(), 2, &["0,1", "1,1"]),
            ("SELECT r.g, l.x FROM (SELECT x, y FROM (VALUES (1, 2), (2, 3)) AS t(x, y) ORDER BY x LIMIT 9) l RIGHT JOIN (SELECT g, v FROM (VALUES (1, 3), (1, 2), (0, 2)) AS t(g, v) ORDER BY g LIMIT 9) r ON l.y = r.v ORDER BY r.g, l.x".to_string(), 2, &["0,1", "1,1", "1,2"]),
            (format!("SELECT r, x FROM {LABELLED} ORDER BY r, x LIMIT 3"), 2, &["east,8", "east,9", "west,1"]),
            ("SELECT a.x, b.y FROM (VALUES (1), (2)) AS a(x) JOIN (VALUES (3), (2)) AS b(y) ON a.x < b.y ORDER BY a.x, b.y".to_string(), 2, &["1,2", "1,3", "2,3"]),
        ] {
            let (rows, plan) = answered(&ours, &sql).await;
            assert_eq!(rows, want, "{sql}\n{plan}");
            assert!(sorts_by(&plan, keys), "{sql}\n{plan}");
            let (_, plan) = answered(&theirs, &sql).await;
            assert!(!sorts_by(&plan, keys), "DataFusion sorts by each column now: {sql}\n{plan}");
        }
    }

    /// A step made anew over inputs that say what they did says what it did, to the pointer: that is how the steps above
    /// see that they need not work theirs out again (3% of planning a TPC-DS query, 12-22).
    #[tokio::test]
    async fn a_step_over_inputs_that_say_the_same_says_the_same() -> Result<()> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(1), Arc::new(RuntimeEnv::default()));
        const SIDE: &str = "(SELECT v, v % 3 AS k, 'x' AS kind FROM generate_series(1, 9) AS t(v) WHERE v % 2 = 1)";
        let plan = ctx.sql(&format!("SELECT b.kind, a.v FROM {SIDE} a LEFT JOIN {SIDE} b ON b.k = a.v ORDER BY b.kind, a.v")).await?.create_physical_plan().await?;
        let keep = || ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep);
        let mut seen = 0;
        plan.apply(|p| {
            if ShownExec::is(p).is_some() {
                let anew = p.children().into_iter().map(|c| c.clone().replace_children(c.children().into_iter().cloned().collect(), keep()));
                let again = replace_children_if_necessary(p.clone(), anew.collect::<Result<_>>()?)?;
                assert!(ShownExec::is(&again).is_some() && !Arc::ptr_eq(&again, p), "{}", text(&plan));
                assert!(Arc::ptr_eq(again.properties(), p.properties()), "{}", text(&plan));
                seen += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(seen > 0, "{}", text(&plan));
        Ok(())
    }

    /// A top-N's sort stays where DataFusion makes a join anew as it places the sorts, by a key order its parent has. (Left
    /// out, it would be a LIMIT: some rows, not the first.)
    #[tokio::test]
    async fn a_top_n_over_a_join_made_anew_is_sorted() -> Result<()> {
        const TOP: &str = "SELECT a.k, b.kind FROM a LEFT JOIN (SELECT * FROM b WHERE kind = 'x') b ON a.k = b.k AND a.j = b.j JOIN c ON c.j = a.j AND c.k = a.k ORDER BY b.kind DESC NULLS LAST LIMIT 2";
        for (down, ours) in [(true, true), (true, false), (false, true)] {
            let placed: Arc<dyn PhysicalOptimizerRule + Send + Sync> = Arc::new(EnsureRequirements::new());
            let placed = if ours { Arc::new(Placed(placed)) } else { placed };
            let mut config = SessionConfig::new().with_target_partitions(4);
            let options = &mut config.options_mut().optimizer;
            (options.hash_join_single_partition_threshold, options.hash_join_single_partition_threshold_rows, options.top_down_join_key_reordering) = (0, 0, down);
            let ctx = SessionContext::new_with_state(SessionStateBuilder::new().with_config(config).with_default_features().with_physical_optimizer_rules(vec![Arc::new(JoinSelection::new()), placed]).build());
            for made in ["a AS SELECT v AS k, v % 3 AS j FROM", "b AS SELECT v AS k, v % 3 AS j, CASE WHEN v > 7 THEN 'x' ELSE 'y' END AS kind FROM", "c AS SELECT v AS k, v % 3 AS j FROM"] {
                ctx.sql(&format!("CREATE TABLE {made} generate_series(1, 9) AS t(v)")).await?.collect().await?;
            }
            let (mut rows, plan) = answered(&ctx, TOP).await;
            assert!(plan.contains("on=[(j@"), "the lower join's keys are in the upper one's order: {plan}");
            assert_eq!(sorts_by(&plan, 1), ours, "{plan}");
            if ours {
                rows.sort();
                assert_eq!(rows, ["8,x", "9,x"], "{plan}");
            }
        }
        Ok(())
    }

    /// A merge of two unsorted partitions: refused by DataFusion's check, sorted by ours, and one that is sorted is left.
    #[test]
    fn a_missing_order_is_sorted_for_and_a_met_one_is_left() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let by = LexOrdering::from([PhysicalSortExpr::new_default(col("a", &schema)?)]);
        let bare: Arc<dyn ExecutionPlan> = Arc::new(SortPreservingMergeExec::new(by, Arc::new(EmptyExec::new(schema).with_partitions(2))));
        let (check, config) = (Arc::new(SanityCheckPlan::new()), ConfigOptions::new());
        assert!(check.optimize(bare.clone(), &config).is_err());
        let met = Met(check.clone()).optimize(bare, &config)?;
        assert!(text(&met).contains("SortExec: expr=[a@0 ASC], preserve_partitioning=[true]"), "{}", text(&met));
        let again = Met(check).optimize(met.clone(), &config)?;
        assert!(Arc::ptr_eq(&again, &met));
        Ok(())
    }

    /// A GROUP BY that takes each group to be in one of its input's partitions, where they aren't cut by its key.
    #[test]
    fn a_missing_exchange_is_put_in() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let keys = PhysicalGroupBy::new_single(vec![(col("a", &schema)?, "a".to_string())]);
        let rows = Arc::new(EmptyExec::new(schema.clone()).with_partitions(3));
        let bare: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(AggregateMode::SinglePartitioned, keys, vec![], vec![], rows, schema)?);
        let (check, config) = (Arc::new(SanityCheckPlan::new()), ConfigOptions::new());
        assert!(check.optimize(bare.clone(), &config).is_err());
        let met = Met(check.clone()).optimize(bare, &config)?;
        assert!(text(&met).contains("RepartitionExec: partitioning=Hash([a@0], 3), input_partitions=3"), "{}", text(&met));
        let again = Met(check).optimize(met.clone(), &config)?;
        assert!(Arc::ptr_eq(&again, &met));
        Ok(())
    }
}
