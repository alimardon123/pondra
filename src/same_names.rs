//! DataFusion moves a filter down a plan by each column's NAME: a filter on column `c` of a node is looked up as `c` in its
//! child, and the first field of that name is the one it reads. A join of two tables that share a column name (`a.c`
//! and `b.c`) has two `c`s, so a filter on the second went down as a filter on the first, and a query answered wrongly
//! without a sign, or was refused. A semi join sends a filter on a key to its other side by name too, where the name can
//! sit at a column that isn't the paired key (tests/forms/same_names.slt, on real tables in every form: DataFusion's
//! in-memory tables plan these queries another way, and answer them right).
//!
//! `Unmixed` wraps DataFusion's `FilterPushdown` (either phase). Each node whose output has a column that a by-name
//! match would find wrongly (`sound`) gets a `Guard` above it, for the pushdown only: a guard passes on just the sound
//! columns, so a filter that reaches a node reads a column the match finds as meant. A filter kept above a guard loses
//! only speed: a dynamic filter saves work, and a static one stays in its FilterExec. Every guard is taken out again.
//!
//! A hash join offers its probe side a filter of its build side's keys. Where a key's type doesn't compare as the join
//! matches it (`join_filters::fit`: a DOUBLE's two zeros, a list with a NULL inside), that filter drops rows the join
//! matches. A guard goes above such a join's probe side too, and passes on every filter but the join's own (`Own`): that
//! one widened where its keys are floats, and not at all where it can't be made to fit.
//!
//! Left alone, because they match columns by name too and aren't this rule's to fix: EnsureRequirements'
//! `reorder_aggregation_keys` and TopKAggregation.
use crate::join_filters::{fit, Fit, Widened};
use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, JoinType, Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::filter_pushdown::{ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::{InterleaveExec, UnionExec};
use datafusion::physical_plan::{ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, StatisticsArgs};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// DataFusion's `FilterPushdown` (`Pre` or `Post`), with the nodes that a by-name match would mislead put under a
/// `Guard` while it runs (the module's doc).
#[derive(Debug)]
pub(crate) struct Unmixed(pub(crate) Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl Unmixed {
    /// DataFusion's post-optimization pushdown (the joins' dynamic filters), unmixed.
    pub(crate) fn post() -> Self {
        Unmixed(Arc::new(FilterPushdown::new_post_optimization()))
    }
}

impl PhysicalOptimizerRule for Unmixed {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        // (no node misled, and every join's own filter right: DataFusion's rule as it is, the common case)
        if !plan.exists(|p| Ok(misled(p) || own(p).is_some()))? {
            return self.0.optimize(plan, config);
        }
        let guarded = plan
            .transform_up(|p| {
                let (above, below) = (misled(&p), own(&p));
                let p = match below {
                    Some(own) => {
                        let [build, probe] = p.children()[..] else { return Err(DataFusionError::Internal("a hash join has two sides".into())) };
                        let probe = Arc::new(Guard { of: probe.clone(), own: Some(own) }) as Arc<dyn ExecutionPlan>;
                        let sides = vec![build.clone(), probe];
                        replace_children_if_necessary(p, sides)?
                    }
                    None if !above => return Ok(Transformed::no(p)),
                    None => p,
                };
                Ok(Transformed::yes(if above { Arc::new(Guard { of: p, own: None }) } else { p }))
            })
            .data()?;
        let pushed = self.0.optimize(guarded, config)?;
        pushed
            .transform_up(|p| match p.downcast_ref::<Guard>() {
                Some(g) => Ok(Transformed::yes(g.of.clone())),
                None => Ok(Transformed::no(p)),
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

/// Whether some output column of `p` is not sound, so a guard goes above it.
fn misled(p: &Arc<dyn ExecutionPlan>) -> bool {
    sound(p).len() < p.schema().fields().len()
}

/// The filter a hash join makes of its keys, where as it is it could drop rows the join matches (`join_filters::fit`).
#[derive(Debug, Clone)]
struct Own {
    /// The join's probe keys, by which its filter is known.
    keys: Vec<Arc<dyn PhysicalExpr>>,
    /// What it is widened by (`Fit::Widened`); None: it goes no further.
    zero: Option<Arc<dyn PhysicalExpr>>,
}

fn own(p: &Arc<dyn ExecutionPlan>) -> Option<Own> {
    let j = p.downcast_ref::<HashJoinExec>()?;
    let zero = match fit(j) {
        Fit::Whole => return None,
        Fit::Widened(zero) => Some(zero),
        Fit::None => None,
    };
    Some(Own { keys: j.on().iter().map(|(_, probe)| probe.clone()).collect(), zero })
}

impl Own {
    /// Whether `f` is that filter.
    fn is(&self, f: &Arc<dyn PhysicalExpr>) -> bool {
        f.downcast_ref::<DynamicFilterPhysicalExpr>().is_some_and(|d| d.children().into_iter().eq(self.keys.iter()))
    }
}

/// How many fields of `s` hold each name, so a plan's every column is judged in one pass over each schema.
fn names(s: &Schema) -> HashMap<&str, usize> {
    let mut held = HashMap::with_capacity(s.fields().len());
    for f in s.fields() {
        *held.entry(f.name().as_str()).or_default() += 1;
    }
    held
}

/// The fields of a schema (as `names` counts them) that hold `name`.
fn count(held: &HashMap<&str, usize>, name: &str) -> usize {
    held.get(name).copied().unwrap_or(0)
}

/// The indices of `p`'s output columns that every by-name match DataFusion makes for a filter on them finds as meant:
/// 1. the output holds the name once, so the guard's own match is the identity;
/// 2. each child holds it at most once, for a pass-through node;
/// 3. a union's every child holds it once, at the union's position;
/// 4. a semi join's key goes to its other side too, where the name may sit only at the paired key (`semi_key`);
/// 5. an aggregate's group column is the one its group expression names (or its input has no column of the name), and
///    its results never move down;
/// 6. a projection matches in its own output only (1), then puts its own expressions, which read their input by index.
fn sound(p: &Arc<dyn ExecutionPlan>) -> HashSet<usize> {
    let schema = p.schema();
    let children: Vec<_> = p.children().into_iter().map(|c| c.schema()).collect();
    let (held, below) = (names(&schema), children.iter().map(|c| names(c)).collect::<Vec<_>>());
    (0..schema.fields().len())
        .filter(|&i| {
            let name = schema.field(i).name().as_str();
            if count(&held, name) != 1 {
                return false;
            }
            if p.is::<UnionExec>() || p.is::<InterleaveExec>() {
                return children.iter().zip(&below).all(|(c, b)| c.fields().get(i).is_some_and(|f| f.name() == name) && count(b, name) == 1);
            }
            if let Some(a) = p.downcast_ref::<AggregateExec>() {
                let Some((expr, _)) = a.group_expr().expr().get(i) else { return true }; // (a result: DataFusion's aggregate keeps a filter on it)
                let input = &children[0];
                let names_it = expr.downcast_ref::<Column>().is_some_and(|c| c.name() == name && input.index_of(name).ok() == Some(c.index()));
                return names_it || count(&below[0], name) == 0;
            }
            if p.is::<ProjectionExec>() {
                return true;
            }
            if let Some(j) = p.downcast_ref::<HashJoinExec>() {
                if let Some((left, paired)) = semi_key(j, i) {
                    let (own, other) = if left { (0, 1) } else { (1, 0) };
                    let only_paired = children[other].fields().iter().enumerate().all(|(k, f)| f.name() != name || paired.contains(&k));
                    return count(&below[own], name) <= 1 && only_paired;
                }
            }
            below.iter().all(|b| count(b, name) <= 1)
        })
        .collect()
}

/// For a semi join's output column `i` that is one of its keys: whether that side is the left one, and the other side's
/// key indices paired with it (`usize::MAX` for a key that isn't a bare column, which no index is). None otherwise.
fn semi_key(j: &HashJoinExec, i: usize) -> Option<(bool, HashSet<usize>)> {
    let left = match j.join_type() {
        JoinType::LeftSemi => true,
        JoinType::RightSemi => false,
        _ => return None,
    };
    let at = j.projection.as_ref().map_or(i, |p| p[i]); // (the index in the side the output is)
    let mut paired = HashSet::new();
    for (l, r) in j.on() {
        let (own, other) = if left { (l, r) } else { (r, l) };
        if own.downcast_ref::<Column>().is_some_and(|c| c.index() == at) {
            paired.insert(other.downcast_ref::<Column>().map_or(usize::MAX, |c| c.index()));
        }
    }
    (!paired.is_empty()).then_some((left, paired))
}

/// A node above a misled one, for DataFusion's pushdown only: it passes on to its child only the child's sound columns
/// (`sound`), by name, which is then the column meant. Above a join's probe side it widens the join's own filter or keeps
/// it back too (`Own`; None: any filter goes as it is). It is taken out after the pushdown, and never runs.
#[derive(Debug)]
struct Guard {
    of: Arc<dyn ExecutionPlan>,
    own: Option<Own>,
}

impl DisplayAs for Guard {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Guard")
    }
}

impl ExecutionPlan for Guard {
    fn name(&self) -> &str {
        "Guard"
    }

    // (the child's own, so a TopK's dynamic filter is the one its scans hold: `Arc` shared, as it was)
    fn properties(&self) -> &Arc<PlanProperties> {
        self.of.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.of]
    }

    // (it holds no expressions of its own: the child's are its child's)
    fn apply_expressions(&self, _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        let [child]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|c: Vec<_>| DataFusionError::Internal(format!("Guard has one child, not {}", c.len())))?;
        Ok(Arc::new(Guard { of: child, own: self.own.clone() }))
    }

    // (never run: `Unmixed` takes every guard out after the pushdown)
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.of.execute(partition, ctx)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    // (the child's statistics: a filter built over the guard sizes itself from them, and keeps the size)
    fn statistics_from_inputs(&self, input_stats: &[Arc<Statistics>], _: &StatisticsArgs) -> Result<Arc<Statistics>> {
        Ok(input_stats[0].clone())
    }

    fn gather_filters_for_pushdown(&self, _: FilterPushdownPhase, parent_filters: Vec<Arc<dyn PhysicalExpr>>, _: &ConfigOptions) -> Result<FilterDescription> {
        let passed = |f| match self.own.as_ref().filter(|o| o.is(&f)) {
            None => f,
            Some(Own { zero: Some(zero), .. }) => Arc::new(Widened { filter: f, zero: zero.clone() }),
            // (a column no schema holds: DataFusion finds it in no child, so the join's own filter stops here)
            Some(_) => Arc::new(Column::new("", usize::MAX)) as Arc<dyn PhysicalExpr>,
        };
        let filters: Vec<_> = parent_filters.into_iter().map(passed).collect();
        Ok(FilterDescription::new().with_child(ChildFilterDescription::from_child_with_allowed_indices(&filters, sound(&self.of), &self.of)?))
    }

    fn handle_child_pushdown_result(&self, _: FilterPushdownPhase, child: ChildPushdownResult, _: &ConfigOptions) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(FilterPushdownPropagation::if_all(child))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
    use datafusion::arrow::array::AsArray;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExecBuilder;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_expr::expressions::{col, lit};
    use datafusion::common::NullEquality;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_plan::aggregates::{AggregateMode, PhysicalGroupBy};
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// Pondra's rules, or with DataFusion's own `FilterPushdown` in their place (`plain`), as DataFusion has them: its
    /// rules are named as they are, so the two are told apart by the name alone.
    fn session(plain: bool) -> SessionContext {
        let config = crate::optimize::config(SessionConfig::new().with_target_partitions(4));
        let rules = crate::optimize::physical_rules()
            .into_iter()
            .map(|r| match (plain, r.name().to_string().as_str()) {
                (true, "FilterPushdown") => Arc::new(FilterPushdown::new()) as Arc<dyn PhysicalOptimizerRule + Send + Sync>,
                (true, "FilterPushdown(Post)") => Arc::new(FilterPushdown::new_post_optimization()) as Arc<dyn PhysicalOptimizerRule + Send + Sync>,
                _ => r,
            })
            .collect();
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(rules)
            .build();
        SessionContext::new_with_state(state)
    }

    /// same_names.slt's `a` and `b` (they share `c`), and its `s`.
    async fn tables(ctx: &SessionContext) {
        for sql in [
            "CREATE TABLE a AS SELECT i % 50 AS k, 5000 + i AS c, i AS v FROM generate_series(1, 2000) AS g(i)",
            "CREATE TABLE b AS SELECT i AS k, i * 10 AS c, i % 7 AS w FROM generate_series(1, 100) AS g(i)",
            "CREATE TABLE s AS SELECT i AS k FROM generate_series(1, 10) AS g(i)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
    }

    /// The query's plan as text, and its one count.
    async fn run(ctx: &SessionContext, sql: &str) -> (String, i64) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        (text, batches[0].column(0).as_primitive::<Int64Type>().value(0))
    }

    const FIRST: &str = "(SELECT a.v AS e, CASE WHEN b.c < 1000 THEN 1 ELSE 2 END AS f FROM a LEFT JOIN b ON a.k = b.k WHERE a.v < 40) \
        INTERSECT (SELECT a.v AS e, CASE WHEN b.c < 1000 THEN 1 ELSE 2 END AS f FROM a LEFT JOIN b ON a.k = b.k \
        WHERE a.c > 5001 OR b.w = 3 OR (a.v < 10 AND a.k > 3 AND b.w < 2 AND a.c < 5050))";

    /// A misled plan whose join filter reads only sound columns: same_names.slt's first query joined on `e` (a name held
    /// once everywhere), so the guards let the filter through, and the plan is the one DataFusion's rules make.
    #[tokio::test]
    async fn a_guard_lets_through_what_it_can_match() {
        let sql = format!("SELECT count(*) n FROM ({FIRST}) x JOIN s ON x.e = s.k");
        let (plain, pondra) = (session(true), session(false));
        for ctx in [&plain, &pondra] {
            tables(ctx).await;
        }
        let ((plain_text, plain_n), (text, n)) = (run(&plain, &sql).await, run(&pondra, &sql).await);
        assert_eq!(text, plain_text, "the same plan");
        assert!(!text.contains("Guard"), "no guard left in the plan: {text}");
        assert!(text.contains("DynamicFilter"), "the join's filter still reaches a scan or a KeysExec: {text}");
        assert_eq!(n, plain_n);
    }

    /// A join on a key that doesn't compare as it matches (`join_filters::fit`) widens the filter of its keys where they are
    /// floats and makes none of a list, in a plan with a misled node and without one; the same join on an INT makes it as
    /// before. Both 0.0s are one key.
    #[tokio::test]
    async fn a_join_on_floats_widens_its_filter_and_on_lists_makes_none() {
        let ctx = session(false);
        tables(&ctx).await;
        // (files of `a` and `s`: a table in memory takes no filter, so a plan without a misled node would show none on any key)
        let dir = std::env::temp_dir().join(format!("pondra-join-keys-{}", uuid::Uuid::new_v4()));
        for t in ["a", "s"] {
            let file = dir.join(format!("{t}.parquet"));
            for sql in [format!("COPY {t} TO '{}' STORED AS PARQUET", file.display()), format!("CREATE EXTERNAL TABLE {t}_file STORED AS PARQUET LOCATION '{}'", file.display())] {
                ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            }
        }
        let misled = format!("SELECT count(*) n FROM ({FIRST}) x JOIN s ON ");
        for from in ["SELECT count(*) n FROM (SELECT k AS e FROM a_file WHERE c > 5001) x JOIN s_file AS s ON ", misled.as_str()] {
            let (text, n) = run(&ctx, &format!("{from} x.e = s.k")).await;
            assert!(text.contains("DynamicFilter"), "{text}");
            for (on, widened) in [("x.e::DOUBLE = s.k::DOUBLE", true), ("x.e::DOUBLE = s.k::DOUBLE AND x.e = s.k", true), ("[x.e] = [s.k]", false), ("[x.e] = [s.k] AND x.e::DOUBLE = s.k::DOUBLE", false)] {
                let (text, same) = run(&ctx, &format!("{from} {on}")).await;
                assert!(!text.contains("Guard"), "no guard left in the plan: {text}");
                let own: Vec<&str> = text.lines().filter(|l| l.contains("DynamicFilter") && (l.contains("AS Float64") || l.contains("make_array"))).collect();
                assert_eq!(!own.is_empty(), widened, "{on}: {text}");
                assert!(own.iter().all(|l| l.contains("] OR ") && l.contains(">= -0")), "{on}: {text}");
                assert_eq!(same, n, "{on}");
            }
        }
        let (_, n) = run(&ctx, "SELECT count(*) n FROM (SELECT d, count(*) AS c FROM (SELECT CASE k % 2 WHEN 0 THEN 0.0 ELSE '-0.0'::DOUBLE END AS d FROM a) GROUP BY d) x \
            JOIN (SELECT 0.0::DOUBLE AS d) o ON x.d = o.d").await;
        assert_eq!(n, 1, "both zeros are one group and one key");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// `sound` on small built plans: a filter's projected output keeps only the names its input holds once, and a
    /// projection's keeps each name it holds once; a semi join's key goes to the other side only where that side names it
    /// at the paired key; an aggregate's result is sound, and so is its group column that names its own; a union's column
    /// only where every child holds the name once, there; a plan that repeats no name is sound.
    #[test]
    fn sound_leaves_out_what_a_name_would_mistake() -> Result<()> {
        let field = |n: &str| Field::new(n, DataType::Int64, true);
        let wide = Arc::new(Schema::new(vec![field("k"), field("c"), field("v"), field("c"), field("w")]));
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(wide.clone()));
        let projected = FilterExecBuilder::new(lit(true), input.clone()).apply_projection(Some(vec![2, 3]))?.build()?;
        let projected: Arc<dyn ExecutionPlan> = Arc::new(projected);
        assert_eq!(sound(&projected), HashSet::from([0]), "v is held once; c is held twice in the input");
        let picked = ProjectionExec::try_new([(col("v", &wide)?, "v".to_string()), (Arc::new(Column::new("c", 3)) as Arc<dyn PhysicalExpr>, "c".to_string())], input.clone())?;
        let picked: Arc<dyn ExecutionPlan> = Arc::new(picked);
        assert_eq!(sound(&picked), HashSet::from([0, 1]), "a projection puts its own expressions, which read b's c by its index");

        let two = Arc::new(Schema::new(vec![field("k"), field("v")]));
        let (left, right): (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) = (Arc::new(EmptyExec::new(two.clone())), Arc::new(EmptyExec::new(two.clone())));
        let on = vec![(col("k", &two)?, col("v", &two)?)];
        let semi = HashJoinExec::try_new(left, right, on, None, &JoinType::LeftSemi, None, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false)?;
        let semi: Arc<dyn ExecutionPlan> = Arc::new(semi);
        assert_eq!(sound(&semi), HashSet::from([1]), "k is the key the right side names at 0, not at its paired 1");

        let empty = |s: &Arc<Schema>| Arc::new(EmptyExec::new(s.clone())) as Arc<dyn ExecutionPlan>;
        let count = AggregateExprBuilder::new(count_udaf(), vec![col("v", &two)?]).schema(two.clone()).alias("n").build()?;
        let grouped = AggregateExec::try_new(AggregateMode::Single, PhysicalGroupBy::new_single(vec![(col("k", &two)?, "k".to_string())]), vec![Arc::new(count)], vec![None], empty(&two), two.clone())?;
        let grouped: Arc<dyn ExecutionPlan> = Arc::new(grouped);
        assert_eq!(sound(&grouped), HashSet::from([0, 1]), "k names its own input column; n is a result, kept above");
        let swapped = Arc::new(Schema::new(vec![field("v"), field("k")]));
        let union = UnionExec::try_new(vec![empty(&two), empty(&swapped)])?;
        assert_eq!(sound(&union), HashSet::from([0, 1]), "a new union renames each child to its names (a projection, which reads by index)");
        let kept = union.with_new_children_and_same_properties(vec![empty(&two), empty(&swapped)])?;
        assert_eq!(sound(&kept), HashSet::new(), "a union given its children as they are: the second names k at 1");

        assert_eq!(sound(&empty(&two)), HashSet::from([0, 1]), "a plan that repeats no name");
        Ok(())
    }

}
