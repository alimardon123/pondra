//! Planning rules Pondra adds to DataFusion's, and the engine settings it starts from.
use pondra_base::sorts::Sorts;
use datafusion::arrow::datatypes::{i256, DataType, Field, TimeUnit};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{plan_err, Column, DFSchema, NullEquality, Result, ScalarValue};
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::utils::{can_hash, conjunction, disjunction, find_valid_equijoin_key_pair, split_binary, split_conjunction};
use datafusion::logical_expr::expr::{Exists, InSubquery, SetComparison};
use datafusion::logical_expr::expr_schema::cast_subquery;
use datafusion::logical_expr::logical_plan::{FetchType, Values};
use datafusion::logical_expr::{ExprSchemable, build_join_schema, Aggregate, Expr, Filter, Join, JoinConstraint, JoinType, LogicalPlan, LogicalPlanBuilder, Operator, Projection, Subquery, SubqueryAlias};
use datafusion::optimizer::{analyzer::{type_coercion::TypeCoercionRewriter, Analyzer, AnalyzerRule}, optimizer::ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::common::config::ConfigOptions;
use datafusion::physical_optimizer::{optimizer::PhysicalOptimizer, PhysicalOptimizerRule};
use datafusion::physical_expr::expressions::{lit, Column as PhysicalColumn, DynamicFilterPhysicalExpr};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::{aggregates::AggregateExec, filter::FilterExec, joins::HashJoinExec, ExecutionPlan, PhysicalExpr};
use datafusion::prelude::SessionConfig;
use crate::united::{beside, widest, wins, won};
use std::collections::HashSet;
use std::sync::Arc;

/// The node's own values of DataFusion's options (`PONDRA_SQL_OPTIONS`, `name=value` with commas between), read and parsed once
/// a process, whose setting it is: a session is made with them (`config`), and what no plan reads, a point UPDATE's zone, a
/// COPY's batch, a key looked up, asks them for itself at each (`set::clock`), for no look at the environment.
pub fn options() -> &'static [(String, String)] {
    static OPTIONS: std::sync::LazyLock<Vec<(String, String)>> = std::sync::LazyLock::new(|| options_in(&crate::env::get("PONDRA_SQL_OPTIONS").unwrap_or_default()));
    &OPTIONS
}

/// The options a text writes, in its order: where one is written twice, the last is the one a session keeps.
fn options_in(text: &str) -> Vec<(String, String)> { text.split(',').filter_map(|kv| kv.split_once('=')).map(|(k, v)| (k.trim().into(), v.trim().into())).collect() }

/// Engine settings, before the user's own (`PONDRA_SQL_OPTIONS`, DataFusion's names):
/// - `0.06 + 0.01` is the exact decimal 0.07, as in the SQL standard (and DuckDB, Postgres), not a
///   float a hair below it;
/// - `TIMESTAMPTZ` (`TIMESTAMP WITH TIME ZONE`) is an instant, kept and shown in UTC, as
///   Postgres keeps it; `TIMESTAMP` stays a wall-clock time without a zone;
/// - a join whose smaller side is under 128 MB and 4 million rows builds one hash table that every thread probes,
///   instead of shuffling both sides by key (`SharedBuilds` hashes the ones whose sides are close in size).
pub fn config(mut config: SessionConfig) -> SessionConfig {
    let defaults = format!("datafusion.sql_parser.parse_float_as_decimal=true,\
        datafusion.sql_parser.collect_spans=true,\
        datafusion.sql_parser.enable_subquery_sort_elimination=false,\
        datafusion.execution.time_zone=+00:00,\
        datafusion.optimizer.hash_join_single_partition_threshold=134217728,\
        datafusion.optimizer.hash_join_single_partition_threshold_rows=4194304,\
        datafusion.execution.perfect_hash_join_small_build_threshold=262144,\
        datafusion.execution.skip_physical_aggregate_schema_check=true,\
        datafusion.execution.spill_compression=lz4_frame,\
        datafusion.execution.skip_partial_aggregation_probe_ratio_threshold={SKIP_PARTIAL}");
    // (collect_spans: the planner keeps each column's place in the text it planned, so its error for an unknown column, an
    // ambiguous name or an unknown function says where the name stood (`engine::spot`), as its error for an unknown table
    // already did. TPC-DS's 99 planned in 4.74 s without it and 4.76 s with it, each the best of 14 EXPLAINs over HTTP; the
    // largest plan, q04, took 149 to 152 ms (+2%), the rest moved both ways within noise)
    // (enable_subquery_sort_elimination: a subquery's ORDER BY is `kept_order`'s to keep or to drop)
    // (the perfect hash join's: a join on one integer key whose build side's keys span under 262,144
    // values looks them up in an array of that span, at most 1 MB, however few they are; DataFusion's
    // 1,024 kept TPC-H q17's 204 parts, spread over 200,000 keys, in a hash table, and its 6 M probes
    // took 2.4 times as long)
    // (skip_physical_aggregate_schema_check: DataFusion 55 works out a CASE's nullability two ways, and the planner's one is
    // the more careful, so `SELECT DISTINCT CASE WHEN a < 1 AND b = 5 THEN b ELSE 5 END` failed its
    // check that they agree; the rows are the same either way)
    // (spill written as LZ4 frames: under a 2 GB cap the twelve B50 queries that spill spilled 1.8 to 6 times less and
    // none ran slower (join building 60 M rows 15.1 s to 10.9 s, the median 25.8 s to 22.4 s), and the full sort of 60 M
    // rows by a string reached its merge instead of its 8 GB spill limit; zstd spilled less again but sorted 43% slower.
    // `datafusion.execution.spill_compression=uncompressed` in PONDRA_SQL_OPTIONS turns it off)
    // (`enable_window_topn` says nothing here: `physical_rules` leaves out the rule it turns on, a heap for each partition of a
    // ranking cut at K. The heaps don't spill: Nexmark's q9 view, the winning bid of each of 600,000 auctions, was refused its
    // memory every run, 12-12 to 12-20. `best_rows` keeps each group's best rows ahead of the window, gives up where that doesn't
    // pay or fit, and is the quicker: TPC-DS q67 at SF5 took 1.11 of its time by the heaps. L7)
    // (`SKIP_PARTIAL`: a partial GROUP BY whose first 100,000 rows of a partition hold more than 30% as many groups, not 80%, hands its
    // rows on as they are, for the final one to group: grouping them twice cost more than it saved. ClickBench from
    // memory: GROUP BY URL 602 to 522 ms, (UserID, minute, SearchPhrase) 492 to 355, (SearchEngineID, ClientIP) 99 to 74, all 43
    // 6.34 to 5.88 s. A dedup of SearchPhrase, which holds 9% as many groups, still groups first: skipped at 10% it took
    // 179 ms, not 137. TPC-H's partial aggregates hold fewer (lineitem by order 25%) and run as they did; of TPC-DS's 99,
    // q47 and q65 skip now, 2-4% faster. `logs/round36/partial-aggregation.json`. A spread query's stages keep DataFusion's
    // 80%, `spmd::stage_ctx`)
    let own = options().iter().map(|(k, v)| (k.as_str(), v.as_str()));
    for (k, v) in defaults.split(',').filter_map(|kv| kv.trim().split_once('=')).chain(own) {
        if k == "datafusion.sql_parser.dialect" {
            continue; // (a language's name: the node's language reads its statements as they arrive, `set::language`; DataFusion plans in its default)
        }
        config = config.set_str(k, v);
    }
    // (a spill is written uncompressed where a `usize` is 4 bytes (a page's): arrow-ipc 59 writes a compressed buffer's length as
    // a `usize` and reads it back as 8, so a page couldn't read an LZ4 spill it wrote ("Invalid uncompressed length"); 60 fixes it)
    #[cfg(target_pointer_width = "32")]
    let config = config.set_str("datafusion.execution.spill_compression", "uncompressed");
    config
}

/// Is `plan` a spread query's slice (`spmd`: its exchanges between nodes)? The rules that change a plan's shape leave
/// those alone: every node must plan a slice the same way.
pub(crate) fn spread(plan: &Arc<dyn ExecutionPlan>) -> bool {
    any_exec(plan, &mut |p| matches!(p.name(), "ShareExec" | "WholeExec"))
}

/// How many groups, as a share of a partition's first 100,000 rows, a partial GROUP BY on one node holds before it hands
/// its rows on as they are (`config`).
pub const SKIP_PARTIAL: f64 = 0.3;

/// DataFusion's rules, with Pondra's placed where they work best.
pub fn rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let mut rules = Optimizer::new().rules;
    for r in rules.iter_mut().filter(|r| r.name() == "eliminate_outer_join") {
        *r = Arc::new(crate::asof::KeepOuter(r.clone()));
    }
    // (a `sum` beside a `count(DISTINCT …)`: the GROUP BY it becomes sums the sums, which DataFusion types wider; a LATERAL
    // subquery's join: it answers what the subquery's WHERE reads too, which the steps above don't know of)
    for r in rules.iter_mut().filter(|r| matches!(r.name(), "single_distinct_aggregation_to_group_by" | "decorrelate_lateral_join")) {
        *r = Arc::new(KeepTypes(r.clone()));
    }
    for r in rules.iter_mut().filter(|r| r.name() == "single_distinct_aggregation_to_group_by") {
        *r = Arc::new(crate::few_values::FewValues(r.clone()));
    }
    for r in rules.iter_mut().filter(|r| r.name() == "propagate_empty_relation") {
        *r = Arc::new(crate::apart::Sides(r.clone())); // (a union's one side left, by its columns' places)
    }
    // (the rules that answer a part with no scan: never one that reads a table its reader reads in part, `KeepGuarded`)
    for r in rules.iter_mut().filter(|r| matches!(r.name(), "eliminate_filter" | "eliminate_limit" | "propagate_empty_relation" | "eliminate_join")) {
        *r = Arc::new(crate::query::KeepGuarded(r.clone()));
    }
    // (the rules that mix up steps they shouldn't: joins whose NULLs match with others, a union's sides, `apart`)
    for r in rules.iter_mut() {
        match r.name() {
            #[cfg(feature = "lake")]
            "push_down_filter" => *r = Arc::new(crate::named_once::Filters(Arc::new(crate::stays::Stays(Arc::new(crate::kept_plans::Pushed(r.clone())))))), // (not into a `Once`: `named_once`; nor those that stay: `stays`; a parameter's comparison as a value's)
            #[cfg(not(feature = "lake"))]
            "push_down_filter" => *r = Arc::new(crate::named_once::Filters(Arc::new(crate::stays::Stays(r.clone())))),
            "optimize_projections" => *r = Arc::new(crate::named_once::Columns(r.clone())), // (a `Once` cut for all its uses together)
            "eliminate_cross_join" => *r = Arc::new(crate::apart::CrossJoins(r.clone())),
            "extract_equijoin_predicate" => *r = Arc::new(crate::apart::Equals(r.clone())),
            "push_down_leaf_projections" => *r = Arc::new(crate::apart::Leaves(r.clone())),
            "rewrite_set_comparison" => *r = Arc::new(crate::apart::Compared(r.clone())),
            _ => {}
        }
    }
    // (a DISTINCT, a sort key, a grouping column and a join dropped for a key: one the rows do have)
    for r in rules.iter_mut().filter(|r| crate::true_keys::BY_KEYS.contains(&r.name())) {
        *r = Arc::new(crate::true_keys::ByKeys(r.clone()));
    }
    let at = rules.iter().position(|r| r.name() == "push_down_filter").map_or(rules.len(), |i| i + 1);
    let ordered = crate::env::get("PONDRA_JOIN_ORDER").as_deref() != Some("0");
    rules.insert(at, Arc::new(GroupOnlyJoined));
    if ordered {
        rules.insert(at, Arc::new(JoinOrder)); // (after the filters are down: they say how big each input is)
    }
    rules.insert(at, Arc::new(SemiJoinDown)); // (before it: a table a subquery cuts is smaller)
    if ordered {
        rules.insert(at, Arc::new(OuterLast)); // (the inner joins it gathers are the order's to choose)
    }
    rules.insert(at, Arc::new(NullsDropped)); // (first: the joins it makes inner are the order's too)
    let grouped = rules.iter().position(|r| r.name() == "group_only_joined").map_or(rules.len(), |i| i + 1);
    rules.insert(grouped, Arc::new(crate::pivoted::Pivoted::default())); // (after `Eager`: what it groups first may be a pivot)
    rules.insert(grouped, Arc::new(crate::eager::Eager::default())); // (after the join order: it groups the big table first)
    rules.insert(grouped, Arc::new(crate::another_value::AnotherValue::default())); // (after it too: by how big each side is)
    let marked = rules.iter().position(|r| r.name() == "decorrelate_predicate_subquery").unwrap_or(0);
    rules.insert(marked, Arc::new(SubqueriesMarked)); // (before DataFusion's own marks for a WHERE, and before its scalar subqueries become joins: it makes one)
    rules.insert(0, Arc::new(InListOfRows)); // (before DataFusion's simplifier meets two lists of one column)
    #[cfg(feature = "lake")] // (first: the filters and projections after it see the join it makes; a node's only, like frugal.rs)
    rules.insert(0, Arc::new(crate::frugal::WholePartition));
    #[cfg(feature = "lake")] // (a node's only, as WholePartition is)
    rules.insert(0, Arc::new(crate::frugal::MiddleRows));
    #[cfg(feature = "lake")] // (before both, which look at what is read; a node's only)
    rules.insert(0, Arc::new(crate::frugal::KeyedByJoin));
    let pushed = rules.iter().position(|r| r.name() == "push_down_filter").unwrap_or(0);
    rules.insert(pushed, Arc::new(ValuesRight)); // (just before: the filter pushdown merges one column's comparisons)
    let simplified = rules.iter().position(|r| r.name() == "simplify_expressions").unwrap_or(0);
    rules.insert(simplified + 1, Arc::new(crate::by_days::ByDays)); // (just after, once it has folded the days: the pushdown sees a range of a column)
    rules.insert(simplified, Arc::new(DecimalIdentities)); // (just before: the simplifier's `x * 0` and `x % 1` of a DECIMAL)
    rules.insert(simplified, Arc::new(crate::checked::Constants)); // (before the simplifier folds a constant's overflow wrapped)
    let shared = rules.iter().position(|r| r.name() == "common_sub_expression_eliminate").unwrap_or(0);
    rules.insert(shared, Arc::new(crate::checked::SharedArguments)); // (before it: it takes a value two FILTERs share into a projection, for every row)
    rules.push(Arc::new(ScaledLiterals)); // (after the simplifier folds a literal's cast)
    rules.push(Arc::new(crate::narrowed::DaysCast)); // (after the simplifier, which asks a constant day of the moment itself)
    rules.push(Arc::new(MapKeys)); // (after the simplifier, which makes one read of two)
    rules.push(Arc::new(crate::zeros_in::ZerosIn)); // (after the simplifier, which makes ORed `=`s of a column one IN list)
    rules.push(Arc::new(crate::multiply::Products)); // (a DECIMAL product in native integers when its values are small)
    rules.push(Arc::new(crate::page_first::PageFirst)); // (after the filters are down, and an outer join that a WHERE makes inner is one)
    rules.push(Arc::new(CheapFirst));
    rules.push(Arc::new(crate::one_set::OneSet)); // (after the GROUP BY of a COUNT(DISTINCT) is made: counts under FILTERs share a set)
    rules.push(Arc::new(AsyncBelow)); // (last: after COUNT(DISTINCT) became a GROUP BY)
    rules
}

/// An analyzer rule of Pondra's that changes only what its look finds. Its look has two parts: `looks` of a step, and
/// `looks_in` of each expression of a step (`wants` asks both). A plan where no step has `looks` and no expression of any
/// step has `looks_in` (the steps of its subqueries included) comes back from `analyze` exactly as it went in, Ok. `Looked`
/// runs such rules side by side over one read-only walk; `env::front_checked` holds every rule to that.
pub trait Looks: AnalyzerRule + Send + Sync {
    /// Whether the rule may change this step: from the step alone (its kind, its schema, its inputs' schemas). A test that
    /// needs a step's expressions AND something else of the step goes here too, whole. A superset of the rule's own look is
    /// right; a look that can fail says yes.
    fn looks(&self, _step: &LogicalPlan, _config: &ConfigOptions) -> bool {
        false
    }
    /// Whether the rule may change a step holding this expression: asked of every expression of a step's own expressions,
    /// nested ones too (not of a subquery's plan, whose steps are steps of the walk).
    fn looks_in(&self, _e: &Expr, _config: &ConfigOptions) -> bool {
        false
    }
    /// The rule run over `plan`, and whether it changed it: `Looked` asks its looks again only after a change. A rule that
    /// can't tell says it did.
    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        self.analyze(plan, config).map(Transformed::yes)
    }
}

/// Whether `rule` may change `step`: its step part, or one of the step's expressions' parts. Each rule's skip asks this,
/// so the skip and the look are one definition.
pub(crate) fn wants(rule: &dyn Looks, step: &LogicalPlan, config: &ConfigOptions) -> bool {
    rule.looks(step, config) || any_expr(step, &mut |e| rule.looks_in(e, config))
}

/// A group of analyzer rules that run where their looks find something (`Looks`), over one walk for each run of rules
/// that run one after another. At most 64 rules: each has a bit of a `u64`.
#[derive(Debug)]
pub struct Looked {
    name: &'static str,
    rules: Vec<Arc<dyn Looks>>,
    check: bool,
}

impl Looked {
    /// A group of `rules`, named `name`. `check` runs each rule its look skips on a clone, too (`front_checked` does as well).
    pub fn new(name: &'static str, rules: Vec<Arc<dyn Looks>>, check: bool) -> Self {
        assert!(rules.len() <= 64, "{name}: at most 64 rules in a group");
        Looked { name, rules, check: check || crate::env::front_checked() }
    }

    /// The rules among `asked` (bits) whose look finds a step of `plan`, its subqueries' steps too: one walk, which stops
    /// once every rule asked is found. At each step the step parts are asked first, then, if a rule is still not found, the
    /// expression parts in one pass over the step's expressions.
    fn found(&self, plan: &LogicalPlan, config: &ConfigOptions, asked: u64) -> Result<u64> {
        let mut found = 0u64;
        self.found_in(plan, config, asked, &mut found)?;
        Ok(found)
    }

    /// `found`'s walk: each step's parts, then one pass over its expressions that asks their parts and walks a subquery's
    /// plan where it stands, as `apply_with_subqueries` gives it (the `Subquery` step, then its plan's), without that
    /// walk's second pass over every step's expressions to find them. Only the rules still unfound are asked.
    fn found_in(&self, plan: &LogicalPlan, config: &ConfigOptions, asked: u64, found: &mut u64) -> Result<TreeNodeRecursion> {
        own_steps_seen(plan, &mut |step| {
            for i in bits(asked & !*found) {
                if self.rules[i].looks(step, config) {
                    *found |= 1 << i;
                }
            }
            if asked & !*found == 0 {
                return Ok(TreeNodeRecursion::Stop);
            }
            exprs_seen(step, &mut |e| {
                expr_seen(e, &mut |x| {
                    for i in bits(asked & !*found) {
                        if self.rules[i].looks_in(x, config) {
                            *found |= 1 << i;
                        }
                    }
                    match x {
                        _ if asked & !*found == 0 => Ok(TreeNodeRecursion::Stop),
                        Expr::Exists(Exists { subquery, .. }) | Expr::InSubquery(InSubquery { subquery, .. }) | Expr::SetComparison(SetComparison { subquery, .. }) | Expr::ScalarSubquery(subquery) => {
                            self.found_in(&LogicalPlan::Subquery(subquery.clone()), config, asked, found)
                        }
                        _ => Ok(TreeNodeRecursion::Continue),
                    }
                })
            })
        })
    }
}

/// The places of `m`'s set bits, lowest first.
fn bits(mut m: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        (m != 0).then(|| {
            let i = m.trailing_zeros() as usize;
            m &= m - 1;
            i
        })
    })
}

impl AnalyzerRule for Looked {
    fn name(&self) -> &str {
        self.name
    }

    fn analyze(&self, mut plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let n = self.rules.len();
        let all = if n == 64 { u64::MAX } else { (1u64 << n) - 1 };
        let mut bits = self.found(&plan, config, all)?;
        let mut ran_since = false; // (a rule ran since the bits were last asked)
        for (i, rule) in self.rules.iter().enumerate() {
            let bit = 1u64 << i;
            if bits & bit == 0 && ran_since {
                // (a rule that ran may have written what a later one looks for: a bit only goes from clear to set)
                let later = all & !((1u64 << i) - 1) & !bits;
                bits |= self.found(&plan, config, later)?;
                ran_since = false;
            }
            if bits & bit != 0 {
                // (a rule that changed nothing wrote nothing a later look finds: checked, where the skips are)
                let before = self.check.then(|| plan.clone());
                let told = rule.analyze_told(plan, config).map_err(|e| e.context(rule.name()))?;
                if let Some(before) = before.filter(|b| !told.transformed && *b != told.data) {
                    return plan_err!("analyzer rules: {} said it changed nothing in a plan it changed: {}", rule.name(), before.display_indent());
                }
                ran_since |= told.transformed;
                plan = told.data;
            } else if self.check {
                let said = match rule.analyze(plan.clone(), config) {
                    Ok(p) if p == plan => None,
                    Ok(_) => Some(String::new()),
                    Err(e) => Some(format!(": {e}")),
                };
                if let Some(said) = said {
                    return plan_err!("analyzer rules: {} had something to do in a plan its look missed (its `looks` is short of what it changes{}): {}", rule.name(), said, plan.display_indent());
                }
            }
        }
        Ok(plan)
    }
}

/// The look of `column_types`' rule (`sql::Casts`): its two parts, which live there, as its skip does (`touches_step`).
impl Looks for crate::column_sql::Casts {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        crate::column_sql::typed_in_schema(step)
    }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        crate::column_sql::typed_cast(e)
    }
}

/// The analyzer rules an extension adds (the registry's section): each runs just after type coercion, in the group after
/// it that `analyzer_rules` makes, so it reads the plan's types and the casts coercion made of them (Spark's
/// `sparksql::Zoned`: a marked date or text cast to a TIMESTAMP read in the session's zone).
#[derive(Default)]
pub struct Analyzers(pub Vec<Arc<dyn Looks>>);

impl crate::registry::Section for Analyzers {
    const NAME: &'static str = "analyzer rules";
}

/// DataFusion's analyzer rules, with Pondra's around its type coercion: one group of Pondra's before it, and one after
/// it (the extensions' rules first in that one). Each group is a `Looked`, so a rule runs only where its look finds something.
pub fn analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    analyzer_rules_with(false)
}

fn analyzer_rules_with(check: bool) -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules = Analyzer::new().rules;
    let at = rules.iter().position(|r| r.name() == "type_coercion").unwrap_or(0);
    let readers = std::iter::once(crate::quoted::IN_LISTS).chain(crate::registry::get().find::<crate::casts::CastReaders>().into_iter().flat_map(|r| r.0.iter().copied())).collect();
    let before: Vec<Arc<dyn Looks>> = vec![
        Arc::new(WholeLiterals), // (first: WiderWins and type coercion see whole decimals)
        Arc::new(crate::lateral::Lateral), // (before type coercion, as the analyzer's own: a function's rows of a column, one pass)
        Arc::new(crate::unnest_rows::UnnestRows), // (beside Lateral: a volatile item beside an unnest is drawn for each row the unnest makes)
        Arc::new(crate::quoted_numbers::Quoted), // (before type coercion: a LIMIT's or a window's offset written as text)
        Arc::new(crate::untyped::Beside), // (before WiderWins, which sees the number a bare text is by then, and type coercion, which refuses one beside a CASE's or a UNION's booleans, intervals, byteas or lists)
        Arc::new(WiderWins),
        Arc::new(crate::quantified::Quantified), // (before the rules that read a subquery: `= ANY` and `<> ALL` over one are IN and NOT IN)
        Arc::new(crate::lifted::Lifted), // (just before: a subquery of the outer row in an aggregate or a window, worked out in a projection under it)
        Arc::new(crate::one_row::OneRow), // (a scalar subquery that reads the outer row and isn't aggregated, or ends in LIMIT 1: one DataFusion runs)
        Arc::new(crate::set_all::SetsAll), // (INTERSECT ALL and EXCEPT ALL count copies: before type coercion casts the join's columns)
        Arc::new(crate::zones::Paired), // (before type coercion: a DATE beside a TIMESTAMPTZ, and two of them of two zones, paired in the session's zone; nothing in UTC)
        Arc::new(crate::casts::TextCasts(readers)), // (before type coercion: a timestamp's, a float's or an interval's text is written as DuckDB and Postgres write it, the casts a query writes only)
        Arc::new(crate::window_exclude::Excluded), // (before type coercion: a marked window call becomes the call its frame's EXCLUDE makes)
        Arc::new(crate::similar_to::SimilarTo), // (before type coercion, which types regexp_like's text and pattern as any text)
        Arc::new(crate::pg_regex::PgRegex), // (after SimilarTo: its regexp_like is made by then; a literal pattern is written in the regex crate's syntax)
        Arc::new(crate::column_sql::Casts), // (before type coercion: a cast to INET, a string beside one in IN or BETWEEN)
        Arc::new(crate::sql_order::Peers), // (before type coercion, which refuses a window's RANGE frame over an interval or a struct)
        Arc::new(crate::ordered_aggs::OverLists), // (a DISTINCT list that says no order, from its least to its greatest; an item of a list)
        Arc::new(crate::distinct::Distincts), // (an aggregate that doesn't heed DISTINCT gets each row once, in order)
        Arc::new(crate::divide::Quotients), // (just before: what reads a quotient is typed from its type)
        Arc::new(crate::mixed::Mixed), // (after Quotients, whose types a CASE's or a UNION's values may have, and before what goes by an outer row's types)
        Arc::new(crate::long_cases::LongCases), // (just after Mixed, by when a column's type is its own; the rest then read one call)
        Arc::new(crate::correlated::Correlated), // (after OneRow, and after the rules that read a step's marks: a subquery that reads the outer row, one DataFusion makes no join of)
        Arc::new(SetMembers), // (last: type coercion then finds a grouping set's members typed)
    ];
    let added: Vec<Arc<dyn Looks>> = crate::registry::get().find::<Analyzers>().map_or(vec![], |a| a.0.clone()); // (none in a build without Spark SQL, the one that adds them)
    #[cfg_attr(not(feature = "lake"), allow(unused_mut))]
    let mut rest: Vec<Arc<dyn Looks>> = vec![
        Arc::new(crate::zones::InZone), // (after type coercion, and before what folds its casts: they read in the session's zone; nothing in UTC)
        Arc::new(crate::casts::Rounds), // (after type coercion: the casts it adds round too)
        Arc::new(crate::sql_order::SqlOrder), // (after type coercion: what is compared is of one type, and is compared, sorted and grouped as SQL does)
        Arc::new(crate::days::Apart), // (after type coercion, whose dates a text beside one is by then)
        Arc::new(Runnable), // (after type coercion: a function's simplifier reads its arguments' types)
        Arc::new(FoldedCasts), // (after type coercion, whose casts it folds)
        Arc::new(crate::struct_nulls::StructNulls), // (after type coercion and the casts it folds: a struct's NULLs pushed into its fields before one is read)
    ];
    #[cfg(feature = "lake")] // (a page has no sequences: its node's tables number their rows there)
    rest.insert(0, Arc::new(crate::numbers_in_turn::NumbersInTurn)); // (after type coercion: how many numbers a row takes, and which of them each call reads)
    let after: Vec<Arc<dyn Looks>> = added.into_iter().chain(rest).collect();
    rules.insert(at, Arc::new(Looked::new("pondra_rules_before_coercion", before, check)));
    rules.insert(at + 2, Arc::new(Looked::new("pondra_rules_after_coercion", after, check))); // (just after type coercion)
    rules.insert(0, Arc::new(crate::type_names::SqlNames)); // (first of all: DESCRIBE's rows and information_schema's types by their SQL names)
    rules
}

/// `analyzer_rules`, with each group's rules checked (`Looked`'s check): a rule its look skipped that changes a plan says so.
#[cfg(test)]
fn analyzer_rules_checked() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    analyzer_rules_with(true)
}

/// A rule of DataFusion's whose plan answers its columns in other types than the plan it was given, its columns cast back
/// to those: the plan's types are its rows' everywhere (`query::run_schema`: a Flight or Postgres description, a table made
/// of a query), and a door that announces them before the rows come says what they are (invariant 88). DataFusion's
/// COUNT(DISTINCT …) rewrite sums a `sum`'s sums: `sum(DECIMAL(7,2))` is DECIMAL(17,2), and its sum of those DECIMAL(27,2)
/// (TPC-DS q16 over ADBC: "inconsistent schema"). The sum is the same number, so it fits the type it had. A step that
/// answers more columns than it did answers its own alone: a window over such a LATERAL join was refused ("Window schema has
/// wrong number of fields").
#[derive(Debug)]
pub struct KeepTypes(pub Arc<dyn OptimizerRule + Send + Sync>);

impl OptimizerRule for KeepTypes {
    fn name(&self) -> &str { self.0.name() }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn supports_rewrite(&self) -> bool { true }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let was = plan.schema().clone();
        let t = self.0.rewrite(plan, config)?;
        let now = t.data.schema().clone();
        if t.transformed && now.fields().len() > was.fields().len() && was.columns().iter().all(|c| now.has_column(c)) {
            let own = was.columns().into_iter().map(Expr::Column).collect();
            return Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(own, Arc::new(t.data))?)));
        }
        if !t.transformed || now.fields().len() != was.fields().len() || now.fields().iter().zip(was.fields().iter()).all(|(n, w)| n.data_type() == w.data_type()) {
            return Ok(t);
        }
        let columns = now.iter().zip(was.iter()).map(|((q, n), (wq, w))| {
            let column = Expr::Column(Column::from((q, n)));
            match n.data_type() == w.data_type() {
                true => column,
                false => Expr::Cast(datafusion::logical_expr::Cast::new(Box::new(column), w.data_type().clone())).alias_qualified(wq.cloned(), w.name()),
            }
        });
        Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(columns.collect(), Arc::new(t.data))?)))
    }
}

/// A function's argument that type coercion cast from a whole-number literal to another whole-number type, the literal
/// in that type, as the optimizer's simplifier folds it. A function that types its answer from a literal argument types
/// it then as it runs: `round(x, 2)`'s places are a DECIMAL's scale, which a cast of them hides (TPC-DS q02: DECIMAL(34,16)
/// planned, DECIMAL(33,2) run; invariant 88).
#[derive(Debug)]
struct FoldedCasts;

/// `e`'s value, if it is a whole number cast to another whole-number type it fits.
fn folded(e: &Expr) -> Option<ScalarValue> {
    match e {
        Expr::Cast(c) if c.field.data_type().is_integer() => match &*c.expr {
            Expr::Literal(v, None) if v.data_type().is_integer() => v.cast_to(c.field.data_type()).ok().filter(|f| !f.is_null() || v.is_null()),
            _ => None,
        },
        _ => None,
    }
}

/// Whether an expression is a function with a folded cast as an argument: the expression the rule changes (its look, and
/// its skip).
fn folds_at(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.args.iter().any(|a| folded(a).is_some()))
}

impl Looks for FoldedCasts {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        folds_at(e)
    }
}

impl AnalyzerRule for FoldedCasts {
    fn name(&self) -> &str {
        "pondra_folded_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plans_typed(plan, &mut |plan| {
            if !any_expr(&plan, &mut folds_at) {
                return Ok(Transformed::no(plan)); // (nearly every step: no function of a literal's cast)
            }
            let folds = named_exprs(plan, &mut |e| {
                expr_up(e, &mut |e| match e {
                    Expr::ScalarFunction(mut f) if f.args.iter().any(|a| folded(a).is_some()) => {
                        for a in f.args.iter_mut() {
                            if let Some(v) = folded(a) {
                                *a = Expr::Literal(v, None);
                            }
                        }
                        Ok(Transformed::yes(Expr::ScalarFunction(f)))
                    }
                    e => Ok(Transformed::no(e)),
                })
            })?;
            if folds.transformed { folds.map_data(settled) } else { Ok(folds) }
        })
        .data()
    }
}

/// Whether the analyzer's rules may answer `e`, an expression over `schema`, otherwise than planning it alone does
/// (`create_physical_expr`, which coerces types as the analyzer's type coercion does): a cast (`casts::Rounds` rounds one to
/// an integer, `casts::TextCasts` writes a timestamp's text), a float, a decimal or a timestamp among its columns and literals
/// (`WiderWins`, `WholeLiterals`, `divide::Quotients`), a jsonb or an interval (`sql_order::SqlOrder`), a time or a bytea
/// (`casts::TextCasts` writes what a text is joined to) among them beside an operator, or anything whose type comes from elsewhere (a function, a parameter, a subquery). An expression of
/// none of these, `n + 1` over an integer or `excluded.v` over text, skips the analyzer (`rules::fit::evaluate_in`). A rule that
/// rewrites anything else says so here.
pub fn analyzed_alone(e: &Expr, schema: &DFSchema) -> bool {
    let typed = |t: &DataType| t.is_decimal() || wins(t);
    // (a bare column or literal alone compares and joins nothing: `SET doc = excluded.doc` skips the analyzer)
    let beside = any_in(e, &mut |x| matches!(x, Expr::BinaryExpr(_)));
    !any_told(e, &mut |x| {
        Ok(match x {
            Expr::Column(_) | Expr::Literal(..) => x.to_field(schema).map_or(true, |(_, f)| typed(f.data_type()) || beside && (crate::sql_order::keyed(&f) || crate::casts::said(f.data_type()))),
            Expr::BinaryExpr(_) | Expr::Not(_) | Expr::Negative(_) | Expr::IsNull(_) | Expr::IsNotNull(_) | Expr::Alias(_) => false,
            _ => true,
        })
    })
    .unwrap_or(false)
}

/// With `datafusion.optimizer.max_passes = 0` (DataFusion's way to see a plan unoptimized), every
/// function call is written as what it runs as. `arrow_cast`, `coalesce`, `nvl2` and a few more exist
/// only as the CAST or CASE the optimizer's simplifier makes of them, and failed with an internal
/// error when it didn't run: Pondra writes `arrow_cast` itself (an INSERT's typed VALUES, a bound
/// value) and `coalesce` (an UPDATE … FROM). With the optimizer on, its simplifier does this.
#[derive(Debug)]
struct Runnable;

/// Whether `Runnable` writes the plan's functions as what they run as: with no optimizer passes (its look, and its skip).
fn unoptimized(config: &ConfigOptions) -> bool {
    config.optimizer.max_passes == 0
}

impl Looks for Runnable {
    fn looks(&self, _: &LogicalPlan, config: &ConfigOptions) -> bool {
        unoptimized(config)
    }
}

impl AnalyzerRule for Runnable {
    fn name(&self) -> &str {
        "pondra_runnable"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        use datafusion::logical_expr::simplify::ExprSimplifyResult;
        if !unoptimized(config) {
            return Ok(plan);
        }
        let options = Arc::new(config.clone());
        plans_told(plan, &mut |plan| {
            let mut schema = datafusion::logical_expr::utils::merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(ts) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?);
            }
            let info = SimplifyContext::builder().with_schema(Arc::new(schema)).with_config_options(options.clone()).build();
            named_exprs(plan, &mut |e| {
                expr_up(e, &mut |e| match e {
                    Expr::ScalarFunction(f) => Ok(match f.func.simplify(f.args, &info)? {
                        ExprSimplifyResult::Simplified(e) => Transformed::yes(e),
                        ExprSimplifyResult::Original(args) => Transformed::no(Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction { func: f.func, args })),
                    }),
                    e => Ok(Transformed::no(e)),
                })
            })
        })
        .data()
    }
}

/// A number with an exponent is a whole decimal: `1e15` is typed `Decimal128(1, -15)`, a negative
/// scale. Arrow casts a decimal to a float by dividing by `10^scale`, and `10^-15` isn't exact, so
/// `CAST(1e15 AS DOUBLE)` was `9.999999999999999e14`; Parquet has no negative scale, so a table made
/// from `1e15` couldn't be written. Postgres reads `1e15` as the numeric `1000000000000000`, so here
/// it is that number at scale 0 (as a decimal of 38 digits or fewer, of 76, and past that a float
/// read from its text). Done first, so WiderWins and type coercion see whole decimals.
///
/// A cast to such a scale (`x::numeric(5,-1)`, to tens) is likewise the whole number it rounds to, a DECIMAL(6,0) (`whole_cast`).
///
/// The places of a `round(x, 2)` are written as the INTEGER that function reads, too (`places`).
#[derive(Debug)]
struct WholeLiterals;

/// Whether an expression is a number with an exponent in it, a cast to a negative scale, or a `round` whose places aren't an
/// INTEGER yet: `WholeLiterals` changes only a step holding one (its look (`looks_in`), and the rule's skip).
fn whole_at(e: &Expr) -> bool {
    matches!(e, Expr::Literal(v, _) if whole(v).is_some()) || cast_to(e).and_then(crate::type_names::whole_type).is_some() || rounds_to(e).is_some()
}

/// The type a CAST or a TRY_CAST gives.
fn cast_to(e: &Expr) -> Option<&DataType> {
    match e {
        Expr::Cast(c) => Some(c.field.data_type()),
        Expr::TryCast(c) => Some(c.field.data_type()),
        _ => None,
    }
}

/// Each cast of `e` to a negative scale cast on to `type_names::whole_type`; one that is already stays as it is.
fn whole_casts(e: Expr) -> Result<Transformed<Expr>> {
    let mut done = false; // (the next expression, the first under this one, is a cast whose whole one is above it)
    expr_down(e, &mut |e| {
        if std::mem::take(&mut done) {
            return Ok(Transformed::no(e));
        }
        done = matches!(&e, Expr::Cast(c) if cast_to(&c.expr).and_then(crate::type_names::whole_type).is_some_and(|t| t == *c.field.data_type()));
        Ok(match cast_to(&e).and_then(crate::type_names::whole_type) {
            Some(t) => {
                done = true;
                Transformed::yes(datafusion::logical_expr::cast(e, t))
            }
            None => Transformed::no(e),
        })
    })
}

/// The places of `e`, where it is a `round` whose places are a constant that isn't an INTEGER number.
fn rounds_to(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::ScalarFunction(f) if f.name() == "round" => {
            f.args.get(1).filter(|n| !matches!(n, Expr::Literal(ScalarValue::Int32(_), _)) && !n.any_column_refs())
        }
        _ => None,
    }
}

/// The constant places of a `round`, as the INTEGER it reads. Type coercion would put a cast round them instead, beside which
/// DataFusion's `round` of a DECIMAL says one type, and another once that cast is a number: `WHERE round(price, 2) = price`
/// then compared two scales and was refused.
fn places(e: &Expr) -> Option<ScalarValue> {
    let n = constant(rounds_to(e)?)?;
    if !(n.data_type().is_integer() || n.is_null()) {
        return None; // (type coercion's to read, or to refuse)
    }
    n.cast_to(&DataType::Int32).ok()
}

/// The value of an expression that reads no row, folded as the simplifier folds it. `None` where it isn't one.
pub(crate) fn constant(e: &Expr) -> Option<ScalarValue> {
    if let Expr::Literal(v, _) = e {
        return Some(v.clone());
    }
    if e.any_column_refs() {
        return None;
    }
    value_in(e, SimplifyContext::builder().build())
}

/// `constant`, of an expression that may name `schema`'s columns and be none of their values: `CASE WHEN true THEN 1 ELSE a END`.
pub(crate) fn constant_over(e: &Expr, schema: &DFSchema) -> Option<ScalarValue> {
    constant(e).or_else(|| if e.any_column_refs() { value_in(e, SimplifyContext::builder().with_schema(Arc::new(schema.clone())).build()) } else { None })
}

fn value_in(e: &Expr, context: SimplifyContext) -> Option<ScalarValue> {
    if e.is_volatile() {
        return None;
    }
    match datafusion::optimizer::simplify_expressions::ExprSimplifier::new(context).simplify(e.clone()).ok()? {
        Expr::Literal(v, _) => Some(v),
        _ => None,
    }
}

impl Looks for WholeLiterals {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        whole_at(e)
    }
}

impl AnalyzerRule for WholeLiterals {
    fn name(&self) -> &str {
        "pondra_whole_literals"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        plans_told(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (nearly every step: no number with an exponent in it)
            }
            let t = named_exprs(plan, &mut |e| Ok(Transformed::yes(whole_literals(e)?)))?; // (this node holds a whole literal, so it changes)
            if t.transformed { t.map_data(settled) } else { Ok(t) } // (a node above reads the types its columns have now)
        })
        .data()
    }
}

/// A rule's step over plan nodes, as the shared walks below take it.
pub(crate) type PlanStep<'a> = dyn FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>> + 'a;
/// A rule's step over expressions, as the shared walks below take it.
pub(crate) type ExprStep<'a> = dyn FnMut(Expr) -> Result<Transformed<Expr>> + 'a;

/// `plan` rewritten bottom-up by `f`, each subquery's plan too. This and the walks below are built once for every rule
/// that calls them: a rule that hands DataFusion's walk its own closure builds the whole generic walk again (three
/// analyzer rules that did cost the page's module 311 KB, 12-06).
pub(crate) fn plans_up(plan: LogicalPlan, f: &mut PlanStep) -> Result<LogicalPlan> {
    plans_told(plan, f).data()
}

/// `plans_up`, saying whether `f` changed anything (`Looks::analyze_told`).
pub(crate) fn plans_told(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    plan.transform_up_with_subqueries(f)
}

/// `plans_told` by an `f` that may give a step's columns other types: each step over one it did is typed again before `f` sees it,
/// or it would read its columns, and a subquery the row outside it, by the types they had.
pub(crate) fn plans_typed(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    let mut retyped = false;
    plans_told(plan, &mut |p| {
        let p = if retyped { reschema(p)? } else { p };
        let (before, again) = (p.schema().clone(), retyped);
        let mut p = f(p)?;
        retyped |= p.transformed && *p.data.schema() != before;
        p.transformed |= again;
        Ok(p)
    })
}

/// `plans_told` of `plan`'s own steps, and `plans_down` of them: no subquery's.
pub(crate) fn own_plans_up(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    plan.transform_up(f)
}

pub(crate) fn own_plans_down(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    plan.transform_down(f)
}

/// `plan` rewritten top-down by `f`, each subquery's plan too, saying whether `f` changed anything.
pub(crate) fn plans_down(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    plan.transform_down_with_subqueries(f)
}

/// Each of `plan`'s own expressions (not its inputs') given to `f`.
pub(crate) fn exprs_mapped(plan: LogicalPlan, f: &mut ExprStep) -> Result<Transformed<LogicalPlan>> {
    plan.map_expressions(f)
}

/// `exprs_mapped`, each expression under the name it had, which the step above reads its column by. A grouping set's children keep
/// theirs, and the set has none (as DataFusion's simplifier leaves it): under a name, it would be one column and no set. A
/// VALUES' have none either: its columns have names of their own.
pub(crate) fn named_exprs(plan: LogicalPlan, f: &mut ExprStep) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Values(_) = plan {
        return exprs_mapped(plan, f);
    }
    let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&plan);
    exprs_mapped(plan, &mut |e| {
        let mut named = |e: Expr| {
            let name = names.save(&e);
            Ok(f(e)?.update_data(|e| name.restore(e)))
        };
        if let Expr::GroupingSet(_) = &e { e.map_children(named) } else { named(e) }
    })
}

/// The members of a ROLLUP, a CUBE or a GROUPING SETS typed by DataFusion's own coercion, each under the name it had.
/// Type coercion itself names the set, which is then one key and no set: `GROUP BY ROLLUP (d + 1)` over a DATE, whose sum is
/// coerced, was refused.
///
/// And a key said twice (`GROUP BY a, a`, `GROUP BY a, 1`) is said once: the step has one column for it, and with no aggregate
/// beside it a later rule that made the step anew counted two and failed ("Invalid functional dependency").
#[derive(Debug)]
struct SetMembers;

impl AnalyzerRule for SetMembers {
    fn name(&self) -> &str { "pondra_set_members" }
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> { Ok(self.analyze_told(plan, config)?.data) }
}

impl Looks for SetMembers {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        let made = |e: &Expr| matches!(e, Expr::GroupingSet(set) if set.distinct_expr().into_iter().any(|m| !matches!(m, Expr::Column(_))));
        matches!(step, LogicalPlan::Aggregate(a) if a.group_expr.iter().any(made) || said_twice(&a.group_expr))
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        plans_told(plan, &mut |plan| {
            if !self.looks(&plan, config) {
                return Ok(Transformed::no(plan));
            }
            if let LogicalPlan::Aggregate(a) = &plan {
                if said_twice(&a.group_expr) {
                    let once = a.group_expr.iter().enumerate().filter(|(i, key)| !a.group_expr[..*i].contains(key)).map(|(_, key)| key.clone());
                    return Ok(Transformed::yes(LogicalPlan::Aggregate(Aggregate::try_new(Arc::clone(&a.input), once.collect(), a.aggr_expr.clone())?)));
                }
            }
            let read = datafusion::logical_expr::utils::merge_schema(&plan.inputs());
            named_exprs(plan, &mut |e| e.rewrite(&mut TypeCoercionRewriter::new(&read)))?.map_data(LogicalPlan::recompute_schema)
        })
    }
}

/// Is one of a GROUP BY's `keys` there twice?
fn said_twice(keys: &[Expr]) -> bool { keys.iter().enumerate().any(|(i, key)| keys[..i].contains(key)) }

/// `e` rewritten bottom-up by `f`.
pub(crate) fn expr_up(e: Expr, f: &mut ExprStep) -> Result<Transformed<Expr>> {
    e.transform_up(f)
}

/// `e` rewritten top-down by `f`.
pub(crate) fn expr_down(e: Expr, f: &mut ExprStep) -> Result<Transformed<Expr>> {
    e.transform_down(f)
}

/// Each expression right under `e` given to `f`.
pub(crate) fn expr_children(e: Expr, f: &mut ExprStep) -> Result<Transformed<Expr>> {
    e.map_children(f)
}

/// Each of `plan`'s inputs given to `f`.
pub(crate) fn inputs_mapped(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    plan.map_children(f)
}

/// Each subquery in `plan`'s own expressions given to `f`.
pub(crate) fn subqueries_mapped(plan: LogicalPlan, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    plan.map_subqueries(f)
}

/// `e` and each expression inside it given to `f`, the outer first, until it says to stop.
pub(crate) fn expr_seen(e: &Expr, f: &mut dyn FnMut(&Expr) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
    e.apply(f)
}

/// Each of `plan`'s own expressions (not its inputs') given to `f`, until it says to stop.
pub(crate) fn exprs_seen(plan: &LogicalPlan, f: &mut dyn FnMut(&Expr) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
    plan.apply_expressions(f)
}

/// Whether `f` holds for `e` or any expression inside it.
pub(crate) fn any_in(e: &Expr, f: &mut dyn FnMut(&Expr) -> bool) -> bool {
    any_told(e, &mut |e| Ok(f(e))).unwrap_or(false)
}

/// `any_in` of an `f` that may fail.
pub(crate) fn any_told(e: &Expr, f: &mut dyn FnMut(&Expr) -> Result<bool>) -> Result<bool> {
    let mut any = false;
    expr_seen(e, &mut |e| {
        any = f(e)?;
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(any)
}

/// Whether `f` holds for any of `plan`'s own expressions (not its inputs') or any expression inside one.
pub(crate) fn any_expr(plan: &LogicalPlan, f: &mut dyn FnMut(&Expr) -> bool) -> bool {
    let mut any = false;
    let _ = exprs_seen(plan, &mut |e| {
        any = any_in(e, f);
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// Each expression of each step of `plan`, its subqueries' too, given to `f`, those inside another too.
pub(crate) fn every_expr(plan: &LogicalPlan, f: &mut dyn FnMut(&Expr)) {
    any_step(plan, &mut |p| {
        any_expr(p, &mut |e| {
            f(e);
            false
        })
    });
}

/// Whether `f` holds for a step of `plan`, its subqueries' steps too: the one read-only step walk the looks share.
pub(crate) fn any_step(plan: &LogicalPlan, f: &mut dyn FnMut(&LogicalPlan) -> bool) -> bool {
    let mut any = false;
    let _ = steps_seen(plan, &mut |p| {
        any = f(p);
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// Each step of `plan`, its subqueries' steps too, given to `f`, which says where the walk goes from it.
pub(crate) fn steps_seen(plan: &LogicalPlan, f: &mut dyn FnMut(&LogicalPlan) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
    plan.apply_with_subqueries(f)
}

/// `steps_seen` of `plan`'s own steps: no subquery's.
pub(crate) fn own_steps_seen(plan: &LogicalPlan, f: &mut dyn FnMut(&LogicalPlan) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
    plan.apply(f)
}

/// `any_step` of `plan`'s own steps: no subquery's.
pub(crate) fn any_own_step(plan: &LogicalPlan, f: &mut dyn FnMut(&LogicalPlan) -> bool) -> bool {
    let mut any = false;
    let _ = own_steps_seen(plan, &mut |p| {
        any = f(p);
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// A physical rule's look: where it can't change a plan, from a walk that reads it (`any_exec`), as `Looks` is an analyzer
/// rule's. Most of these rules change one kind of node, and most plans have none: a rule's own `transform_up` that changes
/// nothing still takes every node's children, several times the look's cost (step 8).
pub trait PhysicalLooks: PhysicalOptimizerRule + Send + Sync {
    /// Whether the rule may change `plan`: false only where the rule would give `plan` back as it is.
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> bool;
}

/// A physical rule that runs where its look finds something (`PhysicalLooks`). Where the checks are on (`front_checked`:
/// a debug build, a node with `PONDRA_TEST_CHECKS`) the rule runs where its look found nothing too, and must give back the
/// very plan it was given, so every plan a test makes proves the look.
#[derive(Debug)]
pub(crate) struct PhysicalLooked(pub Arc<dyn PhysicalLooks>);

impl PhysicalOptimizerRule for PhysicalLooked {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if self.0.looks(&plan, config) {
            return self.0.optimize(plan, config);
        }
        if crate::env::front_checked() && !Arc::ptr_eq(&self.0.optimize(Arc::clone(&plan), config)?, &plan) {
            return plan_err!("physical rules: {} changed a plan its look missed: {}", self.0.name(), datafusion::physical_plan::displayable(plan.as_ref()).indent(true));
        }
        Ok(plan)
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// A step of a physical plan's rewrite, as `PlanStep` is one of a logical plan's.
type ExecStep<'a> = dyn FnMut(Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> + 'a;

/// The physical plan `plan` rewritten bottom-up by `f`: with `execs_down`, the one copy of the walk the physical rules share.
pub(crate) fn execs_up(plan: Arc<dyn ExecutionPlan>, f: &mut ExecStep) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    plan.transform_up(f)
}

/// The physical plan `plan` rewritten top-down by `f`.
pub(crate) fn execs_down(plan: Arc<dyn ExecutionPlan>, f: &mut ExecStep) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    plan.transform_down(f)
}

/// A step of a physical expression's rewrite, as `ExecStep` is one of a physical plan's.
type ValueStep<'a> = dyn FnMut(Arc<dyn PhysicalExpr>) -> Result<Transformed<Arc<dyn PhysicalExpr>>> + 'a;

/// A physical expression rewritten bottom-up by `f`.
pub(crate) fn values_up(e: Arc<dyn PhysicalExpr>, f: &mut ValueStep) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    e.transform_up(f)
}

/// A physical expression rewritten top-down by `f`.
pub(crate) fn values_down(e: Arc<dyn PhysicalExpr>, f: &mut ValueStep) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    e.transform_down(f)
}

/// The physical expression `e` and each inside it given to `f`, the outer first, which says where the walk goes from it.
pub(crate) fn values_seen(e: &Arc<dyn PhysicalExpr>, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
    e.apply(f)
}

/// The physical plan `plan` and each under it given to `f`, the outer first, which says where the walk goes from it.
pub(crate) fn execs_seen(plan: &Arc<dyn ExecutionPlan>, f: &mut dyn FnMut(&Arc<dyn ExecutionPlan>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
    plan.apply(f)
}

/// Whether `f` holds for the physical expression `e` or any inside it.
pub(crate) fn any_value(e: &Arc<dyn PhysicalExpr>, f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> bool) -> bool {
    let mut any = false;
    let _ = values_seen(e, &mut |e| {
        any = f(e);
        Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    });
    any
}

/// Whether `f` holds for the physical plan `plan` or any plan under it: the one read-only walk the physical looks share.
pub(crate) fn any_exec(plan: &Arc<dyn ExecutionPlan>, f: &mut dyn FnMut(&Arc<dyn ExecutionPlan>) -> bool) -> bool {
    f(plan) || plan.children().into_iter().any(|c| any_exec(c, f))
}

/// A plan node once its expressions changed, with the schema they now give. DataFusion keeps a VALUES node's schema as
/// it was (`recompute_schema` says it isn't clear why), so a VALUES is typed again as DataFusion types one
/// (`LogicalPlanBuilder::values`: the widest type of each column, the rows cast to it), under the names it had.
pub(crate) fn settled(plan: LogicalPlan) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Values(old) => {
            let typed = match LogicalPlanBuilder::values(old.values)?.build()? {
                LogicalPlan::Values(typed) => typed,
                _ => unreachable!("LogicalPlanBuilder::values makes a VALUES list"),
            };
            let fields: Vec<Field> = typed.schema.fields().iter().zip(old.schema.fields().iter()).map(|(t, o)| t.as_ref().clone().with_name(o.name())).collect(); // (its marks too: an INET's)
            let schema = DFSchema::from_unqualified_fields(fields.into(), old.schema.metadata().clone())?;
            Ok(LogicalPlan::Values(Values { schema: Arc::new(schema), values: typed.values }))
        }
        // (one it keeps as it was too)
        LogicalPlan::Union(u) => Ok(LogicalPlan::Union(datafusion::logical_expr::Union::try_new_with_loose_types(u.inputs)?)),
        plan => plan.recompute_schema(),
    }
}

/// `whole` for every literal of an expression, and `places` for every `round`, as `WholeLiterals` gives a plan's. For an expression
/// that plans with no analyzer of its own (a DEFAULT or a CHECK, a Python table function's arguments,
/// a literal read by `literals.rs`), so `1e15` is the same number there as in a planned query.
pub(crate) fn whole_literals(e: Expr) -> Result<Expr> {
    expr_up(e, &mut |mut e| {
        if let Some(n) = places(&e) {
            if let Expr::ScalarFunction(f) = &mut e {
                f.args[1] = Expr::Literal(n, None);
            }
            return Ok(Transformed::yes(e));
        }
        Ok(match e {
            Expr::Literal(v, m) => match whole(&v) {
                Some(w) => Transformed::yes(Expr::Literal(w, m)),
                None => Transformed::no(Expr::Literal(v, m)),
            },
            e => Transformed::no(e),
        })
    })
    .and_then(|t| whole_casts(t.data))
    .data()
}

/// The whole number a decimal literal with a negative scale stands for, at scale 0 (a NULL of that
/// type too). `None` for any other literal, and for a float's text that won't parse: those stay as
/// they were.
pub(crate) fn whole(v: &ScalarValue) -> Option<ScalarValue> {
    let (digits, k) = match v {
        ScalarValue::Decimal128(_, p, s) | ScalarValue::Decimal256(_, p, s) if *s < 0 => (u32::from(*p), u32::from(s.unsigned_abs())),
        _ => return None,
    };
    let precision = digits + k;
    let big = match v {
        ScalarValue::Decimal128(x, _, _) => x.map(i256::from_i128),
        ScalarValue::Decimal256(x, _, _) => *x,
        _ => return None,
    };
    if precision > 76 {
        // (no decimal holds it: the float its text is, which the parser rounds correctly)
        let f = match big {
            Some(x) => Some(format!("{x}e{k}").parse::<f64>().ok()?),
            None => None,
        };
        return Some(ScalarValue::Float64(f));
    }
    let scaled = big.and_then(|x| x.checked_mul(i256::from_i128(10).checked_pow(k)?));
    Some(if precision <= 38 {
        ScalarValue::Decimal128(scaled.and_then(|x| x.to_i128()), precision as u8, 0)
    } else {
        ScalarValue::Decimal256(scaled, precision as u8, 0)
    })
}

/// A DECIMAL literal added to or subtracted from a DECIMAL column takes the column's scale here, once,
/// not at every row. Arrow's decimal arithmetic rescales both sides to the larger scale for each row
/// (two checked i128 multiplies) when the scales differ, and only adds or subtracts when they match.
/// In TPC-H q1, `1 - l_discount` (a DECIMAL(15, 2) column) was a third of the query's time on the page,
/// where i128 multiplies are software; written as `1.00 - l_discount`, q1 went from 941 to 665 ms with
/// the same answers. The column's type and every answer stay as they were: a result that would have
/// another type is left as it was.
#[derive(Debug)]
struct ScaledLiterals;

impl OptimizerRule for ScaledLiterals {
    fn name(&self) -> &str {
        "pondra_scaled_literals"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        rewrite_typed(plan, scalable, at_scale)
    }
}

/// A map's key read inside a struct, `s['m']['k']`, stays two reads: the struct's field, then the map's key. DataFusion's
/// simplifier makes them one `get_field(s, 'm', 'k')`, which its Parquet reader takes for a field `k` of a struct `m` (it
/// asks only whether `s` itself is a map) and looks for a column the file hasn't: `SELECT s['m']['k']` of a Parquet file
/// failed, and a top-N of a wide table, whose filter the scan had taken for its own (`WideTopN`), gave rows the filter
/// refuses.
#[derive(Debug)]
struct MapKeys;

impl OptimizerRule for MapKeys {
    fn name(&self) -> &str {
        "pondra_map_keys"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        rewrite_typed(plan, |e| path_read(e).is_some(), map_keys_apart)
    }
}

/// `e` where it reads a path of two names or more (`get_field(s, 'a', 'b')`).
fn path_read(e: &Expr) -> Option<&datafusion::logical_expr::expr::ScalarFunction> {
    match e { Expr::ScalarFunction(f) if f.args.len() > 2 && f.func.name() == "get_field" => Some(f), _ => None }
}

/// `e`, a path read, as `MapKeys` writes it: each map inside a struct on the path read by itself, then its key. None where
/// the path meets none.
fn map_keys_apart(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let f = path_read(e)?;
    let read = |args: Vec<Expr>| f.func.call(args);
    let (at, map) = (2..f.args.len()).rev().find_map(|at| {
        let map = read(f.args[..at].to_vec());
        matches!(map.get_type(schema), Ok(DataType::Map(..))).then_some((at, map))
    })?;
    let map = map_keys_apart(&map, schema).unwrap_or(map);
    Some(read(std::iter::once(map).chain(f.args[at..].iter().cloned()).collect()))
}

/// One pass of a rule that rewrites expressions by their types (`ScaledLiterals`, `MapKeys`, `multiply::Products`):
/// where `looks` finds an expression the rule may change, `rewrite` gives its new form, given the schema
/// its columns have (the plan's inputs', or a scan's own table's for its filters: the copy a pushed
/// filter leaves in a scan is rewritten too). An expression keeps its name (`named_exprs`). The plan's schema
/// is worked out again when something changed, since a node above reads the types its columns have now.
pub(crate) fn rewrite_typed(plan: LogicalPlan, looks: fn(&Expr) -> bool, rewrite: fn(&Expr, &DFSchema) -> Option<Expr>) -> Result<Transformed<LogicalPlan>> {
    let has = any_expr(&plan, &mut |e| looks(e));
    if !has {
        return Ok(Transformed::no(plan)); // (nearly every step: nothing it looks for in it)
    }
    let schema = match &plan {
        LogicalPlan::TableScan(ts) => DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?, // (its filters name its own columns)
        _ => datafusion::logical_expr::utils::merge_schema(&plan.inputs()), // (each column's type, from the inputs)
    };
    let t = named_exprs(plan, &mut |e| {
        expr_up(e, &mut |e| match rewrite(&e, &schema) {
            Some(new) => Ok(Transformed::yes(new)),
            None => Ok(Transformed::no(e)),
        })
    })?;
    if t.transformed { t.map_data(|p| p.recompute_schema()) } else { Ok(t) }
}

/// `p` with its schema taken again from its expressions and inputs (`LogicalPlan::recompute_schema`; a UNION's and a
/// VALUES' too, which that keeps as they were): a column that may now be NULL says so, and one of a VALUES a rule gave another
/// type (`'x' || b` is bytes, not text) has it in every row.
pub(crate) fn reschema(p: LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::logical_expr::{ExprSchemable, Union, Values};
    Ok(match p {
        LogicalPlan::Union(u) => LogicalPlan::Union(Union::try_new_with_loose_types(u.inputs)?), // (before type coercion its inputs' types may differ)
        LogicalPlan::Values(Values { schema, mut values }) => {
            let empty = datafusion::common::DFSchema::empty();
            let mut fields = Vec::with_capacity(schema.fields().len());
            for (i, (q, f)) in schema.iter().enumerate() {
                let nullable = f.is_nullable() || values.iter().any(|row| row.get(i).is_none_or(|e| e.nullable(&empty).unwrap_or(true)));
                let is = |e: &Expr, t: &DataType| e.get_type(&empty).is_ok_and(|u| u == *t);
                let other = values.iter().filter_map(|row| row.get(i)?.get_type(&empty).ok()).find(|t| t != f.data_type() && !t.is_null());
                let mut f = f.as_ref().clone().with_nullable(nullable);
                if let Some(t) = other {
                    for e in values.iter_mut().filter_map(|row| row.get_mut(i)).filter(|e| !is(e, &t)) {
                        *e = std::mem::take(e).cast_to(&t, &empty)?;
                    }
                    f = f.with_data_type(t);
                }
                fields.push((q.cloned(), Arc::new(f)));
            }
            let schema = datafusion::common::DFSchema::new_with_metadata(fields, schema.metadata().clone())?;
            LogicalPlan::Values(Values { schema: Arc::new(schema), values })
        }
        p => p.recompute_schema()?,
    })
}

/// A sum or difference with a DECIMAL literal on one side: the only expressions `ScaledLiterals` looks at.
fn scalable(e: &Expr) -> bool {
    let Expr::BinaryExpr(b) = e else { return false };
    matches!(b.op, Operator::Plus | Operator::Minus) && is_decimal_literal(&b.left) != is_decimal_literal(&b.right)
}

fn is_decimal_literal(e: &Expr) -> bool {
    matches!(e, Expr::Literal(ScalarValue::Decimal128(..), _))
}

/// `e` with its DECIMAL literal written at the other side's scale: when the literal's scale is below
/// the column's and the result still fits 38 digits. `None` for anything else, and for a result whose
/// type would change.
fn at_scale(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::BinaryExpr(b) = e else { return None };
    if !matches!(b.op, Operator::Plus | Operator::Minus) {
        return None;
    }
    let (literal, other, literal_left) = if is_decimal_literal(&b.left) {
        (&b.left, &b.right, true)
    } else if is_decimal_literal(&b.right) {
        (&b.right, &b.left, false)
    } else {
        return None;
    };
    if is_decimal_literal(other) {
        return None; // (two literals: the simplifier folds them)
    }
    let Expr::Literal(ScalarValue::Decimal128(v, p, s), meta) = literal.as_ref() else { return None };
    let DataType::Decimal128(_, s2) = other.get_type(schema).ok()? else { return None };
    // (the places the literal gains: its value times 10^gain, at the column's scale, and still 38 digits at most)
    let gain = i32::from(s2) - i32::from(*s);
    let precision = i32::from(*p) + gain;
    if gain <= 0 || precision > 38 {
        return None;
    }
    let factor = 10i128.checked_pow(gain as u32)?;
    let v = match v {
        Some(v) => Some(v.checked_mul(factor)?),
        None => None,
    };
    let scaled = Box::new(Expr::Literal(ScalarValue::Decimal128(v, precision as u8, s2), meta.clone()));
    let (left, right) = if literal_left { (scaled, other.clone()) } else { (other.clone(), scaled) };
    let new = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(left, b.op, right));
    // (checked, not assumed: a result of another type is left as it was)
    (new.get_type(schema).ok()? == e.get_type(schema).ok()?).then_some(new)
}

/// A DOUBLE (or REAL) that meets a DECIMAL makes both DOUBLEs, as Postgres and DuckDB do: `price >
/// 9.99` compares doubles. DataFusion made both a DECIMAL(30, 15) instead, which cast every row of
/// the column (TPC-H q6 compares a DOUBLE with three decimals) and failed on any value of 10^15 or
/// more ("too large to store in a Decimal128 of precision 30"). Done before DataFusion's type
/// coercion, which then finds both sides alike: comparisons and arithmetic, BETWEEN, IN lists and
/// subqueries, and a join's keys as doubles. Where the values become one column or one list, its type is the widest
/// float among them, so a REAL stays a REAL, as in both (`as_floats`): CASE's branches, COALESCE and
/// its kind, a UNION's columns, a VALUES list's columns, a list's items (`[x, 1.5]`, `make_array`,
/// `MAP {…}`'s values) and `list_concat`'s lists. (An INSERT's VALUES take their columns' types:
/// `write::rows`.)
///
/// So does a TIMESTAMP that meets a DATE or a text, in all of these: both are TIMESTAMPs of its own unit (`united::moment`), where
/// DataFusion made both nanoseconds and refused `valid_to > day` and `valid_to = '9999-12-31'`, an open version's end.
#[derive(Debug)]
struct WiderWins;

impl Looks for WiderWins {
    fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
        may_win_step(step)
    }

    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        may_win_at(e)
    }

    // (its look finds any function or aggregate, whose type it can't tell, so it often runs and changes nothing)
    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        // (a step whose columns changed type is under others: each looked at after it is typed again first, or `f = 1.5` two
        // steps over a VALUES whose `f` became a DOUBLE still compared two decimals)
        let mut retyped = false;
        plans_told(plan, &mut |plan| {
            let plan = if retyped && !plan.inputs().is_empty() { Transformed::yes(settled(plan)?) } else { Transformed::no(plan) };
            if !wants(self, &plan.data, config) {
                return Ok(plan); // (most steps of most queries: no float or timestamp can meet anything there)
            }
            let plan = plan.transform_data(|plan| step_widest(plan, won))?;
            retyped |= plan.transformed;
            Ok(plan)
        })
    }
}

impl AnalyzerRule for WiderWins {
    fn name(&self) -> &str {
        "pondra_wider_wins"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        self.analyze_told(plan, config).data()
    }
}

/// How the values of one column unite, by their types: `united::won`, or `united::mixed` for all that mix.
type Unites = fn(&[DataType]) -> Option<DataType>;

/// A step with what meets in it of one type, and its UNION's columns and its CASEs' values as `one` unites them.
fn step_widest(plan: LogicalPlan, one: Unites) -> Result<Transformed<LogicalPlan>> {
    let plan = match plan {
        LogicalPlan::Union(u) => union_widest(u, one),
        LogicalPlan::Join(j) => join_widest(j),
        LogicalPlan::Values(v) => values_widest(v),
        plan => Ok(Transformed::no(plan)),
    }?;
    plan.transform_data(|plan| {
        let mut schema = datafusion::logical_expr::utils::merge_schema(&plan.inputs());
        if let LogicalPlan::TableScan(ts) = &plan {
            schema.merge(&DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?);
        }
        let t = named_exprs(plan, &mut |e| expr_up(e, &mut |e| expr_widest(e, &schema, one)))?;
        if t.transformed { t.map_data(settled) } else { Ok(t) } // (a node above reads the types its columns have now)
    })
}

/// `step_widest`, where a column's values may be of any types (`mixed::Mixed`).
pub(crate) fn unmixed(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> { step_widest(plan, pondra_base::united::mixed) }

/// Whether a float or a timestamp may be among a step's expressions or its UNION's columns: a column of its inputs
/// (or of the table a scan's filters read) is one or holds one (`wins`), or an expression is a literal of one,
/// a cast to one, or something whose type comes from elsewhere (a function's or an aggregate's
/// answer, a subquery's, a parameter, an outer query's column, an unnested list). Nothing else
/// makes one, so a step with none is left as it is without working out its types: working them
/// out for every step cost join-heavy queries 3–7% more planning (TPC-H q8 2.9 ms).
fn may_win_step(plan: &LogicalPlan) -> bool {
    let scanned = match plan {
        LogicalPlan::TableScan(ts) => !ts.filters.is_empty() && ts.source.schema().fields().iter().any(|f| wins(f.data_type())),
        _ => false,
    };
    scanned || plan.inputs().into_iter().any(|p| p.schema().fields().iter().any(|f| wins(f.data_type())))
}

/// Whether an expression may be a float or a timestamp, or hold one's answer: the expression part of `WiderWins`'s look.
fn may_win_at(e: &Expr) -> bool {
    match e {
        Expr::Literal(v, _) => wins(&v.data_type()),
        Expr::Cast(c) => wins(c.field.data_type()),
        Expr::TryCast(c) => wins(c.field.data_type()),
        Expr::ScalarVariable(f, _) => wins(f.data_type()),
        Expr::InSubquery(InSubquery { subquery, .. }) | Expr::SetComparison(SetComparison { subquery, .. }) => answered(subquery).is_some_and(wins),
        Expr::ScalarFunction(_) | Expr::AggregateFunction(_) | Expr::WindowFunction(_) | Expr::ScalarSubquery(_) | Expr::Placeholder(_) | Expr::OuterReferenceColumn(..) | Expr::Unnest(_) => true,
        _ => false,
    }
}

/// The type of the column a subquery's comparison reads.
fn answered(s: &Subquery) -> Option<&DataType> { s.subquery.schema().fields().first().map(|f| f.data_type()) }

/// `e` with its operands of one type where a float meets a decimal among them, or a timestamp a date.
fn expr_widest(mut e: Expr, schema: &DFSchema, one: Unites) -> Result<Transformed<Expr>> {
    use Operator::*;
    let changed = match &mut e {
        Expr::BinaryExpr(b) if b.op.is_numerical_operators() || matches!(b.op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom) => {
            as_beside(vec![&mut *b.left, &mut *b.right], schema)
        }
        Expr::Between(b) => as_beside(vec![&mut *b.expr, &mut *b.low, &mut *b.high], schema),
        Expr::InList(i) => as_beside(std::iter::once(&mut *i.expr).chain(i.list.iter_mut()).collect(), schema),
        Expr::Case(c) => {
            let results = c.when_then_expr.iter_mut().map(|(_, t)| &mut **t).chain(c.else_expr.as_deref_mut());
            let mut changed = as_one(results.collect(), schema, one);
            if let Some(base) = c.expr.as_deref_mut() {
                changed |= as_beside(std::iter::once(base).chain(c.when_then_expr.iter_mut().map(|(w, _)| &mut **w)).collect(), schema);
            }
            changed
        }
        Expr::ScalarFunction(f) if matches!(f.name(), "greatest" | "least") => as_beside(f.args.iter_mut().collect(), schema),
        Expr::ScalarFunction(f) if matches!(f.name(), "coalesce" | "nullif" | "nvl" | "ifnull" | "make_array" | "array_concat") => as_one(f.args.iter_mut().collect(), schema, won),
        Expr::InSubquery(InSubquery { expr, subquery, .. }) | Expr::SetComparison(SetComparison { expr, subquery, .. }) => {
            let types = [expr.get_type(schema)?, answered(subquery).cloned().unwrap_or(DataType::Null)];
            let [mine, theirs] = types.each_ref().map(beside(&types));
            if let Some(to) = &mine {
                **expr = std::mem::take(&mut **expr).cast_to(to, schema)?;
            }
            if let Some(to) = &theirs {
                *subquery = cast_subquery(subquery.clone(), to)?;
            }
            mine.is_some() || theirs.is_some()
        }
        _ => false,
    };
    Ok(if changed { Transformed::yes(e) } else { Transformed::no(e) })
}

/// Each of `es` cast to what it is beside the others (`united::beside`), whether any changed: a comparison's sides,
/// arithmetic's, greatest's and least's. Lists, structs and maps meet as one type: `[x] = [0.5]`.
fn as_beside(es: Vec<&mut Expr>, schema: &DFSchema) -> bool {
    let types: Vec<Option<DataType>> = es.iter().map(|e| (**e).get_type(schema).ok()).collect();
    let known: Vec<DataType> = types.iter().flatten().cloned().collect();
    cast_each(es, &types, beside(&known), schema)
}

/// Values that become one column or one list: each cast to the type they unite as, where `one` has one (a float or a
/// TIMESTAMP won there: `united::won`), at any depth of a list, a struct or a map: `[CAST(0.1 AS DOUBLE), 1.5]` is a list of DOUBLEs and
/// `coalesce(CAST(0.1 AS REAL), 1.5)` a REAL, as in Postgres and DuckDB. Whether any changed.
fn as_one(es: Vec<&mut Expr>, schema: &DFSchema, one: Unites) -> bool {
    let types: Vec<Option<DataType>> = es.iter().map(|e| (**e).get_type(schema).ok()).collect();
    let Some(one) = types.iter().cloned().collect::<Option<Vec<_>>>().and_then(|types| one(&types)) else { return false };
    cast_each(es, &types, |t| (*t != one && !t.is_null()).then(|| one.clone()), schema)
}

/// Each of `es`, of `types`, cast as `to` says for its type, whether any changed. None is where one can't be: type coercion
/// says so.
fn cast_each(es: Vec<&mut Expr>, types: &[Option<DataType>], to: impl Fn(&DataType) -> Option<DataType>, schema: &DFSchema) -> bool {
    let wanted: Vec<Option<DataType>> = types.iter().map(|t| t.as_ref().and_then(&to)).collect();
    if wanted.iter().all(Option::is_none) {
        return false;
    }
    let casts = es.iter().zip(wanted).map(|(e, to)| to.map(|to| (**e).clone().cast_to(&to, schema)).transpose()).collect::<Result<Vec<_>>>();
    let Ok(casts) = casts else { return false };
    for (e, c) in es.into_iter().zip(casts) {
        if let Some(c) = c {
            *e = c;
        }
    }
    true
}

/// A VALUES list whose column has a float in one row and a DECIMAL in another, or a TIMESTAMP and a DATE: the column is of
/// the one that wins (`widest`), as in Postgres and DuckDB. DataFusion cast each row to its own type; a row is read through that cast.
fn values_widest(v: Values) -> Result<Transformed<LogicalPlan>> {
    let width = v.schema.fields().len();
    let empty = DFSchema::empty();
    let column = |j: usize| v.schema.field(j).data_type().clone();
    // (a value's name is nobody's: a rule before this one kept `1e14`'s)
    let bare = |e: &Expr, t: &DataType| -> Option<DataType> {
        let e = match e {
            Expr::Alias(a) => a.expr.as_ref(),
            e => e,
        };
        let e = match e {
            Expr::Cast(c) if c.field.data_type() == t => c.expr.as_ref(),
            Expr::Literal(v, _) if v.is_null() => return Some(DataType::Null), // (the builder gave it the column's type)
            e => e,
        };
        e.get_type(&empty).ok()
    };
    let wanted: Vec<Option<DataType>> = (0..width).map(|j| {
        let t = column(j);
        let types = v.values.iter().map(|row| bare(&row[j], &t)).collect::<Option<Vec<_>>>()?;
        // (a cast to the column's type is the builder's only where the types under the casts unite as the column, as the
        // builder unites them; else one is the query's own, `CAST(1e27 AS DECIMAL(38, 10))`, and its row the DECIMAL it is)
        let mut known = types.iter().filter(|t| !t.is_null()).cloned();
        let first = known.next()?;
        known.try_fold(first, |u, k| datafusion::logical_expr::type_coercion::binary::type_union_resolution(&[u, k])).filter(|u| *u == t)?;
        let w = widest(&t, &types.iter().collect::<Vec<_>>());
        (w != t).then_some(w)
    }).collect();
    if wanted.iter().all(Option::is_none) {
        return Ok(Transformed::no(LogicalPlan::Values(v)));
    }
    let values = v.values.into_iter().map(|row| row.into_iter().enumerate().map(|(j, e)| match &wanted[j] {
        Some(w) => {
            let t = v.schema.field(j).data_type();
            let e = match e.unalias() {
                Expr::Cast(c) if c.field.data_type() == t => *c.expr,
                e => e,
            };
            e.cast_to(w, &empty)
        }
        None => Ok(e),
    }).collect::<Result<Vec<_>>>()).collect::<Result<Vec<_>>>()?;
    Ok(Transformed::yes(settled(LogicalPlan::Values(Values { schema: v.schema.clone(), values }))?))
}

/// A join's keys of one type where a float meets a decimal, or a timestamp a date.
fn join_widest(mut j: Join) -> Result<Transformed<LogicalPlan>> {
    let (left, right) = (j.left.schema().clone(), j.right.schema().clone());
    let mut changed = false;
    for (l, r) in j.on.iter_mut() {
        let types = [l.get_type(&left)?, r.get_type(&right)?];
        let to = beside(&types);
        for (key, t, schema) in [(l, &types[0], &left), (r, &types[1], &right)] {
            if let Some(to) = to(t) {
                *key = std::mem::take(key).cast_to(&to, schema)?;
                changed = true;
            }
        }
    }
    Ok(Transformed::new_transformed(LogicalPlan::Join(j), changed))
}

/// A UNION's columns of the type that wins where one input has a float and another a decimal there (a REAL stays a REAL,
/// as in both), or a timestamp and a date: the inputs whose column is another type read it as that one.
fn union_widest(u: datafusion::logical_expr::Union, one: Unites) -> Result<Transformed<LogicalPlan>> {
    let wanted: Vec<Option<DataType>> = (0..u.schema.fields().len())
        .map(|i| one(&u.inputs.iter().map(|p| p.schema().field(i).data_type().clone()).collect::<Vec<_>>()))
        .collect();
    if wanted.iter().all(Option::is_none) {
        return Ok(Transformed::no(LogicalPlan::Union(u)));
    }
    let other = |i: usize, f: &Field| wanted[i].as_ref().is_some_and(|w| w != f.data_type());
    Ok(Transformed::yes(branches_mapped(u, &other, &mut |i, c, schema| c.cast_to(wanted[i].as_ref().expect("a type it isn't of"), schema))?))
}

/// `u` with the columns of its branches that `picks`, by their places and as each branch has them, written as `f` gives them (the
/// place, the column, the branch's schema), each under its name still.
pub(crate) fn branches_mapped(u: datafusion::logical_expr::Union, picks: &dyn Fn(usize, &Field) -> bool, f: &mut dyn FnMut(usize, Expr, &DFSchema) -> Result<Expr>) -> Result<LogicalPlan> {
    let inputs = u.inputs.into_iter().map(|p| {
        if !p.schema().fields().iter().enumerate().any(|(i, f)| picks(i, f)) {
            return Ok(p);
        }
        let columns = p.schema().iter().enumerate().map(|(i, (q, field))| {
            let c = Expr::Column(Column::new(q.cloned(), field.name()));
            Ok(if picks(i, field) { f(i, c, p.schema())?.alias_qualified(q.cloned(), field.name()) } else { c })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(LogicalPlan::Projection(Projection::try_new(columns, p)?)))
    }).collect::<Result<Vec<_>>>()?;
    Ok(LogicalPlan::Union(datafusion::logical_expr::Union::try_new_with_loose_types(inputs)?))
}

/// `to_timestamp(…)` answers a `TIMESTAMPTZ`, as Postgres's and DuckDB's does: what it is given is an instant, so
/// `to_timestamp(n) AT TIME ZONE 'America/New_York'` is New York's clock, and it counts microseconds, so the year 3000 is one it has
/// (DataFusion's counts nanoseconds, which end in 2262). DataFusion's own `to_timestamp_seconds`, `_millis`,
/// `_micros` and `_nanos`, and `from_unixtime`, answer a `TIMESTAMP` without a zone (UTC's time of day for text that names
/// a zone; ADR-032), though the session's zone is UTC so that `TIMESTAMPTZ` columns are UTC's (`config`). DataFusion reads
/// that zone into these functions when they are made; here they are made without it, every time the session's settings
/// change. (With it, they also answered a column of text without the zone their type said, and the batch was refused: the
/// answer is cast to the type they say.)
///
/// In a session whose zone isn't UTC those answer a TIMESTAMPTZ too: a TIMESTAMP is that session's clock (`zones::InZone`),
/// so `to_timestamp_seconds(0)` on UTC's, put in a TIMESTAMPTZ column, would be another instant.
pub fn register_zoned(ctx: &datafusion::prelude::SessionContext) {
    use datafusion::execution::FunctionRegistry;
    let config = ctx.copied_config();
    let (naive, zone) = (naive(config.options()), crate::zones::elsewhere(config.options()));
    for name in ["to_timestamp", "to_timestamp_seconds", "to_timestamp_millis", "to_timestamp_micros", "to_timestamp_nanos", "from_unixtime"] {
        if let Ok(inner) = ctx.udf(name) {
            let inner = inner.inner().with_updated_config(&naive).map(Arc::new).unwrap_or(inner);
            ctx.register_udf(datafusion::logical_expr::ScalarUDF::new_from_impl(Zoned { inner, zone: zone.clone() }));
        }
    }
}

/// The session's settings without its zone.
fn naive(config: &ConfigOptions) -> ConfigOptions {
    let mut c = config.clone();
    c.execution.time_zone = None;
    c
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Zoned {
    /// DataFusion's function, made with no zone: it answers on UTC's clock.
    inner: Arc<datafusion::logical_expr::ScalarUDF>,
    /// The session's zone where it isn't UTC.
    zone: Option<String>,
}

impl Zoned {
    /// Whether it is `to_timestamp` itself, Postgres's function: its siblings are DataFusion's own.
    fn is_postgres(&self) -> bool { self.inner.name() == "to_timestamp" }

    /// The type said where the function's own is `t`.
    fn said(&self, t: DataType) -> DataType {
        match t {
            DataType::Timestamp(_, None) if self.is_postgres() => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            DataType::Timestamp(unit, None) if self.zone.is_some() => DataType::Timestamp(unit, Some("+00:00".into())),
            t => t, // (`from_unixtime(n, zone)` names its own)
        }
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for Zoned {
    fn name(&self) -> &str { self.inner.name() }
    fn aliases(&self) -> &[String] { self.inner.aliases() }
    fn signature(&self) -> &datafusion::logical_expr::Signature { self.inner.signature() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> { self.inner.coerce_types(types) }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { Ok(self.said(self.inner.return_type(types)?)) }
    fn return_field_from_args(&self, args: datafusion::logical_expr::ReturnFieldArgs) -> Result<datafusion::arrow::datatypes::FieldRef> {
        let field = self.inner.return_field_from_args(args)?;
        let said = self.said(field.data_type().clone());
        Ok(if said == *field.data_type() { field } else { Arc::new(field.as_ref().clone().with_data_type(said)) })
    }
    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> { self.inner.output_ordering(inputs) }
    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> { self.inner.preserves_lex_ordering(inputs) }
    fn strictly_order_preserving(&self, inputs: &[ExprProperties]) -> Result<bool> { self.inner.strictly_order_preserving(inputs) }
    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> { self.inner.documentation() }
    fn with_updated_config(&self, config: &ConfigOptions) -> Option<datafusion::logical_expr::ScalarUDF> {
        let inner = self.inner.inner().with_updated_config(&naive(config)).map_or_else(|| self.inner.clone(), Arc::new);
        Some(datafusion::logical_expr::ScalarUDF::new_from_impl(Zoned { inner, zone: crate::zones::elsewhere(config) }))
    }
    fn invoke_with_args(&self, mut args: datafusion::logical_expr::ScalarFunctionArgs) -> Result<datafusion::logical_expr::ColumnarValue> {
        let want = args.return_field.data_type().clone();
        if let (true, [value]) = (self.is_postgres(), &args.args[..]) {
            // (a text, a TIMESTAMP and a DATE as a cast in this session reads them, in any year. A number is `Templated`'s)
            let out = crate::zones::value_in(value, self.zone.as_deref().unwrap_or("UTC"), &want)?;
            return if out.data_type() == want { Ok(out) } else { out.cast_to(&want, None) };
        }
        if let DataType::Timestamp(unit, Some(z)) = &want {
            if z.as_ref() == "+00:00" {
                let unit = if self.is_postgres() { TimeUnit::Nanosecond } else { *unit };
                args.return_field = Arc::new(args.return_field.as_ref().clone().with_data_type(DataType::Timestamp(unit, None))); // (as the function made with no zone says it)
            }
        }
        let out = match &self.zone {
            None => self.inner.invoke_with_args(args)?,
            Some(zone) => {
                // (a text with no zone, and a TIMESTAMP, are the session's clock: the text's instant before it is read, or what
                // a format of its own with no zone read)
                let text = args.args.first().is_some_and(|x| matches!(x.data_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View));
                let formats = args.args.get(1..).unwrap_or_default();
                let formatted = text && !formats.is_empty();
                let clock = formatted && !formats.iter().any(|f| matches!(f, datafusion::logical_expr::ColumnarValue::Scalar(f) if f.try_as_str().flatten().is_some_and(crate::zones::names_zone)));
                if let Some(x) = args.args.first_mut().filter(|_| !formatted) {
                    *x = crate::zones::value_in(x, zone, &want)?;
                }
                let out = self.inner.invoke_with_args(args)?;
                if clock { crate::zones::value_in(&out, zone, &want)? } else { out }
            }
        };
        match (out, &want) {
            // (UTC's clock is the instant: the same numbers, by the type that says so. Arrow's cast asks the zone of each value)
            (datafusion::logical_expr::ColumnarValue::Array(a), DataType::Timestamp(unit, Some(z))) if z.as_ref() == "+00:00" && *a.data_type() == DataType::Timestamp(*unit, None) => {
                Ok(datafusion::logical_expr::ColumnarValue::Array(datafusion::arrow::array::make_array(a.to_data().into_builder().data_type(want).build()?)))
            }
            (out, want) if out.data_type() == *want => Ok(out),
            // (a format of chrono's, read as nanoseconds on UTC's clock)
            (out, want) if self.is_postgres() => crate::zones::value_in(&out, "UTC", want),
            (out, want) => out.cast_to(want, None),
        }
    }
}

/// DataFusion runs async functions — Python functions (`pyfn.rs`), Flight ones (`udf.rs`) — in
/// projections, filters and aggregates' arguments. One in a GROUP BY, an ORDER BY or a window
/// function (or a COUNT(DISTINCT …), which becomes a GROUP BY) is computed here by a projection
/// below it, once a row, and the node above reads its column.
#[derive(Debug)]
struct AsyncBelow;

impl OptimizerRule for AsyncBelow {
    fn name(&self) -> &str {
        "async_below"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Aggregate(a) if a.group_expr.iter().any(is_async) && !a.group_expr.iter().any(|g| matches!(g, Expr::GroupingSet(_))) => {
                let names: Vec<String> = a.group_expr.iter().map(|e| e.schema_name().to_string()).collect();
                let (input, groups) = lift(a.input, a.group_expr)?;
                let groups = groups.into_iter().zip(names).map(|(g, n)| if g.schema_name().to_string() == n { g } else { g.alias(n) }).collect();
                Ok(Transformed::yes(LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(input), groups, a.aggr_expr)?)))
            }
            LogicalPlan::Sort(s) if s.expr.iter().any(|e| is_async(&e.expr)) => {
                let columns: Vec<Expr> = s.input.schema().columns().into_iter().map(Expr::Column).collect();
                let (input, exprs) = lift(s.input, s.expr.iter().map(|e| e.expr.clone()).collect())?;
                let expr = s.expr.into_iter().zip(exprs).map(|(e, x)| e.with_expr(x)).collect();
                let sorted = LogicalPlan::Sort(datafusion::logical_expr::Sort { expr, input: Arc::new(input), fetch: s.fetch });
                Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(columns, Arc::new(sorted))?))) // (without the columns it sorted by)
            }
            LogicalPlan::Window(w) if w.window_expr.iter().any(is_async) => {
                let columns: Vec<Expr> = w.input.schema().columns().into_iter().map(Expr::Column).collect();
                let names: Vec<String> = w.window_expr.iter().map(|e| e.schema_name().to_string()).collect();
                let (input, exprs) = lift(w.input, w.window_expr)?;
                let exprs = exprs.into_iter().zip(&names).map(|(e, n)| if e.schema_name().to_string() == *n { e } else { e.alias(n) }).collect();
                let window = LogicalPlan::Window(datafusion::logical_expr::Window::try_new(exprs, Arc::new(input))?);
                let out = columns.into_iter().chain(names.iter().map(|n| Expr::Column(Column::from_name(n)))).collect::<Vec<_>>();
                Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(out, Arc::new(window))?)))
            }
            // An async call in another's arguments (`caption(file_read(path))`): the inner one first,
            // below, as a column (DataFusion computes an async call's arguments as they are).
            LogicalPlan::Projection(p) if p.expr.iter().any(nested) => {
                let names: Vec<String> = p.expr.iter().map(|e| e.schema_name().to_string()).collect();
                let (input, exprs) = unnest(p.input, p.expr)?;
                let exprs = exprs.into_iter().zip(names).map(|(e, n)| if e.schema_name().to_string() == n { e } else { e.alias(n) }).collect();
                Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(input))?)))
            }
            LogicalPlan::Filter(f) if nested(&f.predicate) => {
                let columns: Vec<Expr> = f.input.schema().columns().into_iter().map(Expr::Column).collect();
                let (input, mut predicate) = unnest(f.input, vec![f.predicate])?;
                let filtered = LogicalPlan::Filter(Filter::try_new(predicate.remove(0), Arc::new(input))?);
                Ok(Transformed::yes(LogicalPlan::Projection(Projection::try_new(columns, Arc::new(filtered))?))) // (without the computed columns)
            }
            // `VALUES ('x', file_read('a.png'))` (an INSERT's): each row a projection of one row,
            // which runs async calls, and the rows put together.
            LogicalPlan::Values(v) if v.values.iter().flatten().any(is_async) => {
                let fields = v.schema.fields().clone();
                let mut rows = v.values.into_iter().map(|row| {
                    let exprs = row.into_iter().zip(fields.iter()).map(|(e, f)| datafusion::prelude::cast(e, f.data_type().clone()).alias(f.name()));
                    LogicalPlanBuilder::empty(true).project(exprs)?.build()
                });
                let mut all = LogicalPlanBuilder::from(rows.next().expect("a row")?);
                for r in rows {
                    all = all.union(r?)?;
                }
                Ok(Transformed::yes(all.build()?))
            }
            plan => Ok(Transformed::no(plan)),
        }
    }
}

/// Is there an async call with another async call in its arguments?
fn nested(e: &Expr) -> bool {
    any_in(e, &mut |e| matches!(e, Expr::ScalarFunction(f) if f.func.as_async().is_some() && f.args.iter().any(is_async)))
}

/// `input` with the async calls inside other async calls' arguments computed by a projection
/// over it (`__async_n{i}`, numbered across the plan), and `exprs` reading them instead; calls
/// nested deeper are unnested in that projection in turn.
fn unnest(input: Arc<LogicalPlan>, exprs: Vec<Expr>) -> Result<(LogicalPlan, Vec<Expr>)> {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let mut lifted: Vec<Expr> = vec![];
    let exprs = exprs.into_iter().map(|e| expr_down(e, &mut |e| {
        let Expr::ScalarFunction(f) = &e else { return Ok(Transformed::no(e)) };
        if f.func.as_async().is_none() || !f.args.iter().any(is_async) {
            return Ok(Transformed::no(e));
        }
        let args = f.args.iter().cloned().map(|a| expr_down(a, &mut |a| match &a {
            Expr::ScalarFunction(g) if g.func.as_async().is_some() => {
                let name = format!("__async_n{}", NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
                lifted.push(a.clone().alias(&name));
                Ok(Transformed::new(Expr::Column(Column::from_name(name)), true, TreeNodeRecursion::Jump))
            }
            _ => Ok(Transformed::no(a)),
        }).data()).collect::<Result<Vec<_>>>()?;
        let call = Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(f.func.clone(), args));
        Ok(Transformed::new(call, true, TreeNodeRecursion::Jump))
    }).data()).collect::<Result<Vec<_>>>()?;
    let mut columns: Vec<Expr> = input.schema().columns().into_iter().map(Expr::Column).collect();
    columns.extend(lifted);
    let below = Projection::try_new(columns, input)?;
    let below = match below.expr.iter().any(nested) {
        true => {
            let (deeper, inner) = unnest(below.input, below.expr)?; // (the lifted calls keep their names: aliases)
            Projection::try_new(inner, Arc::new(deeper))?
        }
        false => below,
    };
    Ok((LogicalPlan::Projection(below), exprs))
}

fn is_async(e: &Expr) -> bool {
    any_in(e, &mut |e| matches!(e, Expr::ScalarFunction(f) if f.func.as_async().is_some()))
}

/// `input` with each async call in `exprs` as a column of a projection over it (`__async_{i}`),
/// and `exprs` reading those columns instead.
fn lift(input: Arc<LogicalPlan>, exprs: Vec<Expr>) -> Result<(LogicalPlan, Vec<Expr>)> {
    let mut lifted: Vec<Expr> = vec![];
    let exprs = exprs.into_iter().map(|e| expr_down(e, &mut |e| {
        if !matches!(&e, Expr::ScalarFunction(f) if f.func.as_async().is_some()) {
            return Ok(Transformed::no(e));
        }
        let at = lifted.iter().position(|l| *l == e).unwrap_or_else(|| {
            lifted.push(e.clone());
            lifted.len() - 1
        });
        Ok(Transformed::new(Expr::Column(Column::from_name(format!("__async_{at}"))), true, TreeNodeRecursion::Jump))
    }).data()).collect::<Result<Vec<_>>>()?;
    let mut columns: Vec<Expr> = input.schema().columns().into_iter().map(Expr::Column).collect();
    columns.extend(lifted.into_iter().enumerate().map(|(i, e)| e.alias(format!("__async_{i}"))));
    Ok((LogicalPlan::Projection(Projection::try_new(columns, input)?), exprs))
}

/// A join with a grouped subquery (`l_quantity < (SELECT 0.2 * avg(l_quantity) FROM lineitem WHERE
/// l_partkey = p_partkey)`) keeps only the groups whose key the other side has. When that key comes
/// from a filtered table (the 200 parts of one brand and container), the subquery groups only
/// those keys' rows instead of all of them (TPC-H q17: 6 thousand lineitems, not 6 million).
#[derive(Debug)]
struct GroupOnlyJoined;

const KEYS: &str = "__pondra_keys";

impl OptimizerRule for GroupOnlyJoined {
    fn name(&self) -> &str {
        "group_only_joined"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else { return Ok(Transformed::no(plan)) };
        if join.join_type != JoinType::Inner {
            return Ok(Transformed::no(plan));
        }
        for (l, r) in &join.on {
            let (Expr::Column(l), Expr::Column(r)) = (l, r) else { continue };
            for (grouped, other, gk, ok) in [(&join.right, &join.left, r, l), (&join.left, &join.right, l, r)] {
                let Some(leaf) = filtered_leaf(other, ok) else { continue };
                let keys = LogicalPlanBuilder::from(leaf).project([Expr::Column(ok.clone())])?.alias(KEYS)?.build()?;
                let key = Column::new(Some(KEYS), &ok.name);
                if let Some(side) = only_keys(grouped, gk, &keys, &key, join.null_equality)? {
                    let (left, right) = if Arc::ptr_eq(grouped, &join.right) { (join.left.clone(), side) } else { (side, join.right.clone()) };
                    let j = Join::try_new(left, right, join.on.clone(), join.filter.clone(), join.join_type, join.join_constraint, join.null_equality, join.null_aware)?;
                    return Ok(Transformed::yes(LogicalPlan::Join(j)));
                }
            }
        }
        Ok(Transformed::no(plan))
    }
}

/// The filtered table (a Filter on a scan, under its own name or one the query gives it) that `col` comes from, through
/// inner joins. None for a filter that draws anew each time it runs (`random() < 0.5`), whose keys would be another draw's, nor for
/// one thought to keep over half of its table: its keys, read a second time, take longer than the groups they cut.
fn filtered_leaf(p: &Arc<LogicalPlan>, col: &Column) -> Option<LogicalPlan> {
    let mut leaf = p;
    while let LogicalPlan::SubqueryAlias(a) = leaf.as_ref() {
        leaf = &a.input;
    }
    let few = |f: &Filter| size(&f.input).zip(size(leaf)).is_none_or(|(all, kept)| kept.rows <= all.rows / 2);
    match (p.as_ref(), leaf.as_ref()) {
        (LogicalPlan::Join(j), _) if j.join_type == JoinType::Inner => [&j.left, &j.right].into_iter().find(|s| s.schema().has_column(col)).and_then(|s| filtered_leaf(s, col)),
        (_, LogicalPlan::Filter(f)) if !f.predicate.is_volatile() && matches!(f.input.as_ref(), LogicalPlan::TableScan(t) if !recursive(t)) && few(f) => Some(p.as_ref().clone()),
        _ => None,
    }
}

/// Is `t` a recursive query's read of its own rows, which it may have one of.
fn recursive(t: &datafusion::logical_expr::TableScan) -> bool {
    datafusion::datasource::source_as_provider(&t.source).is_ok_and(|p| p.is::<datafusion::catalog::cte_worktable::CteWorkTable>())
}

/// `p` (through aliases, projections and HAVING filters, down to a grouping by `col`) with the
/// grouping's input cut to the rows whose `col` is in `keys`: a NULL too, where the join above matches one with another (`nulls`:
/// `g.k IS NOT DISTINCT FROM t.k`), whose group is as wanted as the others.
fn only_keys(p: &Arc<LogicalPlan>, col: &Column, keys: &LogicalPlan, key: &Column, nulls: NullEquality) -> Result<Option<Arc<LogicalPlan>>> {
    let at = |schema: &DFSchema| schema.index_of_column(col).ok();
    let new = match p.as_ref() {
        LogicalPlan::SubqueryAlias(a) => {
            let Some(i) = at(&a.schema) else { return Ok(None) };
            let inner = Column::from(a.input.schema().qualified_field(i));
            let Some(input) = only_keys(&a.input, &inner, keys, key, nulls)? else { return Ok(None) };
            LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(input, a.alias.clone())?)
        }
        LogicalPlan::Projection(pr) => {
            let Some(Expr::Column(inner)) = at(&pr.schema).map(|i| pr.expr[i].clone().unalias()) else { return Ok(None) };
            let Some(input) = only_keys(&pr.input, &inner, keys, key, nulls)? else { return Ok(None) };
            LogicalPlan::Projection(Projection::try_new(pr.expr.clone(), input)?)
        }
        LogicalPlan::Filter(f) => {
            let Some(input) = only_keys(&f.input, col, keys, key, nulls)? else { return Ok(None) };
            LogicalPlan::Filter(Filter::try_new(f.predicate.clone(), input)?)
        }
        LogicalPlan::Aggregate(a) => {
            let Some(Expr::Column(inner)) = at(&a.schema).and_then(|i| a.group_expr.get(i)).map(|g| g.clone().unalias()) else { return Ok(None) };
            if any_own_step(&a.input, &mut |n| matches!(n, LogicalPlan::SubqueryAlias(s) if s.alias.table() == KEYS)) {
                return Ok(None); // done already
            }
            if size(keys).zip(size(&a.input)).is_some_and(|(keys, rows)| keys.rows > rows.rows) {
                return Ok(None); // (more keys to read than rows to group)
            }
            let on = vec![(Expr::Column(key.clone()), Expr::Column(inner))];
            let input = Join::try_new(Arc::new(keys.clone()), a.input.clone(), on, None, JoinType::RightSemi, JoinConstraint::On, nulls, false)?;
            LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(LogicalPlan::Join(input)), a.group_expr.clone(), a.aggr_expr.clone())?)
        }
        _ => return Ok(None),
    };
    Ok(Some(Arc::new(new)))
}

/// A filter's conditions run cheapest first: `AND` looks at its right side only for the rows its
/// left side kept, so the date and number comparisons go before string matching and functions (as
/// DuckDB orders them). Otherwise, the order written.
#[derive(Debug)]
struct CheapFirst;

impl OptimizerRule for CheapFirst {
    fn name(&self) -> &str {
        "cheap_first"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(f) = &plan else { return Ok(Transformed::no(plan)) };
        let predicate = cheap_first(&f.predicate, f.input.schema());
        if predicate == f.predicate {
            return Ok(Transformed::no(plan));
        }
        Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(predicate, f.input.clone())?)))
    }
}

fn cheap_first(e: &Expr, schema: &DFSchema) -> Expr {
    match e {
        Expr::BinaryExpr(b) if b.op == Operator::And => {
            let mut parts: Vec<_> = split_conjunction(e).into_iter().map(|p| cheap_first(p, schema)).collect();
            parts.order_by_key(|p| cost(p, schema)); // stable: equal costs keep their order
            conjunction(parts).expect("at least two conditions")
        }
        Expr::BinaryExpr(b) if b.op == Operator::Or => any_of(split_binary(e, Operator::Or).into_iter().map(|p| cheap_first(p, schema)).collect()),
        _ => e.clone(),
    }
}

/// At least one condition, joined by OR: a long list as a balanced tree, as the front holds it (`balanced`), since every later
/// walk of the plan goes as deep as it is.
fn any_of(parts: Vec<Expr>) -> Expr {
    match parts.len() > crate::balanced::LONG {
        true => crate::balanced::balanced(&mut parts.into_iter(), &Expr::or),
        false => disjunction(parts).expect("at least one condition"),
    }
}

/// A DECIMAL `x * 0` and `x % 1` of a column that can't be NULL, done just before DataFusion's simplifier, which does them
/// wrongly. DataFusion 55.1 makes `x * 0` the zero as written, of the zero's type and not the product's, so a CASE or
/// COALESCE around it was refused, its branches' types apart (`zero-times-decimal`, found by `tools/random_sql.py`). It
/// makes `x % 1` zero, which a DECIMAL's fraction isn't: `3.50 % 1` was 0, not 0.50. Here `x * 0` is the zero of the
/// product's type, and `x % 1` is written `x % -1`, the same remainder (its sign is the dividend's), which DataFusion
/// leaves. The zero or one is any constant that folds to one (`0`, `0.0`, `CAST(0 AS DECIMAL(5, 2))`, `1.0 - 1.0`).
#[derive(Debug)]
struct DecimalIdentities;

impl OptimizerRule for DecimalIdentities {
    fn name(&self) -> &str {
        "pondra_decimal_identities"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        rewrite_typed(plan, with_a_constant, decimal_identity)
    }
}

/// `e` over `schema` as a query's optimizer has it once `simplifier` ran, for an expression worked out with no query around it (a
/// SET of one row, a DEFAULT, a CHECK): what the simplifier does wrongly is mended first here too (`rules`: `checked::Constants`,
/// `DecimalIdentities`), or `COALESCE(n, 0) % 1` is 0 and a constant past its type wraps.
pub(crate) fn simplified(e: Expr, schema: &DFSchema, simplifier: &datafusion::optimizer::simplify_expressions::ExprSimplifier) -> Result<Expr> {
    let mended = expr_up(e, &mut |e| match crate::checked::overflowed(&e, schema).or_else(|| decimal_identity(&e, schema)) {
        Some(new) => Ok(Transformed::yes(new)),
        None => Ok(Transformed::no(e)),
    })?;
    simplifier.simplify(mended.data)
}

/// A product with a constant on one side, or a remainder by a constant: the only expressions `DecimalIdentities` looks at.
fn with_a_constant(e: &Expr) -> bool {
    let Expr::BinaryExpr(b) = e else { return false };
    match b.op {
        Operator::Multiply => !b.left.any_column_refs() || !b.right.any_column_refs(),
        Operator::Modulo => !b.right.any_column_refs(),
        _ => false,
    }
}

/// `e` as `DecimalIdentities` writes it, or None: not a DECIMAL result, a side that can be NULL (DataFusion then leaves it
/// too), or a constant that isn't the zero or the one.
fn decimal_identity(e: &Expr, schema: &DFSchema) -> Option<Expr> {
    let Expr::BinaryExpr(b) = e else { return None };
    let t = e.get_type(schema).ok()?;
    if !matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..)) {
        return None;
    }
    let never_null = |x: &Expr| x.nullable(schema).is_ok_and(|n| !n);
    // (the constant's value, folded as the simplifier folds it; rare: a DECIMAL result with a side that can't be NULL)
    let value = |x: &Expr| constant(x).filter(|v| !v.is_null());
    let zero = |x: &Expr| value(x).is_some_and(|v| ScalarValue::new_zero(&v.data_type()).is_ok_and(|z| z == v));
    match b.op {
        Operator::Multiply if (never_null(&b.left) && zero(&b.right)) || (never_null(&b.right) && zero(&b.left)) => Some(Expr::Literal(ScalarValue::new_zero(&t).ok()?, None)),
        Operator::Modulo if never_null(&b.left) => {
            let one = value(&b.right)?;
            if ScalarValue::new_one(&one.data_type()).ok()? != one {
                return None;
            }
            Some(Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(b.left.clone(), Operator::Modulo, Box::new(Expr::Literal(one.arithmetic_negate().ok()?, None)))))
        }
        _ => None,
    }
}

/// A comparison of a value with a column written value first (`5 > x`, `'b' = s`) as the column's (`x < 5`, `s = 'b'`), in
/// each filter, just before DataFusion's filter pushdown. Its merging of one column's comparisons (`simplify_predicates`)
/// read the operator as if the column came first: `s = 'b' AND 'b' = s` was FALSE (two equalities that differ), and of
/// `s <= 'b' AND 'b' > s` it kept `s <= 'b'` (the two bounds tie, and only `<` written column first won the tie), so 'b'
/// was in. Found by `tools/random_sql.py` (11-03). A join's ON too (11-03 audit H6). The same comparison either way round,
/// so no answer changes.
#[derive(Debug)]
struct ValuesRight;

impl OptimizerRule for ValuesRight {
    fn name(&self) -> &str {
        "pondra_values_right"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        match plan {
            LogicalPlan::Filter(mut f) => {
                let t = values_right(std::mem::replace(&mut f.predicate, Expr::Literal(ScalarValue::Null, None)))?;
                f.predicate = t.data;
                Ok(Transformed::new_transformed(LogicalPlan::Filter(f), t.transformed))
            }
            // (a join's ON: the pushdown moves its one-sided comparisons into a filter on that side and merges them there,
            // in the same pass)
            LogicalPlan::Join(mut j) if j.filter.is_some() => {
                let t = values_right(j.filter.take().expect("a filter"))?;
                j.filter = Some(t.data);
                Ok(Transformed::new_transformed(LogicalPlan::Join(j), t.transformed))
            }
            plan => Ok(Transformed::no(plan)),
        }
    }
}

/// `e` with each `value op column` in it written `column op' value`.
fn values_right(e: Expr) -> Result<Transformed<Expr>> {
    expr_up(e, &mut |e| match e {
        Expr::BinaryExpr(b) if matches!(*b.left, Expr::Literal(..)) && matches!(*b.right, Expr::Column(_)) => {
            match b.op.swap().filter(|op| matches!(op, Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq)) {
                Some(op) => Ok(Transformed::yes(Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(b.right, op, b.left)))),
                None => Ok(Transformed::no(Expr::BinaryExpr(b))),
            }
        }
        e => Ok(Transformed::no(e)),
    })
}

/// `x IN (a, b)` whose list isn't all values (`c1`, `CASE WHEN c1 < 0 THEN … END`, `NULL`, `NULL +
/// 1`) as `x = a OR x = b` (`NOT IN`: `x <> a AND x <> b`), the same answer to NULLs too, before
/// DataFusion simplifies anything. DataFusion 55.1 tries such a list on an empty batch to see if
/// it is constant; a `CASE` passes, and every row is then compared with what it gave there. And
/// its simplifier meets `x IN (y, 'a') AND x IN ('a', 'b')` as sets of values: their intersection
/// was `x IN ()`, false, and `x IN (1, 2) AND x NOT IN (NULL)` was `x IN (1, 2)` (all three found
/// by `tools/random_sql.py`). Lists of values alone stay lists.
#[derive(Debug)]
struct InListOfRows;

impl OptimizerRule for InListOfRows {
    fn name(&self) -> &str {
        "in_list_of_rows"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        named_exprs(plan, &mut |e| {
            expr_up(e, &mut |e| match e {
                Expr::InList(i) if !i.list.is_empty() && !i.list.iter().all(value) => {
                    let op = if i.negated { Operator::NotEq } else { Operator::Eq };
                    let each = i.list.into_iter().map(|x| datafusion::logical_expr::binary_expr((*i.expr).clone(), op, x)).collect();
                    Ok(Transformed::yes(if i.negated { conjunction(each).expect("a list") } else { any_of(each) }))
                }
                e => Ok(Transformed::no(e)),
            })
        })
    }
}

/// `x IN (SELECT …)` and `EXISTS (SELECT …)` in a SELECT list, a CASE or an aggregate's argument,
/// as a mark join under it: each row of the input marked by whether the subquery has a match for
/// it, as DataFusion does for one in a WHERE it can't make a semi join of (under an OR). Elsewhere
/// DataFusion leaves them, and planning failed ("Physical plan does not support logical expression
/// InSubquery"). A mark is true or false, but `x IN (…)` is NULL where no row matches and `x`, or a
/// value the subquery gave, is NULL (`1 IN (2, NULL)`): where either may be NULL, a second mark
/// says whether some row's comparison was NULL. A WHERE's `IN` is marked here too where a NULL one isn't as good as a
/// false one (`filter_marked`), and an outer join's ON (`join_marked`). A subquery that can't be pulled up stays, and fails as
/// before.
#[derive(Debug)]
struct SubqueriesMarked;

impl OptimizerRule for SubqueriesMarked {
    fn name(&self) -> &str {
        "subqueries_marked"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let plan = subqueries_mapped(plan, &mut |s| own_plans_down(s, &mut |p| self.rewrite(p, config)))?.data;
        if any_expr(&plan, &mut |e| of_nothing(e).is_some()) {
            let said = |e: Expr| Ok(of_nothing(&e).map_or(Transformed::no(e), Transformed::yes));
            let plan = named_exprs(plan, &mut |e| expr_up(e, &mut |e| said(e)))?.data;
            return Ok(Transformed::yes(self.rewrite(plan, config)?.data)); // (its other subqueries)
        }
        if let LogicalPlan::Filter(f) = &plan {
            return Ok(match filter_marked(f, config)? {
                Some(p) => Transformed::yes(p),
                None => Transformed::no(plan),
            });
        }
        if let LogicalPlan::Join(j) = &plan {
            return Ok(match join_marked(j, config)? {
                Some(p) => Transformed::yes(p),
                None => Transformed::no(plan),
            });
        }
        if !matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_)) {
            return Ok(Transformed::no(plan));
        }
        let asks = any_expr(&plan, &mut |e| matches!(e, Expr::InSubquery(_) | Expr::Exists(_)));
        if !asks {
            return Ok(Transformed::no(plan));
        }
        let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&plan); // (the plan above reads its columns by name)
        let mut input = plan.inputs()[0].clone();
        let mut changed = false;
        let mut exprs = Vec::new();
        for e in plan.expressions() {
            let name = names.save(&e);
            let e = marked(e, &mut input, config)?;
            changed |= e.transformed;
            exprs.push(name.restore(e.data));
        }
        if !changed {
            return Ok(Transformed::no(plan));
        }
        Ok(Transformed::yes(plan.with_new_exprs(exprs, vec![input])?))
    }
}

/// What `e` is where it asks for a row of a subquery that has come to none (`WHERE false`): false, or true with a NOT. DataFusion looks for
/// the value an `IN` compares in the subquery's select list, which is gone by then ("single expression required", in a join's ON).
fn of_nothing(e: &Expr) -> Option<Expr> {
    let (rows, not) = match e {
        Expr::InSubquery(x) => (&x.subquery.subquery, x.negated),
        Expr::Exists(x) => (&x.subquery.subquery, x.negated),
        _ => return None,
    };
    matches!(rows.as_ref(), LogicalPlan::EmptyRelation(none) if !none.produce_one_row).then(|| datafusion::prelude::lit(not))
}

/// `e` with each `IN` and `EXISTS` subquery in it as its mark, joined to `input`.
fn marked(e: Expr, input: &mut LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<Expr>> {
    expr_up(e, &mut |e| {
        let Some((joined, mark)) = marks(input, &e, config)? else { return Ok(Transformed::no(e)) };
        *input = joined;
        Ok(Transformed::yes(mark))
    })
}

/// A WHERE whose terms hold an `IN` that says more than true or false (`nulls_tell`), those terms over its marks. None: it
/// has none.
fn filter_marked(f: &Filter, config: &dyn OptimizerConfig) -> Result<Option<LogicalPlan>> {
    let terms = split_conjunction(&f.predicate);
    // (a whole term is a semi or an anti join of DataFusion's. Not a constant's, `1 NOT IN (SELECT y …)`: the anti join's only
    // condition is then the subquery's own, `y = 1`, which filters it before the join can see a NULL among its rows)
    let scope = f.input.schema();
    let whole = |e: &Expr, not: bool| match e {
        // (a NOT IN of the outer row's that may meet a NULL is no join of DataFusion's, which minds NULLs on one key alone.
        // `correlated` writes one as it is planned; here is one that was a side of `… OR 1 = 2` then, the other since gone)
        Expr::InSubquery(x) if x.negated != not && !x.subquery.outer_ref_columns.is_empty() => {
            !x.expr.nullable(scope).unwrap_or(true) && !x.subquery.subquery.schema().fields().iter().any(|f| f.is_nullable())
        }
        Expr::InSubquery(x) => !x.subquery.outer_ref_columns.is_empty() || x.expr.any_column_refs(),
        _ => false,
    };
    let tells = |e: &Expr| !(whole(e, false) || matches!(e, Expr::Not(e) if whole(e, true))) && nulls_tell(e);
    if !terms.iter().any(|e| tells(e)) {
        return Ok(None);
    }
    let (mut input, mut changed, mut kept) = (f.input.as_ref().clone(), false, vec![]);
    for e in terms {
        let e = if tells(e) { marked(e.clone(), &mut input, config)? } else { Transformed::no(e.clone()) };
        changed |= e.transformed;
        kept.push(e.data);
    }
    let Some(by) = conjunction(kept).filter(|_| changed) else { return Ok(None) };
    LogicalPlanBuilder::from(input).filter(by)?.project(f.input.schema().columns().into_iter().map(Expr::Column))?.build().map(Some)
}

/// An outer join whose ON holds an `IN` or an `EXISTS`: each is marked on the rows of the side it asks of, before they are joined
/// (`LEFT JOIN p ON p.id = q.id AND (q.b IN (SELECT …) OR p.b > 1)`). An inner join's ON is a WHERE by now, and so is a condition
/// on the inner side's rows alone. None: it has none, or one that asks of both sides' rows at once, or reads them.
fn join_marked(j: &Join, config: &dyn OptimizerConfig) -> Result<Option<LogicalPlan>> {
    let asks = |e: &Expr| any_in(e, &mut |e| matches!(e, Expr::InSubquery(_) | Expr::Exists(_)));
    let Some(on) = j.filter.as_ref().filter(|on| asks(on)) else { return Ok(None) };
    let of = |e: &Expr, side: &LogicalPlan| e.column_refs().into_iter().all(|c| side.schema().has_column(c));
    let inner = match j.join_type {
        JoinType::Left => Some(&j.right),
        JoinType::Right => Some(&j.left),
        JoinType::Full => None,
        _ => return Ok(None),
    };
    let (mut left, mut right, mut kept, mut changed) = (j.left.as_ref().clone(), j.right.as_ref().clone(), vec![], false);
    for e in split_conjunction(on) {
        if !asks(e) || inner.is_some_and(|side| of(e, side)) {
            kept.push(e.clone());
            continue;
        }
        let e = expr_up(e.clone(), &mut |e| {
            let (x, reads) = match &e {
                Expr::InSubquery(x) => (Some(x.expr.as_ref()), &x.subquery.outer_ref_columns),
                Expr::Exists(x) => (None, &x.subquery.outer_ref_columns),
                _ => return Ok(Transformed::no(e)),
            };
            let side = match x {
                _ if !reads.is_empty() => return Ok(Transformed::no(e)),
                Some(x) if !of(x, &j.left) && !of(x, &j.right) => return Ok(Transformed::no(e)),
                Some(x) if !of(x, &j.left) => &mut right,
                _ => &mut left,
            };
            let Some((marked, mark)) = marks(side, &e, config)? else { return Ok(Transformed::no(e)) };
            *side = marked;
            Ok(Transformed::yes(mark))
        })?;
        changed |= e.transformed;
        kept.push(e.data);
    }
    if !changed {
        return Ok(None);
    }
    let joined = Join::try_new(Arc::new(left), Arc::new(right), j.on.clone(), conjunction(kept), j.join_type, j.join_constraint, j.null_equality, j.null_aware)?;
    let columns = j.schema.columns().into_iter().map(Expr::Column).collect();
    Ok(Some(LogicalPlan::Projection(datafusion::logical_expr::Projection::try_new_with_schema(columns, Arc::new(LogicalPlan::Join(joined)), Arc::clone(&j.schema))?)))
}

/// Whether a WHERE's `e` may hold otherwise where an `IN (SELECT …)` in it is NULL than where it is false: `x NOT IN (…) OR
/// b`, `(x IN (…)) IS NULL`. DataFusion's marks for a WHERE are never NULL.
fn nulls_tell(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr(b) if matches!(b.op, Operator::And | Operator::Or) => nulls_tell(&b.left) || nulls_tell(&b.right),
        Expr::IsTrue(e) | Expr::IsNotTrue(e) => nulls_tell(e),
        Expr::InSubquery(x) => x.negated,
        e => any_in(e, &mut |e| matches!(e, Expr::InSubquery(_))),
    }
}

/// `input` joined to an `IN` or `EXISTS` subquery's marks, and what stands for the subquery's
/// answer over them; nothing for any other expression, or a subquery that can't be pulled up.
fn marks(input: &LogicalPlan, e: &Expr, config: &dyn OptimizerConfig) -> Result<Option<(LogicalPlan, Expr)>> {
    use datafusion::logical_expr::{lit, when};
    let (subquery, eq, negated) = match e {
        Expr::Exists(x) => (&x.subquery, None, x.negated),
        Expr::InSubquery(x) => {
            let Some(y) = x.subquery.subquery.head_output_expr()? else { return Ok(None) };
            (&x.subquery, Some(((*x.expr).clone(), y)), x.negated)
        }
        _ => return Ok(None),
    };
    let alias = || config.alias_generator().next("__marked_sq");
    let Some((joined, matched)) = mark_join(input, &subquery.subquery, eq.clone(), false, alias())? else { return Ok(None) };
    let null = || Expr::Literal(datafusion::scalar::ScalarValue::Boolean(None), None);
    let (joined, answer) = match &eq {
        Some((x, _)) if x.nullable(input.schema())? || subquery.subquery.schema().field(0).is_nullable() => {
            if subquery.outer_ref_columns.is_empty() {
                // (one row for the whole subquery: 0 empty, 1 rows but no NULL, 2 a NULL among them;
                // a NULL x adds 1, so 2 or more is unknown)
                let x_null = when(x.clone().is_null(), lit(1i64)).otherwise(lit(0i64))?;
                (joined, when(matched, lit(true)).when((nulls_found(&subquery.subquery)? + x_null).gt_eq(lit(2i64)), null()).otherwise(lit(false))?)
            } else {
                // (per row, on the subquery's own conditions: whether any comparison was NULL)
                let Some((joined, unknown)) = mark_join(&joined, &subquery.subquery, eq.clone(), true, alias())? else { return Ok(None) };
                (joined, when(matched, lit(true)).when(unknown, null()).otherwise(lit(false))?)
            }
        }
        _ => (joined, matched),
    };
    Ok(Some((joined, if negated { !answer } else { answer })))
}

/// A scalar subquery saying whether `subquery` (which reads nothing of the query around it) gave
/// no rows (0), rows but no NULL in its first column (1), or a NULL there (2).
fn nulls_found(subquery: &LogicalPlan) -> Result<Expr> {
    use datafusion::functions_aggregate::expr_fn::count;
    use datafusion::logical_expr::{lit, when};
    let y = Expr::Column(Column::from(subquery.schema().qualified_field(0)));
    let counted = LogicalPlanBuilder::from(subquery.clone())
        .aggregate(Vec::<Expr>::new(), vec![count(lit(1)).alias("n"), count(y).alias("v")])?
        .project(vec![when(Expr::Column(Column::from_name("v")).lt(Expr::Column(Column::from_name("n"))), lit(2i64)).when(Expr::Column(Column::from_name("n")).gt(lit(0i64)), lit(1i64)).otherwise(lit(0i64))?])?
        .build()?;
    Ok(Expr::ScalarSubquery(datafusion::logical_expr::Subquery { subquery: Arc::new(counted), outer_ref_columns: vec![], spans: Default::default() }))
}

/// `left` LEFT MARK JOIN the subquery, pulled up as DataFusion pulls one up for a semi join: on
/// `x = y` (with `unknown`, on that comparison being true or NULL) and the subquery's correlated
/// conditions. The mark is the column `mark` of the alias.
fn mark_join(left: &LogicalPlan, subquery: &LogicalPlan, eq: Option<(Expr, Expr)>, unknown: bool, alias: String) -> Result<Option<(LogicalPlan, Expr)>> {
    use datafusion::logical_expr::expr_rewriter::{create_col_from_scalar_expr, replace_col};
    use datafusion::optimizer::decorrelate::PullUpCorrelatedExpr;
    // (what the subquery's own WHERE says again of `x = y` is said once; `unknown` asks another thing, so there it stays:
    // of `x IN (SELECT y … WHERE y = x)`, no NULL among the y's is a row)
    let in_predicate = eq.clone().filter(|_| !unknown).map(|(x, y)| x.eq(y));
    let mut pull_up = PullUpCorrelatedExpr::new().with_exists_sub_query(eq.is_none()).with_in_predicate_opt(in_predicate);
    let pulled = subquery.clone().rewrite(&mut pull_up).data()?;
    if !pull_up.can_pull_up {
        return Ok(None);
    }
    let right = LogicalPlanBuilder::from(pulled).alias(alias.clone())?.build()?;
    let correlated: std::collections::BTreeSet<Column> = pull_up.correlated_subquery_cols_map.values().flatten().cloned().collect();
    let renamed: Vec<Column> = correlated.iter().map(|c| Column::new(Some(alias.clone()), &c.name)).collect();
    let map: std::collections::HashMap<&Column, &Column> = correlated.iter().zip(renamed.iter()).collect();
    let mut on = Vec::new();
    if let Some((x, y)) = eq {
        let y = Expr::Column(create_col_from_scalar_expr(&y, alias.clone())?);
        let equal = x.clone().eq(y.clone());
        on.push(if unknown { equal.or(x.is_null()).or(y.is_null()) } else { equal });
    }
    for f in pull_up.join_filters {
        on.push(replace_col(f, &map)?);
    }
    let on = conjunction(on).unwrap_or_else(|| datafusion::logical_expr::lit(true));
    let joined = LogicalPlanBuilder::from(left.clone()).join_on(right, JoinType::LeftMark, Some(on))?.build()?;
    Ok(Some((joined, Expr::Column(Column::new(Some(alias), "mark")))))
}

/// A value that isn't NULL, perhaps cast.
fn value(e: &Expr) -> bool {
    match e {
        Expr::Literal(v, _) => !v.is_null(),
        Expr::Cast(c) => value(&c.expr),
        Expr::TryCast(c) => value(&c.expr),
        Expr::Negative(e) => value(e),
        _ => false,
    }
}

/// Roughly what evaluating `e` costs per row: strings and functions cost more than numbers.
fn cost(e: &Expr, schema: &DFSchema) -> usize {
    let mut total = 0;
    let _ = expr_seen(e, &mut |n| {
        total += match n {
            Expr::Column(c) => match schema.qualified_field_from_column(c).map(|(_, f)| f.data_type().clone()) {
                Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Binary | DataType::LargeBinary | DataType::BinaryView) => 8,
                Ok(t) if t.is_nested() => 8,
                _ => 1,
            },
            Expr::Literal(..) | Expr::Placeholder(_) | Expr::Alias(_) => 0,
            Expr::InList(l) => l.list.len(),
            Expr::ScalarFunction(f) if f.func.name() == crate::multiply::NAME => 1, // (a product, as the `*` it replaces)
            Expr::ScalarFunction(f) if matches!(f.func.name(), crate::divide::NAME | crate::days::NAME) => 1, // (a quotient, as the `/` it replaces; days, as the `-`)
            Expr::Like(_) | Expr::SimilarTo(_) | Expr::ScalarFunction(_) => 20,
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => 1000,
            _ => 1,
        };
        Ok(TreeNodeRecursion::Continue)
    });
    total
}

/// A hash join reads its other side while its table is built, a megabyte a thread ahead
/// (DataFusion's `BufferExec`), where that side groups, sorts or windows before its first row:
/// otherwise it starts only once the table is built, so two halves that each group millions of rows
/// ran one after the other (TPC-DS q59's, each grouping 2.9 million sales: 198 ms, 138 ms at once).
/// Never where that side streams its rows (scans, joins over scans): read early, it only takes cores
/// from the build and runs before the join's filter is ready (TPC-DS q22 1.4×, q90 1.7× slower with
/// every join's other side read early). In DataFusion's place for that (`HashJoinBuffering`), whose
/// setting, when given, still reads every join's other side early. Never in a spread query's
/// slices, whose exchanges are the spread analysis's: `BufferExec` is no operator it knows. Nor where no tokio
/// runtime runs the plan (a page): nothing could read ahead, and BufferExec's spawn would panic.
#[derive(Debug)]
struct EarlyProbes;

impl PhysicalOptimizerRule for EarlyProbes {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Ok(plan); // (no runtime to read ahead on: a page in a browser has one thread, and BufferExec spawns)
        }
        use datafusion::physical_plan::buffer::BufferExec;
        if spread(&plan) {
            return Ok(plan);
        }
        let every = config.execution.hash_join_buffering_capacity; // (the user's: every join, this far ahead)
        execs_up(plan, &mut |p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
            let (build, probe) = (j.left().clone(), j.right().clone()); // (DataFusion's probe side is the right)
            if probe.is::<BufferExec>() || every == 0 && !waits(&probe) {
                return Ok(Transformed::no(p));
            }
            let early: Arc<dyn ExecutionPlan> = Arc::new(BufferExec::new(probe, if every > 0 { every } else { 1 << 20 }));
            Ok(Transformed::yes(replace_children_if_necessary(p, vec![build, early])?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "EarlyProbes"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// How many rows the planner expects of `p`, where it can tell.
pub(crate) fn expected(p: &dyn ExecutionPlan) -> Option<usize> {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    StatisticsContext::new().compute(p, &StatisticsArgs::new()).ok()?.num_rows.get_value().copied()
}

/// Whether a plan gives its first row only once it has read all its input: it groups, sorts or
/// windows somewhere.
fn waits(plan: &Arc<dyn ExecutionPlan>) -> bool {
    any_exec(plan, &mut |p| p.is::<AggregateExec>() || matches!(p.name(), "FirstRowsExec" | "SortExec" | "SortExec(TopK)" | "WindowAggExec"))
}

/// DataFusion's physical rules, with Pondra's placed where they work best.
pub fn physical_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let looked = |r: Arc<dyn PhysicalLooks>| Arc::new(PhysicalLooked(r)) as Arc<dyn PhysicalOptimizerRule + Send + Sync>;
    let mut rules = PhysicalOptimizer::new().rules;
    // (`best_rows` does its work. It took a filter on another column for the ranking's, kept too many rows of a key named twice in
    // PARTITION BY, and panicked over a ranking with no ORDER BY of its own)
    rules.retain(|r| r.name() != "WindowTopN");
    rules.insert(0, Arc::new(crate::checked::Checked)); // (first: the rules after it move the checked `+`, `-` and `*`)
    #[cfg(feature = "lake")]
    rules.insert(1, looked(Arc::new(crate::numbers_in_order::NumbersInOrder))); // (before the exchanges and the sorts: it asks for its own)
    for r in rules.iter_mut() {
        match r.name() {
            "ProjectionPushdown" => *r = Arc::new(GuardedPushdown(r.clone())),
            "FilterPushdown" | "FilterPushdown(Post)" => *r = Arc::new(crate::same_names::Unmixed(r.clone())),
            "HashJoinBuffering" => *r = Arc::new(EarlyProbes),
            "aggregate_statistics" => *r = Arc::new(OwnTotals(r.clone())),
            "EnsureRequirements" => *r = Arc::new(crate::true_orders::Placed(r.clone())),
            "SanityCheckPlan" => *r = Arc::new(crate::true_orders::Met(r.clone())),
            _ => {}
        }
    }
    let sides = rules.iter().position(|r| r.name() == "join_selection").unwrap_or(0);
    rules.insert(sides, looked(Arc::new(crate::long_lists::Made))); // (before the joins' sides are picked)
    let sides = sides + 1;
    rules.insert(sides, looked(Arc::new(crate::set_all::Counted))); // (INTERSECT ALL and EXCEPT ALL by counting: before the joins' sides turn)
    rules.insert(sides + 1, looked(Arc::new(crate::keys_below::TypedNulls))); // (after: a counted set's keys are its columns)
    let sides = sides + 2;
    rules.insert(sides, Arc::new(FilterShares)); // (the joins' sides are picked by their inputs' sizes)
    rules.insert(sides + 1, looked(Arc::new(crate::keys_once::KeysOnce { sent: false }))); // (after: it says what a side asked for its keys alone comes to)
    let at = sides + 3;
    rules.insert(at, Arc::new(crate::frugal::SpillingJoins)); // (a frugal retry's joins of one partition: right after JoinSelection, before the rules that read its hash joins)
    rules.insert(at + 1, Arc::new(crate::merge_joins::Conditions)); // (right after: its merge joins too, whose sides may have turned)
    let at = at + 2;
    rules.insert(at, Arc::new(HavingBuilds));
    rules.insert(at + 1, Arc::new(crate::asof::Rule)); // (before the rules that add exchanges: it asks for its own)
    rules.insert(at + 2, Arc::new(SharedBuilds)); // (after both: a HAVING's few groups and an as-of join are theirs)
    rules.insert(at + 3, Arc::new(RecursiveBuilds)); // (before the exchanges: EnforceDistribution adds the coalesce a CollectLeft build needs)
    let end = rules.iter().position(|r| r.name() == "SanityCheckPlan").unwrap_or(rules.len());
    rules.insert(end, looked(Arc::new(crate::in_turn::Turns))); // (last: the filters are where they will run)
    rules.insert(end, looked(Arc::new(crate::unread::Sifts))); // (just before: those right above a scan held narrow run as one step with it)
    rules.insert(end, Arc::new(crate::or_ranges::RangesOnce)); // (before both: a range's comparisons are plain conditions)
    rules.insert(end, looked(Arc::new(crate::undecided::Together))); // (before them: they take a filter's conditions as they are written)
    // (the hot columns are the node's)
    #[cfg(feature = "lake")]
    rules.insert(end, Arc::new(crate::hot::TopFirst)); // (after DataFusion's own sort pushdown)
    rules.insert(end, Arc::new(MinMaxBounds)); // (after the filters are pushed down)
    let filters = rules.iter().position(|r| r.name() == "FilterPushdown").unwrap_or(0);
    rules.insert(filters + 1, Arc::new(FilterShares)); // (again: a filter pushed into a union's parts is a new one, at DataFusion's fifth)
    rules.insert(filters + 1, Arc::new(WideTopN { kept: true })); // (after: a filter that stays above its scan filters in both places)
    rules.insert(filters, Arc::new(WideTopN { kept: false })); // (before the filters are pushed down: then they go into the scan)
    rules.insert(rules.iter().position(|r| r.name() == "PushdownSort").unwrap_or(rules.len()), Arc::new(crate::late_rows::LateRows)); // (before DataFusion's sort and dynamic filter pushdown: they then find its narrow top-N's scan)
    let requirements = rules.iter().position(|r| r.name() == "EnsureRequirements").unwrap_or(0);
    rules.insert(requirements + 1, looked(Arc::new(crate::kept_order::Undealt))); // (after: the exchanges it takes out are there)
    rules.insert(requirements + 2, looked(Arc::new(crate::ordered_aggs::ListsInOrder))); // (after both: it takes the lists' sort and exchange in the other order)
    rules.insert(requirements, looked(Arc::new(crate::morsels::SmallFiles))); // (right before: the exchanges and sorts are placed over the scans it cuts)
    rules.insert(requirements, looked(Arc::new(crate::first_rows::FirstRows))); // (before both, as the next: they put the exchange between its two steps, and the sorts it leaves to them)
    rules.insert(requirements, Arc::new(crate::held::HeldOnce)); // (before the exchanges: they then send each group's rows to one partition)
    rules.push(Arc::new(crate::held::LeanSorts)); // (a sort of strings hands up its own rows' strings: `held::LeanExec`)
    rules.push(Arc::new(crate::held::LeanBuilds)); // (and a join whose rows another join gathers; after it: below a lean sort nothing is asked)
    let sanity = rules.iter().position(|r| r.name() == "SanityCheckPlan").unwrap_or(rules.len());
    rules.insert(sanity, looked(Arc::new(crate::morsels::Morsels))); // (after the exchanges and the scans' ranges are in place)
    rules.insert(sanity + 1, looked(Arc::new(crate::true_orders::TrueOrders))); // (after the rules that make steps anew: a GROUP BY takes its rows by this)
    rules.push(Arc::new(crate::held::HeldValues)); // (after the exchanges: its pair goes around the aggregate, above them)
    rules.push(Arc::new(crate::windows_by_batch::WindowsByBatch)); // (before the counting pair: its windows hold a few rows, and the pair is for DataFusion's)
    rules.push(Arc::new(crate::held::Windows)); // (last: nothing after it moves a window)
    rules.push(looked(Arc::new(crate::few_groups::FewGroups::default()))); // (after it: a partial aggregate's groups found with a table of its own while they're few, once nothing moves it)
    rules.push(looked(Arc::new(crate::nans::NanBounds))); // (every filter, a dynamic one too, is in its scan)
    rules.push(Arc::new(crate::range_join::Rule)); // (and those it leaves a nested loop:)
    rules.push(Arc::new(crate::nested_rows::Rule)); // (the joins are where they will run)
    rules.push(Arc::new(crate::packed_sort::PackedSorts)); // (last of those that know a sort by its type)
    rules.push(looked(Arc::new(crate::keys_once::KeysOnce { sent: true }))); // (again, above the exchanges, which are where they will run)
    let post = rules.iter().position(|r| r.name() == "FilterPushdown(Post)").unwrap_or(rules.len());
    rules.insert(post + 1, looked(Arc::new(crate::keys_below::KeysUnused))); // (a `KeysExec` no filter came down to goes again)
    rules.insert(post, Arc::new(crate::keys_below::KeysBelow::default())); // (just before: the joins' dynamic filters come down to it)
    #[cfg(feature = "lake")]
    rules.insert(rules.iter().position(|r| r.name() == "FilterPushdown(Post)").unwrap_or(rules.len()), looked(Arc::new(crate::idle_keys::IdleKeys))); // (after `KeysBelow`, before the filters come down: a join whose build keys filter nothing gets a filter that holds nothing)
    rules.insert(post, looked(Arc::new(crate::reuse::Reuse))); // (before the joins' dynamic filters come down, which a held copy takes none of: `reuse::keyed`)
    rules.push(looked(Arc::new(crate::kept_keys::KeysInScan::default()))); // (last: nothing after it moves a join or a scan)
    rules.push(looked(Arc::new(crate::keys_first::KeysFirst::default()))); // (as it, and for scans of files: the filters are in them)
    rules.push(looked(Arc::new(crate::left_out::LeavesOut::default()))); // (after both, which look for a join's scans as they are)
    rules.push(looked(Arc::new(crate::best_pages::BestPages))); // (after it: a scan it reads another way is left as it is)
    rules.push(looked(Arc::new(crate::word_lists::WordLists { step: false }))); // (after it too: a scan it reads another way is left as it is)
    rules.push(looked(Arc::new(crate::from_last::FromLast))); // (after best_pages, whose top-N looks for its scan through the steps between them: this one stands there, under the others)
    rules.push(looked(Arc::new(crate::any_groups::AnyGroups))); // (after the rules that look for a grouping's scan right below it)
    rules.push(looked(Arc::new(crate::reuse::Onces))); // (last of all: a WITH query held for its uses is no other rule's to change)
    #[cfg(feature = "lake")]
    rules.insert(rules.iter().position(|r| r.name() == "SanityCheckPlan").unwrap_or(rules.len()), Arc::new(crate::slices::BySlices)); // (after the rest: the steps it runs over slices are the ones that run)
    for r in rules.iter_mut().filter(|r| matches!(r.name(), "join_selection" | "EnsureRequirements" | "shared_builds")) {
        *r = Arc::new(KeptCounts(r.clone()));
    }
    rules
}

/// A rule that asks step after step what rows its inputs give: each answer is worked out once while the rule runs, not
/// down to the scans again for every step above them.
#[derive(Debug)]
struct KeptCounts(Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for KeptCounts {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        datafusion::physical_plan::statistics::kept(|| self.0.optimize(plan, config))
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// DataFusion's `ProjectionPushdown`, but not over a projection right above a filter that already
/// has one of its own. DataFusion 55 (and 54) pushes such a projection through the filter as if the
/// filter's input were its output, so its columns point at others: `SELECT a.c || b.c, a.d FROM a
/// LEFT JOIN b ON a.k = b.k WHERE b.e IS DISTINCT FROM 3` failed when it ran a second time (found
/// by `tools/random_sql.py`), and columns of one name and type would have been taken for each
/// other unnoticed. A projection left where it was costs next to nothing. And not through a merge join that asks a
/// condition, for the same reason (`merge_joins::around`).
#[derive(Debug)]
struct GuardedPushdown(Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for GuardedPushdown {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let over = |p: &Arc<dyn ExecutionPlan>| p.downcast_ref::<ProjectionExec>().and_then(|p| p.input().downcast_ref::<FilterExec>()).is_some_and(|f| f.projection().is_some());
        match any_exec(&plan, &mut |p| over(p)) {
            true => Ok(plan),
            false => crate::merge_joins::around(self.0.as_ref(), plan, config),
        }
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// DataFusion's `AggregateStatistics`, which answers a `count(*)`, a `min` or a `max` over a whole table from what its files
/// say, only where no total above it has a FILTER. It looks for such a total's own first step under it, passes over one with
/// a FILTER, and took the first step of another total further down for it: `SELECT count(*) FILTER (WHERE n > 5) FROM (SELECT
/// count(*) AS n FROM t)` was refused (XX000), the inner count in the place of the outer one.
#[derive(Debug)]
struct OwnTotals(Arc<dyn PhysicalOptimizerRule + Send + Sync>);

impl PhysicalOptimizerRule for OwnTotals {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let filtered = |p: &Arc<dyn ExecutionPlan>| p.downcast_ref::<AggregateExec>().is_some_and(|a| a.group_expr().is_empty() && a.filter_expr().iter().any(Option::is_some));
        match any_exec(&plan, &mut |p| filtered(p)) {
            true => plan.map_children(|input| self.optimize(input, config).map(Transformed::yes)).data(),
            false => self.0.optimize(plan, config),
        }
    }

    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }
}

/// A filter whose condition DataFusion can't size (an OR, an IN list, a string equal to a value,
/// LIKE, a function: its interval analysis takes none of them) keeps the share Pondra counts for it
/// (`share`), as the join order does, in place of DataFusion's fifth. The joins then build on the
/// side that is smaller: TPC-H q12 built its hash table on 1.5M orders, its other side the 31K
/// lineitems an OR of ship modes leaves. A filter none of whose columns' counts or ranges are known
/// keeps DataFusion's fifth. It runs just before DataFusion picks the joins' sides. The share is as
/// small as it is (DataFusion's own is a whole percent, 1% the least): a quarter named by its text
/// is 91 of 73,049 dates, and counted as 731 of them it cut no scan of TPC-DS q17's sales
/// (`kept_keys`), 14 million rows of which went into the join under it.
#[derive(Debug)]
struct FilterShares;

impl PhysicalOptimizerRule for FilterShares {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_expr::intervals::utils::check_support;
        use datafusion::physical_plan::filter::FilterExecBuilder;
        execs_up(plan, &mut |p| {
            let Some(f) = p.downcast_ref::<FilterExec>() else { return Ok(Transformed::no(p)) };
            if check_support(f.predicate(), &f.input().schema()) {
                return Ok(Transformed::no(p)); // (DataFusion sizes it from its columns' ranges)
            }
            let conds = conds(f.predicate());
            let nearly = conds.iter().all(|c| *c == Cond::Nearly).then_some(1.0);
            let Some(kept) = nearly.map_or_else(|| input_share(f.input(), &conds), |all| Ok(Some(all)))? else {
                return Ok(Transformed::no(p)); // (nothing known of its columns: DataFusion's guess stands, as before)
            };
            let kept = kept.clamp(0.0, 1.0) * 100.0;
            if kept == f.default_selectivity() {
                return Ok(Transformed::no(p));
            }
            Ok(Transformed::yes(Arc::new(FilterExecBuilder::from(f).with_default_selectivity(kept).build()?) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }

    fn name(&self) -> &str {
        "FilterShares"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The share of `input`'s rows a filter's conditions keep, or None when nothing is known of their
/// columns. A union's parts count apart, each with its own facts, weighed by its rows: a table with
/// rows still in its log is its log tail and its files side by side (`query::plain_scan`), and the
/// tail knows no column's count, so merged together they knew none (TPC-H q12's ship modes over a
/// lineitem with a tail: a fifth of 6 million rows, not the 31K they are).
fn input_share(input: &Arc<dyn ExecutionPlan>, conds: &[Cond<usize>]) -> Result<Option<f64>> {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    let parts = match input.downcast_ref::<UnionExec>() {
        Some(u) => u.inputs().clone(),
        None => vec![input.clone()],
    };
    let blind = share(&Blind, conds);
    let mut counted = vec![];
    for part in &parts {
        let stats = StatisticsContext::new().compute(part.as_ref(), &StatisticsArgs::new())?;
        counted.push((stats.num_rows.get_value().map_or(0.0, |&n| n as f64), share(stats.as_ref(), conds)));
    }
    if blind < 1.0 && counted.iter().all(|&(_, share)| share == blind) {
        return Ok(None);
    }
    let rows: f64 = counted.iter().map(|&(n, _)| n).sum();
    Ok(Some(match rows > 0.0 {
        true => counted.iter().map(|&(n, share)| n * share).sum::<f64>() / rows,
        false => counted.iter().map(|&(_, share)| share).sum::<f64>() / counted.len() as f64, // (no part says its rows)
    }))
}

/// Facts of nothing: what `share` keeps of a filter none of whose columns it knows.
struct Blind;

impl Facts<usize> for Blind {
    fn rows(&self) -> u64 { 0 }
    fn distinct(&self, _: &usize) -> Option<u64> { None }
    fn span(&self, _: &usize) -> Option<(f64, f64)> { None }
}

impl Facts<usize> for datafusion::common::Statistics {
    fn rows(&self) -> u64 { self.num_rows.get_value().map_or(0, |&n| n as u64) }
    fn distinct(&self, k: &usize) -> Option<u64> { self.column_statistics.get(*k)?.distinct_count.get_value().map(|&n| n as u64) }
    fn span(&self, k: &usize) -> Option<(f64, f64)> {
        let c = self.column_statistics.get(*k)?;
        Some((number(c.min_value.get_value()?)?, number(c.max_value.get_value()?)?))
    }
}

/// A physical filter's conditions as the estimates count them, as `cond` counts a logical one's.
fn conds(e: &Arc<dyn PhysicalExpr>) -> Vec<Cond<usize>> {
    datafusion::physical_expr::split_conjunction(e).into_iter().map(physical_cond).collect()
}

fn physical_cond(e: &Arc<dyn PhysicalExpr>) -> Cond<usize> {
    let e = crate::undecided::tried(e);
    use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, InListExpr, Literal, NotExpr};
    fn column(e: &Arc<dyn PhysicalExpr>) -> Option<usize> {
        match e.downcast_ref::<PhysicalColumn>() {
            Some(c) => Some(c.index()),
            None => column(e.downcast_ref::<CastExpr>()?.expr()),
        }
    }
    fn literal(e: &Arc<dyn PhysicalExpr>) -> Option<&datafusion::common::ScalarValue> {
        e.downcast_ref::<Literal>().map(|l| l.value())
    }
    let is_mark = |e: &Arc<dyn PhysicalExpr>| e.downcast_ref::<PhysicalColumn>().is_some_and(|c| c.name() == DELETED);
    // (one for every row: a literal's, or one that isn't known yet, as a subquery's)
    fn value(e: &Arc<dyn PhysicalExpr>) -> Option<Option<&datafusion::common::ScalarValue>> {
        literal(e).map(Some).or_else(|| datafusion::physical_expr::utils::collect_columns(e).is_empty().then_some(None))
    }
    if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        if *b.op() == Operator::Or {
            return Cond::Any(datafusion::physical_expr::utils::split_disjunction(e).into_iter().map(conds).collect());
        }
        let (c, v, op) = match (column(b.left()), value(b.right()), column(b.right()), value(b.left())) {
            (Some(c), Some(v), ..) => (c, v, *b.op()),
            (.., Some(c), Some(v)) => match b.op().swap() {
                Some(op) => (c, v, op),
                None => return Cond::Other,
            },
            _ => return Cond::Other,
        };
        return match op {
            Operator::Eq => Cond::Equal(c),
            Operator::NotEq => Cond::Not(vec![Cond::Equal(c)]),
            Operator::IsDistinctFrom if is_mark(b.left()) => Cond::kept(),
            op => compared(c, op, v.map(number)),
        };
    }
    if let Some(l) = e.downcast_ref::<InListExpr>() {
        let (Some(c), true) = (column(l.expr()), l.list().iter().all(|v| literal(v).is_some())) else { return Cond::Other };
        let within = Cond::Within(c, l.list().len());
        return if l.negated() { Cond::Not(vec![within]) } else { within };
    }
    if stands(e) {
        return Cond::Nearly;
    }
    match e.downcast_ref::<NotExpr>() {
        Some(n) => Cond::Not(conds(n.arg())),
        None => Cond::Other,
    }
}

/// The function that leaves a changed table's old rows out of a read (`old_rows.rs`): a few of its rows, or a purge would
/// have rewritten its files.
pub(crate) const STANDS: &str = "$stands"; // (no name a statement can give a function of its own)

/// Is this condition that function's?
pub(crate) fn stands(e: &Arc<dyn PhysicalExpr>) -> bool { e.downcast_ref::<datafusion::physical_expr::ScalarFunctionExpr>().is_some_and(|f| f.name() == STANDS) }

/// A global `min` / `max` hands the scans a filter of the rows that could still change its answer
/// (DataFusion's `a < least so far OR b > greatest so far`), and the scans skip row groups and hot
/// batches by it. DataFusion leaves two things out of it: a min or max of anything but a column,
/// and one with no value yet (every row so far NULL in its column). The filter then skips rows
/// those still need: `min(a), max(b + 1)` came back too low, and `min(a), max(b)` NULL when the
/// first files' `b` were. Where that can happen the aggregate keeps a filter of its own and the
/// scans keep theirs, which never moves from `true`. It can't happen with one aggregate, or with
/// several of one column, or of columns that are never NULL, and none with a FILTER.
///
/// Several of them share one more trap: a thread whose first batch holds no value (all NULL, or no row) says its least
/// and greatest are a NULL of the column's type, and DataFusion's least of a value and such a NULL is the NULL, for good,
/// where the greatest is the value. The filter then held only its `max` half, and `min(a), max(a)` came back with the
/// least of the batches read before (12-22). So those batches never reach such an aggregate (`held::LeanExec`).
#[derive(Debug)]
struct MinMaxBounds;

impl PhysicalOptimizerRule for MinMaxBounds {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let Some(a) = p.downcast_ref::<AggregateExec>() else { return Ok(Transformed::no(p)) };
            let produced = a.dynamic_expressions_produced();
            let Some(filter) = produced.first().and_then(|f| f.downcast_ref::<DynamicFilterPhysicalExpr>()) else { return Ok(Transformed::no(p)) };
            if let (true, [first, _, ..]) = (bounds_whole(a), a.aggr_expr()) {
                let column = first.expressions()[0].downcast_ref::<PhysicalColumn>().map(|c| c.index());
                let (Some(column), false) = (column, a.input().is::<crate::held::LeanExec>()) else { return Ok(Transformed::no(p)) };
                let valued = Arc::new(crate::held::LeanExec::with_values(a.input().clone(), column));
                return Ok(Transformed::yes(replace_children_if_necessary(p, vec![valued])?));
            }
            if bounds_whole(a) {
                return Ok(Transformed::no(p));
            }
            let own = DynamicFilterPhysicalExpr::new(filter.children().into_iter().cloned().collect(), lit(true));
            Ok(Transformed::yes(Arc::new(a.clone().with_dynamic_filter_expr(Arc::new(own))?) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }

    fn name(&self) -> &str {
        "min_max_bounds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A top-N of many columns (`SELECT * … WHERE … ORDER BY t LIMIT 10`) reads its Parquet files
/// filtering as it decodes: the filters' and the sort key's columns first, every other column only
/// for the rows they keep, as DuckDB fetches them (ClickBench q24 from files 2.34 → 0.57 s).
/// Anywhere else decoding all of a scan's columns at once is faster (with it on for every scan,
/// TPC-H from files took a third longer), so only under a top-N, through what keeps its rows as they
/// are, and only for a scan of at least `WIDE` columns. It runs before the filters are pushed down,
/// so the scan takes them whole and no filter is left above it: a filter holds its rows back until
/// it has a batch's worth, and a rare match then reached the top-N only once every file was read,
/// so its moving bound skipped nothing (ClickBench q24 over 100 files 1.28 s, DuckDB 0.50 s). With
/// none, the bound skips files and rows as soon as the top-N has its first rows, and DataFusion
/// reads first the files whose statistics hold the smallest keys.
///
/// A filter a file may leave out a part of (`TableFileFormat::applies`) must stay above its scan, so that scan is left as
/// it is until the filters are pushed down, and reads with the filter too from then on (`kept`).
#[derive(Debug)]
struct WideTopN {
    kept: bool,
}

/// The fewest columns a scan has for its top-N to read them late (`late_rows`).
pub(crate) const WIDE: usize = 16;

impl PhysicalOptimizerRule for WideTopN {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_down(plan, &mut |p| {
            let Some(rows) = p.downcast_ref::<SortExec>().and_then(|s| s.fetch()) else { return Ok(Transformed::no(p)) };
            let input = p.children()[0].clone();
            if input.schema().fields().is_empty() {
                // (rows of no columns are all alike, so any of them are the first: DataFusion's top-N makes no batch of such rows, and
                // `SELECT count(*) FROM (SELECT x FROM t ORDER BY random() LIMIT 2)` failed)
                let one: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(input));
                return Ok(Transformed::yes(Arc::new(GlobalLimitExec::new(one, 0, Some(rows)))));
            }
            if fails_on_old_rows(p.children()[0]) {
                return Ok(Transformed::no(p));
            }
            let child = late(p.children()[0].clone(), self.kept)?;
            if Arc::ptr_eq(&child, p.children()[0]) {
                return Ok(Transformed::no(p));
            }
            Ok(Transformed::new(replace_children_if_necessary(p.clone(), vec![child])?, true, TreeNodeRecursion::Jump))
        })
        .data()
    }

    fn name(&self) -> &str {
        if self.kept { "wide_top_n_kept" } else { "wide_top_n" }
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether a condition over `p`'s scans may fail where another leaves a changed table's old rows out (`stands`): a file's reader asks each
/// by itself, so the first would fail on a row that was deleted. The plan's filter asks them as one (`undecided::Together`).
fn fails_on_old_rows(p: &Arc<dyn ExecutionPlan>) -> bool {
    let (mut fails, mut old, mut left) = (false, false, vec![p]);
    while let Some(p) = left.pop().filter(|_| !(fails && old)) {
        if let Some(f) = p.downcast_ref::<FilterExec>() {
            for e in datafusion::physical_expr::split_conjunction(f.predicate()) {
                old |= stands(e);
                fails |= crate::undecided::may_fail(e, &f.input().schema());
            }
        }
        if keeps_rows(p) {
            left.extend(p.children());
        }
    }
    fails && old
}

/// A step that hands its input's rows on as they are, or fewer of them.
fn keeps_rows(p: &Arc<dyn ExecutionPlan>) -> bool { p.is::<ProjectionExec>() || p.is::<FilterExec>() || p.is::<RepartitionExec>() || p.is::<CoalescePartitionsExec>() || p.is::<UnionExec>() }

/// `p` with its wide scans filtering as they decode, through nodes that keep rows as they are.
fn late(p: Arc<dyn ExecutionPlan>, kept: bool) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(scan) = p.downcast_ref::<DataSourceExec>() {
        // (its format's way of filtering as it decodes: Parquet's filter pushdown, `file_formats::TableFileFormat::filtering`)
        return Ok(match p.schema().fields().len() >= WIDE {
            true => crate::file_formats::all().find_map(|f| f.filtering(scan)).unwrap_or(p),
            false => p,
        });
    }
    if !kept && p.downcast_ref::<FilterExec>().is_some_and(|f| !crate::file_formats::all().all(|x| x.applies(f.predicate(), &f.input().schema()))) {
        return Ok(p);
    }
    if !keeps_rows(&p) {
        return Ok(p);
    }
    let children = p.children().into_iter().map(|c| late(c.clone(), kept)).collect::<Result<Vec<_>>>()?;
    replace_children_if_necessary(p, children)
}

/// Does every bound of `a`'s filter have a value as soon as any has (so none is left out while
/// NULL), with each aggregate's argument a column (so none is left out at all)?
fn bounds_whole(a: &AggregateExec) -> bool {
    let schema = a.input().schema();
    let columns: Option<Vec<usize>> = a
        .aggr_expr()
        .iter()
        .map(|e| match &e.expressions()[..] {
            [c] => c.downcast_ref::<PhysicalColumn>().map(|c| c.index()),
            _ => None,
        })
        .collect();
    match columns.as_deref() {
        None => false,
        Some([_]) => true,
        Some(columns) => {
            a.filter_expr().iter().all(Option::is_none)
                && (columns.iter().all(|c| *c == columns[0]) || columns.iter().all(|c| !schema.field(*c).is_nullable()))
        }
    }
}

/// Which joins build one hash table that every thread probes (`CollectLeft`) and which hash both
/// sides by their keys, a table to a thread (`Partitioned`), past DataFusion's sizes:
/// - a side to build of 4 million rows or more is hashed (DataFusion's own rows threshold, `config`, which it
///   reads only when a side's bytes are unknown), and one of a million or more unless the side it is probed with
///   is known to have 8 times its rows (`splits`): one thread builds a shared table, and a million rows take it
///   longer than a shuffle of two sides of a size (TPC-H q9's 1.5 million orders, TPC-DS q97's full join of 2.9
///   and 5.8 million), but not than a shuffle of a side 8 times bigger (TPC-DS q78's 2.9 million returns probed
///   with 28.8 million sales);
/// - a join whose rows are then grouped by its keys and nothing else is hashed by them when its side to
///   build has a sixteenth of its other side's rows or more: the grouping then needs no shuffle of its
///   own, and each thread groups its own keys (TPC-H q13 counts 150,000 customers' orders). With fewer
///   keys, grouping first leaves little to move;
/// - a semi or anti join that only looks its keys up in a big table, many times over (`probed`), where the scan of its other
///   side can't look them up itself (`kept_keys`): that drops the rows before any is hashed, and needs one table's keys.
///
/// An inner join that would be hashed for its side to build, where its other side is small enough to share, is turned
/// instead: it builds one table of the other side (`turns`). DataFusion builds on the side of fewer bytes, so a narrow
/// side of many rows is built over a wide side of fewer, then hashed for its rows: TPC-DS q38 at SF10 built a year of
/// web sales, 1.44 million rows of a key and a date, and shuffled them and 500,000 customers with their names. Built
/// on the customers, every thread probes one table, and neither side moves.
///
/// Never a HAVING's few groups (`HavingBuilds`: their estimate is the whole table's), a NOT IN
/// (null-aware: one table sees every NULL), or a spread query's slices, whose exchanges are the spread
/// analysis's (a broadcast side hashed would cross the network).
#[derive(Debug)]
struct SharedBuilds;

impl SharedBuilds {
    /// Whether a side to build of `build` rows is hashed rather than shared: from `most` rows always, and from a
    /// quarter of it unless the side it is probed with is known to have `probe` rows, 8 times its own or more. At SF10
    /// on 4 cores (11-09, main 43359c6; 128 MB and 4 million rows against 32 MB and 1 million before, interleaved runs):
    /// TPC-DS 83.9 s to 77.7 s, q23 6.2 to 3.2 s, q78 6.0 to 4.0, q64 2.7 to 1.9; TPC-H 19.9 to 19.6 s. Shared
    /// regardless of the other side, q97 and q75 ran 10-20% slower.
    fn splits(build: usize, probe: Option<usize>, most: usize) -> bool {
        build >= most || (build >= most / 4 && !probe.is_some_and(|probe| probe >= 8 * build))
    }

    /// Whether an inner join hashed for its side to build of `build` rows builds on its other side instead, one table that
    /// every thread probes: when that side of `probe` rows is one `splits` would share, built on, and DataFusion would
    /// collect it (under its bytes, `bytes`, or with none known, its rows: `config`'s thresholds). Never on a side with a
    /// join under it (`unbounded`): its estimate can be far under its rows, and one thread would build them all (12-13 audit
    /// L7). A scan's and a filter's are at most their input's, as #1635's turns measured them (q38's customers).
    fn turns(j: &HashJoinExec, build: usize, probe: Option<usize>, bytes: Option<usize>, config: &ConfigOptions) -> bool {
        let (most, most_bytes) = (config.optimizer.hash_join_single_partition_threshold_rows, config.optimizer.hash_join_single_partition_threshold);
        *j.join_type() == JoinType::Inner
            && !j.null_aware
            && probe.is_some_and(|probe| !Self::splits(probe, Some(build), most) && bytes.map_or(probe < most, |bytes| bytes < most_bytes))
            && !unbounded(j.right())
    }
}

impl PhysicalOptimizerRule for SharedBuilds {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::aggregates::AggregateMode;
        let most = config.optimizer.hash_join_single_partition_threshold_rows;
        if most == 0 {
            return Ok(plan); // (with no threshold every join already hashes both sides)
        }
        if spread(&plan) {
            return crate::spmd::hashed_big(plan, config); // (a side sent to every node: there by what it costs to move)
        }
        execs_down(plan, &mut |p| {
            if let Some(a) = p.downcast_ref::<AggregateExec>() {
                let single = matches!(a.mode(), AggregateMode::Partial) && a.group_expr().is_single(); // (a `Single` one gathers its rows first)
                let groups: Option<Vec<usize>> = a.group_expr().expr().iter().map(|(e, _)| e.downcast_ref::<PhysicalColumn>().map(|c| c.index())).collect();
                let input = match groups {
                    Some(groups) if single && !groups.is_empty() => grouped(a.input(), &groups)?,
                    _ => None,
                };
                return match input {
                    Some(input) => Ok(Transformed::yes(replace_children_if_necessary(p.clone(), vec![input])?)),
                    None => Ok(Transformed::no(p)),
                };
            }
            let Some(j) = p.downcast_ref::<HashJoinExec>().filter(|j| hashable(j)) else { return Ok(Transformed::no(p)) };
            let (build, probe) = (rows(j.left()), rows(j.right()));
            match build.filter(|&n| Self::splits(n, probe, most)) {
                Some(n) if Self::turns(j, n, probe, bytes(j.right()), config) => Ok(Transformed::yes(j.swap_inputs(datafusion::physical_plan::joins::PartitionMode::CollectLeft)?)),
                Some(_) => Ok(Transformed::yes(partitioned(j)?)),
                None if probed(j) && !crate::kept_keys::pays(&p, config)? => Ok(Transformed::yes(partitioned(j)?)),
                None => Ok(Transformed::no(p)),
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "shared_builds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The fewest rows a join's built side has for the join to be hashed so that the GROUP BY above it needn't be (`grouped`). Fewer are one
/// table in a moment, and its other side, thought to be as few, may be most of a big table: a view's one changed group was a row beside
/// 50,000 by an estimate of a few, and each of them went through an exchange that held them.
const SMALL_BUILD: usize = 1_000;

/// `p` with the join it reads (through projections and filters) hashed by its keys, when `columns` of
/// `p`'s rows are those keys and nothing else, and its sides aren't too far apart (`SharedBuilds`).
fn grouped(p: &Arc<dyn ExecutionPlan>, columns: &[usize]) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let through = |projection: &Option<datafusion::physical_expr::projection::ProjectionRef>| match projection {
        Some(kept) => columns.iter().map(|&c| kept[c]).collect(),
        None => columns.to_vec(),
    };
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        let near = matches!((rows(j.left()), rows(j.right())), (Some(build), Some(probe)) if build >= SMALL_BUILD && build >= probe / 16);
        return Ok(match hashable(j) && near && keyed(j, &through(&j.projection)) {
            true => Some(partitioned(j)?),
            false => None,
        });
    }
    let below: Option<Vec<usize>> = if let Some(projection) = p.downcast_ref::<ProjectionExec>() {
        columns.iter().map(|&c| projection.expr()[c].expr.downcast_ref::<PhysicalColumn>().map(|c| c.index())).collect()
    } else {
        p.downcast_ref::<FilterExec>().map(|f| through(f.projection()))
    };
    let Some(below) = below else { return Ok(None) };
    match grouped(p.children()[0], &below)? {
        Some(input) => Ok(Some(replace_children_if_necessary(p.clone(), vec![input])?)),
        None => Ok(None),
    }
}

/// Are `columns` of a hash join's rows (before its projection) its keys, one for each, on a side its
/// rows would be hashed by? (An inner join's keys are either side's: they are equal.)
fn keyed(j: &HashJoinExec, columns: &[usize]) -> bool {
    let left = j.left().schema().fields().len();
    let index = |e: &Arc<dyn PhysicalExpr>| e.downcast_ref::<PhysicalColumn>().map(|c| c.index());
    let keys: Vec<Vec<usize>> = j
        .on()
        .iter()
        .map(|(l, r)| match j.join_type() {
            JoinType::Inner => [index(l), index(r).map(|r| left + r)].into_iter().flatten().collect(),
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => index(l).into_iter().collect(),
            JoinType::Right => index(r).map(|r| left + r).into_iter().collect(),
            JoinType::RightSemi | JoinType::RightAnti => index(r).into_iter().collect(),
            _ => vec![],
        })
        .collect();
    columns.len() == keys.len() && keys.iter().all(|k| k.iter().any(|c| columns.contains(c))) && columns.iter().all(|c| keys.iter().any(|k| k.contains(c)))
}

/// Does a semi or anti join probe a table of 50,000 rows or more with a million rows or more, and
/// check nothing of a match but its keys? Each row of its other side then looks the table up and
/// keeps nothing of it, and a table a thread is faster than one every thread probes: TPC-H q4's
/// 58,000 orders, probed by 3.8 million lineitems, a tenth faster. A join that checks a filter for
/// each match keeps DataFusion's choice: hashed, q21's two were 12% slower.
fn probed(j: &HashJoinExec) -> bool {
    matches!(j.join_type(), JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi | JoinType::RightAnti)
        && j.filter().is_none()
        && matches!((rows(j.left()), rows(j.right())), (Some(build), Some(probe)) if build >= 50_000 && probe >= 1_000_000)
}

/// Does a join build one shared table that it may build a table a thread instead (`SharedBuilds`)?
fn hashable(j: &HashJoinExec) -> bool {
    use datafusion::physical_plan::joins::PartitionMode;
    *j.partition_mode() == PartitionMode::CollectLeft && !j.null_aware && !few(j.left()) && !having(j.left())
}

fn partitioned(j: &HashJoinExec) -> Result<Arc<dyn ExecutionPlan>> {
    j.builder().with_partition_mode(datafusion::physical_plan::joins::PartitionMode::Partitioned).build_exec()
}

/// What DataFusion expects of `p`.
pub(crate) fn statistics(p: &Arc<dyn ExecutionPlan>) -> Option<Arc<datafusion::common::Statistics>> {
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    StatisticsContext::new().compute(p.as_ref(), &StatisticsArgs::new()).ok()
}

/// The rows DataFusion expects of `p`.
pub(crate) fn rows(p: &Arc<dyn ExecutionPlan>) -> Option<usize> { statistics(p)?.num_rows.get_value().copied() }

/// The bytes DataFusion expects of `p`.
fn bytes(p: &Arc<dyn ExecutionPlan>) -> Option<usize> { statistics(p)?.total_byte_size.get_value().copied() }

/// How many values the columns `keys` have together in rows of `of`, at most; None where one's aren't known.
pub(crate) fn values(keys: &[Arc<dyn PhysicalExpr>], of: &datafusion::common::Statistics) -> Option<usize> {
    let of = |k: &Arc<dyn PhysicalExpr>| of.column_statistics.get(k.downcast_ref::<PhysicalColumn>()?.index())?.distinct_count.get_value().copied();
    keys.iter().try_fold(1usize, |n, k| Some(n.saturating_mul(of(k)?.max(1))))
}

/// A recursive query runs its recursive term again on every iteration, and a hash join in that term
/// builds its table on the side DataFusion's sizes pick. The work table has no statistics, so they can
/// pick the side that doesn't read it, and the table was built again each time: a reach query over 1 M
/// edges built 1 M rows 320 times on a deep graph (3.9 s; 0.35 s with the work table built, DuckDB 2.0
/// 0.16 s). On a shallow graph of six iterations it was 0.201 s, and 0.065 s (DuckDB 0.10 s).
///
/// So a hash join in a recursive term is swapped when its build side doesn't read the work table, its
/// probe side does, its build side is estimated at 100,000 rows or more, and its inputs can swap (not a
/// NOT IN). A small build side takes a couple of milliseconds to build, so DataFusion keeps the sides
/// it picked for it. The swap keeps the join's mode: a CollectLeft join builds the work table once per
/// iteration and probes the big table where it lies, with no shuffle of it (`SET
/// datafusion.optimizer.join_reordering = false` builds on the work table too, but hashes the big table
/// across the threads on every iteration: 1.37 s on the deep graph).
#[derive(Debug)]
struct RecursiveBuilds;

impl PhysicalOptimizerRule for RecursiveBuilds {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        execs_up(plan, &mut |p| {
            let Some(r) = p.downcast_ref::<RecursiveQueryExec>() else { return Ok(Transformed::no(p)) };
            // (only the recursive term: the static one runs once, and keeps the sides DataFusion gave it)
            let term = execs_down(r.recursive_term().clone(), &mut |t| {
                let Some(j) = t.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(t)) };
                if !work_probed(j)? {
                    return Ok(Transformed::no(t));
                }
                Ok(Transformed::yes(j.swap_inputs(*j.partition_mode())?))
            })?;
            if !term.transformed {
                return Ok(Transformed::no(p));
            }
            // (RecursiveQueryExec's own rebuild gives its work table to the term's WorkTableExec again)
            let children = vec![Arc::clone(r.static_term()), term.data];
            Ok(Transformed::yes(replace_children_if_necessary(p.clone(), children)?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "recursive_builds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Does a hash join of a recursive term probe with the work table and build on a side that doesn't
/// read it, on a build side of 100,000 rows or more, and can its inputs swap (`RecursiveBuilds`)?
fn work_probed(j: &HashJoinExec) -> Result<bool> {
    let reads_work = |p: &Arc<dyn ExecutionPlan>| any_exec(p, &mut |p| p.is::<WorkTableExec>());
    Ok(j.join_type().supports_swap() && !j.null_aware && !reads_work(j.left()) && reads_work(j.right()) && rows(j.left()).is_some_and(|n| n >= 100_000))
}

/// `x IN (SELECT k … GROUP BY k HAVING …)`: the few groups a HAVING keeps are the hash table, the
/// table probes it, and the rows that pass are few too, so a join above them builds on them whole
/// rather than shuffling its other side. (Statistics can't tell how many groups a HAVING keeps:
/// DataFusion takes all of them, so it built on the table instead, 1.5 million orders for 57 keys,
/// and once a table's ranges said each order has its customer, shuffled 6 million lineitems to
/// join the 57 orders' customers.)
#[derive(Debug)]
struct HavingBuilds;

impl PhysicalOptimizerRule for HavingBuilds {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::joins::PartitionMode;
        execs_up(plan, &mut |p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
            if matches!(j.join_type(), JoinType::LeftSemi | JoinType::LeftAnti) && !j.null_aware && having(j.right()) && !having(j.left()) || lists_its_subquery(j) {
                return Ok(Transformed::yes(j.swap_inputs(*j.partition_mode())?));
            }
            if *j.join_type() != JoinType::Inner || *j.partition_mode() != PartitionMode::Partitioned {
                return Ok(Transformed::no(p));
            }
            if few(j.left()) {
                return Ok(Transformed::yes(j.builder().with_partition_mode(PartitionMode::CollectLeft).build_exec()?));
            }
            if few(j.right()) {
                return Ok(Transformed::yes(j.swap_inputs(PartitionMode::CollectLeft)?));
            }
            Ok(Transformed::no(p))
        })
        .data()
    }

    fn name(&self) -> &str {
        "having_builds"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Is it a NOT IN's join that builds on the table where its subquery has fewer rows? DataFusion never turns one: its joins
/// knew a NULL among the subquery's rows only as they probed. Ours do as they build too (`null_aware` of a RightAnti), so
/// that the table's rows go by the subquery's: 6 million lineitems beside 1,500 suppliers took 287 ms, and their keys' memory.
/// A side that a HAVING keeps few rows of stays the one built on: its estimate is all of the groups' (`having`).
fn lists_its_subquery(j: &HashJoinExec) -> bool {
    let turns = j.null_aware && *j.join_type() == JoinType::LeftAnti && j.filter().is_none();
    turns && !having(j.left()) && !few(j.left()) && rows(j.right()).zip(rows(j.left())).is_some_and(|(asked, all)| asked < all)
}

/// Does `p` give only the rows a HAVING's semi join let through (`having`), joined to no more than
/// one row each (DataFusion's estimate of a join no bigger than that side's, as far as `over` lets
/// an estimate be off)?
fn few(p: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        return match j.join_type() {
            JoinType::LeftSemi => having(j.right()) || few(j.left()),
            JoinType::RightSemi => having(j.left()) || few(j.right()),
            JoinType::Inner => [j.left(), j.right()].into_iter().any(|side| few(side) && matches!((rows(p), rows(side)), (Some(out), Some(rows)) if out as f64 <= rows as f64 * over())),
            _ => false,
        };
    }
    let passes = p.downcast_ref::<FilterExec>().is_some() || p.downcast_ref::<ProjectionExec>().is_some() || p.downcast_ref::<CoalescePartitionsExec>().is_some() || p.downcast_ref::<RepartitionExec>().is_some() || p.is::<crate::held::LeanExec>();
    match p.children()[..] {
        [c] if passes => few(c),
        _ => false,
    }
}

/// How much bigger than a side DataFusion's estimate of a join may be and still say one row each: the estimate divides by
/// a key's distinct count, and a column's sketch can count three standard errors under (`sketch::error`), a fifth, which
/// lifts the estimate by a quarter. TPC-H q18's 150,000 customers counted 137,550: its orders' join looked 9% bigger than
/// its orders, so its lineitem build was hashed apart rather than shared, 12-17% slower (#1900's sketch, 12-20).
fn over() -> f64 {
    1.0 / (1.0 - 3.0 * crate::sketch::error())
}

/// Does `p` hold a join (a cross product's too) or an unnest, whose rows its inputs' don't bound: its estimate may then be any
/// number under them (`SharedBuilds::turns`).
fn unbounded(p: &Arc<dyn ExecutionPlan>) -> bool {
    let name = p.name();
    name.contains("Join") || name == "UnnestExec" || p.children().into_iter().any(unbounded)
}

/// Is `p` the groups a HAVING filter kept (under projections and repartitioning)?
fn having(p: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(f) = p.downcast_ref::<FilterExec>() {
        if f.input().downcast_ref::<AggregateExec>().is_some() {
            return true;
        }
    }
    match p.children()[..] {
        [c] if p.downcast_ref::<AggregateExec>().is_none() => having(c),
        _ => false,
    }
}

/// `x IN (SELECT k … GROUP BY k HAVING …)` filters the one table `x` comes from, so it runs on
/// that table, before the joins: like a WHERE filter would, rather than after the joins have
/// multiplied its rows (TPC-H q18 joins 57 orders instead of 6 million lineitems). Always for
/// subqueries that reduce their input (an aggregate or a limit); any other only onto a table no
/// bigger than what it is joined to, one its keys cut to fewer rows than that (`cuts`), or one that
/// join cuts none of (`first`): a semi join against a big table is better left after the joins that
/// shrink its other side. Through a projection that passes the columns it reads as they are, only by
/// such a cut: the keys `GroupOnlyJoined` puts over a grouping's joins go down them too. TPC-DS q64's
/// `cs_ui` joined all 1.4 million catalog returns to 14 million catalog sales before its 72 items
/// kept 1 thousand of them, at each of its two uses, and a spread query sent the returns whole to
/// every node for it (74 MB on 3 nodes, 12-05).
/// Before the join order is chosen, which then knows the table is cut (`size`).
#[derive(Debug)]
struct SemiJoinDown;

impl OptimizerRule for SemiJoinDown {
    fn name(&self) -> &str {
        "semi_join_down"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(semi) = &plan else { return Ok(Transformed::no(plan)) };
        // Written either way round: the subquery's rows (`set`) and the table they filter (`outer`).
        let (set, outer, on, anti) = match semi.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => (&semi.right, &semi.left, semi.on.iter().map(|(l, r)| (r.clone(), l.clone())).collect::<Vec<_>>(), semi.join_type == JoinType::LeftAnti),
            JoinType::RightSemi | JoinType::RightAnti => (&semi.left, &semi.right, semi.on.clone(), semi.join_type == JoinType::RightAnti),
            _ => return Ok(Transformed::no(plan)),
        };
        // (through a projection that passes on, as they are, the columns it reads)
        let (passed, outer) = match outer.as_ref() {
            LogicalPlan::Projection(p) => (Some(p), &p.input),
            _ => (None, outer),
        };
        let LogicalPlan::Join(inner) = outer.as_ref() else { return Ok(Transformed::no(plan)) };
        if semi.null_aware || on.is_empty() || inner.join_type != JoinType::Inner {
            return Ok(Transformed::no(plan));
        }
        // The outer columns it reads, and the side of the inner join that has them all.
        let mut used = HashSet::new();
        on.iter().for_each(|(_, o)| used.extend(o.column_refs()));
        if let Some(f) = &semi.filter {
            used.extend(f.column_refs().into_iter().filter(|c| !set.schema().has_column(c)));
        }
        if passed.is_some_and(|p| !used.iter().all(|&c| p.expr.iter().any(|e| matches!(e, Expr::Column(x) if x == c)))) {
            return Ok(Transformed::no(plan));
        }
        let owns = |p: &LogicalPlan| used.iter().all(|c| p.schema().has_column(c));
        // Below it, the subquery's rows are the hash table (the left input, built first) that the table probes.
        let below = |side: &Arc<LogicalPlan>| -> Result<Arc<LogicalPlan>> {
            let t = if anti { JoinType::RightAnti } else { JoinType::RightSemi };
            Ok(Arc::new(LogicalPlan::Join(Join::try_new(set.clone(), side.clone(), on.clone(), semi.filter.clone(), t, semi.join_constraint, semi.null_equality, false)?)))
        };
        let (mine, other) = match (owns(&inner.left), owns(&inner.right)) {
            (true, _) => (&inner.left, &inner.right),
            (_, true) => (&inner.right, &inner.left),
            _ => return Ok(Transformed::no(plan)),
        };
        // Any other set goes down only onto the smaller side: a table it filters before the joins
        // read it (TPC-DS q58's one week of dates: 0.8 s, DuckDB 0.05 s), not the big one whose rows
        // the joins above cut first.
        let reduced = any_own_step(set, &mut |p| match p {
            LogicalPlan::Sort(s) => s.fetch.is_some(), // (a LIMIT over a sort is the sort's own)
            p => matches!(p, LogicalPlan::Aggregate(_) | LogicalPlan::Limit(_)),
        });
        let kept = |m: &Size| m.share_in(size(set)?.rows, on.iter().map(|(_, x)| x));
        // (a side its keys cut to fewer rows than the other side's. Keys of a table and its filters alone, whose rows `size`
        // counts by the filters' share: a join's or a grouping's rows it guesses, and TPC-DS q10's customers who bought, store
        // sales of four months, it counted as 120)
        let cuts = |m: &Size, o: &Size| !anti && filtered_table(set) && kept(m).is_some_and(|k| m.rows as f64 * k <= o.rows as f64);
        // (through a projection, only a cut: a join's own size, the bigger of its sides', is no measure of what its
        // filtered side keeps, and TPC-DS q10's customers who bought, sent down onto the half million customers before the
        // county filter of their addresses kept 6 thousand, were 1.2x as slow on one node; q30, q32 and q92 likewise)
        let sizes = size(mine).zip(size(other));
        // (or keys that cut some, before a join with a table that cuts none, having a row for each value of its key: TPC-DS q14's
        // `cross_items` looked up the brands of all 2.9 million store sales, then kept its three years' 1.6 million)
        let whole = |m: &Size, o: &Size| match &inner.on[..] {
            [(l, r)] => inner.filter.is_none() && filtered_table(other) && m.share_in(o.rows, [if Arc::ptr_eq(mine, &inner.left) { l } else { r }].into_iter()) == Some(1.0),
            _ => false,
        };
        let first = |m: &Size, o: &Size| !anti && on.len() == 1 && whole(m, o) && kept(m).is_some_and(|k| k < 1.0);
        let by_size = passed.is_none() && (reduced || sizes.as_ref().is_some_and(|(a, b)| a.rows <= b.rows));
        if !by_size && !sizes.as_ref().is_some_and(|(a, b)| cuts(a, b) || first(a, b)) {
            return Ok(Transformed::no(plan));
        }
        let (left, right) = match Arc::ptr_eq(mine, &inner.left) {
            true => (below(&inner.left)?, inner.right.clone()),
            false => (inner.left.clone(), below(&inner.right)?),
        };
        let j = LogicalPlan::Join(Join::try_new(left, right, inner.on.clone(), inner.filter.clone(), inner.join_type, inner.join_constraint, inner.null_equality, inner.null_aware)?);
        Ok(Transformed::yes(match passed {
            Some(p) => LogicalPlan::Projection(Projection::try_new(p.expr.clone(), Arc::new(j))?),
            None => j,
        }))
    }
}

/// Is `p` a table, or a table's filtered rows (under projections and aliases)?
fn filtered_table(p: &LogicalPlan) -> bool {
    match p {
        LogicalPlan::SubqueryAlias(a) => filtered_table(&a.input),
        LogicalPlan::Projection(p) => filtered_table(&p.input),
        LogicalPlan::Filter(f) => filtered_table(&f.input),
        LogicalPlan::TableScan(_) => true,
        _ => false,
    }
}

/// An inner join that reads nothing of a LEFT JOIN's padded side runs before it: `(a LEFT JOIN b)
/// JOIN c ON a.x = c.y` is `(a JOIN c) LEFT JOIN b`, and the inner joins are the ones that cut rows.
/// As written, TPC-DS q80 matched every store sale to its returns before one month of dates kept a
/// twelfth of them (3.4 s; DuckDB 0.08 s), and `JoinOrder` couldn't see past the outer join to
/// order the inner ones.
#[derive(Debug)]
struct OuterLast;

impl OptimizerRule for OuterLast {
    fn name(&self) -> &str {
        "outer_last"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(j) = &plan else { return Ok(Transformed::no(plan)) };
        if j.join_type != JoinType::Inner {
            return Ok(Transformed::no(plan));
        }
        let was = Arc::new(plan);
        let now = lifted(was.clone())?;
        if Arc::ptr_eq(&now, &was) {
            drop(now);
            return Ok(Transformed::no(Arc::unwrap_or_clone(was)));
        }
        let schema = Arc::clone(was.schema());
        Ok(Transformed::yes(LogicalPlan::Projection(Projection::new_from_schema(now, schema)))) // (the columns as the query had them)
    }
}

/// An outer join made inner where a join above it, on a column of its padded side, drops the rows
/// it pads with NULLs anyway. DataFusion's own rule sees only a WHERE that stays a filter right
/// above the join. TPC-DS q93's `store_sales LEFT JOIN store_returns …, reason WHERE sr_reason_sk =
/// r_reason_sk` is a join's key once planned, and stayed outer (one node 0.84 s; inner, 0.33 s);
/// q05's `web_returns LEFT JOIN web_sales` meets `web_site` on `ws_web_site_sk` through a UNION ALL
/// and a subquery, and three nodes shuffled its 7.2 M web sales (125 MB) to find the few returned
/// (inner, 1 MB). No filter is added: DataFusion's `filter_null_join_keys` makes the same joins
/// inner by an `IS NOT NULL` on every join key, and made q22 5.6 and q04 2.8 times slower (12-06).
#[derive(Debug)]
struct NullsDropped;

impl OptimizerRule for NullsDropped {
    fn name(&self) -> &str {
        "nulls_dropped"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None // (from the top: what drops a NULL above says which joins below it make inner)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        // (`dropped` changes only an outer join's type, and walks only inputs: a plan with none is handed back unwalked)
        if !any_own_step(&plan, &mut |p| matches!(p, LogicalPlan::Join(j) if matches!(j.join_type, JoinType::Left | JoinType::Right | JoinType::Full))) {
            return Ok(Transformed::no(plan));
        }
        dropped(plan, &HashSet::new())
    }
}

/// `plan` with each outer join whose padded side has a column in `nulls` (a column whose NULLs
/// something above drops: an inner join's key) made inner, or one-sided where only one side's are.
/// What drops a row above drops every row made of it, through the nodes that make each row of one
/// row below them (a projection's columns, a filter, a subquery's names, a UNION ALL's inputs, an
/// inner join's sides, an outer join's kept side) — never through one that counts, ranks, groups
/// or cuts rows (a LIMIT, or a sort's that keeps its first rows: without the padded rows, others
/// would take their places).
fn dropped(plan: LogicalPlan, nulls: &HashSet<Column>) -> Result<Transformed<LogicalPlan>> {
    let of = |schema: &DFSchema| nulls.iter().filter(|c| schema.has_column(c)).cloned().collect::<HashSet<_>>();
    let by_place = |out: &DFSchema, input: &DFSchema| out.columns().into_iter().zip(input.columns()).filter(|(o, _)| nulls.contains(o)).map(|(_, i)| i).collect::<HashSet<_>>();
    let mut join_type = None;
    let below: Vec<HashSet<Column>> = match &plan {
        LogicalPlan::Join(j) => {
            let (mut left, mut right) = (of(j.left.schema()), of(j.right.schema()));
            let now = match crate::asof::marked(j) {
                true => j.join_type, // (an as-of join's padded rows are its answer: `asof::KeepOuter`)
                false => datafusion::optimizer::eliminate_outer_join::eliminate_outer(j.join_type, !left.is_empty(), !right.is_empty()),
            };
            join_type = Some(now).filter(|&t| t != j.join_type);
            if now == JoinType::Inner && j.null_equality == NullEquality::NullEqualsNothing {
                for (l, r) in &j.on {
                    left.extend(l.try_as_col().cloned());
                    right.extend(r.try_as_col().cloned());
                }
            }
            match now {
                JoinType::Inner => vec![left, right],
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => vec![left, HashSet::new()],
                JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => vec![HashSet::new(), right],
                JoinType::Full => vec![],
            }
        }
        LogicalPlan::Projection(p) => {
            let picked = p.schema.columns().into_iter().zip(&p.expr).filter(|(c, _)| nulls.contains(c));
            vec![picked.filter_map(|(_, e)| e.clone().unalias().try_as_col().cloned()).collect()]
        }
        LogicalPlan::SubqueryAlias(a) => vec![by_place(&a.schema, a.input.schema())],
        LogicalPlan::Union(u) => u.inputs.iter().map(|i| by_place(&u.schema, i.schema())).collect(),
        LogicalPlan::Filter(_) => vec![nulls.clone()],
        LogicalPlan::Sort(s) if s.fetch.is_none() => vec![nulls.clone()],
        _ => vec![],
    };
    let mut below = below.into_iter();
    let plan = inputs_mapped(plan, &mut |c| dropped(c, &below.next().unwrap_or_default()))?;
    match join_type {
        // (its schema as it was, its padded side's columns still nullable, as DataFusion's own rule leaves it)
        Some(t) => plan.transform_data(|p| match p {
            LogicalPlan::Join(j) => Ok(Transformed::yes(LogicalPlan::Join(Join { join_type: t, ..j }))),
            p => Ok(Transformed::no(p)),
        }),
        None => Ok(plan),
    }
}

/// `plan`'s inner joins with every LEFT JOIN among their inputs lifted above the ones that read
/// none of its padded side, its columns in another order; `plan` itself when there is none. (An
/// as-of join stays where it is: its plan has a shape of its own.)
fn lifted(plan: Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>> {
    let LogicalPlan::Join(j) = plan.as_ref() else { return Ok(plan) };
    if j.join_type != JoinType::Inner {
        return Ok(plan);
    }
    let (left, right) = (lifted(j.left.clone())?, lifted(j.right.clone())?);
    let used: Vec<&Column> = j.on.iter().flat_map(|(l, r)| [l, r]).chain(&j.filter).flat_map(|e| e.column_refs()).collect();
    let padded = |p: &LogicalPlan| match p {
        LogicalPlan::Join(o) if o.join_type == JoinType::Left && !crate::asof::marked(o) && !used.iter().any(|c| o.right.schema().has_column(c)) => Some(o.clone()),
        _ => None,
    };
    let inner = |l, r| Ok::<_, datafusion::error::DataFusionError>(Arc::new(LogicalPlan::Join(Join::try_new(l, r, j.on.clone(), j.filter.clone(), JoinType::Inner, j.join_constraint, j.null_equality, j.null_aware)?)));
    let (kept, outer) = match (padded(&left), padded(&right)) {
        (Some(o), _) => (inner(o.left.clone(), right)?, o),
        (_, Some(o)) => (inner(left, o.left.clone())?, o),
        _ if Arc::ptr_eq(&left, &j.left) && Arc::ptr_eq(&right, &j.right) => return Ok(plan),
        _ => return inner(left, right),
    };
    let kept = lifted(kept)?; // (a LEFT JOIN under that one goes up too)
    Ok(Arc::new(LogicalPlan::Join(Join::try_new(kept, outer.right, outer.on, outer.filter, JoinType::Left, outer.join_constraint, outer.null_equality, outer.null_aware)?)))
}

/// Inner joins run in the order the query names them, so a query that starts from its biggest
/// table carries those rows through every join after it. This picks the order by what the catalog
/// already knows — each table's row count and each column's range (`query::Pruned::statistics`,
/// from the file and manifest entries, which cost nothing to read) — building the tree one input
/// at a time, each time the one that leaves the fewest rows in flight, from each input in turn,
/// and taking the cheapest of those trees.
///
/// A join's rows are estimated the textbook way — `rows(a) × rows(b) / distinct(key)`, a side
/// whose distinct count nothing knows counting as one row per value, which is what a key usually
/// is. That is what catches the joins that *expand*: TPC-H q5 relates customers to suppliers by
/// nation, 25 values, so every customer meets four hundred suppliers. Keys the query's imply count
/// too (`implied`): with `c_nationkey = s_nationkey` and `s_nationkey = n_nationkey`, customers can
/// meet their nation first, and q5 starts from Asia's five nations instead of a year of orders.
///
/// Two things keep it honest, and they matter more than the search. The order the query wrote is
/// costed the same way, as the tree it is, and kept unless the new one is cheaper — a query that
/// already says it well is left alone. And nothing is reordered unless every input's size is
/// known and every step joins on a key: a tree with a cross join in it is one these estimates say
/// nothing useful about. And because the estimates are bounds rather than counts, the new order
/// has to look a good deal cheaper, not a little (`PONDRA_JOIN_ORDER`: the margin, 2 by default;
/// `0` turns the rule off). `PONDRA_DEBUG_JOIN_ORDER=1` prints both costs of every tree it weighs.
#[derive(Debug)]
struct JoinOrder;

/// How much cheaper the new order has to look before it is taken (`PONDRA_JOIN_ORDER`, 2 by
/// default). The estimates are bounds, not counts, so a small difference between two orders is
/// not a reason to overrule the one the query asked for.
fn margin() -> u64 {
    crate::env::value::<u64>("PONDRA_JOIN_ORDER").max(1)
}

impl OptimizerRule for JoinOrder {
    fn name(&self) -> &str {
        "join_order"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(top) = &plan else { return Ok(Transformed::no(plan)) };
        let (equality, constraint) = (top.null_equality, top.join_constraint);
        // A chain of joins is weighed once, here, and the rule goes on to its inputs: the joins under the topmost one were each
        // taken apart and weighed as a chain of their own, TPC-DS q64's 18 tables 16 times.
        let settled = |plan| -> Result<Transformed<LogicalPlan>> {
            let mapped = below_joins(plan, equality, &mut |p| plans_down(p, &mut |p| self.rewrite(p, config)))?;
            Ok(Transformed { tnr: TreeNodeRecursion::Jump, ..mapped })
        };
        if !flat(top, equality) {
            return Ok(Transformed::no(plan));
        }
        let (mut leaves, mut keys, mut filters) = (vec![], vec![], vec![]);
        flatten(&plan, equality, &mut leaves, &mut keys, &mut filters);
        let written = keys.len();
        keys.extend(implied(&keys, plan.schema()));
        if leaves.len() < 3 {
            return Ok(Transformed::no(plan)); // (two inputs: the build side is chosen by size when it runs)
        }
        let Some(sizes) = leaves.iter().map(size).collect::<Option<Vec<Size>>>() else { return Ok(Transformed::no(plan)) };
        let asked: Vec<usize> = (0..leaves.len()).collect();
        // The greedy order from every input in turn, the cheapest taken: starting from the smallest
        // alone began TPC-DS q72 at its 5 warehouses, then all of the inventory (81 s; DuckDB's
        // order, the sales cut by their dates and demographics first, takes 1 s). Only orders whose
        // every step joins on a key count: a tree with a cross join in it is one these estimates
        // can say nothing useful about.
        // Costed over which inputs each key reads (`reads`), not over schemas built a step at a time:
        // every start's every candidate, in an 18-table query, made q64's planning 0.5 s longer.
        let Some(sides) = reads(&leaves, &keys, plan.schema()) else { return Ok(Transformed::no(plan)) };
        let places = Places::of(&keys);
        let inputs: Vec<Weighed> = sizes.iter().map(|s| places.weighed(s)).collect();
        let on: Vec<Key> = keys.iter().map(|k| places.key(k)).collect();
        // Both costed the same way.
        let mut steps = vec![];
        let Some((_, was)) = as_written(&plan, equality, &places, &mut inputs.iter(), &mut steps) else { return Ok(Transformed::no(plan)) };
        // Counts are trusted more than bounds: where every input's rows are a share a run measured,
        // 1.2 times cheaper is enough (ADR-050 §3).
        let margin = |among: &[usize]| if among.iter().all(|&i| sizes[i].learned) { (margin() as f64).min(1.2) } else { margin() as f64 };
        let several = (1..sides.len()).any(|k| sides[k].is_some_and(|(a, b)| sides[..k].iter().flatten().any(|&s| s == (a, b) || s == (b, a))));
        let cheaper = |among: &[usize], was: u64| best_order(&inputs, &on, &sides, among, several, (was as f64 / margin(among)).ceil() as u64);
        let found = cheaper(&asked, was);
        if crate::env::is_set("PONDRA_DEBUG_JOIN_ORDER") {
            let named: Vec<String> = leaves.iter().zip(&sizes).map(|(l, s)| format!("{} ({} rows{})", l.display(), s.rows, if s.learned { ", learned" } else { "" })).collect();
            let now = match &found {
                Some(order) => format!("{} in the order {:?}", order.last().map_or(0, |s| s.1), order.iter().map(|s| s.0).collect::<Vec<_>>()),
                None => "none much cheaper".to_string(),
            };
            eprintln!("join order: as written {was} rows moved, {now} of {named:?}");
        }
        let deep = left_deep(&plan, equality);
        let Some(mut order) = found.or_else(|| deep.then(|| asked.iter().copied().zip(std::iter::once(0).chain(steps)).collect())) else {
            return Ok(Transformed::no(plan)); // (as written, and a tree of its own: the joins in it are weighed by themselves)
        };
        // The first inputs of a chain may have a much better order among themselves than the best of the whole starts with: that
        // one was picked by its sum, most of which can be the last input's rows.
        for n in (3..order.len()).rev() {
            let among: Vec<usize> = order[..n].iter().map(|s| s.0).collect();
            if let Some(better) = cheaper(&among, order[n - 1].1) {
                order.splice(..n, better);
            }
        }
        let order: Vec<usize> = order.into_iter().map(|s| s.0).collect();
        if deep && order == asked {
            return settled(plan);
        }
        // Rebuilt left-deep in that order: each join takes the keys that connect its input to what
        // is built, and every condition that can be evaluated by then.
        // A key the ones already taken say is left out: TPC-H q17's last join, given the key its
        // part and its subquery imply as well, hashed two columns where one says it all (no array
        // lookup, twice as slow).
        let (mut used, mut equal) = (vec![false; keys.len()], Equal::default());
        let mut left = leaves[order[0]].clone();
        for &i in &order[1..] {
            let right = Arc::new(leaves[i].clone());
            let schema = build_join_schema(left.schema(), right.schema(), &JoinType::Inner)?;
            let mut on = vec![];
            for (k, pair) in connect(&keys, left.schema(), right.schema())? {
                if !std::mem::replace(&mut used[k], true) && !equal.said(&pair.0, &pair.1, &schema) {
                    on.push(pair);
                }
            }
            let (mine, rest) = std::mem::take(&mut filters).into_iter().partition::<Vec<Expr>, _>(|f| f.column_refs().iter().all(|c| schema.has_column(c)));
            filters = rest;
            left = LogicalPlan::Join(Join::try_new(Arc::new(left), right, on, conjunction(mine), JoinType::Inner, constraint, equality, false)?);
        }
        // A key no join could take (one side spanning two inputs joined apart) stays a condition,
        // so nothing is ever dropped; the next pass pushes it back down. An implied one no join
        // took is already said by the written ones.
        filters.extend(keys.iter().zip(&used).take(written).filter(|(_, &u)| !u).map(|((l, r), _)| l.clone().eq(r.clone())));
        let mut left = settled(left)?;
        let schema = Arc::clone(plan.schema());
        if left.data.schema() != &schema {
            left.data = LogicalPlan::Projection(Projection::new_from_schema(Arc::new(left.data), schema)); // (the columns as the query had them)
        }
        if let Some(rest) = conjunction(filters) {
            left.data = LogicalPlan::Filter(Filter::try_new(rest, Arc::new(left.data))?);
            left.tnr = TreeNodeRecursion::Continue; // (a subquery in it is still to be looked at)
        }
        Ok(Transformed { transformed: true, ..left })
    }
}

/// A join tree this rule may take apart: inner joins on equalities, nothing null-aware, all
/// treating nulls alike.
pub(crate) fn flat(j: &Join, equality: NullEquality) -> bool {
    j.join_type == JoinType::Inner && j.join_constraint == JoinConstraint::On && !j.null_aware && j.null_equality == equality
}

/// The tree's inputs, in the order it joins them, with every equi-key and condition it holds.
pub(crate) fn flatten(plan: &LogicalPlan, equality: NullEquality, leaves: &mut Vec<LogicalPlan>, keys: &mut Vec<(Expr, Expr)>, filters: &mut Vec<Expr>) {
    match plan {
        LogicalPlan::Join(j) if flat(j, equality) => {
            let (on, rest) = equalities(j);
            keys.extend(on);
            filters.extend(rest);
            flatten(&j.left, equality, leaves, keys, filters);
            flatten(&j.right, equality, leaves, keys, filters);
        }
        _ => leaves.push(plan.clone()),
    }
}

/// The inputs `flatten` finds in `plan`, each given to `f`, and so is each subquery in the joins' own expressions.
fn below_joins(plan: LogicalPlan, equality: NullEquality, f: &mut PlanStep) -> Result<Transformed<LogicalPlan>> {
    match &plan {
        LogicalPlan::Join(j) if flat(j, equality) => subqueries_mapped(plan, f)?.transform_sibling(|p| inputs_mapped(p, &mut |p| below_joins(p, equality, f))),
        _ => f(plan),
    }
}

/// Whether each join `flatten` takes apart has one input on its right, not a join of several: the inputs' order says the whole tree.
fn left_deep(plan: &LogicalPlan, equality: NullEquality) -> bool {
    let joins = |p: &LogicalPlan| matches!(p, LogicalPlan::Join(j) if flat(j, equality));
    match plan {
        LogicalPlan::Join(j) if joins(plan) => !joins(&j.right) && left_deep(&j.left, equality),
        _ => true,
    }
}

/// `flatten`, through the projections of columns as they are that sit between the joins once they are ordered (TPC-DS
/// q04's customer, joined to its sales below the date's join): for a rule that makes the joins again from the leaves,
/// which then give every column the projections passed on (`eager`).
pub(crate) fn flatten_through(plan: &LogicalPlan, equality: NullEquality, leaves: &mut Vec<LogicalPlan>, keys: &mut Vec<(Expr, Expr)>, filters: &mut Vec<Expr>) {
    match plan {
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) && matches!(p.input.as_ref(), LogicalPlan::Join(j) if flat(j, equality)) => {
            flatten_through(&p.input, equality, leaves, keys, filters)
        }
        LogicalPlan::Join(j) if flat(j, equality) => {
            let (on, rest) = equalities(j);
            keys.extend(on);
            filters.extend(rest);
            flatten_through(&j.left, equality, leaves, keys, filters);
            flatten_through(&j.right, equality, leaves, keys, filters);
        }
        _ => leaves.push(plan.clone()),
    }
}

/// A join's equi-keys — its `on`, and each equality in its condition that pairs a column of
/// either side — and the rest of its condition. Conditions pushed into a join are not keys until
/// the next pass (`extract_equijoin_predicate`), and by then projections sit between the joins and
/// the tree can't be taken apart: TPC-H q21's comma joins under its EXISTS were never reordered.
fn equalities(j: &Join) -> (Vec<(Expr, Expr)>, Vec<Expr>) {
    let (mut keys, mut rest) = (j.on.clone(), vec![]);
    for f in j.filter.iter().flat_map(split_conjunction) {
        let pair = match f {
            Expr::BinaryExpr(b) if b.op == Operator::Eq && j.null_equality == NullEquality::NullEqualsNothing => find_valid_equijoin_key_pair(&b.left, &b.right, j.left.schema(), j.right.schema()).ok().flatten(),
            _ => None,
        };
        match pair {
            Some(pair) => keys.push(pair),
            None => rest.push(f.clone()),
        }
    }
    (keys, rest)
}

/// The keys `keys` imply and don't say: two columns of one type that each equal a third are equal
/// (with NULLs too: a NULL meets nothing, or, where NULLs meet, only NULLs). Only plain columns, a
/// class of at most eight, each pair once, in the order the keys name them, so every node finds
/// the same. A join may then take one of them; the rest are left out, as the written keys hold them.
fn implied(keys: &[(Expr, Expr)], schema: &DFSchema) -> Vec<(Expr, Expr)> {
    let mut equal = Equal::default();
    for (l, r) in keys {
        equal.said(l, r, schema);
    }
    let said = |a: &Column, b: &Column| keys.iter().any(|(l, r)| matches!((l, r), (Expr::Column(x), Expr::Column(y)) if (x == a && y == b) || (x == b && y == a)));
    let mut out = vec![];
    for class in equal.0.iter().filter(|k| k.len() <= 8) {
        for (i, a) in class.iter().enumerate() {
            for b in &class[i + 1..] {
                if !said(a, b) {
                    out.push((Expr::Column(a.clone()), Expr::Column(b.clone())));
                }
            }
        }
    }
    out
}

/// Columns known equal, in classes: two plain columns of one type that a key pairs, and through
/// them every column either is equal to.
#[derive(Default)]
struct Equal(Vec<Vec<Column>>);

impl Equal {
    /// Whether the key `l = r` is said by the ones before it; if not, it is now. A key of anything
    /// but two plain columns of one type is never said.
    fn said(&mut self, l: &Expr, r: &Expr, schema: &DFSchema) -> bool {
        let (Expr::Column(a), Expr::Column(b)) = (l, r) else { return false };
        let (Ok((_, ta)), Ok((_, tb))) = (schema.qualified_field_from_column(a), schema.qualified_field_from_column(b)) else { return false };
        if ta.data_type() != tb.data_type() {
            return false;
        }
        let at = |c: &Column| self.0.iter().position(|k| k.contains(c));
        match (at(a), at(b)) {
            (Some(i), Some(j)) if i == j => return true,
            (Some(i), Some(j)) => {
                let moved = self.0.remove(i.max(j));
                self.0[i.min(j)].extend(moved);
            }
            (Some(i), None) => self.0[i].push(b.clone()),
            (None, Some(j)) => self.0[j].push(a.clone()),
            (None, None) => self.0.push(vec![a.clone(), b.clone()]),
        }
        false
    }
}

/// How big a join input is: its rows, and what the catalog knows of each column, by name (a name is unique within one
/// table; one that two joined tables share keeps only what is true of both: `joined`).
#[derive(Clone, Default)]
pub(crate) struct Size {
    pub(crate) rows: u64,
    learned: bool, // (its rows are a share of its table a run measured: learned.rs)
    columns: Columns,
}

type Columns = std::collections::HashMap<Arc<str>, Known, datafusion::common::hash_utils::RandomState>;

/// What is known of a join input's column.
#[derive(Clone, Copy, Default, Debug)]
struct Known {
    distinct: Option<u64>,     // (no more distinct values than these)
    span: Option<(f64, f64)>,  // (its table's least and greatest value, as numbers: for the table's own filters)
    key: Option<u64>,          // (a value of its own in every row of its table, and how many rows that is: `key_values`)
    bound: Option<(f64, f64)>, // (its table's least and greatest value, kept through joins: `key_values`)
}

impl Known {
    /// What is known of a column of this name once its table is joined to one with `other` of that name, of which `going` rows
    /// each go on.
    fn beside(&self, other: &Known, going: (u64, u64)) -> Known {
        // (a name both have: the smaller, so the join looks no cheaper than it is)
        let distinct = self.distinct.map(|n| n.min(going.0)).into_iter().chain(other.distinct.map(|n| n.min(going.1))).min();
        // (a key's values are still among its table's, and a column's within its table's bounds)
        Known { distinct, span: None, key: of_both(self.key, other.key), bound: of_both(self.bound, other.bound) }
    }
}

impl Size {
    /// What this input and `other` leave, joined on `on`: as `JoinOrder` weighs a join, with what is known of every column.
    fn joined(self, other: Size, on: &[(Expr, Expr)]) -> Size {
        let places = Places::of(on);
        let (a, b, on) = (places.weighed(&self), places.weighed(&other), on.iter().map(|k| places.key(k)).collect::<Vec<_>>());
        let rows = join_rows(&a, &b, &on);
        let going = going_on(&a, &b, &on, rows);
        let (mut columns, none) = (other.columns, Known::default());
        columns.values_mut().for_each(|k| *k = none.beside(k, going));
        for (name, k) in self.columns {
            let theirs = columns.get(&name).copied().unwrap_or_default();
            columns.insert(name, k.beside(&theirs, going));
        }
        Size { rows, learned: false, columns }
    }

    /// The same input cut to `rows` (a filter, or a join that kept some of them).
    fn cut(&self, rows: u64) -> Size {
        let mut cut = Size { rows, learned: false, columns: self.columns.clone() };
        cut.columns.values_mut().for_each(|k| k.distinct = k.distinct.map(|n| n.min(rows)));
        cut
    }

    /// The same rows as `p` names their columns: one under another's name has its own values, not the other's.
    fn named(self, p: &Projection) -> Size {
        fn column(e: &Expr) -> Option<&Column> {
            match e {
                Expr::Column(c) => Some(c),
                Expr::Alias(a) => column(&a.expr),
                _ => None,
            }
        }
        if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) {
            return self;
        }
        let columns = p.expr.iter().zip(p.schema.fields()).filter_map(|(e, f)| Some((f.name().as_str().into(), *self.columns.get(column(e)?.name.as_str())?)));
        Size { columns: columns.collect(), ..self }
    }

    /// The part of its rows a set of `keys` rows keeps, matched on `columns`: what the keys are of a column's values, the one
    /// with the most, for a key's rows match one value of each. `None` where no column's values are known.
    fn share_in<'a>(&self, keys: u64, columns: impl Iterator<Item = &'a Expr>) -> Option<f64> {
        let values = columns.filter_map(|x| match x { Expr::Column(c) => self.known(&c.name).distinct, _ => None }).max();
        values.filter(|&v| v > 0).map(|v| (keys as f64 / v as f64).min(1.0))
    }

    /// A table's size, of its columns' distinct values and their least and greatest, its keys found: the columns whose
    /// distinct values are as many as its rows.
    fn whole<'a>(rows: u64, columns: impl Iterator<Item = (&'a str, Option<u64>, Option<(f64, f64)>)>) -> Size {
        let known = |(name, distinct, span): (&str, Option<u64>, Option<(f64, f64)>)| {
            let key = distinct.filter(|&n| n >= rows && rows > 0);
            (distinct.is_some() || span.is_some()).then(|| (name.into(), Known { distinct, span, key, bound: span }))
        };
        Size { rows, learned: false, columns: columns.filter_map(known).collect() }
    }

    /// What is known of the column of this name.
    fn known(&self, name: &str) -> Known { self.columns.get(name).copied().unwrap_or_default() }

    /// The least and the greatest value of the column of this name, as numbers, by its table's counts.
    pub(crate) fn bound(&self, name: &str) -> Option<(f64, f64)> { self.known(name).bound }

    /// How many groups `keys` may make of it, at most; None where nothing is known of one.
    pub(crate) fn groups(&self, keys: &[Expr]) -> Option<u64> {
        keys.iter().try_fold(1u64, |all, k| Some(all.saturating_mul(self.of(k)?.max(1))))
    }

    /// How many values `e` may hold.
    pub(crate) fn of(&self, e: &Expr) -> Option<u64> {
        match e {
            Expr::Column(c) => self.known(&c.name).distinct,
            Expr::Alias(a) => self.of(&a.expr),
            Expr::Cast(c) => self.of(&c.expr),
            _ => None,
        }
    }
}

/// A join's input as the orders are weighed (`JoinOrder`): its rows, and what is known of each column the keys read, by its
/// place among them (`Places`). Every step weighed asks for some of them and every step taken makes them anew: by name, that was
/// a third of the planning of TPC-DS q64 and its 18 tables.
#[derive(Clone)]
struct Weighed {
    rows: u64,
    columns: Vec<Known>,
}

/// A join key as the orders are weighed: the place of the column each side is, None for any other expression.
type Key = (Option<usize>, Option<usize>);

/// The columns some join keys read, each by name in its place.
struct Places<'a>(std::collections::HashMap<&'a str, usize>);

impl<'a> Places<'a> {
    fn of(keys: &'a [(Expr, Expr)]) -> Places<'a> {
        let mut places = std::collections::HashMap::new();
        for c in keys.iter().flat_map(|(l, r)| [l, r]).flat_map(|e| e.column_refs()) {
            let next = places.len();
            places.entry(c.name.as_str()).or_insert(next);
        }
        Places(places)
    }

    /// The place of the column `e` is, through a name or a cast over it.
    fn at(&self, e: &Expr) -> Option<usize> {
        match e {
            Expr::Column(c) => self.0.get(c.name.as_str()).copied(),
            Expr::Alias(a) => self.at(&a.expr),
            Expr::Cast(c) => self.at(&c.expr),
            _ => None,
        }
    }

    fn key(&self, (l, r): &(Expr, Expr)) -> Key { (self.at(l), self.at(r)) }

    fn weighed(&self, s: &Size) -> Weighed {
        let mut columns = vec![Known::default(); self.0.len()];
        self.0.iter().for_each(|(name, &at)| columns[at] = s.known(name));
        Weighed { rows: s.rows, columns }
    }
}

/// A fact of two sides' columns of one name: the one there is; two that differ (two tables' `id`s) are neither's, rather than
/// one side's taken for the other's.
fn of_both<V: PartialEq>(a: Option<V>, b: Option<V>) -> Option<V> {
    match (a, b) {
        (Some(a), Some(b)) => (a == b).then_some(a),
        (a, b) => a.or(b),
    }
}

/// The two put together, as a join on `on` leaves them. Of each side only the rows whose key the
/// other side has go on (the side with fewer key values has its values among the other's), and
/// none of that side's columns keeps more values than those rows: inventory joined to all of
/// `date_dim` by its 261 dates keeps 261 of the dates' weeks, not all 10,436, and a later join on
/// the week counted as if 2% of inventory met each day of a year (TPC-DS q72).
fn joined(mut a: Weighed, b: &Weighed, on: &[Key], rows: u64) -> Weighed {
    let going = going_on(&a, b, on, rows);
    a.columns.iter_mut().zip(&b.columns).for_each(|(k, other)| *k = k.beside(other, going));
    Weighed { rows, ..a }
}

/// The rows of each side that go on where the two joined on `on` leave `rows`.
fn going_on(a: &Weighed, b: &Weighed, on: &[Key], rows: u64) -> (u64, u64) {
    let (mut met_a, mut met_b) = (1f64, 1f64); // (the share of each side's rows that meets the other)
    for &key in on {
        let (da, db) = key_values(a, b, key);
        (met_a, met_b) = (met_a.min(db / da), met_b.min(da / db));
    }
    let left = |s: &Weighed, met: f64| rows.min((s.rows as f64 * met).ceil() as u64);
    (left(a, met_a), left(b, met_b))
}

/// The distinct values each side of a join key counts. Where one side's column is its table's key (a value of its own
/// in every row: `Known::key`), the other side's values are taken to be among the key's, as a foreign key's are, so they
/// count no more than the key has, unless their least or greatest lies outside the key's (`Known::bound`). Their ranges alone
/// can't say so where the key's values are sparse: TPC-H's 15 million order keys run from 1 to 60 million, so
/// `lineitem`'s order keys counted 60 million values, `orders ⋈ lineitem` looked like 15 million rows rather than 60, and
/// q9 joined them first, before its parts cut `lineitem` to a twentieth (3.9 s against 2.5). Values outside the key's
/// range are not all its (a year's orders, a million keys, against every lineitem's 15 million: 11-08 audit M10), and
/// then they count as they are. So do a demographics table's 1.9 million keys against `customer`'s current ones,
/// which can look like a key (500,000 rows over a span of 1.9 million values, where no sketch counted them) but cover
/// only part of the range (TPC-DS q18, q84). Where either side's bounds are unknown (a renamed or computed column: a CTE's
/// `sr_store_sk AS ctr_store_sk`), the key's count holds, as it did: held back there, TPC-DS q1 and q65 ran a third slower.
fn key_values(a: &Weighed, b: &Weighed, (l, r): Key) -> (f64, f64) {
    let known = |s: &Weighed, at: Option<usize>| at.map_or(Known::default(), |at| s.columns[at]);
    let (l, r) = (known(a, l), known(b, r));
    let outside = |k: &Known, key: &Known| matches!((k.bound, key.bound), (Some((lo, hi)), Some((klo, khi))) if lo < klo || hi > khi);
    let values = |k: &Known, rows: u64, other: &Known| {
        let all = k.distinct.unwrap_or(rows).max(1);
        other.key.filter(|_| !outside(k, other)).map_or(all, |key| all.min(key.max(1))) as f64
    };
    (values(&l, a.rows, &r), values(&r, b.rows, &l))
}

/// How many rows a join of `a` and `b` on `on` leaves: every row of one side meets the rows of the
/// other that share its key, which is `rows(a) × rows(b) / distinct(key)` — the textbook estimate,
/// and the one that catches a join on a column with few values (TPC-H q5 joins customers to
/// suppliers by nation: 25 values, so every customer meets 400 suppliers). A side whose distinct
/// count nothing knows counts as one row per value, which is what a key usually is. A join on
/// several keys counts the one that spreads the rows most, not their product: the keys of a row
/// go together (lineitem's part and supplier are partsupp's key), and multiplied they made TPC-H q9
/// start by joining partsupp to all of lineitem, as if 2,400 rows came out (6 million do).
fn join_rows(a: &Weighed, b: &Weighed, on: &[Key]) -> u64 {
    rows_met(a, b, on.iter().fold(1.0, |most, &key| most_values(most, a, b, key))) // (a cross join's: as if on one value)
}

/// The more of `most` and the values either side of a join key counts.
fn most_values(most: f64, a: &Weighed, b: &Weighed, key: Key) -> f64 {
    let (da, db) = key_values(a, b, key);
    most.max(da).max(db)
}

/// How many rows a join of `a` and `b` leaves whose widest key has so many values.
fn rows_met(a: &Weighed, b: &Weighed, widest: f64) -> u64 {
    let (ra, rb) = (a.rows.max(1) as f64, b.rows.max(1) as f64);
    (ra * rb / widest).max(1.0).min(u64::MAX as f64) as u64
}

/// Which inputs each key's two sides read (a bit an input), for a key every column of which is in
/// exactly one input and that can be hashed; `None` for more than 64 inputs.
fn reads(leaves: &[LogicalPlan], keys: &[(Expr, Expr)], all: &DFSchema) -> Option<Vec<Option<(u64, u64)>>> {
    use datafusion::logical_expr::ExprSchemable;
    if leaves.len() > 64 {
        return None;
    }
    let side = |e: &Expr| -> Option<u64> {
        let mut bits = 0u64;
        for c in e.column_refs() {
            let mut whose = leaves.iter().enumerate().filter(|(_, l)| l.schema().has_column(c)).map(|(n, _)| n);
            let (Some(n), None) = (whose.next(), whose.next()) else { return None };
            bits |= 1 << n;
        }
        (bits != 0).then_some(bits)
    };
    Some(keys.iter().map(|(l, r)| Some((side(l)?, side(r)?)).filter(|_| l.get_type(all).is_ok_and(|t| can_hash(&t)))).collect())
}

/// The keys that join one more input to the inputs in `built`: which input that is, and the key written (built side, its side), as
/// `connect` finds them in the schemas.
fn joining<'a>(keys: &'a [Key], sides: &'a [Option<(u64, u64)>], built: u64) -> impl Iterator<Item = (usize, Key)> + 'a {
    let one = move |side: u64| (side & built == 0 && side.is_power_of_two()).then(|| side.trailing_zeros() as usize);
    keys.iter().zip(sides).filter_map(move |(&(l, r), side)| match (*side)? {
        (a, b) if a & !built == 0 => one(b).map(|i| (i, (l, r))),
        (a, b) if b & !built == 0 => one(a).map(|i| (i, (r, l))),
        _ => None,
    })
}

/// The rows a join on so many `keys` that is thought to leave `rows` of `built` ones is weighed by beside the other steps. One on several
/// keys is counted by the widest of them (`join_rows`), which is the most it can leave: a sale's returns share its ticket and
/// its item, so of 260,000 sales 9,500 had one, where the tickets alone say 310,000. So where it looks like twice the rows
/// or fewer it counts as one that leaves them as they are, and goes before those that do: joined first, the names of the sales' items
/// went through the returns' join with every sale (TPC-DS q25).
fn at_most(rows: u64, built: u64, keys: usize) -> u64 {
    if keys > 1 && rows / 2 <= built { rows.min(built) } else { rows }
}

/// An order to join some inputs in, each with what the steps down to it cost: the rows every one of them leaves, added up.
type Steps = Vec<(usize, u64)>;

/// The cheapest order of the inputs `among` that `cheapest` finds, begun from each of them in turn; None where none costs less than `under`.
fn best_order(inputs: &[Weighed], keys: &[Key], sides: &[Option<(u64, u64)>], among: &[usize], several: bool, under: u64) -> Option<Steps> {
    let mut starts = among.to_vec();
    starts.sort_by_key(|&i| (inputs[i].rows, i)); // (ties: the smallest first)
    let cost = |order: &Steps| order.last().map_or(0, |s| s.1);
    let search = |sooner: bool| {
        starts.iter().fold(None, |best: Option<Steps>, &first| {
            let most = best.as_ref().map_or(under, cost);
            cheapest(inputs, keys, sides, (first, &starts), most, sooner).or(best)
        })
    };
    let best = search(false);
    // (the joins on several keys sooner: TPC-DS q25 and q85; less than a tenth cheaper is no more than the estimates' own error, and
    // q29 started from its sales' month in place of its returns' for 0.3%)
    let most = best.as_ref().map_or(under, cost) as f64;
    several.then(|| search(true)).flatten().filter(|s| cost(s) as f64 * 1.1 <= most).or(best)
}

/// The order to join the inputs in, starting from `first`, each time the one of the others that leaves the
/// fewest rows. None where a step has nothing to join on (a cross join the query asked for: not an order worth
/// trusting), or once it costs `most` or more. With `sooner`, a join on several keys is weighed by what it surely leaves (`at_most`).
fn cheapest(inputs: &[Weighed], keys: &[Key], sides: &[Option<(u64, u64)>], (first, others): (usize, &[usize]), most: u64, sooner: bool) -> Option<Steps> {
    let mut todo: Vec<usize> = others.iter().copied().filter(|&i| i != first).collect();
    let (mut order, mut built, mut mask, mut cost) = (vec![(first, 0)], inputs[first].clone(), 1u64 << first, 0u64);
    let mut met = vec![(0usize, 1f64); inputs.len()];
    while !todo.is_empty() {
        // (one pass over the keys for every input still to come: how many join it to what is built, and the values of the widest)
        met.fill((0, 1.0));
        for (i, key) in joining(keys, sides, mask) {
            met[i] = (met[i].0 + 1, most_values(met[i].1, &built, &inputs[i], key));
        }
        let weight = |rows: u64, keys: usize| if sooner { (at_most(rows, built.rows, keys), keys == 1) } else { (rows, false) };
        let steps = todo.iter().enumerate().filter(|(_, &i)| met[i].0 > 0).map(|(at, &i)| (at, rows_met(&built, &inputs[i], met[i].1), met[i].0));
        let (_, at, rows) = steps.map(|(at, rows, keys)| (weight(rows, keys), at, rows)).min()?;
        cost = cost.saturating_add(rows);
        if cost >= most {
            return None;
        }
        let i = todo.remove(at);
        let on: Vec<Key> = joining(keys, sides, mask).filter(|(j, _)| *j == i).map(|(_, key)| key).collect();
        (built, mask) = (joined(built, &inputs[i], &on, rows), mask | 1 << i);
        order.push((i, cost));
    }
    Some(order)
}

/// What the tree as the query wrote it costs, and how big its result is — the shape it has, which
/// may be deeper than left-deep. The order this rule picks has to beat this to be worth it. (`inputs`:
/// in the order `flatten` finds them. `steps`: each join's cost with those under it, the lowest first.)
fn as_written(plan: &LogicalPlan, equality: NullEquality, places: &Places, inputs: &mut std::slice::Iter<Weighed>, steps: &mut Vec<u64>) -> Option<(Weighed, u64)> {
    let j = match plan {
        LogicalPlan::Join(j) if flat(j, equality) => j,
        _ => return inputs.next().map(|s| (s.clone(), 0)),
    };
    let ((l, cl), (r, cr)) = (as_written(&j.left, equality, places, inputs, steps)?, as_written(&j.right, equality, places, inputs, steps)?);
    let on: Vec<Key> = equalities(j).0.iter().map(|k| places.key(k)).collect();
    if on.is_empty() {
        return None;
    }
    let rows = join_rows(&l, &r, &on);
    let cost = cl.saturating_add(cr).saturating_add(rows);
    steps.push(cost);
    Some((joined(l, &r, &on, rows), cost))
}

/// The keys that join `right` to what is built, each written (built side, right side) and with
/// its place in `keys`, so the caller can take each one exactly once.
pub(crate) fn connect(keys: &[(Expr, Expr)], left: &DFSchema, right: &DFSchema) -> Result<Vec<(usize, (Expr, Expr))>> {
    use datafusion::logical_expr::ExprSchemable;
    let mut on: Vec<(usize, (Expr, Expr))> = vec![];
    for (k, (l, r)) in keys.iter().enumerate() {
        let Some(pair) = find_valid_equijoin_key_pair(l, r, left, right)? else { continue };
        if can_hash(&pair.0.get_type(left)?) && !on.iter().any(|(_, p)| *p == pair) {
            on.push((k, pair));
        }
    }
    Ok(on)
}

/// A filter's condition as the estimates count it, whether it comes from a logical plan's
/// expressions (`kept`, for the join order) or a physical plan's (`FilterShares`, for the joins'
/// sides), so both count a filter alike. `K` names a column: by name in a logical plan, by its
/// place in a physical one.
#[derive(Debug, Clone, PartialEq)]
enum Cond<K> {
    Bound(K, f64, f64),     // (the column between these values, either end open)
    Equal(K),               // (the column is one value)
    Within(K, usize),       // (the column is one of so many values)
    Ends(K, bool, bool),    // (the column past a value not known yet, a parameter's or a subquery's: from below, from above)
    Any(Vec<Vec<Cond<K>>>), // (one of these conjunctions holds: an OR)
    Not(Vec<Cond<K>>),      // (this conjunction doesn't hold)
    Nearly,                 // (every row but a few: `STANDS`)
    Other,
}

/// The mark of a keyed table's deleted row, which each read of the table leaves out (`_deleted IS NOT TRUE`).
const DELETED: &str = "_deleted";

impl<K> Cond<K> {
    /// A condition nearly every row meets, as a keyed table's rows aren't deleted ones (`DELETED`): a merge takes those out for
    /// good. Counted as a condition nothing is known of, it made a table of 4 M rows one of 800,000, beside which another was the
    /// side to build a join's hash table on.
    fn kept() -> Cond<K> { Cond::Any(vec![vec![]]) }
}

/// What an estimate knows of a filter's input: its rows, and each column's distinct values and
/// least and greatest value (as numbers: `number`).
trait Facts<K> {
    fn rows(&self) -> u64;
    fn distinct(&self, k: &K) -> Option<u64>;
    fn span(&self, k: &K) -> Option<(f64, f64)>;
}

/// The share of its rows a filter's conditions keep. `column = value` keeps one of the column's
/// distinct values and `column IN (…)` as many as it lists; ranges on a column whose least and
/// greatest values are known keep the part of that span they leave, both ends of one column
/// together (a month of dates is a month of the table's years, not a quarter of them). Between two
/// values that aren't known yet is a part of the column's values, not a third of a third: as many as
/// their count's square root, and half a percent at the least, as Postgres has it. An OR keeps
/// what any of its sides keeps, a NOT what its side leaves, a hundredth at the least. Anything else keeps about a third. A
/// third for every condition made a month of TPC-DS's dates look like a tenth of them, so its joins
/// started from the sales instead.
fn share<K: Clone + Eq + std::hash::Hash>(facts: &impl Facts<K>, conds: &[Cond<K>]) -> f64 {
    const THIRD: f64 = 0.3;
    let (mut share, mut left) = (1.0, std::collections::HashMap::<K, (f64, f64)>::new());
    let mut open = std::collections::HashMap::<K, (bool, bool)>::new();
    for c in conds {
        share *= match c {
            Cond::Bound(k, lo, hi) => match facts.span(k) {
                Some(span) => {
                    let b = left.entry(k.clone()).or_insert(span);
                    *b = (b.0.max(*lo), b.1.min(*hi));
                    continue;
                }
                None => THIRD,
            },
            Cond::Ends(k, below, above) => {
                let ends = open.entry(k.clone()).or_default();
                *ends = (ends.0 || *below, ends.1 || *above);
                continue;
            }
            Cond::Equal(k) => facts.distinct(k).map_or(THIRD, |d| 1.0 / d.max(1) as f64),
            Cond::Within(k, n) => facts.distinct(k).map_or(THIRD, |d| (*n as f64 / d.max(1) as f64).min(1.0)),
            Cond::Any(sides) => 1.0 - sides.iter().map(|s| 1.0 - self::share(facts, s)).product::<f64>(),
            // (what an estimate near the whole leaves is that estimate's error: `flag <> 'N'` of a column thought to hold one value
            // is no empty side to build every join above on)
            Cond::Not(side) => (1.0 - self::share(facts, side)).max(0.01),
            Cond::Nearly => 1.0,
            Cond::Other => THIRD,
        };
    }
    for (k, (lo, hi)) in left {
        let Some((min, max)) = facts.span(&k) else { continue };
        let least = 1.0 / facts.distinct(&k).unwrap_or(facts.rows()).max(1) as f64; // (one value, at the least)
        share *= if max > min { ((hi - lo) / (max - min)).clamp(least, 1.0) } else { 1.0 };
    }
    for (k, ends) in open {
        share *= match (ends, facts.distinct(&k)) {
            ((true, true), Some(d)) => (1.0 / (d.max(1) as f64).sqrt()).max(0.005),
            ((true, true), None) => THIRD * THIRD,
            _ => THIRD,
        };
    }
    share
}

/// `column op value` as a condition. The value: None where it isn't known yet, Some(None) where it is no number.
fn compared<K>(k: K, op: Operator, v: Option<Option<f64>>) -> Cond<K> {
    match (v, bounds(op, v.flatten().unwrap_or(0.0))) {
        (Some(Some(_)), Some((lo, hi))) => Cond::Bound(k, lo, hi),
        (None, Some((lo, hi))) => Cond::Ends(k, lo.is_finite(), hi.is_finite()),
        _ => Cond::Other,
    }
}

/// The bounds `column op value` leaves the column: `op` as written with the column on the left.
fn bounds(op: Operator, v: f64) -> Option<(f64, f64)> {
    let (inf, sup) = (f64::NEG_INFINITY, f64::INFINITY);
    match op {
        Operator::Gt | Operator::GtEq => Some((v, sup)),
        Operator::Lt | Operator::LtEq => Some((inf, v)),
        _ => None,
    }
}

impl Facts<String> for Size {
    fn rows(&self) -> u64 { self.rows }
    fn distinct(&self, k: &String) -> Option<u64> { self.known(k).distinct }
    fn span(&self, k: &String) -> Option<(f64, f64)> { self.known(k).span }
}

/// The share of its rows a logical filter's conditions keep (`share`).
fn kept(s: &Size, conds: &[&Expr]) -> f64 {
    share(s, &conds.iter().map(|e| cond(e)).collect::<Vec<_>>())
}

/// About the share of a table's rows that `filters` keep, by what `stats` know of its columns, those of `schema`.
pub(crate) fn filters_keep(filters: &[Expr], schema: &datafusion::arrow::datatypes::Schema, stats: &datafusion::common::Statistics) -> f64 {
    struct Named<'a>(&'a datafusion::arrow::datatypes::Schema, &'a datafusion::common::Statistics);
    impl Facts<String> for Named<'_> {
        fn rows(&self) -> u64 { Facts::<usize>::rows(self.1) }
        fn distinct(&self, k: &String) -> Option<u64> { self.1.distinct(&self.0.index_of(k).ok()?) }
        fn span(&self, k: &String) -> Option<(f64, f64)> { self.1.span(&self.0.index_of(k).ok()?) }
    }
    share(&Named(schema, stats), &filters.iter().flat_map(split_conjunction).map(cond).collect::<Vec<_>>())
}

/// A logical plan's condition as the estimates count it.
fn cond(e: &Expr) -> Cond<String> {
    // (None: not a literal; Some(None): no number)
    fn literal(e: &Expr) -> Option<Option<f64>> {
        match e {
            Expr::Literal(v, _) => Some(number(v)),
            _ => None,
        }
    }
    fn column(e: &Expr) -> Option<String> {
        match e {
            Expr::Column(c) => Some(c.name.clone()),
            Expr::Alias(a) => column(&a.expr),
            Expr::Cast(c) => column(&c.expr),
            _ => None,
        }
    }
    let all = |e: &Expr| split_conjunction(e).into_iter().map(cond).collect::<Vec<_>>();
    let is_value = |e: &Expr| !e.any_column_refs(); // (one for every row: a literal, a parameter, a subquery of one value)
    match e {
        Expr::Between(b) => {
            let within = match (column(&b.expr), literal(&b.low), literal(&b.high)) {
                (Some(c), Some(Some(lo)), Some(Some(hi))) => Cond::Bound(c, lo, hi),
                (Some(c), None, None) if is_value(&b.low) && is_value(&b.high) => Cond::Ends(c, true, true),
                _ => return Cond::Other,
            };
            if b.negated { Cond::Not(vec![within]) } else { within }
        }
        Expr::IsNotTrue(e) if column(e).is_some_and(|c| c == DELETED) => Cond::kept(),
        Expr::BinaryExpr(b) if b.op == Operator::Or => Cond::Any(split_binary(e, Operator::Or).into_iter().map(all).collect()),
        Expr::BinaryExpr(b) => {
            let (c, v, op) = match (column(&b.left), &*b.right, b.op.swap()) {
                (Some(c), r, _) if is_value(r) => (c, &*b.right, b.op),
                (_, _, Some(op)) if is_value(&b.left) => match column(&b.right) {
                    Some(c) => (c, &*b.left, op),
                    None => return Cond::Other,
                },
                _ => return Cond::Other,
            };
            match op {
                Operator::Eq => Cond::Equal(c),
                Operator::NotEq => Cond::Not(vec![Cond::Equal(c)]),
                op => compared(c, op, literal(v)),
            }
        }
        Expr::InList(l) if l.list.iter().all(|v| matches!(v, Expr::Literal(..))) => match column(&l.expr) {
            Some(c) if l.negated => Cond::Not(vec![Cond::Within(c, l.list.len())]),
            Some(c) => Cond::Within(c, l.list.len()),
            None => Cond::Other,
        },
        Expr::Not(inner) => Cond::Not(all(inner)),
        _ => Cond::Other,
    }
}

/// A value as a number on its column's own scale (dates in days, times in seconds), for spans.
pub(crate) fn number(v: &datafusion::common::ScalarValue) -> Option<f64> {
    use datafusion::common::ScalarValue as V;
    Some(match v {
        V::Int8(Some(x)) => *x as f64,
        V::Int16(Some(x)) => *x as f64,
        V::Int32(Some(x)) => *x as f64,
        V::Int64(Some(x)) => *x as f64,
        V::UInt8(Some(x)) => *x as f64,
        V::UInt16(Some(x)) => *x as f64,
        V::UInt32(Some(x)) => *x as f64,
        V::UInt64(Some(x)) => *x as f64,
        V::Float32(Some(x)) => *x as f64,
        V::Float64(Some(x)) => *x,
        V::Decimal128(Some(x), _, scale) => *x as f64 / 10f64.powi(*scale as i32),
        V::Date32(Some(x)) => *x as f64,
        V::Date64(Some(x)) => *x as f64 / 86_400_000.0,
        V::TimestampSecond(Some(x), _) => *x as f64,
        V::TimestampMillisecond(Some(x), _) => *x as f64 / 1e3,
        V::TimestampMicrosecond(Some(x), _) => *x as f64 / 1e6,
        V::TimestampNanosecond(Some(x), _) => *x as f64 / 1e9,
        _ => return None,
    }.into()).filter(|n: &f64| n.is_finite())
}

/// The share of its table's rows a run measured for a filter (`learned.rs`). Only a node learns them:
/// elsewhere a filter is counted by DataFusion's own estimates alone.
#[cfg(feature = "lake")]
fn learned_share(table: &datafusion::common::TableReference, predicate: &Expr) -> Option<f64> {
    crate::learned::share(table, predicate)
}

#[cfg(not(feature = "lake"))]
fn learned_share(_: &datafusion::common::TableReference, _: &Expr) -> Option<f64> {
    None
}

/// Whether `plan` may give many more than `n` rows: as far as its shape and `size` say.
pub(crate) fn longer(plan: &LogicalPlan, n: usize) -> bool {
    plan.max_rows().is_none_or(|most| most > n) && size(plan).is_none_or(|s| s.rows / 4 > n as u64)
}

/// How big a join input is, as well as anything here can say: a table's own count from the
/// catalog, scaled by the filters above it (`kept`), and the column bounds that came with it.
/// `None` where nothing knows — then the joins are left in the order the query wrote them.
fn size(plan: &LogicalPlan) -> Option<Size> {
    sized(plan, false)
}

/// `size`, with an inner join's rows weighed as the orders are (`join_rows`) and what is known of its columns, for a rule that
/// weighs one plan against another by them. (`size` takes a join for its bigger side: the orders of joins picked by it are the
/// quicker ones as often as not, and TPC-H q21 by these took 1.14 times as long, TPC-DS q54 1.13.)
pub(crate) fn weighed(plan: &LogicalPlan) -> Option<Size> {
    sized(plan, true)
}

fn sized(plan: &LogicalPlan, weighed: bool) -> Option<Size> {
    let size = |plan: &LogicalPlan| sized(plan, weighed);
    let groups = |s: &Size| s.cut((s.rows as f64).sqrt().ceil() as u64); // (a grouping's rows: unknowable, but far fewer)
    let rows = |n: u64| Size { rows: n, ..Default::default() };
    Some(match plan {
        LogicalPlan::TableScan(s) => {
            let table = datafusion::datasource::source_as_provider(&s.source).ok()?;
            let stats = table.statistics()?;
            // `column_statistics` covers the table's own schema, not the columns this scan reads.
            let schema = s.source.schema();
            let columns = schema.fields().iter().zip(&stats.column_statistics).map(|(f, c)| {
                let span = || Some((number(c.min_value.get_value()?)?, number(c.max_value.get_value()?)?));
                (f.name().as_str(), c.distinct_count.get_value().map(|&n| n as u64), span())
            });
            let whole = Size::whole(*stats.num_rows.get_value()? as u64, columns);
            whole.cut(whole.rows.min(s.fetch.unwrap_or(usize::MAX) as u64)) // (its filters are counted by the Filter above it: a lake's tables take them inexactly)
        }
        LogicalPlan::Filter(f) => {
            let input = size(&f.input)?;
            if let LogicalPlan::TableScan(s) = f.input.as_ref() {
                if let Some(share) = learned_share(&s.table_name, &f.predicate) {
                    return Some(Size { learned: true, ..input.cut((input.rows as f64 * share).ceil() as u64) }); // (a share a run measured: `learned.rs`)
                }
            }
            input.cut((input.rows as f64 * kept(&input, &split_conjunction(&f.predicate))).ceil() as u64)
        }
        LogicalPlan::Projection(p) if weighed => size(&p.input)?.named(p),
        LogicalPlan::Projection(p) => size(&p.input)?,
        LogicalPlan::Window(w) if weighed => size(&w.input)?,
        LogicalPlan::SubqueryAlias(a) => size(&a.input)?,
        LogicalPlan::Sort(s) => match (size(&s.input)?, s.fetch) {
            (input, Some(most)) => input.cut(input.rows.min(most as u64)),
            (input, None) => input,
        },
        LogicalPlan::Limit(l) => match (size(&l.input)?, l.get_fetch_type()) {
            (input, Ok(FetchType::Literal(Some(most)))) => input.cut(input.rows.min(most as u64)),
            (input, _) => input,
        },
        LogicalPlan::Aggregate(a) if a.group_expr.is_empty() => rows(1),
        LogicalPlan::Aggregate(a) => groups(&size(&a.input)?),
        LogicalPlan::Distinct(datafusion::logical_expr::Distinct::All(input)) => groups(&size(input)?),
        LogicalPlan::Distinct(datafusion::logical_expr::Distinct::On(d)) => groups(&size(&d.input)?),
        // (each column's values: those of each input, by place, an input that can't tell counting a value a row. A table with one
        // changed row beside it still has its 25 nations)
        LogicalPlan::Union(u) => {
            let parts = u.inputs.iter().map(|i| Some((i.schema(), size(i)?))).collect::<Option<Vec<_>>>()?;
            let values = |at: usize| {
                let of = |(schema, s): &(&datafusion::common::DFSchemaRef, Size)| s.known(schema.field(at).name()).distinct;
                parts.iter().any(|p| of(p).is_some()).then(|| parts.iter().map(|p| of(p).unwrap_or(p.1.rows)).sum::<u64>())
            };
            let all = parts.iter().map(|(_, s)| s.rows).sum();
            let columns = u.schema.fields().iter().enumerate().filter_map(|(at, f)| Some((f.name().as_str().into(), Known { distinct: Some(values(at)?.min(all)), ..Default::default() })));
            Size { columns: columns.collect(), ..rows(all) }
        }
        LogicalPlan::Join(j) if matches!(j.join_type, JoinType::LeftSemi | JoinType::RightSemi) => {
            let left = j.join_type == JoinType::LeftSemi;
            let (table, set) = if left { (size(&j.left)?, size(&j.right)?) } else { (size(&j.right)?, size(&j.left)?) };
            let kept = table.share_in(set.rows, j.on.iter().map(|(l, r)| if left { l } else { r }));
            // (where no column's values are known, at most a row for each key, as of a table with one row a key)
            table.cut(kept.map_or(table.rows.min(set.rows), |share| (table.rows as f64 * share).ceil() as u64))
        }
        LogicalPlan::Join(j) if j.join_type == JoinType::LeftAnti => size(&j.left)?,
        LogicalPlan::Join(j) if j.join_type == JoinType::RightAnti => size(&j.right)?,
        LogicalPlan::Join(j) if weighed && j.join_type == JoinType::Inner => size(&j.left)?.joined(size(&j.right)?, &equalities(j).0),
        LogicalPlan::Join(j) => rows(size(&j.left)?.rows.max(size(&j.right)?.rows)),
        LogicalPlan::Values(v) => rows(v.values.len() as u64),
        LogicalPlan::Unnest(u) => rows(crate::long_lists::rows_made(u)?),
        LogicalPlan::EmptyRelation(_) => rows(1),
        _ => return None,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::prelude::{col, lit};

    /// The node's options are parsed once, for its sessions and for what asks one outside a plan (`set::clock`, each point
    /// UPDATE's): the same list each time, its names and values without the spaces round them.
    #[test]
    fn the_nodes_options_are_read_once() {
        assert!(std::ptr::eq(options(), options()));
        let two = options_in("datafusion.execution.time_zone = Asia/Karachi, x.y=a=b,,nothing");
        assert_eq!(two, [("datafusion.execution.time_zone".to_string(), "Asia/Karachi".to_string()), ("x.y".into(), "a=b".into())]);
        assert!(options_in("").is_empty());
    }

    /// The three rules that ask each step for its inputs' rows keep the answers while they run (`KeptCounts`).
    #[test]
    fn the_rules_that_count_keep_their_counts() {
        let kept = physical_rules().into_iter().filter(|r| format!("{r:?}").starts_with("KeptCounts(")).map(|r| r.name().to_string()).collect::<Vec<_>>();
        assert_eq!(kept, ["join_selection", "shared_builds", "EnsureRequirements"]);
    }

    /// A time's text given its seconds (`Seconds`) leaves its column the name that text gave it: an answer with no name of its
    /// own was refused, its plan's schema another than it had (XX000). The answers are Postgres 16.15's.
    #[tokio::test]
    async fn a_text_given_its_seconds_keeps_its_columns_name() {
        let ctx = crate::engine::session(datafusion::prelude::SessionConfig::new(), Default::default());
        for (value, name, answer) in [
            ("ts = '2024-01-01 10:00'", r#"v.ts = Utf8("2024-01-01 10:00")"#, "true"),
            ("max(ts) > '2024-01-01 10:00'", r#"max(v.ts) > Utf8("2024-01-01 10:00")"#, "false"),
            ("ts > TRY_CAST('2024-01-01 09:59' AS TIMESTAMP) AS later", "later", "true"),
        ] {
            let sql = format!("SELECT {value} FROM (VALUES (TIMESTAMP '2024-01-01 10:00:00')) AS v(ts)");
            let rows = crate::engine::sql(&ctx, &sql).await.unwrap().collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(rows[0].schema().field(0).name(), name, "{sql}");
            assert_eq!(datafusion::arrow::util::display::array_value_to_string(rows[0].column(0), 0).unwrap(), answer, "{sql}");
        }
    }

    /// The shared looks find a step anywhere: `any_step` a join in a subquery's plan (`eliminate_join`'s look,
    /// `query::KeepGuarded`), `any_exec` a node under others. `WiderWins` says whether it changed a plan (`Looked` asks its
    /// looks again only after a change): a function's answer it can't type, no; a DOUBLE meeting a DECIMAL, yes.
    #[tokio::test]
    async fn the_looks_find_a_step_anywhere_and_a_rule_says_what_it_changed() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE a (x INT, d DOUBLE) AS VALUES (1, 2.5)").await?.collect().await?;
        let plan = |sql: &'static str| { let ctx = ctx.clone(); async move { Ok::<_, datafusion::error::DataFusionError>(ctx.sql(sql).await?.into_unoptimized_plan()) } };
        let join = |p: &LogicalPlan| matches!(p, LogicalPlan::Join(_));
        assert!(any_step(&plan("SELECT x FROM a WHERE x IN (SELECT a1.x FROM a a1 JOIN a a2 ON a1.x = a2.x)").await?, &mut |p| join(p)), "a join in a subquery");
        assert!(!any_step(&plan("SELECT x FROM a WHERE x IN (SELECT x FROM a WHERE x > 0)").await?, &mut |p| join(p)), "none");
        let physical = ctx.sql("SELECT x, count(*) AS n FROM a WHERE x > 0 GROUP BY x ORDER BY x").await?.create_physical_plan().await?;
        assert!(any_exec(&physical, &mut |p| p.downcast_ref::<datafusion::physical_plan::filter::FilterExec>().is_some()), "{}", datafusion::physical_plan::displayable(physical.as_ref()).indent(true));
        assert!(!any_exec(&physical, &mut |p| p.downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>().is_some()));
        let config = ConfigOptions::default();
        assert!(!WiderWins.analyze_told(plan("SELECT abs(x) AS y FROM a").await?, &config)?.transformed);
        assert!(WiderWins.analyze_told(plan("SELECT d > CAST(9.99 AS DECIMAL(5, 2)) AS y FROM a").await?, &config)?.transformed);
        Ok(())
    }

    /// A side to build is hashed from 4 million rows, and from a million unless its probe side is known to have 8
    /// times its rows.
    #[test]
    fn a_side_to_build_is_hashed_unless_its_probe_is_8_times_bigger() {
        let most = 4 << 20;
        assert!(SharedBuilds::splits(most, Some(100 * most), most), "4 million rows: always");
        assert!(SharedBuilds::splits(2_000_000, None, most), "2 million, probe unknown");
        assert!(!SharedBuilds::splits(2_000_000, Some(16_000_000), most), "2 million probed with 16 million: shared");
        assert!(SharedBuilds::splits(2_000_000, Some(15_900_000), most), "2 million probed with 15.9 million");
        assert!(!SharedBuilds::splits(900_000, None, most), "under a million: shared");
    }

    /// A NOT IN builds on its subquery where that has fewer rows than the table (`lists_its_subquery`), and the answer is as
    /// without the rule: with a NULL on either side, with none, of no row at all, and by a projection.
    #[tokio::test]
    async fn a_not_in_builds_on_its_subquery_of_fewer_rows() {
        let (ctx, plain) = (physical_session(None), physical_session(Some("having_builds")));
        for c in [&ctx, &plain] {
            for table in ["t AS SELECT v AS id, nullif(v % 100, 7) AS x FROM generate_series(1, 5000) s(v)", "k AS SELECT v AS y, v AS z FROM generate_series(0, 299) s(v)"] {
                c.sql(&format!("CREATE TABLE {table}")).await.unwrap().collect().await.unwrap();
            }
        }
        for (asked, turned) in [("y FROM k WHERE z < 90", true), ("nullif(y, 3) FROM k", true), ("y FROM k WHERE z < 0", true), ("x + 60 FROM t", false)] {
            let sql = format!("SELECT count(*), sum(id), min(x), max(x) FROM t WHERE x NOT IN (SELECT {asked})");
            let (text, was) = (plan_text(&ctx, &sql).await, plan_text(&plain, &sql).await);
            assert!(was.contains("join_type=LeftAnti") && was.contains("null_aware"), "{was}");
            assert_eq!(text.contains("join_type=RightAnti") && text.contains("null_aware"), turned, "{asked}:\n{text}");
            assert_eq!(answer(&ctx, &sql).await, answer(&plain, &sql).await, "{asked}");
        }
        assert_eq!(answer(&ctx, "SELECT count(*) FROM t WHERE x NOT IN (SELECT y FROM k WHERE z < 90)").await.1, [[Some("500".to_string())]]);
        // (what a HAVING keeps is few, whatever its estimate: it stays the side built on)
        let kept = "SELECT count(*) FROM (SELECT x FROM t GROUP BY x HAVING max(id) > 4990) h WHERE x NOT IN (SELECT y FROM k WHERE z < 90)";
        let text = plan_text(&ctx, kept).await;
        assert!(text.contains("join_type=LeftAnti") && text.contains("null_aware"), "{text}");
    }

    /// TPC-DS q38's slip, in small (`most` = 4,000 rows): 2,000 sales of a customer and a day, narrow, joined to
    /// customers with their names, wide. DataFusion builds on the sales, the fewer bytes, and their 2,000 rows are then
    /// hashed (`splits`). Of 600 customers, a side to share, the join builds one table of them instead
    /// (`SharedBuilds::turns`); of 1,200, which would be hashed too, it is hashed as it was. The answer is the same as
    /// without the rule.
    #[tokio::test]
    async fn a_join_hashed_for_a_narrow_side_of_many_rows_builds_on_its_other_side_when_that_is_shared() {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use datafusion::arrow::datatypes::Schema;
        let int = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
        let sales = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("s_cust", DataType::Int64, false), Field::new("s_day", DataType::Int64, false)])),
            vec![int((0..2_000).map(|i| i % 600).collect()), int((0..2_000).map(|i| i % 365).collect())],
        )
        .unwrap();
        let name = |i: i64, part: &str| format!("{part} name of customer {i:04} {}", "x".repeat(40));
        let customers = |n: i64| {
            let names = |part: &str| Arc::new(StringArray::from_iter_values((0..n).map(|i| name(i, part)))) as ArrayRef;
            let schema = Schema::new(vec![Field::new("c_id", DataType::Int64, false), Field::new("c_first", DataType::Utf8, false), Field::new("c_last", DataType::Utf8, false)]);
            RecordBatch::try_new(Arc::new(schema), vec![int((0..n).collect()), names("first"), names("last")]).unwrap()
        };
        let sql = "SELECT s_day, c_first, c_last FROM sales JOIN customers ON s_cust = c_id";
        for (n, turned) in [(600, true), (1_200, false)] {
            let (ctx, plain) = (physical_session(None), physical_session(Some("shared_builds")));
            for c in [&ctx, &plain] {
                c.register_batch("sales", sales.clone()).unwrap();
                c.register_batch("customers", customers(n)).unwrap();
                for set in ["SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 4000", "SET datafusion.execution.target_partitions = 4"] {
                    c.sql(set).await.unwrap().collect().await.unwrap();
                }
            }
            let join = |text: &str| text.lines().find(|l| l.contains("HashJoinExec")).unwrap_or_default().trim().to_string();
            let plain_text = plan_text(&plain, sql).await;
            assert!(join(&plain_text).contains("mode=CollectLeft, join_type=Inner, on=[(s_cust@0, c_id@0)]"), "{n} customers: DataFusion builds on the sales, the fewer bytes:\n{plain_text}");
            let text = plan_text(&ctx, sql).await;
            let want = if turned { "mode=CollectLeft, join_type=Inner, on=[(c_id@0, s_cust@0)]" } else { "mode=Partitioned, join_type=Inner, on=[(s_cust@0, c_id@0)]" };
            assert!(join(&text).contains(want), "{n} customers: {want}\n{text}");
            let (mut got, mut was) = (answer(&ctx, sql).await, answer(&plain, sql).await);
            got.1.sort();
            was.1.sort();
            assert_eq!(got.1.len(), 2_000, "{n} customers: each sale with its customer");
            assert_eq!(got, was, "{n} customers: the answer without the rule");
        }
    }

    /// A join's estimate within what a sketch's count can be off by is still one row each: q18's orders joined to its
    /// customers, 1,635,733 rows of 1,500,000 when 150,000 keys counted 137,550; one that doubles a side is not.
    #[test]
    fn a_join_estimated_a_little_over_its_side_is_still_one_row_each() {
        assert!((1.2..1.25).contains(&over()), "{}", over());
        assert!(1_635_733.0 <= 1_500_000.0 * over());
        assert!(3_000_000.0 > 1_500_000.0 * over());
    }

    /// A side with a join, a cross product or an unnest under it has no bound its inputs give (`unbounded`), so it never
    /// turns (12-13 audit L7); a scan's, a filter's and a grouping's have.
    #[tokio::test]
    async fn a_side_with_a_join_under_it_has_no_bound() {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::Schema;
        let ctx = physical_session(None);
        for t in ["a", "b"] {
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
            ctx.register_batch(t, RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef]).unwrap()).unwrap();
        }
        for (sql, joined) in [
            ("SELECT k FROM a WHERE k > 3", false),
            ("SELECT k, count(*) FROM a GROUP BY k", false),
            ("SELECT a.k FROM a JOIN b ON a.k = b.k", true),
            ("SELECT a.k FROM a CROSS JOIN b", true),
            ("SELECT unnest(make_array(k, k)) FROM a", true),
        ] {
            let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
            assert_eq!(unbounded(&plan), joined, "{sql}");
        }
    }

    /// A table's size: its rows, and each column's (name, distinct values, least, greatest).
    fn table(rows: u64, columns: &[(&str, u64, f64, f64)]) -> Size {
        Size::whole(rows, columns.iter().map(|c| (c.0, Some(c.1), Some((c.2, c.3)))))
    }

    /// The two sides of a join on `on` as they are weighed, what they leave joined, and where each of `names` is.
    fn met<const N: usize>(a: &Size, b: &Size, on: &[(Expr, Expr)], names: [&str; N]) -> (u64, [Known; N]) {
        let both = a.clone().joined(b.clone(), on);
        (both.rows, names.map(|n| both.known(n)))
    }

    /// A month of 200 years of dates is a month of them (both ends of the range together), a year
    /// one of its 201 values, and a condition nothing knows about about a third.
    #[test]
    fn filters_keep_their_share() {
        let dates = table(73_049, &[("d_date_sk", 73_049, 2_415_022.0, 2_488_070.0), ("d_year", 201, 1900.0, 2100.0)]);
        let month = kept(&dates, &[&col("d_date_sk").gt_eq(lit(2_451_000)), &col("d_date_sk").lt(lit(2_451_030))]);
        assert!((month * 73_049.0 - 30.0).abs() < 1.0, "{month}");
        assert!((kept(&dates, &[&col("d_year").eq(lit(1999))]) - 1.0 / 201.0).abs() < 1e-12);
        assert_eq!(kept(&dates, &[&col("d_year").is_not_null()]), 0.3);
        assert_eq!(kept(&dates, &[&col(DELETED).is_not_true()]), 1.0); // (a keyed table's rows aren't deleted ones)
        // (a subquery's one value is one of them, whichever it is: TPC-DS q58's week of a day)
        let one = datafusion::logical_expr::scalar_subquery(Arc::new(datafusion::logical_expr::LogicalPlanBuilder::values(vec![vec![lit(1999)]]).unwrap().build().unwrap()));
        assert_eq!(kept(&dates, &[&col("d_year").eq(one.clone())]), 1.0 / 201.0);
        assert_eq!(kept(&dates, &[&one.eq(col("d_year"))]), 1.0 / 201.0);
    }

    /// An OR keeps what either side keeps, a NOT what its side leaves, and a name is a value too.
    #[test]
    fn ors_and_nots_keep_their_share() {
        let modes = table(6_000_000, &[("mode", 7, 0.0, 0.0), ("day", 2_526, 0.0, 2_525.0)]);
        let either = kept(&modes, &[&col("mode").eq(lit("MAIL")).or(col("mode").eq(lit("SHIP")))]);
        assert!((either - (1.0 - (6.0f64 / 7.0).powi(2))).abs() < 1e-12, "{either}");
        assert!((kept(&modes, &[&col("mode").not_eq(lit("AIR"))]) - 6.0 / 7.0).abs() < 1e-12);
        assert!((kept(&modes, &[&col("mode").in_list(vec![lit("A"), lit("B")], true)]) - 5.0 / 7.0).abs() < 1e-12);
        let year = kept(&modes, &[&Expr::Not(Box::new(col("day").lt(lit(365))))]);
        assert!((year - (1.0 - 365.0 / 2_525.0)).abs() < 1e-12, "{year}");
    }

    /// A physical filter is counted as its logical one is: TPC-H q12's lineitems, a year of receipt
    /// dates, two comparisons of dates and an OR of two of seven ship modes, keep under 1%.
    #[test]
    fn physical_filters_count_alike() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::common::{stats::Precision, ColumnStatistics, ScalarValue, Statistics};
        use datafusion::physical_expr::expressions::{binary, col as pcol, lit as plit};
        let schema = Schema::new(vec![Field::new("receipt", DataType::Date32, false), Field::new("commit", DataType::Date32, false), Field::new("mode", DataType::Utf8, false)]);
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = Precision::Exact(6_000_000);
        stats.column_statistics[0] = ColumnStatistics { min_value: Precision::Inexact(ScalarValue::Date32(Some(8_037))), max_value: Precision::Inexact(ScalarValue::Date32(Some(10_562))), ..ColumnStatistics::new_unknown() };
        stats.column_statistics[2].distinct_count = Precision::Inexact(7);
        let c = |n: &str| pcol(n, &schema).unwrap();
        let date = |d: i32| plit(ScalarValue::Date32(Some(d)));
        let and = |a, b| binary(a, Operator::And, b, &schema).unwrap();
        let mode = |m: &str| binary(c("mode"), Operator::Eq, plit(m), &schema).unwrap();
        let predicate = and(and(and(binary(c("receipt"), Operator::GtEq, date(8_766), &schema).unwrap(), binary(date(9_131), Operator::Gt, c("receipt"), &schema).unwrap()),
            binary(c("receipt"), Operator::Gt, c("commit"), &schema).unwrap()), binary(mode("MAIL"), Operator::Or, mode("SHIP"), &schema).unwrap());
        let got = share(&stats, &conds(&predicate));
        let want = 365.0 / 2_525.0 * 0.3 * (1.0 - (6.0f64 / 7.0).powi(2));
        assert!((got - want).abs() < 1e-12, "{got} {want}");
        let logical = kept(&table(6_000_000, &[("receipt", 2_526, 8_037.0, 10_562.0), ("mode", 7, 0.0, 0.0)]),
            &[&col("receipt").gt_eq(lit(8_766)), &lit(9_131).gt(col("receipt")), &col("receipt").gt(col("commit")), &col("mode").eq(lit("MAIL")).or(col("mode").eq(lit("SHIP")))]);
        assert!((logical - want).abs() < 1e-12, "{logical} {want}");
    }

    /// A quarter named by its text (TPC-DS q17) is one of 801 over 73,049 days: 91 of them, and not a whole percent, 731.
    #[test]
    fn a_filters_share_is_as_small_as_it_is() {
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::common::{stats::Precision, Statistics};
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::execution::object_store::ObjectStoreUrl;
        use datafusion::physical_expr::expressions::{binary, col, lit};
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
        let schema = Arc::new(Schema::new(vec![Field::new("day", DataType::Int64, false), Field::new("quarter", DataType::Utf8, false)]));
        let counted = |op: Operator, quarters: usize| {
            let mut days = Statistics::new_unknown(&schema);
            days.num_rows = Precision::Exact(73_049);
            days.column_statistics[1].distinct_count = Precision::Inexact(quarters);
            let scan = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(ParquetSource::new(schema.clone()))).with_statistics(days).build();
            let one = binary(col("quarter", &schema).unwrap(), op, lit("2001Q1"), &schema).unwrap();
            let filter = Arc::new(FilterExec::try_new(one, datafusion::datasource::source::DataSourceExec::from_data_source(scan)).unwrap());
            let counted = FilterShares.optimize(filter, &ConfigOptions::default()).unwrap();
            StatisticsContext::new().compute(counted.as_ref(), &StatisticsArgs::new()).unwrap().num_rows.get_value().copied().unwrap()
        };
        assert!(matches!(counted(Operator::Eq, 801), 91 | 92));
        // (a count may be wrong: of days thought to be of one quarter, those of another are few and not none)
        assert!(matches!(counted(Operator::NotEq, 1), 730 | 731));
    }

    /// Between two values that aren't known until the query runs (TPC-DS q54: `d_month_seq BETWEEN (SELECT …) AND (SELECT …)`) is
    /// a part of the column's values, few of many and more of few; past one such value is still a third.
    #[test]
    fn between_two_values_not_known_yet_keeps_a_few_of_many() {
        let days = |months: u64| table(73_049, &[("month", months, 0.0, 2400.0)]);
        let [low, high] = ["$1", "$2"].map(datafusion::logical_expr::placeholder);
        let keeps = |months: u64, e: &Expr| (kept(&days(months), &split_conjunction(e)) * 1000.0).round();
        let between = col("month").between(low.clone(), high.clone());
        assert_eq!((keeps(2400, &between), keeps(1_000_000, &between), keeps(4, &between)), (20.0, 5.0, 500.0));
        assert_eq!(keeps(2400, &col("month").gt_eq(low.clone()).and(high.gt(col("month")))), 20.0); // (written as two)
        assert_eq!((keeps(2400, &col("month").gt(low.clone())), keeps(2400, &col("month").eq(low))), (300.0, 0.0));
    }

    /// Inventory joined to every date by its 261 dates keeps 261 of the dates' weeks, so a later
    /// join on the week isn't taken for a cut (TPC-DS q72 went 10× slower when it was).
    #[test]
    fn a_join_keeps_only_the_values_it_meets() {
        let inventory = table(11_745_000, &[("inv_date_sk", 261, 2_450_815.0, 2_452_635.0)]);
        let dates = table(73_049, &[("d_date_sk", 73_049, 2_415_022.0, 2_488_070.0), ("d_week_seq", 10_436, 1.0, 10_436.0)]);
        let (rows, columns) = met(&inventory, &dates, &[(col("inv_date_sk"), col("d_date_sk"))], ["d_week_seq", "d_date_sk", "inv_date_sk"]);
        assert_eq!((rows, columns.map(|k| k.distinct)), (11_745_000, [Some(261); 3]));
    }

    /// A foreign key's values are among its key's: every `lineitem` row meets its order, though the order keys are 15
    /// million values spread over 1 to 60 million (TPC-H q9), and orders cut to 2 million keep 2/15 of `lineitem`. A
    /// join on a column that is no table's key counts as it did: inventory's 261 dates against every date.
    #[test]
    fn a_foreign_key_meets_its_key() {
        let orders = table(15_000_000, &[("o_orderkey", 15_000_000, 1.0, 60_000_000.0)]);
        let lineitem = table(60_000_000, &[("l_orderkey", 60_000_000, 1.0, 60_000_000.0), ("l_partkey", 2_000_000, 1.0, 2_000_000.0)]);
        let order = [(col("o_orderkey"), col("l_orderkey"))];
        let rows = |a: &Size, b: &Size, on: &[(Expr, Expr)]| met(a, b, on, []).0;
        let (all, [parts]) = met(&orders, &lineitem, &order, ["l_partkey"]);
        assert_eq!((all, parts.distinct), (60_000_000, Some(2_000_000))); // (all of lineitem met an order: none of its parts is lost)
        assert_eq!(rows(&orders.cut(2_000_000), &lineitem, &order), 8_000_000);
        let inventory = table(11_745_000, &[("inv_date_sk", 261, 2_450_815.0, 2_452_635.0)]);
        let dates = table(73_049, &[("d_date_sk", 73_049, 2_415_022.0, 2_488_070.0)]);
        let day = [(col("inv_date_sk"), col("d_date_sk"))];
        assert_eq!(rows(&inventory, &dates, &day), 11_745_000);
        assert_eq!(rows(&inventory, &dates.cut(365), &day), 11_745_000); // (as before: by the year's 365 dates)
        // A table of a year's orders holds a key, but lineitem's order keys run past it: they aren't all its (11-08 audit
        // M10), so the join counts its 1 million keys against lineitem's 15 million values, 4 million rows, not 60.
        let year = table(1_000_000, &[("o_orderkey", 1_000_000, 56_000_001.0, 60_000_000.0)]);
        let lineitem = table(60_000_000, &[("l_orderkey", 15_000_000, 1.0, 60_000_000.0)]);
        assert_eq!(rows(&year, &lineitem, &order), 4_000_000);
        // Where the other side's bounds aren't known (a CTE's renamed column), its values are the key's, as before.
        let renamed = Size::whole(60_000_000, [("l_orderkey", Some(15_000_000), None)].into_iter());
        assert_eq!(rows(&year, &renamed, &order), 60_000_000);
        // Two tables' columns of one name are neither's after their join: each table's `id` a key of its own.
        let (a, b) = (table(100, &[("id", 100, 1.0, 100.0)]), table(1_000, &[("id", 1_000, 1.0, 1_000.0), ("v", 10, 0.0, 9.0)]));
        let (all, [id, v]) = met(&a, &b, &[], ["id", "v"]);
        assert_eq!((all, id.distinct, id.key, id.bound, v.bound), (100_000, Some(100), None, None, Some((0.0, 9.0))));
    }

    /// Customers meet suppliers by nation and suppliers their nation, so customers meet their
    /// nation too (TPC-H q5); a key of another type, or one already said, adds nothing.
    #[test]
    fn keys_imply_keys_through_a_third() {
        use datafusion::arrow::datatypes::Field;
        let field = |t: &str, c: &str, ty: DataType| (Some(datafusion::common::TableReference::bare(t)), Arc::new(Field::new(c, ty, true)));
        let schema = DFSchema::new_with_metadata(
            vec![field("c", "c_nationkey", DataType::Int32), field("s", "s_nationkey", DataType::Int32), field("n", "n_nationkey", DataType::Int32), field("x", "x_key", DataType::Int64)],
            Default::default(),
        )
        .unwrap();
        let c = |t: &str, n: &str| Expr::Column(Column::new(Some(t), n));
        let keys = vec![(c("c", "c_nationkey"), c("s", "s_nationkey")), (c("s", "s_nationkey"), c("n", "n_nationkey")), (c("n", "n_nationkey"), c("x", "x_key"))];
        assert_eq!(implied(&keys, &schema), vec![(c("c", "c_nationkey"), c("n", "n_nationkey"))]);
        assert!(implied(&keys[..1], &schema).is_empty());
        // Taken one at a time, a key the ones before it say is said; one of two types never is.
        let mut equal = Equal::default();
        assert!(!equal.said(&keys[0].0, &keys[0].1, &schema) && !equal.said(&keys[1].0, &keys[1].1, &schema));
        assert!(equal.said(&c("n", "n_nationkey"), &c("c", "c_nationkey"), &schema));
        assert!(!equal.said(&keys[2].0, &keys[2].1, &schema) && !equal.said(&keys[2].0, &keys[2].1, &schema));
    }

    /// A session with Pondra's config and this file's analyzer and logical rules (no lake: a literal's types need none).
    fn session() -> datafusion::prelude::SessionContext {
        session_without(None)
    }

    /// `session()` without the optimizer rule named, to compare an answer with and without that rule.
    fn session_without(rule: Option<&str>) -> datafusion::prelude::SessionContext {
        use datafusion::execution::SessionStateBuilder;
        let state = SessionStateBuilder::new()
            .with_config(config(SessionConfig::new()))
            .with_default_features()
            .with_analyzer_rules(analyzer_rules())
            .with_optimizer_rules(rules().into_iter().filter(|r| Some(r.name()) != rule).collect())
            .build();
        datafusion::prelude::SessionContext::new_with_state(state)
    }

    /// The first cell of a query's first row, as text (the type's own display).
    async fn first(ctx: &datafusion::prelude::SessionContext, sql: &str) -> String {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        datafusion::arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap()
    }

    /// A query's answer: its columns' names and types, then its rows as text (None for NULL).
    async fn answer(ctx: &datafusion::prelude::SessionContext, sql: &str) -> (Vec<String>, Vec<Vec<Option<String>>>) {
        use datafusion::arrow::array::Array;
        use datafusion::arrow::util::display::array_value_to_string;
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let types = batches[0].schema().fields().iter().map(|f| format!("{}: {}", f.name(), f.data_type())).collect();
        let mut rows = Vec::new();
        for batch in &batches {
            for r in 0..batch.num_rows() {
                rows.push(batch.columns().iter().map(|c| (!c.is_null(r)).then(|| array_value_to_string(c, r).unwrap())).collect());
            }
        }
        (types, rows)
    }

    /// The plan `EXPLAIN` shows for a query, as text.
    async fn plan_of(ctx: &datafusion::prelude::SessionContext, sql: &str) -> String {
        let batches = ctx.sql(&format!("EXPLAIN {sql}")).await.unwrap().collect().await.unwrap();
        let mut text = String::new();
        for batch in &batches {
            for r in 0..batch.num_rows() {
                text += &datafusion::arrow::util::display::array_value_to_string(batch.column(1), r).unwrap();
                text.push('\n');
            }
        }
        text
    }

    /// An outer join is inner where a join above it, through a UNION ALL and a subquery, meets a column of its padded
    /// side (TPC-DS q05's returns LEFT JOIN sales, then the sales' site): the answer is the same, and the plan has no
    /// LEFT JOIN. A LIMIT between them keeps it: without the padded rows, others would take their places.
    #[tokio::test]
    async fn an_outer_join_whose_padded_rows_a_join_above_drops_is_inner() {
        let tables = ["CREATE TABLE sales (item INT, ord INT, site INT, amt INT) AS VALUES (1, 1, 10, 5), (2, 2, 20, 6), (3, 3, NULL, 7)",
            "CREATE TABLE returns (item INT, ord INT, ret INT) AS VALUES (1, 1, 100), (9, 9, 200), (3, 3, 300)",
            "CREATE TABLE site (sk INT, name VARCHAR) AS VALUES (10, 'a'), (20, 'b')"];
        let (with, without) = (session(), session_without(Some("nulls_dropped")));
        for ctx in [&with, &without] {
            for t in tables {
                ctx.sql(t).await.unwrap().collect().await.unwrap();
            }
        }
        let q05 = "SELECT name, sum(amt) AS amt, sum(ret) AS ret FROM (SELECT site AS s, amt, 0 AS ret FROM sales \
            UNION ALL SELECT site AS s, 0 AS amt, ret FROM returns LEFT JOIN sales ON returns.item = sales.item AND returns.ord = sales.ord) x, site \
            WHERE s = sk GROUP BY name ORDER BY name";
        let cut = "SELECT name, ret FROM (SELECT site AS s, ret FROM returns LEFT JOIN sales ON returns.item = sales.item AND returns.ord = sales.ord \
            ORDER BY ret DESC LIMIT 2) x, site WHERE s = sk ORDER BY name";
        let rows = |r: &[[&str; 3]]| r.iter().map(|r| r.iter().map(|v| Some(v.to_string())).collect::<Vec<_>>()).collect::<Vec<_>>();
        assert_eq!(answer(&with, q05).await.1, rows(&[["a", "5", "100"], ["b", "6", "0"]]));
        assert_eq!(answer(&with, q05).await, answer(&without, q05).await);
        assert!(!plan_of(&with, q05).await.contains("Left Join"), "{}", plan_of(&with, q05).await);
        assert!(plan_of(&without, q05).await.contains("Left Join"), "DataFusion's own rules keep it outer");
        let rows_of = |ctx: &datafusion::prelude::SessionContext| { let ctx = ctx.clone(); async move { ctx.sql(cut).await.unwrap().collect().await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>() } };
        assert_eq!(rows_of(&with).await, 0, "the two greatest returns have no sale, so no site");
        assert!(plan_of(&with, cut).await.contains("Left Join"), "{}", plan_of(&with, cut).await);
    }

    /// A DECIMAL `x * 0` and `x % 1` of a column that can't be NULL (`DecimalIdentities`): the product is the zero of its
    /// own type, so a COALESCE or CASE around it plans, and the remainder is the fraction, with the dividend's sign. Without
    /// the rule DataFusion refuses the first and gives 0 for the second. A column that can be NULL, and an INT, are left.
    #[tokio::test]
    async fn a_decimal_times_zero_and_its_remainder_by_one() {
        use datafusion::arrow::array::{ArrayRef, Decimal128Array, Int32Array, RecordBatch};
        use datafusion::arrow::datatypes::{Field, Schema};
        let d: ArrayRef = Arc::new(Decimal128Array::from(vec![350i128, -325, 200]).with_precision_and_scale(10, 2).unwrap());
        let n: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(125i128), None, Some(200)]).with_precision_and_scale(10, 2).unwrap());
        let k: ArrayRef = Arc::new(Int32Array::from(vec![7, -3, 0]));
        let fields = vec![Field::new("d", DataType::Decimal128(10, 2), false), Field::new("n", DataType::Decimal128(10, 2), true), Field::new("k", DataType::Int32, false)];
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![d, n, k]).unwrap();
        let (ctx, plain) = (session(), session_without(Some("pondra_decimal_identities")));
        ctx.register_batch("v", batch.clone()).unwrap();
        plain.register_batch("v", batch).unwrap();
        // (DataFusion's answers, without the rule)
        assert!(plain.sql("SELECT COALESCE(NULL, d * 0) FROM v").await.unwrap().collect().await.is_err(), "refused, without the rule");
        assert_eq!(answer(&plain, "SELECT d % 1 FROM v").await.1[0], [Some("0.00".to_string())], "DataFusion's 3.50 % 1");
        let text = |rows: &[&[Option<&str>]]| rows.iter().map(|r| r.iter().map(|c| c.map(str::to_string)).collect::<Vec<_>>()).collect::<Vec<_>>();
        for (q, want) in [
            ("SELECT COALESCE(NULL, d * 0) FROM v", text(&[&[Some("0.00")], &[Some("0.00")], &[Some("0.00")]])),
            ("SELECT COALESCE(NULL, 0.0 * d) FROM v", text(&[&[Some("0.000")], &[Some("0.000")], &[Some("0.000")]])),
            ("SELECT COALESCE(NULL, d * (1.0 - 1.0)) FROM v", text(&[&[Some("0.000")], &[Some("0.000")], &[Some("0.000")]])),
            ("SELECT CASE WHEN k > 0 THEN d * CAST(0 AS DECIMAL(5, 2)) ELSE d END FROM v", text(&[&[Some("0.0000")], &[Some("-3.2500")], &[Some("2.0000")]])),
            ("SELECT d % 1 FROM v", text(&[&[Some("0.50")], &[Some("-0.25")], &[Some("0.00")]])),
            ("SELECT COALESCE(NULL, d % 1.0) FROM v", text(&[&[Some("0.50")], &[Some("-0.25")], &[Some("0.00")]])),
            ("SELECT n * 0, n % 1 FROM v", text(&[&[Some("0.00"), Some("0.25")], &[None, None], &[Some("0.00"), Some("0.00")]])),
            ("SELECT k * 0, k % 1, d * 2 FROM v", text(&[&[Some("0"), Some("0"), Some("7.00")], &[Some("0"), Some("0"), Some("-6.50")], &[Some("0"), Some("0"), Some("4.00")]])),
        ] {
            assert_eq!(answer(&ctx, q).await.1, want, "{q}");
        }
        // (a column keeps its name, and the product its type)
        for q in ["SELECT d % 1 FROM v", "SELECT n * 0, n % 1 FROM v"] {
            assert_eq!(answer(&ctx, q).await.0, answer(&plain, q).await.0, "{q}");
        }
        assert_eq!(answer(&ctx, "SELECT d * 0.0 AS z FROM v").await.0, ["z: Decimal128(12, 3)"]);
    }

    /// A comparison written value first is merged with the column's others as the same comparison (`ValuesRight`), in a
    /// WHERE and a join's ON: without the rule, DataFusion's filter pushdown made `s = 'b' AND 'b' = s` FALSE and let 'b'
    /// into `s <= 'b' AND 'b' > s`. (The
    /// simplifier writes `'b' = s` column first itself where the value is a literal as written; a lake's text is a
    /// Utf8View, so 'b' is a cast until it is folded, and stays first.)
    #[tokio::test]
    async fn a_value_written_first_is_the_same_comparison() {
        use datafusion::arrow::array::{ArrayRef, BooleanArray, RecordBatch, StringViewArray};
        let s: ArrayRef = Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), Some("b"), Some("c"), None]));
        let t: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false), Some(false), None, Some(true)]));
        let batch = RecordBatch::try_from_iter(vec![("s", s), ("t", t)]).unwrap();
        let (ctx, plain) = (session(), session_without(Some("pondra_values_right")));
        ctx.register_batch("v", batch.clone()).unwrap();
        plain.register_batch("v", batch).unwrap();
        let count = |w: &str| format!("SELECT count(*) FROM v WHERE {w}");
        assert_eq!(first(&plain, &count("s = 'b' AND 'b' = s")).await, "0", "DataFusion's answer, without the rule");
        for (w, want) in [
            ("s = 'b' AND 'b' = s", "2"),
            ("s <= 'b' AND 'b' > s", "1"),
            ("'b' > s AND s <= 'b'", "1"),
            ("s >= 'b' AND 'b' < s", "1"),
            ("NOT (s <> 'b' OR 'b' <> s)", "2"),
            ("s > 'a' AND 'c' >= s AND 'b' <= s", "3"),
            ("NOT (t > false) AND (('ab' = 'b') > t)", "0"),
            ("t >= true AND true = t", "2"),
        ] {
            assert_eq!(first(&ctx, &count(w)).await, want, "{w}");
        }
        // (a join's ON too: the pushdown moves a LEFT JOIN's comparisons of its right side into a filter there, 11-03 audit H6)
        let joined = |on: &str| format!("SELECT count(b.s) FROM v AS a LEFT JOIN v AS b ON a.s = b.s AND {on}");
        assert_eq!(first(&plain, &joined("b.s = 'b' AND 'b' = b.s")).await, "0", "DataFusion's answer, without the rule");
        for (on, want) in [("b.s = 'b' AND 'b' = b.s", "4"), ("b.s <= 'b' AND 'b' > b.s", "1"), ("'b' > b.s AND b.s <= 'b'", "1")] {
            assert_eq!(first(&ctx, &joined(on)).await, want, "{on}");
        }
    }

    /// A DECIMAL literal takes its column's scale (`ScaledLiterals`): every answer, type and output name
    /// is the one the session without the rule gives, and the plan writes the literal at the column's
    /// scale where it can (`1 - d`, `2.5 - d`) and as written where it can't (1.005 has more places than
    /// the column's 2; CAST(1 AS DECIMAL(37, 0)) would make 39 digits).
    #[tokio::test]
    async fn a_decimal_literal_takes_its_columns_scale() {
        use datafusion::arrow::array::{ArrayRef, Decimal128Array, RecordBatch};
        use datafusion::arrow::datatypes::{Field, Schema};
        let column: ArrayRef = Arc::new(Decimal128Array::from(vec![Some(5i128), Some(-125), None]).with_precision_and_scale(15, 2).unwrap());
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Decimal128(15, 2), true)]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
        let (ctx, plain) = (session(), session_without(Some("pondra_scaled_literals")));
        ctx.register_batch("li", batch.clone()).unwrap();
        plain.register_batch("li", batch).unwrap();
        // (a plan shows a literal as its Debug form: `Decimal128(1,20,0)`, its value and then its precision and scale)
        assert!(plan_of(&plain, "SELECT 1 - d FROM li").await.contains("Decimal128(1,20,0)"), "the literal's type, without the rule");
        let cases: [(&str, [Option<&str>; 3]); 7] = [
            ("SELECT 1 - d FROM li", [Some("0.95"), Some("2.25"), None]),
            ("SELECT 1 + d FROM li", [Some("1.05"), Some("-0.25"), None]),
            ("SELECT d - 1 FROM li", [Some("-0.95"), Some("-2.25"), None]),
            ("SELECT 2.5 - d FROM li", [Some("2.45"), Some("3.75"), None]),
            ("SELECT d + 100 FROM li", [Some("100.05"), Some("98.75"), None]),
            ("SELECT 1.005 - d FROM li", [Some("0.955"), Some("2.255"), None]),
            ("SELECT CAST(1 AS DECIMAL(37, 0)) - d FROM li", [Some("0.95"), Some("2.25"), None]),
        ];
        for (sql, want) in cases {
            let (got_types, got) = answer(&ctx, sql).await;
            assert_eq!((got_types, got.clone()), answer(&plain, sql).await, "{sql}: the types, names and answers without the rule");
            assert_eq!(got.iter().map(|r| r[0].as_deref()).collect::<Vec<_>>(), want, "{sql}");
        }
        let sum = "SELECT sum(d * (1 - d)) FROM li";
        let (_, got) = answer(&ctx, sum).await;
        assert_eq!(got, answer(&plain, sum).await.1, "{sum}");
        let total: f64 = got[0][0].as_deref().unwrap().parse().unwrap();
        assert!((total + 2.765).abs() < 1e-9, "0.05 * 0.95 - 1.25 * 2.25 is -2.765, got {total}");
        for (sql, text) in [
            ("SELECT 1 - d FROM li", "Decimal128(1.00,22,2)"),
            ("SELECT 2.5 - d FROM li", "Decimal128(2.50,3,2)"),
            ("SELECT 1.005 - d FROM li", "Decimal128(1.005,4,3)"),
            ("SELECT CAST(1 AS DECIMAL(37, 0)) - d FROM li", "Decimal128(1,37,0)"),
        ] {
            let plan = plan_of(&ctx, sql).await;
            assert!(plan.contains(text), "{sql}: {text} in the plan:\n{plan}");
        }
    }

    /// A DECIMAL product runs as `pondra_multiply` (`multiply::Products`) and gives the answers, types, names and
    /// nullability the `*` gives without it, values past i32 and negatives included; a literal written at its
    /// column's scale in a ROLLUP's children (`rewrite_typed`) keeps the set's own name and answers.
    #[tokio::test]
    async fn a_decimal_product_is_the_same_answer_in_native_integers() {
        use datafusion::arrow::array::{ArrayRef, Decimal128Array, Int16Array, Int32Array, Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{Field, Schema};
        let dec = |v: Vec<Option<i128>>, p: u8, s: i8| -> ArrayRef { Arc::new(Decimal128Array::from(v).with_precision_and_scale(p, s).unwrap()) };
        let table = |fields: Vec<Field>, columns: Vec<ArrayRef>| RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        // (a = 123456789012.34 and -99999999999.99 past i32; b has a NULL; the values keep every product in i128)
        let t = table(
            vec![
                Field::new("k", DataType::Int32, false),
                Field::new("a", DataType::Decimal128(15, 2), false),
                Field::new("b", DataType::Decimal128(15, 2), true),
                Field::new("c", DataType::Decimal128(15, 4), false),
                Field::new("n", DataType::Decimal128(10, 2), false),
                Field::new("m", DataType::Decimal128(10, 2), false),
                Field::new("h", DataType::Int16, false),
                Field::new("q", DataType::Int64, true),
            ],
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2, 2, 3])),
                dec(vec![Some(150), Some(-225), Some(12_345_678_901_234), Some(5), Some(-9_999_999_999_999)], 15, 2),
                dec(vec![Some(200), None, Some(250), Some(-12_500), Some(9_999_999_999_999)], 15, 2),
                dec(vec![Some(5_000), Some(12_500), Some(-30_000), Some(1), Some(0)], 15, 4),
                dec(vec![Some(1_234_567_890), Some(-150), Some(0), Some(5), Some(99)], 10, 2),
                dec(vec![Some(-150), Some(200), Some(7), Some(5), Some(-99)], 10, 2),
                Arc::new(Int16Array::from(vec![3, -4, i16::MAX, 0, i16::MIN])),
                Arc::new(Int64Array::from(vec![Some(3), None, Some(i64::MAX), Some(-7), Some(i64::MIN)])),
            ],
        );
        let u = table(vec![Field::new("x", DataType::Decimal128(31, 4), true)], vec![dec(vec![Some(30_000), Some(-62_500), Some(3_086_419_725_308_500), Some(7)], 31, 4)]);
        let ten37 = 10i128.pow(37);
        let big = table(vec![Field::new("x", DataType::Decimal128(38, 0), false), Field::new("y", DataType::Decimal128(38, 0), false)], vec![dec(vec![Some(ten37)], 38, 0), dec(vec![Some(ten37)], 38, 0)]);
        let (ctx, plain, scaled) = (session(), session_without(Some("pondra_decimal_products")), session_without(Some("pondra_scaled_literals")));
        for c in [&ctx, &plain, &scaled] {
            c.register_batch("t", t.clone()).unwrap();
            c.register_batch("u", u.clone()).unwrap();
            c.register_batch("big", big.clone()).unwrap();
        }
        assert!(plan_of(&ctx, "SELECT a * b FROM t").await.contains("pondra_multiply"));
        assert!(!plan_of(&plain, "SELECT a * b FROM t").await.contains("pondra_multiply"));
        // (a whole number is read as it is, with no cast; one cast to another DECIMAL than its type's keeps it)
        for (sql, call) in [("SELECT q * n FROM t", "pondra_multiply(t.q, t.n)"), ("SELECT n * k FROM t", "pondra_multiply(t.n, t.k)"), ("SELECT CAST(k AS DECIMAL(12, 0)) * n FROM t", "pondra_multiply(CAST(t.k AS Decimal128(12, 0)), t.n)")] {
            let plan = plan_of(&ctx, sql).await;
            assert!(plan.contains(call), "{sql}: {call} in {plan}");
        }
        let same = [
            "SELECT a * b FROM t ORDER BY k, a",
            "SELECT a * 1.5 FROM t ORDER BY k, a",
            "SELECT 2.25 * a FROM t ORDER BY k, a",
            "SELECT a * (1 - b) FROM t ORDER BY k, a",
            "SELECT a * (1 - b) * (1 + c) FROM t ORDER BY k, a",
            "SELECT c * (a * b) FROM t ORDER BY k, a",
            "SELECT k, sum(a * (1 - b)) FROM t GROUP BY k ORDER BY k",
            "SELECT a FROM t WHERE a * b > 0 ORDER BY k, a",
            "SELECT a * b AS p, count(*) AS n FROM t GROUP BY a * b ORDER BY p NULLS LAST",
            "SELECT a * b AS p, count(*) AS n FROM t GROUP BY ROLLUP (a * b) ORDER BY p NULLS LAST, n",
            "SELECT k FROM t ORDER BY a * b, k",
            "SELECT k, sum(a * b) OVER (PARTITION BY k) AS s FROM t ORDER BY k, a",
            "SELECT t.k, u.x FROM t JOIN u ON t.a * t.b = u.x ORDER BY t.k, u.x",
            "SELECT sum(a * b), avg(a * b) FROM t",
            "SELECT n * m FROM t ORDER BY k, a",
            "SELECT q * b, b * q, k * n, h * a, q * 1.5, 2.25 * h, q * 0.5 * n FROM t ORDER BY k, a",
            "SELECT sum(q * n), avg(k * a), sum(q * q * n) FROM t WHERE q BETWEEN -1000 AND 1000 AND h * a < 5000",
            "SELECT CAST(q AS DECIMAL(20, 1)) * n, CAST(k AS DECIMAL(12, 0)) * n, CAST(q AS DECIMAL(20, 0)) * CAST(k AS DECIMAL(10, 0)) FROM t WHERE k < 3 AND q < 9 ORDER BY k, a",
        ];
        for sql in same {
            assert_eq!(answer(&ctx, sql).await, answer(&plain, sql).await, "{sql}: the types, names and answers without the rule");
        }
        let rollup = "SELECT 1 - a AS p, count(*) AS n FROM t GROUP BY ROLLUP (1 - a) ORDER BY p NULLS LAST, n";
        assert_eq!(answer(&ctx, rollup).await, answer(&scaled, rollup).await, "{rollup}: a literal in a ROLLUP, rewritten");
        // (the answers written out: 1.50 × 2.00, NULL, 0.05 × -125.00, 123456789012.34 × 2.50, in key then value order)
        let got = answer(&ctx, "SELECT a * b FROM t ORDER BY k, a").await.1;
        let want: Vec<Vec<Option<String>>> = [None, Some("3.0000"), Some("-6.2500"), Some("308641972530.8500")].into_iter().map(|v| vec![v.map(String::from)]).collect();
        assert_eq!(got[..4].to_vec(), want);
        // (a product of two NOT NULL values is NOT NULL, a product with a nullable one nullable, in both)
        for c in [&ctx, &plain] {
            let plan = c.sql("SELECT n * m, a * b FROM t").await.unwrap().into_optimized_plan().unwrap();
            let schema = plan.schema();
            assert!(!schema.field(0).is_nullable() && schema.field(1).is_nullable(), "{}", plan.display_indent());
        }
        // (on table columns, so no constant folding: the product of two values near 10^37 overflows in both, with the same error)
        let overflow = "SELECT x * y FROM big";
        let with = ctx.sql(overflow).await.unwrap().collect().await.unwrap_err().to_string();
        let without = plain.sql(overflow).await.unwrap().collect().await.unwrap_err().to_string();
        assert_eq!(with, without, "{overflow}");
        assert!(with.contains("Overflow happened on"), "{with}");
    }

    /// A DECIMAL quotient keeps 16 places, rounded, as Postgres's (`divide::Quotients`): `71 / 3.0` was 23.6666, cut, as a
    /// DECIMAL(25, 4), and TPC-DS q83's shares, three divisions deep, were wrong from their ninth digit. Names, NULLs, a
    /// zero divisor, GROUP BY, UNION, a recursive CTE, SAFE_DIVIDE and Spark SQL's `/`, and an integer's `/` left as it was.
    #[tokio::test]
    async fn a_decimal_quotient_keeps_16_places_rounded() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{Field, Schema};
        let ctx = session();
        crate::dialect_fns::register(&ctx);
        let one = |sql: &'static str, ty: &'static str, value: &'static str| (sql, ty, value);
        for (sql, ty, value) in [
            one("SELECT 71 / 3.0 AS q", "q: Decimal128(37, 16)", "23.6666666666666667"),
            one("SELECT -71 / 3.0 AS q", "q: Decimal128(37, 16)", "-23.6666666666666667"),
            one("SELECT 1.0 / 3 AS q", "q: Decimal128(17, 16)", "0.3333333333333333"),
            one("SELECT 2.00 / 3.00 AS q", "q: Decimal128(19, 16)", "0.6666666666666667"),
            one("SELECT 1.5 / 1 AS q", "q: Decimal128(17, 16)", "1.5000000000000000"),
            one("SELECT 1.000000000000000000 / 3 AS q", "q: Decimal128(19, 18)", "0.333333333333333333"),
            one("SELECT 71 / 3 AS q", "q: Int64", "23"),
            one("SELECT 71 / 3.0::double AS q", "q: Float64", "23.666666666666668"),
            one("SELECT safe_divide(71, 3.0) AS q", "q: Decimal128(37, 16)", "23.6666666666666667"),
        ] {
            let (types, rows) = answer(&ctx, sql).await;
            assert_eq!((types[0].as_str(), rows[0][0].as_deref()), (ty, Some(value)), "{sql}");
        }
        assert_eq!(answer(&ctx, "SELECT safe_divide(1.0, 0) AS q").await.1, vec![vec![None]], "SAFE_DIVIDE's zero divisor: NULL");
        assert_eq!(answer(&ctx, "SELECT NULL / 3.0 AS q, 3.0 / NULL AS r").await.1, vec![vec![None, None]]);
        let zero = ctx.sql("SELECT 1.0 / 0").await.unwrap().collect().await.unwrap_err().to_string();
        assert!(zero.contains("Divide by zero error"), "{zero}");
        // (q83's shares and average, on its first item's quantities)
        let t = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false), Field::new("sr", DataType::Int64, true), Field::new("cr", DataType::Int64, false), Field::new("wr", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(Int64Array::from(vec![Some(27), None])), Arc::new(Int64Array::from(vec![37, 1])), Arc::new(Int64Array::from(vec![7, 2]))],
        )
        .unwrap();
        ctx.register_batch("q", t).unwrap();
        let (types, rows) = answer(&ctx, "SELECT (sr * 1.0000) / (sr + cr + wr) / 3.0000 * 100 AS sr_dev, (sr + cr + wr) / 3.0 AS average, cr / 3.0 FROM q ORDER BY k").await;
        assert_eq!(types[..2], ["sr_dev: Decimal128(38, 16)", "average: Decimal128(37, 16)"]);
        assert!(types[2].starts_with("q.cr / ") && types[2].ends_with(": Decimal128(37, 16)"), "a column keeps `/`'s name: {}", types[2]);
        let some = |v: &[&str]| v.iter().map(|v| (!v.is_empty()).then(|| v.to_string())).collect::<Vec<_>>();
        assert_eq!(rows, vec![some(&["12.6760563380281700", "23.6666666666666667", "12.3333333333333333"]), some(&["", "", "0.3333333333333333"])]);
        let plan = plan_of(&ctx, "SELECT cr / 3.0 FROM q").await;
        assert!(plan.contains(crate::divide::NAME), "{plan}");
        for sql in [
            "SELECT k, sum(cr / 3.0) AS s FROM q GROUP BY k ORDER BY k",
            "SELECT cr / 3.0 AS g, count(*) AS n FROM q GROUP BY cr / 3.0 ORDER BY g",
            "SELECT k FROM q WHERE cr / 3.0 > 1 ORDER BY k",
            "SELECT cr / 3.0 AS v FROM q UNION ALL SELECT 2.5 ORDER BY v",
            "WITH RECURSIVE r(n, x) AS (SELECT 1, 1.0 UNION ALL SELECT n + 1, x / 3 FROM r WHERE n < 3) SELECT n, x FROM r ORDER BY n",
        ] {
            let (types, rows) = answer(&ctx, sql).await;
            assert!(!rows.is_empty(), "{sql}: {types:?}");
        }
        assert_eq!(answer(&ctx, "SELECT k, sum(cr / 3.0) AS s FROM q GROUP BY k ORDER BY k").await.1[0][1].as_deref(), Some("12.3333333333333333"));
        // (Spark SQL's `/`, as `sparksql.rs` writes it: two DECIMALs with Spark's type, rounded; anything else fractional)
        ctx.register_udf(crate::divide::spark().as_ref().clone());
        let sql = "SELECT spark_divide(71, 3.0) AS q, spark_divide(CAST(10.00 AS DECIMAL(10, 2)), 3) AS p, spark_divide(7, 2) AS h, spark_divide(cr, 2) AS c FROM q ORDER BY k";
        let (types, rows) = answer(&ctx, sql).await;
        assert_eq!(types, ["q: Decimal128(9, 6)", "p: Decimal128(14, 6)", "h: Float64", "c: Float64"], "Spark's types: a whole literal a DECIMAL of its digits");
        assert_eq!(rows, vec![some(&["23.666667", "3.333333", "3.5", "18.5"]), some(&["23.666667", "3.333333", "3.5", "0.5"])]);
        let zero = ctx.sql("SELECT spark_divide(7, 0)").await.unwrap().collect().await;
        assert!(zero.is_err_and(|e| e.to_string().contains("Divide by zero")), "a zero divisor is refused, as Spark's ANSI `/` refuses it");
    }

    /// A number with an exponent is a whole decimal (`WholeLiterals`): a cast of `1e15` to a float is
    /// the float it was written as, its type is a decimal at scale 0 (a `Decimal256` past 38 digits, a
    /// float past 76), and exact decimals beside it keep their types.
    #[tokio::test]
    async fn exponents_are_whole_decimals() {
        use datafusion::arrow::array::{Array, Float64Array};
        let ctx = session();
        for (sql, want) in [("SELECT CAST(1e15 AS DOUBLE)", 1e15), ("SELECT CAST(1e22 AS DOUBLE)", 1e22)] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let got = batches[0].column(0).as_any().downcast_ref::<Float64Array>().unwrap().value(0);
            assert_eq!(got, want, "{sql}");
        }
        for (sql, want) in [
            ("SELECT arrow_typeof(1e15)", "Decimal128(16, 0)"),
            ("SELECT arrow_typeof(1e40)", "Decimal256(41, 0)"),
            ("SELECT arrow_typeof(1e100)", "Float64"),
            ("SELECT arrow_typeof(1.5)", "Decimal128(2, 1)"),
            ("SELECT 1e15 + 1", "1000000000000001"),
            ("SELECT 2.5e3", "2500"),
        ] {
            assert_eq!(first(&ctx, sql).await, want, "{sql}");
        }
    }

    /// A session with the physical rules too (`physical_rules()`, as the engine has them), without the one named.
    fn physical_session(without: Option<&str>) -> datafusion::prelude::SessionContext {
        use datafusion::execution::SessionStateBuilder;
        let state = SessionStateBuilder::new()
            .with_config(config(SessionConfig::new()))
            .with_default_features()
            .with_analyzer_rules(analyzer_rules())
            .with_optimizer_rules(rules())
            .with_physical_optimizer_rules(physical_rules().into_iter().filter(|r| Some(r.name()) != without).collect())
            .build();
        datafusion::prelude::SessionContext::new_with_state(state)
    }

    /// A table of `n` (src, dst) rows over `nodes` nodes, pseudo-random (a hash of the row number), as BIGINT columns.
    fn edge_batch(n: u64, nodes: u64) -> datafusion::arrow::array::RecordBatch {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{Field, Schema};
        let mix = |x: u64| {
            let z = x.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let z = (z ^ (z >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z ^ (z >> 32)
        };
        let column = |offset: u64| -> ArrayRef { Arc::new(Int64Array::from((0..n).map(|i| (mix(i + offset) % nodes) as i64).collect::<Vec<_>>())) };
        let schema = Arc::new(Schema::new(vec![Field::new("src", DataType::Int64, false), Field::new("dst", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![column(0), column(n)]).unwrap()
    }

    /// The build side (the left input) of the first hash join in a physical plan.
    fn build_side_of(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        match plan.downcast_ref::<HashJoinExec>() {
            Some(j) => Some(Arc::clone(j.left())),
            None => plan.children().into_iter().find_map(build_side_of),
        }
    }

    /// A filter for a ranking's first K answers as the ranking alone does, whatever a session's `enable_window_topn`: DataFusion's
    /// rule of that name took the third's filter for the ranking's, gave the second six rows of each `c`, and panicked over the first.
    #[tokio::test]
    async fn a_rankings_first_rows_are_its_own_by_no_heap() {
        let session = || crate::engine::session(SessionConfig::new(), std::sync::Arc::new(datafusion::execution::runtime_env::RuntimeEnv::default()));
        let ctx = session();
        ctx.sql("SET datafusion.optimizer.enable_window_topn = true").await.unwrap().collect().await.unwrap();
        ctx.sql("CREATE TABLE s (c INT, v INT, w INT) AS SELECT x % 3, (x * 7) % 2, x FROM generate_series(1, 300) AS t(x)").await.unwrap().collect().await.unwrap();
        let rows = async |sql: &str| {
            assert!(!plan_text(&ctx, sql).await.contains("TopKExec"), "{sql}");
            ctx.sql(sql).await.unwrap().collect().await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>()
        };
        for (ranking, cut, left) in [
            ("row_number() OVER (PARTITION BY c)", "rk <= 5", 15),
            ("row_number() OVER (PARTITION BY c, c ORDER BY v, w)", "rk <= 3", 9),
            ("floor(random())::INT AS r, rank() OVER (PARTITION BY c ORDER BY w)", "r <= 5", 300),
            ("rank() OVER (PARTITION BY c ORDER BY c)", "rk <= 5", 300),
            ("rank() OVER (PARTITION BY c ORDER BY v)", "rk <= 2", 150),
            ("row_number() OVER (PARTITION BY c ORDER BY v)", "1 > rk", 0),
        ] {
            assert_eq!(rows(&format!("SELECT * FROM (SELECT c, v, w, {ranking} AS rk FROM s) WHERE {cut}")).await, left, "{ranking}");
        }
    }

    /// A ranking's filter over many partitions answers under a small pool. With a heap for each partition, KBs that never spill, the
    /// pool refused it: Nexmark's q9 view, the winning bid of each of 600,000 auctions, was refused every run (GCP gate 12-20).
    #[tokio::test]
    async fn a_ranking_over_many_partitions_answers_under_a_small_pool() {
        // (four threads, each sort holding its 10 MB to merge: the pool fits the sort of 400,000 rows, not 200,000 heaps)
        let small = datafusion::execution::runtime_env::RuntimeEnvBuilder::new().with_memory_limit(64 << 20, 1.0).build_arc().unwrap();
        let sql = "SELECT * FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC) AS rn \
                   FROM (SELECT x % 200000 AS k, (x * 7) % 1000 AS v FROM generate_series(1, 400000) AS t(x))) WHERE rn <= 1";
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4), small);
        let rows = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 200_000, "each partition's first row");
    }

    /// A query's physical plan as `displayable` shows it (inputs indented).
    async fn plan_text(ctx: &datafusion::prelude::SessionContext, sql: &str) -> String {
        use datafusion::physical_plan::displayable;
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        text
    }

    /// A query's physical plan as text, and whether its first hash join builds on a side that reads the work table.
    async fn builds_on_work_table(ctx: &datafusion::prelude::SessionContext, sql: &str) -> (String, bool) {
        use datafusion::physical_plan::displayable;
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let build = build_side_of(&plan).expect("a hash join in the plan");
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let builds = build.exists(|p| Ok(p.is::<WorkTableExec>())).unwrap();
        (text, builds)
    }

    /// A recursive reach over `edges` (200,000 rows, 20,000 nodes): its recursive term's join builds on the work
    /// table rather than on the edges, and the answer is the one `join_reordering = false` gives (the written order).
    #[tokio::test]
    async fn a_recursive_term_builds_on_its_work_table() {
        let reach = "WITH RECURSIVE reach(n) AS (SELECT 0 UNION SELECT e.dst FROM reach JOIN edges e ON e.src = reach.n) SELECT n FROM reach ORDER BY n";
        let (ctx, plain, written) = (physical_session(None), physical_session(Some("recursive_builds")), physical_session(Some("recursive_builds")));
        let edges = edge_batch(200_000, 20_000);
        for c in [&ctx, &plain, &written] {
            c.register_batch("edges", edges.clone()).unwrap();
        }
        written.sql("SET datafusion.optimizer.join_reordering = false").await.unwrap().collect().await.unwrap();
        let (plain_text, plain_builds) = builds_on_work_table(&plain, reach).await;
        assert!(!plain_builds, "DataFusion builds on the edges without the rule:\n{plain_text}");
        let (text, builds) = builds_on_work_table(&ctx, reach).await;
        assert!(builds, "the join builds on the work table:\n{text}");
        let (written_text, written_builds) = builds_on_work_table(&written, reach).await;
        assert!(written_builds, "join_reordering = false builds on the work table:\n{written_text}");
        let (got, want) = (answer(&ctx, reach).await, answer(&written, reach).await);
        assert!(got.1.len() > 1_000, "the reach is most of the graph: {} rows", got.1.len());
        assert_eq!(got, want, "the answer with the rule and with join_reordering = false");
    }

    /// Over `small` (100 rows) the plan is as DataFusion makes it: the same plan with and without the rule.
    #[tokio::test]
    async fn a_recursive_join_over_a_small_table_is_not_swapped() {
        let reach = "WITH RECURSIVE reach(n) AS (SELECT 0 UNION SELECT s.dst FROM reach JOIN small s ON s.src = reach.n) SELECT n FROM reach ORDER BY n";
        let (ctx, plain) = (physical_session(None), physical_session(Some("recursive_builds")));
        let small = edge_batch(100, 30);
        for c in [&ctx, &plain] {
            c.register_batch("small", small.clone()).unwrap();
        }
        assert_eq!(plan_text(&ctx, reach).await, plan_text(&plain, reach).await, "the plan over 100 rows is DataFusion's");
        assert_eq!(answer(&ctx, reach).await, answer(&plain, reach).await, "the answer");
    }

    /// A join outside any recursive query over `edges` is the same plan with and without the rule.
    #[tokio::test]
    async fn a_join_outside_a_recursive_query_is_untouched() {
        let (ctx, plain) = (physical_session(None), physical_session(Some("recursive_builds")));
        let (edges, small) = (edge_batch(200_000, 20_000), edge_batch(100, 30));
        for c in [&ctx, &plain] {
            c.register_batch("edges", edges.clone()).unwrap();
            c.register_batch("small", small.clone()).unwrap();
        }
        for sql in [
            "SELECT count(*) AS c FROM edges e JOIN small s ON e.src = s.src",
            "SELECT count(*) AS c FROM small s JOIN edges e ON e.src = s.src",
        ] {
            assert_eq!(plan_text(&ctx, sql).await, plan_text(&plain, sql).await, "{sql}");
        }
    }

    /// `FoldedCasts` folds a whole number's cast only where it fits the type exactly: one that doesn't stays a cast, which
    /// fails as the query runs, as it did.
    #[test]
    fn a_literal_cast_is_folded_only_where_it_fits() {
        use datafusion::logical_expr::Cast;
        let cast = |v: ScalarValue, t: DataType| Expr::Cast(Cast::new(Box::new(Expr::Literal(v, None)), t));
        assert_eq!(folded(&cast(ScalarValue::Int64(Some(2)), DataType::Int32)), Some(ScalarValue::Int32(Some(2))));
        assert_eq!(folded(&cast(ScalarValue::Int64(Some(-7)), DataType::Int16)), Some(ScalarValue::Int16(Some(-7))));
        assert_eq!(folded(&cast(ScalarValue::Int64(Some(3_000_000_000)), DataType::Int32)), None, "doesn't fit");
        assert_eq!(folded(&cast(ScalarValue::Int64(Some(-1)), DataType::UInt32)), None, "no negative unsigned");
        assert_eq!(folded(&cast(ScalarValue::Float64(Some(2.0)), DataType::Int32)), None, "a float rounds as it runs (`casts::Rounds`)");
        assert_eq!(folded(&cast(ScalarValue::Int64(Some(2)), DataType::Float64)), None, "only to a whole-number type");
    }

    /// `KeepTypes`: a `sum` beside a `count(DISTINCT …)` is the plain `sum`'s number in the plain `sum`'s type, and one too big
    /// for that type is refused, never wrapped. (The values here are bigger than their column's DECIMAL(7,2) says, as an Arrow
    /// array may hold: no number of real rows reaches DECIMAL(17,2)'s limit in a test.)
    #[tokio::test]
    async fn a_sum_beside_a_distinct_count_keeps_its_type_and_its_number() -> Result<()> {
        use datafusion::arrow::array::{Array, Decimal128Array, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion::prelude::SessionConfig;
        let ctx = crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()));
        let table = |name: &str, values: Vec<i128>| -> Result<()> {
            let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true), Field::new("d", DataType::Decimal128(7, 2), true)]));
            let a = Int64Array::from((0..values.len() as i64).map(|i| i % 3).collect::<Vec<_>>());
            let d = Decimal128Array::from(values).with_precision_and_scale(7, 2)?;
            let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(a), Arc::new(d)])?;
            ctx.register_table(name, Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![rows]])?))?;
            Ok(())
        };
        table("small", vec![150, 225, 300, 999_999, -4])?;
        table("big", vec![60_000_000_000_000_000; 4])?; // (each 6e14 at scale 2: four of them 2.4e15, past DECIMAL(17,2)'s 1e15)
        for t in ["small", "big"] {
            let plain = ctx.sql(&format!("SELECT sum(d) AS s FROM {t}")).await?.collect().await;
            let beside = ctx.sql(&format!("SELECT count(DISTINCT a) AS n, sum(d) AS s FROM {t}")).await?.collect().await;
            let sum = |b: &[RecordBatch], i: usize| (b[0].schema().field(i).data_type().clone(), b[0].column(i).as_any().downcast_ref::<Decimal128Array>().map(|c| c.value(0)));
            match (plain, beside) {
                (Ok(p), Ok(b)) => assert_eq!(sum(&b, 1), sum(&p, 0), "{t}: the same type and number"),
                (_, Err(e)) => assert!(t == "big" && e.to_string().contains("too large"), "{t}: refused, as too large for its type: {e}"),
                (Err(e), Ok(b)) => panic!("{t}: the plain sum failed ({e}) where the one beside a DISTINCT count gave {:?}", sum(&b, 1)),
            }
        }
        Ok(())
    }

    /// A table as the lake counts one, with no rows: its rows, and each column's distinct values and range (`size`).
    #[derive(Debug)]
    pub(crate) struct Counted(datafusion::arrow::datatypes::SchemaRef, datafusion::common::Statistics);

    #[async_trait::async_trait]
    impl datafusion::catalog::TableProvider for Counted {
        fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
            self.0.clone()
        }
        fn table_type(&self) -> datafusion::datasource::TableType {
            datafusion::datasource::TableType::Base
        }
        async fn scan(&self, _: &dyn datafusion::catalog::Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
            let schema = match projection {
                Some(p) => Arc::new(self.0.project(p)?),
                None => self.0.clone(),
            };
            Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema)))
        }
        fn statistics(&self) -> Option<datafusion::common::Statistics> {
            Some(self.1.clone())
        }
    }

    /// A `Counted` of so many rows, each column's name, distinct values and greatest value given.
    pub(crate) fn counted(rows: usize, columns: &[(&str, usize, i64)]) -> Arc<Counted> {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::common::{stats::Precision, ColumnStatistics, ScalarValue, Statistics};
        let schema = Arc::new(Schema::new(columns.iter().map(|c| Field::new(c.0, DataType::Int64, false)).collect::<Vec<_>>()));
        let column = |&(_, distinct, most): &(&str, usize, i64)| ColumnStatistics {
            distinct_count: Precision::Inexact(distinct),
            min_value: Precision::Inexact(ScalarValue::Int64(Some(0))),
            max_value: Precision::Inexact(ScalarValue::Int64(Some(most))),
            ..ColumnStatistics::new_unknown()
        };
        let stats = Statistics { num_rows: Precision::Inexact(rows), total_byte_size: Precision::Absent, column_statistics: columns.iter().map(column).collect() };
        Arc::new(Counted(schema, stats))
    }

    /// `sql`'s joins as `JoinOrder` leaves them: its tables in their order, whether it changed anything, and the step it gives back.
    async fn ordered(ctx: &datafusion::prelude::SessionContext, sql: &str) -> Result<(Vec<String>, bool, LogicalPlan)> {
        let mut plan = ctx.state().create_logical_plan(sql).await?;
        while !matches!(plan, LogicalPlan::Join(_)) {
            plan = plan.inputs()[0].clone();
        }
        let out = JoinOrder.rewrite(plan, &datafusion::optimizer::OptimizerContext::new())?;
        assert_eq!(out.tnr, TreeNodeRecursion::Jump, "it has gone to the inputs itself: {}", out.data);
        let tables = out.data.display_indent().to_string().lines().filter_map(|l| l.trim().strip_prefix("TableScan: ").map(str::to_string)).collect();
        Ok((tables, out.transformed, out.data))
    }

    /// A chain of joins is put in its order once, and the rule goes on to its inputs by itself: a chain in one of them is ordered
    /// too. One in that order already is left as it is, the same way.
    #[tokio::test]
    async fn a_chain_of_joins_is_ordered_once_and_so_is_one_below_it() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("big", counted(1_000_000, &[("a", 1_000, 1_000), ("b", 1_000_000, 1_000_000)]))?;
        ctx.register_table("mid", counted(100_000, &[("a", 1_000, 1_000)]))?;
        ctx.register_table("small", counted(10, &[("b", 10, 10)]))?;
        let below = "SELECT x.b FROM big x JOIN mid y ON x.a = y.a JOIN small z ON x.b = z.b GROUP BY x.b";
        let sql = format!("SELECT * FROM big JOIN mid ON big.a = mid.a JOIN small ON big.b = small.b JOIN ({below}) g ON g.b = big.b");
        let (order, changed, plan) = ordered(&ctx, &sql).await?;
        assert!(changed && order == ["small", "big", "small", "big", "mid", "mid"], "{plan}");
        let joins = plan.inputs()[0].clone();
        let again = JoinOrder.rewrite(joins, &datafusion::optimizer::OptimizerContext::new())?;
        assert_eq!((again.transformed, again.tnr), (false, TreeNodeRecursion::Jump), "{}", again.data);
        Ok(())
    }

    /// The first inputs of a chain are ordered among themselves where the whole of it is not worth another order: the last join's
    /// rows, the same in each, are most of what any of them costs.
    #[tokio::test]
    async fn the_first_joins_of_a_chain_are_ordered_whatever_the_last_one_costs() -> Result<()> {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_table("t0", counted(4_163, &[("a", 954, 1_000)]))?;
        ctx.register_table("t1", counted(530_387, &[("a", 848, 1_000), ("b", 8_275, 10_000), ("c", 2_031, 3_000)]))?;
        ctx.register_table("t2", counted(11, &[("b", 6, 10_000)]))?;
        ctx.register_table("t3", counted(388_700, &[("c", 58, 3_000)]))?;
        let (order, changed, plan) = ordered(&ctx, "SELECT * FROM t0 JOIN t1 ON t0.a = t1.a JOIN t2 ON t1.b = t2.b JOIN t3 ON t1.c = t3.c").await?;
        assert!(changed && order == ["t2", "t1", "t0", "t3"], "{plan}");
        Ok(())
    }

    /// TPC-DS q64's `cs_ui`, its catalog sales grouped by item, joined to the 72 items of a price and colour: the items'
    /// keys (`GroupOnlyJoined`) go down through the grouping's projection and join to the sales table, which they cut to
    /// fewer rows than the returns joined to it (`SemiJoinDown`'s `cuts`), not over the join of all 1.4 million returns.
    /// Keys that keep many items stay over the join, as before, and those of most items are left out.
    #[tokio::test]
    async fn a_few_keys_cut_a_big_table_before_its_join() -> Result<()> {
        let ctx = session();
        ctx.register_table("sales", counted(14_400_000, &[("s_item", 102_000, 102_000), ("s_order", 1_600_000, 1_600_000), ("s_price", 1_000, 1_000)]))?;
        ctx.register_table("returns", counted(1_440_000, &[("r_item", 102_000, 102_000), ("r_order", 1_440_000, 1_600_000), ("r_cash", 1_000, 1_000)]))?;
        ctx.register_table("items", counted(102_000, &[("i_item", 102_000, 102_000), ("i_price", 100, 99)]))?;
        // (the table the items' keys probe: the input of the semi join that reads them)
        let probed = |plan: &LogicalPlan| {
            let mut probed = None;
            plan.apply(|p| {
                if let LogicalPlan::Join(j) = p {
                    if j.join_type == JoinType::RightSemi && j.left.exists(|k| Ok(matches!(k, LogicalPlan::SubqueryAlias(a) if a.alias.table() == KEYS)))? {
                        probed = Some(j.right.display_indent().to_string());
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            probed
        };
        let sql = |price: u32| {
            format!(
                "WITH g AS (SELECT s_item, sum(s_price) AS sale, sum(r_cash) AS refund FROM sales, returns WHERE s_item = r_item AND s_order = r_order GROUP BY s_item) \
                 SELECT s_item, sale FROM g, items WHERE s_item = i_item AND i_price < {price}"
            )
        };
        let few = ctx.sql(&sql(1)).await?.into_optimized_plan()?;
        let cut = probed(&few).expect("the items' keys");
        assert!(cut.starts_with("TableScan: sales"), "the cheap items' keys cut the sales before their join:\n{cut}\n{}", few.display_indent());
        // (and the items under another name)
        let named = ctx.sql(&sql(1).replace("FROM g, items", "FROM g, items i").replace("i_item AND i_price", "i.i_item AND i.i_price")).await?.into_optimized_plan()?;
        let cut = probed(&named).expect("the keys of the items by another name");
        assert!(cut.starts_with("TableScan: sales"), "{cut}\n{}", named.display_indent());
        let drawn = ctx.sql(&sql(1).replace("FROM g, items", "FROM g, (SELECT * FROM items WHERE random() < 0.5) AS i")).await?.into_optimized_plan()?;
        assert!(probed(&drawn).is_none(), "half of the items, drawn once: {}", drawn.display_indent());
        let many = ctx.sql(&sql(45)).await?.into_optimized_plan()?;
        let over = probed(&many).expect("the items' keys");
        assert!(over.contains("Inner Join") && over.contains("TableScan: returns"), "keys of many items stay over the join:\n{over}");
        // (those of most items are read once alone, and so are more keys than there are rows to group)
        let most = ctx.sql(&sql(90)).await?.into_optimized_plan()?;
        assert!(probed(&most).is_none(), "{}", most.display_indent());
        let more = ctx.sql("SELECT i_item, n FROM (SELECT i_item, count(*) AS n FROM items GROUP BY i_item) AS g, sales WHERE i_item = s_item AND s_price < 100").await?.into_optimized_plan()?;
        assert!(probed(&more).is_none(), "{}", more.display_indent());
        // (TPC-DS q14's `cross_items`: of a DISTINCT that shows only items, a year's orders cut the sales before the join with every
        // item, which then only asks which items were sold)
        ctx.register_table("orders", counted(1_600_000, &[("o_order", 1_600_000, 1_600_000), ("o_year", 5, 5)]))?;
        let sold = ctx.sql("SELECT DISTINCT i_price FROM sales, items, orders WHERE s_item = i_item AND s_order = o_order AND o_year = 3").await?.into_optimized_plan()?;
        let text = sold.display_indent().to_string();
        assert!(!text.contains("Inner Join") && text.matches("Semi Join").count() == 2, "{text}");
        // (TPC-DS q25: a year's sales meet their returns, by two keys, before the items' names, which leave every one of them)
        let named = ctx.sql("SELECT i_price, sum(s_price), sum(r_cash) FROM sales, items, orders, returns WHERE s_order = o_order AND o_year = 3 AND s_item = i_item AND s_item = r_item AND s_order = r_order GROUP BY i_price").await?.into_optimized_plan()?;
        let text = named.display_indent().to_string();
        assert!(text.find("TableScan: items") > text.find("TableScan: returns"), "the items are joined last: {text}");
        // (a LIMIT's rows are counted as what it says, over a sort that took it in too)
        for sql in ["SELECT i_item FROM items LIMIT 7", "SELECT i_item FROM items ORDER BY i_price LIMIT 7"] {
            assert_eq!(size(&ctx.sql(sql).await?.into_optimized_plan()?).map(|s| s.rows), Some(7), "{sql}");
        }
        // (`another_value`: an order's nine sales are grouped to two values, where every order is asked for; a year's orders are looked
        // up, in a table or joined to their few cheap items, and so are the returns, one a key)
        for (asked, keyed, is) in [
            ("sales a", "a.s_order", true),
            ("(SELECT * FROM orders WHERE o_year = 3) a", "a.o_order", false),
            ("(SELECT sales.* FROM sales, items WHERE s_item = i_item AND i_price = 3) a", "a.s_order", false),
        ] {
            let plan = |of: &str| format!("SELECT count(*) FROM {asked} WHERE EXISTS (SELECT 1 FROM {of} AND {keyed} <> 0)");
            for (sql, is) in [(plan(&format!("sales b WHERE b.s_order = {keyed} AND b.s_item <> {keyed} + 1")), is), (plan(&format!("returns WHERE r_order = {keyed} AND r_item <> {keyed} + 1")), false)] {
                let text = ctx.sql(&sql).await?.into_optimized_plan()?.display_indent().to_string();
                assert_eq!(text.contains("__least_value"), is, "{sql}: {text}");
            }
        }
        Ok(())
    }

    /// What a semi join leaves is its keys' share of the values they are matched on.
    #[test]
    fn a_set_of_keys_keeps_its_share() {
        let sales = Size::whole(200_000, [("item", Some(1_000), None), ("order", Some(50_000), None)].into_iter());
        let (item, order) = (col("item"), col("order"));
        assert_eq!(sales.share_in(10, [&item].into_iter()), Some(0.01));
        assert_eq!(sales.share_in(5_000, [&item].into_iter()), Some(1.0));
        assert_eq!(sales.share_in(5_000, [&item, &order].into_iter()), Some(0.1), "by the column with the most values");
        assert_eq!(sales.share_in(5_000, [&col("price")].into_iter()), None);
    }

    /// A rule of these tests: its look finds the steps `kind` names, its analyze counts its runs, and `wraps` puts a
    /// projection over the plan (a rule that writes what a later one looks for).
    #[derive(Debug)]
    struct Probe {
        kind: fn(&LogicalPlan) -> bool,
        wraps: bool,
        ran: std::sync::atomic::AtomicUsize,
    }

    impl AnalyzerRule for Probe {
        fn name(&self) -> &str {
            "probe"
        }

        fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
            self.ran.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if !self.wraps {
                return Ok(plan);
            }
            let columns = plan.schema().columns().into_iter().map(Expr::Column);
            LogicalPlanBuilder::from(plan).project(columns)?.build()
        }
    }

    impl Looks for Probe {
        fn looks(&self, step: &LogicalPlan, _: &ConfigOptions) -> bool {
            (self.kind)(step)
        }
    }

    fn probe(kind: fn(&LogicalPlan) -> bool, wraps: bool) -> Arc<Probe> {
        Arc::new(Probe { kind, wraps, ran: std::sync::atomic::AtomicUsize::new(0) })
    }

    fn runs(p: &Probe) -> usize {
        p.ran.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The plan these tests run their rules over: a filter on a scan of `t`.
    fn scan_and_filter() -> Result<LogicalPlan> {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let table = datafusion::datasource::MemTable::try_new(Arc::new(schema), vec![vec![]])?;
        LogicalPlanBuilder::scan("t", datafusion::datasource::provider_as_source(Arc::new(table)), None)?.filter(col("id").gt(lit(1)))?.build()
    }

    /// `Looked` over `rules`, unchecked (the tests' own rules are not the front's).
    fn group(rules: Vec<Arc<dyn Looks>>) -> Looked {
        Looked { name: "probes", rules, check: false }
    }

    #[test]
    fn a_plan_no_rule_looks_at_runs_none() -> Result<()> {
        let plan = scan_and_filter()?;
        let config = ConfigOptions::default();
        let (sort, join) = (probe(|p| matches!(p, LogicalPlan::Sort(_)), false), probe(|p| matches!(p, LogicalPlan::Join(_)), false));
        let rules: Vec<Arc<dyn Looks>> = vec![sort.clone(), join.clone()];
        assert_eq!(group(rules).analyze(plan.clone(), &config)?, plan);
        assert_eq!((runs(&sort), runs(&join)), (0, 0), "no step of a scan and a filter is a sort or a join");
        let filter = probe(|p| matches!(p, LogicalPlan::Filter(_)), false);
        let rules: Vec<Arc<dyn Looks>> = vec![sort.clone(), filter.clone(), join.clone()];
        group(rules).analyze(plan, &config)?;
        assert_eq!((runs(&sort), runs(&filter), runs(&join)), (0, 1, 0), "only the rule whose look finds the filter runs, once");
        Ok(())
    }

    #[test]
    fn a_rule_runs_when_an_earlier_one_wrote_what_it_looks_for() -> Result<()> {
        let plan = scan_and_filter()?;
        let config = ConfigOptions::default();
        let writer = probe(|p| matches!(p, LogicalPlan::Filter(_)), true);
        let reader = probe(|p| matches!(p, LogicalPlan::Projection(_)), false);
        let rules: Vec<Arc<dyn Looks>> = vec![writer.clone(), reader.clone()];
        group(rules).analyze(plan.clone(), &config)?;
        assert_eq!((runs(&writer), runs(&reader)), (1, 1), "the writer wraps the plan in a projection, which the reader looks for");
        let alone = probe(|p| matches!(p, LogicalPlan::Projection(_)), false);
        let rules: Vec<Arc<dyn Looks>> = vec![alone.clone()];
        group(rules).analyze(plan, &config)?;
        assert_eq!(runs(&alone), 0, "over the same plan, with no writer before it, the reader finds no projection");
        Ok(())
    }

    /// A session the way Pondra makes one, with each of its analyzer rules checked (`analyzer_rules_checked`).
    async fn checked(config: SessionConfig) -> anyhow::Result<datafusion::prelude::SessionContext> {
        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion::execution::SessionStateBuilder;
        let ctx = crate::engine::session(config, Arc::new(RuntimeEnv::default()));
        let state = SessionStateBuilder::new_from_existing(ctx.state()).with_analyzer_rules(analyzer_rules_checked()).build();
        Ok(datafusion::prelude::SessionContext::new_with_state(state))
    }

    /// Each rule's statements, planned and collected in a checked session: none may fail with "its look missed". Tables
    /// `t` (the LATERAL tests' own: id, xs, n), `p` and `c` (prices), `a` and `b` (values).
    #[tokio::test]
    async fn every_rules_look_finds_what_it_changes() -> anyhow::Result<()> {
        let ctx = checked(crate::optimize::config(SessionConfig::new())).await?;
        let tables = [
            ("t", "SELECT * FROM (VALUES (1, make_array(1, 2, 3), 2), (2, CAST(NULL AS INT[]), 1), (3, CAST(make_array() AS INT[]), 3)) AS t(id, xs, n)"),
            ("p", "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) AS p(id, price)"),
            ("c", "SELECT * FROM (VALUES (1, 11), (2, 21)) AS c(id, price)"),
            ("a", "SELECT * FROM (VALUES (1), (1), (2)) AS a(x)"),
            ("b", "SELECT * FROM (VALUES (1), (2)) AS b(x)"),
        ];
        for (name, sql) in tables {
            ctx.register_table(name, ctx.sql(sql).await?.into_view())?;
        }
        let statements = [
            "SELECT 1e3 AS x",                                                                                     // WholeLiterals
            "SELECT round(v / 4, 1 + 1) = v AS x FROM (VALUES (1.5)) AS s(v)",                                     // WholeLiterals (`places`)
            "SELECT t.id, u.x FROM t CROSS JOIN LATERAL unnest(t.xs) AS u(x)",                                     // Lateral
            "SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2.5) s",                                                // WiderWins
            "SELECT p.id FROM p WHERE p.id = ANY (SELECT c.id FROM c)",                                            // Quantified
            "SELECT p.id, sum((SELECT c.price FROM c WHERE c.id = p.id)) AS s FROM p GROUP BY p.id",               // Lifted
            "SELECT p.id, (SELECT c.price FROM c WHERE c.id = p.id) AS v FROM p",                                  // OneRow
            "SELECT x FROM a INTERSECT ALL SELECT x FROM b",                                                       // SetsAll
            "SELECT CAST(TIMESTAMP '2024-01-02 03:04:05' AS TEXT) AS s",                                           // TextCasts
            "SELECT sum(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) AS s FROM b", // Excluded
            "SELECT 'abc' SIMILAR TO 'a%' AS m",                                                                   // SimilarTo
            r"SELECT 'a b' ~ '\mb' AS m",                                                                           // PgRegex
            r"SELECT substring('foo bar' FROM '\m(b..)') AS s",                                                     // PgRegex, a pattern substring plans
            "SELECT CAST('10.0.0.1' AS INET) AS ip",                                                               // column_types Casts
            "SELECT array_agg(DISTINCT x) AS l FROM (VALUES (2), (1), (2)) v(x)",                                  // OverLists
            "SELECT product(DISTINCT x) AS l FROM (VALUES (2.0), (1.0), (2.0)) v(x)",                              // Distincts
            "SELECT CAST(7 AS DECIMAL(10, 2)) / CAST(2 AS DECIMAL(10, 2)) AS q",                                   // Quotients
            "SELECT p.id, (SELECT max(c.price) FROM c WHERE c.id < p.id) AS v FROM p",                             // Correlated
            "SELECT p.id, l.n FROM p CROSS JOIN LATERAL (SELECT count(*) AS n FROM c WHERE c.id < p.id) l",         // Correlated, a LATERAL
            "SELECT v FROM (SELECT CASE WHEN id > 1 THEN price ELSE 0.5 END AS v FROM p) q WHERE EXISTS (SELECT 1 FROM c WHERE c.price > q.v)", // Mixed
            "SELECT CAST('2024-01-02' AS DATE) + x AS d FROM a GROUP BY ROLLUP (CAST('2024-01-02' AS DATE) + x)",  // SetMembers
            "SELECT x FROM a GROUP BY x, 1",                                                                       // SetMembers, a key twice
            "SELECT INTERVAL '1 day' = INTERVAL '24 hours' AS e",                                                  // SqlOrder
            "SELECT x FROM (VALUES (INTERVAL '1 day'), (INTERVAL '2 hours')) v(x) ORDER BY x",                     // SqlOrder, a sort
            "SELECT x FROM (VALUES (1.5), (-0.0), (0.0)) v(x) ORDER BY x",                                         // SqlOrder
            "SELECT x, row_number() OVER (ORDER BY x) AS r FROM (VALUES (1.5), (-0.0)) v(x)",                      // SqlOrder, a window
            "SELECT CAST(CAST(2.5 AS DOUBLE) AS INT) AS a",                                                        // Rounds
            "SELECT round(1.23456, CAST(2 AS INT)) AS r",                                                          // FoldedCasts
            "SELECT x FROM (VALUES (1), (2)) AS v(x) ORDER BY x LIMIT '1' OFFSET ' 0 '",                          // Quoted, a LIMIT
            "SELECT x, lag(x, '1') OVER (ORDER BY x) AS p FROM (VALUES (1), (2)) AS v(x)",                          // Quoted, a window's offset
        ];
        for sql in statements {
            let text = match crate::engine::sql(&ctx, sql).await {
                Ok(df) => df.collect().await.err().map(|e| format!("{e:?}")).unwrap_or_default(),
                Err(e) => format!("{e:?}"),
            };
            assert!(!text.contains("look missed"), "{sql}: {text}");
        }
        // (what a session in another time zone turns: `zones::Paired`, then `zones::InZone`)
        let zoned = checked(crate::optimize::config(SessionConfig::new())).await?;
        zoned.sql("SET datafusion.execution.time_zone = 'Asia/Karachi'").await?;
        for sql in [
            "SELECT now() >= DATE '2024-01-01' AS a, now() BETWEEN DATE '2024-01-01' AND DATE '2090-01-01' AS b, now() IN (DATE '2024-01-01') AS c", // Paired
            "SELECT now() - TIMESTAMP '2024-01-01 00:00:00' AS a",                                                                                // Paired, a difference
            "SELECT CAST(now() AS DATE) AS a, CAST('2024-01-01 00:00' AS TIMESTAMPTZ) AS b, TRY_CAST(DATE '2024-01-01' AS TIMESTAMPTZ) AS c",       // InZone, casts
            "SELECT date_trunc('day', arrow_cast(now(), 'Timestamp(Microsecond, Some(\"+00:00\"))')) AS a, now() + INTERVAL '1 day' AS b",          // InZone, a call and a sum
        ] {
            let text = match crate::engine::sql(&zoned, sql).await {
                Ok(df) => df.collect().await.err().map(|e| format!("{e:?}")).unwrap_or_default(),
                Err(e) => format!("{e:?}"),
            };
            assert!(!text.contains("look missed"), "{sql}: {text}");
        }
        // (Runnable: with no optimizer passes, a function is written as what it runs as)
        let mut config = crate::optimize::config(SessionConfig::new());
        config.options_mut().optimizer.max_passes = 0;
        let unoptimized = checked(config).await?;
        let sql = "SELECT arrow_cast(1, 'Int64') AS a";
        let text = match crate::engine::sql(&unoptimized, sql).await {
            Ok(df) => df.collect().await.err().map(|e| format!("{e:?}")).unwrap_or_default(),
            Err(e) => format!("{e:?}"),
        };
        assert!(!text.contains("look missed"), "{sql}: {text}");
        Ok(())
    }

    /// A function's rows over an outer column answer through the checked rules as they do without them.
    #[tokio::test]
    async fn a_functions_rows_over_an_outer_column_answer_checked() -> anyhow::Result<()> {
        let ctx = checked(crate::optimize::config(SessionConfig::new())).await?;
        ctx.register_table("t", ctx.sql("SELECT * FROM (VALUES (1, make_array(1, 2, 3)), (2, make_array(7))) AS t(id, xs)").await?.into_view())?;
        let rows = crate::engine::sql(&ctx, "SELECT t.id, (SELECT count(*) FROM unnest(t.xs)) AS n FROM t ORDER BY id").await?.collect().await?;
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&rows)?.to_string();
        assert!(text.contains("| 1  | 3 |") && text.contains("| 2  | 1 |"), "{text}");
        Ok(())
    }
}
