//! A hash join whose build keys filter nothing (TPC-H q9 joins all of `orders` with `lineitem` so). In `PartitionMode::Partitioned`
//! every partition waits until all have built (`shared_bounds.rs`), and the filter they make is a range of all their keys and a
//! look in one table of their bits (ADR-192). A whole table's keys seldom lie in less of a range than those that point at them, so
//! no scan skips anything by it, and only an operator that checks rows one by one can use the rest: our `KeysExec`, or a
//! Parquet reader with `pushdown_filters` on. Where none is, this rule gives such a join a filter of its
//! own that holds nothing (`true`). DataFusion pushes no filter from a join that has one, and gathers its keys and waits for
//! them only for one a scan below holds, so the join then does neither. In one node, TPC-H q9 with the joins' filters on
//! against off: median 157 ms against 124 from memory, 301 against 269 from files. The gain of collected builds (`CollectLeft`:
//! TPC-DS q72 2.3x, q37 and q82 3x, `join_filters` and #1277) is left alone: their filter is a plain one a scan can use.
//! Their parts don't wait for each other: the first one's report is enough (invariant 520).
use crate::chosen::reads;
use crate::keys_below::KeysExec;
use crate::optimize::{any_exec, PhysicalLooks};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::Result;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::{lit, DynamicFilterPhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// Gives a join whose build side is a whole table, and whose probe side nothing filters by its keys, a filter of its own
/// that holds nothing (the module's doc).
#[derive(Debug)]
pub(crate) struct IdleKeys;

impl PhysicalLooks for IdleKeys {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool {
        any_exec(plan, &mut |p| p.downcast_ref::<HashJoinExec>().is_some_and(|j| *j.partition_mode() == PartitionMode::Partitioned))
    }
}

impl PhysicalOptimizerRule for IdleKeys {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown || config.execution.parquet.pushdown_filters || crate::optimize::spread(&plan) {
            return Ok(plan);
        }
        crate::optimize::execs_up(plan, &mut |p| {
            let Some(j) = p.downcast_ref::<HashJoinExec>() else { return Ok(Transformed::no(p)) };
            if !idle(j)? {
                return Ok(Transformed::no(p));
            }
            // (a filter that holds nothing, on the probe side's keys: DataFusion's own is then never made for this join)
            let probe = j.on().iter().map(|(_, k)| k.clone()).collect();
            let filter = Arc::new(DynamicFilterPhysicalExpr::new(probe, lit(true)));
            Ok(Transformed::yes(Arc::new(j.builder().build()?.with_dynamic_filter_expr(filter)?) as Arc<dyn ExecutionPlan>))
        })
        .data()
    }

    fn name(&self) -> &str {
        "idle_keys"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether join `j` filters nothing that its build keys could: it is `Partitioned` over a probe side in more than one
/// partition, its build side is a whole table (`whole`), no `KeysExec` is on its probe side (one would take its filter),
/// and it has no filter of its own yet (a scan may hold that one already).
fn idle(j: &HashJoinExec) -> Result<bool> {
    Ok(*j.partition_mode() == PartitionMode::Partitioned && j.right().properties().output_partitioning().partition_count() > 1 && whole(j.left()) && j.dynamic_expressions_produced().is_empty() && !crate::optimize::any_exec(j.right(), &mut |p| p.is::<KeysExec>()))
}

/// Whether `p` is a whole table, and only that: a scan with no predicate and no limit, under projections, repartitions,
/// coalesces, buffers and unions of such parts. A filtered build may leave keys in one partition alone, or none, and then
/// DataFusion's own filter is a plain one that a scan can use.
fn whole(p: &Arc<dyn ExecutionPlan>) -> bool {
    if p.fetch().is_some() {
        return false;
    }
    if let Some(s) = p.downcast_ref::<DataSourceExec>() {
        return matches!(reads(s.data_source().as_ref()), Some((_, None)));
    }
    if p.is::<UnionExec>() {
        return p.children().into_iter().all(whole);
    }
    let wraps = p.is::<ProjectionExec>() || p.is::<RepartitionExec>() || p.is::<CoalescePartitionsExec>() || p.is::<BufferExec>() || p.is::<crate::held::LeanExec>();
    wraps && p.children().into_iter().all(whole)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
    use std::path::{Path, PathBuf};

    /// `orders` (100,000 keys, each once), `lineitem` (200,000 rows, the keys of `orders` twice over) and `few` (10 keys), as
    /// Parquet files in a folder of their own, removed with the test.
    struct Folder(PathBuf);

    impl Drop for Folder {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn write(dir: &Path, name: &str, keys: Vec<i64>) {
        let values: Vec<i64> = (0..keys.len() as i64).collect();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false), Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(keys)), Arc::new(Int64Array::from(values))]).unwrap();
        let mut writer = ArrowWriter::try_new(std::fs::File::create(dir.join(format!("{name}.parquet"))).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn folder() -> Folder {
        let dir = std::env::temp_dir().join(format!("pondra-idle-keys-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        write(&dir, "orders", (0..100_000).collect());
        write(&dir, "lineitem", (0..200_000).map(|i| i % 100_000).collect());
        write(&dir, "few", (0..10).map(|i| i * 7).collect());
        Folder(dir)
    }

    /// The session with Pondra's rules, as the engine has them, four partitions, and the physical rules named left out.
    fn with_config(config: SessionConfig, without: &[&str]) -> SessionContext {
        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_analyzer_rules(crate::optimize::analyzer_rules())
            .with_optimizer_rules(crate::optimize::rules())
            .with_physical_optimizer_rules(crate::optimize::physical_rules().into_iter().filter(|r| !without.contains(&r.name())).collect())
            .build();
        SessionContext::new_with_state(state)
    }

    fn config() -> SessionConfig {
        crate::optimize::config(SessionConfig::new().with_target_partitions(4))
    }

    /// Both thresholds at 0: every join builds in parts (`Partitioned`), as a join of a million rows or more does.
    fn split() -> SessionConfig {
        let mut config = config();
        config.options_mut().optimizer.hash_join_single_partition_threshold = 0;
        config.options_mut().optimizer.hash_join_single_partition_threshold_rows = 0;
        config
    }

    async fn tables(ctx: &SessionContext, dir: &Folder) {
        for name in ["orders", "lineitem", "few"] {
            let path = dir.0.join(format!("{name}.parquet"));
            ctx.register_parquet(name, path.to_str().unwrap(), ParquetReadOptions::default()).await.unwrap();
        }
    }

    /// The plan as text, and the answer to `sql` as text.
    async fn plan_and_rows(ctx: &SessionContext, sql: &str) -> (String, String) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(false).to_string();
        let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        (text, pretty_format_batches(&batches).unwrap().to_string())
    }

    /// The plan's line for the scan of `file`.
    fn scan_of<'a>(text: &'a str, file: &str) -> &'a str {
        text.lines().find(|l| l.contains("DataSourceExec") && l.contains(file)).unwrap_or_default()
    }

    /// A Partitioned join of two whole tables: no scan holds the join's filter, and the answer is the same as with the
    /// joins' filters off.
    #[tokio::test]
    async fn a_partitioned_join_of_whole_tables_leaves_its_probe_scan_no_filter() {
        let dir = folder();
        let (ctx, off) = (with_config(split(), &[]), with_config(split().set_bool("datafusion.optimizer.enable_join_dynamic_filter_pushdown", false), &[]));
        tables(&ctx, &dir).await;
        tables(&off, &dir).await;
        let sql = "SELECT count(*), sum(o.v + l.v) FROM orders o JOIN lineitem l ON o.k = l.k";
        let (text, rows) = plan_and_rows(&ctx, sql).await;
        assert!(text.contains("mode=Partitioned"), "{text}");
        assert!(!scan_of(&text, "lineitem.parquet").contains("DynamicFilter"), "{text}");
        assert_eq!(rows, plan_and_rows(&off, sql).await.1);
    }

    /// A build side in two parts, as a table whose newest rows are still in the log is read: whole where each part is.
    #[tokio::test]
    async fn a_build_side_of_two_whole_parts_is_whole() {
        let dir = folder();
        let (ctx, off) = (with_config(split(), &[]), with_config(split().set_bool("datafusion.optimizer.enable_join_dynamic_filter_pushdown", false), &[]));
        tables(&ctx, &dir).await;
        tables(&off, &dir).await;
        for (part, holds) in [("few", false), ("few WHERE v < 5", true)] {
            let sql = format!("SELECT count(*), sum(o.v + l.v) FROM (SELECT k, v FROM orders UNION ALL SELECT k, v FROM {part}) o JOIN lineitem l ON o.k = l.k");
            let (text, rows) = plan_and_rows(&ctx, &sql).await;
            assert!(text.contains("mode=Partitioned") && text.contains("UnionExec"), "{text}");
            assert_eq!(scan_of(&text, "lineitem.parquet").contains("DynamicFilter"), holds, "{text}");
            assert_eq!(rows, plan_and_rows(&off, &sql).await.1);
        }
    }

    /// The same join with a WHERE on the build side: the build isn't a whole table, so DataFusion's filter comes down, and
    /// a scan holds it.
    #[tokio::test]
    async fn a_partitioned_join_with_a_filtered_build_side_has_a_scan_hold_its_filter() {
        let dir = folder();
        let (ctx, off) = (with_config(split(), &[]), with_config(split().set_bool("datafusion.optimizer.enable_join_dynamic_filter_pushdown", false), &[]));
        tables(&ctx, &dir).await;
        tables(&off, &dir).await;
        let sql = "SELECT count(*), sum(o.v + l.v) FROM orders o JOIN lineitem l ON o.k = l.k WHERE o.v < 50000";
        let (text, rows) = plan_and_rows(&ctx, sql).await;
        assert!(text.contains("mode=Partitioned"), "{text}");
        assert!(scan_of(&text, "lineitem.parquet").contains("DynamicFilter"), "{text}");
        assert_eq!(rows, plan_and_rows(&off, sql).await.1);
    }

    /// A CollectLeft join of whole tables: its probe scan holds its filter, as before this rule.
    #[tokio::test]
    async fn a_collected_join_of_whole_tables_has_its_probe_scan_hold_its_filter() {
        let dir = folder();
        let (ctx, off) = (with_config(config(), &[]), with_config(config().set_bool("datafusion.optimizer.enable_join_dynamic_filter_pushdown", false), &[]));
        tables(&ctx, &dir).await;
        tables(&off, &dir).await;
        let sql = "SELECT count(*), sum(f.v + l.v) FROM few f JOIN lineitem l ON f.k = l.k";
        let (text, rows) = plan_and_rows(&ctx, sql).await;
        assert!(text.contains("mode=CollectLeft"), "{text}");
        assert!(scan_of(&text, "lineitem.parquet").contains("DynamicFilter"), "{text}");
        assert_eq!(rows, plan_and_rows(&off, sql).await.1);
    }

    /// A Partitioned join whose probe side groups by the key takes its filter into the `KeysExec` under the aggregate, as
    /// before: the rule leaves such a join alone.
    #[tokio::test]
    async fn a_partitioned_join_grouping_its_probe_side_by_the_key_still_filters() {
        let dir = folder();
        let (ctx, off) = (with_config(split(), &[]), with_config(split().set_bool("datafusion.optimizer.enable_join_dynamic_filter_pushdown", false), &[]));
        tables(&ctx, &dir).await;
        tables(&off, &dir).await;
        let sql = "SELECT count(*), sum(s.n) FROM orders o JOIN (SELECT k, count(*) AS n FROM lineitem GROUP BY k) s ON o.k = s.k";
        let (text, rows) = plan_and_rows(&ctx, sql).await;
        assert!(text.contains("mode=Partitioned"), "{text}");
        assert!(text.contains("KeysExec"), "{text}");
        assert_eq!(rows, plan_and_rows(&off, sql).await.1);
    }

    /// Two joins on one probe column: the inner one's build is a whole table, and it is Partitioned; the outer one's build
    /// is `few`, collected, and filters the probe column, which reaches the lineitem scan through the inner join.
    #[tokio::test]
    async fn an_outer_collected_join_on_the_probe_column_of_an_idle_join_reaches_the_scan() {
        let dir = folder();
        let mut mixed = config();
        mixed.options_mut().optimizer.hash_join_single_partition_threshold_rows = 50_000; // (orders, at 1.6 MB, builds in parts; `few` is collected)
        let (ctx, off) = (with_config(mixed.clone(), &[]), with_config(mixed.set_bool("datafusion.optimizer.enable_join_dynamic_filter_pushdown", false), &[]));
        tables(&ctx, &dir).await;
        tables(&off, &dir).await;
        let sql = "SELECT count(*), sum(o.v + l.v + f.v) FROM orders o JOIN lineitem l ON o.k = l.k JOIN few f ON f.k = l.k";
        let (text, rows) = plan_and_rows(&ctx, sql).await;
        assert!(text.contains("mode=Partitioned") && text.contains("mode=CollectLeft"), "{text}");
        assert!(scan_of(&text, "lineitem.parquet").contains("DynamicFilter"), "{text}");
        assert_eq!(rows, plan_and_rows(&off, sql).await.1);
    }

    /// The rule's place: after `keys_below` and before the filters come down, and so before `keys_unused`.
    #[test]
    fn the_rule_runs_after_keys_below_and_before_the_post_filter_pushdown() {
        let names: Vec<String> = crate::optimize::physical_rules().iter().map(|r| r.name().to_string()).collect();
        let at = |name: &str| names.iter().position(|n| n == name).unwrap_or_else(|| panic!("no rule {name}: {names:?}"));
        assert!(at("keys_below") < at("idle_keys"), "{names:?}");
        assert_eq!(at("idle_keys") + 1, at("FilterPushdown(Post)"), "{names:?}");
        assert!(at("FilterPushdown(Post)") < at("keys_unused"), "{names:?}");
    }
}
