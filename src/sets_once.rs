//! A ROLLUP's, a CUBE's and GROUPING SETS' partial aggregate that looks each row up once while the groups are few: by all the keys, in
//! `few_groups`' table. Those groups then go up once for each set, as DataFusion's puts each row in once for each: with the set's
//! keys, NULLs in the others' places, and the same states. DataFusion's looks each row up by every set, so a CUBE of three keys does
//! eight times. Once there are too many groups, the rows left go to DataFusion's; longer strings in a key do not (`few_groups::Longs`).
//!
//! The answer is the same: what goes up are a partial aggregate's rows (its keys, the set, the states), and the final aggregate
//! merges them as it merges those of the partitions. One of the sets must be of all the keys, so that its groups are no more than
//! the rows go up as anyway. An aggregate that goes by its rows' order is DataFusion's: these groups come one after another. To
//! all that looks at a plan it stays the partial aggregate it was (`shown`).
use crate::few_groups::Few;
use crate::kept_order::exec_in_turn;
use crate::shown::Runs;
use datafusion::arrow::array::RecordBatch;
use datafusion::common::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::{evaluate_group_by, AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{EmptyRecordBatchStream, ExecutionPlan};
use futures::{stream, TryStreamExt};
use std::sync::Arc;

/// Such an aggregate, its groups found by all the keys while there are `most` or fewer.
#[derive(Debug)]
struct Once {
    most: usize,
    few: Few,
    /// The aggregate by all the keys, and the sets, over its groups.
    rows: Arc<dyn ExecutionPlan>,
    sets: PhysicalGroupBy,
}

/// How `plan` runs where it is a partial aggregate of such sets; None for any other plan.
pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, most: usize) -> Result<Option<Arc<dyn Runs>>> {
    let Some(a) = plan.downcast_ref::<AggregateExec>() else { return Ok(None) };
    let by = a.group_expr();
    if *a.mode() != AggregateMode::Partial || by.groups().len() < 2 || !by.groups().iter().any(|set| !set.contains(&true)) || a.limit_options().is_some() || !a.dynamic_expressions_produced().is_empty() || exec_in_turn(plan) {
        return Ok(None);
    }
    // (a state that is a list, `median`'s, holds each row anyway)
    for e in a.aggr_expr() {
        if e.state_fields()?.iter().any(|f| f.data_type().is_nested()) {
            return Ok(None);
        }
    }
    let all = PhysicalGroupBy::new_single(by.expr().to_vec());
    let rows: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(AggregateMode::Partial, all, a.aggr_expr().to_vec(), a.filter_expr().to_vec(), Arc::clone(a.input()), a.input_schema())?);
    let Some(few) = Few::over(&rows, most)? else { return Ok(None) };
    let schema = rows.schema();
    let column = |i: usize| (Arc::new(Column::new(schema.field(i).name(), i)) as Arc<dyn PhysicalExpr>, schema.field(i).name().clone());
    let sets = PhysicalGroupBy::new((0..by.expr().len()).map(column).collect(), by.null_expr().to_vec(), by.groups().to_vec(), true);
    Ok(Some(Arc::new(Once { most, few, rows, sets })))
}

impl Runs for Once {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { of(plan, self.most) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (begun, on) = (self.few.begin(&self.rows, partition, &ctx)?, self.few.hand(shown));
        let (sets, schema, input) = (self.sets.clone(), shown.schema(), shown.children()[0].schema());
        let by_set = move |groups: RecordBatch| -> Result<Vec<RecordBatch>> {
            let states = &groups.columns()[sets.expr().len()..];
            evaluate_group_by(&sets, &groups)?.into_iter().map(|keys| Ok(RecordBatch::try_new(Arc::clone(&schema), [&keys, states].concat())?)).collect()
        };
        let out = stream::once(async move {
            let mut begun = begun.await?;
            // (a partition of no rows is DataFusion's: the set of no keys has a row there too, `count(*)` 0)
            let rest = match begun.rest.take() {
                None if begun.groups.is_empty() => Some(Box::pin(EmptyRecordBatchStream::new(input)) as SendableRecordBatchStream),
                rest => rest,
            };
            let rest = rest.map(|rows| on(rows, partition, ctx)).transpose()?;
            Ok::<_, datafusion::error::DataFusionError>(begun.out(by_set, rest))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), out.try_flatten())))
    }

    fn metrics(&self) -> Option<MetricsSet> { self.few.metrics() }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::memory_pool::FairSpillPool;
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// ROLLUP, CUBE and GROUPING SETS answer as a GROUP BY of each set does, over few groups and many, NULL keys, strings longer than
    /// a view holds and than `few_groups::LONG` (which go to DataFusion's), filters that leave few rows and none, and aggregates of one state and of several; and the few are found once, the many handed on.
    #[tokio::test]
    async fn sets_answer_as_a_group_by_of_each() {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(3).with_batch_size(512), Arc::new(RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT CASE WHEN v % 7 = 0 THEN NULL ELSE v % 5 END AS a, arrow_cast('a key of some length ' || (v % 11), 'Utf8View') AS b, v * 7919 % 30011 AS c, DATE '2024-01-01' + CAST(v % 9 AS INT) AS d,
            CASE WHEN v % 13 = 0 THEN NULL ELSE v * 31 % 1000 END AS x, CAST(v * 37 % 1001 AS DECIMAL(12, 2)) / 4 AS m, CAST(v % 64 AS DOUBLE) / 8 AS f, arrow_cast(repeat('word ', CAST(v % 3 AS INT) * 30 + 3), 'Utf8View') AS e FROM generate_series(1, 40000) s(v)";
        ctx.sql(made).await.unwrap().collect().await.unwrap();
        let rows = |sql: String| {
            let ctx = ctx.clone();
            async move {
                let mut out = vec![];
                for b in ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap() {
                    out.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|")));
                }
                out.sort();
                out
            }
        };
        let aggs = "count(*), count(x), sum(x), min(b), max(d), avg(m), sum(m), avg(f), stddev(x), sum(x) FILTER (WHERE c % 2 = 0), bool_or(x > 990), min(x) FILTER (WHERE x > 995)";
        for (by, handed) in [("ROLLUP (a, b)", "handed_on=0"), ("ROLLUP (a)", "handed_on=0"), ("CUBE (c, b)", "handed_on=3"), ("ROLLUP (e)", "handed_on=3")] {
            let ran = rows(format!("EXPLAIN ANALYZE SELECT count(*), sum(x) FROM t GROUP BY {by}")).await.join("\n");
            assert!(ran.contains(handed), "{by}: {ran}");
        }
        for (by, sets) in [
            ("ROLLUP (a, b)", vec!["a, b", "a, NULL", "NULL, NULL"]),
            ("CUBE (d, a)", vec!["d, a", "d, NULL", "NULL, a", "NULL, NULL"]),
            ("ROLLUP (a)", vec!["a", "NULL"]),
            ("ROLLUP (e, a)", vec!["e, a", "e, NULL", "NULL, NULL"]),
            ("ROLLUP (c, b)", vec!["c, b", "c, NULL", "NULL, NULL"]),
            ("GROUPING SETS ((a, d), (d), (d))", vec!["a, d", "NULL, d", "NULL, d"]),
        ] {
            let keys = by.trim_start_matches(|c: char| c != '(').trim_matches(['(', ')']).split(')').next().unwrap().to_string();
            for filter in ["true", "x < 3", "x < 0"] {
                let got = rows(format!("SELECT {keys}, {aggs} FROM t WHERE {filter} GROUP BY {by}")).await;
                let each = |set: &&str| {
                    let grouped = set.split(", ").filter(|k| *k != "NULL").collect::<Vec<_>>().join(", ");
                    let types = set.split(", ").zip(keys.split(", ")).map(|(k, own)| if k == "NULL" { format!("CASE WHEN false THEN max({own}) END") } else { k.to_string() }).collect::<Vec<_>>().join(", ");
                    format!("SELECT {types}, {aggs} FROM t WHERE {filter}{}", if grouped.is_empty() { String::new() } else { format!(" GROUP BY {grouped}") })
                };
                let mut want = vec![];
                for set in &sets {
                    want.extend(rows(each(set)).await);
                }
                want.sort();
                assert!(got == want, "{by} where {filter}: {:?} against {:?}", got.iter().filter(|r| !want.contains(r)).take(3).collect::<Vec<_>>(), want.iter().filter(|r| !got.contains(r)).take(3).collect::<Vec<_>>());
            }
        }
    }

    /// Where the memory is refused, the groups found so far and the rows left still come to each set's; and an aggregate that goes
    /// by its rows' order has them in turn in every set.
    #[tokio::test]
    async fn little_memory_and_rows_in_turn() {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(FairSpillPool::new(3 << 20))).build_arc().unwrap();
        let config = SessionConfig::new().with_target_partitions(2).with_batch_size(512).with_sort_spill_reservation_bytes(64 << 10);
        let ctx = crate::engine::session(config, runtime);
        let one = |sql: &'static str| {
            let ctx = ctx.clone();
            async move { ctx.sql(sql).await.unwrap().collect().await.unwrap_or_else(|e| panic!("{sql}: {e}")).iter().map(|b| array_value_to_string(b.column(0), 0).unwrap()).collect::<Vec<_>>().join("") }
        };
        for (by, groups) in [("ROLLUP (a, b)", "4021"), ("ROLLUP (a)", "21"), ("CUBE (a, b)", "8021")] {
            let sql = format!("SELECT count(*)::text || ' ' || sum(n)::text FROM (SELECT count(*) AS n, approx_distinct(x) AS d, max(repeat('y', 100) || x) AS m FROM \
                (SELECT v % 20 AS a, v % 4000 AS b, v * 7919 % 30011 AS x FROM generate_series(1, 60000) s(v)) t GROUP BY {by}) u");
            let sets = by.matches(',').count() + if by.starts_with("CUBE") { 3 } else { 2 };
            assert_eq!(one(sql.leak()).await, format!("{groups} {}", 60000 * sets), "{by}");
        }
        assert_eq!(one("SELECT string_agg(v::text, ',') AS s, v % 2 AS g FROM generate_series(1, 6) s(v) GROUP BY ROLLUP (v % 2) ORDER BY g NULLS FIRST").await, "1,2,3,4,5,6");
    }
}
