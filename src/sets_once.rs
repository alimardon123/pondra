//! A ROLLUP's, a CUBE's and GROUPING SETS' partial aggregate that looks each row up once while the groups are few: by all the keys, in
//! `few_groups`' table, and then those groups by each of the sets. DataFusion's looks each row up by every set, so a CUBE of three
//! keys does eight times. Once there are too many groups, the rows left go to DataFusion's.
//!
//! The answer is the same: what goes up are a partial aggregate's rows (its keys, the set, the states), and the final aggregate
//! merges them as it merges those of the partitions. One of the sets must be of all the keys, so that its groups are no more than
//! the rows go up as anyway. To all that looks at a plan it stays the partial aggregate it was (`shown`).
use crate::few_groups::Few;
use crate::shown::Runs;
use datafusion::arrow::array::{new_null_array, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Aggregate;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{EmptyRecordBatchStream, ExecutionPlan};
use futures::{stream, StreamExt, TryStreamExt};
use std::sync::Arc;

/// Such an aggregate, its groups found by all the keys while there are `most` or fewer.
#[derive(Debug)]
struct Once {
    most: usize,
    few: Few,
    /// The aggregate by all the keys, and one of its groups by each set.
    rows: Arc<dyn ExecutionPlan>,
    sets: Arc<dyn ExecutionPlan>,
    keys: usize,
}

/// How `plan` runs where it is a partial aggregate of such sets; None for any other plan.
pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, most: usize) -> Result<Option<Arc<dyn Runs>>> {
    let Some(a) = plan.downcast_ref::<AggregateExec>() else { return Ok(None) };
    let by = a.group_expr();
    if *a.mode() != AggregateMode::Partial || by.groups().len() < 2 || !by.groups().iter().any(|set| !set.contains(&true)) || a.limit_options().is_some() || !a.dynamic_expressions_produced().is_empty() {
        return Ok(None);
    }
    // (a state that is a list, `median`'s, holds each row anyway)
    for e in a.aggr_expr() {
        if e.state_fields()?.iter().any(|f| f.data_type().is_nested()) {
            return Ok(None);
        }
    }
    let (keys, all) = (by.expr().len(), PhysicalGroupBy::new_single(by.expr().to_vec()));
    let rows: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(AggregateMode::Partial, all, a.aggr_expr().to_vec(), a.filter_expr().to_vec(), Arc::clone(a.input()), a.input_schema())?);
    let Some(few) = Few::over(&rows, most)? else { return Ok(None) };
    // (an aggregate of sets finds the states past its keys and the set's column, which these groups have none of)
    let schema = rows.schema();
    let column = |i: usize| (Arc::new(Column::new(schema.field(i).name(), i)) as Arc<dyn PhysicalExpr>, schema.field(i).name().clone());
    let none = (Arc::new(Literal::new(ScalarValue::Null)) as Arc<dyn PhysicalExpr>, Aggregate::INTERNAL_GROUPING_ID.to_string());
    let columns = (0..keys).map(column).chain([none]).chain((keys..schema.fields().len()).map(column)).collect::<Vec<_>>();
    let groups = Arc::new(ProjectionExec::try_new(columns, Arc::clone(&rows))?);
    let by = PhysicalGroupBy::new((0..keys).map(column).collect(), by.null_expr().to_vec(), by.groups().to_vec(), true);
    let sets = Arc::new(AggregateExec::try_new(AggregateMode::PartialReduce, by, a.aggr_expr().to_vec(), vec![None; a.aggr_expr().len()], groups, a.input_schema())?);
    Ok(Some(Arc::new(Once { most, few, rows, sets, keys })))
}

impl Runs for Once {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { of(plan, self.most) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (begun, by_sets, on) = (self.few.begin(&self.rows, partition, &ctx)?, self.few.hand(&self.sets), self.few.hand(shown));
        let (keys, schema, input) = (self.keys, self.sets.children()[0].schema(), shown.children()[0].schema());
        let out = stream::once(async move {
            let (groups, rest) = begun.await?;
            let with_none = |b: RecordBatch| {
                let mut columns = b.columns().to_vec();
                columns.insert(keys, new_null_array(&DataType::Null, b.num_rows()));
                Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
            };
            let groups = groups.into_iter().filter(|b| b.num_rows() > 0).map(with_none).collect::<Vec<Result<_>>>();
            // (a partition of no rows is DataFusion's: the set of no keys has a row there too, `count(*)` 0, which it makes only in an
            // aggregate that reads rows)
            let rest = match rest {
                None if groups.is_empty() => Some(Box::pin(EmptyRecordBatchStream::new(input)) as SendableRecordBatchStream),
                rest => rest,
            };
            let first = if groups.is_empty() { None } else { Some(by_sets(Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), stream::iter(groups))), partition, Arc::clone(&ctx))?) };
            let rest = rest.map(|rows| on(rows, partition, ctx)).transpose()?;
            Ok::<_, datafusion::error::DataFusionError>(stream::iter(first.into_iter().chain(rest)).flatten())
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), out.try_flatten())))
    }

    fn metrics(&self) -> Option<MetricsSet> { self.few.metrics() }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// ROLLUP, CUBE and GROUPING SETS answer as a GROUP BY of each set does, over few groups and many, NULL keys, filters that leave
    /// few rows and none, and aggregates of one state and of several; and the few are found once, the many handed on.
    #[tokio::test]
    async fn sets_answer_as_a_group_by_of_each() {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(3).with_batch_size(512), Arc::new(RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT CASE WHEN v % 7 = 0 THEN NULL ELSE v % 5 END AS a, arrow_cast('key ' || (v % 11), 'Utf8View') AS b, v * 7919 % 30011 AS c, DATE '2024-01-01' + CAST(v % 9 AS INT) AS d,
            CASE WHEN v % 13 = 0 THEN NULL ELSE v * 31 % 1000 END AS x, CAST(v * 37 % 1001 AS DECIMAL(12, 2)) / 4 AS m, CAST(v % 64 AS DOUBLE) / 8 AS f FROM generate_series(1, 40000) s(v)";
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
        for (by, handed) in [("ROLLUP (a, b)", "handed_on=0"), ("ROLLUP (a)", "handed_on=0"), ("CUBE (c, b)", "handed_on=3")] {
            let ran = rows(format!("EXPLAIN ANALYZE SELECT count(*), sum(x) FROM t GROUP BY {by}")).await.join("\n");
            assert!(ran.contains(handed), "{by}: {ran}");
        }
        for (by, sets) in [
            ("ROLLUP (a, b)", vec!["a, b", "a, NULL", "NULL, NULL"]),
            ("CUBE (d, a)", vec!["d, a", "d, NULL", "NULL, a", "NULL, NULL"]),
            ("ROLLUP (a)", vec!["a", "NULL"]),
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
}
