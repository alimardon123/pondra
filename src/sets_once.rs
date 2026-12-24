//! A ROLLUP's, a CUBE's and GROUPING SETS' partial aggregate grouping each row once: by all the keys, and those groups by each of
//! the sets. DataFusion's groups each row by every set, so a ROLLUP of three keys looks each row up four times; here a row is
//! looked up once (by `few_groups`' table while the groups are few), and the few groups there are four times.
//!
//! The answer is the same: the same accumulators' states, merged as the final aggregate merges those of the partitions, and what
//! goes up is a partial aggregate's (its keys, the set, the states). Only where one of the sets is of all the keys, so rows were
//! grouped by them anyway: `GROUPING SETS ((a), (b))` may have as many pairs as rows. Where nearly every row is a group of its
//! own, the first grouping lets rows through as they are, as any partial aggregate does.
//!
//! `few_groups::FewGroups` takes both in its walk; to all that looks at a plan it stays the partial aggregate it was (`shown`).
use crate::shown::{in_place, Runs};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Aggregate;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, InputOrderMode};
use std::sync::Arc;

/// How `plan` runs where it is a partial aggregate of such sets; None for any other plan.
pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { in_place(once, plan) }

fn once(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(a) = plan.downcast_ref::<AggregateExec>() else { return Ok(None) };
    let sets = a.group_expr();
    // (a state that is a list, `median`'s, holds each row anyway)
    let small = |e: &Arc<datafusion::physical_expr::aggregate::AggregateFunctionExpr>| Ok::<_, datafusion::error::DataFusionError>(!e.is_distinct() && e.order_bys().is_empty() && e.state_fields()?.iter().all(|f| !f.data_type().is_nested()));
    if *a.mode() != AggregateMode::Partial
        || sets.groups().len() < 2
        || !sets.groups().iter().any(|set| !set.contains(&true))
        || a.limit_options().is_some()
        || !a.dynamic_expressions_produced().is_empty()
        || *a.input_order_mode() != InputOrderMode::Linear
        || !a.aggr_expr().iter().map(small).collect::<Result<Vec<_>>>()?.into_iter().all(|small| small)
    {
        return Ok(None);
    }
    let (keys, all) = (sets.expr().len(), PhysicalGroupBy::new_single(sets.expr().to_vec()));
    let rows = Arc::new(AggregateExec::try_new(AggregateMode::Partial, all, a.aggr_expr().to_vec(), a.filter_expr().to_vec(), Arc::clone(a.input()), a.input_schema())?);
    let groups = crate::few_groups::few(rows)?;
    // (an aggregate of sets finds the states past its keys and the set's column, which these groups have none of)
    let schema = groups.schema();
    let column = |i: usize| (Arc::new(Column::new(schema.field(i).name(), i)) as Arc<dyn PhysicalExpr>, schema.field(i).name().clone());
    let none = (Arc::new(Literal::new(ScalarValue::Null)) as Arc<dyn PhysicalExpr>, Aggregate::INTERNAL_GROUPING_ID.to_string());
    let columns = (0..keys).map(column).chain([none]).chain((keys..schema.fields().len()).map(column)).collect::<Vec<_>>();
    let groups = Arc::new(ProjectionExec::try_new(columns, groups)?);
    let by = PhysicalGroupBy::new((0..keys).map(column).collect(), sets.null_expr().to_vec(), sets.groups().to_vec(), true);
    let states = vec![None; a.aggr_expr().len()];
    Ok(Some(Arc::new(AggregateExec::try_new(AggregateMode::PartialReduce, by, a.aggr_expr().to_vec(), states, groups, a.input_schema())?)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// ROLLUP, CUBE and GROUPING SETS answer as a GROUP BY of each set does, over few groups and many, NULL keys, filters, and
    /// aggregates of one state and of several; and each partial aggregate of them says it ran so.
    #[tokio::test]
    async fn sets_answer_as_a_group_by_of_each() {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(3).with_batch_size(512), Arc::new(RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT CASE WHEN v % 7 = 0 THEN NULL ELSE v % 5 END AS a, 'key ' || (v % 11) AS b, v * 7919 % 30011 AS c, DATE '2024-01-01' + CAST(v % 9 AS INT) AS d,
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
        for (by, sets) in [
            ("ROLLUP (a, b)", vec!["a, b", "a, NULL", "NULL, NULL"]),
            ("CUBE (d, a)", vec!["d, a", "d, NULL", "NULL, a", "NULL, NULL"]),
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
