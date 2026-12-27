//! A ROLLUP's, a CUBE's and GROUPING SETS' partial aggregate that looks each row up once: by all the keys, in `few_groups`' table
//! while the groups are few and in DataFusion's after that. Each set's groups are then found among the groups of a set with more
//! keys (the fewest more), from their states: the months' among the days', the years' among the months'. DataFusion's looks each
//! row up by every set, so a ROLLUP of eight keys does nine times.
//!
//! The answer is the same: what goes up are a partial aggregate's rows (its keys, NULLs in the others' places, the set, the
//! states), and the final aggregate merges them as it merges those of the partitions. So a set's groups go up early where the
//! memory for more is refused, and one whose first rows are nearly all groups of their own hands the rest on as they are, as
//! DataFusion's does. One of the sets must be of all the keys, so that its groups are no more than the rows go up as anyway. An
//! aggregate that goes by its rows' order is DataFusion's: these groups come one after another. To all that looks at a plan it
//! stays the partial aggregate it was (`shown`).
use crate::few_groups::{over_rows, Few};
use crate::kept_order::exec_in_turn;
use crate::shown::{Runs, ShownExec};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::{internal_err, DataFusionError, Result, ScalarValue};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::aggregates::{create_group_accumulator, evaluate_group_by, AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{EmptyRecordBatchStream, ExecutionPlan};
use futures::{stream, StreamExt, TryStreamExt};
use std::cmp::Reverse;
use std::sync::Arc;

/// Such an aggregate.
#[derive(Debug)]
struct Once {
    /// The aggregate by all the keys, over whose groups the sets are, the one of all the keys first (`most`: `FewGroups`').
    rows: Arc<dyn ExecutionPlan>,
    most: usize,
    sets: Vec<Set>,
    metrics: ExecutionPlanMetricsSet,
}

/// One of the sets: its keys, what its rows have for the set (`__grouping_id`), and the sets found among its groups.
#[derive(Debug, Clone)]
struct Set {
    keys: Vec<usize>,
    id: ScalarValue,
    under: Vec<usize>,
}

/// The sets of `by`, those of more keys first, each under the one of the fewest keys that has all its own.
fn sets(by: &PhysicalGroupBy, rows: &Schema) -> Result<Vec<Set>> {
    let column = |i: usize| (Arc::new(Column::new(rows.field(i).name(), i)) as Arc<dyn PhysicalExpr>, rows.field(i).name().clone());
    let keys = PhysicalGroupBy::new((0..by.expr().len()).map(column).collect(), by.null_expr().to_vec(), by.groups().to_vec(), true);
    let row = RecordBatch::try_from_iter(rows.fields().iter().map(|f| (f.name(), new_null_array(f.data_type(), 1))))?;
    let mut all = vec![];
    for (nulls, of_row) in by.groups().iter().zip(evaluate_group_by(&keys, &row)?) {
        let id = ScalarValue::try_from_array(&of_row[nulls.len()], 0)?;
        let left_out = nulls.iter().fold(0u64, |all, null| all << 1 | *null as u64);
        all.push((left_out, Set { keys: (0..nulls.len()).filter(|k| !nulls[*k]).collect(), id, under: vec![] }));
    }
    all.sort_by_key(|(_, set)| Reverse(set.keys.len()));
    for s in 1..all.len() {
        let above = (0..s).rev().find(|a| all[*a].0 & !all[s].0 == 0).unwrap_or(0);
        all[above].1.under.push(s);
    }
    Ok(all.into_iter().map(|(_, set)| set).collect())
}

/// How `plan` runs where it is a partial aggregate of such sets; None for any other plan.
pub(crate) fn of(plan: &Arc<dyn ExecutionPlan>, most: usize) -> Result<Option<Arc<dyn Runs>>> {
    let Some(a) = plan.downcast_ref::<AggregateExec>() else { return Ok(None) };
    let by = a.group_expr();
    let of_all = by.groups().len() > 1 && by.expr().len() <= 64 && by.groups().iter().any(|set| !set.contains(&true));
    if *a.mode() != AggregateMode::Partial || !of_all || a.limit_options().is_some() || !a.dynamic_expressions_produced().is_empty() || exec_in_turn(plan) {
        return Ok(None);
    }
    // (a state that is a list, `median`'s, holds each row anyway)
    for e in a.aggr_expr() {
        if e.is_distinct() || !e.order_bys().is_empty() || e.state_fields()?.iter().any(|f| f.data_type().is_nested()) {
            return Ok(None);
        }
    }
    let all = PhysicalGroupBy::new_single(by.expr().to_vec());
    let rows: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(AggregateMode::Partial, all, a.aggr_expr().to_vec(), a.filter_expr().to_vec(), Arc::clone(a.input()), a.input_schema())?);
    let few = Few::of(&rows, most)?.map(|few| Arc::new(few) as _);
    let sets = sets(by, &rows.schema())?;
    Ok(Some(Arc::new(Once { rows: ShownExec::over(rows, few), most, sets, metrics: ExecutionPlanMetricsSet::new() })))
}

/// A set's groups in one partition, found among those of the set above it.
struct Level {
    set: Set,
    groups: Box<dyn GroupValues>,
    states: Vec<Box<dyn GroupsAccumulator>>,
    /// The rows that came since it was last empty, and whether they go on as they come.
    rows: usize,
    on: bool,
    memory: MemoryReservation,
}

/// The sets' groups in one partition.
struct Levels {
    sets: Vec<Level>,
    /// The rows that go up: the keys, the set, the states (`widths`: how many columns each aggregate has).
    schema: SchemaRef,
    keys: usize,
    widths: Vec<usize>,
    /// NULLs in place of each key, as many as were asked for yet.
    nulls: Vec<ArrayRef>,
    ids: Vec<usize>,
    size: usize,
    /// Past `asked` rows of which more than the share `many` are groups of their own, a set's rows go on as they come.
    asked: usize,
    many: f64,
}

impl Levels {
    fn new(sets: &[Set], shown: &AggregateExec, partition: usize, ctx: &TaskContext) -> Result<Levels> {
        let (schema, options) = (shown.schema(), &ctx.session_config().options().execution);
        let level = |(i, set): (usize, &Set)| {
            let keys = Schema::new(set.keys.iter().map(|k| schema.field(*k).clone()).collect::<Vec<_>>());
            Ok(Level {
                set: set.clone(),
                groups: new_group_values(Arc::new(keys), &GroupOrdering::None)?,
                states: shown.aggr_expr().iter().map(create_group_accumulator).collect::<Result<_>>()?,
                rows: 0,
                on: i == 0,
                memory: MemoryConsumer::new(format!("SetsOnce[{partition}]")).register(ctx.memory_pool()),
            })
        };
        let keys = shown.group_expr().expr().len();
        Ok(Levels {
            sets: sets.iter().enumerate().map(level).collect::<Result<_>>()?,
            keys,
            widths: shown.aggr_expr().iter().map(|e| Ok(e.state_fields()?.len())).collect::<Result<_>>()?,
            nulls: (0..keys).map(|k| new_null_array(schema.field(k).data_type(), 0)).collect(),
            ids: vec![],
            size: ctx.session_config().batch_size().max(1),
            asked: options.skip_partial_aggregation_probe_rows_threshold,
            many: options.skip_partial_aggregation_probe_ratio_threshold,
            schema,
        })
    }

    /// Rows of set `s` of these keys (its own, in turn) and states go up, and to the sets under it.
    fn give(&mut self, s: usize, keys: &[ArrayRef], states: &[ArrayRef], rows: usize, up: &mut Vec<RecordBatch>) -> Result<()> {
        let (set, mut own) = (&self.sets[s].set, keys.iter());
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for k in 0..self.keys {
            if set.keys.contains(&k) {
                columns.extend(own.next().cloned());
                continue;
            }
            if self.nulls[k].len() < rows {
                self.nulls[k] = new_null_array(self.schema.field(k).data_type(), rows.max(self.size));
            }
            columns.push(self.nulls[k].slice(0, rows));
        }
        columns.push(set.id.to_array_of_size(rows)?);
        columns.extend_from_slice(states);
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
        for under in set.under.clone() {
            self.take(under, &batch, up)?;
        }
        up.push(batch);
        Ok(())
    }

    /// Rows of the set above come to set `s`.
    fn take(&mut self, s: usize, above: &RecordBatch, up: &mut Vec<RecordBatch>) -> Result<()> {
        let (level, rows) = (&mut self.sets[s], above.num_rows());
        let keys = level.set.keys.iter().map(|k| Arc::clone(above.column(*k))).collect::<Vec<_>>();
        let states = &above.columns()[self.keys + 1..];
        if level.on {
            return self.give(s, &keys, states, rows, up);
        }
        let groups = match keys.is_empty() {
            true => {
                self.ids.clear();
                self.ids.resize(rows, 0);
                1
            }
            false => {
                level.groups.intern(&keys, &mut self.ids)?;
                level.groups.len()
            }
        };
        let mut from = 0;
        for (acc, width) in level.states.iter_mut().zip(&self.widths) {
            acc.merge_batch(&states[from..from + width], &self.ids, groups)?;
            from += width;
        }
        level.rows += rows;
        level.on = level.rows >= self.asked && groups as f64 > self.many * level.rows as f64;
        let held = level.groups.size() + level.states.iter().map(|acc| acc.size()).sum::<usize>();
        match level.on || level.memory.try_resize(held).is_err() {
            true => self.end(s, up),
            false => Ok(()),
        }
    }

    /// The groups set `s` has go up, and it begins again.
    fn end(&mut self, s: usize, up: &mut Vec<RecordBatch>) -> Result<()> {
        let level = &mut self.sets[s];
        if std::mem::take(&mut level.rows) == 0 {
            return Ok(());
        }
        let (rows, keys) = match level.set.keys.is_empty() {
            true => (1, vec![]),
            false => (level.groups.len(), level.groups.emit(EmitTo::All)?),
        };
        level.groups.clear_shrink(0);
        let mut states = vec![];
        for acc in &mut level.states {
            states.extend(acc.state(EmitTo::All)?);
        }
        for from in (0..rows).step_by(self.size) {
            let n = self.size.min(rows - from);
            let part = |columns: &[ArrayRef]| columns.iter().map(|c| c.slice(from, n)).collect::<Vec<_>>();
            self.give(s, &part(&keys), &part(&states), n, up)?;
        }
        Ok(())
    }
}

impl Runs for Once {
    fn again(&self, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn Runs>>> { of(plan, self.most) }

    fn execute(&self, shown: &Arc<dyn ExecutionPlan>, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let Some(a) = shown.downcast_ref::<AggregateExec>() else { return internal_err!("sets of no aggregate") };
        let mut levels = Levels::new(&self.sets, a, partition, &ctx)?;
        let mut found = self.rows.execute(partition, Arc::clone(&ctx))?.try_filter(|groups| std::future::ready(groups.num_rows() > 0));
        // (a partition of no rows is DataFusion's: the set of no keys has a row there too, `count(*)` 0)
        let none = over_rows(shown, Box::pin(EmptyRecordBatchStream::new(shown.children()[0].schema())))?;
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let out = stream::once(async move {
            let Some(first) = found.next().await else { return none.execute(partition, ctx) };
            let (schema, sets) = (Arc::clone(&levels.schema), levels.sets.len());
            // The groups by all the keys, and then the end of each set, after which none comes to it.
            let found = stream::iter([first]).chain(found).map(|groups| (0, Some(groups)));
            let steps = found.chain(stream::iter((1..sets).map(|s| (s, None))));
            let out = steps.map(move |(s, groups)| {
                let (_timer, mut up) = (baseline.elapsed_compute().timer(), vec![]);
                match groups.transpose()? {
                    Some(groups) => levels.give(0, &groups.columns()[..levels.keys], &groups.columns()[levels.keys..], groups.num_rows(), &mut up)?,
                    None => levels.end(s, &mut up)?,
                }
                let finest = if s == 0 { up.last().map_or(0, |b| b.num_rows()) } else { 0 }; // (counted by who found them)
                baseline.record_output(up.iter().map(|b| b.num_rows()).sum::<usize>() - finest);
                let held = levels.sets[s].memory.take(); // (till the last of them is read)
                Ok::<_, DataFusionError>(stream::iter(up.into_iter().map(move |batch| {
                    let _held = &held;
                    Ok(batch)
                })))
            });
            Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out.try_flatten())) as SendableRecordBatchStream)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(shown.schema(), out.try_flatten())))
    }

    /// Its own metrics, and those of the aggregates by all the keys (EXPLAIN ANALYZE adds them up by name).
    fn metrics(&self) -> Option<MetricsSet> {
        let mut all = self.rows.metrics().unwrap_or_default();
        self.metrics.clone_inner().iter().for_each(|m| all.push(Arc::clone(m)));
        Some(all)
    }
}

#[cfg(test)]
mod tests {
    use crate::shown::ShownExec;
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool};
    use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
    use datafusion::execution::TaskContext;
    use datafusion::physical_plan::{collect, displayable, ExecutionPlan};
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// ROLLUP, CUBE and GROUPING SETS answer as a GROUP BY of each set does, over few groups and many, NULL keys, filters that leave
    /// few rows and none, and aggregates of one state and of several; and the few are found once, the many handed on. The last
    /// ones run with the sets' rows going on as they come, once a thousand of them are nearly all groups of their own.
    #[tokio::test]
    async fn sets_answer_as_a_group_by_of_each() {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(3).with_batch_size(512), Arc::new(RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT CASE WHEN v % 7 = 0 THEN NULL ELSE v % 5 END AS a, arrow_cast('k' || (v % 11), 'Utf8View') AS b, arrow_cast('a key of some length ' || (v % 11), 'Utf8View') AS e, v * 7919 % 30011 AS c, DATE '2024-01-01' + CAST(v % 9 AS INT) AS d,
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
        for (by, handed) in [("ROLLUP (a, b)", "handed_on=0"), ("CUBE (c, b)", "alone=40.00 K"), ("ROLLUP (x, b)", "handed_on=3")] {
            let ran = rows(format!("EXPLAIN ANALYZE SELECT count(*), sum(x) FROM t GROUP BY {by}")).await.join("\n");
            assert!(ran.contains(handed), "{by}: {ran}");
        }
        for (by, sets) in [
            ("ROLLUP (a, b)", vec!["a, b", "a, NULL", "NULL, NULL"]),
            ("CUBE (d, a)", vec!["d, a", "d, NULL", "NULL, a", "NULL, NULL"]),
            ("ROLLUP (a)", vec!["a", "NULL"]),
            ("ROLLUP (c, b)", vec!["c, b", "c, NULL", "NULL, NULL"]),
            ("ROLLUP (e, a)", vec!["e, a", "e, NULL", "NULL, NULL"]),
            ("GROUPING SETS ((a, d), (d), (d))", vec!["a, d", "NULL, d", "NULL, d"]),
            ("CUBE (c, b)", vec!["c, b", "c, NULL", "NULL, b", "NULL, NULL"]),
            ("ROLLUP (c, b, d)", vec!["c, b, d", "c, b, NULL", "c, NULL, NULL", "NULL, NULL, NULL"]),
            ("GROUPING SETS ((c, a, d), (c, d), (a), (d), (c, d))", vec!["c, a, d", "c, NULL, d", "NULL, a, NULL", "NULL, NULL, d", "c, NULL, d"]),
        ] {
            if by == "CUBE (c, b)" {
                rows("SET datafusion.execution.skip_partial_aggregation_probe_rows_threshold = 1000".into()).await;
            }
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

    /// A table whose rows come as one batch of none still has the set of no keys: a row that counts 0.
    #[tokio::test]
    async fn a_batch_of_no_rows_is_no_rows() {
        use datafusion::arrow::{datatypes::Schema, record_batch::RecordBatch};
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(2), Arc::new(RuntimeEnv::default()));
        let schema = Arc::new(Schema::new(["a", "b"].map(|name| Field::new(name, DataType::Int64, true)).to_vec()));
        let none = vec![vec![RecordBatch::new_empty(schema.clone())]; 2];
        ctx.register_table("t", Arc::new(datafusion::datasource::MemTable::try_new(schema, none).unwrap())).unwrap();
        for by in ["ROLLUP (a, b)", "CUBE (a, b)"] {
            let found = ctx.sql(&format!("SELECT a, b, count(*) FROM t GROUP BY {by}")).await.unwrap().collect().await.unwrap();
            let rows: Vec<_> = found.iter().flat_map(|b| (0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>())).collect();
            assert_eq!(rows, [["", "", "0"]], "{by}");
        }
    }

    /// A set refused memory hands its groups on and begins again: a group goes up more than once, and its parts add up to what it has.
    #[tokio::test]
    async fn a_set_refused_memory_begins_again() {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(2).with_batch_size(512), Arc::new(RuntimeEnv::default()));
        ctx.sql("CREATE TABLE t AS SELECT v * 7919 % 3001 AS a, v % 20 AS b, v % 7 AS x FROM generate_series(1, 60000) s(v)").await.unwrap().collect().await.unwrap();
        let plan = ctx.sql("SELECT a, b, count(*), sum(x) FROM t GROUP BY ROLLUP (a, b)").await.unwrap().create_physical_plan().await.unwrap();
        fn once(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
            let sets = ShownExec::is(plan).is_some() && displayable(plan.as_ref()).one_line().to_string().contains("mode=Partial");
            sets.then(|| plan.clone()).or_else(|| plan.children().into_iter().find_map(once))
        }
        let once = once(&plan).expect("its sets found once");
        // (the rows of the set of `a` alone, from both partitions, and what they count and sum: with room, and with none for 3,001 groups)
        let mut seen = vec![];
        for room in [usize::MAX, 200 << 10] {
            let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::new(GreedyMemoryPool::new(room))).build_arc().unwrap();
            let task = TaskContext::default().with_session_config(ctx.copied_config()).with_runtime(runtime);
            let (mut rows, mut groups) = (0, std::collections::BTreeMap::<i64, (i64, i64)>::new());
            for b in collect(once.clone(), Arc::new(task)).await.unwrap() {
                let column = |i: usize| cast(b.column(i), &DataType::Int64).unwrap().as_primitive::<Int64Type>().clone();
                for r in (0..b.num_rows()).filter(|r| b.column(1).is_null(*r) && b.column(0).is_valid(*r)) {
                    rows += 1;
                    let sums = groups.entry(column(0).value(r)).or_default();
                    *sums = (sums.0 + column(3).value(r), sums.1 + column(4).value(r));
                }
            }
            seen.push((rows, groups));
        }
        let [(once, whole), (often, parts)] = &seen[..] else { unreachable!() };
        assert_eq!(whole.len(), 3001);
        assert!(*once <= 2 * 3001 && often > once, "{often} rows where memory was refused, {once} where it was not");
        assert_eq!(parts, whole);
    }
}
