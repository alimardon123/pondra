//! Each key handed to a semi or an anti join about once.
//!
//! `x IN (SELECT …)`, EXISTS and their NOT ask whether a key is there, not how often. DataFusion's hash join meets every row with
//! every repeat of its key all the same, on whichever side they lie: a million rows asked of a million others that hold a hundred
//! values are ten billion meetings (18 s where DuckDB takes 0.02 s; 300,000 rows by a text of 17 values 24 s).
//!
//! So the side that only says which keys are there hands on a row of each (`EachKey`), before its exchange: a set of the keys met
//! drops the rows whose key was handed on. Nothing waits, and the join takes a key that comes twice, so the set may be let go
//! of at any time: past `MOST` keys, where the query's memory has no room for it, or as soon as the first rows show that few
//! repeat. What a table knows of its columns' values says beforehand whether it pays (`pays`).
//!
//! The columns a join's filter reads are keys too, but for one comparison beside them (`b.x < a.y`, `Apart`): an `x` that never
//! repeats would keep every row. A few rows a key are enough there: for `<>` two whose `x` differ (if any differs from `a.y`, one of
//! the two does), for `<` the one with the least `x`, for `>` the greatest. `EXISTS (… b.g = a.g AND b.id <> a.id)` over 3 million
//! rows of a thousand groups took over a minute, each row met by its group's three thousand.
//!
//! In a spread query the keys go from node to node: TPC-DS q14's `cross_items` intersects the brands, classes and categories of
//! three years of store, catalog and web sales, about 12 thousand of them, and sent 8.6 million catalog and 4.3 million web
//! sales rows by key on 3 nodes (12-06, SF10). A node's one row of each key answers as all of its rows do.

use crate::held::LeanExec;
use crate::optimize::{any_exec, execs_up, rows, statistics, values, PhysicalLooks};
use crate::ordered_aggs::sorts_as_groups;
use datafusion::arrow::array::{Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult};
use datafusion::common::stats::Precision;
use datafusion::common::utils::normalize_float_zero;
use datafusion::common::{JoinSide, JoinType, Result, Statistics};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{replace_children_if_necessary, ExecutionPlan};
use futures::StreamExt;
use std::sync::Arc;

/// The rows a key has to have for its set to pay, about: the keys of a file's rows are looked up in it, and then built or asked
/// of the join, at much the same cost.
const REPEATS: usize = 8;
/// The rows that show whether a side's keys repeat, where nothing is known of them.
const LOOK: usize = 32 << 10;
/// The keys a partition's set holds at most, and their bytes.
const MOST: usize = 1 << 20;
const ROOM: usize = 256 << 20;

/// The one comparison a join's filter makes beside its keys: the asked side's column in it, and which of its values are enough.
#[derive(Debug, Clone)]
pub(crate) struct Apart {
    pub(crate) of: Arc<dyn PhysicalExpr>,
    pub(crate) enough: Enough,
}

/// Which values of the column a comparison needs: two that differ (`<>`), the least (`<`, `<=`) or the greatest (`>`, `>=`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Enough {
    Two,
    Least,
    Greatest,
}

/// A row of each key of a step's input, about (`LeanExec`).
#[derive(Debug, Clone)]
pub(crate) struct EachKey {
    pub(crate) keys: Vec<Arc<dyn PhysicalExpr>>,
    /// The keys there are at most, where they are known to repeat; else the first rows show whether they do.
    known: Option<usize>,
    /// The rows on the join's other side, where they are known and count (a spread query sends the keys: fewer are always
    /// better).
    asked: Option<usize>,
    /// The join's one comparison, where it has one: the set keeps the values it needs of the column beside the keys.
    pub(crate) apart: Option<Apart>,
}

impl EachKey {
    /// Of `rows` rows that hold `keys` values, asked about by the join's other side: whether handing each on once pays. A key
    /// has to repeat, and be asked for several times too: a few rows asked of many meet few repeats, and the many are only
    /// looked up in the join's table.
    fn pays(&self, rows: usize, keys: usize) -> bool { rows / REPEATS >= keys && self.asked.is_none_or(|asked| asked / (REPEATS / 2) >= keys) }

    /// What is expected of the rows handed on, of `input` in `partitions` partitions: a row a key from each, for the joins'
    /// sides to be picked by. Where the other side isn't known, or the query is spread, as before.
    pub(crate) fn expected(&self, input: &Statistics, partitions: usize) -> Statistics {
        let mut some = input.clone().to_inexact();
        let (Some(keys), Some(_), Some(&rows)) = (self.known, self.asked, input.num_rows.get_value()) else { return some };
        let per = if self.apart.as_ref().is_some_and(|a| a.enough == Enough::Two) { 2 } else { 1 };
        let left = keys.saturating_mul(partitions).saturating_mul(per).min(rows);
        some.num_rows = Precision::Inexact(left);
        some.total_byte_size = some.total_byte_size.map(|b| (b as f64 * left as f64 / rows.max(1) as f64) as usize);
        some
    }

    /// `input`'s rows, less those whose key was handed on already.
    pub(crate) fn of(self: Arc<Self>, input: SendableRecordBatchStream, p: usize, ctx: &TaskContext) -> Result<SendableRecordBatchStream> {
        let schema = input.schema();
        let mut met = Some(Met::new(&self.keys, &schema, MemoryConsumer::new(format!("KeysOnce[{p}]")).register(ctx.memory_pool()), self.apart.clone())?);
        let rows = input.filter_map(move |batch| std::future::ready(batch.and_then(|b| self.new_rows(&mut met, b)).transpose()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    /// The rows of `batch` whose key isn't in the set yet: all of them once it was let go of. None where none is new.
    fn new_rows(&self, met: &mut Option<Met>, batch: RecordBatch) -> Result<Option<RecordBatch>> {
        let Some(set) = met else { return Ok(Some(batch)) };
        let new = set.new_rows(&self.keys, &batch)?;
        // (what the tables told may rest on a guess of what a filter keeps: far past it, the rows show)
        let shown = set.rows >= LOOK && self.known.is_none_or(|told| set.keys.len() > 2 * told);
        if !set.fits() || (shown && !self.pays(set.rows, set.keys.len())) {
            *met = None;
        }
        Ok(new)
    }
}

/// The keys a partition's rows have had so far.
struct Met {
    keys: Box<dyn GroupValues>,
    rows: usize,
    room: MemoryReservation,
    ids: Vec<usize>, // (a batch's rows' keys, by their numbers in the set: kept for its room)
    apart: Option<Watch>,
}

impl Met {
    fn new(keys: &[Arc<dyn PhysicalExpr>], schema: &Schema, room: MemoryReservation, apart: Option<Apart>) -> Result<Met> {
        let fields = keys.iter().map(|k| k.return_field(schema)).collect::<Result<Vec<_>>>()?;
        let apart = apart.map(|a| Watch::new(a, schema)).transpose()?;
        Ok(Met { keys: new_group_values(Arc::new(Schema::new(fields)), &GroupOrdering::None)?, rows: 0, room, ids: vec![], apart })
    }

    /// The rows of `batch` that the set takes: the first with their key, or those its `Apart` keeps. None where none is.
    fn new_rows(&mut self, keys: &[Arc<dyn PhysicalExpr>], batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        let before = self.keys.len();
        let columns = keys.iter().map(|k| k.evaluate(batch)?.into_array(batch.num_rows())).collect::<Result<Vec<_>>>()?;
        self.keys.intern(&columns, &mut self.ids)?;
        self.rows += batch.num_rows();
        let taken = match self.apart.as_mut() {
            Some(watch) => watch.pick(batch, &self.ids, self.keys.len())?,
            None => self.first_rows(before),
        };
        let new: UInt32Array = taken.into();
        Ok(match new.len() {
            0 => None,
            n if n == batch.num_rows() => Some(batch.clone()),
            _ => Some(crate::answer::compact(take_record_batch(batch, &new)?)), // (only its own rows' strings, not all the batch's)
        })
    }

    /// The rows of the batch whose key is new: the first with each of the keys numbered from `before` on.
    fn first_rows(&self, before: usize) -> Vec<u32> {
        // (a batch's new keys are numbered in any order)
        let mut had = vec![false; self.keys.len() - before];
        let first = |&(_, &key): &(usize, &usize)| key >= before && !std::mem::replace(&mut had[key - before], true);
        self.ids.iter().enumerate().filter(first).map(|(row, _)| row as u32).collect()
    }

    /// What the set holds in memory: its keys, and the values its `Apart` keeps.
    fn size(&self) -> usize { self.keys.size() + self.apart.as_ref().map_or(0, Watch::size) }

    /// Whether the set is small enough to keep, and the query's memory has the room.
    fn fits(&mut self) -> bool { self.keys.len() <= MOST && self.size() <= ROOM && self.room.try_resize(self.size()).is_ok() }
}

/// The values an `Apart` keeps of a set's keys, by each key's number: its least or greatest of the column, or two that differ.
/// Values are kept as their row-format bytes, which compare as the values do.
struct Watch {
    of: Arc<dyn PhysicalExpr>,
    enough: Enough,
    converter: RowConverter,
    kept: Vec<Option<Box<[u8]>>>,
    two: Vec<bool>, // (for `Two`: the key has its two values)
    bytes: usize,   // (the bytes of the kept values)
}

impl Watch {
    fn new(apart: Apart, schema: &Schema) -> Result<Watch> {
        let sort = SortField::new(apart.of.data_type(schema)?);
        Ok(Watch { converter: RowConverter::new(vec![sort])?, of: apart.of, enough: apart.enough, kept: vec![], two: vec![], bytes: 0 })
    }

    fn size(&self) -> usize { self.bytes + self.kept.capacity() * std::mem::size_of::<Option<Box<[u8]>>>() + self.two.capacity() }

    /// Keeps `value` as `key`'s value, counting its bytes and letting go of the one it replaces.
    fn keep(&mut self, key: usize, value: &[u8]) {
        let old = self.kept[key].replace(Box::from(value));
        self.bytes = self.bytes + value.len() - old.map_or(0, |o| o.len());
    }

    /// The rows of `batch` handed on, in their order: `ids` are their keys, by number, of `keys` in all. A NULL passes no
    /// comparison. Of a batch's rows that each beat a key's least or greatest so far only the last goes on, so values that come
    /// in the worst order still give one row a key and batch.
    fn pick(&mut self, batch: &RecordBatch, ids: &[usize], keys: usize) -> Result<Vec<u32>> {
        self.kept.resize_with(keys, || None);
        self.two.resize(keys, false);
        if self.enough == Enough::Two && ids.iter().all(|&key| self.two[key]) {
            return Ok(vec![]); // (every batch but the first few, where keys are few)
        }
        // (as a comparison takes a float: -0.0 is 0.0, and a NaN has its place among the others by its bits, as in the row format)
        let column = normalize_float_zero(&self.of.evaluate(batch)?.into_array(batch.num_rows())?);
        let rows = self.converter.convert_columns(std::slice::from_ref(&column))?;
        let mut taken = vec![];
        for (row, &key) in ids.iter().enumerate() {
            if column.is_null(row) {
                continue;
            }
            let value = rows.row(row).data();
            let goes = match (self.enough, self.kept[key].as_deref()) {
                (_, None) => true,
                (Enough::Two, Some(first)) => !self.two[key] && first != value,
                (Enough::Least, Some(least)) => value < least,
                (Enough::Greatest, Some(greatest)) => value > greatest,
            };
            if !goes {
                continue;
            }
            if self.enough == Enough::Two && self.kept[key].is_some() {
                self.two[key] = true;
            } else {
                self.keep(key, value);
            }
            taken.push((row, key));
        }
        if self.enough != Enough::Two {
            taken.retain(|&(row, key)| self.kept[key].as_deref() == Some(rows.row(row).data()));
        }
        Ok(taken.into_iter().map(|(row, _)| row as u32).collect())
    }
}

/// The rule: the side of each semi, anti or mark join that only says which keys are there hands each on about once. It runs
/// before the joins' sides are picked and before the exchanges, which then send a row of each key, and again (`sent`) after
/// them: of the rows of a key that came from several partitions, one.
#[derive(Debug)]
pub(crate) struct KeysOnce {
    pub(crate) sent: bool,
}

/// The one comparison of `join`'s filter that the set can answer for beside its keys, where the filter is one (`Apart`): `x OP y`,
/// with `x` a column of `side`, of which `y` reads nothing. Not a cast of one: two values that differ may be one after it. Nor a
/// null-aware join, which asks for the rows with a NULL too.
fn apart(join: &HashJoinExec, filter: &JoinFilter, side: JoinSide, schema: &Schema) -> Option<Apart> {
    if join.null_aware {
        return None;
    }
    let bin = filter.expression().downcast_ref::<BinaryExpr>()?;
    let columns = filter.column_indices();
    // (the input's own index of a column of `side`, if `e` is one)
    let of_side = |e: &Arc<dyn PhysicalExpr>| -> Option<usize> {
        let c = e.downcast_ref::<Column>()?;
        let at = columns.get(c.index())?;
        (at.side == side).then_some(at.index)
    };
    let reads_side = |e: &Arc<dyn PhysicalExpr>| collect_columns(e).iter().any(|c| columns.get(c.index()).is_some_and(|at| at.side == side));
    let left = of_side(bin.left()).filter(|_| !reads_side(bin.right()));
    let right = of_side(bin.right()).filter(|_| !reads_side(bin.left()));
    let (index, op) = match (left, right) {
        (Some(i), None) => (i, *bin.op()),
        (None, Some(i)) => (i, bin.op().swap()?),
        _ => return None,
    };
    let enough = match op {
        Operator::NotEq => Enough::Two,
        Operator::Lt | Operator::LtEq => Enough::Least,
        Operator::Gt | Operator::GtEq => Enough::Greatest,
        _ => return None,
    };
    // (the types whose values are sorted as they are compared)
    let field = schema.field(index);
    let t = field.data_type();
    let sorts = t.is_integer() || t.is_floating() || matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..) | DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Boolean);
    if !sorts {
        return None;
    }
    Some(Apart { of: Arc::new(Column::new(field.name(), index)), enough })
}

/// The input of `join` whose rows only say which keys are there, by its place, and what is read of them: its keys, and the
/// columns its filter looks at (or, for one comparison beside the keys, `apart`'s column is read and kept as values).
fn asked_of(join: &HashJoinExec) -> Option<(usize, Vec<Arc<dyn PhysicalExpr>>, Option<Apart>)> {
    let (input, side) = match join.join_type() {
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (1, JoinSide::Right),
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (0, JoinSide::Left),
        _ => return None,
    };
    let schema = join.children()[input].schema();
    let mut keys: Vec<_> = join.on().iter().map(|(l, r)| Arc::clone(if input == 0 { l } else { r })).collect();
    // (a float's two zeros are one key to the set and to the join's own keys; inside a struct or a list the join may tell them
    // apart, and its filter may anywhere)
    let float = |k: &Arc<dyn PhysicalExpr>| k.data_type(&schema).is_ok_and(|t| t.is_floating()) && !is_volatile(k);
    if !keys.iter().all(|k| float(k) || sorts_as_groups(k, &schema)) {
        return None;
    }
    let mut comparison = None;
    if let Some(filter) = join.filter() {
        if is_volatile(filter.expression()) {
            return None; // (it draws anew for each pair of rows)
        }
        comparison = apart(join, filter, side, &schema);
        if comparison.is_none() {
            let read = filter.column_indices().iter().filter(|c| c.side == side).map(|c| Arc::new(Column::new(schema.field(c.index).name(), c.index)) as Arc<dyn PhysicalExpr>);
            let read: Vec<_> = read.collect();
            if !read.iter().all(|c| sorts_as_groups(c, &schema)) {
                return None;
            }
            keys.extend(read);
        }
    }
    Some((input, keys, comparison))
}

/// `side`, whose rows only say which `keys` are there to `asked` rows, with each key about once; None where that doesn't pay,
/// as far as the tables tell, where `side` is a GROUP BY's groups (TPC-H q20's sums of a part and a supplier, asked for by both),
/// or hands each on once already: a scan planned as a query of its own (a keyed table's) comes by a second time. `keys` are the
/// join's keys of `side` and, unless `apart` is given, its filter's columns.
fn once(side: &Arc<dyn ExecutionPlan>, keys: Vec<Arc<dyn PhysicalExpr>>, apart: Option<Apart>, asked: Option<usize>) -> Option<LeanExec> {
    let below = if exchange(side) { side.children()[0] } else { side };
    if below.downcast_ref::<LeanExec>().is_some_and(|l| l.each().is_some()) {
        return None;
    }
    let told = statistics(side)?;
    let columns = keys.iter().map(|k| Some(k.downcast_ref::<Column>()?.index())).collect::<Option<Vec<_>>>();
    let most = columns.and_then(|c| crate::spmd::values(side, &c));
    let each = EachKey { keys, known: None, asked, apart };
    let known = told.num_rows.get_value().zip(most).filter(|&(&rows, keys)| each.pays(rows, keys)).map(|(_, keys)| keys);
    if known.is_none() && (groups(side) || values(&each.keys, &told).is_some()) {
        return None;
    }
    Some(LeanExec::each_key(Arc::clone(side), EachKey { known, ..each }))
}

/// Whether `p`'s rows are a GROUP BY's groups, or some of them.
fn groups(p: &Arc<dyn ExecutionPlan>) -> bool { p.is::<AggregateExec>() || (p.is::<ProjectionExec>() || p.is::<FilterExec>() || exchange(p)) && p.children().into_iter().all(groups) }

pub(crate) fn exchange(p: &Arc<dyn ExecutionPlan>) -> bool { p.is::<RepartitionExec>() || p.is::<CoalescePartitionsExec>() }

/// The set again above the exchange that `side` is, over the rows of a key from each partition.
fn once_sent(side: &Arc<dyn ExecutionPlan>) -> Option<LeanExec> {
    let each = side.children().first().filter(|_| exchange(side))?.downcast_ref::<LeanExec>()?.each()?;
    Some(LeanExec::each_key(Arc::clone(side), each.clone()))
}

impl PhysicalLooks for KeysOnce {
    fn looks(&self, plan: &Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> bool { any_exec(plan, &mut |p| p.downcast_ref::<HashJoinExec>().is_some_and(|j| asked_of(j).is_some())) }
}

impl PhysicalOptimizerRule for KeysOnce {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        let spread = crate::optimize::spread(&plan);
        if self.sent && spread {
            return Ok(plan); // (what is sent from one node to another is sent once, and a step begins at an exchange)
        }
        execs_up(plan, &mut |p| {
            let Some((input, keys, apart)) = p.downcast_ref::<HashJoinExec>().and_then(asked_of) else { return Ok(Transformed::no(p)) };
            let mut inputs: Vec<Arc<dyn ExecutionPlan>> = p.children().into_iter().cloned().collect();
            let each = if self.sent { once_sent(&inputs[input]) } else { once(&inputs[input], keys, apart, rows(&inputs[1 - input]).filter(|_| !spread)) };
            let Some(each) = each else { return Ok(Transformed::no(p)) };
            inputs[input] = Arc::new(each);
            Ok(Transformed::yes(replace_children_if_necessary(p, inputs)?))
        })
        .data()
    }

    fn name(&self) -> &str { if self.sent { "keys_once_sent" } else { "keys_once" } }
    fn schema_check(&self) -> bool { true }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys_below::tests::session;
    use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::SessionContext;

    /// `a`: 20,000 rows of a few values each column, NULLs among them, and an `id` of its own.
    async fn table(ctx: &SessionContext) {
        let a = "CREATE TABLE a AS SELECT n AS id, CASE WHEN n % 101 = 0 THEN NULL ELSE n % 100 END AS g, 'c' || (n * 31 % 17) AS c, DATE '2026-01-01' + CAST(n % 7 AS INT) AS d,
            CASE n % 4 WHEN 0 THEN 0.0 WHEN 1 THEN -0.0 WHEN 2 THEN CAST('NaN' AS DOUBLE) ELSE n % 5 + 0.5 END AS v, n * 7919 % 20011 AS w FROM generate_series(1, 20000) s(n)";
        ctx.sql(a).await.unwrap().collect().await.unwrap();
    }

    async fn plan_and_rows(ctx: &SessionContext, sql: &str) -> (String, i64) {
        let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
        let text = displayable(plan.as_ref()).indent(true).to_string();
        let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        (text, rows[0].column(0).as_primitive::<Int64Type>().value(0))
    }

    /// A semi or an anti join's answer is the same whether it is handed every repeat of a key or a row of each, whichever side
    /// says which keys are there, for keys of every kind, with NULLs, two keys, a filter of the join's own and NOT IN's NULLs.
    #[tokio::test]
    async fn a_semi_join_is_handed_each_key_once_and_answers_as_before() {
        let (each, every) = (session(&[]), session(&["keys_once"]));
        table(&each).await;
        table(&every).await;
        let some = "SELECT g FROM a WHERE id % 3 = 0 AND g < 50";
        for sql in [
            format!("SELECT count(*) FROM a WHERE g IN ({some})"),
            format!("SELECT count(*) FROM a WHERE g NOT IN ({some})"),
            format!("SELECT count(*) FROM a WHERE g NOT IN ({some} UNION ALL SELECT g FROM a)"),
            format!("SELECT count(*) FROM (SELECT g IN ({some}) AS x FROM a) WHERE x"),
            "SELECT count(*) FROM a WHERE c IN (SELECT c FROM a WHERE g = 3)".into(),
            "SELECT count(*) FROM a WHERE d NOT IN (SELECT d FROM a WHERE g IS NOT NULL AND id % 7 < 3)".into(),
            "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND b.c = a.c AND b.id % 5 = 0)".into(),
            "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND b.id % 9 = 1)".into(),
            "SELECT count(*) FROM a WHERE NOT EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND b.id % 200 < 90)".into(),
            "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND b.d <> a.d AND b.id < 90)".into(),
            "SELECT count(*) FROM a WHERE v IN (SELECT v FROM a WHERE id % 4 = 1)".into(),
            "SELECT count(*) FROM a WHERE v NOT IN (SELECT v FROM a WHERE id % 4 = 0)".into(),
            "SELECT count(*) FROM a WHERE v > (SELECT avg(b.v) FROM a b WHERE b.g = a.g AND b.id % 4 = 3) AND id > 3".into(),
        ] {
            let ((plan, got), (_, want)) = (plan_and_rows(&each, &sql).await, plan_and_rows(&every, &sql).await);
            assert!(plan.contains("LeanExec: each ["), "{sql}: {plan}");
            assert_eq!(got, want, "{sql}");
        }
        let marked = "SELECT sum(CASE WHEN g IN (SELECT g FROM a WHERE id % 3 = 0 AND g < 50) OR id = 7 THEN 1 ELSE 0 END) FROM a";
        let ((plan, got), (_, want)) = (plan_and_rows(&each, marked).await, plan_and_rows(&every, marked).await);
        assert!(plan.contains("Mark, ") && plan.contains("LeanExec: each ["), "a mark join: {plan}");
        assert_eq!(got, want, "{marked}");
        let (plan, _) = plan_and_rows(&each, "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND b.c = a.c AND b.id % 5 = 0)").await;
        assert_eq!(plan.matches("LeanExec: each [").count(), 2, "before the exchange and after it: {plan}");
        let twice = each.sql("SELECT count(*) FROM a WHERE c IN (SELECT c FROM a WHERE g = 3)").await.unwrap().create_physical_plan().await.unwrap();
        let mut again = Arc::clone(&twice);
        for sent in [false, true] {
            again = KeysOnce { sent }.optimize(again, &ConfigOptions::default()).unwrap();
        }
        let text = |p: &Arc<dyn ExecutionPlan>| displayable(p.as_ref()).indent(true).to_string();
        assert_eq!(text(&again), text(&twice), "a plan that comes by a second time stays");
        // (a filter may tell a float's two zeros apart, which are one key to the set; a GROUP BY's groups are each key once as they come)
        for sql in ["SELECT count(*) FROM a WHERE g IN (SELECT g FROM a GROUP BY g HAVING count(*) > 7)", "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND (b.v <> a.v OR a.id = 3) AND b.id < 90)"] {
            let (plan, _) = plan_and_rows(&each, sql).await;
            assert!(!plan.contains("LeanExec: each ["), "{sql}: {plan}");
        }
    }

    /// `rows` batches of 1,000 keys handed on: how many rows come, and whether every key does.
    async fn handed(each: EachKey, rows: Vec<Vec<i64>>, ctx: &TaskContext) -> usize {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batches: Vec<_> = rows.iter().map(|k| Ok(RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(k.clone())) as ArrayRef]).unwrap())).collect();
        let input = Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(batches)));
        let out = datafusion::physical_plan::common::collect(Arc::new(each).of(input, 0, ctx).unwrap()).await.unwrap();
        let keys = |k: &mut dyn Iterator<Item = i64>| k.collect::<std::collections::BTreeSet<_>>();
        let got = keys(&mut out.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()));
        assert_eq!(got, keys(&mut rows.into_iter().flatten()), "no key is lost");
        out.iter().map(|b| b.num_rows()).sum()
    }

    /// The set is let go of where keys don't repeat, where few rows ask, past its room and past the query's memory; what was
    /// dropped by then was handed on before, so no key is lost.
    #[tokio::test]
    async fn a_set_that_doesnt_pay_is_let_go_of() {
        let keys: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("k", 0))];
        let each = |known: bool, asked| EachKey { keys: keys.clone(), known: known.then_some(20_011), asked, apart: None };
        let rows = |values: i64| (0..100i64).map(|b| (0..1000).map(|i| (b * 1000 + i) * 7919 % values).collect()).collect::<Vec<Vec<i64>>>();
        let ctx = TaskContext::default();
        assert_eq!(handed(each(false, None), rows(100), &ctx).await, 100, "a hundred keys, each once");
        assert_eq!(handed(each(false, Some(1_000_000)), rows(100), &ctx).await, 100, "asked by many rows");
        assert_eq!(handed(each(false, None), rows(100_003), &ctx).await, 100_000, "each row a key of its own");
        assert_eq!(handed(each(false, Some(10)), rows(100), &ctx).await, 100 + 100_000 - 33_000, "ten rows ask: every row past the look");
        assert!(handed(each(false, None), rows(20_011), &ctx).await > 60_000, "twice a key by the look: let go of");
        assert_eq!(handed(each(true, None), rows(20_011), &ctx).await, 20_011, "known to repeat: kept past the look");
        assert_eq!(handed(each(true, None), rows(100_003), &ctx).await, 100_000, "told wrong: let go of");
        let small = TaskContext::default().with_runtime(Arc::new(RuntimeEnvBuilder::new().with_memory_limit(100_000, 1.0).build().unwrap()));
        assert!(handed(each(true, None), rows(20_011), &small).await > 60_000, "no memory for the set");
    }

    /// What a table knows of its values decides, where it knows.
    #[test]
    fn a_set_pays_where_keys_repeat_and_are_asked_for_often() {
        let each = |asked| EachKey { keys: vec![], known: None, asked, apart: None };
        assert!(each(None).pays(1_000_000, 100) && each(Some(1_000_000)).pays(1_000_000, 100));
        assert!(!each(None).pays(6_000_000, 1_500_000), "an order's lines: four a key");
        assert!(!each(Some(100)).pays(1_000_000, 10_000), "a hundred rows ask");
        // (what the joins' sides are picked by)
        let of = |known, asked| {
            let input = Statistics { num_rows: Precision::Exact(1_000_000), total_byte_size: Precision::Exact(8_000_000), column_statistics: vec![] };
            let told = EachKey { known, ..each(asked) }.expected(&input, 4);
            (told.num_rows, told.total_byte_size)
        };
        assert_eq!(of(Some(100), Some(1_000_000)), (Precision::Inexact(400), Precision::Inexact(3_200)), "a row a key from each partition");
        assert_eq!(of(None, Some(1_000_000)), (Precision::Inexact(1_000_000), Precision::Inexact(8_000_000)), "its keys unknown");
        assert_eq!(of(Some(100), None), (Precision::Inexact(1_000_000), Precision::Inexact(8_000_000)), "a spread query's sides are picked as they were");
    }

    /// In a spread query a node sends each key it holds about once, however few rows ask, where the tables tell of 8 rows or more
    /// a key: an item's brand and class together have no more values than there are items. Its joins' filters come through.
    #[test]
    fn a_spread_querys_keys_are_sent_once_a_node() -> Result<()> {
        use datafusion::common::{ColumnStatistics, NullEquality};
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::filter_pushdown::{FilterPushdownPhase, PushedDown};
        use datafusion::physical_plan::joins::PartitionMode;
        let counted = |n| ColumnStatistics { distinct_count: Precision::Inexact(n), ..Default::default() };
        let share = |table: &str, rows, columns: Vec<(&str, Option<usize>)>| -> Arc<dyn ExecutionPlan> {
            let schema = Arc::new(Schema::new(columns.iter().map(|(n, _)| Field::new(*n, DataType::Int64, true)).collect::<Vec<_>>()));
            let stats = columns.iter().map(|(_, n)| n.map_or_else(ColumnStatistics::new_unknown, counted)).collect();
            Arc::new(crate::spmd::ShareExec::new(Arc::new(EmptyExec::new(schema).with_partitions(2)), table, rows, None, Some(stats)).unwrap())
        };
        let join = |left: Arc<dyn ExecutionPlan>, right: Arc<dyn ExecutionPlan>, on: &[(&str, &str)], how: JoinType, keep: Option<Vec<usize>>| -> Arc<dyn ExecutionPlan> {
            let of = |side: &Arc<dyn ExecutionPlan>, name: &str| Arc::new(Column::new_with_schema(name, &side.schema()).unwrap()) as Arc<dyn PhysicalExpr>;
            let on = on.iter().map(|(l, r)| (of(&left, l), of(&right, r))).collect();
            Arc::new(HashJoinExec::try_new(left, right, on, None, &how, keep, PartitionMode::CollectLeft, NullEquality::NullEqualsNothing, false).unwrap())
        };
        let once = |plan| -> Result<String> { Ok(displayable(KeysOnce { sent: false }.optimize(plan, &ConfigOptions::default())?.as_ref()).indent(true).to_string()) };
        let few = || share("store", 20, vec![("k", Some(20))]);
        for (keys, sent) in [(100, true), (2_000_000, false)] {
            let set = || share("catalog", 8_000_000, vec![("k", Some(keys))]);
            for (plan, side) in [(join(few(), set(), &[("k", "k")], JoinType::LeftAnti, None), 1), (join(set(), few(), &[("k", "k")], JoinType::RightSemi, None), 0)] {
                let text = once(plan)?;
                assert_eq!(text.contains("LeanExec: each [k@0] about once"), sent, "{keys} keys, side {side}: {text}");
            }
        }
        let items = share("item", 1_000, vec![("i", Some(1_000)), ("b", None), ("c", None)]);
        let sold = join(items, share("sales", 4_000_000, vec![("s", Some(1_000))]), &[("i", "s")], JoinType::Inner, Some(vec![1, 2]));
        assert_eq!(crate::spmd::values(&sold, &[0, 1]), Some(1_000), "brand and class together: no more than the items");
        let kept = share("store", 8_000_000, vec![("b", None), ("c", None)]);
        let plan = KeysOnce { sent: false }.optimize(join(kept, sold, &[("b", "b"), ("c", "c")], JoinType::LeftSemi, None), &ConfigOptions::default())?;
        assert!(displayable(plan.as_ref()).indent(true).to_string().contains("LeanExec: each [b@0, c@1] about once"));
        let filter = Arc::new(Column::new("b", 0)) as Arc<dyn PhysicalExpr>;
        let down = plan.children()[1].gather_filters_for_pushdown(FilterPushdownPhase::Post, vec![filter], &ConfigOptions::default())?;
        assert!(down.parent_filters().iter().flatten().all(|f| matches!(f.discriminant, PushedDown::Yes)), "a join's filter of its keys goes on down");
        Ok(())
    }

    /// The phrase the plan names for a comparison as the join's filter writes it, `b.x OP a.y` (`x_left`) or `a.y OP b.x`: what
    /// is kept of a key, read from the comparison turned round where `x` is on the right.
    fn apart_phrase(op: &str, x_left: bool) -> &'static str {
        let op = if x_left {
            op
        } else {
            match op {
                "<" => ">",
                "<=" => ">=",
                ">" => "<",
                ">=" => "<=",
                other => other,
            }
        };
        match op {
            "<>" => "two values of",
            "<" | "<=" => "its least",
            _ => "its greatest",
        }
    }

    /// `sql` answers as it does without the rule, and its plan names `phrase` (or, for None, none of the three phrases).
    async fn answers_alike(each: &SessionContext, every: &SessionContext, sql: &str, phrase: Option<&str>) {
        let ((plan, got), (_, want)) = (plan_and_rows(each, sql).await, plan_and_rows(every, sql).await);
        assert_eq!(got, want, "{sql}");
        match phrase {
            Some(p) => assert!(plan.contains(p), "{sql}: {plan}"),
            None => assert!(!["two values of", "its least", "its greatest"].iter().any(|p| plan.contains(*p)), "{sql}: {plan}"),
        }
    }

    /// One comparison beside the keys answers as the whole join does, and the set keeps what the comparison needs of it: for
    /// each comparison and each way round, EXISTS and NOT EXISTS, over columns of every kind, over `a` with NULLs in the asked
    /// side's column and over a subset where a key has one value or only NULLs. Not for a cast, two comparisons or a sum.
    #[tokio::test]
    async fn a_comparison_beside_the_keys_keeps_what_it_needs() {
        let (each, every) = (session(&[]), session(&["keys_once"]));
        table(&each).await;
        table(&every).await;
        let cases = [
            ("a b", "id", "id"),
            ("a b", "w", "id"),
            ("a b", "c", "c"),
            ("a b", "d", "d"),
            ("a b", "v", "v"), // (-0.0, 0.0 and NaN among them)
            ("(SELECT g, CASE WHEN id % 3 = 0 THEN NULL ELSE id END AS id FROM a) b", "id", "id"),
            ("(SELECT * FROM a WHERE id <= 150) b", "id", "id"),
        ];
        for (from, x, y) in cases {
            for op in ["<>", "<", "<=", ">", ">="] {
                for x_left in [true, false] {
                    let cmp = if x_left { format!("b.{x} {op} a.{y}") } else { format!("a.{y} {op} b.{x}") };
                    for not in ["", "NOT "] {
                        let sql = format!("SELECT count(*) FROM a WHERE {not}EXISTS (SELECT 1 FROM {from} WHERE b.g = a.g AND {cmp})");
                        answers_alike(&each, &every, &sql, Some(apart_phrase(op, x_left))).await;
                    }
                }
            }
        }
        for cmp in ["b.v + 1 <> a.v", "CAST(b.id AS DOUBLE) <> a.id", "b.id > a.id AND b.id < a.w", "b.id + 1 <> a.id"] {
            for not in ["", "NOT "] {
                let sql = format!("SELECT count(*) FROM a WHERE {not}EXISTS (SELECT 1 FROM a b WHERE b.g = a.g AND {cmp})");
                answers_alike(&each, &every, &sql, None).await;
            }
        }
    }

    /// A set let go of under a pool of 100 KB (it holds 20,011 keys and their values, so it is refused its room) keeps every key's
    /// least, or two of its values that differ, among what comes out: more rows may come, but no key loses what its comparison needs.
    #[tokio::test]
    async fn a_set_let_go_of_keeps_each_keys_least_and_two() -> Result<()> {
        use std::collections::{BTreeMap, BTreeSet};
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("x", DataType::Int64, true)]));
        let small = TaskContext::default().with_runtime(Arc::new(RuntimeEnvBuilder::new().with_memory_limit(100_000, 1.0).build()?));
        let rows: Vec<(i64, i64)> = (0..100_000i64).map(|n| (n * 7919 % 20_011, n * 104_729 % 1_000_003)).collect();
        for enough in [Enough::Least, Enough::Two] {
            let each = EachKey { keys: vec![Arc::new(Column::new("k", 0))], known: None, asked: None, apart: Some(Apart { of: Arc::new(Column::new("x", 1)), enough }) };
            let batches = rows.chunks(1000).map(|chunk| -> Result<RecordBatch> {
                let (k, x): (Vec<i64>, Vec<i64>) = chunk.iter().copied().unzip();
                Ok(RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(k)) as ArrayRef, Arc::new(Int64Array::from(x)) as ArrayRef])?)
            });
            let input = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), futures::stream::iter(batches.collect::<Vec<_>>())));
            let out = datafusion::physical_plan::common::collect(Arc::new(each).of(input, 0, &small)?).await?;
            let got: Vec<(i64, i64)> = out.iter().flat_map(|b| {
                let (k, x) = (b.column(0).as_primitive::<Int64Type>(), b.column(1).as_primitive::<Int64Type>());
                (0..b.num_rows()).map(|r| (k.value(r), x.value(r))).collect::<Vec<_>>()
            }).collect();
            let by_key = |pairs: &[(i64, i64)]| {
                let mut m: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
                for &(k, x) in pairs {
                    m.entry(k).or_default().insert(x);
                }
                m
            };
            let (want, have) = (by_key(&rows[..]), by_key(&got[..]));
            for (k, values) in &want {
                let mine = have.get(k).cloned().unwrap_or_default();
                match enough {
                    Enough::Least => assert_eq!(mine.first(), values.first(), "key {k}'s least"),
                    _ => assert!(mine.len() >= values.len().min(2), "key {k}'s two values"),
                }
            }
        }
        Ok(())
    }

    /// A set with a `Least` hands on at most one row of a key a batch, though each batch's values come each smaller than the
    /// last (the worst order), and the least of all of a key is among what it hands on.
    #[test]
    fn a_least_is_handed_once_a_batch_in_the_worst_order() -> Result<()> {
        let ctx = TaskContext::default();
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true), Field::new("x", DataType::Int64, true)]));
        let keys: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("k", 0))];
        let apart = Apart { of: Arc::new(Column::new("x", 1)), enough: Enough::Least };
        let mut met = Met::new(&keys, &schema, MemoryConsumer::new("Met").register(ctx.memory_pool()), Some(apart))?;
        let (mut all, mut out) = (vec![], vec![]);
        for b in 0..3i64 {
            let rows: Vec<(i64, i64)> = (0..40i64).map(|i| (i % 4, 100_000 - (b * 40 + i))).collect();
            let (k, x): (Vec<i64>, Vec<i64>) = rows.iter().copied().unzip();
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(k)) as ArrayRef, Arc::new(Int64Array::from(x)) as ArrayRef])?;
            all.extend(rows);
            let Some(got) = met.new_rows(&keys, &batch)? else { continue };
            let (k, x) = (got.column(0).as_primitive::<Int64Type>(), got.column(1).as_primitive::<Int64Type>());
            let pairs: Vec<(i64, i64)> = (0..got.num_rows()).map(|r| (k.value(r), x.value(r))).collect();
            let distinct: std::collections::BTreeSet<i64> = pairs.iter().map(|p| p.0).collect();
            assert_eq!(distinct.len(), pairs.len(), "at most one row a key a batch");
            out.extend(pairs);
        }
        for key in 0..4 {
            let least = all.iter().filter(|r| r.0 == key).map(|r| r.1).min();
            let got = out.iter().filter(|r| r.0 == key).map(|r| r.1).min();
            assert_eq!(got, least, "key {key}'s least is handed on");
        }
        Ok(())
    }
}
