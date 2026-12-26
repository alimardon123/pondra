//! Joins by a range: `ON e.at BETWEEN s.start AND s.stop`, `ON a.start < b.stop AND b.start < a.stop`, `ON a.x < b.y`.
//!
//! DataFusion compares every row of one side with every row of the other (`NestedLoopJoinExec`): 100,000 spans beside 3 million
//! moments are 300 billion pairs. Where the condition holds a comparison between the sides, `Rule` puts a `RangeJoinExec` in
//! that join's place. It holds the side the other would have held, in the order of the value the first comparison reads of it:
//! the rows that a row of the other side meets by that comparison are then the first of them, or the last, up to a place found
//! by halving. The second comparison's values stay beside them as numbers, with the greatest of each 16, of each 256 and so on,
//! so that among those rows the ones it lets through are found without a look at the others (`Held::met`). What else the
//! condition says is asked of the pairs left.
//!
//! Where the comparisons let most pairs of a batch through, looking them up saves nothing: each held row is then put beside the
//! whole batch, as the nested loop does (`Asking::beside`). That loop itself stays where few rows are held, which it compares
//! quicker, and where the memory for them is refused: it goes on from disk (`nested_rows`, which reads the held side for both).

use crate::nested_rows::{self, ForAll, Side};
use crate::order_keys::zeroed;
use crate::packed_sort::places;
use crate::undecided::may_fail;
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::kernels::cmp::lt_eq;
use datafusion::arrow::compute::{and, concat_batches, filter, filter_record_batch, not, prep_null_mask_filter, take};
use datafusion::arrow::datatypes::{Decimal128Type, SchemaRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNodeRecursion};
use datafusion::common::{DataFusionError, JoinSide, JoinType, Result, ScalarValue, Statistics};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::utils::{conjunction, split_conjunction};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::joins::utils::{build_join_schema, ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties, PlanProperties, ReplaceChildrenOptions, StatisticsArgs};
use futures::{FutureExt, StreamExt, TryStreamExt};
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

type Expr = Arc<dyn PhysicalExpr>;

/// Fewer rows held than this are compared one by one, as DataFusion does (level at about 20: a look costs what so many comparisons do).
const FEW: usize = 24;

/// How many held rows are put beside a whole batch in one turn.
const TURN: usize = 256;

/// Where DataFusion planned a nested loop whose condition holds a comparison between the sides: a join that looks its rows up.
#[derive(Debug)]
pub struct Rule;

impl PhysicalOptimizerRule for Rule {
    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> Result<Arc<dyn ExecutionPlan>> {
        crate::optimize::execs_up(plan, &mut |p| Ok(match p.downcast_ref::<NestedLoopJoinExec>().and_then(RangeJoinExec::over) {
            Some(by) => Transformed::yes(Arc::new(RangeJoinExec::new(p, Arc::new(by))) as Arc<dyn ExecutionPlan>),
            None => Transformed::no(p),
        }))
        .data()
    }

    fn name(&self) -> &str { "range_joins" }

    fn schema_check(&self) -> bool { true }
}

/// A comparison between the sides: a value of the held row, `op`, a value of the row asked for.
#[derive(Debug, Clone)]
struct Compared {
    held: Expr,
    op: Operator,
    asked: Expr,
}

/// How a join's pairs are found.
#[derive(Debug)]
struct By {
    first: Vec<Compared>, // (all of one value of the held row)
    second: Option<Compared>,
    rest: Option<JoinFilter>,
    kind: JoinType,
    columns: Vec<ColumnIndex>, // (the answer's)
}

#[derive(Debug)]
pub(crate) struct RangeJoinExec {
    plain: Arc<dyn ExecutionPlan>, // the nested loop it stands for
    by: Arc<By>,
    held: ForAll<Way>,
    metrics: ExecutionPlanMetricsSet,
}

/// What a join runs as, known once the held side's rows are in.
#[derive(Debug, Clone)]
enum Way {
    Sorted(Arc<Held>, Arc<Side>), // (the side counts the rows' memory)
    Plain(nested_rows::Way),
}

impl RangeJoinExec {
    fn new(plain: Arc<dyn ExecutionPlan>, by: Arc<By>) -> Self { RangeJoinExec { plain, by, held: Default::default(), metrics: ExecutionPlanMetricsSet::new() } }

    /// How `j`'s pairs are found by a range, where its condition says one.
    fn over(j: &NestedLoopJoinExec) -> Option<By> {
        let condition = j.filter()?;
        if j.left().boundedness().is_unbounded() || j.right().boundedness().is_unbounded() {
            return None;
        }
        let (left, right) = (j.left().schema(), j.right().schema());
        let (mut compared, mut rest) = (vec![], vec![]);
        for part in split_conjunction(condition.expression()) {
            match Compared::of(part, condition.column_indices(), &left, &right) {
                Some(c) => compared.push((c, part)),
                None => rest.push(part.clone()),
            }
        }
        // (first the value that is compared from both sides, a moment beside a span's ends: its rows are one run)
        let up = |op: Operator| matches!(op, Operator::Gt | Operator::GtEq);
        let twice = |c: &Compared| compared.iter().any(|(o, _)| o.held.eq(&c.held) && up(o.op) != up(c.op));
        let by = compared.iter().find(|(c, _)| twice(c)).or(compared.first())?.0.held.clone();
        let (first, others): (Vec<_>, Vec<_>) = compared.into_iter().partition(|(c, _)| c.held.eq(&by));
        let mut others = others.into_iter();
        let second = others.next().map(|(c, _)| c);
        rest.extend(others.map(|(_, part)| part.clone()));
        let rest = (!rest.is_empty()).then(|| read_alone(condition, conjunction(rest)));
        let all = build_join_schema(&left, &right, j.join_type()).1;
        let columns = j.projection().as_ref().map_or_else(|| all.clone(), |p| p.iter().map(|&i| all[i].clone()).collect());
        Some(By { first: first.into_iter().map(|(c, _)| c).collect(), second, rest, kind: *j.join_type(), columns })
    }
}

/// `part` of `condition` as a condition of its own, over the columns that it reads.
fn read_alone(condition: &JoinFilter, part: Expr) -> JoinFilter {
    let mut read = vec![];
    let part = crate::optimize::values_up(part, &mut |e| {
        let Some(c) = e.downcast_ref::<Column>() else { return Ok(Transformed::no(e)) };
        let at = read.iter().position(|&i| i == c.index()).unwrap_or_else(|| {
            read.push(c.index());
            read.len() - 1
        });
        Ok(Transformed::yes(Arc::new(Column::new(c.name(), at)) as Expr))
    });
    let schema = condition.schema().project(&read).expect("a condition's columns are its schema's");
    let columns = read.iter().map(|&i| condition.column_indices()[i].clone()).collect();
    JoinFilter::new(part.data().expect("a column for a column"), columns, Arc::new(schema))
}

impl Compared {
    /// `part` as a comparison of a value of each side, where numbers stand for both (`places`).
    fn of(part: &Expr, columns: &[ColumnIndex], left: &SchemaRef, right: &SchemaRef) -> Option<Compared> {
        // (one that may fail on a row the others settle stays with them, but `at + 5` was mostly worked out below the join)
        let whole = crate::undecided::tried(part);
        let c = whole.downcast_ref::<BinaryExpr>()?;
        let turned = match c.op() {
            Operator::Lt => Operator::Gt,
            Operator::LtEq => Operator::GtEq,
            Operator::Gt => Operator::Lt,
            Operator::GtEq => Operator::LtEq,
            _ => return None,
        };
        // (each value over its own side's rows)
        let side = |e: &Expr| {
            let mut sides = vec![];
            let e = crate::optimize::values_up(e.clone(), &mut |x| {
                let Some(c) = x.downcast_ref::<Column>() else { return Ok(Transformed::no(x)) };
                let at = &columns[c.index()];
                sides.push(at.side);
                Ok(Transformed::yes(Arc::new(Column::new(c.name(), at.index)) as Expr))
            });
            let e = e.ok()?.data;
            (sides.iter().all(|s| *s == sides[0]) && !datafusion::physical_expr_common::physical_expr::is_volatile(&e)).then_some((*sides.first()?, e))
        };
        let ((a, x), (b, y)) = (side(c.left())?, side(c.right())?);
        let (held, op, asked) = match (a, b) {
            (JoinSide::Left, JoinSide::Right) => (x, *c.op(), y),
            (JoinSide::Right, JoinSide::Left) => (y, turned, x),
            _ => return None,
        };
        if !Arc::ptr_eq(whole, part) && (may_fail(&held, left) || may_fail(&asked, right)) {
            return None;
        }
        let kind = held.data_type(left).ok()?;
        (places(&kind).is_some() && asked.data_type(right).ok()? == kind).then_some(Compared { held, op, asked })
    }

    /// Whether the rows it lets through are the first ones by their value, not the last ones.
    fn first(&self) -> bool { matches!(self.op, Operator::Lt | Operator::LtEq) }

    /// For each row of `b`, how many of the held values, least first, come before those that change side: where the first ones
    /// let through end, or the last ones begin. None at a NULL, which nothing is compared with.
    fn ends(&self, values: &[u64], b: &RecordBatch) -> Result<Vec<Option<u32>>> {
        let asked = zeroed(&self.asked.evaluate(b)?.into_array(b.num_rows())?);
        let mut at = Vec::with_capacity(b.num_rows());
        let fits = places(asked.data_type()).is_some_and(|tell| tell(&asked, &mut at));
        let equal = matches!(self.op, Operator::LtEq | Operator::Gt); // (those equal to it lie before the end)
        let mut ends: Vec<Option<u32>> = at.iter().map(|v| Some(values.partition_point(|x| x < v || equal && x == v) as u32)).collect();
        if !fits {
            // (a DECIMAL past 64 bits, which no held value is: before them all, or behind)
            for (end, v) in ends.iter_mut().zip(asked.as_primitive::<Decimal128Type>().values()).filter(|(_, v)| i64::try_from(**v).is_err()) {
                *end = Some(if *v < 0 { 0 } else { values.len() as u32 });
            }
        }
        if let Some(nulls) = asked.logical_nulls() {
            ends.iter_mut().zip(nulls.iter()).filter(|(_, valid)| !valid).for_each(|(end, _)| *end = None);
        }
        Ok(ends)
    }
}

/// The held rows that each row of a batch meets by the comparisons.
struct Runs {
    from: Vec<u32>, // the first comparison's: a run of `order`, from here
    to: Vec<u32>,   // to before here (none where that is no further)
    least: Vec<u32>, // the second's: those of the run whose place in `tops` is this or more
}

/// `Runs` asked the other way round: a number for each row of the batch, with the least and the greatest of them. A held row is
/// met where none of its own three numbers is less (`Asking::beside`).
type Bounds = [(UInt32Array, u32, u32); 3];

impl Runs {
    /// The bounds, where half of all pairs with `held` rows or more are met for certain: by what one comparison lets through
    /// less what the other keeps out.
    fn most(self, held: usize) -> std::result::Result<Bounds, Runs> {
        let sure = |i: usize| (self.to[i].saturating_sub(self.from[i]) as usize).saturating_sub(self.least[i] as usize - 1);
        if (0..self.to.len()).map(sure).sum::<usize>() * 2 < self.to.len() * held {
            return Err(self);
        }
        let before = self.to.iter().map(|to| u32::MAX - to).collect();
        Ok([self.from, before, self.least].map(|v| {
            let (low, high) = v.iter().fold((u32::MAX, 0), |(low, high), &x| (x.min(low), x.max(high)));
            (v.into(), low, high)
        }))
    }
}

/// Which of the rows that the comparisons let through are wanted.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Wanted {
    All,
    One,  // whichever comes first: whether there is any
    Once, // those no row before was given: whether each was ever met
}

/// The held side.
struct Held {
    rows: RecordBatch,
    order: Vec<u32>,     // the rows whose compared values are no NULL, by the first of them
    first: Vec<u64>,     // that value of each, as a number
    second: Vec<u64>,    // the second value of all of them, least first
    /// For each of `order`, its second value's place in `second`, from 1 (from the end, where the first ones are let through);
    /// then the greatest of each 16 of those, and so on up to 16.
    tops: Vec<Vec<AtomicU32>>,
    done: Mutex<(usize, Vec<bool>)>, // how many partitions still ask, and the rows met, where the join hands up rows by that
    _memory: MemoryReservation,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Held({} rows)", self.rows.num_rows()) }
}

impl Held {
    /// `rows` in the order `by` asks for. None where a value takes more than 64 bits. A statement told to stop stops between its
    /// parts, each a sort at most.
    async fn new(by: &By, rows: RecordBatch, partitions: usize, memory: MemoryReservation) -> Result<Option<Held>> {
        let n = rows.num_rows();
        memory.try_grow(n * 40)?; // (at most: the first value, the order and the places, and the second value's sort, 24 bytes a row)
        let told = |c: &Compared| -> Result<Option<(Vec<u64>, Option<NullBuffer>)>> {
            let values = zeroed(&c.held.evaluate(&rows)?.into_array(n)?);
            let mut at = Vec::with_capacity(n);
            Ok(places(values.data_type()).is_some_and(|tell| tell(&values, &mut at)).then(|| (at, values.logical_nulls())))
        };
        let Some((first, a)) = told(&by.first[0])? else { return Ok(None) };
        let second = by.second.as_ref().map(told).transpose()?;
        let Some(second) = second.map_or(Some(None), |s| s.map(Some)) else { return Ok(None) };
        let nulls = NullBuffer::union(a.as_ref(), second.as_ref().and_then(|(_, b)| b.as_ref()));
        tokio::task::yield_now().await;
        let mut all: Vec<(u64, u32)> = first.iter().copied().zip(0..).filter(|&(_, i)| nulls.as_ref().is_none_or(|n| n.is_valid(i as usize))).collect();
        drop(first);
        all.sort_unstable();
        tokio::task::yield_now().await;
        let (first, order): (Vec<u64>, Vec<u32>) = all.into_iter().unzip();
        let (mut values, mut tops) = (vec![], vec![]);
        let mut level = vec![1; order.len()];
        if let (Some(c), Some((at, _))) = (&by.second, second) {
            let mut all: Vec<(u64, u32)> = order.iter().map(|&i| at[i as usize]).zip(0..).collect();
            drop(at);
            all.sort_unstable();
            tokio::task::yield_now().await;
            for (place, &(_, row)) in all.iter().enumerate() {
                level[row as usize] = if c.first() { all.len() - place } else { place + 1 } as u32;
            }
            values = all.into_iter().map(|(v, _)| v).collect();
            values.shrink_to_fit(); // (made in the sorted pairs' own room, which is twice its own)
        }
        if by.second.is_some() || by.wanted() == Wanted::Once {
            while !level.is_empty() {
                let above = if level.len() > 16 { level.chunks(16).map(|c| c.iter().copied().max().unwrap_or(0)).collect() } else { vec![] };
                tops.push(level.into_iter().map(AtomicU32::new).collect());
                level = above;
            }
        }
        let met = if by.kind.held() { vec![false; n] } else { vec![] };
        memory.try_resize(n * 26)?; // (what stays: both values, the order, the places with a fifteenth more, and who is met)
        Ok(Some(Held { rows, order, first, second: values, tops, done: Mutex::new((partitions, met)), _memory: memory }))
    }

    /// What the comparisons let through for each row of `b`.
    fn runs(&self, by: &By, b: &RecordBatch) -> Result<Runs> {
        let (n, all) = (b.num_rows(), self.order.len() as u32);
        let mut runs = Runs { from: vec![0; n], to: vec![all; n], least: vec![1; n] };
        for c in &by.first {
            for (i, end) in c.ends(&self.first, b)?.into_iter().enumerate() {
                match end {
                    Some(end) if c.first() => runs.to[i] = runs.to[i].min(end),
                    Some(end) => runs.from[i] = runs.from[i].max(end),
                    None => runs.to[i] = 0,
                }
            }
        }
        if let Some(c) = &by.second {
            for (i, end) in c.ends(&self.second, b)?.into_iter().enumerate() {
                match end {
                    Some(end) => runs.least[i] = if c.first() { all - end + 1 } else { end + 1 },
                    None => runs.to[i] = 0,
                }
            }
        }
        Ok(runs)
    }

    /// Adds the rows of `run` whose second value's place is `least` or more.
    fn met(&self, run: Range<u32>, least: u32, wanted: Wanted, rows: &mut Vec<u32>) {
        let run = run.start as usize..run.end as usize;
        match self.tops.len() {
            _ if run.is_empty() => {}
            0 if wanted == Wanted::One => rows.push(self.order[run.start]),
            0 => rows.extend_from_slice(&self.order[run]),
            levels => {
                self.under(levels - 1, 0, &run, least, wanted, rows);
            }
        }
    }

    /// `met`, of the 16 places of `level` that the one numbered `of` above them stands for. Whether to stop there.
    fn under(&self, level: usize, of: usize, run: &Range<usize>, least: u32, wanted: Wanted, rows: &mut Vec<u32>) -> bool {
        let (tops, wide) = (&self.tops[level], 4 * level);
        for at in (of * 16).max(run.start >> wide)..(of * 16 + 16).min(((run.end - 1) >> wide) + 1) {
            if tops[at].load(Relaxed) < least {
                continue;
            }
            let stop = match level {
                0 => {
                    rows.push(self.order[at]);
                    wanted == Wanted::One
                }
                _ => self.under(level - 1, at, run, least, wanted, rows),
            };
            if stop {
                return true;
            }
            if wanted == Wanted::Once {
                // (a row given is no longer there. Another partition may write what it read before that: too great a place, so
                // a look for nothing, never too small a one, since they only fall)
                let below = level.checked_sub(1).map(|l| &self.tops[l][at * 16..(at * 16 + 16).min(self.tops[l].len())]);
                tops[at].store(below.map_or(0, |b| b.iter().map(|t| t.load(Relaxed)).max().unwrap_or(0)), Relaxed);
            }
        }
        false
    }
}

/// What each kind of join hands up.
trait Kind {
    fn pairs(self) -> bool;
    fn held(self) -> bool;
    fn asked(self) -> bool;
}

impl Kind for JoinType {
    /// The pairs met.
    fn pairs(self) -> bool { matches!(self, JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full) }
    /// Rows of the held side by whether they were met, once all is asked.
    fn held(self) -> bool { matches!(self, JoinType::Left | JoinType::Full | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark) }
    /// Rows of the other side by whether they were met.
    fn asked(self) -> bool { matches!(self, JoinType::Right | JoinType::Full | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark) }
}

impl By {
    /// Which of the rows met a join has to see.
    fn wanted(&self) -> Wanted {
        match self.kind {
            _ if self.rest.is_some() || self.kind.pairs() => Wanted::All,
            _ if self.kind.asked() => Wanted::One,
            _ => Wanted::Once,
        }
    }
}

/// One partition of the side that asks.
struct Asking {
    by: Arc<By>,
    held: Arc<Held>,
    _side: Arc<Side>,
    input: SendableRecordBatchStream,
    schema: SchemaRef,
    rows: usize, // (of a batch handed up)
    now: Option<Now>,
    met: Vec<bool>, // the held rows met
    last: Option<Vec<u32>>, // once all is asked, the held rows still to hand up
    baseline: BaselineMetrics,
}

/// The batch being asked for.
struct Now {
    batch: RecordBatch,
    runs: std::result::Result<Bounds, Runs>, // the bounds: each held row is put beside the whole batch
    next: usize, // the first of its rows not asked for yet; with bounds, of `order`
    pairs: (Vec<u32>, Vec<u32>), // rows of the held side, and of this one, met by the comparisons
    cut: usize, // the pairs already handed up
    met: Vec<bool>, // its rows met
}

impl Asking {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let elapsed = self.baseline.elapsed_compute().clone();
        loop {
            if let Some(now) = self.now.take() {
                let out = {
                    let _timer = elapsed.timer();
                    self.ask(now)?
                };
                if out.is_some() {
                    return Ok(out);
                }
                tokio::task::yield_now().await; // (a statement told to stop stops here)
                continue;
            }
            if let Some(last) = &mut self.last {
                let some = last.split_off(last.len().saturating_sub(self.rows));
                let mark = (self.by.kind == JoinType::LeftMark).then(|| some.iter().map(|&i| Some(self.met[i as usize])).collect());
                return if some.is_empty() { Ok(None) } else { self.answer(Some(&some.into()), None, mark).map(Some) };
            }
            match self.input.next().await.transpose()? {
                Some(batch) if batch.num_rows() == 0 => {}
                Some(batch) => {
                    let _timer = elapsed.timer();
                    let (mut runs, met) = (Err(self.held.runs(&self.by, &batch)?), if self.by.kind.asked() { vec![false; batch.num_rows()] } else { vec![] });
                    // (a look at a few rows costs what one at many does)
                    if batch.num_rows() * 8 >= self.rows && self.by.wanted() == Wanted::All {
                        runs = runs.or_else(|runs: Runs| runs.most(self.held.order.len()));
                    }
                    self.now = Some(Now { batch, runs, next: 0, pairs: Default::default(), cut: 0, met });
                }
                None => self.last = Some(self.unasked()),
            }
        }
    }

    /// The held rows this partition hands up once it has asked for all of its own: those the join wants, the last partition's.
    fn unasked(&mut self) -> Vec<u32> {
        let mut done = self.held.done.lock().unwrap_or_else(|e| e.into_inner());
        done.0 -= 1;
        done.1.iter_mut().zip(&self.met).for_each(|(all, met)| *all |= met);
        if done.0 > 0 {
            return vec![];
        }
        self.met = std::mem::take(&mut done.1);
        let wanted = |met: bool| self.by.kind == JoinType::LeftMark || met == (self.by.kind == JoinType::LeftSemi);
        (0..self.met.len() as u32).rev().filter(|&i| wanted(self.met[i as usize])).collect()
    }

    /// The next rows of the batch being asked for; it is put back while any may be left.
    fn ask(&mut self, mut now: Now) -> Result<Option<RecordBatch>> {
        let kind = self.by.kind;
        let wanted = self.by.wanted();
        match &now.runs {
            Ok(_) => {
                let out = self.beside(&mut now)?;
                if out.is_some() || now.next < self.held.order.len() {
                    self.now = Some(now);
                    return Ok(out);
                }
            }
            Err(runs) if now.cut == now.pairs.0.len() => {
                now.pairs.0.clear();
                now.pairs.1.clear();
                now.cut = 0;
                while now.pairs.0.len() < self.rows && now.next < runs.to.len() {
                    self.held.met(runs.from[now.next]..runs.to[now.next], runs.least[now.next], wanted, &mut now.pairs.0);
                    now.pairs.1.resize(now.pairs.0.len(), now.next as u32);
                    now.next += 1;
                }
            }
            Err(_) => {}
        }
        if now.pairs.0.is_empty() {
            // all of its rows are asked for: those met, or not met
            let met = BooleanArray::from(std::mem::take(&mut now.met));
            let batch = match kind {
                JoinType::RightMark => return self.answer(None, Some((&now.batch, None)), Some(met)).map(Some),
                JoinType::RightSemi => filter_record_batch(&now.batch, &met)?,
                JoinType::Right | JoinType::Full | JoinType::RightAnti => filter_record_batch(&now.batch, &not(&met)?)?,
                _ => return Ok(None),
            };
            return if batch.num_rows() == 0 { Ok(None) } else { self.answer(None, Some((&batch, None)), None).map(Some) };
        }
        let cut = now.cut..now.pairs.0.len().min(now.cut + self.rows);
        now.cut = cut.end;
        let (mut held, mut asked) = (UInt32Array::from(now.pairs.0[cut.clone()].to_vec()), UInt32Array::from(now.pairs.1[cut].to_vec()));
        if let Some(rest) = &self.by.rest {
            let through = through(rest, held.len(), |c| Ok(match c.side {
                JoinSide::Left => take(self.held.rows.column(c.index), &held, None)?,
                _ => take(now.batch.column(c.index), &asked, None)?,
            }))?;
            (held, asked) = (filter(&held, &through)?.as_primitive().clone(), filter(&asked, &through)?.as_primitive().clone());
        }
        if kind.held() {
            held.values().iter().for_each(|&i| self.met[i as usize] = true);
        }
        if kind.asked() {
            asked.values().iter().for_each(|&i| now.met[i as usize] = true);
        }
        let out = if kind.pairs() && !held.is_empty() { Some(self.answer(Some(&held), Some((&now.batch, Some(&asked))), None)?) } else { None };
        self.now = Some(now);
        Ok(out)
    }

    /// The next held rows, each beside the whole of the batch: the pairs met, those of a few rows joined to one batch.
    fn beside(&mut self, now: &mut Now) -> Result<Option<RecordBatch>> {
        let (kind, n) = (self.by.kind, now.batch.num_rows());
        let Ok(bounds) = &now.runs else { return Ok(None) };
        let (mut out, mut rows) = (vec![], 0);
        for at in (now.next..self.held.order.len()).take(TURN) {
            now.next = at + 1;
            let (row, place) = (self.held.order[at], self.held.tops.first().map_or(1, |places| places[at].load(Relaxed)));
            let own = [at as u32, u32::MAX - 1 - at as u32, place];
            if bounds.iter().zip(own).any(|((_, low, _), own)| *low > own) {
                continue; // (it meets none of them)
            }
            // (none: it meets them all)
            let mut met: Option<BooleanArray> = None;
            for ((bound, ..), own) in bounds.iter().zip(own).filter(|((.., high), own)| high > own) {
                let these = lt_eq(bound, &UInt32Array::new_scalar(own))?;
                met = Some(met.map_or(Ok(these.clone()), |met| and(&met, &these))?);
            }
            if let Some(rest) = &self.by.rest {
                // (asked of pairs that the comparisons keep out as well: a part that may fail there waits for them, `undecided`)
                let held = |i: usize| ScalarValue::try_from_array(self.held.rows.column(i), row as usize)?.to_array_of_size(n);
                let these = through(rest, n, |c| if c.side == JoinSide::Left { held(c.index) } else { Ok(now.batch.column(c.index).clone()) })?;
                let these = if these.null_count() > 0 { prep_null_mask_filter(&these) } else { these };
                met = Some(met.map_or(Ok(these.clone()), |met| and(&met, &these))?);
            }
            let count = met.as_ref().map_or(n, BooleanArray::true_count);
            if count == 0 {
                continue;
            }
            if kind.held() {
                self.met[row as usize] = true;
            }
            if kind.asked() {
                match &met {
                    Some(met) => now.met.iter_mut().zip(met.values()).for_each(|(all, met)| *all |= met),
                    None => now.met.fill(true),
                }
            }
            if kind.pairs() {
                let asked = met.map_or(Ok(now.batch.clone()), |met| filter_record_batch(&now.batch, &met))?;
                out.push(self.answer(Some(&UInt32Array::from_value(row, count)), Some((&asked, None)), None)?);
                rows += count;
                if rows * 2 >= self.rows {
                    break;
                }
            }
        }
        Ok(if out.is_empty() { None } else { Some(concat_batches(&self.schema, &out)?) })
    }

    /// Rows of the held side beside rows of the other's batch (all of it where none are named); NULLs for a side not given.
    fn answer(&self, held: Option<&UInt32Array>, asked: Option<(&RecordBatch, Option<&UInt32Array>)>, mark: Option<BooleanArray>) -> Result<RecordBatch> {
        let rows = held.map(|h| h.len()).or(asked.map(|(b, _)| b.num_rows())).unwrap_or(0);
        let columns = self.by.columns.iter().zip(self.schema.fields()).map(|(c, f)| Ok(match (c.side, held, asked) {
            (JoinSide::Left, Some(held), _) => take(self.held.rows.column(c.index), held, None)?,
            (JoinSide::Right, _, Some((batch, Some(rows)))) => take(batch.column(c.index), rows, None)?,
            (JoinSide::Right, _, Some((batch, None))) => batch.column(c.index).clone(),
            (JoinSide::None, ..) => Arc::new(mark.clone().unwrap_or_else(|| vec![false; rows].into())),
            _ => new_null_array(f.data_type(), rows),
        }));
        Ok(RecordBatch::try_new_with_options(self.schema.clone(), columns.collect::<Result<_>>()?, &RecordBatchOptions::new().with_row_count(Some(rows)))?)
    }
}

/// What `rest` says of `rows` pairs, whose columns `read` gives.
fn through(rest: &JoinFilter, rows: usize, read: impl Fn(&ColumnIndex) -> Result<ArrayRef>) -> Result<BooleanArray> {
    let columns = rest.column_indices().iter().map(read).collect::<Result<_>>()?;
    let pairs = RecordBatch::try_new_with_options(rest.schema().clone(), columns, &RecordBatchOptions::new().with_row_count(Some(rows)))?;
    Ok(rest.expression().evaluate(&pairs)?.into_array(rows)?.as_boolean().clone())
}

impl DisplayAs for RangeJoinExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let by = self.by.first.iter().chain(&self.by.second).map(|c| format!("{} {} {}", c.held, c.op, c.asked)).collect::<Vec<_>>().join(", ");
        let plain = datafusion::physical_plan::displayable(self.plain.as_ref()).one_line().to_string();
        match t {
            DisplayFormatType::TreeRender => write!(f, "by=[{by}]"),
            // (the join it stands for, as DataFusion says it: `spmd` reads its kind there)
            _ => write!(f, "RangeJoinExec: by=[{by}], {}", plain.trim_end().trim_start_matches("NestedLoopJoinExec: ")),
        }
    }
}

impl ExecutionPlan for RangeJoinExec {
    fn name(&self) -> &str { "RangeJoinExec" }

    fn properties(&self) -> &Arc<PlanProperties> { self.plain.properties() }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { self.plain.children() }

    fn required_input_distribution(&self) -> Vec<Distribution> { self.plain.required_input_distribution() }

    fn apply_expressions(&self, f: &mut dyn FnMut(&Expr) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> { self.plain.apply_expressions(f) }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> { self.plain.child_stats_requests(partition) }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], args: &StatisticsArgs) -> Result<Arc<Statistics>> { self.plain.statistics_from_inputs(input, args) }

    fn metrics(&self) -> Option<MetricsSet> {
        match self.held.known() {
            Some(Way::Plain(way)) => way.join.metrics(),
            _ => Some(self.metrics.clone_inner()),
        }
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(children, ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute))
    }

    fn replace_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>, options: ReplaceChildrenOptions) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(RangeJoinExec::new(self.plain.clone().replace_children(children, options)?, self.by.clone())))
    }

    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let (plain, by, schema) = (self.plain.clone(), self.by.clone(), self.schema());
        let held = self.held.get(|| way(plain.clone(), by.clone(), ctx.clone()).boxed());
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let given = baseline.clone();
        let out = futures::stream::once(async move {
            let (held, side) = match held.await? {
                Way::Plain(plain) => return plain.execute(partition, ctx),
                Way::Sorted(held, side) => (held, side),
            };
            let input = plain.children()[1].execute(partition, ctx.clone())?;
            let met = if by.kind.held() { vec![false; held.rows.num_rows()] } else { vec![] };
            let asking = Asking { by, held, _side: side, input, schema: plain.schema(), rows: ctx.session_config().batch_size(), now: None, met, last: None, baseline };
            let out = futures::stream::try_unfold(asking, |mut a| async move { Ok(a.next().await?.map(|b| (b, a))) });
            Ok(Box::pin(RecordBatchStreamAdapter::new(plain.schema(), out)) as SendableRecordBatchStream)
        })
        .try_flatten()
        .inspect_ok(move |b: &RecordBatch| given.record_output(b.num_rows()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, out)))
    }
}

/// How the join runs, once its held side is read: sorted, or the nested loop where that is quicker or the memory is refused.
async fn way(plain: Arc<dyn ExecutionPlan>, by: Arc<By>, ctx: Arc<TaskContext>) -> Result<Way> {
    let side = nested_rows::read(plain.children()[0], &ctx).await?;
    if let Some(rows) = side.rows().filter(|rows| rows.num_rows() >= FEW) {
        let memory = MemoryConsumer::new("RangeJoinExec").register(ctx.memory_pool());
        match Held::new(&by, rows, plain.output_partitioning().partition_count(), memory).await {
            Ok(Some(held)) => return Ok(Way::Sorted(Arc::new(held), Arc::new(side))),
            Err(e) if !matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) => return Err(e),
            _ => {}
        }
    }
    Ok(Way::Plain(nested_rows::Way::over(&plain, side)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::physical_plan::displayable;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// Rows of a query, each as text, in one order.
    fn lines(batches: &[RecordBatch]) -> Vec<String> {
        let line = |b: &RecordBatch, i: usize| b.columns().iter().map(|c| array_value_to_string(c, i).unwrap()).collect::<Vec<_>>().join("|");
        let mut all: Vec<String> = batches.iter().flat_map(|b| (0..b.num_rows()).map(move |i| line(b, i))).collect();
        all.sort();
        all
    }

    /// Two tables of spans and moments, with NULLs, values met often and spans that end before they begin, in batches of 100 rows.
    async fn tables(ctx: &SessionContext) {
        for sql in [
            "CREATE TABLE s AS SELECT i AS id, CASE WHEN i % 11 = 0 THEN NULL ELSE (i * 7919) % 1000 END AS lo, CASE WHEN i % 13 = 0 THEN NULL ELSE (i * 7919) % 1000 + (i * 31) % 60 - 5 END AS hi, i % 5 AS k FROM generate_series(1, 400) t(i)",
            "CREATE TABLE e AS SELECT i AS id, CASE WHEN i % 17 = 0 THEN NULL ELSE (i * 104729) % 1100 END AS at, i % 7 AS k FROM generate_series(1, 900) t(i)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
    }

    async fn asked(ctx: &SessionContext, sql: &str) -> (String, Vec<String>) {
        let plan = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).create_physical_plan().await.unwrap();
        let rows = datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx()).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let said = displayable(plan.as_ref()).indent(false).to_string();
        (said, lines(&rows))
    }

    /// Every kind of join by every kind of range gives the rows DataFusion's nested loop gives.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_range_join_gives_the_nested_loops_rows() {
        let config = || SessionConfig::new().with_batch_size(100).with_target_partitions(3);
        let (plain, ours) = (SessionContext::new_with_config(config()), crate::engine::session(config(), Default::default()));
        tables(&plain).await;
        tables(&ours).await;
        for (on, of) in [
            ("e.at BETWEEN s.lo AND s.hi", 1),
            ("e.at > s.lo AND s.hi > e.at", 1),
            ("s.lo <= e.at AND s.hi >= e.at + 3 AND s.k <> e.k", 1),
            ("s.lo + 20 > e.at", 30),
            ("s.lo < e.at AND s.lo >= e.at - 9", 1),
            ("s.lo < e.at AND s.hi < e.k * 100 AND s.id > e.id", 1),
            ("s.lo > e.at + 5 AND s.hi <= e.at + 40 AND (s.k = e.k OR e.id % 3 = 0)", 1),
            // (most pairs are met: `beside`)
            ("s.lo + 900 > e.at", 30),
            ("s.lo - 900 < e.at AND s.hi + 900 > e.at AND s.k <> e.k", 30),
            ("s.lo + 900 > e.at AND (s.id + e.id) % 100 = 7", 20),
        ] {
            // (a range that meets many: fewer rows ask)
            let e = format!("(SELECT * FROM e WHERE id % {of} = 0) e");
            for kind in ["", "LEFT ", "RIGHT ", "FULL "] {
                for from in [format!("s {kind}JOIN {e} ON {on}"), format!("{e} {kind}JOIN s ON {on}")] {
                    let sql = format!("SELECT s.id, e.at, e.id, s.hi FROM {from}");
                    let (plan, rows) = asked(&ours, &sql).await;
                    assert!(plan.contains("RangeJoinExec: by=[") && !plan.contains("NestedLoop"), "{sql}\n{plan}");
                    assert!(rows == asked(&plain, &sql).await.1, "{sql}\n{plan}");
                    let count = format!("SELECT count(*), count(s.id) FROM {from}");
                    assert_eq!(asked(&ours, &count).await.1, asked(&plain, &count).await.1, "{count}");
                }
            }
            for (a, b) in [("s".to_string(), e.clone()), (e.clone(), "s".to_string())] {
                for not in ["", "NOT "] {
                    let sql = format!("SELECT * FROM {a} WHERE {not}EXISTS (SELECT 1 FROM {b} WHERE {on})");
                    let (plan, rows) = asked(&ours, &sql).await;
                    assert!(plan.contains("RangeJoinExec: by=["), "{sql}\n{plan}");
                    assert!(rows == asked(&plain, &sql).await.1, "{sql}\n{plan}");
                    // (whether each was met, beside another way in)
                    let sql = format!("SELECT * FROM {a} WHERE id % 50 = 1 OR {not}EXISTS (SELECT 1 FROM {b} WHERE {on})");
                    assert!(asked(&ours, &sql).await.1 == asked(&plain, &sql).await.1, "{sql}");
                }
            }
        }
        // (a part that fails on pairs which the comparison doesn't let through, asked of whole batches)
        let of = "SELECT s.id, e.id FROM s JOIN (SELECT * FROM e WHERE id % 30 = 0) e ON s.lo > e.at - 1000";
        let (plan, rows) = asked(&ours, &format!("{of} AND 5000 / (s.lo - e.at + 1000) < 9")).await;
        assert!(plan.contains("RangeJoinExec: by=["), "{plan}");
        assert!(rows == asked(&plain, &format!("{of} AND CASE WHEN s.lo <> e.at - 1000 THEN 5000 / (s.lo - e.at + 1000) END < 9")).await.1);
    }

    /// Values of every type a range is found by, and the ones that are one value though their bytes differ.
    #[tokio::test]
    async fn a_range_is_found_by_every_type_of_number() {
        let ctx = crate::engine::session(SessionConfig::new(), Default::default());
        for (of, held, met) in [
            ("DOUBLE", "-0.0", "0.0"),
            ("REAL", "0.0", "-0.0"),
            ("DOUBLE", "'NaN'", "'NaN'"),
            ("DECIMAL(38, 2)", "12.50", "12.5"),
            ("DATE", "'2024-02-29'", "'2024-02-29'"),
            ("TIMESTAMP", "'2024-02-29 10:00:00.000001'", "'2024-02-29 10:00:00.000001'"),
            ("BIGINT", "-9223372036854775807", "-9223372036854775807"),
        ] {
            let held = format!("(SELECT CAST({held} AS {of}) AS x, i FROM generate_series(1, 30) t(i)) h");
            for (op, rows) in [("<=", 30), (">=", 30), ("<", 0), (">", 0)] {
                let sql = format!("SELECT h.i FROM {held} JOIN (SELECT CAST({met} AS {of}) AS y, n FROM generate_series(1, 1) u(n)) a ON h.x {op} a.y AND h.i >= a.n");
                let (plan, got) = asked(&ctx, &sql).await;
                assert_eq!(got.len(), rows, "{sql}\n{plan}");
            }
        }
        // (a DECIMAL past 64 bits: no place for it among the held ones but before them all or behind; and held itself, the nested loop's)
        for (x, y, rows) in [("i", "9999999999999999999999", 30), ("i", "-9999999999999999999999", 0), ("i + 9999999999999999999999", "9999999999999999999999", 0), ("i - 9999999999999999999999", "0", 30)] {
            let sql = format!("SELECT h.i FROM (SELECT CAST({x} AS DECIMAL(30, 0)) AS x, i FROM generate_series(1, 30) t(i)) h JOIN (SELECT CAST({y} AS DECIMAL(30, 0)) AS y FROM generate_series(1, 1)) a ON h.x < a.y");
            assert_eq!(asked(&ctx, &sql).await.1.len(), rows, "{sql}");
        }
    }
}
