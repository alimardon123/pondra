//! Each group's best few rows, where they are all a query reads: `row_number() OVER (PARTITION BY k ORDER BY o) <= 3`, and `rank()`
//! and `dense_rank()`, which take in the rows that tie with the last. With no PARTITION BY too, where all the rows are one group
//! (`BETWEEN 11 AND 20`: a page of an answer). DataFusion sorts every row by `k, o` and drops all but those few.
//!
//! The first of `FirstRowsExec`'s two steps goes under the window here, over each partition as it comes: it lets go of the rows
//! that others of their group in the partition already put past the number asked for. The window, its sort and its exchange are as they were, over
//! the rows left. So nothing hangs on this step having all the rows of a group, or all of its memory: where most rows are
//! left, or no memory is, it hands on what it holds and then its input as it comes (the module `first_rows`).

use crate::first_rows::{given, worked, First, Holds};
use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{lit, BinaryExpr, Column, Literal};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_expr::window::{StandardWindowExpr, WindowExpr};
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowUDFExpr};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::cmp::Ordering;
use std::sync::Arc;

/// Which rows of a group a query reads: those that `by` numbers 1 to `n`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Most {
    pub(crate) n: usize,
    pub(crate) by: Ranking,
}

/// How a window numbers a group's rows in their order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ranking {
    /// Each by the rows before it: of those that tie, any.
    RowNumber,
    /// Those that tie alike: one more than the rows before them.
    Rank,
    /// Those that tie alike: one more than the places before them.
    DenseRank,
}

impl Ranking {
    const ALL: [Ranking; 3] = [Ranking::RowNumber, Ranking::Rank, Ranking::DenseRank];

    /// The function's name.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Ranking::RowNumber => "row_number",
            Ranking::Rank => "rank",
            Ranking::DenseRank => "dense_rank",
        }
    }
}

/// Where `plan` is a filter that keeps the rows a ranking numbers 1 to n, right above the ranking's window (projections between):
/// that window, and what says a group's rows and their order. The window computes nothing but rankings, which read no row
/// after the one they number.
pub(crate) fn ranked(plan: &Arc<dyn ExecutionPlan>) -> Option<(&BoundedWindowAggExec, First)> {
    let filter = plan.downcast_ref::<FilterExec>()?;
    let mut kept = split_conjunction(filter.predicate()).into_iter().filter_map(numbers).collect::<Vec<_>>();
    let mut below = filter.input();
    while let Some(p) = below.downcast_ref::<ProjectionExec>() {
        kept = kept.into_iter().filter_map(|(c, n)| Some((p.expr().get(c)?.expr.downcast_ref::<Column>()?.index(), n))).collect();
        below = p.input();
    }
    if kept.is_empty() {
        return None;
    }
    let window = below.downcast_ref::<BoundedWindowAggExec>()?;
    let rankings = window.window_expr().iter().map(ranking).collect::<Option<Vec<_>>>()?;
    let before = window.input().schema().fields().len();
    let (n, by) = kept.into_iter().filter_map(|(c, n)| Some((n, *rankings.get(c.checked_sub(before)?)?))).min_by_key(|(n, _)| *n)?;
    let of = window.window_expr().first()?;
    (n > 0).then(|| (window, First { by: of.partition_by().to_vec(), order: of.order_by().to_vec(), most: Most { n, by }, expected: 0 }))
}

/// The ranking `e` is.
fn ranking(e: &Arc<dyn WindowExpr>) -> Option<Ranking> {
    let f = e.as_any().downcast_ref::<StandardWindowExpr>()?.get_standard_func_expr().as_any().downcast_ref::<WindowUDFExpr>()?;
    Ranking::ALL.into_iter().find(|r| r.name() == f.fun().name())
}

/// The column whose values `e` keeps none of past a number, and that number: `c <= 3`, `c < 4`, `c = 3`, either way round, and
/// one of several (`c = 1 OR c = 3`).
fn numbers(e: &Arc<dyn PhysicalExpr>) -> Option<(usize, usize)> {
    let b = e.downcast_ref::<BinaryExpr>()?;
    if *b.op() == Operator::Or {
        let ((c, n), (d, m)) = (numbers(b.left())?, numbers(b.right())?);
        return (c == d).then_some((c, n.max(m)));
    }
    let (column, op, number) = match (b.left().downcast_ref::<Column>(), b.right().downcast_ref::<Column>()) {
        (Some(c), None) => (c, *b.op(), b.right()),
        (None, Some(c)) => (c, b.op().swap()?, b.left()),
        _ => return None,
    };
    let n = match number.downcast_ref::<Literal>()?.value() {
        ScalarValue::Int64(Some(n)) => usize::try_from(*n).ok()?,
        ScalarValue::UInt64(Some(n)) => usize::try_from(*n).ok()?,
        _ => return None,
    };
    match op {
        Operator::Eq | Operator::LtEq => Some((column.index(), n)),
        Operator::Lt => Some((column.index(), n.saturating_sub(1))),
        _ => None,
    }
}

/// The share of the rows that may be left for the step to be worth its work: sorting a row costs about twice what passing it over does.
const FEW: f64 = 0.1;

/// The share of the rows that may be held as they come, where the step is worth its work.
const HELD: f64 = 0.25;

/// The groups met, and the best rows of each so far: up to twice as many, of which the best are then kept, so a row costs the
/// same whatever the number.
pub(crate) struct Best {
    by: Vec<Arc<dyn PhysicalExpr>>,
    groups: Option<Box<dyn GroupValues>>,
    order: Vec<Arc<dyn PhysicalExpr>>,
    places: RowConverter,
    most: Most,
    /// How many rows a partition was expected to have, 0 where that isn't known.
    expected: usize,
    /// The first rows, which wait untouched till there are enough of them to tell whether this is worth it.
    waiting: Option<Vec<RecordBatch>>,
    /// Each group's rows, by their numbers in `at` and `held`.
    of: Vec<Group>,
    /// Where each row met and not passed over is: which of `batches`, and where in it. The less, the earlier it came.
    at: Vec<(usize, usize)>,
    /// And its place in the order, as bytes that compare as the rows do.
    held: Rows,
    batches: Vec<RecordBatch>,
    /// How many rows the groups have, and the bytes of the batches and of the groups' lists.
    live: usize,
    bytes: usize,
    listed: usize,
    /// The rows of a batch given out.
    rows: usize,
    /// Whether a batch's last row is looked at first: where they come from the worst to the best (each group's newest, of a log),
    /// the rows before it are then passed over.
    back: bool,
    /// How many rows it has worked at, and since the last look at them (`look`): how many, and those held of them.
    worked: usize,
    since: (usize, usize),
    /// How many looks in a row found the rows' order against it.
    against: usize,
    // (kept for their room)
    ids: Vec<usize>,
    taken: Vec<u32>,
    let_go: Vec<bool>,
}

#[derive(Default)]
struct Group {
    rows: Vec<u32>,
    /// The last of the best, once there are as many: a row past it isn't one.
    last: Option<u32>,
    /// How many rows it may have before they are cut to the best again.
    room: usize,
}

impl Best {
    pub(crate) fn new(of: &First, schema: &SchemaRef, rows: usize, expected: usize) -> Result<Self> {
        let keys = of.by.iter().map(|e| e.return_field(schema)).collect::<Result<Vec<_>>>()?;
        let groups = if keys.is_empty() { None } else { Some(new_group_values(Arc::new(Schema::new(keys)), &GroupOrdering::None)?) };
        // (no ORDER BY: every row ties)
        let order = if of.order.is_empty() { vec![PhysicalSortExpr::new_default(lit(true))] } else { of.order.clone() };
        let places = RowConverter::new(order.iter().map(|o| Ok(SortField::new_with_options(o.expr.data_type(schema)?, o.options))).collect::<Result<_>>()?)?;
        let held = places.empty_rows(0, 0);
        let order = order.into_iter().map(|o| o.expr).collect();
        Ok(Best {
            by: of.by.clone(), groups, order, places, most: of.most, expected, waiting: Some(vec![]), of: vec![], at: vec![], held, batches: vec![], live: 0, bytes: 0, listed: 0, rows, back: false,
            worked: 0, since: (0, 0), against: 0,
            ids: vec![], taken: vec![], let_go: vec![],
        })
    }

    /// Whether few of a partition's rows are likely to be left, by those that wait, `seen` of them, and not most of each batch held
    /// till the next one's are better.
    fn likely(&self, waiting: &[RecordBatch], seen: usize) -> Result<bool> {
        let n = self.most.n as f64;
        // (the first batch's groups are enough to tell that much of each is held)
        if self.climbs(waiting)? && self.groups(&waiting[..1])? as f64 * n > HELD * self.rows as f64 {
            return Ok(false);
        }
        let groups = in_all(self.groups(waiting)? as f64, seen as f64, self.expected.max(seen) as f64);
        Ok(groups * n <= FEW * self.expected.max(seen) as f64)
    }

    /// About how many groups the rows that wait are of.
    fn groups(&self, waiting: &[RecordBatch]) -> Result<u64> {
        if self.by.is_empty() {
            return Ok(1);
        }
        let mut hashes = vec![];
        let mut some = vec![];
        for batch in waiting {
            some.clear();
            some.resize(batch.num_rows(), 0);
            create_hashes(&worked(&self.by, batch)?, &RandomState::with_seed(42), &mut some)?;
            hashes.append(&mut some);
        }
        Ok(crate::hll::distinct(hashes))
    }

    /// Whether the rows that wait come from the worst to the best, by three of each batch: each group's newest rows, of a table in the
    /// order of its time.
    fn climbs(&self, waiting: &[RecordBatch]) -> Result<bool> {
        let mut places = self.places.empty_rows(3 * waiting.len(), 0);
        for batch in waiting {
            let rows = batch.num_rows();
            for at in [0, rows / 2, rows.saturating_sub(1)].into_iter().filter(|_| rows > 2) {
                self.places.append(&mut places, &worked(&self.order, &batch.slice(at, 1))?)?;
            }
        }
        Ok(places.num_rows() >= 9 && (1..places.num_rows()).all(|i| places.row(i) < places.row(i - 1)))
    }

    /// Takes the rows that wait: all of them, or as many as it goes on for (`goes_on`).
    fn start(&mut self, all: bool) -> Result<()> {
        for batch in self.waiting.take().into_iter().flatten() {
            match all || self.goes_on() {
                true => self.hold_best(&batch)?,
                false => self.hold(batch),
            }
        }
        Ok(())
    }

    /// Whether the rows' order isn't against it: where they come from the worst to the best, or tie, each batch is held and passed over
    /// by the next, which costs more than a sort of them. In no order, few of a batch are held once many have come.
    fn goes_on(&self) -> bool { self.against < 2 }

    /// Looks at each batch's worth of rows, `held` of the `rows` that came: a share past `HELD`, and past three times what would be
    /// were they in no order, is against it.
    fn look(&mut self, rows: usize, held: usize) {
        self.worked += rows;
        self.since = (self.since.0 + rows, self.since.1 + held);
        if self.since.0 >= self.rows {
            let (rows, held) = std::mem::take(&mut self.since);
            let (share, lot) = (held as f64 / rows as f64, self.most.n as f64 * self.of.len() as f64 / self.worked as f64);
            self.against = if share > HELD && share > 3.0 * lot { self.against + 1 } else { 0 };
        }
    }

    /// Holds those of a batch's rows that its groups' rows so far leave among their best.
    fn hold_best(&mut self, batch: &RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        match &mut self.groups {
            Some(groups) => groups.intern(&worked(&self.by, batch)?, &mut self.ids)?,
            None => {
                self.ids.clear();
                self.ids.resize(rows, 0);
            }
        }
        let groups = self.groups.as_ref().map_or(1, |g| g.len());
        if groups > self.of.len() {
            self.of.resize_with(groups, || Group { rows: vec![], last: None, room: 2 * self.most.n });
        }
        let places = self.places.convert_columns(&worked(&self.order, batch)?)?;
        let (now, back, ties) = (self.batches.len(), self.back, self.most.by != Ranking::RowNumber);
        self.taken.clear();
        self.let_go.clear();
        for row in 0..rows {
            let row = if back { rows - 1 - row } else { row };
            let (g, place) = (self.ids[row], places.row(row));
            if let Some(last) = self.of[g].last {
                // (of those that tie, the earlier is before)
                let past = place.cmp(&self.held.row(last as usize)).then_with(|| if ties { Ordering::Equal } else { (now, row).cmp(&self.at[last as usize]) });
                if past == Ordering::Greater {
                    continue;
                }
            }
            let i = self.at.len();
            self.at.push((now, row));
            self.held.push(place);
            self.taken.push(row as u32);
            self.let_go.push(false);
            self.live += 1;
            self.of[g].rows.push(i as u32);
            if self.of[g].rows.len() >= self.of[g].room {
                self.cut(g);
            }
        }
        self.back ^= self.taken.len() > rows / 2;
        // (a row that others of its batch put past the best is not held)
        let first = self.at.len() - self.taken.len();
        let kept = self.let_go.iter().filter(|gone| !**gone).count();
        let mut next = 0;
        for i in 0..self.taken.len() {
            if !self.let_go[i] {
                self.taken[next] = self.taken[i];
                self.at[first + i].1 = if back { kept - 1 - next } else { next };
                next += 1;
            }
        }
        self.taken.truncate(kept);
        self.let_go.clear();
        self.look(rows, kept);
        if back {
            self.taken.reverse();
        }
        if kept > 0 {
            let kept = if kept == rows { batch.clone() } else { take_record_batch(batch, &UInt32Array::from_iter_values(self.taken.iter().copied()))? };
            self.hold(kept);
        }
        // (as many rows let go as are held, or as many batches as would hold them many times over)
        if self.at.len() > 2 * self.live + self.rows || self.batches.len() > 2 * (self.live / self.rows) + 256 {
            self.pack()?;
        }
        Ok(())
    }

    /// Group `g`'s best rows alone, and which of them is the last.
    fn cut(&mut self, g: usize) {
        let (group, held, at, Most { n, by }) = (&mut self.of[g], &self.held, &self.at, self.most);
        let had = group.rows.len();
        if had > n {
            let place = |i: &u32| held.row(*i as usize);
            let kept = match by {
                // (of those that tie, the earlier)
                Ranking::RowNumber => {
                    group.rows.select_nth_unstable_by(n - 1, |a, b| place(a).cmp(&place(b)).then_with(|| at[*a as usize].cmp(&at[*b as usize])));
                    n
                }
                Ranking::Rank => {
                    let (_, last, rest) = group.rows.select_nth_unstable_by(n - 1, |a, b| place(a).cmp(&place(b)));
                    n + to_front(rest, |i| place(i) == place(last))
                }
                Ranking::DenseRank => {
                    group.rows.sort_unstable_by(|a, b| place(a).cmp(&place(b)));
                    let mut places = 1;
                    let past = (1..had).find(|&i| {
                        places += usize::from(place(&group.rows[i]) != place(&group.rows[i - 1]));
                        places > n
                    });
                    past.unwrap_or(had)
                }
            };
            // (a dense rank's places may be fewer than asked for, however many the rows)
            if by != Ranking::DenseRank || kept < had {
                group.last = Some(group.rows[if by == Ranking::Rank { n - 1 } else { kept - 1 }]);
            }
            let first = at.len() - self.let_go.len(); // (the first row of the batch at hand)
            for i in group.rows.drain(kept..) {
                if let Some(let_go) = (i as usize).checked_sub(first).and_then(|i| self.let_go.get_mut(i)) {
                    *let_go = true;
                }
            }
        }
        self.live -= had - group.rows.len();
        let room = 2 * group.rows.len().max(n);
        self.listed += (room.saturating_sub(group.room)) * size_of::<u32>();
        group.room = room;
    }

    fn cut_all(&mut self) { (0..self.of.len()).for_each(|g| self.cut(g)); }

    fn hold(&mut self, batch: RecordBatch) {
        let batch = crate::answer::compact(batch); // (only its own rows' strings, not the page's they came in)
        self.bytes += crate::answer::size(&batch);
        self.batches.push(batch);
    }

    /// Where each group's rows are, a group after the other, the earlier of one first.
    fn in_turn(&mut self) -> Vec<(usize, usize)> {
        let at = &self.at;
        self.of.iter_mut().for_each(|g| g.rows.sort_unstable_by_key(|&i| at[i as usize]));
        self.of.iter().flat_map(|g| g.rows.iter().map(|&i| at[i as usize])).collect()
    }

    /// The groups' rows alone, in new batches: the others held go.
    fn pack(&mut self) -> Result<()> {
        let at = self.in_turn();
        let packed = (0..at.len()).step_by(self.rows).map(|from| given(&self.batches, &at, from, self.rows)).collect::<Result<Vec<_>>>()?;
        let mut held = self.places.empty_rows(at.len(), 0);
        let mut next = 0;
        for group in &mut self.of {
            let mut last = None; // (it is one of the group's rows)
            for i in &mut group.rows {
                held.push(self.held.row(*i as usize));
                if group.last == Some(*i) {
                    last = Some(next);
                }
                *i = next;
                next += 1;
            }
            group.last = last;
        }
        (self.held, self.bytes) = (held, 0);
        self.batches.clear();
        for batch in packed {
            self.hold(batch);
        }
        self.at.clear();
        self.at.extend((0..next as usize).map(|i| (i / self.rows, i % self.rows)));
        Ok(())
    }
}

/// How many groups `all` rows are likely to be in, where `seen` of them were in `met`: as many as would be met so were each row's
/// group drawn by lot.
fn in_all(met: f64, seen: f64, all: f64) -> f64 {
    let drawn = |groups: f64, rows: f64| groups * -(-rows / groups).exp_m1();
    if met >= seen {
        return all;
    }
    let (mut few, mut many) = (met, 1e18);
    for _ in 0..64 {
        let groups = (few * many).sqrt();
        if drawn(groups, seen) < met { few = groups } else { many = groups }
    }
    drawn(many, all)
}

/// Puts the rows of `rows` that `is` holds for first; how many there are.
fn to_front(rows: &mut [u32], is: impl Fn(&u32) -> bool) -> usize {
    let mut n = 0;
    for i in 0..rows.len() {
        if is(&rows[i]) {
            rows.swap(n, i);
            n += 1;
        }
    }
    n
}

impl Holds for Best {
    fn take(&mut self, batch: &RecordBatch) -> Result<bool> {
        match &mut self.waiting {
            Some(waiting) => {
                self.bytes += crate::answer::size(batch);
                waiting.push(batch.clone());
            }
            None => self.hold_best(batch)?,
        }
        Ok(self.goes_on())
    }

    fn pays(&mut self, seen: usize, _: f64) -> Result<bool> {
        if let Some(waiting) = &self.waiting {
            if !self.likely(waiting, seen)? {
                return Ok(false);
            }
            self.bytes = 0;
            self.start(false)?;
            if !self.goes_on() {
                return Ok(false);
            }
        }
        self.cut_all();
        Ok(self.live as f64 <= FEW * self.expected.max(seen) as f64)
    }

    fn size(&self) -> usize {
        self.bytes + self.listed + self.held.size() + self.groups.as_ref().map_or(0, |g| g.size()) + self.of.capacity() * size_of::<Group>() + self.at.capacity() * size_of::<(usize, usize)>()
    }

    fn held(self: Box<Self>) -> Vec<RecordBatch> { self.waiting.unwrap_or(self.batches) }

    fn kept(mut self: Box<Self>) -> Result<(Vec<RecordBatch>, Vec<(usize, usize)>)> {
        self.start(true)?;
        self.cut_all();
        let at = self.in_turn();
        Ok((self.batches, at))
    }
}

#[cfg(test)]
mod tests {
    use crate::first_rows::tests::{asked, session};
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    use std::collections::BTreeMap;

    /// The groups of a table by those of its first rows: as many where each has been met many times, about as many where they
    /// are met by lot, and one a row where no two rows met share one.
    #[test]
    fn groups_are_told_from_the_first_rows() {
        for (groups, seen, all) in [(10_000.0, 100_000.0, 750_000.0), (500_000.0, 100_000.0, 750_000.0), (50.0, 20_000.0, 1e9)] {
            let met = |rows: f64| groups * (1.0 - (1.0 - 1.0 / groups as f64).powf(rows));
            let told = super::in_all(met(seen), seen, all);
            assert!((told / met(all) - 1.0).abs() < 0.01, "{groups}: {told}, not {}", met(all));
        }
        assert_eq!(super::in_all(1_000.0, 1_000.0, 5e6), 5e6);
    }

    /// Rows that come from the worst to the best are handed on untouched, and those that tie once that shows; in no order, or from
    /// the best on, the best alone are.
    #[tokio::test]
    async fn an_order_against_it_is_given_up() {
        let ctx = session(400_000, 50, 1 << 30).await;
        ctx.sql("SET datafusion.execution.skip_partial_aggregation_probe_rows_threshold = 40000").await.unwrap();
        for (ranking, order, given_up) in [("row_number", "v DESC", true), ("rank", "v % 2", true), ("row_number", "v", false), ("row_number", "o", false), ("rank", "o", false)] {
            let sql = format!("EXPLAIN ANALYZE SELECT count(*) FROM (SELECT v, {ranking}() OVER (PARTITION BY g ORDER BY {order}) AS r FROM t) WHERE r <= 100");
            let told = datafusion::arrow::util::pretty::pretty_format_batches(&asked(&ctx, &sql).await.1).unwrap().to_string();
            let step = told.lines().find(|l| l.contains("FirstRowsExec: some ")).unwrap_or_else(|| panic!("{told}"));
            let handed = step.split("handed_on=").nth(1).and_then(|n| n.split(|c: char| !c.is_ascii_digit()).next()?.parse::<usize>().ok()).unwrap_or_default();
            assert_eq!(handed > 0, given_up, "{ranking} by {order}: {step}");
            assert!(order != "v DESC" || step.contains("output_rows=400.0 K,"), "untouched: {step}");
        }
    }

    /// Few groups, many, one of each row, none and more than the memory holds: the rows a ranking numbers 1 to n are the ones
    /// their places say, each with its number and its text, whichever way the rows come.
    #[tokio::test]
    async fn a_groups_best_rows_are_the_ones_its_ranking_numbers_to_n() {
        for (rows, groups, memory) in [(3_000, 7, 1 << 30), (60_000, 3_000, 1 << 30), (250_000, 1 << 40, 1 << 30), (200_000, 60_000, 24 << 20)] {
            let ctx = session(rows, groups, memory).await;
            ctx.sql("SET datafusion.execution.skip_partial_aggregation_probe_rows_threshold = 20000").await.unwrap();
            for (order, place) in [
                ("o DESC NULLS LAST", (|_, o| o.map_or(1_000, |o: i64| 999 - o)) as fn(i64, Option<i64>) -> i64),
                ("v", |v, _| v),
                ("v DESC", |v, _| -v),
                ("o / 100, v % 2", |v, o| o.map_or(100, |o| o / 100) * 2 + v % 2),
            ] {
                for by in ["PARTITION BY g ", ""] {
                    let mut all: BTreeMap<Option<i64>, Vec<(i64, i64)>> = BTreeMap::new();
                    for v in 0..rows {
                        let (g, o) = (Some(v * 7919 % groups).filter(|g| *g != 3), Some(v * 104_729 % 997).filter(|o| *o != 5));
                        all.entry(g.filter(|_| !by.is_empty())).or_default().push((place(v, o), v));
                    }
                    all.values_mut().for_each(|r| r.sort_unstable());
                    for (ranking, n) in [("row_number", 1), ("row_number", 3), ("row_number", 40), ("rank", 1), ("rank", 5), ("dense_rank", 1), ("dense_rank", 3)] {
                        if by.is_empty() && ranking != "row_number" && rows > 60_000 {
                            continue; // (ties by the thousand)
                        }
                        // Each group's (number, place)s, and its rows where no two tie past the last.
                        let mut wanted = vec![];
                        for rows in all.values() {
                            let (mut rank, mut dense) = (0, 0);
                            for (i, (place, _)) in rows.iter().enumerate() {
                                if i == 0 || rows[i - 1].0 != *place {
                                    (rank, dense) = (i as i64 + 1, dense + 1);
                                }
                                let number = match ranking {
                                    "row_number" => i as i64 + 1,
                                    "rank" => rank,
                                    _ => dense,
                                };
                                if number > n {
                                    break;
                                }
                                wanted.push((number, *place));
                            }
                        }
                        let sql = format!("SELECT v, o, s, r FROM (SELECT *, {ranking}() OVER ({by}ORDER BY {order}) AS r FROM t) WHERE r <= {n}");
                        let (plan, batches) = asked(&ctx, &sql).await;
                        assert!(plan.contains("FirstRowsExec: some "), "{sql}\n{plan}");
                        let (mut got, mut seen) = (vec![], std::collections::HashSet::new());
                        for b in &batches {
                            let (v, o, r) = (b.column(0).as_primitive::<Int64Type>(), b.column(1).as_primitive::<Int64Type>(), cast(b.column(3), &DataType::Int64).unwrap());
                            let s = cast(b.column(2), &DataType::Utf8).unwrap();
                            for i in 0..b.num_rows() {
                                let v = v.value(i);
                                assert_eq!(s.as_string::<i32>().value(i), format!("the text of row {v}"));
                                assert!(seen.insert(v), "a row twice: {sql}");
                                got.push((r.as_primitive::<Int64Type>().value(i), place(v, o.is_valid(i).then(|| o.value(i)))));
                            }
                        }
                        got.sort_unstable();
                        wanted.sort_unstable();
                        assert!(got == wanted, "{rows} rows, {groups} groups, {sql}: {} rows, not {}", got.len(), wanted.len());
                    }
                }
            }
        }
    }
}
