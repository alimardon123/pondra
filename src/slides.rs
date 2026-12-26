//! An aggregate over a frame whose first row moves (`bool_or(x) OVER (ORDER BY t ROWS 2 PRECEDING)`), for the aggregates that can't
//! take a row back out: bool_or, bit_and, string_agg, any_value, product, approx_distinct and more. DataFusion refuses the frame
//! there; Postgres and DuckDB answer it. (corr, covar_samp, regr_slope and their kin, which DataFusion takes out of rounded sums, have a
//! frame of their own: `pairs`.)
//!
//! `Folded` keeps the frame in two halves. The later rows are folded into one state as they arrive. When the first half runs out,
//! the rows of the second become it: they are folded from the last to the first, and a state is kept at a row in every so many, over
//! that row and all after it. So a row leaves by moving one number, and an answer folds the few rows before the next state kept, that
//! state, and the later rows' own, however long the frame is. The states are merged in the rows' order, which string_agg and any_value
//! go by.
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::concat;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, ReversedUDAF, GroupsAccumulator, SetMonotonicity, Signature, WindowFunctionDefinition};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;

/// Aggregates left as they are: those that take rows back in every form, and are asked for by their type or by a frame's own step.
const TAKE_BACK: [&str; 5] = ["avg", "count", "max", "min", "sum"];

/// Aggregates that tell their rows in the frame's order. DataFusion runs a window backwards to save a sort (beside one that goes by
/// the same key the other way), and lets these too: the list, or the text, came out backwards.
const IN_TURN: [&str; 2] = ["array_agg", "string_agg"];

/// Whether `w` is an aggregate not made a `Slides` yet. A frame whose first row stays moves too where the window runs backwards.
pub(crate) fn bare(w: &WindowFunction) -> bool {
    matches!(&w.fun, WindowFunctionDefinition::AggregateUDF(f) if !TAKE_BACK.contains(&f.name()) && !f.inner().is::<Slides>())
}

/// `w` with its aggregate made a `Slides`.
pub(crate) fn sliding(mut w: WindowFunction) -> WindowFunction {
    if let WindowFunctionDefinition::AggregateUDF(f) = &mut w.fun {
        *f = Arc::new(AggregateUDF::from(Slides(f.as_ref().clone())));
    }
    w
}

/// An aggregate that answers over a moving frame: by its own way where it has one, else by `Folded`. One of `IN_TURN` never runs
/// backwards.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Slides(AggregateUDF);

impl AggregateUDFImpl for Slides {
    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let fold = Fold::of(&self.0, &args);
        let own = self.0.create_sliding_accumulator(args)?;
        if own.supports_retract_batch() {
            return Ok(own);
        }
        Ok(Box::new(Folded { fold, first: vec![], at: 0, kept: vec![], later: vec![], state: None }))
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.0.reverse_udf() {
            _ if IN_TURN.contains(&self.name()) => ReversedUDAF::NotSupported,
            ReversedUDAF::Reversed(f) => ReversedUDAF::Reversed(Arc::new(AggregateUDF::from(Slides(f.as_ref().clone())))),
            same => same,
        }
    }

    // The rest as the aggregate has it.
    fn name(&self) -> &str { self.0.name() }
    fn aliases(&self) -> &[String] { self.0.aliases() }
    fn signature(&self) -> &Signature { self.0.signature() }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> { self.0.return_type(types) }
    fn return_field(&self, args: &[FieldRef]) -> Result<FieldRef> { self.0.return_field(args) }
    fn is_nullable(&self) -> bool { self.0.is_nullable() }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> { self.0.accumulator(args) }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> { self.0.state_fields(args) }
    fn simplify(&self) -> Option<AggregateFunctionSimplification> { self.0.simplify() }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity { self.0.order_sensitivity() }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> { self.0.coerce_types(types) }
    fn default_value(&self, t: &DataType) -> Result<ScalarValue> { self.0.default_value(t) }
    fn supports_null_handling_clause(&self) -> bool { self.0.supports_null_handling_clause() }
    fn supports_within_group_clause(&self) -> bool { self.0.supports_within_group_clause() }
    fn set_monotonicity(&self, t: &DataType) -> SetMonotonicity { self.0.inner().set_monotonicity(t) }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool { self.0.groups_accumulator_supported(args) }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> { self.0.create_groups_accumulator(args) }
}

/// What makes an aggregate's accumulator, as often as one is needed.
#[derive(Debug)]
struct Fold {
    of: AggregateUDF,
    answer: FieldRef,
    schema: Schema,
    ignore_nulls: bool,
    order: Vec<PhysicalSortExpr>,
    reversed: bool,
    name: String,
    distinct: bool,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    fields: Vec<FieldRef>,
}

impl Fold {
    fn of(of: &AggregateUDF, args: &AccumulatorArgs) -> Fold {
        Fold {
            of: of.clone(),
            answer: Arc::clone(&args.return_field),
            schema: args.schema.clone(),
            ignore_nulls: args.ignore_nulls,
            order: args.order_bys.to_vec(),
            reversed: args.is_reversed,
            name: args.name.to_owned(),
            distinct: args.is_distinct,
            exprs: args.exprs.to_vec(),
            fields: args.expr_fields.to_vec(),
        }
    }

    /// An accumulator of `parts` in their order: rows, or the state of some.
    fn over<'a>(&self, parts: impl IntoIterator<Item = Part<'a>>) -> Result<Box<dyn Accumulator>> {
        let mut all = self.of.accumulator(AccumulatorArgs {
            return_field: Arc::clone(&self.answer),
            schema: &self.schema,
            ignore_nulls: self.ignore_nulls,
            order_bys: &self.order,
            is_reversed: self.reversed,
            name: &self.name,
            is_distinct: self.distinct,
            exprs: &self.exprs,
            expr_fields: &self.fields,
        })?;
        for part in parts {
            match part {
                Part::Rows(args) => all.update_batch(args)?,
                Part::State(state) => all.merge_batch(state)?,
            }
        }
        Ok(all)
    }

    /// The state of `parts`, a row of columns.
    fn state<'a>(&self, parts: impl IntoIterator<Item = Part<'a>>) -> Result<Vec<ArrayRef>> { self.over(parts)?.state()?.iter().map(ScalarValue::to_array).collect() }
}

enum Part<'a> {
    Rows(&'a [ArrayRef]),
    State(&'a [ArrayRef]),
}

/// The frame's rows: the first half's from `at` on, and the later ones.
#[derive(Debug)]
struct Folded {
    fold: Fold,
    first: Vec<ArrayRef>,
    at: usize,
    /// Over the first half's rows from each of these on, the least row last.
    kept: Vec<(usize, Vec<ArrayRef>)>,
    later: Vec<Vec<ArrayRef>>,
    /// Over all the later rows.
    state: Option<Vec<ArrayRef>>,
}

/// The first half has a state kept at one row in this many, or in as many as the state after it has bytes for each `ROOM`: about `ROOM`
/// bytes a row, however much an aggregate's state holds.
const APART: usize = 64;
const ROOM: usize = 64;

impl Folded {
    /// Makes the later rows, less the first `gone`, the first half.
    fn turn(&mut self, gone: usize) -> Result<()> {
        let later = std::mem::take(&mut self.later);
        (self.state, self.at) = (None, gone);
        self.kept.clear();
        self.first.clear();
        if later.is_empty() {
            return Ok(());
        }
        self.first = (0..later[0].len()).map(|i| Ok(concat(&later.iter().map(|rows| rows[i].as_ref()).collect::<Vec<_>>())?)).collect::<Result<_>>()?;
        let mut end = rows_of(&self.first);
        while end > gone {
            let after = self.kept.last().map(|(_, state)| state.as_slice());
            let from = end.saturating_sub(after.map_or(0, bytes).div_ceil(ROOM).max(APART)).max(gone);
            let rows = part(&self.first, from, end);
            let state = self.fold.state(std::iter::once(Part::Rows(&rows)).chain(after.map(Part::State)))?;
            self.kept.push((from, state));
            end = from;
        }
        Ok(())
    }
}

impl Accumulator for Folded {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if rows_of(values) > 0 {
            self.state = Some(self.fold.state(self.state.as_deref().map(Part::State).into_iter().chain([Part::Rows(values)]))?);
            self.later.push(values.to_vec());
        }
        Ok(())
    }

    /// The rows leave in the order they came, so `values` only tells how many.
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (gone, held) = (rows_of(values), rows_of(&self.first) - self.at);
        if gone < held || gone == 0 {
            self.at += gone;
            return Ok(());
        }
        if gone - held > self.later.iter().map(|rows| rows_of(rows)).sum() {
            return internal_err!("{} rows leave a frame that holds fewer", gone);
        }
        self.turn(gone - held)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        while self.kept.last().is_some_and(|(row, _)| *row < self.at) {
            self.kept.pop();
        }
        let next = self.kept.last();
        let rows = part(&self.first, self.at, next.map_or(rows_of(&self.first), |(row, _)| *row));
        let halves = [Some(Part::Rows(&rows)).filter(|_| rows_of(&rows) > 0), next.map(|(_, state)| Part::State(state)), self.state.as_deref().map(Part::State)];
        self.fold.over(halves.into_iter().flatten())?.evaluate()
    }

    fn supports_retract_batch(&self) -> bool { true }

    fn size(&self) -> usize {
        let states = self.kept.iter().map(|(_, state)| state).chain(&self.state);
        size_of_val(self) + states.chain(&self.later).chain([&self.first]).map(|arrays| bytes(arrays)).sum::<usize>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> { internal_err!("a moving frame has no state to merge") }

    fn merge_batch(&mut self, _: &[ArrayRef]) -> Result<()> { internal_err!("a moving frame merges no states") }
}

/// Sums over some rows that can be joined to those over others, and what a DOUBLE is worked out of them (`Of`).
pub(crate) trait Tally: Copy + Default + std::fmt::Debug + Send + Sync + 'static {
    type Row: Copy + std::fmt::Debug + Send + Sync;
    type Of: Copy + std::fmt::Debug + Send + Sync;
    /// The arguments' rows: None for one that counts for nothing (a NULL).
    fn rows(values: &[ArrayRef]) -> impl Iterator<Item = Option<Self::Row>> + '_;
    fn put(&mut self, row: Self::Row);
    fn merge(&mut self, others: &Self);
    fn answer(&self, of: Self::Of) -> Option<f64>;
}

/// The sums over a frame whose first row moves, in two halves, as `Folded` keeps its states: the later rows are added up as they
/// arrive. When the first half runs out, the later rows become it, each one's sums taken with all that come after it: so a row leaves
/// by dropping its own, and nothing is taken back out of a rounded sum.
#[derive(Debug)]
pub(crate) struct Frame<S: Tally> {
    of: S::Of,
    first: Vec<S>, // the least row last
    later: Vec<Option<S::Row>>,
    sums: S, // over `later`
}

impl<S: Tally> Frame<S> {
    pub(crate) fn new(of: S::Of) -> Self { Frame { of, first: vec![], later: vec![], sums: S::default() } }

    fn put(&mut self, row: Option<S::Row>) {
        self.later.push(row);
        if let Some(row) = row {
            self.sums.put(row);
        }
    }

    /// The least row leaves.
    fn leave(&mut self) -> Result<()> {
        if self.first.is_empty() {
            self.sums = S::default();
            let mut after = S::default();
            self.first.extend(self.later.drain(..).rev().map(|row| {
                if let Some(row) = row {
                    after.put(row);
                }
                after
            }));
        }
        if self.first.pop().is_none() {
            return internal_err!("a row leaves a frame that holds none");
        }
        Ok(())
    }

    fn answer(&self) -> Option<f64> {
        let Some(first) = self.first.last() else { return self.sums.answer(self.of) };
        let mut all = *first;
        all.merge(&self.sums);
        all.answer(self.of)
    }

    fn held(&self) -> usize { self.first.capacity() * size_of::<S>() + self.later.capacity() * size_of::<Option<S::Row>>() }
}

impl<S: Tally> Accumulator for Frame<S> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        S::rows(values).for_each(|row| self.put(row));
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> { (0..rows_of(values)).try_for_each(|_| self.leave()) }

    fn evaluate(&mut self) -> Result<ScalarValue> { Ok(ScalarValue::Float64(self.answer())) }

    fn supports_retract_batch(&self) -> bool { true }

    fn size(&self) -> usize { size_of::<Self>() + self.held() }

    fn state(&mut self) -> Result<Vec<ScalarValue>> { internal_err!("a moving frame has no state to merge") }
    fn merge_batch(&mut self, _: &[ArrayRef]) -> Result<()> { internal_err!("a moving frame merges no states") }
}

/// A frame that reads its rows itself: a step that has them a batch at a time (`window_frames`) then asks for each row's answer
/// alone, where an `Accumulator` is handed a slice of each column for every row that comes or leaves.
pub(crate) trait ByRow: Send {
    /// Takes in a batch's rows, which no frame has yet.
    fn take(&mut self, args: &[ArrayRef]) -> Result<()>;
    /// Lets go of the frame's rows, and of the `gone` after them, which none had: a group starts there.
    fn restart(&mut self, gone: usize);
    /// The answer once `more` rows have come into the frame, and then its first `less` have left.
    fn moved(&mut self, more: usize, less: usize) -> Result<Option<f64>>;
    /// The bytes held.
    fn held(&self) -> usize;
}

struct Rows<S: Tally> {
    frame: Frame<S>,
    next: VecDeque<Option<S::Row>>,
}

impl<S: Tally> ByRow for Rows<S> {
    fn take(&mut self, args: &[ArrayRef]) -> Result<()> {
        self.next.extend(S::rows(args));
        Ok(())
    }

    fn restart(&mut self, gone: usize) {
        self.next.drain(..gone);
        self.frame.first.clear();
        self.frame.later.clear();
        self.frame.sums = S::default();
    }

    fn moved(&mut self, more: usize, less: usize) -> Result<Option<f64>> {
        self.next.drain(..more).for_each(|row| self.frame.put(row));
        (0..less).try_for_each(|_| self.frame.leave())?;
        Ok(self.frame.answer())
    }

    fn held(&self) -> usize { self.frame.held() + self.next.capacity() * size_of::<Option<S::Row>>() }
}

/// Over a frame whose first row stays: nothing leaves, so nothing is kept.
struct Runs<S: Tally> {
    of: S::Of,
    sums: S,
    next: VecDeque<Option<S::Row>>,
}

impl<S: Tally> ByRow for Runs<S> {
    fn take(&mut self, args: &[ArrayRef]) -> Result<()> {
        self.next.extend(S::rows(args));
        Ok(())
    }

    fn restart(&mut self, gone: usize) {
        self.next.drain(..gone);
        self.sums = S::default();
    }

    fn moved(&mut self, more: usize, _: usize) -> Result<Option<f64>> {
        self.next.drain(..more).flatten().for_each(|row| self.sums.put(row));
        Ok(self.sums.answer(self.of))
    }

    fn held(&self) -> usize { self.next.capacity() * size_of::<Option<S::Row>>() }
}

/// `all`, a new accumulator over a moving frame, as one that reads its rows itself, where it is a `Frame<S>`. With `stays`, the
/// frame's first row never moves.
pub(crate) fn by_row<S: Tally>(all: Box<dyn Any>, stays: bool) -> Result<Box<dyn ByRow>, Box<dyn Any>> {
    let frame = *all.downcast::<Frame<S>>()?;
    Ok(if stays { Box::new(Runs { of: frame.of, sums: S::default(), next: VecDeque::new() }) } else { Box::new(Rows { frame, next: VecDeque::new() }) })
}

fn rows_of(columns: &[ArrayRef]) -> usize { columns.first().map_or(0, |c| c.len()) }

fn part(columns: &[ArrayRef], from: usize, to: usize) -> Vec<ArrayRef> { columns.iter().map(|c| c.slice(from, to - from)).collect() }

fn bytes(columns: &[ArrayRef]) -> usize { columns.iter().map(|c| c.get_array_memory_size()).sum() }

#[cfg(test)]
mod tests {
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;
    use std::sync::Arc;

    /// Each aggregate over a moving frame answers as it does over the frame's rows joined to each row: frames of a few rows, of
    /// more than `APART`, ahead of the row, by a key's distance, up to the group's end, empty ones, and a FILTER.
    #[tokio::test]
    async fn a_moving_frame_answers_as_its_rows_do() {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(2).with_batch_size(100), Arc::new(RuntimeEnv::default()));
        let made = "CREATE TABLE t AS SELECT v AS id, v % 2 AS g, v / 3 AS k, CASE WHEN v % 7 = 0 THEN NULL ELSE v * 7919 % 101 END AS x, CASE WHEN v % 5 = 0 THEN NULL ELSE v * 31 % 97 < 3 END AS y, 's' || (v % 23) AS s FROM generate_series(1, 700) q(v)";
        ctx.sql(made).await.unwrap().collect().await.unwrap();
        let rows = |sql: String| {
            let ctx = ctx.clone();
            async move {
                let mut out = vec![];
                for b in ctx.sql(&sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}")) {
                    out.extend((0..b.num_rows()).map(|r| b.columns().iter().map(|c| array_value_to_string(c, r).unwrap()).collect::<Vec<_>>().join("|")));
                }
                out
            }
        };
        let frames = [
            ("ROWS BETWEEN 2 PRECEDING AND CURRENT ROW", "b.id BETWEEN a.id - 4 AND a.id"),
            ("ROWS BETWEEN 150 PRECEDING AND 3 FOLLOWING", "b.id BETWEEN a.id - 300 AND a.id + 6"),
            ("ROWS BETWEEN 2 FOLLOWING AND 5 FOLLOWING", "b.id BETWEEN a.id + 4 AND a.id + 10"),
            ("ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING", "b.id >= a.id"),
            ("RANGE BETWEEN 40 PRECEDING AND 2 PRECEDING", "b.k BETWEEN a.k - 40 AND a.k - 2"),
        ];
        let aggs = [("bool_or(b.y)", ""), ("bool_and(b.y)", "WHERE b.x > 30"), ("bit_or(b.x)", ""), ("bit_and(b.x)", ""), ("string_agg(b.s, ',' {})", "WHERE b.x < 50"), ("any_value(b.x {})", ""), ("approx_distinct(b.s)", ""), ("count(DISTINCT b.x)", "")];
        for (frame, joined) in frames {
            for (agg, filter) in aggs {
                let filter = if filter.is_empty() { String::new() } else { format!(" FILTER ({filter})") };
                let by = if frame.starts_with("RANGE") { "k" } else { "id" };
                // (DataFusion's any_value passes an ORDER BY by: the front writes the first that is not NULL, `friendly`)
                let each = if agg.starts_with("any_value") { "first_value(b.x ORDER BY b.id) FILTER (WHERE b.x IS NOT NULL)".into() } else { agg.replace("{}", "ORDER BY b.id") };
                let over = agg.replace(" {}", "");
                let got = rows(format!("SELECT id, {over}{filter} OVER (PARTITION BY g ORDER BY {by} {frame}) FROM t b ORDER BY id")).await;
                let want = rows(format!("SELECT a.id, {each}{filter} FROM t a LEFT JOIN t b ON a.g = b.g AND {joined} GROUP BY a.id ORDER BY a.id")).await;
                assert_eq!(got.len(), 700);
                // (rows of one key come in any order, which string_agg and any_value may show)
                if by == "id" || !agg.contains("{}") {
                    assert!(got == want, "{over}{filter} {frame}: {:?}", got.iter().zip(&want).find(|(a, b)| a != b));
                }
            }
        }
    }
}
