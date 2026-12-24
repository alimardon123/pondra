//! A window frame's `EXCLUDE CURRENT ROW | GROUP | TIES` (Postgres's, DuckDB's and SQLite's), which DataFusion has no field for.
//! The fallback dialect's hook (`friendly::excluded_frame`) reads `sum(x) OVER (… EXCLUDE GROUP)` as
//! `sum(pondra_excluding(x, 'group')) OVER (…)`;
//! `Excluded`, an analyzer rule before type coercion, makes each marked call the window function `Excluding`, which
//! aggregates (or evaluates) over the frame's rows less the excluded ones. `pondra_excluding` itself is never answered:
//! an EXCLUDE that were ignored would be a wrong answer, so running it is an error.
//!
//! Cost: each row's frame is aggregated anew, as Postgres does once a frame excludes rows, so a long frame costs its
//! rows per row. A function that takes no frame (row_number, rank, lag, lead, ntile…) has nothing to exclude, and is
//! answered as it is.
use datafusion::arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{exec_err, not_impl_err, Result, ScalarValue};
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::{AggregateUDF, ColumnarValue, Expr, LogicalPlan, PartitionEvaluator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, WindowFunctionDefinition, WindowUDF, WindowUDFImpl};
use datafusion::optimizer::analyzer::AnalyzerRule;
use crate::optimize::Looks;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use std::ops::Range;
use std::sync::Arc;

const MARKER: &str = "pondra_excluding";

/// `pondra_excluding(x, mode)`: marks a window call's first argument for the frame's EXCLUDE. Its answer is always an error.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(Marker { signature: Signature::any(2, Volatility::Immutable) }));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Marker {
    signature: Signature,
}

impl ScalarUDFImpl for Marker {
    fn name(&self) -> &str { MARKER }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> { Ok(args.first().cloned().unwrap_or(DataType::Null)) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(refused("EXCLUDE … is a window frame's: write it in OVER (…) after the frame, as in sum(x) OVER (ORDER BY t ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)"))
    }
}

/// The SQLSTATE 0A000 error a DataFusion call gives (a coded one keeps its code through DataFusion).
fn refused(words: &str) -> datafusion::error::DataFusionError {
    crate::codes::for_datafusion(crate::codes::coded("0A000", words))
}

/// The analyzer rule (before type coercion, beside `SimilarTo`) for the frames DataFusion doesn't answer: each window call whose
/// first argument is marked becomes `Excluding` over the function it names, with the call's frame, partition and order as they
/// were, and an aggregate over a frame whose first row moves one that lets rows go (`slides`).
#[derive(Debug)]
pub struct Excluded;

/// Whether an expression is a window call `Excluded` changes (its look, and its skip).
fn marks(e: &Expr) -> bool {
    matches!(e, Expr::WindowFunction(w) if marked(w) || crate::slides::bare(w))
}

impl Looks for Excluded {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        marks(e)
    }
}

impl AnalyzerRule for Excluded {
    fn name(&self) -> &str { "pondra_window_exclude" }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        use crate::optimize::{expr_up, named_exprs, plans_up, settled, wants};
        plans_up(plan, &mut |plan| {
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan)); // (nearly every plan: no marker in it)
            }
            let t = named_exprs(plan, &mut |e| {
                expr_up(e, &mut |e| match e {
                    Expr::WindowFunction(w) if marked(&w) => Ok(Transformed::yes(Expr::WindowFunction(Box::new(excluding(*w)?)))),
                    Expr::WindowFunction(w) if crate::slides::bare(&w) => Ok(Transformed::yes(Expr::WindowFunction(Box::new(crate::slides::sliding(*w))))),
                    e => Ok(Transformed::no(e)),
                })
            })?;
            if t.transformed { t.map_data(settled) } else { Ok(t) } // (a node above reads the types its columns have now)
        })
    }
}

/// Whether `w`'s first argument is the marker, `pondra_excluding(x, mode)`.
fn marked(w: &WindowFunction) -> bool {
    matches!(w.params.args.first(), Some(Expr::ScalarFunction(s)) if s.name() == MARKER)
}

/// The call a marked one is: the marker's `x` in its place as the first argument (the call's others as they were), its
/// filter as the last argument, and `Excluding` over the function it names.
fn excluding(w: WindowFunction) -> Result<WindowFunction> {
    let WindowFunction { fun, mut params } = w;
    let Expr::ScalarFunction(marker) = params.args.remove(0) else { unreachable!("marked: the first argument is the marker") };
    let [inner, mode]: [Expr; 2] = marker.args.try_into().map_err(|_| refused("pondra_excluding takes a value and a mode: 'current row', 'group' or 'ties'"))?;
    let mode = mode_of(&mode)?;
    params.args.insert(0, inner);
    let filtered = match params.filter.take() {
        Some(f) => {
            params.args.push(*f);
            true
        }
        None => false,
    };
    let distinct = std::mem::take(&mut params.distinct);
    if distinct {
        if let WindowFunctionDefinition::AggregateUDF(a) = &fun {
            // (the call's own arguments: the filter, pushed among them above, is not one)
            crate::distinct::no_window(a.name(), params.args.len() - usize::from(filtered))?;
        }
    }
    let of = match fun {
        WindowFunctionDefinition::AggregateUDF(a) => Of::Aggregate(a),
        WindowFunctionDefinition::WindowUDF(u) => Of::Window(u),
    };
    let words = match mode {
        Mode::CurrentRow => "CURRENT ROW",
        Mode::Group => "GROUP",
        Mode::Ties => "TIES",
    };
    let name = format!("{} EXCLUDE {words}", of.name());
    let excluding = Excluding { of, mode, distinct, filtered, name, signature: Signature::user_defined(Volatility::Immutable) };
    Ok(WindowFunction { fun: WindowFunctionDefinition::WindowUDF(Arc::new(WindowUDF::new_from_impl(excluding))), params })
}

/// The mode a marker's second argument names (the three words, as SQL writes them in lower case).
fn mode_of(e: &Expr) -> Result<Mode> {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(m)) | ScalarValue::Utf8View(Some(m)), _) => match m.as_str() {
            "current row" => Ok(Mode::CurrentRow),
            "group" => Ok(Mode::Group),
            "ties" => Ok(Mode::Ties),
            other => Err(refused(&format!("EXCLUDE {other} is not one of CURRENT ROW, GROUP or TIES"))),
        },
        _ => Err(refused("EXCLUDE's mode must be a string: 'current row', 'group' or 'ties'")),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Mode {
    CurrentRow,
    Group,
    Ties,
}

/// The function a marked call names: an aggregate or a window function.
#[derive(Debug, PartialEq, Eq, Hash)]
enum Of {
    Aggregate(Arc<AggregateUDF>),
    Window(Arc<WindowUDF>),
}

impl Of {
    fn name(&self) -> &str {
        match self {
            Of::Aggregate(a) => a.name(),
            Of::Window(w) => w.name(),
        }
    }
}

/// A window call of `of` over its frame less the rows `mode` excludes. Its arguments are `of`'s, then the filter if it
/// has one (`filtered`: the last). DISTINCT is `distinct`, kept off the call's own parameters.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Excluding {
    of: Of,
    mode: Mode,
    distinct: bool,
    filtered: bool,
    name: String,
    signature: Signature,
}

impl Excluding {
    /// The number of `of`'s arguments among a call's `n` (the filter, if any, is not one).
    fn inputs(&self, n: usize) -> usize { n.saturating_sub(self.filtered as usize) }
}

impl WindowUDFImpl for Excluding {
    fn name(&self) -> &str { &self.name }

    fn signature(&self) -> &Signature { &self.signature }

    // (reverse_expr is the default, NotSupported: the rows are counted in their order, and a reversed frame is not one)

    /// `of`'s own coercion of its arguments, and the filter as Boolean. Its signature is user-defined so that this runs
    /// whether or not there is a filter (the signature of `of` would not take the filter).
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let n = self.inputs(types.len());
        let fields: Vec<FieldRef> = types[..n].iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect();
        let coerced = match &self.of {
            Of::Aggregate(a) => fields_with_udf(&fields, a.as_ref())?,
            Of::Window(w) => fields_with_udf(&fields, w.as_ref())?,
        };
        let mut out: Vec<DataType> = coerced.iter().map(|f| f.data_type().clone()).collect();
        if self.filtered {
            out.push(DataType::Boolean);
        }
        Ok(out)
    }

    fn field(&self, args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let inputs = &args.input_fields()[..self.inputs(args.input_fields().len())];
        let answer = match &self.of {
            Of::Aggregate(a) => a.return_field(inputs)?,
            Of::Window(w) => w.field(WindowUDFFieldArgs::new(inputs, args.name()))?,
        };
        Ok(Arc::new(Field::new(args.name(), answer.data_type().clone(), true)))
    }

    fn partition_evaluator(&self, args: PartitionEvaluatorArgs) -> Result<Box<dyn PartitionEvaluator>> {
        let n = self.inputs(args.input_fields().len());
        let inputs: Vec<FieldRef> = args.input_fields()[..n].to_vec();
        let (kind, answer) = match &self.of {
            Of::Aggregate(a) => (Kind::Aggregate(Arc::clone(a)), a.return_field(&inputs)?),
            Of::Window(w) => {
                let inner = w.partition_evaluator_factory(PartitionEvaluatorArgs::new(&args.input_exprs()[..n], &inputs, args.is_reversed(), args.ignore_nulls()))?;
                let answer = w.field(WindowUDFFieldArgs::new(&inputs, &self.name))?;
                (Kind::Window(inner), answer)
            }
        };
        let schema = Schema::new(inputs.iter().map(|f| f.as_ref().clone()).collect::<Vec<Field>>());
        // (a literal stays one: string_agg reads its delimiter from the call)
        let exprs = inputs.iter().zip(args.input_exprs()).enumerate().map(|(k, (f, e))| match e.is::<Literal>() {
            true => Arc::clone(e),
            false => Arc::new(Column::new(f.name(), k)) as Arc<dyn PhysicalExpr>,
        }).collect();
        Ok(Box::new(Evaluator {
            kind,
            mode: self.mode,
            distinct: self.distinct,
            filtered: self.filtered,
            ignore_nulls: args.ignore_nulls(),
            name: self.name.clone(),
            inputs,
            schema,
            exprs,
            answer,
            row: 0,
            peers: None,
        }))
    }
}

#[derive(Debug)]
enum Kind {
    /// An aggregate: the session's own, over the frame's rows that are kept.
    Aggregate(Arc<AggregateUDF>),
    /// A window function: its own evaluator, which takes the kept rows when it uses the frame.
    Window(Box<dyn PartitionEvaluator>),
}

/// The evaluator of a partition. WindowAggExec makes one per partition and calls `evaluate` once per row, in order, so
/// the current row is the count of calls so far (`row`); the peers are worked out at the first call (`peers`).
#[derive(Debug)]
struct Evaluator {
    kind: Kind,
    mode: Mode,
    distinct: bool,
    filtered: bool,
    ignore_nulls: bool,
    name: String,
    /// The argument fields, without the filter.
    inputs: Vec<FieldRef>,
    schema: Schema,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    /// The answer's field.
    answer: FieldRef,
    row: usize,
    peers: Option<Vec<Range<usize>>>,
}

impl PartitionEvaluator for Evaluator {
    // (the partition is evaluated whole and in order, as WindowAggExec does: not a bounded window)
    fn supports_bounded_execution(&self) -> bool { false }

    fn uses_window_frame(&self) -> bool {
        match &self.kind {
            Kind::Aggregate(_) => true,
            Kind::Window(inner) => inner.uses_window_frame(),
        }
    }

    fn include_rank(&self) -> bool {
        match &self.kind {
            Kind::Aggregate(_) => false,
            Kind::Window(inner) => inner.include_rank(),
        }
    }

    fn get_range(&self, idx: usize, n_rows: usize) -> Result<Range<usize>> {
        match &self.kind {
            Kind::Aggregate(_) => exec_err!("Range should be calculated from window frame"),
            Kind::Window(inner) => inner.get_range(idx, n_rows),
        }
    }

    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        match &mut self.kind {
            Kind::Window(inner) => inner.evaluate_all(values, num_rows),
            Kind::Aggregate(_) => not_impl_err!("evaluate_all: an aggregate over a frame is evaluated row by row"),
        }
    }

    fn evaluate_all_with_rank(&self, num_rows: usize, ranks_in_partition: &[Range<usize>]) -> Result<ArrayRef> {
        match &self.kind {
            Kind::Window(inner) => inner.evaluate_all_with_rank(num_rows, ranks_in_partition),
            Kind::Aggregate(_) => not_impl_err!("evaluate_all_with_rank: an aggregate over a frame is evaluated row by row"),
        }
    }

    fn evaluate(&mut self, values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        if let Kind::Window(inner) = &mut self.kind {
            if !inner.uses_window_frame() {
                return inner.evaluate(values, range); // (no frame: nothing to exclude, so the function answers as it is)
            }
        }
        let i = self.row;
        self.row += 1;
        let peers = match self.peers.take() {
            Some(p) => p,
            None if self.mode == Mode::CurrentRow => vec![], // (the row alone: no peers to work out)
            None => peer_runs(&values[self.inputs.len() + self.filtered as usize..], values.first().map_or(0, |v| v.len()))?,
        };
        let answer = self.frame_answer(i, &peers, values, range);
        self.peers = Some(peers); // (kept whatever the answer: the next row needs them)
        answer
    }
}

impl Evaluator {
    /// Row `i`'s answer over the rows of `range` less the ones its mode excludes (and, with a filter, those it fails).
    fn frame_answer(&mut self, i: usize, peers: &[Range<usize>], values: &[ArrayRef], range: &Range<usize>) -> Result<ScalarValue> {
        let n_inputs = self.inputs.len();
        let order_at = n_inputs + self.filtered as usize;
        let filter = match self.filtered {
            true => match values[n_inputs].as_boolean_opt() {
                Some(f) => Some(f),
                None => return exec_err!("pondra_excluding: the filter is not a boolean"),
            },
            false => None,
        };
        let peer = peers.get(i).cloned().unwrap_or(i..i + 1);
        let mut kept: Vec<u32> = Vec::with_capacity(range.len());
        for j in range.clone() {
            let excluded = match self.mode {
                Mode::CurrentRow => j == i,
                Mode::Group => peer.contains(&j),
                Mode::Ties => j != i && peer.contains(&j),
            };
            let passes = match filter {
                None => true,
                Some(f) => f.is_valid(j) && f.value(j),
            };
            if !excluded && passes {
                kept.push(j as u32);
            }
        }
        let indices = UInt32Array::from(kept);
        let answer_type = self.answer.data_type();
        match &mut self.kind {
            Kind::Aggregate(agg) => {
                let mut taken: Vec<ArrayRef> = Vec::with_capacity(n_inputs);
                for v in &values[..n_inputs] {
                    taken.push(take(v.as_ref(), &indices, None)?);
                }
                // (no kept row: the accumulator is evaluated as it is, sum NULL and count 0, as Postgres answers)
                let acc_args = AccumulatorArgs {
                    return_field: Arc::clone(&self.answer),
                    schema: &self.schema,
                    ignore_nulls: self.ignore_nulls,
                    order_bys: &[],
                    is_reversed: false,
                    name: &self.name,
                    is_distinct: self.distinct,
                    exprs: &self.exprs,
                    expr_fields: &self.inputs,
                };
                let mut acc = agg.accumulator(acc_args)?;
                if !indices.is_empty() {
                    acc.update_batch(&taken)?;
                }
                acc.evaluate()?.cast_to(answer_type)
            }
            Kind::Window(inner) => {
                if indices.is_empty() {
                    return ScalarValue::try_from(answer_type); // (no row in the frame: NULL, as first_value answers it)
                }
                let mut args: Vec<ArrayRef> = Vec::with_capacity(order_at);
                for v in values[..n_inputs].iter().chain(&values[order_at..]) {
                    args.push(take(v.as_ref(), &indices, None)?);
                }
                inner.evaluate(&args, &(0..indices.len()))
            }
        }
    }
}

/// Each row's run of peers: the rows its ORDER BY keys equal (NULLs equal, as the sort puts them together). Without ORDER
/// BY every row of the partition is a peer.
fn peer_runs(order: &[ArrayRef], n: usize) -> Result<Vec<Range<usize>>> {
    if order.is_empty() {
        return Ok(vec![0..n; n]);
    }
    let fields = order.iter().map(|k| SortField::new(k.data_type().clone())).collect();
    let rows = RowConverter::new(fields)?.convert_columns(order)?;
    let mut runs: Vec<Range<usize>> = Vec::with_capacity(n);
    let mut start = 0;
    for j in 1..=n {
        if j == n || rows.row(j) != rows.row(start) {
            for _ in start..j {
                runs.push(start..j);
            }
            start = j;
        }
    }
    Ok(runs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::SessionConfig;

    /// The table: (id, g, v), with v of id 4 NULL.
    const T: &str = "(VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 20), (4, 'b', NULL), (5, 'b', 50)) AS t(id, g, v)";

    fn session() -> SessionContext { crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default())) }

    /// The one column of `sql`'s rows as text (`NULL` for a NULL), or the error's words.
    async fn column(sql: &str) -> std::result::Result<Vec<String>, String> {
        let batches = crate::engine::sql(&session(), sql).await.map_err(|e| format!("{e:#}"))?.collect().await.map_err(|e| format!("{e:#}"))?;
        let mut out = vec![];
        for b in &batches {
            let c = b.column(0);
            for i in 0..c.len() {
                out.push(if c.is_null(i) { "NULL".to_string() } else { array_value_to_string(c, i).unwrap() });
            }
        }
        Ok(out)
    }

    /// The error `sql` gives, whether it fails to plan or to run.
    async fn failure(sql: &str) -> anyhow::Error {
        match crate::engine::sql(&session(), sql).await {
            Err(e) => e,
            Ok(df) => anyhow::Error::from(df.collect().await.expect_err("refused")),
        }
    }

    #[tokio::test]
    async fn current_row_excludes_only_the_current_row() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sql = format!("SELECT sum(pondra_excluding(v, 'current row')) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM {T} ORDER BY id");
        assert_eq!(column(&sql).await.unwrap(), ok(&["20", "30", "20", "70", "NULL"]));
    }

    #[tokio::test]
    async fn count_of_a_marked_literal_counts_the_frame_less_the_current_row() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sql = format!("SELECT count(pondra_excluding(1, 'current row')) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM {T} ORDER BY id");
        assert_eq!(column(&sql).await.unwrap(), ok(&["4", "4", "4", "4", "4"]));
    }

    #[tokio::test]
    async fn group_and_ties_exclude_the_peers_of_the_order_key() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sql = |mode: &str| format!("SELECT sum(pondra_excluding(v, '{mode}')) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM {T} ORDER BY id");
        // (the total of v is 100; the two 20s are peers, the NULL is a peer of nothing but itself)
        assert_eq!(column(&sql("group")).await.unwrap(), ok(&["90", "60", "60", "100", "50"]));
        assert_eq!(column(&sql("ties")).await.unwrap(), ok(&["100", "80", "80", "100", "100"]));
    }

    #[tokio::test]
    async fn an_excluded_max_over_a_partition() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sql = format!("SELECT max(pondra_excluding(v, 'current row')) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM {T} ORDER BY id");
        assert_eq!(column(&sql).await.unwrap(), ok(&["20", "10", "50", "50", "20"]));
    }

    #[tokio::test]
    async fn first_value_over_an_excluded_frame() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sql = format!("SELECT first_value(pondra_excluding(v, 'current row')) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) FROM {T} ORDER BY id");
        assert_eq!(column(&sql).await.unwrap(), ok(&["20", "20", "NULL", "50", "NULL"]));
    }

    #[tokio::test]
    async fn a_filtered_aggregate_keeps_the_rows_its_filter_passes() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let sql = format!("SELECT sum(pondra_excluding(v, 'current row')) FILTER (WHERE g = 'b') OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM {T} ORDER BY id");
        assert_eq!(column(&sql).await.unwrap(), ok(&["NULL", "20", "NULL", "70", "NULL"]));
    }

    #[tokio::test]
    async fn without_order_by_every_row_is_a_peer() {
        let ok = |s: &[&str]| s.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let group = format!("SELECT sum(pondra_excluding(v, 'group')) OVER (PARTITION BY g) FROM {T} ORDER BY id");
        assert_eq!(column(&group).await.unwrap(), ok(&["NULL", "NULL", "NULL", "NULL", "NULL"]));
        let current = format!("SELECT sum(pondra_excluding(v, 'current row')) OVER (PARTITION BY g) FROM {T} ORDER BY id");
        assert_eq!(column(&current).await.unwrap(), ok(&["20", "10", "50", "70", "20"]));
    }

    /// From SQL's own words: the fallback dialect's hook (`friendly::excluded_frame`) reads the EXCLUDE, and the plan
    /// answers it.
    #[tokio::test]
    async fn an_exclude_as_sql_writes_it() {
        let ctx = session();
        let sql = format!("SELECT sum(v) OVER (ORDER BY v RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) FROM {T} ORDER BY id");
        let stmt = crate::parsed::read(&sql).unwrap().remove(0);
        let plan = ctx.state().statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(stmt))).await.unwrap();
        let batches = ctx.execute_logical_plan(plan).await.unwrap().collect().await.unwrap();
        let sums: Vec<String> = batches.iter().flat_map(|b| (0..b.num_rows()).map(|i| array_value_to_string(b.column(0), i).unwrap()).collect::<Vec<_>>()).collect();
        assert_eq!(sums, ["100", "80", "80", "100", "100"]);
    }

    #[tokio::test]
    async fn the_marker_outside_a_window_is_refused_with_0a000() {
        let err = failure("SELECT pondra_excluding(1, 'group')").await;
        assert_eq!(crate::codes::of(&err), "0A000", "{err:#}");
        assert!(format!("{err:#}").contains("window frame's"), "{err:#}");
    }

    #[tokio::test]
    async fn an_unknown_mode_is_refused_with_0a000() {
        let err = failure(&format!("SELECT sum(pondra_excluding(v, 'rows')) OVER () FROM {T}")).await;
        assert_eq!(crate::codes::of(&err), "0A000", "{err:#}");
        assert!(format!("{err:#}").contains("TIES"), "{err:#}");
    }
}
