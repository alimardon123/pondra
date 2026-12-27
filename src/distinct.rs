//! `DISTINCT` in every aggregate. An aggregate is told of it and few heed it: `product(DISTINCT x)` multiplied the repeats, and
//! `json_group_array(DISTINCT x)` kept them. `Distincts` wraps each call that doesn't heed it in `Apart`, which gives the aggregate
//! inside each row of its arguments once, in the order the call asks for: `Rows` keeps the rows, sorts them and drops the repeats.
//! A call with no ORDER BY gets one by its first argument, so DataFusion's single-DISTINCT rule leaves it alone (except the calls in
//! `ANY_ORDER`, whose answer doesn't go by the order). A window call with DISTINCT that doesn't heed it is refused, as Postgres
//! refuses every one.
use std::any::Any;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{make_array, new_empty_array, Array, ArrayRef, AsArray, ListArray, UInt32Array};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{concat, lexsort_to_indices, partition, take, SortColumn, SortOptions};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::scalar::copy_array_data;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{internal_err, Result, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunction, AggregateFunctionParams, ScalarFunction, Sort, WindowFunction};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Documentation, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan, ScalarUDF, Signature, Volatility, WindowFunctionDefinition};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::PhysicalSortExpr;

use pondra_base::columnar;

use crate::optimize::{expr_up, exprs_seen, named_exprs, plans_told, wants, Looks};
use crate::quantiles::values_state;

/// The aggregates that heed DISTINCT themselves, or answer the same with it, by name (sorted, for `binary_search`). `count` does with one
/// argument only (`heeds`).
const HEED: [&str; 33] = [
    "any_value", "approx_distinct", "avg", "bit_and", "bit_or", "bit_xor", "bool_and", "bool_or", "collect_set", "count",
    "first_value", "grouping", "hll_accumulate", "hll_combine", "last_value", "max", "median", "min", "percentile_cont", "percentile_disc",
    "quantile_cont", "quantile_disc", "reservoir_quantile", "spark_first", "spark_last", "spark_median", "spark_percentile_cont",
    "spark_percentile_disc", "spark_sum", "string_agg", "sum", "var", "var_pop",
];

/// The aggregates whose answer doesn't go by the order of their values: with one argument and no ORDER BY, DataFusion's
/// single-DISTINCT rule takes them (sorted, for `binary_search`).
const ANY_ORDER: [&str; 11] = ["approx_median", "entropy", "kurtosis", "kurtosis_pop", "mad", "product", "sem", "skewness", "stddev", "stddev_pop", "try_sum"];

/// `pondra_one_spelling(x)`: `x` with each value in the one spelling its equals share (`order_keys::one_spelling`). A window call's
/// DISTINCT is DataFusion's, which counts the values by their bytes, so its argument is given this first.
static SPELLING: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
    Arc::new(columnar::function("pondra_one_spelling", Signature::any(1, Volatility::Immutable), |t| t[0].clone(), |columns, _| crate::order_keys::one_spelling(&columns[0])))
});

/// Whether a window call is a DISTINCT whose first argument is not given its spelling yet.
fn spellable(w: &WindowFunction) -> bool {
    w.params.distinct && matches!(w.params.args.first(), Some(e) if !matches!(e, Expr::ScalarFunction(f) if f.func.name() == SPELLING.name()))
}

/// Whether `name`, called with `args` arguments, heeds DISTINCT itself.
fn heeds(name: &str, args: usize) -> bool { HEED.binary_search(&name).is_ok() && (name != "count" || args < 2) }

/// Refuses a window call with DISTINCT whose aggregate doesn't heed it (Postgres's 0A000).
pub(crate) fn no_window(name: &str, args: usize) -> Result<()> {
    if heeds(name, args) || name == "array_agg" {
        return Ok(());
    }
    Err(crate::codes::refused("0A000", "DISTINCT is not implemented for window functions"))
}

/// `no_window` of `e`, where it is an aggregate's window call with DISTINCT; any other expression passes.
fn refuse_window(e: &Expr) -> Result<()> {
    match e {
        Expr::WindowFunction(w) if w.params.distinct => match &w.fun {
            WindowFunctionDefinition::AggregateUDF(a) => no_window(a.name(), w.params.args.len()),
            WindowFunctionDefinition::WindowUDF(_) => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Whether `f` is a DISTINCT call that `Apart` wraps: one that doesn't heed it, and isn't wrapped already.
fn wraps(f: &AggregateFunction) -> bool {
    f.params.distinct && !heeds(f.func.name(), f.params.args.len()) && !wrapped(f)
}

/// Whether `f`'s function is an `Apart` already.
fn wrapped(f: &AggregateFunction) -> bool {
    let imp: &dyn AggregateUDFImpl = f.func.inner().as_ref();
    let any: &dyn Any = imp;
    any.is::<Apart>()
}

/// `f` with `Apart` as its function, and the ORDER BY a DISTINCT call needs: the first argument, ascending, unless the call has
/// one already or is one of `ANY_ORDER`'s with one argument. Each sort names an argument (its index), or the call is refused.
fn apart(f: &AggregateFunction) -> Result<AggregateFunction> {
    let mut params: AggregateFunctionParams = f.params.clone();
    let single = params.args.len() == 1 && ANY_ORDER.binary_search(&f.func.name()).is_ok();
    if params.order_by.is_empty() && !single {
        if let Some(first) = params.args.first().cloned() {
            params.order_by.push(Sort { expr: first, asc: true, nulls_first: false });
        }
    }
    let mut order = Vec::with_capacity(params.order_by.len());
    for sort in &params.order_by {
        let Some(i) = params.args.iter().position(|a| *a == sort.expr) else {
            return Err(crate::codes::refused("42P10", "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list"));
        };
        order.push((i, SortOptions { descending: !sort.asc, nulls_first: sort.nulls_first }));
    }
    let signature = Signature { parameter_names: f.func.signature().parameter_names.clone(), ..Signature::user_defined(Volatility::Immutable) };
    let imp = Apart { inner: f.func.clone(), signature, order };
    Ok(AggregateFunction { func: Arc::new(AggregateUDF::new_from_impl(imp)), params })
}

/// An aggregate that gets each row of its arguments once, sorted by `order` (each sort an argument's index and its direction),
/// then by the rest. Its name, types and state are `inner`'s, so the column is the one it was.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Apart {
    inner: Arc<AggregateUDF>,
    signature: Signature,
    order: Vec<(usize, SortOptions)>,
}

impl AggregateUDFImpl for Apart {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let fields = types.iter().map(|t| Arc::new(Field::new("", t.clone(), true))).collect::<Vec<FieldRef>>();
        Ok(fields_with_udf(&fields, self.inner.as_ref())?.iter().map(|f| f.data_type().clone()).collect())
    }
    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.inner.inner().return_type(types)
    }
    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        self.inner.return_field(arg_fields)
    }
    fn is_nullable(&self) -> bool {
        self.inner.inner().is_nullable()
    }
    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.inner().default_value(data_type)
    }
    fn schema_name(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.inner.inner().schema_name(params)
    }
    fn human_display(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.inner.inner().human_display(params)
    }
    fn display_name(&self, params: &AggregateFunctionParams) -> Result<String> {
        self.inner.inner().display_name(params)
    }
    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }
    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }
    fn supports_null_handling_clause(&self) -> bool {
        self.inner.inner().supports_null_handling_clause()
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        // (`Rows` sorts the rows for itself, so DataFusion needn't)
        AggregateOrderSensitivity::Insensitive
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // (where DataFusion's single-DISTINCT rule cleared the flag, the values are grouped already)
        if !args.is_distinct {
            return self.inner.inner().accumulator(args);
        }
        let columns = args.exprs.len();
        let fields = args.expr_fields.to_vec();
        // (an aggregate that takes a within-group sort gets the order as its own; the others none)
        let order_bys: Vec<PhysicalSortExpr> = match self.inner.inner().supports_within_group_clause() {
            true => self.order.iter().map(|(i, options)| PhysicalSortExpr { expr: args.exprs[*i].clone(), options: *options }).collect(),
            false => vec![],
        };
        let inner = self.inner.inner().accumulator(AccumulatorArgs { order_bys: &order_bys, is_reversed: false, is_distinct: false, ..args })?;
        Ok(Box::new(Rows { inner, fields, order: self.order.clone(), held: vec![vec![]; columns], rows: 0, kept: 0, bytes: 0, done: false }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if !args.is_distinct {
            return self.inner.inner().state_fields(args);
        }
        Ok(args.input_fields.iter().enumerate().map(|(i, f)| values_state(&format!("{}[{i}]", args.name), f.data_type())).collect())
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct && self.inner.inner().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        self.inner.inner().create_groups_accumulator(args)
    }
}

/// The rows of a DISTINCT call, held until its answer is asked for: each argument's values as they came, one list of batches a
/// column. `once` sorts them and drops the repeats, so the rows held go by the distinct ones, and `inner` gets those at the end.
#[derive(Debug)]
struct Rows {
    inner: Box<dyn Accumulator>,
    fields: Vec<FieldRef>,
    order: Vec<(usize, SortOptions)>,
    held: Vec<Vec<ArrayRef>>,
    /// The rows held, and the rows the last `once` left.
    rows: usize,
    kept: usize,
    /// The memory of the arrays held.
    bytes: usize,
    done: bool,
}

/// A copy of `a`'s own rows: an array that comes in may be a slice of one the groups share, and a copy holds only its own.
fn own(a: &ArrayRef) -> ArrayRef {
    make_array(copy_array_data(&a.to_data()))
}

impl Rows {
    /// Joins the rows held, sorts them (the order's columns first, then the rest ascending, NULL last) and keeps the first of
    /// each run of equal rows, one batch a column.
    fn once(&mut self) -> Result<()> {
        if self.rows == 0 {
            return Ok(());
        }
        let mut joined: Vec<ArrayRef> = Vec::with_capacity(self.held.len());
        for pieces in &self.held {
            let refs: Vec<&dyn Array> = pieces.iter().map(|a| a.as_ref()).collect();
            joined.push(concat(&refs)?);
        }
        let mut keys: Vec<ArrayRef> = Vec::with_capacity(joined.len());
        for (column, field) in joined.iter().zip(&self.fields) {
            keys.push(crate::sql_order::order_key(field, column)?);
        }
        let mut sort: Vec<SortColumn> = self.order.iter().map(|(i, options)| SortColumn { values: keys[*i].clone(), options: Some(*options) }).collect();
        let ascending = SortOptions { descending: false, nulls_first: false };
        for (i, key) in keys.iter().enumerate() {
            if !self.order.iter().any(|(named, _)| *named == i) {
                sort.push(SortColumn { values: key.clone(), options: Some(ascending) });
            }
        }
        let order = lexsort_to_indices(&sort, None)?;
        let mut sorted: Vec<ArrayRef> = Vec::with_capacity(sort.len());
        for column in &sort {
            sorted.push(take(column.values.as_ref(), &order, None)?);
        }
        // (a run of equal keys is kept at its first row, the one that came first: the sort does not keep the order of ties)
        let order_values = order.values();
        let starts: Vec<u32> = partition(&sorted)?.ranges().iter().map(|r| order_values[r.clone()].iter().copied().min().unwrap_or(0)).collect();
        let picks = UInt32Array::from(starts);
        let mut held: Vec<Vec<ArrayRef>> = Vec::with_capacity(joined.len());
        for column in &joined {
            held.push(vec![take(column.as_ref(), &picks, None)?]);
        }
        self.held = held;
        self.rows = picks.len();
        self.kept = self.rows;
        self.bytes = self.held.iter().flatten().map(|a| a.get_array_memory_size()).sum();
        Ok(())
    }

    /// Drops the repeats once the rows held have grown past twice what the last pass left (and past 128 rows).
    fn shrink(&mut self) -> Result<()> {
        if self.rows > 128 && self.rows > 2 * self.kept {
            self.once()
        } else {
            Ok(())
        }
    }

    /// Keeps the rows of `values`' first columns, each as its own copy.
    fn keep(&mut self, values: &[ArrayRef]) -> Result<()> {
        let n = self.fields.len();
        if values.len() < n {
            return internal_err!("a DISTINCT aggregate was given {} columns, not {n}", values.len());
        }
        let rows = values.first().map_or(0, |c| c.len());
        if rows == 0 || n == 0 {
            return Ok(());
        }
        for (held, column) in self.held.iter_mut().zip(&values[..n]) {
            let copy = own(column);
            self.bytes += copy.get_array_memory_size();
            held.push(copy);
        }
        self.rows += rows;
        self.shrink()
    }

    /// Keeps the rows of the partial states `states`: each state column is a list, one per row, of that argument's values.
    fn merge(&mut self, states: &[ArrayRef]) -> Result<()> {
        let n = self.fields.len();
        if states.len() < n {
            return internal_err!("a DISTINCT aggregate was merged from {} state columns, not {n}", states.len());
        }
        let lists: Vec<&ListArray> = states[..n].iter().map(|s| s.as_list::<i32>()).collect();
        let Some(first) = lists.first() else { return Ok(()) };
        for row in 0..first.len() {
            if !first.is_valid(row) {
                continue;
            }
            for (held, list) in self.held.iter_mut().zip(&lists) {
                let values = own(&list.value(row));
                self.bytes += values.get_array_memory_size();
                held.push(values);
            }
            self.rows += first.value(row).len();
        }
        self.shrink()
    }
}

impl Accumulator for Rows {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.keep(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.merge(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.once()?;
        let mut out = Vec::with_capacity(self.fields.len());
        for (i, field) in self.fields.iter().enumerate() {
            // (no row held: one list with no items, as the state of an empty group)
            let column = match self.held[i].first() {
                Some(column) => column.clone(),
                None => new_empty_array(field.data_type()),
            };
            let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, column.len() as i32]));
            let list = ListArray::new(Arc::new(Field::new_list_field(field.data_type().clone(), true)), offsets, column, None);
            out.push(ScalarValue::List(Arc::new(list)));
        }
        Ok(out)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.done {
            return internal_err!("a DISTINCT aggregate was evaluated twice");
        }
        self.done = true;
        if self.rows > 0 {
            self.once()?;
            let columns: Vec<ArrayRef> = self.held.iter().map(|pieces| pieces[0].clone()).collect();
            self.inner.update_batch(&columns)?;
        }
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.bytes + self.inner.size()
    }
}

/// Wraps each DISTINCT aggregate that doesn't heed it in `Apart`, and refuses a window call with DISTINCT that doesn't. It runs before
/// type coercion, while a call's arguments and its ORDER BY are as written: `apart` compares them.
#[derive(Debug)]
pub struct Distincts;

impl Looks for Distincts {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        match e {
            Expr::AggregateFunction(f) => wraps(f),
            Expr::WindowFunction(w) => refuse_window(e).is_err() || spellable(w),
            _ => false,
        }
    }

    fn analyze_told(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<Transformed<LogicalPlan>> {
        plans_told(plan, &mut |p| {
            if !wants(self, &p, config) {
                return Ok(Transformed::no(p));
            }
            exprs_seen(&p, &mut |e| refuse_window(e).map(|()| TreeNodeRecursion::Continue))?;
            match p {
                LogicalPlan::Aggregate(a) => wrap(a),
                p => spell(p),
            }
        })
    }
}

impl AnalyzerRule for Distincts {
    fn name(&self) -> &str {
        "pondra_distincts"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(self.analyze_told(plan, config)?.data)
    }
}

/// `p` with the first argument of each window DISTINCT given its spelling (`SPELLING`), where its type has equals of more than one.
fn spell(p: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Window(w) = &p else { return Ok(Transformed::no(p)) };
    let schema = w.input.schema().clone();
    named_exprs(p, &mut |e| {
        expr_up(e, &mut |e| match e {
            Expr::WindowFunction(mut w) if spellable(&w) && w.params.args[0].to_field(schema.as_ref()).is_ok_and(|(_, f)| crate::outer_rows::loose(&f)) => {
                let first = w.params.args.remove(0);
                // (a count of a JSONB's values goes by its keys, as `count(DISTINCT j)` does: `'2'` and `'2.0'` are one; any other
                // argument, a JSONB's included, is given its bytes' spelling)
                let jsonb = matches!(&w.fun, WindowFunctionDefinition::AggregateUDF(u) if u.name() == "count")
                    && first.to_field(schema.as_ref()).is_ok_and(|(_, f)| crate::jsonb_order::is(&f));
                let one = match jsonb {
                    true => crate::sql_order::same_key(first, &schema)?,
                    false => Expr::ScalarFunction(ScalarFunction::new_udf(SPELLING.clone(), vec![first])),
                };
                w.params.args.insert(0, one);
                Ok(Transformed::yes(Expr::WindowFunction(w)))
            }
            e => Ok(Transformed::no(e)),
        })
    })
}

/// `a` with each DISTINCT call that `Apart` wraps wrapped, under the name it had (its ORDER BY may have changed the name).
fn wrap(mut a: Aggregate) -> Result<Transformed<LogicalPlan>> {
    let mut any = false;
    for e in a.aggr_expr.iter_mut() {
        let Expr::AggregateFunction(f) = crate::kept_order::unnamed(e) else { continue };
        if !wraps(f) {
            continue;
        }
        let wrapped = apart(f)?;
        let name = e.schema_name().to_string();
        *e = Expr::AggregateFunction(wrapped).alias(name);
        any = true;
    }
    if !any {
        return Ok(Transformed::no(LogicalPlan::Aggregate(a)));
    }
    Ok(Transformed::yes(LogicalPlan::Aggregate(Aggregate::try_new(a.input, a.group_expr, a.aggr_expr)?)))
}

#[cfg(test)]
mod tests {
    use super::{Distincts, HEED, ANY_ORDER};
    use crate::optimize::Looks;
    use datafusion::arrow::util::display::array_value_to_string;
    use datafusion::common::config::ConfigOptions;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::sync::Arc;

    fn ctx() -> SessionContext {
        crate::engine::session(SessionConfig::new(), Arc::new(RuntimeEnv::default()))
    }

    /// Every value of `sql`'s answer, row by row, as text.
    async fn cells(ctx: &SessionContext, sql: &str) -> anyhow::Result<Vec<String>> {
        let mut out = Vec::new();
        for batch in crate::engine::sql(ctx, sql).await?.collect().await? {
            for r in 0..batch.num_rows() {
                for c in batch.columns() {
                    out.push(array_value_to_string(c, r)?);
                }
            }
        }
        Ok(out)
    }

    /// Whether two answers match: their texts alike, or (`near`) their numbers within 1e-12.
    fn alike(a: &[String], b: &[String], near: bool) -> bool {
        a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x == y || near && matches!((x.parse::<f64>(), y.parse::<f64>()), (Ok(p), Ok(q)) if (p - q).abs() <= 1e-12))
    }

    #[test]
    fn the_name_lists_are_sorted_for_their_search() {
        assert!(HEED.windows(2).all(|w| w[0] < w[1]));
        assert!(ANY_ORDER.windows(2).all(|w| w[0] < w[1]));
    }

    /// Each function with DISTINCT over the three rows (one of them twice) answers what it answers without it over the rows once.
    #[tokio::test]
    async fn each_function_with_distinct_answers_over_the_rows_once() -> anyhow::Result<()> {
        let ctx = ctx();
        let rows = "(VALUES (1.0E0, 2.0E0), (2, 3), (2, 3), (7, 5)) t(x, y)";
        let once = "(VALUES (1.0E0, 2.0E0), (2, 3), (7, 5)) t(x, y)";
        for (call, near) in [
            ("product(x)", false),
            ("json_group_array(x)", false),
            ("json_group_object(x, y)", false),
            ("histogram(x)", false),
            ("collect_list(x)", false),
            ("entropy(x)", false),
            ("sem(x)", false),
            ("mad(x)", false),
            ("try_sum(x)", false),
            ("stddev(x)", false),
            ("stddev_pop(x)", false),
            ("covar_pop(x, y)", true),
            ("covar_samp(x, y)", true),
            ("corr(x, y)", true),
            ("regr_slope(x, y)", true),
            ("regr_intercept(x, y)", true),
            ("regr_count(x, y)", false),
            ("regr_r2(x, y)", true),
            ("regr_avgx(x, y)", true),
            ("regr_avgy(x, y)", true),
            ("regr_sxx(x, y)", true),
            ("regr_syy(x, y)", true),
            ("regr_sxy(x, y)", true),
        ] {
            let distinct = call.replacen('(', "(DISTINCT ", 1);
            let want = cells(&ctx, &format!("SELECT {call} FROM {once}")).await?;
            let got = cells(&ctx, &format!("SELECT {distinct} FROM {rows}")).await?;
            assert!(alike(&got, &want, near), "{distinct}: {got:?} against {want:?}");
        }
        Ok(())
    }

    /// Each group's count(DISTINCT x) counts what a DISTINCT of the group and `x` gives, for every type whose values all groups
    /// keep in one table (the crates' `distinct_counts.rs`): beside other aggregates, under a FILTER, and by grouping sets.
    #[tokio::test]
    async fn a_groups_values_are_counted_once_for_every_type() -> anyhow::Result<()> {
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(4).with_batch_size(512), Arc::new(RuntimeEnv::default()));
        ctx.sql(
            "CREATE TABLE t AS SELECT v % 700 AS k, v % 3 AS g, CASE WHEN v % 11 > 0 THEN 'text ' || (v * 31 % 1900) END AS short, \
             'a text of more than twelve bytes ' || (v * 17 % 1300) AS long, DATE '2020-01-01' + CAST(v * 13 % 900 AS INT) AS day, \
             CAST(v * 7 % 1100 AS DOUBLE) / 4 AS f, CAST(v * 19 % 800 AS DECIMAL(12, 2)) AS money, CAST(v * 23 % 600 AS TIMESTAMP) AS at, \
             CAST('b' || (v * 29 % 750) AS BYTEA) AS bytes FROM generate_series(0, 11999) s(v)",
        )
        .await?
        .collect()
        .await?;
        for x in ["short", "long", "day", "f", "money", "at", "bytes"] {
            let other = if x == "day" { "money" } else { "day" }; // (one DISTINCT alone is made a GROUP BY)
            let got = format!("SELECT k, count(DISTINCT {x}), count(DISTINCT {x}) FILTER (WHERE g = 1), count(DISTINCT {other}), sum(k) FROM t GROUP BY k ORDER BY k");
            let plan = crate::engine::sql(&ctx, &got).await?.into_optimized_plan()?.display_indent().to_string();
            assert!(plan.contains("count(DISTINCT "), "{plan}");
            let count = |x: &str, of: &str| format!("(SELECT k, count({x}) AS n FROM (SELECT DISTINCT k, {x} FROM t WHERE {of}) GROUP BY k)");
            let want = format!(
                "SELECT t.k, a.n, coalesce(b.n, 0), c.n, sum(t.k) FROM t JOIN {} a ON a.k = t.k LEFT JOIN {} b ON b.k = t.k JOIN {} c ON c.k = t.k \
                 GROUP BY t.k, a.n, b.n, c.n ORDER BY t.k",
                count(x, "true"), count(x, "g = 1"), count(other, "true")
            );
            assert_eq!(cells(&ctx, &got).await?, cells(&ctx, &want).await?, "{x}");
            let got = format!("SELECT g, k, count(DISTINCT {x}), count(DISTINCT {other}) FROM t GROUP BY ROLLUP (g, k) ORDER BY g NULLS LAST, k NULLS LAST");
            let sets = ["g, k", "g, NULL", "NULL, NULL"].map(|set| {
                let by = set.replace(", NULL", "").replace("NULL", "true");
                format!("SELECT {set}, count(DISTINCT {x}), count(DISTINCT {other}) FROM t GROUP BY {by}")
            });
            let want = format!("SELECT * FROM ({}) s(g, k, a, b) ORDER BY g NULLS LAST, k NULLS LAST", sets.join(" UNION ALL "));
            assert_eq!(cells(&ctx, &got).await?, cells(&ctx, &want).await?, "{x}");
        }
        Ok(())
    }

    /// The values that 20,000 groups met take what they weigh, a few MB, and not a table for each group (25 KB of a text's, 500 MB).
    #[tokio::test]
    async fn the_counts_of_many_groups_fit_in_little_memory() -> anyhow::Result<()> {
        use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        let rt = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(64 << 20)))
            .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
            .build_arc()?;
        let ctx = crate::engine::session(SessionConfig::new().with_target_partitions(2), rt);
        let sql = "SELECT sum(a), sum(b) FROM (SELECT v % 20000 AS k, count(DISTINCT 'x' || (v % 7)) AS a, count(DISTINCT DATE '2020-01-01' + CAST(v % 5 AS INT)) AS b \
                   FROM generate_series(0, 99999) s(v) GROUP BY 1)";
        assert_eq!(cells(&ctx, sql).await?, vec!["100000", "20000"]);
        Ok(())
    }

    /// A DISTINCT list is in order, NULL last; with an ORDER BY it is in that order, as Postgres puts NULLs (first when descending).
    #[tokio::test]
    async fn a_distinct_json_array_is_in_order() -> anyhow::Result<()> {
        let ctx = ctx();
        let got = cells(&ctx, "SELECT json_group_array(DISTINCT x) FROM (VALUES (2), (7), (1), (NULL), (2)) t(x)").await?;
        assert_eq!(got, vec!["[1,2,7,null]"]);
        let got = cells(&ctx, "SELECT json_group_array(DISTINCT x ORDER BY x DESC) FROM (VALUES (2), (7), (1), (NULL), (2)) t(x)").await?;
        assert_eq!(got, vec!["[null,7,2,1]"]);
        Ok(())
    }

    /// An ORDER BY of another column than the argument is refused, 42P10.
    #[tokio::test]
    async fn an_order_by_that_is_not_an_argument_is_refused() {
        let ctx = ctx();
        let e = cells(&ctx, "SELECT json_group_array(DISTINCT x ORDER BY y) FROM (VALUES (1, 2)) t(x, y)").await.unwrap_err();
        assert!(format!("{e:#}").contains("ORDER BY expressions must appear in argument list"), "{e:#}");
    }

    /// Under a GROUP BY, each group's FILTER keeps its own repeats out.
    #[tokio::test]
    async fn a_distinct_list_with_a_filter_under_a_group_by() -> anyhow::Result<()> {
        let ctx = ctx();
        let got = cells(&ctx, "SELECT g, json_group_array(DISTINCT x) FILTER (WHERE x > 1) FROM (VALUES (1, 2), (1, 2), (1, 3), (2, 5), (2, 5), (2, 1)) t(g, x) GROUP BY g ORDER BY g").await?;
        assert_eq!(got, vec!["1", "[2,3]", "2", "[5]"]);
        Ok(())
    }

    /// Over 20,000 rows in 4 partitions, partial states merge to the answer the distinct values give.
    #[tokio::test]
    async fn partial_states_merge_to_the_distinct_answer() -> anyhow::Result<()> {
        let config = SessionConfig::new().with_target_partitions(4);
        let ctx = crate::engine::session(config, Arc::new(RuntimeEnv::default()));
        let source = "(SELECT value % 4 AS g, value % 10 + 1 AS x FROM range(20000)) t";
        let got = cells(&ctx, &format!("SELECT g, product(DISTINCT x) FROM {source} GROUP BY g ORDER BY g")).await?;
        let want = cells(&ctx, "SELECT g, product(x) FROM (SELECT DISTINCT value % 4 AS g, value % 10 + 1 AS x FROM range(20000)) u GROUP BY g ORDER BY g").await?;
        assert_eq!(got, want);
        assert_eq!(got.len(), 8);
        Ok(())
    }

    /// `count(DISTINCT x, y)` counts the distinct pairs in which neither is NULL.
    #[tokio::test]
    async fn count_of_two_arguments_counts_the_distinct_pairs() -> anyhow::Result<()> {
        let ctx = ctx();
        let got = cells(&ctx, "SELECT count(DISTINCT x, y) FROM (VALUES (1, 'a'), (1, 'a'), (1, NULL), (2, 'b')) t(x, y)").await?;
        assert_eq!(got, vec!["2"]);
        Ok(())
    }

    /// A window call with DISTINCT whose aggregate doesn't heed it is refused.
    #[tokio::test]
    async fn a_window_call_that_would_not_heed_distinct_is_refused() {
        let e = cells(&ctx(), "SELECT product(DISTINCT x) OVER () FROM (VALUES (1), (2)) t(x)").await.unwrap_err();
        assert!(format!("{e:#}").contains("DISTINCT is not implemented for window functions"), "{e:#}");
    }

    /// `product(DISTINCT x)` beside `sum(x)` in one query: each column its own answer.
    #[tokio::test]
    async fn product_of_distinct_beside_a_sum() -> anyhow::Result<()> {
        let ctx = ctx();
        let got = cells(&ctx, "SELECT product(DISTINCT x::int), sum(x) FROM (VALUES (1), (2), (2), (7)) t(x)").await?;
        let product = cells(&ctx, "SELECT product(x::int) FROM (VALUES (1), (2), (7)) t(x)").await?;
        assert_eq!(got, vec![product[0].clone(), "12".to_string()]);
        Ok(())
    }

    /// The column of a DISTINCT list is named as it is without the rule.
    #[tokio::test]
    async fn a_distinct_lists_column_keeps_its_name() -> anyhow::Result<()> {
        let ctx = ctx();
        let batches = crate::engine::sql(&ctx, "SELECT json_group_array(DISTINCT x) FROM (VALUES (1)) t(x)").await?.collect().await?;
        assert_eq!(batches[0].schema().field(0).name(), "json_group_array(DISTINCT t.x)");
        Ok(())
    }

    /// Each function with DISTINCT over no rows (WHERE false, and a FILTER that keeps none) answers, without an error.
    #[tokio::test]
    async fn no_rows_answer_with_distinct() {
        let ctx = ctx();
        for call in [
            "product(x)",
            "json_group_array(x)",
            "histogram(x)",
            "collect_list(x)",
            "entropy(x)",
            "sem(x)",
            "mad(x)",
            "try_sum(x)",
            "json_group_object(x, y)",
            "covar_pop(x, y)",
            "corr(x, y)",
            "regr_slope(x, y)",
            "stddev(x)",
        ] {
            let distinct = call.replacen('(', "(DISTINCT ", 1);
            for sql in [
                format!("SELECT {distinct} FROM (VALUES (1.0E0, 2.0E0)) t(x, y) WHERE false"),
                format!("SELECT {distinct} FILTER (WHERE x > 100) FROM (VALUES (1.0E0, 2.0E0)) t(x, y)"),
            ] {
                cells(&ctx, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
        }
    }

    /// `json_group_object(DISTINCT x, x)`: the same pair once per key, as the plain call over the keys once.
    #[tokio::test]
    async fn json_group_object_with_the_same_key_and_value() -> anyhow::Result<()> {
        let ctx = ctx();
        let got = cells(&ctx, "SELECT json_group_object(DISTINCT x, x) FROM (VALUES (2), (1), (2)) t(x)").await?;
        let want = cells(&ctx, "SELECT json_group_object(x, x) FROM (VALUES (1), (2)) t(x)").await?;
        assert_eq!(got, want);
        Ok(())
    }

    /// `approx_percentile_cont` over 1..8, each twice, with and without DISTINCT, and with WITHIN GROUP (ORDER BY x DESC).
    #[tokio::test]
    async fn approx_percentile_with_distinct_over_each_value_twice() -> anyhow::Result<()> {
        let ctx = ctx();
        let twice = "(SELECT value + 1 AS x FROM range(8) UNION ALL SELECT value + 1 FROM range(8)) t";
        let once = "(SELECT value + 1 AS x FROM range(8)) t";
        for (distinct, plain) in [
            ("approx_percentile_cont(DISTINCT x, 0.25)", "approx_percentile_cont(x, 0.25)"),
            ("approx_percentile_cont(DISTINCT 0.25) WITHIN GROUP (ORDER BY x DESC)", "approx_percentile_cont(0.25) WITHIN GROUP (ORDER BY x DESC)"),
        ] {
            let got = cells(&ctx, &format!("SELECT {distinct} FROM {twice}")).await?;
            let want = cells(&ctx, &format!("SELECT {plain} FROM {once}")).await?;
            assert_eq!(got, want, "{distinct}");
        }
        Ok(())
    }

    /// The rule changes nothing the second time it sees a plan.
    #[tokio::test]
    async fn the_rule_changes_nothing_the_second_time() -> anyhow::Result<()> {
        let ctx = ctx();
        let plan = ctx.sql("SELECT product(DISTINCT x) AS l, json_group_array(DISTINCT x) AS j FROM (VALUES (2.0), (1.0), (2.0)) v(x)").await?.logical_plan().clone();
        let config = ConfigOptions::default();
        let once = Looks::analyze_told(&Distincts, plan, &config)?;
        assert!(once.transformed);
        let twice = Distincts.analyze_told(once.data, &config)?;
        assert!(!twice.transformed);
        Ok(())
    }

    /// `array_agg(DISTINCT x)` of `1 month`, `30 days` and `1 day` has two items, as in both databases: `1 month` and `30 days` are
    /// one value, answered by the first seen (`1 month`), and the items go least to greatest (`1 day`, then `1 month`).
    #[tokio::test]
    async fn distinct_intervals_that_are_one_by_key_are_one_item() -> anyhow::Result<()> {
        let rows = "FROM (VALUES (INTERVAL '1 month'), (INTERVAL '30 days'), (INTERVAL '1 day')) t(x)";
        assert_eq!(cells(&ctx(), &format!("SELECT array_length(array_agg(DISTINCT x)) {rows}")).await?, vec!["2"]);
        assert_eq!(cells(&ctx(), &format!("SELECT CASE WHEN array_agg(DISTINCT x)[2] = INTERVAL '1 month' THEN 1 ELSE 0 END {rows}")).await?, vec!["1"]);
        Ok(())
    }

    /// `count(DISTINCT x) OVER ()` counts the one-spelled values as `count(DISTINCT x)` does: 2 (neither database takes DISTINCT
    /// in a window, so this is the plain count's answer on every row).
    #[tokio::test]
    async fn a_window_distinct_count_counts_values_by_their_key() -> anyhow::Result<()> {
        let rows = "FROM (VALUES (INTERVAL '1 month'), (INTERVAL '30 days'), (INTERVAL '1 day')) t(x)";
        assert_eq!(cells(&ctx(), &format!("SELECT count(DISTINCT x) {rows}")).await?, vec!["2"]);
        assert_eq!(cells(&ctx(), &format!("SELECT count(DISTINCT x) OVER () {rows}")).await?, vec!["2", "2", "2"]);
        assert_eq!(cells(&ctx(), "SELECT array_length(array_agg(DISTINCT x) OVER ()) FROM (VALUES (1), (1), (2)) t(x)").await?, vec!["2", "2", "2"]);
        Ok(())
    }
}
