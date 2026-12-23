//! Each `nextval` a row writes takes a number of its own, row by row, and an ORDER BY's rows take theirs in its order, as in
//! Postgres: `SELECT nextval('s'), nextval('s')` is 1 and 2, the next row's are 3 and 4, and `INSERT INTO t (name) SELECT name
//! FROM u ORDER BY name` numbers an identity column by name. DataFusion runs asynchronous calls in an operator of their own,
//! each once for a batch of rows, and puts the answers back by finding the first call equal to it: two calls of the same words
//! were both given the first one's numbers, so two keys of a row were one (12-22 hunt, writes 11).
//!
//! - **A step's calls of one sequence are one call** that takes as many numbers for each row as the row's words ask for
//!   (`Numbers`, a list), and each of them reads its own. How many is counted as the row is worked out: a CASE's branch, and a
//!   COALESCE's next value, take theirs only in the rows that come to them (`COALESCE(id, nextval('s'))` leaves no gaps), and a
//!   `currval('s')` after a `nextval('s')` of its row is that number, not the last one of the batch. A step's list is told from
//!   another's by the step's place in the plan: DataFusion merges projections, and `n + nextval('s')` over a subquery's
//!   `nextval('s') AS n` are two numbers.
//! - **VALUES are numbered row after row** (`rows_in_turn`): DataFusion plans a VALUES with an asynchronous call in it as
//!   one-row projections run at once. How many each row takes is counted once, in a list that the rows after it add up (`before`):
//!   counted again for each, a thousand rows' counts took their cube.
//! - **A sort goes below the numbers** (`sorted_first`): DataFusion sorts what a projection worked out, so the numbers were
//!   taken in the order the rows came in, and for the rows a LIMIT then dropped too. A sort by the numbers themselves stays.
//!   `numbers_in_order.rs` keeps the rows in that order till they're numbered.

use crate::optimize::{any_step, expr_up, exprs_mapped, plans_told, wants, Looks};
use datafusion::arrow::array::{Array, AsArray, Int64Array, ListArray, UInt64Array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{internal_err, Column, DFSchema, Result, TableReference};
use datafusion::functions_nested::{extract::array_element_udf, make_array::make_array};
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{cast, lit, when, Case, ColumnarValue, Expr, LogicalPlan, LogicalPlanBuilder, Projection, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Sort, Values, Volatility};
use datafusion::optimizer::AnalyzerRule;
use std::sync::{Arc, LazyLock};

/// The name of `Numbers` in a plan, which no session has: a query can't call it.
pub(crate) const NUMBERS: &str = "nextvals";

/// `nextval(name)` as often as a row asks for: `nextvals(name, how many)`, a list of its numbers in the order it takes them.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Numbers {
    nextval: Arc<ScalarUDF>,
    step: usize, // (the module's doc)
    signature: Signature,
}

impl Numbers {
    /// The call of `many` numbers of the sequence `name` in the plan's step `step`.
    fn call(nextval: Arc<ScalarUDF>, step: usize, name: Expr, many: Expr) -> Expr {
        AsyncScalarUDF::new(Arc::new(Numbers { nextval, step, signature: Signature::any(2, Volatility::Volatile) })).into_scalar_udf().call(vec![name, many])
    }
}

impl ScalarUDFImpl for Numbers {
    fn name(&self) -> &str {
        NUMBERS
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::new_list(DataType::Int64, true))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("{NUMBERS} is asynchronous")
    }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Numbers {
    async fn invoke_async_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (Some(nextval), [name, many]) = (self.nextval.as_async(), args.args.as_slice()) else { return internal_err!("{NUMBERS} is nextval's, of a name and how many") };
        let many = many.to_array(args.number_rows)?;
        let many: Vec<usize> = many.as_primitive::<Int64Type>().iter().map(|n| n.unwrap_or(0).max(0) as usize).collect();
        let name = match name {
            ColumnarValue::Array(names) => {
                let each = UInt64Array::from_iter_values(many.iter().enumerate().flat_map(|(row, n)| std::iter::repeat_n(row as u64, *n)));
                ColumnarValue::Array(datafusion::arrow::compute::take(names, &each, None)?)
            }
            one => one.clone(),
        };
        let all = many.iter().sum();
        (args.args, args.number_rows) = (vec![name], all);
        args.arg_fields.truncate(1);
        args.return_field = Arc::new(Field::new(self.nextval.name(), DataType::Int64, true));
        let numbers = nextval.invoke_async_with_args(args).await?.into_array(all)?;
        let item = Arc::new(Field::new_list_field(DataType::Int64, true));
        Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(item, OffsetBuffer::from_lengths(many), numbers, None)?)))
    }
}

/// How many numbers a row has taken: `sure` of them whatever the row, and what each of `maybe` says of it.
#[derive(Clone, Default)]
struct Count {
    sure: i64,
    maybe: Vec<Expr>,
}

impl Count {
    fn expr(&self) -> Expr {
        self.maybe.iter().cloned().fold(lit(self.sure), |all, m| all + m)
    }

    fn add(&mut self, more: Count) {
        self.sure += more.sure;
        self.maybe.extend(more.maybe);
    }
}

/// The first `rows` of `counts`, a list of how many numbers each row takes, added up.
fn before(counts: Expr, rows: usize) -> Expr {
    static BEFORE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
        Arc::new(pondra_base::columnar::function("nextvals_before", Signature::any(2, Volatility::Immutable), |_| DataType::Int64, |args, _| {
            let (counts, rows) = (args[0].as_list::<i32>(), args[1].as_primitive::<Int64Type>());
            Ok(Arc::new(Int64Array::from_iter_values((0..counts.len()).map(|at| {
                let row = counts.value(at);
                row.as_primitive::<Int64Type>().iter().take(rows.value(at) as usize).map(|n| n.unwrap_or(0).max(0)).sum::<i64>()
            }))))
        }))
    });
    BEFORE.call(vec![counts, lit(rows as i64)])
}

/// The numbers a row has taken of one sequence, as `nextval` names it.
#[derive(Clone)]
struct Of {
    name: Expr,
    nextval: Arc<ScalarUDF>,
    count: Count,
}

/// What a row has taken by some place in its words, sequence by sequence.
#[derive(Clone, Default)]
struct Taken(Vec<Of>);

impl Taken {
    /// `more` numbers of the sequence `name`, and how many the row then has.
    fn take(&mut self, name: &Expr, nextval: &Arc<ScalarUDF>, more: Count) -> &Count {
        let at = self.0.iter().position(|o| o.name == *name).unwrap_or_else(|| {
            self.0.push(Of { name: name.clone(), nextval: nextval.clone(), count: Count::default() });
            self.0.len() - 1
        });
        self.0[at].count.add(more);
        &self.0[at].count
    }

    fn of(&self, name: &Expr) -> Option<&Of> {
        self.0.iter().find(|o| o.name == *name)
    }

    /// What `run` takes on from here, by itself: this stays as it was.
    fn apart<T>(&self, run: impl FnOnce(&mut Taken) -> Result<T>) -> Result<(T, Vec<Of>)> {
        let mut now = self.clone();
        let out = run(&mut now)?;
        let more = now.0.into_iter().filter_map(|mut o| {
            if let Some(was) = self.of(&o.name) {
                o.count.sure -= was.count.sure;
                o.count.maybe.drain(..was.count.maybe.len()); // (it only grows)
            }
            (o.count.sure > 0 || !o.count.maybe.is_empty()).then_some(o)
        });
        Ok((out, more.collect()))
    }
}

/// `e`'s argument, if it is a call of `name`, a sequence's function.
fn call<'a>(e: &'a Expr, name: &str) -> Option<(&'a ScalarFunction, &'a Expr)> {
    match e {
        Expr::ScalarFunction(f) if f.func.name() == name && f.func.as_async().is_some() => f.args.first().map(|a| (f, a)),
        _ => None,
    }
}

/// Whether a call in `e` takes a number.
fn takes(e: &Expr) -> bool {
    e.exists(|e| Ok(call(e, "nextval").is_some() || call(e, NUMBERS).is_some())).unwrap_or(false)
}

/// Whether the rows of `plan`, which a sort is about to order, are numbered in that order (`sorted_first`).
pub(crate) fn numbered_after(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Projection(p) if p.expr.iter().any(takes))
}

/// `e` with each `nextval` and `currval` the number of its row that it stands for, of what a row takes in all (`all`, and
/// the plan's step; None: only count, `e` as it was).
fn numbered(e: Expr, taken: &mut Taken, all: Option<(&Taken, usize)>) -> Result<Expr> {
    if !takes(&e) && taken.0.is_empty() {
        return Ok(e);
    }
    match e {
        Expr::Case(c) => return branches(c, taken, all),
        Expr::ScalarFunction(f) if matches!(f.func.name(), "coalesce" | "nvl" | "ifnull") => return first_there(f, taken, all),
        _ => {}
    }
    let e = e.map_children(|c| numbered(c, taken, all).map(Transformed::yes)).data()?;
    let (name, at) = if let Some((f, name)) = call(&e, "nextval") {
        (name, taken.take(name, &f.func, Count { sure: 1, maybe: vec![] }))
    } else if let Some((_, name)) = call(&e, "currval") {
        match taken.of(name) {
            Some(o) if o.count.sure > 0 => (name, &o.count),
            _ => return Ok(e), // (the session's own, from before this row)
        }
    } else {
        return Ok(e);
    };
    let Some((all, step)) = all else { return Ok(e) };
    let Some(o) = all.of(name) else { return Ok(e) };
    if o.count.sure == 1 && o.count.maybe.is_empty() && step == 0 {
        return Ok(o.nextval.call(vec![name.clone()])); // (the usual: one call, as it was written)
    }
    let numbers = Numbers::call(o.nextval.clone(), step, name.clone(), o.count.expr());
    Ok(array_element_udf().call(vec![numbers, at.expr()]))
}

/// A CASE: a row takes the numbers of the branch it comes to.
fn branches(c: Case, taken: &mut Taken, all: Option<(&Taken, usize)>) -> Result<Expr> {
    let same = !c.expr.iter().chain(c.when_then_expr.iter().map(|(w, _)| w)).any(|e| e.is_volatile()); // (asked again for the count, it says the same)
    let asked = |e: Box<Expr>, taken: &mut Taken| numbered(*e, taken, all).map(Box::new);
    let expr = c.expr.clone().map(|e| asked(e, taken)).transpose()?;
    let mut whens = vec![];
    for (w, _) in &c.when_then_expr {
        whens.push(asked(w.clone(), taken)?);
    }
    let mut thens = vec![];
    for t in c.when_then_expr.iter().map(|(_, t)| Some(t)).chain([c.else_expr.as_ref()]) {
        thens.push(match t {
            Some(t) => taken.apart(|mine| asked(t.clone(), mine)).map(|(t, more)| (Some(t), more))?,
            None => (None, vec![]),
        });
    }
    let mut sequences: Vec<Of> = vec![];
    for o in thens.iter().flat_map(|(_, more)| more) {
        if !sequences.iter().any(|s| s.name == o.name) {
            sequences.push(o.clone());
        }
    }
    for o in sequences {
        let each: Vec<Count> = thens.iter().map(|(_, more)| more.iter().find(|m| m.name == o.name).map(|m| m.count.clone()).unwrap_or_default()).collect();
        let most = each.iter().map(|n| n.sure).max().unwrap_or(0);
        let one = each.iter().all(|n| n.sure == most && n.maybe.is_empty());
        let count = match one || !same {
            true => Count { sure: most, maybe: vec![] },
            false => {
                let (last, each) = each.split_last().expect("an ELSE, written or not");
                let when_then_expr = c.when_then_expr.iter().zip(each).map(|((w, _), n)| (w.clone(), Box::new(n.expr()))).collect();
                Count { sure: 0, maybe: vec![Expr::Case(Case { expr: c.expr.clone(), when_then_expr, else_expr: Some(Box::new(last.expr())) })] }
            }
        };
        taken.take(&o.name, &o.nextval, count);
    }
    let mut thens = thens.into_iter().map(|(t, _)| t);
    let when_then_expr = whens.into_iter().zip(thens.by_ref().flatten()).collect();
    Ok(Expr::Case(Case { expr, when_then_expr, else_expr: thens.next().flatten() }))
}

/// Whether `e` is a constant that is NULL, or one that isn't; None for what a row says.
fn constant(e: &Expr) -> Option<bool> {
    match e {
        Expr::Literal(v, _) => Some(v.is_null()),
        Expr::Cast(c) => constant(&c.expr),
        _ => None,
    }
}

/// A COALESCE: a row takes the numbers of its values up to the first that isn't NULL. (A constant's row says nothing: `COALESCE(NULL,
/// nextval('s'))`, as a client sends a key it has no value for, is the number.)
fn first_there(mut f: ScalarFunction, taken: &mut Taken, all: Option<(&Taken, usize)>) -> Result<Expr> {
    if f.args.iter().any(|a| constant(a) == Some(true)) && f.args.iter().any(|a| constant(a) != Some(true)) {
        f.args.retain(|a| constant(a) != Some(true));
    }
    if let Some(there) = f.args.iter().position(|a| constant(a) == Some(false)) {
        f.args.truncate(there + 1);
    }
    if f.args.len() == 1 {
        return numbered(f.args.remove(0), taken, all);
    }
    let (mut args, mut none): (Vec<Expr>, Vec<Expr>) = (vec![], vec![]);
    for a in f.args {
        let same = !a.is_volatile();
        let before = none.clone();
        if same {
            none.push(a.clone().is_null());
        }
        let (a, more) = taken.apart(|mine| numbered(a, mine, all))?;
        args.push(a);
        for o in more {
            let count = match conjunction(before.clone()) {
                Some(none) => Count { sure: 0, maybe: vec![when(none, o.count.expr()).otherwise(lit(0i64))?] },
                None => o.count,
            };
            taken.take(&o.name, &o.nextval, count);
        }
    }
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(f.func, args)))
}

/// What a row of these expressions takes in all.
fn counted<'a>(exprs: impl IntoIterator<Item = &'a Expr>) -> Result<Taken> {
    let mut all = Taken::default();
    for e in exprs {
        numbered(e.clone(), &mut all, None)?;
    }
    Ok(all)
}

/// A step with its expressions' numbers taken in the order they're written.
fn in_turn(plan: LogicalPlan, step: usize) -> Result<LogicalPlan> {
    if let LogicalPlan::Values(v) = plan {
        return rows_in_turn(v, step);
    }
    let names = NamePreserver::new(&plan);
    let (all, mut taken) = (counted(&plan.expressions())?, Taken::default());
    exprs_mapped(plan, &mut |e| {
        let name = names.save(&e);
        Ok(Transformed::yes(name.restore(numbered(e, &mut taken, Some((&all, step)))?)))
    })
    .data()
}

/// The rows of a VALUES, their numbers taken row after row: each column that calls `nextval` is one row's list of its
/// values, all worked out in one step (`__calls_…`), of which each row of the others reads its own (`__row`). Where rows differ in
/// how many they take, a step below that one counts each (`__counts_…`).
fn rows_in_turn(mut v: Values, step: usize) -> Result<LogicalPlan> {
    let rows = v.values.len();
    let each = v.values.iter().map(|row| counted(row)).collect::<Result<Vec<Taken>>>()?;
    let mut all = Taken::default(); // (what every row takes in all, sequence by sequence)
    let (mut counts, mut listed): (Vec<Expr>, Vec<(Expr, Expr)>) = (vec![], vec![]); // (each such sequence, and its list's column)
    for o in each.iter().flat_map(|t| &t.0) {
        if all.of(&o.name).is_some() {
            continue;
        }
        let of = |t: &Taken| t.of(&o.name).map(|o| o.count.clone()).unwrap_or_default();
        let mut count = Count { sure: each.iter().map(|t| of(t).sure).sum(), maybe: vec![] };
        if rows > 1 && each.iter().any(|t| !of(t).maybe.is_empty()) {
            let name = format!("__counts_{}", all.0.len());
            counts.push(make_array(each.iter().map(|t| Count { sure: 0, maybe: of(t).maybe }.expr()).collect()).alias(&name));
            let column = Expr::Column(Column::from_name(name));
            count.maybe.push(before(column.clone(), rows));
            listed.push((o.name.clone(), column));
        } else if rows == 1 {
            count = of(&each[0]);
        }
        all.0.push(Of { count, ..o.clone() });
    }
    let calls: Vec<bool> = (0..v.schema.fields().len()).map(|c| v.values.iter().any(|row| row[c].exists(|e| Ok(call(e, "nextval").is_some() || call(e, "currval").is_some())).unwrap_or(true))).collect();
    let mut taken = Taken::default();
    for (at, row) in v.values.iter_mut().enumerate() {
        for e in row.iter_mut() {
            *e = numbered(std::mem::take(e), &mut taken, Some((&all, step)))?;
        }
        // (what the rows so far have taken: the counts' sum, and the numbers every row takes)
        for o in &mut taken.0 {
            if let Some((_, counts)) = listed.iter().find(|(name, _)| *name == o.name) {
                o.count.maybe = vec![before(counts.clone(), at + 1)];
            }
        }
    }
    if rows == 1 {
        return Ok(LogicalPlan::Values(v));
    }
    let fields = v.schema.fields().clone();
    let named = |c: usize| format!("__calls_{c}");
    let lists = (0..fields.len()).filter(|c| calls[*c]).map(|c| make_array(v.values.iter().map(|row| cast(row[c].clone(), fields[c].data_type().clone())).collect()).alias(named(c)));
    let mut one = LogicalPlanBuilder::empty(true);
    if !counts.is_empty() {
        one = one.project(counts)?;
    }
    let lists = one.project(lists.collect::<Vec<_>>())?.build()?;
    let kept = fields.iter().zip(&calls).filter(|(_, called)| !**called).map(|(f, _)| f.clone()).chain([Arc::new(Field::new("__row", DataType::Int64, false))]).collect();
    let schema = Arc::new(DFSchema::from_unqualified_fields(kept, v.schema.metadata().clone())?);
    let rows = v.values.into_iter().zip(1i64..).map(|(row, n)| row.into_iter().zip(&calls).filter(|(_, called)| !**called).map(|(e, _)| e).chain([lit(n)]).collect()).collect();
    let column = |name: &str| Expr::Column(Column::from_name(name));
    let columns = fields.iter().enumerate().map(|(c, f)| match calls[c] {
        true => array_element_udf().call(vec![column(&named(c)), column("__row")]).alias(f.name()),
        false => column(f.name()),
    });
    LogicalPlanBuilder::from(LogicalPlan::Values(Values { schema, values: rows })).cross_join(lists)?.project(columns)?.build()
}

/// A sort over a projection that takes numbers, as the projection's other columns sorted and its numbers taken over them;
/// None where the sort reads the numbers, or one of them is worked out with a subquery of the row.
fn sorted_first(s: &Sort) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Projection(p) = s.input.as_ref() else { return Ok(None) };
    let later: Vec<bool> = p.expr.iter().map(takes).collect();
    let numbers = p.schema.columns().into_iter().zip(&later).filter(|(_, later)| **later).map(|(c, _)| c).collect::<Vec<_>>();
    let reads = |e: &Expr| e.column_refs().into_iter().any(|c| numbers.contains(c));
    let outer = |e: &Expr| e.exists(|e| Ok(matches!(e, Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) | Expr::SetComparison(_)))).unwrap_or(true);
    if numbers.is_empty() || s.expr.iter().any(|k| reads(&k.expr)) || p.expr.iter().zip(&later).any(|(e, later)| *later && outer(e)) {
        return Ok(None);
    }
    let mut read: Vec<Column> = vec![]; // (what the numbers' own expressions read, under a name of its own)
    let mut above = vec![];
    for ((e, later), column) in p.expr.iter().zip(&later).zip(p.schema.columns()) {
        above.push(match later {
            false => Expr::Column(column),
            true => {
                let e = expr_up(e.clone().unalias(), &mut |e| match e {
                    Expr::Column(c) => {
                        let at = read.iter().position(|r| *r == c).unwrap_or_else(|| {
                            read.push(c);
                            read.len() - 1
                        });
                        Ok(Transformed::yes(Expr::Column(Column::from_name(format!("__read_{at}")))))
                    }
                    e => Ok(Transformed::no(e)),
                });
                e.data()?.alias_qualified(column.relation, column.name)
            }
        });
    }
    let below = p.expr.iter().zip(&later).filter(|(_, later)| !**later).map(|(e, _)| e.clone());
    let below = below.chain(read.into_iter().enumerate().map(|(at, c)| Expr::Column(c).alias_qualified(None::<TableReference>, format!("__read_{at}"))));
    let below = Projection::try_new(below.collect(), p.input.clone())?;
    let sorted = Sort { expr: s.expr.clone(), input: Arc::new(LogicalPlan::Projection(below)), fetch: s.fetch };
    Ok(Some(LogicalPlan::Projection(Projection::try_new(above, Arc::new(LogicalPlan::Sort(sorted)))?)))
}

/// A row's numbers are taken in turn, and rows in their order (the module's doc).
#[derive(Debug)]
pub struct NumbersInTurn;

impl Looks for NumbersInTurn {
    fn looks_in(&self, e: &Expr, _: &ConfigOptions) -> bool {
        call(e, "nextval").is_some()
    }
}

impl AnalyzerRule for NumbersInTurn {
    fn name(&self) -> &str {
        "pondra_numbers_in_turn"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // (a plan with no such call is handed back as it came, never rebuilt)
        if !any_step(&plan, &mut |p| wants(self, p, config)) {
            return Ok(plan);
        }
        let mut step = 0;
        plans_told(plan, &mut |plan| {
            if let LogicalPlan::Sort(s) = &plan {
                if let Some(plan) = sorted_first(s)? {
                    return Ok(Transformed::yes(plan));
                }
            }
            if !wants(self, &plan, config) {
                return Ok(Transformed::no(plan));
            }
            step += 1;
            in_turn(plan, step - 1).map(Transformed::yes)
        })
        .data()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::optimize::any_expr;
    use datafusion::common::ScalarValue;
    use datafusion::prelude::SessionContext;

    /// Rows that may each take a number or none, a thousand in one statement: each says what the ones before it took in a
    /// few words, not in all of theirs.
    #[tokio::test]
    async fn a_long_values_list_grows_by_a_few_words_a_row() {
        let ctx = SessionContext::new();
        let nextval = datafusion::logical_expr::create_udf("nextval", vec![DataType::Utf8], DataType::Int64, datafusion::logical_expr::Volatility::Volatile, Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))));
        ctx.register_udf(nextval);
        let mut words = vec![];
        for rows in [100, 1_000] {
            let row = |n: usize| format!("({n}, CASE WHEN random() < 0.5 THEN nextval('s') ELSE 0 END)");
            let sql = format!("SELECT * FROM (VALUES {}) v", (0..rows).map(row).collect::<Vec<_>>().join(", "));
            let plan = NumbersInTurn.analyze(ctx.state().create_logical_plan(&sql).await.unwrap(), &ConfigOptions::default()).unwrap();
            let mut count = 0;
            any_step(&plan, &mut |p| any_expr(p, &mut |_| {
                count += 1;
                false
            }));
            words.push(count);
        }
        assert!(words[1] < 11 * words[0] && words[1] < 100_000, "{words:?}");
    }
}
