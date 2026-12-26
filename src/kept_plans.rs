//! A statement's optimised plan, kept by its form: its text with the values apart (`$1`), as a driver prepares it, or as they are
//! taken out of a text that says them (`text_form`). An application sends the same few statements over and over, and planning
//! each anew was up to a third of its time.
//!
//! What is kept is the logical plan the optimizer made, with a typed placeholder where each value stands and no table's rows,
//! files or grants in it (`Hollow`). A later statement of the form is given that plan with its own values and its own tables put
//! in (`Kept::filled`), and is planned to run as any other: which files and rows it reads is worked out anew each time.
//!
//! A plan is taken only where what it was made from still stands: each table it names is told as it was then (`Table::reads`:
//! columns, key, constraints, the plan a keyed table is read by), each function is the one it calls, no value is NULL, and where
//! it has a join its tables are about as big. Else the statement is planned as any other.
//!
//! And a plan is kept only where it is, but for its values, the plan its statement's own values gave (`kept`): one where a value
//! decides more than what is compared (`$1 = 'x' OR …`) would run a wider plan, so such a form is planned each time. What that
//! can't tell is what another value would have decided. So each value stands beside a column, in a comparison that takes it by its
//! type alone, not by what it says (`typed`): no text beside bytes or a DECIMAL, which are read by their digits and escapes. Any
//! other value (a LIMIT's, a select list's) is the plan's own: it is kept for statements that send the same one (`Kept::fixed`).
use crate::engine::Params;
use crate::ledger::{ByteLru, Charged};
use crate::optimize::{any_expr, any_in, any_step, every_expr, expr_down, expr_up, exprs_mapped, inputs_mapped, named_exprs, subqueries_mapped};
use crate::store::Lake;
use anyhow::Result;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{Constraints, DFSchema, TableReference};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::execution::SessionState;
use datafusion::logical_expr::expr::{Cast, Placeholder};
use datafusion::logical_expr::utils::{conjunction, split_binary, split_conjunction_owned};
use datafusion::logical_expr::{in_list, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, TableSource, Volatility};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use std::any::TypeId;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

mod text_form;

/// The plans a lake keeps for its statements' forms, and how often each form not kept was asked lately.
pub struct KeptPlans {
    kept: Mutex<ByteLru<Form, Vec<Arc<Kept>>>>,
    /// A form's runs since its last try, and how many it waits for: by its hash alone, as most texts never come again.
    asked: Mutex<lru::LruCache<u64, (u32, u32)>>,
    /// The statements given a kept plan so far.
    #[cfg(test)]
    taken: std::sync::atomic::AtomicU64,
}

/// The most the plans kept hold, a lake's, and how many forms have one.
const MOST: (usize, usize) = (32 << 20, 512);
/// The plans one form may have: a table read from its log, its files or both.
const OF_A_FORM: usize = 8;
/// The longest text and the most values a form may have (an `IN` list of thousands is planned each time), and so the values fixed.
const LONGEST: (usize, usize) = (16 << 10, 200);

impl crate::lake_state::LakeState for KeptPlans {
    const NAME: &'static str = "kept_plans";
    const ABOUT: &'static str = "the plans of statements sent again with other values";
    fn make() -> Self {
        KeptPlans { kept: Mutex::new(ByteLru::new(MOST.0).with_count(MOST.1)), asked: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(4096).unwrap())), #[cfg(test)] taken: Default::default() }
    }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn Charged>> { Some(self) }
}

impl KeptPlans {
    /// How many statements were given a kept plan.
    #[cfg(test)]
    pub(crate) fn taken(&self) -> u64 { self.taken.load(Relaxed) }
}

impl Charged for KeptPlans {
    fn held(&self) -> usize { self.kept.held() }
    fn give_back(&self, bytes: usize) -> usize { self.kept.give_back(bytes) }
    fn gives_back(&self) -> bool { true }
}

/// What a plan is kept by: the statement's text, its values' names and types, the time zone it is planned in, whether its tables
/// are read as anyone reads them (`txn::reads_as_anyone`, which a page over a foreign key asks: `linked`), and the table it changes.
#[derive(PartialEq, Eq, Hash, Clone)]
struct Form {
    text: String,
    types: Vec<(String, DataType)>,
    zone: Option<String>,
    anyone: bool,
    /// The table a MERGE's queries read as `query::TARGET_NAME`, whichever it is.
    target: Option<String>,
}

/// A plan kept.
struct Kept {
    /// The optimised plan: its tables `Hollow`, its values placeholders, `$:0` the first of `values`.
    plan: LogicalPlan,
    /// What each is worked out from: a part of the statement that reads its parameters and no column.
    values: Vec<Expr>,
    /// The parameters whose values are written in it, as another might plan otherwise: it is taken for these values alone.
    fixed: Vec<(String, ScalarValue)>,
    tables: Vec<Table>,
    /// Do its tables' sizes say how it is joined?
    joined: bool,
    functions: Functions,
    /// The columns the statement names, for its history (`history::named_columns`).
    columns: crate::history::Columns,
    /// How often it was taken by another statement, halved as its form's plans make room for one more.
    used: AtomicU32,
}

/// `e`, which reads no column, worked out for `params`: each of the type its placeholder says; None where it isn't whole in it.
fn worked(e: &Expr, params: &Params, state: &SessionState) -> Option<ScalarValue> {
    let value = |p: &Placeholder| as_whole(given(p, params)?, p.field.as_ref()?.data_type());
    if let Expr::Placeholder(p) = e {
        return value(p);
    }
    let mut whole = true;
    let e = expr_up(e.clone(), &mut |e| {
        let Expr::Placeholder(p) = &e else { return Ok(Transformed::no(e)) };
        let v = value(p);
        whole &= v.is_some();
        Ok(v.map_or_else(|| Transformed::no(e), |v| Transformed::yes(Expr::Literal(v, None))))
    });
    constant(e.ok().filter(|_| whole)?.data, state).ok()
}

/// A constant's value; a sum too large for its type is refused, as where the plan works it out.
fn constant(e: Expr, state: &SessionState) -> Result<ScalarValue> {
    let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &RecordBatchOptions::new().with_row_count(Some(1)))?;
    let e = crate::checked::physical(state, e, &DFSchema::empty())?;
    match e.evaluate(&row)? {
        ColumnarValue::Scalar(v) => Ok(v),
        ColumnarValue::Array(a) => Ok(ScalarValue::try_from_array(&a, 0)?),
    }
}

fn given<'a>(p: &Placeholder, params: &'a Params) -> Option<&'a ScalarValue> { params.iter().find(|(name, _)| p.id.strip_prefix('$') == Some(name.as_str())).map(|(_, v)| v) }

/// `v` as a `t`, as a statement's own value becomes one (`casts::into`: the DOUBLE nearest to a decimal), where a `t` says it whole.
fn as_whole(v: &ScalarValue, t: &DataType) -> Option<ScalarValue> {
    if v.data_type() == *t {
        return Some(v.clone());
    }
    let own = v.to_array().ok()?;
    let new = crate::casts::into(&own, t).ok()?;
    crate::casts::into(&new, own.data_type()).is_ok_and(|back| back == own).then(|| ScalarValue::try_from_array(&new, 0).ok())?
}

/// Does `e` read a parameter and otherwise only constants, so one value stands for it as a statement runs?
fn of_parameters(e: &Expr) -> bool {
    let other = |e: &Expr| !matches!(e, Expr::Placeholder(_) | Expr::Literal(..) | Expr::Cast(_) | Expr::TryCast(_) | Expr::BinaryExpr(_) | Expr::Negative(_) | Expr::Not(_) | Expr::Case(_) | Expr::ScalarFunction(_));
    parametered(e) && !any_in(e, &mut |e| other(e))
}

/// A table that a kept plan names, as its statement read it.
struct Table {
    name: TableReference,
    schema: SchemaRef,
    constraints: Option<Constraints>,
    key: Option<Vec<usize>>,
    links: Vec<crate::linked::Link>,
    /// The plan it is read by (a keyed table's, a view's), its own tables `Hollow`; None where it is read as it is.
    plan: Option<LogicalPlan>,
    /// Each source of its rows, in the order its plan has them.
    kinds: Vec<(TypeId, bool)>,
    rows: Option<usize>,
}

/// A table's rows in a kept plan: the `.1`th source of its `.0`th table, which a statement's own stands in for.
struct Hollow(usize, usize, SchemaRef);

impl TableSource for Hollow {
    fn schema(&self) -> SchemaRef { self.2.clone() }
}

/// The functions a plan calls that its session gave it by name (another is a pass's own, or a table's plan's, which is asked
/// itself: `Table::reads`).
#[derive(Default)]
struct Functions {
    scalar: HashMap<String, Arc<datafusion::logical_expr::ScalarUDF>>,
    aggregate: HashMap<String, Arc<datafusion::logical_expr::AggregateUDF>>,
    window: HashMap<String, Arc<datafusion::logical_expr::WindowUDF>>,
}

/// A statement whose plan may be kept: what `asked` made of it.
struct Asked<'a> {
    home: Arc<KeptPlans>,
    form: Form,
    /// Its values: a driver's, or those its text says (`text_form`).
    params: Cow<'a, Params>,
}

/// The plan of `query`, optimised, with the state to run it in: that of a statement like it, with its own values and its tables as
/// they are now, or its own, from its parse (`tree`), which is kept then where it is due. `cap`: the rows it may have (`query::capped`).
pub(crate) async fn planned(lake: &Lake, ctx: &SessionContext, query: &str, tree: Option<&crate::context::Parsed>, params: &Params, cap: Option<u64>) -> Result<(SessionState, LogicalPlan)> {
    let form = cap.is_none().then(|| asked(lake, ctx, query, params)).flatten();
    if let Some((of, state, plan)) = kept_for(&form, ctx).await {
        crate::history::named(&of.columns);
        return Ok((state, plan));
    }
    let df = crate::engine::sql_from(ctx, query, tree, params).await?;
    optimised(ctx, form, df, tree, cap).await
}

/// The same for a query a statement is worked out by (the rows a change writes, those a lock is taken on): not its own words, so
/// the columns it names are none of the statement's history.
pub(crate) async fn worked_by(lake: &Lake, ctx: &SessionContext, query: &str) -> Result<(SessionState, LogicalPlan)> {
    let form = asked(lake, ctx, query, &[]);
    if let Some((_, state, plan)) = kept_for(&form, ctx).await {
        return Ok((state, plan));
    }
    let df = crate::engine::sql(ctx, query).await?;
    optimised(ctx, form, df, None, None).await
}

async fn kept_for(form: &Option<Asked<'_>>, ctx: &SessionContext) -> Option<(Arc<Kept>, SessionState, LogicalPlan)> { form.as_ref()?.plan(ctx).await }

/// `df` optimised as it was just planned, and kept for its form where that is due.
async fn optimised(ctx: &SessionContext, form: Option<Asked<'_>>, df: datafusion::dataframe::DataFrame, tree: Option<&crate::context::Parsed>, cap: Option<u64>) -> Result<(SessionState, LogicalPlan)> {
    crate::query::mark("parsed to logical plan");
    let (state, logical) = df.into_parts(); // (its columns noted as it was planned: `engine::sql_from`)
    let logical = crate::query::capped(logical, cap)?; // (one row more than it may have: it was cut, `answer::cut`)
    let logical = state.optimize(&logical).map_err(|e| crate::query::said(&state, e))?; // (as `create_physical_plan`, the plan it optimized kept: what its filters were about, `learned.rs`)
    if let Some(f) = &form {
        Box::pin(f.keep(ctx, tree, &logical)).await;
    }
    Ok((state, logical))
}

/// `query` with `params`, if its plan is one to keep: a door's query planned by no setting of its session's own but its time
/// zone, on its first try.
fn asked<'a>(lake: &Lake, ctx: &SessionContext, query: &str, params: &'a Params) -> Option<Asked<'a>> {
    let fits = query.len() <= LONGEST.0 && params.len() <= LONGEST.1 && params.iter().all(|(_, v)| !v.is_null());
    if !fits || crate::learned::on() || crate::set::any() || crate::query::retrying(ctx) || crate::explain::asked(query) {
        return None;
    }
    let (text, params) = match params.is_empty().then(|| text_form::apart(query)).flatten() {
        Some((text, values)) => (text, Cow::Owned(values)),
        None => (query.to_string(), Cow::Borrowed(params)),
    };
    let mut types: Vec<_> = params.iter().map(|(name, v)| (name.clone(), v.data_type())).collect();
    types.sort_unstable_by(|a, b| a.0.cmp(&b.0)); // (a request's come in any order)
    let form = Form { text, types, zone: crate::set::zone(), anyone: crate::txn::reads_as_anyone(), target: crate::query::TARGET.try_with(|t| t.0.clone()).ok() };
    Some(Asked { home: lake.state::<KeptPlans>().ok()?, form, params })
}

impl Asked<'_> {
    /// The statement's plan from the one kept for its form, which comes first, and the state to run it in; None where none is, or
    /// none fits.
    async fn plan(&self, ctx: &SessionContext) -> Option<(Arc<Kept>, SessionState, LogicalPlan)> {
        let kept = self.home.kept.lock().unwrap().get(&self.form).cloned()?;
        let state = crate::engine::statement_state(ctx);
        for k in kept.iter() {
            match k.filled(ctx, &state, &self.params).await {
                Ok(plan) => {
                    #[cfg(test)]
                    self.home.taken.fetch_add(1, Relaxed);
                    if k.used.fetch_add(1, Relaxed) == 0 {
                        self.home.asked.lock().unwrap().pop(&self.key()); // (its form's plans are worth making: the next is not waited for long)
                    }
                    return Some((k.clone(), state, plan));
                }
                Err(why) => traced(&self.form.text, "a kept plan isn't taken", why),
            }
        }
        None
    }

    /// Keeps a plan for the form, now that its statement was planned as any other (to `optimised`), where it was asked often
    /// enough: at its second run, and after each try once it ran twice as often again, till a plan of it is used.
    async fn keep(&self, ctx: &SessionContext, tree: Option<&crate::context::Parsed>, optimised: &LogicalPlan) {
        if !self.due() {
            return;
        }
        let tree = tree.filter(|_| matches!(self.params, Cow::Borrowed(_))); // (the parse is of the text as it was sent)
        match kept(ctx, &self.form.text, tree, &self.params, optimised).await {
            Ok(Ok(k)) => self.put(k),
            Ok(Err(why)) => traced(&self.form.text, "no plan kept", why),
            Err(e) => traced(&self.form.text, "no plan kept", &format!("{e:#}")),
        }
    }

    fn due(&self) -> bool {
        let mut asked = self.home.asked.lock().unwrap();
        let (runs, wait) = asked.get_or_insert_mut(self.key(), || (0, 2));
        *runs += 1;
        let due = runs >= wait;
        if due {
            (*runs, *wait) = (0, wait.saturating_mul(2).saturating_add(1)); // (and one: values sent in turns are not met at the same one again)
        }
        due
    }

    fn key(&self) -> u64 { std::hash::BuildHasherDefault::<std::hash::DefaultHasher>::default().hash_one(&self.form) }

    fn put(&self, k: Kept) {
        let mut plans = self.home.kept.lock().unwrap();
        let mut of_form = plans.pop(&self.form).unwrap_or_default();
        if of_form.len() == OF_A_FORM {
            let least = (0..OF_A_FORM).min_by_key(|&i| of_form[i].used.load(Relaxed)).expect("a form's plans"); // (the oldest of those)
            of_form.remove(least);
            of_form.iter().for_each(|k| k.used.store(k.used.load(Relaxed).div_ceil(2), Relaxed)); // (one taken once stays taken)
        }
        of_form.push(Arc::new(k));
        let bytes = self.form.text.len() + of_form.iter().map(|k| k.bytes()).sum::<usize>();
        let gone = plans.put(self.form.clone(), of_form, bytes);
        drop(plans);
        drop(gone); // (let go of after the lock is)
    }
}

fn traced(text: &str, what: &str, why: &str) {
    if crate::env::is_set("PONDRA_TRACE_QUERY") {
        eprintln!("{what}: {why}: {text}");
    }
}

/// The plan to keep for `text`, whose own values gave `optimised`; or why none is.
async fn kept(ctx: &SessionContext, text: &str, tree: Option<&crate::context::Parsed>, params: &Params, optimised: &LogicalPlan) -> Result<Result<Kept, &'static str>> {
    let (plan, state) = crate::engine::unbound(ctx, text, tree).await?;
    if any_step(&plan, &mut |p| !matches!(p, LogicalPlan::Projection(_) | LogicalPlan::Filter(_) | LogicalPlan::Window(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Sort(_) | LogicalPlan::Join(_) | LogicalPlan::Union(_) | LogicalPlan::TableScan(_) | LogicalPlan::EmptyRelation(_) | LogicalPlan::Subquery(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Limit(_) | LogicalPlan::Values(_) | LogicalPlan::Distinct(_))) {
        return Ok(Err("a step that is not kept"));
    }
    let Some(functions) = Functions::called(&plan, &state) else { return Ok(Err("a function whose answer moves")) };
    let columns = Arc::new(crate::history::columns_of(&plan));
    let Some((tables, sources)) = tables(ctx, &plan).await else { return Ok(Err("a table that is not the lake's own")) };
    let mut scans = 0;
    any_step(&plan, &mut |p| {
        scans += matches!(p, LogicalPlan::TableScan(_)) as usize;
        false
    });
    let (mut free, mut own) = typed(plan.clone(), params)?;
    over_groups(&plan, &mut own);
    let fixed: Vec<_> = params.iter().filter(|(name, _)| own.contains(name)).cloned().collect();
    if fixed.iter().map(|(_, v)| v.size()).sum::<usize>() > LONGEST.0 {
        return Ok(Err("a long value that is the plan's own"));
    }
    if !fixed.is_empty() {
        free = typed(crate::optimize::plans_down(plan, &mut |p| named_exprs(p, &mut |e| written(e, &fixed)))?.data, params)?.0;
    }
    if !fixed.is_empty() {
        traced(text, "a plan is kept for its own values", &fixed.iter().map(|(name, v)| format!("${name} = {v}")).collect::<Vec<_>>().join(", "));
    }
    let plan = state.optimize(&crate::linked::paged(ctx, free)?)?;
    let plan = crate::optimize::plans_down(plan, &mut |p| exprs_mapped(p, &mut listed))?.data;
    let Some((plan, values)) = Hollowed::of(plan, &sources)? else { return Ok(Err("rows of no table it names")) };
    let k = Kept { plan, values, fixed, tables, joined: scans > 1, functions, columns, used: AtomicU32::new(0) };
    // (with its own values and tables back in it, the plan they gave: else a value said more than the placeholder)
    let again = match k.filled(ctx, &state, params).await {
        Ok(plan) => plan,
        Err(why) => return Ok(Err(why)),
    };
    let (one, other) = (said(optimised), said(&again));
    if one != other {
        if crate::env::is_set("PONDRA_TRACE_QUERY") {
            let (a, b) = one.lines().zip(other.lines()).find(|(a, b)| a != b).unwrap_or(("fewer steps", "or more"));
            eprintln!("its values plan it otherwise: {a} <> {b}");
        }
        return Ok(Err("its values plan it otherwise"));
    }
    Ok(Ok(k))
}

fn parameter(id: String, t: DataType) -> Expr { Expr::Placeholder(Placeholder::new_with_field(id, Some(Arc::new(Field::new("", t, false))))) }

/// A parameter's name, as a request's values have it (`$1`: `1`).
fn named(p: &Placeholder) -> String { p.id.trim_start_matches('$').to_string() }

/// `e` with the value of each parameter among `fixed` in its place.
fn written(e: Expr, fixed: &Params) -> datafusion::common::Result<Transformed<Expr>> {
    expr_down(e, &mut |e| match &e {
        Expr::Placeholder(p) => Ok(given(p, fixed).map_or_else(|| Transformed::no(e.clone()), |v| Transformed::yes(Expr::Literal(v.clone(), None)))),
        _ => Ok(Transformed::no(e)),
    })
}

/// Adds to `own` the parameters over the groups of a subquery that reads the row outside it (`(SELECT count(*) … WHERE z.up = x.id
/// HAVING count(*) >= $1)`): it is made a join by what its condition says of no rows at all, which one value may tell otherwise
/// than another does (DataFusion's `decorrelate`: a count of none is 0). (A keyed table's own plan groups its rows too, none of
/// them picked by the row outside.)
fn over_groups(plan: &LogicalPlan, own: &mut BTreeSet<String>) {
    let picked = |p: &LogicalPlan| any_step(p, &mut |p| any_expr(p, &mut |e| matches!(e, Expr::OuterReferenceColumn(..))));
    let mut grouped = |p: &LogicalPlan| {
        if any_step(p, &mut |p| matches!(p, LogicalPlan::Aggregate(_)) && picked(p)) {
            any_expr(p, &mut |e| {
                if let Expr::Placeholder(p) = e {
                    own.insert(named(p));
                }
                false
            });
        }
        false
    };
    any_step(plan, &mut |p| matches!(p, LogicalPlan::Subquery(s) if !s.outer_ref_columns.is_empty() && any_step(&s.subquery, &mut grouped)));
}

/// `plan` with each parameter typed: as the column it is compared with, where both are numbers (as the optimizer turns a value to a
/// column's type, which it can't for one it doesn't know), else as its value. And the names of those that stand anywhere but beside
/// a column in a WHERE's or a join's comparison or as a column of the answer, or where another value of its type may be taken
/// otherwise (`taken_as`).
fn typed(plan: LogicalPlan, params: &Params) -> Result<(LogicalPlan, BTreeSet<String>)> {
    let mut left: BTreeMap<String, usize> = BTreeMap::new(); // (how often each stands where it isn't typed)
    every_expr(&plan, &mut |e| match e {
        Expr::Placeholder(p) => *left.entry(named(p)).or_default() += 1,
        _ => (),
    });
    let mut down = |p: LogicalPlan| {
        if !matches!(p, LogicalPlan::Filter(_) | LogicalPlan::Join(_)) || !any_expr(&p, &mut |e| matches!(e, Expr::Placeholder(_))) {
            return Ok(Transformed::no(p));
        }
        let mut schema = DFSchema::empty();
        p.inputs().iter().for_each(|i| schema.merge(i.schema()));
        let mut put = |v: &mut Expr, beside: &Expr, listed: bool| {
            if let Some(new) = operand(v, beside, &schema, listed, params) {
                any_in(v, &mut |e| {
                    if let Expr::Placeholder(p) = e {
                        left.entry(named(p)).and_modify(|n| *n -= 1);
                    }
                    false
                });
                *v = new;
            }
        };
        named_exprs(p, &mut |e| {
            expr_down(e, &mut |mut e| {
                match &mut e {
                    Expr::BinaryExpr(b) if compares(b.op) => {
                        put(&mut b.right, &b.left, false);
                        put(&mut b.left, &b.right, false);
                    }
                    Expr::Between(b) => [&mut b.low, &mut b.high].into_iter().for_each(|v| put(v, &b.expr, false)),
                    Expr::InList(l) => l.list.iter_mut().for_each(|v| put(v, &l.expr, true)),
                    Expr::Like(l) => put(&mut l.pattern, &l.expr, false),
                    _ => return Ok(Transformed::no(e)),
                }
                Ok(Transformed::yes(e))
            })
        })
    };
    let mut plan = crate::optimize::plans_down(plan, &mut down)?.data;
    // (a value the answer has as it is, `5 AS n`, as an UPDATE's SET gives its rows: no step reads it)
    if let LogicalPlan::Projection(shown) = &mut plan {
        for e in &mut shown.expr {
            let Expr::Alias(a) = e else { continue };
            let Expr::Placeholder(p) = &*a.expr else { continue };
            if let Some(v) = given(p, params) {
                left.entry(named(p)).and_modify(|n| *n -= 1);
                *a.expr = parameter(p.id.clone(), v.data_type());
            }
        }
    }
    Ok((plan, left.into_iter().filter(|(_, n)| *n > 0).map(|(name, _)| name).collect()))
}

/// `e` with each `x = $1 OR x = $2 OR …` in it a list again, `x IN ($1, $2, …)`, as long as a list of values stays one: a list
/// of parameters is planned as comparisons (`in_list_of_rows`), for two lists met there would be told apart by their names.
fn listed(e: Expr) -> datafusion::common::Result<Transformed<Expr>> {
    fn one(e: &Expr) -> Option<(&Expr, &Expr)> {
        match e {
            Expr::BinaryExpr(b) if b.op == Operator::Eq && of_parameters(&b.right) => Some((&b.left, &b.right)),
            _ => None,
        }
    }
    expr_down(e, &mut |e| {
        if !matches!(&e, Expr::BinaryExpr(b) if b.op == Operator::Or) {
            return Ok(Transformed::no(e));
        }
        let Some(parts) = split_binary(&e, Operator::Or).into_iter().map(one).collect::<Option<Vec<_>>>() else { return Ok(Transformed::no(e)) };
        let x = parts[0].0;
        let float = |v: &Expr| v.get_type(&DFSchema::empty()).is_ok_and(|t| t.is_floating());
        if parts.iter().any(|(_, v)| float(v)) {
            return Ok(Transformed::no(e)); // (a list of them tells 0.0 from -0.0: `zeros_in` has gone by)
        }
        let most = if matches!(x, Expr::Column(_)) { 3 } else { 1 }; // (the most that are planned as comparisons: `ShortenInListSimplifier`)
        if parts.len() <= most || !parts.iter().all(|(y, _)| *y == x) {
            return Ok(Transformed::no(e));
        }
        let list = in_list(x.clone(), parts.iter().map(|(_, v)| (*v).clone()).collect(), false);
        Ok(Transformed::new(list, true, TreeNodeRecursion::Jump))
    })
}

/// `v`, a parameter (or one that a cast or a function reads: `$1::date`, `upper($1)`, `pg_trace::read_placeholder`'s uuid or
/// jsonb), typed as it is compared with `beside`; None for anything else, and where `beside` is no column's or takes a value by
/// more than its type.
fn operand(v: &Expr, beside: &Expr, schema: &DFSchema, listed: bool, params: &Params) -> Option<Expr> {
    if !beside.any_column_refs() || parametered(beside) {
        return None;
    }
    let own = |p: &Placeholder| given(p, params).map(ScalarValue::data_type);
    let as_sent = || Some(expr_up(v.clone(), &mut |e| Ok(match &e {
        Expr::Placeholder(p) => own(p).map_or_else(|| Transformed::no(e.clone()), |t| Transformed::yes(parameter(p.id.clone(), t))),
        _ => Transformed::no(e),
    })).ok()?.data);
    match v {
        Expr::Placeholder(p) => {
            let column = beside.to_field(schema).ok()?.1;
            let (own, moment) = (own(p)?, matches!(column.data_type(), DataType::Timestamp(..)));
            let t = taken_as(own.clone(), &column, listed)?;
            Some(match own.is_string() && moment {
                true => Expr::Cast(Cast::new(Box::new(parameter(p.id.clone(), own)), column.data_type().clone())), // (the moment it says, as the column has it)
                false => parameter(p.id.clone(), t),
            })
        }
        Expr::Cast(c) if matches!(*c.expr, Expr::Placeholder(_)) => {
            let (to, column) = (c.field.data_type(), beside.to_field(schema).ok()?.1);
            if to.is_string() {
                return (column.data_type() == to && plain(&c.field) && plain(&column)).then(as_sent)?;
            }
            // (a text may say a float past its type's range, which only a constant is refused for: `casts::past_float`)
            let read = to.is_floating() && matches!(&*c.expr, Expr::Placeholder(p) if own(p).is_some_and(|t| t.is_string()));
            taken_as(to.clone(), &column, listed).filter(|t| t == to && !read)?;
            as_sent()
        }
        Expr::ScalarFunction(_) if of_parameters(v) => as_sent(),
        _ => None,
    }
}

/// Is `column` of the type it is held in, not one that reads a text by rules of its own (a uuid, an enum, a CHAR)?
fn plain(column: &Field) -> bool { column.metadata().get(crate::type_names::MARK).is_none_or(|m| m.starts_with("varchar")) }

/// The type a value of type `own` is compared as beside `column`; None where what the value says may count, not its type alone: a
/// text is read by its escapes beside bytes, by its digits beside a DECIMAL (`quoted::finer`), in the session's zone beside an
/// instant and by its type's rules beside a uuid, an enum or a CHAR; a number may be whole in a REAL and be another there, and
/// a list's zero is a comparison of its own (`zeros_in`).
fn taken_as(own: DataType, column: &Field, listed: bool) -> Option<DataType> {
    let number = |t: &DataType| t.is_integer() || t.is_decimal() || *t == DataType::Float64 && !listed;
    let t = column.data_type();
    let zoned = matches!(t, DataType::Timestamp(_, Some(_))) && crate::set::clock().is_some();
    let text = t.is_string() || matches!(t, DataType::Date32 | DataType::Timestamp(..));
    match own {
        _ if !plain(column) || zoned => None,
        DataType::Utf8 => text.then_some(own),
        DataType::Boolean | DataType::Date32 | DataType::Timestamp(..) => (own == *t).then_some(own),
        own => (number(&own) && number(t)).then(|| t.clone()),
    }
}

/// A plan made hollow: its tables' sources by where they are found again, what reads its parameters by its place in `values`.
struct Hollowed<'a> {
    sources: &'a HashMap<usize, (usize, usize)>,
    values: Vec<Expr>,
    unknown: bool,
}

impl<'a> Hollowed<'a> {
    /// `plan` made hollow, and what its values are worked out from; None where it reads rows of a source not among `sources`.
    fn of(plan: LogicalPlan, sources: &'a HashMap<usize, (usize, usize)>) -> Result<Option<(LogicalPlan, Vec<Expr>)>> {
        let mut hollow = Hollowed { sources, values: vec![], unknown: false };
        let plan = hollow.made(plan)?.data;
        Ok((!hollow.unknown).then_some((plan, hollow.values)))
    }

    fn made(&mut self, plan: LogicalPlan) -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let below = inputs_mapped(plan, &mut |p| self.made(p))?.transform_data(|p| subqueries_mapped(p, &mut |p| self.made(p)))?;
        below.transform_data(|mut p| {
            if let LogicalPlan::TableScan(s) = &mut p {
                match place(&s.source).and_then(|at| self.sources.get(&at)) {
                    Some(&(table, source)) => s.source = Arc::new(Hollow(table, source, s.source.schema())),
                    None => self.unknown = true,
                }
            }
            exprs_mapped(p, &mut |e| expr_down(e, &mut |e| self.value(e)))
        })
    }

    fn value(&mut self, e: Expr) -> datafusion::common::Result<Transformed<Expr>> {
        if !of_parameters(&e) {
            return Ok(Transformed::no(e));
        }
        let new = parameter(format!("$:{}", self.values.len()), e.get_type(&DFSchema::empty())?);
        self.values.push(e);
        Ok(Transformed::new(new, true, TreeNodeRecursion::Jump))
    }
}

/// Which source of rows `s` is, to find it again in another plan of the statement's.
fn place(s: &Arc<dyn TableSource>) -> Option<usize> { source_as_provider(s).ok().map(|p| Arc::as_ptr(&p) as *const () as usize) }

/// The tables `plan`, a statement's as SQL planned it, names, and where each source of their rows is among them; None where
/// one is not the lake's own.
async fn tables(ctx: &SessionContext, plan: &LogicalPlan) -> Option<(Vec<Table>, HashMap<usize, (usize, usize)>)> {
    let mut names = BTreeSet::new();
    any_step(plan, &mut |p| {
        match p {
            LogicalPlan::TableScan(s) => names.insert(s.table_name.clone()),
            LogicalPlan::SubqueryAlias(a) => names.insert(a.alias.clone()),
            _ => false,
        };
        false
    });
    let (mut tables, mut sources) = (vec![], HashMap::new());
    for name in names {
        let Ok(provider) = ctx.table_provider(name.clone()).await else { continue }; // (an alias, a WITH's name)
        let (table, of) = Table::of(name, provider)?;
        for (i, s) in of.iter().enumerate() {
            sources.insert(place(s)?, (tables.len(), i));
        }
        tables.push(table);
    }
    Some((tables, sources))
}

impl Table {
    /// The table `p` as a statement reads it now, and the sources of its rows.
    fn of(name: TableReference, p: Arc<dyn TableProvider>) -> Option<(Table, Vec<Arc<dyn TableSource>>)> {
        let (sources, plan) = match p.get_logical_plan() {
            Some(plan) => (scanned(&plan), Some(hollow(plan.into_owned()).ok()?)),
            None => (vec![provider_as_source(p.clone())], None),
        };
        let table = Table {
            schema: p.schema(),
            constraints: p.constraints().cloned(),
            key: crate::query::key_of(p.as_ref()),
            links: crate::query::links_of(p.as_ref()).unwrap_or_default().to_vec(),
            kinds: sources.iter().map(kind).collect::<Option<_>>()?,
            rows: rows(&sources),
            plan,
            name,
        };
        Some((table, sources))
    }

    /// The sources of its rows as `p`, the same table for a later statement, has them; None where it is read otherwise now, or,
    /// where that counts (`joined`), is no longer about as big.
    fn reads(&self, p: Arc<dyn TableProvider>, joined: bool) -> Option<Vec<Arc<dyn TableSource>>> {
        let alike = p.constraints() == self.constraints.as_ref() && crate::query::key_of(p.as_ref()) == self.key && *crate::query::links_of(p.as_ref()).unwrap_or_default() == *self.links;
        let now = p.schema();
        if !alike || !(Arc::ptr_eq(&now, &self.schema) || now == self.schema) {
            return None;
        }
        let sources = match (p.get_logical_plan(), &self.plan) {
            (Some(now), Some(then)) if *now == *then => scanned(&now),
            (None, None) => vec![provider_as_source(p.clone())],
            _ => return None,
        };
        let same = sources.len() == self.kinds.len() && sources.iter().zip(&self.kinds).all(|(s, k)| kind(s).as_ref() == Some(k));
        (same && (!joined || about(rows(&sources), self.rows))).then_some(sources)
    }
}

/// Is a table of `now` rows still about as big as when it had `then`: not twice as big, nor half? (One of some hundred rows is
/// small however few it gained.)
fn about(now: Option<usize>, then: Option<usize>) -> bool {
    match (now, then) {
        (Some(a), Some(b)) => a.max(b) <= 2 * a.min(b).max(500),
        (a, b) => a.is_none() && b.is_none(),
    }
}

/// The rows of `sources` together, where each says how many it has.
fn rows(sources: &[Arc<dyn TableSource>]) -> Option<usize> { sources.iter().map(|s| source_as_provider(s).ok()?.statistics()?.num_rows.get_value().copied()).sum() }

/// What a source of rows is, as planning asks it: None for one that a kept plan may not read (`query::planned_as`).
fn kind(s: &Arc<dyn TableSource>) -> Option<(TypeId, bool)> { crate::query::planned_as(source_as_provider(s).ok()?.as_ref()) }

/// The sources of rows in `plan`, in its order.
fn scanned(plan: &LogicalPlan) -> Vec<Arc<dyn TableSource>> {
    let mut found = vec![];
    any_step(plan, &mut |p| {
        if let LogicalPlan::TableScan(s) = p {
            found.push(s.source.clone());
        }
        false
    });
    found
}

/// `plan`, a table's own, holding none of its rows.
fn hollow(plan: LogicalPlan) -> datafusion::common::Result<LogicalPlan> {
    let mut empty = |mut p: LogicalPlan| {
        if let LogicalPlan::TableScan(s) = &mut p {
            s.source = Arc::new(Hollow(0, 0, s.source.schema()));
            return Ok(Transformed::yes(p));
        }
        Ok(Transformed::no(p))
    };
    Ok(crate::optimize::plans_down(plan, &mut empty)?.data)
}

impl Functions {
    /// The functions `plan` calls that `state` gave it; None where any it calls may answer otherwise next time.
    fn called(plan: &LogicalPlan, state: &SessionState) -> Option<Functions> {
        let (mut found, mut moving) = (Functions::default(), false);
        every_expr(plan, &mut |e| match e {
            Expr::ScalarFunction(f) => {
                moving |= f.func.signature().volatility != Volatility::Immutable;
                if state.scalar_functions().get(f.func.name()).is_some_and(|g| Arc::ptr_eq(g, &f.func)) {
                    found.scalar.insert(f.func.name().to_string(), f.func.clone());
                }
            }
            Expr::AggregateFunction(f) => {
                moving |= f.func.signature().volatility != Volatility::Immutable;
                if state.aggregate_functions().get(f.func.name()).is_some_and(|g| Arc::ptr_eq(g, &f.func)) {
                    found.aggregate.insert(f.func.name().to_string(), f.func.clone());
                }
            }
            Expr::WindowFunction(w) => match &w.fun {
                datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(f) => {
                    moving |= f.signature().volatility != Volatility::Immutable;
                    if state.aggregate_functions().get(f.name()).is_some_and(|g| Arc::ptr_eq(g, f)) {
                        found.aggregate.insert(f.name().to_string(), f.clone());
                    }
                }
                datafusion::logical_expr::WindowFunctionDefinition::WindowUDF(f) => {
                    moving |= f.signature().volatility != Volatility::Immutable;
                    if state.window_functions().get(f.name()).is_some_and(|g| Arc::ptr_eq(g, f)) {
                        found.window.insert(f.name().to_string(), f.clone());
                    }
                }
            },
            Expr::HigherOrderFunction(_) | Expr::ScalarVariable(..) => moving = true,
            _ => (),
        });
        (!moving).then_some(found)
    }

    /// Are they `state`'s of those names still (none made anew since, nor told another setting)?
    fn stand(&self, state: &SessionState) -> bool {
        self.scalar.iter().all(|(n, f)| state.scalar_functions().get(n).is_some_and(|g| Arc::ptr_eq(f, g)))
            && self.aggregate.iter().all(|(n, f)| state.aggregate_functions().get(n).is_some_and(|g| Arc::ptr_eq(f, g)))
            && self.window.iter().all(|(n, f)| state.window_functions().get(n).is_some_and(|g| Arc::ptr_eq(f, g)))
    }
}

impl Kept {
    /// The plan with `params` and the tables `ctx` has now in it; None where it doesn't fit them.
    async fn filled(&self, ctx: &SessionContext, state: &SessionState, params: &Params) -> Result<LogicalPlan, &'static str> {
        let own = |(name, v): &(String, ScalarValue)| params.iter().any(|(n, w)| n == name && w == v);
        if !self.fixed.iter().all(own) {
            return Err("it is another value's own");
        }
        if !self.functions.stand(state) {
            return Err("a function it calls is another now");
        }
        let values = self.values.iter().map(|e| worked(e, params, state).filter(|v| !v.is_null())).collect::<Option<Vec<_>>>().ok_or("a value it can't take")?;
        let mut sources = Vec::with_capacity(self.tables.len());
        for t in &self.tables {
            let now = ctx.table_provider(t.name.clone()).await.ok();
            sources.push(now.and_then(|p| t.reads(p, self.joined)).ok_or("a table it reads is another now")?);
        }
        fill(self.plan.clone(), &values, &sources).map(|p| p.data).map_err(|_| "its values don't fit in it")
    }

    /// About the memory it holds: neither exact nor costly.
    fn bytes(&self) -> usize {
        let of = |plan: &LogicalPlan| {
            let mut bytes = 0;
            any_step(plan, &mut |p| {
                bytes += std::mem::size_of_val(p) + 128 * p.schema().fields().len();
                any_expr(p, &mut |_| {
                    bytes += 256;
                    false
                });
                false
            });
            bytes
        };
        4096 + of(&self.plan) + self.fixed.iter().map(|(name, v)| name.len() + 2 * v.size()).sum::<usize>() + self.tables.iter().filter_map(|t| t.plan.as_ref()).map(of).sum::<usize>()
    }
}

/// `plan`, a kept one, with `values` and `sources` in it. Each has the type of what stood there, so no step's columns change.
fn fill(plan: LogicalPlan, values: &[ScalarValue], sources: &[Vec<Arc<dyn TableSource>>]) -> datafusion::common::Result<Transformed<LogicalPlan>> {
    let below = inputs_mapped(plan, &mut |p| fill(p, values, sources))?.transform_data(|p| subqueries_mapped(p, &mut |p| fill(p, values, sources)))?;
    below.transform_data(|mut p| {
        if let LogicalPlan::TableScan(s) = &mut p {
            if let Some(Hollow(table, source, _)) = s.source.downcast_ref::<Hollow>() {
                s.source = sources[*table][*source].clone();
            }
        }
        if !any_expr(&p, &mut |e| matches!(e, Expr::Placeholder(_))) {
            return Ok(Transformed::yes(p));
        }
        exprs_mapped(p, &mut |e| {
            expr_up(e, &mut |e| {
                Ok(match &e {
                    Expr::Placeholder(p) => match p.id.strip_prefix("$:").and_then(|n| n.parse::<usize>().ok()) {
                        Some(n) => Transformed::yes(Expr::Literal(values[n].clone(), None)),
                        None => Transformed::no(e),
                    },
                    _ => Transformed::no(e),
                })
            })
        })
    })
}

/// DataFusion's `push_down_filter` for a plan with parameters. Under an outer or an anti join it repeats a condition for the
/// other side's rows only where it meets no NULL, which it finds by working the condition out: it can't, of a parameter. A
/// comparison meets no NULL whatever it is compared with (`strict`), so each parameter of one is given the rule as a value under a
/// cast: the rule works that out, and never sets it against another's value (of `n > $1 AND n > 5` it would keep one).
#[derive(Debug)]
pub(crate) struct Pushed(pub(crate) Arc<dyn OptimizerRule + Send + Sync>);

/// The metadata of a value that stands for a parameter while `Pushed` runs its rule: the parameter's name.
const STANDS_FOR: &str = "pondra.parameter";

impl OptimizerRule for Pushed {
    fn name(&self) -> &str { self.0.name() }
    fn supports_rewrite(&self) -> bool { true }
    fn apply_order(&self) -> Option<ApplyOrder> { self.0.apply_order() }
    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let asks = matches!(&plan, LogicalPlan::Filter(f) if parametered(&f.predicate));
        if !asks {
            return self.0.rewrite(plan, config);
        }
        // (each condition below it too: the rule drops one that is there already, so both are said alike)
        let given = crate::optimize::plans_down(plan, &mut |p| match p {
            LogicalPlan::Filter(_) | LogicalPlan::Join(_) | LogicalPlan::TableScan(_) => exprs_mapped(p, &mut |e| {
                let parts = split_conjunction_owned(e).into_iter().map(|c| if strict(&c) { expr_up(c, &mut |e| Ok(as_value(e))).map(|c| c.data) } else { Ok(c) });
                Ok(Transformed::yes(conjunction(parts.collect::<datafusion::common::Result<Vec<_>>>()?).expect("a condition has a part")))
            }),
            p => Ok(Transformed::no(p)),
        })?;
        let pushed = self.0.rewrite(given.data, config)?;
        pushed.map_data(|p| Ok(crate::optimize::plans_down(p, &mut |p| exprs_mapped(p, &mut |e| expr_down(e, &mut |e| Ok(as_parameter(e)))))?.data))
    }
}

fn parametered(e: &Expr) -> bool { any_in(e, &mut |e| matches!(e, Expr::Placeholder(_))) }

fn as_value(e: Expr) -> Transformed<Expr> {
    let Expr::Placeholder(p) = &e else { return Transformed::no(e) };
    match p.field.as_ref().map(|f| ScalarValue::new_default(f.data_type())) {
        Some(Ok(v)) => {
            let t = v.data_type();
            let marked = Expr::Literal(v, Some(FieldMetadata::from(HashMap::from([(STANDS_FOR.to_string(), p.id.clone())]))));
            Transformed::yes(Expr::Cast(Cast::new(Box::new(marked), t)))
        }
        _ => Transformed::no(e),
    }
}

fn as_parameter(e: Expr) -> Transformed<Expr> {
    let marked = |e: &Expr| match e {
        Expr::Literal(v, Some(m)) => m.inner().get(STANDS_FOR).map(|id| parameter(id.clone(), v.data_type())),
        _ => None,
    };
    match &e {
        Expr::Cast(c) => marked(&c.expr).map_or_else(|| Transformed::no(e), |p| Transformed::new(p, true, TreeNodeRecursion::Jump)),
        _ => Transformed::no(e),
    }
}

/// Is `e` a column's comparison that is NULL for a row whose column is, whatever the values beside it are?
fn strict(e: &Expr) -> bool {
    fn value(e: &Expr) -> bool {
        match e {
            Expr::Column(_) | Expr::Placeholder(_) => true,
            Expr::Literal(v, _) => !v.is_null(),
            Expr::Cast(c) => value(&c.expr),
            Expr::Negative(e) => value(e),
            Expr::BinaryExpr(b) => matches!(b.op, Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Divide | Operator::Modulo) && value(&b.left) && value(&b.right),
            _ => false,
        }
    }
    e.any_column_refs() && match e {
        Expr::BinaryExpr(b) => compares(b.op) && value(&b.left) && value(&b.right),
        Expr::Between(b) => value(&b.expr) && value(&b.low) && value(&b.high),
        Expr::InList(l) => value(&l.expr) && l.list.iter().all(value),
        Expr::Like(l) => value(&l.expr) && value(&l.pattern),
        _ => false,
    }
}

fn compares(op: Operator) -> bool { matches!(op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq) }

/// `plan` as text, each step with its columns and their types; the names the optimizer counts up (`__common_expr_7`) by the
/// order they come in, as each planning counts on from the last.
fn said(plan: &LogicalPlan) -> String {
    let text = plan.display_indent_schema().to_string();
    let (mut out, mut counted, mut rest) = (String::with_capacity(text.len()), HashMap::new(), text.as_str());
    while let Some(at) = rest.find("__") {
        let end = rest[at..].find(|c: char| !(c.is_ascii_alphanumeric() || c == '_')).map_or(rest.len(), |n| at + n);
        let name = &rest[at..end];
        let stem = name.trim_end_matches(|c: char| c.is_ascii_digit());
        out.push_str(&rest[..at]);
        out.push_str(stem);
        if stem.len() < name.len() {
            let next = counted.len();
            out.push_str(&counted.entry(name).or_insert(next).to_string());
        }
        rest = &rest[end..];
    }
    out + rest
}
