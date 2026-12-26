//! A statement's optimised plan, kept by its form: its text with the values apart (`$1`), as a driver prepares it. An
//! application sends the same few statements over and over, and planning each anew was up to a third of its time.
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
//! decides more than what is compared (`$1 = 'x' OR …`) would run a wider plan, so such a form is planned each time. A LIMIT's
//! and an OFFSET's value are told to the optimizer, so a form has a plan for each (`Kept::fixed`).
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
use datafusion::logical_expr::expr::Placeholder;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, TableSource, Volatility};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use std::any::TypeId;
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// The plans a lake keeps for its statements' forms, and how often each form not kept was asked lately.
pub struct KeptPlans {
    kept: Mutex<ByteLru<Form, Vec<Arc<Kept>>>>,
    /// A form's runs since its last try, and how many it waits for: by its hash alone, as most texts never come again.
    asked: Mutex<lru::LruCache<u64, (u32, u32)>>,
    /// The statements given a kept plan so far.
    taken: AtomicU64,
}

/// The most the plans kept hold, a lake's, and how many forms have one.
const MOST: (usize, usize) = (32 << 20, 512);
/// The plans one form may have: each LIMIT a value of its own, and a table read from its log, its files or both.
const OF_A_FORM: usize = 8;
/// The longest text and the most values a form may have (an `IN` list of thousands is planned each time).
const LONGEST: (usize, usize) = (16 << 10, 200);

impl crate::lake_state::LakeState for KeptPlans {
    const NAME: &'static str = "kept_plans";
    const ABOUT: &'static str = "the plans of statements sent again with other values";
    fn make() -> Self {
        KeptPlans { kept: Mutex::new(ByteLru::new(MOST.0).with_count(MOST.1)), asked: Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(4096).unwrap())), taken: Default::default() }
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

/// What a plan is kept by: the statement's text, its values' types, the time zone it is planned in, and whether its tables are
/// read as anyone reads them (`txn::reads_as_anyone`, which a page over a foreign key asks: `linked`).
#[derive(PartialEq, Eq, Hash, Clone)]
struct Form {
    text: String,
    types: Vec<DataType>,
    zone: Option<String>,
    anyone: bool,
}

/// A plan kept.
struct Kept {
    /// The optimised plan: its tables `Hollow`, its values placeholders, `$:0` the first of `values`.
    plan: LogicalPlan,
    values: Values,
    /// The values it was made for, by their place in the statement's: a LIMIT's.
    fixed: Vec<(usize, ScalarValue)>,
    tables: Vec<Table>,
    /// Do its tables' sizes say how it is joined?
    joined: bool,
    functions: Functions,
    /// The columns the statement names, for its history (`history::named_columns`).
    columns: crate::history::Columns,
    /// Was it taken by another statement yet?
    used: AtomicBool,
}

/// What a kept plan's values are worked out from: each a part of the statement that reads its parameters and no column.
#[derive(Default)]
struct Values {
    each: Vec<Expr>,
    /// The values (`$=0` the first) compared with a column of another type, which they were given: only a value that this type
    /// holds whole may be, as the optimizer turns one it knows to it rather than each row's.
    whole: Vec<(Expr, DataType)>,
}

impl Values {
    /// The values for `params`; None where one is NULL, can't be worked out, or isn't whole in its type.
    fn of(&self, params: &Params, state: &SessionState) -> Option<Vec<ScalarValue>> {
        let whole = self.whole.iter().map(|(e, t)| as_whole(&worked(e, params, &[], state)?, t)).collect::<Option<Vec<_>>>()?;
        self.each.iter().map(|e| worked(e, params, &whole, state).filter(|v| !v.is_null())).collect()
    }
}

/// `e`, which reads no column, worked out for `params` and the `whole` values.
fn worked(e: &Expr, params: &Params, whole: &[ScalarValue], state: &SessionState) -> Option<ScalarValue> {
    match e {
        Expr::Placeholder(p) => match p.id.strip_prefix("$=") {
            Some(n) => whole.get(n.parse::<usize>().ok()?).cloned(),
            None => given(p, params).cloned(),
        },
        Expr::Literal(v, _) => Some(v.clone()),
        Expr::Cast(c) => worked(&c.expr, params, whole, state)?.cast_to(c.field.data_type()).ok(),
        e => {
            let e = expr_up(e.clone(), &mut |e| {
                Ok(match &e {
                    Expr::Placeholder(_) => worked(&e, params, whole, state).map_or(Transformed::no(e), |v| Transformed::yes(Expr::Literal(v, None))),
                    _ => Transformed::no(e),
                })
            });
            constant(e.ok()?.data, state).ok()
        }
    }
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

/// `v` as a `t`, where a `t` says it whole.
fn as_whole(v: &ScalarValue, t: &DataType) -> Option<ScalarValue> { v.cast_to(t).ok().filter(|c| c.cast_to(&v.data_type()).is_ok_and(|back| back == *v)) }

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
pub(crate) struct Asked<'a> {
    home: Arc<KeptPlans>,
    form: Form,
    params: &'a Params,
}

/// `query` with `params`, if its plan is one to keep: a door's query planned by no setting of its session's own but its time
/// zone, on its first try.
pub(crate) fn asked<'a>(lake: &Lake, ctx: &SessionContext, query: &str, params: &'a Params) -> Option<Asked<'a>> {
    let fits = query.len() <= LONGEST.0 && params.len() <= LONGEST.1 && params.iter().all(|(_, v)| !v.is_null());
    if !fits || crate::learned::on() || crate::set::any() || crate::query::retrying(ctx) || crate::explain::asked(query) {
        return None;
    }
    let types = params.iter().map(|(_, v)| v.data_type()).collect();
    let form = Form { text: query.to_string(), types, zone: crate::set::zone(), anyone: crate::txn::reads_as_anyone() };
    Some(Asked { home: lake.state::<KeptPlans>().ok()?, form, params })
}

impl Asked<'_> {
    /// The statement's plan from the one kept for its form, with the state to run it in; None where none is, or none fits.
    pub(crate) async fn plan(&self, ctx: &SessionContext) -> Option<(SessionState, LogicalPlan)> {
        let kept = self.home.kept.lock().unwrap().get(&self.form).cloned()?;
        let state = crate::engine::statement_state(ctx);
        for k in kept.iter().filter(|k| k.fixed.iter().all(|(i, v)| self.params[*i].1 == *v)) {
            if let Some(plan) = k.filled(ctx, &state, self.params).await {
                crate::history::named(&k.columns);
                self.home.taken.fetch_add(1, Relaxed);
                if !k.used.swap(true, Relaxed) {
                    self.home.asked.lock().unwrap().pop(&self.key()); // (its form's plans are worth making: the next is not waited for long)
                }
                return Some((state, plan));
            }
        }
        None
    }

    /// Keeps a plan for the form, now that its statement was planned as any other (to `optimised`), where it was asked often
    /// enough: at its second run, and after each try once it ran twice as often again, till a plan of it is used.
    pub(crate) async fn keep(&self, ctx: &SessionContext, tree: Option<&crate::context::Parsed>, optimised: &LogicalPlan) {
        if !self.due() {
            return;
        }
        match kept(ctx, &self.form.text, tree, self.params, optimised).await {
            Ok(Ok(k)) => self.put(k),
            Ok(Err(why)) => traced(&self.form.text, why),
            Err(e) => traced(&self.form.text, &format!("{e:#}")),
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
            of_form.remove(0);
        }
        of_form.push(Arc::new(k));
        let bytes = self.form.text.len() + of_form.iter().map(|k| k.bytes()).sum::<usize>();
        let gone = plans.put(self.form.clone(), of_form, bytes);
        drop(plans);
        drop(gone); // (let go of after the lock is)
    }
}

fn traced(text: &str, why: &str) {
    if crate::env::is_set("PONDRA_TRACE_QUERY") {
        eprintln!("no plan kept: {why}: {text}");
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
    let mut fixed = BTreeSet::new();
    let mut values = Values::default();
    let plan = compared(typed(plan, params, &mut fixed)?.data, params, &state, &mut values)?;
    let plan = state.optimize(&crate::linked::paged(ctx, plan)?)?;
    let Some(plan) = Hollowed::of(plan, &sources, &mut values)? else { return Ok(Err("rows of no table it names")) };
    let fixed = fixed.into_iter().map(|i| (i, params[i].1.clone())).collect();
    let k = Kept { plan, values, fixed, tables, joined: scans > 1, functions, columns, used: AtomicBool::new(false) };
    // (with its own values and tables back in it, the plan they gave: else a value said more than the placeholder)
    let Some(again) = k.filled(ctx, &state, params).await else { return Ok(Err("a value it can't take")) };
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

/// `plan` with each placeholder the type of its value in `params`; in a LIMIT, the value itself, its place left in `fixed`.
fn typed(plan: LogicalPlan, params: &Params, fixed: &mut BTreeSet<usize>) -> datafusion::common::Result<Transformed<LogicalPlan>> {
    let place = |p: &Placeholder| params.iter().position(|(name, _)| p.id.strip_prefix('$') == Some(name.as_str()));
    crate::bound::replaced(plan, &mut |limit, p| {
        let i = place(p)?;
        let v = &params[i].1;
        Some(match limit {
            true => {
                fixed.insert(i);
                Expr::Literal(v.clone(), None)
            }
            false => parameter(p.id.clone(), v.data_type()),
        })
    })
}

fn parameter(id: String, t: DataType) -> Expr { Expr::Placeholder(Placeholder::new_with_field(id, Some(Arc::new(Field::new("", t, false))))) }

/// `plan` with each value of a WHERE's or a join's comparison given the type of the column it is compared with, where it is whole
/// in it: as the optimizer turns a value to a column's type, which it can't for one it doesn't know.
fn compared(plan: LogicalPlan, params: &Params, state: &SessionState, values: &mut Values) -> Result<LogicalPlan> {
    let mut down = |p: LogicalPlan| {
        if !matches!(p, LogicalPlan::Filter(_) | LogicalPlan::Join(_)) || !any_expr(&p, &mut |e| matches!(e, Expr::Placeholder(_))) {
            return Ok(Transformed::no(p));
        }
        let mut schema = DFSchema::empty();
        p.inputs().iter().for_each(|i| schema.merge(i.schema()));
        let mut as_beside = |v: &mut Expr, beside: &Expr| {
            if parametered(beside) || !of_parameters(v) {
                return;
            }
            let (Ok(t), Ok(own)) = (beside.get_type(&schema), v.get_type(&schema)) else { return };
            if t != own && worked(v, params, &[], state).is_some_and(|v| as_whole(&v, &t).is_some()) {
                let new = parameter(format!("$={}", values.whole.len()), t.clone());
                values.whole.push((std::mem::replace(v, new), t));
            }
        };
        named_exprs(p, &mut |e| {
            expr_down(e, &mut |mut e| {
                match &mut e {
                    Expr::BinaryExpr(b) if compares(b.op) => {
                        as_beside(&mut b.right, &b.left);
                        as_beside(&mut b.left, &b.right);
                    }
                    Expr::Between(b) => {
                        as_beside(&mut b.low, &b.expr);
                        as_beside(&mut b.high, &b.expr);
                    }
                    Expr::InList(l) => l.list.iter_mut().for_each(|v| as_beside(v, &l.expr)),
                    _ => return Ok(Transformed::no(e)),
                }
                Ok(Transformed::yes(e))
            })
        })
    };
    Ok(crate::optimize::plans_down(plan, &mut down)?.data)
}

/// A plan made hollow: its tables' sources by where they are found again, what reads its parameters by its place in `values`.
struct Hollowed<'a> {
    sources: &'a HashMap<usize, (usize, usize)>,
    values: &'a mut Values,
    unknown: bool,
}

impl<'a> Hollowed<'a> {
    /// `plan` made hollow, what its values are worked out from left in `values`; None where it reads rows of a source not among
    /// `sources`.
    fn of(plan: LogicalPlan, sources: &'a HashMap<usize, (usize, usize)>, values: &'a mut Values) -> Result<Option<LogicalPlan>> {
        let mut hollow = Hollowed { sources, values, unknown: false };
        let plan = hollow.made(plan)?.data;
        Ok((!hollow.unknown).then_some(plan))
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
        let new = parameter(format!("$:{}", self.values.each.len()), e.get_type(&DFSchema::empty())?);
        self.values.each.push(e);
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
    async fn filled(&self, ctx: &SessionContext, state: &SessionState, params: &Params) -> Option<LogicalPlan> {
        if !self.functions.stand(state) {
            return None;
        }
        let values = self.values.of(params, state)?;
        let mut sources = Vec::with_capacity(self.tables.len());
        for t in &self.tables {
            sources.push(t.reads(ctx.table_provider(t.name.clone()).await.ok()?, self.joined)?);
        }
        fill(self.plan.clone(), &values, &sources).ok().map(|p| p.data)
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
        4096 + of(&self.plan) + self.tables.iter().filter_map(|t| t.plan.as_ref()).map(of).sum::<usize>()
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
/// comparison meets no NULL whatever it is compared with (`strict`), so each parameter of one is given the rule as a value.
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
        pushed.map_data(|p| Ok(crate::optimize::plans_down(p, &mut |p| exprs_mapped(p, &mut |e| expr_up(e, &mut |e| Ok(as_parameter(e)))))?.data))
    }
}

fn parametered(e: &Expr) -> bool { any_in(e, &mut |e| matches!(e, Expr::Placeholder(_))) }

fn as_value(e: Expr) -> Transformed<Expr> {
    let Expr::Placeholder(p) = &e else { return Transformed::no(e) };
    match p.field.as_ref().map(|f| ScalarValue::new_default(f.data_type())) {
        Some(Ok(v)) => Transformed::yes(Expr::Literal(v, Some(FieldMetadata::from(HashMap::from([(STANDS_FOR.to_string(), p.id.clone())]))))),
        _ => Transformed::no(e),
    }
}

fn as_parameter(e: Expr) -> Transformed<Expr> {
    match &e {
        Expr::Literal(v, Some(m)) => match m.inner().get(STANDS_FOR) {
            Some(id) => Transformed::yes(parameter(id.clone(), v.data_type())),
            None => Transformed::no(e),
        },
        _ => Transformed::no(e),
    }
}

/// Is `e` a comparison that is NULL for a row whose column is, whatever the values beside it are?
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
    match e {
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
