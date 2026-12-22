//! Python functions in queries (ADR-027): `CREATE FUNCTION … LANGUAGE python`.
//!
//! - **A scalar function** is a DataFusion function whose batches go to this node's Python
//!   workers (`python.rs`), with its body, one column per argument: the worker calls it per row
//!   (or once, `vectorized`) and answers one column. A spread query runs it on every node, each on
//!   its own rows. Each batch may take the function's `timeout` (60 s unless it says).
//! - **A table function** (`RETURNS TABLE (…)`) is called once, when its query reads it, with its
//!   arguments' values; it answers rows. A query reading one runs on one node
//!   (`routines::pinned`): every node would call it.
//!
//! Functions have no connection back to the lake: a query may run one over millions of rows on
//! every node. They may import anything and call out.
//!
//! A function made `WITH (cache = '10 minutes')` has its answers reused for that long (`Answers`,
//! ADR-028): an API or a model called again for the same arguments costs nothing.
use crate::expander::{Kind, Routine};
use crate::store::Lake;
use anyhow::{Context, Result};
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::common::{exec_datafusion_err, plan_err, ScalarValue};
use datafusion::datasource::{MemTable, TableType};
use datafusion::logical_expr::{async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl}, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use serde_json::json;
use std::sync::{Arc, Mutex};
use crate::text::{is_json_type, loose};

/// Python functions, as an extension: what a lake keeps for them (`Answered`, the lake's state for them: `lake_state.rs`).
/// A statement's session gets the Python functions it names (`engine::Tier::Mentioned`).
pub static PYTHON: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "python",
    requires: &[],
    register: |r| {
        let states = r.section_mut::<crate::lake_state::Registered>();
        states.add::<Answered>();
        states.add::<crate::python::Workers>();
        r.section_mut::<crate::routines::Pythons>().set(&crate::python::HOOK);
        r.section_mut::<crate::engine::Functions>().mentioned_needing("python", |lake, ctx, calls| Box::pin(register(lake, ctx, calls)), crate::needs::Need::Python, needing);
    },
};

/// A routine a statement's session registers as a Python function (`register`), and a statement may call (`needing`).
fn is_python_fn(r: &Routine) -> bool { r.python() && r.kind != Kind::Procedure }

/// The words a Python function's refusal names it by (`ask`, and `needing`'s).
fn python_fn_words(name: &str) -> String { format!("the Python function {name}") }

/// The refusal a statement that calls a Python function gets where its node lacks Python (`engine::Tier::Mentioned`'s
/// needing): the smallest name of the functions it calls, as `ask` names it.
fn needing<'a>(lake: &'a Lake, named: &'a (dyn Fn(&str) -> bool + Sync)) -> futures::future::BoxFuture<'a, Result<Option<String>>> {
    Box::pin(async move {
        let all = crate::routines::listed(lake).await?;
        Ok(all.iter().filter(|(name, r)| is_python_fn(r) && named(crate::text::split(name).1)).map(|(name, _)| name).min().map(|name| python_fn_words(name)))
    })
}

/// Register the lake's Python functions that a statement names in its session (on every node: they are in the catalog).
pub async fn register(lake: &Lake, ctx: &SessionContext, calls: &crate::engine::Calls<'_>) -> Result<()> {
    let all = crate::routines::listed(lake).await?;
    let answers = lake.state::<Answered>()?; // (made at the lake's first session, so its line shows it from then on)
    let workers = crate::python::at(lake)?; // (its lake's Python workers)
    let shows = crate::rights::Scope::of_session(ctx.state().config()).shows_code(); // (the statement's scope, set by `scope.onto` before this runs: query.rs)
    for (name, r) in all.iter().filter(|(name, r)| is_python_fn(r) && calls.wants(ctx, name)) {
        let mut args = vec![];
        for p in &r.params {
            args.push(match &p.ty {
                Some(t) if address(t) => Some(DataType::FixedSizeBinary(crate::type_names::INET_BYTES)),
                Some(t) if !loose(Some(t)) => Some(crate::routines::arrow_of(t).await.with_context(|| format!("{name}: {t}"))?),
                _ => None, // (any value)
            });
        }
        let routine = Arc::new(r.clone());
        match r.kind {
            Kind::Table => {
                let mut fields = vec![];
                for (c, t) in crate::expander::columns_of(r.returns.as_deref().unwrap_or_default())? {
                    fields.push(Field::new(c, crate::routines::arrow_of(&t).await?, true));
                }
                ctx.register_udtf(name, Arc::new(TableFn { name: name.clone(), routine, args, schema: Arc::new(Schema::new(fields)), answers: answers.clone(), workers: workers.clone(), shows }));
            }
            _ => {
                let returns = crate::routines::arrow_of(r.returns.as_deref().context("RETURNS")?).await?;
                let signature = match args.iter().all(Option::is_some) {
                    _ if args.is_empty() => Signature::nullary(Volatility::Volatile),
                    _ if args.iter().flatten().any(is_address) => Signature::user_defined(Volatility::Volatile), // (`coerce_types`)
                    true => Signature::exact(args.iter().flatten().cloned().collect(), Volatility::Volatile),
                    false => Signature::new(TypeSignature::Any(args.len()), Volatility::Volatile),
                };
                ctx.register_udf(AsyncScalarUDF::new(Arc::new(Function { name: name.clone(), routine, args, returns, signature, answers: answers.clone(), workers: workers.clone(), shows })).into_scalar_udf());
            }
        }
    }
    Ok(())
}

/// Whether a parameter's type is INET, which a column of addresses isn't held as the text of.
fn address(ty: &str) -> bool { crate::types::declared(ty).ok().flatten().as_deref() == Some(crate::column_types::INET.name) }

fn is_address(t: &DataType) -> bool { crate::column_types::own(t).is_some() }

/// What a worker needs to run it: its body, parameters and options.
fn head(name: &str, r: &Routine, table: bool) -> serde_json::Value {
    let json: Vec<bool> = r.params.iter().map(|p| is_json_type(p.ty.as_deref())).collect();
    json!({"op": "apply", "name": name, "body": r.body, "entry": r.with.entry, "params": crate::expander::names(r), "json": json,
           "json_returns": is_json_type(r.returns.as_deref()), "vectorized": r.with.vectorized, "strict": r.with.strict, "table": table})
}

/// Rows through a worker: the arguments' batch out, the answer back (as `out`'s columns). `shows`: the statement's caller may
/// see the code, so the function's error keeps its lines (`python::ask_on`).
async fn ask(workers: &crate::python::Workers, name: &str, r: &Routine, table: bool, shows: bool, args: RecordBatch, out: SchemaRef) -> Result<Vec<RecordBatch>> {
    crate::python::ready(&python_fn_words(name))?;
    let limit = std::time::Duration::try_from_secs_f64(r.with.timeout.unwrap_or(60.0)).unwrap_or(std::time::Duration::from_secs(60));
    let parts = vec![crate::answer::ipc(&[args])?, crate::answer::ipc(&[RecordBatch::new_empty(out)])?];
    let mut log = |n: String| eprintln!("function {name}: {n}");
    let (_, parts) = crate::python::ask_on(workers, &r.with.packages, crate::python::Use::Function, shows, head(name, r, table), parts, Some(limit), &mut log).await.with_context(|| name.to_string())?;
    crate::query::read_ipc(parts.first().context("no rows back")?)
}

/// The arguments as a batch, a column per parameter (its name `_1`, `_2`… where it has none). An address goes as its text, which
/// Python has a type for (`ipaddress.ip_address`), and a text given for an INET is one: `'10.0.0.1/32'` is `10.0.0.1`, and
/// what isn't an address is refused (22P02).
fn batch(r: &Routine, arrays: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let sent = |(p, a): (&crate::expander::Param, ArrayRef)| -> Result<ArrayRef> {
        let a = match p.ty.as_deref().is_some_and(address) && !is_address(a.data_type()) {
            true => crate::column_sql::into(&crate::column_types::INET, &a, false)?,
            false => a,
        };
        crate::column_types::show_of(&Field::new("", a.data_type().clone(), true)).map_or(Ok(a.clone()), |show| show(&a))
    };
    let arrays = r.params.iter().zip(arrays).map(sent).collect::<Result<Vec<_>>>()?;
    let fields: Vec<Field> = r.params.iter().zip(&arrays).map(|(p, a)| Field::new(&p.name, a.data_type().clone(), true)).collect();
    Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(rows)))?)
}

#[derive(Debug)]
struct Function {
    name: String,
    routine: Arc<Routine>,
    args: Vec<Option<DataType>>, // (its parameters' types: None for one that takes any value)
    returns: DataType,
    signature: Signature,
    answers: Arc<Answered>, // (its lake's)
    workers: Arc<crate::python::Workers>, // (its lake's)
    shows: bool, // (the statement's caller may see the code: `ask`)
}

impl PartialEq for Function {
    fn eq(&self, o: &Self) -> bool { self.name == o.name && self.routine == o.routine }
}
impl Eq for Function {}
impl std::hash::Hash for Function {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { (&self.name, &self.routine.body).hash(h) }
}

impl ScalarUDFImpl for Function {
    fn name(&self) -> &str { &self.name }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> { Ok(self.returns.clone()) }
    /// Each argument as its parameter's type takes it. One with an INET alone asks this: an address or a text goes as it is
    /// (`batch`), where DataFusion has no way from a text to an address.
    fn coerce_types(&self, given: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        use datafusion::logical_expr::type_coercion::functions::can_coerce_from;
        if given.len() != self.args.len() {
            return plan_err!("{} takes {} arguments, not {}", self.name, self.args.len(), given.len());
        }
        let takes = |(want, given): (&Option<DataType>, &DataType)| match want {
            None => Ok(given.clone()),
            Some(want) if want == given => Ok(given.clone()),
            Some(want) if is_address(want) && (given.is_null() || given.is_string()) => Ok(DataType::Utf8),
            Some(want) if !is_address(want) && can_coerce_from(want, given) => Ok(want.clone()),
            Some(want) => plan_err!("{} takes {} where it is given {}", self.name, crate::type_names::name(want), crate::type_names::name(given)),
        };
        self.args.iter().zip(given).map(takes).collect()
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> { datafusion::common::exec_err!("{} runs on a Python worker", self.name) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Function {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> datafusion::common::Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args.args.iter().map(|a| a.to_array(rows)).collect::<datafusion::common::Result<Vec<ArrayRef>>>()?;
        let out = Arc::new(Schema::new(vec![Field::new("result", self.returns.clone(), true)]));
        // An IMMUTABLE or STABLE function called per row gets each distinct argument once
        // (`geocode(city)` over a million rows of a thousand cities: a thousand calls), and its
        // answers go back to every row that had them.
        // (a function whose answers are kept is asked each distinct argument once, vectorized or not)
        let cache = self.routine.with.cache;
        let once = (self.routine.cacheable() && !self.routine.with.vectorized || cache.is_some()) && rows > 1;
        let (arrays, back) = if once { crate::rules::links::distinct(arrays, rows)? } else { (arrays, None) };
        let asked = back.as_ref().map_or(rows, |(n, _)| *n);
        let go = async {
            // Answers kept from earlier calls, and the rows still to ask for.
            let keys = match cache {
                Some(_) => keys(&self.name, &self.routine, &arrays, asked)?,
                None => vec![],
            };
            let kept: Vec<Option<ArrayRef>> = keys.iter().map(|k| self.answers.0.lock().unwrap().value(k)).collect();
            let missing: Vec<u32> = (0..asked as u32).filter(|&i| kept.get(i as usize).is_none_or(Option::is_none)).collect();
            let arrays = match missing.len() == asked {
                true => arrays,
                false => {
                    let picked = datafusion::arrow::array::UInt32Array::from(missing.clone());
                    arrays.iter().map(|a| datafusion::arrow::compute::take(a, &picked, None)).collect::<Result<Vec<_>, _>>()?
                }
            };
            let column = match missing.is_empty() {
                true => datafusion::arrow::array::new_empty_array(&self.returns),
                false => {
                    let answers = ask(&self.workers, &self.name, &self.routine, false, self.shows, batch(&self.routine, arrays, missing.len())?, out.clone()).await?;
                    datafusion::arrow::compute::concat(&answers.iter().map(|b| b.column(0).as_ref()).collect::<Vec<_>>())?
                }
            };
            anyhow::ensure!(column.len() == missing.len(), "{} values back for {} rows", column.len(), missing.len());
            let column = match cache {
                Some(secs) => {
                    let mut answers = self.answers.0.lock().unwrap();
                    for (at, &i) in missing.iter().enumerate() {
                        answers.keep(keys[i as usize].clone(), Kept::Value(datafusion::arrow::compute::take(&column, &datafusion::arrow::array::UInt32Array::from(vec![at as u32]), None)?), secs);
                    }
                    // Each row's answer: kept (a one-row array of its own) or just asked for.
                    let mut sources: Vec<&dyn datafusion::arrow::array::Array> = vec![column.as_ref()];
                    let (mut at, mut pick) = (0, Vec::with_capacity(asked));
                    for k in &kept {
                        pick.push(match k {
                            Some(v) => {
                                sources.push(v.as_ref());
                                (sources.len() - 1, 0)
                            }
                            None => {
                                at += 1;
                                (0, at - 1)
                            }
                        });
                    }
                    datafusion::arrow::compute::interleave(&sources, &pick)?
                }
                None => column,
            };
            anyhow::Ok(match &back {
                Some((_, rows)) => datafusion::arrow::compute::take(&column, rows, None)?,
                None => column,
            })
        };
        Ok(ColumnarValue::Array(go.await.map_err(crate::codes::for_datafusion)?)) // (its SQLSTATE kept: a Python function's own error is 38000)
    }
}

/// A Python table function, as DataFusion calls it: its arguments' values, then its rows.
#[derive(Debug)]
struct TableFn {
    name: String,
    routine: Arc<Routine>,
    args: Vec<Option<DataType>>,
    schema: SchemaRef,
    answers: Arc<Answered>, // (its lake's)
    workers: Arc<crate::python::Workers>, // (its lake's)
    shows: bool, // (the statement's caller may see the code: `ask`)
}

impl TableFunctionImpl for TableFn {
    fn call(&self, args: &[Expr]) -> datafusion::common::Result<Arc<dyn TableProvider>> {
        use datafusion::optimizer::simplify_expressions::ExprSimplifier;
        let simplifier = ExprSimplifier::new(datafusion::logical_expr::simplify::SimplifyContext::builder().with_current_time().build());
        let mut values = vec![];
        for (i, a) in args.iter().enumerate() {
            let v = match simplifier.simplify(crate::optimize::whole_literals(a.clone())?)? { // (an argument's `1e15` is the whole number, as in a planned query)
                Expr::Literal(v, _) => v,
                e => return plan_err!("{}: its arguments are values (worked out once), not {e}", self.name),
            };
            values.push(match self.args.get(i).cloned().flatten() {
                Some(t) if v.data_type() != t && !is_address(&t) => v.cast_to(&t)?, // (a text for an INET: `batch`)
                _ => v,
            });
        }
        Ok(Arc::new(Called { name: self.name.clone(), routine: self.routine.clone(), values, schema: self.schema.clone(), answers: self.answers.clone(), workers: self.workers.clone(), shows: self.shows }))
    }
}

#[derive(Debug)]
struct Called {
    name: String,
    routine: Arc<Routine>,
    values: Vec<ScalarValue>,
    schema: SchemaRef,
    answers: Arc<Answered>,
    workers: Arc<crate::python::Workers>, // (its lake's)
    shows: bool,
}

#[async_trait::async_trait]
impl TableProvider for Called {
    fn schema(&self) -> SchemaRef { self.schema.clone() }
    fn table_type(&self) -> TableType { TableType::Temporary }

    async fn scan(&self, state: &dyn Session, projection: Option<&Vec<usize>>, _: &[Expr], _: Option<usize>) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let go = async {
            let arrays = self.values.iter().map(|v| v.to_array()).collect::<datafusion::common::Result<Vec<_>>>()?;
            let key = match self.routine.with.cache {
                Some(_) => keys(&self.name, &self.routine, &arrays, 1)?.pop(),
                None => None,
            };
            if let Some(rows) = key.as_ref().and_then(|k| self.answers.0.lock().unwrap().rows(k)) {
                return anyhow::Ok(rows);
            }
            let rows = ask(&self.workers, &self.name, &self.routine, true, self.shows, batch(&self.routine, arrays, 1)?, self.schema.clone()).await?;
            if let (Some(k), Some(secs)) = (key, self.routine.with.cache) {
                self.answers.0.lock().unwrap().keep(k, Kept::Rows(rows.clone()), secs);
            }
            anyhow::Ok(rows)
        };
        let rows = go.await.map_err(|e| exec_datafusion_err!("{e:#}"))?;
        MemTable::try_new(self.schema.clone(), vec![rows])?.scan(state, projection, &[], None).await
    }
}

// ---------------------------------------------------------------- answers kept (ADR-028)

/// Answers of functions made `WITH (cache = '…')`, kept by the lake whose functions they are (`Answered`): by the
/// function's definition (a replaced function never reuses an old answer) and its argument values, each for the
/// function's lifetime, within `PONDRA_FUNCTION_CACHE_MB` (256), least recently used out first. Only calls that
/// succeeded are kept. The caller isn't in the key: a function sees only its arguments.
struct Answers {
    kept: crate::ledger::ByteLru<Vec<u8>, (crate::clock::Instant, Kept)>, // (each charged its key and its answer)
}

enum Kept {
    Value(ArrayRef),       // a function's answer for one row of arguments
    Rows(Vec<RecordBatch>), // a table function's rows
}

impl Kept {
    fn size(&self) -> usize {
        match self {
            Kept::Value(a) => a.get_array_memory_size(),
            Kept::Rows(r) => r.iter().map(|b| b.get_array_memory_size()).sum(),
        }
    }
}

fn answers_bytes() -> usize { crate::env::value::<usize>("PONDRA_FUNCTION_CACHE_MB") << 20 }

/// A lake's functions' answers: the lake's state for them (`Lake::state`), charged to its line as `cache_bytes{cache="function_answers"}`
/// (11-07 audit M4).
pub(crate) struct Answered(Mutex<Answers>);

impl crate::lake_state::LakeState for Answered {
    const NAME: &'static str = "function_answers";
    const ABOUT: &'static str = "the answers of its Python functions made WITH (cache = '…'), by each function's definition and arguments";

    fn make() -> Self { Answered(Mutex::new(Answers { kept: crate::ledger::ByteLru::new(answers_bytes()) })) }

    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> { Some(self) }
}

impl std::fmt::Debug for Answered {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { write!(f, "Answered") }
}

impl crate::ledger::Charged for Answered {
    fn held(&self) -> usize { self.0.lock().unwrap_or_else(|e| e.into_inner()).kept.bytes() }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::give_back_from(&self.0, |a| &mut a.kept, bytes) }

    fn gives_back(&self) -> bool { true }

    /// Inside the whole line, unless `PONDRA_FUNCTION_CACHE_MB` gives them a budget of their own.
    fn inside(&self) -> bool { crate::env::get("PONDRA_FUNCTION_CACHE_MB").is_none() }
}

impl Answers {
    fn get(&mut self, key: &[u8]) -> Option<&Kept> {
        if self.kept.peek(key).is_some_and(|(until, _)| *until <= crate::clock::Instant::now()) {
            self.kept.pop(key);
            return None;
        }
        self.kept.get(key).map(|(_, k)| k)
    }

    fn value(&mut self, key: &[u8]) -> Option<ArrayRef> {
        match self.get(key)? {
            Kept::Value(a) => Some(a.clone()),
            Kept::Rows(_) => None,
        }
    }

    fn rows(&mut self, key: &[u8]) -> Option<Vec<RecordBatch>> {
        match self.get(key)? {
            Kept::Rows(r) => Some(r.clone()),
            Kept::Value(_) => None,
        }
    }

    fn keep(&mut self, key: Vec<u8>, answer: Kept, secs: u64) {
        let bytes = answer.size() + key.len();
        let _ = self.kept.put(key, (crate::clock::Instant::now() + std::time::Duration::from_secs(secs), answer), bytes);
    }
}

/// Each row's key: the function (its name and definition) and the row's argument values, with
/// their types: Arrow's row bytes of `DATE '1970-01-06'` and of `5` are the same, and Python gets a
/// date for one and a number for the other.
fn keys(name: &str, r: &Routine, arrays: &[ArrayRef], rows: usize) -> Result<Vec<Vec<u8>>> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let version = std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(), serde_json::to_vec(r)?);
    let types = arrays.iter().map(|a| a.data_type().to_string()).collect::<Vec<_>>().join(",");
    let head = format!("{name}\0{version:x}\0{types}\0").into_bytes();
    if arrays.is_empty() {
        return Ok(vec![head; rows]);
    }
    let converted = RowConverter::new(arrays.iter().map(|a| SortField::new(a.data_type().clone())).collect())?.convert_columns(arrays)?;
    Ok((0..rows).map(|i| [head.as_slice(), converted.row(i).data()].concat()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A function's answers are its lake's state (`lake_state.rs`, invariant 301): made once a lake, never another lake's, so
    /// two lakes in one process with the same function, called with the same arguments, keep their own, and the line
    /// counts what the lake that kept one holds.
    #[tokio::test]
    async fn each_lake_keeps_its_own_functions_answers() -> Result<()> {
        use crate::ledger::Charged;
        let open = || async { Lake::open(&format!("memory://answers-{}", uuid::Uuid::new_v4().simple()), true, false, crate::node_state::NodeState::unhosted()).await };
        let (a, b) = (open().await?, open().await?);
        let (kept, other) = (a.state::<Answered>()?, b.state::<Answered>()?);
        assert!(Arc::ptr_eq(&kept, &a.state::<Answered>()?) && !Arc::ptr_eq(&kept, &other), "one a lake, its own");
        let r: Routine = serde_json::from_value(json!({"kind": "macro", "params": [], "body": "return 1", "language": "python"}))?;
        let arrays: Vec<ArrayRef> = vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![7]))];
        let key = keys("f", &r, &arrays, 1)?.remove(0);
        kept.0.lock().unwrap().keep(key.clone(), Kept::Value(arrays[0].clone()), 60);
        assert!(kept.0.lock().unwrap().value(&key).is_some(), "lake a keeps its answer");
        assert!(other.0.lock().unwrap().value(&key).is_none(), "lake b, with the same function and arguments, doesn't have it");
        assert!(kept.held() > 0 && other.held() == 0);
        assert!(a.ledger().expect("a lake's line").held_by_name().iter().any(|(name, bytes)| *name == "function_answers" && *bytes > 0), "on the lake's line, by its name");
        Ok(())
    }
}
