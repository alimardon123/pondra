//! `last_commit()`, the commit a statement reads the lake as of; `last_commit('t')`, table `t`'s newest commit at that one, a
//! deletion's too; and `last_commit_at('t')`, when that was. A reader keeps the first and goes on from it: a change after it is
//! one its statement didn't read, and no other is. `max(_version)` misses a deletion, and reads the table.
//!
//! - **One statement, one commit**: it is the end `query::session_reading` fixed for every table the statement reads (`Told`), a
//!   transaction's snapshot in one, never the lake's newest at the moment a row is worked out.
//! - **A table's**: the newest its files hold (`TableMeta::rows_at`: a fold says the last commit that had rows of the table) or
//!   the log names after them, of the table and of its deleted rows (`sys::deleted`). 0 for a table nothing was written to, from
//!   where a reader reads it whole.
//! - **A call with no name, or with a name written out, is its value before the statement is planned further** (`Written`), so a
//!   filter by it skips files as a number does, and it may stand anywhere. A name worked out for each row (`last_commit(name)`)
//!   is asked for as the row is.

use crate::optimize::{expr_up, named_exprs, plans_typed};
use crate::store::{seg_key, table_key, Lake, Segment, TableMeta};
use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{exec_err, Result as DfResult, ScalarValue};
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::{ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, OnceLock};

const NAMES: [&str; 2] = ["last_commit", "last_commit_at"];

/// A table's newest commit and when it was, in microseconds: None where its record and the log no longer say.
type Newest = (u64, Option<i64>);

/// What a statement's calls answer by: the commit it reads as of, once that is fixed, and the newest commits of the tables its
/// text names in them.
#[derive(Default)]
struct Told {
    upto: OnceLock<u64>,
    named: OnceLock<HashMap<String, Newest>>,
}

/// The functions `calls` asks for, in the statement's session `ctx` (`engine::Tier::Mentioned`).
pub(crate) fn add(lake: &Lake, ctx: &SessionContext, calls: &crate::engine::Calls<'_>) {
    if !NAMES.iter().any(|n| calls.wants(ctx, n)) {
        return;
    }
    let told = Arc::new(Told::default());
    ctx.state_ref().write().config_mut().set_extension(told.clone());
    let scope = crate::rights::Scope::of_session(ctx.state_ref().read().config());
    let name = || TypeSignature::String(1);
    for (at, signature) in [(false, Signature::one_of(vec![TypeSignature::Nullary, name()], Volatility::Volatile)), (true, Signature::new(name(), Volatility::Volatile))] {
        let one = LastCommit { lake: lake.arc(), told: told.clone(), scope: scope.clone(), session: crate::temp::here(), at, signature };
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(one)).into_scalar_udf());
    }
    if NAMES.iter().any(|n| (calls.named)(n)) {
        ctx.add_analyzer_rule(Arc::new(Written(told))); // (one that may only list them, or call one its text doesn't show, walks no plan for them)
    }
}

/// Does the statement of `ctx` call one of them, or may it (`add`)?
pub(crate) fn asked(ctx: &SessionContext) -> bool { ctx.state_ref().read().config().get_extension::<Told>().is_some() }

/// The statement of `ctx`, whose text and views are `text`, reads the lake as of commit `upto`: what its calls answer by. A name
/// that is no table's stays a call, which refuses it where it is asked.
pub(crate) async fn fixed(lake: &Lake, ctx: &SessionContext, upto: u64, text: &str, scope: &crate::rights::Scope) {
    static CALL: crate::text::Look = crate::text::Look::new(&["last_commit"], || regex::Regex::new(r"(?i)\blast_commit(?:_at)?\s*\(\s*'((?:[^']|'')*)'\s*\)").expect("a regex"));
    let Some(told) = ctx.state_ref().read().config().get_extension::<Told>() else { return };
    let _ = told.upto.set(upto);
    let names: BTreeSet<String> = CALL.captures_iter(text).map(|c| c[1].replace("''", "'")).collect();
    let mut named = HashMap::new();
    for n in names {
        if let Ok(found) = of_table(lake, &n, upto, scope).await {
            named.insert(n, found);
        }
    }
    let _ = told.named.set(named);
}

/// The newest commit at or before `upto` of the table that `text` names as SQL does, on the session's path.
async fn of_table(lake: &Lake, text: &str, upto: u64, scope: &crate::rights::Scope) -> Result<Newest> {
    let said = crate::text::object_of(&crate::path::table(lake, text, scope).await?);
    anyhow::ensure!(!crate::temp::tabled(&said), crate::codes::coded("0A000", format!("{said} is a temporary table: its rows are its session's, in no commit. Make it a table of the lake to ask this of it")));
    let (other, name) = crate::ddl::resolve(lake, &said).await?;
    anyhow::ensure!(other.is_none(), crate::codes::coded("0A000", format!("{said} is another lake's table, and that lake numbers its commits itself: open that lake to ask this of it")));
    let missing = || crate::codes::coded("42P01", format!("no table {name}"));
    anyhow::ensure!(scope.knows_named(&name), missing());
    anyhow::ensure!(scope.sees_named(&name), crate::codes::coded("42501", format!("permission denied for table {name}")));
    match crate::txn::own_in(lake, &name) {
        Some(None) => Err(missing()), // (its transaction dropped it)
        own => Ok(newest(lake, crate::txn::stored_as(lake, &name).as_deref().unwrap_or(&name), upto).await?.or(own.map(|_| (0, None))).ok_or_else(missing)?),
    }
}

/// The newest commit at or before `upto` of `lake`'s table `name`, with its deletions': None where the lake has no such table.
async fn newest(lake: &Lake, name: &str, upto: u64) -> Result<Option<Newest>> {
    let Some(meta) = lake.table_meta_if(name).await? else {
        let view = lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(name)).await?.is_some();
        anyhow::ensure!(!view, crate::codes::coded("42809", format!("{name} is a view, which keeps no rows: ask for the tables it reads")));
        return Ok(None);
    };
    if let Some(format) = meta.kept_by() {
        return Err(crate::codes::coded("0A000", format!("{name} is kept as {format} outside this lake: its writes are no commits here")));
    }
    let gone = crate::sys::deleted(name);
    let mut last = (0, None);
    for (name, meta) in [(name, Some(meta)), (&gone, lake.cat.meta(&table_key(&gone)).await?)] {
        let Some(meta) = meta else { continue };
        last = last.max(newest_of(lake, name, &meta, upto).await?);
    }
    Ok(Some(last))
}

/// The newest commit at or before `upto` with rows of the one entry `name`, `meta`.
///
/// Where the lake can't tell it any more, it says a later one, and never an earlier: who goes on from there misses nothing, as the
/// statement has read every commit up to `upto`.
async fn newest_of(lake: &Lake, name: &str, meta: &TableMeta, upto: u64) -> Result<Newest> {
    let filed = match meta.rows_at {
        0 if !meta.files.is_empty() || meta.sealed.is_some() => meta.tiered, // (a release that didn't say it folded them)
        n => n,
    };
    // (its files took rows of a commit after `upto`: those before are asked of the log, and may have left it)
    let after = if filed <= upto { meta.tiered.max(filed) } else { 0 }.max(meta.begins());
    let logged = lake.cat.segments_naming(name, after, &seg_key(upto + 1)).await?;
    let holds = |s: &Segment| s.files.contains_key(name) || s.parts.get(name).is_some_and(|p| p.iter().any(|x| x.2 > 0));
    if let Some((key, s)) = logged.iter().rfind(|(_, s)| holds(s)) {
        return Ok((key[2..].parse()?, Some(s.ts_ms as i64 * 1000)));
    }
    let n = filed.min(upto);
    let ms = match n == meta.rows_at && meta.rows_ms > 0 {
        true => Some(meta.rows_ms),
        false if n == 0 => None,
        false => lake.cat.get::<Segment>(&seg_key(n)).await?.map(|s| s.ts_ms),
    };
    // (a table made whole, by CREATE TABLE … AS or a clone, took its place after its rows' commit)
    let (n, ms) = match meta.made {
        Some((made, at)) if n > 0 && n < made && made <= upto => (made, Some(at)),
        _ => (n, ms),
    };
    Ok((n, ms.map(|ms| ms as i64 * 1000)))
}

/// `last_commit`, or `last_commit_at` (`at`).
#[derive(Clone)]
struct LastCommit {
    lake: Arc<Lake>,
    told: Arc<Told>,
    scope: crate::rights::Scope,
    session: Option<crate::temp::Named>,
    at: bool,
    signature: Signature,
}

impl std::fmt::Debug for LastCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str(self.name()) }
}
impl PartialEq for LastCommit {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.told, &other.told) && self.at == other.at }
}
impl Eq for LastCommit {}
impl std::hash::Hash for LastCommit {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.at.hash(h) }
}

impl ScalarUDFImpl for LastCommit {
    fn name(&self) -> &str { NAMES[self.at as usize] }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> { Ok(if self.at { crate::row_stamps::time() } else { DataType::Int64 }) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for LastCommit {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let upto = *self.told.upto.get_or_init(|| self.lake.visible());
        let Some(arg) = args.args.first() else { return Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(upto as i64)))) };
        let names = datafusion::arrow::compute::cast(&arg.to_array(args.number_rows)?, &DataType::Utf8)?;
        let names = names.as_string::<i32>();
        let mut asked: HashMap<&str, Newest> = HashMap::new(); // (each name once for a batch)
        for n in names.iter().flatten() {
            if !asked.contains_key(n) {
                let found = crate::temp::SESSION.scope(self.session.clone(), of_table(&self.lake, n, upto, &self.scope)).await.map_err(crate::codes::for_datafusion)?;
                asked.insert(n, found);
            }
        }
        let each = names.iter().map(|n| n.map(|n| asked[n]));
        let out: ArrayRef = match self.at {
            true => Arc::new(each.map(|x| x.and_then(|x| x.1)).collect::<TimestampMicrosecondArray>().with_timezone("UTC")),
            false => Arc::new(each.map(|x| x.map(|x| x.0 as i64)).collect::<Int64Array>()),
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// Puts the value in place of each call `Told` knows the answer of: the statement's own commit, and a table's named in its text.
struct Written(Arc<Told>);

impl std::fmt::Debug for Written {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str(self.name()) }
}

impl Written {
    fn value(&self, e: &Expr) -> Option<ScalarValue> {
        let Expr::ScalarFunction(f) = e else { return None };
        let at = NAMES.iter().position(|n| *n == f.func.name())?;
        let Some(name) = f.args.first() else { return Some(ScalarValue::Int64(Some(*self.0.upto.get()? as i64))) };
        let Expr::Literal(name, _) = name else { return None };
        let (n, ms) = self.0.named.get()?.get(name.try_as_str()??)?;
        Some(match at {
            0 => ScalarValue::Int64(Some(*n as i64)),
            _ => ScalarValue::TimestampMicrosecond(*ms, Some("UTC".into())),
        })
    }
}

impl AnalyzerRule for Written {
    fn name(&self) -> &str { "pondra_last_commit" }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        let mut one = |e: Expr| Ok(match self.value(&e) {
            Some(v) => Transformed::yes(Expr::Literal(v, None)),
            None => Transformed::no(e),
        });
        Ok(plans_typed(plan, &mut |p| named_exprs(p, &mut |e| expr_up(e, &mut one)))?.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a table's entry says once the log let its commits go: its newest one and when it was; the statement's own end where its files
    /// took rows of a later one meanwhile, or where a table was put in its place after its rows; what is folded, for an entry that didn't
    /// say it. Never one before the newest change, which a reader would miss.
    #[tokio::test]
    async fn an_entry_says_no_commit_before_its_tables_newest() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-last-commit-{}", uuid::Uuid::new_v4().simple()));
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let file = || vec![crate::store::DataFile { rows: 1, ..Default::default() }];
        let of = async |upto: u64, change: &dyn Fn(&mut TableMeta)| {
            let mut meta = TableMeta::with_columns(vec![]);
            meta.files = file();
            change(&mut meta);
            newest_of(&lake, "t", &meta, upto).await
        };
        assert_eq!(of(9, &|m| m.files.clear()).await?, (0, None), "nothing written");
        assert_eq!(of(9, &|m| _ = m.takes_rows(5, 70)).await?, (5, Some(70_000)));
        assert_eq!(of(9, &|m| m.rows_at = 5).await?, (5, None), "written by a release that doesn't say when");
        assert_eq!(of(9, &|m| m.tiered = 6).await?, (6, None), "or up to where");
        assert_eq!(of(4, &|m| _ = m.takes_rows(5, 70)).await?, (4, None), "rows since the snapshot, those before no longer in the log");
        let made = |m: &mut TableMeta| (m.made, _) = (Some((7, 90)), m.takes_rows(5, 70));
        assert_eq!(of(9, &made).await?, (7, Some(90_000)), "filled at 5, in its place since 7");
        assert_eq!(of(6, &made).await?, (5, Some(70_000)), "read before that");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
