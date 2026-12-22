//! Sequences and identity columns (round 34). `CREATE SEQUENCE s` keeps a counter in the catalog
//! (`sq/{name}`), and only the leader's sequencer moves it: `nextval('s')` takes a block of values
//! in the sequencer's next commit, durable before any is handed out, and hands them out on its own
//! node. So a busy column costs the leader a commit now and then, not a request a row: a node's
//! blocks double while they run out within a second (a key many rows take is then written about
//! once a second), and halve again when they last a minute. Values from one node come in order;
//! the nodes' interleave; a node that stops loses the rest of its block, a gap, as Postgres's
//! `CACHE` leaves one.
//!
//! An identity column (`GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY`, `serial`, MySQL's
//! `AUTO_INCREMENT`, Snowflake's `IDENTITY(1, 1)` and `AUTOINCREMENT`) is a sequence its column
//! owns, as in Postgres: `DEFAULT nextval('{table}_{column}_seq')` and NOT NULL, made with the
//! table and gone with it (`DROP TABLE … PURGE`; a table kept to be undropped keeps it, under
//! another name once its own is wanted, `make_way`), and not an object of its own. `ALWAYS` refuses a value given for it, and an UPDATE of it.
use crate::log::Ack;
use crate::store::{Lake, TableMeta};
use crate::write::Stmt;
use anyhow::{bail, ensure, Context};
use datafusion::arrow::array::{Array, AsArray, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result as DfResult};
use datafusion::logical_expr::{async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl}, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::sync::Arc;
use crate::clock::Instant;
use std::time::Duration;

// (the statement-side parts of an identity column and its options: `rules/create.rs`, which the page reads too)
pub use crate::rules::create::{in_order, options_sql, serial_type, shape, Identity, Opt, Shape};
pub use crate::sequencer::{key, Op, Sequence};

type Result<T> = anyhow::Result<T>;

/// The options a `CREATE SEQUENCE` statement declares, or None when it isn't one (an apply compares them).
pub fn declared(sql: &str) -> Option<Vec<Opt>> {
    match read(&mut crate::words::Words::of(sql)?).ok() {
        Some(Stmt::Ddl(mut d)) => match d.pop() {
            Some(crate::ddl::Ddl::Sequence(Change::Create { declared, .. })) => Some(declared),
            _ => None,
        },
        _ => None,
    }
}

/// `CREATE SEQUENCE` again, as declared.
pub fn create_sql(name: &str, s: &Sequence) -> String {
    let options = options_sql(&s.declared);
    format!("CREATE SEQUENCE {name}{}{options}", if options.is_empty() { "" } else { " " })
}

// ---------------------------------------------------------------- statements

#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Create { name: String, declared: Vec<Opt>, replace: bool, if_not_exists: bool },
    Alter { name: String, declared: Vec<Opt>, restart: Option<Option<i64>>, rename: Option<String>, if_exists: bool },
    Drop { names: Vec<String>, if_exists: bool },
}

/// `CREATE [OR REPLACE] SEQUENCE`, `ALTER SEQUENCE` and `DROP SEQUENCE`, by their words: the statements section's
/// entries' reader (`core_statements.rs`, step 8 PR 8c).
pub(crate) fn read(w: &mut crate::words::Words) -> anyhow::Result<Stmt> {
    use crate::ddl::Ddl;
    let invalid = |e: anyhow::Error| Stmt::Invalid(format!("{e:#}"));
    let verb = w.next().map(|x| x.word()).unwrap_or_default();
    if verb == "drop" {
        let read = |w: &mut crate::words::Words| -> anyhow::Result<Change> {
            w.expect("sequence")?;
            let if_exists = w.is("if") && {
                w.expect("exists")?;
                true
            };
            let names = w.names()?;
            let _ = w.is("cascade") || w.is("restrict"); // (as the parser reads them, and drops them)
            w.done()?;
            Ok(Change::Drop { names, if_exists })
        };
        return Ok(match read(w) {
            Ok(c) => Stmt::Ddl(vec![Ddl::Sequence(c)]),
            Err(_) => Stmt::Invalid("DROP SEQUENCE [IF EXISTS] name [, …]".into()),
        });
    }
    if verb == "alter" {
        w.expect("sequence")?;
        let if_exists = w.is("if") && {
            w.expect("exists")?;
            true
        };
        let name = w.name()?;
        let mut renamed = w.clone();
        if renamed.is("rename") && renamed.is("to") {
            if let Ok(to) = renamed.name() {
                if renamed.done().is_ok() {
                    return Ok(Stmt::Ddl(vec![Ddl::Sequence(Change::Alter { name, declared: vec![], restart: None, rename: Some(to), if_exists })]));
                }
            }
        }
        return Ok(match crate::rules::create::options_in(w.rest_upper(), true) {
            Ok((declared, None)) if declared.is_empty() => {
                Stmt::Invalid(format!("ALTER SEQUENCE {name}: what to change (RESTART [WITH n], INCREMENT BY n, MINVALUE n, MAXVALUE n, START WITH n, CACHE n, [NO] CYCLE, AS type, RENAME TO name)"))
            }
            Ok((declared, restart)) => Stmt::Ddl(vec![Ddl::Sequence(Change::Alter { name, declared, restart, rename: None, if_exists })]),
            Err(e) => invalid(e),
        });
    }
    let replace = w.is("or") && {
        w.expect("replace")?;
        true
    };
    w.expect("sequence")?;
    let if_not_exists = w.is("if") && {
        w.expect_all(&["not", "exists"])?;
        true
    };
    let name = w.name()?;
    Ok(match crate::rules::create::options_in(w.rest_upper(), false) {
        _ if replace && if_not_exists => Stmt::Invalid("CREATE OR REPLACE SEQUENCE … IF NOT EXISTS: one or the other".into()),
        Ok((declared, _)) => Stmt::Ddl(vec![Ddl::Sequence(Change::Create { name, declared, replace, if_not_exists })]),
        Err(e) => invalid(e),
    })
}

pub use crate::text::object_of;

/// Leader: carry one out (under the lake's lock); the counters move in the sequencer (`Held`).
pub async fn apply(lake: &Lake, c: Change) -> Result<Value> {
    match c {
        Change::Create { name, declared, replace, if_not_exists } => {
            let name = crate::ddl::new_name(lake, &name).await?;
            make_way(lake, &name).await?;
            if let Some(s) = lake.cat.get::<Sequence>(&key(&name)).await? {
                if if_not_exists {
                    return Ok(j!({"sequence": name, "exists": true}));
                }
                ensure!(replace, "relation \"{name}\" already exists (CREATE OR REPLACE SEQUENCE, or IF NOT EXISTS)");
                ensure!(s.owned.is_none(), "sequence {name} numbers {}: it goes with its table", s.owned.unwrap_or_default());
            }
            ensure!(!relation(lake, &name).await?, "relation \"{name}\" already exists: a table or view has the name");
            submit(lake, Op::Make { name: name.clone(), declared, owned: None }).await?;
            Ok(j!({"sequence": name}))
        }
        Change::Alter { name, declared, restart, rename, if_exists } => {
            let Some((name, s)) = find(lake, &name).await? else {
                ensure!(if_exists, "relation \"{name}\" does not exist");
                return Ok(j!({"sequence": name, "exists": false}));
            };
            if let Some(to) = rename {
                ensure!(s.owned.is_none(), "sequence {name} numbers {}: it is named with its table", s.owned.unwrap_or_default());
                if let Some(c) = used_by(lake, &name).await? {
                    bail!("cannot rename sequence {name}: {c} takes its DEFAULT from it by name");
                }
                let to = crate::ddl::new_name(lake, &to).await?;
                ensure!(!relation(lake, &to).await? && lake.cat.get::<Sequence>(&key(&to)).await?.is_none(), "relation \"{to}\" already exists");
                submit(lake, Op::Rename { name: name.clone(), to: to.clone() }).await?;
                return Ok(j!({"sequence": name, "renamed": to}));
            }
            let all = [s.declared.clone(), declared.clone()].concat();
            let shape = shape(&all)?;
            if let Some(Some(n)) = restart {
                ensure!((shape.min..=shape.max).contains(&n), "RESTART value ({n}) must be between MINVALUE ({}) and MAXVALUE ({})", shape.min, shape.max);
            }
            submit(lake, Op::Alter { name: name.clone(), declared, restart }).await?;
            Ok(j!({"sequence": name, "altered": true}))
        }
        Change::Drop { names, if_exists } => {
            let mut dropped = vec![];
            for n in names {
                match find(lake, &n).await? {
                    Some((name, s)) => {
                        ensure!(s.owned.is_none(), "sequence {name} numbers {}: it goes with its table (DROP TABLE … PURGE)", s.owned.unwrap_or_default());
                        if let Some(c) = used_by(lake, &name).await? {
                            bail!("cannot drop sequence {name}: {c} takes its DEFAULT from it");
                        }
                        submit(lake, Op::Drop { name: name.clone() }).await?;
                        dropped.push(name);
                    }
                    None => ensure!(if_exists, "relation \"{n}\" does not exist"),
                }
            }
            Ok(j!({"sequence": dropped.join(", "), "dropped": !dropped.is_empty()}))
        }
    }
}

/// A table, view or index of that name?
async fn relation(lake: &Lake, name: &str) -> Result<bool> {
    Ok(lake.cat.get::<Value>(&crate::store::table_key(name)).await?.is_some() || lake.cat.get::<Value>(&crate::ddl::query_key(name)).await?.is_some() || lake.cat.get::<Value>(&crate::index::key(name)).await?.is_some())
}

/// The sequence a name resolves to in this lake.
async fn find(lake: &Lake, name: &str) -> Result<Option<(String, Sequence)>> {
    let (other, local) = crate::ddl::resolve(lake, name).await?;
    ensure!(other.is_none(), "{name} is an attached lake's sequence: use it from a node of that lake");
    Ok(lake.cat.get::<Sequence>(&key(&local)).await?.map(|s| (local, s)))
}

/// Refused while the table a sequence went with is not live (dropped and kept for UNDROP, or gone):
/// Postgres drops a SERIAL's sequence with its table, so its values stop with it (42P01). A table
/// renamed keeps its sequence's name, and a clone shares it, so a live table that names the sequence
/// (as an identity or a default) keeps it going. Checked where values are taken (`next`, `set`,
/// `currval`), so `DROP SEQUENCE IF EXISTS` still finds it as it is.
async fn gone_with(lake: &Lake, name: &str, s: &Sequence) -> Result<()> {
    match table_gone(lake, name, s).await? {
        // (Postgres's own words for a missing relation: through `currval`'s UDF the typed code is lost, and
        // `codes::by_words` reads "relation … does not exist" as 42P01 everywhere)
        Some(table) => Err(crate::codes::coded("42P01", format!("relation \"{name}\" does not exist: it went with table {table}; UNDROP TABLE {table} brings both back"))),
        None => Ok(()),
    }
}

/// The table the sequence `name` went with, where that one is not live and no live table takes values from it (`gone_with`).
async fn table_gone<'s>(lake: &Lake, name: &str, s: &'s Sequence) -> Result<Option<&'s str>> {
    let Some((table, _)) = s.owned.as_deref().and_then(|o| o.rsplit_once('.')) else { return Ok(None) };
    if lake.cat.get::<TableMeta>(&crate::store::table_key(table)).await?.is_some() {
        return Ok(None);
    }
    for (_, m) in crate::store::TABLES.all(&lake.cat).await? {
        if m.list().columns.iter().filter_map(|c| c.identity.as_ref()).any(|i| i.sequence == name) {
            return Ok(None);
        }
    }
    Ok(used_by(lake, name).await?.is_none().then_some(table))
}

/// The name `name` freed where only a dropped table's sequence has it (leader): in Postgres that one went with its table, so a
/// table made again under the name counts in `{table}_{column}_seq` again, from its start. Kept for UNDROP, it takes the first
/// free `…_seq1`, `…_seq2`, and the dropped tables that count in it say so first: a stop between the two is mended when the
/// name is next asked for. One read where nothing has the name.
async fn make_way(lake: &Lake, name: &str) -> Result<()> {
    let Some(s) = lake.cat.get::<Sequence>(&key(name)).await? else { return Ok(()) };
    if table_gone(lake, name, &s).await?.is_none() {
        return Ok(());
    }
    let to = free(lake, name, 1).await?;
    let default = crate::rules::create::identity_default(&to);
    let dropped = crate::records::Of::<crate::ddl::Dropped>::new("dt/");
    let mut kept = vec![];
    for (at, mut d) in dropped.all(&lake.cat).await? {
        if d.meta.renumber(name, &to, &default) {
            kept.push(dropped.put(&at, &d));
        }
    }
    if !kept.is_empty() {
        lake.cat.commit(kept, &[]).await?;
    }
    submit(lake, Op::Rename { name: name.to_string(), to }).await?;
    Ok(())
}

/// The first of `base`, `{base}1`, `{base}2`…, from the `from`th on, that no relation or sequence has.
async fn free(lake: &Lake, base: &str, from: usize) -> Result<String> {
    for i in from.. {
        let name = if i == 0 { base.to_string() } else { format!("{base}{i}") };
        if !relation(lake, &name).await? && lake.cat.get::<Sequence>(&key(&name)).await?.is_none() {
            return Ok(name);
        }
    }
    unreachable!("a free name")
}

/// An identity column's sequence, made with its table (leader): `{table}_{column}_seq`, or the
/// first `…_seq1`, `…_seq2` no relation or live table's sequence has. Its name, for the column's default.
pub async fn owned(lake: &Lake, table: &str, column: &str, declared: Vec<Opt>) -> Result<String> {
    let base = crate::rules::create::identity_sequence(table, column);
    make_way(lake, &base).await?;
    let name = free(lake, &base, 0).await?;
    submit(lake, Op::Make { name: name.clone(), declared, owned: Some(format!("{table}.{column}")) }).await?;
    Ok(name)
}

/// The sequences a table's identity columns own, dropped with it (leader). A clone shares its
/// source's sequence, so one a table still numbers by (live, or kept to be undropped) stays.
pub async fn drop_owned(lake: &Lake, meta: &TableMeta) -> Result<()> {
    let owned: Vec<&Identity> = meta.list().columns.iter().filter_map(|c| c.identity.as_ref()).collect();
    if owned.is_empty() {
        return Ok(());
    }
    let numbered = |t: &TableMeta| t.list().columns.iter().filter_map(|c| Some(c.identity.as_ref()?.sequence.clone())).collect::<Vec<_>>();
    let mut used: std::collections::HashSet<String> = Default::default();
    for (_, t) in crate::store::TABLES.all(&lake.cat).await? {
        used.extend(numbered(&t));
    }
    for (_, d) in crate::ddl::dropped(lake).await? {
        used.extend(numbered(&d.meta));
    }
    for i in owned {
        if !used.contains(&i.sequence) && lake.cat.get::<Sequence>(&key(&i.sequence)).await?.is_some_and(|s| s.owned.is_some()) {
            submit(lake, Op::Drop { name: i.sequence.clone() }).await?;
        }
    }
    Ok(())
}

/// Does `sql` call `nextval` or `setval`? (A materialized view can't: its fill and every write
/// would number its rows again.)
pub fn calls(sql: &str) -> bool {
    static WORDS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\b(nextval|setval)\s*\(").expect("a regex"));
    WORDS.is_match(sql)
}

static NAMED: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\bnextval\s*\(\s*'((?:[^']|'')*)'\s*\)").expect("a regex"));

/// `nextval('s')` in a default: the names it takes values from.
fn named(expr: &str) -> Vec<String> { NAMED.captures_iter(expr).map(|c| object_of(&c[1].replace("''", "'"))).collect() }

/// `INSERT … VALUES` whose defaults take sequences' values: `defaults` are the defaults its rows
/// take, in order. DataFusion plans a `VALUES` with a call in it as one-row projections run at
/// once, so the values are taken here, in the rows' order, and written in as numbers (`put`).
pub async fn taken(lake: &Lake, defaults: &[String], scope: &crate::rights::Scope) -> Result<HashMap<String, std::collections::VecDeque<i64>>> {
    let mut wanted: Vec<(String, usize)> = vec![];
    for name in defaults.iter().flat_map(|d| named(d)) {
        match wanted.iter_mut().find(|(n, _)| *n == name) {
            Some((_, k)) => *k += 1,
            None => wanted.push((name, 1)),
        }
    }
    let mut out = HashMap::new();
    for (name, n) in wanted {
        out.insert(name.clone(), next(lake, &name, n, scope).await?.into());
    }
    Ok(out)
}

/// A default with each `nextval('s')` replaced by the next value taken for it.
pub fn put(expr: &str, taken: &mut HashMap<String, std::collections::VecDeque<i64>>) -> String {
    NAMED.replace_all(expr, |c: &regex::Captures| match taken.get_mut(&object_of(&c[1].replace("''", "'"))).and_then(|q| q.pop_front()) {
        Some(v) => v.to_string(),
        None => c[0].to_string(),
    }).into_owned()
}

/// The sequences a default names are there: a table isn't made over a missing one.
pub async fn named_exist(lake: &Lake, expr: &str) -> Result<()> {
    ensure!(!regex::Regex::new(r"(?i)\bsetval\s*\(").expect("a regex").is_match(expr), "DEFAULT {expr}: a default may take a sequence's next value, not set it");
    for name in named(expr) {
        ensure!(find(lake, &name).await?.is_some(), "relation \"{name}\" does not exist (CREATE SEQUENCE {name} first)");
    }
    Ok(())
}

/// A table's column whose default takes values from the sequence (`table.column`), if one does.
async fn used_by(lake: &Lake, name: &str) -> Result<Option<String>> {
    for (table, m) in crate::store::TABLES.all(&lake.cat).await? {
        if let Some(c) = m.list().columns.iter().find(|c| c.identity.is_none() && c.default.as_ref().is_some_and(|e| named(e).iter().any(|n| n == name))) {
            return Ok(Some(format!("{table}.{}", c.name)));
        }
    }
    Ok(None)
}

// ---------------------------------------------------------------- the sequencer's side

/// Ask the sequencer (this lake's leader's): its ack.
async fn submit(lake: &Lake, op: Op) -> Result<Ack> {
    let to = match lake.to.get() {
        Some(to) => to.clone(),
        None => {
            // (`pondra sql` without a node: the leader that is there, if any)
            let t = crate::terms::latest(&lake.store).await?.filter(|t| !t.addr.is_empty()).context("a sequence's values come from the lake's leader, and none is running: start a node (pondra serve)")?;
            crate::log::To::leader(lake, t.addr)
        }
    };
    to.sequence(op).await
}

// ---------------------------------------------------------------- each node's blocks

/// A block of values this node hands out: `left` more from `next` on, `step` apart.
#[derive(Default)]
pub struct Block {
    version: u64,
    next: i64,
    left: u64,
    step: i64,
    size: u64,
    at: Option<Instant>,
}

/// The sequences' blocks this node hands out on a lake (`next`), by sequence: a lake's state.
#[derive(Default)]
pub struct Blocks(tokio::sync::Mutex<HashMap<String, Block>>);

impl crate::lake_state::LakeState for Blocks {
    const NAME: &'static str = "sequence_blocks";
    const ABOUT: &'static str = "the sequences' values this node hands out, a block of each reserved from the leader";

    fn make() -> Self { Blocks::default() }
}

const FIRST: u64 = 32; // a node's first block (CACHE asks for more)
const MOST: u64 = 1 << 20;

/// `n` values of the sequence `name` for this node's rows, in order.
pub async fn next(lake: &Lake, name: &str, n: usize, scope: &crate::rights::Scope) -> Result<Vec<i64>> {
    let (name, s) = find(lake, name).await?.ok_or_else(|| crate::codes::coded("42P01", format!("relation \"{name}\" does not exist (CREATE SEQUENCE {name})")))?;
    gone_with(lake, &name, &s).await?;
    may_move(lake, &name, &s, false, scope).await?;
    let base = (shape(&s.declared)?.cache as u64).max(if lake.to.get().is_some() { FIRST } else { 1 });
    let blocks = lake.state::<Blocks>()?;
    let mut blocks = blocks.0.lock().await; // (one refill at a time: the others wait for it)
    let b = blocks.entry(name.clone()).or_default();
    if b.version < s.version {
        *b = Block::default(); // (made again, changed or set since)
    }
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        if b.left == 0 {
            let size = match b.at.map(|t| t.elapsed()) {
                None => base,
                Some(t) if t < Duration::from_secs(1) => (b.size * 2).min(MOST),
                Some(t) if t > Duration::from_secs(60) => (b.size / 2).max(base),
                Some(_) => b.size,
            };
            let a = submit(lake, Op::Take { name: name.clone(), count: size.max((n - out.len()) as u64) }).await?;
            *b = Block { version: a.seg, next: a.block as i64, left: a.row, step: a.ms as i64, size, at: Some(Instant::now()) };
        }
        let k = ((n - out.len()) as u64).min(b.left);
        out.extend((0..k as i64).map(|i| b.next + i * b.step));
        b.left -= k;
        b.next = b.next.wrapping_add(k as i64 * b.step); // (past the block's end only when it's used up)
    }
    if let (Some(session), Some(last)) = (crate::temp::current(), out.last()) {
        let _ = crate::temp::with(&session, false, |x| {
            x.currval.insert(own(&name, &s), *last);
            x.lastval = Some(name);
            Ok(())
        });
    }
    Ok(out)
}

/// What a session keeps the last value of the sequence `s`, named `name`, under: its lasting id, so any name it goes by reads the
/// same and another made under the name later doesn't (its name, in a lake from before the ids).
fn own(name: &str, s: &Sequence) -> String { if s.object_id.is_empty() { name.to_string() } else { s.object_id.0.clone() } }

/// `currval(name)`, the session's last `nextval` of the sequence, by whatever name; or `lastval()` (no name), its last of any.
/// A sequence whose table is gone is refused as `nextval` refuses it (`gone_with`).
async fn current(lake: &Lake, session: &crate::temp::Named, name: Option<&str>) -> Result<i64> {
    let undefined = |what: &str| crate::codes::coded("55000", format!("{what} is not yet defined in this session"));
    let last = session.at.with(&session.name, false, |x| Ok(x.lastval.clone())).ok().flatten();
    let asked = match name {
        Some(n) => object_of(n),
        None => last.ok_or_else(|| undefined("lastval"))?,
    };
    let (local, s) = match find(lake, &asked).await? {
        Some((local, s)) if name.is_some() => {
            gone_with(lake, &local, &s).await?;
            (local, s)
        }
        Some((local, s)) if table_gone(lake, &local, &s).await?.is_none() => (local, s),
        _ if name.is_none() => return Err(undefined("lastval")), // (dropped since, or its table was: as Postgres says it)
        _ => return Err(crate::codes::coded("42P01", format!("relation \"{asked}\" does not exist"))),
    };
    let own = own(&local, &s);
    let value = session.at.with(&session.name, false, |x| Ok(x.currval.get(&own).copied())).ok().flatten();
    value.ok_or_else(|| match name {
        Some(_) => undefined(&format!("currval of sequence \"{}\"", crate::text::split(&local).1)),
        None => undefined("lastval"),
    })
}

/// `setval('s', value [, is_called])`: the sequence's next value is the one after `value` (or
/// `value` itself when not called). Every node's block from before goes.
async fn set(lake: &Lake, name: &str, value: i64, called: bool, scope: &crate::rights::Scope) -> Result<i64> {
    let (name, s) = find(lake, name).await?.ok_or_else(|| crate::codes::coded("42P01", format!("relation \"{name}\" does not exist")))?;
    gone_with(lake, &name, &s).await?;
    may_move(lake, &name, &s, true, scope).await?;
    submit(lake, Op::Set { name: name.clone(), value, called }).await?;
    lake.state::<Blocks>()?.0.lock().await.remove(&name);
    Ok(value)
}

/// A sequence moves for a writer only (11-09 audit H1): a token of role Write or more, a superuser, or a user who may
/// INSERT or UPDATE a table that takes values from it (`takers`), and UPDATE one for `setval` (`set`), which can make
/// later rows take values already taken, as Postgres asks UPDATE on the sequence for it. A user granted only SELECT, a
/// read token, and a scope that asks for no one never move one. Nor does a caller at a door that reads only
/// (`Principal::reading`, `Scope::reads_only_door`), whoever it is, nor a transaction that reads only (`txn::reads_only`).
/// The node's own work moves it too: its scope is a whole admin's (`defaults::Node::of_node`), which meets the READ ONLY
/// transaction check like any other (a read-only transaction refuses the node's work too).
async fn may_move(lake: &Lake, name: &str, s: &Sequence, set: bool, scope: &crate::rights::Scope) -> Result<()> {
    use crate::rights::{Action, Object};
    let call = if set { "setval" } else { "nextval" };
    let refused = |why: &str| crate::codes::coded("42501", format!("permission denied for sequence {name}: {call} is {why}"));
    if scope.asker().is_none() {
        return Err(refused("a writer's, and no one asks"));
    }
    if scope.reads_only_door() {
        // (Postgres's words, as a read-only transaction says them: a door that reads only writes nothing, a sequence's move neither)
        return Err(crate::codes::coded("25006", format!("cannot execute {call}() in a read-only transaction: this door reads only, and {call} moves sequence {name}")));
    }
    if crate::txn::reads_only(lake) {
        // (a transaction begun READ ONLY, or `default_transaction_read_only`: Postgres's 25006, whoever asks; 11-10 audit M3)
        return Err(crate::codes::coded("25006", format!("cannot execute {call}() in a read-only transaction: {call} moves sequence {name}")));
    }
    if scope.whole() {
        return match scope.writer() {
            true => Ok(()),
            false => Err(refused("a writer's: this token reads only")),
        };
    }
    let asks: &[Action] = if set { &[Action::Update] } else { &[Action::Insert, Action::Update] };
    let may = |t: &str| asks.iter().any(|a| crate::rights::may_scoped(scope, *a, Object::Table(t)).is_ok());
    let owner = s.owned.as_deref().and_then(|o| o.rsplit_once('.')).map(|(t, _)| t);
    if owner.is_some_and(may) || takers(lake, name).await?.iter().any(|t| may(t)) {
        return Ok(());
    }
    let grant = if set { "UPDATE" } else { "INSERT or UPDATE" };
    Err(refused(&format!("for whoever may {grant} a table that takes values from it")))
}

/// The tables a sequence's values go into: one whose identity column it numbers, or whose default takes from it
/// (`nextval('name')`), as the catalog names them. Kept as tables are committed (`Takers`), so a `nextval` by a user not
/// granted the owner table reads only the entries committed since the last one, not every table's (11-10 audit M4).
async fn takers(lake: &Lake, name: &str) -> Result<Vec<String>> {
    let kept = lake.state::<Takers>()?;
    let mut by_table = kept.0.lock().await;
    let read = async {
        match lake.cat.written(TAKERS, crate::tier::SWEEP) {
            Some(tables) => {
                for t in tables {
                    match lake.cat.meta(&crate::store::table_key(&t)).await?.map(|m| takes_from(&m)) {
                        Some(of) if !of.is_empty() => by_table.insert(t, of),
                        _ => by_table.remove(&t), // (dropped, renamed away, or takes from none)
                    };
                }
            }
            None => {
                let all = crate::store::TABLES.all(&lake.cat).await?;
                *by_table = all.into_iter().map(|(t, m)| (t, takes_from(&m))).filter(|(_, of)| !of.is_empty()).collect();
            }
        }
        anyhow::Ok(())
    };
    if let Err(e) = read.await {
        lake.cat.missed(TAKERS); // (its next call reads every table)
        return Err(e);
    }
    let mut of: Vec<String> = by_table.iter().filter(|(_, of)| of.iter().any(|s| s == name)).map(|(t, _)| t.clone()).collect();
    of.sort();
    Ok(of)
}

/// The sequences a table takes values from: its identity columns' and those its defaults name.
fn takes_from(m: &TableMeta) -> Vec<String> {
    let columns = m.list().columns.iter();
    let mut of: Vec<String> = columns.flat_map(|c| c.identity.iter().map(|i| i.sequence.clone()).chain(c.default.iter().flat_map(|e| named(e)))).collect();
    of.sort();
    of.dedup();
    of
}

const TAKERS: &str = "sequence_takers";

/// The sequences each table takes values from (`takes_from`), by table, kept up as tables are committed: a lake's state.
#[derive(Default)]
pub struct Takers(tokio::sync::Mutex<HashMap<String, Vec<String>>>);

impl crate::lake_state::LakeState for Takers {
    const NAME: &'static str = TAKERS;
    const ABOUT: &'static str = "the sequences each table takes values from, kept up as tables are committed";

    fn make() -> Self { Takers::default() }
}

/// `nextval`, `currval`, `lastval` and `setval` in a query's session. `currval` and `lastval` are the session's: the last
/// value its `nextval` gave, of a sequence or of any.
pub fn register(ctx: &SessionContext, lake: Arc<Lake>) {
    let session = crate::temp::here();
    let asking = crate::rights::Asking::of(ctx); // (whom they move for: the session's scope, told as the statement's session gets it)
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Counter { lake: lake.clone(), setval: false, session: session.clone(), asking: asking.clone(), signature: Signature::string(1, Volatility::Volatile) })).into_scalar_udf());
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Current { lake: lake.clone(), last: false, session: session.clone(), signature: Signature::string(1, Volatility::Volatile) })).into_scalar_udf());
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Current { lake: lake.clone(), last: true, session: session.clone(), signature: Signature::nullary(Volatility::Volatile) })).into_scalar_udf());
    ctx.register_udf(AsyncScalarUDF::new(Arc::new(Counter { lake, setval: true, session: session.clone(), asking, signature: Signature::variadic_any(Volatility::Volatile) })).into_scalar_udf());
}

/// `currval(name)`, or `lastval()` (`last`): what `current` says. Asynchronous, as it asks the lake for the sequence.
#[derive(Debug)]
struct Current {
    lake: Arc<Lake>,
    last: bool,
    session: Option<crate::temp::Named>,
    signature: Signature,
}

impl PartialEq for Current {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.lake, &other.lake) && self.last == other.last }
}
impl Eq for Current {}
impl std::hash::Hash for Current {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.name().hash(h) }
}

impl ScalarUDFImpl for Current {
    fn name(&self) -> &str { if self.last { "lastval" } else { "currval" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> { Ok(DataType::Int64) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Current {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let Some(session) = crate::temp::here().or(self.session.clone()) else { return exec_err!("{} is a session's: a Postgres connection's, or a client's (x-pondra-session)", self.name()) };
        let names = args.args.first().map(|a| datafusion::arrow::compute::cast(&a.to_array(args.number_rows)?, &DataType::Utf8).map_err(datafusion::error::DataFusionError::from)).transpose()?;
        let mut out = vec![];
        for i in 0..args.number_rows {
            let name = names.as_ref().map(|n| n.as_string::<i32>().value(i));
            out.push(current(&self.lake, &session, name).await.map_err(crate::codes::for_datafusion)?);
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
    }
}

/// `nextval(name)`, or `setval(name, value [, is_called])`.
#[derive(Debug)]
struct Counter {
    lake: Arc<Lake>,
    setval: bool,
    session: Option<crate::temp::Named>,
    asking: Arc<crate::rights::Asking>, // (its session's: `seq::may_move` asks its scope)
    signature: Signature,
}

impl PartialEq for Counter {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.lake, &other.lake) && self.setval == other.setval }
}
impl Eq for Counter {}
impl std::hash::Hash for Counter {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.setval.hash(h) }
}

impl ScalarUDFImpl for Counter {
    fn name(&self) -> &str { if self.setval { "setval" } else { "nextval" } }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> { Ok(DataType::Int64) }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Counter {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scope = self.asking.scope(); // (who asks: the planning session's)
        let rows = args.number_rows;
        let arrays: Vec<_> = args.args.iter().map(|a| a.to_array(rows)).collect::<DfResult<_>>()?;
        let text = |i: usize| datafusion::arrow::compute::cast(&arrays[i], &DataType::Utf8);
        let err = |e: anyhow::Error| datafusion::error::DataFusionError::External(e.into());
        let names = text(0)?;
        let names = names.as_string::<i32>();
        let session = crate::temp::here().or(self.session.clone()); // (currval is the session's)
        if !self.setval {
            // (rows of one name, the usual, take their values in one go)
            let mut out = vec![None; rows]; // (a NULL name, a NULL value)
            let mut by_name: HashMap<&str, Vec<usize>> = HashMap::new();
            for i in (0..rows).filter(|i| names.is_valid(*i)) {
                by_name.entry(names.value(i)).or_default().push(i);
            }
            for (name, at) in by_name {
                let values = crate::temp::SESSION.scope(session.clone(), next(&self.lake, &object_of(name), at.len(), &scope)).await.map_err(err)?;
                at.iter().zip(values).for_each(|(i, v)| out[*i] = Some(v));
            }
            return Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))));
        }
        if !(2..=3).contains(&arrays.len()) {
            return exec_err!("setval(sequence, value [, is_called])");
        }
        let values = crate::casts::into(&arrays[1], &DataType::Int64)?; // (a value with a fraction rounds, as every cast into an integer does: `setval(s, 2.5)` sets 3)
        let called = arrays.get(2).map(|c| datafusion::arrow::compute::cast(c, &DataType::Boolean)).transpose()?;
        let mut out = vec![];
        for i in 0..rows {
            let called = called.as_ref().is_none_or(|c| c.as_boolean().value(i));
            out.push(crate::temp::SESSION.scope(session.clone(), set(&self.lake, &object_of(names.value(i)), values.as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(i), called, &scope)).await.map_err(err)?);
        }
        Ok(ColumnarValue::Array(Arc::new(Int64Array::from(out))))
    }
}

#[cfg(test)]
mod tests {
    use crate::auth::{Principal, Role};
    use crate::rights::Scope;
    use crate::store::Lake;
    use crate::users::{Access, Grant, On};
    use super::Sequence;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// The words `may_move` says for `r`, or "ok".
    fn said(r: anyhow::Result<()>) -> String { r.map_or_else(|e| format!("{e:#}"), |_| "ok".into()) }

    /// A lake with a sequence `s` committed as `CREATE SEQUENCE` leaves it (no table it goes with).
    async fn lake_with_s(dir: &std::path::Path) -> anyhow::Result<Arc<Lake>> {
        let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let s = Sequence { object_id: Default::default(), declared: vec![], last: 0, called: false, version: 0, owned: None };
        lake.cat.commit(vec![(super::key("s"), crate::store::json(&s))], &[]).await?;
        Ok(lake.arc())
    }

    /// A sequence moves for whoever may move it, and for no one else (11-09 audit H1): a scope is asked by its principal, so
    /// a door that reads only, a read token, a scope that asks for no one, and a user with no grant on a table that takes its
    /// values are each refused, in the words they were refused in before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sequence_moves_for_the_scope_that_asks() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-reads-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        let s = Sequence { object_id: Default::default(), declared: vec![], last: 0, called: false, version: 0, owned: None };
        let owned_by_t = Sequence { owned: Some("t.x".into()), ..s.clone() };
        let mover = |scope: &Scope, set: bool, s: &Sequence| {
            let (lake, s, scope) = (lake.clone(), s.clone(), scope.clone());
            async move { said(super::may_move(&lake, "s", &s, set, &scope).await) }
        };
        let user = |access: Access| Principal { name: "ann".into(), scope: Scope::granted(Arc::new(access)), ..Principal::of(Role::Read) }.asking();
        let grant = |privilege: &str| Grant { privilege: privilege.into(), on: On::Table("t".into()), columns: vec![], rows: None };
        let (door, read, write, admin) = (Principal::of(Role::Admin).reading().scope, Principal::token(Role::Read).scope, Principal::token(Role::Write).scope, Principal::token(Role::Admin).scope);
        for (set, call) in [(false, "nextval"), (true, "setval")] {
            assert!(mover(&door, set, &s).await.contains(&format!("cannot execute {call}() in a read-only transaction: this door reads only")), "{call} at a door that reads only");
            assert!(mover(&read, set, &s).await.contains("this token reads only"), "{call} by a read token");
            assert!(mover(&Scope::nothing(), set, &s).await.contains("no one asks"), "{call} by a scope that asks for no one");
            assert_eq!(mover(&write, set, &s).await, "ok", "{call} by a write token");
            assert_eq!(mover(&admin, set, &s).await, "ok", "{call} by an admin token");
        }
        let inserts = user(Access::granted(vec![grant("insert")]));
        assert_eq!(mover(&inserts.scope, false, &owned_by_t).await, "ok", "nextval for a user granted INSERT on the table that owns it");
        assert!(mover(&inserts.scope, true, &owned_by_t).await.contains("UPDATE"), "setval needs UPDATE, not INSERT");
        assert!(mover(&user(Access::granted(vec![grant("select")])).scope, false, &owned_by_t).await.contains("INSERT or UPDATE"), "a SELECT grant moves nothing");
        assert!(mover(&inserts.scope, false, &s).await.contains("INSERT or UPDATE"), "a sequence no grant reaches");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A session carries the scope of the request planning it (`Scope::onto`), and its `nextval` and `setval` refuse a door that
    /// reads only and a read token with the words above, through the UDFs, not only `may_move`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_s_sequence_calls_ask_its_scope() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-reads-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        for (scope, words) in [(Principal::of(Role::Admin).reading().scope, "read-only transaction"), (Principal::token(Role::Read).scope, "this token reads only")] {
            for registered_first in [true, false] {
                // (a statement's session registers them as it is made and is told its scope after: `query::session_reading`;
                // a DEFAULT's, after: `defaults::Node`)
                let ctx = SessionContext::new();
                if registered_first {
                    super::register(&ctx, lake.clone());
                    scope.onto(&ctx);
                } else {
                    scope.onto(&ctx);
                    super::register(&ctx, lake.clone());
                }
                for sql in ["SELECT nextval('s')", "SELECT setval('s', 5)"] {
                    let e = ctx.sql(sql).await?.collect().await.expect_err(sql);
                    assert!(format!("{e:#}").contains(words), "{sql} (registered first: {registered_first}): {e:#}");
                }
            }
        }
        let ctx = SessionContext::new();
        super::register(&ctx, lake.clone());
        Principal::token(Role::Write).scope.onto(&ctx);
        // (a writer's may move it, told after its functions were registered: refused only for want of a leader, which this lake hasn't)
        let e = ctx.sql("SELECT nextval('s')").await?.collect().await.expect_err("no leader here");
        assert!(format!("{e:#}").contains("lake's leader") && !format!("{e:#}").contains("permission denied"), "{e:#}");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A DEFAULT's `nextval` is planned for its node's scope (`defaults::Node`): the writer's, so a writer at a door that reads
    /// only is refused as it is in a query, and no one asking is refused too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_default_s_nextval_asks_its_writers_scope() -> anyhow::Result<()> {
        use crate::rules::Host;
        let dir = std::env::temp_dir().join(format!("pondra-reads-{}", uuid::Uuid::new_v4()));
        let lake = lake_with_s(&dir).await?;
        let int = datafusion::arrow::datatypes::DataType::Int64;
        let door = crate::defaults::Node::new(&lake, &Principal::of(Role::Admin).reading().scope);
        let e = door.values("nextval('s')", 1, &int).await.expect_err("a door that reads only");
        assert!(format!("{e:#}").contains("read-only transaction"), "{e:#}");
        let none = crate::defaults::Node::new(&lake, &Scope::nothing());
        let e = none.values("nextval('s')", 1, &int).await.expect_err("no one asks");
        assert!(format!("{e:#}").contains("no one asks"), "{e:#}");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A sequence's takers follow the tables committed since the last ask, not a read of every table (11-10 audit M4): a
    /// default given, taken away, or its table dropped is seen at the next ask.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sequences_takers_follow_the_commits() -> anyhow::Result<()> {
        use crate::store::{json, table_key};
        let dir = std::env::temp_dir().join(format!("pondra-takers-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        for t in ["a", "b"] {
            crate::write::create_table(&lake, t, r#"{"columns": [["x", "Int64"]]}"#).await?;
        }
        assert!(super::takers(&lake, "s").await?.is_empty(), "the first ask reads every table: none takes from s");
        let takes = async |t: &str, s: Option<&str>| -> anyhow::Result<()> {
            let mut m = (*lake.cat.meta(&table_key(t)).await?.expect("made")).clone();
            m.set_default("x", s.map(|s| format!("nextval('{s}')")));
            lake.cat.commit(vec![(table_key(t), json(&m))], &[]).await
        };
        takes("a", Some("s")).await?;
        assert_eq!(super::takers(&lake, "s").await?, ["a"]);
        takes("b", Some("s")).await?;
        assert_eq!(super::takers(&lake, "s").await?, ["a", "b"]);
        assert!(super::takers(&lake, "other").await?.is_empty(), "only the sequence named");
        takes("a", None).await?;
        assert_eq!(super::takers(&lake, "s").await?, ["b"], "a's default dropped");
        lake.cat.commit(vec![], &[table_key("b")]).await?;
        assert!(super::takers(&lake, "s").await?.is_empty(), "b dropped");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
