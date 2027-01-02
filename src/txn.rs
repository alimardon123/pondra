//! Transactions (ADR-036 §5, ADR-067): `BEGIN` … `COMMIT` as one commit, and the writes outside one (`autocommit`).
//!
//! A transaction is a session's (a Postgres connection's, or a client's `x-pondra-session`), on the node it talks to.
//! READ COMMITTED (the default) reads the newest commit this node sees at each statement; REPEATABLE READ reads the
//! commit `BEGIN` saw. Writes are kept here, not sent, and every statement reads with them over it (`overlaid`).
//!
//! Under READ COMMITTED a write locks its rows on the leader (`locks.rs`, §3) until the transaction ends; a write over
//! `LOCK_MAX` rows locks none. A MERGE and an INSERT … ON CONFLICT lock their rows as an UPDATE does. `COMMIT` sends the writes to the leader
//! in one request (`commit_here`), which checks them under the lake's lock and writes them as one flush (§6): rows alone in a turn
//! of the lock, their flush waited for outside it, so commits of other rows share a flush (group commit, `lake_lock::LakeLock`). Outside a
//! transaction, a keyed table's UPDATE or DELETE, a plain INSERT into a table whose key is checked, and an upsert of up to
//! 1,000 rows by their keys (`change::Merge::point_upsert`) is a transaction of its own (`autocommit`, §7), appended through the log under the
//! job's producer; any other change is its leader's, which one is that meets a held row (`alone`, ADR-173).
//!
//! Statements sent as one with no `BEGIN` (a Query of several, a script) are in their session's implicit block (`Block`), which
//! keeps their settings and a temporary table's ON COMMIT to their end. At the Postgres door (a Query of several, a pipeline)
//! their writes are one transaction too, begun by the first of them (`together`) and landed at their end (`land`); one it can't
//! hold lands what came before it and commits by itself (`apart`): ADR-087. A script's elsewhere each commit as they end.
//!
//! A failed statement fails the transaction: until `ROLLBACK` (or `COMMIT`), every statement is refused with 25P02. A plain
//! CREATE TABLE is the transaction's until COMMIT (`kept_ddl`, `Made`), the rest of DDL runs at once (`ddl_at_once`);
//! savepoints are `Mark`s; a READ ONLY transaction refuses its writes (25006). An idle
//! transaction ends after `PONDRA_TXN_IDLE_SECS` (600), or its session's `idle_in_transaction_session_timeout` where that
//! is shorter (`Idle`): idle is the time its session waits for its client, so a statement in progress and a door's message
//! being answered, its rows written included (`Busy`, `Talking`), are not idle. Its writes are dropped, its locks let go, and
//! its session's statements are refused (25P03; the Postgres door ends the connection with it, as Postgres does) until
//! a transaction word ends it.
use crate::store::*;
use crate::locks::{lock_wait, passes, passes_of, Hold, Locks, Place, LOCK_MAX};
use crate::constraints::Constraint;
use crate::set::SERIALIZABLE;
use crate::temp::Settings;
use crate::write::Stmt;
pub use crate::rules::txn::Level;
use crate::rules::txn::{aborted, begin_modes, plan, read_only, savepoint_name, write_word};
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{filter_record_batch, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Int64Type, Schema, UInt64Type};
use datafusion::sql::sqlparser::ast::{
    self, Expr, GroupByExpr, Ident, LockClause, LockType, NonBlock, ObjectName, Query, SelectItem, SetExpr, Statement, TableFactor,
    TransactionMode, Visitor,
};
use serde::{Deserialize, Serialize};
use serde_json::{json as j, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use crate::clock::Instant;
use std::time::Duration;

mod drafted;
pub use drafted::Drafted;

/// A table's changes in a transaction: rows it adds (new rows, whose `_row_id` is negative until the commit stamps
/// them, and new versions, which keep theirs), and the snapshot's rows it replaces or deletes. Under SQL's names. `placed`:
/// the orders of the table's columns its INSERTs without a column list put their values by (`log::placed_for`), which the
/// leader checks at COMMIT (`write_changes`). `made_for`: the rules its statements shaped the new rows for (`MadeFor`).
/// `loads`: a keyed table's keys its COPYs gave, as batches of the key's columns (`keep_load`), whose rows replace whatever
/// holds those keys at COMMIT. `written`: a statement other than a keyed COPY kept rows of it (`keep`); until one does, its new
/// rows are the COPYs' alone, each holding one of their keys, which COMMIT then needn't sort (`loaded`). `named`: each column
/// its rows hold, by SQL's name and the name it is stored under, as the rules they were shaped for had them (`shaped`): the
/// leader refuses the COMMIT when the table names one otherwise (another session renamed or dropped it meanwhile), which
/// would have put its values nowhere (step 10, T3b).
#[derive(Default, Clone)]
struct Changes {
    new: Vec<RecordBatch>,
    old: Vec<RecordBatch>,
    placed: BTreeSet<u64>,
    made_for: MadeFor,
    loads: Vec<RecordBatch>,
    written: bool,
    named: BTreeSet<(String, String)>,
    /// Its rows are the table's with an added column's value in each, and nothing else wrote it (`filled_kept`): a DDL that runs at
    /// once has them committed with the column before it (`filled_at_once`).
    filled: bool,
    /// What its statements' checks found (`rules::Expected`), statement by statement: committed with its rows (`Found`), and
    /// rolled back with them, as a savepoint holds it too (`Mark`).
    found: Vec<crate::rules::Found>,
}

/// Are `a` and `b` one batch: the same columns, not only equal ones?
fn same_rows(a: &RecordBatch, b: &RecordBatch) -> bool {
    a.num_rows() == b.num_rows() && a.num_columns() == b.num_columns() && a.columns().iter().zip(b.columns()).all(|(a, b)| Arc::ptr_eq(a, b))
}

impl Changes {
    /// Are the kept rows those of `other`, neither added to nor replaced since one was made of the other?
    fn same(&self, other: &Changes) -> bool {
        let batches = |a: &[RecordBatch], b: &[RecordBatch]| a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_rows(a, b));
        batches(&self.new, &other.new) && batches(&self.old, &other.old) && batches(&self.loads, &other.loads)
    }
}

/// A statement of the open transaction `id` wrote rows of `table` whose checks found `found`: kept with its rows (`Changes::found`).
pub(crate) fn kept_found(table: &str, id: &str, found: crate::rules::Expected) -> Result<()> {
    if found.nothing() {
        return Ok(());
    }
    let alone = found.is_empty(); // (a statement that found nothing but parents it read: the transaction's last entry takes them)
    let parents = found.parents.clone();
    let found = crate::rules::Found::of(found)?;
    let n = crate::temp::here().context(NO_SESSION)?;
    let mut book = n.at.book.lock().unwrap();
    let t = book.txns.get_mut(&n.name).filter(|t| t.state == State::Open).context("no transaction in progress")?;
    still(t, id)?;
    let c = t.tables.entry(table.to_string()).or_default();
    c.written = true;
    match c.found.last_mut() {
        Some(last) if alone => crate::rules::earliest(&mut last.parents, parents),
        _ => c.found.push(found),
    }
    Ok(())
}

/// A statement's rows of `c` were shaped for `rules`: the names its columns go by (`Changes::named`), unless the rows before
/// were shaped for the same rules.
fn shaped(c: &mut Changes, rules: &Arc<crate::rules::Table>) {
    if !matches!(&c.made_for, MadeFor::For(t) if crate::rules::Table::same(t, rules)) || c.named.is_empty() {
        c.named.extend(rules.columns.iter().map(|col| (col.name.clone(), col.stored.clone())));
    }
}

/// Does `meta` name each column as `named` does (`Changes::named`)?
fn names_as(meta: &TableMeta, named: &BTreeSet<(String, String)>) -> bool { named.iter().all(|(sql, stored)| meta.stored(sql) == Some(stored.as_str())) }

/// The table's rules a transaction's new rows of it were shaped for, statement by statement (`Writer::shape`): one set of
/// rules (`For`), which its COMMIT doesn't check the rows against again while the table's rules are still those
/// (`change::appends`, as the log's queue skips them: `Writer::queue`), or not one (`Mixed`: the table changed between
/// statements), which it does. `Mixed` keeps the ids of the rules that keep, leave out or count a row that every statement's
/// rows met (`met`): COMMIT refuses rows that missed one the table has (`write_changes`).
#[derive(Default, Clone)]
enum MadeFor {
    #[default]
    Nothing,
    For(Arc<crate::rules::Table>),
    Mixed(Vec<String>),
}

impl MadeFor {
    /// After a statement whose rows were shaped for `rules`.
    fn and(&mut self, rules: &Arc<crate::rules::Table>) {
        let met = |ids: Vec<String>| ids.into_iter().filter(|id| rules.rule_ids().any(|r| r == id)).collect();
        *self = match std::mem::take(self) {
            MadeFor::Nothing => MadeFor::For(rules.clone()),
            MadeFor::For(t) if crate::rules::Table::same(&t, rules) => MadeFor::For(t),
            MadeFor::For(t) => MadeFor::Mixed(met(t.rule_ids().map(str::to_string).collect())),
            MadeFor::Mixed(ids) => MadeFor::Mixed(met(ids)),
        };
    }

    /// After rule `id` was added and its statements' rows so far were checked against it (`link_added`).
    fn meets(&mut self, id: &str) {
        if let Some(mut ids) = self.met() {
            ids.push(id.to_string());
            *self = MadeFor::Mixed(ids);
        }
    }

    fn rules(&self) -> Option<Arc<crate::rules::Table>> {
        match self {
            MadeFor::For(t) => Some(t.clone()),
            _ => None,
        }
    }

    /// The ids of the rules that keep, leave out or count a row (`rules::Table::rule_ids`) which every statement's rows met;
    /// None when no statement shaped rows.
    fn met(&self) -> Option<Vec<String>> {
        match self {
            MadeFor::Nothing => None,
            MadeFor::For(t) => Some(t.rule_ids().map(str::to_string).collect()),
            MadeFor::Mixed(ids) => Some(ids.clone()),
        }
    }
}

/// A keyed table's kept rows by key, as text (`key_texts`): how many of the transaction's own rows hold each key (`live`, over
/// `Changes::new`), and the keys of the table's rows it replaced or deleted (`gone`, over `Changes::old`). `rows` holds, for each
/// key in `live`, the newest of its own rows as the batch it came in (one `Arc` per batch, shared by its keys) and its index. It is
/// None until the transaction first reads or updates one of its own keys, when it is made from the rows it keeps. `keep` keeps it as it
/// filters rows out of a kept batch: the entries that point into a batch it replaces follow the batch to its filtered rows (`shrunk`),
/// and it is made again on the next ask only when one of a key's own rows goes while another of its own rows still holds the key.
/// ROLLBACK TO makes it again from the rows it puts back (a savepoint holds rows only, so taking one costs what it did). A plain
/// INSERT's check and a read's overlay ask it rather than go over every row kept: when the check did, a transaction of 2,000
/// one-row INSERTs took 4.9 ms an INSERT by its end, against 0.9 ms at its start.
#[derive(Default)]
struct ByKey {
    key: Vec<String>, // (SQL's names)
    live: HashMap<String, u32>,
    rows: Option<HashMap<String, (Arc<RecordBatch>, usize)>>,
    gone: HashSet<String>,
}

/// Puts the rows of `b` into `rows` under their keys' texts (`texts`, from `key_texts`): a later row of a key wins.
fn index(rows: &mut HashMap<String, (Arc<RecordBatch>, usize)>, texts: &[String], b: &RecordBatch) {
    let batch = Arc::new(b.clone());
    for (i, k) in texts.iter().enumerate() {
        rows.insert(k.clone(), (batch.clone(), i));
    }
}

impl ByKey {
    /// The keys of a table's kept rows, worked out from them.
    fn of(key: &[String], c: Option<&Changes>) -> Result<ByKey> {
        let mut by = ByKey { key: key.to_vec(), ..Default::default() };
        if let Some(c) = c {
            c.old.iter().chain(&c.loads).try_for_each(|b| by.taken(b))?; // (a COPY's keys: the table's rows of them it replaced)
            c.new.iter().try_for_each(|b| by.added(b))?;
        }
        Ok(by)
    }

    /// The transaction's own rows `b` are kept.
    fn added(&mut self, b: &RecordBatch) -> Result<()> {
        self.add(b, key_texts(b, &self.key)?);
        Ok(())
    }

    /// `added`, with the rows' keys' texts made already (`key_texts`).
    fn add(&mut self, b: &RecordBatch, texts: Vec<String>) {
        if let Some(rows) = self.rows.as_mut() {
            index(rows, &texts, b);
        }
        texts.into_iter().for_each(|k| *self.live.entry(k).or_default() += 1);
    }

    /// The transaction's own rows `b` are replaced (by a new version, or deleted). A key that keeps another of its own rows makes
    /// `rows` None: its entry may be the row that went, and which of its rows it points at is not known here.
    fn dropped(&mut self, b: &RecordBatch) -> Result<()> {
        for k in key_texts(b, &self.key)? {
            if let Some(n) = self.live.get_mut(&k) {
                *n -= 1;
                if *n == 0 {
                    self.live.remove(&k);
                    if let Some(rows) = self.rows.as_mut() {
                        rows.remove(&k);
                    }
                } else {
                    self.rows = None;
                }
            }
        }
        Ok(())
    }

    /// The table's rows `b` are replaced or deleted.
    fn taken(&mut self, b: &RecordBatch) -> Result<()> {
        self.gone.extend(key_texts(b, &self.key)?);
        Ok(())
    }

    /// For each key (`key_texts`): Some(true) a row the transaction keeps holds it, Some(false) it took the table's row of it
    /// away, None neither (`constraints::key_check_over`).
    fn kept(&self, keys: &[String]) -> Vec<Option<bool>> {
        keys.iter().map(|k| if self.live.contains_key(k) { Some(true) } else { self.gone.contains(k).then_some(false) }).collect()
    }

    /// The transaction's own row of a key (`key_texts`): its newest, Some(None) when it took the table's row away and keeps none,
    /// None neither. `kept` is the table's rows the transaction keeps, oldest first, which make `rows` when it is None.
    fn own(&mut self, key: &str, kept: &[RecordBatch]) -> Result<Option<Option<RecordBatch>>> {
        if self.rows.is_none() {
            let mut rows = HashMap::new();
            for b in kept.iter().filter(|b| b.num_rows() > 0) {
                index(&mut rows, &key_texts(b, &self.key)?, b);
            }
            self.rows = Some(rows);
        }
        let found = self.rows.as_ref().and_then(|rows| rows.get(key)).map(|(b, i)| b.slice(*i, 1));
        Ok(match found {
            Some(row) => Some(Some(row)),
            None => self.gone.contains(key).then_some(None),
        })
    }

    /// `old`, a kept batch (`Changes::new`), is replaced by `new`, its rows without the ones `drop_rows` takes out. An entry that points
    /// into `old` (its batch is the one holding `old`'s row ids array: `drop_rows` makes one per batch, so no other batch does) follows the
    /// batch to `new`, at the key's last row there. An entry of a later batch that holds the key too is left as it is, as the newer row.
    /// Nothing is left pointing at a row that went: a key whose row went is removed from `rows`, or `rows` is made again (`dropped`).
    fn shrunk(&mut self, old: &RecordBatch, new: &RecordBatch) -> Result<()> {
        let Some(rows) = self.rows.as_mut() else { return Ok(()) };
        let id = old.column_by_name(crate::text::ROW_ID).context("old rows' ids")?;
        let texts = key_texts(new, &self.key)?;
        let batch = Arc::new(new.clone());
        // (from its last row back: a key's entry is `old`'s until its newest row here sets it, and then the earlier rows of the key pass)
        for (i, k) in texts.iter().enumerate().rev() {
            if let Some(entry) = rows.get_mut(k) {
                if entry.0.column_by_name(crate::text::ROW_ID).is_some_and(|c| Arc::ptr_eq(c, id)) {
                    *entry = (batch.clone(), i);
                }
            }
        }
        Ok(())
    }
}

/// The keys of rows, as text: a keyed table's key, or an append table's `_row_id`.
pub type Keys = Vec<Vec<String>>;

/// What a transaction read of the rows it changed, per table (ADR-067 §6): the commit each row was read at, and for the
/// rows of a statement that changed too many to name (`LOCK_MAX`), `floor`: the least commit such a statement read at. Sent
/// to the leader as it is.
#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct Reads {
    pub(crate) floor: Option<u64>,
    #[serde(with = "pairs")]
    pub(crate) keys: HashMap<Vec<String>, u64>,
    /// The table whose rows its statements took away (`keep`), or chose a MERGE's new rows by: refused as 40001 at COMMIT when another has its name by then
    /// (`write_changes`: a CREATE OR REPLACE, a DROP and a CREATE, a swap by RENAME), whose rows they never read. Sent by a
    /// follower only where its leader knows it, as `Commit::by` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) of: Option<Read>,
}

impl Reads {
    /// The commit row `k` was read at. 0: none is known.
    fn point(&self, k: &Vec<String>) -> u64 { self.keys.get(k).copied().or(self.floor).unwrap_or(0) }

    /// The least commit one of `mine` was read at.
    fn from(&self, mine: &HashSet<Vec<String>>) -> Option<u64> { mine.iter().map(|k| self.point(k)).min() }
}

/// A transaction's keys as JSON wants them: a list of (key, commit) pairs, since a key is itself a list.
mod pairs {
    use super::HashMap;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(keys: &HashMap<Vec<String>, u64>, s: S) -> Result<S::Ok, S::Error> {
        let mut pairs: Vec<_> = keys.iter().collect();
        pairs.sort();
        s.collect_seq(pairs)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<HashMap<Vec<String>, u64>, D::Error> {
        Ok(Vec::<(Vec<String>, u64)>::deserialize(d)?.into_iter().collect())
    }
}

/// Open, or ended by the idle timeout (ADR-067 §10): an ended transaction keeps no writes and no locks, only the refusal
/// its session's statements get until a transaction word ends it (kept `ENDED_FOR` at most).
#[derive(Clone, Copy, PartialEq)]
enum State {
    Open,
    Ended(Instant),
}

struct Txn {
    id: String,             // (also the owner of its locks on the leader)
    job: Option<String>,    // what names its commit, when a job does (`alone`, `begin`): sent again, it is a duplicate
    again: bool,            // its job's commit is in already (`begin`): its writes do nothing more
    lake: std::sync::Weak<Lake>, // the lake whose locks are its: a `Weak`, so a transaction keeps no lake alive
    level: Level,
    read_only: bool,
    snapshot: u64,          // the commit a statement reads at (REPEATABLE READ: the one BEGIN saw)
    ran: bool,              // a statement has run: SET TRANSACTION is refused from now on
    leader: Option<crate::locks::Leader>, // a follower's leader, which keeps its locks
    protocol: bool,         // Flight SQL began it (BeginTransaction): its end is the protocol's, and SQL's words are refused (`command`)
    locked: bool,           // it holds row locks
    state: State,
    tables: BTreeMap<String, Changes>,
    by_key: BTreeMap<String, ByKey>, // (a keyed table's kept rows' keys: `ByKey`)
    uniques: BTreeMap<(String, String), Unique>, // (by a table's name and its UNIQUE's: what its statements know of who holds a value)
    turned: u64,            // how often rows kept before were changed in their places, not added to (`Unique::follow`)
    reads: BTreeMap<String, Reads>,
    marks: Vec<Mark>,       // its savepoints, oldest first (ADR-067 §9)
    part: u32,              // how many it took so far: the part of it that takes locks now (`locks::Req::part`)
    kept: Kept,             // the DDL it keeps until COMMIT (`Kept`)
    staged: Vec<Staged>,   // the tables its CREATE TABLEs made under hidden names (`made_as`): dropped at its end, unless COMMIT named them
    failed: Option<String>,
    used: Instant,          // when a statement last ended (or began): the idle timeout counts from it
    idle: Idle,             // how long it may sit idle, as its session had it when its last statement ended (`Idle`)
    busy: usize,            // statements in progress (`Busy`): a statement that waits for a lock keeps it alive
    next: i64,              // the next new row's temporary id (-1, -2, …)
    by: Option<crate::log::By>, // who made its rows: its first write's that went through (`first_author`), sent with its COMMIT (`Commit::by`, W1)
    owed: Owed,             // what its end leaves to do in its session
    alone: bool,            // one write's own (`as_one`): its session's implicit block, where it has one, keeps what it owes (`owing`)
    implicit: Option<Implicit>, // the statements' of an implicit block (`together`): none to a transaction's words, and a BEGIN makes it its client's
    inserted: usize,        // the bytes of the rows its INSERTs gave it, at least those it still holds of them (`insert_room`)
    waits: Waits,           // which DEFERRABLE keys wait for its COMMIT, as its SET CONSTRAINTS left them (`waits`)
    aside: Option<Aside>,   // what a statement in progress wrote, while a part of it reads what was there before (`reading_as`)
}

/// Which DEFERRABLE keys wait for COMMIT, as this transaction's SET CONSTRAINTS left them (as each is made otherwise), and whose
/// keys it switched off, which wait too. A savepoint copies it. It says what a statement leaves unasked, nothing else: COMMIT works
/// out what is owed from the rows it kept (invariant 564).
#[derive(Clone, Default)]
struct Waits {
    all: Option<bool>,             // the last ALL's
    named: BTreeMap<String, bool>, // (by `links::mark`: said since)
    off: BTreeSet<String>,         // the tables whose triggers it disabled (`triggers_set`)
    unasked: bool,                 // a statement asked nothing of a key as it was switched off (`switched_off`, `Commit::unasked`)
}

/// Does the key `mark`, made `defer`, wait for the COMMIT of this session's open transaction? Not outside one, nor in what runs at once.
pub(crate) fn waits(mark: &str, defer: crate::table_record::Defer) -> bool {
    use crate::table_record::Defer;
    defer != Defer::Never && its_waits(|w| w.named.get(mark).copied().or(w.all).unwrap_or(defer == Defer::Deferred)).unwrap_or(false)
}

/// `f` of what waits in the transaction the current statement writes in. None: it writes in none, so what it leaves unasked nobody
/// would ask: it runs at once, or outside the one another request of its session has begun since (`its_own`).
fn its_waits<R>(f: impl FnOnce(&mut Waits) -> R) -> Option<R> {
    if once() {
        return None;
    }
    with_txn(|t| its_own(t).is_ok().then(|| f(&mut t.waits))).flatten()
}

/// Are the enforced keys of `table`, its own and those that name it, switched off for what this session's open transaction changes
/// there (`DISABLE TRIGGER ALL`, `session_replication_role = replica`)? Postgres then never asks them. Here a statement asks them
/// nothing and runs none of their actions, and the COMMIT asks every enforced key of the rows the transaction kept, so none is left
/// broken (`Commit::unasked`, which this notes). Not outside a transaction, where a statement is its own COMMIT.
pub(crate) fn switched_off(table: &str) -> bool {
    let Some(named) = its_waits(|w| w.off.contains(table)) else { return false };
    let off = named || crate::set::shown(crate::set::REPLICATION_ROLE).is_some_and(|r| r.eq_ignore_ascii_case("replica"));
    off && its_waits(|w| w.unasked = true).is_some()
}

/// `ALTER TABLE table DISABLE | ENABLE TRIGGER ALL` (`set::triggers`), which Rails sends around its fixtures and `pg_restore
/// --disable-triggers` around its rows: in a transaction, the table's enforced keys are switched `off` until its ENABLE or its end
/// (`switched_off`). A notice says what is other than in Postgres, where a table has a key: COMMIT looks, and outside a transaction
/// nothing is switched off.
pub async fn triggers_set(app: &crate::app::App, table: &str, off: bool) -> Result<()> {
    use crate::answer::Notice;
    let short = crate::text::split(table).1;
    let keyed = off && (names(table) || crate::links::entry(&app.lake, table).await?.is_some_and(|m| m.kept_for.is_some() || crate::links::holds(&m)));
    if sent_together() {
        together(app).await?;
    }
    let switched = with_own(|t| match off {
        true => t.waits.off.insert(table.to_string()),
        false => t.waits.off.remove(table),
    })?;
    if keyed {
        crate::routines::heard(match switched {
            Some(_) => Notice::notice(format!("the foreign keys of \"{short}\" are looked at when this transaction commits")),
            None => Notice { code: "25P01", ..Notice::warning(format!("the foreign keys of \"{short}\" stay on: DISABLE TRIGGER ALL switches them off in a transaction block alone, until it commits")) },
        });
    }
    Ok(())
}

/// What an end leaves to do in its session (`After`): an open transaction's, or an implicit block's (`Block`).
#[derive(Default)]
struct Owed {
    sets: Option<Sets>, // its session's settings around its SETs (`Sets`): None until it has one
    tidies: bool,       // it made or wrote a temporary table with an ON COMMIT (`tidies`)
    advisory: bool,     // it took a transaction-level advisory lock (`advisory`)
    own: Vec<crate::temp::Own>, // what it changed of its session's own tables, views and functions, each as it was, the last last (`undoes`)
}

impl Owed {
    /// Is there nothing to do?
    fn none(&self) -> bool { self.sets.is_none() && !self.tidies && !self.advisory && self.own.is_empty() }

    /// Keeps `was`, unless it holds that object from before already: as it was at `since` (its last savepoint, `Mark::own`).
    fn undoes(&mut self, was: crate::temp::Own, since: usize) {
        if !self.own[since..].iter().any(|o| o.is(&was)) {
            self.own.push(was);
        }
    }
}

/// A session's settings around the SETs of its open transaction or its implicit block (`sets`), copied as the first one
/// comes, so one without a SET copies nothing: as they were before it, which a ROLLBACK puts back; as its COMMIT leaves them,
/// without what SET LOCAL set; and as these SETs have left them now, which a savepoint after goes back to. Going back is by
/// name (`back`): what another request of the session SET meanwhile is no part of these, and stays.
#[derive(Clone)]
struct Sets {
    began: Settings,
    kept: Settings,
    now: Settings,
}

/// Puts back in a session's settings `x` what `then` says of each name that has another value `now` (`Sets`).
fn back(x: &mut Settings, now: &Settings, then: &Settings) {
    for n in now.keys().chain(then.keys()).filter(|n| now.get(*n) != then.get(*n)) {
        match then.get(n) {
            Some(v) => x.insert(n.clone(), v.clone()),
            None => x.remove(n),
        };
    }
}

/// What the end of a transaction (or of an implicit block) of session `s` leaves to do there, done as this drops, so a COMMIT
/// that is cancelled while it is sent does it too: the session's settings are as the COMMIT leaves them (`committed`) or as
/// they were before the transaction (`Sets`), its own tables, views and functions too where it was rolled back
/// (`Sessions::undo`), its temporary tables' ON COMMIT is done (`Sessions::at_end`), and its advisory
/// locks taken at transaction level go (`advisory::Held::over`). Dropped
/// outside the book's lock: it takes the sessions', which is never taken inside the book's (`temp::Sessions::stale`).
struct After<'a> {
    at: &'a crate::temp::Sessions,
    s: &'a str,
    owed: Owed,
    committed: bool,
}

impl<'a> After<'a> {
    /// What transaction `t` leaves, taken out of it: rolled back, until its COMMIT says otherwise.
    fn of(at: &'a crate::temp::Sessions, s: &'a str, t: &mut Txn) -> After<'a> {
        After { at, s, owed: std::mem::take(&mut t.owed), committed: false }
    }
}

impl Drop for After<'_> {
    fn drop(&mut self) {
        if let Some(sets) = self.owed.sets.take() {
            self.at.set(self.s, |x| back(&mut x.settings, &sets.now, if self.committed { &sets.kept } else { &sets.began }));
        }
        if !self.committed && !self.owed.own.is_empty() {
            self.at.undo(self.s, std::mem::take(&mut self.owed.own));
        }
        if self.owed.tidies {
            self.at.at_end(self.s);
        }
        if self.owed.advisory {
            self.at.advisory(self.s, crate::advisory::Held::over);
        }
    }
}

/// A session's implicit block: what statements that run as one leave to do in their session at their end, where no BEGIN is
/// open, as Postgres's implicit transaction block has it. They are a simple Query's, a pipeline's up to its Sync, a script's,
/// a DO's or a procedure's. At its end what SET LOCAL set goes back, an error's undoes the plain SETs too, and a temporary
/// table's ON COMMIT is done (`After`); a BEGIN in it takes what it owes (`begin`), as the transaction it then is. The Postgres
/// door's holds its statements' writes too, in a transaction the first of them begins (`together`, ADR-087); any other's each
/// commit as they end. It is the request's, which carries it as it runs (`temp::Named::block`), not the session's: another
/// request of the session at the same time has its own.
#[derive(Default)]
pub struct Block {
    owed: std::sync::Mutex<Owed>,
    owes: AtomicBool,    // `owed` has something: an end that leaves nothing to do reads this alone
    several: AtomicBool, // several statements run in it: a SET LOCAL among them is no mistake (`lone`)
    begins: AtomicBool,  // more is sent behind the statement that runs: the first write begins their transaction (`together`)
    open: AtomicBool,    // that transaction is in the book, or being sent (`Implicit`)
    nth: AtomicU64,      // how many of its statements have begun, the one that runs among them
    apart: AtomicBool,   // the one that runs commits by itself (`apart`)
    stays: AtomicU64,    // how many of them, from the first, are past undoing: what they wrote is written (`Opened::written`)
}

/// The mark of a transaction that `block`'s statements began (`together`): the block says `open` while this lives, whatever
/// ends the transaction. Its door looks at that alone, so a statement sent by itself pays a load for it.
struct Implicit {
    block: Arc<Block>,
    held: usize, // the bytes of the rows its statements wrote, which wait in memory (`together`)
}

impl Drop for Implicit {
    fn drop(&mut self) { self.block.open.store(false, Ordering::SeqCst); }
}

impl Block {
    /// The transaction its statements began (`together`), taken out of the book of session `s`. None: none is open.
    fn taken(self: &Arc<Self>, at: &crate::temp::Sessions, s: &str) -> Option<Txn> {
        if !self.open.load(Ordering::SeqCst) {
            return None;
        }
        let mut book = at.book.lock().unwrap();
        let ours = book.txns.get(s).and_then(|t| t.implicit.as_ref()).is_some_and(|i| Arc::ptr_eq(&i.block, self));
        if ours { book.txns.remove(s) } else { None }
    }

    fn owe<R>(&self, f: impl FnOnce(&mut Owed) -> R) -> R {
        let mut owed = self.owed.lock().unwrap();
        let out = f(&mut owed);
        self.owes.store(!owed.none(), Ordering::Release);
        out
    }

    /// What it owes, which it owes no more: its end does it, or the transaction a BEGIN makes of it.
    fn take(&self) -> Owed { self.owe(std::mem::take) }

    /// Ends the block of session `s`, `done` or failed. What comes after is in it afresh: a connection's has many ends.
    fn end(&self, at: &crate::temp::Sessions, s: &str, done: bool) {
        if self.owes.load(Ordering::Acquire) {
            drop(After { at, s, owed: self.take(), committed: done });
        }
    }
}

/// An implicit block (`Block`), as whoever opened it holds it: the Postgres door for a connection's life, ended at each of its
/// messages' ends, or a script for its run (`in_block`). Dropped, by a client gone or a run cancelled, it ends as a failed one
/// does.
pub struct Opened {
    at: Arc<crate::temp::Sessions>,
    s: String,
    block: Arc<Block>,
    changes: Option<Arc<AtomicU64>>, // (a door's: how many times its session's settings changed, whoever changed them: `watching`)
}

impl Opened {
    pub fn new(at: &Arc<crate::temp::Sessions>, s: &str) -> Opened { Opened { at: at.clone(), s: s.to_string(), block: Default::default(), changes: None } }

    /// `new`, for a door that tells its client what changed in the session: the book counts it while this is held (`changes`).
    #[cfg(feature = "doors")]
    pub fn watching(at: &Arc<crate::temp::Sessions>, s: &str) -> Opened {
        let (mut opened, changes) = (Opened::new(at, s), Arc::<AtomicU64>::default());
        at.book.lock().unwrap().watched.insert(s.to_string(), changes.clone());
        opened.changes = Some(changes);
        opened
    }

    /// The session, for what runs in this block (`temp::SESSION`).
    pub fn named(&self) -> crate::temp::Named { crate::temp::Named { block: Some(self.block.clone()), ..crate::temp::Named::new(self.s.clone(), self.at.clone()) } }

    /// Whether what runs next was sent as several statements, or as one, whose SET LOCAL is warned of (`lone`).
    pub fn several(&self, yes: bool) { self.block.several.store(yes, Ordering::Relaxed); }

    /// Was it said to be several (`several`)?
    #[cfg(feature = "doors")]
    pub fn is_of_several(&self) -> bool { self.block.several.load(Ordering::Relaxed) }

    /// The next statement runs in it now. `more`: others were sent behind it, so if it writes it begins their transaction
    /// (`together`); a statement sent alone, or the last with none begun before it, runs as it does outside a block.
    #[cfg(feature = "doors")]
    pub fn begins(&self, more: bool) {
        self.block.nth.fetch_add(1, Ordering::Relaxed);
        self.block.apart.store(false, Ordering::Relaxed);
        self.block.begins.store(more, Ordering::SeqCst);
    }

    /// The statement `begins` said went through: one that committed by itself (`apart`) is written, whatever comes after it.
    #[cfg(feature = "doors")]
    pub fn ran(&self) {
        if self.block.apart.swap(false, Ordering::Relaxed) {
            self.block.stays.store(self.block.nth.load(Ordering::Relaxed), Ordering::Relaxed);
        }
    }

    /// Does it hold writes to land (`land`)?
    #[cfg(feature = "doors")]
    pub fn open(&self) -> bool { self.block.open.load(Ordering::SeqCst) }

    /// What an error that ends its statements leaves written, said for its client: those up to the last that committed by
    /// itself (`apart`). None: nothing, as Postgres leaves it.
    #[cfg(feature = "doors")]
    pub fn written(&self) -> Option<String> {
        let first = match self.block.stays.load(Ordering::Relaxed) {
            0 => return None,
            1 => "statement".to_string(),
            n => format!("{n} statements"),
        };
        Some(format!("what the first {first} sent with it wrote stays written: one that a transaction can't hold commits by itself, and what came before it too"))
    }

    /// How many times the session's settings have changed since it was opened (`watching`): a door that tells its client what
    /// changed looks no further while it stands (`pg::Backend::report`), whatever other sessions set.
    #[cfg(feature = "doors")]
    pub fn changes(&self) -> u64 { self.changes.as_ref().map_or(0, |c| c.load(Ordering::Acquire)) }

    /// Its statements are over, `done` or ended by an error: what they left is done (`Block::end`). One that left nothing pays
    /// a load and a compare. What they wrote and has not landed (`land`) is dropped, its row locks let go: an error's, a
    /// cancelled one's, or a client's that went.
    pub fn end(&self, done: bool) {
        self.several(false);
        self.block.begins.store(false, Ordering::SeqCst); // (first: one stopped and still on its way out begins none after this, `start`)
        if let Some(t) = self.block.taken(&self.at, &self.s) {
            release_txn(&t);
        }
        self.block.nth.store(0, Ordering::Relaxed);
        self.block.stays.store(0, Ordering::Relaxed);
        self.block.end(&self.at, &self.s, done);
    }
}

impl Drop for Opened {
    fn drop(&mut self) {
        self.end(false);
        if self.changes.is_some() {
            self.at.book.lock().unwrap().watched.remove(&self.s);
        }
    }
}

/// A savepoint: the transaction's kept writes and reads as they were when it was taken. ROLLBACK TO puts them back, and lets go
/// of the row locks taken since (ADR-184).
#[derive(Clone)]
struct Mark {
    name: String,
    part: u32, // (the locks taken since are of this part of the transaction, or a later one: `Txn::part`)
    tables: BTreeMap<String, Changes>,
    reads: BTreeMap<String, Reads>,
    kept: Kept,
    keys: BTreeMap<String, Vec<String>>, // (each keyed table's key whose rows it kept: a DROP since forgets its `ByKey`)
    sets: Option<Sets>, // (its session's settings then, if it had SET one)
    own: usize,         // (how many changes of its session's own objects it had kept then: `Owed::own`)
    waits: Waits,       // (which keys waited then: `Txn::waits`)
    moved: bool,        // a table it had made then goes by another name since (`Txn::moved`): what runs at once couldn't be forgotten here (`made_at_once`)
}

/// What the open transaction kept as one of its statements began (`as_began`): what the parts of a WITH that writes read, each of
/// which sees the data as it was before the statement (`reading_as`). Its own tables' pointers with it (`Kept::own`); no part does DDL.
pub(crate) struct Began {
    id: String,
    tables: BTreeMap<String, Changes>,
    own: Vec<Pointed>,
}

/// What a statement in progress has written so far, out of its transaction's sight while a part of it reads (`reading_as`): each table
/// it wrote, with the rows and keys the transaction kept of it, and as they were `before`; and its own tables' pointers.
struct Aside {
    tables: Vec<(String, Option<Changes>, Option<ByKey>)>,
    before: BTreeMap<String, Changes>,
    own: Vec<Pointed>,
    over: tokio::sync::watch::Sender<()>, // (gone with this: what waits for the rows to be back, `all_there`)
}

impl Aside {
    /// Puts away what `t` has kept of the tables of `keys` since `began`: each with the keys of the rows it had then.
    fn of(t: &mut Txn, began: &Began, keys: Vec<(String, Option<ByKey>)>) -> Aside {
        let mut aside = Aside { tables: vec![], before: BTreeMap::new(), own: std::mem::replace(&mut t.kept.own, began.own.clone()), over: tokio::sync::watch::channel(()).0 };
        for (name, key) in keys {
            let was = began.tables.get(&name).cloned();
            let now = match &was {
                Some(was) => t.tables.insert(name.clone(), was.clone()),
                None => t.tables.remove(&name),
            };
            let by = match key {
                Some(key) => t.by_key.insert(name.clone(), key),
                None => t.by_key.remove(&name),
            };
            aside.before.extend(was.map(|was| (name.clone(), was)));
            aside.tables.push((name, now, by));
        }
        aside
    }

    /// Puts them back. What another statement of the transaction kept meanwhile (one sent beside this one, in progress before: `next` lets
    /// none begin) would be lost, so it fails the transaction.
    fn back(self, t: &mut Txn) {
        for (name, now, by) in self.tables {
            let there = t.tables.remove(&name);
            if !match (&there, self.before.get(&name)) { (Some(a), Some(b)) => a.same(b), (a, b) => a.is_none() && b.is_none() } {
                t.failed.get_or_insert_with(|| format!("two of its statements at once wrote {name}"));
            }
            t.by_key.remove(&name);
            t.tables.extend(now.map(|c| (name.clone(), c)));
            t.by_key.extend(by.map(|by| (name, by)));
        }
        t.kept.own = self.own;
    }
}

/// What the session's open transaction keeps now, for the parts of the statement that begins (`reading_as`). None: none is open.
pub(crate) fn as_began() -> Option<Began> { with_txn(|t| Began { id: t.id.clone(), tables: t.tables.clone(), own: t.kept.own.clone() }) }

/// The tables whose rows the transaction `t` has kept or let go of since `began`.
fn changed_of<'a>(t: &'a Txn, began: &'a Began) -> impl Iterator<Item = &'a String> { t.tables.iter().filter(|(n, c)| !began.tables.get(*n).is_some_and(|was| was.same(c))).map(|(n, _)| n) }

/// The tables that the statement which began at `began` has changed so far, by name or by what follows a FOREIGN KEY.
pub(crate) fn changed_since(began: &Began) -> Vec<String> { with_txn(|t| changed_of(t, began).cloned().collect()).unwrap_or_default() }

/// Runs `read`, a part that only reads of the statement that began at `began`, over the data as it was then: what the statement's parts
/// wrote since is out of the transaction's sight until it ends, dropped midway too. So whatever way it is read (a plan, a key looked up,
/// a table of the transaction's own), it reads as it would have before them. An error where the transaction ended meanwhile.
pub(crate) async fn reading_as<F: Future>(began: &Began, read: F) -> Result<F::Output> {
    /// The session's transaction, whose rows go back as this is dropped.
    struct Back<'a>(&'a crate::temp::Named, &'a str);
    impl Drop for Back<'_> {
        fn drop(&mut self) {
            at_in(&self.0.at, &self.0.name, |t| {
                if let Some(aside) = t.aside.take_if(|_| t.id == self.1) {
                    aside.back(t);
                }
            });
        }
    }
    let here = crate::temp::here().context(NO_SESSION)?;
    let now = |f: &mut dyn FnMut(&mut Txn)| at_in(&here.at, &here.name, |t| still(t, &began.id).map(|()| f(t))).unwrap_or_else(|| Err(ended_since()));
    let back = loop {
        all_there(&here.at, &here.name).await; // (another statement of the session may have a part that reads)
        let mut wrote: Vec<(String, Option<Vec<String>>)> = vec![];
        now(&mut |t| wrote = changed_of(t, began).map(|n| (n.clone(), t.by_key.get(n).map(|by| by.key.clone()))).collect())?;
        // (worked out with no session waiting for it: as many rows as the transaction had kept)
        let keys = wrote.into_iter().map(|(n, key)| Ok((n.clone(), key.map(|key| ByKey::of(&key, began.tables.get(&n))).transpose()?))).collect::<Result<Vec<_>>>()?;
        let (mut keys, mut put) = (Some(keys), false);
        now(&mut |t| {
            put = t.aside.is_none() && changed_of(t, began).eq(keys.iter().flatten().map(|(n, _)| n));
            if put {
                t.aside = Some(Aside::of(t, began, keys.take().unwrap_or_default()));
            }
        })?;
        if put {
            break Back(&here, &began.id);
        }
    };
    let out = read.await;
    drop(back);
    now(&mut |_| ())?;
    Ok(out)
}

/// Waits while a part of a statement of session `s` reads what was there before it (`reading_as`): its transaction isn't all there till then,
/// so no other statement of the session, nor its COMMIT, goes on beside it.
async fn all_there(at: &crate::temp::Sessions, s: &str) {
    while let Some(mut over) = at_in(at, s, |t| t.aside.as_ref().map(|a| a.over.subscribe())).flatten() {
        let _ = over.changed().await; // (an error: it is over)
    }
}

/// Runs `write`, a part of the statement that began at `began` which changes rows of a table that a part before it wrote: other rows
/// than that part's (`unwritten`).
pub(crate) fn beside<F: Future>(began: &Arc<Began>, write: F) -> impl Future<Output = F::Output> + use<F> { BESIDE.scope(began.clone(), write) }

/// The rows `old` of `table` that a write changes are none that the parts of its statement before it wrote (`beside`). Postgres's one snapshot
/// shows it no row that another part added, and leaves one that another part changed as that part made it; here it would see what they
/// wrote, so it is refused.
fn unwritten(table: &str, old: &[RecordBatch]) -> Result<()> {
    let Ok(began) = BESIDE.try_with(Arc::clone) else { return Ok(()) };
    let ids = |b: &RecordBatch| b.column_by_name(crate::text::ROW_ID).map(|c| c.as_primitive::<Int64Type>().iter().flatten().collect::<Vec<_>>()).unwrap_or_default();
    let was = began.tables.get(table).map_or(0, |c| c.new.len());
    // (rows are kept behind those there, which stay in their places: `add_rows`, `drop_rows`)
    let wrote: HashSet<i64> = with_txn(|t| t.tables.get(table).map(|c| c.new.iter().skip(was).flat_map(ids).collect())).flatten().unwrap_or_default();
    match old.iter().flat_map(ids).any(|id| wrote.contains(&id)) {
        true => Err(crate::codes::coded("0A000", format!("two parts of the statement change one row of {table}: each would see it as it was before the statement; change it in two statements"))),
        false => Ok(()),
    }
}

/// The DDL a transaction keeps until COMMIT (step 10: `kept_ddl`, `index_kept`), as one: a savepoint takes it whole and ROLLBACK
/// TO puts it back whole (`Mark`), its end forgets it, and what runs at once leaves it and every savepoint's (`Txn::ran`). So a
/// kind added here is saved, restored and forgotten with the rest (12-06 audit M13).
#[derive(Clone, Default)]
struct Kept {
    made: Vec<Made>,         // the tables it made, in order: its own until COMMIT
    dropped: Vec<Dropped>,   // the tables it dropped that were there before it: theirs until COMMIT
    dropped_by: Option<crate::log::By>, // who dropped them, its first DROP's: what its COMMIT names when it wrote no rows (`Commit::by`)
    altered: Vec<Altered>,   // the tables it altered, in the order of their first ALTER: its own until COMMIT
    renamed: Vec<Renamed>,   // the tables it renamed (RENAME TO), in order: under their new names to it until COMMIT
    indexes: Vec<KeptIndex>, // the indexes it made, in order: its own until COMMIT, written at once by `made_at_once`
    own: Vec<Pointed>,       // the own tables it wrote (I9t), in the order of their first INSERT: their pointers moved at COMMIT
    fed: Vec<(crate::column_lineage::Write, crate::rights::Scope)>, // the writes whose column lineage is noted at COMMIT (`fed_at_commit`): ROLLBACK forgets them
    restarted: BTreeMap<String, crate::seq::Sequence>, // the counters its TRUNCATE … RESTART IDENTITY started again, as its own rows count them: everyone's once its COMMIT is in (`restart`)
    drafted: Option<Arc<drafted::Drafting>>, // its views, types, functions, comments and schemas (ADR-185)
}

/// The name a table's kept copy says dropped it (`ddl::Dropped::by`), of who did, `by`: the node's own (`auth::user_named`) for none.
fn user_of(by: Option<&crate::log::By>) -> &str { by.map_or(crate::auth::NODE_USER, |b| b.user.as_str()) }

impl Kept {
    /// The entries of the tables it made, renamed and altered, under the names they have in the transaction.
    fn entries(&self) -> impl Iterator<Item = (&String, &Arc<TableMeta>)> {
        let renamed = self.renamed.iter().map(|r| (&r.to, &r.meta));
        self.made.iter().map(|m| (&m.name, &m.meta)).chain(renamed).chain(self.altered.iter().map(|a| (&a.name, &a.meta)))
    }

    /// Does it keep nothing?
    fn is_empty(&self) -> bool {
        let Kept { made, dropped, dropped_by, altered, renamed, indexes, own, fed, restarted, drafted } = self;
        made.is_empty() && dropped.is_empty() && dropped_by.is_none() && altered.is_empty() && renamed.is_empty() && indexes.is_empty() && own.is_empty() && fed.is_empty() && restarted.is_empty() && drafted.is_none()
    }

    /// The lake's name now for the table this transaction calls `name`: a hidden one, for a table it made. It stays while the
    /// transaction renames the table, so what is kept for COMMIT names tables by it.
    fn lake_name(&self, name: &str) -> String { self.renamed.iter().find(|r| r.to == name).map_or_else(|| name.to_string(), |r| r.from.clone()) }

    /// Does it hold a table the transaction made, plain or under a hidden name, that it calls `name`?
    fn makes(&self, name: &str) -> bool { self.made.iter().any(|m| m.name == name) || self.renamed.iter().any(|r| r.made && r.to == name) }

    /// Entry `m` of `r`, a table it made under a hidden name or renamed, as the transaction's statements read it: with the FOREIGN
    /// KEYs it made on it (`Renamed::links`), and each one's parent by the transaction's name for it, never a hidden one. None: as
    /// it is, with no such key.
    fn named(&self, r: &Renamed, m: &TableMeta) -> Option<TableMeta> {
        if r.links.is_empty() && !m.constraints.iter().any(|c| c.is_link()) {
            return None;
        }
        let mut m = m.clone();
        for l in &r.links {
            m.constraints.insert(l.at.min(m.constraints.len()), l.link.clone());
        }
        let names: Vec<(&str, &str)> = self.renamed.iter().map(|r| (r.from.as_str(), r.to.as_str())).collect();
        crate::ddl::follow(&mut m, &names);
        Some(m)
    }

    /// The FOREIGN KEYs to table `parent` on the tables it made under hidden names, renamed or altered, each with its table's name
    /// as the transaction has it. A key an altered table's ALTER added counts (`Alter::Link`), as the lake's records don't have it.
    fn links_to<'a>(&'a self, parent: &'a str) -> impl Iterator<Item = (&'a str, &'a Constraint)> + 'a {
        let names = move |c: &Constraint| c.is_link() && c.references.as_ref().is_some_and(|(p, _)| p == parent);
        let renamed = self.renamed.iter().flat_map(move |r| r.meta.constraints.iter().filter(move |c| names(c)).map(move |c| (r.to.as_str(), c)));
        let altered = self.altered.iter().flat_map(move |a| {
            let added = move |c: &Constraint| a.alters.iter().any(|x| matches!(x, Alter::Link { link } if link.id == c.id));
            a.meta.constraints.iter().filter(move |c| names(c) && added(c)).map(move |c| (a.name.as_str(), c))
        });
        renamed.chain(altered)
    }

    /// The FOREIGN KEYs to table `name` name it `to` from now on (`rename_kept`): on the tables that carry them, by their names as
    /// the transaction has them.
    fn follow(&mut self, name: &str, to: &str) {
        let children: BTreeSet<String> = self.links_to(name).map(|(child, _)| child.to_string()).collect();
        for r in self.renamed.iter_mut().filter(|r| children.contains(&r.to)) {
            let mut m = (*r.meta).clone();
            crate::ddl::follow(&mut m, &[(name, to)]);
            r.meta = Arc::new(m);
        }
        for a in self.altered.iter_mut().filter(|a| children.contains(&a.name)) {
            let mut m = (*a.meta).clone();
            crate::ddl::follow(&mut m, &[(name, to)]);
            a.meta = Arc::new(m);
        }
    }
}

impl Txn {
    /// `alter` of table `name`, kept with those before it: the table is `meta` from now on. Who holds a UNIQUE's value is looked at
    /// again: a column may have taken another's name.
    fn altered(&mut self, name: &str, read: Option<Read>, alter: Alter, meta: Arc<TableMeta>) {
        self.uniques.retain(|(table, _), _| table != name);
        match self.kept.altered.iter_mut().find(|a| a.name == name) {
            Some(a) => {
                a.alters.push(alter);
                (a.meta, a.seen) = (meta, None);
            }
            None => self.kept.altered.push(Altered { name: name.to_string(), read, alters: vec![alter], meta, seen: None }),
        }
    }

    /// A table it made, and maybe wrote, is `to` from now on: what it keeps by the table's name follows. Who holds a UNIQUE's value
    /// is looked at again, as for a table made afresh.
    fn moved(&mut self, name: &str, to: &str) {
        fn follow<T>(kept: &mut BTreeMap<String, T>, name: &str, to: &str) {
            if let Some(x) = kept.remove(name) {
                kept.insert(to.to_string(), x);
            }
        }
        follow(&mut self.tables, name, to);
        follow(&mut self.by_key, name, to);
        follow(&mut self.reads, name, to);
        self.uniques.retain(|(table, _), _| table != name && table != to);
        self.kept.altered.iter_mut().filter(|a| a.name == name).for_each(|a| a.name = to.to_string());
        self.kept.indexes.iter_mut().filter(|i| i.index.table == name).for_each(|i| i.index.table = to.to_string());
        self.kept.fed.iter_mut().filter(|(w, _)| w.target == name).for_each(|(w, _)| w.target = to.to_string());
        self.waits.named = std::mem::take(&mut self.waits.named).into_iter().map(|(mark, waits)| (crate::links::marked_as(mark, name, to), waits)).collect();
        if self.waits.off.remove(name) {
            self.waits.off.insert(to.to_string());
        }
        self.marks.iter_mut().for_each(|m| m.moved |= m.kept.makes(name));
    }

    /// Forgets the rows it gave an added column's value (`Changes::filled`) and when it read them, here and in each savepoint: they are
    /// in (`filled_at_once`). Not a savepoint's own rows that it took back since.
    fn unfilled(&mut self, name: &str) {
        let marks = self.marks.iter_mut().map(|m| (&mut m.tables, &mut m.reads));
        for (tables, reads) in std::iter::once((&mut self.tables, &mut self.reads)).chain(marks) {
            if tables.get(name).is_none_or(|c| c.filled || !pending(c)) {
                (tables.remove(name), reads.remove(name));
            }
        }
        self.by_key.remove(name);
        self.uniques.retain(|(table, _), _| table != name);
    }

    /// Takes out of its kept DDL, and every savepoint's, what `forget` takes (`made_at_once`: what ran at once is kept no more).
    fn ran(&mut self, forget: impl Fn(&mut Kept)) {
        forget(&mut self.kept);
        self.marks.iter_mut().for_each(|m| forget(&mut m.kept));
    }
}

/// An index a transaction keeps until COMMIT (step 10, T11: `index_kept`): made as `index::made` makes it, on its table as the
/// transaction names it, and written by the leader at COMMIT with the rest (`write_changes_in`), or at once when a statement
/// runs at once (`made_at_once`). Nothing else sees it before.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct KeptIndex {
    pub name: String,
    pub index: crate::index::Index,
}

/// An own table this transaction wrote (I9t, `own_kept`): the move of its pointer its COMMIT makes (`Commit::own`: from the
/// metadata its first INSERT read, to the one its last wrote), its entry as its statements read it (`own_in`: the pointer at
/// `to`), and when its first INSERT wrote, by this node's monotonic clock (`commit` refuses a move older than `STAGED_FOR`,
/// whose files the orphan pass may have taken: tier.rs `own_orphans`).
#[derive(Clone)]
struct Pointed {
    pointer: crate::adopt::Pointer,
    meta: Arc<TableMeta>,
    since: Instant,
}

/// How long an own table's staged metadata waits for its COMMIT (`Pointed::since`): half the orphan pass's day. A span this node
/// measured, against a span the bucket's clock measures: no clock is compared with another's (R3).
const STAGED_FOR: Duration = Duration::from_secs(12 * 3600);

/// A table a transaction made (step 10, T1: l3/step10-txn-ddl-plan.md): its CREATE TABLE's definition, and the entry it
/// gives, which the transaction's statements read and write as the table's until COMMIT, where the leader makes it again
/// from the definition and writes it in the commit that appends its rows (`write_changes`). Nobody else sees it before.
#[derive(Clone)]
struct Made {
    name: String,
    spec: String,
    meta: Arc<TableMeta>,
}

/// A table a transaction dropped that was there before it (step 10, T2: l3/step10-txn-ddl-plan.md): its statements read no
/// table of the name (`own_in`), everyone else reads it until COMMIT, where the leader drops it as `ddl::drop_table` does, in
/// the commit that writes the rest of the transaction, if it is still the table the DROP read (`is`; 40001 otherwise).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct Dropped {
    pub name: String,
    #[serde(default)]
    pub purge: bool,
    /// The table the DROP read (`store::Itself`).
    #[serde(default)]
    pub made: Option<(u64, u64)>,
    #[serde(default)]
    pub marks: Option<String>,
    pub folder: String,
}

impl Dropped {
    fn of(name: &str, meta: &TableMeta, purge: bool) -> Self {
        Dropped { name: name.to_string(), purge, made: meta.made, marks: meta.whose(), folder: meta.folder(name).to_string() }
    }

    /// Is `meta` the table the DROP read?
    fn is(&self, meta: &TableMeta) -> bool { meta.itself(&self.name) == Itself { made: self.made, marks: self.marks.clone(), folder: self.folder.clone() } }
}

/// An ALTER TABLE a transaction keeps until COMMIT (step 10, T3a: l3/step10-t3a-plan.md): none changes a row it kept (an added
/// column is NULL in them, by name: `fit::conform`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub enum Alter {
    /// `ADD [COLUMN] c type [FIRST | AFTER b]` (`write::column_added`)
    Add { column: String, sql_type: String, #[serde(default)] place: Option<crate::ddl::Place> },
    /// `ALTER [COLUMN] c SET DEFAULT e` (Some), `DROP DEFAULT` (None) (`defaults::changed`)
    Default { column: String, expr: Option<String> },
    /// `ALTER [COLUMN] c DROP NOT NULL` (`defaults::changed`)
    Nullable { column: String },
    /// `RENAME [COLUMN] c TO to` (`ddl::column_changed`, step 10, T3b)
    Rename { column: String, to: String },
    /// `DROP [COLUMN] [IF EXISTS] c` (`ddl::column_changed`)
    Drop { column: String, #[serde(default)] if_exists: bool },
    /// `ALTER [COLUMN] c [SET DATA] TYPE t`, which only widens (`ddl::column_changed`)
    Type { column: String, sql_type: String },
    /// `ALTER [COLUMN] c FIRST | AFTER b` (`ddl::column_placed`)
    Place { column: String, place: crate::ddl::Place },
    /// `ADD [COLUMN] c type NOT NULL | DEFAULT e …` (`defaults::column_filled`): of a table with no rows, which COMMIT finds empty still, or
    /// whose rows this transaction gave the value as of commit `Filled::read` (`filled_kept`), where none came since (`defaults::unwritten`)
    Fill(crate::ddl::Filled),
    /// `ADD … FOREIGN KEY`, one Pondra enforces, on a table that was there or a plain one made here: its columns by their stored
    /// names, its parent by the lake's name for it now (as `KeptLink`). COMMIT proves it (`links::proved`).
    Link { link: Constraint },
    /// `DROP CONSTRAINT` of a FOREIGN KEY; `parent`: the table it named, by the lake's name (`unlinked`)
    Unlink { name: String, parent: String },
    /// `SET NOT NULL` of `column` (`defaults::set_not_null`), which the rows held when the ALTER looked at commit `at`: COMMIT looks
    /// again where a row came since (`rules_proved`). `at` is serialized with a default, as an older leader never reads it.
    NotNull { column: String, #[serde(default)] at: u64 },
    /// `ADD CHECK name (condition)`, kept as `NotNull`
    Check {
        name: String,
        condition: String,
        #[serde(default)]
        at: u64,
        /// `ADD CHECK … NOT VALID` (`constraints::unproven_added`): the id its mark is put with, and its rows are not looked at (`rule`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unproven: Option<String>,
    },
    /// `ADD UNIQUE` enforced, its columns by SQL's names, kept as `NotNull`
    Unique { rule: Constraint, #[serde(default)] at: u64 },
    /// `DROP CONSTRAINT` of a CHECK or an enforced UNIQUE, by its name (`constraints::unruled`)
    Unrule { name: String },
}

impl Alter {
    /// Made to table `name`'s entry `m`, as at once but not written: the puts that go with it (an added column's, `column_added`;
    /// what reads the table by position, `keep_readers`), and those readers. None: it changes nothing (a column dropped IF EXISTS
    /// that isn't there, a type it has, a place it is at). `carry`: with the views and grants a RENAME takes along (`column_changed`), asked alone. Its `$deleted` table follows the entry the ALTERs make (`ddl::deleted_follows`).
    /// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    fn made<'a>(&'a self, lake: &'a Lake, name: &'a str, m: &'a mut TableMeta, carry: bool) -> futures::future::BoxFuture<'a, Result<Option<(Vec<(String, Vec<u8>)>, Vec<String>)>>> {
        Box::pin(self.made_body(lake, name, m, carry))
    }

    /// `made`'s body, as its box polls it.
    async fn made_body(&self, lake: &Lake, name: &str, m: &mut TableMeta, carry: bool) -> Result<Option<(Vec<(String, Vec<u8>)>, Vec<String>)>> {
        use crate::ddl::Change;
        let change = match self {
            Alter::Link { link } => {
                // (a COMMIT sent again finds it in the entry already: nothing to do)
                if m.constraints.iter().any(|c| c.id == link.id) { return Ok(None); }
                if crate::constraints::taken(name, m, &link.name) {
                    return Err(crate::rules::create::name_taken(name, &link.name, false));
                }
                m.constraints.push(link.clone());
                return Ok(Some(Default::default()));
            }
            Alter::Unlink { name: key, .. } => {
                let before = m.constraints.len();
                m.constraints.retain(|c| !(c.name == *key && c.kind == crate::table_record::Kind::ForeignKey));
                if m.constraints.len() == before {
                    return Err(crate::codes::coded("42704", format!("constraint \"{key}\" of relation \"{name}\" does not exist")));
                }
                return Ok(Some(Default::default()));
            }
            // (the rows are looked at where they are kept and at COMMIT, `rules_proved`: here the entry only)
            Alter::NotNull { column, .. } => {
                crate::constraints::ruled(name, m, &crate::constraints::Rule::NotNull(column.clone()))?;
                return Ok(Some(Default::default()));
            }
            Alter::Check { name: check, condition, unproven, .. } => {
                match unproven {
                    Some(id) => crate::constraints::unproven_added(name, m, check, condition, id.clone())?,
                    None => crate::constraints::ruled(name, m, &crate::constraints::Rule::Check(check.clone(), condition.clone()))?,
                }
                return Ok(Some(Default::default()));
            }
            Alter::Unique { rule, .. } => {
                crate::constraints::ruled(name, m, &crate::constraints::Rule::Key(rule.clone()))?;
                return Ok(Some(Default::default()));
            }
            Alter::Unrule { name: gone } => {
                // (a UNIQUE the catalog's keys rest on is refused here as a DROP of it is: 2BP01)
                if m.constraints.iter().any(|c| c.name == *gone && c.is_checked_unique()) {
                    let uses = crate::links::rest_on(lake, name, m, gone).await?;
                    if !uses.is_empty() {
                        return Err(crate::ddl::constraint_used(gone, name, &uses));
                    }
                }
                if crate::constraints::unruled(m, gone).is_none() {
                    return Err(crate::codes::coded("42704", format!("constraint \"{gone}\" of relation \"{name}\" does not exist")));
                }
                return Ok(Some(Default::default()));
            }
            Alter::Add { column, sql_type, place } => return Ok(Some(crate::write::column_added(lake, name, m, column, sql_type, place.as_ref()).await?)),
            Alter::Fill(f) => return Ok(Some(crate::defaults::column_filled(lake, name, m, f).await?)),
            Alter::Default { column, expr } => return crate::defaults::changed(lake, name, m, column, Change::Default(expr.clone())).await.map(|puts| Some((puts, vec![]))),
            Alter::Nullable { column } => return crate::defaults::changed(lake, name, m, column, Change::NotNull(false)).await.map(|puts| Some((puts, vec![]))),
            Alter::Place { column, place } => return crate::ddl::column_placed(lake, name, m, column, place).await,
            Alter::Rename { to, .. } => Change::Rename(to.clone()),
            Alter::Drop { if_exists, .. } => Change::Drop { if_exists: *if_exists },
            Alter::Type { sql_type, .. } => Change::Type(sql_type.clone()),
        };
        // (`carry` false: a kept RENAME refuses while a view names the column; `ddl_now` at once carries such views: `alter_column`)
        Ok(crate::ddl::column_changed(lake, name, m, self.column(), change, carry).await?.map(|_| Default::default()))
    }

    /// A column's ALTER as a transaction keeps it, for the kinds it keeps, looked at as of `at` (not ADD GENERATED … AS IDENTITY,
    /// whose sequence is made at once, as CREATE SEQUENCE's; an ADD COLUMN is a statement of its own: `kept_ddl`).
    fn of(column: &str, change: &crate::ddl::Change, at: u64) -> Option<Alter> {
        use crate::ddl::Change;
        let column = column.to_string();
        Some(match change {
            Change::Default(expr) => Alter::Default { column, expr: expr.clone() },
            Change::NotNull(false) => Alter::Nullable { column },
            Change::NotNull(true) => Alter::NotNull { column, at },
            Change::Identity { .. } | Change::Fill(_) => return None,
            Change::Rename(to) => Alter::Rename { column, to: to.clone() },
            Change::Drop { if_exists } => Alter::Drop { column, if_exists: *if_exists },
            Change::Type(sql_type) => Alter::Type { column, sql_type: sql_type.clone() },
            Change::Place(place) => Alter::Place { column, place: place.clone() },
        })
    }

    /// The column it alters.
    fn column(&self) -> &str {
        match self {
            Alter::Link { link } => &link.name,
            Alter::Unlink { name, .. } | Alter::Unrule { name } | Alter::Check { name, .. } => name,
            Alter::Unique { rule, .. } => &rule.name,
            Alter::NotNull { column, .. } => column,
            Alter::Add { column, .. } | Alter::Default { column, .. } | Alter::Nullable { column } | Alter::Rename { column, .. } | Alter::Drop { column, .. } | Alter::Type { column, .. } | Alter::Place { column, .. } | Alter::Fill(crate::ddl::Filled { column, .. }) => column,
        }
    }

    /// The column it adds whose value the transaction gave the rows itself (`filled_kept`).
    fn filled(&self) -> Option<&crate::ddl::Filled> {
        match self {
            Alter::Fill(f) if f.read.is_some() => Some(f),
            _ => None,
        }
    }

    /// Does it add a column?
    fn adds(&self) -> bool { matches!(self, Alter::Add { .. } | Alter::Fill(_)) }

    /// The rule a kept ALTER adds, and the commit it looked at its rows at (`at`): what COMMIT looks at again (`rules_proved`).
    fn rule(&self) -> Option<(crate::constraints::Rule, u64)> {
        use crate::constraints::Rule;
        match self {
            Alter::NotNull { column, at } => Some((Rule::NotNull(column.clone()), *at)),
            // (a NOT VALID CHECK's rows are looked at by VALIDATE alone, so COMMIT doesn't look at them: no rule here)
            Alter::Check { name, condition, at, unproven: None, .. } => Some((Rule::Check(name.clone(), condition.clone()), *at)),
            Alter::Unique { rule, at } => Some((Rule::Key(rule.clone()), *at)),
            _ => None,
        }
    }

    /// Does it change what other engines read of a published table (its columns, their names, types or order)?
    fn shown(&self) -> bool { !matches!(self, Alter::Default { .. } | Alter::Nullable { .. } | Alter::Link { .. } | Alter::Unlink { .. } | Alter::NotNull { .. } | Alter::Check { .. } | Alter::Unique { .. } | Alter::Unrule { .. }) }

    /// Made at once (`made_at_once`): as the statement would have run outside a transaction.
    /// `meta` is the table's entry as this transaction left it: a key's own columns come from it, by the lake's name for it now.
    async fn now(&self, app: &crate::app::App, name: &str, meta: &TableMeta) -> Result<Value> {
        use crate::ddl::{Change, Ddl};
        let column = |column: &str, change| Ddl::AlterColumn { table: name.to_string(), column: column.to_string(), change };
        match self {
            // (a key the transaction took off again is not in the entry: nothing to make)
            Alter::Link { link } => match meta.logical_ref().constraints.iter().find(|c| c.id == link.id).cloned() {
                Some(it) => crate::write::ddl_now(app, Ddl::Constraint { table: name.to_string(), change: crate::constraints::Change::Add(it, false) }).await,
                None => Ok(Value::Null),
            },
            // (its key may be one never made: IF EXISTS)
            Alter::Unlink { name: key, .. } => crate::write::ddl_now(app, Ddl::Constraint { table: name.to_string(), change: crate::constraints::Change::Drop { name: key.clone(), if_exists: true, cascade: false } }).await,
            Alter::Add { column, sql_type, place } => crate::write::add_column_now(app, name, column, sql_type, place.clone()).await,
            Alter::Default { column: c, expr } => crate::write::ddl_now(app, column(c, Change::Default(expr.clone()))).await,
            Alter::Nullable { column: c } => crate::write::ddl_now(app, column(c, Change::NotNull(false))).await,
            Alter::Rename { column: c, to } => crate::write::ddl_now(app, column(c, Change::Rename(to.clone()))).await,
            Alter::Drop { column: c, if_exists } => crate::write::ddl_now(app, column(c, Change::Drop { if_exists: *if_exists })).await,
            Alter::Type { column: c, sql_type } => crate::write::ddl_now(app, column(c, Change::Type(sql_type.clone()))).await,
            Alter::Place { column: c, place } => crate::write::ddl_now(app, column(c, Change::Place(place.clone()))).await,
            // (one whose rows are the transaction's own: the table it made has none in the lake)
            Alter::Fill(f) => crate::write::ddl_now(app, column(&f.column, Change::Fill(Box::new(crate::ddl::Filled { read: None, ..f.clone() })))).await,
            Alter::NotNull { column: c, .. } => crate::write::ddl_now(app, column(c, Change::NotNull(true))).await,
            Alter::Check { name: n, condition, unproven, .. } => {
                let change = match unproven {
                    Some(_) => crate::constraints::Change::AddUnproven(n.clone(), condition.clone()),
                    None => crate::constraints::Change::AddCheck(n.clone(), condition.clone()),
                };
                crate::write::ddl_now(app, Ddl::Constraint { table: name.to_string(), change }).await
            }
            Alter::Unique { rule, .. } => crate::write::ddl_now(app, Ddl::Constraint { table: name.to_string(), change: crate::constraints::Change::Add(rule.clone(), false) }).await,
            Alter::Unrule { name: key } => crate::write::ddl_now(app, Ddl::Constraint { table: name.to_string(), change: crate::constraints::Change::Drop { name: key.clone(), if_exists: true, cascade: false } }).await,
        }
    }

    /// A kept batch of the table's rows (`Changes`), which hold its columns under SQL's names, as this ALTER leaves them: a
    /// renamed column under its new name, a dropped one taken out (so a column added again under the name is NULL in them, as in
    /// Postgres), a retyped one cast (`to`: the column as the new entry has it). The rest as it is (review item 7).
    fn reshaped(&self, b: &RecordBatch, to: Option<&datafusion::arrow::datatypes::Field>) -> Result<RecordBatch> {
        use datafusion::arrow::datatypes::Field;
        let s = b.schema();
        let (mut fields, mut columns): (Vec<Arc<Field>>, Vec<ArrayRef>) = (vec![], vec![]);
        for (f, c) in s.fields().iter().zip(b.columns()) {
            match self {
                Alter::Rename { column, to: new } if f.name() == column => {
                    fields.push(Arc::new(f.as_ref().clone().with_name(new)));
                    columns.push(c.clone());
                }
                Alter::Drop { column, .. } if f.name() == column => {}
                Alter::Type { column, .. } if f.name() == column => {
                    let to = to.context("the retyped column")?;
                    columns.push(crate::rules::fit::strict_to(c, to)?);
                    fields.push(Arc::new(to.clone().with_name(column).with_nullable(f.is_nullable())));
                }
                _ => {
                    fields.push(f.clone());
                    columns.push(c.clone());
                }
            }
        }
        let options = datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new_with_metadata(fields, s.metadata().clone())), columns, &options)?)
    }
}

/// A table a transaction altered (`Alter`), which its statements read as `meta` until COMMIT and everyone else reads as it was.
/// `read`: the table its first ALTER read; None for one the transaction made (`Made`), whose ALTERs the leader makes on the
/// entry it makes from the CREATE TABLE. At COMMIT the leader makes `alters` again, in order, on the table there, which must be
/// the one `read` names, its columns in the same order (`Read::is`; 40001 otherwise), and writes it in the commit with the rest.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct Altered {
    pub name: String,
    #[serde(default)]
    pub read: Option<Read>,
    pub alters: Vec<Alter>,
    #[serde(skip)]
    meta: Arc<TableMeta>,
    /// The table's entry `read_in` last read, and `meta` laid over it: read again while that is the entry.
    #[serde(skip)]
    seen: Option<(Arc<TableMeta>, Arc<TableMeta>)>,
}

/// A table a transaction renamed (step 10, T3c: l3/step10-t3c-plan.md): one that was there before it, which it hasn't written,
/// made, altered or dropped. Its statements read it as `to` (its rows as the lake has them under `from`: `read_in`, `stored_as`)
/// and no table as `from`, until COMMIT, where the leader renames it as `ddl::rename` does (`write_changes`), in the commit with
/// the rest, if it is still the table read (40001 otherwise). Everyone else reads it as `from` until then. A rename of `to` again
/// changes `to`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct Renamed {
    pub from: String,
    pub to: String,
    pub read: Read,
    /// The setting its RENAME said (`WITH (binding = …)`): its readers and grants follow by it (`ddl::readers_follow`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<crate::ddl::Binding>,
    /// `from` is the table a CREATE TABLE of this transaction made, under a hidden name (step 10, T8, T10: `made_as`): its COMMIT
    /// makes `to` (42P07 if another session made it meanwhile), and its end drops it otherwise (`Staged`).
    #[serde(default)]
    pub made: bool,
    /// The FOREIGN KEYs the transaction made on it, one it made, that its hidden entry hasn't (`link_kept`), in order: its COMMIT
    /// writes them there first (`write_links`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<KeptLink>,
    /// The entry the RENAME read: what `own_in` gives for `to` (read as the lake has it now, `read_in`), its links with their
    /// parents as the transaction names them (`Kept::named`).
    #[serde(skip)]
    meta: Arc<TableMeta>,
}

/// A FOREIGN KEY a transaction made, on a table it made (`Renamed::links`): `link` as the entry has it, but its parent by the
/// lake's name for it now (a hidden one for a table the transaction made, itself too; the old one for one it renamed), which its
/// COMMIT's renames change to the name it has by then (`ddl::follow`); at `at` among the table's constraints, so the entry is the
/// one the same statements make outside a transaction.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct KeptLink {
    pub at: usize,
    pub link: Constraint,
}

/// A table a CREATE TABLE in a transaction made under a hidden name (step 10, T8, T10: `made_as`), dropped once the transaction
/// ends, whatever ends it (ROLLBACK, a failed COMMIT, the idle end, the session's end), unless its COMMIT named it (`named`):
/// after the answer, as its job's table alone (`write::drop_made`). A node that stops first leaves it to the stale sweep
/// (`replace::drop_stale_staged`).
struct Staged {
    name: String,
    job: String,
    drop: Option<(crate::app::App, crate::auth::Principal)>,
}

impl Drop for Staged {
    fn drop(&mut self) {
        let Some((app, by)) = self.drop.take() else { return };
        if tokio::runtime::Handle::try_current().is_err() {
            return; // (no runtime: the node is gone, and the stale sweep lets it go)
        }
        let (name, job, node) = (std::mem::take(&mut self.name), std::mem::take(&mut self.job), app.lake.node.clone());
        // (at once: the session may have begun another transaction meanwhile, which this is none of; as `by` and in its session,
        // as `write::Undo`'s drop is)
        node.tasks.spawn_as(crate::auth::caller(), async move {
            if let Err(e) = Box::pin(at_once(crate::write::drop_made(&app, &name, &job, &by))).await {
                eprintln!("left {name} as it is, the table a transaction's CREATE TABLE made: its drop after the transaction ended didn't answer: {e:#}");
            }
        });
    }
}

/// The table an ALTER read (`Altered`): as `Dropped` names one (when it was made, its marks' own name, its folder), and its
/// columns in SQL's order (`TableMeta::placings`' last: their stored names, so a rename leaves it, an added or moved column
/// doesn't). A transaction's INSERTs without a column list put their values by that order.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)] // (`Commit::sent`)
pub struct Read {
    #[serde(default)]
    pub made: Option<(u64, u64)>,
    #[serde(default)]
    pub marks: Option<String>,
    pub folder: String,
    pub order: u64,
}

impl Read {
    fn of(name: &str, meta: &TableMeta) -> Self { Read { made: meta.made, marks: meta.whose(), folder: meta.folder(name).to_string(), order: meta.order_placed() } }

    /// Is `meta` the table read, with its columns in the order read?
    fn is(&self, name: &str, meta: &TableMeta) -> bool { self.names(name, meta) && meta.order_placed() == self.order }

    /// Is `meta` the table read, whatever its columns are by now?
    fn names(&self, name: &str, meta: &TableMeta) -> bool { meta.itself(name) == Itself { made: self.made, marks: self.marks.clone(), folder: self.folder.clone() } }
}

/// Every session's transaction, and whether the upkeep loop runs (`upkeep`): one lock for all of it. A node's sessions
/// hold it (`temp::Sessions::book`).
#[derive(Default)]
pub(crate) struct Book {
    txns: HashMap<String, Txn>,
    upkeep: bool,
    talking: HashMap<String, usize>, // (the sessions with a door's message in progress, by name: `talking`)
    watched: HashMap<String, Arc<AtomicU64>>, // (how many times the settings of each session a door tells its client of changed, by name: `changed`)
    wake: Arc<tokio::sync::Notify>, // (a transaction's idle limit got shorter: the upkeep loop looks again now, `upkeep`)
}

impl Book {
    /// How often the upkeep loop looks (`upkeep`): every third of a lock's lease, and a quarter of the shortest idle limit
    /// of the open transactions (the node's when none), at most every 30 s.
    fn tick(&self) -> Duration {
        let idle = self.txns.values().filter(|t| t.state == State::Open).map(|t| t.idle.after).min().unwrap_or_else(idle_limit);
        (crate::locks::lease() / 3).min(idle / 4).min(Duration::from_secs(30)).max(Duration::from_millis(10))
    }
}

tokio::task_local! {
    /// Set by `at_once` around the statements that run at once in an open transaction (DDL, and the two steps of
    /// CREATE TABLE … AS): `statement` lets them through as they are. Whether they read the lake as it is, without what the
    /// transaction made of its own (`unowned`): not a CREATE TABLE … AS whose table the transaction keeps (`made_as`).
    static AT_ONCE: bool;
    /// The transaction a statement began in (`began`; None: in none its client began): it keeps nothing in another (`its_own`).
    static BEGAN: Option<String>;
    /// Set by `kept_whole` around one statement's DDL: what can't be kept until COMMIT ends it, instead of running at once.
    static WHOLE: ();
    /// Set by `narrow`: a statement run as a transaction of its own because its COMMIT must check it (`links::takes`), whose rows
    /// are locked, or more of them are its leader's (`Wide`).
    static NARROW: ();
    /// Set by `emptied` around the DELETEs of one TRUNCATE, in a client's transaction or one of its own: a parent's rows go before its
    /// children's, and in a transaction all of them are looked at together at COMMIT (the tables were asked first, `links::truncatable`).
    /// No action runs for them (`empties`): a TRUNCATE empties what names it, as Postgres's does, and nothing else.
    static EMPTIED: ();
    /// Set by `beside` around a write in a WITH that changes rows of a table that a part before it wrote.
    static BESIDE: Arc<Began>;
}

/// A statement `kept_whole` ran can't be kept until COMMIT: nothing of it was done.
#[derive(Debug)]
struct NotKept;

impl std::fmt::Display for NotKept {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("runs at once, a commit of its own") }
}

impl std::error::Error for NotKept {}

fn whole() -> bool { WHOLE.try_with(|_| ()).is_ok() }

/// Runs `body`, the DDL of one statement that says several changes (`ALTER TABLE t DROP COLUMN a, ADD COLUMN b …`, `DROP TABLE a,
/// b`), as one transaction of its own (`as_one`), so that a refusal of one of them changes nothing, as Postgres's one statement.
/// None, with nothing done: one of them can't be kept until COMMIT (ADD PRIMARY KEY, a view's DROP …), or a transaction
/// is open, or one of the statements sent with it (`sent_together`), which keeps them itself; each runs by itself then.
pub async fn kept_whole<T, F, Fut>(app: &crate::app::App, job: Option<String>, body: F) -> Result<Option<Option<T>>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    if open() || sent_together() || whole() || leader_needed(app).is_err() {
        return Ok(None);
    }
    if let Some(j) = &job {
        if crate::write::ran_apart(&app.lake, j).await? {
            return Ok(None); // (sent again, and run one by one the first time: each finds its own mark, where run as one the first would miss what it dropped)
        }
    }
    // (what its steps say is said once they stand: one by one, they say it again)
    let (out, said) = crate::routines::with_notices(WHOLE.scope((), as_one(app, job, false, body))).await;
    if out.as_ref().is_err_and(|e| e.chain().any(|c| c.is::<NotKept>())) {
        return Ok(None);
    }
    said.into_iter().for_each(crate::routines::heard);
    out.map(Some)
}

/// Ended transactions are kept this long, so their sessions get the refusal (25P03) and not a new transaction.
const ENDED_FOR: Duration = Duration::from_secs(3600);

const NO_SESSION: &str = "a transaction is a session's: a Postgres connection's, or the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>; over MCP, the Mcp-Session-Id that initialize gave; over Flight SQL, BeginTransaction)";
/// Refused where a transaction word is run as SQL in a transaction Flight SQL began (`command`, and flight.rs's check before
/// a statement runs): the protocol's own BeginTransaction and EndTransaction end it.
pub const PROTOCOL_OWN: &str = "Flight SQL's transactions are the protocol's own: BeginTransaction (ADBC: autocommit off), then EndTransaction (commit or rollback); BEGIN, COMMIT and ROLLBACK aren't run as SQL";
/// Separates a key's parts as text: in a lock's name and in the keys the overlay filters on.
pub const KEY_SEP: &str = "\u{1}";
/// A statement that may take row locks (`FOR UPDATE`, `FOR SHARE`, and the weaker `FOR NO KEY UPDATE` and `FOR KEY SHARE`,
/// which take the same locks here): checked before anything is parsed, so a statement without one costs nothing.
static LOCKING: crate::text::Look = crate::text::Look::new(&["update", "share"], || regex::Regex::new(r"(?i)\bfor\s+(?:no\s+key\s+update|key\s+share|update|share)\b").expect("a regex"));
/// May `sql` take row locks (`locked_read`)? Its words alone are read: a string that holds them says yes too, but for the ones a
/// long text's strings hold (a bulk INSERT's data), whose statement would be parsed for them once more.
pub(crate) fn may_lock(sql: &str) -> bool { LOCKING.is_match(sql) && !(sql.len() >= crate::text::SHAPED && in_strings(sql)) }

/// Is every lock clause that `sql` holds in one of its strings? Told by the quotes before each, which `''` leaves as they were. Not
/// said where anything but a string may hold a quote: an escape, a quoted name, a dollar quote, a comment.
fn in_strings(sql: &str) -> bool {
    let (mut from, mut inside) = (0, false);
    !sql.contains(['\\', '"', '$']) && !sql.contains("--") && !sql.contains("/*") && LOCKING.places(sql).all(|at| {
        inside ^= sql[from..at].bytes().filter(|b| *b == b'\'').count() % 2 == 1;
        from = at;
        inside
    })
}
pub(crate) const NESTED_LOCK: &str = "a row lock in a view, a cursor, a COPY or another statement's query isn't taken here: lock one table's rows, in a SELECT of its own";
const NO_ROWS: &str = "FOR UPDATE isn't taken with GROUP BY, HAVING, DISTINCT, an aggregate, or a UNION, INTERSECT or EXCEPT: their rows are no table's";
const MERGE_TABLE: &str = "is a merge table: its rows add up as they're read, so UPDATE and DELETE aren't taken; insert rows that add up to the change";

// ---------------------------------------------------------------- the book

/// The open transaction of session `s` in `at`'s book, with the book locked for `f` (None: the session has none open).
fn at_in<R>(at: &crate::temp::Sessions, s: &str, f: impl FnOnce(&mut Txn) -> R) -> Option<R> {
    at.book.lock().unwrap().txns.get_mut(s).filter(|t| t.state == State::Open).map(f)
}

/// The open transaction of session `s` at the request's node (`temp::here`), with the book locked for `f` (None: the
/// session has none open, or there is no request).
fn at<R>(s: &str, f: impl FnOnce(&mut Txn) -> R) -> Option<R> {
    crate::temp::here().and_then(|n| at_in(&n.at, s, f))
}

/// `at`, for a transaction its client began: one an implicit block's statements began (`together`) is none to a transaction's
/// words, nor to what its client is told of it, as Postgres has it.
fn at_begun<R>(s: &str, f: impl FnOnce(&mut Txn) -> R) -> Option<R> { at(s, |t| t.implicit.is_none().then(|| f(t))).flatten() }

/// `at` for the current session.
fn with_txn<R>(f: impl FnOnce(&mut Txn) -> R) -> Option<R> { at(&crate::temp::current()?, f) }

/// The open transaction's author, if it has none yet: its first write's that went through (W1), which its COMMIT names (`Commit::by`).
fn first_author(by: impl FnOnce() -> crate::log::By) { with_txn(|t| { t.by.get_or_insert_with(by); }); }

/// The idle limit that ended session `s`'s transaction, if the idle timeout ended it, with no transaction word since.
fn ended(s: &str) -> Option<Idle> { crate::temp::here().and_then(|n| ended_in(&n.at, s)) }

/// `ended`, for session `s` of the node's sessions `at`.
fn ended_in(at: &crate::temp::Sessions, s: &str) -> Option<Idle> { at.book.lock().unwrap().txns.get(s).filter(|t| t.state != State::Open).map(|t| t.idle) }

/// The session's open transaction's snapshot, if it has one: every read in it is as of then.
pub fn snapshot() -> Option<u64> { with_txn(|t| t.snapshot) }

/// The commit a write's checks read the lake as of: its transaction's snapshot. None, as of now, for one that runs at once (`at_once`), whose
/// rows are in as it writes them: what it made before them, a table whose FOREIGN KEY marks its parent, came after the snapshot, so the
/// log would send rows checked as of then back each time (`log::let_go`).
pub(crate) fn checks_at() -> Option<u64> { snapshot().filter(|_| !unowned()) }

/// The snapshot of this session's REPEATABLE READ transaction, if one is open: each of its statements reads every table as
/// it was then, whatever was tiered since (`query::table_read`).
pub fn repeatable() -> Option<u64> { with_txn(|t| (t.level == Level::Repeatable).then_some(t.snapshot)).flatten() }

/// Is a transaction open in this session, ended by the idle timeout or not? Its statements go through `gate`.
pub fn open() -> bool { crate::temp::SESSION.try_with(|s| s.as_ref().is_some_and(|n| held(&n.at, &n.name))).unwrap_or(false) }

/// Is a transaction open that its client began (`at_begun`)?
pub fn begun() -> bool { crate::temp::current().and_then(|s| at_begun(&s, |_| ())).is_some() }

/// A write's column lineage, kept by the session's open transaction until its COMMIT notes it (`commit`), so a ROLLBACK
/// (or one to a savepoint before it) notes nothing. Given back when no transaction keeps the write's rows (none open, or
/// a statement run at once), for the caller to note now.
pub fn fed_at_commit(w: crate::column_lineage::Write, scope: &crate::rights::Scope) -> Option<crate::column_lineage::Write> {
    if once() {
        return Some(w);
    }
    let mut w = Some(w);
    let _ = with_own(|t| t.kept.fed.push((w.take().expect("taken once"), scope.clone()))); // (refused: as where none is open)
    w
}

/// What a committed transaction's writes' columns came from (`fed_at_commit`), noted now.
async fn noted(app: &crate::app::App, fed: Vec<(crate::column_lineage::Write, crate::rights::Scope)>) {
    for (w, scope) in fed {
        Box::pin(crate::column_lineage::note(app, w, &scope)).await;
    }
}

/// Does the session have a transaction in `at`'s book (open, or ended)? Keeps its temporary tables.
pub fn held(at: &crate::temp::Sessions, session: &str) -> bool { at.book.lock().unwrap().txns.contains_key(session) }

/// Is a door's message in progress on session `s` (`talking`)? The reaper asks it, under the sessions' lock: one answering its client isn't idle.
pub fn answering(at: &crate::temp::Sessions, s: &str) -> bool { at.book.lock().unwrap().talking.contains_key(s) }

/// The current session's open transaction's id, if it has one (a cursor without HOLD lives as long as it).
pub fn id() -> Option<String> { with_txn(|t| t.id.clone()) }

/// Is a write in the session's open transaction pending on `table` (rows it kept)?
pub fn touched(table: &str) -> bool { with_txn(|t| t.tables.get(table).is_some_and(pending)).unwrap_or(false) }

/// The entry of a table of `lake` this session's open transaction made or altered (`kept_ddl`), as its own statements read and
/// write it: None for any other name or lake, outside a transaction, and under `at_once`, so DDL that runs at once and the
/// leader's COMMIT never see it.
pub fn made_in(lake: &Lake, name: &str) -> Option<Arc<TableMeta>> { own_in(lake, name).flatten() }

/// What this session's open transaction has of its own of table `name` of `lake`, as its statements read it: Some(Some), a
/// table it made or altered (`made_in`), or an own table it wrote, its pointer at the metadata its last INSERT wrote (`Pointed`); Some(None), one it dropped (step 10, T2), which they read as no table whatever the lake has until
/// COMMIT. None: nothing of its own (the lake's entry as it is), and outside a transaction and under `at_once`.
pub fn own_in(lake: &Lake, name: &str) -> Option<Option<Arc<TableMeta>>> {
    if unowned() {
        return None;
    }
    let own = with_txn(|t| {
        if !t.lake.upgrade().is_some_and(|l| std::ptr::eq(&*l, lake)) {
            return None;
        }
        // (an ALTER's entry first: a table it made and then altered reads as altered; then one it renamed to the name, which
        // its old name no longer is; then an own table it wrote, at the metadata its last INSERT wrote, I9t)
        let altered_or_made = t.kept.altered.iter().find(|a| a.name == name).map(|a| &a.meta).or_else(|| t.kept.made.iter().find(|m| m.name == name).map(|m| &m.meta));
        let own = || t.kept.own.iter().find(|p| p.pointer.table == name).map(|p| &p.meta); // (an own table it wrote: at its staged metadata, I9t)
        match altered_or_made.or_else(|| t.kept.renamed.iter().find(|r| r.to == name).map(|r| &r.meta)).or_else(own) {
            Some(m) => Some(Some(m.clone())),
            None => (t.kept.dropped.iter().any(|d| d.name == name) || t.kept.renamed.iter().any(|r| r.from == name)).then_some(None),
        }
    })
    .flatten();
    if own.is_some() {
        crate::store::Draft::beside(name);
    }
    own
}

/// `all`, the indexes that `lake` has, as this session's open transaction has them: none on a table it dropped, those on one it
/// renamed under its new name, and the ones it made, which are its own until COMMIT (`KeptIndex`).
pub(crate) fn indexes_in(lake: &Lake, all: &mut Vec<(String, crate::index::Index)>) {
    if unowned() {
        return;
    }
    with_txn(|t| {
        if !t.lake.upgrade().is_some_and(|l| std::ptr::eq(&*l, lake)) {
            return;
        }
        all.retain(|(_, i)| !t.kept.dropped.iter().any(|d| d.name == i.table));
        for (_, i) in all.iter_mut() {
            if let Some(r) = t.kept.renamed.iter().find(|r| !r.made && r.from == i.table) {
                i.table = r.to.clone();
            }
        }
        all.extend(t.kept.indexes.iter().map(|k| (k.name.clone(), k.index.clone())));
    });
}

/// The tables this session's open transaction made or altered in `lake` (its own entries), and the ones it dropped and didn't
/// make again (`own_in`), for a statement that reads or lists every table (`query::session_reading`, `pg_catalog`). Empty
/// outside a transaction and under `at_once`.
pub fn own_tables_in(lake: &Lake) -> (Vec<String>, Vec<String>) {
    if unowned() {
        return Default::default();
    }
    with_txn(|t| match t.lake.upgrade().is_some_and(|l| std::ptr::eq(&*l, lake)) {
        true => {
            let own: Vec<String> = t.kept.made.iter().map(|m| &m.name).chain(t.kept.altered.iter().filter(|a| a.read.is_some()).map(|a| &a.name)).chain(t.kept.renamed.iter().map(|r| &r.to)).chain(t.kept.own.iter().map(|p| &p.pointer.table)).cloned().collect();
            let gone = t.kept.dropped.iter().map(|d| &d.name).chain(t.kept.renamed.iter().map(|r| &r.from)).filter(|n| !own.contains(n)).cloned().collect();
            (own, gone)
        }
        false => Default::default(),
    })
    .unwrap_or_default()
}

/// Does a COPY FROM STDIN into `table` keep its rows in this session's open transaction (step 10, T4: `copied`), as an
/// INSERT's are, or a keyed table's as the rows they replace (`copied`)? For a table with row ids (as an INSERT in a
/// transaction asks: `stored_table`) that isn't a merge table. Then the transaction's id, which each chunk's rows are kept
/// under. None: no transaction open (or `at_once`), or another table, whose COPY runs at once as before, its notice saying so.
pub async fn copy_kept(lake: &Lake, table: &str) -> Result<Option<String>> {
    if once() {
        return Ok(None);
    }
    let Some(id) = with_own(|t| t.id.clone())? else { return Ok(None) };
    let stored = match own_in(lake, table) {
        Some(Some(m)) => m,
        Some(None) => bail!("no table {table}"), // (it dropped it: nothing is written to it, now or at COMMIT)
        None => match lake.cat.meta(&table_key(table)).await? {
            Some(m) => m,
            None => return Ok(None), // (no table: the COPY's own refusal says so)
        },
    };
    Ok((stored.ids && stored.merge.is_empty()).then_some(id))
}

/// A COPY's rows kept in memory until COMMIT may take a quarter of the node's memory for queries (`kept`: its bytes so far);
/// past it the COPY is refused (53200), naming what streams instead.
fn copy_room(kept: usize) -> Result<()> {
    let room = crate::store::memory_limit() / 4;
    if kept > room {
        return Err(crate::codes::coded("53200", format!("a COPY in a transaction keeps its rows in memory until COMMIT, and this one's passed {} MB, a quarter of the node's memory for queries: COPY outside the transaction, where its rows stream to the table, or {}", room >> 20, crate::env::raise_memory())));
    }
    Ok(())
}

/// The rows of a transaction's INSERTs wait in memory as a COPY's do, and may take as much (`room`: `copy_room`'s), all of them
/// together, `more` bytes of the statement that comes to keep its own included; past it that INSERT is refused (53200). They are
/// counted as they come, and only a count past the room looks at what the transaction still holds: a row it deleted, wrote
/// again or rolled back to a savepoint counts no more. Not where its client began none: statements sent together land what they
/// hold (`together`), and a write that runs as one of its own holds what it answers.
fn insert_room(t: &mut Txn, more: usize, room: impl FnOnce() -> usize) -> Result<()> {
    t.inserted += more;
    if t.alone || t.implicit.is_some() || t.inserted < 1 << 20 {
        return Ok(()); // (a small transaction doesn't ask what the node has)
    }
    let room = room();
    if t.inserted > room {
        let held: usize = t.tables.values().flat_map(|c| &c.new).map(RecordBatch::get_array_memory_size).sum();
        t.inserted = t.inserted.min(held + more);
    }
    if t.inserted > room {
        return Err(crate::codes::coded("53200", format!("a transaction's INSERTs keep their rows in memory until COMMIT, and this one's passed {} MB, a quarter of the node's memory for queries: COMMIT more often, load them outside the transaction, where they stream to the table, or {}", room >> 20, crate::env::raise_memory())));
    }
    Ok(())
}

/// A COPY FROM STDIN's rows, shaped by its writer for `made_for`, kept in this session's open transaction `id` as an INSERT's
/// are (`keep`), so its COMMIT writes them with the rest and ROLLBACK drops them (`copy_kept` says which COPY's). They wait in
/// memory, so the COPY's (`kept`: its bytes so far) may hold a quarter of the node's memory for queries; past it the COPY is
/// refused (53200), naming what streams instead. Into a keyed table (step 10, T7) each row replaces its key's, as the COPY
/// outside a transaction writes it (`keep_load`), and a key the chunk gives twice keeps its last row. An enforced UNIQUE's values
/// are checked as each chunk comes, as an INSERT's are at its statement (`unique_values`): those of the rows a keyed table's
/// replaces, read as the transaction sees them, are free.
pub async fn copied(lake: &Lake, table: &str, rows: crate::rules::Shaped, made_for: &Arc<crate::rules::Table>, id: &str, kept: &mut usize, by: &crate::log::By) -> Result<()> {
    *kept += rows.rows().get_array_memory_size();
    copy_room(*kept)?;
    let stored = stored_table(lake, table).await?;
    let key = stored.sql_key();
    let (rows, found) = rows.into_parts();
    if key.is_empty() {
        if stored.enforced() {
            Box::pin(unique_values(lake, table, &stored, None, &[], std::slice::from_ref(&rows))).await?;
        }
        let at = snapshot().context(NO_SESSION)?;
        keep(table, &stored, vec![], vec![rows], made_for, at, Some(vec![]), id)?; // (it read no row)
    } else {
        let (rows, texts) = last_of_each(&rows, key_texts(&rows, &key)?)?;
        if stored.enforced() && rows.num_rows() > 0 {
            let keys = columns_of(&rows, &key)?;
            let replaced = Box::pin(by_query(lake, table, &stored.logical_ref(), &keys, lake.visible())).await?;
            Box::pin(unique_values(lake, table, &stored, None, &replaced, std::slice::from_ref(&rows))).await?;
        }
        keep_load(table, &key, rows, texts, made_for, id)?;
    }
    kept_found(table, id, found)?; // (its checks' counts and rows left out, with its rows)
    first_author(|| by.clone());
    Ok(())
}

/// The columns `names` of `rows`, in that order.
fn columns_of(rows: &RecordBatch, names: &[String]) -> Result<RecordBatch> {
    Ok(rows.project(&names.iter().map(|n| rows.schema().index_of(n)).collect::<std::result::Result<Vec<_>, _>>()?)?)
}

/// A keyed COPY's chunk `rows` (each key once: `last_of_each`) kept in transaction `id` (`copied`). Nothing is read: each row
/// replaces its key's whatever holds it at COMMIT, as the COPY outside a transaction writes it (`write_changes`, by the keys
/// kept in `Changes::loads`), so the COPY costs what it does outside a transaction. Here a row of the transaction's own that
/// holds one of its keys goes (the COPY's is newer), and the table's rows of its keys are taken away for what the transaction
/// reads and checks (`ByKey::gone`: its overlay hides them, and a key the transaction then deletes is free for its INSERT).
fn keep_load(table: &str, key: &[String], rows: RecordBatch, texts: Vec<String>, made_for: &Arc<crate::rules::Table>, id: &str) -> Result<()> {
    with_txn(|t| renamed_unwritten(t, table)).transpose()?;
    if rows.num_rows() == 0 {
        return Ok(());
    }
    let keys = columns_of(&rows, key)?;
    let n = crate::temp::here().context(NO_SESSION)?;
    let mut book = n.at.book.lock().unwrap();
    let t = book.txns.get_mut(&n.name).filter(|t| t.state == State::Open).context("no transaction in progress")?;
    still(t, id)?;
    if let Some(why) = &t.failed {
        return Err(aborted(why)); // (as `keep`'s)
    }
    let c = t.tables.entry(table.to_string()).or_default();
    c.filled = false;
    shaped(c, made_for);
    let by = t.by_key.entry(table.to_string()).or_insert_with(|| ByKey { key: key.to_vec(), ..Default::default() });
    // (looked for only when one of its keys is one of the transaction's own: a load of new keys goes over nothing it kept)
    if texts.iter().any(|k| by.live.contains_key(k)) {
        let these: HashSet<&str> = texts.iter().map(String::as_str).collect();
        let mut mine = HashSet::new();
        for b in c.new.iter().filter(|b| b.num_rows() > 0) {
            let held = BooleanArray::from(key_texts(b, key)?.iter().map(|k| Some(these.contains(k.as_str()))).collect::<Vec<_>>());
            let going = datafusion::arrow::compute::filter_record_batch(b, &held)?;
            if going.num_rows() > 0 {
                by.dropped(&going)?;
                mine.extend(going.column_by_name(crate::text::ROW_ID).context("new rows' ids")?.as_primitive::<Int64Type>().iter().flatten());
            }
        }
        drop_rows(&mut c.new, &mine, Some(&mut *by))?;
        t.turned += 1;
    }
    by.gone.extend(texts.iter().cloned());
    c.loads.push(keys);
    add_rows(&mut t.next, c, Some((by, Some(texts))), rows, made_for)?;
    t.used = Instant::now();
    Ok(())
}

/// The rows a keyed COPY's keys `keys` (the key's columns, SQL's names) find in `table` as of commit `at`, with their
/// `_row_id`, `_created_at` and `_version`, as a DELETE's old rows are: COMMIT deletes them for a COPY's key the transaction
/// then deleted or moved (`write_changes`). One query, the keys as a table of their own, so the files' key ranges prune.
async fn held_rows(lake: &Lake, table: &str, meta: &TableMeta, keys: &RecordBatch, at: u64) -> Result<Vec<RecordBatch>> {
    const KEYS: &str = "__pondra_loaded_keys";
    let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
    let cols = meta.columns().map(|(c, _)| c).chain([crate::text::ROW_ID, crate::text::CREATED, crate::text::VERSION]).map(|c| format!("t.{}", q(c))).collect::<Vec<_>>().join(", ");
    let on = meta.key.iter().map(|k| format!("t.{0} = n.{0}", q(k))).collect::<Vec<_>>().join(" AND ");
    let sql = format!("SELECT {cols} FROM {} AS t JOIN {KEYS} AS n ON {on}", crate::write::sql_name(table));
    let ctx = looked_up_in(lake, crate::constraints::every_row(lake, &sql, at).await?);
    ctx.register_batch(KEYS, keys.clone())?;
    Ok(crate::engine::sql(&ctx, &sql).await?.collect().await?)
}

/// The session a keyed load's keys are looked up in (`held_rows`, `held_rows_in`): `every_row`'s, run as one partition while the
/// node has other requests in flight (`Drain::in_flight`: the doors' requests, and appends under a table's lock, `leader_with`).
/// The keys find few rows: split over the cores (a repartition, each aggregate twice, a task per partition), lookups of loads
/// at once contended for them (4 loaders of a keyed view's table: 83.1k rows/s, so 95.2k), while a lookup alone still ends
/// sooner split (one partition always: a lone loader 3% fewer rows/s).
pub(crate) fn looked_up_in(lake: &Lake, ctx: datafusion::prelude::SessionContext) -> datafusion::prelude::SessionContext {
    if lake.node.drain.in_flight() > 1 {
        ctx.state_ref().write().config_mut().options_mut().execution.target_partitions = 1;
    }
    ctx
}

/// The rows `rows`' keys (each once; `meta` under SQL's names) find in `table` as of commit `at`, what a keyed load's rows replace,
/// which the views that follow the table take back (`TableMeta::taken_back`, keyed views B3: a door's batch, `constraints::append`,
/// and a transaction's COPY, `write_changes`). A point table's keys (`point_table`, `serve::batched`)
/// are read at once by `serve::found_many`, as of now; more, or another table, are one query (`by_query`). Both shaped as
/// `current` shapes a row (`row_schema`), so `change::appends` meets one shape.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
pub(crate) fn replaced_by<'a>(lake: &'a Lake, table: &'a str, meta: &'a TableMeta, rows: &'a RecordBatch, at: u64) -> futures::future::BoxFuture<'a, Result<Vec<RecordBatch>>> {
    Box::pin(replaced_by_body(lake, table, meta, rows, at))
}

/// `replaced_by`'s body, as its box polls it.
async fn replaced_by_body(lake: &Lake, table: &str, meta: &TableMeta, rows: &RecordBatch, at: u64) -> Result<Vec<RecordBatch>> {
    let (rows, _) = last_of_each(rows, key_texts(rows, &meta.key)?)?;
    let keys = columns_of(&rows, &meta.key)?;
    if !(point_table(table, meta) && crate::serve::batched(meta, keys.num_rows())) {
        return by_query(lake, table, meta, &keys, at).await;
    }
    let target = row_schema(meta)?;
    let stored = stored_as(lake, table);
    let (rows, _) = crate::serve::found_many(lake, stored.as_deref().unwrap_or(table), meta, keys.columns(), &target).await?;
    Ok(match rows.num_rows() > 0 {
        true => vec![rows],
        false => vec![],
    })
}

/// The rows `keys` (the key's columns alone, in `meta.key` order, each key once) find in `table` as of commit `at`, by one query:
/// the same answer as `replaced_by`'s point branch (`serve::found_many`), as of `at`. A one-column key's as a filter on the
/// table (`held_rows_in`), else a join (`held_rows`); each row shaped as `row_schema` gives it.
pub(crate) async fn by_query(lake: &Lake, table: &str, meta: &TableMeta, keys: &RecordBatch, at: u64) -> Result<Vec<RecordBatch>> {
    let found = match meta.key.len() == 1 && keys.num_rows() <= IN_KEYS {
        true => held_rows_in(lake, table, meta, keys, at).await?,
        false => held_rows(lake, table, meta, keys, at).await?,
    };
    let target = row_schema(meta)?;
    found.iter().map(|b| crate::query::conform(b, &target)).collect()
}

/// What a batch's keys found before its leader's lock (`found_before`): `replaced_by` as of commit `at`, with its table's entry
/// then: the commit that wrote it (`TableMeta::at`), its `marks` and key. `replaced_since` brings it up to the lock's commit from
/// the log alone.
pub(crate) struct Found {
    at: u64,
    entry: u64,
    marks: Option<String>,
    key: Vec<String>,
    rows: Vec<RecordBatch>,
}

/// The rows `rows`' keys find in `table` now, looked up before the leader's lock (`constraints::queue`, `leader`), while the
/// batches ahead of it commit: the lock then reads only the log since (`replaced_since`), so a keyed table's loaders don't wait
/// one after another on their lookups. None for a table no view takes rows back from (`TableMeta::taken_back`), and when the
/// lookup fails: the lock's own lookup answers then.
pub(crate) async fn found_before(lake: &Lake, table: &str, rows: &RecordBatch) -> Option<Found> {
    if rows.num_rows() == 0 {
        return None; // (before the table's entry is read)
    }
    found_in(lake, table, &*lake.cat.meta(&table_key(table)).await.ok()??, rows).await
}

/// `found_before`, by the table's entry its caller already read (`meta`: the log's, for a routed write, `constraints::queue`).
/// An entry written since is no matter: the lock then looks the keys up again (`replaced_since`).
pub(crate) async fn found_in(lake: &Lake, table: &str, meta: &TableMeta, rows: &RecordBatch) -> Option<Found> {
    if rows.num_rows() == 0 || !meta.taken_back || meta.key.is_empty() {
        return None;
    }
    let meta = meta.logical_ref();
    let at = lake.visible();
    let found = replaced_by(lake, table, &meta, rows, at).await.ok()?;
    Some(Found { at, entry: meta.at, marks: meta.marks.clone(), key: meta.key.clone(), rows: found })
}

/// `replaced_by` now (under the leader's lock), from what the keys found before it (`found`): those rows, with what the log
/// committed since for the keys (each segment's rows as a read derives them, `row_stamps::derive`) taken over them as the table
/// keeps a key's row (`change::kept_and_replaced`: the last, or by `order_by` the greatest, a delete marker none). Rows reach a
/// table through the log alone without writing its entry: every other change writes it (a file commit, rows deleted by
/// position, TRUNCATE, an ALTER, tiering, a restore or a table made again under the name). So the whole lookup again when
/// nothing was found before or the entry was written since, and for a table whose rows a TTL ends (by the clock, with no
/// commit) or whose columns were renamed (the log keeps stored names).
pub(crate) async fn replaced_since(lake: &Lake, table: &str, meta: &TableMeta, rows: &RecordBatch, found: Option<Found>) -> Result<Vec<RecordBatch>> {
    use datafusion::arrow::compute::{concat_batches, filter_record_batch};
    let now = lake.visible();
    let Some(f) = found.filter(|f| f.entry == meta.at && f.marks == meta.marks && f.key == meta.key && meta.ttl.is_none() && !meta.mapped()) else {
        return replaced_by(lake, table, meta, rows, now).await;
    };
    if f.at >= now {
        return Ok(f.rows);
    }
    let target = row_schema(meta)?;
    let marked: datafusion::arrow::datatypes::SchemaRef = Arc::new(Schema::new([target.fields().to_vec(), vec![Arc::new(datafusion::arrow::datatypes::Field::new("_deleted", DataType::Boolean, true))]].concat()));
    let keys: HashSet<String> = key_texts(rows, &meta.key)?.into_iter().collect();
    let stored = stored_as(lake, table);
    let mut since = vec![];
    for (n, seg) in lake.segments_after(f.at).await?.into_iter().filter(|(n, _)| *n <= now) {
        let mut pos = 0;
        for b in lake.segment_rows(n, &seg, stored.as_deref().unwrap_or(table)).await?.iter() {
            let ours = BooleanArray::from(key_texts(b, &meta.key)?.iter().map(|k| Some(keys.contains(k))).collect::<Vec<_>>());
            let b_ours = filter_record_batch(&crate::row_stamps::derive(b, n, pos, seg.ts_ms)?, &ours)?;
            pos += b.num_rows() as u64;
            if b_ours.num_rows() > 0 {
                since.push(crate::query::conform(&b_ours, &marked)?);
            }
        }
    }
    if since.is_empty() {
        return Ok(f.rows);
    }
    let since = concat_batches(&marked, &since)?;
    let before = concat_batches(&target, &f.rows.iter().map(|b| crate::query::conform(b, &target)).collect::<Result<Vec<_>>>()?)?;
    // (a key's row found before stands unless the log since has rows of the key: then the one the table keeps of them all)
    let touched: HashSet<String> = key_texts(&since, &meta.key)?.into_iter().collect();
    let hit = key_texts(&before, &meta.key)?.iter().map(|k| touched.contains(k)).collect::<Vec<_>>();
    let pick = |want: bool| BooleanArray::from(hit.iter().map(|h| Some(*h == want)).collect::<Vec<_>>());
    let (stands, over) = (filter_record_batch(&before, &pick(false))?, filter_record_batch(&before, &pick(true))?);
    let (kept, back) = crate::change::kept_and_replaced(meta, &since, Some(&over))?;
    let gone: HashSet<String> = back.as_ref().map(|b| key_texts(b, &meta.key)).transpose()?.unwrap_or_default().into_iter().collect();
    let still = BooleanArray::from(key_texts(&over, &meta.key)?.iter().map(|k| Some(!gone.contains(k))).collect::<Vec<_>>());
    Ok(vec![stands, filter_record_batch(&over, &still)?, crate::query::conform(&kept, &target)?].into_iter().filter(|b| b.num_rows() > 0).collect())
}

/// The most keys `replaced_by` reads as one `IN` filter: a list that long is still one hash set in the plan.
const IN_KEYS: usize = 10_000;

/// `held_rows` of a one-column key, as one filter on it (`KeysIn`), which the keyed table's fold takes to every scan
/// (`query::newest_frame`), so only the keys' rows are folded: a join folds the whole table first (1,000 keys of 100,000 rows:
/// about 10 ms, where the join takes 30).
async fn held_rows_in(lake: &Lake, table: &str, meta: &TableMeta, keys: &RecordBatch, at: u64) -> Result<Vec<RecordBatch>> {
    let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
    let cols = meta.columns().map(|(c, _)| c).chain([crate::text::ROW_ID, crate::text::CREATED, crate::text::VERSION]).map(q).collect::<Vec<_>>().join(", ");
    let sql = format!("SELECT {cols} FROM {}", crate::write::sql_name(table));
    let ctx = looked_up_in(lake, crate::constraints::every_row(lake, &sql, at).await?);
    let read = crate::engine::sql(&ctx, &sql).await?;
    let key = &meta.key[0];
    // (the keys as the plan reads the column: `IN` cast its values so too)
    let set = datafusion::arrow::compute::cast(keys.column(0), read.schema().field_with_unqualified_name(key)?.data_type())?;
    Ok(read.filter(KeysIn::among(datafusion::prelude::ident(key), set)?)?.collect().await?)
}

/// The rows whose one-column key is one of a set of keys (`held_rows_in`): one value in a plan however many keys there are,
/// where `key IN (…)` is an expression per key, which every rule walked, copied and hashed at each scan it reached (the fold of
/// a keyed table is 2k - 1 scans: a keyed view's load of 1,000-row batches spent 70% of its CPU planning its lookups, 12-10).
/// Checked as `IN` checks (DataFusion's hash set of the keys, `InListExpr`): NULL where `IN` gives NULL.
#[derive(Debug)]
struct KeysIn {
    set: Arc<datafusion::physical_expr::expressions::InListExpr>, // (over `of`'s one column)
    of: datafusion::arrow::datatypes::SchemaRef,
    signature: datafusion::logical_expr::Signature,
}

impl PartialEq for KeysIn {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.set, &other.set) }
}

impl Eq for KeysIn {}

impl std::hash::Hash for KeysIn {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { std::ptr::hash(Arc::as_ptr(&self.set), h) }
}

impl KeysIn {
    /// `key` among `set` (the key's values, of its type), with their range beside it, by which a scan prunes its files
    /// (it prunes by an `IN` of 20 values at most).
    fn among(key: datafusion::prelude::Expr, set: ArrayRef) -> Result<datafusion::prelude::Expr> {
        use datafusion::logical_expr::{Accumulator, ScalarUDF, Signature, Volatility};
        use datafusion::functions_aggregate::min_max::{MaxAccumulator, MinAccumulator};
        let typ = set.data_type().clone();
        let of = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new("k", typ.clone(), true)]));
        let column = Arc::new(datafusion::physical_expr::expressions::Column::new("k", 0));
        let set_of = datafusion::physical_expr::expressions::InListExpr::try_new_from_array(column, set.clone(), false, &of)?;
        let among = ScalarUDF::new_from_impl(KeysIn { set: Arc::new(set_of), of, signature: Signature::any(1, Volatility::Immutable) }).call(vec![key.clone()]);
        let bound = |a: &mut dyn Accumulator| a.update_batch(&[set.clone()]).and_then(|()| a.evaluate()).ok().filter(|v| !v.is_null());
        let range = || Some((bound(&mut MinAccumulator::try_new(&typ).ok()?)?, bound(&mut MaxAccumulator::try_new(&typ).ok()?)?));
        // (none for a type with no min, nor for floats: NaN sorts past every one)
        Ok(match (!typ.is_floating()).then(range).flatten() {
            Some((lo, hi)) => key.clone().gt_eq(datafusion::prelude::lit(lo)).and(key.lt_eq(datafusion::prelude::lit(hi))).and(among),
            None => among,
        })
    }
}

impl datafusion::logical_expr::ScalarUDFImpl for KeysIn {
    fn name(&self) -> &str { "pondra_keys_in" }

    fn signature(&self) -> &datafusion::logical_expr::Signature { &self.signature }

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> { Ok(DataType::Boolean) }

    fn invoke_with_args(&self, args: datafusion::logical_expr::ScalarFunctionArgs) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::physical_expr::PhysicalExpr;
        let typ = self.of.field(0).data_type();
        let a = args.args[0].to_array(args.number_rows)?;
        // (another type: a NULL, as a join asks whether the filter keeps one, `is_restrict_null_predicate`)
        let a = if a.data_type() == typ { a } else { datafusion::arrow::compute::cast(&a, typ)? };
        self.set.evaluate(&RecordBatch::try_new(self.of.clone(), vec![a])?)
    }
}

/// `rows` keeping each key's last row (`texts`: their keys' texts, `key_texts`), in the rows' order, with those rows' texts: what a
/// COPY of a key's rows leaves.
fn last_of_each(rows: &RecordBatch, texts: Vec<String>) -> Result<(RecordBatch, Vec<String>)> {
    let mut seen = HashSet::new();
    let mut keep = vec![false; texts.len()];
    for (i, k) in texts.iter().enumerate().rev() {
        keep[i] = seen.insert(k.as_str());
    }
    if keep.iter().all(|k| *k) {
        return Ok((rows.clone(), texts));
    }
    let texts = texts.into_iter().zip(&keep).filter(|(_, k)| **k).map(|(t, _)| t).collect();
    Ok((datafusion::arrow::compute::filter_record_batch(rows, &BooleanArray::from(keep))?, texts))
}

/// Table `name`'s entry as this session's transaction reads its rows (`query::session_reading`), given its own (`made_in`): a
/// table it made as it has it; one it altered as the lake has it now, its files and its log as they are (tiered, compacted and
/// written to meanwhile: READ COMMITTED), with the columns its ALTERs made (`TableMeta::with_columns_of`). That table must be
/// the one the ALTER read, its columns in that order (`Read::is`): otherwise its COMMIT can't go either, 40001 now.
pub async fn read_in(lake: &Lake, name: &str, own: Arc<TableMeta>) -> Result<Arc<TableMeta>> {
    // (one it renamed to the name: the lake's entry of its old name, as it is now, if it is still the table the RENAME read)
    if let Some(r) = with_txn(|t| t.kept.renamed.iter().find(|r| r.to == name && Arc::ptr_eq(&r.meta, &own)).cloned()).flatten() {
        let there = lake.cat.meta(&table_key(&r.from)).await?.filter(|m| r.read.is(&r.from, m)).ok_or_else(|| renamed_away(&r.from, &r.to))?;
        return Ok(with_txn(|t| t.kept.named(&r, &there)).flatten().map_or(there, Arc::new));
    }
    let altered = |t: &mut Txn| {
        let a = t.kept.altered.iter().find(|a| a.name == name && Arc::ptr_eq(&a.meta, &own))?;
        let hidden = t.kept.renamed.iter().find(|r| r.made && r.to == name); // (one it made under a hidden name: its rows are there)
        let read = a.read.clone().or_else(|| hidden.map(|r| r.read.clone()))?;
        Some((hidden.map_or_else(|| name.to_string(), |r| r.from.clone()), read, a.seen.clone()))
    };
    let Some((from, read, seen)) = with_txn(altered).flatten() else {
        return Ok(own); // (one it made: nobody else's yet)
    };
    let there = lake.cat.meta(&table_key(&from)).await?.filter(|m| read.is(&from, m)).ok_or_else(|| altered_meanwhile(name, None))?;
    if let Some((_, read_as)) = seen.filter(|(was, _)| Arc::ptr_eq(was, &there)) {
        return Ok(read_as);
    }
    let read_as = Arc::new(there.with_columns_of(&own));
    with_txn(|t| {
        if let Some(a) = t.kept.altered.iter_mut().find(|a| a.name == name && Arc::ptr_eq(&a.meta, &own)) {
            a.seen = Some((there, read_as.clone()));
        }
    });
    Ok(read_as)
}

/// The name the lake keeps table `name`'s rows under, for this session's transaction, when that is another: a table it renamed
/// (`Renamed`), whose log rows and files are its old name's until COMMIT (`query::session_reading` reads them so).
pub fn stored_as(lake: &Lake, name: &str) -> Option<String> {
    if unowned() {
        return None;
    }
    with_txn(|t| t.lake.upgrade().is_some_and(|l| std::ptr::eq(&*l, lake)).then(|| t.kept.renamed.iter().find(|r| r.to == name).map(|r| r.from.clone())).flatten()).flatten()
}

/// A write to `name`, a table this session's transaction renamed (T3c: `statement`, and a COPY's, `pg.rs`), takes the
/// transaction's renames, and what it kept before them, at once first (`made_at_once`), as DDL that runs at once does: the write
/// is then kept as any table's, and nothing that ran before T3c is refused. The notice to send, saying what ran; None for any
/// other name, and for a table its CREATE TABLE made under a hidden name (T9: nobody else writes or reads that one, so its
/// rows are kept under the name and written to it at COMMIT before it is named, `made_rows`).
pub async fn renamed_first(app: &crate::app::App, name: &str) -> Result<Option<String>> {
    if !renamed_there(name) {
        return Ok(None);
    }
    Ok(Box::pin(made_at_once(app, &[])).await?.map(|ran| crate::rules::txn::ran_before_write(name, &ran)))
}

/// What this session's statement reads from here on holds what ran at once in the middle of it, as each statement's snapshot holds what was
/// committed before it (`gate`). REPEATABLE READ keeps its own.
pub(crate) fn caught_up(lake: &Lake) {
    with_txn(|t| if t.level == Level::Committed { t.snapshot = t.snapshot.max(lake.visible()) });
}

/// Does this session's statement read what anyone's reads: no transaction is open, or a READ COMMITTED one that has changed nothing?
/// Its answer may then be one remembered, or be remembered, made as of now (`caught_up`, `App::remembered`).
pub(crate) fn reads_as_anyone() -> bool {
    with_txn(|t| t.level == Level::Committed && t.tables.is_empty() && t.by.is_none() && t.kept.is_empty()).unwrap_or_else(|| !open())
}

/// Did this session's transaction rename a table that was there before it to `name`?
pub fn renamed_there(name: &str) -> bool { with_txn(|t| t.kept.renamed.iter().any(|r| r.to == name && !r.made)).unwrap_or(false) }

/// Is `table`, as a statement names it, one this session's transaction renamed, or its CREATE TABLE made under a hidden name
/// (`Renamed`)?
pub async fn renamed_here(lake: &Lake, table: &str) -> Result<bool> {
    if with_txn(|t| t.kept.renamed.is_empty()).unwrap_or(true) {
        return Ok(false);
    }
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    Ok(other.is_none() && with_txn(|t| t.kept.renamed.iter().any(|r| r.to == name)).unwrap_or(false))
}

/// A write kept for `name`, a table transaction `t` renamed and not yet at once (`keep`, `keep_load`): never, as each write
/// takes the renames at once first (`renamed_first`); its rows would be another table's until COMMIT (0A000). But a table its
/// CREATE TABLE made under a hidden name keeps them (T9: `made_rows`).
fn renamed_unwritten(t: &Txn, name: &str) -> Result<()> {
    match t.kept.renamed.iter().find(|r| r.to == name && !r.made) {
        Some(r) => Err(crate::codes::coded("0A000", format!("{name} is {} renamed in this transaction, which takes effect at COMMIT: its rows are written after COMMIT", r.from))),
        None => Ok(()),
    }
}

/// The refusal for a transaction's RENAME of a table that another statement changed while it ran: dropped, renamed, or made
/// again under the name (40001), or a name taken meanwhile.
fn renamed_away(from: &str, to: &str) -> anyhow::Error {
    crate::codes::coded("40001", format!("could not serialize the transaction's ALTER TABLE {from} RENAME TO {to}: {from} was dropped, renamed or made again while it ran, or {to} was taken. Run it again"))
}

/// A transaction's CREATE TABLE whose table, under its hidden name, is gone at its COMMIT (`made_as`): let go by the stale
/// sweep (`PONDRA_STAGED_SECS`), or dropped by an admin.
fn made_gone(r: &Renamed) -> anyhow::Error {
    crate::codes::coded("40001", format!("could not serialize the transaction's CREATE TABLE {}: the table it made under a hidden name was let go while it ran ({} past PONDRA_STAGED_SECS). Run it again", r.to, r.from))
}

/// Why a rename this transaction kept can't take effect: its table changed (`renamed_away`), or a CREATE TABLE's is gone
/// (`made_gone`).
fn moved_away(r: &Renamed) -> anyhow::Error {
    match r.made {
        true => made_gone(r),
        false => renamed_away(&r.from, &r.to),
    }
}

/// Might `kept_ddl` keep this statement? DDL only, and not under `at_once`: asked before its future is made.
pub fn keeps(stmt: &Stmt) -> bool { matches!(stmt, Stmt::Create(_) | Stmt::Ddl(_) | Stmt::AddColumn(..) | Stmt::AddFilled(_, _, None, _)) && !once() }

/// DDL that is the open transaction's own until COMMIT (step 10, T1 and T2: l3/step10-txn-ddl-plan.md), under READ
/// COMMITTED: a CREATE TABLE of a plain table (no query, key, identity, constraint, partitions or publishing:
/// `write::deferrable`), kept as `Made` (its statements read and write it, nobody else sees it, ROLLBACK forgets it); and a
/// DROP TABLE of this lake's tables, which forgets a table it made and the rows it kept, and keeps the drop of one that was
/// there before as `Dropped` (its statements read no such table, everyone else reads it until COMMIT, ROLLBACK forgets the
/// drop), forgetting the rows it kept for it too; an ALTER TABLE … ADD COLUMN, SET or DROP DEFAULT or DROP NOT NULL of
/// either (T3a: `alter_kept`); a table's RENAME TO (T3c: `rename_kept`); and an ALTER TABLE … ADD of a FOREIGN KEY to a table
/// it made, or DROP of one it added (`link_added`, `link_dropped`). An enforced FOREIGN KEY is kept too, in a transaction, and
/// proved again at COMMIT (`Alter::Link`, `links::proved`): it is in no entry before then, so nobody is held to it. So are its views,
/// types, functions, comments and schemas (`drafted.rs`). None: not such a statement (the rest runs at once: `ddl_at_once`), or no
/// transaction is open.
pub async fn kept_ddl(app: &crate::app::App, stmt: &Stmt, files: bool, by: &crate::auth::Principal) -> Result<Option<Value>> {
    if !once() && crate::links::enforces(stmt) && !(begun() || whole()) {
        return Ok(None); // (sent with others and no BEGIN: its caller lands those before it first, `apart`)
    }
    if once() || with_own(|t| t.level)? != Some(Level::Committed) {
        return Ok(None); // (REPEATABLE READ's snapshot can't hold a table made after it: refused there, `at_once_notice`)
    }
    if again() {
        return Ok(Some(j!({"duplicate": true})));
    }
    let lake = &app.lake;
    caught_up(lake); // (an action of the same ALTER before it may have run at once)
    // (a key this transaction took off is still in the catalog, which would refuse a DROP or RENAME of its parent, or of a column
    // there: that runs at once, after the DROP CONSTRAINT, as `made_at_once` has it)
    for t in ddl_tables(stmt).iter().filter(|_| !leaves_names(stmt)) {
        let (_, name) = crate::ddl::resolve(lake, t).await?;
        if !unlinked(&name).is_empty() {
            return Ok(None);
        }
    }
    if matches!(stmt, Stmt::Create(_) | Stmt::Ddl(_)) {
        crate::constraints::may_reference_in(lake, stmt, &by.scope).await?; // (as `run_listed` asks it: the steps `made_as` takes say no REFERENCES)
    }
    if let Some((name, dropped)) = unindexed(lake, stmt).await? {
        let kept = Box::pin(kept_ddl(app, &dropped, files, by)).await?;
        return Ok(kept.map(|_| j!({"index": name, "dropped": [name]})));
    }
    drafted::name_taken(lake, stmt).await?;
    if let Some(out) = Box::pin(drafted::keep(app, stmt, by)).await? {
        return Ok(Some(out));
    }
    if drafted::in_the_way(lake, stmt).await? {
        return Ok(None);
    }
    match stmt {
        Stmt::Create(c) if c.query.is_some() && !c.or_replace && !c.temporary && !c.external && c.location.is_none() && c.like.is_none() && c.clone.is_none() => {
            Box::pin(made_as(app, c, None, files, by)).await
        }
        Stmt::Create(c) if c.query.is_none() && !c.or_replace && !c.temporary && !c.external && c.location.is_none() && c.clone.is_none() => {
            // (a LIKE's table may be one this transaction made, which `made_as` below, a statement of its own, doesn't see)
            let liked = crate::write::liked(c, lake, &by.scope).await?;
            let c = liked.as_ref().unwrap_or(c);
            let (other, name) = crate::ddl::resolve(lake, &crate::text::object(&c.name)).await?;
            if other.is_some() {
                return Ok(None); // (an attached lake's: its own leader's, at once)
            }
            let id = with_txn(|t| t.job.clone().unwrap_or_else(|| t.id.clone())).context(NO_SESSION)?;
            // (the transaction's mark on it: a COMMIT sent again finds its own table, `write_changes`)
            let spec = crate::write::made_by_job(crate::write::create_spec(c, lake, files, &by.scope).await?, &made_by(&id), false)?;
            if !crate::write::deferrable(&spec)? {
                // (a key, an identity, a constraint, partitions or another file format: made empty under a hidden name, as a
                // CREATE TABLE … AS's table is, and named at COMMIT: step 10, T10)
                let linked = own_links(lake, &name, &spec).await?;
                return Box::pin(made_as(app, c, linked, files, by)).await;
            }
            writable("CREATE TABLE")?;
            let own = own_in(lake, &name);
            let dropped = matches!(own, Some(None)); // (a table it dropped: the name is free for it)
            if index_held(&name) || own.is_some_and(|m| m.is_some()) || !dropped && lake.cat.get::<TableMeta>(&table_key(&name)).await?.is_some() {
                return match c.if_not_exists {
                    true => Ok(Some(j!({"table": name, "exists": true}))),
                    false => Err(crate::write::already(&name)),
                };
            }
            let Some((name, meta, out)) = crate::write::entry_for(lake, &name, &spec, dropped).await? else { return Ok(None) };
            with_own(|t| t.kept.made.push(Made { name, spec, meta: Arc::new(meta) }))?.context(NO_SESSION)?;
            Ok(Some(out))
        }
        Stmt::Ddl(ds) if !ds.is_empty() && ds.iter().all(|d| matches!(d, crate::ddl::Ddl::DropTable { made_by: None, .. })) => {
            writable("DROP TABLE")?;
            // (each name's drop worked out first, so a refusal of one keeps none: `DROP TABLE a, b` is one statement)
            let mut drops: Vec<(String, Option<Option<Dropped>>)> = vec![]; // (None: no table, IF EXISTS; Some(None): one it made)
            for d in ds {
                let crate::ddl::Ddl::DropTable { name, if_exists, purge, .. } = d else { return Ok(None) };
                let (other, name) = crate::ddl::resolve(lake, name).await?;
                if other.is_some() {
                    return Ok(None); // (an attached lake's: its own leader's, at once)
                }
                let (made, renamed) = with_txn(|t| (t.kept.made.iter().any(|m| m.name == name), t.kept.renamed.iter().find(|r| r.to == name).map(|r| r.made))).unwrap_or_default();
                match renamed {
                    Some(true) => {
                        drops.push((name, Some(None))); // (one its staged CREATE TABLE made: forgotten, as a table it made; its end drops it, `Staged`)
                        continue;
                    }
                    Some(false) => return Ok(None), // (one it renamed to the name: renamed at once first, and dropped at once, `made_at_once`)
                    None => {}
                }
                let what = match own_in(lake, &name) {
                    Some(Some(_)) if made => Some(None),
                    Some(None) => None, // (dropped already)
                    // (a view, an external table and a table Pondra writes alone are dropped at once, as before)
                    None if crate::sys::hidden(&name) || lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some() => return Ok(None),
                    // (one that was there, altered or not: its ALTERs go with it)
                    _ => match lake.cat.get::<TableMeta>(&table_key(&name)).await? {
                        Some(meta) => {
                            // (the tables dropped before it, here or in this transaction, go with it: their links to it don't count)
                            let with: Vec<String> = with_txn(|t| t.kept.dropped.iter().map(|d| d.name.clone()).collect::<Vec<String>>()).unwrap_or_default().into_iter().chain(drops.iter().map(|(n, _)| n.clone())).collect();
                            crate::ddl::droppable(lake, &name, &with).await?; // (refused now as at once; met again at COMMIT, `write_changes`)
                            Some(Some(Dropped::of(&name, &meta, *purge)))
                        }
                        None => None,
                    },
                };
                ensure!(what.is_some() || *if_exists, "no table {name}");
                drops.push((name, what));
            }
            // (a FOREIGN KEY to it on a table this transaction made stands in its way, as at once, unless that table goes too)
            let goes = |n: &str| drops.iter().any(|(d, what)| d == n && what.is_some());
            for (name, _) in drops.iter().filter(|(_, what)| what.is_some()) {
                let readers: Vec<String> = links_to(name).into_iter().filter(|(child, _)| !goes(child)).map(|(child, link)| crate::ddl::link_label(&link, &child)).collect();
                ensure!(readers.is_empty(), crate::ddl::still_used(name, "read", &readers, Some(format!("DROP TABLE {name} CASCADE"))));
            }
            let mut out = j!({});
            with_own(|t| {
                for (name, what) in drops {
                    out = j!({"table": name, "dropped": what.is_some()});
                    let Some(what) = what else { continue };
                    // (its rows kept, its reads and the table it made go: nothing of the table is left to write)
                    t.kept.made.retain(|m| m.name != name);
                    t.kept.renamed.retain(|r| !(r.made && r.to == name));
                    t.kept.altered.retain(|a| a.name != name);
                    t.kept.indexes.retain(|i| i.index.table != name); // (its indexes go with it)
                    t.kept.own.retain(|p| p.pointer.table != name); // (an own table's staged metadata: named by no chain, the orphan pass's)
                    t.tables.remove(&name);
                    t.by_key.remove(&name);
                    t.reads.remove(&name);
                    t.uniques.retain(|(table, _), _| *table != name);
                    if let Some(d) = what {
                        t.kept.dropped.push(d);
                        t.kept.dropped_by.get_or_insert_with(|| by.author());
                    }
                }
            })?
            .context(NO_SESSION)?;
            Ok(Some(out))
        }
        Stmt::AddColumn(table, column, sql_type, if_not_exists, place) => {
            let alter = Alter::Add { column: column.clone(), sql_type: sql_type.clone(), place: place.clone() };
            alter_kept(lake, table, alter, *if_not_exists).await
        }
        // (one with an identity runs at once: its sequence is made at once, as CREATE SEQUENCE's)
        Stmt::AddFilled(table, f, None, if_not_exists) => {
            let f = crate::ddl::Filled { id: crate::log::new_marks(), ..(**f).clone() };
            if let Some(kept) = alter_kept(lake, table, Alter::Fill(f.clone()), *if_not_exists).await? {
                return Ok(Some(kept));
            }
            let kept = Box::pin(filled_kept(app, table, f.clone(), by)).await?;
            if kept.is_none() {
                let (_, name) = crate::ddl::resolve(lake, table).await?;
                if with_txn(|t| t.tables.get(&name).is_some_and(|c| pending(c) && !c.filled)).unwrap_or(false) {
                    return Err(crate::rules::txn::fill_pending(&name, &f.column)); // (before anything runs at once)
                }
                named_if_written(app, table).await?;
            }
            Ok(kept)
        }
        Stmt::Ddl(ds) if matches!(&ds[..], [crate::ddl::Ddl::Index(crate::index::Change::Create { .. })]) => {
            let [crate::ddl::Ddl::Index(c)] = &ds[..] else { return Ok(None) };
            index_kept(lake, c.clone()).await
        }
        Stmt::Ddl(ds) if matches!(&ds[..], [crate::ddl::Ddl::RenameTable { .. }]) => {
            let [crate::ddl::Ddl::RenameTable { name, to, binding, .. }] = &ds[..] else { return Ok(None) };
            rename_kept(app, name, to, *binding, by).await
        }
        Stmt::Ddl(ds) if matches!(&ds[..], [crate::ddl::Ddl::Constraint { .. }]) => {
            use crate::constraints::Change;
            let [crate::ddl::Ddl::Constraint { table, change }] = &ds[..] else { return Ok(None) };
            match change {
                Change::Add(link, false) if link.on.is_some() => Box::pin(link_added(app, table, link, by)).await,
                Change::Drop { name, if_exists, .. } => link_dropped(lake, table, name, *if_exists).await,
                _ => rule_added(app, table, change).await,
            }
        }
        Stmt::Ddl(ds) => {
            // (an ALTER of one table's columns, of the kinds kept: `DROP COLUMN a, b` is two of them. The actions of one ALTER TABLE
            // are statements of their own, kept together or not at all: `routines::run_steps`)
            let at = snapshot().context(NO_SESSION)?;
            let alters: Option<Vec<(&String, Alter)>> = ds.iter().map(|d| match d {
                crate::ddl::Ddl::AlterColumn { table, column, change } => Some((table, Alter::of(column, change, at)?)),
                _ => None,
            }).collect();
            let Some(alters) = alters.filter(|a| !a.is_empty() && a.iter().all(|(t, _)| *t == a[0].0)) else { return Ok(None) };
            let mut out = None;
            for (i, (table, alter)) in alters.into_iter().enumerate() {
                match alter_kept(lake, table, alter, false).await? {
                    Some(o) => out = Some(o),
                    None if i == 0 => return Ok(None), // (at once, all of it: `ddl_at_once`)
                    None => bail!("ALTER TABLE {table}: its first column's ALTER was kept until COMMIT and the next one would run at once"),
                }
            }
            Ok(out)
        }
        _ => Ok(None),
    }
}

/// An ALTER TABLE kept until COMMIT (`kept_ddl`, step 10, T3a): made to table `table`'s entry as this transaction reads it (its
/// own, `own_in`, or the lake's) and kept with it (`Altered`), so its statements read the new entry, everyone else the old,
/// and ROLLBACK forgets it. Refused as at once where it would be (a column there, without IF NOT EXISTS; a DEFAULT of another
/// type…). None: one that runs at once, as before: an attached lake's table, a view's, a materialized view's, one Pondra writes
/// alone, none at all (the ALTER's own refusal), an ADD COLUMN that what reads the table by position follows, and one that owes
/// the rows there a value where there are any, unless its caller gives it to them (`Filled::read`: `filled_kept`).
async fn alter_kept(lake: &Lake, table: &str, alter: Alter, if_not_exists: bool) -> Result<Option<Value>> {
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    if other.is_some() || crate::sys::hidden(&name) || lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some() || crate::ddl::query_owned(lake, &name).await?.is_some() {
        return Ok(None);
    }
    if renamed_there(&name) {
        return Ok(None); // (one it renamed to the name: renamed at once first, and altered at once, `made_at_once`)
    }
    let keyed = |t: &mut Txn| t.kept.links_to(&name).any(|(_, c)| c.references.iter().any(|(_, keys)| keys.iter().any(|k| k == alter.column())));
    if matches!(alter, Alter::Rename { .. } | Alter::Drop { .. } | Alter::Type { .. }) && with_txn(keyed).unwrap_or(false) {
        return Ok(None); // (a column that a FOREIGN KEY of a table it made names: at once, where the catalog knows of that key)
    }
    writable("ALTER TABLE")?;
    let Some((base, read)) = read_kept(lake, &name).await? else { return Ok(None) };
    if base.kept_by().is_some() {
        return Ok(None); // (one another format keeps runs at once, and is refused there: `ddl::alter_column`)
    }
    let mut m = (*base).clone();
    let column = alter.column().to_string();
    if let Alter::Type { sql_type, .. } = &alter {
        if crate::ddl::narrowed(&m, &column, sql_type)?.is_some() {
            return Ok(None); // (its rows are looked at before the entry changes, as SET NOT NULL's are: at once, `ddl::rows_fit`)
        }
    }
    // (COMMIT would look for the rows that a key ties by a column name the table no longer has)
    if matches!(alter, Alter::Rename { .. }) && crate::links::keyed_on(&m, &name, &column) {
        return match sent_together() || whole() || made_here(&name).is_some() {
            true => Ok(None),
            false => Err(crate::codes::coded("0A000", format!("{column} is a column of a FOREIGN KEY Pondra enforces: run the RENAME outside a transaction"))),
        };
    }
    let gone_column = m.stored(&column).map(str::to_string).filter(|_| matches!(alter, Alter::Drop { .. })); // (its stored name: a DROP takes the indexes on it)
    if !alter.adds() {
        crate::ddl::column_alterable(lake, &name, &column).await?;
    }
    let unchanged = || Ok(Some(j!({"table": name, "unchanged": true})));
    if alter.adds() && m.stored(&column).is_some() {
        ensure!(if_not_exists, crate::rules::alter::has_column(&name, &column));
        return unchanged();
    }
    if let Alter::Fill(f) = &alter {
        let rows = crate::write::holds_rows(lake, &name).await?;
        if f.read.is_none() && (rows || touched(&name)) {
            // (what is wrong with the column itself is said here: at once would be after the statement's other actions ran)
            alter.made(lake, &name, &mut m, false).await?;
            if rows {
                crate::defaults::owed(&name, f)?;
            }
            return Ok(None);
        }
    }
    if matches!(alter, Alter::Drop { .. }) {
        crate::seq::droppable(lake, &name, &m, &column).await?;
    }
    let made = match alter.made(lake, &name, &mut m, false).await {
        // (one of a statement's several: what at once carries along and a kept one doesn't, the views and grants that name a
        // renamed column, runs by itself; what at once refuses too is refused with nothing done)
        Err(_) if whole() => return Err(alter.made(lake, &name, &mut (*base).clone(), true).await.err().unwrap_or_else(|| NotKept.into())),
        // (sent with others and no BEGIN, likewise: `apart`)
        Err(_) if sent_together() && alter.made(lake, &name, &mut (*base).clone(), true).await.is_ok() => return Ok(None),
        made => made?,
    };
    let Some((_, readers)) = made else { return unchanged() };
    if !readers.is_empty() {
        return Ok(None); // (they'd read its columns anew at COMMIT, and the transaction's statements read them as they are: at once)
    }
    // (SET NOT NULL is refused now where a row its statements read is NULL: COMMIT looks again where a row came since, `rules_proved`)
    if let Some((rule, at)) = alter.rule() {
        if let Some(refused) = crate::constraints::broken(lake, &name, &crate::write::sql_name(&name), &rule, at, &[]).await? {
            return Err(refused);
        }
    }
    let out = match &alter {
        Alter::Add { .. } | Alter::Fill(_) => j!({"table": name, "publish": m.publish}),
        _ => j!({"table": name, "column": column}),
    };
    // (a retyped column as the new entry has it: its kept rows are cast to it)
    let to = match &alter {
        Alter::Type { .. } => Some(m.to_rules()?.schema.field_with_name(&column)?.clone()),
        _ => None,
    };
    with_own(|t| {
        // (its INSERTs without a column list put their values by the order it had, which `base` still has unless the table moved
        // since: their rows hold them by name now, so the order the ALTER makes is the one met from here, `write_changes`)
        if let Some(c) = t.tables.get_mut(&name) {
            if c.placed.iter().any(|p| !base.places(*p)) {
                return Err(crate::codes::coded("40001", crate::log::moved(&name)));
            }
            c.placed.clear();
            // (its rows hold the columns by the names `base` gives them, unless another session renamed one since: 40001, as at
            // COMMIT. Then they take the ALTER's names, as they meet the entry at COMMIT by name: review item 7)
            if !names_as(&base, &c.named) {
                return Err(renamed_meanwhile(&name));
            }
            if matches!(alter, Alter::Rename { .. } | Alter::Drop { .. } | Alter::Type { .. }) {
                t.turned += 1;
                for b in c.new.iter_mut().chain(c.old.iter_mut()).chain(c.loads.iter_mut()) {
                    *b = alter.reshaped(b, to.as_ref())?;
                }
                c.named = std::mem::take(&mut c.named)
                    .into_iter()
                    .filter_map(|(sql, stored)| match &alter {
                        Alter::Rename { to, .. } if sql == column => Some((to.clone(), stored)),
                        Alter::Drop { .. } if sql == column => None,
                        _ => Some((sql, stored)),
                    })
                    .collect();
                // (a key's rows by its columns' texts: made again under its columns' names now, and their values cast)
                if let Some(key) = t.by_key.get(&name).map(|by| by.key.iter().map(|k| match &alter {
                    Alter::Rename { to, .. } if *k == column => to.clone(),
                    _ => k.clone(),
                }).collect::<Vec<String>>()) {
                    let by = ByKey::of(&key, t.tables.get(&name))?;
                    t.by_key.insert(name.clone(), by);
                }
            }
        }
        if let Some(s) = &gone_column {
            t.kept.indexes.retain(|i| !(i.index.table == name && i.index.columns().contains(s)));
            // (and the FOREIGN KEYs on it, of a table it made under a hidden name)
            if let Some(r) = t.kept.renamed.iter_mut().find(|r| r.made && r.to == name) {
                r.links.retain(|l| m.constraints.iter().any(|c| c.id == l.link.id));
                Arc::make_mut(&mut r.meta).constraints.retain(|c| !c.is_link() || m.constraints.iter().any(|k| k.id == c.id));
            }
        }
        t.altered(&name, read, alter, Arc::new(m));
        Ok(())
    })?
    .context(NO_SESSION)??;
    Ok(Some(out))
}

/// The most rows an ADD COLUMN gives their value in its transaction (`filled_kept`): a table with more is made again at once.
const FILL_KEPT: u64 = 1_000_000;
/// The bytes of rows a fill leaves a transaction with where another node leads: its COMMIT is one request, of a gigabyte at most, in base64.
const SENT_MOST: usize = 512 << 20;

/// An ADD COLUMN that owes the rows there a value (`f`), of a table that has some or that this transaction wrote, kept until COMMIT
/// (ADR-090): the column in the transaction's own entry, and its value in each row, by an UPDATE of the transaction's own, as the
/// table's owner says it (`acted`). Its COMMIT is refused where a row came into the table since (`defaults::unwritten`). None: at once,
/// the table made again (`replace::add_filled`), where its rows are more than a transaction keeps, or an UPDATE can't change each of
/// them (a merge table's, one whose check leaves rows out, one a view that takes no row back follows).
async fn filled_kept(app: &crate::app::App, table: &str, f: crate::ddl::Filled, by: &crate::auth::Principal) -> Result<Option<Value>> {
    let lake = &app.lake;
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    if !begun() || whole() || other.is_some() || renamed_there(&name) {
        return Ok(None);
    }
    let Some((base, _)) = read_kept(lake, &name).await? else { return Ok(None) };
    let leaves_out = |on: Option<crate::rules::OnViolation>| on == Some(crate::rules::OnViolation::Drop);
    let each = base.ids && base.merge.is_empty() && base.kept_by().is_none() && !base.expect.iter().map(|e| Some(e.on)).chain(base.constraints.iter().map(|c| c.on)).any(leaves_out);
    if !each || crate::host::rows_of(&base) > FILL_KEPT || crate::views::can_follow(lake, &name).await.is_err() {
        return Ok(None);
    }
    let (at, before, alone, held) = with_own(|t| {
        let held: usize = t.tables.values().flat_map(|c| c.new.iter().chain(&c.old)).map(crate::answer::size).sum();
        (t.snapshot, t.kept.altered.clone(), t.tables.get(&name).is_none_or(|c| c.filled || !pending(c)), held)
    })?
    .context(NO_SESSION)?;
    let Some(out) = alter_kept(lake, table, Alter::Fill(crate::ddl::Filled { read: Some(at), ..f.clone() }), false).await? else { return Ok(None) };
    // (a row it wrote before is written again here, for the rules the table has with the column, or is gone)
    with_own(|t| t.tables.get_mut(&name).into_iter().for_each(|c| c.made_for = MadeFor::Nothing))?;
    if f.default.is_some() {
        // (what the transaction holds, all together, is within a quarter of the memory for queries, and what one request carries to a leader)
        let most = if app.seq.is_some() { usize::MAX } else { SENT_MOST };
        let mut room = (crate::store::memory_limit() / 4).min(most).saturating_sub(held);
        let every = RecordBatch::try_from_iter([("f0", Arc::new(Int64Array::from(vec![0])) as ArrayRef)])?;
        let set = Stmt::Update(name.clone(), vec![(f.column.clone(), "DEFAULT".into())], None);
        match Box::pin(acted(app, &name, &set, "true", &every, &mut room, by)).await {
            Err(e) if e.is::<crate::change::Full>() => {
                with_own(|t| t.kept.altered = before)?;
                return Ok(None);
            }
            done => drop(done?),
        }
        first_author(|| by.author());
        with_own(|t| t.tables.get_mut(&name).into_iter().for_each(|c| c.filled = alone))?;
    }
    Ok(Some(out))
}

/// A CHECK or an enforced UNIQUE (a CREATE UNIQUE INDEX's too) that an ALTER adds to `table`, kept until COMMIT as a FOREIGN KEY is
/// (`key_added`): the rows the transaction's statements read must hold it now, and COMMIT looks again where a row came since
/// (`rules_proved`). None: at once, as before (another kind of constraint, a view's table, one a RENAME that runs at once renamed).
async fn rule_added(app: &crate::app::App, table: &str, change: &crate::constraints::Change) -> Result<Option<Value>> {
    use crate::constraints::{ruled, Change, Rule};
    let lake = &app.lake;
    if !matches!(change, Change::AddCheck(..) | Change::AddUnproven(..)) && !matches!(change, Change::Add(c, _) if c.is_checked_unique()) && !matches!(change, Change::AddRule(e) if e.on == crate::rules::OnViolation::Fail) {
        return Ok(None);
    }
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    if other.is_some() || crate::sys::hidden(&name) || crate::ddl::query_owned(lake, &name).await?.is_some() || renamed_there(&name) {
        return Ok(None);
    }
    writable("ALTER TABLE")?;
    let Some((base, _)) = read_kept(lake, &name).await? else { return Ok(None) };
    if base.kept_by().is_some() {
        return Ok(None); // (one another format keeps runs at once, and is refused there)
    }
    let at = snapshot().context(NO_SESSION)?;
    // (a nameless CHECK, a NOT VALID one too, is named as the leader names it: `constraints::named_check`)
    let mut change = crate::constraints::named_check(&name, &base, change.clone());
    if let Change::Add(c, if_not_exists) = &mut change {
        if crate::constraints::unique_named(lake, &name, &base, c, *if_not_exists, &names_kept(lake).await?).await? {
            return Ok(Some(crate::constraints::there_already(&name, &c.name)));
        }
    }
    let alter = match &change {
        Change::Add(c, _) => Alter::Unique { rule: c.clone(), at },
        Change::AddCheck(n, cond) => Alter::Check { name: n.clone(), condition: cond.clone(), at, unproven: None },
        Change::AddRule(e) => Alter::Check { name: crate::constraints::rule_name(&name, &base, e), condition: e.check.clone(), at, unproven: None },
        // (its id is the mark the leader gives it too: `unproven_added`, made here as the transaction's entry carries it)
        Change::AddUnproven(n, cond) => Alter::Check { name: n.clone(), condition: cond.clone(), at, unproven: Some(uuid::Uuid::new_v4().to_string()) },
        _ => return Ok(None),
    };
    let rule = match &alter {
        Alter::Unique { rule, .. } => Rule::Key(rule.clone()),
        Alter::Check { name: n, condition, .. } => Rule::Check(n.clone(), condition.clone()),
        _ => return Ok(None),
    };
    ruled(&name, &mut (*base).clone(), &rule)?; // (a name taken, or no such column: said before the rows are looked at)
    if let Rule::Key(c) = &rule {
        crate::over::format(lake, std::slice::from_ref(c)).await?;
    }
    match &alter {
        // (a NOT VALID CHECK is planned, its rows not looked at: VALIDATE CONSTRAINT looks, as for a FOREIGN KEY said NOT VALID)
        Alter::Check { unproven: Some(_), .. } => crate::constraints::planned_check(lake, &name, &rule).await?,
        _ => {
            if let Some(refused) = crate::constraints::broken(lake, &name, &crate::write::sql_name(&name), &rule, at, &[]).await? {
                return Err(refused);
            }
        }
    }
    let named = alter.column().to_string();
    Ok(key_kept(lake, &name, alter).await?.map(|()| j!({"table": name, "constraint": named})))
}

/// A table whose rules a COMMIT adds (`constraints::rules_new`): its entry as the commit leaves it, those rules, and the commit the first of
/// them looked at the rows at (0 if none says: they are looked at if any row came since).
struct Looked {
    name: String,
    then: Arc<TableMeta>,
    rules: Vec<crate::constraints::Rule>,
    at: u64,
}

/// The tables of `altered` whose rules the lake doesn't have yet (`Looked`). A table made here has no rows in the lake, so none.
async fn rules_added(lake: &Lake, c: &Commit, altered: &[(String, Arc<TableMeta>)]) -> Result<Vec<Looked>> {
    let mut looked = vec![];
    for (name, m) in altered {
        let Some(now) = lake.cat.meta(&table_key(name)).await? else { continue };
        let rules = crate::constraints::rules_new(m, &now);
        if rules.is_empty() {
            continue;
        }
        let at = c.altered.iter().filter(|a| a.name == *name).flat_map(|a| a.alters.iter()).filter_map(|x| x.rule().map(|(_, at)| at)).min().unwrap_or(0);
        looked.push(Looked { name: name.clone(), then: m.clone(), rules, at });
    }
    Ok(looked)
}

/// Each table's rules are met by the rows the lake has as of `at`, less what the commit takes away (`own`, by table), where a row came since
/// the ALTER looked (`replace::written_since`). One they break is refused with its rule's code. Run before COMMIT is in, and again when it is
/// overtaken, as of then.
async fn rules_proved(lake: &Lake, looked: &[Looked], own: &crate::links::Own, at: u64) -> Result<()> {
    for l in looked {
        let Some(now) = lake.cat.meta(&table_key(&l.name)).await? else { continue };
        if !crate::replace::written_since(lake, &l.name, &now, l.at).await? {
            continue;
        }
        if let Some(e) = crate::constraints::rules_met(lake, &l.name, Some(&*now), &l.then, &l.rules, own.get(&l.name), at).await? {
            return Err(e);
        }
    }
    Ok(())
}

/// The tables the looks are on and their deleted rows' tables: what this COMMIT's flush says it read (`watched`), so a write to one that came
/// meanwhile is sent back (`Ack::behind`), and the rules are looked at again.
fn looked_sides(looked: &[Looked]) -> Vec<String> { looked.iter().flat_map(|l| [l.name.clone(), crate::sys::deleted(&l.name)]).collect() }

/// Before a statement runs at once (`made_at_once`), and the ALTERs kept so far before it: the lake's rows, without what the
/// transaction wrote, must hold each rule those add. Refused (0A000) before anything runs, else a rule whose rows the
/// transaction mended would be refused after other DDL of it ran. A column whose value the transaction gave the rows is committed with
/// them (`filled_at_once`), unless it wrote the table beside: what it wrote is its own until COMMIT.
async fn rules_held_by_lake(lake: &Lake) -> Result<()> {
    let altered = with_txn(|t| t.kept.altered.iter().map(|a| (t.kept.lake_name(&a.name), a.clone())).filter(|(there, a)| a.read.is_some() || *there != a.name).collect::<Vec<_>>());
    for (there, a) in altered.unwrap_or_default() {
        let Some(now) = lake.cat.meta(&table_key(&there)).await? else { continue };
        let (filled, written) = with_txn(|t| t.tables.get(&a.name).map(|c| (c.filled, pending(c)))).flatten().unwrap_or_default();
        if filled {
            continue; // (each row holds them by now, and its commit looks again)
        }
        if let Some(f) = a.alters.iter().find_map(|x| x.filled()).filter(|_| written) {
            return Err(crate::rules::txn::fill_changed(&a.name, &f.column));
        }
        let rules = crate::constraints::rules_new(&a.meta, &now);
        // (outside the session, whose reads have its transaction's rows over the lake's)
        let met = crate::constraints::rules_met(lake, &there, Some(&*now), &a.meta, &rules, None, lake.visible());
        if crate::temp::SESSION.scope(None, met).await?.is_some() {
            return Err(crate::rules::txn::rule_pending(&a.name));
        }
        // (its FOREIGN KEYs too: a parent's row that is the transaction's goes with its ROLLBACK, and the key would stay)
        let mut keys = vec![];
        for link in a.meta.links().filter(|l| l.enforced && a.alters.iter().any(|x| matches!(x, Alter::Link { link } if link.id == l.id))) {
            let Some((parent, _)) = &link.references else { continue };
            let own = with_txn(|t| t.kept.altered.iter().find(|x| t.kept.lake_name(&x.name) == *parent).map(|x| x.meta.clone())).flatten();
            let Some(of) = (match own {
                Some(m) => Some(m),
                None => lake.cat.meta(&table_key(parent)).await?,
            }) else { continue };
            let then = Some((a.meta.clone(), of));
            keys.push(crate::links::Made { child: there.clone(), to: a.name.clone(), parent: parent.clone(), at: None, link: link.clone(), then });
        }
        let own = crate::links::Own::default();
        let met = crate::links::proved(lake, &keys, &own, lake.visible());
        crate::temp::SESSION.scope(None, met).await.map_err(|e| match crate::codes::of(&e) {
            "23503" => crate::rules::txn::rule_pending(&a.name),
            _ => e,
        })?;
    }
    Ok(())
}

/// `DROP CONSTRAINT` of a CHECK or an enforced UNIQUE of table `name` (`base`, its entry as the transaction reads it): one this
/// transaction added is forgotten, one the table has is taken off at COMMIT (`Alter::Unrule`). 2BP01 where a FOREIGN KEY the
/// transaction made rests on the UNIQUE. None: neither, or a UNIQUE a key of the catalog's rests on, which runs at once, after this
/// transaction's DROP of that key's table.
async fn rule_dropped(lake: &Lake, name: &str, base: &TableMeta, constraint: &str) -> Result<Option<Value>> {
    let unique = base.constraints.iter().find(|c| c.name == constraint && c.is_checked_unique());
    if unique.is_none() && !base.checks.iter().any(|(n, _)| n == constraint) {
        return Ok(None);
    }
    if let Some(u) = unique {
        let columns: BTreeSet<&str> = u.columns.iter().map(|s| base.name_of(s)).collect();
        let rests = |l: &Constraint| l.references.as_ref().is_some_and(|(_, keys)| keys.iter().map(String::as_str).collect::<BTreeSet<_>>() == columns);
        let readers: Vec<String> = with_txn(|t| t.kept.links_to(name).filter(|(_, l)| rests(l)).map(|(child, l)| crate::ddl::link_label(&l.name, child)).collect()).unwrap_or_default();
        ensure!(readers.is_empty(), crate::ddl::constraint_used(constraint, name, &readers));
    }
    let forgotten = with_own(|t| {
        let a = t.kept.altered.iter_mut().find(|a| a.name == name)?;
        let i = a.alters.iter().rposition(|x| matches!(x, Alter::Check { .. } | Alter::Unique { .. }) && x.column() == constraint)?;
        a.alters.remove(i);
        crate::constraints::unruled(Arc::make_mut(&mut a.meta), constraint);
        a.seen = None;
        t.kept.altered.retain(|a| !a.alters.is_empty());
        Some(())
    })?
    .flatten();
    if forgotten.is_none() {
        if unique.is_some() {
            // (the keys of the catalog's that rest on it: they stand in its way, unless this transaction dropped each, or its table.
            // Out of the session, which reads none of those: COMMIT would find them there still)
            let rests = crate::temp::SESSION.scope(None, crate::links::rest_on(lake, name, base, constraint)).await?;
            let off = unlinked(name);
            let dropped = |t: &Txn, key: &str| crate::ddl::link_of(key).is_some_and(|(_, child)| t.kept.dropped.iter().any(|d| d.name == child));
            let stay: Vec<String> = with_txn(|t| rests.iter().filter(|key| !off.contains(*key) && !dropped(t, key)).cloned().collect()).unwrap_or_default();
            ensure!(stay.is_empty(), crate::ddl::constraint_used(constraint, name, &stay));
            if !rests.is_empty() {
                return Ok(None);
            }
        }
        if key_kept(lake, name, Alter::Unrule { name: constraint.to_string() }).await?.is_none() {
            return Ok(None);
        }
    }
    Ok(Some(j!({"table": name, "constraint": constraint, "dropped": true})))
}

/// Does this session's open transaction hold an index it kept under this name (`index_kept`)? Its name is taken for the tables it makes.
fn index_held(name: &str) -> bool { with_txn(|t| t.kept.indexes.iter().any(|i| i.name == name)).unwrap_or(false) }

/// What this transaction has of table `name` as a statement that changes it reads it (`alter_kept`, `index_kept`): a table it made
/// or altered, its entry as it has it (`Read` None for one it made, plain or under a hidden name), else the lake's now, with the
/// `Read` it is. None: no table of the name. Err: one it dropped or renamed away.
async fn read_kept(lake: &Lake, name: &str) -> Result<Option<(Arc<TableMeta>, Option<Read>)>> {
    let own = with_txn(|t| match t.kept.altered.iter().find(|a| a.name == name) {
        Some(a) => Some((Some(a.meta.clone()), a.read.clone())),
        None => match t.kept.made.iter().find(|m| m.name == name).map(|m| &m.meta).or_else(|| t.kept.renamed.iter().find(|r| r.made && r.to == name).map(|r| &r.meta)) {
            Some(meta) => Some((Some(meta.clone()), None)),
            None => (t.kept.dropped.iter().any(|d| d.name == name) || t.kept.renamed.iter().any(|r| r.from == name)).then_some((None, None)),
        },
    })
    .context(NO_SESSION)?;
    Ok(match own {
        Some((Some(m), read)) => Some((m, read)),
        Some((None, _)) => bail!("no table {name}"), // (it dropped or renamed it)
        None => match lake.cat.meta(&table_key(name)).await? {
            Some(m) => {
                let read = Read::of(name, &m);
                Some((m, Some(read)))
            }
            None => None,
        },
    })
}

/// A CREATE INDEX kept until COMMIT (`kept_ddl`, step 10, T11): on a table `read_kept` finds, its name and columns checked and its
/// entry made as at once (`index::made`, with the names this transaction holds and the index names its drops free), and kept
/// (`KeptIndex`): its statements read it nowhere until COMMIT, everyone else doesn't see it, and ROLLBACK forgets it. None: one that
/// runs at once, as before: an attached lake's table, a view's, a materialized view's, one Pondra writes alone, a table a RENAME that
/// runs at once renamed to, and no table at all (the CREATE INDEX's own refusal).
async fn index_kept(lake: &Lake, c: crate::index::Change) -> Result<Option<Value>> {
    let crate::index::Change::Create { name: written, table, keys, using, include, predicate, with, if_not_exists } = c else { return Ok(None) };
    let (other, name) = crate::ddl::resolve(lake, &table).await?;
    if other.is_some() || crate::sys::hidden(&name) || lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key(&name)).await?.is_some() || crate::ddl::query_owned(lake, &name).await?.is_some() {
        return Ok(None);
    }
    if with_txn(|t| t.kept.renamed.iter().any(|r| r.to == name && !r.made)).unwrap_or(false) {
        return Ok(None);
    }
    let Some((meta, _)) = read_kept(lake, &name).await? else { return Ok(None) };
    writable("CREATE INDEX")?;
    let id = with_txn(|t| t.job.clone().unwrap_or_else(|| t.id.clone())).context(NO_SESSION)?;
    let c = crate::index::Change::Create { name: written, table: name.clone(), keys, using, include, predicate, with, if_not_exists };
    match crate::index::made(lake, &meta, c, &names_kept(lake).await?).await? {
        Ok((name, mut index)) => {
            index.made_by = Some(made_by(&id)); // (its transaction's mark: a COMMIT sent again finds its own, `write_changes_in`)
            let out = crate::index::answer_made(&name, &index, &meta);
            with_own(|t| t.kept.indexes.push(KeptIndex { name, index }))?.context(NO_SESSION)?;
            Ok(Some(out))
        }
        Err(name) => Ok(Some(crate::index::answer_exists(&name))),
    }
}

/// `DROP INDEX u` of a UNIQUE, whose index it is in Postgres, as the DROP CONSTRAINT of the table that has it in this transaction,
/// which is kept until COMMIT. None: any other statement.
async fn unindexed(lake: &Lake, stmt: &Stmt) -> Result<Option<(String, Stmt)>> {
    use crate::ddl::Ddl;
    let Stmt::Ddl(ds) = stmt else { return Ok(None) };
    let [Ddl::Index(crate::index::Change::Drop { names, .. })] = &ds[..] else { return Ok(None) };
    let [name] = &names[..] else { return Ok(None) };
    if crate::index::find(lake, name).await?.is_some() {
        return Ok(None);
    }
    let (schema, short) = crate::text::split(name);
    let has = |(table, m): &(&String, &Arc<TableMeta>)| crate::text::split(table).0 == schema && m.constraints.iter().any(|c| c.name == short && c.is_checked_unique());
    let table = match with_txn(|t| t.kept.entries().find(has).map(|(table, _)| table.clone())).flatten() {
        Some(own) => Some(own),
        None => crate::constraints::index_of(lake, schema, short).await?.filter(|t| own_in(lake, t).is_none()),
    };
    let change = crate::constraints::Change::Drop { name: short.to_string(), if_exists: false, cascade: false };
    Ok(table.map(|table| (name.clone(), Stmt::Ddl(vec![Ddl::Constraint { table, change }]))))
}

/// The names of relations as this session's transaction has them (`index::Names`): it holds those of the tables it made, renamed and
/// altered, their keys' and UNIQUEs' among them, and of the indexes it keeps; and it lets go those the lake has of the tables it
/// dropped, altered or renamed away, which are the lake's until its COMMIT.
async fn names_kept(lake: &Lake) -> Result<crate::index::Names> {
    use crate::constraints::index_names;
    let (mut names, dropped, changed) = with_txn(|t| {
        let Kept { made, renamed, indexes, altered, dropped, .. } = &t.kept;
        let mut held: BTreeSet<String> = made.iter().map(|m| &m.name).chain(renamed.iter().map(|r| &r.to)).chain(indexes.iter().map(|i| &i.name)).cloned().collect();
        held.extend(t.kept.entries().flat_map(|(name, meta)| index_names(name, meta)));
        let dropped: BTreeSet<String> = dropped.iter().map(|d| d.name.clone()).collect();
        let changed: Vec<String> = dropped.iter().chain(altered.iter().map(|a| &a.name)).chain(renamed.iter().map(|r| &r.from)).cloned().collect();
        (crate::index::Names { held, freed: BTreeSet::new() }, dropped, changed)
    })
    .context(NO_SESSION)?;
    if !dropped.is_empty() {
        let theirs = lake.cat.scan::<crate::index::Index>("ix/", "ix0").await?.into_iter().filter(|(_, i)| dropped.contains(&i.table));
        names.freed.extend(theirs.map(|(k, _)| k.strip_prefix("ix/").unwrap_or(k.as_str()).to_string()));
    }
    for table in &changed {
        if let Some(m) = lake.cat.meta(&table_key(table)).await? {
            names.freed.extend(index_names(table, &m));
        }
    }
    Ok(names)
}

/// Has this session's transaction written or read rows of `name`, which it keeps under that name? (None: no transaction, as
/// if it had.)
fn written(name: &str) -> bool { with_txn(|t| t.tables.contains_key(name) || t.reads.contains_key(name) || t.by_key.contains_key(name) || t.kept.own.iter().any(|p| p.pointer.table == name)).unwrap_or(true) }

/// A table this session's transaction's CREATE TABLE made under a hidden name (`made_as`), and then wrote (T9): named at once
/// first, with a notice, so an ADD COLUMN with a DEFAULT, whose value those rows are owed, runs at once as one of a table that is
/// there and is not refused (`ddl_pending`). Its other ALTERs are kept (`alter_kept`).
async fn named_if_written(app: &crate::app::App, name: &str) -> Result<()> {
    let (other, name) = crate::ddl::resolve(&app.lake, name).await?;
    if other.is_some() || !with_txn(|t| t.kept.renamed.iter().any(|r| r.made && r.to == name)).unwrap_or(false) || !written(&name) {
        return Ok(());
    }
    if let Some(ran) = Box::pin(made_at_once(app, &[])).await? {
        crate::routines::heard(crate::answer::Notice::notice(crate::rules::txn::ran_before_alter(&name, &ran)));
    }
    Ok(())
}

/// An ALTER TABLE … RENAME TO kept until COMMIT (`kept_ddl`, step 10, T3c): of a table of this lake that was there before the
/// transaction, which it hasn't written, made, altered or dropped (`Renamed`). Its checks run now as at once, the new name free
/// as the transaction sees the lake (`ddl::renamable`), and again at COMMIT (`write_changes`). A table it renamed is renamed on
/// (`a → b → c` keeps `a → c`; back to its own name, no rename). One it made goes by its new name with all it keeps for it
/// (`Txn::moved`). None: one that runs at once, as before: a view's, an attached lake's, a table that was there and it wrote or
/// altered, and none at all (the RENAME's own refusal).
async fn rename_kept(app: &crate::app::App, name: &str, to: &str, binding: Option<crate::ddl::Binding>, by: &crate::auth::Principal) -> Result<Option<Value>> {
    let lake = &app.lake;
    let (other, name) = crate::ddl::resolve(lake, name).await?;
    if other.is_some() {
        return Ok(None);
    }
    let said = to;
    let (name, to) = crate::ddl::rename_names(lake, &name, said).await?;
    if crate::ddl::in_place(&name, said, &to) {
        return match own_in(lake, &name) {
            Some(None) => bail!("no table or view {name}"), // (one it dropped or renamed)
            None if !crate::ddl::taken(lake, &name).await? => Ok(None), // (none at all: the RENAME's own refusal)
            _ => Ok(Some(j!({"table": name, "renamed": to}))),
        };
    }
    let made = made_here(&name); // (nobody else knows a table it made, so its rows and its indexes only follow the name)
    if matches!(made, Some(Some(_))) && with_txn(|t| t.kept.links_to(&name).next().is_some() || t.kept.altered.iter().any(|a| a.name == name && a.meta.links().next().is_some())).unwrap_or(false) {
        return Ok(None); // (one it made plain, in a FOREIGN KEY kept by the names it has now: at once)
    }
    if made.is_none() && crate::ddl::materialized_entry(lake, &name).await?.is_some() {
        return Ok(None); // (a materialized view's rename runs at once, as a stored view's does: `ddl::rename_view`)
    }
    if made.is_none() && !crate::ddl::followed_by(lake, &name).await?.is_empty() {
        return Ok(None); // (its materialized views and tasks follow it at once: carried only with `WITH (binding = 'object')`, else refused, `ddl::carried_readers`)
    }
    if made.is_none() && with_txn(|t| t.kept.indexes.iter().any(|i| i.index.table == name)).unwrap_or(false) {
        return Ok(None); // (a table an index it kept is on: that index is made at once first, `made_at_once`, and this RENAME's followers move it)
    }
    let renamed_on = with_txn(|t| t.kept.renamed.iter().any(|r| r.to == name)).context(NO_SESSION)?;
    let meta = match renamed_on || made.is_some() {
        true => None,
        false => {
            let written = written(&name);
            match own_in(lake, &name) {
                Some(Some(_)) => return Ok(None), // (one it altered: at once, as before, `made_at_once`)
                Some(None) => bail!("no table or view {name}"), // (one it dropped or renamed)
                None if written => return Ok(None), // (one it wrote or read rows of: refused at once, `ddl_at_once`)
                None => match lake.cat.meta(&table_key(&name)).await? {
                    Some(m) => Some(m),
                    None => return Ok(None), // (a view's, or none: at once)
                },
            }
        }
    };
    writable("ALTER TABLE")?;
    let taken = index_held(&to) || match own_in(lake, &to) {
        Some(own) => own.is_some(), // (one it dropped or renamed frees the name)
        None => crate::ddl::taken(lake, &to).await?,
    };
    ensure!(!taken, "{to} exists already");
    crate::ddl::unclaimed(lake, &to).await?;
    if meta.is_some() {
        crate::ddl::renamable(lake, &name).await?; // (met again at COMMIT, `write_changes`)
        if let Err(e) = crate::ddl::renamed_alone(lake, &name).await {
            return if sent_together() { Ok(None) } else { Err(e) }; // (by itself, the links that name it follow it: `apart`)
        }
        // (COMMIT would look for the rows of a table under a name it no longer has)
        if meta.as_ref().is_some_and(|m| crate::links::holds(m)) {
            return match sent_together() {
                true => Ok(None),
                false => Err(crate::codes::coded("0A000", format!("{name} has a FOREIGN KEY Pondra enforces: run the RENAME outside a transaction"))),
            };
        }
    }
    if let Some(Some(plain)) = &made {
        hidden_now(app, &name, plain, by).await?;
    }
    with_own(|t| match (t.kept.renamed.iter().position(|r| r.to == name), meta) {
        (Some(i), _) if t.kept.renamed[i].from == to => drop(t.kept.renamed.remove(i)),
        (Some(i), _) => {
            let r = &mut t.kept.renamed[i];
            r.to = to.clone();
            r.binding = binding.or(r.binding); // (a chained RENAME keeps the setting it has unless it says one)
        }
        (None, Some(meta)) => t.kept.renamed.push(Renamed { from: name.clone(), to: to.clone(), read: Read::of(&name, &meta), made: false, links: vec![], meta, binding }),
        (None, None) => {}
    })?
    .context(NO_SESSION)?;
    with_txn(|t| {
        t.kept.follow(&name, &to);
        if made.is_some() {
            t.moved(&name, &to);
        }
    });
    Ok(Some(j!({"table": name, "renamed": to})))
}

/// Did this session's transaction make table `name`? Some(None): under a hidden name (`made_as`); Some(Some): plain, by this
/// definition (`Made`). None: no.
fn made_here(name: &str) -> Option<Option<String>> {
    with_txn(|t| match t.kept.renamed.iter().any(|r| r.made && r.to == name) {
        true => Some(None),
        false => t.kept.made.iter().find(|m| m.name == name).map(|m| Some(m.spec.clone())),
    })
    .flatten()
}

/// A table this transaction made plain by `spec` is made under a hidden name now, its kept rows left as they are (`staged_as`):
/// what a FOREIGN KEY on it (`link_added`) and its RENAME (`rename_kept`) need.
async fn hidden_now(app: &crate::app::App, name: &str, spec: &str, by: &crate::auth::Principal) -> Result<()> {
    let (staged, job) = stage(app, name, by)?;
    let spec = crate::write::made_by_job(spec.to_string(), &job, false)?;
    Box::pin(at_once(crate::write::define(app, &staged, &spec))).await.map_err(|e| crate::replace::named(e, &staged, name))?;
    staged_as(&app.lake, &staged, name).await
}

/// CREATE TABLE … AS in a transaction (step 10, T8: l3/step10-t8-ctas-plan.md), and a CREATE TABLE `table_def` can't defer (a
/// key, an identity, a constraint…: T10, l3/step10-t9-t10-plan.md): made at once, its rows in files as a CREATE TABLE … AS's
/// are, under a hidden name (`sys::staged`, a folder of its own) that nobody else reads, kept as a rename of it to the name
/// (`Renamed::made`): the transaction's statements read it by the name, its COMMIT names it with the rest in one commit, and
/// its end drops it otherwise (`Staged`), with its identity's sequences. A name the transaction dropped or renamed away is
/// free. `linked`: its definition without the FOREIGN KEYs this transaction keeps itself, and those (`own_links`).
/// None: at once, as before (an attached lake's table, and one that publishes: `write::stageable`).
async fn made_as(app: &crate::app::App, c: &datafusion::sql::sqlparser::ast::CreateTable, linked: Option<(String, Vec<KeptLink>)>, files: bool, by: &crate::auth::Principal) -> Result<Option<Value>> {
    let lake = &app.lake;
    let (other, name) = crate::ddl::resolve(lake, &crate::text::object(&c.name)).await?;
    if other.is_some() || !crate::write::stageable(c) {
        return Ok(None);
    }
    writable("CREATE TABLE")?;
    let taken = index_held(&name) || match own_in(lake, &name) {
        Some(own) => own.is_some(),
        None => crate::ddl::taken(lake, &name).await?,
    };
    if taken {
        return match c.if_not_exists {
            true => Ok(Some(j!({"table": name, "exists": true}))),
            false => Err(crate::write::already(&name)),
        };
    }
    if linked.is_some() {
        links_sent(lake).await?;
    }
    if c.query.is_some() {
        parents_there(lake, &name, c).await?;
    }
    let (staged, job) = stage(app, &name, by)?;
    let made = match &linked {
        Some((spec, _)) => Box::pin(at_once(crate::write::define(app, &staged, &crate::write::made_by_job(spec.clone(), &job, false)?))).await,
        // (its query reads as the transaction's statements do: the tables it made, altered, renamed and dropped)
        None => Box::pin(AT_ONCE.scope(c.query.is_none(), crate::write::create_staged(app, c, &staged, &job, files, by))).await,
    };
    let mut out = made.map_err(|e| crate::replace::named(e, &staged, &name))?;
    staged_as(lake, &staged, &name).await?;
    for l in linked.into_iter().flat_map(|(_, links)| links) {
        link_kept(lake, &name, Some(l.at), l.link).await?;
    }
    if let Some(t) = out.get_mut("table") {
        *t = Value::from(name); // (its answer names the table the statement named)
    }
    Ok(Some(out))
}

/// A hidden name for table `name`, which this transaction makes under it (`sys::staged`), and the job that makes it: what is
/// there when the transaction ends without naming it is dropped (`Staged`).
fn stage(app: &crate::app::App, name: &str, by: &crate::auth::Principal) -> Result<(String, String)> {
    let (id, n) = with_txn(|t| (t.id.clone(), t.staged.len())).context(NO_SESSION)?;
    let job = format!("{}-{n}", made_by(&id)); // (this run's of the transaction, `sys::staged_in_txn`, and each one's own name: a job's next run finds none of its rows)
    let staged = crate::sys::staged(name, &job);
    with_own(|t| t.staged.push(Staged { name: staged.clone(), job: job.clone(), drop: Some((app.clone(), by.clone())) }))?.context(NO_SESSION)?;
    Ok((staged, job))
}

/// The table made under `staged` is this transaction's table `name` from now on (`Renamed::made`), in the place of the plain one
/// it kept under the name (`Made`), if it did (`link_added`): the rows it kept for it stay, by the name.
async fn staged_as(lake: &Lake, staged: &str, name: &str) -> Result<()> {
    crate::write::seen_there(lake, Some(table_key(staged))).await; // (a follower reads it before what follows)
    let meta = lake.cat.meta(&table_key(staged)).await?.with_context(|| format!("{name}: its table is gone"))?;
    with_own(|t| {
        t.kept.made.retain(|m| m.name != name);
        t.kept.renamed.push(Renamed { from: staged.to_string(), to: name.to_string(), read: Read::of(staged, &meta), made: true, links: vec![], meta: meta.clone(), binding: None });
        let named = t.kept.renamed.last().and_then(|r| t.kept.named(r, &meta));
        if let (Some(r), Some(m)) = (t.kept.renamed.last_mut(), named) {
            r.meta = Arc::new(m);
        }
    })?
    .context(NO_SESSION)
}

/// A CREATE TABLE's definition (`spec`, table `name`'s) without its FOREIGN KEYs, and those, when one names a table as only this
/// transaction has it (`own_in`: made, altered, renamed or dropped here): the leader can't find that one, so the transaction
/// checks and keeps them all (`link_kept`). None: the leader finds each parent as it makes the table (`constraints::link_to`).
async fn own_links(lake: &Lake, name: &str, spec: &str) -> Result<Option<(String, Vec<KeptLink>)>> {
    let mut spec: Value = serde_json::from_str(spec)?;
    let all: Vec<Constraint> = serde_json::from_value(spec["constraints"].clone())?;
    // (an enforced key of its own is kept whole, whatever its parents are: left in the hidden entry it would mark its parent for
    // everyone, before COMMIT, as `links::marked` does)
    let mut own = all.iter().any(|c| c.is_held_link());
    for (written, _) in all.iter().filter(|c| c.on.is_some()).filter_map(|c| c.references.as_ref()) {
        let (other, parent) = crate::ddl::resolve(lake, written).await?;
        own |= other.is_none() && parent != name && own_in(lake, &parent).is_some();
    }
    if !own {
        return Ok(None);
    }
    let (links, rest): (Vec<_>, Vec<_>) = all.into_iter().enumerate().partition(|(_, c)| c.on.is_some());
    spec["constraints"] = serde_json::to_value(rest.into_iter().map(|(_, c)| c).collect::<Vec<_>>())?;
    Ok(Some((spec.to_string(), links.into_iter().map(|(at, link)| KeptLink { at, link }).collect())))
}

/// A CREATE TABLE … AS (`c`, table `name`'s) is written whole by the leader, its FOREIGN KEYs and its rows, so none may name a
/// table by a name only this transaction has for it, one it made or renamed (0A000): the entry would hold that name, which is no
/// table of the lake's, or another's, and the key would go to that one at COMMIT. Nor one it dropped (42P01).
async fn parents_there(lake: &Lake, name: &str, c: &datafusion::sql::sqlparser::ast::CreateTable) -> Result<()> {
    let Ok(all) = crate::rules::create::carried(c).and_then(|what| crate::rules::create::constraints_of(c, name, &what.links)) else { return Ok(()) }; // (refused when the table is defined)
    for link in all.iter().filter(|k| k.on.is_some()) {
        // (an enforced key is kept by ALTER TABLE, which proves it at COMMIT: a table's rows as a SELECT wrote them can't carry one yet)
        if link.enforced {
            return Err(crate::codes::coded("0A000", format!("CREATE TABLE {name} AS: its FOREIGN KEY {} is enforced: leave the key out, and add it next with ALTER TABLE {name} ADD CONSTRAINT", link.name)));
        }
        let Some((written, _)) = &link.references else { continue };
        let (other, parent) = crate::ddl::resolve(lake, written).await?;
        if other.is_some() || parent == name {
            continue;
        }
        if with_txn(|t| t.kept.made.iter().any(|m| m.name == parent) || t.kept.renamed.iter().any(|r| r.to == parent)).unwrap_or(false) {
            return Err(crate::codes::coded("0A000", format!("CREATE TABLE {name} AS: its FOREIGN KEY {} names {parent}, which this transaction made or renamed: leave the key out, and add it next with ALTER TABLE {name} ADD CONSTRAINT", link.name)));
        }
        if matches!(own_in(lake, &parent), Some(None)) {
            return Err(crate::codes::coded("42P01", format!("relation \"{written}\" does not exist")));
        }
    }
    Ok(())
}

/// Asked before a transaction keeps a FOREIGN KEY (`Renamed::links`): a leader from before `format::OWN_TXNS` drops what it can't
/// read of a commit and answers COMMIT (12-14 audit H1), so the key would be gone unsaid; one since refuses it (`Commit::sent`).
async fn links_sent(lake: &Lake) -> Result<()> {
    crate::write::raised(lake, crate::format::OWN_TXNS, "a FOREIGN KEY to a table made in the same transaction", "run the first such transaction through the leader").await
}

/// Keeps `link` (its columns by SQL's names), a FOREIGN KEY on table `name`, which this transaction made under a hidden name,
/// until COMMIT (`KeptLink`), at `at` among its constraints (None: last): checked now as the leader checks one, its parent as the
/// transaction has it (`constraints::link_to`). The link as the transaction's statements name it. It is kept here and not in the
/// hidden entry, so ROLLBACK TO forgets it with the rest of `Kept`.
async fn link_kept(lake: &Lake, name: &str, at: Option<usize>, mut link: Constraint) -> Result<Constraint> {
    use crate::codes::coded;
    let mut m = (*made_in(lake, name).context(NO_SESSION)?).clone();
    ensure!(!crate::constraints::taken(name, &m, &link.name), crate::rules::create::name_taken(name, &link.name, false));
    let columns = link.columns.iter().map(|c| m.stored(c).map(str::to_string).ok_or_else(|| coded("42703", format!("column \"{c}\" of relation \"{name}\" does not exist")))).collect::<Result<Vec<_>>>()?;
    crate::constraints::link_to(lake, name, &m, &mut link).await?;
    let at = at.unwrap_or(usize::MAX).min(m.constraints.len());
    let mut kept = Constraint { columns, ..link.clone() };
    m.constraints.insert(at, kept.clone());
    with_own(|t| {
        if let Some((parent, _)) = kept.references.as_mut() {
            *parent = t.kept.lake_name(parent);
        }
        if let Some(r) = t.kept.renamed.iter_mut().find(|r| r.made && r.to == name) {
            let own = Arc::make_mut(&mut r.meta);
            own.constraints.insert(at.min(own.constraints.len()), Constraint { references: link.references.clone(), ..kept.clone() });
            r.links.push(KeptLink { at, link: kept });
        }
        if let Some(a) = t.kept.altered.iter_mut().find(|a| a.name == name) {
            (a.meta, a.seen) = (Arc::new(m), None);
        }
    })?
    .context(NO_SESSION)?;
    Ok(link)
}

/// An ALTER TABLE … ADD of a FOREIGN KEY kept until COMMIT (`kept_ddl`, `link_kept`): on a table this transaction made, a plain
/// one made under a hidden name first, its kept rows left as they are (`staged_as`). Those rows are checked as at once
/// (`constraints::apply`): one whose key no parent row holds is 23503 with ON VIOLATION FAIL, else told in a notice. None: one
/// that runs at once, as before: on a table that was there, or one it made and altered since, and while a leader may run that
/// would drop the key (`links_sent`).
async fn link_added(app: &crate::app::App, table: &str, link: &Constraint, by: &crate::auth::Principal) -> Result<Option<Value>> {
    use crate::constraints::OnViolation;
    let lake = &app.lake;
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    if other.is_some() {
        return Ok(None);
    }
    if link.enforced && !with_txn(|t| t.kept.renamed.iter().any(|r| r.made && r.to == name)).unwrap_or(false) {
        return key_added(app, &name, link).await; // (one there, or made plain here: kept as `Alter::Link`, its own table's entry)
    }
    let Some(plain) = made_here(&name) else { return Ok(None) };
    // (a key that is not enforced is written before the table's rows, `write_links`, and its ALTERs with them)
    let altered = !link.enforced && with_txn(|t| t.kept.altered.iter().any(|a| a.name == name)).unwrap_or(false);
    if altered || links_sent(lake).await.is_err() {
        return Ok(None);
    }
    writable("ALTER TABLE")?;
    crate::constraints::links_format(lake, link.enforced).await?;
    if let Some(spec) = plain {
        hidden_now(app, &name, &spec, by).await?;
    }
    let link = link_kept(lake, &name, None, link.clone()).await?;
    let mut out = j!({"table": name, "constraint": link.name});
    // (its rows as the transaction's statements read them: those it kept, and those a CREATE TABLE … AS wrote with the table)
    let at = snapshot().context(NO_SESSION)?;
    // (a NOT VALID key's rows from before it are not asked: `VALIDATE CONSTRAINT` asks them)
    let breaking = match link.held.unproven {
        true => 0,
        false => crate::constraints::violations(lake, &name, &link, at).await?.unwrap_or(0),
    };
    match link.on {
        _ if breaking == 0 => {}
        Some(OnViolation::Fail) => {
            let parent = link.references.as_ref().map(|(p, _)| p.as_str()).unwrap_or_default();
            return Err(crate::constraints::broken_already(&name, &link.name, parent, breaking, link.enforced));
        }
        _ if by.scope.whole() || by.scope.reads_all(&name) => out["notice"] = j!(crate::write::already_breaking(&link.name, &name, breaking)),
        _ => {} // (told to one who reads all of the table, as `write::breaking` tells it)
    }
    // (checked now, those it kept have met the key: named at once later, `made_at_once`, the table asks them at COMMIT)
    met_now(&name, &link, at)?;
    Ok(Some(out))
}

/// An enforced FOREIGN KEY added to table `name`, one there before or made plain here, kept until COMMIT (`Alter::Link`): its rows
/// are looked at now, so a SAVEPOINT can take a refusal back, and again at COMMIT. None: at once, as `alter_kept` does it.
async fn key_added(app: &crate::app::App, name: &str, link: &Constraint) -> Result<Option<Value>> {
    let lake = &app.lake;
    if crate::sys::hidden(name) || crate::ddl::query_owned(lake, name).await?.is_some() || links_sent(lake).await.is_err() {
        return Ok(None);
    }
    if with_txn(|t| t.kept.renamed.iter().any(|r| r.to == name)).unwrap_or(false) {
        return Ok(None); // (one it renamed to the name: renamed at once first, and altered at once, `made_at_once`)
    }
    writable("ALTER TABLE")?;
    let Some((base, _)) = read_kept(lake, name).await? else { return Ok(None) };
    crate::constraints::links_format(lake, true).await?;
    let stored = link.columns.iter().map(|c| base.stored(c).map(str::to_string).ok_or_else(|| crate::codes::coded("42703", format!("column \"{c}\" of relation \"{name}\" does not exist")))).collect::<Result<Vec<_>>>()?;
    let mut link = link.clone();
    crate::constraints::link_to(lake, name, &base, &mut link).await?;
    let at = snapshot().context(NO_SESSION)?;
    let breaking = match link.held.unproven {
        true => 0,
        false => crate::constraints::violations(lake, name, &link, at).await?.unwrap_or(0),
    };
    if breaking > 0 {
        let parent = link.references.as_ref().map(|(p, _)| p.as_str()).unwrap_or_default();
        return Err(crate::constraints::broken_already(name, &link.name, parent, breaking, link.enforced));
    }
    if key_kept(lake, name, Alter::Link { link: Constraint { columns: stored, ..link.clone() } }).await?.is_none() {
        return Ok(None); // (an entry another format keeps runs at once: `key_kept`)
    }
    met_now(name, &link, at)?;
    Ok(Some(j!({"table": name, "constraint": link.name})))
}

/// Keeps `alter`, of a constraint of table `name` (a FOREIGN KEY, a CHECK, a UNIQUE), until COMMIT, as `alter_kept` keeps a column's ALTER: made to the
/// entry as the transaction reads it, and kept with it (`Altered`). No column check: no column of the table names it.
/// Its entry names a parent as this transaction does, and what COMMIT is given as the lake does. None: at once, as before
/// (`read_kept` finds no table, or an attached lake's).
async fn key_kept(lake: &Lake, name: &str, mut alter: Alter) -> Result<Option<()>> {
    let Some((base, read)) = read_kept(lake, name).await? else { return Ok(None) };
    if base.kept_by().is_some() {
        return Ok(None); // (one another format keeps runs at once: `ddl::alter_column`)
    }
    let mut m = (*base).clone();
    alter.made(lake, name, &mut m, false).await?;
    let meta = Arc::new(m);
    with_own(|t| {
        match &mut alter {
            Alter::Link { link } => if let Some((parent, _)) = link.references.as_mut() {
                *parent = t.kept.lake_name(parent);
            },
            Alter::Unlink { parent, .. } => *parent = t.kept.lake_name(parent),
            _ => {}
        }
        t.altered(name, read, alter, meta);
    })?
    .context(NO_SESSION)?;
    Ok(Some(()))
}

/// The rows this transaction kept of table `name` have met `link` as of `at` (`Changes::made_for`): `links::proved` looks at both
/// sides again at COMMIT, and a row that took no look of it is what `kept_found` says of the parent it read at `at`.
fn met_now(name: &str, link: &Constraint, at: u64) -> Result<()> {
    if !with_txn(|t| t.tables.contains_key(name)).unwrap_or(false) {
        return Ok(());
    }
    let parent = link.references.as_ref().map(|(p, _)| p.clone()).unwrap_or_default();
    with_own(|t| {
        if let Some(c) = t.tables.get_mut(name) {
            c.made_for.meets(&link.id);
        }
    })?
    .context(NO_SESSION)?;
    // (never inside `with_own`: `kept_found` takes the same lock)
    if let (true, false, Some(id)) = (link.enforced, link.held.unproven, id()) {
        kept_found(name, &id, crate::rules::Expected { parents: BTreeMap::from([(parent, at)]), ..Default::default() })?;
    }
    Ok(())
}

/// An ALTER TABLE … DROP CONSTRAINT of a FOREIGN KEY: one this transaction keeps (`link_kept`) is forgotten; one the table has, a
/// table that was there or was made plain here, is taken off at COMMIT (`Alter::Unlink`). None: there is none of that name (a
/// UNIQUE, a CHECK), at once.
async fn link_dropped(lake: &Lake, table: &str, constraint: &str, if_exists: bool) -> Result<Option<Value>> {
    let (other, name) = crate::ddl::resolve(lake, table).await?;
    if other.is_some() {
        return Ok(None);
    }
    writable("ALTER TABLE")?;
    let dropped = with_own(|t| {
        let r = t.kept.renamed.iter_mut().find(|r| r.to == name)?;
        let i = r.links.iter().position(|l| l.link.name == constraint)?;
        let gone = r.links.remove(i);
        r.links.iter_mut().filter(|l| l.at > gone.at).for_each(|l| l.at -= 1);
        Arc::make_mut(&mut r.meta).constraints.retain(|c| c.id != gone.link.id);
        if let Some(a) = t.kept.altered.iter_mut().find(|a| a.name == name) {
            Arc::make_mut(&mut a.meta).constraints.retain(|c| c.id != gone.link.id);
            a.seen = None;
        }
        Some(())
    })?
    .flatten();
    if dropped.is_some() {
        return Ok(Some(j!({"table": name, "constraint": constraint, "dropped": true})));
    }
    if with_txn(|t| t.kept.renamed.iter().any(|r| (!r.made && r.to == name) || r.from == name)).unwrap_or(false) {
        return Ok(None); // (a table it renamed)
    }
    let Some((base, _)) = read_kept(lake, &name).await? else { return Ok(None) };
    if !crate::constraints::taken(&name, &base, constraint) {
        return crate::constraints::none_dropped(&name, constraint, if_exists).map(Some); // (nothing to do, so nothing to run at once)
    }
    let Some(link) = base.links().find(|c| c.name == constraint).cloned() else { return rule_dropped(lake, &name, &base, constraint).await };
    if with_txn(|t| t.kept.renamed.iter().any(|r| r.to == name)).unwrap_or(false) {
        return Ok(None); // (one its CREATE TABLE made with the table, under its hidden name: `link_kept`'s are forgotten above)
    }
    let parent = link.references.map(|(p, _)| p).unwrap_or_default();
    // (a NOT ENFORCED one, in a lake that a node of an older version may lead yet: it runs at once, as there)
    if !link.enforced && crate::format::of(&lake.cat).await?.format < crate::format::ENFORCED {
        return Ok(None);
    }
    let kept = key_kept(lake, &name, Alter::Unlink { name: link.name, parent }).await?;
    Ok(kept.map(|()| j!({"table": name, "constraint": constraint, "dropped": true})))
}

/// The FOREIGN KEYs to table `parent` on the other tables this session's transaction made or renamed, each its table and its
/// name: they stand in the way of a DROP of `parent` in it, and its CASCADE drops them (`routines::cascade_steps`), but the
/// catalog's records of what reads a table (`ddl::refusing_readers`) haven't them before COMMIT. One to its own table goes with it.
pub fn links_to(parent: &str) -> Vec<(String, String)> {
    with_txn(|t| t.kept.links_to(parent).filter(|(child, _)| *child != parent).map(|(child, c)| (child.to_string(), c.name.clone())).collect()).unwrap_or_default()
}

/// The FOREIGN KEYs to `parent` this transaction took off (`Alter::Unlink`), as `ddl::link_label` names them: they are in the
/// catalog until COMMIT, so a CASCADE that drops them again would be refused (`routines::cascade_steps`).
pub(crate) fn unlinked(parent: &str) -> Vec<String> {
    with_txn(|t| {
        t.kept.altered.iter().flat_map(|a| a.alters.iter().filter_map(move |x| match x {
            Alter::Unlink { name, parent: p } if p == parent => Some(crate::ddl::link_label(name, &a.name)),
            _ => None,
        })).collect::<Vec<String>>()
    })
    .unwrap_or_default()
}

/// Does an enforced FOREIGN KEY this transaction keeps name `parent`, its own too? Its entry isn't marked before COMMIT, so a DROP
/// of `parent` is refused by none of the catalog's records: the transaction's own check says so (`link_dropped`'s twin).
pub(crate) fn names(parent: &str) -> bool { with_txn(|t| t.kept.links_to(parent).any(|(_, c)| c.enforced)).unwrap_or(false) }

/// What marks a table a transaction made, in its entry (`made_by`) and its definition: its job, or its id.
fn made_by(id: &str) -> String { format!("txn:{id}") }

/// The leader a transaction on this node keeps its locks at, and this node, which calls it (None: this node leads).
fn leader_of(app: &crate::app::App) -> Option<crate::locks::Leader> {
    app.seq.is_none().then(|| (app.members.leader().addr.clone(), std::sync::Arc::downgrade(&app.lake.node)))
}

/// `SHOW` of a transaction's setting (ADR-067 §1): what the open transaction runs at (the session's default outside
/// one), and the session's defaults. None: not one of these.
pub fn shown(name: &str) -> Option<String> {
    let open = with_txn(|t| (t.level, t.read_only));
    Some(match name {
        "transaction_isolation" => open.map_or_else(|| default_level().unwrap_or(Level::Committed), |(l, _)| l).name().into(),
        "default_transaction_isolation" => default_level().unwrap_or(Level::Committed).name().into(),
        "transaction_read_only" => on_off(open.map_or_else(default_read_only, |(_, r)| r)).into(),
        "default_transaction_read_only" => on_off(default_read_only()).into(),
        _ => return None,
    })
}

/// A session ended (its connection closed), or its transaction is over: it is removed from `at`'s book, and its locks let go.
pub fn end(at: &crate::temp::Sessions, session: &str) { end_if(at, session, |_| true) }

/// `end`, where the session's transaction is one `which` says yes to.
fn end_if(at: &crate::temp::Sessions, session: &str, which: impl FnOnce(&Txn) -> bool) {
    let gone = {
        let mut book = at.book.lock().unwrap();
        book.txns.get(session).is_some_and(which).then(|| book.txns.remove(session)).flatten()
    };
    if let Some(mut t) = gone {
        release_txn(&t);
        drop(After::of(at, session, &mut t));
    }
}

/// The book's transaction of session `s`, removed (`end`, `commit`).
fn take(at: &crate::temp::Sessions, s: &str) -> Option<Txn> { at.book.lock().unwrap().txns.remove(s) }

/// A statement failed in this session's transaction: it is failed now (25P02 for the ones that follow, and for one still
/// running when its rows come to be kept: `keep`).
pub fn failed(message: &str) {
    with_txn(|t| {
        if t.failed.as_deref().is_none_or(|why| why == LEFT) {
            t.failed = Some(message.to_string());
        }
    });
}

/// The checks every statement meets in an open transaction: a failed one refuses it (25P02), and under READ ONLY a write
/// refuses (25006, naming it as `word` does). The words are read only under READ ONLY: a WITH is parsed for them.
fn refused(t: &Txn, word: impl FnOnce() -> Option<String>) -> Result<()> {
    if let Some(why) = &t.failed {
        return Err(aborted(why));
    }
    match if t.read_only { word() } else { None } {
        Some(w) => Err(read_only(&w)),
        None => Ok(()),
    }
}

/// A write's checks where it comes in (`refused`), in the open transaction.
fn writable(word: &str) -> Result<()> {
    with_txn(|t| {
        t.used = Instant::now();
        refused(t, || Some(word.to_string()))
    })
    .unwrap_or(Ok(()))
}

// ---------------------------------------------------------------- transaction words

/// Did Flight SQL's BeginTransaction begin session `s`'s transaction (open, or ended by the idle timeout)? Its end is the
/// protocol's: `command` refuses the transaction words in it.
fn protocol_owned(s: &str) -> bool { crate::temp::here().is_some_and(|n| n.at.book.lock().unwrap().txns.get(s).is_some_and(|t| t.protocol)) }

/// `BEGIN`, `COMMIT` or `ROLLBACK` (`control`), an end AND CHAIN (`chained`), or a savepoint word, for the current session.
/// Its answer: the command's tag (a failed transaction's COMMIT is a ROLLBACK, as in Postgres), and a warning, if any. A transaction Flight SQL began
/// is ended by the protocol (`protocol`), so its words are refused here, whether they come from a script, a block or a
/// procedure (each runs its statements through `routines::one`, which calls this). `job`: the word's own, which names the
/// transaction a BEGIN opens (`begin`).
pub async fn command(app: &crate::app::App, word: &str, sql: &str, job: Option<&str>) -> Result<(&'static str, Option<String>)> {
    let s = crate::temp::current().context(NO_SESSION)?;
    if protocol_owned(&s) {
        return Err(crate::codes::coded("0A000", PROTOCOL_OWN));
    }
    match word.strip_suffix(" AND CHAIN") {
        Some(end) => chained(app, &s, word, end, job).await,
        None => word_in(app, &s, word, sql, job).await,
    }
}

/// `COMMIT AND CHAIN` or `ROLLBACK AND CHAIN` (`word`): session `s`'s transaction ended as `end` ends it, whose tag it
/// answers, and the next begun at once at the same level and access mode, as Postgres does it. A COMMIT that is refused
/// begins none. Outside a transaction it is refused (25P01).
async fn chained(app: &crate::app::App, s: &str, word: &str, end: &str, job: Option<&str>) -> Result<(&'static str, Option<String>)> {
    let at = crate::temp::here().context(NO_SESSION)?.at;
    let modes = at.book.lock().unwrap().txns.get(s).filter(|t| t.implicit.is_none()).map(|t| (t.level, t.read_only));
    let Some((level, read_only)) = modes else { return Err(crate::rules::txn::outside(word)) };
    leader_needed(app)?; // (asked before the end: what can't begin the next leaves this one as it is)
    let (job, again) = of_job(app, job).await?;
    let ended = word_in(app, s, end, "", None).await?;
    if start(app, s, level, read_only, job, false, None) {
        at_begun(s, |t| t.again = again);
    }
    Ok(ended)
}

/// How the transaction word `word` (`control`'s) changes its session's transaction: BEGIN, ROLLBACK TO and an end AND CHAIN
/// leave one open, every other end (COMMIT, ROLLBACK) none, and a savepoint word (SAVEPOINT, RELEASE) leaves it as it is.
pub fn word_change(word: &str) -> Option<crate::answer::Txn> {
    match word {
        "BEGIN" | "ROLLBACK TO" | "COMMIT AND CHAIN" | "ROLLBACK AND CHAIN" => Some(crate::answer::Txn::Started),
        "SAVEPOINT" | "RELEASE" => None,
        _ => Some(crate::answer::Txn::Ended),
    }
}

/// Flight SQL's own transaction actions (flight.rs): BeginTransaction begins the current session's transaction as the
/// protocol's, and EndTransaction (`word` COMMIT or ROLLBACK) ends it as `command` would.
pub async fn protocol(app: &crate::app::App, word: &str) -> Result<(&'static str, Option<String>)> {
    let s = crate::temp::current().context(NO_SESSION)?;
    match word {
        "BEGIN" => begin(app, &s, "BEGIN", true, None).await,
        _ => word_in(app, &s, word, "", None).await,
    }
}

/// The transaction word `word` for session `s` (`command`, `protocol`): an idle end first, then the word.
async fn word_in(app: &crate::app::App, s: &str, word: &str, sql: &str, job: Option<&str>) -> Result<(&'static str, Option<String>)> {
    let at = crate::temp::here().context(NO_SESSION)?.at; // (the request's node's sessions: its transactions)
    all_there(&at, s).await;
    // (an idle end: a COMMIT must not say its writes landed; a transaction word ends the refusal)
    let implicit = block().is_some_and(|b| b.open.load(Ordering::SeqCst)); // (a transaction the statements sent with it began, which is none to it)
    if let Some(idle) = ended(s) {
        if word == "COMMIT" || implicit && word != "ROLLBACK" {
            end(&at, s);
            return Err(idle.commit());
        }
        if !matches!(word, "ROLLBACK" | "BEGIN") {
            return Err(idle.ended());
        }
        end(&at, s);
        if word == "ROLLBACK" {
            return Ok(("ROLLBACK", None));
        }
    }
    match word {
        "BEGIN" => begin(app, s, sql, false, job).await,
        "SAVEPOINT" => savepoint(s, sql),
        "RELEASE" => release_savepoint(s, sql),
        "ROLLBACK TO" => rollback_to(s, sql).await,
        "ROLLBACK" if held(&at, s) && !implicit => {
            end(&at, s);
            Ok(("ROLLBACK", None))
        }
        "ROLLBACK" => {
            end(&at, s); // (what the statements sent before it wrote is undone, as Postgres undoes it)
            crate::statement::durably(app, None).await?; // (what came before it is written, and may have asked it in the block that ends here)
            settled(false);
            Ok(("ROLLBACK", Some(crate::rules::txn::NONE_OPEN.into())))
        }
        _ => {
            land(app).await?; // (what the statements sent before it wrote: then none is open, and it warns so, as Postgres does)
            commit(app, s).await.map(|(tag, warning, _)| (tag, warning))
        }
    }
}

/// Runs `f` on the transaction the session's client began (25P01 outside one), answering `tag`.
fn on_open(s: &str, what: &str, tag: &'static str, f: impl FnOnce(&mut Txn) -> Result<()>) -> Result<(&'static str, Option<String>)> {
    at_begun(s, f).unwrap_or_else(|| Err(crate::rules::txn::outside(what))).map(|()| (tag, None))
}

/// `SAVEPOINT name` (ADR-067 §9): a mark in the transaction's kept writes, which `ROLLBACK TO` returns to.
fn savepoint(s: &str, sql: &str) -> Result<(&'static str, Option<String>)> {
    let name = savepoint_name(sql)?;
    on_open(s, "SAVEPOINT", "SAVEPOINT", |t| {
        refused(t, || None)?;
        t.part += 1;
        t.marks.push(Mark { name, part: t.part, tables: t.tables.clone(), reads: t.reads.clone(), kept: t.kept.clone(), keys: key_columns_of(t), sets: t.owed.sets.clone(), own: t.owed.own.len(), waits: t.waits.clone(), moved: false });
        Ok(())
    })
}

/// Each keyed table's key the transaction keeps rows' keys of (`ByKey`).
fn key_columns_of(t: &Txn) -> BTreeMap<String, Vec<String>> { t.by_key.iter().map(|(n, b)| (n.clone(), b.key.clone())).collect() }

/// `RELEASE [SAVEPOINT] name`: forgets the savepoint and those taken after it. Their writes stay.
fn release_savepoint(s: &str, sql: &str) -> Result<(&'static str, Option<String>)> {
    let name = savepoint_name(sql)?;
    on_open(s, "RELEASE SAVEPOINT", "RELEASE", |t| {
        refused(t, || None)?;
        let i = mark_of(t, &name)?;
        t.marks.truncate(i);
        Ok(())
    })
}

/// `ROLLBACK [WORK] TO [SAVEPOINT] name`: the kept writes and reads go back to the savepoint, which stays, and a failed
/// state is cleared, so the transaction goes on. The session's settings and its own tables are as they were then too. Row locks taken since
/// are let go of (ADR-184).
async fn rollback_to(s: &str, sql: &str) -> Result<(&'static str, Option<String>)> {
    let name = savepoint_name(sql)?;
    let (mut then, mut undone, mut locked) = (None, vec![], None);
    let out = on_open(s, "ROLLBACK TO SAVEPOINT", "ROLLBACK", |t| {
        let i = mark_of(t, &name)?;
        let Mark { part, tables, reads, kept, keys, sets, own, waits, .. } = t.marks[i].clone();
        locked = t.locked.then(|| (place(t), part));
        // (the savepoint's tables alone: one of a name since may be another, with another key)
        t.by_key = keys.iter().map(|(name, key)| Ok((name.clone(), ByKey::of(key, tables.get(name))?))).collect::<Result<_>>()?;
        (t.tables, t.reads, t.kept, t.waits) = (tables, reads, kept, waits);
        t.uniques.clear(); // (what they know of the lake's values may be of another table, or of another column)
        t.turned += 1;
        t.marks.truncate(i + 1);
        t.marks[i].moved = false;
        t.failed = None;
        // (its settings where it SET any since: the savepoint's, or those before the transaction where no SET came before it)
        then = std::mem::replace(&mut t.owed.sets, sets.clone()).map(|o| (o.now, sets.map_or(o.began, |at| at.now)));
        undone = t.owed.own.split_off(own);
        Ok(())
    })?;
    if let Some(n) = crate::temp::here() {
        // (past the book's lock: `After`)
        if let Some((now, then)) = then {
            n.at.set(s, |x| back(&mut x.settings, &now, &then));
        }
        if !undone.is_empty() {
            n.at.undo(s, undone);
        }
    }
    if let Some((place, part)) = locked {
        crate::locks::back_to(place, part).await;
    }
    Ok(out)
}

/// The newest savepoint of that name (3B001 when there is none). As in Postgres, that error fails the transaction.
fn mark_of(t: &mut Txn, name: &str) -> Result<usize> {
    match crate::rules::txn::mark_of(t.marks.iter().map(|m| m.name.as_str()), name) {
        Ok(i) => Ok(i),
        Err(why) => {
            t.failed.get_or_insert_with(|| why.clone());
            Err(crate::rules::txn::no_savepoint(&why))
        }
    }
}

/// How long a transaction may sit idle before the idle timeout ends it (`PONDRA_TXN_IDLE_SECS`, 600). Read once: each
/// statement's and each message's end in a transaction asks it (`Busy`, `Talking`), and a read of the environment there
/// was most of their cost (pgbench -N, 12-20: 13 of 16 samples in 1,000 transactions).
fn idle_limit() -> Duration {
    static IDLE: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *IDLE.get_or_init(|| crate::env::secs("PONDRA_TXN_IDLE_SECS"))
}

/// The session's setting that bounds its idle transactions as Postgres's does (`set::SESSION`).
const IDLE_SETTING: &str = "idle_in_transaction_session_timeout";

/// The error for a session whose transaction its node's stop rolled back (57P01, as the door refuses its statements):
/// its next statement, COMMIT or suspended portal is told so, never let read on.
fn stopped() -> anyhow::Error {
    crate::codes::coded("57P01", "this node is stopping: its transaction was rolled back and its row locks let go; connect to another node")
}

/// How long a transaction may sit idle, and what says so: the node's `PONDRA_TXN_IDLE_SECS`, or its session's
/// `idle_in_transaction_session_timeout` where that is shorter (0, unset or `DEFAULT`: the node's). Read as a transaction
/// begins and as each of its statements ends (`Busy`), so a SET in it or a startup option (`set::at_start`) holds from
/// then. The session ends nothing more here than the node's limit does: its transaction ends, 25P03 (the Postgres door ends
/// the connection too, as Postgres does; over HTTP the session stays).
#[derive(Clone, Copy, PartialEq)]
struct Idle {
    after: Duration,
    by: EndedBy,
}

/// What ends an idle transaction: a setting's time, or its node's stop, which doesn't wait for one (`Idle::stop`).
#[derive(Clone, Copy, PartialEq)]
enum EndedBy {
    Setting(&'static str),
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (a page's node has no stop to end one)
    Stop,
}

impl Idle {
    /// Session `s`'s limit, in `at`: read with the book unlocked, as its settings are peeked under the sessions' lock, which the
    /// book's is taken inside of (`temp::Sessions::stale`), never the other way round.
    fn of(at: &crate::temp::Sessions, s: &str) -> Idle {
        let node = Idle::node();
        match crate::set::shown_by(at, s, IDLE_SETTING).as_deref().and_then(crate::settings::limit) {
            Some(after) if after < node.after => Idle { after, by: EndedBy::Setting(IDLE_SETTING) },
            _ => node,
        }
    }

    /// The node's own limit: all that bounds a transaction its client didn't begin (`together`), as Postgres counts a session
    /// idle in a transaction from a ReadyForQuery, which ends that one.
    fn node() -> Idle { Idle { after: idle_limit(), by: EndedBy::Setting("PONDRA_TXN_IDLE_SECS") } }

    /// This limit, as its node's stop names it: the stop ended the transaction, not its idle time (`stop`).
    #[cfg(feature = "doors")]
    fn stop(self) -> Idle { Idle { by: EndedBy::Stop, ..self } }

    /// The error for a session whose transaction the idle timeout ended (25P03): its writes were dropped, so its statements
    /// are refused until a transaction word, never autocommitted. One its node's stop ended is told so (57P01, `stopped`).
    fn ended(self) -> anyhow::Error {
        match self.by {
            EndedBy::Setting(name) => crate::codes::coded("25P03", format!("its transaction ended while idle ({name}): its writes were dropped and its row locks let go; ROLLBACK to go on")),
            EndedBy::Stop => stopped(),
        }
    }

    /// A COMMIT after the idle timeout ended the transaction: nothing was committed, and the answer says so (25P03). Never a
    /// success, which would tell the client its writes landed.
    fn commit(self) -> anyhow::Error {
        let EndedBy::Setting(name) = self.by else { return stopped() };
        let after = match self.after.subsec_nanos() {
            0 => format!("{} s", self.after.as_secs()),
            _ => format!("{} ms", self.after.as_millis()),
        };
        crate::codes::coded("25P03", format!("the transaction was ended after {after} idle ({name}) and rolled back: nothing was committed"))
    }
}

/// A transaction needs the lake's leader: its commit goes to it over HTTP, and the inbox of a guest whose leader doesn't answer
/// from here carries one request at a time. Refused by name there (`begin`, and `alone` for a RETURNING's own transaction).
pub(crate) fn leader_needed(app: &crate::app::App) -> Result<()> {
    match app.members.by_inbox() {
        true => Err(crate::codes::coded("0A000", "a transaction needs the lake's leader, which is alive but doesn't answer from here: send each statement by itself")),
        false => Ok(()),
    }
}

/// `BEGIN [modes]`: a transaction of this session, at the level and access mode its modes and the session's defaults
/// give (ADR-067 §1). `protocol`: Flight SQL's BeginTransaction began it (`protocol`). A `job` its client named (a script's
/// or a task's run, which gives each statement its own) names the transaction's commit: sent again once that is in, the
/// transaction's writes are answered as duplicates and do nothing (`Txn::again`), and its reads read as ever.
async fn begin(app: &crate::app::App, s: &str, sql: &str, protocol: bool, job: Option<&str>) -> Result<(&'static str, Option<String>)> {
    leader_needed(app)?;
    let (level, read_only) = plan(&begin_modes(sql)?)?;
    at(s, |t| t.failed.as_ref().map_or(Ok(()), |why| Err(aborted(why)))).unwrap_or(Ok(()))?; // (a failed transaction takes its end alone)
    // (what the statements sent before it wrote is the client's transaction's from here, at the level it was written at)
    let joined = at(s, |t| {
        if t.implicit.is_none() {
            return Ok(false);
        }
        if level.is_some_and(|l| l != t.level) {
            return Err(crate::codes::coded("25001", "SET TRANSACTION ISOLATION LEVEL must be called before any query"));
        }
        (t.read_only, t.implicit) = (read_only.unwrap_or(t.read_only), None);
        Ok(true)
    });
    if !joined.unwrap_or(Ok(false))? {
        let level = level.map_or_else(default_level, Ok)?;
        let (job, again) = of_job(app, job).await?;
        if !start(app, s, level, read_only.unwrap_or_else(default_read_only), job, protocol, None) {
            return Ok(("BEGIN", Some(crate::rules::txn::ALREADY.into())));
        }
        at(s, |t| t.again = again);
    }
    // (what the statements sent before it in the same Query or script SET is the transaction's from here, as Postgres's BEGIN
    // makes its implicit block the client's: a ROLLBACK undoes it, and a SET LOCAL holds until the COMMIT)
    if let Some(b) = block() {
        at(s, |t| t.owed = b.take());
    }
    Ok(("BEGIN", None))
}

/// What a `job` its client named calls the transaction one of its words begins (`begin`, `chained`), and whether that one is
/// committed already (`Txn::again`).
async fn of_job(app: &crate::app::App, job: Option<&str>) -> Result<(Option<String>, bool)> {
    match job.filter(|j| crate::store::client_named(j)) {
        Some(j) => Ok((Some(as_job(j)), committed(&app.lake, j, "").await?)),
        None => Ok((None, false)),
    }
}

/// Opens a transaction for session `s` (false: it has one). Its snapshot is taken at its first statement (as Postgres
/// takes it: `gate`), so this is a placeholder until then. Starts the upkeep loop if none runs. Its id is new each time; a
/// `job` names its commit instead (`alone`). `protocol`: Flight SQL began it (`protocol`). The transaction is in the app's
/// node's sessions (none: it doesn't start, as there is no book to keep it in). `implicit`: the block whose statements it is
/// (`together`); it doesn't start either once they are over.
fn start(app: &crate::app::App, s: &str, level: Level, read_only: bool, job: Option<String>, protocol: bool, implicit: Option<&Arc<Block>>) -> bool {
    let Some(at) = crate::temp::sessions(&app.lake) else { return false };
    let idle = if implicit.is_some() { Idle::node() } else { Idle::of(&at, s) };
    let mut book = at.book.lock().unwrap();
    if book.txns.contains_key(s) {
        return false;
    }
    // (said `open` before `begins` is read, as `Opened::end` ends `begins` before it reads `open`: one of the two sees the other)
    let implicit = implicit.map(|b| {
        b.open.store(true, Ordering::SeqCst);
        Implicit { block: b.clone(), held: 0 }
    });
    if implicit.as_ref().is_some_and(|i| !i.block.begins.load(Ordering::SeqCst)) {
        return false;
    }
    let id = uuid::Uuid::new_v4().simple().to_string(); // (fresh each time: a leader refuses locks to an id that ended)
    let txn = Txn {
        id, job, again: false, lake: Arc::downgrade(&app.lake), level, read_only, snapshot: app.lake.visible(), ran: implicit.is_some(), leader: leader_of(app), protocol,
        locked: false, state: State::Open, tables: BTreeMap::new(), by_key: BTreeMap::new(), uniques: BTreeMap::new(), turned: 0, reads: BTreeMap::new(), marks: vec![], part: 0, kept: Kept::default(), staged: vec![], failed: None,
        used: Instant::now(), idle, busy: 0, next: -1, by: None, owed: Owed::default(), alone: false, implicit, inserted: 0, waits: Waits::default(), aside: None,
    };
    book.txns.insert(s.to_string(), txn);
    if idle.after < idle_limit() {
        book.wake.notify_one(); // (a running loop's tick may be the node's limit's)
    }
    if !book.upkeep {
        book.upkeep = true;
        app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, upkeep(Arc::downgrade(&at)));
    }
    true
}

/// `SET TRANSACTION` (the open transaction: before its first statement) and `SET SESSION CHARACTERISTICS AS TRANSACTION`
/// (the session's defaults), with sqlparser's modes. Its answer: a warning, if there is one.
pub fn modes(modes: &[TransactionMode], for_session: bool) -> Result<Option<String>> {
    let (level, read_only) = plan(modes)?;
    let s = crate::temp::current().context(NO_SESSION)?;
    if for_session {
        if let Some(l) = level {
            crate::set::config("default_transaction_isolation", Some(l.name().into()), false)?;
        }
        if let Some(r) = read_only {
            crate::set::config("default_transaction_read_only", Some(on_off(r).into()), false)?;
        }
        return Ok(None);
    }
    match at_begun(&s, |t| {
        if t.ran {
            return Err(crate::codes::coded("25001", "SET TRANSACTION must be called before any query"));
        }
        if let Some(l) = level {
            t.level = l;
        }
        if let Some(r) = read_only {
            t.read_only = r;
        }
        Ok(None)
    }) {
        Some(out) => out,
        None => Ok(Some("SET TRANSACTION can only be used in transaction blocks".into())),
    }
}

/// What request `n` owes at the end of what it is in, for `f` to add to: its session's open transaction's, or its own implicit
/// block's. None: it is in neither. (A write run as a transaction of its own, `as_one`, is one statement of the block it stands
/// in, and a transaction the block's statements began ends with it, so what is SET in either is the block's.)
fn owing<R>(n: &crate::temp::Named, f: impl FnOnce(&mut Owed) -> R) -> Option<R> {
    let mut book = n.at.book.lock().unwrap();
    match book.txns.get_mut(&n.name).filter(|t| t.state == State::Open && !((t.alone || t.implicit.is_some()) && n.block.is_some())) {
        Some(t) => Some(f(&mut t.owed)),
        None => n.block.as_ref().map(|b| b.owe(f)),
    }
}

/// What `f` finds in the current session's settings as a ROLLBACK and as a COMMIT of its open transaction would leave them
/// (`Sets`). None: neither would change any.
pub fn leaves<T>(f: impl Fn(&Settings) -> T) -> Option<(T, T)> {
    owing(&crate::temp::here()?, |o| o.sets.as_ref().map(|s| (f(&s.began), f(&s.kept)))).flatten()
}

/// The savepoints of the current session's open transaction, oldest first: each one's name, and what `f` finds in the settings a
/// ROLLBACK TO it goes back to and in those a COMMIT after that leaves. None for one no SET of the transaction came before: it
/// goes back to what a ROLLBACK does (`leaves`).
pub fn points<T>(f: impl Fn(&Settings) -> T) -> Vec<(String, Option<(T, T)>)> {
    with_txn(|t| t.marks.iter().map(|m| (m.name.clone(), m.sets.as_ref().map(|s| (f(&s.now), f(&s.kept))))).collect()).unwrap_or_default()
}

/// Keeps a change `f` of the settings of request `n`'s session with its open transaction, or the request's implicit block
/// (`Sets`), if it is in one (false: in neither): `local`, one its end undoes whatever it is (SET LOCAL's); else one its COMMIT
/// keeps.
pub fn sets(n: &crate::temp::Named, local: bool, f: &dyn Fn(&mut Settings)) -> bool {
    let Some(first) = owing(n, |o| o.sets.is_none()) else { return false };
    let now = first.then(|| n.at.peek(&n.name, |x| Some(x.settings.clone())).unwrap_or_default()); // (read before the book is locked again: `After`)
    owing(n, |o| {
        let sets = o.sets.get_or_insert_with(|| {
            let now = now.unwrap_or_default();
            Sets { began: now.clone(), kept: now.clone(), now }
        });
        if !local {
            f(&mut sets.kept);
        }
        f(&mut sets.now);
    })
    .is_some()
}

/// The end of the open transaction, or of the implicit block, does what a temporary table it made or wrote says ON COMMIT
/// (`temp::ends`). False: the session is in neither.
pub fn tidies() -> bool { crate::temp::here().is_some_and(|n| owing(&n, |o| o.tidies = true).is_some()) }

/// Keeps `was`, what the current session held of one of its own objects before the statement that runs changed it, with its open
/// transaction, or with the statements sent with it (`sent_together`), as their other writes are: a ROLLBACK puts it back
/// (`Sessions::undo`). What a statement changes that is sent alone, or runs in a script, stands as it is done. (Called inside the
/// sessions' lock: `Session::put`.)
pub(crate) fn undoes(was: crate::temp::Own) {
    let Some(n) = crate::temp::here() else { return };
    {
        let mut book = n.at.book.lock().unwrap();
        // (one the block's statements began is over as they land, and the block with it)
        if let Some(t) = book.txns.get_mut(&n.name).filter(|t| t.state == State::Open && (t.implicit.is_none() || n.block.is_none())) {
            let since = t.marks.last().map_or(0, |m| m.own);
            return t.owed.undoes(was, since);
        }
    }
    if let Some(b) = n.block.as_ref().filter(|_| sent_together()) {
        b.owe(|o| o.undoes(was, 0));
    }
}

/// The end of request `n`'s open transaction, or of its implicit block, lets go of the advisory locks taken at its level
/// (`advisory::Held::over`). False: it is in neither.
pub fn advisory(n: &crate::temp::Named) -> bool { owing(n, |o| o.advisory = true).is_some() }

/// Is request `n` in no transaction, and in no block of several statements? Its SET LOCAL is then over with itself, which
/// Postgres warns of (25P01).
pub fn lone(n: &crate::temp::Named) -> bool { !n.block.as_ref().is_some_and(|b| b.several.load(Ordering::Relaxed)) && !held(&n.at, &n.name) }

/// The implicit block the current request's statements are in, if they are in one.
fn block() -> Option<Arc<Block>> { crate::temp::here()?.block }

/// Ends what the current request's implicit block holds so far, `done` or undone, and the block goes on: a COMMIT or a ROLLBACK
/// where no transaction is open, which warns of it, or settings changed that no error undoes (`set::at_start`).
pub fn settled(done: bool) {
    if let Some(crate::temp::Named { name, at, block: Some(b) }) = crate::temp::here() {
        b.end(&at, &name, done);
    }
}

/// Session `s`'s settings changed (`Sessions::set`): counted where its door, if it has one, looks (`Opened::changes`).
pub fn changed(at: &crate::temp::Sessions, s: &str) {
    if let Some(changes) = at.book.lock().unwrap().watched.get(s) {
        changes.fetch_add(1, Ordering::Release);
    }
}

/// The current request's implicit block owes nothing more: what it kept went with all its session held (DISCARD ALL).
pub fn owes_nothing() {
    if let Some(b) = block() {
        drop(b.take());
    }
}

/// Is the statement one of several sent to the Postgres door as one, whose writes land together: a transaction of theirs is open,
/// or its write begins one (`together`)? Not in a transaction of its client's, nor in one that runs by itself (`apart`). Asked of
/// every write: two loads for one sent alone.
pub fn sent_together() -> bool {
    let asks = |b: &Block| (b.open.load(Ordering::SeqCst), b.begins.load(Ordering::SeqCst));
    let block = crate::temp::SESSION.try_with(|s| s.as_ref()?.block.as_deref().map(asks)).ok().flatten();
    block.is_some_and(|(its, begins)| (its || begins && !open()) && !once())
}

/// Puts the write that comes next in the transaction of the statements sent with it (`sent_together`), begun here if it is the
/// first, at the session's level and access mode, as Postgres begins an implicit one. Its rows are kept there as any
/// transaction's are, and land with the rest (`land`); but once they hold a quarter of the node's memory for queries, as many
/// rows as a COPY may (`copy_room`), what is held lands first, and this one begins another: a pipeline of a million INSERTs
/// ran without holding them all, and still does.
pub async fn together(app: &crate::app::App) -> Result<()> {
    let n = crate::temp::here().context(NO_SESSION)?;
    let b = n.block.as_ref().context(NO_SESSION)?;
    if b.open.load(Ordering::SeqCst) {
        if let Some(idle) = ended(&n.name) {
            return Err(idle.ended()); // (its node's stop ended it since: never written by itself after)
        }
        if !with_txn(|t| t.implicit.as_ref().is_some_and(|i| i.held > crate::store::memory_limit() / 4)).unwrap_or(false) {
            return Ok(());
        }
        land(app).await?;
        b.stays.store(b.nth.load(Ordering::Relaxed).saturating_sub(1), Ordering::Relaxed);
        crate::landing::goes_on().await; // (that was the ones before it: a stop that waited for it stops this one here)
        if !b.begins.load(Ordering::SeqCst) {
            return Ok(()); // (the last of them: by itself)
        }
    }
    if !start(app, &n.name, default_level().unwrap_or(Level::Committed), default_read_only(), None, false, Some(b)) {
        return Err(crate::codes::coded("57014", "canceling statement due to user request")); // (the statements ended while this one ran: nobody waits for it)
    }
    Ok(())
}

/// Lands what the statements sent as one have written so far, in one commit, as their COMMIT: at their end, at a COMMIT among
/// them, and before one of them that commits by itself (`apart`). Whether there was anything. An error is the commit's, and
/// nothing of it is written: refused, or ended while it sat idle.
pub async fn land(app: &crate::app::App) -> Result<bool> {
    let wrote = landed(app).await?;
    // (what they changed of their session's own stays from here: `undoes`)
    let own = block().is_some_and(|b| b.owes.load(Ordering::Acquire) && b.owe(|o| !std::mem::take(&mut o.own).is_empty()));
    Ok(wrote || own)
}

/// `land`, for what they wrote in the lake.
async fn landed(app: &crate::app::App) -> Result<bool> {
    let taken = crate::temp::here().and_then(|n| n.block.as_ref()?.taken(&n.at, &n.name));
    let Some(mut t) = taken else { return Ok(false) };
    if t.state != State::Open {
        return Err(t.idle.commit());
    }
    if let Some(why) = t.failed.take() {
        release_txn(&t);
        return Err(aborted(&why));
    }
    let wrote = !only_read(&t);
    send(app, t).await?;
    if wrote {
        crate::statement::durably(app, None).await?; // (as each would have asked it, sent alone)
    }
    crate::cursors::sweep(true); // (as after a COMMIT)
    Ok(wrote)
}

/// The statement about to run can't be held in the transaction of those sent with it: what they wrote so far lands, and it runs
/// as it does sent alone, each of its commits its own; what is sent after it begins another. So nothing that runs alone is refused
/// for what it was sent with, and an error after it says what stays written (`Opened::written`). Nothing where it is in none.
/// (Boxed where it is made: the statements that ask it hold none of a commit's.)
pub fn apart(app: &crate::app::App) -> futures::future::BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        if !sent_together() {
            return Ok(());
        }
        let landed = land(app).await?;
        if let Some(b) = block() {
            b.begins.store(false, Ordering::SeqCst); // (till the next one: `Opened::begins`)
            b.apart.store(true, Ordering::Relaxed);
            if landed || b.stays.load(Ordering::Relaxed) > 0 {
                b.stays.store(b.nth.load(Ordering::Relaxed).saturating_sub(1), Ordering::Relaxed);
            }
        }
        crate::landing::goes_on().await; // (as in `together`)
        Ok(())
    })
}

/// Runs `work`, several statements or a routine's body, as one implicit block of its session (`Block`): its own, ended as
/// `work` ends, or part of the one the request is in already (its Postgres connection's, a script's around it), whose end is
/// that one's. Outside a session `work` just runs, since nothing it sets is kept.
pub fn in_block<'a, T: 'a>(app: &'a crate::app::App, work: impl Future<Output = Result<T>> + 'a) -> impl Future<Output = Result<T>> + 'a {
    let work = Box::pin(work); // (one future held once, not at each layer that takes it)
    async move {
        let Some(n) = crate::temp::here() else { return work.await };
        if let Some(b) = &n.block {
            let was = b.several.swap(true, Ordering::Relaxed);
            let out = work.await;
            b.several.store(was, Ordering::Relaxed);
            return out;
        }
        let mine = Opened::new(&n.at, &n.name);
        mine.several(true);
        let out = match crate::temp::SESSION.scope(Some(mine.named()), work).await {
            // (as its own SET LOCAL ack = 'durable' asks, which goes with it: `commit`)
            Ok(out) if mine.block.owes.load(Ordering::Acquire) => crate::statement::durably(app, None).await.map(|()| out),
            out => out,
        };
        mine.end(out.is_ok());
        out
    }
}

fn on_off(b: bool) -> &'static str {
    if b {
        "on"
    } else {
        "off"
    }
}

/// The session's default isolation level (`default_transaction_isolation`; READ COMMITTED, as Postgres).
fn default_level() -> Result<Level> {
    let v = crate::set::shown("default_transaction_isolation").unwrap_or_default().to_lowercase();
    match v.as_str() {
        "repeatable read" | "repeatable_read" => Ok(Level::Repeatable),
        "serializable" => Err(crate::codes::coded("0A000", SERIALIZABLE)),
        _ => Ok(Level::Committed),
    }
}

/// Does the session being served read only now: its transaction was begun READ ONLY, or none is open and
/// `default_transaction_read_only` is on? What moves anything without a write's words (`nextval`, `setval` in a SELECT:
/// `seq::may_move`) asks it, as `gate` asks a statement's words (11-10 audit M3).
pub fn reads_only(lake: &Lake) -> bool {
    let open = crate::temp::current().and_then(|s| {
        let at = crate::temp::sessions(lake)?;
        let book = at.book.lock().unwrap();
        book.txns.get(&s).filter(|t| t.state == State::Open).map(|t| t.read_only)
    });
    open.unwrap_or_else(default_read_only)
}

/// The session's default access mode (`default_transaction_read_only`).
fn default_read_only() -> bool {
    crate::set::shown("default_transaction_read_only").is_some_and(|v| crate::settings::on(&v) == Some(true)) // (checked as it was set)
}

// ---------------------------------------------------------------- every statement's gate

/// A statement in progress in a session's transaction (`next`): while it lives, the transaction isn't idle, and when it
/// ends the idle time starts again. It names the transaction it began in, so a statement that outlived its transaction
/// doesn't count against the next one. One dropped before its statement ended (`done`) fails the transaction, as an error does
/// and as Postgres's cancel: its client went away (a timeout, Ctrl-C), or the node stopped it. It may have kept its rows, and
/// its client, which heard no answer, sends it again: an UPDATE counted twice.
pub struct Busy {
    of: Option<(Arc<crate::temp::Sessions>, String, String)>,
    begun: bool, // (its client began that transaction: `id`)
    left: bool,  // (dropped now, it fails it)
}

/// Why a transaction failed that a statement was left in (`Busy`), until who stopped it says more (`failed`).
const LEFT: &str = "a statement in it was stopped before its end: its client went away or cancelled it, or its node was stopping";

impl Busy {
    /// The transaction this statement began in, if its client had one open (`began`). None in one the statements sent with it
    /// began (`together`): that may land before this one runs (`apart`), which then runs by itself.
    pub fn id(&self) -> Option<String> { self.of.as_ref().filter(|_| self.begun).map(|(_, _, id)| id.clone()) }

    /// Its statement ended, whatever it answered.
    pub fn done(mut self) { self.left = false }
}

impl Drop for Busy {
    fn drop(&mut self) {
        let Some((at, s, id)) = self.of.take() else { return };
        let idle = Idle::of(&at, &s); // (as the statement left it: a SET of the session's idle limit holds from now)
        let mut book = at.book.lock().unwrap();
        let Some(t) = book.txns.get_mut(&s).filter(|t| t.id == id) else { return };
        t.busy -= 1; // (given back whatever ended the transaction meanwhile: `next` took it)
        if self.left {
            t.failed.get_or_insert_with(|| LEFT.to_string());
        }
        idle_from_now(&mut book, &s, idle);
    }
}

/// A session answering its client (`talking`): a door's message in progress, its answer's rows being written included
/// (the Postgres door's `go_on`, `on_execute`, a COPY FROM STDIN until it ends; an HTTP reply until its last byte is
/// written, `server::sql`; a Flight answer until its stream ends, `flight::answered`). Its transaction isn't idle while one
/// lasts, as Postgres counts only the time a session waits for its client; when the last one ends, the idle time starts
/// again (a portal suspended between Executes is idle, as Postgres has it). Parse, Bind, Describe and Sync take no mark:
/// they answer at once.
#[cfg(feature = "doors")] // (the doors mark their sessions: pg.rs, server.rs, flight.rs)
pub struct Talking(Option<crate::temp::Named>);

/// A `Talking` mark on session `named` (None: no session, no mark).
#[cfg(feature = "doors")]
pub fn talking(named: Option<crate::temp::Named>) -> Talking {
    if let Some(n) = &named {
        *n.at.book.lock().unwrap().talking.entry(n.name.clone()).or_default() += 1;
    }
    Talking(named)
}

#[cfg(feature = "doors")]
impl Drop for Talking {
    fn drop(&mut self) {
        let Some(n) = self.0.take() else { return };
        // (its session's idle time starts as its answer ends, said before the mark goes, or the reaper could see neither)
        if crate::temp::idles(&n.name) {
            n.at.touch(&n.name);
        }
        let open = {
            let mut book = n.at.book.lock().unwrap();
            let left = book.talking.get_mut(&n.name).map(|c| {
                *c -= 1;
                *c
            });
            if left == Some(0) {
                book.talking.remove(&n.name);
            }
            // (its idle time starts now under this same lock: a sweep between the two locks sees it at work, not quiet, ADR-079)
            book.txns.get_mut(&n.name).filter(|t| t.state == State::Open).map(|t| t.used = Instant::now()).is_some()
        };
        // (its limit, as the message left it, only for a session in a transaction: most messages are in none, and the
        // limit reads the node's setting and the session's. Read with the book unlocked, as `Idle::of` asks; a transaction
        // that ended meanwhile is let be, `idle_from_now`)
        if open {
            let idle = Idle::of(&n.at, &n.name);
            idle_from_now(&mut n.at.book.lock().unwrap(), &n.name, idle);
        }
    }
}

/// Starts session `s`'s transaction's idle time from now, under `idle` as its limit (a statement or a message ended: `Busy`,
/// `Talking`). Nothing unless that transaction is open; the upkeep loop looks again now when the limit got shorter.
fn idle_from_now(book: &mut Book, s: &str, idle: Idle) {
    let Some(t) = book.txns.get_mut(s).filter(|t| t.state == State::Open) else { return };
    let idle = if t.implicit.is_some() { Idle::node() } else { idle };
    t.used = Instant::now();
    let shorter = idle.after < t.idle.after;
    t.idle = idle;
    if shorter {
        book.wake.notify_one();
    }
}

/// What the Postgres protocol says of a session's transaction in each ReadyForQuery: None out of one, and in one its client
/// didn't begin (`together`), else whether it takes nothing more but its end (a statement failed in it, or it ended while idle).
#[cfg(feature = "doors")]
pub fn failing(at: &crate::temp::Sessions, s: &str) -> Option<bool> {
    at.book.lock().unwrap().txns.get(s).filter(|t| t.implicit.is_none()).map(|t| t.failed.is_some() || t.state != State::Open)
}

/// What session `s` is doing, as `pg_stat_activity` says it, and since when, where it waits in its transaction.
pub fn state_of(at: &crate::temp::Sessions, s: &str) -> (&'static str, Option<Instant>) {
    let book = at.book.lock().unwrap();
    match book.txns.get(s) {
        _ if book.talking.contains_key(s) => ("active", None),
        Some(t) if t.implicit.is_some() => ("active", None), // (a pipeline's, till its Sync: `together`)
        None => ("idle", None),
        Some(t) if t.failed.is_some() || t.state != State::Open => ("idle in transaction (aborted)", Some(t.used)),
        Some(t) => ("idle in transaction", Some(t.used)),
    }
}

/// How many savepoints session `s`'s transaction has: none out of one.
#[cfg(feature = "doors")]
pub fn marks(at: &crate::temp::Sessions, s: &str) -> usize { at.book.lock().unwrap().txns.get(s).map_or(0, |t| t.marks.len()) }

/// The error session `s`'s suspended portal gets where its transaction takes nothing more but its end (`failing`): it failed
/// (25P02, once its client was `told` an error), or it ended while idle (25P03, `Idle::ended`). The Postgres door asks
/// before a portal goes on, since that Execute never reaches a statement's gate. None when the session's transaction is
/// open, or it has none.
#[cfg(feature = "doors")]
pub fn stops_a_portal(at: &crate::temp::Sessions, s: &str, told: bool) -> Option<anyhow::Error> {
    let book = at.book.lock().unwrap();
    let t = book.txns.get(s)?;
    match t.state {
        State::Open => t.failed.as_deref().filter(|_| told).map(aborted),
        State::Ended(_) => Some(t.idle.ended()),
    }
}

/// How long after its last statement a transaction still counts as at work when its node is told to stop (`finishing`): an
/// application's next statement in it comes within milliseconds. One left idle longer is not waited for (`drain::drain`).
#[cfg(feature = "doors")]
const WORKING: Duration = Duration::from_secs(1);

/// The transactions a stop waits for (ADR-079): the ones at work in `at`'s book, counted. Every other open one is rolled
/// back now, its locks let go: its next statement is refused anyway (`taken_in_stop`), and its locks would hold up the
/// ones at work. `drain::drain` asks it at each look while it waits.
#[cfg(feature = "doors")]
pub fn finishing(at: &crate::temp::Sessions) -> usize {
    let (gone, count) = {
        let mut guard = at.book.lock().unwrap();
        let book = &mut *guard;
        let (txns, talking) = (&mut book.txns, &book.talking);
        let gone: Vec<Place> = txns.iter_mut().filter(|(s, t)| t.state == State::Open && !at_work(t, talking.contains_key(*s))).filter_map(|(_, t)| stop(t)).collect();
        (gone, txns.iter().filter(|(s, t)| at_work(t, talking.contains_key(*s))).count())
    };
    gone.into_iter().for_each(crate::locks::release_place); // (after the book's lock: `end`'s order)
    count
}

/// Ends open transaction `t` for its node's stop (`finishing`, `taken_in_stop`): kept as ended (`ended_now`), so its
/// session's next statement and its suspended portal hear that the stop rolled it back (57P01, `stopped`).
#[cfg(feature = "doors")]
fn stop(t: &mut Txn) -> Option<Place> {
    t.idle = t.idle.stop();
    ended_now(t)
}

/// Is any transaction in `at`'s book at work (ADR-079)? A pure look: nothing is removed (`finishing` removes the rest).
#[cfg(feature = "doors")]
pub fn any_at_work(at: &crate::temp::Sessions) -> bool {
    let book = at.book.lock().unwrap();
    book.txns.iter().any(|(s, t)| at_work(t, book.talking.contains_key(s)))
}

/// A statement of session `s` while this node drains (ADR-079): during a stop's drain, while it still waits
/// (`Drain::waits`), one of a transaction at work is taken, and the count returned is held until its answer is
/// written (the stop waits for it: `Drain::carried`). Any other statement gets None: the door refuses it, and in a stop
/// `s`'s transaction, if it has one, is rolled back first (its COMMIT can't land half of it later). A rejoin's or a
/// follow's drain takes none and leaves the transactions be: their locks are at a leader that is gone. The doors that
/// ask: pg.rs's `stopping`, server.rs's `guard`.
#[cfg(feature = "doors")]
pub fn taken_in_stop(drain: &crate::node_state::Drain, at: &crate::temp::Sessions, s: &str) -> Option<crate::node_state::Busy> {
    if !drain.stopping() {
        return None;
    }
    if drain.waits(crate::env::secs("PONDRA_DRAIN_SECS")) && works(at, s) {
        return Some(drain.carried());
    }
    let gone = at.book.lock().unwrap().txns.get_mut(s).filter(|t| t.state == State::Open).and_then(stop);
    gone.into_iter().for_each(crate::locks::release_place); // (after the book's lock: `end`'s order)
    None
}

/// Is session `s`'s transaction at work, its own message aside? A stopping node takes its statements (`taken_in_stop`).
/// The message being checked holds its session's `talking` mark, so that mark isn't read here: an idle transaction's next
/// statement would always look at work.
#[cfg(feature = "doors")]
pub fn works(at: &crate::temp::Sessions, s: &str) -> bool { at.book.lock().unwrap().txns.get(s).is_some_and(|t| at_work(t, false)) }

#[cfg(feature = "doors")]
fn at_work(t: &Txn, talking: bool) -> bool { t.state == State::Open && quiet_for(t, talking).is_none_or(|q| q < WORKING) }

/// Before each statement, at each door (ADR-067 §1, §2): the gate (`gate`). The statement runs while the guard it returns
/// lives: a transaction with a statement in progress isn't idle, even while that statement waits for a lock.
pub async fn next(app: &crate::app::App, sql: &str) -> Result<Busy> {
    let mut begun = false;
    let of = crate::temp::here().and_then(|n| {
        let leader = leader_of(app);
        let id = at_in(&n.at, &n.name, |t| {
            t.busy += 1;
            t.leader = leader;
            begun = t.implicit.is_none();
            t.id.clone()
        })?;
        Some((n.at, n.name, id))
    });
    let mut busy = Busy { of, begun, left: false };
    if let Some((at, name, _)) = &busy.of {
        all_there(at, name).await;
    }
    gate(&app.lake, sql)?;
    busy.left = true; // (from here until it is `done`)
    Ok(busy)
}

/// Runs `f` as a statement that began in transaction `id` (None: in none its client began): a statement that outlives it is
/// refused (25000), never written into the next one (ADR-067 §1, `its_own`). `routines::guarded` wraps each statement with it.
pub fn began<F: Future>(id: Option<String>, f: F) -> impl Future<Output = F::Output> + use<F> { BEGAN.scope(id, f) } // (`f` held once)

/// The transaction the current statement began in (`began`), if it began in one.
fn began_id() -> Option<String> { BEGAN.try_with(|b| b.clone()).ok().flatten() }

/// `TRUNCATE … RESTART IDENTITY` in this session's transaction (`write::truncate_each`): the counters `names` start again for its
/// own rows, by its own copies of them, and everyone else's go on until its COMMIT is in (`commit_here`), which puts them where its rows
/// left off. So a ROLLBACK, or one TO a savepoint before it, leaves them as they were, and no id its rows took comes again. Sent
/// again once its job's commit is in, it leaves them: the rows written since have ids of theirs.
pub async fn restart(lake: &Lake, names: Vec<String>) -> Result<()> {
    if again() {
        return Ok(());
    }
    for name in names {
        if let Some(s) = crate::seq::restarted(lake, &name).await? {
            with_own(|t| t.kept.restarted.insert(name, s))?;
        }
    }
    Ok(())
}

/// Before a TRUNCATE takes the rows whose ids it starts again (`restart`): the counters' names are this session's transaction's until it
/// ends, as a table's is by LOCK TABLE (`lock_tables`). So two that start one again run one after the other, as Postgres's do, and
/// the second takes the first's rows too: side by side, each would number its own from the start.
pub async fn restarts(app: &crate::app::App, names: &[String]) -> Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let own = with_own(|t| {
        t.locked = true; // (set first: a wait that fails still lets go of what it took)
        t.id.clone()
    })?;
    let Some(id) = own else { return Ok(()) };
    let at = crate::locks::take_on(app, &id, names, lock_wait(), None).await?;
    with_own(|t| {
        if t.level == Level::Committed {
            t.snapshot = t.snapshot.max(at); // (the statement reads what its lock was granted at, as `read_keys`)
        }
    })?;
    Ok(())
}

/// `f` on the counter `name` of `lake` as this session's transaction counts it, where it started it again (`restart`).
pub fn own_counter<R>(lake: &Lake, name: &str, f: impl FnOnce(&mut crate::seq::Sequence) -> R) -> Result<Option<R>> {
    let own = with_own(|t| match t.lake.upgrade().is_some_and(|l| std::ptr::eq(&*l, lake)) {
        true => t.kept.restarted.get_mut(name).map(f),
        false => None,
    })?;
    Ok(own.flatten())
}

/// Refused (0A000) where this session's transaction started table `name`'s ids again (`restart`), for a COPY whose rows go in at
/// once (`copy_kept`): numbered as the transaction counts, they would have ids that a ROLLBACK gives back to the old rows.
pub async fn counts_for_all(lake: &Lake, name: &str) -> Result<()> {
    let own = with_txn(|t| t.kept.restarted.keys().cloned().collect::<Vec<_>>()).unwrap_or_default();
    if own.is_empty() {
        return Ok(());
    }
    let numbered = crate::write::entry_as_read(lake, None, name).await?.is_some_and(|m| m.list().columns.iter().any(|c| c.identity.as_ref().is_some_and(|i| own.contains(&i.sequence))));
    ensure!(!numbered, crate::codes::coded("0A000", format!("COPY {name}: it runs at once here, and this transaction started its ids again (TRUNCATE … RESTART IDENTITY): COMMIT first, or INSERT the rows")));
    Ok(())
}

/// The error for a statement that outlived its transaction (25000).
fn ended_since() -> anyhow::Error { crate::codes::coded("25000", "the transaction this statement began in has ended") }

/// The error for a statement that began outside a transaction, where its session's client has begun one since (25000).
fn begun_since() -> anyhow::Error { crate::codes::coded("25000", "a transaction began in this session while this statement, begun outside one, ran: run it again") }

/// Refused where the open transaction `t` isn't the current statement's: the one it began in (`began`), or one the statements
/// sent with it have begun since (`together`). A statement that outlives its message (another request's in the same session, or
/// one that was stopped and is in its last step still) would leave its rows in a transaction that never ran it, whose COMMIT
/// writes them and whose ROLLBACK undoes them. One that was stopped leaves nothing in its own either: its client was told so.
fn its_own(t: &Txn) -> Result<()> {
    let other = BEGAN.try_with(|b| match b {
        Some(id) if *id != t.id => Some(ended_since()),
        None if t.implicit.is_none() => Some(begun_since()),
        _ => None,
    });
    match other.ok().flatten() {
        Some(e) => Err(e),
        None => crate::landing::stands(),
    }
}

/// `its_own` for transaction `t` where a statement that read it as `id` comes to keep something in it.
fn still(t: &Txn, id: &str) -> Result<()> {
    if t.id != id {
        return Err(ended_since());
    }
    crate::landing::stands()
}

/// `f` on the open transaction, where the current statement comes to write in it (`its_own`). None: none is open, nor was as the
/// statement began (nor in what it runs outside its session).
fn with_own<R>(f: impl FnOnce(&mut Txn) -> R) -> Result<Option<R>> {
    match with_txn(|t| its_own(t).map(|()| f(t))) {
        Some(out) => out.map(Some),
        None if began_id().is_some() && crate::temp::current().is_some() => Err(ended_since()),
        None => Ok(None),
    }
}

/// A statement in a failed transaction is refused (25P02), a write in a READ ONLY one, or outside any with
/// `default_transaction_read_only` on, is refused (25006), and a READ COMMITTED transaction reads the newest commit this
/// node sees. REPEATABLE READ's snapshot is taken at its first statement that isn't a setting, as Postgres takes it (not
/// at BEGIN). Words are read only where they decide something.
pub fn gate(lake: &Lake, sql: &str) -> Result<()> {
    let Some(s) = crate::temp::current() else { return Ok(()) };
    let Some(at) = crate::temp::sessions(lake) else { return unopened(sql) };
    let read_only = at.book.lock().unwrap().txns.get(&s).is_some_and(|t| t.read_only);
    let word = read_only.then(|| written_word(sql)).flatten(); // (outside the book's lock, as it asks the sessions)
    let mut book = at.book.lock().unwrap();
    let Some(t) = book.txns.get_mut(&s) else {
        drop(book);
        return unopened(sql);
    };
    if t.state != State::Open {
        return Err(t.idle.ended());
    }
    t.used = Instant::now();
    refused(t, || word)?;
    let setting = is_setting(sql);
    if t.level == Level::Committed || (!t.ran && !setting) {
        t.snapshot = lake.visible();
    }
    if !setting {
        t.ran = true;
    }
    Ok(())
}

/// A statement in a session with no transaction open: a write is refused under `default_transaction_read_only`.
fn unopened(sql: &str) -> Result<()> {
    match default_read_only().then(|| written_word(sql)).flatten() {
        Some(w) => Err(read_only(&w)),
        None => Ok(()),
    }
}

/// The word of the write that `sql` makes (`write_word`): none for rows of one of the session's own tables, which READ ONLY takes, as
/// in Postgres (it makes and drops none of them there).
fn written_word(sql: &str) -> Option<String> {
    let rows = |s: Stmt| matches!(s, Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_)) && crate::temp::own(&s);
    write_word(sql).filter(|_| !crate::write::parse(sql).is_some_and(rows))
}

/// The words Postgres names a statement by in its errors and notices (25006, the DDL notice), for a parsed statement.
fn word_of(stmt: &Stmt) -> &'static str {
    use crate::ddl::Ddl;
    match stmt {
        Stmt::Create(_) | Stmt::Define(..) => "CREATE TABLE",
        Stmt::TempView(..) | Stmt::TempSecret(..) | Stmt::TempRoutine(..) => "CREATE",
        Stmt::Insert(..) | Stmt::InsertInto(..) => "INSERT",
        Stmt::Update(..) => "UPDATE",
        Stmt::Delete(..) => "DELETE",
        Stmt::Truncate(..) => "TRUNCATE TABLE",
        Stmt::Merge(_) => "MERGE",
        Stmt::AddColumn(..) | Stmt::SetOptions(..) | Stmt::AddKey(..) | Stmt::AddFilled(..) | Stmt::Retype(..) => "ALTER TABLE",
        Stmt::CopyTo(..) | Stmt::CopyInto(..) | Stmt::Theirs => "COPY",
        Stmt::UndropFile(_) => "UNDROP FILE",
        Stmt::Ddl(ds) => match ds.first() {
            Some(Ddl::DropTable { .. }) => "DROP TABLE",
            Some(Ddl::DropView { .. }) => "DROP VIEW",
            Some(Ddl::AlterColumn { .. } | Ddl::RenameTable { .. } | Ddl::Swap { .. } | Ddl::Constraint { .. }) => "ALTER TABLE",
            _ => "DDL",
        },
        Stmt::Invalid(_) | Stmt::Refused(..) => "DDL",
    }
}

/// Statements that set or show something rather than run a query: they don't make a transaction one that has run.
fn is_setting(sql: &str) -> bool {
    let word = crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default().to_uppercase();
    matches!(word.as_str(), "SET" | "RESET" | "SHOW" | "DISCARD" | "DEALLOCATE" | "PREPARE" | "CLOSE" | "UNLISTEN" | "LOCK")
}

// ---------------------------------------------------------------- the idle end, and locks let go

/// The part of the session's transaction `owner` that takes a lock now (`Txn::part`): 0 for any other owner.
pub fn part_of(owner: &str) -> u32 { with_txn(|t| if t.id == owner { t.part } else { 0 }).unwrap_or(0) }

fn place(t: &Txn) -> Place { (t.lake.clone(), t.leader.clone(), t.id.clone()) }

/// Ends open transaction `t` where it stands (its idle time ran out, `upkeep`, or its node stops, `stop`): its writes are
/// dropped and it is kept as ended (`ENDED_FOR`), so its session is told why (`Idle::ended`), not given a new one. The
/// place of its row locks, if it held any: let go of once the book's lock is.
fn ended_now(t: &mut Txn) -> Option<Place> {
    let held = std::mem::take(&mut t.locked).then(|| place(t));
    (t.state, t.tables, t.by_key, t.uniques, t.reads, t.marks, t.kept, t.staged) = (State::Ended(Instant::now()), BTreeMap::new(), BTreeMap::new(), BTreeMap::new(), BTreeMap::new(), vec![], Kept::default(), vec![]);
    held
}

/// A transaction's row locks go (on commit, rollback, or the end of its session).
fn release_txn(t: &Txn) {
    if t.locked {
        crate::locks::release_place(place(t));
    }
}

/// The transaction in progress holds row locks now (`locks::passes`): its COMMIT or its end lets them go.
pub fn mark_locked() {
    with_txn(|t| t.locked = true);
}

/// The constraints a `SET CONSTRAINTS` names (`set::constraints`), as Postgres asks for them: each is there (42704), in its schema
/// or in one of the session's path (every table of that name it finds), and DEFERRED of one that isn't DEFERRABLE is 42809; IMMEDIATE
/// of one that isn't is nothing. A DEFERRABLE key is kept as waiting for COMMIT or not (`Waits`), so that COMMIT looks at the rows the
/// transaction keeps (invariant 564); IMMEDIATE first looks at what waits now (`links::now`), as a statement would have. Outside a
/// transaction the names are looked for, and nothing else is done. Read from Postgres's catalog, which has this transaction's own tables too.
pub async fn constraints_set(app: &crate::app::App, names: &[ObjectName], deferred: bool, scope: &crate::rights::Scope) -> Result<()> {
    use crate::text::plain_lit;
    let lone = crate::temp::here().is_none_or(|n| lone(&n)); // (no transaction to keep what waits in)
    let mut keys: Vec<(String, crate::table_record::Defer)> = vec![]; // (each DEFERRABLE key named: its mark, and how its entry says it waits)
    for name in names {
        let full = crate::text::object(name);
        let (within, short) = match full.rsplit_once('.') {
            Some((schema, short)) => (format!("c.connamespace = {}::regnamespace", plain_lit(&crate::objects::ident(schema))), short),
            None => ("n.nspname = ANY (current_schemas(true))".to_string(), full.as_str()), // (a table behind a temporary one of its name too)
        };
        let rows = app.query(&format!("SELECT c.condeferrable, n.nspname, r.relname FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid JOIN pg_namespace n ON n.oid = r.relnamespace WHERE c.conname = {} AND {within}", plain_lit(short)), None, scope).await?;
        let mut found = vec![];
        for b in &rows {
            let (schemas, rels) = (pondra_base::columnar::text_arg(b.column(1))?, pondra_base::columnar::text_arg(b.column(2))?);
            found.extend(b.column(0).as_boolean().iter().zip(schemas).zip(rels).filter_map(|((d, s), r)| Some((d?, s?, r?))));
        }
        if found.is_empty() {
            return Err(crate::codes::coded("42704", format!("constraint \"{short}\" does not exist")));
        }
        for (deferrable, schema, rel) in found {
            if !deferrable {
                if deferred {
                    return Err(crate::codes::coded("42809", format!("constraint \"{short}\" is not deferrable")));
                }
                continue;
            }
            let child = crate::text::join(&schema, &rel);
            let Some(m) = crate::links::entry(&app.lake, &child).await? else { continue };
            if let Some(k) = m.constraints.iter().find(|k| k.name == short) {
                keys.push((crate::links::mark(&child, &k.id), k.held.defer));
            }
        }
    }
    if !lone {
        if sent_together() {
            together(app).await?;
        }
        if !deferred {
            let marks: BTreeSet<String> = keys.iter().map(|(m, _)| m.clone()).collect();
            let chosen = |mark: &str, defer: crate::table_record::Defer| (names.is_empty() || marks.contains(mark)) && waits(mark, defer);
            let ran = !with_txn(|t| t.waits.unasked).unwrap_or(false); // (where keys were switched off, no action may have run)
            crate::links::now(&app.lake, &chosen, ran).await?;
        }
        with_own(|t| match names.is_empty() {
            true => (t.waits.all, t.waits.named) = (Some(deferred), Default::default()),
            false => keys.iter().for_each(|(m, _)| {
                t.waits.named.insert(m.clone(), deferred);
            }),
        })?;
    }
    Ok(())
}

/// Each table the open transaction keeps rows of, with the rows it took away and the rows it put (`links::now`). None out of a transaction.
pub(crate) fn kept_rows() -> Vec<(String, Vec<RecordBatch>, Vec<RecordBatch>)> {
    with_txn(|t| t.tables.iter().map(|(n, c)| (n.clone(), c.old.clone(), c.new.clone())).collect()).unwrap_or_default()
}

/// `LOCK TABLE` in a mode that keeps itself out (`set::lock`): each table's name is locked for this session's transaction, as a
/// row's is (`locks::resources`: a row's lock names its key too), until it ends. So another session's LOCK of the table in such
/// a mode waits, as `lock_timeout` or NOWAIT says; its reads and writes ask no such lock, which the notice says. A Query of
/// several statements holds it in the transaction of theirs. Refused (25P01) where there is none to hold it: a script's statements
/// and a DO's or a procedure's each commit by themselves, and would run on as if the table were locked.
pub async fn lock_tables(app: &crate::app::App, tables: &[String], nowait: bool) -> Result<()> {
    if sent_together() {
        together(app).await?;
    }
    // (marked first: a wait that fails still lets go of the locks it took, at the transaction's end)
    let own = with_own(|t| {
        t.locked = true;
        t.id.clone()
    })?;
    let Some(id) = own else { return Err(crate::rules::txn::outside("LOCK TABLE")) };
    let wait = if nowait { Some(Duration::ZERO) } else { lock_wait() };
    crate::locks::take_on(app, &id, tables, wait, None).await?;
    crate::routines::heard(crate::answer::Notice::notice(crate::rules::txn::locked(tables)));
    Ok(())
}

/// Every transaction's row locks in `at`'s book, marked as let go: the node is stopping, and they go to their leaders
/// (`locks::release_all`).
pub fn unlock_all(at: &crate::temp::Sessions) -> Vec<Place> {
    at.book.lock().unwrap().txns.values_mut().filter(|t| t.locked).map(|t| { t.locked = false; place(t) }).collect()
}

/// How long transaction `t` has been quiet: None while a statement of its own runs (`busy`, a wait for a lock included) or
/// its session answers its client (`talking`). `upkeep` ends one quiet for its idle limit; a stop waits for one quiet under
/// `WORKING` (`finishing`).
fn quiet_for(t: &Txn, talking: bool) -> Option<Duration> { (t.busy == 0 && !talking).then(|| t.used.elapsed()) }

/// Every third of a lock's lease, and a quarter of the shortest idle limit (at most every 30 s, `Book::tick`; at once when
/// one gets shorter): transactions idle for their limit (`Idle`) end, ended ones older than `ENDED_FOR` are forgotten, and
/// the locks of the rest are renewed, so a
/// session idle in its transaction keeps them while it lives (ADR-067 §4: a lease is for a node that died, not for an idle
/// session). Once the book is empty, this stops, under the book's lock (`start` starts it again under the same lock). It
/// holds the node's sessions by a weak handle, and no strong one across a tick's sleep: once they are gone (the lake
/// stopped), this stops too.
async fn upkeep(sessions: std::sync::Weak<crate::temp::Sessions>) {
    loop {
        let (tick, wake) = {
            let Some(at) = sessions.upgrade() else { return };
            let book = at.book.lock().unwrap();
            (book.tick(), book.wake.clone())
        };
        let _ = tokio::time::timeout(tick, wake.notified()).await; // (the tick, or sooner where a limit got shorter)
        let Some(at) = sessions.upgrade() else { return };
        let mut undone = vec![];
        let (gone, holding, done) = {
            let mut book = at.book.lock().unwrap();
            // (a statement in progress, a wait for a lock included, or its session answering its client (`Talking`), makes a transaction busy, not idle)
            let book = &mut *book;
            let (txns, talking) = (&mut book.txns, &book.talking);
            let mut gone = vec![];
            for (s, t) in txns.iter_mut().filter(|(s, t)| t.state == State::Open && quiet_for(t, talking.contains_key(*s)).is_some_and(|q| q >= t.idle.after)) {
                undone.push((s.clone(), std::mem::take(&mut t.owed)));
                gone.extend(ended_now(t));
            }
            // (one its client didn't begin stays till its statements' end, which must hear that their rows went: `land`)
            book.txns.retain(|_, t| t.implicit.is_some() || !matches!(t.state, State::Ended(at) if at.elapsed() >= ENDED_FOR));
            let holding: Vec<Place> = book.txns.values().filter(|t| t.locked && t.state == State::Open).map(place).collect();
            let done = book.txns.is_empty();
            if done {
                book.upkeep = false;
            }
            (gone, holding, done)
        };
        undone.into_iter().for_each(|(s, owed)| drop(After { at: &at, s: &s, owed, committed: false }));
        drop(at);
        gone.into_iter().for_each(crate::locks::release_place);
        crate::locks::renew_places(holding);
        if done {
            return;
        }
    }
}

// ---------------------------------------------------------------- DDL and temporary tables: at once

/// Runs `f` with its statements at once though a transaction is open: a CREATE TABLE … AS's two steps (they are DDL's, not
/// kept writes: `write`'s CTAS). ADR-067 §8. A plain fn, so `f` is held once (rust-futures rule 4).
pub fn at_once<F: Future>(f: F) -> impl Future<Output = F::Output> + use<F> { AT_ONCE.scope(true, f) }

/// Is the statement coming in one that runs at once (`at_once`)?
fn once() -> bool { AT_ONCE.try_with(|_| ()).is_ok() }

/// Runs `work`, the DELETEs of one TRUNCATE, in a client's transaction or one of its own, with none of them checked by itself
/// (`EMPTIED`) and no action run for them (`empties`).
pub async fn emptied<F: Future>(work: F) -> F::Output { EMPTIED.scope((), work).await }

/// Is this a TRUNCATE's DELETE (`emptied`)? Its rows go with no action of a FOREIGN KEY that names them (`links::acting`, `links::acts`).
pub(crate) fn empties() -> bool { EMPTIED.try_with(|_| ()).is_ok() }

/// Runs `work` as a transaction of its own that its COMMIT checks (`links::takes`): a statement that takes a key from a table an
/// enforced FOREIGN KEY names. Its rows are locked as any statement's, and more than the locks take are its leader's (`Wide`).
pub async fn narrow<F: Future>(work: F) -> F::Output { NARROW.scope((), work).await }

/// Does it read the lake without what the transaction made of its own (`AT_ONCE`)?
fn unowned() -> bool { AT_ONCE.try_with(|v| *v).unwrap_or(false) }

/// Statements that change what a lake holds (its catalog, not its rows): DDL. A temporary table is the session's
/// (`temp.rs`), so its CREATE is not one of these.
fn is_ddl(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Create(c) => !c.temporary,
        Stmt::Ddl(_) | Stmt::Define(..) | Stmt::AddColumn(..) | Stmt::SetOptions(..) | Stmt::AddKey(..) | Stmt::AddFilled(..) | Stmt::Retype(..) => true,
        _ => false,
    }
}

/// What a statement that runs at once in this session's open transaction gets before it runs (ADR-067 §8): None when no
/// transaction is open, or the statement runs at once already (`at_once`). Otherwise the refusals (`writable`, and 0A000
/// under REPEATABLE READ: its snapshot can't see what the DDL makes), and the notice to send once it has run. None too in a
/// transaction its client didn't begin (`together`): it asked for none.
fn at_once_notice(word: &str) -> Result<Option<String>> {
    if once() || with_own(|_| ())?.is_none() || !begun() {
        return Ok(None);
    }
    if whole() {
        return Err(NotKept.into());
    }
    writable(word)?;
    if with_txn(|t| t.level) == Some(Level::Repeatable) {
        return Err(crate::rules::txn::ddl_repeatable());
    }
    Ok(Some(crate::rules::txn::ran_at_once(word)))
}

/// DDL in this session's open transaction runs at once (ADR-067 §8): a commit of its own that ROLLBACK won't undo (the
/// notice says so, once it has run: `on_node_listed`). Refused by name on a table this transaction has written, and under
/// REPEATABLE READ (`at_once_notice`). With the notice for once it has run, the one for when it is refused: what the transaction
/// had kept ran before it, and stays. None: the statement isn't DDL, or no transaction is open.
pub async fn ddl_at_once(app: &crate::app::App, stmt: &Stmt) -> Result<Option<(String, Option<String>)>> {
    if !is_ddl(stmt) {
        return Ok(None);
    }
    let Some(note) = at_once_notice(word_of(stmt))? else { return Ok(None) };
    let mut names = vec![];
    for table in ddl_tables(stmt) {
        if let (None, name) = crate::ddl::resolve(&app.lake, &table).await? {
            names.push(name); // (an attached lake's table isn't this transaction's)
        }
    }
    if let Stmt::Ddl(ddl) = stmt {
        if let [crate::ddl::Ddl::Sequence(crate::seq::Change::Alter { name, .. })] = &ddl[..] {
            // (it would move everyone's, which this transaction's COMMIT then moves again)
            let own = crate::ddl::local(&app.lake, name).is_some_and(|name| with_txn(|t| t.kept.restarted.contains_key(&name)).unwrap_or(false));
            ensure!(!own, crate::codes::coded("0A000", format!("ALTER SEQUENCE {name}: this transaction started it again (TRUNCATE … RESTART IDENTITY), which its COMMIT keeps: setval('{name}', n, false) moves it here, or COMMIT first")));
        }
    }
    if let Some(name) = with_txn(|t| names.iter().find(|n| t.tables.get(*n).is_some_and(|c| pending(c) && !c.filled) || t.kept.own.iter().any(|p| p.pointer.table == **n)).cloned()).flatten() {
        return Err(match stmt {
            Stmt::AddFilled(_, f, _, _) => crate::rules::txn::fill_pending(&name, &f.column),
            _ => crate::rules::txn::ddl_pending(&name),
        });
    }
    // (a view worked out now reads what is committed, so it would leave out this transaction's own writes without a word)
    let refreshed = match stmt {
        Stmt::Ddl(ds) => ds.iter().find_map(|d| match d {
            crate::ddl::Ddl::RefreshView { name } => Some(name),
            _ => None,
        }),
        _ => None,
    };
    if let Some(name) = refreshed.filter(|_| with_txn(|t| t.tables.values().any(|c| pending(c) && !c.filled) || !t.kept.own.is_empty()) == Some(true)) {
        return Err(crate::codes::coded("0A000", format!("REFRESH MATERIALIZED VIEW {name}: a view is worked out from what is committed, and this transaction's writes aren't yet: COMMIT, then REFRESH")));
    }
    // (it may name or read a table this transaction made or dropped, which nobody else sees: those run at once first, as before)
    let making = if matches!(stmt, Stmt::Create(_)) { names } else { vec![] }; // (a CREATE's table is made as the renames run: `made_at_once`)
    let ran = Box::pin(made_at_once(app, &making)).await?; // (boxed: its future is made for DDL in a transaction alone)
    Ok(Some(match ran {
        None => (note, None),
        Some(ran) => (format!("{note}. So did {ran} before it in this transaction"), Some(crate::rules::txn::ran_before(&ran))),
    }))
}

/// An agent's write to its own branch in this session's open transaction (WRITES TO BRANCH, step 6 piece 6d-2 D) runs at once,
/// a commit of its own (`on_branch`): an INSERT, UPDATE, DELETE or MERGE of a table the path placed there (`Scope::own`). Any
/// other database's table is refused in a transaction as before (`statement`). None: not one, or no transaction is open.
pub fn branch_at_once(stmt: &Stmt, scope: &crate::rights::Scope) -> Result<Option<String>> {
    match stmt {
        Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) => on_branch(word_of(stmt), &stmt.table(), scope),
        _ => Ok(None),
    }
}

/// A write (`word`: "INSERT", "COPY") into `table` in this session's open transaction, when `table` is its agent's branch's
/// (`Scope::own`): it runs at once, since its branch is another database whose rows a transaction here doesn't keep. The branch
/// is the agent's sandbox already, its writes waiting there for someone to merge them, so the notice that it ran at once (what
/// this returns) stands in for a ROLLBACK that won't undo it. READ ONLY and a failed transaction refuse it as any write
/// (`writable`). None: not its branch's table, or no transaction is open, or it runs at once already (`at_once`).
pub fn on_branch(word: &str, table: &str, scope: &crate::rights::Scope) -> Result<Option<String>> {
    if scope.own(table).is_none() || once() || snapshot().is_none() {
        return Ok(None);
    }
    writable(word)?;
    Ok(Some(crate::rules::txn::branch_at_once(word, table)))
}

/// Runs the DDL this session's transaction kept at once, each statement as it ran before step 10, for a statement that runs at
/// once and may name or read its tables (DDL: `ddl_at_once`; a COPY FROM STDIN: `pg.rs`): nobody else would see them, it
/// included. Its drops first (`Dropped`: a table made under a name it dropped comes after the drop), each of the table it read
/// (40001 otherwise), then the tables it made (`Made`), then its ALTERs (`Altered`: of a table it made, or of the one it read,
/// 40001 otherwise), whose rows kept so far stay the transaction's, written at COMMIT as any table's, and the FOREIGN KEYs it
/// kept (`Renamed::links`), once each table they name has its name. So what isn't kept yet runs as it did, and nothing is
/// refused that ran before. What ran ("the DROP TABLE of a, the CREATE TABLE of b and the ALTER TABLE of c"), None for nothing.
pub async fn made_at_once(app: &crate::app::App, making: &[String]) -> Result<Option<String>> {
    if whole() {
        return Err(NotKept.into());
    }
    // (before anything runs, so a refusal leaves nothing done)
    ensure!(!with_txn(|t| t.marks.iter().any(|m| m.moved)).unwrap_or(false), crate::rules::txn::renamed_since_savepoint());
    Box::pin(rules_held_by_lake(&app.lake)).await?;
    let ran = Box::pin(kept_run(app, making)).await;
    match &ran {
        Ok(_) => caught_up(&app.lake),
        // (what ran is in, and what a savepoint kept may no longer go: only a ROLLBACK of all of it is left)
        Err(_) => drop(with_txn(|t| t.marks.clear())),
    }
    ran
}

/// `made_at_once`, past its checks.
async fn kept_run(app: &crate::app::App, making: &[String]) -> Result<Option<String>> {
    // (its draft goes first of all: what runs now reads the lake as everyone does)
    let drafted = with_txn(|t| {
        t.marks.iter_mut().for_each(|m| m.kept.drafted = None);
        t.kept.drafted.take()
    })
    .flatten();
    if let Some(d) = &drafted {
        d.stands(app).await?;
        d.run(app, true).await?;
    }
    let (dropped, by) = with_txn(|t| (t.kept.dropped.clone(), user_of(t.kept.dropped_by.as_ref()).to_string())).unwrap_or_default();
    for d in &dropped {
        if !app.lake.cat.get::<TableMeta>(&table_key(&d.name)).await?.is_some_and(|m| d.is(&m)) {
            return Err(dropped_meanwhile(&d.name));
        }
        Box::pin(at_once(crate::write::drop_now(app, &d.name, d.purge, &by))).await?;
        crate::write::seen_here(app).await; // (a follower reads it gone before what follows)
        with_txn(|t| t.ran(|k| k.dropped.retain(|x| x.name != d.name)));
    }
    // (its renames next, each of the table it read: one whose new name another still holds after that one, and a swap's through a
    // name of its own, `a → b, b → a` as `a → b__<id>, b → a, b__<id> → b`)
    // (the renames whose names another takes, or the transaction makes a table under (`making`: the one a CREATE that runs
    // at once makes): their readers and grants stay: `ddl::staying`)
    let staying: Vec<String> = with_txn(|t| {
        let renames: Vec<(&str, &str)> = t.kept.renamed.iter().map(|r| (r.from.as_str(), r.to.as_str())).collect();
        let made: Vec<&str> = t.kept.made.iter().map(|m| m.name.as_str()).chain(making.iter().map(String::as_str)).collect();
        crate::ddl::staying(&renames, &made).into_iter().map(str::to_string).collect()
    })
    .unwrap_or_default();
    let mut renamed: Vec<(String, Renamed)> = with_txn(|t| t.kept.renamed.iter().map(|r| (r.from.clone(), r.clone())).collect()).unwrap_or_default();
    renamed.sort_by_key(|(_, r)| !r.made); // (the tables it made first, where their names are free: a RENAME at once follows no link of a hidden one, `ddl::moved`)
    let names_of = |r: &Renamed| with_txn(|t| t.kept.altered.iter().find(|a| a.name == r.to).map(|a| a.meta.clone())).flatten().unwrap_or_else(|| r.meta.clone());
    let linked: Vec<(String, Constraint)> = renamed.iter().flat_map(|(_, r)| {
        let of = names_of(r); // (its columns by the names its ALTERs gave them, which run first)
        let m = of.logical_ref();
        let kept = |c: &&Constraint| r.links.iter().any(|l| l.link.id == c.id);
        m.constraints.iter().filter(kept).map(|c| (r.to.clone(), c.clone())).collect::<Vec<_>>()
    }).collect();
    let ran_renames: Vec<String> = renamed.iter().filter(|(_, r)| !r.made).map(|(_, r)| format!("{} to {}", r.from, r.to)).collect();
    let ran_made: Vec<String> = renamed.iter().filter(|(_, r)| r.made).map(|(_, r)| r.to.clone()).collect(); // (a staged CREATE TABLE's: `made_as`)
    while !renamed.is_empty() {
        let i = renamed.iter().position(|(_, r)| !renamed.iter().any(|(_, o)| o.from == r.to)).unwrap_or(0);
        let (was, r) = renamed.remove(i);
        if !app.lake.cat.get::<TableMeta>(&table_key(&r.from)).await?.is_some_and(|m| r.read.is(&r.from, &m)) {
            return Err(moved_away(&r));
        }
        let swap = renamed.iter().any(|(_, o)| o.from == r.to);
        let to = match swap {
            true => format!("{}__{}", r.to, with_txn(|t| t.id[..8].to_string()).context(NO_SESSION)?),
            false => r.to.clone(),
        };
        Box::pin(at_once(crate::write::ddl_now(app, crate::ddl::Ddl::RenameTable { name: r.from.clone(), to: to.clone(), stays: staying.contains(&r.from), binding: r.binding }))).await?;
        crate::write::seen_there(&app.lake, Some(table_key(&to))).await; // (a follower reads it renamed before what follows)
        match swap {
            true => {
                // (the table as this rename left it: it took the name `to` just now, `TableMeta::held`)
                let read = Read::of(&to, &app.lake.cat.get::<TableMeta>(&table_key(&to)).await?.ok_or_else(|| moved_away(&r))?);
                renamed.push((was, Renamed { from: to, read, ..r }));
            }
            false => drop(with_txn(|t| {
                t.ran(|k| k.renamed.retain(|x| x.from != was));
                t.staged.iter_mut().filter(|s| s.name == was).for_each(|s| s.drop = None); // (a staged CREATE TABLE's: named now)
                if r.made {
                    // (its RENAME stamped the entry its statements read it by: `TableMeta::held`. Nobody else had the table before)
                    let marks = t.marks.iter_mut().map(|m| &mut m.reads);
                    std::iter::once(&mut t.reads).chain(marks).filter_map(|reads| reads.get_mut(&r.to)).for_each(|read| read.of = None);
                }
            })),
        }
    }
    let made = with_txn(|t| t.kept.made.clone()).unwrap_or_default();
    for m in &made {
        // (its definition carries the transaction's mark: a COMMIT finds it its own, `write_changes`)
        Box::pin(at_once(crate::write::define(app, &m.name, &m.spec))).await?;
        crate::write::seen_there(&app.lake, Some(table_key(&m.name))).await; // (a follower reads it before what follows: a COPY's writer)
        with_txn(|t| t.ran(|k| k.made.retain(|x| x.name != m.name)));
    }
    let altered = with_txn(|t| t.kept.altered.clone()).unwrap_or_default();
    for a in &altered {
        if let Some(read) = &a.read {
            if !app.lake.cat.get::<TableMeta>(&table_key(&a.name)).await?.is_some_and(|m| read.is(&a.name, &m)) {
                return Err(altered_meanwhile(&a.name, None));
            }
        }
        if with_txn(|t| t.tables.get(&a.name).is_some_and(|c| c.filled)).unwrap_or(false) {
            Box::pin(filled_at_once(app, a)).await?;
        } else {
            for alter in a.alters.iter().filter(|x| !matches!(x, Alter::Link { .. })) {
                Box::pin(at_once(alter.now(app, &a.name, &a.meta))).await?;
            }
        }
        crate::write::seen_there(&app.lake, Some(table_key(&a.name))).await; // (a follower reads its new entry before what follows)
    }
    // (their FOREIGN KEYs once every table has its columns and its UNIQUEs, which a key of another table may name)
    for a in &altered {
        for alter in a.alters.iter().filter(|x| matches!(x, Alter::Link { link } if a.meta.constraints.iter().any(|c| c.id == link.id))) {
            // (looked at out of the session, whose reads have the transaction's own rows)
            Box::pin(crate::temp::SESSION.scope(None, alter.now(app, &a.name, &a.meta))).await?;
            crate::write::seen_there(&app.lake, Some(table_key(&a.name))).await;
        }
        with_txn(|t| t.ran(|k| k.altered.retain(|x| x.name != a.name)));
    }
    for (name, link) in linked {
        Box::pin(at_once(crate::write::ddl_now(app, crate::ddl::Ddl::Constraint { table: name.clone(), change: crate::constraints::Change::Add(link, false) }))).await?;
        crate::write::seen_there(&app.lake, Some(table_key(&name))).await; // (a follower reads its new entry before what follows)
    }
    // (the indexes it kept, last: they are on the tables above, and what runs at once after this moves them, `follow`)
    let indexes = with_txn(|t| t.kept.indexes.clone()).unwrap_or_default();
    for k in &indexes {
        Box::pin(at_once(crate::write::ddl_now(app, crate::ddl::Ddl::Index(crate::index::Change::Put { name: k.name.clone(), index: k.index.clone() })))).await?;
        crate::write::seen_there(&app.lake, Some(crate::index::key(&k.name))).await; // (a follower reads it before what follows)
        with_txn(|t| t.ran(|kept| kept.indexes.retain(|x| x.name != k.name)));
    }
    if let Some(d) = &drafted {
        d.run(app, false).await?;
    }
    let names = |n: Vec<String>, word: &str| (!n.is_empty()).then(|| format!("the {word} of {}", n.join(", ")));
    let mut ran: Vec<String> = [
        names(dropped.into_iter().map(|d| d.name).collect(), "DROP TABLE"),
        names(ran_renames, "RENAME"),
        names(ran_made.into_iter().chain(made.into_iter().map(|m| m.name)).collect(), "CREATE TABLE"),
        names(altered.into_iter().map(|a| a.name).collect(), "ALTER TABLE"),
        names(indexes.into_iter().map(|k| k.name).collect(), "CREATE INDEX"),
        drafted.map(|_| "the DDL on views, types, functions, comments, schemas and indexes".into()),
    ]
    .into_iter()
    .flatten()
    .collect();
    Ok(ran.pop().map(|last| match ran.is_empty() {
        true => last,
        false => format!("{} and {last}", ran.join(", ")),
    }))
}

/// Commits the ALTERs `a` of a table whose rows this transaction gave an added column's value, and the rows with them (`filled_kept`), as
/// a transaction of its own, before a statement that runs at once: the rows keep the values the transaction has read. Its FOREIGN KEYs come
/// after, with the others' (`made_at_once`). Out of the session, whose reads have the transaction's rows over the lake's.
async fn filled_at_once(app: &crate::app::App, kept: &Altered) -> Result<()> {
    let mut a = Altered { alters: kept.alters.iter().filter(|x| !matches!(x, Alter::Link { .. })).cloned().collect(), ..kept.clone() };
    if a.read.is_none() {
        // (one the transaction made, in the lake under its name just now)
        a.read = Some(Read::of(&a.name, &app.lake.cat.get::<TableMeta>(&table_key(&a.name)).await?.with_context(|| format!("no table {}", a.name))?));
    }
    let c = with_own(|t| {
        let own: BTreeMap<String, Changes> = t.tables.get_key_value(&kept.name).map(|(n, c)| (n.clone(), c.clone())).into_iter().collect();
        let reads = t.reads.get_key_value(&kept.name).map(|(n, r)| (n.clone(), r.clone())).into_iter().collect();
        anyhow::Ok(Commit { id: crate::log::new_marks(), reads, altered: vec![a], by: t.by.clone(), unasked: t.waits.unasked, ..gathered(app.seq.is_some(), &own, &t.by_key)? })
    })?
    .context(NO_SESSION)??;
    crate::temp::SESSION.scope(None, sent_to_leader(app, c)).await?;
    crate::write::seen_here(app).await; // (a follower reads the rows there before the transaction's go)
    with_txn(|t| t.unfilled(&kept.name));
    Ok(())
}

/// The refusal for a transaction's rows of a table one of whose columns another statement renamed or dropped while the
/// transaction ran (`Changes::named`): 40001, so a client runs it again.
fn renamed_meanwhile(name: &str) -> anyhow::Error {
    crate::codes::coded("40001", format!("could not serialize the transaction's rows of {name}: a column they hold was renamed or dropped while it ran. Run it again"))
}

/// The refusal for a transaction's ALTER TABLE of a table that another statement changed while the transaction ran: dropped,
/// renamed, made again under the name, its columns added, dropped or moved (`Read::is`), or so that an ALTER of the
/// transaction's no longer goes (`why`): 40001, so a client runs it again.
fn altered_meanwhile(name: &str, why: Option<anyhow::Error>) -> anyhow::Error {
    let why = why.map_or_else(|| "the table was dropped, renamed, made again or had its columns changed while the transaction ran".to_string(), |e| format!("{} (the table changed while the transaction ran)", crate::codes::words(&e)));
    crate::codes::coded("40001", format!("could not serialize the ALTER TABLE {name}: {why}. Run it again"))
}

/// The refusal for a transaction's DROP TABLE of a table that another statement dropped, renamed or made again under the name
/// while the transaction ran (`Dropped::is`): 40001, so a client runs it again.
fn dropped_meanwhile(name: &str) -> anyhow::Error {
    crate::codes::coded("40001", format!("could not serialize the DROP TABLE {name}: the table was dropped, renamed or made again while the transaction ran. Run it again"))
}

/// The refusal for a transaction's INSERT into an own table whose pointer another write moved while it ran (I9t, `write_changes_in`).
fn own_moved(table: &str, from: &str) -> anyhow::Error {
    crate::codes::coded("40001", format!("could not serialize the transaction's INSERT into {table}: another write moved its metadata from {from} while the transaction ran. Run it again"))
}

/// Does a table have writes this transaction kept (rows it adds or replaces)?
fn pending(c: &Changes) -> bool { !c.new.is_empty() || !c.old.is_empty() }

/// The tables a DDL statement names: the ones it changes the shape of, drops or renames.
fn ddl_tables(stmt: &Stmt) -> Vec<String> {
    match stmt {
        Stmt::Create(c) => vec![crate::text::object(&c.name)],
        Stmt::Define(t, _) | Stmt::AddColumn(t, ..) | Stmt::SetOptions(t, ..) | Stmt::AddKey(t, ..) | Stmt::AddFilled(t, ..) | Stmt::Retype(t, _) => vec![t.clone()],
        Stmt::Ddl(ds) => ds.iter().flat_map(ddl_names).collect(),
        _ => vec![],
    }
}

/// Does the ALTER `stmt` leave its table, and each column there, the name and the type it has (a column or a rule more or less, a
/// default)? A FOREIGN KEY that names the table doesn't stand in its way.
fn leaves_names(stmt: &Stmt) -> bool {
    use crate::ddl::{Change, Ddl};
    match stmt {
        Stmt::AddColumn(..) | Stmt::AddFilled(..) => true,
        Stmt::Ddl(ds) => ds.iter().all(|d| matches!(d, Ddl::Constraint { .. } | Ddl::AlterColumn { change: Change::Default(_) | Change::NotNull(_) | Change::Place(_), .. })),
        _ => false,
    }
}

fn ddl_names(d: &crate::ddl::Ddl) -> Vec<String> {
    use crate::ddl::Ddl;
    match d {
        Ddl::DropTable { name, .. } | Ddl::DropView { name, .. } | Ddl::RenameTable { name, .. } | Ddl::Undrop { name } | Ddl::Clone { name, .. } => vec![name.clone()],
        Ddl::UndropKept { kind, name } if crate::objects::kind(kind).is_some_and(|k| k.family == "relation") => vec![name.clone()],
        Ddl::AlterColumn { table, .. } | Ddl::Constraint { table, .. } => vec![table.clone()],
        Ddl::Object(crate::objects::Op::OrAlterTable { name, .. }) => vec![name.clone()], // (CREATE OR ALTER TABLE changes a table's shape)
        Ddl::Swap { name, with } => vec![name.clone(), with.clone()],
        Ddl::ReplaceTable { name, .. } => vec![name.clone()],
        Ddl::Unless { then, .. } | Ddl::Replacing { then, .. } => ddl_names(then),
        Ddl::Staged { step: crate::ddl::Step::Make(then), .. } => ddl_names(then),
        Ddl::Staged { name, .. } => vec![name.clone()],
        _ => vec![],
    }
}

// ---------------------------------------------------------------- statements in a transaction

/// A write's old rows, new rows, the commit they were read at, and the keys its locks cover (None: none taken).
type Changed = (Vec<RecordBatch>, Vec<RecordBatch>, u64, Option<Keys>);

/// 40001: a row a transaction touched changed since it read it (ADR-067 §6).
fn conflict(table: &str) -> anyhow::Error {
    crate::codes::coded("40001", format!("could not serialize access due to concurrent update of {table}: try the transaction again"))
}

/// An INSERT's rows, worked out as of a read point and, under READ COMMITTED, with the keys they write locked (ADR-067 §3).
/// The query may have read a key another transaction changed while the lock waited (a counter's `n + 1`, an upsert's
/// `ON CONFLICT`): then the rows are worked out again as of the commit the locks were granted at (`passes`). The rows are
/// shaped once, by its writer (`Writer::shape`, `Load`: their keys are looked at after the locks, as before: R8), which
/// checks them against the caller's filter on the rows it may insert.
async fn insert_rows(l: &Locks<'_>, writer: &crate::writer::Writer, query: &str, snapshot: u64, files: bool) -> Result<(crate::rules::Shaped, u64, Option<Keys>)> {
    let lake = &l.app.lake;
    passes(l, snapshot, |at| async move {
        // (`Load`: the rows' keys are looked at after the locks, `key_check` and `key_check_over`, as before: R8)
        let raw = crate::write::rows_raw(lake, writer.rules(), query, Some(at), files, l.scope).await?;
        let rows = writer.shape(crate::write::positional(writer.rules(), raw)).await?;
        // (over `LOCK_MAX` rows nothing is locked, `passes`, so their keys' text would be made for nothing)
        let keys = if rows.rows().num_rows() > LOCK_MAX { vec![] } else { write_keys(l.meta, &[], std::slice::from_ref(rows.rows()))? };
        Ok((rows, keys))
    })
    .await
}

/// An UPDATE, DELETE or MERGE that works its rows out from a read point (ADR-067 §3): the rows it would change are locked,
/// and if one of them moved since, the rows are worked out again as of the commit the locks were granted at.
async fn changing(l: &Locks<'_>, rules: &Arc<crate::rules::Table>, stmt: &Stmt, snapshot: u64) -> Result<Changed> {
    let (lake, name, meta) = (&l.app.lake, l.name, l.meta);
    let ((old, new), at, keys) = passes(l, snapshot, |at| async move {
        let (old, new) = crate::change::rows_of(lake, name, meta, rules, stmt, at, l.scope, l.most).await?;
        let mut keys = lock_keys(meta, &old, &new)?;
        if let Stmt::Merge(m) = stmt {
            // (an INSERT … ON CONFLICT locks the values of its conflict target it writes, where that isn't the key: a second one for the
            // same value waits for the first, and then reads its row)
            let values = value_keys(meta, rules, m.conflict_sets(meta).iter(), &old, &new);
            if keys.len() + values.len() <= LOCK_MAX {
                keys.extend(values);
            }
        }
        Ok(((old, new), keys))
    })
    .await?;
    // (a table without a key has its COMMIT look at the values again too; a UNIQUE's are looked at there as they are, in any table)
    let rows = |keys: Keys| keys.into_iter().filter(|k| meta.key.is_empty() || !is_on(meta, k)).collect();
    Ok((old, new, at, keys.map(rows)))
}

/// An UPDATE or a DELETE of the rows of one key, or of a few rows, from the serving path (ADR-036 §6), without planning: the rows as
/// of the read point that meet what else it asks, and their new versions (`change_keys`). None: SQL works it out. As in Postgres, only
/// a row it would change is locked, not a key no row holds; and a pass after a lock was waited for looks again at the first pass's
/// rows and at no other, so every lock is taken at once, in the keys' order.
async fn point(l: &Locks<'_>, c: &PointChange<'_>, snapshot: u64) -> Result<Option<Changed>> {
    let (lake, name) = (&l.app.lake, l.name);
    let first = &std::sync::OnceLock::<PointChange>::new(); // (`c`, of the first pass's rows alone)
    let (rows, at, keys) = passes(l, snapshot, |at| async move {
        let Some(meta) = entry_now(l).await? else { return Ok((None, vec![])) };
        let Some((old, new)) = or_sql(l, change_keys(lake, name, &meta, first.get().unwrap_or(c), Some(at)).await)? else { return Ok((None, vec![])) };
        let locked = old.iter().map(|b| keys_of(b, &meta.key)).collect::<Result<Vec<_>>>()?.concat();
        first.get_or_init(|| PointChange { rows: Rows::Of(locked.clone()), ..c.clone() });
        Ok((Some((old, new)), locked))
    })
    .await?;
    Ok(rows.map(|(old, new)| (old, new, at, keys)))
}

/// The table's entry as it is now, for a pass that reads one key's row: its lock may have been waited for, and the row moved from
/// the log to a file since the statement read the entry (`l.meta`). None: a column or the key changed meanwhile, or the table is gone, and SQL
/// works the change out.
async fn entry_now(l: &Locks<'_>) -> Result<Option<Arc<TableMeta>>> {
    if own_in(&l.app.lake, l.name).is_some() {
        return Ok(Some(Arc::new(l.meta.clone()))); // (its own, which no other transaction moves)
    }
    let now = l.app.lake.cat.meta(&table_key(l.name)).await?;
    Ok(now.filter(|now| now.list() == l.meta.list() && now.key == l.meta.key && point_table(l.name, now)))
}

/// One pass's answer for one key, whose row may have changed since its snapshot (40001). READ COMMITTED reads it again as it is now
/// (`locks::passes`). A REPEATABLE READ's is SQL's to work out (None): it says whether the snapshot held the row, and so whether it
/// is a conflict or no row at all.
fn or_sql<T>(l: &Locks<'_>, found: Result<Option<T>>) -> Result<Option<T>> {
    match found {
        Err(e) if !l.committed && crate::codes::of(&e) == "40001" => Ok(None),
        found => found,
    }
}

/// An upsert of a few keys' rows (`change::Merge::point_upsert`), worked out from those rows as `point` works out an UPDATE
/// (ADR-036 §6, ADR-190), and not by planning. Its proposed rows are worked out once, before any lock, as an INSERT's are, and checked
/// the same way: NOT NULL and CHECK fail one on a hit too, as Postgres checks them first. The rows it inserts are those proposed
/// rows as `current` reads a row (`inserted_rows`), worked out once as well. Then, each pass, the keys' rows as of the read
/// point, under the keys' locks: a DO NOTHING keeps them, a DO UPDATE changes them by its SET (`upsert_rows`), and a key no row
/// holds takes its inserted row. Its new rows come back shaped, each once: an inserted row by `proposed_rows`, and a DO
/// UPDATE's new version by `shape_new` once the passes are done (its CHECKs meet the row read under the lock, as Postgres's
/// do). None: SQL works the upsert out (`change`'s planned MERGE).
async fn upsert_point(l: &Locks<'_>, writer: &crate::writer::Writer, stored: &Arc<TableMeta>, m: &crate::change::Merge, p: &crate::change::PointUpsert, snapshot: u64) -> Result<Option<(Changed, crate::rules::Expected)>> {
    let rules = writer.rules();
    let (lake, name, meta) = (&l.app.lake, l.name, l.meta);
    let Some(u) = m.upsert() else { return Ok(None) };
    // (a row it changes may name one it adds: a self-referencing table's new rows are checked together, and here they are in two parts)
    if p.update.is_some() && u.rows.is_some_and(|(_, rows)| rows > 1) && writer.self_linked() {
        return Ok(None);
    }
    let mut proposed = crate::change::proposed_rows(lake, name, stored, rules, &p.given, u, snapshot, l.scope).await?;
    let Ok(mut keys) = keys_of(&proposed, &meta.key) else { return Ok(None) };
    if keys.is_empty() || keys.iter().any(|key| crate::serve::spelled_twice(meta, key)) {
        return Ok(None); // (a lookup finds the row of one spelling alone)
    }
    if keys.len() > 1 && keys.iter().collect::<HashSet<_>>().len() < keys.len() {
        if p.update.is_some() {
            return Err(crate::change::upserts_twice());
        }
        proposed = crate::change::first_of_each(&proposed, std::slice::from_ref(&meta.key))?;
        keys = keys_of(&proposed, &meta.key)?;
    }
    let inserted = inserted_rows(meta, &proposed)?;
    let (keys, proposed, inserted) = (&keys, &proposed, &inserted);
    // (a row that a transaction's DO NOTHING leaves as it is isn't locked: two that each find a customer there don't wait for each other)
    let passes_by = p.update.is_none() && l.txn;
    let mut start = snapshot;
    let (done, at, locked) = loop {
        let (done, at, locked) = passes(l, start, |at| async move {
            let Some(meta) = entry_now(l).await? else { return Ok((None, vec![])) };
            let found = or_sql(l, upsert_rows(l, &meta, keys, proposed, at, m.alias(), p).await)?;
            let named = |places: &[u32]| places.iter().map(|&i| keys[i as usize].clone()).collect();
            let locks = match &found {
                Some(found) if passes_by => named(&found.missing),
                Some(_) => keys.clone(),
                None => vec![],
            };
            Ok((found, locks))
        })
        .await?;
        // (as of the commit those rows were read at: one after it, while this waited for a lock of the others, may have taken one)
        let (looked, read): (Keys, u64) = match &done {
            Some(found) if passes_by && l.locking => (found.there.iter().map(|&i| keys[i as usize].clone()).collect(), found.at),
            _ => (vec![], at),
        };
        if looked.is_empty() {
            break (done, at, locked);
        }
        match looked_past(l, &looked, read).await? {
            Some(moved) => start = moved,
            None => break (done, at, locked),
        }
    };
    let Some(Upserted { old, mut new, missing, .. }) = done else { return Ok(None) };
    let mut found = shape_new(writer, &old, &mut new).await?; // (the held rows' new versions, by the SET)
    if !missing.is_empty() {
        // (`inserted` was shaped as a proposal: its checks that keep or leave out a row are decided on it as it goes in)
        let (rows, f) = crate::rules::decided(rules, name, rows_at(inserted, &missing)?, &crate::defaults::Node::new(lake, l.scope)).await?;
        found.add(f)?;
        new.push(rows);
    }
    new = crate::change::as_proposed(meta, new, proposed, &meta.key)?;
    let old = crate::change::kept_back(stored, rules, old, &mut found)?;
    Ok(Some(((old, new, at, locked), found)))
}

/// Waits for the transactions that hold the locks of `keys`, if any does, and locks nothing (ADR-184): one may delete the row that was there at
/// commit `at`. The commit to look again at, where a row changed since; None: they are as they were.
async fn looked_past(l: &Locks<'_>, keys: &Keys, at: u64) -> Result<Option<u64>> {
    l.taken.store(true, Ordering::SeqCst);
    mark_locked(); // (set first, as `locks::passes` does: a wait that fails has a place to give up)
    let free = crate::locks::pass_by(l.app, &l.owner, &crate::locks::resources(l.name, keys), l.wait).await?;
    Ok(crate::locks::changed(l, l.name, l.meta, at, keys).await?.then_some(free))
}

/// What a pass of `upsert_point` found: the rows it changes and their new versions, as `change_keys` gives them, and which of its keys a
/// row holds and which none does, by their places among them, in order, as of commit `at`.
struct Upserted {
    at: u64,
    old: Vec<RecordBatch>,
    new: Vec<RecordBatch>,
    there: Vec<u32>,
    missing: Vec<u32>,
}

/// One pass of `upsert_point` as of commit `at`, under the keys' locks. `proposed`, a row a key, is what SET's `excluded` names. None: SQL
/// works the SET or the WHERE out (`changed_to`). `meta`: the entry as it is now (`entry_now`).
async fn upsert_rows(l: &Locks<'_>, meta: &TableMeta, keys: &Keys, proposed: &RecordBatch, at: u64, alias: &str, p: &crate::change::PointUpsert) -> Result<Option<Upserted>> {
    let (lake, name) = (&l.app.lake, l.name);
    let (rows, there) = rows_there(lake, name, meta, keys, Some(at)).await?;
    let missing = (0..keys.len() as u32).filter(|i| there.binary_search(i).is_err()).collect();
    let Some(update) = &p.update else { return Ok(Some(Upserted { at, old: vec![], new: vec![], there, missing })) };
    let proposed = rows_at(proposed, &there)?;
    let proposed = proposed.clone().with_schema(crate::column_types::typed(proposed.schema(), |n| meta.held_of(n)))?; // (marked as the table's columns are)
    let Some((rows, beside)) = matched((alias, "excluded"), rows, &proposed, update.only.as_deref())? else { return Ok(None) };
    Ok(changed_to(lake, name, meta, rows, Some(&update.set), Some(beside))?.map(|(old, new)| Upserted { at, old, new, there, missing }))
}

/// The rows of `rows` at `places`.
fn rows_at(rows: &RecordBatch, places: &[u32]) -> Result<RecordBatch> {
    match places.iter().copied().eq(0..rows.num_rows() as u32) {
        true => Ok(rows.clone()),
        false => Ok(take_record_batch(rows, &UInt32Array::from(places.to_vec()))?),
    }
}

/// The rows an upsert inserts: the proposed ones as `current` reads a row (`row_schema`), but without `_version`, as `change_keys`'s
/// new versions are: the table's columns, and `_row_id` and `_created_at` null for a new row.
fn inserted_rows(meta: &TableMeta, proposed: &RecordBatch) -> Result<RecordBatch> {
    let fields: Vec<_> = row_schema(meta)?.fields().iter().filter(|f| f.name() != crate::text::VERSION).cloned().collect();
    crate::query::conform(proposed, &Arc::new(Schema::new(fields)))
}

/// The rows an UPDATE, DELETE or MERGE changes, with the commit they were read at and the keys they lock: by the serving path's
/// point reads when the statement is an UPDATE or a DELETE of one key or a few (`point`), else by planning (`changing`). The new
/// versions meet the table's NOT NULL and DEFAULT (invariant 130), and its checks that keep or leave out a row, which find what
/// commits with the change (an old row whose new version they left out stays as it is: `change::kept_back`).
async fn change(l: &Locks<'_>, writer: &crate::writer::Writer, stored: &Arc<TableMeta>, stmt: &Stmt, snapshot: u64, scope: &crate::rights::Scope) -> Result<(Changed, crate::rules::Expected)> {
    let rules = writer.rules();
    if let Stmt::Merge(m) = stmt {
        if let Some(p) = m.point_upsert(l.name, stored, scope) {
            if let Some(c) = upsert_point(l, writer, stored, m, &p, snapshot).await? {
                return Ok(c); // (its new rows come shaped and decided: `upsert_point`)
            }
        }
    }
    let named = match stmt {
        Stmt::Merge(m) => match m.brings(l.name, stored, scope) {
            Some(b) => match given_change(l, b, snapshot).await? {
                None if !l.txn => return Err(crate::locks::Wide.into()), // (matched by SQL: its leader's, as any other MERGE outside a transaction)
                given => given,
            },
            None => None,
        },
        _ => point_change(&l.app.lake, l.name, stored, stmt, scope),
    };
    let hit = match named {
        Some(c) => point(l, &c, snapshot).await?,
        None => None,
    };
    let mut changed = match hit {
        Some(c) => c,
        None => changing(l, rules, stmt, snapshot).await?,
    };
    let mut found = shape_new(writer, &changed.0, &mut changed.1).await?; // (every batch of the new rows: as the table holds them)
    changed.0 = crate::change::kept_back(stored, rules, std::mem::take(&mut changed.0), &mut found)?;
    Ok((changed, found))
}

/// Runs an action of an enforced FOREIGN KEY (`links::follow`) in the open transaction: `stmt`, an UPDATE or DELETE of table `child`,
/// over its rows that name one of `keys` (`on`: `change::named_rows`). It is that statement but for its rows' choice: their locks, the
/// child's own rules (23502, its CHECKs), its key and its UNIQUEs, what follows it. Its enforced FOREIGN KEYs are looked at once every
/// action has run (`links::follow`'s end), as Postgres does; and it asks no right, as its owner said it.
/// What it changed, with the child's entry, and whether no check of the child left a row as it was. None: no row names one.
pub(crate) async fn acted(app: &crate::app::App, child: &str, stmt: &Stmt, on: &str, keys: &RecordBatch, room: &mut usize, by: &crate::auth::Principal) -> Result<Option<(Arc<TableMeta>, Vec<RecordBatch>, Vec<RecordBatch>, bool)>> {
    let lake = &app.lake;
    let (snapshot, id, rc) = with_own(|t| (t.snapshot, t.id.clone(), t.level == Level::Committed))?.ok_or_else(ended_since)?;
    let stored = stored_table(lake, child).await?;
    let meta = stored.logical_ref();
    refuse_change(lake, child, &meta, stmt).await?;
    let taken = AtomicBool::new(false);
    let l = Locks { app, name: child, meta: &meta, owner: id.clone(), txn: true, locking: rc, committed: rc, most: None, wait: lock_wait(), taken: &taken, scope: &by.scope };
    let (set, limit, table) = (match stmt { Stmt::Update(_, set, _) => Some(set.as_slice()), _ => None }, *room, l.meta);
    // (READ COMMITTED: as of now, not of the statement's start, as Postgres's own look is: a child committed meanwhile goes too)
    let ((old, mut new), at, locked) = passes(&l, if rc { lake.visible() } else { snapshot }, |at| async move {
        let (old, new) = crate::change::named_rows(lake, child, table, set, on, keys, at, limit).await?;
        let locks = lock_keys(table, &old, &new)?;
        Ok(((old, new), locks))
    })
    .await?;
    let count = |b: &[RecordBatch]| b.iter().map(RecordBatch::num_rows).sum::<usize>();
    let named = count(&old);
    if named == 0 {
        return Ok(None);
    }
    if own_in(lake, child).is_none() {
        crate::views::can_follow(lake, child).await?; // (a view that can't take rows back refuses it here, by name, before more is worked out)
    }
    let rules = stored.rules()?;
    let mut now = (*rules).clone(); // (the rules asked now)
    now.links.retain(|l| !l.enforced);
    let writer = crate::writer::Writer::with(app, by.clone(), child, stored.clone(), Arc::new(now), crate::rules::How::Change, crate::writer::Ask::Sql(vec![]))?;
    let mut found = shape_new(&writer, &old, &mut new).await?;
    let old = crate::change::kept_back(&stored, writer.rules(), old, &mut found)?;
    if stored.key_checked() && sets_key(&meta, stmt) {
        moved_keys(lake, child, &stored, &old, &new, true).await?;
    }
    if stored.enforced() {
        Box::pin(unique_values(lake, child, &stored, Some(stmt), &old, &new)).await?;
    }
    kept_found(child, &id, found)?;
    let bytes = old.iter().chain(&new).map(crate::answer::size).sum::<usize>();
    *room = room.saturating_sub(bytes);
    with_own(|t| if let Some(i) = &mut t.implicit { i.held += bytes })?;
    keep(child, &stored, old.clone(), new.clone(), &rules, at, locked, &id)?; // (made for the table's own rules: COMMIT compares them)
    let all = count(&old) == named;
    Ok(Some((stored.clone(), old, new, all)))
}

/// A change's new rows as the table holds them: each batch with rows through its writer (`Writer::shape`, `Change`), once; and
/// what their checks that keep or leave out a row found. A self-referencing table's rows go through as one batch (`new` is then
/// that one batch), so a parent in another batch of them is held.
async fn shape_new(writer: &crate::writer::Writer, old: &[RecordBatch], new: &mut Vec<RecordBatch>) -> Result<crate::rules::Expected> {
    let mut found = crate::rules::Expected::default();
    let had = crate::links::Had::of(writer.rules(), old)?;
    if writer.self_linked() {
        let live: Vec<RecordBatch> = new.iter().filter(|b| b.num_rows() > 0).cloned().collect();
        if let Some(one) = crate::rules::concat_conformed(&live)? {
            let (rows, f) = writer.shape_over(crate::rules::Rows::Whole(one), had.as_ref()).await?.into_parts();
            found.add(f)?;
            *new = vec![rows];
        }
        return Ok(found);
    }
    for b in new.iter_mut().filter(|b| b.num_rows() > 0) {
        let (rows, f) = writer.shape_over(crate::rules::Rows::Whole(b.clone()), had.as_ref()).await?.into_parts();
        found.add(f)?;
        *b = rows;
    }
    Ok(found)
}

/// A statement's writer of `name` (`stored`), as `by` (SQL's own write: its statement's actions, `Ask::Sql`): an INSERT's
/// rows (`Load`: their keys are looked at after the locks, R8), or a change's new versions (`Change`). One per statement:
/// it does no I/O, and a transaction's DDL would leave one held across statements stale.
fn statement_writer(app: &crate::app::App, by: &crate::auth::Principal, name: &str, stored: &Arc<TableMeta>, stmt: &Stmt, inserts: bool) -> Result<crate::writer::Writer> {
    let how = if inserts { crate::rules::How::Load } else { crate::rules::How::Change };
    let ask = crate::writer::Ask::Sql(crate::rights::asks(stmt).1);
    Ok(crate::writer::Writer::with(app, by.clone(), name, stored.clone(), stored.rules()?, how, ask)?)
}

/// The answer of a write: the rows it replaced and added, as SQL's counts say them.
fn tally(old: &[RecordBatch], new: &[RecordBatch]) -> Value {
    let count = |b: &[RecordBatch]| b.iter().map(|b| b.num_rows()).sum::<usize>();
    let inserted: usize = new.iter().map(|b| b.column_by_name(crate::text::ROW_ID).map_or(b.num_rows(), |c| c.null_count())).sum();
    let (replaced, added) = (count(old), count(new));
    j!({"rows": replaced + inserted, "updated": added - inserted, "deleted": replaced + inserted - added, "inserted": inserted})
}

/// A table's stored meta, which must hold row ids (made by Pondra 0.19 or later).
async fn stored_table(lake: &Lake, name: &str) -> Result<Arc<TableMeta>> {
    let stored = match own_in(lake, name) {
        Some(Some(m)) => m, // (a table this transaction made: its entry is the transaction's own until COMMIT)
        Some(None) => bail!("no table {name}"), // (one it dropped: nobody else's drop until COMMIT, but its own now)
        None => lake.cat.meta(&table_key(name)).await?.with_context(|| format!("no table {name}"))?,
    };
    ensure!(stored.ids, "{name} holds rows from before row ids (made before Pondra 0.19): copy it once and change the copy");
    Ok(stored)
}

/// What a change of `name` may not do, refused by name before anything is worked out (ADR-067 §3): a view's table is changed
/// through the table it follows; a merge table's rows add up as they're read, so UPDATE, DELETE and MERGE aren't taken (an
/// INSERT adds rows, which it takes as they are). (An UPDATE that sets a key column moves its rows to other keys: `moved_keys`.)
/// Called by a transaction's statements, by autocommit and by the leader's changes (`change::rows_of`).
pub async fn refuse_change(lake: &Lake, name: &str, meta: &TableMeta, stmt: &Stmt) -> Result<()> {
    if lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await?.is_some() {
        return Err(crate::codes::coded("0A000", format!("{name} is a view's: change the table it follows")));
    }
    let adds = matches!(stmt, Stmt::Insert(..) | Stmt::InsertInto(..));
    if !meta.merge.is_empty() && !adds {
        return Err(crate::codes::coded("0A000", format!("{name} {MERGE_TABLE}")));
    }
    Ok(())
}

/// Does the statement set a column of the table's key (`meta`, as SQL names it): an UPDATE's SET, a MERGE's WHEN MATCHED …
/// UPDATE or an upsert's DO UPDATE? Then it moves rows to other keys (`moved_keys`).
pub fn sets_key(meta: &TableMeta, stmt: &Stmt) -> bool { sets_one(stmt, &meta.key) }

/// Does the statement set one of `columns` (by SQL's names) in a row there is?
pub(crate) fn sets_one(stmt: &Stmt, columns: &[String]) -> bool {
    match stmt {
        Stmt::Update(_, set, _) => set.iter().any(|(c, _)| columns.contains(c)),
        Stmt::Merge(m) => m.sets(columns),
        _ => false,
    }
}

/// May the statement give `columns`, a UNIQUE's of its table `meta`, a value that a row holds already? `reads`: the table's columns they
/// are worked out from (`over::reads`), which are the key's own.
fn gives(meta: &TableMeta, stmt: &Stmt, columns: &[String], reads: &[String]) -> bool {
    match stmt {
        Stmt::Insert(..) | Stmt::InsertInto(..) => true,
        Stmt::Merge(m) => m.may_meet(meta, columns) || sets_one(stmt, reads),
        _ => sets_one(stmt, reads),
    }
}

/// A change that sets a key column moves its rows to other keys: in one commit the old key's row is deleted and the new key's
/// written (`change::upserts`), the row keeping its id. A new key must be one no other row holds, and no two new rows may give
/// one key (23505, Postgres's words), checked as the SQL standard checks a key, once the statement is done: a key one of its
/// own old rows had is free (a swap, `SET id = id + 1`, a key it leaves as it was). `stored` is the table as it is stored;
/// `old` and `new` are the change's rows, under SQL's names. In a transaction, a key its own kept rows hold is held and one it
/// took away is free (`ByKey::kept`), as a plain INSERT's statement asks, and COMMIT checks them again (`write_changes`). Its
/// new keys are its locks by now (`write_keys`), so a key another writer committed while it waited is held.
async fn moved_keys(lake: &Lake, name: &str, stored: &TableMeta, old: &[RecordBatch], new: &[RecordBatch], in_txn: bool) -> Result<()> {
    let key: Vec<String> = stored.key.iter().map(|c| stored.name_of(c).to_string()).collect(); // (SQL's names)
    let parts = new.iter().filter(|b| b.num_rows() > 0).map(|b| columns_of(b, &key)).collect::<Result<Vec<RecordBatch>>>()?;
    let Some(schema) = parts.first().map(|b| b.schema()) else { return Ok(()) };
    let all = datafusion::arrow::compute::concat_batches(&schema, &parts.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?)?;
    let mut freed = HashSet::new();
    for b in old.iter().filter(|b| b.num_rows() > 0) {
        freed.extend(key_texts(b, &key)?);
    }
    let texts = key_texts(&all, &key)?;
    let theirs = match in_txn {
        true => with_txn(|t| t.by_key.get(name).map(|by| by.kept(&texts))).flatten(),
        false => None,
    };
    let kept: Vec<Option<bool>> = texts.iter().enumerate().map(|(i, k)| if freed.contains(k) { Some(false) } else { theirs.as_ref().and_then(|t| t[i]) }).collect();
    crate::constraints::key_check_over(lake, name, stored, &all, &kept, false).await?;
    crate::change::moved_in_order(lake, name, stored, old, new, lake.visible()).await
}

/// What a transaction's statements know of who holds a value of one of a table's UNIQUEs (`unique_values`), kept from one to the
/// next: a look for each INSERT's cost several times the INSERT.
#[derive(Default)]
struct Unique {
    /// The rows it keeps and those it took away, by value, as a key's are. A row NULL in one of the columns is in neither: NULLs are distinct.
    own: ByKey,
    /// The table's columns that it reads: its own, or those its computed ones are worked out from (`over::reads`).
    reads: Vec<String>,
    /// The batches `own` was made of (`Changes::new`, `Changes::old`): the columns it reads of each, by which `follow` knows it again.
    new: Vec<RecordBatch>,
    old: Vec<RecordBatch>,
    /// `Txn::turned` as they were read.
    turned: u64,
    /// How many statements asked who holds their values in the table.
    asked: u64,
    /// The table's values by hash, once they were read (`held`), and the commit they are read up to. It may hold more than the table
    /// does (a row deleted since): one it has is looked for, one it hasn't is new.
    read: Option<(u64, HashSet<u64>)>,
}

/// As many rows' values are read in the time one look for a value takes (some milliseconds: a query is planned for it).
const LOOK: u64 = 25_000;

/// How many of a transaction's statements look for their values in memory (`constraints::held_at_hand`: some 0.1 ms) before it reads the
/// table's.
const AT_HAND: u64 = 64;

/// The most rows whose values a transaction keeps (`Unique::read`), some 16 MB of them: a look each is what a larger table costs.
const VALUES: u64 = 1_000_000;

fn value_hash(text: impl AsRef<str>) -> u64 { std::hash::BuildHasher::hash_one(&datafusion::common::hash_utils::RandomState::with_seed(0), text.as_ref()) }

/// `columns` of `b`, marked as the types `meta`'s table holds them as (a jsonb written before it was a key is one value in each of its
/// spellings), a UNIQUE's computed one worked out of them. One it hasn't, which the table got since its rows were kept, is NULL in each.
fn picked(b: &RecordBatch, columns: &[String], meta: &TableMeta) -> Result<RecordBatch> {
    use datafusion::arrow::datatypes::Field;
    let none = |c: &String| (Field::new(c, DataType::Utf8, true), datafusion::arrow::array::new_null_array(&DataType::Utf8, b.num_rows()));
    let of = |c: &String| Ok(crate::over::column(meta, b, c)?.unwrap_or_else(|| none(c)));
    let (fields, values): (Vec<Field>, Vec<ArrayRef>) = columns.iter().map(of).collect::<Result<Vec<_>>>()?.into_iter().unzip();
    meta.typed_rows(RecordBatch::try_new(Arc::new(Schema::new(fields)), values)?)
}

/// The rows of `b` that are NULL in no column.
pub(crate) fn valued(b: &RecordBatch) -> Result<RecordBatch> {
    if b.columns().iter().all(|c| c.null_count() == 0) {
        return Ok(b.clone());
    }
    let whole: BooleanArray = (0..b.num_rows()).map(|i| Some(b.columns().iter().all(|c| c.is_valid(i)))).collect();
    Ok(datafusion::arrow::compute::filter_record_batch(b, &whole)?)
}

impl Unique {
    fn on(columns: &[String], reads: &[String]) -> Unique { Unique { own: ByKey { key: columns.to_vec(), ..Default::default() }, reads: reads.to_vec(), ..Default::default() } }

    /// Makes `own` what `c` is now. A batch it was made of is known by its arrays and not read again: a statement adds one, a change of
    /// the transaction's own rows puts a smaller one in a batch's place (`drop_rows`), and ROLLBACK TO puts back those there were. The
    /// last two are counted (`turned`: `Txn::turned`): where neither came, only the batches after the last one known are looked at, so a
    /// transaction of 100,000 INSERTs doesn't compare each statement's batch at each.
    fn follow(&mut self, c: &Changes, turned: u64, meta: &TableMeta) -> Result<()> {
        let (columns, reads) = (self.own.key.clone(), self.reads.clone());
        let values = |b: &RecordBatch| valued(&picked(b, &columns, meta)?);
        let same = |was: &RecordBatch, b: &RecordBatch| reads.iter().zip(was.columns()).all(|(k, w)| b.column_by_name(k).is_some_and(|now| Arc::ptr_eq(now, w)));
        // (the last one is compared all the same: a table dropped and made again under its name begins afresh)
        let last = |was: &[RecordBatch], now: &[RecordBatch]| was.last().is_none_or(|w| now.get(was.len() - 1).is_some_and(|b| same(w, b)));
        let grown = self.turned == turned && last(&self.old, &c.old) && last(&self.new, &c.new);
        self.turned = turned;
        if !grown && (self.old.len() > c.old.len() || !self.old.iter().zip(&c.old).all(|(was, b)| same(was, b))) {
            (self.old, self.own.gone) = (vec![], HashSet::new());
        }
        for b in &c.old[self.old.len()..] {
            let b = picked(b, &reads, meta)?;
            self.own.taken(&values(&b)?)?;
            self.old.push(b);
        }
        for i in (if grown { self.new.len() } else { 0 })..self.new.len().max(c.new.len()) {
            let (was, now) = (self.new.get(i), c.new.get(i));
            if was.zip(now).is_some_and(|(was, now)| same(was, now)) {
                continue;
            }
            if let Some(was) = was {
                self.own.dropped(&values(was)?)?;
            }
            if let Some(now) = now {
                let now = picked(now, &reads, meta)?;
                self.own.added(&values(&now)?)?;
                match self.new.get_mut(i) {
                    Some(was) => *was = now,
                    None => self.new.push(now),
                }
            }
        }
        self.new.truncate(c.new.len());
        Ok(())
    }

    /// The first value of `rows` (`texts`: as `own` writes them) that a row of `table` holds, as the transaction has the table on this
    /// node's newest commit. The first statements look for theirs in the columns the node holds in memory. Where it can't, a small table's
    /// values are read at the first ask, and a larger one's once as many looks were made as reading them costs; then only the commits
    /// since are.
    async fn held(&mut self, lake: &Lake, table: &str, stored: &TableMeta, rows: &RecordBatch, texts: &[String]) -> Result<Option<String>> {
        self.asked += 1;
        // (a keyed COPY's rows stand in for the table's of their keys, whose values nobody read: the query below leaves those rows out)
        let copied = with_txn(|t| t.tables.get(table).is_some_and(|c| !c.loads.is_empty())).unwrap_or(false);
        if self.read.is_none() && self.asked < AT_HAND && !copied {
            if let Some(held) = crate::constraints::held_at_hand(lake, table, stored, &self.own.key, rows).await? {
                return Ok(held);
            }
        }
        let room = (self.asked * LOOK).min(VALUES);
        // (at each doubling: how many rows the log holds isn't known before they are read)
        if self.read.is_none() && self.asked.is_power_of_two() && crate::host::rows_of(stored) <= room {
            self.read = self.values(lake, table, stored, room).await?;
        }
        if let Some((upto, values)) = &mut self.read {
            let now = lake.visible();
            if now > *upto {
                for b in crate::query::tail(lake, table, *upto, Some(now), false).await? {
                    values.extend(key_texts(&valued(&picked(&b, &self.own.key, stored)?)?, &self.own.key)?.iter().map(value_hash));
                }
                *upto = now;
            }
            if !texts.iter().any(|t| values.contains(&value_hash(t))) {
                return Ok(None);
            }
        }
        let held = crate::constraints::held_of(lake, table, rows, &self.own.key, lake.visible(), true).await?;
        Ok(held.iter().position(|h| h == Some(true)).map(|i| crate::rules::keys::shown(rows.columns(), i)))
    }

    /// `table`'s values by hash (`read`), when it has no more than `room` rows. Those the transaction took away are among them: a
    /// ROLLBACK TO may put their rows back.
    async fn values(&self, lake: &Lake, table: &str, stored: &TableMeta, room: u64) -> Result<Option<(u64, HashSet<u64>)>> {
        let (upto, columns) = (lake.visible(), &self.own.key);
        let each = crate::over::in_table(columns).into_iter().zip(columns).map(|(e, c)| format!("{e} AS {}", crate::text::quoted(c))).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT {each} FROM {} LIMIT {}", crate::write::sql_name(table), room + 1);
        let ctx = crate::constraints::every_row(lake, &sql, upto).await?;
        let found = crate::engine::sql(&ctx, &sql).await?.collect().await?;
        if found.iter().map(|b| b.num_rows() as u64).sum::<u64>() > room {
            return Ok(None);
        }
        let mut values: HashSet<u64> = self.own.gone.iter().map(value_hash).collect();
        for b in &found {
            values.extend(key_texts(&valued(&picked(b, columns, stored)?)?, columns)?.iter().map(value_hash));
        }
        Ok(Some((upto, values)))
    }
}

/// A UNIQUE's values are checked at the statement that gives them, where Postgres checks them (a key's: `key_check_over`,
/// `moved_keys`), so a program that takes the refusal and goes on (ROLLBACK TO a SAVEPOINT) keeps its transaction. No two of the
/// statement's `new` rows may give one, nor may a row hold one that the transaction keeps or the table has now; one that the
/// statement's `old` rows had, or that the transaction took away, is free. COMMIT checks them again on the leader
/// (`constraints::check`): what another transaction gave at the same time is seen there alone. `stmt`: None, a COPY's rows, which
/// may give each.
async fn unique_values(lake: &Lake, name: &str, stored: &TableMeta, stmt: Option<&Stmt>, old: &[RecordBatch], new: &[RecordBatch]) -> Result<()> {
    let meta = stored.logical_ref();
    for c in meta.constraints.iter().filter(|c| c.is_checked_unique() && stmt.is_none_or(|s| gives(&meta, s, &c.columns, crate::over::reads(c)))) {
        let values = |b: &RecordBatch| picked(b, &c.columns, &meta).and_then(|b| valued(&b));
        let parts = new.iter().map(values).collect::<Result<Vec<_>>>()?;
        let Some(schema) = parts.iter().find(|b| b.num_rows() > 0).map(|b| b.schema()) else { continue }; // (NULL in each)
        let rows = datafusion::arrow::compute::concat_batches(&schema, &parts.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?)?;
        let refused = |value| Err(crate::rules::keys::violated(name, &c.name, &c.columns, value));
        if let Some(value) = crate::rules::keys::twice(&rows, &c.columns, &[])? {
            return refused(value);
        }
        let Ok(texts) = key_texts(&rows, &c.columns) else { continue }; // (a STRUCT has no text: COMMIT's check has them)
        let mut freed = HashSet::new();
        for b in old {
            freed.extend(key_texts(&values(b)?, &c.columns)?);
        }
        let place = (name.to_string(), c.name.clone());
        let known = with_txn(|t| {
            let (mut u, none) = (t.uniques.remove(&place).filter(|u| u.own.key == c.columns).unwrap_or_else(|| Unique::on(&c.columns, crate::over::reads(c))), Changes::default());
            u.follow(t.tables.get(name).unwrap_or(&none), t.turned, &meta).map(|()| u)
        });
        let Some(mut u) = known.transpose()? else { return Ok(()) };
        let kept: Vec<Option<bool>> = u.own.kept(&texts).into_iter().zip(&texts).map(|(k, t)| if freed.contains(t) { Some(false) } else { k }).collect();
        let held = match kept.iter().position(|k| *k == Some(true)) {
            Some(i) => Some(crate::rules::keys::shown(rows.columns(), i)),
            None => {
                let fresh = datafusion::arrow::compute::filter_record_batch(&rows, &BooleanArray::from(kept.iter().map(Option::is_none).collect::<Vec<_>>()))?;
                let texts: Vec<String> = texts.into_iter().zip(&kept).filter(|(_, k)| k.is_none()).map(|(t, _)| t).collect();
                match fresh.num_rows() {
                    0 => None,
                    _ => u.held(lake, name, stored, &fresh, &texts).await?,
                }
            }
        };
        with_txn(|t| t.uniques.insert(place, u));
        if let Some(value) = held {
            return refused(value);
        }
    }
    Ok(())
}

/// Locks the values a statement gives a table's UNIQUEs (`value_keys`) for its transaction, so two that give one new value wait for each
/// other as two that change one row do (ADR-174): once the first commits, the second is refused at its statement (23505), and it goes
/// on if the first rolled back. Whether it waited, so the values are to be looked for again. Where another holds one, the table is
/// asked first: a value that a committed row has is refused at once, whoever else asked for it.
async fn hold_values(l: &Locks<'_>, stored: &TableMeta, rules: &crate::rules::Table, stmt: &Stmt, old: &[RecordBatch], new: &[RecordBatch]) -> Result<bool> {
    let keys = value_keys(l.meta, rules, given(l.meta, stmt), old, new);
    if !l.locking || keys.is_empty() || keys.len() > LOCK_MAX {
        return Ok(false);
    }
    mark_locked(); // (set first, as `locks::passes` does)
    l.taken.store(true, Ordering::SeqCst);
    let asked = crate::locks::resources(l.name, &keys);
    match crate::locks::take_on(l.app, &l.owner, &asked, Some(Duration::ZERO), None).await {
        Err(e) if crate::codes::of(&e) == "55P03" => {}
        done => return done.map(|_| false),
    }
    unique_values(&l.app.lake, l.name, stored, Some(stmt), old, new).await?;
    crate::locks::take_on(l.app, &l.owner, &asked, l.wait, None).await?;
    Ok(true)
}

/// A merge table adds an inserted row to its key's rows as they are read (`TableMeta::merge`): a writer a filter on the
/// table's rows holds (a grant's, step 6 piece 5b) could add to the rows of a key it may not read, so its INSERT is
/// refused. Asked by a transaction's INSERT (`statement`) and by one outside a transaction (`write::on_node_listed`).
pub fn merges_unseen(name: &str, meta: &TableMeta, scope: &crate::rights::Scope) -> Result<()> {
    if !meta.merge.is_empty() && scope.rows(&crate::rights::Privilege::Select, name).is_some() {
        return Err(crate::codes::coded("42501", format!("permission denied: {name} is a merge table, whose rows add up by key as they're read, and a filter on its rows in a grant shows this user some of them only: a row it inserts could add to a key's it can't read")));
    }
    Ok(())
}

/// A statement's kept writes of a transaction: an INSERT's rows, an UPDATE's or DELETE's changes, all under the transaction's
/// own locks. Outside a transaction (none open) they are None: the statement goes to the leader.
/// An own table's write (I9t, `CREATE TABLE … USING iceberg`) in this session's open transaction `id`, `entry` being the table
/// as its statements read it (`stored_table`: at the metadata the transaction's last INSERT into it wrote, `own_in`, else the
/// lake's): an INSERT's rows written now into the table's folder as the next snapshot on top of that metadata
/// (`write_outside::own` with a base), and kept as the move of its pointer its COMMIT makes (`Pointed`), so its
/// statements read the new metadata (`own_in`) and everyone else the old. The rest is refused in `TableMeta::kept_elsewhere`'s
/// words: a TRUNCATE (a DELETE with no WHERE), an UPDATE, a DELETE … WHERE, a MERGE, and what an own INSERT outside a
/// transaction refuses (`write::own_refused`).
async fn own_kept(app: &crate::app::App, stmt: &Stmt, id: &str, by: &crate::auth::Principal, name: &str, entry: &Arc<TableMeta>) -> Result<Value> {
    let format = entry.kept_by().unwrap_or_default().to_string();
    let (names, query) = match stmt {
        Stmt::Insert(_, q) => (None, q),
        Stmt::InsertInto(_, names, q) => (Some(names.clone()), q),
        Stmt::Delete(_, None) => return Err(TableMeta::kept_elsewhere(name, &format, "a TRUNCATE of it in a transaction, or with other tables, isn't taken yet: TRUNCATE it alone, outside BEGIN … COMMIT")),
        _ => return Err(TableMeta::kept_elsewhere(name, &format, "only an INSERT into it is taken in a transaction yet")), // (UPDATE, DELETE … WHERE, MERGE)
    };
    if let Some(what) = crate::write::own_refused(app, name, true, by) {
        return Err(TableMeta::kept_elsewhere(name, &format, what));
    }
    let staged = with_txn(|t| t.kept.own.iter().any(|p| p.pointer.table == name)).unwrap_or(false); // (an INSERT of it wrote before: `entry` is at its metadata)
    if !staged {
        // (a leader from before `Commit::own` drops it unread and answers COMMIT: 12-14 audit H1)
        crate::write::raised(&app.lake, crate::format::OWN_TXNS, "an own table's INSERT in a transaction", "run the first such transaction through the leader").await?;
    }
    let base = entry.ext.as_ref().and_then(|s| s.urls.first()).cloned().with_context(|| format!("{name}: no metadata pointer"))?;
    let since = Instant::now(); // (before its files are written: `STAGED_FOR` counts from the first one)
    let out = crate::write_outside::own(app, name, names, Some(query.as_str()), &crate::log::auto_job(), &by.scope, Some(base.as_str())).await?;
    let to = out["staged"].as_str().with_context(|| format!("{name}: its INSERT staged no metadata"))?.to_string();
    let rows = out["rows"].as_u64().unwrap_or(0);
    let mut meta = (**entry).clone();
    if let Some(at) = meta.ext.as_mut().and_then(|s| s.urls.first_mut()) {
        *at = to.clone();
    }
    let meta = Arc::new(meta);
    // (kept as `keep` keeps rows: in the same transaction still, and not failed meanwhile)
    let n = crate::temp::here().context(NO_SESSION)?;
    let mut book = n.at.book.lock().unwrap();
    let t = book.txns.get_mut(&n.name).filter(|t| t.state == State::Open).context("no transaction in progress")?;
    still(t, id)?;
    if let Some(why) = &t.failed {
        return Err(aborted(why));
    }
    let raced = || crate::codes::coded("40001", format!("could not serialize the INSERT into {name}: another statement of this transaction wrote it, or rolled it back to a savepoint, while this one ran. Run it again"));
    match t.kept.own.iter_mut().find(|p| p.pointer.table == name) {
        Some(p) if staged && p.pointer.to == base => {
            p.pointer.to = to;
            p.meta = meta;
        }
        None if !staged => t.kept.own.push(Pointed { pointer: crate::adopt::Pointer { table: name.to_string(), job: made_by(id), from: base, to, columns: vec![], rows: None }, meta, since }),
        _ => return Err(raced()),
    }
    t.used = Instant::now();
    Ok(j!({"rows": rows, "updated": 0, "deleted": 0, "inserted": rows})) // (`tally`'s shape)
}

/// One statement in a transaction: `Some` when it ran there. Its first write that goes through names the transaction's author
/// (`first_author`); a failed one names none. None: no transaction is open, or none is any more (one of more rows than are
/// locked, sent with others and no BEGIN: `apart`), and the caller runs it as outside one.
pub fn statement<'a>(app: &'a crate::app::App, stmt: &'a Stmt, files: bool, by: &'a crate::auth::Principal) -> futures::future::BoxFuture<'a, Result<Option<Value>>> {
    Box::pin(async move {
        let out = statement_body(app, stmt, files, by).await?;
        if out.is_some() {
            first_author(|| by.author());
        }
        Ok(out)
    })
}

/// `statement`'s body, as its box polls it.
async fn statement_body(app: &crate::app::App, stmt: &Stmt, files: bool, by: &crate::auth::Principal) -> Result<Option<Value>> {
    let scope = &by.scope;
    // (every write comes here, whatever its text: a comment or a `WITH` in front of it doesn't get it past READ ONLY)
    // (the snapshot and the id are read together: a statement that outlives its transaction is refused at `keep`, ADR-067 §1)
    let Some((mut snapshot, id, rc)) = with_own(|t| (t.snapshot, t.id.clone(), t.level == Level::Committed))? else {
        return if default_read_only() { Err(read_only(word_of(stmt))) } else { Ok(None) };
    };
    writable(word_of(stmt))?;
    if once() {
        return Ok(None); // (DDL, and a CREATE TABLE … AS's steps, run at once: `ddl_at_once`)
    }
    if again() {
        return Ok(Some(j!({"duplicate": true})));
    }
    let lake = &app.lake;
    let (table, insert) = match stmt {
        Stmt::Insert(t, q) => (t.clone(), Some(q.clone())),
        Stmt::InsertInto(t, _, q) => (t.clone(), Some(q.clone())), // (its column list placed below, on the entry stored_table reads)
        Stmt::Update(..) | Stmt::Delete(..) | Stmt::Merge(_) => (stmt.table(), None),
        Stmt::Refused(code, why) => return Err(crate::codes::coded(*code, why.clone())), // (in its own words, in a transaction or out of one: 11-30 audit L11)
        Stmt::Invalid(why) => return Err(crate::write::unread(why)), // (as `run_listed` says it)
        _ => return Err(crate::codes::coded("0A000", format!("{}: not in a transaction (yet): run it outside one", stmt.table()))),
    };
    let (other, name) = crate::ddl::resolve(lake, &table).await?;
    ensure!(other.is_none(), crate::codes::coded("0A000", format!("{table} is an attached lake's: a transaction writes this lake's tables; write it after COMMIT")));
    if let Some(note) = renamed_first(app, &name).await? {
        crate::routines::heard(crate::answer::Notice::notice(note));
        snapshot = with_own(|t| t.snapshot)?.unwrap_or(snapshot); // (`caught_up`)
    }
    let stored = stored_table(lake, &name).await?;
    if stored.kept_by().is_some() {
        // (an own table's write, I9t: an INSERT's rows written now as its next metadata, its pointer moved at COMMIT: `own_kept`)
        return Box::pin(own_kept(app, stmt, &id, by, &name, &stored)).await.map(Some);
    }
    // (an INSERT's column list placed on the entry just read: `whole_rows` would resolve and read it again)
    let insert = match stmt {
        Stmt::InsertInto(t, names, q) => Some(crate::write::whole_rows_of(lake, t, &stored, names, q, None, scope).await?),
        _ => insert,
    };
    let meta = stored.logical_ref();
    refuse_change(lake, &name, &meta, stmt).await?;
    if insert.is_some() {
        merges_unseen(&name, &meta, scope)?;
    }
    // (a MERGE and an INSERT … ON CONFLICT lock their rows as an UPDATE does: a counter's upsert waits for the one holding it, as
    // Postgres's does. REPEATABLE READ's rows are held to its snapshot by its COMMIT's check)
    let taken = AtomicBool::new(false);
    // (more rows of a keyed table than are locked, sent with other statements and no BEGIN: held till their end, another writer's
    // change of one of them would refuse them all, where by itself it goes in at once. So it runs by itself: `apart`)
    // (one `narrow` runs by itself has a leader to go to with more rows than are locked: `Wide` goes out to who ran it)
    let narrow = NARROW.try_with(|_| ()).is_ok();
    let most = (!meta.key.is_empty() && (narrow || sent_together())).then_some(LOCK_MAX);
    let l = Locks { app, name: &name, meta: &meta, owner: id.clone(), txn: true, locking: rc, committed: rc, most, wait: lock_wait(), taken: &taken, scope };
    let inserts = insert.is_some();
    let writer = statement_writer(app, by, &name, &stored, stmt, inserts)?;
    let ((old, new, at, keys), found) = match insert {
        Some(query) => {
            let (rows, at, keys) = insert_rows(&l, &writer, &query, snapshot, files).await?;
            if most.is_some_and(|most| rows.rows().num_rows() > most) && keys.is_none() {
                apart(app).await?;
                return Ok(None);
            }
            if stored.key_checked() {
                // A plain INSERT's keys are checked at the statement, where Postgres checks them, so a SAVEPOINT can roll the
                // refusal back: a key this transaction's own rows hold is refused, one it took away is free (`ByKey`), and the
                // rest are looked up in the table as it is now. COMMIT checks them again (`write_changes`).
                let texts = key_texts(rows.rows(), &meta.key)?;
                let kept = with_txn(|t| t.by_key.get(&name).map(|by| by.kept(&texts))).flatten().unwrap_or_else(|| vec![None; texts.len()]);
                crate::constraints::key_check_over(lake, &name, &stored, rows.rows(), &kept, false).await?;
            }
            let (rows, found) = rows.into_parts();
            let keys = keys.or_else(|| meta.key.is_empty().then(Vec::new)); // (into a table without a key: it read no row of it)
            ((vec![], vec![rows], at, keys), found)
        }
        None => {
            let (changed, found) = match change(&l, &writer, &stored, stmt, snapshot, scope).await {
                Err(e) if !narrow && e.is::<crate::locks::Wide>() => { // (narrow: the error goes out, to the routing that sends it to its leader)
                    apart(app).await?;
                    return Ok(None);
                }
                out => out?,
            };
            // (new keys, at the statement that gives them, as Postgres checks them: a SAVEPOINT can roll it back)
            if stored.key_checked() {
                let brings = match stmt {
                    Stmt::Merge(m) => crate::change::may_hold_keys(lake, &name, &meta, m, snapshot, scope).await?,
                    _ => false,
                };
                if brings || sets_key(&meta, stmt) {
                    moved_keys(lake, &name, &stored, &changed.0, &changed.1, true).await?;
                } else if matches!(stmt, Stmt::Merge(m) if m.upsert().is_none()) {
                    crate::constraints::distinct_keys(&stored, &name, &changed.1)?;
                }
            }
            (changed, found)
        }
    };
    let waited = stored.enforced() && Box::pin(hold_values(&l, &stored, writer.rules(), stmt, &old, &new)).await?;
    // (where its refusal can be taken and the transaction go on: one of a statement's own, or a pipeline's, ends with it, and is checked there)
    if waited || stored.enforced() && with_txn(|t| !t.marks.is_empty() || (!t.alone && t.implicit.is_none())).unwrap_or(false) {
        Box::pin(unique_values(lake, &name, &stored, Some(stmt), &old, &new)).await?;
    }
    // (a key this transaction keeps names it too: its entry isn't marked before COMMIT, so `kept_for` says nothing yet)
    let held = stored.kept_for.is_some() || names(&name);
    // (an enforced FOREIGN KEY that names it says what its change does to the rows there: run below, once these rows are kept)
    let acts = held && !empties() && Box::pin(crate::links::acting(lake, &name, &stored, &old, &new)).await?;
    // (an enforced FOREIGN KEY's parent: a row or key it takes away is refused here, as Postgres refuses it, so a SAVEPOINT can take it back)
    if !acts && held && !empties() && with_txn(|t| !t.marks.is_empty() || (!t.alone && t.implicit.is_none())).unwrap_or(false) {
        Box::pin(crate::links::after(lake, &name, &stored, &old, &new)).await?;
    }
    unwritten(&name, &old)?;
    crate::returning::wrote(&old, &new).await?; // (before anything of it is kept: an item that fails on a row refuses it whole)
    kept_found(&name, &id, found)?; // (its checks' counts and rows left out, with its rows)
    let bytes = |rows: &[RecordBatch]| rows.iter().map(RecordBatch::get_array_memory_size).sum::<usize>();
    let adds = matches!(stmt, Stmt::Insert(..) | Stmt::InsertInto(..) | Stmt::Merge(_));
    with_own(|t| {
        if let Some(i) = &mut t.implicit {
            i.held += bytes(&old) + bytes(&new);
        }
        if adds { insert_room(t, bytes(&new), || crate::store::memory_limit() / 4) } else { Ok(()) }
    })?
    .transpose()?;
    let out = tally(&old, &new);
    let chose = !inserts && new.iter().any(|b| b.num_rows() > 0) && own_in(lake, &name).is_none();
    let kept = acts.then(|| (old.clone(), new.clone()));
    keep(&name, &stored, old, new, writer.rules(), at, keys, &id)?;
    if chose {
        // (a MERGE that only inserts chose its rows by the table's too, so they go into no other that takes its name: `Reads::of`)
        with_txn(|t| {
            t.reads.entry(name.clone()).or_default().of.get_or_insert_with(|| Read::of(&name, &stored));
        });
    }
    // (the actions of the FOREIGN KEYs that name it, in this transaction and this statement's commit: the rows above are kept, so
    // `DELETE 1` answers for its own rows only, whatever went with them, and a failed action fails the statement whole)
    if let Some((old, new)) = kept {
        if let Err(e) = Box::pin(crate::links::follow(app, &name, &stored, old, new, &id, by)).await {
            failed(&crate::codes::told(&e, false)); // (its own rows are kept by now: the transaction can't go on but from a savepoint, which has none of them)
            return Err(e);
        }
    }
    Ok(Some(out))
}

/// An autocommitted statement's job, and whether it may have been sent before: its client `named` it. (One made here for a
/// statement sent with none is new, and no catalog read is spent looking for its mark.)
#[derive(Clone, Copy)]
pub struct Job<'a> {
    pub id: &'a str,
    pub named: bool,
}

impl Job<'_> {
    /// Is its append in already (`write::sent`)?
    async fn sent(self, lake: &Lake) -> Result<bool> { Ok(self.named && crate::write::sent(lake, self.id).await?) }
}

/// A keyed table's UPDATE or DELETE, or a plain INSERT into a table whose key is checked, outside a transaction (ADR-067 §7):
/// a transaction of its own that is this one statement, READ COMMITTED. Its rows are worked out and their keys locked under an
/// owner of its own (`auto-…`, never a session's transaction), and worked out again if they moved; then its change is appended
/// through the log. Its locks are held while the append is in flight, and go with its answer (`Hold`), or with their lease when no
/// answer came; the table is registered as appending meanwhile, so a writer closing it (`locks::close`) waits for the append. It
/// takes no lake lock and no session state. The producer is the job's (`sql:{job}`), so a retried one is a duplicate. A MERGE
/// comes here only as an upsert by its keys (`change::Merge::point_upsert`), and what may give an enforced UNIQUE a
/// value doesn't (`gives_unique`, `write::changes`, `write::run_listed`). An UPDATE or DELETE of more rows than locks are taken for writes nothing here
/// (`locks::Wide`): its caller sends it to its leader.
///
/// Its rows are made for the table it read: into another that took the name since (a SWAP, a RENAME, a DROP and CREATE) the log
/// takes none of them (`Src::for_table`, invariant 552), nor by columns, checks or views the table no longer has. Refused so, nothing
/// was written, and it runs again on the table as it is now, `TRIES` times at most: an INSERT, whose values were put in their
/// columns before it came here, only while the table would fill them alike (`TableMeta::fills_as`).
pub async fn autocommit(app: &crate::app::App, stmt: &Stmt, job: Job<'_>, by: &crate::auth::Principal) -> Result<Value> {
    const TRIES: usize = 3;
    let mut tries = 1;
    let mut met = 0; // (the times its rows came after their keys were looked up: from the first, its leader lands them)
    loop {
        let owner = format!("auto-{}", uuid::Uuid::new_v4().simple());
        let taken = AtomicBool::new(false);
        let mut hold = Hold::new((Arc::downgrade(&app.lake), leader_of(app), owner.clone()));
        let out = autocommit_as(app, stmt, job, &owner, &taken, &mut hold, by, met > 0).await;
        // (after its append's answer, or its refusal: its locks go only if it took any, and a dropped statement's went on the drop)
        hold.finish(taken.load(Ordering::SeqCst));
        let (why, was) = match out? {
            Tried::Done(answer) => return Ok(answer),
            Tried::Met if tries == TRIES => return Err(crate::locks::Wide.into()), // (its leader carries it out: `write::by_leader`)
            Tried::Met => {
                // (rows came in after its keys were looked up, and it wrote none: looked up again, as a refusal's is)
                crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
                crate::write::seen_here(app).await;
                tries += 1;
                met += 1;
                continue;
            }
            // (a UNIQUE that came since, or a leader from before that takes no such rows: it carries the change out)
            Tried::Refused(_, was) if was.enforced() => return Err(crate::locks::Wide.into()),
            Tried::Refused(why, was) => (why, was),
        };
        crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
        crate::write::seen_here(app).await; // (a node that hadn't seen its leader's DDL yet has it now)
        let stands = !matches!(stmt, Stmt::Insert(..)) || app.lake.cat.meta(&table_key(&stmt.table())).await?.is_some_and(|m| m.fills_as(&was));
        if tries == TRIES || !stands {
            return Err(why);
        }
        tries += 1;
    }
}

/// How one run of an autocommitted write ended (`autocommit`).
enum Tried {
    /// Written, in already, or nothing to write: its answer.
    Done(Value),
    /// The log took none of its rows: the table they were made for isn't as it was (40001). Why, and the table as it was.
    Refused(anyhow::Error, Arc<TableMeta>),
    /// The log took none of its rows: rows came into their keys' table after the keys were looked up (`Ack::met`). Looked up again.
    Met,
}

/// Appends an autocommitted write's rows, made for `stored`, once: its answer `out`, unless its job was in already. `keys` is when
/// its keys were looked up (`Src::keys`): rows that came in after it meet the write (`Tried::Met`).
#[allow(clippy::too_many_arguments)]
async fn append_once(app: &crate::app::App, writer: &Arc<crate::writer::Writer>, stored: &Arc<TableMeta>, rows: crate::rules::Shaped, job: Job<'_>, hold: &mut Hold, out: Value, keys: Option<crate::log::Looked>) -> Result<Tried> {
    pause_for_tests().await;
    let src = crate::log::Src { producer: format!("sql:{}", job.id), seq: 1, prev: None, door: false, for_table: stored.whose(), by: None, keys };
    // (a UNIQUE that came while it waited for its rows' locks, or a view of a table with one: the rows are the leader's to check, which
    // closes the table first (`constraints::append`) and would wait there for this very write)
    if let Some(m) = app.lake.cat.meta(&table_key(writer.table())).await?.filter(|m| m.enforced() && crate::log::checked_there(m, &src)) {
        return Ok(Tried::Refused(crate::codes::coded("40001", "could not serialize access: the table's rules changed while its rows were worked out"), m));
    }
    // (from here its locks go with its answer, not before: the next writer must see this append)
    let writer = writer.clone();
    let owner = hold.owner().filter(|_| !src.keys.is_some_and(|k| k.unlocked)); // (its rows' locks are all its own: `Part::locked`)
    let sent = hold.append(&app.lake.node, crate::log::locked_by(owner, async move { writer.queue(rows, src).await?.ack.await }));
    match sent.await {
        Ok(ack) if ack.met => Ok(Tried::Met),
        Ok(ack) => Ok(Tried::Done(if ack.duplicate { j!({"duplicate": true}) } else { out })),
        Err(e) if crate::codes::of(&e) == "40001" && !crate::log::unanswered(&e) => Ok(Tried::Refused(e, stored.clone())),
        Err(e) => Err(e),
    }
}

#[allow(clippy::too_many_arguments)]
async fn autocommit_as(app: &crate::app::App, stmt: &Stmt, job: Job<'_>, owner: &str, taken: &AtomicBool, hold: &mut Hold, by: &crate::auth::Principal, alone: bool) -> Result<Tried> {
    let (lake, scope) = (&app.lake, &by.scope);
    // (a job whose append is in is a duplicate, found before anything is worked out: an INSERT would meet its own keys, a
    // DELETE find no row and say 0, and a table changed since refuse what is done: `change::run`)
    if job.sent(lake).await? {
        return Ok(Tried::Done(j!({"duplicate": true})));
    }
    if matches!(stmt, Stmt::Insert(..)) {
        return insert_as(app, stmt, job, owner, taken, hold, by, alone).await;
    }
    let name = stmt.table();
    let stored = stored_table(lake, &name).await?;
    let (meta, uniques) = (stored.logical_ref(), stored.uniques());
    // (a key came to name the table since this was routed: its leader's, which looks for the rows that name it. So is one that may
    // give a UNIQUE a value, and one that met rows no lock held)
    if crate::links::takes(&stored, stmt) || uniques != 0 && (alone || gives_unique(&meta, stmt)) {
        return Err(crate::locks::Wide.into());
    }
    // (an upsert by its keys, or a change that brings its rows, is checked as `change::run` checks a MERGE: its view refused by that name,
    // and what follows the table asked once its rows are known, `change::run`'s order)
    let (merge, upsert) = (matches!(stmt, Stmt::Merge(_)), matches!(stmt, Stmt::Merge(m) if m.upsert().is_some()));
    if merge {
        ensure!(lake.cat.get::<crate::views::View>(&crate::views::view_key(&name)).await?.is_none(), "{name} is a view's: change the table it follows");
    } else {
        refuse_change(lake, &name, &meta, stmt).await?;
        crate::views::can_follow(lake, &name).await?;
        if let Some(v) = crate::views::filling(lake, &name).await? {
            return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {name}'s rows")));
        }
    }
    let l = Locks { app, name: &name, meta: &meta, owner: owner.to_string(), txn: false, locking: true, committed: true, most: Some(LOCK_MAX), wait: lock_wait(), taken, scope };
    let writer = Arc::new(statement_writer(app, by, &name, &stored, stmt, false)?);
    // (where views kept from each change follow the table (`TableMeta::taken_back`), its change goes to the leader (`write::changes_in`);
    // one this node worked out before it saw them is routed there as it is queued (`log::routed`), or refused as stale, so the views
    // are handed the rows it replaces either way)
    let ((old, new, at, _), found) = change(&l, &writer, &stored, stmt, lake.visible(), scope).await?;
    if stored.key_checked() && sets_key(&meta, stmt) {
        moved_keys(lake, &name, &stored, &old, &new, false).await?; // (under its locks, which its new keys are too)
    }
    if merge {
        if old.iter().any(|b| b.num_rows() > 0) {
            crate::views::can_follow(lake, &name).await?;
            if let Some(v) = crate::views::filling(lake, &name).await? {
                return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {name}'s rows: change them once it is (in a moment)")));
            }
        }
        // (the lock's grant brought the job's own append in, if it landed while this waited: as `insert_as` checks it)
        if job.sent(lake).await? {
            return Ok(Tried::Done(j!({"duplicate": true})));
        }
    }
    crate::returning::wrote(&old, &new).await?;
    let out = tally(&old, &new);
    // (the new rows `change` shaped for the table's rules, which these are: the markers go through them too, `rules::with_markers`)
    let rules = stored.rules()?;
    let Some(rows) = crate::change::upserts_shaped(&stored, &rules, &old, &new, found)? else {
        if job.sent(lake).await? {
            return Ok(Tried::Done(j!({"duplicate": true}))); // (it landed while this waited for its locks: that is why no row matches)
        }
        // (no row matched: a MERGE's answer is `change::run`'s, which has no counts; an UPDATE or DELETE's has them)
        return Ok(Tried::Done(if merge { j!({"rows": 0}) } else { j!({"rows": 0, "updated": 0, "deleted": 0, "inserted": 0}) }));
    };
    // (a keyed table's key change or upsert: its keys were looked up as of the commit its rows were worked out from, under
    // its locks, which hold the keys it writes; rows of the table after that meet it)
    // (and one of a table with a UNIQUE says that it gives none a value, so nothing is looked for: ADR-187)
    let keys = (uniques != 0 || stored.key_checked() && (upsert || sets_key(&meta, stmt))).then_some(crate::log::Looked { at, unlocked: false, alone, uniques });
    append_once(app, &writer, &stored, rows, job, hold, out, keys).await
}

/// A plain INSERT outside a transaction (`autocommit`). Its rows are worked out and their keys locked as an UPDATE's are, so two
/// nodes inserting one new key at once wait for each other, and the second is refused (23505) once the first has committed. An
/// INSERT takes rows back from no one, so none of an UPDATE's or DELETE's checks apply (`refuse_change`,
/// `views::can_follow`, `views::filling`). `key_check` runs after the keys are looked up, and the keys' look is as of a commit
/// (`Looked::at`, taken before `key_check` reads the table): the leader refuses the rows if a commit after it wrote one of their
/// keys (`Tried::Met`). Over `LOCK_MAX` keys no lock is taken, so such rows are sent again, each time with the keys looked up
/// again (`written_since`). Once met, they are sent `alone`: their leader
/// looks the keys up and lands the rows itself, under a hold of the table's other appends and without the lake's lock (`constraints::landed_alone`,
/// invariant 561), so what holds that lock (a tiering pass that is behind, a COMMIT) delays nothing. Met more than four times, the statement goes to its leader
/// (`locks::Wide`).
#[allow(clippy::too_many_arguments)]
async fn insert_as(app: &crate::app::App, stmt: &Stmt, job: Job<'_>, owner: &str, taken: &AtomicBool, hold: &mut Hold, by: &crate::auth::Principal, alone: bool) -> Result<Tried> {
    let (lake, scope) = (&app.lake, &by.scope);
    let name = stmt.table();
    let stored = stored_table(lake, &name).await?;
    let meta = stored.logical_ref();
    let Stmt::Insert(_, sql) = stmt else { bail!("not an INSERT") };
    if stored.enforced() {
        return Err(crate::locks::Wide.into()); // (a UNIQUE came since this was routed)
    }
    let files = crate::change::FILES.try_with(|f| *f).unwrap_or(false);
    let l = Locks { app, name: &name, meta: &meta, owner: owner.to_string(), txn: false, locking: true, committed: true, most: None, wait: lock_wait(), taken, scope };
    let writer = Arc::new(statement_writer(app, by, &name, &stored, stmt, true)?);
    let (rows, _, locked) = insert_rows(&l, &writer, sql, lake.visible(), files).await?;
    // (the keys are looked up as of this commit, which is read before `key_check` reads the table: a commit after it that wrote
    // one of the keys is found by the leader, `Ack::met`. Over `LOCK_MAX` keys nothing is locked: `unlocked`)
    let mut looked = crate::log::Looked { at: lake.visible(), unlocked: locked.is_none(), alone, uniques: 0 };
    // (the lock's grant brought this node up to its leader's commit, so a retry whose append landed while it waited is seen
    // here: the check before the locks can't see it, and the key check would meet the job's own rows)
    if job.sent(lake).await? {
        return Ok(Tried::Done(j!({"duplicate": true})));
    }
    crate::constraints::key_check(lake, &name, &stored, None, rows.rows(), false).await?; // (under the locks: the rows the other writer committed are here)
    crate::returning::wrote(&[], std::slice::from_ref(rows.rows())).await?;
    let n = rows.rows().num_rows();
    let mut met = 0;
    loop {
        // (no rows, no keys: an INSERT … WHERE NOT EXISTS that finds nothing new meets no one)
        match append_once(app, &writer, &stored, rows.clone(), job, hold, j!({"rows": n}), (n > 0).then_some(looked)).await? {
            Tried::Met if !looked.unlocked => return Ok(Tried::Met), // (under its locks: `autocommit` runs it again, as a refusal)
            Tried::Met if met == 4 => return Err(crate::locks::Wide.into()),
            Tried::Met => met += 1,
            done => return Ok(done),
        }
        crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
        // (its rows are the same, as they were worked out: only the keys are looked up again, and the rows are sent again with them.
        // From here on its leader looks the keys up, as of the same commit, and lands the rows itself, `constraints::landed_alone`,
        // without the lake's lock. Met there, a row that came since has one of the keys, or the log no longer says: looked up here)
        if !std::mem::replace(&mut looked.alone, true) {
            continue;
        }
        crate::write::seen_here(app).await; // (the commits that came in are here)
        if job.sent(lake).await? {
            return Ok(Tried::Done(j!({"duplicate": true})));
        }
        let now = lake.visible();
        if written_since(lake, &name, &meta, looked.at, std::iter::once(rows.rows())).await? || !log_since(lake, &name, looked.at).await? {
            crate::constraints::key_check(lake, &name, &stored, None, rows.rows(), false).await?;
        }
        looked.at = now;
    }
}

/// The test hook `PONDRA_TEST_AUTOCOMMIT_PAUSE_MS` (read once): an autocommitted write waits this long after it works its rows
/// out, with its locks held and its table registered as appending (`tools/harness.py autocommit`'s gate check).
static PAUSE: LazyLock<Option<Duration>> = LazyLock::new(|| crate::env::parse::<u64>("PONDRA_TEST_AUTOCOMMIT_PAUSE_MS").map(Duration::from_millis));

async fn pause_for_tests() {
    if let Some(pause) = *PAUSE {
        tokio::time::sleep(pause).await;
    }
}

/// Takes the rows whose ids are `mine` (the transaction's own rows a statement replaces) out of the kept batches `new`. A batch that
/// loses rows is replaced by its rows as they are kept, and `by` follows it (`ByKey::shrunk`); a batch with none of them is left as it is.
fn drop_rows(new: &mut [RecordBatch], mine: &HashSet<i64>, mut by: Option<&mut ByKey>) -> Result<()> {
    for b in new.iter_mut().filter(|b| b.num_rows() > 0) {
        let ids = b.column_by_name(crate::text::ROW_ID).context("new rows' ids")?.as_primitive::<Int64Type>().clone();
        if !ids.iter().flatten().any(|i| mine.contains(&i)) {
            continue;
        }
        let keep = BooleanArray::from(ids.iter().map(|id| Some(!id.is_some_and(|i| mine.contains(&i)))).collect::<Vec<_>>());
        let filtered = datafusion::arrow::compute::filter_record_batch(b, &keep)?;
        if filtered.num_rows() < b.num_rows() {
            if let Some(by) = by.as_deref_mut() {
                by.shrunk(b, &filtered)?;
            }
            *b = filtered;
        }
    }
    Ok(())
}

/// Keeps a statement's writes in its transaction. A statement that outlived its transaction (the id it captured is not the
/// open one's) is refused (25000), never written into the next one (ADR-067 §1).
/// `stored`: the table as the statement read it. `made_for`: the rules `new` was shaped for.
#[allow(clippy::too_many_arguments)]
fn keep(table: &str, stored: &TableMeta, old: Vec<RecordBatch>, new: Vec<RecordBatch>, made_for: &Arc<crate::rules::Table>, at: u64, keys: Option<Keys>, id: &str) -> Result<()> {
    let n = crate::temp::here().context(NO_SESSION)?; // (the request's node's sessions: its transactions)
    let mut book = n.at.book.lock().unwrap();
    let t = book.txns.get_mut(&n.name).filter(|t| t.state == State::Open).context("no transaction in progress")?;
    still(t, id)?;
    renamed_unwritten(t, table)?;
    if let Some(why) = &t.failed {
        // (another statement of it failed while this one ran, as an older one whose lock wait this one's took over does:
        // `locks::Table::ask`. Its rows go nowhere, and its client is told so now, not at COMMIT)
        return Err(aborted(why));
    }
    let c = t.tables.entry(table.to_string()).or_default();
    c.written = true;
    c.filled &= old.iter().chain(&new).all(|b| b.num_rows() == 0);
    c.placed.extend(crate::log::placed_for(table)); // (an INSERT without a column list: the order this node put its values by)
    shaped(c, made_for);
    let mut by = (!stored.key.is_empty()).then(|| t.by_key.entry(table.to_string()).or_insert_with(|| ByKey { key: stored.sql_key(), ..Default::default() }));
    let reads = t.reads.entry(table.to_string()).or_default();
    // (a statement that took no locks, one that found no row or any on an enforced UNIQUE, read the rows it changed at `at` all
    // the same: each is noted by itself. The table's floor, taken for these too, held a row that a later statement read and
    // locked to this one's point, a false 40001: 12-22)
    let keys = match keys {
        None if old.iter().chain(&new).map(RecordBatch::num_rows).sum::<usize>() <= LOCK_MAX => Some(write_keys(&stored.logical_ref(), &old, &new)?),
        keys => keys,
    };
    note(reads, keys, at, Some(&*c), by.as_deref()); // (before its rows join the transaction's: `note` asks which were there)
    let mut mine = HashSet::new(); // (rows of its own it replaces: no `_version`)
    for b in old.iter().filter(|b| b.num_rows() > 0) {
        let ids = b.column_by_name(crate::text::ROW_ID).context("old rows' ids")?.as_primitive::<Int64Type>();
        let versions = b.column_by_name(crate::text::VERSION).context("old rows' versions")?;
        let theirs = BooleanArray::from((0..b.num_rows()).map(|i| Some(versions.is_valid(i))).collect::<Vec<_>>());
        mine.extend((0..b.num_rows()).filter(|&i| !versions.is_valid(i)).map(|i| ids.value(i)));
        let taken = datafusion::arrow::compute::filter_record_batch(b, &theirs)?;
        if let Some(by) = by.as_mut() {
            by.taken(&taken)?;
            by.dropped(&datafusion::arrow::compute::filter_record_batch(b, &datafusion::arrow::compute::not(&theirs)?)?)?;
        }
        if taken.num_rows() > 0 {
            reads.of.get_or_insert_with(|| Read::of(table, stored));
        }
        c.old.push(taken);
    }
    if !mine.is_empty() {
        t.turned += 1;
        drop_rows(&mut c.new, &mine, by.as_deref_mut())?;
    }
    for b in new {
        add_rows(&mut t.next, c, by.as_deref_mut().map(|by| (by, None)), b, made_for)?;
    }
    t.used = Instant::now();
    Ok(())
}

/// Keeps new rows `b` (shaped for `made_for`) in a table's changes `c`: each new row takes a temporary id from `next`, which
/// the commit stamps a real one over; a new version keeps its own. `by`: the table's keys, for a keyed table, and the rows'
/// keys' texts when they were made already.
fn add_rows(next: &mut i64, c: &mut Changes, by: Option<(&mut ByKey, Option<Vec<String>>)>, b: RecordBatch, made_for: &Arc<crate::rules::Table>) -> Result<()> {
    if b.num_rows() == 0 {
        return Ok(());
    }
    let given = b.column_by_name(crate::text::ROW_ID).map(|c| datafusion::arrow::compute::cast(c, &DataType::Int64)).transpose()?;
    let mut ids = Vec::with_capacity(b.num_rows());
    for i in 0..b.num_rows() {
        ids.push(match &given {
            Some(g) if g.is_valid(i) => g.as_primitive::<Int64Type>().value(i),
            _ => {
                *next -= 1; // (a temporary id: the commit stamps the real one)
                *next + 1
            }
        });
    }
    let kept = set(&b, crate::text::ROW_ID, Arc::new(Int64Array::from(ids)))?;
    match by {
        Some((by, Some(texts))) => by.add(&kept, texts),
        Some((by, None)) => by.added(&kept)?,
        None => {}
    }
    c.new.push(kept);
    c.made_for.and(made_for);
    Ok(())
}

/// Records what a transaction read of a table's rows (`Reads`, ADR-067 §6): each of `keys` at `at`, or for more rows than are
/// named (`keys` None), the table's floor. A key keeps its earliest point, so a lock taken after an unlocked read doesn't
/// move the point up past it: with a floor, a row the transaction changed already (`c`, a keyed table's `by`: as they are
/// before this statement's) was read at the floor, and any other only now.
fn note(r: &mut Reads, keys: Option<Keys>, at: u64, c: Option<&Changes>, by: Option<&ByKey>) {
    let Some(keys) = keys else {
        r.floor = Some(r.floor.map_or(at, |f| f.min(at)));
        return;
    };
    // (a table without a key: which of these rows the transaction took away before. They are looked for in the ids it keeps, no
    // text made of those: after a DELETE of millions this runs at each statement, under the book's lock)
    let mut taken = HashSet::new();
    if let (Some(_), None, Some(c)) = (r.floor, by, c) {
        let mut asked: Vec<i64> = keys.iter().filter(|k| !r.keys.contains_key(*k)).filter_map(|k| k[0].parse().ok()).collect();
        asked.sort_unstable();
        for ids in c.old.iter().filter(|_| !asked.is_empty()).filter_map(|b| b.column_by_name(crate::text::ROW_ID)) {
            taken.extend(ids.as_primitive::<Int64Type>().iter().flatten().filter(|i| asked.binary_search(i).is_ok()).map(|i| i.to_string()));
        }
    }
    let changed = |k: &[String]| {
        (by.is_none() && k.len() > 1) // (a conflict target's value, as a row id's key is one part: which rows held it isn't kept, so it takes the floor)
            || match by {
                Some(by) => by.kept(&[k.join(KEY_SEP)])[0].is_some(),
                None => taken.contains(&k[0]),
            }
    };
    for k in keys {
        let earlier = r.keys.get(&k).copied().or_else(|| r.floor.filter(|_| changed(&k))).map_or(at, |p| p.min(at));
        r.keys.insert(k, earlier);
    }
}

/// Records the rows a locking read locked (`lock_select`) as read at `at`, for the commit's check; the read point moves up
/// to `at` (READ COMMITTED: the statement reads what its locks were granted at).
fn read_keys(table: &str, keys: Keys, at: u64) {
    with_txn(|t| {
        note(t.reads.entry(table.to_string()).or_default(), Some(keys), at, t.tables.get(table), t.by_key.get(table));
        if t.level == Level::Committed {
            t.snapshot = t.snapshot.max(at); // (REPEATABLE READ keeps the snapshot BEGIN saw)
        }
        t.used = Instant::now();
    });
}

/// `b` with column `name` set to `column` (added at the end if it has none).
fn set(b: &RecordBatch, name: &str, column: ArrayRef) -> Result<RecordBatch> {
    use datafusion::arrow::datatypes::Field;
    let (mut fields, mut columns) = (b.schema().fields().to_vec(), b.columns().to_vec());
    match b.schema().index_of(name) {
        Ok(i) => columns[i] = column,
        Err(_) => {
            fields.push(Arc::new(Field::new(name, column.data_type().clone(), true)));
            columns.push(column);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// New rows' temporary ids taken off (the commit stamps real ones); new versions keep theirs.
fn fresh(new: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    new.into_iter()
        .filter(|b| b.num_rows() > 0)
        .map(|b| {
            let ids = b.column_by_name(crate::text::ROW_ID).context("ids")?.as_primitive::<Int64Type>().clone();
            set(&b, crate::text::ROW_ID, Arc::new(ids.iter().map(|i| i.filter(|i| *i >= 0)).collect::<Int64Array>()))
        })
        .collect()
}

/// `base` (`table` as of the snapshot, with its system columns) with the transaction's writes over it: without the rows it
/// replaced (by `_row_id`; a keyed table's, by key), with the rows it added. `sys`: the query names a system column (else
/// they are left out, as `SELECT *` leaves them).
pub fn overlaid(ctx: &datafusion::prelude::SessionContext, table: &str, key: &[String], base: Arc<dyn datafusion::catalog::TableProvider>, sys: bool) -> Result<Arc<dyn datafusion::catalog::TableProvider>> {
    use datafusion::prelude::*;
    let kept = |t: &Txn| t.by_key.get(table).map(|by| by.live.keys().chain(&by.gone).cloned().collect::<HashSet<String>>()).unwrap_or_default();
    let Some((c, keys)) = with_txn(|t| t.tables.get(table).map(|c| (c.clone(), kept(t)))).flatten() else { return Ok(base) };
    let schema = base.schema();
    let mut df = ctx.read_table(base)?;
    let ids: Vec<Expr> = c.old.iter().chain(&c.new).filter_map(|b| b.column_by_name(crate::text::ROW_ID)).flat_map(|c| c.as_primitive::<Int64Type>().iter().flatten().filter(|i| *i >= 0).collect::<Vec<_>>()).map(lit).collect();
    if !ids.is_empty() {
        df = df.filter(not(col(crate::text::ROW_ID).in_list(ids, false)))?;
    }
    if !key.is_empty() {
        // (a keyed table's row is its key's: an INSERT of a key there replaces it. One IN list over the key as text, not an
        // OR per key: a transaction that changed 12,000 keys made an expression 12,000 deep, and planning it overflowed the
        // stack and took the node down. A key of several columns joins them with KEY_SEP (\u{1}), which no key's text holds in practice)
        // (the kept rows' keys, `ByKey`: as `key_texts` writes them)
        if !keys.is_empty() {
            let one = |k: &String| match schema.field_with_name(k).is_ok_and(|f| crate::engine::bytes(f.data_type())) {
                true => datafusion::functions::expr_fn::encode(ident(k), lit("hex")), // (as `key_columns` writes a bytea)
                false => cast(ident(k), DataType::Utf8),
            };
            let text = match key {
                [k] => one(k),
                _ => datafusion::functions::expr_fn::concat_ws(lit(KEY_SEP), key.iter().map(one).collect()),
            };
            df = df.filter(not(text.in_list(keys.into_iter().map(lit).collect(), false)))?;
        }
    }
    if !c.new.is_empty() {
        let rows = c.new.iter().map(|b| crate::query::conform(b, &schema)).collect::<Result<Vec<_>>>()?;
        df = df.union(ctx.read_table(Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![rows])?))?)?;
    }
    if !sys {
        let shown: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).filter(|n| !crate::text::NAMES.contains(&n.as_str())).collect();
        df = df.select_columns(&shown.iter().map(String::as_str).collect::<Vec<_>>())?;
    }
    Ok(df.into_view())
}

/// Each row's key as one text: its columns' (`keys_of`) joined by KEY_SEP. The overlay's IN list, `ByKey` and a plain
/// INSERT's check (`constraints::key_check`) name a key so.
/// Made straight into one text a row (a key of one column: its text), not a list joined, so a COPY's 50,000 keys take one
/// allocation each.
pub(crate) fn key_texts(b: &RecordBatch, key: &[String]) -> Result<Vec<String>> {
    let cols = key_columns(b, key)?;
    let cols: Vec<_> = cols.iter().map(|c| c.as_string::<i32>()).collect();
    Ok((0..b.num_rows())
        .map(|i| match cols.as_slice() {
            [c] => c.value(i).to_string(),
            cols => {
                let mut text = String::with_capacity(cols.iter().map(|c| c.value(i).len() + 1).sum());
                for (n, c) in cols.iter().enumerate() {
                    if n > 0 {
                        text.push_str(KEY_SEP);
                    }
                    text.push_str(c.value(i));
                }
                text
            }
        })
        .collect())
}

/// Each row's key, as text.
fn keys_of(b: &RecordBatch, key: &[String]) -> Result<Keys> {
    let cols = key_columns(b, key)?;
    Ok((0..b.num_rows()).map(|i| cols.iter().map(|c| c.as_string::<i32>().value(i).to_string()).collect()).collect())
}

/// A batch's key columns as text (`key_column`).
fn key_columns(b: &RecordBatch, key: &[String]) -> Result<Vec<ArrayRef>> {
    let at = |k: &String| b.schema().index_of(k).with_context(|| format!("no key column {k}"));
    key.iter().map(|k| key_column(b, at(k)?)).collect()
}

/// A batch's column `i`, one of a key, as text: one key as `=` has it, -0.0 as 0.0 and a jsonb by its value (`sql_order::one_spelling`,
/// by its own field), and a bytea in hex: a cast reads its bytes as UTF-8, and made one NULL of every key that isn't.
fn key_column(b: &RecordBatch, i: usize) -> Result<ArrayRef> {
    let c = crate::sql_order::one_spelling(b.schema().field(i), b.column(i))?;
    if !crate::engine::bytes(c.data_type()) {
        return Ok(datafusion::arrow::compute::cast(&c, &DataType::Utf8)?);
    }
    let options = Default::default();
    let hex = datafusion::arrow::util::display::ArrayFormatter::try_new(c.as_ref(), &options)?;
    Ok(Arc::new((0..c.len()).map(|i| c.is_valid(i).then(|| hex.value(i).to_string())).collect::<datafusion::arrow::array::StringArray>()))
}

// ---------------------------------------------------------------- locking reads (SELECT … FOR UPDATE)

/// Counts the queries of a statement that carry a lock clause.
struct LockCount(usize);

impl Visitor for LockCount {
    type Break = ();
    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        self.0 += usize::from(!q.locks.is_empty());
        ControlFlow::Continue(())
    }
}

/// A locking read (ADR-067 §3): a `SELECT … FOR UPDATE` (or `FOR SHARE`, the same locks here) locks the rows it returns, those of
/// each table it joins or of the ones its `OF` names. It runs with their keys appended to its columns, so `ORDER BY 1` means what it says. Outside a transaction it
/// is one of its own, as Postgres's is: it waits for whoever holds its rows, or is refused, and lets its locks go as it ends;
/// what this can't lock (a view, a subquery, more rows than `LOCK_MAX`), Postgres could, and it is answered there as a plain read is,
/// but for SKIP LOCKED, whose answer would hold rows others are at work on: refused. Any other statement: None, one that locks
/// rows in a part of it included (`with_writes` takes it apart). `who` asks it: its scope reads the rows, and it may lock them.
pub async fn locked_read(app: &crate::app::App, sql: &str, who: &crate::routines::Who) -> Result<Option<Vec<RecordBatch>>> {
    if !may_lock(sql) {
        return Ok(None);
    }
    // (the door's own text: macros expanded, the path written in, Postgres's weaker locks as `FOR UPDATE`)
    let expanded = crate::routines::expand(&app.lake, sql, &who.scope).await?;
    let Ok(stmts) = crate::parsed::once(&expanded) else { return Ok(None) }; // (the door reports the error)
    for stmt in &stmts {
        let Some(q) = lock_clause(stmt)? else { continue };
        if let Some(open) = with_txn(|t| (t.level, t.read_only, t.snapshot)) {
            return lock_select(app, open, q, crate::rights::Action::Lock, who).await.map(Some);
        }
        let alone = || lock_select(app, (Level::Committed, default_read_only(), app.lake.visible()), q, crate::rights::Action::Lock, who);
        return match Box::pin(as_one(app, None, false, alone)).await {
            Err(e) if crate::codes::of(&e) == "0A000" && !q.locks.iter().any(skips) => Ok(None),
            rows => Ok(Some(rows?.unwrap_or_default())), // (no job names it, so it is no duplicate)
        };
    }
    Ok(None)
}

/// The rows of `sql`, a part of a statement that locks them (`with_writes::steps`), in the transaction it runs in: locked as
/// those of a locking read are, by one who may do `to` to them.
pub(crate) async fn locked_part(app: &crate::app::App, sql: &str, to: crate::rights::Action, who: &crate::routines::Who) -> Result<Vec<RecordBatch>> {
    let Some(Statement::Query(q)) = crate::pg_types::one(sql) else { bail!("a part that locks rows is no query: {sql}") };
    // (a statement's own transaction is as the session's next one would be: `locked_read`)
    let open = with_txn(|t| (t.level, t.read_only || t.alone && default_read_only(), t.snapshot)).context(NO_SESSION)?;
    lock_select(app, open, &q, to, who).await
}

/// Is it a lock that passes over the rows others hold?
fn skips(lock: &LockClause) -> bool { lock.nonblock == Some(NonBlock::SkipLocked) }

/// The query of a statement that is one SELECT with a lock clause. None too where a part of a query or of a write locks rows, or
/// the SELECT has a WITH: `with_writes::of` takes that apart, or refuses it. A lock clause in anything else (a view's query, a
/// cursor's) is refused by name.
fn lock_clause(stmt: &Statement) -> Result<Option<&Query>> {
    if let Statement::Prepare { statement, .. } = stmt {
        return lock_clause(statement).map(|_| None); // (a PREPARE runs nothing: its read is checked now, and locks at its EXECUTE, `routines::one_or_locked`)
    }
    let mut count = LockCount(0);
    let _ = crate::walk::visit(stmt, &mut count);
    if count.0 == 0 {
        return Ok(None);
    }
    match stmt {
        Statement::Query(q) => Ok((count.0 == 1 && q.with.is_none() && !q.locks.is_empty()).then_some(&**q)),
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_) => Ok(None),
        _ => Err(crate::codes::coded("0A000", NESTED_LOCK)),
    }
}

/// One locking read in the transaction (`locked_read`): its rows are locked (waited for as `lock_timeout` says; at once with
/// NOWAIT) and returned as they are under the locks. The answer's rows are the last run's, without the key columns.
async fn lock_select(app: &crate::app::App, (level, ro, snapshot): (Level, bool, u64), q: &Query, to: crate::rights::Action, who: &crate::routines::Who) -> Result<Vec<RecordBatch>> {
    let scope = &who.scope;
    let lake = &app.lake;
    let lock = q.locks.first().context("a locking read has a lock clause")?;
    if ro {
        let word = if matches!(lock.lock_type, LockType::Share) { "SELECT FOR SHARE" } else { "SELECT FOR UPDATE" };
        return Err(read_only(word));
    }
    if q.locks.iter().any(|l| l.nonblock != lock.nonblock) {
        return Err(crate::codes::coded("0A000", "a join's tables are locked in one way here: with NOWAIT, with SKIP LOCKED, or with neither"));
    }
    let mut tables = vec![];
    for source in locked_tables(q)? {
        tables.push(Locking::of(lake, source, snapshot, to, who).await?);
    }
    let metas: Vec<_> = tables.iter().map(|t| t.stored.logical_ref()).collect();
    let named: Vec<(&str, &TableMeta)> = tables.iter().zip(&metas).map(|(t, m)| (t.name.as_str(), &**m)).collect();
    let id = with_own(|t| t.id.clone())?.context(NO_SESSION)?;
    let nowait = matches!(lock.nonblock, Some(NonBlock::Nowait));
    let wait = if nowait { Some(Duration::ZERO) } else { lock_wait() };
    let taken = AtomicBool::new(false);
    let committed = level == Level::Committed;
    let [(name, meta), more @ ..] = named.as_slice() else {
        // (a function's rows, or a WITH query's: there is none to lock)
        let read = crate::text::sql(&Statement::Query(Box::new(with_keys(q, &[]))));
        return run_at(lake, &read, snapshot, scope).await.map(|(_, rows)| rows);
    };
    let l = Locks { app, name, meta, owner: id, txn: true, locking: true, committed, most: None, wait, taken: &taken, scope };
    let one = if sources(q)?.len() == 1 { locking_one(q) } else { None };
    let mut read = Locked { lake, one, q: with_keys(&stars_in_full(q, &tables)?, &tables), tables: &tables, committed, scope };
    if skips(lock) {
        if !more.is_empty() {
            return Err(crate::codes::coded("0A000", "SKIP LOCKED passes over the rows of one table here: name one with FOR UPDATE OF"));
        }
        let page = Page::taken_from(&mut read.q)?;
        let read = &read;
        let one = |at, most| async move { read.at(at, most).await.map(|(rows, mut keys)| (rows, keys.remove(0))) };
        let (rows, own, at, keys) = crate::locks::passes_over(&l, snapshot, page.end(), one).await?;
        read_keys(name, keys, at);
        return page.of(rows, &own);
    }
    // (no pass cap: a pass that repeats locks a key it hadn't held, and one that adds none ends the passes (`passes`); a job
    // queue's workers wait their turn as Postgres's FOR UPDATE makes them, rather than failing with 40001 after a few tries)
    let (rows, at, keys) = passes_of(&l, &named, snapshot, |at| {
        let read = &read;
        async move {
            let (rows, keys) = read.at(at, None).await?;
            let keys: Vec<Keys> = keys.into_iter().map(|keys| {
                let mut keys: Keys = keys.into_iter().flatten().collect();
                keys.sort();
                keys.dedup();
                keys
            }).collect();
            if keys.iter().map(Vec::len).sum::<usize>() > LOCK_MAX {
                return Err(too_many(&read.tables[0].name));
            }
            Ok((rows, keys))
        }
    })
    .await?;
    for (table, keys) in tables.iter().zip(keys.unwrap_or_else(|| vec![vec![]; tables.len()])) {
        read_keys(&table.name, keys, at);
    }
    Ok(rows)
}

/// What a locking SELECT reads from: a table, by the name it was given there and how its columns are said, or something with no
/// rows of its own to lock, said as Postgres does.
struct Source {
    /// What `FOR UPDATE OF` calls it: its alias, or the table's own name.
    known: Option<Ident>,
    /// Its alias, if it has one.
    alias: Option<ast::TableAlias>,
    rows: Origin,
    /// How it is joined to what stands before it.
    joined: Option<ast::JoinConstraint>,
}

enum Origin {
    /// A table, or a view, as its FROM names it.
    Table(ObjectName),
    /// Its rows are made here: a function's, or VALUES'. A lock on every table passes over it.
    Made(&'static str),
    /// Its rows are other tables', which Postgres would lock.
    Query,
}

/// What a locking SELECT's FROM reads, in its order. What has no rows of a table (a GROUP BY, a UNION) is refused by name.
fn sources(q: &Query) -> Result<Vec<Source>> {
    let SetExpr::Select(s) = &*q.body else { return Err(crate::codes::coded("0A000", NO_ROWS)) };
    let grouped = match &s.group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(e, _) => !e.is_empty(),
    };
    if s.distinct.is_some() || grouped || s.having.is_some() {
        return Err(crate::codes::coded("0A000", NO_ROWS));
    }
    let mut found = vec![];
    s.from.iter().for_each(|t| joined_sources(t, &mut found));
    Ok(found)
}

/// What `FOR UPDATE OF` calls each item of `q`'s FROM, in its order.
pub(crate) fn lock_names(q: &Query) -> Vec<Ident> {
    let SetExpr::Select(s) = &*q.body else { return vec![] };
    let mut found = vec![];
    s.from.iter().for_each(|t| joined_sources(t, &mut found));
    found.into_iter().filter_map(|s| s.known).collect()
}

fn joined_sources(t: &ast::TableWithJoins, found: &mut Vec<Source>) {
    let joins = t.joins.iter().map(|j| (&j.relation, crate::pg_trace::constraint(&j.join_operator).cloned()));
    for (relation, joined) in std::iter::once((&t.relation, None)).chain(joins) {
        let (rows, alias) = match relation {
            TableFactor::NestedJoin { table_with_joins, alias: None } => {
                let first = found.len();
                joined_sources(table_with_joins, found);
                found[first].joined = joined;
                continue;
            }
            TableFactor::Table { name, alias, args: None, .. } => (Origin::Table(name.clone()), alias),
            TableFactor::Table { alias, .. } | TableFactor::Function { alias, .. } | TableFactor::TableFunction { alias, .. } | TableFactor::UNNEST { alias, .. } => (Origin::Made("a function"), alias),
            TableFactor::Derived { subquery, alias, .. } if matches!(&*subquery.body, SetExpr::Values(_)) => (Origin::Made("VALUES"), alias),
            TableFactor::Derived { alias, .. } => (Origin::Query, alias),
            _ => (Origin::Query, &None),
        };
        let own = match &rows { Origin::Table(name) => name.0.last().and_then(|p| p.as_ident().cloned()), _ => None };
        found.push(Source { known: alias.as_ref().map(|a| a.name.clone()).or(own), alias: alias.clone(), rows, joined });
    }
}

/// A table a locking SELECT locks rows of, as its FROM has it.
struct Named {
    table: ObjectName,
    /// What its columns are said by where the read has others beside it: its alias, or its name, with its schema where another
    /// table read there has the same one.
    known: Vec<Ident>,
    /// The names its alias gives its first columns (`t AS a (i, y)`).
    columns: Vec<Ident>,
}

/// The tables whose rows a locking SELECT locks: those its `OF`s name, or, where a lock clause has no `OF`, every one.
fn locked_tables(q: &Query) -> Result<Vec<Named>> {
    let refused = |why: &str| crate::codes::coded("0A000", why.to_string());
    let mut sources = sources(q)?;
    // (a query taken out of a subquery keeps the WITH it has there: `with_writes::hoisted`)
    let own_with: Vec<String> = q.with.iter().flat_map(|w| &w.cte_tables).map(|c| crate::text::ident(&c.alias.name)).collect();
    let is_part = |name: &ObjectName| {
        let name = crate::text::object(name);
        own_with.contains(&name) || crate::query::SENT.try_with(|rows| rows.iter().any(|(n, _)| *n == name)).unwrap_or(false)
    };
    for s in &mut sources {
        if matches!(&s.rows, Origin::Table(name) if is_part(name)) {
            s.rows = Origin::Made("a WITH query"); // (its rows, no table's)
        }
    }
    let all = q.locks.iter().any(|l| l.of.is_none());
    let mut named = vec![all; sources.len()];
    for of in q.locks.iter().filter_map(|l| l.of.as_ref()) {
        let [part] = of.0.as_slice() else { return Err(crate::codes::coded("42601", "FOR UPDATE must specify unqualified relation names")) };
        let known = |s: &Source| s.known.as_ref().zip(part.as_ident()).is_some_and(|(k, of)| crate::text::ident(k) == crate::text::ident(of));
        let Some(i) = sources.iter().position(known) else {
            return Err(crate::codes::coded("42P01", format!("relation \"{}\" in FOR UPDATE clause not found in FROM clause", crate::text::object(of))));
        };
        if let Origin::Made(what @ ("a function" | "a WITH query")) = &sources[i].rows {
            return Err(refused(&format!("FOR UPDATE cannot be applied to {what}")));
        }
        named[i] = true;
    }
    let name = |s: &Source| s.known.as_ref().filter(|_| s.alias.is_none()).map(crate::text::ident);
    let (joined, plain, mut tables) = (sources.len() > 1, sources.iter().filter_map(name).collect::<Vec<_>>(), vec![]);
    for (s, _) in sources.into_iter().zip(named).filter(|(_, named)| *named) {
        let twins = name(&s).is_some_and(|n| plain.iter().filter(|p| **p == n).count() > 1);
        match s.rows {
            Origin::Table(table) => {
                let mut known: Vec<Ident> = s.known.into_iter().filter(|_| joined).collect();
                if twins {
                    known = table.0.iter().filter_map(|p| p.as_ident().cloned()).collect();
                    if known.len() == 1 {
                        known.insert(0, Ident::new(crate::text::PUBLIC));
                    }
                }
                let columns = s.alias.into_iter().flat_map(|a| a.columns).map(|c| c.name).collect();
                tables.push(Named { table, known, columns });
            }
            Origin::Made(_) => {}
            Origin::Query => return Err(refused("the rows of a subquery in FROM aren't locked here: say which tables' rows are with FOR UPDATE OF")),
        }
    }
    Ok(tables)
}

/// One table whose rows a locking read locks: as the lake has it, and how its row is named.
struct Locking {
    name: String,
    stored: Arc<TableMeta>,
    /// What the read calls it where it reads others too (`Named::known`).
    known: Vec<Ident>,
    /// Its key's columns, or `_row_id` for a table without one (`append`), as the read names them.
    cols: Vec<Ident>,
    append: bool,
}

impl Locking {
    /// `table`, as commit `at` holds it for a read that asks.
    async fn of(lake: &Lake, Named { table, known, columns }: Named, at: u64, to: crate::rights::Action, who: &crate::routines::Who) -> Result<Locking> {
        let (other, name) = crate::ddl::resolve(lake, &crate::text::object(&table)).await?;
        if other.is_some() {
            return Err(crate::codes::coded("0A000", "FOR UPDATE on an attached lake's table isn't taken here: run FOR UPDATE on the lake that holds the table"));
        }
        if lake.cat.get::<crate::views::View>(&crate::views::view_key(&name)).await?.is_some() {
            return Err(crate::codes::coded("0A000", format!("{name} is a view's: lock the table it follows")));
        }
        let stored = match own_in(lake, &name) {
            Some(Some(m)) => Some(m), // (one it made, or dropped: as its statements read them)
            Some(None) => return Err(crate::codes::coded("42P01", format!("no table {name}"))),
            None => lake.cat.meta(&table_key(&name)).await?,
        };
        let Some(stored) = stored else {
            run_at(lake, &format!("SELECT 1 FROM {table} LIMIT 0"), at, &who.scope).await?; // (one that isn't there is refused as any read of it is)
            return Err(crate::codes::coded("0A000", format!("{name} isn't a table: FOR UPDATE locks a table's rows")));
        };
        if !stored.merge.is_empty() {
            return Err(crate::codes::coded("0A000", format!("{name} is a merge table: its rows add up as they're read, so there is no row to lock")));
        }
        ensure!(stored.ids, crate::codes::coded("0A000", format!("{name} holds rows from before row ids (made before Pondra 0.19): copy it once and change the copy")));
        crate::rights::may(&who.asker(), to, crate::rights::Object::Table(&name))?; // (for a FOR UPDATE the right to UPDATE it, as Postgres asks)
        let meta = stored.logical_ref();
        let append = meta.key.is_empty();
        if append && !columns.is_empty() {
            return Err(crate::codes::coded("0A000", format!("FOR UPDATE over {name}, a table without a key, isn't taken with its columns named anew: leave the names out of its alias")));
        }
        let order = meta.sql_order();
        let named = |c: &String| order.iter().position(|o| o == c).and_then(|i| columns.get(i).cloned()).unwrap_or_else(|| Ident::with_quote('"', c));
        let cols = if append { vec![Ident::with_quote('"', crate::text::ROW_ID)] } else { meta.key.iter().map(named).collect() };
        Ok(Locking { name, stored, known, cols, append })
    }

    /// Its column `c` as the read says it.
    fn column(&self, c: Ident) -> Expr {
        match self.known.is_empty() {
            true => Expr::Identifier(c),
            false => Expr::CompoundIdentifier(self.known.iter().cloned().chain([c]).collect()),
        }
    }
}

/// A locking read as its passes run it (`lock_select`): `q`, whose last columns are the keys of its `tables`, or, where the text
/// is one a key lookup may answer (`locking_one`), that lookup.
struct Locked<'a> {
    lake: &'a Lake,
    one: Option<String>,
    q: Query,
    tables: &'a [Locking],
    committed: bool,
    scope: &'a crate::rights::Scope,
}

impl Locked<'_> {
    /// Its rows as of commit `at` (the first `most` of them, where it says how many), and, for each table, each one's key (`keys_at`).
    async fn at(&self, at: u64, most: Option<usize>) -> Result<(Vec<RecordBatch>, Vec<Vec<Option<Vec<String>>>>)> {
        let name = &self.tables[0].name;
        // (found again each pass: its lock may have been waited for while the table was altered, or its rows moved to files)
        if let Some((p, key, checks)) = locked_key(self.lake, self.one.as_deref(), name, self.scope).await? {
            match current(self.lake, name, &p.meta, &key, Some(at)).await? {
                Current::Row(r) => {
                    let row = p.shaped(&r, &checks)?;
                    let keys = vec![Some(key); row.num_rows()]; // (a row that doesn't meet the rest is locked by none)
                    return Ok((vec![row], vec![keys]));
                }
                Current::Gone => return Ok((vec![RecordBatch::new_empty(p.schema()?)], vec![vec![]])),
                Current::Changed if self.committed => return Err(conflict(name)), // (read again as it is now: `passes`)
                Current::Changed => {} // (since the snapshot: SQL reads the row it held, or none)
            }
        }
        let mut q = self.q.clone();
        if let Some(n) = most {
            let limit = Some(Expr::Value(ast::Value::Number(n.to_string(), false).into()));
            q.limit_clause = Some(ast::LimitClause::LimitOffset { limit, offset: None, limit_by: vec![] });
        }
        let read = run_at(self.lake, &crate::text::sql(&Statement::Query(Box::new(q))), at, self.scope).await;
        // (an aggregate beside the keys, which are in no GROUP BY)
        let (schema, batches) = read.map_err(|e| if crate::codes::of(&e) == "42803" { crate::codes::coded("0A000", NO_ROWS) } else { e })?;
        let first = schema.fields().len() - self.tables.iter().map(|t| t.cols.len()).sum::<usize>();
        let (mut keys, mut from) = (vec![], first);
        for t in self.tables {
            keys.push(keys_at(&batches, from..from + t.cols.len(), t.append)?);
            from += t.cols.len();
        }
        Ok((without_keys(&schema, &batches, first)?, keys))
    }
}

/// The LIMIT and OFFSET of a locking read that passes over the rows others hold: which of its rows are the page is known once
/// they are locked. It locks the rows its OFFSET leaves out too, as Postgres does.
struct Page {
    offset: usize,
    limit: Option<usize>,
}

impl Page {
    /// Taken out of `q`, which is left to read every row.
    fn taken_from(q: &mut Query) -> Result<Page> {
        let no = |why: &str| crate::codes::coded("0A000", format!("{why} beside SKIP LOCKED isn't taken here: use LIMIT and OFFSET"));
        let (limit, offset) = match q.limit_clause.take() {
            None => (None, None),
            Some(ast::LimitClause::LimitOffset { limit, offset, limit_by }) if limit_by.is_empty() => (limit, offset.map(|o| o.value)),
            Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => (Some(limit), Some(offset)),
            Some(_) => return Err(no("LIMIT … BY")),
        };
        let fetch = match q.fetch.take() {
            Some(f) if f.with_ties || f.percent => return Err(no("FETCH … WITH TIES or PERCENT")),
            Some(ast::Fetch { quantity: None, .. }) => Some(1), // (FETCH FIRST ROW ONLY)
            Some(ast::Fetch { quantity, .. }) => rows_said(quantity, "LIMIT", "2201W")?,
            None => None,
        };
        Ok(Page { offset: rows_said(offset, "OFFSET", "2201X")?.unwrap_or(0), limit: rows_said(limit, "LIMIT", "2201W")?.or(fetch) })
    }

    /// How many of the read's rows end the page (None: all).
    fn end(&self) -> Option<usize> { self.limit.map(|n| n.saturating_add(self.offset)) }

    /// The page: of `rows`, those that are its transaction's `own`, from its OFFSET to its LIMIT.
    fn of(&self, rows: Vec<RecordBatch>, own: &[bool]) -> Result<Vec<RecordBatch>> {
        let (mut own, mut nth) = (own.iter(), 0);
        rows.into_iter()
            .map(|b| {
                let in_page = |own: &bool| {
                    nth += usize::from(*own);
                    *own && nth > self.offset && self.end().is_none_or(|end| nth <= end)
                };
                let keep: Vec<bool> = own.by_ref().take(b.num_rows()).map(in_page).collect();
                Ok(datafusion::arrow::compute::filter_record_batch(&b, &keep.into())?)
            })
            .collect()
    }
}

/// How many rows a LIMIT or an OFFSET says: a whole number, cast or in parentheses or not (`5::integer`), or NULL for none.
fn rows_said(e: Option<Expr>, word: &str, code: &'static str) -> Result<Option<usize>> {
    use datafusion::common::ScalarValue;
    let mut e = match e { Some(e) => e, None => return Ok(None) };
    while let Expr::Nested(inner) | Expr::Cast { expr: inner, .. } = e {
        e = *inner;
    }
    let said = crate::literals::constant(e).filter(|v| v.is_null() || v.data_type().is_integer() || v.data_type().is_string());
    match said.and_then(|v| v.cast_to(&DataType::Int64).ok()) {
        Some(ScalarValue::Int64(None)) => Ok(None),
        Some(ScalarValue::Int64(Some(n))) => match u64::try_from(n) {
            Ok(n) => Ok(Some(usize::try_from(n).unwrap_or(usize::MAX))), // (past what a page's machine counts to: every row)
            Err(_) => Err(crate::codes::coded(code, format!("{word} must not be negative"))),
        },
        _ => Err(crate::codes::coded("0A000", format!("{word} beside SKIP LOCKED is a number here: write it as one"))),
    }
}

/// The read of a locking read, its lock clause gone, where a key lookup may answer it (`locked_key`; `statement::lookup` leaves the
/// same ones to SQL).
pub(crate) fn locking_one(q: &Query) -> Option<String> {
    let read = crate::text::sql(&Statement::Query(Box::new(with_keys(q, &[]))));
    (!crate::temp::mentioned(&read) && !crate::query::sent()).then_some(read)
}

/// The one row that `read` (`locking_one`) of table `name` names by its key (`SELECT … WHERE id = 5 FOR UPDATE`, an ORM's
/// `with_for_update`), with what else it asks of the row, as a key lookup in a transaction takes it (`lookup_key`): read with no plan. None: SQL reads it.
pub(crate) async fn locked_key(lake: &Lake, read: Option<&str>, name: &str, scope: &crate::rights::Scope) -> Result<Option<(Arc<crate::serve::Point>, Vec<String>, Vec<crate::serve::Check>)>> {
    let Some(read) = read else { return Ok(None) };
    // (of one key: several rows are locked in the order SQL reads them)
    Ok(lookup_key(lake, read, &HashMap::new(), scope).await?.and_then(|(p, mut keys, checks)| (p.table == name && keys.len() == 1).then(|| (p, keys.remove(0), checks))))
}

/// `q` with each `*` of its list written as the columns it stands for, where a table it locks has no key: the rows of one are told by
/// `_row_id` (`with_keys`), and beside that name a `*` would show the tables' other system columns, and a NATURAL JOIN compare them.
fn stars_in_full(q: &Query, tables: &[Locking]) -> Result<Query> {
    let (mut q, read) = (q.clone(), sources(q)?);
    if !tables.iter().any(|t| t.append) {
        return Ok(q);
    }
    let refused = |what: &str| crate::codes::coded("0A000", format!("{what} isn't taken here where it locks the rows of a table without a key: name its columns"));
    if read.iter().any(|s| matches!(s.joined, Some(ast::JoinConstraint::Natural))) {
        return Err(refused("a NATURAL JOIN"));
    }
    // (a column that USING makes of two is no table's, and nothing here says the columns of what isn't locked)
    let every = read.len() == tables.len() && !read.iter().any(|s| matches!(s.joined, Some(ast::JoinConstraint::Using(_))));
    let columns = |t: &Locking| t.stored.logical_ref().sql_order().into_iter().filter(|c| c != "_deleted").map(|c| (c.clone(), t.column(Ident::with_quote('"', c)))).collect::<Vec<_>>();
    let SetExpr::Select(s) = &mut *q.body else { return Ok(q) };
    let mut list = vec![];
    for item in std::mem::take(&mut s.projection) {
        let (options, cols) = match &item {
            SelectItem::Wildcard(o) => (o, every.then(|| tables.iter().flat_map(columns).collect())),
            SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                let of = crate::text::object(n);
                let known = |t: &Locking| t.known.iter().map(crate::text::ident).collect::<Vec<_>>().join(".");
                (o, tables.iter().find(|t| t.known.is_empty() || known(t) == of).map(columns))
            }
            _ => {
                list.push(item);
                continue;
            }
        };
        let cols: Vec<(String, Expr)> = cols.ok_or_else(|| refused("a `*` over a join"))?;
        match *options == Default::default() {
            true => list.extend(cols.into_iter().map(|(_, c)| SelectItem::UnnamedExpr(c))),
            false => list.extend(crate::friendly::star(options, cols)?),
        }
    }
    s.projection = list;
    Ok(q)
}

/// `q` with the key columns (or `_row_id`s) of the tables it locks appended to its projection, aliased apart: its own columns, and
/// what `ORDER BY 1` means, are as written. Its lock clause goes (`run_at` runs it as a read).
fn with_keys(q: &Query, tables: &[Locking]) -> Query {
    let mut p = q.clone();
    p.locks.clear();
    if let SetExpr::Select(s) = &mut *p.body {
        for (i, (t, c)) in tables.iter().flat_map(|t| t.cols.iter().map(move |c| (t, c))).enumerate() {
            s.projection.push(SelectItem::ExprWithAlias { expr: t.column(c.clone()), alias: Ident::with_quote('"', format!("pondra_key_{i}")) });
        }
    }
    p
}

/// The query's rows as of commit `at`, as this node sees them (a session's own writes over them), and their columns (an
/// empty answer keeps them: `without_keys`).
async fn run_at(lake: &Lake, text: &str, at: u64, scope: &crate::rights::Scope) -> Result<(Schema, Vec<RecordBatch>)> {
    let ctx = crate::query::session_for(lake, text, "", Some(at), scope).await?;
    let df = crate::engine::sql(&ctx, &crate::asof::as_of(text)?).await?;
    let rows = crate::engine::collect(df).await?; // (never empty: an answer with no rows keeps its columns as they run)
    Ok((rows[0].schema().as_ref().clone(), rows))
}

/// Each row's key of one table, as a write of the row names it (`key_column`): its columns `at`. None: a temporary `_row_id`, the
/// transaction's own row, or no row of the table's (an outer join's), nobody's to lock.
fn keys_at(batches: &[RecordBatch], at: std::ops::Range<usize>, append: bool) -> Result<Vec<Option<Vec<String>>>> {
    let mut keys = vec![];
    for b in batches {
        let text = at.clone().map(|i| key_column(b, i)).collect::<Result<Vec<ArrayRef>>>()?;
        for i in 0..b.num_rows() {
            let key: Option<Vec<String>> = text.iter().map(|c| (!c.is_null(i)).then(|| c.as_string::<i32>().value(i).to_string())).collect();
            keys.push(key.filter(|k| !(append && k[0].starts_with('-'))));
        }
    }
    Ok(keys)
}

/// A run's rows, their first `n` columns alone: what was asked for, without the keys after it. No rows: the answer still has its
/// columns, as a query's does.
fn without_keys(schema: &Schema, batches: &[RecordBatch], n: usize) -> Result<Vec<RecordBatch>> {
    let own: Vec<usize> = (0..n).collect();
    if batches.is_empty() {
        return Ok(vec![RecordBatch::new_empty(Arc::new(schema.project(&own)?))]);
    }
    Ok(batches.iter().map(|b| b.project(&own)).collect::<Result<_, _>>()?)
}

pub(crate) fn too_many(table: &str) -> anyhow::Error {
    crate::codes::coded("0A000", format!("more than {LOCK_MAX} rows of {table} can't be locked by one statement: narrow its WHERE"))
}

// ---------------------------------------------------------------- the commit (the leader)

/// A transaction's writes, for the leader: per table, its new rows and the snapshot's rows it replaced (Arrow IPC, base64),
/// and what it read of the rows it changed (`reads`: per table, its floor and each row's commit). A leader refuses one with a
/// field it doesn't know, here or in the parts it holds, rather than drop it unread (`Commit::sent`); so a field added later keeps
/// `skip_serializing_if`, sent only by the commits that use it.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Commit {
    pub id: String,
    /// What names its commit when a job does (`alone`), in place of `id`, which owns its locks: a job sent again is a duplicate.
    #[serde(default)]
    pub job: Option<String>,
    #[serde(default)]
    pub reads: BTreeMap<String, Reads>,
    pub tables: Vec<(String, String, String)>,
    /// Per table, the orders of its columns the transaction's INSERTs without a column list put their values by
    /// (`Changes::placed`): refused as 40001 at COMMIT when the table's order is another (`write_changes`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub placed: BTreeMap<String, BTreeSet<u64>>,
    /// Per table, the columns its kept rows hold, by SQL's name and the name it is stored under (`Changes::named`): refused as
    /// 40001 at COMMIT when the table names one otherwise (`write_changes`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub named: BTreeMap<String, BTreeSet<(String, String)>>,
    /// Per table, what its statements' checks found (`Changes::found`), which the leader makes into the rows that commit with
    /// its rows (`write_changes`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub found: BTreeMap<String, Vec<crate::rules::Found>>,
    /// The rows themselves, table by table as `tables` lists them (new, old), when this node leads: handed over as they
    /// are, with nothing encoded to send or read back (`commit`). Empty when the commit came over HTTP.
    #[serde(skip)]
    pub rows: Vec<(Vec<RecordBatch>, Vec<RecordBatch>)>,
    /// With `rows`, table by table: the rules the new rows were shaped for, if one set (`MadeFor`).
    #[serde(skip)]
    pub made_for: Vec<Option<Arc<crate::rules::Table>>>,
    /// Per table whose new rows its statements shaped, the ids of the table's rules that keep, leave out or count a row which
    /// every one of those rows met (`MadeFor::met`): the leader refuses the COMMIT 40001 when the table has one they missed, as
    /// one another session added while the transaction ran (`write_changes`), as the log refuses a stale part (`log::stale`).
    /// A table missing here (a node from before) isn't checked.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub met: BTreeMap<String, Vec<String>>,
    /// The tables the transaction made, in order (`Made`): each name and its CREATE TABLE's definition, which the leader
    /// makes again under the lake's lock and writes in the commit that appends their rows (`write_changes`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub made: Vec<(String, String)>,
    /// The tables it dropped that were there before it (`Dropped`), which the leader drops first, in the commit that writes
    /// the rest (`write_changes`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dropped: Vec<Dropped>,
    /// The tables it altered (`Altered`), whose ALTERs the leader makes again, in order, and writes in the commit with the rest
    /// (`write_changes`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub altered: Vec<Altered>,
    /// The tables it renamed (`Renamed`), which the leader renames, in order, after its drops and before the tables it makes
    /// (which may take a name one frees), in the commit with the rest (`write_changes`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub renamed: Vec<Renamed>,
    /// The indexes it kept (`KeptIndex`), which the leader writes in the commit with the rest, after the tables (`write_changes_in`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexes: Vec<KeptIndex>,
    /// Its other DDL (ADR-185), which the leader carries out again, in the commit with the rest (`write_changes_in`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drafted: Option<Drafted>,
    /// The own tables it wrote (I9t, `Pointed`): each one's pointer moved from the metadata its first INSERT read to the one its last
    /// wrote, checked and written in the commit with the rest (`write_changes_in`). A leader from before step 10 refuses `kept`'s
    /// route it goes by; one from after it but before this field would drop it unread and answer COMMIT, so no transaction writes an
    /// own table below the lake's format that names it (`format::OWN_TXNS`, `own_kept`: 12-14 audit H1).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub own: Vec<crate::adopt::Pointer>,
    /// Per keyed table a COPY in the transaction gave keys of (`Changes::loads`), as IPC (`loaded`): its new rows whose keys
    /// it took from the table, which replace whatever holds those keys, as the COPY outside a transaction writes its rows
    /// (`tables` holds the rest), and the COPY's keys it holds no row of now, whose rows in the table are deleted (`write_changes`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub loads: BTreeMap<String, (String, String)>,
    /// With `rows`: `loads` as they are.
    #[serde(skip)]
    pub load_rows: BTreeMap<String, (Vec<RecordBatch>, Vec<RecordBatch>)>,
    /// Who made its rows (`Txn::by`, W1), or, where it has none, dropped its tables (`Kept::dropped_by`): put on each of its rows'
    /// parts, and kept as who dropped the tables it drops (`write_changes_in`). Sent by a follower only once the
    /// lake is at `format::AUTHORS` (`write::to_leader`): a leader from step 10 until then refuses a field it doesn't know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<crate::log::By>,
    /// The counters its `TRUNCATE … RESTART IDENTITY` started again (`restart`), as its own rows left them: everyone's once it is in,
    /// and before its locks go (`commit_here`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub restarted: BTreeMap<String, crate::seq::Sequence>,
    /// What its node looked for already (`links::looked`): the enforced keys whose child has no row that names what this commit
    /// takes from their parent, each with the commit read. Sent only where a table is named by one, which an older leader can't open.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub looked: BTreeMap<String, u64>,
    /// A statement of it asked nothing of a FOREIGN KEY, as it was switched off (`switched_off`): the leader asks every enforced key of
    /// its rows, as it does every DEFERRABLE one's.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unasked: bool,
    /// The name each table its CREATE TABLEs made under a hidden name has once committed, by the hidden one (`made_rows`): what its
    /// checks' findings are kept under (`pondra.rejects` shows a table's by its name).
    #[serde(skip)]
    pub shown: BTreeMap<String, String>,
}

/// The fields of a `Commit` a leader before step 10 reads (`Commit::kept`).
const READ_BEFORE: [&str; 6] = ["id", "job", "reads", "tables", "placed", "named"];

/// The fields a leader from before them drops unread at no cost but a check it skips, as it did then (`met`), or the author
/// of its rows (`by`: a leader before step 10 names none, as every commit before W1): a commit carrying one still goes by the
/// route such a leader takes (`Commit::kept`), so a commit whose only new field is `by` keeps the plain `/cluster/txn` route.
const SKIPPED_BEFORE: [&str; 2] = ["met", "by"];

impl Commit {
    /// It writes rows alone, no table's definition (none made, dropped, altered or renamed) and no own table's pointer (I9t: its
    /// check must see every commit before it, which a turn doesn't): committed in a turn of the lake's lock, not the whole lock
    /// (`commit_here`). A commit of nothing (`commit`'s, for its job's mark) isn't one: the mark is a record.
    fn rows_alone(&self) -> bool { !self.tables.is_empty() && self.made.is_empty() && self.dropped.is_empty() && self.altered.is_empty() && self.renamed.is_empty() && self.indexes.is_empty() && self.own.is_empty() && self.drafted.is_none() }

    /// It writes few rows and nothing else, none of them a COPY's: it may land beside others (`together`). By their count, or where they
    /// came encoded by their bytes; the group counts them again.
    fn few(&self) -> bool {
        let rows = self.rows.iter().flat_map(|(new, old)| new.iter().chain(old)).map(RecordBatch::num_rows).sum::<usize>();
        let bytes = self.tables.iter().map(|(_, new, old)| new.len() + old.len()).sum::<usize>();
        self.rows_alone() && self.loads.is_empty() && self.load_rows.is_empty() && rows <= crate::together::FEW && bytes <= 1 << 20
    }

    /// The producer of its rows in each table, but for the table's name (`write_changes`).
    pub(crate) fn producer(&self) -> String { format!("txn:{}:", self.job.as_ref().unwrap_or(&self.id)) }

    /// Does `sent`, a commit as it is sent (`write::Request::http`), carry what a leader before step 10 drops unread (serde
    /// skips fields it doesn't know)? Any field it serialized that such a leader doesn't read (`READ_BEFORE`): a table's
    /// definition, a keyed COPY's rows, and whatever field comes next, with no list of them to keep (12-05 audit L1). Such
    /// a commit goes by a route and an inbox kind of its own, which an older leader refuses, rather than committing the
    /// rest and answering that it committed all (ADR-039: a rolling upgrade moves the leader last).
    pub fn kept(sent: &Value) -> bool { sent.as_object().is_none_or(|m| m.keys().any(|k| !READ_BEFORE.contains(&k.as_str()) && !SKIPPED_BEFORE.contains(&k.as_str()))) }

    /// A commit as a leader takes it, over HTTP (`/cluster/txn`, `/cluster/txn/kept`) or from the bucket's inbox: refused whole,
    /// with nothing written, when it carries a field this release doesn't know (`deny_unknown_fields`, here and in its parts), as
    /// from a node of a newer release in a rolling upgrade, which moves the leader last (ADR-039). A leader from 12-04 until
    /// this one dropped such a field unread and committed the rest (12-14 audit H1): the lake's format keeps those away from
    /// what they'd drop (`format::OWN_TXNS`). A part shared with the catalog (an index's entry, a check's counts) can't deny a
    /// field it doesn't know, as an entry a newer node wrote must still read: so the commit as read is written again, and a
    /// field it carried with a value, at any depth, that this release didn't keep refuses it the same way (12-15 audit L5).
    pub fn sent(body: &[u8]) -> Result<Commit> {
        let refused = |e: &dyn std::fmt::Display| anyhow::anyhow!("this leader can't read the commit it was sent ({e}), as from a node of a newer release: nothing was written; try again once the leader runs that release");
        let got: Value = serde_json::from_slice(body).map_err(|e| refused(&e))?;
        let commit = Commit::deserialize(&got).map_err(|e| refused(&e))?;
        let mut lost = vec![];
        unread(&got, &serde_json::to_value(&commit)?, "", &mut lost);
        match lost.is_empty() {
            true => Ok(commit),
            false => Err(refused(&lost.iter().map(|at| format!("unknown field `{at}`")).collect::<Vec<_>>().join(", "))),
        }
    }

    /// The rows of the tables its CREATE TABLEs made under hidden names (`Renamed::made`) that it wrote (T9), and its ALTERs of them,
    /// taken out of this commit as one of their own, to those tables by their hidden names, which are tables of the lake's as any
    /// that was there (`write_changes`). None: none.
    fn made_rows(&mut self) -> Option<Commit> {
        let hidden: BTreeMap<String, String> = self.renamed.iter().filter(|r| r.made).map(|r| (r.to.clone(), r.from.clone())).collect();
        if !self.tables.iter().any(|(n, ..)| hidden.contains_key(n)) && !self.altered.iter().any(|a| hidden.contains_key(&a.name)) {
            return None;
        }
        let (altered, rest): (Vec<Altered>, Vec<Altered>) = std::mem::take(&mut self.altered).into_iter().partition(|a| hidden.contains_key(&a.name));
        self.altered = rest;
        let read = |name: &str| self.renamed.iter().find(|r| r.made && r.to == name).map(|r| r.read.clone());
        let altered = altered.into_iter().map(|a| Altered { name: hidden[&a.name].clone(), read: read(&a.name), ..a }).collect();
        let mut early = Commit {
            id: self.id.clone(),
            job: Some(format!("{}-made", self.id)), // (its own marks, and its run's alone: the transaction's say the whole is in, which this isn't, and its job may run again)
            reads: BTreeMap::new(),
            tables: vec![],
            placed: BTreeMap::new(),
            named: BTreeMap::new(),
            rows: vec![],
            made_for: vec![],
            met: BTreeMap::new(),
            made: vec![],
            dropped: vec![],
            altered,
            renamed: vec![],
            indexes: vec![],
            drafted: None,
            own: vec![],
            loads: BTreeMap::new(),
            load_rows: BTreeMap::new(),
            found: BTreeMap::new(),
            by: self.by.clone(),
            restarted: BTreeMap::new(),
            looked: BTreeMap::new(),
            unasked: false, // (its enforced keys are the transaction's, proved whole by its COMMIT: `own_links`)
            shown: hidden.iter().map(|(to, from)| (from.clone(), to.clone())).collect(),
        };
        for i in (0..self.tables.len()).rev() {
            let Some(from) = hidden.get(&self.tables[i].0) else { continue };
            let (_, new, old) = self.tables.remove(i);
            early.tables.insert(0, (from.clone(), new, old));
            if i < self.rows.len() {
                early.rows.insert(0, self.rows.remove(i));
            }
            if i < self.made_for.len() {
                early.made_for.insert(0, self.made_for.remove(i));
            }
        }
        for (to, from) in &hidden {
            if let Some(r) = self.reads.remove(to) {
                early.reads.insert(from.clone(), Reads { of: None, ..r }); // (still the table its CREATE made: `write_changes_in`)
            }
            if let Some(p) = self.placed.remove(to) {
                early.placed.insert(from.clone(), p);
            }
            if let Some(n) = self.named.remove(to) {
                early.named.insert(from.clone(), n);
            }
            if let Some(l) = self.loads.remove(to) {
                early.loads.insert(from.clone(), l);
            }
            if let Some(l) = self.load_rows.remove(to) {
                early.load_rows.insert(from.clone(), l);
            }
            if let Some(f) = self.found.remove(to) {
                early.found.insert(from.clone(), f);
            }
            self.met.remove(to); // (a table it made: its rules are its own words', made again there under new ids, which its rows met)
        }
        Some(early)
    }
}

/// The batches that have rows, in one schema: what a commit's rows are, sent as IPC or handed over (`commit`).
fn unified(b: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    let b: Vec<RecordBatch> = b.iter().filter(|b| b.num_rows() > 0).cloned().collect();
    if b.is_empty() {
        return Ok(vec![]);
    }
    // One stream has one schema: an UPDATE's rows carry `_created_at`, an INSERT's after it don't, so every batch takes every
    // column any has (NULL where it has none).
    let mut fields: Vec<datafusion::arrow::datatypes::Field> = vec![];
    for f in b.iter().flat_map(|b| b.schema().fields().iter().cloned().collect::<Vec<_>>()) {
        if !fields.iter().any(|g| g.name() == f.name()) {
            let everywhere = b.iter().all(|b| b.column_by_name(f.name()).is_some());
            fields.push(f.as_ref().clone().with_nullable(f.is_nullable() || !everywhere));
        }
    }
    let schema = Arc::new(Schema::new(fields));
    b.iter().map(|b| crate::query::conform(b, &schema)).collect()
}

/// The rows as base64 Arrow IPC, for the wire. A small commit goes uncompressed: a ZSTD context costs a call more than a
/// small commit's bytes save. `read_ipc` reads both.
fn ipc(b: &[RecordBatch]) -> Result<String> {
    use base64::Engine;
    let b = unified(b)?;
    if b.is_empty() {
        return Ok(String::new());
    }
    let bytes: usize = b.iter().map(|b| b.get_array_memory_size()).sum();
    let encoded = if bytes < 1 << 20 { crate::answer::ipc(&b)? } else { crate::log::encode_ipc(&b)? };
    Ok(base64::engine::general_purpose::STANDARD.encode(encoded))
}

fn unipc(s: &str) -> Result<Vec<RecordBatch>> {
    use base64::Engine;
    Ok(if s.is_empty() { vec![] } else { crate::query::read_ipc(&base64::engine::general_purpose::STANDARD.decode(s)?)? })
}

/// A keyed table's kept rows at COMMIT when a COPY gave some of its keys (`Changes::loads`, `keep_load`), in three: its new rows
/// whose keys it doesn't hold from the table (`ByKey::gone`: neither a COPY's nor one whose row it replaced or deleted), which
/// COMMIT checks as a plain INSERT's; the rest, which replace whatever holds their keys, as the COPY outside a transaction writes
/// its rows (a key the transaction read or changed first is among its old rows, and checked by those); and each of the COPY's
/// keys it holds no row of now and took no row of before it (it deleted or moved the COPY's), whose row in the table COMMIT deletes.
fn loaded(c: &Changes, by: &ByKey) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>, Vec<RecordBatch>)> {
    if !c.written {
        return Ok((vec![], c.new.clone(), vec![])); // (only its COPYs kept rows of it: each of their keys holds one, which replaces it)
    }
    let (mut checked, mut free) = (vec![], vec![]);
    for b in c.new.iter().filter(|b| b.num_rows() > 0) {
        let taken = BooleanArray::from(key_texts(b, &by.key)?.iter().map(|k| Some(by.gone.contains(k))).collect::<Vec<_>>());
        free.push(datafusion::arrow::compute::filter_record_batch(b, &taken)?);
        checked.push(datafusion::arrow::compute::filter_record_batch(b, &datafusion::arrow::compute::not(&taken)?)?);
    }
    let read: HashSet<String> = c.old.iter().map(|b| key_texts(b, &by.key)).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
    let mut seen = HashSet::new();
    let mut lone = vec![];
    for b in c.loads.iter().filter(|b| b.num_rows() > 0) {
        let gone = key_texts(b, &by.key)?.into_iter().map(|k| Some(!by.live.contains_key(&k) && !read.contains(&k) && seen.insert(k))).collect::<Vec<_>>();
        lone.push(datafusion::arrow::compute::filter_record_batch(b, &BooleanArray::from(gone))?);
    }
    Ok((checked, free, lone))
}

/// COMMIT: the tag and warning Postgres gives, and what the leader answered (`duplicate`: a job's commit sent again).
async fn commit(app: &crate::app::App, s: &str) -> Result<(&'static str, Option<String>, Value)> {
    let none = || Ok(("COMMIT", Some(crate::rules::txn::NONE_OPEN.into()), j!({})));
    let Some(at) = crate::temp::sessions(&app.lake) else { return none() };
    let Some(mut t) = take(&at, s) else {
        crate::statement::durably(app, None).await?; // (as below: what came before it in its script is written)
        settled(true);
        return none();
    };
    let mut after = After::of(&at, s, &mut t);
    let out = send(app, t).await?;
    after.committed = out.0 == "COMMIT"; // (a failed transaction's is a ROLLBACK)
    if after.committed && after.owed.sets.is_some() {
        crate::statement::durably(app, None).await?; // (as its own SET LOCAL ack = 'durable' asks, which goes with it)
    }
    Ok(out)
}

/// Has transaction `t` nothing for its COMMIT to write?
fn only_read(t: &Txn) -> bool {
    let k = &t.kept;
    k.made.is_empty() && k.dropped.is_empty() && k.altered.is_empty() && k.renamed.is_empty() && k.indexes.is_empty() && k.drafted.is_none() && k.own.is_empty() && t.tables.values().all(|c| c.new.is_empty() && c.old.is_empty() && c.loads.is_empty() && c.found.is_empty())
}

/// What a COMMIT says of the rows a transaction keeps (`own`, their keys in `by_key`): as they are where this node leads (`local`), else
/// as Arrow IPC for its leader.
fn gathered(local: bool, own: &BTreeMap<String, Changes>, by_key: &BTreeMap<String, ByKey>) -> Result<Commit> {
    let (mut tables, mut rows, mut made_for, mut loads, mut load_rows) = (vec![], vec![], vec![], BTreeMap::new(), BTreeMap::new());
    for (n, c) in own {
        let (new, load) = match by_key.get(n).filter(|_| !c.loads.is_empty()) {
            Some(by) => {
                let (checked, free, lone) = loaded(c, by)?;
                (checked, Some((free, lone)))
            }
            None => (c.new.clone(), None),
        };
        if local {
            tables.push((n.clone(), String::new(), String::new()));
            rows.push((unified(&fresh(new)?)?, unified(&c.old)?));
            made_for.push(c.made_for.rules());
            if let Some((free, lone)) = load {
                load_rows.insert(n.clone(), (unified(&fresh(free)?)?, unified(&lone)?));
            }
        } else {
            tables.push((n.clone(), ipc(&fresh(new)?)?, ipc(&c.old)?));
            if let Some((free, lone)) = load {
                loads.insert(n.clone(), (ipc(&fresh(free)?)?, ipc(&lone)?));
            }
        }
    }
    let placed = own.iter().filter(|(_, c)| !c.placed.is_empty()).map(|(n, c)| (n.clone(), c.placed.clone())).collect();
    let named = own.iter().filter(|(_, c)| !c.named.is_empty()).map(|(n, c)| (n.clone(), c.named.clone())).collect();
    let found = own.iter().filter(|(_, c)| !c.found.is_empty()).map(|(n, c)| (n.clone(), c.found.clone())).collect();
    let met = own.iter().filter_map(|(n, c)| Some((n.clone(), c.made_for.met()?))).collect();
    Ok(Commit { tables, placed, named, rows, made_for, met, loads, load_rows, found, ..Default::default() })
}

/// Sends the writes of transaction `t`, taken from the book, to the leader, here or over HTTP, and ends it: its locks go
/// (`release_txn`) whatever the answer. A failed send lets go too, and the lease covers a send that never arrived.
async fn send(app: &crate::app::App, mut t: Txn) -> Result<(&'static str, Option<String>, Value)> {
    if t.failed.is_some() {
        release_txn(&t);
        return Ok(("ROLLBACK", None, j!({})));
    }
    if only_read(&t) {
        if !t.kept.restarted.is_empty() {
            go_on(started_again(&app.lake, std::mem::take(&mut t.kept.restarted)).await); // (a TRUNCATE of tables that held no rows; before its locks go, as `commit_here`)
        }
        release_txn(&t);
        noted(app, std::mem::take(&mut t.kept.fed)).await; // (a write of no rows: noted as one outside a transaction is)
        if !t.again && t.job.as_deref().is_some_and(named) {
            // (a commit of nothing, for its mark: sent again, its DELETE that found nothing mustn't take the rows written since)
            sent_to_leader(app, Commit { id: t.id.clone(), job: t.job.clone(), ..Default::default() }).await?;
        }
        return Ok(("COMMIT", None, j!({})));
    }
    // (an own table's staged metadata older than `STAGED_FOR`: the orphan pass may have taken its files, I9t)
    if let Some(p) = t.kept.own.iter().find(|p| p.since.elapsed() > STAGED_FOR) {
        release_txn(&t);
        return Err(crate::codes::coded("40001", format!("could not serialize the transaction's INSERT into {}: its first rows were written over {} hours ago, and its files may have been swept as named by nothing since. Run it again", p.pointer.table, STAGED_FOR.as_secs() / 3600)));
    }
    let made = t.kept.made.iter().map(|m| (m.name.clone(), m.spec.clone())).collect();
    // (a keyed COPY's rows replace others the leader alone looks up: it looks for all of it then)
    let looked = match t.tables.values().any(|c| !c.loads.is_empty()) {
        true => BTreeMap::new(),
        false => Box::pin(crate::links::looked(&app.lake, t.tables.iter().map(|(n, c)| (n.as_str(), c.old.as_slice(), c.new.as_slice())).collect())).await.unwrap_or_default(),
    };
    let c = Commit { id: t.id.clone(), job: t.job.clone(), reads: t.reads.clone(), made, dropped: t.kept.dropped.clone(), altered: t.kept.altered.clone(), renamed: t.kept.renamed.clone(), indexes: t.kept.indexes.clone(), drafted: t.kept.drafted.as_ref().map(|d| d.sent()), own: t.kept.own.iter().map(|p| p.pointer.clone()).collect(), by: t.by.clone().or_else(|| t.kept.dropped_by.clone()), restarted: std::mem::take(&mut t.kept.restarted), looked, unasked: t.waits.unasked, ..gathered(app.seq.is_some(), &t.tables, &t.by_key)? };
    let sent = sent_to_leader(app, c).await;
    if sent.as_ref().is_err_and(|e| !crate::log::unanswered(e)) {
        release_txn(&t); // (no answer came: its commit may still be under way there, so its locks wait for their lease)
    }
    let mut sent = sent?;
    noted(app, std::mem::take(&mut t.kept.fed)).await;
    // (the tables its staged CREATE TABLEs made are named now: those it dropped since go as `t` does, `Staged`)
    for s in t.staged.iter_mut().filter(|s| t.kept.renamed.iter().any(|r| r.made && r.from == s.name)) {
        s.drop = None;
    }
    crate::write::seen_here(app).await; // (the next statement here reads it)
    if let Some(Value::String(why)) = sent.as_object_mut().and_then(|o| o.remove(GO_ON)) {
        go_on(Some(why));
    }
    Ok(("COMMIT", None, sent))
}

/// What the leader's answer to a COMMIT says of the counters it couldn't put back (`started_again`).
const GO_ON: &str = "ids_go_on";

/// The counters `own` that a transaction started again (`restart`) are everyone's, its rows being in. Those that can't be go on after
/// its rows' ids (`seq::cleared`), as the answer says for a warning (`go_on`): the rows are committed.
async fn started_again(lake: &Lake, own: BTreeMap<String, crate::seq::Sequence>) -> Option<String> {
    let names = own.keys().cloned().collect::<Vec<_>>().join(", ");
    let e = Box::pin(crate::seq::put_back(lake, own)).await.err()?;
    Some(format!("{names}: the ids go on, not started again by TRUNCATE … RESTART IDENTITY, whose rows are gone: {e:#}"))
}

/// Warns the client of what `started_again` says.
fn go_on(why: Option<String>) {
    if let Some(why) = why {
        crate::routines::heard(crate::answer::Notice::warning(why));
    }
}

/// `c`, committed by the leader: here when this node leads, else sent to it.
async fn sent_to_leader(app: &crate::app::App, mut c: Commit) -> Result<Value> {
    if let Some(seq) = &app.seq {
        return commit_here(&app.lake, seq, &app.lock, c).await;
    }
    // (a leader from before AUTHORS refuses the author, and the table its rows were read of: none then)
    c.by = crate::write::to_leader(&app.lake, c.by.take()).await;
    for r in c.reads.values_mut() {
        r.of = crate::write::to_leader(&app.lake, r.of.take()).await;
    }
    crate::write::post(&app.lake.node, &app.members.leader().addr, &crate::write::Request::Txn(c)).await
}

/// What a job names a transaction of its own (`alone`, `begin`): its commit is producer `txn:{this}:{table}`.
fn as_job(job: &str) -> String { format!("job-{job}") }

/// Did a client name the job of a transaction, `job` as `as_job` gives it (`store::client_named`)?
fn named(job: &str) -> bool { job.strip_prefix("job-").is_some_and(crate::store::client_named) }

/// Is the session's open transaction one its job committed before (`Txn::again`)?
fn again() -> bool { with_txn(|t| t.again).unwrap_or(false) }

/// Did a job's transaction of its own (`alone`, `begin`) commit its changes to `table`, or with "", commit at all (its own mark,
/// `write_changes_in_body`: a job a client named has it whatever it changed, another when it changed more than rows)? (As
/// this node's catalog has it.)
pub async fn committed(lake: &Lake, job: &str, table: &str) -> Result<bool> {
    Ok(lake.cat.get::<u64>(&crate::store::producer_key(&format!("txn:{}:{table}", as_job(job)))).await?.unwrap_or(0) > 0)
}

/// Leaves the mark of `job`, a name its client gave it, that `committed` finds: a statement whose steps ran one after another is
/// done, all of it. (In an open transaction its COMMIT leaves it; a guest that writes by the lake's inbox leaves none.)
pub async fn mark_done(app: &crate::app::App, job: &str) -> Result<()> {
    if open() || !crate::store::client_named(job) || leader_needed(app).is_err() {
        return Ok(());
    }
    as_one(app, Some(job.into()), false, || async { Ok(()) }).await.map(drop)
}

/// A write run as a transaction of its own, for its RETURNING (`returning.rs`): BEGIN, the statement and COMMIT, in the caller's
/// session (none open there: its temporary tables and settings are read as the statement's own would be), or one of its own.
/// It is for a change the leader would otherwise work out (`write::changes`): here its rows are worked out where they can be
/// returned, and they still land in one commit. A COMMIT refused with 40001 runs it again, three times at most, since nothing
/// has been answered yet (as Postgres works an UPDATE out again on the newest version of a row it waited for). A job names the
/// transaction's commit, so its commit sent again is a duplicate. `stmt` is `sql` parsed.
pub async fn alone(app: &crate::app::App, sql: &str, stmt: crate::write::Stmt, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let skips = matches!(&stmt, crate::write::Stmt::Merge(m) if m.skips());
    let mut first = Some(stmt);
    let out = as_one(app, job, skips, move || {
        let stmt = first.take().or_else(|| crate::write::parse(sql)); // (run again: parsed again)
        async move { Box::pin(crate::write::on_node_as(app, stmt.context("not a write")?, None, files, by)).await } // (refused: the session's end rolls it back)
    })
    .await?;
    Ok(out.unwrap_or_else(|| j!({"duplicate": true})))
}

/// `alone` for a write that came by its door already (`write::by_leader`): an INSERT's columns are in the table's own order by then,
/// and its identities have their numbers.
pub(crate) async fn placed(app: &crate::app::App, stmt: &Stmt, job: Option<String>, files: bool, by: &crate::auth::Principal) -> Result<Value> {
    let skips = matches!(stmt, Stmt::Merge(m) if m.skips());
    let out = as_one(app, job, skips, || async { statement(app, stmt, files, by).await?.context(NO_SESSION) }).await?;
    Ok(out.unwrap_or_else(|| j!({"duplicate": true})))
}

/// Runs `body` as one transaction of its own, committed when it returns: BEGIN, the body and COMMIT, in the caller's session (none
/// open there, or refused, 25000: its temporary tables and settings are read as the body's own would be), or one of its own. A job names the commit,
/// so a commit sent again is a duplicate (None), and what it wrote lands nowhere. A COMMIT refused with 40001 runs the body again,
/// three times at most, since nothing has been answered yet (as Postgres works an UPDATE out again on the newest version of a row
/// it waited for). `skips`: it writes an INSERT … ON CONFLICT DO NOTHING, so a COMMIT refused with 23505 runs it again too: another
/// writer committed a row its rows conflict with since it looked, which it skips now, as Postgres's waits for that writer and
/// does. A commit that answers ROLLBACK, or finds no transaction open, is a 40001 error and never a success: nothing was
/// written.
pub async fn as_one<T, F, Fut>(app: &crate::app::App, job: Option<String>, skips: bool, mut body: F) -> Result<Option<T>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    leader_needed(app)?;
    if let Some(j) = &job {
        if committed(&app.lake, j, "").await? {
            return Ok(None); // (its commit's own mark, `write_changes_in_body`: asked before the body, which would miss a table it dropped)
        }
    }
    let caller = crate::temp::current();
    let own = caller.is_none().then(|| crate::temp::Owned::script(&app.lake, "")).flatten(); // (a session of its own, which no client names)
    let s = caller.clone().or_else(|| own.as_ref().map(|o| o.named().name)).context(NO_SESSION)?;
    let (named, job) = (job.clone(), job.map(|j| as_job(&j)));
    let run = async {
        let mut tries = 0;
        let moved = crate::temp::peek(&s, |x| Some(x.moved.clone())).unwrap_or_default();
        loop {
            tries += 1;
            if tries > 1 {
                // (nothing was answered yet: a `lastval()` in the body is the caller's still, not a number its last run took)
                let _ = crate::temp::with(&s, false, |x| Ok(x.moved.clone_from(&moved)));
            }
            // (the caller's session is kept, the transaction begun here not)
            // (one that a second request in the session has begun since isn't its to write in, nor to commit)
            if !start(app, &s, Level::Committed, false, job.clone(), false, None) {
                return Err(begun_since());
            }
            let ends = crate::temp::named(&app.lake, Some(s.clone())).and_then(Ends::of).ok_or_else(ended_since)?;
            let out = {
                // (a busy mark while the body runs: the idle upkeep must not end the transaction mid-statement)
                let of = crate::temp::sessions(&app.lake).and_then(|at| {
                    let id = at_in(&at, &s, |t| {
                        t.busy += 1;
                        t.alone = true;
                        t.id.clone()
                    })?;
                    Some((at, s.clone(), id))
                });
                let _busy = Busy { of, begun: false, left: false }; // (left halfway, the transaction begun here is rolled back: `Ends`)
                match began(Some(ends.id.clone()), body()).await {
                    // (sent twice, the second waited for the first's rows, and meets what it did, its key say: it is done)
                    Err(e) => match &named {
                        Some(j) if committed(&app.lake, j, "").await? => return Ok(None),
                        _ => return Err(e),
                    },
                    out => out?,
                }
            };
            let sent = match commit(app, &s).await {
                Ok((tag, warning, _)) if tag == "ROLLBACK" || warning.as_deref() == Some(crate::rules::txn::NONE_OPEN) => {
                    Err(crate::codes::coded("40001", "the transaction ended before its COMMIT: nothing was written"))
                }
                Ok((_, _, sent)) => Ok(sent),
                Err(e) => Err(e),
            };
            match sent {
                Ok(sent) => return Ok((sent["duplicate"] != true).then_some(out)),
                Err(e) if tries < 3 && matches!((crate::codes::of(&e), skips), ("40001", _) | ("23505", true)) => {
                    crate::landing::goes_on().await; // (as in `autocommit`)
                    crate::write::seen_here(app).await; // (a follower reads what refused it)
                }
                Err(e) => return Err(e),
            }
        }
    };
    let here = crate::temp::here().or_else(|| crate::temp::named(&app.lake, Some(s.clone()))); // (the caller's, in its block)
    crate::temp::SESSION.scope(here, run).await
}

/// The transaction `as_one` just began, by its id, rolled back as this is dropped unless its COMMIT took it: a body that never
/// ends (its request dropped midway: Ctrl-C, an HTTP client gone) leaves none open for the session's next statement. Another
/// one, which a second request in the same session began since the COMMIT, isn't its to end.
struct Ends {
    session: crate::temp::Named,
    id: String,
}

impl Ends {
    fn of(session: crate::temp::Named) -> Option<Ends> {
        let id = at_in(&session.at, &session.name, |t| t.id.clone())?;
        Some(Ends { session, id })
    }
}

impl Drop for Ends {
    fn drop(&mut self) { end_if(&self.session.at, &self.session.name, |t| t.id == self.id); }
}

/// A transaction's row locks at its leader while its COMMIT is there: let go as this drops, once it is answered, or once it was
/// given up before its commit was queued (a cancel or a timeout while it waits for the lake's lock, `landing`; a follower's stop,
/// `peers::named`): nothing of it is written then, and its client's next try writes the same rows. One dropped or unanswered
/// with its commit in the queue keeps them till their lease ends: who took them before it lands would change rows it hasn't read.
struct CommitLocks<'a> {
    lake: &'a Lake,
    id: String,
    done: Done,
}

impl Drop for CommitLocks<'_> {
    fn drop(&mut self) {
        if !self.done.queued {
            crate::locks::release(self.lake, &self.id); // (the transaction is over here, and its locks with it: ADR-067 §4)
        }
    }
}

/// Leader: checks the transaction against what committed since the points it read at, and writes it as one flush (a
/// retried one, by its id, changes nothing twice). Its locks are let go whatever the answer (`CommitLocks`). The counters it
/// started again are everyone's by then (`Commit::restarted`): who waited for one of its locks numbers rows after its own.
pub async fn commit_here(lake: &Lake, seq: &crate::log::Sequencer, lock: &crate::lake_lock::LakeLock, mut c: Commit) -> Result<Value> {
    let mut locks = CommitLocks { lake, id: c.id.clone(), done: Done::default() };
    let restarted = std::mem::take(&mut c.restarted);
    if !restarted.is_empty() {
        Box::pin(crate::seq::cleared(lake, &restarted)).await?;
    }
    let tables: Vec<String> = c.tables.iter().map(|(name, _, _)| name.clone()).collect();
    let moved: Vec<String> = c.own.iter().map(|p| p.table.clone()).collect(); // (taken before `write_changes` takes `c`)
    // (ADR-067 §7: autocommitted appends to these tables land before this commit reads them, or after it: never between)
    // (a table a view follows: the whole lock, which sees every commit before it, as a GROUP BY view may work its groups out
    // again from what the lake holds, M18a; a turn doesn't see the commits in flight. A failed look takes the whole lock too)
    let alone = c.rows_alone() && !crate::views::any_followed(lake, &tables).await.unwrap_or(true);
    let held = alone && holds_its_rows(lake, &mut c).await;
    let mut out = match alone {
        // (rows alone, as most commits are: checked and queued in a turn of the lake's lock, and waited for outside it, so the
        // commits of transactions that write other rows share a flush: group commit, `lake_lock::LakeLock`)
        // (and one that holds the locks of all of them closes no table: no write outside a transaction has one of its rows on its way)
        true if held => {
            let id = c.id.clone();
            crate::locks::kept(lake, &id, async {
                let mut turn = lock.turn().await;
                write_changes(lake, seq, c, Some(&mut turn), &mut locks.done).await
            }).await
        }
        true => {
            crate::locks::let_by(lake, &tables).await?;
            let mut turn = lock.turn().await;
            match crate::locks::close(lake, &tables).await {
                Ok(_gate) => write_changes(lake, seq, c, Some(&mut turn), &mut locks.done).await,
                Err(e) => Err(e),
            }
        }
        false => {
            // (beside the writes that wait for the lock too, where it isn't free and its rows are few: `together`)
            let free = lock.free().await;
            let seat = match free.is_none() && c.few() && !takes_named(lake, &c).await.unwrap_or(true) {
                true => crate::together::seat(lake, &tables, tables.clone()).await,
                false => None,
            };
            let landed = match seat {
                Some(seat) => seat.run(write_changes(lake, seq, c.clone(), None, &mut locks.done)).await,
                None => Ok(None),
            };
            match landed {
                Ok(None) => {
                    locks.done = Done::default();
                    crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
                    let _guard = match free {
                        Some(one) => one,
                        None => lock.lock().await,
                    };
                    match crate::locks::close(lake, &tables).await {
                        Ok(_gate) => crate::views::LOCKED.scope(true, write_changes(lake, seq, c, None, &mut locks.done)).await, // (its views' reworks: `views::derive`)
                        Err(e) => Err(e),
                    }
                }
                landed => landed.map(Option::unwrap_or_default),
            }
        }
    };
    locks.done.queued &= out.as_ref().is_err_and(crate::log::unanswered);
    match &mut out {
        // (sent again, it leaves them: rows written since have ids by now)
        Ok(said) if !restarted.is_empty() && said["duplicate"] != true => {
            if let Some(why) = started_again(lake, restarted).await {
                said[GO_ON] = j!(why);
            }
        }
        _ => {}
    }
    drop(locks);
    if out.is_ok() {
        for name in &moved {
            crate::table_formats::hint_own(lake, name);
        }
    }
    out
}

/// Does the transaction take rows of a table away, or change them, whose keys rows of another table may name? It looks for those with the
/// lock its own: a row that names one may come beside it (`together`).
async fn takes_named(lake: &Lake, c: &Commit) -> Result<bool> {
    for (i, (t, _, old)) in c.tables.iter().enumerate() {
        let some = c.rows.get(i).map_or(!old.is_empty(), |(_, old)| old.iter().any(|b| b.num_rows() > 0));
        if some && lake.cat.meta(&table_key(t)).await?.is_some_and(|m| m.kept_for.is_some()) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Most rows of a COMMIT whose locks are looked for one by one (`holds_its_rows`): many more take long to write, which a gate adds little to.
const FEW: usize = 1_000;

/// Does the transaction hold the lock of every row it writes, on this leader, now (ADR-183)? Not where it took none (REPEATABLE READ, a
/// COPY's rows, more than `locks::LOCK_MAX`), its lease ran out, or another leader granted them. Its rows are unpacked for it on the way.
async fn holds_its_rows(lake: &Lake, c: &mut Commit) -> bool {
    if !c.loads.is_empty() || !c.load_rows.is_empty() {
        return false;
    }
    if c.rows.is_empty() {
        let rows = c.tables.iter().map(|(_, new, old)| Ok((unipc(new)?, unipc(old)?))).collect::<Result<Vec<_>>>();
        let Ok(rows) = rows else { return false }; // (the commit says why)
        c.rows = rows;
    }
    if c.rows.iter().flat_map(|(new, old)| new.iter().chain(old)).map(RecordBatch::num_rows).sum::<usize>() > FEW {
        return false;
    }
    for ((name, ..), (new, old)) in c.tables.iter().zip(&c.rows) {
        let Ok(Some(meta)) = lake.cat.meta(&table_key(name)).await else { return false };
        let Ok(keys) = write_keys(&meta.logical_ref(), old, new) else { return false };
        if !crate::locks::holds(lake, &c.id, name, &keys) {
            return false;
        }
    }
    true
}

/// `turn`: the commit's turn of the lake's lock (rows alone: `Commit::rows_alone`); None, it holds the whole lock. All or nothing
/// (12-04 audit M3): the tables made at once for it (a leader that publishes the tables it makes, `--publish`, where its node
/// didn't: `write::entry_for`) are dropped again when it fails before its commit is in, so a failed COMMIT leaves none behind and
/// the COMMIT sent again makes them.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn write_changes<'a>(lake: &'a Lake, seq: &'a crate::log::Sequencer, c: Commit, turn: Option<&'a mut crate::lake_lock::Turn<'_>>, done: &'a mut Done) -> futures::future::BoxFuture<'a, Result<Value>> {
    Box::pin(write_changes_body(lake, seq, c, turn, done))
}

/// `write_changes`'s body, as its box polls it.
async fn write_changes_body(lake: &Lake, seq: &crate::log::Sequencer, c: Commit, turn: Option<&mut crate::lake_lock::Turn<'_>>, done: &mut Done) -> Result<Value> {
    let mark = made_by(c.job.as_ref().unwrap_or(&c.id));
    let by = user_of(c.by.as_ref()).to_string();
    let out = write_changes_in(lake, seq, c, turn, done).await;
    if out.as_ref().is_err_and(|e| !crate::log::unanswered(e)) && !done.landed { // (no answer came: it may have landed)
        for name in &done.made {
            // (only the table this commit made, `made_by`; under the lake's lock still, which `commit_here` holds)
            if let Err(e) = crate::ddl::drop_table(lake, name, true, true, Some(&mark), &[], &by).await {
                eprintln!("{name}: made at once for a COMMIT that failed, and not dropped again: {e:#}");
            }
        }
    }
    out
}

/// What `write_changes_in` did that its commit's flush doesn't undo when it fails: the tables it made at once (`made`), and
/// whether its commit was handed to the log (`queued`: it may land from then on, whoever waits for it) and is in (`landed`),
/// after which nothing is undone.
#[derive(Default)]
struct Done {
    made: Vec<String>,
    queued: bool,
    landed: bool,
}

/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn write_changes_in<'a>(lake: &'a Lake, seq: &'a crate::log::Sequencer, mut c: Commit, turn: Option<&'a mut crate::lake_lock::Turn<'_>>, done: &'a mut Done) -> futures::future::BoxFuture<'a, Result<Value>> {
    let Some(drafted) = c.drafted.take() else { return Box::pin(write_changes_in_body(lake, seq, c, None, turn, done)) };
    Box::pin(async move {
        // (sent again, it finds its own mark, and nothing is made again: the body puts it)
        if lake.cat.get::<u64>(&producer_key(&c.producer())).await?.is_some() {
            return Ok(j!({"committed": true, "duplicate": true}));
        }
        let drafted = drafted::Carried::before(lake, drafted, c.renamed.iter().filter(|r| r.made).map(|r| r.from.clone())).await?;
        drafted.seen(lake).reading(write_changes_in_body(lake, seq, c, Some(&drafted), turn, done)).await
    })
}

/// Leader, under the lake's lock: the FOREIGN KEYs a transaction made on tables it made (`Renamed::links`), written in those
/// tables' hidden entries, in a commit of their own before their rows' (`made_rows`): what the rows' checks found is counted by
/// each key's id, and the commit's renames give each its parent's name (`ddl::moved`). Each parent of a table it made is asked for
/// once more, as the catalog refuses no DROP for a hidden table's key: 40001 if another session dropped, renamed or changed it.
/// Nobody else reads the entries, and the transaction's end drops them if its COMMIT goes no further (`Staged`).
async fn write_links(lake: &Lake, c: &Commit) -> Result<()> {
    let (mut puts, mut rules, mut secs): (Vec<(String, Vec<u8>)>, Vec<crate::rules::Expect>, Option<u64>) = Default::default();
    for r in c.renamed.iter().filter(|r| r.made) {
        let there = lake.cat.get::<TableMeta>(&table_key(&r.from)).await?.filter(|m| r.read.is(&r.from, m));
        let mut m = there.ok_or_else(|| moved_away(r))?;
        // (an enforced one is not written here: `write_changes_in_body` puts it in with its proof, as `links::keyed` does)
        for l in r.links.iter().filter(|l| !l.link.enforced) {
            if !m.constraints.iter().any(|k| k.id == l.link.id) {
                m.constraints.insert(l.at.min(m.constraints.len()), l.link.clone()); // (there already: this COMMIT sent before)
            }
        }
        for link in m.constraints.iter().filter(|k| k.is_link()) {
            let Some((parent, _)) = &link.references else { continue };
            // (one of this commit's own is met below as it is named or altered, `Read::is`)
            let own = c.renamed.iter().any(|p| p.made && p.from == *parent) || c.altered.iter().any(|a| a.name == *parent);
            if !own && !crate::constraints::still_there(lake, link).await? {
                return Err(crate::codes::coded("40001", format!("could not serialize the transaction's CREATE TABLE {}: {parent}, which its FOREIGN KEY {} names, was dropped, renamed or changed while it ran. Run it again", r.to, link.name)));
            }
        }
        if !r.links.iter().any(|l| !l.link.enforced) {
            continue;
        }
        rules.extend(m.to_rules()?.links.into_iter().map(|l| l.rule));
        secs = secs.max(m.retention_secs);
        puts.push((table_key(&r.from), json(&m)));
    }
    if puts.is_empty() {
        return Ok(());
    }
    // (an older node would write past them; one Pondra enforces is checked by `write_changes_in_body`, which asks `links_format` for those itself)
    crate::constraints::links_format(lake, false).await?;
    // (asked once for them all: each answer is the findings' tables' whole entries, made for the longest retention given it)
    puts.extend(crate::views::checked_tables(lake, &rules, secs, None).await?);
    lake.cat.commit(puts, &[]).await
}

/// The enforced FOREIGN KEYs a COMMIT makes (`links::Made`): each one a table it made or renamed carries (`Renamed::links`, with its place
/// among the table's constraints), and each one an altered table's `Alter::Link` still has in its entry (a DROP since took it off, or
/// a DROP TABLE, has none). Each names its parent as the commit leaves it (`c.renamed`), and its own name now.
fn new_keys(c: &Commit, defined: &[(String, Arc<TableMeta>)], altered: &[(String, Arc<TableMeta>)]) -> Vec<crate::links::Made> {
    let after = |p: &str| c.renamed.iter().find(|r| r.from == p).map_or_else(|| p.to_string(), |r| r.to.clone());
    let mut keys = vec![];
    for r in c.renamed.iter().filter(|r| r.made) {
        for l in r.links.iter().filter(|l| l.link.enforced) {
            let parent = l.link.references.as_ref().map_or("", |(p, _)| p.as_str());
            keys.push(crate::links::Made { child: r.from.clone(), to: r.to.clone(), parent: after(parent), at: Some(l.at), link: l.link.clone(), then: None });
        }
    }
    for a in c.altered.iter() {
        let Some((_, m)) = defined.iter().chain(altered).find(|(n, _)| *n == a.name) else { continue };
        for alter in &a.alters {
            let Alter::Link { link } = alter else { continue };
            let Some(l) = m.links().find(|l| l.id == link.id && l.enforced) else { continue };
            let parent = l.references.as_ref().map_or("", |(p, _)| p.as_str());
            keys.push(crate::links::Made { child: a.name.clone(), to: a.name.clone(), parent: after(parent), at: None, link: l.clone(), then: None });
        }
    }
    keys
}

/// The parents of `keys` that are the lake's tables now and after the commit (a hidden name is none of either: no look has it).
fn named_parents(keys: &[crate::links::Made]) -> Vec<String> {
    let names = keys.iter().flat_map(|k| [k.link.references.as_ref().map_or(String::new(), |(p, _)| p.clone()), k.parent.clone()]);
    names.filter(|p| !p.is_empty() && !crate::sys::hidden(p)).collect::<BTreeSet<String>>().into_iter().collect()
}

/// `write_changes_in`'s body, as its box polls it. `drafted`: its other DDL (`Commit::drafted`), whose reads this one's checks go through.
async fn write_changes_in_body(lake: &Lake, seq: &crate::log::Sequencer, mut c: Commit, drafted: Option<&drafted::Carried>, turn: Option<&mut crate::lake_lock::Turn<'_>>, done: &mut Done) -> Result<Value> {
    // A job's commit that changes more than rows leaves a mark of its own, `txn:job-{job}:`, put with the rest: the rows' producers'
    // marks say that a commit of rows was sent before, and a `DROP TABLE a, b` has none, so sent again it dropped the tables another
    // client had made under those names since (12-22). One of rows alone leaves it too when a client named the job, beside its
    // rows, below: worked out again, the transaction may write another table than it did.
    let rows_alone = c.rows_alone() && drafted.is_none();
    let own_mark = c.job.as_ref().filter(|j| !rows_alone || named(j)).map(|j| format!("txn:{j}:")).or_else(|| drafted.map(|_| c.producer()));
    if let Some(p) = &own_mark {
        if lake.cat.get::<u64>(&producer_key(p)).await?.is_some() {
            return Ok(j!({"committed": true, "duplicate": true}));
        }
    }
    // (or sent again, and carried out by the leader as a change: the first, refused for a held row, comes here once it had its locks)
    if let Some(j) = c.job.as_ref().filter(|_| rows_alone).and_then(|j| j.strip_prefix("job-")) {
        if crate::write::sent(lake, j).await? {
            return Ok(j!({"committed": true, "duplicate": true}));
        }
    }
    let marked = |table: &str, producer: String, none: RecordBatch| {
        let src = crate::log::Src { producer, seq: 1, prev: None, door: false, for_table: None, by: None, keys: None };
        crate::log::Append { table: table.into(), src, batch: none, ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None }
    };
    // The own tables it wrote (I9t), first, before anything else is worked out: each still at the metadata its first INSERT read
    // (40001 otherwise, and nothing is written), its entry moved to the metadata its last INSERT wrote in the commit below
    // (`puts`, written whole or not at all), with a mark of no rows, as `adopt::file`'s, that makes this COMMIT sent again a
    // duplicate. One whose mark is in already is this COMMIT's, sent before: not checked again, as the pointer may have moved on
    // since (`write::record_pointer` asks `recorded` first too); its mark answers duplicate.
    let (mut pointed, mut own_marks): (Vec<(String, Vec<u8>)>, Vec<crate::log::Append>) = (vec![], vec![]);
    for p in &c.own {
        let producer = format!("{}{}", c.producer(), p.table);
        let mut meta = lake.cat.get::<TableMeta>(&table_key(&p.table)).await?.ok_or_else(|| own_moved(&p.table, &p.from))?;
        if lake.cat.get::<u64>(&producer_key(&producer)).await?.unwrap_or(0) == 0 {
            let folder = format!("data/{}/metadata/", meta.folder(&p.table));
            ensure!(p.to.starts_with(&folder) && p.to.ends_with(".metadata.json") && !crate::lake_files::leaves(&p.to), "{}: {} isn't a metadata file in its folder", p.table, p.to);
            let Some(at) = meta.ext.as_mut().filter(|s| s.format == "iceberg").and_then(|s| s.urls.first_mut()) else { return Err(own_moved(&p.table, &p.from)) };
            if *at == p.from {
                *at = p.to.clone();
                pointed.push((table_key(&p.table), json(&meta)));
            } else if *at != p.to {
                return Err(own_moved(&p.table, &p.from)); // (at `to`: moved by this COMMIT sent before, its mark gone since; nothing to put)
            }
        }
        own_marks.push(marked(&p.table, producer, RecordBatch::new_empty(crate::answer::schema(&meta.logical_columns())?)));
    }
    if c.renamed.iter().any(|r| r.made) {
        Box::pin(write_links(lake, &c)).await?;
    }
    // The rows it wrote to the tables its CREATE TABLEs made under hidden names (step 10, T9), first: written to those tables, in
    // a commit of their own that nobody else reads, each still the table its CREATE made (40001 otherwise). Their renames below
    // then take them into files with the table's own (`ddl::still`) and name them, with the rest of the commit. If that commit
    // doesn't go in, nothing was named, and the transaction's end drops the hidden tables with these rows (`Staged`).
    if let Some(early) = c.made_rows() {
        let altered: BTreeSet<String> = early.altered.iter().map(|a| a.name.clone()).collect();
        for r in c.renamed.iter().filter(|r| r.made && early.tables.iter().any(|(n, ..)| *n == r.from)) {
            if !lake.cat.get::<TableMeta>(&table_key(&r.from)).await?.is_some_and(|m| r.read.is(&r.from, &m)) {
                return Err(moved_away(r));
            }
        }
        write_changes(lake, seq, early, None, &mut Done::default()).await?; // (the whole lock is held: a commit with a CREATE is never rows alone)
        // (its columns may be others now: it is named as the ALTERs left it)
        for r in c.renamed.iter_mut().filter(|r| altered.contains(&r.from)) {
            let now = lake.cat.get::<TableMeta>(&table_key(&r.from)).await?.ok_or_else(|| moved_away(r))?;
            r.read = Read::of(&r.from, &now);
        }
    }
    // (a commit from this node's own transaction carries its rows; one sent over HTTP carries them as IPC)
    let mut rows = match c.rows.is_empty() {
        true => c.tables.iter().map(|(_, new, old)| Ok((unipc(new)?, unipc(old)?))).collect::<Result<Vec<_>>>()?,
        false => std::mem::take(&mut c.rows),
    };
    // A table whose rows it changes for the first time has its `$deleted` made before the entries an ALTER or a RENAME writes
    // again are read: it marks the table's entry `changed`, in a commit of its own (`change::companions`). An entry read
    // before it and written after it lost the mark, and the table's next change brought the old rows back (12-22).
    if !c.altered.is_empty() || !c.renamed.is_empty() {
        for ((name, ..), (_, old)) in c.tables.iter().zip(&rows) {
            if old.iter().any(|b| b.num_rows() > 0) {
                if let Some(meta) = lake.cat.get::<TableMeta>(&table_key(name)).await? {
                    crate::change::companions(lake, name, &meta, true).await?;
                }
            }
        }
    }
    // The tables it dropped (step 10, T2), next: each still the table its DROP read (40001 otherwise), worked out as a DROP TABLE
    // outside a transaction is (its checks again, its rows into files and held there), and written in the commit below, so its
    // drops, new tables and rows land together or not at all. (A transaction a job names runs no DDL, `as_one`: a commit sent
    // again holds no drop.)
    let mut drops: Vec<crate::ddl::Dropping> = vec![];
    let with: Vec<String> = c.dropped.iter().map(|d| d.name.clone()).collect(); // (all of them go in this commit: their links to each other don't count)
    for d in &c.dropped {
        match lake.cat.get::<TableMeta>(&table_key(&d.name)).await?.filter(|m| d.is(m)) {
            Some(meta) => drops.push(Box::pin(crate::ddl::dropping(lake, &d.name, &meta, d.purge, &with, user_of(c.by.as_ref()))).await?),
            None => return Err(dropped_meanwhile(&d.name)),
        }
    }
    let dropping = |name: &str| drops.iter().any(|d| d.name == name);
    // The tables it renamed (step 10, T3c), next: each still the table its RENAME read and its new name free but for the tables
    // this commit drops or renames (40001 otherwise), its checks met again, and its rows into files and held there, as
    // `ddl::rename` does; their entries move in the commit below, where a key one rename deletes and another puts is put
    // (`a → b, b → a`), and so may a table it made under a name one frees. A staged CREATE TABLE's table is one of them, renamed
    // from its hidden name (T8: `made_as`).
    let freed = |name: &str| dropping(name) || c.renamed.iter().any(|r| r.from == name);
    let mut held = vec![];
    for r in &c.renamed {
        if !lake.cat.get::<TableMeta>(&table_key(&r.from)).await?.is_some_and(|m| r.read.is(&r.from, &m)) {
            return Err(moved_away(r));
        }
        if r.made {
            crate::ddl::new_name(lake, &r.to).await?; // (its schema, which another session may have dropped while it was no one's: 3F000)
        }
        if !freed(&r.to) && crate::ddl::taken(lake, &r.to).await? {
            // (a staged CREATE TABLE's name another session made meanwhile: 42P07, as Postgres answers the second CREATE once the
            // first commits)
            return Err(match r.made {
                true => crate::write::already(&r.to),
                false => renamed_away(&r.from, &r.to),
            });
        }
        crate::ddl::unclaimed(lake, &r.to).await?;
        crate::ddl::renamable(lake, &r.from).await?;
        crate::ddl::renamed_alone(lake, &r.from).await?;
        held.push(crate::ddl::still(lake, &[r.from.clone(), crate::sys::deleted(&r.from)]).await?);
    }
    let (mut moved, moved_gone, _, _) = match c.renamed.is_empty() {
        true => Default::default(),
        false => {
            let renames: Vec<(&str, &str)> = c.renamed.iter().map(|r| (r.from.as_str(), r.to.as_str())).collect();
            let made: Vec<&str> = c.made.iter().map(|(n, _)| n.as_str()).collect();
            let staying = crate::ddl::staying(&renames, &made);
            let said: Vec<(&str, crate::ddl::Binding)> = c.renamed.iter().filter_map(|r| r.binding.map(|b| (r.from.as_str(), b))).collect();
            crate::ddl::moved(lake, &renames, &drops.iter().map(|d| d.name.as_str()).collect::<Vec<_>>(), &said, &staying).await?
        }
    };
    // The tables it made (step 10, T1): made again here, under the lake's lock, from their definitions, and written in the
    // commit that appends their rows (`Flush::defined`), so both land or neither. One there already under this transaction's
    // mark is its own, written by this COMMIT sent before (a retry over HTTP): its rows are the duplicates their producers'
    // marks answer. Any other there is 42P07, and nothing is written.
    let mark = made_by(c.job.as_ref().unwrap_or(&c.id));
    let mut defined: Vec<(String, Arc<TableMeta>)> = vec![];
    for (name, spec) in &c.made {
        // (under a name it dropped or renamed: the table there is the one this commit drops or renames)
        if let Some(m) = lake.cat.get::<TableMeta>(&table_key(name)).await?.filter(|_| !freed(name)) {
            match m.made_by.as_deref() == Some(mark.as_str()) {
                true => continue,
                false => return Err(crate::write::already(name)),
            }
        }
        // (boxed, as below: `table_def`'s future would otherwise be carried by every statement's, which may commit)
        match Box::pin(crate::write::entry_for(lake, name, spec, freed(name))).await? {
            Some((name, meta, _)) => {
                // (two new tables of one commit never share a folder: each chose its own as if it were the only new one)
                if defined.iter().any(|(n, m)| m.folder(n) == meta.folder(&name)) {
                    return Err(crate::codes::coded("40001", format!("could not serialize the CREATE TABLE {name}: its folder is another new table's of this transaction. Run it again")));
                }
                defined.push((name, Arc::new(meta)));
            }
            // (this leader publishes the tables it makes, `--publish`, which its node didn't: written first, as at once; not under a
            // name this commit drops, which would be written over the table it drops before the drop)
            None if freed(name) => return Err(crate::codes::coded("0A000", format!("this server's leader publishes the tables it makes (--publish), so {name} is made at once, before its DROP TABLE could be: run the DROP TABLE {name} in a transaction of its own first"))),
            None => {
                // (under this commit's mark, as its node sent it: a COMMIT that fails drops only it, `write_changes`, and one sent
                // again adopts it, above)
                drop(Box::pin(crate::write::create_table(lake, name, &crate::write::made_by_job(spec.clone(), &mark, false)?)).await?);
                done.made.push(name.clone()); // (made at once here: this leader publishes the tables it makes)
            }
        }
    }
    // The tables it altered (step 10, T3a): each the table its first ALTER read, its columns in the order read (40001 otherwise),
    // or the one it made, as made here; its ALTERs made again on that entry, in order, and written in the commit below with the
    // rest (`Flush::defined`, which its rows are packed for, and `Flush::puts`, what goes with them). An ALTER that no longer
    // goes is 40001 too: the table changed while the transaction ran.
    let mut altered: Vec<(String, Arc<TableMeta>)> = vec![];
    let (mut alter_puts, mut readers, mut rules_gone) = (vec![], vec![], vec![]);
    for a in &c.altered {
        // (a column that owes the rows there a value, kept while there were none, or given to them as of a commit: none still, or none
        // since the first such commit, and none till this one)
        let owing: Vec<Option<u64>> = a.alters.iter().filter_map(|x| match x { Alter::Fill(f) => Some(f.read), _ => None }).collect();
        if a.read.is_some() && !owing.is_empty() && lake.cat.get_raw(&table_key(&a.name)).await?.is_some() {
            held.push(crate::defaults::unwritten(lake, &a.name, owing.into_iter().min().flatten()).await?);
        }
        let made = defined.iter().position(|(n, _)| *n == a.name);
        let mut m = match (&a.read, made) {
            (None, Some(i)) => (*defined[i].1).clone(),
            (None, None) if !done.made.contains(&a.name) => continue, // (made under its mark already: this COMMIT sent again, its ALTERs in)
            (Some(_), Some(_)) => bail!("{}: altered as the table that was there, and made", a.name), // (a DROP forgets its ALTERs: `kept_ddl`)
            (read, _) => match lake.cat.get::<TableMeta>(&table_key(&a.name)).await?.filter(|m| read.as_ref().is_none_or(|r| r.is(&a.name, m))) {
                Some(m) => m,
                None => return Err(altered_meanwhile(&a.name, None)),
            },
        };
        let had = m.expect.clone();
        for alter in &a.alters {
            if let Some((puts, by_position)) = alter.made(lake, &a.name, &mut m, false).await.map_err(|e| altered_meanwhile(&a.name, Some(e)))? {
                alter_puts.extend(puts);
                readers.extend(by_position);
            }
        }
        rules_gone.extend(crate::rules::whole::gone(&had, &m.expect)); // (a dropped column's whole-table rules' totals)
        if made.is_none() {
            alter_puts.extend(crate::ddl::deleted_follows(lake, &a.name, &m).await?); // (its replaced rows' table takes the columns made: last, so it wins)
        }
        match made {
            Some(i) => defined[i].1 = Arc::new(m),
            None => altered.push((a.name.clone(), Arc::new(m))),
        }
    }
    // (the lake's format keeps a UNIQUE over more than columns; its node, a follower, only asked whether every node knows it)
    for (_, m) in defined.iter().chain(&altered) {
        crate::over::format(lake, &m.constraints).await?;
    }
    // The enforced FOREIGN KEYs it makes, each in its child's entry and marked in its parent's, in the commit below: one that fails
    // leaves no mark. Proved after the rows are worked out (`links::proved`).
    let mut keys = new_keys(&c, &defined, &altered);
    if !keys.is_empty() {
        crate::constraints::links_format(lake, true).await?; // (the lake's format keeps them: `format::ENFORCED`)
        let renames: Vec<(&str, &str)> = c.renamed.iter().map(|r| (r.from.as_str(), r.to.as_str())).collect();
        let mut e = crate::links::Entries { moved: &mut moved, defined: &mut defined, altered: &mut altered };
        crate::links::keyed(lake, &mut keys, &renames, &mut e).await?;
        for k in &keys {
            let (_, parent) = k.then.as_ref().context("`links::keyed` sets each key's entries")?;
            // (the parent must still have what the key names, and be a table a key may name: another session may have dropped its
            // UNIQUE or set a TTL meanwhile; the name now is the lake's, a hidden one having no look to lose)
            let now = k.link.references.as_ref().map(|(p, _)| p.clone()).unwrap_or_default();
            let named = k.link.references.as_ref().map(|(_, ks)| ks.clone()).unwrap_or_default();
            if !crate::constraints::keyed_by(&parent.logical_ref(), &named, true) {
                return Err(crate::codes::coded("40001", format!("could not serialize the transaction's CREATE TABLE {}: {now}, which its FOREIGN KEY {} names, was dropped, renamed or changed while it ran. Run it again", k.to, k.link.name)));
            }
            if !crate::sys::hidden(&now) {
                crate::links::may_be_named(lake, &k.child, &now, parent).await?;
            }
        }
    }
    // The rules its ALTERs add to tables the lake has rows of: those are looked at before the commit where any came since (`rules_proved`)
    let looked = rules_added(lake, &c, &altered).await?;
    // (the rows of the tables on either side of an enforced FOREIGN KEY, and the parents its rows name: `links`)
    let (mut own, mut asks) = (crate::links::Own::new(), BTreeSet::new());
    let (mut pending, mut flown) = (vec![], crate::lake_lock::Flown::new());
    let mut asked: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new(); // (the parents each table's rows looked up, where a DEFERRABLE key is among its links: `again` at COMMIT)
    let (mut read, mut read_as) = (BTreeMap::new(), BTreeMap::new()); // (the tables a loading door may write a row of its own into: `log::Flush::read`, and each as its checks read it)
    for (i, (name, ..)) in c.tables.iter().enumerate() {
        let (new, old) = std::mem::take(&mut rows[i]);
        let stored = match defined.iter().chain(&altered).find(|(n, _)| n == name) {
            Some((_, m)) => m.clone(),
            None => lake.cat.meta(&table_key(name)).await?.with_context(|| format!("no table {name} (dropped while the transaction ran)"))?,
        };
        // (its statements took away rows of another table of this name: one dropped, replaced or renamed away while it ran. The
        // table here has none of them, so each new version would be a second row, and each deleted row still there)
        if c.reads.get(name).and_then(|r| r.of.as_ref()).is_some_and(|of| !of.names(name, &stored)) {
            return Err(crate::codes::coded("40001", format!("could not serialize access: {name} was dropped or made again since the transaction read it. Run it again")));
        }
        // (an INSERT without a column list whose node put its values by an order of the columns the table no longer has: a
        // follower that hadn't seen a move yet, as `log::placed_for` checks an autocommitted one; under the lock DDL takes too)
        if c.placed.get(name).is_some_and(|placed| placed.iter().any(|p| !stored.places(*p))) {
            return Err(crate::codes::coded("40001", crate::log::moved(name)));
        }
        // (rows under SQL's names that the table now gives another column, or none: another session renamed or dropped one while
        // the transaction ran, and its values would have gone nowhere, NULL in the column it was: step 10, T3b)
        if c.named.get(name).is_some_and(|named| !names_as(&stored, named)) {
            return Err(renamed_meanwhile(name));
        }
        // (rows that missed a rule the table has now, one another session added while the transaction ran, as an ALTER … ADD
        // FOREIGN KEY: what its statements' checks found is without it, and the rows never met it. 40001, as the log refuses a
        // stale part: run again, they meet it. Not a table this commit makes: its rules are its words', made again here under
        // new ids, which its rows met. Nor the key that names a parent, `kept_for`: what this commit takes away is looked for in
        // every child below, `LetGo`, whichever key names it, so a child made beside its parent's rows is no reason to refuse them)
        let own_rule = |id: &str| stored.kept_for.as_deref() != Some(id) || stored.links().any(|l| l.id == id);
        let met = c.met.get(name).filter(|_| !c.made.iter().any(|(n, _)| n == name));
        // (a key made here is none of the rows' business: they met it when `links::proved` looks at them)
        if met.is_some_and(|met| stored.rule_ids().any(|id| own_rule(id) && !met.iter().any(|m| m == id) && !keys.iter().any(|k| k.link.id == id))) {
            return Err(crate::codes::coded("40001", crate::log::stale(name)));
        }
        let meta = stored.logical_ref();
        let append = meta.key.is_empty();
        // A keyed COPY's rows (`loaded`): written over whatever holds their keys, as the COPY outside a transaction writes them,
        // so neither checked as a plain INSERT's nor against what committed since; and the table's rows of the COPY's keys the
        // transaction then deleted or moved, read here under the lake's lock, deleted with its own old rows (a table this
        // commit makes has none).
        let (free, lone) = match (c.load_rows.get(name), c.loads.get(name)) {
            (Some((f, l)), _) => (f.clone(), l.clone()),
            (None, Some((f, l))) => (unipc(f)?, unipc(l)?),
            (None, None) => (vec![], vec![]),
        };
        let loading = !free.is_empty() || !lone.is_empty();
        if let Some(turn) = turn.as_deref() {
            // (its checks read more of the table than its own rows' keys, which the commits in flight may write: a UNIQUE's
            // new values, an ON CONFLICT's targets, a keyed COPY's rows)
            if loading || stored.enforced() && crate::constraints::gives(&meta, &old, &new).unwrap_or(true) || c.reads.get(name).is_some_and(|r| r.keys.keys().any(|k| is_on(&meta, k))) {
                turn.wait_table(name).await;
            }
        }
        let old_rows = old.len(); // (the transaction's own old rows: those deleted here come after them)
        let mut old = old;
        if !append && !defined.iter().any(|(n, _)| n == name) {
            for b in lone.iter().filter(|b| b.num_rows() > 0) {
                old.extend(held_rows(lake, name, &meta, b, lake.visible()).await?);
            }
            // (views kept from each change follow it: the rows its COPY writes over, which they take back, B3)
            for b in free.iter().filter(|b| meta.taken_back && b.num_rows() > 0) {
                old.extend(replaced_by(lake, name, &meta, b, lake.visible()).await?);
            }
        }
        // (a keyed COPY's row that replaces one whose enforced UNIQUE a FOREIGN KEY names: views that take rows back have them in `old`)
        let mut replaced = vec![];
        if stored.kept_for.is_some() && stored.enforced() && !meta.taken_back {
            for b in free.iter().filter(|b| b.num_rows() > 0) {
                replaced.extend(replaced_by(lake, name, &meta, b, lake.visible()).await?);
            }
        }
        let joined = meta.looked_up && (loading || new.iter().any(|b| b.num_rows() > 0)); // (GROUP BY views join it: M18b)
        if old.iter().any(|b| b.num_rows() > 0) || joined {
            match old.iter().any(|b| b.num_rows() > 0) {
                true => crate::views::can_follow(lake, name).await?,
                false => crate::views::can_follow_joined(lake, name).await?,
            }
            if let Some(v) = crate::views::filling(lake, name).await? {
                return Err(crate::codes::coded("40001", format!("could not serialize access: materialized view {v} is still being filled from {name}'s rows")));
            }
        }
        let mut mine: HashSet<Vec<String>> = write_keys(&meta, &old[..old_rows], &new)?.into_iter().collect();
        let reads = c.reads.get(name).cloned().unwrap_or_default();
        // (an append table's conflict targets read by an INSERT … ON CONFLICT are checked here too: a row another writer put under
        // one outside a lock is caught at the commit, as a keyed table's rows are)
        if meta.key.is_empty() {
            mine.extend(reads.keys.keys().filter(|k| is_on(&meta, k)).cloned());
        }
        if let Some(turn) = turn.as_deref() {
            turn.wait_rows(name, &mine).await; // (a row a commit in flight writes: checked once it has landed)
        }
        let at = lake.visible(); // (what these checks read: a door's rows may come in from here on, `read`)
        // (the log's rows are under the names the lake's columns have, which an ALTER kept here may have changed)
        let there = match c.altered.iter().any(|a| a.name == *name) {
            true => lake.cat.meta(&table_key(name)).await?,
            false => None,
        }.unwrap_or_else(|| stored.clone());
        conflicts(lake, name, &there.logical_ref(), &reads, &mine).await?;
        if !defined.iter().any(|(n, _)| n == name) {
            forgotten(lake, name, &meta, &reads, &mine, &old[..old_rows], &new).await?;
        }
        if !mine.is_empty() && (!append || mine.iter().any(|k| is_on(&meta, k))) {
            read.insert(name.clone(), at);
            read_as.insert(name.clone(), there);
        }
        flown.insert(name.clone(), mine);
        let producer = format!("{}{name}", c.producer());
        // (a plain INSERT's key is new at COMMIT too: `constraints.rs`; the rows' CHECKs met them as each statement wrote them,
        // and the rest of the table's rules too while they are the ones the rows were shaped for: IPC rows, and rows shaped for
        // other rules, are checked again, as `rules::checked` checks any door's: its rules that keep, leave out or count a row
        // the rows met, above, or one it dropped, as its own ALTER did with a column, or one made again here for a table it made)
        let rules = stored.rules()?;
        let made_for = c.made_for.get(i).cloned().flatten().filter(|t| crate::rules::Table::same(t, &rules));
        if loading && stored.key_checked() && new.iter().any(|b| b.num_rows() > 0) {
            // (the rest of its new rows hold keys it didn't take from the table: checked here, as `appends` checks a plain INSERT's)
            let rest = datafusion::arrow::compute::concat_batches(&new[0].schema(), &new)?;
            crate::constraints::key_check(lake, name, &stored, None, &rest, false).await?;
        }
        let (plain, new) = match loading {
            true => (false, new.into_iter().chain(free).collect()),
            false => (true, new),
        };
        // (an enforced FOREIGN KEY's either side, and a table a rule is added to; not for a COMMIT sent again whose first is in, which
        // its producers' marks answer)
        let sided = looked.iter().any(|l| l.name == *name) || keys.iter().any(|k| k.child == *name || k.link.references.as_ref().is_some_and(|(p, _)| p == name));
        if (stored.kept_for.is_some() || crate::links::holds(&stored) || sided) && lake.cat.get::<u64>(&producer_key(&producer)).await?.unwrap_or(0) == 0 {
            for l in rules.links.iter().filter(|l| l.enforced) {
                asks.insert(l.parent.clone());
                if let Some(turn) = turn.as_deref() {
                    turn.wait_table(&crate::links::going(&l.parent)).await; // (a commit in flight that takes keys from it: what this one looks up again reads it landed)
                }
            }
            own.insert(name.clone(), crate::links::as_kept(&stored, &[&old[..], &replaced[..]].concat(), &new)?);
        }
        let (mut p, _) = crate::rules::committing(crate::change::appends(lake, seq, name, &stored, old, new, &producer, plain, crate::change::Looked::No, made_for.as_ref(), c.by.as_ref())).await?;
        // (its statements' checks' counts and rows left out, with its rows: on its own append, or on one of no rows that moves its
        // producer as its rows' would, when the checks left every row out)
        let (mut also, mut parents) = (vec![], std::collections::BTreeMap::new());
        for f in c.found.get(name).into_iter().flatten() {
            let found = f.expected()?;
            also.extend(crate::views::table_checked(&stored, c.shown.get(name).unwrap_or(name), &producer, &found)?);
            crate::rules::earliest(&mut parents, found.parents); // (the parents its statements read, the earliest: the rows' `Part::parents`)
        }
        // (a key made here is proved whole below, and this commit itself marks its parent: the rows say nothing of a parent no other key
        // names. Every other one they read stays, one renamed since too: its old name is marked, which sends the rows back to look again)
        let made_here = |l: &Constraint| keys.iter().any(|k| k.link.id == l.id);
        let named_by = |p: &str, here: bool| stored.links().any(|l| l.enforced && made_here(l) == here && l.references.as_ref().is_some_and(|(r, _)| r == p));
        parents.retain(|p, _| !named_by(p, true) || named_by(p, false));
        crate::change::carry(&mut p, name, &stored, &producer, also, c.by.as_ref())?;
        // (and a COPY's into a table that names itself: a row was held by any row of its batch, one that a later row of its key replaces too)
        let again = |l: &crate::rules::Link| c.unasked || l.held.defer != crate::table_record::Defer::Never || (loading && l.parent == *name);
        if rules.links.iter().any(|l| l.enforced && again(l)) {
            asked.insert(name.clone(), parents.clone());
        }
        crate::change::read_at(&mut p, name, parents);
        pending.extend(p);
    }
    // The keys it takes from tables that enforced FOREIGN KEYs name: refused while a row names one, in its turn, the commits in
    // flight that write such a table landed first. Its flush says as of when it looked, and which tables let a key go (invariant 537).
    // The marks of the enforced keys this commit takes off: an altered table's entry the lake has, and not the one it makes. `LetGo`
    // lets their parents' rows go, and `again` refuses no row for them.
    let mut off = BTreeSet::new();
    for (name, m) in &altered {
        if let Some(was) = lake.cat.meta(&table_key(name)).await? {
            off.extend(was.links().filter(|l| l.enforced && !m.links().any(|n| n.id == l.id)).map(|l| crate::links::mark(name, &l.id)));
        }
    }
    let mut let_go = Box::pin(crate::links::LetGo::of(lake, own, &with, &off)).await?;
    // (`ran`: the parents whose actions this transaction ran. A row the COMMIT finds that names one of them came since its action read
    // the child, so the statement goes round again (40001). A COPY's rows that move a referenced UNIQUE's value ran no action: none of
    // their parents is in it)
    let_go.ran = let_go.parents().into_iter().filter(|p| !c.loads.contains_key(p) && !c.load_rows.contains_key(p)).collect();
    if c.unasked {
        let_go.none_ran();
    }
    if let Some(turn) = turn.as_deref() {
        for child in let_go.children() {
            turn.wait_table(&child).await;
        }
    }
    if !keys.is_empty() || !looked.is_empty() {
        // (a parent's row that went before any key named it, unmarked: who read it earlier looks again, as `marked` says)
        crate::log::let_go(lake, &named_parents(&keys));
        seq.block().await?; // (a commit, which takes the marks; and the rules' tables' writes in flight land before their look)
    }
    let mut seen = lake.visible();
    Box::pin(let_go.check(lake, seen, &c.looked)).await?;
    // (a DEFERRABLE key's rows may never have been looked up, `Host::waits`: every such key's, whatever the transaction said of it,
    // as nothing it kept says which did, invariant 564; and every key's, of one that switched keys off, `Commit::unasked`. The rows of this commit's own parents count, those it takes away don't: above)
    if !asked.is_empty() {
        for (child, parents) in Box::pin(crate::links::again(lake, &let_go.own, &|t, l| (c.unasked || l.held.defer != crate::table_record::Defer::Never || l.parent == t) && !off.contains(&crate::links::mark(t, &l.rule.id)))).await? {
            let Some(mut all) = asked.remove(&child) else { continue };
            crate::rules::earliest(&mut all, parents);
            crate::change::read_at(&mut pending, &child, all);
        }
    }
    if !keys.is_empty() {
        crate::links::proved(lake, &keys, &let_go.own, seen).await?;
    }
    rules_proved(lake, &looked, &let_go.own, seen).await?;
    // (what this COMMIT's flush says it read of the children: those of the keys, its sides, as well as `let_go`'s, and the rules' tables)
    let watched = |at: u64| -> BTreeMap<String, u64> {
        let mut w = let_go.read(at);
        w.extend(crate::links::sides(&keys).into_iter().map(|t| (t, at)));
        w.extend(looked_sides(&looked).into_iter().map(|t| (t, at)));
        w
    };
    flown.extend(let_go.parents().iter().map(|p| (crate::links::going(p), HashSet::new())));
    pending.extend(own_marks); // (the own tables' marks, I9t: above)
    let own_mark = match (own_mark, pending.first()) {
        (Some(p), Some(first)) if rows_alone => {
            let beside = marked(&first.table, p, RecordBatch::new_empty(first.batch.schema()));
            pending.push(beside);
            None
        }
        (p, _) => p,
    };
    if own_mark.is_none() && pending.is_empty() && defined.is_empty() && drops.is_empty() && altered.is_empty() && c.renamed.is_empty() && c.indexes.is_empty() && drafted.is_none() {
        return Ok(j!({"committed": true}));
    }
    // (what follows the tables it drops, renames and alters, their comments and indexes, as at once: `ddl::followers`, first, so
    // the drops' and the renames' puts win a shared key)
    // (a commit of rows alone scans nothing; a staged CREATE TABLE's rename from its hidden name moves nothing: a hidden name has no
    // index or comment, and only a DROP COLUMN leaves an index or a comment on a column gone)
    let moves: Vec<(&str, Option<&str>)> = drops.iter().map(|d| (d.name.as_str(), None)).chain(c.renamed.iter().filter(|r| !r.made).map(|r| (r.from.as_str(), Some(r.to.as_str())))).collect();
    let dropped_columns: Vec<(String, Arc<TableMeta>)> = altered.iter().filter(|(n, _)| c.altered.iter().any(|a| a.name == *n && a.alters.iter().any(|x| matches!(x, Alter::Drop { .. })))).cloned().collect();
    let mut were = vec![]; // (the entries as they are, of those that had an enforced FOREIGN KEY: their parents are let off below)
    // (and those an ALTER took a FOREIGN KEY off, which a DROP CONSTRAINT or a DROP TABLE of a child takes off too)
    let unlinking = c.altered.iter().filter(|a| a.alters.iter().any(|x| matches!(x, Alter::Unlink { .. }))).map(|a| a.name.clone());
    let were_altered: BTreeSet<String> = dropped_columns.iter().map(|(n, _)| n.clone()).chain(unlinking).collect();
    for name in &were_altered {
        were.extend(lake.cat.get::<TableMeta>(&table_key(name)).await?.filter(crate::links::holds));
    }
    let (followed, followed_gone) = match moves.is_empty() && dropped_columns.is_empty() {
        true => Default::default(),
        false => match drafted {
            Some(d) => d.followers(lake, &moves, &dropped_columns).await?,
            None => crate::ddl::followers(lake, &moves, &dropped_columns).await?,
        },
    };
    // (the drops' records, the renames' and the ALTERs', one put a key, the last (a `$deleted` each ALTER followed; a share the
    // renames changed, which the drops' change too); a key put, or a table's made again under a dropped or renamed name, isn't
    // deleted, which would undo it: `Kv::write`)
    let mut puts: BTreeMap<String, Vec<u8>> = followed.into_iter().chain(drops.iter_mut().flat_map(|d| std::mem::take(&mut d.puts))).collect();
    puts.extend(moved);
    puts.extend(alter_puts);
    puts.extend(pointed); // (the own tables' moved entries, I9t)
    puts.extend(own_mark.iter().flat_map(|p| crate::log::own_mark(p, crate::log::now_ms())));
    let mut gone: Vec<String> = drops.iter_mut().flat_map(|d| std::mem::take(&mut d.gone)).chain(moved_gone).chain(followed_gone).chain(rules_gone).collect();
    // The indexes it kept (`KeptIndex`), put with the rest, before the deletes are filtered (so one that reuses a name a dropped
    // table's index had keeps its put): each on its table's entry as the commit leaves it (`defined`, `altered`, a staged CREATE
    // TABLE's hidden entry, else the lake's), its columns all there (40001 otherwise), its name free but for the keys this commit
    // deletes (42P07 otherwise), or its own under this commit's mark (a COMMIT sent again: skipped).
    for k in &c.indexes {
        let table = &k.index.table;
        let entry = match defined.iter().chain(&altered).find(|(n, _)| n == table) {
            Some((_, m)) => m.clone(),
            None => {
                let from = c.renamed.iter().find(|r| r.made && r.to == *table).map_or_else(|| table.clone(), |r| r.from.clone());
                let gone_entry = || crate::codes::coded("40001", format!("could not serialize the CREATE INDEX {}: its table {table} was dropped or changed while the transaction ran. Run it again", k.name));
                lake.cat.meta(&table_key(&from)).await?.ok_or_else(gone_entry)?
            }
        };
        if !k.index.columns().iter().all(|col| entry.live().any(|(s, _, _)| s == col)) {
            return Err(crate::codes::coded("40001", format!("could not serialize the CREATE INDEX {}: a column it names is gone from {table}. Run it again", k.name)));
        }
        if lake.cat.get::<crate::index::Index>(&crate::index::key(&k.name)).await?.is_some_and(|i| i.made_by.as_deref() == Some(mark.as_str())) {
            continue; // (written by this COMMIT sent before)
        }
        let clash = crate::index::taken_but(lake, &k.name, &gone).await? || defined.iter().any(|(n, _)| *n == k.name) || c.renamed.iter().any(|r| r.to == k.name);
        if clash {
            return Err(crate::codes::coded("42P07", format!("relation \"{}\" already exists", k.name)));
        }
        puts.insert(crate::index::key(&k.name), json(&k.index));
    }
    if let Some(d) = drafted {
        let entries: Vec<(String, Arc<TableMeta>)> = defined.iter().chain(&altered).cloned().collect();
        d.over(lake, &entries, &mut puts, &mut gone).await?;
    }
    let deletes: Vec<String> = gone.into_iter().filter(|k| !puts.contains_key(k) && !defined.iter().any(|(n, _)| table_key(n) == *k)).collect();
    let mut puts: Vec<(String, Vec<u8>)> = puts.into_iter().collect();
    // (a table it dropped and made again counts in the sequence of the name, as in Postgres: `seq::again`)
    let made: Vec<&str> = c.renamed.iter().filter(|r| r.made).map(|r| r.to.as_str()).collect();
    let swaps = crate::seq::again(lake, &made, &mut puts, &deletes).await?;
    // (an altered table's entry goes in as a made one's does: written in the commit, and its rows packed for it)
    done.queued = true; // (or about to be: `Locks`)
    let defined: Vec<(String, Arc<TableMeta>)> = defined.into_iter().chain(altered.iter().cloned()).collect();
    let mut with = crate::change::With { defined, puts, deletes, swaps, read, children: watched(seen), lets_go: let_go.parents() };
    let flown = Arc::new(flown);
    let mut flight = None;
    let mut outcome = match turn {
        // (its flush queued in its turn, the next transaction's checks start, and its own flush is waited for outside them, in
        // flight meanwhile: what a turn checks after this reads it once it lands, `Turn::wait_rows`. Rows alone: no entries,
        // puts or deletes, `Commit::rows_alone`)
        Some(turn) => {
            let queued = crate::change::queue_with(lake, seq, &pending, &with).await?;
            flight = Some(turn.fly(flown.clone()));
            turn.checked();
            match queued.outcome().await? {
                crate::log::Outcome::Retry(r) if r.is_empty() => crate::change::submit_with(lake, seq, &pending, &with).await?, // (views changed: packed again)
                o => o,
            }
        }
        None => crate::change::submit_with(lake, seq, &pending, &with).await?,
    };
    // A loading door, which waits for no lock and no gate, wrote into a table as this commit was checked, and nothing of it went
    // in (`log::Ack::behind`, invariant 558). The doors' next rows for its tables wait, those before it are in, and it is
    // checked against them: 40001 where one is a row of its own, and in next where none is. Still in flight, so the turns
    // after it that write a row of its own wait for it.
    // So it is where a child took a row since this looked for one that names a key it takes, and where a parent let a key go
    // since its own rows looked: looked at again, the doors' next rows for those tables waiting.
    for _ in 0..3 {
        if crate::change::overtaken(&outcome) {
            let _paused = seq.pause(&with.read.keys().cloned().chain(let_go.children()).chain(crate::links::sides(&keys)).chain(looked_sides(&looked)).collect::<Vec<_>>()).await?;
            let now = lake.visible();
            with.read.values_mut().for_each(|at| *at = now); // (it reads them again now, and says so: the pause goes with its asker)
            for (name, stored) in &read_as {
                conflicts(lake, name, &stored.logical_ref(), &c.reads.get(name).cloned().unwrap_or_default(), &flown[name]).await?;
            }
            Box::pin(let_go.check(lake, now, &let_go.marks(seen))).await?;
            if !keys.is_empty() {
                // (the parents' let-go and the block again, as above, and the keys proved as of now: the pause holds the sides)
                crate::log::let_go(lake, &named_parents(&keys));
                seq.block().await?;
                crate::links::proved(lake, &keys, &let_go.own, now).await?;
            }
            rules_proved(lake, &looked, &let_go.own, now).await?;
            (seen, with.children) = (now, watched(now));
            outcome = crate::change::submit_with(lake, seq, &pending, &with).await?;
        } else if crate::change::sent_back(&outcome) {
            // (a parent let a key go since this one's rows looked: they look again, and the rows' parents are read as of now)
            let _paused = seq.pause(&asks.iter().cloned().collect::<Vec<_>>()).await?;
            for (child, parents) in Box::pin(crate::links::again(lake, &let_go.own, &|t, l| !off.contains(&crate::links::mark(t, &l.rule.id)))).await? {
                crate::change::read_at(&mut pending, &child, parents);
            }
            outcome = crate::change::submit_with(lake, seq, &pending, &with).await?;
        } else {
            break;
        }
    }
    drop(flight);
    let duplicate = crate::change::landed(&outcome, || "could not serialize the transaction's commit: a table it writes changed as it committed. Run it again".into())?;
    done.landed = true;
    if let crate::log::Outcome::Acks(acks) = &outcome {
        crate::seq::followed(lake, &with.swaps, acks).await;
    }
    for d in drops {
        d.dropped(lake, &with.swaps).await; // (its commit is in: its published copies' objects go, and its sequences if it isn't kept)
    }
    for (name, m) in &dropped_columns {
        crate::write::landed(&format!("dropping the sequence of {name}'s dropped column"), crate::seq::drop_owned(lake, m, &with.swaps).await); // (it goes with it, as at once: `ddl::alter_column`)
    }
    for was in &were {
        crate::links::let_off(lake, was).await; // (the parents of the keys the ALTER took off, which their children no longer name)
    }
    // (other engines read the new columns once its commit is in, as after an ALTER at once: `table_def_as`)
    let changed = |n: &str| c.altered.iter().any(|a| a.name == n && a.alters.iter().any(Alter::shown));
    let shown = altered.iter().find(|(n, m)| changed(n) && !m.publish.is_empty()).map(|(_, m)| m.clone());
    crate::write::landed("telling the other engines that read its tables", crate::write::published(lake, &shown.unwrap_or_default(), &readers).await);
    Ok(j!({"committed": true, "duplicate": duplicate}))
}

/// The keys of the rows a write changes: a keyed table's, as text, from the old and the new rows (in SQL's names); an
/// append table's, the `_row_id`s of the old rows (a new row is nobody's yet, and a temporary id is the transaction's own).
pub(crate) fn write_keys(meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<Keys> {
    let mut keys: Keys = vec![];
    if meta.key.is_empty() {
        for ids in old.iter().filter_map(|b| b.column_by_name(crate::text::ROW_ID)) {
            keys.extend(ids.as_primitive::<Int64Type>().iter().flatten().filter(|i| *i >= 0).map(|i| vec![i.to_string()]));
        }
    } else {
        let named = |b: &RecordBatch| meta.to_logical(b).unwrap_or_else(|_| b.clone());
        let (old, new): (Vec<_>, Vec<_>) = (old.iter().map(named).collect(), new.iter().map(named).collect());
        // (an UPDATE that sets no key: its new rows, a batch for each of its old ones, have those rows' keys, so none is made a text twice)
        let kept = |(i, b): &(usize, &RecordBatch)| old.get(*i).is_some_and(|o| meta.key.iter().all(|k| o.column_by_name(k).is_some_and(|c| b.column_by_name(k) == Some(c))));
        for b in old.iter().chain(new.iter().enumerate().filter(|n| !kept(n)).map(|(_, b)| b)) {
            keys.extend(keys_of(b, &meta.key)?);
        }
    }
    keys.sort();
    keys.dedup();
    Ok(keys)
}

/// `write_keys`, to be locked (`locks::passes`): of a write that changes more rows than are, `LOCK_MAX` and one more, which says so, with no
/// text made of the rest.
fn lock_keys(meta: &TableMeta, old: &[RecordBatch], new: &[RecordBatch]) -> Result<Keys> {
    if old.iter().map(RecordBatch::num_rows).sum::<usize>() > LOCK_MAX {
        let mut left = LOCK_MAX + 1;
        let first: Vec<RecordBatch> = old.iter().map(|b| {
            let n = b.num_rows().min(left);
            left -= n;
            b.slice(0, n)
        }).collect();
        let keys = write_keys(meta, &first, &[])?;
        if keys.len() > LOCK_MAX {
            return Ok(keys);
        } // (some are rows of the transaction's own, which take no lock)
    }
    write_keys(meta, old, new)
}

/// May `stmt` give the key of a table (`meta`, by SQL's names) or a UNIQUE of its a value? If not, its rows' locks are all that
/// orders it, and it goes the way of a table with a key alone (ADR-187). A row that runs out (its table's TTL) frees its values without
/// a write, and an UPDATE that read it before brings them back: the leader's too.
pub(crate) fn gives_unique(meta: &TableMeta, stmt: &Stmt) -> bool { meta.enforced() && (meta.ttl.is_some() || gives(meta, stmt, &meta.key, &meta.key) || given(meta, stmt).next().is_some()) }

/// The UNIQUEs of a table that `stmt` may give a value to: their columns.
fn given<'a>(meta: &'a TableMeta, stmt: &'a Stmt) -> impl Iterator<Item = &'a Vec<String>> {
    meta.constraints.iter().filter(move |c| c.is_checked_unique() && gives(meta, stmt, &c.columns, crate::over::reads(c))).map(|c| &c.columns)
}

/// What a change its leader works out holds as it is written (`locks::writing`): its rows, and the values it gives.
pub(crate) fn held_keys(meta: &TableMeta, rules: &crate::rules::Table, stmt: &Stmt, old: &[RecordBatch], new: &[RecordBatch]) -> Result<Keys> {
    let mut keys = write_keys(meta, old, new)?;
    if let Stmt::Merge(m) = stmt {
        keys.extend(value_keys(meta, rules, m.conflict_sets(meta).iter(), old, new));
    }
    keys.extend(value_keys(meta, rules, given(meta, stmt), old, new));
    Ok(keys)
}

/// The values that a statement's `new` rows give each of `sets`, columns that no two rows may share, as keys to lock (`on_key`): a
/// UNIQUE's (`hold_values`), an ON CONFLICT's target (ADR-067 §3, N7). Each as the table holds it (`typed::as_held`: a VARCHAR(3)'s
/// 'abc ' is 'abc'), which a change's rows aren't yet. Not one its `old` rows had, whose locks are the rows'; nor a NULL, which meets no
/// other; nor a STRUCT, which has no text.
fn value_keys<'a>(meta: &TableMeta, rules: &crate::rules::Table, sets: impl Iterator<Item = &'a Vec<String>>, old: &[RecordBatch], new: &[RecordBatch]) -> Keys {
    let mut keys: Keys = vec![];
    for columns in sets {
        // (a computed column is worked out of the row as the table holds it)
        let computed = columns.iter().any(|c| crate::over::is_computed(c));
        let of = |b: &RecordBatch| {
            let b = meta.to_logical(b).unwrap_or_else(|_| b.clone());
            let b = if computed { crate::rules::typed::as_held(rules, b, true)? } else { b };
            values_in(&crate::rules::typed::as_held(rules, picked(&b, columns, meta)?, true)?, columns)
        };
        let of = |rows: &[RecordBatch]| rows.iter().filter(|b| b.num_rows() > 0).map(of).collect::<Result<Vec<_>>>().map(|k| k.into_iter().flatten().flatten().collect::<Keys>());
        let (Ok(had), Ok(give)) = (of(old), of(new)) else { continue };
        let had: HashSet<_> = had.into_iter().collect();
        keys.extend(give.iter().filter(|v| !had.contains(*v)).map(|v| on_key(meta, columns, v)));
    }
    keys.sort();
    keys.dedup();
    keys
}

/// Each row of `b`'s values of `columns`, as a key's texts (`keys_of`); None where one of them is NULL, which meets no other row's.
fn values_in(b: &RecordBatch, columns: &[String]) -> Result<Vec<Option<Vec<String>>>> {
    Ok(keys_of(b, columns)?.into_iter().enumerate().map(|(i, values)| has_each(b, columns, i).then_some(values)).collect())
}

/// Has row `i` of `b` a value in each of `columns`? (`key_texts` and `keys_of` tell a NULL as an empty text, or as what lies under it.)
pub(crate) fn has_each(b: &RecordBatch, columns: &[String], i: usize) -> bool { columns.iter().all(|c| b.column_by_name(c).is_some_and(|c| c.is_valid(i))) }

/// The key of a value of `columns` (`value_keys`): what says that it is one, then each column, by its name, with its value.
fn on_key(meta: &TableMeta, columns: &[String], values: &[String]) -> Vec<String> {
    let mut pairs: Vec<_> = columns.iter().zip(values).collect();
    pairs.sort();
    std::iter::once(on(meta).to_string()).chain(pairs.into_iter().flat_map(|(c, v)| [c.clone(), v.clone()])).collect()
}

/// The first part of an ON key: a table's without a key `ON`, as its rows' keys have one part; a keyed one's what no key's text starts with.
fn on(meta: &TableMeta) -> &'static str { if meta.key.is_empty() { "ON" } else { "\0ON" } }

/// Is a key of table `meta` an ON key (`on_key`)?
fn is_on(meta: &TableMeta, key: &[String]) -> bool { key.len() >= 3 && key.len() % 2 == 1 && key[0] == on(meta) }

/// The rows a transaction changed that a commit after the point it read them at changed too: 40001 (ADR-067 §6). A keyed
/// table's row is its key; an append table's is its `_row_id`, changed by a change (the `{t}$deleted` rows) or taken out of
/// files by another engine's commit. Read in the log, which may no longer reach back to that point (`log_since`).
pub(crate) async fn conflicts(lake: &Lake, table: &str, meta: &TableMeta, reads: &Reads, mine: &HashSet<Vec<String>>) -> Result<()> {
    let Some(from) = reads.from(mine) else { return Ok(()) };
    if lake.visible() <= from {
        return Ok(());
    }
    let mut changed: Vec<(Vec<String>, u64)> = vec![]; // (the row, the commit that changed it)
    if meta.key.is_empty() {
        for b in crate::query::tail_of(lake, &crate::sys::deleted(table), from, None, true, true, true).await? {
            changed.extend(ids_of(&b, false)?);
        }
        for b in crate::change::taken_out(lake, table, from, None).await? {
            changed.extend(ids_of(&b, true)?);
        }
    }
    let targets = targets(meta, mine);
    let rows = if meta.key.is_empty() && targets.is_empty() { vec![] } else { crate::query::tail(lake, table, from, None, true).await? };
    for b in &rows {
        if !meta.key.is_empty() {
            changed.extend(keys_of(b, &meta.key)?.into_iter().zip(commits(b, false)?));
        }
        // (an INSERT … ON CONFLICT's conflict targets: the log rows that hold one, each as the commit that wrote it)
        for columns in &targets {
            changed.extend(values_in(&picked(b, columns, meta)?, columns)?.iter().zip(commits(b, false)?).filter_map(|(values, n)| Some((on_key(meta, columns, values.as_ref()?), n))));
        }
    }
    for (row, n) in changed {
        if mine.contains(&row) && n > reads.point(&row) {
            return Err(conflict(table));
        }
    }
    Ok(())
}

/// Did a commit after `at` write a row of keyed `table` (`meta`, in SQL's names) whose key one of `rows` has (a change's, as they
/// are appended)? Asked under the lake's lock, which `tier::expire` takes: the log still holds them. Without it, `log_since` is asked after.
pub(crate) async fn written_since(lake: &Lake, table: &str, meta: &TableMeta, at: u64, rows: impl Iterator<Item = &RecordBatch>) -> Result<bool> {
    // (each column marked as its type, so a jsonb key is met by value: `1.0` is `1.00`)
    let came = crate::query::tail(lake, table, at, None, true).await?.into_iter().filter(|b| b.num_rows() > 0).map(|b| meta.typed_rows(b)).collect::<Result<Vec<_>>>()?;
    if came.is_empty() {
        return Ok(false);
    }
    let mut held = None;
    for b in rows {
        let b = meta.typed_rows(meta.to_logical(b).unwrap_or_else(|_| b.clone()))?;
        let held = match &held {
            Some(held) => held,
            None => held.insert(crate::rules::keys::Held::of(&came, &meta.key, &b)?),
        };
        if held.absent(&b)?.false_count() > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The conflict targets' columns `mine`'s ON keys (`on_key`) name.
fn targets(meta: &TableMeta, mine: &HashSet<Vec<String>>) -> HashSet<Vec<String>> { mine.iter().filter(|k| is_on(meta, k)).map(|k| k.iter().skip(1).step_by(2).cloned().collect()).collect() }

/// Does the log still hold every change of `table` after commit `from`? It is kept a minute past its rows' move into files
/// (`tier::expire`), and a transaction may stay open for longer. Asked once the log was read, so what it held then was all.
pub(crate) async fn log_since(lake: &Lake, table: &str, from: u64) -> Result<bool> {
    // (nothing since; or a commit from before it is still there: the oldest go first, by their leaders' clocks)
    if lake.visible() <= from || !lake.cat.scan_page(&seg_key(0), &seg_key(from + 1), 1, |_| true).await?.0.is_empty() {
        return Ok(true);
    }
    // (rows leave the log for the table's files, or its changed rows' files: `rows_at` says up to which commit. Never `at`, the
    // catalog's own number: a branch's or a restored lake's starts again while its log's goes on)
    for t in [table.to_string(), crate::sys::deleted(table)] {
        if lake.cat.meta(&table_key(&t)).await?.is_some_and(|m| m.rows_at > from) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `conflicts`, past the log's end (invariant 554): where the log no longer reaches back to a row's read point (`log_since`), the
/// table's rows say what it forgot. A row the transaction changed (`old`) that is gone now, or one it writes (`mine`) whose
/// `_version` is after its read point, changed since: 40001.
/// (Boxed where it is made: one copy of its body in the program, not one in each codegen unit that awaits it, step 16.)
fn forgotten<'a>(lake: &'a Lake, table: &'a str, meta: &'a TableMeta, reads: &'a Reads, mine: &'a HashSet<Vec<String>>, old: &'a [RecordBatch], new: &'a [RecordBatch]) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(forgotten_body(lake, table, meta, reads, mine, old, new))
}

/// `forgotten`'s body, as its box polls it.
async fn forgotten_body(lake: &Lake, table: &str, meta: &TableMeta, reads: &Reads, mine: &HashSet<Vec<String>>, old: &[RecordBatch], new: &[RecordBatch]) -> Result<()> {
    let from = reads.from(mine).unwrap_or(0);
    if from == 0 || log_since(lake, table, from).await? {
        return Ok(());
    }
    let at = lake.visible();
    let was: HashSet<Vec<String>> = write_keys(meta, old, &[])?.into_iter().collect();
    let (key, found) = match meta.key.is_empty() {
        true => (vec![crate::text::ROW_ID.to_string()], by_ids(lake, table, &was, at).await?),
        false => (meta.key.clone(), replaced_by(lake, table, meta, &their_keys(meta, old.iter().chain(new))?, at).await?),
    };
    let mut now: HashMap<Vec<String>, u64> = HashMap::new();
    for b in &found {
        now.extend(keys_of(b, &key)?.into_iter().zip(commits(b, true)?));
    }
    // (an ON CONFLICT's targets: the rows written since that hold one)
    for columns in targets(meta, mine) {
        let cols = crate::over::in_table(&columns).iter().zip(&columns).map(|(said, c)| format!("{said} AS {}", crate::text::quoted(c))).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT {cols}, {v} FROM {} WHERE {v} > {from}", crate::write::sql_name(table), v = crate::text::VERSION);
        for b in crate::engine::sql(&crate::constraints::every_row(lake, &sql, at).await?, &sql).await?.collect().await? {
            now.extend(values_in(&b, &columns)?.iter().zip(commits(&b, true)?).filter_map(|(values, n)| Some((on_key(meta, &columns, values.as_ref()?), n))));
        }
    }
    let changed = |k: &Vec<String>| now.get(k).map_or(was.contains(k), |v| *v > reads.point(k));
    match mine.iter().any(changed) {
        true => Err(conflict(table)),
        false => Ok(()),
    }
}

/// The rows of append table `table` with these row ids (`write_keys`) as of commit `at`: each one's id and `_version`.
async fn by_ids(lake: &Lake, table: &str, ids: &HashSet<Vec<String>>, at: u64) -> Result<Vec<RecordBatch>> {
    let ids: Int64Array = ids.iter().filter_map(|k| k.first()?.parse::<i64>().ok()).collect::<Vec<_>>().into();
    if ids.is_empty() {
        return Ok(vec![]);
    }
    let sql = format!("SELECT {}, {} FROM {}", crate::text::ROW_ID, crate::text::VERSION, crate::write::sql_name(table));
    let read = crate::engine::sql(&crate::constraints::every_row(lake, &sql, at).await?, &sql).await?;
    Ok(read.filter(KeysIn::among(datafusion::prelude::ident(crate::text::ROW_ID), Arc::new(ids))?)?.collect().await?)
}

/// The key's columns alone, in `meta.key` order, of every row of `rows`.
fn their_keys<'a>(meta: &TableMeta, rows: impl Iterator<Item = &'a RecordBatch>) -> Result<RecordBatch> {
    let all = meta.schema()?;
    let key = Arc::new(Schema::new(meta.key.iter().map(|k| Ok(all.field_with_name(k)?.clone())).collect::<Result<Vec<_>>>()?));
    let rows = rows.map(|b| crate::query::conform(&meta.to_logical(b).unwrap_or_else(|_| b.clone()), &key)).collect::<Result<Vec<_>>>()?;
    Ok(datafusion::arrow::compute::concat_batches(&key, &rows)?)
}

/// Each row's commit: a log row's is its segment (`_ord` above the position, `log::ORD_BITS`), which a file commit's rows
/// carry too, as the commit that recorded them. With `version`, the commit a change taken out of files was made by
/// (`_version`, as `at_commit` gives it).
fn commits(b: &RecordBatch, version: bool) -> Result<Vec<u64>> {
    Ok(if version {
        b.column_by_name(crate::text::VERSION).context("versions")?.as_primitive::<Int64Type>().iter().map(|v| v.unwrap_or(0) as u64).collect()
    } else {
        b.column_by_name("_ord").context("log positions")?.as_primitive::<UInt64Type>().iter().map(|o| o.unwrap_or(0) >> crate::log::ORD_BITS).collect()
    })
}

/// Each row of an append table's changes, as its `_row_id` and the commit that changed it.
fn ids_of(b: &RecordBatch, version: bool) -> Result<Vec<(Vec<String>, u64)>> {
    let ids = b.column_by_name(crate::text::ROW_ID).context("row ids")?.as_primitive::<Int64Type>();
    Ok(ids.iter().zip(commits(b, version)?).filter_map(|(id, n)| id.map(|id| (vec![id.to_string()], n))).collect())
}

// ---------------------------------------------------------------- one key, without planning

/// One key's row now (ADR-036 §6): the transaction's own version, the lake's as of the read point, none, or changed since it (or
/// none now, in a table that changed since: a row deleted meanwhile, or one that never was).
enum Current {
    Row(RecordBatch),
    Gone,
    Changed,
}

/// The schema of a row as `current` reads it: the table's columns (SQL's names), then `_row_id`, `_created_at` and `_version`.
pub(crate) fn row_schema(meta: &TableMeta) -> Result<datafusion::arrow::datatypes::SchemaRef> {
    use datafusion::arrow::datatypes::{Field, TimeUnit};
    let mut fields: Vec<Arc<Field>> = meta.typed_schema()?.fields().to_vec(); // (an INET column marked: a SET's text is read as one; a jsonb compares as one)
    fields.push(Arc::new(Field::new(crate::text::ROW_ID, DataType::Int64, true)));
    fields.push(Arc::new(Field::new(crate::text::CREATED, DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true)));
    fields.push(Arc::new(Field::new(crate::text::VERSION, DataType::Int64, true)));
    Ok(Arc::new(Schema::new(fields)))
}

/// A row has the table's columns (SQL's names), then `_row_id`, `_created_at` and `_version` (null: the transaction's own). `key` is
/// the key's text as `key_text` gives it.
async fn current(lake: &Lake, table: &str, meta: &TableMeta, key: &[String], snapshot: Option<u64>) -> Result<Current> {
    let target = row_schema(meta)?;
    if let Some(own) = snapshot.map(|_| own_row(table, key, &target)).transpose()?.flatten() {
        return Ok(own);
    }
    // (a table its CREATE TABLE made under a hidden name: its rows in the log are there, T9)
    let stored = stored_as(lake, table);
    let Some((r, version, created)) = crate::serve::lookup_versioned(lake, stored.as_deref().unwrap_or(table), meta, key).await? else {
        let changed = match snapshot {
            Some(s) => committed_since(lake, stored.as_deref().unwrap_or(table), s).await?,
            None => false,
        };
        return Ok(if changed { Current::Changed } else { Current::Gone });
    };
    if snapshot.is_some_and(|s| version > s) {
        return Ok(Current::Changed);
    }
    let r = set(&r, crate::text::VERSION, Arc::new(Int64Array::from(vec![version as i64])))?;
    let at: ArrayRef = Arc::new(datafusion::arrow::array::TimestampMicrosecondArray::from(vec![created]).with_timezone("UTC"));
    let r = set(&r, crate::text::CREATED, at)?;
    Ok(Current::Row(crate::query::conform(&r, &target)?))
}

/// `key`'s row as this session's transaction wrote it: its own version, or gone where it deleted it. None: it wrote none.
fn own_row(table: &str, key: &[String], target: &datafusion::arrow::datatypes::SchemaRef) -> Result<Option<Current>> {
    let own = with_txn(|t| match (t.by_key.get_mut(table), t.tables.get(table)) {
        (Some(by), Some(c)) => by.own(&key.join(KEY_SEP), &c.new),
        _ => Ok(None),
    });
    own.transpose()?.flatten().map(|row| row.map_or(Ok(Current::Gone), |r| Ok(Current::Row(crate::query::conform(&r, target)?)))).transpose()
}

/// `current` of each of `keys`: the lake's rows, of the keys the transaction didn't write, found at once
/// (`serve::found_many`).
async fn currents(lake: &Lake, table: &str, meta: &TableMeta, keys: &[Vec<String>], snapshot: Option<u64>) -> Result<Vec<Current>> {
    if let [key] = keys {
        return Ok(vec![current(lake, table, meta, key, snapshot).await?]);
    }
    let target = row_schema(meta)?;
    let own = keys.iter().map(|k| if snapshot.is_some() { own_row(table, k, &target) } else { Ok(None) }).collect::<Result<Vec<_>>>()?;
    let left = keys.iter().zip(&own).filter(|(_, own)| own.is_none()).map(|(k, _)| crate::serve::typed(meta, k)).collect::<Result<Vec<_>>>()?;
    let stored = stored_as(lake, table);
    let name = stored.as_deref().unwrap_or(table);
    let (rows, places) = match left.is_empty() {
        true => (RecordBatch::new_empty(target.clone()), vec![]),
        false => crate::serve::found_many(lake, name, meta, &crate::serve::columns(left.iter())?, &target).await?,
    };
    let versions = rows.column_by_name(crate::text::VERSION).context("a row's version")?.as_primitive::<datafusion::arrow::datatypes::Int64Type>().clone();
    // (a key with no row: one that a commit since took away, for all this node can tell)
    let changed = match snapshot {
        Some(s) if places.contains(&None) => committed_since(lake, name, s).await?,
        _ => false,
    };
    let mut places = places.into_iter();
    Ok(own.into_iter().map(|own| own.unwrap_or_else(|| match places.next().flatten() {
        Some(r) if snapshot.is_some_and(|s| versions.value(r) as u64 > s) => Current::Changed,
        Some(r) => Current::Row(rows.slice(r, 1)),
        None if changed => Current::Changed,
        None => Current::Gone,
    })).collect())
}

/// Did `table` take a commit after `since`, as this node has it: rows in the log, or moved or purged from its files since?
async fn committed_since(lake: &Lake, table: &str, since: u64) -> Result<bool> {
    if lake.visible() <= since {
        return Ok(false);
    }
    let logged = lake.segments_after(since).await?.iter().any(|(_, s)| s.parts.contains_key(table));
    Ok(logged || lake.cat.meta(&table_key(table)).await?.is_some_and(|m| m.rows_at > since || m.purged() > since))
}

/// A table a point change works one key's row out for (`point_change`, `change::Merge::point_upsert`): keyed, with no merge, no
/// order, no renamed or dropped column (`mapped`), and a name without quotes.
pub(crate) fn point_table(name: &str, stored: &TableMeta) -> bool {
    !stored.key.is_empty() && stored.merge.is_empty() && stored.order.is_none() && !stored.mapped() && !name.contains('"')
}

/// An UPDATE or a DELETE of a keyed table's few rows that is worked out without planning (`change_keys`).
#[derive(Clone)]
pub(crate) struct PointChange<'a> {
    pub rows: Rows,
    /// What else their rows are to meet: one that doesn't is left as it is.
    pub checks: Vec<crate::serve::Check>,
    /// Its SET. None: a DELETE.
    pub set: Option<&'a [(String, String)]>,
    /// The rows it brings, one for each of its keys: an UPDATE's FROM, a DELETE's USING.
    pub from: Option<Arc<Given>>,
}

/// The rows a change brings with it, each to stand beside the table's row of its key (`matched`).
pub(crate) struct Given {
    /// What the table goes by, and these rows.
    names: (String, String),
    rows: RecordBatch,
    /// The place of each by its key.
    at: HashMap<Vec<String>, u32>,
    /// What the two must meet but the key.
    only: Option<String>,
}

/// The rows a point change names: those of its keys, as text (`key_text`), each once; or those that meet its checks (`DELETE FROM
/// items WHERE bill = 7`, an UPDATE by the first part of a key), whose keys `change_keys` looks for (`keys_met`).
#[derive(Clone)]
pub(crate) enum Rows { Of(Keys), Meeting(Arc<crate::serve::Rest>) }

/// May a change of `name`'s rows by their keys be worked out from those rows: does its SET (None: a DELETE) set columns of the table alone, and
/// none of its key, and may its writer read and write every row?
pub(crate) fn point_sets(name: &str, stored: &TableMeta, set: Option<&[(String, String)]>, scope: &crate::rights::Scope) -> bool {
    // (`point_table` takes no renamed or dropped column: `stored` is as SQL sees it, `logical()`)
    let sql = |c: &str| c != "_deleted" && !crate::text::NAMES.contains(&c) && !stored.key.iter().any(|k| k == c) && stored.columns().any(|(n, _)| n == c);
    point_table(name, stored) && set.unwrap_or_default().iter().all(|(c, _)| sql(c)) && scope.reads_all(name) && !scope.filtered(name)
}

/// `stmt`, an UPDATE or a DELETE of a keyed table, as one of its keys' rows (its `WHERE` is `<key> = <value> [AND …]`, as a point's
/// is: `serve::sought_where`) or of a few found by another column. None: it isn't, sets a key or a column SQL must work out, or names a key the text can't say
/// (a JSON key: the general path); or its writer may not read the whole table, or a grant filters the rows it may write: planned, so
/// what holds its reads holds this one. The WHERE alone is read: the statement around it was, once.
pub(crate) fn point_change<'a>(lake: &Lake, name: &str, stored: &Arc<TableMeta>, stmt: &'a Stmt, scope: &crate::rights::Scope) -> Option<PointChange<'a>> {
    let (set, cond) = match stmt {
        Stmt::Update(_, set, Some(cond)) => (Some(set.as_slice()), cond),
        Stmt::Delete(_, Some(cond)) => (None, cond),
        _ => return None,
    };
    if !point_sets(name, stored, set, scope) {
        return None;
    }
    let (rows, checks) = match crate::serve::sought_where(lake, stored, name, cond)? {
        crate::serve::Named::Keys(s) => (Rows::Of(s.keys.iter().map(|k| key_text(stored, &k.text)).collect::<Result<_>>().ok()?), s.checks),
        crate::serve::Named::Meeting(checks, rest) => (Rows::Meeting(rest), checks),
    };
    Some(PointChange { rows, checks, set, from: None })
}

/// A key's values named as the locks and the commit's check name them: each value cast to its column's type, then to text
/// as `keys_of` casts a table's rows, so a literal and a row name one key alike (a timestamp's `T`, a decimal's scale). An
/// error for a value its column's type can't hold (`2147483648` for an INT key): SQL answers that, not a key's lock or row.
fn key_text(meta: &TableMeta, key: &[String]) -> Result<Vec<String>> {
    let strict = datafusion::arrow::compute::CastOptions { safe: false, ..Default::default() }; // (not NULL, as a plain cast makes it)
    meta.key
        .iter()
        .zip(key)
        .map(|(c, v)| {
            let (_, ty) = meta.columns().find(|(n, _)| n == c).with_context(|| format!("no key column {c}"))?;
            let to = crate::answer::dtype(ty)?;
            ensure!(crate::serve::exact(ty, v), "SQL compares {v:?} with a {ty}"); // (a cast alone found another row, or none)
            if let Some(v) = crate::serve::fast_typed(ty, v) {
                return Ok(v.to_string()); // (a whole number or a text: no cast)
            }
            let v = crate::serve::in_session(ty, v); // (a TIMESTAMPTZ key's text in the session's zone)
            let typed = datafusion::arrow::compute::cast_with_options(&datafusion::arrow::array::StringArray::from(vec![v.as_ref()]), &to, &strict)?;
            let text = datafusion::arrow::compute::cast(&typed, &DataType::Utf8)?;
            Ok(text.as_string::<i32>().value(0).to_string())
        })
        .collect()
}

/// The rows of `c`'s keys as the read point gives them, those that meet its checks, and their new versions by its SET (a DELETE has
/// none), as `changed_to` gives them. In a transaction (`snapshot`) a row is its own version or the snapshot's; one changed since is 40001 (`or_sql`).
/// None: SQL works the UPDATE out, or finds its rows (`keys_met`).
pub(crate) async fn change_keys(lake: &Lake, name: &str, meta: &TableMeta, c: &PointChange<'_>, snapshot: Option<u64>) -> Result<Option<(Vec<RecordBatch>, Vec<RecordBatch>)>> {
    let keys = match &c.rows {
        Rows::Of(keys) => std::borrow::Cow::Borrowed(keys),
        Rows::Meeting(rest) => match keys_met(lake, name, meta, &c.checks, rest, snapshot).await? {
            Some(keys) => std::borrow::Cow::Owned(keys),
            None => return Ok(None),
        },
    };
    let (rows, there) = rows_there(lake, name, meta, &keys, snapshot).await?;
    let Some(from) = &c.from else { return changed_to(lake, name, meta, crate::serve::meeting(rows, &c.checks)?, c.set, None) };
    let given = rows_at(&from.rows, &there.iter().filter_map(|&i| from.at.get(&keys[i as usize]).copied()).collect::<Vec<_>>())?;
    let Some((rows, beside)) = matched((&from.names.0, &from.names.1), rows, &given, from.only.as_deref())? else { return Ok(None) };
    changed_to(lake, name, meta, rows, c.set, Some(beside))
}

/// An `UPDATE … FROM` or a `DELETE … USING` of rows it brings itself (`change::Merge::brings`), as a change of the rows of their keys. The
/// rows are worked out once, before any lock. None: SQL matches them: more than are looked up at once, a key given twice, or one of
/// a type that isn't the key's own.
async fn given_change<'a>(l: &Locks<'_>, b: crate::change::Brings<'a>, snapshot: u64) -> Result<Option<PointChange<'a>>> {
    let Some(rows) = crate::change::brought(&l.app.lake, &b, snapshot, l.scope).await? else { return Ok(None) };
    // (a key that SQL compares by a rule of its own, as a jsonb or a CHAR, is SQL's to match)
    if !crate::serve::batched(l.meta, rows.num_rows()) || !l.meta.key.iter().all(|k| crate::serve::compared(l.meta, k)) {
        return Ok(None);
    }
    let types = row_schema(l.meta)?;
    let mut columns = vec![];
    for (k, c) in &b.keys {
        let (Some(v), to) = (rows.column_by_name(c), types.field_with_name(k)?.data_type()) else { return Ok(None) };
        let alike = v.data_type().is_integer() && to.is_integer() || v.data_type().is_string() && to.is_string();
        if !alike {
            return Ok(None);
        }
        columns.push((k.as_str(), datafusion::arrow::compute::cast(v, to)?, true)); // (a number that the key's type can't hold is no row's key: NULL)
    }
    let keyed = RecordBatch::try_from_iter_with_nullable(columns)?;
    let said: Vec<u32> = (0..rows.num_rows()).filter(|&i| keyed.columns().iter().all(|c| c.is_valid(i))).map(|i| i as u32).collect(); // (a NULL is no row's)
    let keys = keys_of(&rows_at(&keyed, &said)?, &l.meta.key)?;
    let at: HashMap<Vec<String>, u32> = keys.iter().cloned().zip(said).collect();
    if at.len() < keys.len() {
        return Ok(None);
    }
    let from = Given { names: (b.alias.to_string(), b.named.to_string()), rows, at, only: b.only };
    Ok(Some(PointChange { rows: Rows::Of(keys), checks: vec![], set: b.set, from: Some(Arc::new(from)) }))
}

/// The rows that `keys` name as the read point gives them (`currents`), and each one's place among `keys`, in their order.
async fn rows_there(lake: &Lake, name: &str, meta: &TableMeta, keys: &Keys, snapshot: Option<u64>) -> Result<(RecordBatch, Vec<u32>)> {
    let (mut found, mut places) = (vec![], vec![]);
    for (i, row) in currents(lake, name, meta, keys, snapshot).await?.into_iter().enumerate() {
        match row {
            Current::Row(r) => {
                found.push(r);
                places.push(i as u32);
            }
            Current::Gone => {}
            Current::Changed => return Err(conflict(name)),
        }
    }
    let rows = match found.len() {
        1 => found.remove(0),
        _ => datafusion::arrow::compute::concat_batches(&row_schema(meta)?, &found)?,
    };
    Ok((rows, places))
}

/// `row`, rows of `name`, and their new versions by `set` (None: a DELETE's, which have none), none where there is no row (the SET is
/// read all the same, so that one that names no column is refused as any is). `beside`: what its SET reads where another row stands
/// beside each (`matched`). None: SQL works the UPDATE out (a value only SQL can evaluate, or an unqualified column both rows have).
fn changed_to(lake: &Lake, name: &str, meta: &TableMeta, row: RecordBatch, set_to: Option<&[(String, String)]>, beside: Option<Joined>) -> Result<Option<(Vec<RecordBatch>, Vec<RecordBatch>)>> {
    let held = row.num_rows() > 0;
    let Some(set_to) = set_to else { return Ok(Some((if held { vec![row] } else { vec![] }, vec![]))) };
    // (what a SET reads: the row, its columns bare or after the table's name; and the one beside it)
    let alone = beside.is_none();
    // (one `now()` for every column it sets, and what `matched` asked; no schema yet: made below, for a value that needs planning)
    let (rows, mut schema, started) = beside.map_or_else(|| (row.clone(), None, crate::clock::wall()), |b| (b.rows, Some(b.schema), b.started));
    let zone = crate::set::clock(); // (None in UTC, whose values are worked out here as SQL would)
    let mut new = row.clone();
    for (c, e) in set_to {
        // (a value that won't evaluate here goes the planned way, which works it out or says what is wrong)
        let expr = crate::rules::rows::value(meta, c, e);
        // (a literal alone, and a sum of the row's numbers, which read no clock: planned never, or once for their form)
        let short = match crate::forms::literal(&expr, rows.num_rows()) {
            None if alone => crate::forms::sum(lake, name, &rows, &expr)?,
            literal => literal,
        };
        let v = match short {
            Some(v) => v,
            None => {
                if schema.is_none() {
                    let (of, table) = crate::text::split(name);
                    schema = Some(datafusion::common::DFSchema::try_from_qualified_schema(datafusion::common::TableReference::partial(of, table), rows.schema().as_ref())?);
                }
                let Some(v) = worked(&rows, schema.as_ref().expect("made"), &expr, zone.is_some(), started) else { return Ok(None) };
                v
            }
        };
        let f = new.schema().field_with_name(c)?.clone(); // (marked as an INET column's: its text is read as one, `fit::strict_to`)
        let v = match &zone {
            Some(zone) => crate::rules::fit::strict_from(&v, &crate::zones::given_field(v.data_type(), zone), &f)?,
            None => crate::rules::fit::strict_to(&v, &f)?,
        };
        new = set(&new, c, v)?;
    }
    if !held {
        return Ok(Some((vec![], vec![])));
    }
    let keep: Vec<usize> = (0..new.num_columns()).filter(|&i| new.schema().field(i).name() != crate::text::VERSION).collect();
    Ok(Some((vec![row], vec![new.project(&keep)?])))
}

/// `expr` worked out over `rows`, whose columns `schema` names, as of `started`. None: SQL's to work out, as one in another time zone
/// (`zoned`) that may read the session's clock is (`defaults::base` is in UTC).
fn worked(rows: &RecordBatch, schema: &datafusion::common::DFSchema, expr: &str, zoned: bool, started: chrono::DateTime<chrono::Utc>) -> Option<ArrayRef> {
    let base = crate::defaults::base();
    if zoned && !base.parse_sql_expr(expr, schema).is_ok_and(|e| crate::zones::reads_no_clock(&e, schema)) {
        return None;
    }
    crate::rules::fit::evaluate_in(base, rows, schema, expr, started).ok().flatten()
}

/// Rows side by side, the names of their columns (`joined`), and the time of the statement they are put so for.
struct Joined {
    rows: RecordBatch,
    schema: datafusion::common::DFSchema,
    started: chrono::DateTime<chrono::Utc>,
}

/// Rows of the table beside `given`, one for each, for `changed_to`: `names` is what the table and they go by. `only`: what the two must
/// meet, an ON's or a WHERE's: a row it isn't true for is left out, and no SET is worked out for it. None: SQL's to work out.
fn matched(names: (&str, &str), rows: RecordBatch, given: &RecordBatch, only: Option<&str>) -> Result<Option<(RecordBatch, Joined)>> {
    let mut both = joined(names, &rows, given)?;
    let Some(only) = only else { return Ok(Some((rows, both))) };
    let holds = worked(&both.rows, &both.schema, only, crate::set::clock().is_some(), both.started);
    let Some(holds) = holds.as_ref().and_then(|v| v.as_boolean_opt()) else { return Ok(None) };
    both.rows = filter_record_batch(&both.rows, holds)?;
    Ok(Some((filter_record_batch(&rows, holds)?, both))) // (a NULL isn't true)
}

/// The keys of the rows that meet `checks`, each once, for `change_keys` to look at: the table's as of the read point
/// (`by_column::keys`), and the transaction's own, whose other versions may not meet them (`currents` reads each as it is by then).
/// None: a plan finds them.
async fn keys_met(lake: &Lake, name: &str, meta: &TableMeta, checks: &[crate::serve::Check], rest: &crate::serve::Rest, snapshot: Option<u64>) -> Result<Option<Keys>> {
    let own = match snapshot {
        Some(_) => match own_met(lake, name, meta, checks)? { Some(own) => own, None => return Ok(None) },
        None => vec![],
    };
    let Some(rows) = crate::serve::by_column::keys(lake, name, meta, checks, &[], rest, snapshot.unwrap_or_else(|| lake.visible())).await? else { return Ok(None) };
    let mut keys = [own, keys_of(&rows, &meta.key)?].concat();
    keys.sort();
    keys.dedup();
    Ok(Some(keys))
}

/// The keys, each once, of the rows this session's transaction wrote to `name` that meet `checks`, one of a row it wrote again since perhaps
/// among them. None: a plan's to look for, in a table it made or altered, or one it kept many batches of rows of.
fn own_met(lake: &Lake, name: &str, meta: &TableMeta, checks: &[crate::serve::Check]) -> Result<Option<Keys>> {
    const MOST: usize = 64;
    let own = with_txn(|t| t.tables.get(name).map(|c| c.new.clone())).flatten().unwrap_or_default();
    if own.len() > MOST || own.iter().map(RecordBatch::num_rows).sum::<usize>() > LOCK_MAX || own_in(lake, name).is_some() {
        return Ok(None);
    }
    let target = row_schema(meta)?;
    let mut keys = own.iter().map(|b| keys_of(&crate::serve::meeting(crate::query::conform(b, &target)?, checks)?, &meta.key)).collect::<Result<Vec<_>>>()?.concat();
    keys.sort();
    keys.dedup();
    Ok(Some(keys))
}

/// The answer of `p`, a point by another column (`by_column::rows`), in this session's transaction that changed its table, and the commit it
/// is as of: the lake's rows that meet `checks` as of its snapshot, but those whose key it changed, and its own that meet them. None: a plan answers it
/// (REPEATABLE READ's too, whose snapshot the lake's files may be past).
pub(crate) async fn met_here(lake: &Lake, p: &crate::serve::Point, checks: &[crate::serve::Check], cut: (usize, Option<usize>)) -> Result<Option<(u64, RecordBatch)>> {
    let (name, meta) = (p.table.as_str(), p.meta.as_ref());
    // (its rows by key are kept with them: `ByKey`)
    let Some(at) = with_txn(|t| (t.level == Level::Committed && t.by_key.contains_key(name)).then_some(t.snapshot)).flatten() else { return Ok(None) };
    if !point_table(name, meta) {
        return Ok(None);
    }
    let Some(keys) = own_met(lake, name, meta, checks)? else { return Ok(None) };
    let target = row_schema(meta)?;
    let mut own = vec![];
    for key in &keys {
        if let Some(Current::Row(row)) = own_row(name, key, &target)? {
            own.push(row);
        }
    }
    let own = crate::serve::meeting(datafusion::arrow::compute::concat_batches(&target, &own)?, checks)?;
    let over = |found: RecordBatch| -> Result<RecordBatch> {
        let texts = key_texts(&found, &meta.key)?;
        let kept = with_txn(|t| t.by_key.get(name).map(|by| by.kept(&texts))).flatten().context("a transaction's rows by key")?;
        let its: BooleanArray = kept.iter().map(|own| Some(own.is_none())).collect();
        let found = datafusion::arrow::compute::filter_record_batch(&found, &its)?;
        Ok(datafusion::arrow::compute::concat_batches(&found.schema(), [&found, &crate::query::conform(&own, &found.schema())?])?)
    };
    Ok(crate::serve::by_column::rows(lake, p, checks, cut, at, Some(&over)).await?.map(|rows| (at, rows)))
}

/// The old rows and those beside them (an upsert's proposed ones, a FROM's) as one batch, and the schema that names each one's columns by
/// what its rows go by, which is how `evaluate_in` reads a SET's `t.v` and `excluded.v`.
fn joined(names: (&str, &str), rows: &RecordBatch, given: &RecordBatch) -> Result<Joined> {
    use datafusion::common::{DFSchema, TableReference};
    let mut schema = DFSchema::try_from_qualified_schema(TableReference::bare(names.0), rows.schema().as_ref())?;
    schema.merge(&DFSchema::try_from_qualified_schema(TableReference::bare(names.1), given.schema().as_ref())?);
    let fields: Vec<_> = rows.schema().fields().iter().chain(given.schema().fields()).cloned().collect();
    let columns: Vec<ArrayRef> = rows.columns().iter().chain(given.columns()).cloned().collect();
    Ok(Joined { rows: RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?, schema, started: crate::clock::wall() })
}

/// A key lookup in this session's transaction (phase 0, `statement::lookup`, which trims `sql` and leaves temporary tables
/// to SQL; and a locking read's row, `locked_key`): its point, its keys as text (`key_text`), and what else their rows are to meet. None: SQL reads it: no transaction (no snapshot), a locking read
/// (`LOCKING`), a table the transaction made, dropped or altered (`own_in`), a parameter in the key that `params` lacks, or a key the text
/// can't say.
pub(crate) async fn lookup_key(lake: &Lake, sql: &str, params: &HashMap<String, Value>, scope: &crate::rights::Scope) -> Result<Option<(Arc<crate::serve::Point>, Vec<Vec<String>>, Vec<crate::serve::Check>)>> {
    if snapshot().is_none() {
        return Ok(None);
    }
    // (a locking read takes its locks first, and is planned over the rows it locked: `lock_reads`)
    if LOCKING.is_match(sql) {
        return Ok(None);
    }
    let Some(p) = crate::serve::point(lake, sql, scope).await? else { return Ok(None) };
    if own_in(lake, &p.table).is_some() {
        return Ok(None); // (a table it made, dropped or altered: SQL reads it as the transaction has it, not the lake's row)
    }
    let Some(crate::serve::Sought { keys, checks }) = p.sought(params) else { return Ok(None) };
    if keys.len() > 1 && p.sorts() {
        return Ok(None); // (`lookup_rows` reads them one by one, in the keys' order: SQL sorts them)
    }
    let Ok(keys) = keys.iter().map(|k| key_text(&p.meta, &k.text)).collect::<Result<Vec<_>>>() else { return Ok(None) }; // (a key the text can't say: SQL answers it)
    Ok(Some((p, keys, checks)))
}

/// The rows of `keys` (`lookup_key`'s texts) as this session's transaction has them, as `p`'s columns: each its own version or its
/// snapshot's, and none for a key whose row is gone or doesn't meet `checks`. None: SQL reads them (a row changed since the snapshot).
pub(crate) async fn lookup_rows(lake: &Lake, p: &crate::serve::Point, keys: &[Vec<String>], checks: &[crate::serve::Check]) -> Result<Option<RecordBatch>> {
    let Some(snapshot) = snapshot() else { return Ok(None) };
    let mut rows = vec![];
    for found in currents(lake, &p.table, &p.meta, keys, Some(snapshot)).await? {
        match found {
            Current::Row(r) => rows.push(p.shaped(&r, checks)?),
            Current::Gone => {}
            Current::Changed => return Ok(None),
        }
    }
    Ok(Some(match rows.len() {
        1 => rows.remove(0),
        _ => datafusion::arrow::compute::concat_batches(&p.schema()?, &rows)?,
    }))
}

/// The places in `got` (a commit as it was sent, `Commit::sent`) that `again` (the commit as this release read it, written
/// again) lacks: each a field holding a value other than its type's empty one (null, false, 0, "", [], {}), which this
/// release would drop unread. A field sent empty says what a release that doesn't know it assumes, so it is none.
fn unread(got: &Value, again: &Value, at: &str, lost: &mut Vec<String>) {
    let empty = |v: &Value| match v {
        Value::Null => true,
        Value::Bool(b) => !b,
        Value::Number(n) => n.as_f64() == Some(0.0),
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        Value::Object(o) => o.is_empty(),
    };
    match (got, again) {
        (Value::Object(g), Value::Object(a)) => {
            for (k, v) in g {
                let here = if at.is_empty() { k.clone() } else { format!("{at}.{k}") };
                match a.get(k) {
                    Some(w) => unread(v, w, &here, lost),
                    None if !empty(v) => lost.push(here),
                    None => {}
                }
            }
        }
        (Value::Array(g), Value::Array(a)) => g.iter().zip(a).enumerate().for_each(|(i, (v, w))| unread(v, w, &format!("{at}[{i}]"), lost)),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};

    /// A commit that makes, drops, alters or renames tables, or holds a keyed COPY's rows, goes by a route and an inbox kind of
    /// its own, which a leader before step 10 doesn't know and refuses (12-04 audit H1); one of rows alone goes as before.
    #[test]
    fn a_commit_an_older_leader_would_drop_part_of_goes_where_it_is_refused() -> Result<()> {
        let plain: Commit = serde_json::from_str(r#"{"id": "a", "tables": [["t", "", ""]]}"#)?;
        let kept: Commit = serde_json::from_str(r#"{"id": "a", "tables": [], "made": [["t", "{}"]]}"#)?;
        let again: Commit = serde_json::from_str(r#"{"id": "a", "tables": [["t", "", ""]], "restarted": {"t_id_seq": {"declared": [], "last": 2, "called": true, "version": 7, "owned": "t.id"}}}"#)?;
        assert!(Commit::kept(&serde_json::to_value(&again)?), "the ids it started again, which would go on");
        assert_eq!(Commit::sent(&serde_json::to_vec(&again)?)?.restarted["t_id_seq"].last, 2, "and this release's leader reads them");
        assert!(!Commit::kept(&serde_json::to_value(&plain)?) && Commit::kept(&serde_json::to_value(&kept)?));
        let loads: Commit = serde_json::from_str(r#"{"id": "a", "tables": [], "loads": {"t": ["", ""]}}"#)?;
        assert!(Commit::kept(&serde_json::to_value(&loads)?), "a keyed COPY's rows, and any field a leader before step 10 skips");
        let met: Commit = serde_json::from_str(r#"{"id": "a", "tables": [["t", "", ""]], "met": {"t": ["e1"]}}"#)?;
        assert!(!Commit::kept(&serde_json::to_value(&met)?), "the ids its rows met: a leader from before skips their check, as it did");
        let (plain, kept) = (crate::write::Request::Txn(plain), crate::write::Request::Txn(kept));
        assert_eq!((plain.http()?.0, plain.inbox()?.0), ("/cluster/txn".to_string(), "txn".to_string()), "as a leader of any release takes it");
        assert_eq!((kept.http()?.0, kept.inbox()?.0), ("/cluster/txn/kept".to_string(), "txn-kept".to_string()));
        let (kind, body) = kept.inbox()?;
        let crate::write::Request::Txn(back) = crate::write::Request::from_inbox(&kind, body.into())? else { panic!("a commit") };
        assert_eq!(back.made, vec![("t".to_string(), "{}".to_string())], "this release's leader reads it whole");
        Ok(())
    }

    /// A FOREIGN KEY a transaction adds and drops (`Alter::Link`, `Alter::Unlink`) goes in a commit a leader is sent, and back out of
    /// it: `Commit::sent` reads both kinds of ALTER within an altered table, as the leader does, and each comes back as it went (the
    /// link's name, columns, parent and id, and the dropped key's name and parent).
    #[test]
    fn alter_link_and_unlink_go_there_and_back() -> Result<()> {
        let link = crate::table_record::Constraint {
            name: "k".into(),
            kind: crate::table_record::Kind::ForeignKey,
            columns: vec!["pid".into()],
            references: Some(("p".into(), vec!["id".into()])),
            full: false,
            index: false,
            enforced: true,
            on: Some(crate::table_record::OnViolation::Fail),
            id: "k1".into(),
            held: Default::default(),
            over: None,
        };
        let alters = vec![Alter::Link { link: link.clone() }, Alter::Unlink { name: "k0".into(), parent: "p".into() }];
        let altered = Altered { name: "c".into(), read: None, alters, meta: Arc::new(TableMeta::with_columns(vec![("pid".into(), "Int64".into())])), seen: None };
        let sent = serde_json::json!({"id": "a", "tables": [], "altered": [serde_json::to_value(&altered)?]});
        let back = Commit::sent(&serde_json::to_vec(&sent)?)?;
        let [a] = &back.altered[..] else { panic!("one altered table, read back") };
        assert!(matches!(&a.alters[..], [Alter::Link { link: l }, Alter::Unlink { name, parent }] if *l == link && name == "k0" && parent == "p"), "its ALTERs, in order, as they went");
        Ok(())
    }

    /// A key's text is one for -0.0 and 0.0, as `=` has them and the table's own check does: a transaction that deleted 0.0 may
    /// insert -0.0 (audit 12-22 L5).
    #[test]
    fn the_two_zeros_are_one_key() -> Result<()> {
        let k: ArrayRef = Arc::new(datafusion::arrow::array::Float64Array::from(vec![0.0, -0.0, 1.5]));
        let b = RecordBatch::try_from_iter([("k", k.clone()), ("j", k)])?;
        assert_eq!(key_texts(&b, &["k".into()])?, ["0.0", "0.0", "1.5"]);
        let both = key_texts(&b, &["k".into(), "j".into()])?;
        assert_eq!(both[0], both[1]);
        Ok(())
    }

    /// A bytea key's text is its bytes in hex, whether or not they read as UTF-8: a transaction took `'\xff'` and `'\xfe'` for one key.
    #[test]
    fn a_bytea_keys_text_is_its_bytes() -> Result<()> {
        let k: ArrayRef = Arc::new(datafusion::arrow::array::BinaryArray::from(vec![&[0xff_u8][..], &[0xfe], b"A"]));
        let b = RecordBatch::try_from_iter([("k", k)])?;
        assert_eq!(key_texts(&b, &["k".into()])?, ["ff", "fe", "41"]);
        Ok(())
    }

    /// A commit whose only new field is who made its rows (W1) keeps the route a leader from before takes, and reads back with
    /// its author: `by` is one of the fields `SKIPPED_BEFORE` lets such a leader drop unread.
    #[test]
    fn a_commit_naming_its_rows_author_keeps_the_plain_route() -> Result<()> {
        let by: Commit = serde_json::from_str(r#"{"id": "a", "tables": [["t", "", ""]], "by": {"user": "ann", "door": "pg"}}"#)?;
        assert!(!Commit::kept(&serde_json::to_value(&by)?), "its only new field is skipped by a leader before step 10");
        let want = crate::log::By { user: "ann".into(), door: "pg".into(), statement: None };
        let req = crate::write::Request::Txn(by);
        assert_eq!((req.http()?.0, req.inbox()?.0), ("/cluster/txn".to_string(), "txn".to_string()));
        let (kind, body) = req.inbox()?;
        let crate::write::Request::Txn(back) = crate::write::Request::from_inbox(&kind, body.into())? else { panic!("a commit") };
        assert_eq!(back.by, Some(want.clone()), "the inbox keeps it");
        assert_eq!(Commit::sent(&serde_json::to_vec(&back)?)?.by, Some(want), "`Commit::sent` reads it back equal");
        Ok(())
    }

    /// A leader refuses a commit carrying a field it doesn't know, at its top or in a part, by either route, rather than drop the
    /// field unread and commit the rest (12-14 audit H1: an own table's `own`, dropped by a leader from before it).
    #[test]
    fn a_leader_refuses_a_commit_with_a_field_it_doesnt_know_rather_than_drop_it() -> Result<()> {
        let newer = [
            (r#"{"id": "a", "tables": [["t", "", ""]], "later": [1]}"#, "later"),
            (r#"{"id": "a", "tables": [], "dropped": [{"name": "t", "folder": "t", "later": true}]}"#, "later"),
            (r#"{"id": "a", "tables": [], "own": [{"table": "t", "job": "j", "from": "f", "to": "g", "later": 1}]}"#, "later"),
        ];
        for (sent, field) in newer {
            let e = Commit::sent(sent.as_bytes()).err().unwrap_or_else(|| panic!("taken: {sent}"));
            assert!(format!("{e:#}").contains(&format!("unknown field `{field}`")) && format!("{e:#}").contains("nothing was written"), "{e:#}");
            for kind in ["txn", "txn-kept"] {
                assert!(crate::write::Request::from_inbox(kind, sent.as_bytes().to_vec().into()).is_err(), "{kind}: {sent}");
            }
        }
        let own = Commit::sent(br#"{"id": "a", "tables": [], "own": [{"table": "t", "job": "j", "from": "f", "to": "g"}]}"#)?;
        assert_eq!(own.own[0].to, "g", "what it knows it reads");
        // (a part the catalog shares, which reads past a field it doesn't know, as an entry must: an index's, a check's counts;
        // 12-15 audit L5)
        let deeper = [
            (r#"{"id": "a", "tables": [], "indexes": [{"name": "i", "index": {"table": "t", "keys": [{"expr": "x", "later": "y"}]}}]}"#, "indexes[0].index.keys[0].later"),
            (r#"{"id": "a", "tables": [], "indexes": [{"name": "i", "index": {"table": "t", "keys": [], "later": 2}}]}"#, "indexes[0].index.later"),
            (r#"{"id": "a", "tables": [], "found": {"t": [{"counts": [], "later": [1]}]}}"#, "found.t[0].later"),
            (
                r#"{"id": "a", "tables": [], "renamed": [{"from": "c$new-1", "to": "c", "read": {"folder": "c", "order": 1}, "made": true, "links": [{"at": 0, "link": {"name": "k", "kind": "foreign_key", "columns": ["p"], "later": 1}}]}]}"#,
                "renamed[0].links[0].link.later",
            ),
        ];
        for (sent, field) in deeper {
            let e = Commit::sent(sent.as_bytes()).err().unwrap_or_else(|| panic!("taken: {sent}"));
            assert!(format!("{e:#}").contains(&format!("unknown field `{field}`")) && format!("{e:#}").contains("nothing was written"), "{e:#}");
        }
        // (one sent empty says what a release that doesn't know it assumes: taken)
        Commit::sent(br#"{"id": "a", "tables": [], "indexes": [{"name": "i", "index": {"table": "t", "keys": [], "later": false, "more": null, "none": []}}]}"#)?;
        // (a commit this release writes, every part's fields set, reads back whole: nothing it writes is taken for a newer field)
        let whole = r#"{"id": "a", "job": "j", "tables": [["t", "s", "u"]], "placed": {"t": [1, 2]}, "named": {"t": [["a", "b"]]}, "met": {"t": ["e1"]},
            "made": [["m", "{}"]], "indexes": [{"name": "i", "index": {"table": "t", "keys": [{"expr": "x", "rest": "DESC"}], "using": "btree", "include": ["y"], "predicate": "x > 1", "with": ["fillfactor=70"]}}],
            "renamed": [{"from": "c$new-1", "to": "c", "read": {"folder": "c", "order": 1}, "made": true, "links": [{"at": 0, "link": {"name": "k", "kind": "foreign_key", "columns": ["p"], "references": ["p$new-2", ["id"]], "on": "fail", "id": "x"}}]}],
            "own": [{"table": "t", "job": "j", "from": "f", "to": "g"}]}"#;
        let mut read: Commit = serde_json::from_str(whole)?;
        let again = Commit::sent(&serde_json::to_vec(&read)?)?;
        assert_eq!(serde_json::to_value(&again)?, serde_json::to_value(&read)?);
        assert_eq!(again.renamed[0].links[0].link.references, Some(("p$new-2".to_string(), vec!["id".to_string()])));
        read.renamed[0].links.clear();
        assert!(!serde_json::to_string(&read)?.contains("links"), "none said where the transaction made no FOREIGN KEY: a leader from before reads the commit");
        Ok(())
    }

    #[test]
    fn a_drop_is_of_the_table_it_read_whatever_its_rows_or_columns_became() {
        let entry = |made: (u64, u64), marks: &str| {
            let mut m = TableMeta::default();
            (m.made, m.marks) = (Some(made), Some(marks.into()));
            m
        };
        let mut read = entry((5, 1_000), "m1");
        let d = Dropped::of("t", &read, false);
        read.rows_at = 9; // (rows added and sent to files since)
        read.add_column("y", "Int64", None, None); // (an ALTER since)
        assert!(d.is(&read), "the same table");
        let again = entry((7, 2_000), "m2");
        assert!(!d.is(&again), "a table made again under the name");
        let mut moved = read.clone();
        moved.folder = Some("u".into());
        assert!(!d.is(&moved), "another table's folder: renamed onto the name");
        let sent: Dropped = serde_json::from_str(&serde_json::to_string(&d).expect("json")).expect("read back");
        assert!(sent.is(&read) && !sent.is(&again), "as the leader reads it from a follower's commit");
    }

    #[test]
    fn an_alter_is_of_the_table_it_read_with_its_columns_in_that_order() {
        let mut read = TableMeta::with_columns(vec![("a".into(), "Int64".into()), ("b".into(), "Utf8".into())]);
        (read.made, read.marks) = (Some((5, 1_000)), Some("m1".into()));
        let r = Read::of("t", &read);
        assert!(r.is("t", &read), "the table it read");
        let mut same = read.clone();
        same.rows_at = 9; // (rows added and sent to files since)
        same.rename_column("b", "c"); // (a column renamed: stored as it was)
        assert!(r.is("t", &same), "the same table, its columns in the same order");
        let mut added = read.clone();
        added.add_column("z", "Int64", None, None);
        assert!(!r.is("t", &added), "a column added: an INSERT without a column list put its values by the order read");
        let mut moved = read.clone();
        moved.set_order(vec!["b".into(), "a".into()]);
        assert!(!r.is("t", &moved), "a column moved");
        let mut dropped = read.clone();
        dropped.drop_column("b");
        assert!(!r.is("t", &dropped), "a column dropped");
        let mut again = read.clone();
        (again.made, again.marks) = (Some((7, 2_000)), Some("m2".into()));
        assert!(!r.is("t", &again), "a table made again under the name");
        let mut now = read.clone();
        (now.tiered, now.rows_at) = (40, 41); // (its rows tiered meanwhile: read where they are now, `read_in`)
        let read_as = now.with_columns_of(&added);
        assert!((read_as.tiered, read_as.rows_at, read_as.made) == (40, 41, read.made) && read_as.stored("z").is_some() && read_as.order_placed() == added.order_placed(), "the table now, with the ALTER's columns");
        let sent: Altered = serde_json::from_str(&serde_json::to_string(&Altered { name: "t".into(), read: Some(r), alters: vec![Alter::Add { column: "z".into(), sql_type: "BIGINT".into(), place: Some(crate::ddl::Place::First) }, Alter::Nullable { column: "b".into() }], meta: Arc::new(read.clone()), seen: None }).expect("json")).expect("read back");
        assert!(sent.read.as_ref().is_some_and(|r| r.is("t", &read) && !r.is("t", &added)), "as the leader reads it from a follower's commit");
        assert!(matches!(&sent.alters[..], [Alter::Add { place: Some(crate::ddl::Place::First), .. }, Alter::Nullable { .. }]), "its ALTERs, in order");
    }

    #[test]
    fn kept_rows_follow_the_transactions_alters_and_meet_the_names_they_were_written_under() {
        use datafusion::arrow::array::{Int32Array, StringArray};
        use datafusion::arrow::datatypes::Field;
        let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true), Field::new("v", DataType::Utf8, true)]));
        let b = RecordBatch::try_new(s, vec![Arc::new(Int32Array::from(vec![1, 2])), Arc::new(StringArray::from(vec!["a", "b"]))]).expect("batch");
        let renamed = Alter::Rename { column: "v".into(), to: "w".into() }.reshaped(&b, None).expect("renamed");
        assert!(renamed.schema().field(1).name() == "w" && renamed.column(1) == b.column(1), "a renamed column: its values under the new name");
        let dropped = Alter::Drop { column: "v".into(), if_exists: false }.reshaped(&b, None).expect("dropped");
        assert!(dropped.num_columns() == 1 && dropped.num_rows() == 2, "a dropped column: out of them, the rows kept");
        let wide = Field::new("id", DataType::Int64, true);
        let cast = Alter::Type { column: "id".into(), sql_type: "BIGINT".into() }.reshaped(&b, Some(&wide)).expect("cast");
        assert!(cast.schema().field(0).data_type() == &DataType::Int64 && cast.column(0).as_primitive::<Int64Type>().values() == &[1, 2], "a retyped column: cast");
        let m = TableMeta::with_columns(vec![("id".into(), "Int64".into()), ("v".into(), "Utf8".into())]);
        let named: BTreeSet<(String, String)> = [("id", "id"), ("v", "v")].into_iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
        assert!(names_as(&m, &named), "the table they were written for");
        let mut renamed = m.clone();
        renamed.rename_column("v", "w");
        assert!(!names_as(&renamed, &named), "a column of theirs renamed meanwhile: v goes nowhere");
        let mut again = m.clone();
        again.drop_column("v");
        again.add_column("v", "Utf8", None, None);
        assert!(!names_as(&again, &named), "dropped and added again: another column under the name");
        let mut added = m.clone();
        added.add_column("z", "Int64", None, None);
        assert!(names_as(&added, &named), "a column added meanwhile: NULL in them, as after the ALTER waited for COMMIT");
    }

    /// A key's value is named as its column's type holds it; one the type can't hold names no key (SQL answers it), not the
    /// empty text a NULL cast would give.
    #[test]
    fn a_key_its_type_cant_hold_names_no_key() {
        let m = { let mut m = TableMeta::with_columns(vec![("id".into(), "Int32".into()), ("v".into(), "Utf8".into())]); m.key = vec!["id".into()]; m };
        assert_eq!(key_text(&m, &["86415".into()]).expect("an INT's"), vec!["86415".to_string()]);
        assert_eq!(key_text(&m, &["-5".into()]).expect("a negative INT's"), vec!["-5".to_string()]);
        for past in ["2147483648", "-2147483649", "9223372036854775808", "x"] {
            assert!(key_text(&m, &[past.into()]).is_err(), "{past}: no INT key");
        }
    }

    #[test]
    fn a_keys_text_is_its_columns_joined() {
        use datafusion::arrow::array::StringArray;
        let b = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1, -2])) as ArrayRef), ("name", Arc::new(StringArray::from(vec!["a", ""])) as ArrayRef)]).expect("a batch");
        let two = vec!["id".to_string(), "name".to_string()];
        let joined: Vec<String> = keys_of(&b, &two).expect("keys").into_iter().map(|k| k.join(KEY_SEP)).collect();
        assert_eq!(key_texts(&b, &two).expect("texts"), joined);
        assert_eq!(joined, vec![format!("1{KEY_SEP}a"), format!("-2{KEY_SEP}")]);
        assert_eq!(key_texts(&b, &["name".to_string()]).expect("texts"), vec!["a", ""], "one column: its text alone");
    }

    /// What a UNIQUE's check knows of a transaction's rows (`Unique::follow`) is what the transaction keeps then: after a batch more,
    /// after one that lost a row (`drop_rows`), and after a savepoint's were put back. A row NULL in a column is in none of it.
    #[test]
    fn a_uniques_values_follow_the_rows_kept() -> Result<()> {
        let rows = |ids: &[i64], us: &[Option<i64>]| RecordBatch::try_from_iter([(crate::text::ROW_ID, Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef), ("u", Arc::new(Int64Array::from(us.to_vec())) as ArrayRef)]).expect("a batch");
        let meta = TableMeta::with_columns(vec![("u".into(), "Int64".into())]);
        let mut u = Unique::on(&["u".to_string()], &["u".to_string()]);
        let mut known = |c: &Changes, turned: u64| -> Result<[String; 2]> {
            u.follow(c, turned, &meta)?;
            let mut said = [u.own.live.iter().map(|(k, n)| format!("{k}x{n}")).collect::<Vec<_>>(), u.own.gone.iter().cloned().collect()];
            said.iter_mut().for_each(|s| s.sort());
            Ok(said.map(|s| s.join(" ")))
        };
        let mut c = Changes { new: vec![rows(&[-1, -2], &[Some(1), None])], ..Default::default() };
        assert_eq!(known(&c, 0)?, ["1x1", ""]);
        let saved = c.clone();
        c.new.push(rows(&[-3], &[Some(3)]));
        c.old.push(rows(&[7, 8], &[Some(7), None]));
        assert_eq!(known(&c, 0)?, ["1x1 3x1", "7"]);
        drop_rows(&mut c.new, &HashSet::from([-1]), None)?;
        c.new.push(rows(&[-1], &[Some(2)]));
        assert_eq!(known(&c, 1)?, ["2x1 3x1", "7"], "an UPDATE of its own row");
        assert_eq!(known(&saved, 2)?, ["1x1", ""], "ROLLBACK TO");
        let mut again = saved.clone();
        again.new.push(rows(&[-4], &[Some(1)]));
        assert_eq!(known(&again, 2)?, ["1x2", ""]);
        // (an INSERT more looks at its own batch alone, however many came before: one changed in its place is seen where that is counted)
        again.new[0] = rows(&[-1], &[Some(5)]);
        again.new.push(rows(&[-5], &[Some(4)]));
        assert_eq!(known(&again, 2)?, ["1x2 4x1", ""]);
        assert_eq!(known(&again, 3)?, ["1x1 4x1 5x1", ""]);
        let made_again = Changes { new: vec![rows(&[-6], &[Some(6)]), rows(&[-7], &[Some(7)]), rows(&[-8], &[Some(8)])], ..Default::default() };
        assert_eq!(known(&made_again, 3)?, ["6x1 7x1 8x1", ""], "a table dropped and made again");
        let without = RecordBatch::try_from_iter([(crate::text::ROW_ID, Arc::new(Int64Array::from(vec![-9])) as ArrayRef)])?;
        assert_eq!(known(&Changes { new: vec![without], ..Default::default() }, 3)?, ["", ""], "rows kept before the table had the column");
        assert_eq!(known(&Changes::default(), 3)?, ["", ""]);
        Ok(())
    }

    #[test]
    fn a_transactions_keys_are_kept_as_its_rows_are() {
        use datafusion::arrow::array::StringArray;
        let rows = |ids: &[i64], names: &[&str], vs: &[i64]| RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef), ("name", Arc::new(StringArray::from(names.to_vec())) as ArrayRef), ("v", Arc::new(Int64Array::from(vs.to_vec())) as ArrayRef)]).expect("a batch");
        let key = vec!["id".to_string(), "name".to_string()];
        let text = |id: i64, name: &str| key_texts(&rows(&[id], &[name], &[0]), &key).expect("texts").remove(0);
        let v_of = |own: Result<Option<Option<RecordBatch>>>| own.expect("own").map(|row| row.map(|b| b.column_by_name("v").expect("v").as_primitive::<Int64Type>().value(0)));
        let sorted = |rows: &HashMap<String, (Arc<RecordBatch>, usize)>| {
            let mut keys: Vec<String> = rows.keys().cloned().collect();
            keys.sort();
            keys
        };
        let mut by = ByKey { key: key.clone(), ..Default::default() };
        by.added(&rows(&[1, 2], &["a", "b"], &[10, 20])).expect("added");
        by.taken(&rows(&[3], &["c"], &[30])).expect("taken");
        assert!(by.rows.is_none(), "its rows are made when a key of its own is first asked for");
        let texts = key_texts(&rows(&[1, 3, 4], &["a", "c", "a"], &[0, 0, 0]), &key).expect("texts");
        assert_eq!(by.kept(&texts), vec![Some(true), Some(false), None], "its own row's key, one it took away, neither");
        by.dropped(&rows(&[1], &["a"], &[10])).expect("dropped");
        assert_eq!(by.kept(&texts), vec![None, Some(false), None], "a row of its own replaced or deleted frees its key");
        by.added(&rows(&[1], &["a"], &[11])).expect("added");
        // (the rows it keeps, oldest first, as `keep` leaves them: (2, b), then (1, a) at 11)
        let kept = vec![rows(&[2], &["b"], &[20]), rows(&[1], &["a"], &[11])];
        assert_eq!(v_of(by.own(&text(1, "a"), &kept)), Some(Some(11)), "the newest version of its key, the second one added");
        assert!(by.rows.is_some(), "asked, its rows are made from the rows it keeps");
        assert_eq!(v_of(by.own(&text(3, "c"), &kept)), Some(None), "the key it took away, and none of its own");
        assert_eq!(v_of(by.own(&text(4, "a"), &kept)), None, "a key neither holds");
        // (made again, as `dropped` leaves it when a key keeps another of its own rows: the answers are the same)
        by.rows = None;
        assert_eq!(v_of(by.own(&text(1, "a"), &kept)), Some(Some(11)));
        assert_eq!(v_of(by.own(&text(3, "c"), &kept)), Some(None));
        assert_eq!(v_of(by.own(&text(4, "a"), &kept)), None);
        by.dropped(&rows(&[2], &["b"], &[20])).expect("dropped");
        assert!(!by.rows.as_ref().expect("made").contains_key(&text(2, "b")), "a live key whose row is dropped loses its row");
        assert_eq!(v_of(by.own(&text(2, "b"), &kept[1..])), None, "and it is neither kept nor taken");
        // (made again from the rows it keeps, as ROLLBACK TO does: none until asked, then the same keys)
        let c = Changes { new: vec![rows(&[1], &["a"], &[11])], old: vec![rows(&[3], &["c"], &[30])], ..Default::default() };
        let mut again = ByKey::of(&key, Some(&c)).expect("made again");
        assert!(again.rows.is_none(), "made again, its rows wait for the next ask");
        assert_eq!(v_of(again.own(&text(1, "a"), &c.new)), Some(Some(11)));
        by.rows = None;
        assert_eq!(v_of(by.own(&text(1, "a"), &c.new)), Some(Some(11)));
        assert_eq!(sorted(again.rows.as_ref().expect("made")), sorted(by.rows.as_ref().expect("made")), "the same keys have rows");
        assert_eq!((again.live, again.gone), (by.live, by.gone));

        // Kept batches, one shrunk by a row it replaces: the index follows the batch and is not made again. Own rows come as `keep`
        // holds them, with row ids of their own (the array `shrunk` tells a batch by).
        let own_rows = |ids: &[i64], names: &[&str], vs: &[i64], row_ids: &[i64]| {
            set(&rows(ids, names, vs), crate::text::ROW_ID, Arc::new(Int64Array::from(row_ids.to_vec()))).expect("a batch of own rows")
        };
        let mut by2 = ByKey { key: key.clone(), ..Default::default() };
        let mut kept2 = vec![own_rows(&[1, 2], &["a", "b"], &[10, 20], &[-1, -2]), own_rows(&[3, 4], &["c", "d"], &[30, 40], &[-3, -4])];
        for b in &kept2 {
            by2.added(b).expect("added");
        }
        assert_eq!(v_of(by2.own(&text(1, "a"), &kept2)), Some(Some(10)));
        assert!(by2.rows.is_some());
        // A later batch holds `b` too, so the first batch's row of it is not the newest. Then the first batch loses the row of `a`,
        // which its new version (in a batch of its own) replaces.
        let later = own_rows(&[2], &["b"], &[25], &[-5]);
        by2.added(&later).expect("added");
        kept2.push(later);
        by2.dropped(&own_rows(&[1], &["a"], &[10], &[-1])).expect("dropped");
        drop_rows(&mut kept2, &HashSet::from([-1i64]), Some(&mut by2)).expect("dropped rows");
        let newer = own_rows(&[1], &["a"], &[11], &[-6]);
        by2.added(&newer).expect("added");
        kept2.push(newer);
        assert!(by2.rows.is_some(), "a batch shrunk by a row it replaces keeps the index");
        assert_eq!(v_of(by2.own(&text(2, "b"), &kept2)), Some(Some(25)), "the later batch's row of a key the shrunk batch holds too");
        assert_eq!(v_of(by2.own(&text(1, "a"), &kept2)), Some(Some(11)), "the replaced key's new version");
        assert_eq!(v_of(by2.own(&text(4, "d"), &kept2)), Some(Some(40)), "a key of an untouched batch");
        // Deleting the row of `c` shrinks the second batch to `d`, which the index points at.
        by2.dropped(&own_rows(&[3], &["c"], &[30], &[-3])).expect("dropped");
        drop_rows(&mut kept2, &HashSet::from([-3i64]), Some(&mut by2)).expect("dropped rows");
        assert!(by2.rows.is_some(), "a shrunk batch keeps the index");
        let mut fresh = ByKey::of(&key, Some(&Changes { new: kept2.clone(), ..Default::default() })).expect("made");
        for (id, name) in [(1i64, "a"), (2, "b"), (3, "c"), (4, "d")] {
            assert_eq!(v_of(by2.own(&text(id, name), &kept2)), v_of(fresh.own(&text(id, name), &kept2)), "{name}: as when it is made again");
        }
        assert_eq!(v_of(by2.own(&text(4, "d"), &kept2)), Some(Some(40)), "a key that survived a shrunk batch");
        assert_eq!(v_of(by2.own(&text(3, "c"), &kept2)), None, "a deleted own row frees its key");
        // `a` has a second row of its own, in a batch of its own, and that row goes: which of its rows the index points at is not
        // known, so it is made again on the next ask, and the answer is the other row.
        let extra = own_rows(&[1], &["a"], &[12], &[-7]);
        by2.added(&extra).expect("added");
        kept2.push(extra);
        by2.dropped(&own_rows(&[1], &["a"], &[12], &[-7])).expect("dropped");
        drop_rows(&mut kept2, &HashSet::from([-7i64]), Some(&mut by2)).expect("dropped rows");
        assert!(by2.rows.is_none(), "a key with another of its own rows: made again");
        assert_eq!(v_of(by2.own(&text(1, "a"), &kept2)), Some(Some(11)), "the other row of its own");
    }

    /// Two nodes in one process keep their transactions apart: a session of one name in a transaction at one node is in
    /// none at the other, and ending it at one leaves the other's.
    /// A lookup's keys are one set in its plan (`KeysIn`), which keeps what `IN` keeps (a NULL among the keys or in the column
    /// matches nothing), with their range beside it, by which a scan prunes its files: none for floats (NaN).
    #[tokio::test]
    async fn a_lookups_keys_are_one_set_that_keeps_what_in_keeps() -> Result<()> {
        use datafusion::arrow::array::{Float64Array, StringArray};
        use datafusion::prelude::{col, lit, SessionContext};
        use datafusion::scalar::ScalarValue;
        let ctx = SessionContext::new();
        let shown = |b: Vec<RecordBatch>| datafusion::arrow::util::pretty::pretty_format_batches(&b).map(|t| t.to_string());
        let ids = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![Some(1), Some(5), None, Some(9), Some(12), Some(4)])) as ArrayRef)])?;
        let among = KeysIn::among(col("id"), Arc::new(Int64Array::from(vec![Some(9), None, Some(1), Some(4)])))?;
        assert_eq!(among.to_string(), "id >= Int64(1) AND id <= Int64(9) AND pondra_keys_in(id)");
        let listed = col("id").in_list(vec![lit(9i64), lit(ScalarValue::Int64(None)), lit(1i64), lit(4i64)], false);
        let (kept, want) = (ctx.read_batch(ids.clone())?.filter(among)?.collect().await?, ctx.read_batch(ids)?.filter(listed)?.collect().await?);
        assert_eq!(shown(kept)?, shown(want)?);
        let names = RecordBatch::try_from_iter([("n", Arc::new(StringArray::from(vec!["b", "a", "c", "bb"])) as ArrayRef)])?;
        let among = KeysIn::among(col("n"), Arc::new(StringArray::from(vec!["bb", "a"])))?;
        assert_eq!(among.to_string(), "n >= Utf8(\"a\") AND n <= Utf8(\"bb\") AND pondra_keys_in(n)");
        let listed = col("n").in_list(vec![lit("bb"), lit("a")], false);
        assert_eq!(shown(ctx.read_batch(names.clone())?.filter(among)?.collect().await?)?, shown(ctx.read_batch(names)?.filter(listed)?.collect().await?)?);
        let floats = KeysIn::among(col("x"), Arc::new(Float64Array::from(vec![1.0, f64::NAN])))?;
        assert_eq!(floats.to_string(), "pondra_keys_in(x)");
        Ok(())
    }

    /// An open transaction `id` for session `ann~t` of `at`, fresh, with nothing in it.
    fn open(at: &crate::temp::Sessions, id: &str) -> Txn {
        Txn {
            id: id.into(), job: None, again: false, lake: std::sync::Weak::new(), level: Level::Committed, read_only: false, snapshot: 0, ran: false, leader: None,
            protocol: false, locked: false, state: State::Open, tables: BTreeMap::new(), by_key: BTreeMap::new(), uniques: BTreeMap::new(), turned: 0, reads: BTreeMap::new(),
            marks: vec![], part: 0, kept: Kept::default(), staged: vec![], failed: None, used: Instant::now(), idle: Idle::of(at, "ann~t"), busy: 0, next: -1, by: None, owed: Owed::default(), alone: false, implicit: None, inserted: 0, waits: Waits::default(), aside: None,
        }
    }

    /// What `as_one` began ends as its guard goes (`Ends`), by its id: a transaction a second request in the same session began
    /// since the COMMIT took the first stays open.
    #[test]
    fn a_dropped_write_ends_its_own_transaction_alone() {
        let a = std::sync::Arc::new(crate::temp::Sessions::default());
        let guard = || Ends::of(crate::temp::Named::new("ann~t".into(), a.clone()));
        assert!(guard().is_none(), "none open");
        a.book.lock().unwrap().txns.insert("ann~t".into(), open(&a, "first"));
        let ends = guard().expect("the first");
        assert!(take(&a, "ann~t").is_some(), "its COMMIT took it");
        a.book.lock().unwrap().txns.insert("ann~t".into(), open(&a, "second"));
        drop(ends);
        assert!(held(&a, "ann~t"), "the second isn't the first's to end");
        drop(guard());
        assert!(!held(&a, "ann~t"), "its own guard ends it");
    }

    /// A statement writes in its own transaction alone (`its_own`): the one it began in, or one that the statements sent with it
    /// began while it ran. One that began in another, or outside any where its client has begun one since, keeps nothing (25000);
    /// nor does one that was stopped, in its own (57014: it may be in its last step still as the next one begins).
    #[tokio::test]
    async fn a_statement_keeps_nothing_in_a_transaction_that_isnt_its_own() {
        let a = std::sync::Arc::new(crate::temp::Sessions::default());
        let keeps = |of: Option<&str>| {
            let (of, here) = (of.map(str::to_string), Some(crate::temp::Named::new("ann~t".into(), a.clone())));
            async move {
                let run = began(of, async { with_own(|t| t.id.clone()) });
                match crate::temp::SESSION.scope(here, run).await {
                    Ok(id) => id.unwrap_or_else(|| "none".into()),
                    Err(e) => crate::codes::of(&e).to_string(),
                }
            }
        };
        assert_eq!((keeps(None).await.as_str(), keeps(Some("t")).await.as_str()), ("none", "25000"), "none open");
        a.book.lock().unwrap().txns.insert("ann~t".into(), open(&a, "t"));
        assert_eq!((keeps(Some("t")).await.as_str(), keeps(Some("old")).await.as_str(), keeps(None).await.as_str()), ("t", "25000", "25000"), "its client's");
        a.book.lock().unwrap().txns.get_mut("ann~t").unwrap().implicit = Some(Implicit { block: Default::default(), held: 0 });
        assert_eq!((keeps(None).await.as_str(), keeps(Some("old")).await.as_str()), ("t", "25000"), "begun by the statements sent with it");
        let mark = std::sync::Arc::<crate::landing::Landing>::default();
        let still = || async { still(&open(&a, "t"), "t").map_err(|e| crate::codes::of(&e)) };
        assert_eq!((crate::landing::within(mark.clone(), keeps(None)).await.as_str(), crate::landing::within(mark.clone(), still()).await), ("t", Ok(())));
        assert!(mark.stops(), "nothing of it is on its way");
        assert_eq!((crate::landing::within(mark.clone(), keeps(None)).await.as_str(), crate::landing::within(mark, still()).await), ("57014", Err("57014")));
    }

    /// A transaction's INSERTs are refused (53200) once the rows it holds of them pass what a COPY's may take (`insert_room`): all
    /// of them together, but none it holds no more; a write alone and statements sent together are never refused for it.
    #[test]
    fn a_transactions_inserts_have_a_copys_room() {
        let at = crate::temp::Sessions::default();
        let rows = RecordBatch::try_from_iter([(crate::text::ROW_ID, Arc::new(Int64Array::from_iter_values(0..1 << 17)) as ArrayRef)]).expect("a batch");
        let (more, mut t) = (rows.get_array_memory_size(), open(&at, "t"));
        let adds = |t: &mut Txn| {
            let said = insert_room(t, more, || 3 * more - 1).map_err(|e| crate::codes::of(&e));
            if said.is_ok() {
                t.tables.entry("t".into()).or_default().new.push(rows.clone());
            }
            said
        };
        assert_eq!([adds(&mut t), adds(&mut t), adds(&mut t)], [Ok(()), Ok(()), Err("53200")], "the third passes it");
        t.tables.get_mut("t").expect("its rows").new.pop();
        assert_eq!([adds(&mut t), adds(&mut t)], [Ok(()), Err("53200")], "one of them went, as a DELETE or a ROLLBACK TO takes it");
        t.alone = true;
        assert_eq!(adds(&mut t), Ok(()), "a write alone");
    }

    /// A transaction at work (ADR-079): open, and busy, talking or quiet under `WORKING`. `working` counts them, and `works`
    /// asks one session's, its own message aside; an idle or ended one, or none, is not.
    #[cfg(feature = "doors")]
    #[tokio::test(start_paused = true)]
    async fn a_transaction_at_work_is_one_busy_talking_or_quiet_under_a_second() {
        let a = std::sync::Arc::new(crate::temp::Sessions::default());
        let txn = || open(&a, "t");
        assert_eq!((any_at_work(&a), works(&a, "ann~t")), (false, false), "no transaction");
        a.book.lock().unwrap().txns.insert("ann~t".into(), txn());
        assert_eq!((any_at_work(&a), works(&a, "ann~t")), (true, true), "fresh and open");
        tokio::time::advance(WORKING).await;
        assert_eq!((any_at_work(&a), works(&a, "ann~t")), (false, false), "quiet for a second: idle");
        a.book.lock().unwrap().talking.insert("ann~t".into(), 1);
        assert_eq!((any_at_work(&a), works(&a, "ann~t")), (true, false), "answering its client counts; its own message's mark doesn't");
        a.book.lock().unwrap().talking.remove("ann~t");
        a.book.lock().unwrap().txns.get_mut("ann~t").unwrap().busy = 1;
        assert_eq!((any_at_work(&a), works(&a, "ann~t")), (true, true), "a statement of its own runs");
        a.book.lock().unwrap().txns.get_mut("ann~t").unwrap().busy = 0;
        a.book.lock().unwrap().txns.get_mut("ann~t").unwrap().state = State::Ended(Instant::now());
        assert_eq!((any_at_work(&a), works(&a, "ann~t")), (false, false), "ended");
    }

    /// A stop rolls back the open transactions not at work (`finishing`, ADR-079): the ones at work stay, and count. One
    /// rolled back is kept as ended, so its session's next statement and its suspended portal are told the stop ended it
    /// (57P01, ADR-082), never let read on.
    #[cfg(feature = "doors")]
    #[tokio::test(start_paused = true)]
    async fn a_stop_rolls_back_the_open_transactions_not_at_work() {
        let a = std::sync::Arc::new(crate::temp::Sessions::default());
        let txn = |state: State, used: Instant, busy: usize| Txn {
            id: "t".into(), job: None, again: false, lake: std::sync::Weak::new(), level: Level::Committed, read_only: false, snapshot: 0, ran: false, leader: None,
            protocol: false, locked: false, state, tables: BTreeMap::new(), by_key: BTreeMap::new(), uniques: BTreeMap::new(), turned: 0, reads: BTreeMap::new(),
            marks: vec![], part: 0, kept: Kept::default(), staged: vec![], failed: None, used, idle: Idle::of(&a, "ann~b"), busy, next: -1, by: None, owed: Owed::default(), alone: false, implicit: None, inserted: 0, waits: Waits::default(), aside: None,
        };
        a.book.lock().unwrap().txns.insert("ann~b".into(), txn(State::Open, Instant::now(), 0));
        // (d and e are old too: a statement of d runs, and e's client is answered, so neither is quiet)
        a.book.lock().unwrap().txns.insert("ann~d".into(), txn(State::Open, Instant::now(), 1));
        a.book.lock().unwrap().txns.insert("ann~e".into(), txn(State::Open, Instant::now(), 0));
        a.book.lock().unwrap().talking.insert("ann~e".into(), 1);
        tokio::time::advance(WORKING).await;
        a.book.lock().unwrap().txns.insert("ann~a".into(), txn(State::Open, Instant::now(), 0));
        a.book.lock().unwrap().txns.insert("ann~c".into(), txn(State::Ended(Instant::now()), Instant::now(), 0));
        assert_eq!(finishing(&a), 3, "a, d and e are at work");
        let ended = |s: &str| a.book.lock().unwrap().txns.get(s).is_some_and(|t| t.state != State::Open);
        assert_eq!(["ann~a", "ann~b", "ann~c", "ann~d", "ann~e"].map(ended), [false, true, true, false, false], "b, quiet and open, is rolled back, and kept as ended");
        let said = |s: &str| ended_in(&a, s).map(|i| [i.ended(), i.commit()].map(|e| (crate::codes::of(&e), e.to_string())));
        assert!(said("ann~b").is_some_and(|both| both.iter().all(|(code, w)| *code == "57P01" && w.contains("its transaction was rolled back"))), "b's session is told its node's stop ended it: {:?}", said("ann~b"));
        assert!(said("ann~c").is_some_and(|both| both.iter().all(|(code, _)| *code == "25P03")), "c, ended by its idle time, keeps its own words");
        assert_eq!(finishing(&a), 3, "a second look counts the same");
        assert_eq!(a.book.lock().unwrap().txns.len(), 5, "and removes nothing");
    }

    #[test]
    fn two_nodes_keep_their_transactions_apart() {
        let (a, b) = (std::sync::Arc::new(crate::temp::Sessions::default()), std::sync::Arc::new(crate::temp::Sessions::default()));
        let txn = || open(&a, "t");
        a.book.lock().unwrap().txns.insert("ann~t".into(), txn());
        assert!(held(&a, "ann~t") && !held(&b, "ann~t"), "in a's book alone");
        b.book.lock().unwrap().txns.insert("ann~t".into(), txn());
        end(&a, "ann~t");
        assert!(!held(&a, "ann~t") && held(&b, "ann~t"), "ended at a, b's stays");
    }

    /// A transaction's rows of a table were shaped for one set of its rules while every statement's were (an equal set
    /// made apart counts as the same); a statement shaping for other rules makes them `Mixed`, and COMMIT checks them again.
    #[test]
    fn a_transactions_rows_are_made_for_one_set_of_rules_or_mixed() {
        let rules = |t: &str| Arc::new(TableMeta::with_columns(vec![("a".into(), t.into())])).rules().expect("rules");
        let (a, b) = (rules("Int64"), rules("Utf8"));
        let mut made = MadeFor::default();
        assert!(made.rules().is_none() && made.met().is_none(), "no rows: no rules");
        made.and(&a);
        made.and(&rules("Int64"));
        assert!(made.rules().is_some_and(|t| crate::rules::Table::same(&t, &a)), "one set, made twice");
        made.and(&b);
        assert!(made.rules().is_none(), "another set: checked again at COMMIT");
        made.and(&a);
        assert!(made.rules().is_none(), "mixed stays mixed");
        // (the ids every statement's rows met: only those all of them did, mixed or not)
        let ids = |m: &MadeFor| m.met().map(|ids| ids.join(","));
        let with = |ids: &[&str]| {
            let mut t = (*a).clone();
            t.expect = ids.iter().map(|id| crate::table_record::Expect { name: id.to_string(), check: "a > 0".into(), on: crate::table_record::OnViolation::Keep, id: id.to_string() }).collect();
            Arc::new(t)
        };
        let mut made = MadeFor::default();
        made.and(&with(&["e1", "e2"]));
        assert_eq!(ids(&made), Some("e1,e2".into()));
        made.and(&with(&["e2", "e3"]));
        assert_eq!(ids(&made), Some("e2".into()), "mixed: the one both met");
        made.and(&with(&["e3"]));
        assert_eq!(ids(&made), Some("".into()), "none all of them met");
        // (a rule added since, which the rows so far were checked against as it was: they met it too)
        let mut made = MadeFor::default();
        made.meets("k");
        assert_eq!(ids(&made), None, "no rows: none to have met it");
        made.and(&with(&["e1"]));
        made.meets("k");
        made.and(&with(&["e1", "k"]));
        assert_eq!(ids(&made), Some("e1,k".into()));
    }

    /// A statement still running when another of its transaction fails (an older one whose lock wait it took over, as when
    /// its client sent it again) keeps no rows: it is refused with 25P02 where its rows would be kept.
    #[test]
    fn a_statement_keeps_no_rows_in_a_transaction_that_failed_while_it_ran() {
        let at = std::sync::Arc::new(crate::temp::Sessions::default());
        let txn = Txn {
            id: "t".into(), job: None, again: false, lake: std::sync::Weak::new(), level: Level::Committed, read_only: false, snapshot: 0, ran: false, leader: None,
            protocol: false, locked: false, state: State::Open, tables: BTreeMap::new(), by_key: BTreeMap::new(), uniques: BTreeMap::new(), turned: 0, reads: BTreeMap::new(),
            marks: vec![], part: 0, kept: Kept::default(), staged: vec![], failed: None, used: Instant::now(), idle: Idle::of(&at, "ann~t"), busy: 0, next: -1, by: None, owed: Owed::default(), alone: false, implicit: None, inserted: 0, waits: Waits::default(), aside: None,
        };
        at.book.lock().unwrap().txns.insert("ann~t".into(), txn);
        let here = Some(crate::temp::Named::new("ann~t".into(), at.clone()));
        let stored = Arc::new(TableMeta::with_columns(vec![("a".into(), "Int64".into())]));
        let rules = stored.rules().expect("rules");
        let kept = || crate::temp::SESSION.sync_scope(here.clone(), || keep("held", &stored, vec![], vec![], &rules, 0, None, "t"));
        assert!(kept().is_ok(), "an open transaction keeps a statement's rows");
        crate::temp::SESSION.sync_scope(here.clone(), || failed("lock on held: its place ended without a grant"));
        let refused = kept().expect_err("a failed one keeps none");
        assert_eq!(crate::codes::of(&refused), "25P02");
        assert!(refused.to_string().contains("lock on held"), "{refused}");
    }

    #[test]
    fn begin_takes_its_modes_and_refuses_what_is_not_built() {
        assert_eq!(crate::text::control("BEGIN ISOLATION LEVEL REPEATABLE READ"), Some("BEGIN"));
        assert_eq!(crate::text::control("START TRANSACTION READ ONLY"), Some("BEGIN"));
        assert_eq!(crate::text::control("BEGIN READ ONLY, NOT DEFERRABLE"), Some("BEGIN"));
        assert_eq!(crate::text::control("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"), None, "SET TRANSACTION is set.rs's");
        let modes = begin_modes("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").expect("parses");
        assert_eq!(plan(&modes).expect("plans"), (Some(Level::Repeatable), Some(true)));
        assert_eq!(plan(&begin_modes("BEGIN").expect("parses")).expect("plans"), (None, None));
        // (SQL Server's BEGIN TRAN [name]: a transaction with no modes, as BEGIN TRANSACTION is)
        assert_eq!(crate::text::control("BEGIN TRAN"), Some("BEGIN"));
        assert_eq!(crate::text::control("begin tran sales"), Some("BEGIN"));
        assert_eq!(plan(&begin_modes("BEGIN TRAN sales").expect("parses")).expect("plans"), (None, None));
        assert_eq!(plan(&begin_modes("BEGIN TRAN; ").expect("parses")).expect("plans"), (None, None));
        // (SQL Server's COMMIT TRAN [name] is a COMMIT; ROLLBACK TRAN with no name a ROLLBACK, a named one is no control word)
        assert_eq!(crate::text::control("COMMIT TRAN"), Some("COMMIT"));
        assert_eq!(crate::text::control("commit transaction sales;"), Some("COMMIT"));
        assert_eq!(crate::text::control("ROLLBACK TRAN"), Some("ROLLBACK"));
        assert_eq!(crate::text::control("ROLLBACK TRAN sp"), None);
        let serializable = plan(&begin_modes("BEGIN ISOLATION LEVEL SERIALIZABLE").expect("parses"));
        assert!(serializable.is_err_and(|e| crate::codes::of(&e) == "0A000"));
    }

    #[test]
    fn writes_are_named_and_reads_are_not() {
        assert_eq!(write_word("UPDATE t SET x = 1").as_deref(), Some("UPDATE"));
        assert_eq!(write_word("CREATE TABLE t (a INT)").as_deref(), Some("CREATE TABLE"));
        assert_eq!(write_word("COPY t FROM STDIN").as_deref(), Some("COPY FROM"));
        assert_eq!(write_word("COPY (SELECT 1) TO STDOUT"), None);
        assert_eq!(write_word("SELECT 1"), None);
        // (a comment in front, or a WITH: the write is still named, so READ ONLY refuses it)
        assert_eq!(write_word("/* c */ INSERT INTO t VALUES (1)").as_deref(), Some("INSERT"));
        assert_eq!(write_word("WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM x").as_deref(), Some("INSERT"));
        assert_eq!(write_word("WITH x AS (SELECT 1 AS a) SELECT a FROM x"), None);
    }

    #[test]
    fn a_comment_before_a_control_word_is_skipped() {
        // (dbt sends `/* {"app": "dbt"} */ commit;`; a `--` comment ends at its newline)
        assert_eq!(crate::text::control("/* {\"app\": \"dbt\"} */ commit;"), Some("COMMIT"));
        assert_eq!(crate::text::control("-- c\nBEGIN"), Some("BEGIN"));
        assert_eq!(crate::text::control("/* c */ START TRANSACTION READ ONLY"), Some("BEGIN"));
        assert_eq!(crate::text::control("-- c\nROLLBACK"), Some("ROLLBACK"));
        assert_eq!(crate::text::control("/* c */ SELECT 1"), None);
        // (one between its words or after them is none of them either: `COMMIT -- done` commits)
        assert_eq!(crate::text::control("COMMIT -- done"), Some("COMMIT"));
        assert_eq!(crate::text::control("BEGIN /* a load */ READ ONLY"), Some("BEGIN"));
        assert_eq!(crate::text::control("ROLLBACK --c\nTO a"), Some("ROLLBACK TO"));
        assert_eq!(crate::text::control("BEGIN -- a block\nINSERT INTO t VALUES (1); END"), None);
    }

    #[test]
    fn an_end_may_begin_the_next_transaction() {
        for sql in ["COMMIT AND CHAIN", "end and chain;", "COMMIT WORK AND CHAIN", "/* c */ COMMIT TRANSACTION AND /* on */ CHAIN"] {
            assert_eq!(crate::text::control(sql), Some("COMMIT AND CHAIN"), "{sql}");
        }
        for sql in ["ROLLBACK AND CHAIN", "ABORT AND CHAIN", "rollback transaction and chain"] {
            assert_eq!(crate::text::control(sql), Some("ROLLBACK AND CHAIN"), "{sql}");
        }
        assert_eq!(crate::text::control("COMMIT AND NO CHAIN"), Some("COMMIT"));
        assert_eq!(crate::text::control("ROLLBACK WORK AND NO CHAIN"), Some("ROLLBACK"));
        for sql in ["COMMIT AND", "COMMIT AND CHAIN NOW", "COMMIT PREPARED 'x'", "ROLLBACK PREPARED 'x'", "COMMIT now"] {
            assert_eq!(crate::text::control(sql), None, "{sql}: refused, never answered as done");
        }
    }

    /// The words of a lock clause in a bulk INSERT's data are none; where anything but a string may hold a quote, they may be.
    #[test]
    fn a_long_texts_strings_lock_nothing() {
        let rows = |data: &str, after: &str| format!("INSERT INTO t VALUES {}{after}", vec![format!("(1, '{data}')"); 400].join(", "));
        for data in ["wait for update", "it''s for update", "''for share''", "''"] {
            assert!(!may_lock(&rows(data, "")), "{data}");
            assert!(may_lock(&rows(data, " RETURNING (SELECT 1 FROM t FOR UPDATE)")), "{data}");
        }
        for after in [" -- don't\n FOR UPDATE", " /* don't */ FOR UPDATE", " RETURNING \"don't\" FOR UPDATE", " RETURNING E'don\\'t' FOR UPDATE", " RETURNING $$don't$$ FOR UPDATE"] {
            assert!(may_lock(&rows("x", after)), "{after}");
        }
    }

    #[test]
    fn a_locking_read_says_the_tables_whose_rows_it_locks() {
        let lock = |sql: &str| -> Result<Option<Query>> {
            let stmt = Parser::parse_sql(&GenericDialect {}, sql)?.pop().expect("a statement");
            Ok(lock_clause(&stmt)?.cloned())
        };
        assert!(lock("SELECT * FROM t WHERE a = 1").expect("parses").is_none(), "a plain read takes no lock");
        assert!(lock("SELECT * FROM t WHERE a = 1 FOR UPDATE").expect("parses").is_some());
        assert!(lock("SELECT * FROM t FOR UPDATE NOWAIT").expect("parses").is_some());
        assert!(lock("SELECT * FROM t FOR UPDATE SKIP LOCKED").expect("parses").is_some());
        for taken_apart in ["SELECT * FROM (SELECT * FROM t FOR UPDATE) s", "WITH s AS (SELECT 1) SELECT * FROM t FOR UPDATE", "DELETE FROM t WHERE a IN (SELECT a FROM t FOR UPDATE)"] {
            assert!(lock(taken_apart).expect("parses").is_none(), "{taken_apart}: `with_writes` takes it apart");
            assert!(crate::with_writes::of(taken_apart).is_some(), "{taken_apart}");
        }
        let view = lock("CREATE VIEW v AS SELECT * FROM t FOR UPDATE");
        assert!(view.is_err_and(|e| crate::codes::of(&e) == "0A000"), "a view's query locks nothing: refused by name");
        let tables = |sql: &str| {
            let q = lock(sql).expect("parses").expect("it locks");
            let said = |Named { table, known, .. }: Named| match ObjectName::from(known).to_string() {
                known if known.is_empty() => table.to_string(),
                known => format!("{table} as {known}"),
            };
            locked_tables(&q).map(|t| t.into_iter().map(said).collect::<Vec<_>>().join(", ")).map_err(|e| crate::codes::of(&e))
        };
        for (sql, locks) in [
            ("SELECT k FROM t AS x WHERE a > 1 LIMIT 2 FOR UPDATE", Ok("t")), // (alone, its columns need no name before them)
            ("SELECT * FROM a JOIN b ON a.x = b.x FOR UPDATE", Ok("a as a, b as b")),
            ("SELECT * FROM a, s.b AS c WHERE a.x = c.x FOR UPDATE", Ok("a as a, s.b as c")),
            ("SELECT * FROM (a JOIN b ON a.x = b.x) LEFT JOIN c ON c.x = b.x FOR UPDATE OF b", Ok("b as b")),
            ("SELECT * FROM a JOIN b ON a.x = b.x FOR UPDATE OF b FOR SHARE OF a", Ok("a as a, b as b")),
            ("SELECT * FROM a JOIN generate_series(1, 3) g ON a.x = g FOR UPDATE", Ok("a as a")),
            ("SELECT * FROM a JOIN (SELECT max(x) AS x FROM b) m ON a.x = m.x FOR UPDATE OF a", Ok("a as a")),
            ("SELECT * FROM a JOIN (SELECT max(x) AS x FROM b) m ON a.x = m.x FOR UPDATE", Err("0A000")),
            ("SELECT * FROM a JOIN generate_series(1, 3) g ON a.x = g FOR UPDATE OF g", Err("0A000")),
            // (two of one name, each by its schema; Postgres's `OF t` is the first)
            ("SELECT * FROM s.t JOIN t ON s.t.x = public.t.x FOR UPDATE", Ok("s.t as s.t, t as public.t")),
            ("SELECT * FROM s.t, t AS u, r.t FOR UPDATE OF t", Ok("s.t as s.t")),
            ("SELECT * FROM s.t JOIN u AS t ON true FOR UPDATE", Ok("s.t as t, u as t")),
            ("SELECT * FROM \"A\" JOIN a ON true FOR UPDATE OF \"A\"", Ok("\"A\" as \"A\"")),
            ("SELECT * FROM a AS b FOR UPDATE OF a", Err("42P01")),
            ("SELECT * FROM a FOR UPDATE OF \"A\"", Err("42P01")),
            ("SELECT * FROM s.a FOR UPDATE OF s.a", Err("42601")),
            ("SELECT x FROM a GROUP BY x FOR UPDATE", Err("0A000")),
            ("SELECT DISTINCT x FROM a FOR UPDATE", Err("0A000")),
            ("SELECT x FROM a UNION ALL SELECT x FROM b FOR UPDATE", Err("0A000")),
        ] {
            assert_eq!(tables(sql), locks.map(String::from).map_err(|e| e.into()), "{sql}");
        }
        assert!(lock("PREPARE s AS SELECT * FROM t WHERE a = $1 FOR UPDATE").expect("prepared").is_none(), "a PREPARE locks nothing: its EXECUTE does");
    }

    #[test]
    fn an_unlocked_read_keeps_its_floor_for_a_key_locked_later() {
        // (H2: a transaction changed rows unlocked at 5, k among them, then locked k at 9: k's point is 5, so a change at 7
        // refuses. A row it didn't change was read at 9 alone)
        let key = |k: &str| vec![k.to_string()];
        let mut by = ByKey { key: key("id"), ..Default::default() };
        by.live.insert("k".into(), 1);
        by.gone.insert("moved".into());
        let mut r = Reads { floor: Some(5), ..Default::default() };
        note(&mut r, Some(vec![key("k"), key("moved"), key("other")]), 9, None, Some(&by));
        assert_eq!([r.keys[&key("k")], r.keys[&key("moved")], r.keys[&key("other")]], [5, 5, 9]);
        // (a table without a key: the row's id is among those it took away)
        let old = RecordBatch::try_from_iter([(crate::text::ROW_ID, Arc::new(Int64Array::from(vec![7])) as ArrayRef)]).unwrap();
        let c = Changes { old: vec![old], ..Default::default() };
        let mut r = Reads { floor: Some(5), ..Default::default() };
        note(&mut r, Some(vec![key("7"), key("8")]), 9, Some(&c), None);
        assert_eq!([r.keys[&key("7")], r.keys[&key("8")]], [5, 9]);
        let mut fresh = Reads::default();
        note(&mut fresh, Some(vec![key("k")]), 9, None, Some(&by));
        assert_eq!(fresh.keys[&key("k")], 9, "without an unlocked read, the grant is the point");
    }

    #[test]
    fn an_on_key_is_never_a_row_ids() {
        // (an INSERT … ON CONFLICT's key is ON, then a column and its value: a row id's key is one part, and a keyed table's
        // key is its key's, which may be of three texts, the first of them ON)
        let texts = |k: &[&str]| k.iter().map(|k| k.to_string()).collect::<Vec<_>>();
        let (append, mut keyed) = (TableMeta::default(), TableMeta::default());
        keyed.key = texts(&["state", "city", "zip"]);
        let key = on_key(&append, &texts(&["id"]), &texts(&["5"]));
        assert_eq!(key, ["ON", "id", "5"]);
        assert!(is_on(&append, &key) && !is_on(&append, &texts(&["5"])));
        assert!(!is_on(&keyed, &texts(&["ON", "Toronto", "M4B"])), "a row of Ontario's");
        let key = on_key(&keyed, &texts(&["u", "a"]), &texts(&["1", "2"]));
        assert_eq!((is_on(&keyed, &key), &key[1..]), (true, &texts(&["a", "2", "u", "1"])[..]), "by its columns' names, in whichever order they are said");
    }
}
