//! Advisory locks: Postgres's `pg_advisory_lock` and its kin, a lock on a number the application chooses (Rails' migrations,
//! Prisma, Flyway and golang-migrate take one before their first statement). A lock is held by a session, until it lets go or
//! the session ends, or by its transaction, until the transaction ends; it is taken over every node of the lake. The lake's
//! leader keeps it in memory, as it keeps row locks (`locks.rs`), under an owner of its own (`One`'s place), and the holder
//! renews it every third of a lease (`temp::reap`).
//!
//! It is lost, without its session knowing, if the leader restarts, or if the node can't reach the leader for a lease (60 s):
//! nothing of it is written down. No COMMIT checks it, as one does for a row's, so a transaction that held one when it was
//! lost still commits. A loop through a session-level lock and a transaction's rows isn't seen (their parties differ):
//! `lock_timeout` ends such a wait (55P03). A COMMIT on another node than the leader tells it that its locks are free without
//! waiting for its answer, so a `pg_try_advisory_lock` in the same moment may still find one held; a wait only waits it out.
use crate::locks::Place;
use crate::store::Lake;
use crate::temp::Named;
use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, AsArray, BooleanArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, Result as DfResult};
use datafusion::logical_expr::{async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl}, ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// The advisory locks of a session.
#[derive(Default)]
pub struct Held {
    name: String,                        // the party of its session-level locks: a uuid, made at its first take
    asking: Arc<tokio::sync::Mutex<()>>, // one take at a time, as a Postgres session runs one statement at a time (two HTTP requests may name one session)
    locks: BTreeMap<String, One>,        // by the lock's name
}

/// One lock: its place at the leader (it is let go of when dropped), its session-level takes, and whether a transaction has it.
struct One {
    place: Option<Place>,
    session: u32,
    txn: bool,
}

impl Drop for One {
    fn drop(&mut self) {
        if let Some(p) = self.place.take() {
            crate::locks::release_place(p);
        }
    }
}

impl One {
    /// Let go of, the leader's answer waited for. (Cancelled or failed, the drop tells the leader again.)
    async fn let_go(mut self) {
        if let Some(p) = self.place.clone() {
            if crate::locks::let_go(p).await.is_ok() {
                self.place = None;
            }
        }
    }

    fn more(&mut self, level: Level) {
        match level {
            Level::Session => self.session += 1,
            Level::Txn => self.txn = true,
        }
    }
}

/// Whether a take is the session's (`pg_advisory_lock`) or its transaction's (`pg_advisory_xact_lock`).
#[derive(Clone, Copy, PartialEq)]
enum Level {
    Session,
    Txn,
}

impl Held {
    pub fn is_empty(&self) -> bool { self.locks.is_empty() }

    /// The places of the locks held, for their leases to be renewed (`temp::reap`).
    pub fn places(&self) -> Vec<Place> { self.locks.values().filter_map(|one| one.place.clone()).collect() }

    /// Drops every lock: each one's place is let go of (`locks::release_all`, a node that stops).
    pub fn clear(&mut self) { self.locks.clear() }

    /// The session's party and its take lock, made here at its first take.
    fn party(&mut self) -> (String, Arc<tokio::sync::Mutex<()>>) {
        if self.name.is_empty() {
            self.name = uuid::Uuid::new_v4().to_string();
        }
        (self.name.clone(), self.asking.clone())
    }

    /// The session's transaction ended: its transaction-level locks go, and those it also took for the session stay.
    pub fn over(&mut self) {
        self.locks.retain(|_, one| {
            one.txn = false;
            one.session > 0
        });
    }

    /// One session-level take of `key` let go: None if the session has none; else whether the lock is gone with it (its place
    /// is then let go of, by the caller).
    fn fewer(&mut self, key: &str) -> Option<Option<One>> {
        let one = self.locks.get_mut(key).filter(|one| one.session > 0)?;
        one.session -= 1;
        if one.session == 0 && !one.txn {
            return Some(self.locks.remove(key));
        }
        Some(None)
    }

    /// `pg_advisory_unlock_all`: every session-level take goes. The locks that a transaction also holds stay; the others are
    /// returned, for the caller to let go of.
    fn none(&mut self) -> Vec<One> {
        for one in self.locks.values_mut() {
            one.session = 0;
        }
        let free: Vec<String> = self.locks.iter().filter(|(_, one)| !one.txn).map(|(k, _)| k.clone()).collect();
        free.iter().filter_map(|k| self.locks.remove(k)).collect()
    }
}

/// A lock's name in the lake's table of locks: the parts of its number apart by a comma, so `(0, 5)` is not `5`.
fn lock_key(k: &str) -> String { format!("{sep}advisory{sep}{k}", sep = crate::txn::KEY_SEP) } // (no table's name starts with KEY_SEP)

/// The function that takes or lets go of advisory locks: one `Advisory` per name, registered for each session (`register`).
#[derive(Debug)]
struct Advisory {
    lake: Arc<Lake>,
    session: Option<Named>,
    locked: bool, // for a change under the lake's lock (`views::LOCKED`), which no lock may be waited for behind, and whose session isn't the caller's where a follower sent it
    kind: Kind,
    signature: Signature,
}

/// The advisory functions: each its own kind, with its own name and answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Lock,
    TryLock,
    Unlock,
    UnlockAll,
    XactLock,
    TryXactLock,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Lock => "pg_advisory_lock",
            Kind::TryLock => "pg_try_advisory_lock",
            Kind::Unlock => "pg_advisory_unlock",
            Kind::UnlockAll => "pg_advisory_unlock_all",
            Kind::XactLock => "pg_advisory_xact_lock",
            Kind::TryXactLock => "pg_try_advisory_xact_lock",
        }
    }
}

impl PartialEq for Advisory {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.lake, &other.lake) && self.kind == other.kind }
}
impl Eq for Advisory {}
impl std::hash::Hash for Advisory {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) { self.name().hash(h) }
}

impl ScalarUDFImpl for Advisory {
    fn name(&self) -> &str { self.kind.name() }
    fn signature(&self) -> &Signature { &self.signature }
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.kind {
            Kind::TryLock | Kind::Unlock | Kind::TryXactLock => DataType::Boolean,
            Kind::Lock | Kind::UnlockAll | Kind::XactLock => DataType::Utf8, // (void: an empty text)
        })
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> { exec_err!("{} is asynchronous", self.name()) }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for Advisory {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if self.locked {
            let why = format!("{} can't be called inside this UPDATE, DELETE or MERGE, which has its lake to itself as it runs: call it in a SELECT of its own first", self.name());
            return Err(crate::codes::for_datafusion(crate::codes::coded("0A000", why)));
        }
        let rows = args.number_rows;
        let Some(session) = crate::temp::here().or(self.session.clone()) else {
            if self.kind == Kind::UnlockAll {
                return Ok(ColumnarValue::Array(Arc::new(StringArray::from(vec![""; rows])))); // (a pool's reset of a connection with none: as today)
            }
            return exec_err!("{} is a session's: a Postgres connection's, or a client's (x-pondra-session)", self.name());
        };
        let keys: Vec<Option<String>> = if self.kind == Kind::UnlockAll { vec![Some(String::new()); rows] } else { names(&args)? };
        let out = crate::temp::SESSION.scope(Some(session.clone()), answers(&self.lake, &session, self.kind, &keys)).await.map_err(crate::codes::for_datafusion)?;
        Ok(match self.kind {
            Kind::TryLock | Kind::Unlock | Kind::TryXactLock => ColumnarValue::Array(Arc::new(BooleanArray::from(out))),
            Kind::Lock | Kind::UnlockAll | Kind::XactLock => ColumnarValue::Array(Arc::new(StringArray::from(out.iter().map(|v| v.map(|_| "")).collect::<Vec<_>>()))),
        })
    }
}

/// Each row's lock name, or None where an argument is NULL: a bigint, or two ints (cast so, as Postgres's signatures have them).
fn names(args: &ScalarFunctionArgs) -> DfResult<Vec<Option<String>>> {
    let t = if args.args.len() == 1 { DataType::Int64 } else { DataType::Int32 };
    let mut cols = vec![];
    for a in &args.args {
        let c = crate::casts::into(&a.to_array(args.number_rows)?, &t)?;
        cols.push(datafusion::arrow::compute::cast(&c, &DataType::Utf8)?);
    }
    Ok((0..args.number_rows)
        .map(|i| {
            let parts: Option<Vec<String>> = cols.iter().map(|c| (!c.is_null(i)).then(|| c.as_string::<i32>().value(i).to_string())).collect();
            parts.map(|p| lock_key(&p.join(",")))
        })
        .collect())
}

/// What each row's call answers, in the session `n`: its lock taken or let go. None for a row whose argument is NULL.
async fn answers(lake: &Arc<Lake>, n: &Named, kind: Kind, keys: &[Option<String>]) -> Result<Vec<Option<bool>>> {
    let mut out = vec![];
    for key in keys {
        let Some(key) = key else {
            out.push(None);
            continue;
        };
        out.push(Some(match kind {
            Kind::Lock | Kind::XactLock | Kind::TryLock | Kind::TryXactLock => {
                let level = if matches!(kind, Kind::XactLock | Kind::TryXactLock) { Level::Txn } else { Level::Session };
                let wait = if matches!(kind, Kind::Lock | Kind::XactLock) { crate::locks::lock_wait() } else { Some(Duration::ZERO) }; // (a try never waits)
                match take(lake, n, key, level, wait).await {
                    Err(e) if matches!(kind, Kind::TryLock | Kind::TryXactLock) && crate::codes::of(&e) == "55P03" => false,
                    other => other.map(|()| true)?,
                }
            }
            Kind::Unlock => {
                let held = unlock(n, key).await;
                if !held {
                    crate::routines::heard(crate::answer::Notice::warning("you don't own a lock of type ExclusiveLock"));
                }
                held
            }
            Kind::UnlockAll => {
                for one in n.at.advisory(&n.name, Held::none).unwrap_or_default() {
                    one.let_go().await;
                }
                true
            }
        }));
    }
    Ok(out)
}

/// Takes `key` at `level` for session `n`. A lock the session has is counted again at once; else it is asked of the lake's
/// leader (`locks::ask_at`), with the owner of its own, which is kept as the lock's place (`One`) before the wait, so one that
/// fails or is cancelled lets go.
async fn take(lake: &Arc<Lake>, n: &Named, key: &str, level: Level, wait: Option<Duration>) -> Result<()> {
    let (name, asking) = n.at.with(&n.name, false, |x| Ok(x.advisory.party()))?; // (makes the session where it wasn't kept yet)
    let _turn = crate::app::rests(asking.lock()).await;
    let had = n.at.advisory(&n.name, |x| x.locks.get_mut(key).map(|one| one.more(level)).is_some()).unwrap_or(false);
    if !had {
        let leader = crate::locks::leader_at(lake)?;
        let party = match level {
            Level::Txn => crate::txn::id(),
            Level::Session => None,
        }
        .unwrap_or(name); // (a transaction's: a loop with its row locks is seen, 40P01)
        let owner = format!("{party}/{}", uuid::Uuid::new_v4().simple());
        let mut one = One { place: Some((Arc::downgrade(lake), leader.clone(), owner.clone())), session: 0, txn: false }; // (before the wait: one that fails or is cancelled lets go)
        // (`rests`: a wait keeps none of the node's query turns, or sixteen waiters would keep the holder's own unlock out)
        crate::app::rests(crate::locks::ask_at(lake, leader.as_ref().map(|(a, _)| a.as_str()), crate::locks::Req::take(&owner, &[key.to_string()], wait, None))).await?;
        one.more(level);
        n.at.advisory(&n.name, |x| x.locks.insert(key.to_string(), one)).context("the session ended while it waited for the lock")?; // (ended: `one` goes with the closure)
    }
    // (counted first, marked second: a COMMIT between the two leaves nothing marked, and so nothing held. A lone statement
    // over HTTP is in no block: its lock would end with it, so it goes now)
    if level == Level::Txn && !crate::txn::advisory(n) {
        n.at.advisory(&n.name, Held::over);
    }
    crate::app::goes_on().await
}

/// Lets one of session `n`'s session-level takes of `key` go. False if it holds none (one only its transaction holds counts as none).
async fn unlock(n: &Named, key: &str) -> bool {
    match n.at.advisory(&n.name, |x| x.fewer(key)).flatten() {
        None => false,
        Some(gone) => {
            if let Some(one) = gone {
                one.let_go().await;
            }
            true
        }
    }
}

/// Does `sql` call an advisory lock's function? Such a statement is this session's and this node's (`here_only_why`).
pub fn calls(sql: &str) -> bool {
    static WORDS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?i)\bpg_(try_)?advisory_\w+\s*\(").expect("a regex"));
    crate::text::contains_ci(sql, "advisory") && WORDS.is_match(sql)
}

/// The advisory functions, for a session's context: `Kind`s, each with the arguments it takes.
pub fn register(ctx: &SessionContext, lake: Arc<Lake>) {
    let (session, locked) = (crate::temp::here(), crate::views::LOCKED.try_with(|l| *l).unwrap_or(false));
    for kind in [Kind::Lock, Kind::TryLock, Kind::Unlock, Kind::UnlockAll, Kind::XactLock, Kind::TryXactLock] {
        let signature = if kind == Kind::UnlockAll {
            Signature::nullary(Volatility::Volatile)
        } else {
            Signature::one_of(vec![TypeSignature::Any(1), TypeSignature::Any(2)], Volatility::Volatile) // (one bigint, or two ints: no count to check by hand)
        };
        ctx.register_udf(AsyncScalarUDF::new(Arc::new(Advisory { lake: lake.clone(), session: session.clone(), locked, kind, signature })).into_scalar_udf());
    }
}
