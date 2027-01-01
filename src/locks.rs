//! Row locks, kept by the leader (ADR-067 §3–§7). A transaction's write locks the rows it changes;
//! a write that finds a row held waits, first come first served, until its holder commits or ends.
//! `LOCK TABLE` locks a table's name the same way (`txn::lock_tables`), which only another LOCK asks for.
//! An autocommitted write registers as appending to its table once its locks are its own (`take`'s
//! `flight`), and a writer that changes rows under the lake's lock closes the table first (`close`,
//! the gate): the appends in flight land before it reads the rows, and no new one enters until it commits.
//! A COMMIT that holds the lock of each row it writes closes none (`holds`, ADR-183).
//!
//! The leader keeps them in memory, one table per lake, and nothing about them is written down: a
//! leader that takes over starts with none. A commit still checks what it changed (`txn::commit_here`),
//! so a lock lost to a lapsed lease (a holder silent for `PONDRA_LOCK_LEASE_SECS`) can only refuse a
//! commit, never lose an update. An autocommitted write's rows go into the log only while its locks last, which they do
//! from there until the commit is in, however long the bucket takes (`lands`): without them they are worked out again.
//!
//! Each transaction waits for one lock at a time, so the waits form chains. A wait that would close a
//! loop is refused at once (40P01). A `lock_timeout` bounds a wait (55P03). The table itself is sync
//! code (`Table`), so its rules are unit-tested without a runtime; `take` and `wait_for` are its async
//! doors. The writers' side (`passes`, `take_on`, `Hold`, `close`) is at the end of this file.
use crate::codes::coded;
use crate::node_state::NodeState;
use crate::store::{Lake, TableMeta};
use crate::txn::{Keys, Reads};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use crate::clock::Instant;
use std::time::Duration;
use tokio::sync::{oneshot, Notify};

/// How often a waiter looks again at its lock: a lapsed lease gives way within this.
const TICK: Duration = Duration::from_millis(50);

/// How much longer than a `lock_timeout` a follower waits for the leader's answer before it asks again.
const MARGIN: Duration = Duration::from_secs(2);

/// How long the locks of rows on their way into the log last (`Table::lands`): longer than any commit takes, whose end says that they are in.
const LANDS: Duration = Duration::from_secs(365 * 24 * 3600);

/// Most row locks one write takes (more than this, its rows go through the leader's change path, ADR-067 §3).
pub const LOCK_MAX: usize = 10_000;

/// An autocommitted UPDATE or DELETE changes more rows than row locks are taken for (`LOCK_MAX`). Worked out from a read point
/// with no lock on them, its rows overwrote what others committed to them meanwhile, so nothing of it is written here: its
/// table's leader carries it out (`write::by_leader`, `change::run`), under the lake's lock (ADR-067 §3, invariant 551).
#[derive(Debug)]
pub struct Wide;

impl std::fmt::Display for Wide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "it changes more than {LOCK_MAX} rows, more than row locks are taken for") }
}

impl std::error::Error for Wide {}

/// One lock: who holds it (its lease is its owner's: `Table::leases`), and who waits for it, in order.
#[derive(Default)]
struct Lock {
    holder: Option<String>,
    queue: VecDeque<Waiter>,
}

/// A place in a lock's queue: its owner, the token that names this place (a retry of the same owner has
/// another one), and the channel that grants it.
struct Waiter {
    owner: String,
    token: u64,
    grant: oneshot::Sender<()>,
}

/// Whose an owner is: an advisory lock's is `{its transaction's id, or its session's name}/{a uuid}` (`advisory.rs`), as each has
/// an owner of its own; any other owner is its own party. A loop of waits is one of parties.
fn party(owner: &str) -> &str { owner.split_once('/').map_or(owner, |(p, _)| p) }

/// One lake's locks. Each owner (a transaction, or an autocommitted write) has one lease: its locks last while
/// it asks or is renewed, and a lapsed one gives its keys to the next in line. An owner that let its locks go
/// is refused for a lease's time, so a request still on its way can't take them back.
pub struct Table {
    lease: Duration,
    locks: HashMap<String, Lock>,
    held: HashMap<String, HashMap<String, u32>>, // owner → the keys it holds, each with the part of its transaction that took it
    parts: HashMap<String, u32>,            // owner → the part it is in (`Req::part`; none: 0)
    leases: HashMap<String, Instant>,       // owner → until when its locks last
    ended: HashMap<String, Instant>,        // owner → until when it is refused: it let its locks go
    waiting: HashMap<String, (String, u64)>, // owner → the key it waits for, and its place's token
    aside: HashMap<String, String>, // party → its owner with a name of its own that waits (read through waiting, so an old one says nothing)
    flying: HashMap<String, HashSet<String>>, // table → the owners appending to it, past their row locks (`enter`)
    closed: HashMap<String, BTreeSet<u64>>, // table → the writers closing it (`close`), numbered as they came: no new appender enters
    at_gate: HashMap<String, Vec<AtGate>>,  // table → who waits to append to it while it is closed
    outside: HashSet<String>,               // the owners a closed table keeps out (`enter`): none has read the rows it holds yet
    left: Arc<Notify>, // (told as an appender leaves, or a closer opens: who waits to close looks again)
    tokens: u64,
    swept: Instant,
}

/// An appender that found its table closed: the number it came by (`Table::tokens`, as the closers' are), and what tells it that it is in.
struct AtGate {
    owner: String,
    came: u64,
    let_in: oneshot::Sender<()>,
}

/// The answer to asking for a lock.
pub enum Ask {
    Granted,
    Deadlock,
    Wait(oneshot::Receiver<()>, u64),
    Ended,
}

impl Table {
    pub fn new(lease: Duration) -> Self {
        Table {
            lease,
            locks: HashMap::new(),
            held: HashMap::new(),
            parts: HashMap::new(),
            leases: HashMap::new(),
            ended: HashMap::new(),
            waiting: HashMap::new(),
            aside: HashMap::new(),
            flying: HashMap::new(),
            closed: HashMap::new(),
            at_gate: HashMap::new(),
            outside: HashSet::new(),
            left: Arc::default(),
            tokens: 0,
            swept: Instant::now(),
        }
    }

    /// `owner` asks for `key` at `now`: granted, refused (its wait would close a loop, or it let its locks go), or
    /// queued behind the holder and the waiters ahead of it. Asking renews its lease. A place it already has (a
    /// retry after its request timed out, or another statement of its transaction: a client that sent one again, or two
    /// at once) is replaced, never doubled. The older wait fails, and with it its transaction (`txn::failed`): it may have
    /// written rows before it waited, so only its end keeps the transaction whole.
    pub fn ask(&mut self, owner: &str, key: &str, now: Instant) -> Ask {
        if self.is_ended(owner, now) {
            return Ask::Ended;
        }
        self.renew(owner, now);
        self.unwait(owner, now); // (before `settle`: the place it gives up is granted to no one)
        self.settle(key, now);
        if self.holds(key, owner) {
            return Ask::Granted;
        }
        if self.locks.get(key).is_none_or(|l| l.holder.is_none()) {
            self.grant(owner, key, now);
            return Ask::Granted;
        }
        let blockers = self.ahead(key, owner, now);
        if self.loops(blockers, owner, now) {
            return Ask::Deadlock;
        }
        self.tokens += 1;
        let (token, (tx, rx)) = (self.tokens, oneshot::channel());
        self.locks.entry(key.to_string()).or_default().queue.push_back(Waiter { owner: owner.to_string(), token, grant: tx });
        self.waiting.insert(owner.to_string(), (key.to_string(), token));
        if party(owner) != owner {
            self.aside.insert(party(owner).to_string(), owner.to_string());
        }
        Ask::Wait(rx, token)
    }

    /// `owner` takes the first `want` of `keys`, in their order, that no other owner holds, and waits for none (`SKIP LOCKED`,
    /// ADR-166): the places among `keys` of those that are its own now. None: it let its locks go (`Ask::Ended`). Asking renews
    /// its lease, and gives up a place it has in a queue, as `ask` does.
    fn first_free(&mut self, owner: &str, keys: &[String], want: usize, now: Instant) -> Option<Vec<usize>> {
        if self.is_ended(owner, now) {
            return None;
        }
        self.renew(owner, now);
        self.unwait(owner, now);
        let mut got = vec![];
        for (i, key) in keys.iter().enumerate() {
            if got.len() == want {
                break;
            }
            self.settle(key, now);
            let free = self.locks.get(key).is_none_or(|l| l.holder.is_none());
            if free {
                self.grant(owner, key, now);
            }
            if free || self.holds(key, owner) {
                got.push(i);
            }
        }
        Some(got)
    }

    /// `owner`, a writer that has their table closed and holds none yet, takes all of `keys`, or none where another holds one of
    /// them: that key. One held by who waits for the table to open stays that one's, which reads its row once this commit is in.
    fn all_free(&mut self, owner: &str, keys: &[String], now: Instant) -> Option<String> {
        let mut free = vec![];
        for key in keys {
            self.settle(key, now);
            match self.locks.get(key).and_then(|l| l.holder.as_ref()) {
                None => free.push(key),
                Some(h) if self.outside.contains(h) => (),
                Some(_) => return Some(key.clone()),
            }
        }
        free.into_iter().for_each(|key| self.grant(owner, key, now));
        None
    }

    /// How many of `table`'s rows owners other than `owner` hold.
    fn others(&self, owner: &str, table: &str) -> usize {
        let of = |key: &str| key.strip_prefix(table).is_some_and(|rest| rest.starts_with(crate::txn::KEY_SEP));
        self.locks.iter().filter(|(key, l)| of(key) && l.holder.as_deref().is_some_and(|h| h != owner)).count()
    }

    /// `owner` lets go of every lock it holds, and of its place in any queue (its commit or end). It is refused
    /// for a lease's time after that.
    pub fn release(&mut self, owner: &str, now: Instant) {
        self.let_go(owner, now);
        self.ended.insert(owner.to_string(), now + self.lease);
    }

    /// `release` for an owner that asks once and never again (`writing`): nothing of it is kept.
    fn let_go(&mut self, owner: &str, now: Instant) {
        self.back_to(owner, 0, now);
        self.held.remove(owner);
        self.parts.remove(owner);
        self.leases.remove(owner);
        self.outside.remove(owner);
        self.unwait(owner, now); // (its transaction is over, so a wait it has fails)
        self.leave_all(owner);
    }

    /// `owner`'s next locks are of `part` of its transaction (`Req::part`). Its lease begins with it, as a `sweep` before its first lock
    /// is asked for forgets the part of one that has none.
    fn in_part(&mut self, owner: &str, part: u32, now: Instant) {
        match part {
            0 => self.parts.remove(owner),
            n => {
                self.renew(owner, now);
                self.parts.insert(owner.to_string(), n)
            }
        };
    }

    /// `owner` lets go of the locks it took in `part` of its transaction and after it (ADR-184). One it had before stays, asked for again
    /// since or not.
    fn back_to(&mut self, owner: &str, part: u32, now: Instant) {
        let Some(keys) = self.held.get_mut(owner) else { return };
        let gone: Vec<String> = keys.iter().filter(|(_, taken)| **taken >= part).map(|(key, _)| key.clone()).collect();
        for key in gone {
            self.held.get_mut(owner).and_then(|keys| keys.remove(&key));
            if let Some(lock) = self.locks.get_mut(&key).filter(|l| l.holder.as_deref() == Some(owner)) {
                lock.holder = None;
            }
            self.settle(&key, now);
        }
    }

    /// `owner` stops appending to `table` (`leave`), or to every table (`release`). A closer waiting for its append goes on.
    fn leave_all(&mut self, owner: &str) {
        self.flying.values_mut().for_each(|owners| {
            owners.remove(owner);
        });
        self.has_left();
    }

    /// An appender has left: a table with none left is forgotten, and the closers look again.
    fn has_left(&mut self) {
        self.flying.retain(|_, owners| !owners.is_empty());
        self.left.notify_waiters();
    }

    /// `owner` registers as appending to `table`, now that its row locks are its own (`take`). One already appending
    /// goes on; a new one waits while a writer has `table` closed (`close`), and `false` says so. Asking renews its lease.
    pub fn enter(&mut self, owner: &str, table: &str, now: Instant) -> bool {
        let appending = self.flying.get(table).is_some_and(|owners| owners.contains(owner));
        if !appending && self.closed.contains_key(table) {
            self.outside.insert(owner.to_string());
            return false;
        }
        self.outside.remove(owner);
        self.renew(owner, now);
        self.flying.entry(table.to_string()).or_default().insert(owner.to_string());
        true
    }

    /// `owner` stops appending to `table`: it is about to wait for a row lock (its wait must not hold up a closer), or its
    /// append is answered.
    pub fn leave(&mut self, owner: &str, table: &str) {
        if let Some(owners) = self.flying.get_mut(table) {
            owners.remove(owner);
        }
        self.has_left();
    }

    /// Does an owner with a lease that lasts append to `table`? A closer waits for it.
    fn appending(&self, table: &str, now: Instant) -> bool { self.flying.get(table).is_some_and(|owners| owners.iter().any(|o| self.leased(o, now))) }

    /// Is `owner` appending to `table`, its lease not run out? Then its locks last until its rows are in (`landed`).
    fn lands(&mut self, owner: &str, table: &str, now: Instant) -> bool {
        let lands = self.flying.get(table).is_some_and(|owners| owners.contains(owner)) && self.leased(owner, now);
        if lands {
            self.leases.insert(owner.to_string(), now + LANDS);
        }
        lands
    }

    /// The rows of `owner` are in, or never will be: its lease runs again. (One whose locks are gone has none.)
    fn landed(&mut self, owner: &str, now: Instant) {
        if let Some(until) = self.leases.get_mut(owner) {
            *until = now + self.lease;
        }
    }

    /// Does `owner`'s lease last?
    fn leased(&self, owner: &str, now: Instant) -> bool { self.leases.get(owner).is_some_and(|until| *until > now) }

    /// A place at `table`'s gate, which `enter` found closed: told once `owner` appends to it (`open`).
    fn wait_at_gate(&mut self, owner: &str, table: &str) -> oneshot::Receiver<()> {
        let (let_in, opened) = oneshot::channel();
        self.tokens += 1;
        self.at_gate.entry(table.to_string()).or_default().push(AtGate { owner: owner.to_string(), came: self.tokens, let_in });
        opened
    }

    /// One more writer closes `tables` to new appends (`close`), by the number it gets; `open` undoes it.
    fn close(&mut self, tables: &[String]) -> u64 {
        self.tokens += 1;
        for t in tables {
            self.closed.entry(t.clone()).or_default().insert(self.tokens);
        }
        self.tokens
    }

    /// Must closer `n` of `table` wait: for an append in flight, or an appender that came before it and hasn't been let in yet?
    fn busy(&self, table: &str, n: u64, now: Instant) -> bool {
        self.appending(table, now) || self.at_gate.get(table).is_some_and(|w| w.iter().any(|w| w.came < n && !w.let_in.is_closed()))
    }

    /// Closer `n` opens `table`: who came before every closer that is left enters now. COMMITs that overlap, each closing the table as
    /// the last one lands, would never leave it open to an appender else.
    fn open(&mut self, table: &str, n: u64, now: Instant) {
        let first = self.closed.get_mut(table).and_then(|closers| {
            closers.remove(&n);
            closers.first().copied()
        });
        if first.is_none() {
            self.closed.remove(table);
        }
        let (enter, wait): (Vec<_>, Vec<_>) = self.at_gate.remove(table).unwrap_or_default().into_iter().partition(|w| first.is_none_or(|n| w.came < n));
        if !wait.is_empty() {
            self.at_gate.insert(table.to_string(), wait);
        }
        for w in enter {
            if w.let_in.send(()).is_ok() {
                self.renew(&w.owner, now);
                self.outside.remove(&w.owner);
                self.flying.entry(table.to_string()).or_default().insert(w.owner);
            }
        }
        self.left.notify_waiters();
    }

    /// Does closer `n` come after another that has `table` closed still? Its appenders wait for that one, and so does it.
    fn after(&self, table: &str, n: u64) -> bool { self.closed.get(table).and_then(|closers| closers.first()).is_some_and(|first| *first < n) }

    fn is_ended(&self, owner: &str, now: Instant) -> bool {
        self.ended.get(owner).is_some_and(|until| *until > now)
    }

    /// The place `token` names stops waiting for `key` (a timeout, or its session ended while it waited).
    pub fn cancel(&mut self, key: &str, token: u64, now: Instant) {
        if let Some(lock) = self.locks.get_mut(key) {
            lock.queue.retain(|w| w.token != token);
        }
        self.waiting.retain(|_, (_, t)| *t != token); // (tokens are unique: only that place)
        self.settle(key, now);
    }

    /// Gives up `owner`'s place in a queue, if it has one (its wait ends without a grant).
    fn unwait(&mut self, owner: &str, now: Instant) {
        let Some((key, token)) = self.waiting.remove(owner) else { return };
        if let Some(lock) = self.locks.get_mut(&key) {
            lock.queue.retain(|w| w.token != token);
        }
        self.settle(&key, now);
    }

    /// Gives `key` to its queue, in order, once its holder is gone: a holder whose lease lapsed is
    /// gone, and a waiter who stopped listening is skipped.
    fn settle(&mut self, key: &str, now: Instant) {
        let (lease, leases) = (self.lease, &self.leases);
        let Some(lock) = self.locks.get_mut(key) else { return };
        let lapsed = lock.holder.as_ref().is_some_and(|h| leases.get(h).is_none_or(|until| *until <= now));
        if lapsed {
            let old = lock.holder.take().expect("a holder");
            if let Some(keys) = self.held.get_mut(&old) {
                keys.remove(key);
            }
        }
        while lock.holder.is_none() {
            let Some(w) = lock.queue.pop_front() else { break };
            if w.grant.send(()).is_ok() {
                lock.holder = Some(w.owner.clone());
                self.leases.insert(w.owner.clone(), now + lease);
                self.held.entry(w.owner.clone()).or_default().insert(key.to_string(), self.parts.get(&w.owner).copied().unwrap_or(0));
                if self.waiting.get(&w.owner).is_some_and(|(_, t)| *t == w.token) {
                    self.waiting.remove(&w.owner);
                }
            }
        }
        if lock.holder.is_none() && lock.queue.is_empty() {
            self.locks.remove(key);
        }
    }

    /// Gives `key` to `owner` (it is free), with its lease from `now`.
    fn grant(&mut self, owner: &str, key: &str, now: Instant) {
        self.locks.entry(key.to_string()).or_default().holder = Some(owner.to_string());
        self.held.entry(owner.to_string()).or_default().insert(key.to_string(), self.parts.get(owner).copied().unwrap_or(0));
        self.leases.insert(owner.to_string(), now + self.lease);
    }

    fn holds(&self, key: &str, owner: &str) -> bool {
        self.locks.get(key).is_some_and(|l| l.holder.as_deref() == Some(owner))
    }

    /// Moves `owner`'s lease to `now` plus the lease, so what it holds lasts while it asks or is renewed. An owner that
    /// let its locks go stays let go, and one whose rows are on their way in keeps them longer (`lands`).
    fn renew(&mut self, owner: &str, now: Instant) {
        if !self.is_ended(owner, now) {
            let until = now + self.lease;
            self.leases.entry(owner.to_string()).and_modify(|u| *u = until.max(*u)).or_insert(until);
        }
    }

    /// Who `owner` would wait behind for `key`: the holder (while its lease lasts), and the waiters
    /// queued before it (all of them, if it isn't queued yet).
    fn ahead(&self, key: &str, owner: &str, now: Instant) -> Vec<String> {
        let Some(lock) = self.locks.get(key) else { return vec![] };
        let mut out = vec![];
        if let Some(h) = &lock.holder {
            if h != owner && self.leases.get(h).is_some_and(|until| *until > now) {
                out.push(h.clone()); // (a holder whose lease lapsed is no one to wait for: `settle` gives its keys away)
            }
        }
        for w in &lock.queue {
            if w.owner == owner {
                break;
            }
            out.push(w.owner.clone());
        }
        out
    }

    /// Does a wait by `owner` on `from` lead back to `owner`? Each waiter waits for one key, so the
    /// walk is a chain of keys, and a repeat of an owner ends it. It walks parties: a session's advisory locks and its
    /// transaction's rows have owners of their own, which wait for each other as one party's (`aside` finds the one that waits).
    fn loops(&self, from: Vec<String>, owner: &str, now: Instant) -> bool {
        let mut stack: Vec<String> = from.into_iter().filter(|o| party(o) != party(owner)).collect(); // (its own party's, ahead of it, is on its way out: a wait, no loop)
        let mut seen = HashSet::new();
        while let Some(o) = stack.pop() {
            if party(&o) == party(owner) {
                return true;
            }
            if !seen.insert(o.clone()) {
                continue;
            }
            for who in [Some(o.as_str()), Some(party(&o)), self.aside.get(party(&o)).map(String::as_str)].into_iter().flatten() {
                if let Some((key, _)) = self.waiting.get(who) {
                    stack.extend(self.ahead(key, who, now));
                }
            }
        }
        false
    }

    /// `sweep`, once a lease at most: whoever asks for a lock calls it.
    fn swept_now_and_then(&mut self) {
        if self.swept.elapsed() >= self.lease {
            self.sweep(Instant::now());
        }
    }

    /// Drops what has lapsed: leases that ran out (their owners' keys go to the next in line), refusals that ended,
    /// owners with no keys left, and places of owners that no longer wait. Run now and then (`take`, `count`), so a
    /// follower that vanished leaves no entries behind.
    fn sweep(&mut self, now: Instant) {
        self.leases.retain(|_, until| *until > now);
        self.ended.retain(|_, until| *until > now);
        let leases = &self.leases;
        self.flying.values_mut().for_each(|owners| owners.retain(|o| leases.contains_key(o))); // (a lapsed appender is answered)
        self.flying.retain(|_, owners| !owners.is_empty());
        self.outside.retain(|o| leases.contains_key(o));
        self.parts.retain(|o, _| leases.contains_key(o));
        let keys: Vec<String> = self.locks.keys().cloned().collect();
        for key in keys {
            self.settle(&key, now);
        }
        self.held.retain(|_, keys| !keys.is_empty());
        let queued: HashSet<u64> = self.locks.values().flat_map(|l| l.queue.iter().map(|w| w.token)).collect();
        self.waiting.retain(|_, (_, token)| queued.contains(token));
        let waiting = &self.waiting;
        self.aside.retain(|_, o| waiting.contains_key(o));
        self.swept = now;
    }
}

// ---------------------------------------------------------------- the lakes' tables

/// A lake's row locks: its leader's table, one per lake (`table`). A lake that goes takes its locks with it.
pub struct Tables(Arc<Mutex<Table>>);

impl crate::lake_state::LakeState for Tables {
    const NAME: &'static str = "row_locks";
    const ABOUT: &'static str = "the row locks the lake's leader holds, by owner, each with its lease";
    fn make() -> Self {
        Tables(Arc::new(Mutex::new(Table::new(lease()))))
    }
}

/// How long a holder's lock lasts without a request from it (`store::lock_lease`: `PONDRA_LOCK_LEASE_SECS`, 60). A transaction
/// renews its locks every third of it (`txn::upkeep`), so an idle session keeps them while it lives.
pub fn lease() -> Duration {
    crate::store::lock_lease()
}

fn table(lake: &Lake) -> Result<Arc<Mutex<Table>>> {
    Ok(lake.state::<Tables>()?.0.clone())
}

/// The locks a lake's leader holds now (lapsed ones dropped first): `/stats`' `row_locks`.
pub fn count(lake: &Lake) -> usize {
    table(lake).map_or(0, |t| {
        let mut t = t.lock().unwrap();
        t.sweep(Instant::now());
        t.locks.len()
    })
}

/// The row locks of a change its leader works out under the lake's lock (`change::run`), held as it is written: let go on the drop,
/// its commit made or not.
pub(crate) struct Writing(Arc<Mutex<Table>>, String);

impl Drop for Writing {
    fn drop(&mut self) { self.0.lock().unwrap().let_go(&self.1, Instant::now()); }
}

/// Holds `keys`, the rows such a change of table `name` writes, so who locks one of them meanwhile waits for its commit; or refuses it
/// (55P03) where another holds one. To wait here would keep every writer of the lake waiting: the node the change came from runs it
/// again as a transaction of its own, which waits (`write::by_leader`, ADR-173).
pub(crate) fn writing(lake: &Lake, name: &str, keys: &[Vec<String>]) -> Result<Writing> {
    let (table, owner) = (table(lake)?, format!("change-{}", uuid::Uuid::new_v4().simple()));
    let held = table.lock().unwrap().all_free(&owner, &resources(name, keys), Instant::now());
    match held {
        Some(key) => Err(busy(&key)),
        None => Ok(Writing(table, owner)),
    }
}

/// `key` is held by another, and its asker waits for nothing (NOWAIT, `pg_try_advisory_lock`).
fn busy(key: &str) -> anyhow::Error {
    let what = if key.contains(crate::txn::KEY_SEP) { "a row".to_string() } else { format!("relation \"{key}\"") }; // (a table's own name: `txn::lock_tables`)
    coded("55P03", format!("could not obtain lock on {what}: it is held by another transaction (NOWAIT)"))
}

/// Its owner let its locks go (`Ask::Ended`).
fn ended() -> anyhow::Error { coded("55P03", "its locks were let go: its transaction ended, so it takes no more") }

/// The leader's answer to a request: the commit it has committed up to, which the asker waits for before it reads the rows it
/// locked; for one that passes over held rows (`Req::want`), also the places of the keys it took, among those asked, and how
/// many of their table's rows others hold (counted when it took fewer than were wanted: 0 else). A leader from before 0.91
/// takes all of `keys` or refuses, and answers the commit alone.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Taken {
    All(u64),
    Free { at: u64, got: Vec<usize>, others: usize },
}

impl Taken {
    /// The commit.
    fn at(&self) -> u64 {
        match self {
            Taken::All(at) | Taken::Free { at, .. } => *at,
        }
    }
}

/// Takes the first `want` of `keys`, rows of one table, that no other owner holds, for `owner`, in their order: the leader's
/// side of `SKIP LOCKED` (`Table::first_free`). One look at the table takes them all, so of many asking at once each gets
/// keys of its own.
fn take_free(lake: &Lake, owner: &str, keys: &[String], want: usize) -> Result<Taken> {
    let t = table(lake)?;
    let mut t = t.lock().unwrap();
    t.swept_now_and_then();
    let got = t.first_free(owner, keys, want, Instant::now()).ok_or_else(ended)?;
    let named = keys.first().and_then(|k| k.split_once(crate::txn::KEY_SEP)).filter(|_| got.len() < want.min(keys.len()));
    let others = named.map_or(0, |(table, _)| t.others(owner, table));
    Ok(Taken::Free { at: lake.visible(), got, others })
}

/// Takes `keys` for `owner` on `lake`, waiting at most `wait` for each (None:
/// as long as it takes; zero: NOWAIT, a held key is refused at once). Keys are taken in order, so
/// writers taking the same keys don't cross. With `flight` (an autocommitted write's table), the owner
/// then registers as appending to it (`Table::enter`): the writers that close the table wait for its append.
pub async fn take(node: &NodeState, lake: &Lake, owner: &str, keys: &[String], wait: Option<Duration>, flight: Option<&str>) -> Result<()> {
    let t = table(lake)?;
    let mut keys = keys.to_vec();
    keys.sort();
    keys.dedup();
    for key in &keys {
        let asked = {
            let mut t = t.lock().unwrap();
            t.swept_now_and_then();
            t.ask(owner, key, Instant::now())
        };
        match asked {
            Ask::Granted => {}
            Ask::Deadlock if wait == Some(Duration::ZERO) => return Err(busy(key)), // (it waits for nothing, so it closes no loop)
            Ask::Deadlock => return Err(coded("40P01", "deadlock detected: this statement waits for a lock another transaction holds, and that one waits for a lock this one holds")),
            Ask::Ended => return Err(ended()),
            Ask::Wait(_, token) if wait == Some(Duration::ZERO) => {
                t.lock().unwrap().cancel(key, token, Instant::now()); // (its place in the queue goes: nothing waits)
                return Err(busy(key));
            }
            Ask::Wait(rx, token) => {
                // (an appender waits for no row lock: a writer closing its table waits for this append, and this wait would
                // wait for that writer's commit. It registers again once its locks are its own)
                if let Some(table) = flight {
                    t.lock().unwrap().leave(owner, table);
                }
                wait_for(node, &t, owner, key, rx, token, wait).await?
            }
        }
    }
    if let Some(table) = flight {
        enter(node, &t, owner, table, wait).await?;
    }
    Ok(())
}

/// The last step of `take` for an appender: it registers as appending to `table`, waiting while a writer has the table
/// closed (its lease renewed meanwhile, so the locks it holds last), as long as `wait` says.
async fn enter(node: &NodeState, t: &Arc<Mutex<Table>>, owner: &str, table: &str, wait: Option<Duration>) -> Result<()> {
    let deadline = wait.map(|w| Instant::now() + w);
    let mut opened = {
        let mut t = t.lock().unwrap();
        let now = Instant::now();
        if t.enter(owner, table, now) {
            return Ok(());
        }
        t.renew(owner, now);
        t.wait_at_gate(owner, table)
    };
    loop {
        if ends_waits(node) {
            return Err(coded("57P01", STOPPED));
        }
        let left = deadline.map_or(TICK, |d| d.duration_since(Instant::now()).min(TICK));
        if tokio::time::timeout(left, &mut opened).await.is_ok() {
            return Ok(()); // (`Table::open` let it in)
        }
        let mut t = t.lock().unwrap(); // (`open` lets in under it: what it hasn't yet, it won't once this gives up)
        if opened.try_recv().is_ok() {
            return Ok(());
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            opened.close();
            return Err(coded("55P03", format!("canceling statement due to lock timeout: {table} is being written")));
        }
        t.renew(owner, Instant::now());
    }
}

/// Moves the leases of what each of `owners` holds on `lake` (`Table::renew`): what an asking would do for them, from
/// a session that is idle in its transaction.
pub fn renew(lake: &Lake, owners: &[String]) {
    if let Ok(t) = table(lake) {
        let now = Instant::now();
        let mut t = t.lock().unwrap();
        owners.iter().for_each(|o| t.renew(o, now));
    }
}

/// A place in a lock's queue, given back if its wait ends another way (a timeout, or the future
/// dropped: the session ended while it waited).
struct Queued {
    t: Arc<Mutex<Table>>,
    key: String,
    token: u64,
    done: bool,
}

impl Drop for Queued {
    fn drop(&mut self) {
        if !self.done {
            self.t.lock().unwrap().cancel(&self.key, self.token, Instant::now());
        }
    }
}

/// Does `node`'s drain end its lock waits now? A stop lets them go on while it waits for the transactions at work
/// (`Drain::waits`: within `PONDRA_DRAIN_SECS`, before a second signal), as a statement waiting for a row lock is one
/// (ADR-082): the stop's sweep rolls back an idle holder here (`txn::finishing`), and a holder at work ends by itself, so
/// the waiter is granted and its transaction finishes. Past the bound, and at a restart to rejoin or follow (ADR-079
/// rule 5), they end at once, and the client asks another node.
fn ends_waits(node: &NodeState) -> bool {
    node.drain.draining() && !(node.drain.stopping() && node.drain.waits(crate::env::secs("PONDRA_DRAIN_SECS")))
}

/// What a lock wait a drain ends answers (57P01).
const STOPPED: &str = "this node is stopping: its lock waits end, and its transaction with them";

async fn wait_for(node: &NodeState, t: &Arc<Mutex<Table>>, owner: &str, key: &str, mut rx: oneshot::Receiver<()>, token: u64, wait: Option<Duration>) -> Result<()> {
    let mut place = Queued { t: t.clone(), key: key.to_string(), token, done: false };
    let deadline = wait.map(|w| Instant::now() + w);
    loop {
        if let Ok(granted) = tokio::time::timeout(TICK, &mut rx).await {
            place.done = granted.is_ok();
            if place.done {
                return Ok(());
            }
            return Err(coded("55P03", format!("lock on {key}: its place ended without a grant (its transaction ended, or a newer lock request of its transaction took its place)")));
        }
        let now = Instant::now();
        let mut table = t.lock().unwrap();
        table.settle(key, now); // (a holder whose lease lapsed gives way)
        table.renew(owner, now); // (the locks it already holds last while it waits for this one: a wait is no reason to lose them)
        if rx.try_recv().is_ok() {
            place.done = true;
            return Ok(());
        }
        if ends_waits(node) {
            table.cancel(key, token, now);
            place.done = true;
            return Err(coded("57P01", STOPPED));
        }
        if deadline.is_some_and(|d| now >= d) {
            table.cancel(key, token, now);
            place.done = true;
            return Err(coded("55P03", "canceling statement due to lock timeout"));
        }
    }
}

/// Lets go of every lock `owner` holds on `lake`, and of its place in any queue.
pub fn release(lake: &Lake, owner: &str) {
    if let Ok(t) = table(lake) {
        t.lock().unwrap().release(owner, Instant::now());
    }
}

// ---------------------------------------------------------------- the leader's door

/// A node's request to the leader (`POST /cluster/lock`): take `keys` for `owner`, waiting at most
/// `wait_ms` for each; let all of `owner`'s locks go; or renew the leases of the locks of each of
/// `owners` (a follower's idle transactions, sent in one request: `txn::upkeep`).
#[derive(Clone, Serialize, Deserialize)]
pub struct Req {
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub keys: Vec<String>,
    #[serde(default)]
    pub wait_ms: Option<u64>,
    #[serde(default)]
    pub release: bool,
    #[serde(default)]
    pub renew: bool,
    #[serde(default)]
    pub owners: Vec<String>,
    /// The table an autocommitted write appends to, once its keys are its own (`take`).
    #[serde(default)]
    pub flight: Option<String>,
    /// Take this many of `keys` at most, in their order, passing over those others hold (`take_free`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub want: Option<usize>,
    /// The part of its transaction that takes `keys`: how many savepoints came before it (`txn::part_of`), or `PASSING`.
    #[serde(default, skip_serializing_if = "is_first")]
    pub part: u32,
    /// Let go of the locks taken in this part and after it (`Table::back_to`). (A leader from before 0.91 lets go of none: they stay till
    /// the transaction ends.)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub back_to: Option<u32>,
}

fn is_first(part: &u32) -> bool { *part == 0 }

/// The part of who waits for a row and keeps no lock on it: what it takes is let go of as soon as it has it (`pass_by`).
const PASSING: u32 = u32::MAX;

impl Req {
    /// Take `keys` for `owner`, waiting at most `wait` for each (None: as long as it takes); with `flight`, then append
    /// to that table (`take`).
    pub fn take(owner: &str, keys: &[String], wait: Option<Duration>, flight: Option<&str>) -> Req {
        Req { owner: owner.to_string(), keys: keys.to_vec(), wait_ms: wait.map(|w| w.as_millis() as u64), flight: flight.map(str::to_string), ..Req::empty() }
    }

    /// Take the first `want` of `keys` that no one else holds, for `owner`. (With no wait: a leader from before 0.91 refuses a
    /// held one, 55P03.)
    fn free(owner: &str, keys: &[String], want: usize) -> Req {
        Req { want: Some(want), ..Req::take(owner, keys, Some(Duration::ZERO), None) }
    }

    /// Lets `owner`'s locks go.
    pub fn let_go(owner: &str) -> Req {
        Req { owner: owner.to_string(), release: true, ..Req::empty() }
    }

    /// Renews the leases of `owners`' locks.
    pub fn renewal(owners: Vec<String>) -> Req {
        Req { owners, renew: true, ..Req::empty() }
    }

    fn empty() -> Req {
        Req { owner: String::new(), keys: vec![], wait_ms: None, release: false, renew: false, owners: vec![], flight: None, want: None, part: 0, back_to: None }
    }
}

/// The leader's side of `POST /cluster/lock`.
pub async fn serve(lake: &Lake, r: Req) -> Result<Taken> {
    if r.release {
        release(lake, &r.owner);
    } else if r.renew {
        renew(lake, &r.owners);
    } else if let Some(part) = r.back_to {
        table(lake)?.lock().unwrap().back_to(&r.owner, part, Instant::now());
    } else {
        table(lake)?.lock().unwrap().in_part(&r.owner, r.part, Instant::now());
        if let Some(want) = r.want {
            return take_free(lake, &r.owner, &r.keys, want);
        }
        let took = take(&lake.node, lake, &r.owner, &r.keys, r.wait_ms.map(Duration::from_millis), r.flight.as_deref()).await;
        if r.part == PASSING {
            table(lake)?.lock().unwrap().back_to(&r.owner, PASSING, Instant::now()); // (what it took before one it couldn't have, too)
        }
        took?;
    }
    Ok(Taken::All(lake.visible()))
}

/// The SQLSTATEs a leader's answer can carry (its `x-pondra-sqlstate` header), as static strings.
const ANSWERS: [&str; 4] = ["40P01", "55P03", "40001", "57P01"];

/// A node asks the leader at `addr` (`POST /cluster/lock`). A refusal keeps the leader's SQLSTATE. A lock wait is bounded: the
/// leader answers within the wait the request names (what is left of the `lock_timeout`); a leader that doesn't answer in time
/// (a lost request, a partition) is asked again, and the place it may have left is replaced, not doubled
/// (`Table::ask`). `node` calls the leader. A take's waits end when its node's drain says (`ends_waits`, 57P01); a release
/// or a renewal (`tell`) is asked once, whatever its node's drain says: a stopping node's releases end the others' waits.
pub async fn ask(node: &NodeState, addr: &str, r: &Req) -> Result<Taken> {
    if r.release || r.renew {
        // (asked once: a release or a renewal that doesn't land is the lease's to end, and the next renewal says it again)
        return match post_within(node, addr, r, lease(), false).await? {
            Some(at) => Ok(at),
            None => Err(anyhow::anyhow!("the leader at {addr} didn't answer a lock request in time")),
        };
    }
    let started = Instant::now();
    let total = r.wait_ms.map(Duration::from_millis); // (None: as long as it takes)
    let mut asked = false;
    loop {
        let left = total.map(|t| t.saturating_sub(started.elapsed()));
        // (the first ask goes even with no wait left: a NOWAIT is the leader's to refuse, as it holds the lock; only a late
        // ask, after a request that got no answer, is out of time)
        if asked && left == Some(Duration::ZERO) {
            return Err(coded("55P03", "canceling statement due to lock timeout"));
        }
        asked = true;
        let mut req = r.clone();
        req.wait_ms = left.map(|l| l.as_millis() as u64);
        let limit = left.map_or(lease(), |l| l + MARGIN);
        match post_within(node, addr, &req, limit, true).await? {
            Some(at) => return Ok(at),
            None => continue, // (no answer in time: asked again)
        }
    }
}

/// One request to the leader from `node`, `None` if it didn't answer within `limit`. With `stops`, a stopping `node` stops
/// waiting for it.
async fn post_within(node: &NodeState, addr: &str, req: &Req, limit: Duration, stops: bool) -> Result<Option<Taken>> {
    let call = tokio::time::timeout(limit, send(node, addr, req));
    tokio::pin!(call);
    loop {
        tokio::select! {
            res = &mut call => return Ok(match res {
                Ok(answer) => Some(answer?),
                Err(_) => None,
            }),
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                if stops && ends_waits(node) {
                    return Err(coded("57P01", STOPPED));
                }
            }
        }
    }
}

async fn send(node: &NodeState, addr: &str, r: &Req) -> Result<Taken> {
    let res = crate::log::led(addr, crate::calls::lead(node, addr, crate::calls::Call::json("/cluster/lock", r)?).await?)?;
    if !res.ok() {
        let code = res.sqlstate.as_deref().and_then(|c| ANSWERS.iter().find(|a| **a == c).copied());
        let text = res.text().await?;
        return Err(match code {
            Some(code) => coded(code, text),
            None => anyhow::anyhow!("the leader at {addr}: {text}"),
        });
    }
    Ok(res.json::<Taken>().await?)
}

// ---------------------------------------------------------------- the writers' side (ADR-067 §3–§7)

/// The leader that keeps a follower's row locks: its address, and the node that took them, which calls it (a `Weak`: a
/// node that is gone calls no one, and the leases end its locks).
pub type Leader = (String, Weak<NodeState>);

/// A transaction's or a statement's place on the leader: its lake (a `Weak`: a lake that is gone has no locks to let go), its
/// leader (None: this node), and its owner.
pub type Place = (Weak<Lake>, Option<Leader>, String);

/// What a write takes its locks as (`passes`): its owner (a transaction's id, or an autocommitted write's), and the
/// settings it was asked with. `txn`: a transaction's (its COMMIT or ROLLBACK lets the locks go); else an autocommitted
/// write's, which registers as appending to its table once its keys are its own. `locking`: the write takes row locks at
/// all. `committed`: READ COMMITTED, where a moved row is read again rather than refused. `most`: the rows it changes at most,
/// before it is its leader's to carry out (`Wide`). `wait`: `lock_timeout` (None: as long as it takes). `taken`: the owner has asked for locks, so their release is due when its statement ends. `scope`:
/// whom the write's rows are worked out for (its statement's asker).
pub struct Locks<'a> {
    pub app: &'a crate::app::App,
    pub name: &'a str,
    pub meta: &'a TableMeta,
    pub owner: String,
    pub txn: bool,
    pub locking: bool,
    pub committed: bool,
    pub most: Option<usize>,
    pub wait: Option<Duration>,
    pub taken: &'a AtomicBool,
    pub scope: &'a crate::rights::Scope,
}

impl Locks<'_> {
    /// The table an autocommitted write appends to: its owner registers as appending to it (`take`).
    fn flight(&self) -> Option<&str> {
        (!self.txn).then_some(self.name)
    }
}

/// The passes of a write or a locking read (ADR-067 §3, §6), the same at every door: `pass(at)` works its rows out as of
/// commit `at` and names their keys, which are locked; if one of them changed after `at`, the pass runs again as of the
/// commit the locks were granted at (READ COMMITTED), or the write is refused (REPEATABLE READ, 40001). With no locks
/// (`locking` false, or a transaction's more than `LOCK_MAX` keys, which its COMMIT checks) the first pass stands; a write of more
/// than `Locks::most` is its leader's (`Wide`). A pass that adds no key the statement doesn't
/// hold already works its rows out under locks it has, as of the newest commit: that pass stands, and the passes end. The
/// only cap is `LOCK_MAX`: each pass that goes on locks a key it hadn't held, and a write that needs more than that locks none. Returns the value, the commit
/// it is good as of, and the keys locked (None: none).
pub async fn passes<T, F, Fut>(l: &Locks<'_>, start: u64, mut pass: F) -> Result<(T, u64, Option<Keys>)>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<(T, Keys)>>,
{
    let one = |at| {
        let found = pass(at);
        async move { found.await.map(|(value, keys)| (value, vec![keys])) }
    };
    let (value, at, keys) = passes_of(l, &[(l.name, l.meta)], start, one).await?;
    Ok((value, at, keys.and_then(|mut k| k.pop())))
}

/// `passes` over the rows of several `tables`, as a read that locks a join's rows takes them: a pass names the keys of each, in
/// their order, and all of them are locked in one request.
pub async fn passes_of<T, F, Fut>(l: &Locks<'_>, tables: &[(&str, &TableMeta)], start: u64, mut pass: F) -> Result<(T, u64, Option<Vec<Keys>>)>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<(T, Vec<Keys>)>>,
{
    let lake = &l.app.lake;
    let mut at = start;
    let mut held: Vec<HashSet<Vec<String>>> = vec![HashSet::new(); tables.len()];
    loop {
        let (value, keys) = match pass(at).await {
            Ok(p) => p,
            Err(e) if l.committed && crate::codes::of(&e) == "40001" => {
                at = lake.visible(); // (moved before this pass locked anything: the newest commit this node sees)
                continue;
            }
            Err(e) => return Err(e),
        };
        let count = keys.iter().map(Vec::len).sum::<usize>();
        if l.most.is_some_and(|most| count > most) {
            return Err(Wide.into());
        }
        if !l.locking || count == 0 || count > LOCK_MAX {
            return Ok((value, at, None));
        }
        let again = held.iter().any(|h| !h.is_empty());
        if again && keys.iter().zip(&held).all(|(keys, held)| keys.iter().all(|k| held.contains(k))) {
            return Ok((value, at, Some(keys)));
        }
        for (held, keys) in held.iter_mut().zip(&keys) {
            held.extend(keys.iter().cloned());
        }
        if l.txn {
            crate::txn::mark_locked(); // (set first: a wait that fails still lets its locks go at the end)
        }
        l.taken.store(true, Ordering::SeqCst);
        let asked: Vec<String> = tables.iter().zip(&keys).flat_map(|((name, _), keys)| resources(name, keys)).collect();
        let granted = take_on(l.app, &l.owner, &asked, l.wait, l.flight()).await?;
        let mut moved = false;
        for ((name, meta), keys) in tables.iter().zip(&keys) {
            moved |= changed(l, name, meta, at, keys).await?;
        }
        if !moved {
            return Ok((value, granted, Some(keys)));
        }
        at = granted;
    }
}

/// Did one of the rows `keys` of table `name`, locked now, change after commit `at`, so that they are to be read again (READ
/// COMMITTED)? Also where the log forgot commits after `at` while the locks waited (invariant 554). A REPEATABLE READ is refused
/// instead (40001); what the log forgot is its COMMIT's to check (`txn::forgotten`).
pub(crate) async fn changed(l: &Locks<'_>, name: &str, meta: &TableMeta, at: u64, keys: &[Vec<String>]) -> Result<bool> {
    let read = Reads { floor: Some(at), keys: HashMap::new(), of: None };
    match crate::txn::conflicts(&l.app.lake, name, meta, &read, &keys.iter().cloned().collect()).await {
        Ok(()) => Ok(l.committed && !keys.is_empty() && !crate::txn::log_since(&l.app.lake, name, at).await?),
        Err(e) if l.committed && crate::codes::of(&e) == "40001" => Ok(true),
        Err(e) => Err(e),
    }
}

/// How many rows more than it wants a read that passes over held rows looks at first: those others hold are most often among them.
const AHEAD: usize = 32;

/// The passes of a locking read that passes over the rows others hold (`SKIP LOCKED`, ADR-166, invariant 646): `read(at, most)`
/// finds its rows as of commit `at`, the first `most` of them in its order (None: all), and says each one's key (None: a row
/// of the transaction's own, nobody's to lock). The first `want` that no one else holds are locked, in one look at the
/// leader's table, so workers that ask at once each get rows of their own. A row locked that changed after `at` is read again
/// as of the commit it was granted at, and stands only if the read finds it still (READ COMMITTED), or is refused (REPEATABLE
/// READ, 40001); where fewer than `want` were free, the read looks further, until it has them or has seen every row. Returns
/// the rows it read last, which of them are its own, the commit they are good as of, and their keys.
pub async fn passes_over<T, F, Fut>(l: &Locks<'_>, start: u64, want: Option<usize>, mut read: F) -> Result<(T, Vec<bool>, u64, Keys)>
where
    F: FnMut(u64, Option<usize>) -> Fut,
    Fut: Future<Output = Result<(T, Vec<Option<Vec<String>>>)>>,
{
    let lake = &l.app.lake;
    // (past the greatest LIMIT there is, every row)
    let upto = |n: usize| (n <= i64::MAX as usize).then_some(n);
    let (mut at, mut most) = (start, want.and_then(|n| upto(n.saturating_add(AHEAD))));
    let mut held: HashSet<Vec<String>> = HashSet::new();
    loop {
        let (value, keys) = match read(at, most).await {
            Ok(found) => found,
            Err(e) if l.committed && crate::codes::of(&e) == "40001" => {
                at = lake.visible(); // (moved while it was read: the newest commit this node sees)
                continue;
            }
            Err(e) => return Err(e),
        };
        let own = |held: &HashSet<Vec<String>>| keys.iter().map(|k| k.as_ref().is_none_or(|k| held.contains(k))).collect::<Vec<bool>>();
        let have = own(&held).into_iter().filter(|o| *o).count();
        let need = want.map_or(LOCK_MAX, |n| n.saturating_sub(have));
        let mut seen = HashSet::new();
        let asked: Keys = keys.iter().flatten().filter(|k| !held.contains(*k) && seen.insert(*k)).cloned().collect();
        if held.len() + asked.len().min(need) > LOCK_MAX || (want.is_none() && asked.len() > LOCK_MAX) {
            return Err(crate::txn::too_many(l.name));
        }
        let (mut granted, mut others, mut moved) = (at, 0, false);
        if need > 0 && !asked.is_empty() {
            crate::txn::mark_locked(); // (set first: an ask that fails still lets its locks go at the end)
            l.taken.store(true, Ordering::SeqCst);
            let got: Keys = match take_free_on(l.app, &l.owner, &resources(l.name, &asked), need).await? {
                Taken::All(to) => {
                    granted = to;
                    asked
                }
                Taken::Free { at: to, got, others: n } => {
                    (granted, others) = (to, n);
                    got.into_iter().filter_map(|i| asked.get(i).cloned()).collect()
                }
            };
            moved = changed(l, l.name, l.meta, at, &got).await?;
            held.extend(got);
        }
        let ours = own(&held);
        let enough = want.is_some_and(|n| ours.iter().filter(|o| **o).count() >= n);
        let whole = most.is_none_or(|m| keys.len() < m);
        if !moved && (enough || whole) {
            let mine = keys.into_iter().zip(&ours).filter_map(|(k, own)| k.filter(|_| *own)).collect();
            return Ok((value, ours, granted, mine));
        }
        if !moved {
            most = want.zip(most).and_then(|(n, m)| upto(n.saturating_add(others + AHEAD).max(m.saturating_mul(4))));
        }
        at = if l.committed { granted } else { start };
    }
}

/// Takes `resources` for `owner`, here or at its leader (ADR-067 §4), and returns the commit they were granted at, which this
/// node has committed up to when it returns. A write waits as `wait` says. With `flight`, the owner then registers as
/// appending to that table, in the same request.
pub async fn take_on(app: &crate::app::App, owner: &str, resources: &[String], wait: Option<Duration>, flight: Option<&str>) -> Result<u64> {
    Ok(asked(app, Req { part: crate::txn::part_of(owner), ..Req::take(owner, resources, wait, flight) }).await?.at())
}

/// Waits until no other owner holds one of `resources`, as `take_on` does, and locks none that `owner` hadn't: a row that a statement
/// only looks at (`txn::looked_past`), so who comes after it doesn't wait for its transaction.
pub async fn pass_by(app: &crate::app::App, owner: &str, resources: &[String], wait: Option<Duration>) -> Result<u64> {
    Ok(asked(app, Req { part: PASSING, ..Req::take(owner, resources, wait, None) }).await?.at())
}

/// Takes the first `want` of `resources`, rows of one table, that no one else holds, for `owner` (`take_free`).
async fn take_free_on(app: &crate::app::App, owner: &str, resources: &[String], want: usize) -> Result<Taken> {
    asked(app, Req { part: crate::txn::part_of(owner), ..Req::free(owner, resources, want) }).await
}

async fn asked(app: &crate::app::App, r: Req) -> Result<Taken> {
    let leader = app.seq.is_none().then(|| app.members.leader().addr.clone());
    ask_at(&app.lake, leader.as_deref(), r).await
}

/// What the `leader` (None: this node) answers to `r`, once this node has caught up with it.
pub async fn ask_at(lake: &Lake, leader: Option<&str>, r: Req) -> Result<Taken> {
    let Some(addr) = leader else { return serve(lake, r).await };
    let taken = ask(&lake.node, addr, &r).await?;
    wait_visible(lake, taken.at()).await?; // (an advisory lock's too: the statement after it reads what its last holder committed)
    Ok(taken)
}

/// `ROLLBACK TO` a savepoint: the locks taken in `part` of the transaction at `place` and after it are let go of, as Postgres does. Its
/// leader not answering is no error: they last till the transaction ends.
pub async fn back_to((lake, leader, owner): Place, part: u32) {
    if let Some(lake) = lake.upgrade() {
        // (not a `release`, which a leader from before 0.91 would read as one of them all)
        let r = Req { back_to: Some(part), ..Req::take(&owner, &[], Some(Duration::ZERO), None) };
        let _ = ask_at(&lake, leader.as_ref().map(|(addr, _)| addr.as_str()), r).await;
    }
}

/// The leader `lake` was opened under (None: this node). It never changes: a node whose leader does starts again with its lake opened anew.
pub fn leader_at(lake: &Lake) -> Result<Option<Leader>> {
    match lake.to.get() {
        Some(crate::log::To::Local(_)) => Ok(None),
        Some(crate::log::To::Leader(addr, _, node)) => Ok(Some((addr.clone(), Arc::downgrade(node)))),
        None => Err(coded("0A000", "advisory locks are held between the sessions of a running node: start one (`pondra serve`) and ask it")),
    }
}

/// `release_place`, its leader's answer waited for: another session's try finds the locks free once this returns.
pub async fn let_go(place: Place) -> Result<()> {
    if let (_, Some((addr, from)), owner) = &place {
        let Some(node) = from.upgrade() else { return Ok(()) }; // (its node is gone: the lease ends them)
        ask(&node, addr, &Req::let_go(owner)).await?;
        return Ok(());
    }
    release_place(place);
    Ok(())
}

/// Waits until this node holds commit `upto` (its leader's answer), 10 s at most.
async fn wait_visible(lake: &Lake, upto: u64) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while lake.visible() < upto {
        if Instant::now() >= deadline {
            return Err(coded("57P03", "this node hasn't caught up with its leader yet: try again"));
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    Ok(())
}

/// The session's `lock_timeout` (`SET lock_timeout = '200ms'`): how long a lock may be waited for. None: as long as it takes.
pub fn lock_wait() -> Option<Duration> {
    crate::settings::limit(&crate::set::shown("lock_timeout")?) // (a Postgres time, checked as it was set: `settings::time`)
}

/// The locks' names for `keys` of `table`: the table and the key's parts, apart by `KEY_SEP`.
pub fn resources(table: &str, keys: &[Vec<String>]) -> Vec<String> {
    keys.iter().map(|k| format!("{table}{}{}", crate::txn::KEY_SEP, k.join(crate::txn::KEY_SEP))).collect()
}

/// Is `owner` appending to `name` under row locks of this leader's, its lease not run out? What the log asks of a part that says whose locks
/// its rows were changed under (`log::Part::locked`), as its rows go in. Its locks last from here until `landed`.
pub fn lands(lake: &Lake, owner: &str, name: &str) -> bool { table(lake).is_ok_and(|t| t.lock().unwrap().lands(owner, name, Instant::now())) }

/// The rows of `owners` are in the log, or never will be: their locks last a lease from now, if their answers are lost.
pub fn landed(lake: &Lake, owners: &[String]) {
    if let Ok(t) = table(lake) {
        let (mut t, now) = (t.lock().unwrap(), Instant::now());
        owners.iter().for_each(|o| t.landed(o, now));
    }
}

/// Does `owner` hold the lock of each row of `name` with a key among `keys`? Then nothing else has one of them on its way to the log: an
/// autocommitted write holds its rows' locks until its append is answered. Its lease starts anew; `kept` lasts it.
pub fn holds(lake: &Lake, owner: &str, name: &str, keys: &[Vec<String>]) -> bool {
    table(lake).is_ok_and(|t| {
        let (mut t, now) = (t.lock().unwrap(), Instant::now());
        let held = resources(name, keys).iter().all(|key| {
            t.settle(key, now);
            t.holds(key, owner)
        });
        t.renew(owner, now);
        held
    })
}

/// `work`, with the locks of `owner` kept however long it takes: nobody else renews those of a transaction that commits.
pub async fn kept<T>(lake: &Lake, owner: &str, work: impl Future<Output = T>) -> T {
    let mut work = std::pin::pin!(work);
    loop {
        match tokio::time::timeout(lease() / 3, &mut work).await {
            Ok(out) => return out,
            Err(_) => renew(lake, &[owner.to_string()]),
        }
    }
}

/// Lets an owner's row locks go on the lake: here if this node leads it, else at its leader, without waiting (a lease
/// covers a request that never arrives: ADR-067 §4). Its leader refuses a request from the owner that comes later.
pub fn release_place((lake, leader, owner): Place) {
    match leader {
        None => {
            if let Some(lake) = lake.upgrade() {
                release(&lake, &owner);
            }
        }
        Some(leader) => tell(leader, Req::let_go(&owner)),
    }
}

/// Sends a lock request to `leader` without waiting for its answer, if the node that calls it is still here.
fn tell((addr, from): Leader, req: Req) {
    if let (Ok(handle), Some(node)) = (tokio::runtime::Handle::try_current(), from.upgrade()) {
        handle.spawn(async move {
            let _ = ask(&node, &addr, &req).await;
        });
    }
}

/// Renews the leases of the transactions that hold locks: here for a lake this node leads, else one request to its leader
/// carrying all of that leader's (`Req::renewal`), sent by a node of that lake that is still here.
pub fn renew_places(holding: Vec<Place>) {
    let mut by_place: BTreeMap<(String, Option<String>), (Weak<NodeState>, Weak<Lake>, Vec<String>)> = BTreeMap::new();
    for (lake, leader, id) in holding {
        let Some(l) = lake.upgrade() else { continue }; // (its lake is gone: its locks went with it)
        let (addr, from) = leader.map_or((None, Weak::new()), |(a, from)| (Some(a), from));
        let place = by_place.entry((l.url.clone(), addr)).or_insert_with(|| (Weak::new(), lake.clone(), vec![]));
        if place.0.strong_count() == 0 {
            place.0 = from;
        }
        place.2.push(id);
    }
    for ((_, leader), (from, lake, owners)) in by_place {
        match leader {
            None => {
                if let Some(lake) = lake.upgrade() {
                    renew(&lake, &owners);
                }
            }
            Some(addr) => tell((addr, from), Req::renewal(owners)),
        }
    }
}

tokio::task_local! {
    /// The definition locks this task's work holds already (`Definition::covering`): a statement it runs takes none of them again.
    static COVERED: Vec<String>;
}

/// The lock a change of a table's definition holds on the leader, the cluster over (12-13 audit L8): an engine's change through
/// the Iceberg REST door (`iceberg_rest::update`) and a statement's change of a table that door can define (`write::defining`)
/// run one after the other, each checked against the table as the other left it. Let go however the change ends; its lease ends
/// it if the node goes.
pub struct Definition {
    place: Option<Place>,
    keys: Vec<String>,
}

/// The name of table `table`'s definition lock in `lake` (a row lock's names start with their table's, not a lake's: `resources`).
pub fn definition_key(lake: &Lake, table: &str) -> String { format!("{}{sep}{table}{sep}definition", lake.url, sep = crate::txn::KEY_SEP) }

/// Takes the definition locks `keys` (`definition_key`), in order, so two changes taking the same ones never cross, waiting at
/// most `wait` for each (past it, 55P03). Those this task's work holds already (`covering`) are not taken again. Let go when
/// the answer is dropped, or in a transaction when it ends.
pub async fn definition(app: &crate::app::App, mut keys: Vec<String>, wait: Duration) -> Result<Definition> {
    keys.retain(|k| !COVERED.try_with(|held| held.contains(k)).unwrap_or(false));
    keys.sort();
    keys.dedup();
    if keys.is_empty() {
        return Ok(Definition { place: None, keys });
    }
    // (in a transaction, the transaction's own, as its row locks are: held till its COMMIT or ROLLBACK, since an ALTER it
    // keeps lands only then (`txn::kept_ddl`), and renewed with them (`txn::upkeep`), as Postgres's ALTER TABLE holds its lock)
    if let Some(id) = crate::txn::id().filter(|_| crate::txn::open()) {
        crate::txn::mark_locked(); // (set first: a wait that fails still lets its locks go at the end)
        take_on(app, &id, &keys, Some(wait), None).await?;
        return Ok(Definition { place: None, keys });
    }
    let owner = format!("define-{}", uuid::Uuid::new_v4());
    let leader = app.seq.is_none().then(|| (app.members.leader().addr.clone(), Arc::downgrade(&app.lake.node)));
    let held = Definition { place: Some((Arc::downgrade(&app.lake), leader, owner.clone())), keys }; // (let go even if the take fails: its place in the queue)
    take_on(app, &owner, &held.keys, Some(wait), None).await?;
    Ok(held)
}

impl Definition {
    /// Its lease renewed (`renew_places`): a change of several statements renews it before each, so a change of many short
    /// statements keeps it. Renewed only between statements: one statement longer than a lease, or the wait for the table as
    /// published after the last, isn't covered, and the lock may lapse meanwhile.
    #[cfg(feature = "doors")] // (the REST door's change alone runs several statements under one)
    pub fn renewed(&self) {
        if let Some(place) = &self.place {
            renew_places(vec![place.clone()]);
        }
    }

    /// `work` as this task's, with these locks held (`COVERED`): a statement it runs on a table they name takes none of them
    /// again. A task `work` spawns isn't covered (tokio's task-locals stay with their task).
    pub fn covering<F: Future>(&self, work: F) -> impl Future<Output = F::Output> {
        let mut held = COVERED.try_with(Clone::clone).unwrap_or_default();
        held.extend(self.keys.iter().cloned());
        COVERED.scope(held, work)
    }
}

impl Drop for Definition {
    fn drop(&mut self) {
        if let Some(place) = self.place.take() {
            release_place(place);
        }
    }
}

/// The node is stopping (`node/run.rs`: its drain, and a guest's finish): the row locks its transactions hold in its
/// sessions (`at`) go to their leaders now, so the waits of other transactions end at once rather than at the lease's
/// end (ADR-067 §4). The sessions' advisory locks go too, as their places are let go of (`advisory::Held::clear`).
pub fn release_all(at: &crate::temp::Sessions) {
    crate::txn::unlock_all(at).into_iter().for_each(release_place);
    at.advisories(crate::advisory::Held::clear);
}

/// A statement's row locks as one owner (ADR-067 §7). Dropped before its append is sent (the statement failed, or was
/// cancelled), they go at once. Once the append is on its way (`append`) they go with its answer (`finish`), or with the lease if no
/// answer comes back: releasing before the append lands would let the next writer work from a snapshot without it.
/// An answer is any reply of the leader or the sequencer, a refusal included; a request that fails in transit, or a
/// reply that is lost, is no answer (`lost`), and then the locks are kept until the lease ends (nothing renews them after
/// `finish`), since the append may still commit.
#[derive(Default)]
pub struct Hold {
    place: Option<Place>,
    lost: bool,
}

impl Hold {
    pub fn new(place: Place) -> Hold { Hold { place: Some(place), lost: false } }

    /// Whose its locks are.
    pub fn owner(&self) -> Option<String> { self.place.as_ref().map(|(_, _, owner)| owner.clone()) }

    /// Sends the statement's append and waits for its answer. It is heard though the statement is dropped meanwhile, as when its
    /// client goes away (`Tasks::to_its_end`), and the locks go with it all the same: to the end of their lease every writer of
    /// the rows would wait for them, and every one that closes the table (`close`) be refused.
    pub async fn append(&mut self, node: &NodeState, append: impl Future<Output = Result<crate::log::Ack>> + Send + 'static) -> Result<crate::log::Ack> {
        let mut hold = std::mem::take(self);
        let (hold, said) = node.tasks.to_its_end(crate::landing::carried(async move {
            hold.lost = true; // (until it is answered)
            let said = append.await;
            hold.lost = said.as_ref().is_err_and(crate::log::unanswered);
            (hold, said)
        })).await;
        *self = hold;
        said
    }

    /// The statement is over: its append was answered (or refused), or it made none. Its locks go if it took any, unless
    /// its answer was lost.
    pub fn finish(&mut self, took: bool) {
        if let Some(place) = self.place.take() {
            if took && !self.lost {
                release_place(place);
            }
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        if let Some(place) = self.place.take() {
            if !self.lost {
                release_place(place);
            }
        }
    }
}

/// The gate a writer that changes rows under the lake's lock holds on the tables it writes (`close`): opened when dropped.
pub struct Gate {
    t: Arc<Mutex<Table>>,
    tables: Vec<String>,
    n: u64,
}

impl Drop for Gate {
    fn drop(&mut self) {
        let mut t = self.t.lock().unwrap();
        let now = Instant::now();
        self.tables.iter().for_each(|table| t.open(table, self.n, now));
    }
}

/// Set for a check that runs without the gate (`PONDRA_TEST_NO_GATE`, read once): `close` then closes nothing.
static NO_GATE: LazyLock<bool> = LazyLock::new(|| crate::env::is_set("PONDRA_TEST_NO_GATE"));

/// A writer that changes rows under the lake's lock (a transaction's COMMIT, a change, a file commit that takes rows back)
/// closes `tables` before it reads or checks them (ADR-067 §7). No autocommitted write enters them meanwhile, and the
/// appends already in flight are waited for, so what the writer reads includes them all. An autocommitted write works its
/// rows out first and appends them after, so without the gate a change made between the two would be overwritten. Hold
/// the gate until the commit is made: dropping it opens the tables again, first to the appenders that came before the next closer, which
/// waits for them in its turn, so neither COMMITs nor autocommitted writes keep the others out. An appender whose lease lapses (60 s) no longer
/// holds the gate. The wait is `GATE_WAIT` at most: the closer holds the lake's lock meanwhile, and an append whose answer
/// was lost keeps its table busy to its lease, so past that the writer is refused (40001) and the lake goes on. It counts once no
/// writer that closed them before is left, whose flush may take as long as the store does.
pub async fn close(lake: &Lake, tables: &[String]) -> Result<Gate> {
    let t = table(lake)?;
    if *NO_GATE {
        return Ok(Gate { t, tables: vec![], n: 0 });
    }
    let n = t.lock().unwrap().close(tables);
    let gate = Gate { t: t.clone(), tables: tables.to_vec(), n }; // (opened when dropped, however the wait below ends)
    let mut until = Instant::now() + GATE_WAIT;
    let leaves = t.lock().unwrap().left.clone();
    loop {
        let mut left = std::pin::pin!(leaves.notified());
        left.as_mut().enable(); // (listening before it looks: an appender that leaves between the two is heard)
        let busy = {
            let table = t.lock().unwrap();
            let now = Instant::now();
            if tables.iter().any(|name| table.after(name, n)) {
                until = now + GATE_WAIT;
            }
            tables.iter().find(|name| table.busy(name, n, now)).cloned()
        };
        let Some(busy) = busy else { return Ok(gate) };
        if Instant::now() >= until {
            return Err(crate::codes::coded("40001", format!("could not serialize access due to concurrent update of {busy}: a write to it outside a transaction is still in flight (try again)")));
        }
        let _ = tokio::time::timeout(TICK, left).await; // (a lease that lapses tells no one)
    }
}

/// How long a writer under the lake's lock waits for the autocommitted appends in flight to its tables (`close`). They take
/// milliseconds; only an append whose answer was lost keeps a table busy longer, to its lease.
const GATE_WAIT: Duration = Duration::from_secs(5);

/// Waits until no appender waits for `tables` to open, before a COMMIT takes its turn of the lake's lock to close them: in its turn it
/// would wait for them with every other table's COMMITs behind it, for as long as the flush they wait for takes. No longer than
/// `GATE_WAIT`: `close` waits for who is left.
pub async fn let_by(lake: &Lake, tables: &[String]) -> Result<()> {
    let t = table(lake)?;
    let leaves = t.lock().unwrap().left.clone();
    let until = Instant::now() + GATE_WAIT;
    loop {
        let mut left = std::pin::pin!(leaves.notified());
        left.as_mut().enable(); // (as in `close`)
        let waits = {
            let table = t.lock().unwrap();
            tables.iter().any(|name| table.at_gate.get(name).is_some_and(|w| w.iter().any(|w| !w.let_in.is_closed())))
        };
        if !waits || Instant::now() >= until {
            return Ok(());
        }
        let _ = tokio::time::timeout(TICK, left).await; // (one that gives up tells no one)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lease_table() -> Table { Table::new(Duration::from_secs(60)) }

    fn granted(a: Ask) -> bool { matches!(a, Ask::Granted) }

    fn waiting(a: Ask) -> Option<(oneshot::Receiver<()>, u64)> {
        match a {
            Ask::Wait(rx, token) => Some((rx, token)),
            _ => None,
        }
    }

    /// ROLLBACK TO a savepoint (ADR-184): the locks taken since go to who waits for them, and those from before it stay, asked for again
    /// since or not. A row only waited for keeps none.
    #[test]
    fn what_was_taken_since_a_savepoint_is_let_go_of() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("a", "before", now)));
        t.in_part("a", 1, now);
        assert!(granted(t.ask("a", "before", now)) && granted(t.ask("a", "one", now)));
        t.in_part("a", 2, now);
        assert!(granted(t.ask("a", "two", now)));
        let (mut b, _) = waiting(t.ask("b", "two", now)).expect("held");
        t.back_to("a", 2, now);
        assert!(b.try_recv().is_ok() && waiting(t.ask("c", "one", now)).is_some(), "the second's went to who waited, the first's stays");
        // (one it waited for and was given has its part too)
        let (mut a, _) = waiting(t.ask("a", "two", now)).expect("b's");
        t.release("b", now);
        assert!(a.try_recv().is_ok());
        t.back_to("a", 1, now);
        assert!(granted(t.ask("d", "one", now)) && granted(t.ask("d", "two", now)) && waiting(t.ask("d", "before", now)).is_some());
        t.release("a", now);
        assert!(t.parts.is_empty() && !t.held.contains_key("a"));
        // (its first lock is of a savepoint's part, and another's ask sweeps the table before it is asked for)
        t.in_part("e", 1, now);
        t.sweep(now);
        assert!(granted(t.ask("e", "first", now)));
        t.back_to("e", 1, now);
        assert!(granted(t.ask("f", "first", now)));
    }

    /// `SKIP LOCKED`'s asking (ADR-166): the first keys no one else holds, in the order asked, and never a place in a queue.
    #[test]
    fn the_first_free_rows_are_taken_and_no_one_waits() {
        let (mut t, now) = (lease_table(), Instant::now());
        let keys: Vec<String> = ["9", "2", "7", "1"].iter().map(|k| format!("q{}{k}", crate::txn::KEY_SEP)).collect();
        assert!(granted(t.ask("a", &keys[1], now)));
        assert_eq!(t.first_free("b", &keys, 2, now), Some(vec![0, 2]), "past the one held, as many as were wanted");
        assert_eq!(t.first_free("c", &keys, 2, now), Some(vec![3]), "what is left");
        assert_eq!((t.others("c", "q"), t.others("a", "q"), t.others("a", "")), (3, 3, 0), "of that table alone, and not its own");
        assert_eq!(t.first_free("d", &keys, 9, now), Some(vec![]));
        assert_eq!(t.first_free("b", &keys, 9, now), Some(vec![0, 2]), "those it holds are its own");
        assert!(t.waiting.is_empty() && t.locks.values().all(|l| l.queue.is_empty()));
        // (a key let go goes to who waits for it before one that passes over; one whose holder's lease lapsed is free)
        let (mut rx, _) = waiting(t.ask("e", &keys[1], now)).expect("held");
        t.release("a", now);
        assert!(rx.try_recv().is_ok());
        assert_eq!(t.first_free("c", &keys, 9, now), Some(vec![3]));
        let later = now + Duration::from_secs(61);
        assert_eq!(t.first_free("f", &keys, 9, later), Some(vec![0, 1, 2, 3]));
        t.release("f", later);
        assert_eq!(t.first_free("f", &keys, 9, later), None, "it let its locks go");
    }

    /// A change its leader writes takes all its rows' locks or none, and says which one another holds.
    #[test]
    fn a_change_takes_all_its_rows_or_none() {
        let (mut t, now) = (lease_table(), Instant::now());
        let keys: Vec<String> = ["t\u{1}1", "t\u{1}2", "t\u{1}3"].map(String::from).to_vec();
        assert!(granted(t.ask("a", &keys[1], now)));
        assert_eq!(t.all_free("w", &keys, now).as_deref(), Some(keys[1].as_str()));
        assert!(granted(t.ask("b", &keys[0], now)), "it took none");
        t.release("a", now);
        t.release("b", now);
        assert_eq!(t.all_free("w", &keys, now), None);
        let waits = waiting(t.ask("c", &keys[2], now)).is_some();
        assert!(waits && t.held["w"].len() == 3);
        t.let_go("w", now);
        assert!(granted(t.ask("c", &keys[2], now)), "let go, the next in line has it");
        assert!(!t.ended.contains_key("w") && !t.leases.contains_key("w") && !t.held.contains_key("w"), "and nothing of it is kept");
        // (who waits for the table to open has read nothing yet: its row is no one else's to wait for)
        let n = t.close(&["t".to_string()]);
        assert!(!t.enter("c", "t", now));
        let _place = t.wait_at_gate("c", "t");
        assert!(t.all_free("w", &keys, now).is_none() && t.holds(&keys[2], "c") && t.held["w"].len() == 2);
        t.let_go("w", now);
        t.open("t", n, now);
        assert!(t.appending("t", now) && t.all_free("w", &keys, now).is_some(), "it appends now");
    }

    /// The leader's answers, over the wire: one from before 0.91 is the commit alone, and so is one to it.
    #[test]
    fn a_leaders_answer_is_read_from_before_and_after() {
        let free = Taken::Free { at: 7, got: vec![0, 2], others: 3 };
        for (said, taken) in [("7", Taken::All(7)), (r#"{"at":7,"got":[0,2],"others":3}"#, free)] {
            assert_eq!(serde_json::from_str::<Taken>(said).unwrap(), taken);
            assert_eq!(serde_json::to_string(&taken).unwrap(), said);
        }
        let asked = serde_json::to_string(&Req::take("a", &["q".into()], None, None)).unwrap();
        assert!(["want", "part", "back_to"].iter().all(|new| !asked.contains(new)), "{asked}");
    }

    #[test]
    fn a_free_lock_is_granted_and_held_by_its_owner() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        assert!(granted(t.ask("A", "k", now)), "asking again holds it");
        assert!(t.holds("k", "A"));
    }

    #[test]
    fn waiters_are_granted_first_come_first_served() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let (mut b, _) = waiting(t.ask("B", "k", now)).expect("B waits");
        let (mut c, _) = waiting(t.ask("C", "k", now)).expect("C waits");
        t.release("A", now);
        assert!(b.try_recv().is_ok(), "B is first in the queue");
        assert!(c.try_recv().is_err(), "C still waits");
        t.release("B", now);
        assert!(c.try_recv().is_ok(), "then C");
        t.release("C", now);
        assert!(t.locks.is_empty(), "nothing is left behind");
    }

    #[test]
    fn a_wait_that_closes_a_loop_is_refused() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "x", now)));
        assert!(granted(t.ask("B", "y", now)));
        assert!(waiting(t.ask("A", "y", now)).is_some());
        assert!(matches!(t.ask("B", "x", now), Ask::Deadlock), "B would wait for A, which waits for B");
        assert!(!t.waiting.contains_key("B"), "the refused wait leaves no place behind");
    }

    #[test]
    fn a_loop_through_two_sessions_locks_is_refused() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("S/1", "x", now)));
        assert!(granted(t.ask("R/1", "y", now)));
        assert!(waiting(t.ask("S/2", "y", now)).is_some());
        assert!(matches!(t.ask("R/2", "x", now), Ask::Deadlock), "S/2 waits for R/1, which waits for S/1");
    }

    #[test]
    fn a_loop_through_a_session_lock_and_a_transaction_row_is_refused() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("T", "x", now)));
        assert!(granted(t.ask("U/1", "y", now)));
        assert!(waiting(t.ask("U", "x", now)).is_some());
        assert!(matches!(t.ask("T/2", "y", now), Ask::Deadlock), "U waits for T, and T/2 is T's own party");
    }

    #[test]
    fn a_session_lock_waits_for_another_session_and_is_granted_as_it_is_let_go() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("S/1", "x", now)));
        let (mut b, _) = waiting(t.ask("S/2", "x", now)).expect("S/2 waits: no loop in its own party");
        t.release("S/1", now);
        assert!(b.try_recv().is_ok(), "S/2 gets the lock as S/1 lets it go");
    }

    #[test]
    fn a_wait_behind_a_waiter_that_is_not_in_a_loop_is_allowed() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "x", now)));
        assert!(waiting(t.ask("B", "x", now)).is_some());
        assert!(waiting(t.ask("C", "x", now)).is_some(), "C waits behind B: no loop");
    }

    #[test]
    fn a_lapsed_lease_gives_way_to_the_next_waiter() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let later = now + Duration::from_secs(61);
        assert!(granted(t.ask("B", "k", later)), "A's lease lapsed: B takes the lock");
        assert!(!t.held.get("A").is_some_and(|k| k.contains_key("k")), "A holds nothing now");
    }

    #[test]
    fn asking_renews_the_leases_held() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let soon = now + Duration::from_secs(50);
        assert!(granted(t.ask("A", "j", soon)), "asking for another key renews k");
        let later = now + Duration::from_secs(70);
        assert!(waiting(t.ask("B", "k", later)).is_some(), "k's lease runs to 110 s: B waits");
    }

    /// The locks of rows on their way into the log last until they are in, however long that takes, and a lease longer; a lease that ran
    /// out before they got there is none, and says so.
    #[test]
    fn a_lock_lasts_until_its_rows_are_in() {
        let (mut t, now, later) = (lease_table(), Instant::now(), |secs| Instant::now() + Duration::from_secs(secs));
        assert!(granted(t.ask("A", "k", now)) && t.enter("A", "t", now));
        assert!(!t.lands("A", "u", now) && !t.lands("B", "t", now), "another table's, or another's");
        assert!(t.lands("A", "t", now));
        let (mut rx, _) = waiting(t.ask("B", "k", later(3600))).expect("the rows are on their way");
        t.renew("A", later(3600)); // (asked again meanwhile: no shorter)
        t.sweep(later(7200));
        t.settle("k", later(7200));
        assert!(rx.try_recv().is_err() && t.appending("t", later(7200)), "still theirs, and a closer waits for them");
        t.landed("A", later(7200));
        t.settle("k", later(7230));
        assert!(rx.try_recv().is_err(), "its answer may be lost: a lease longer");
        t.settle("k", later(7261));
        assert!(rx.try_recv().is_ok());
        assert!(!t.lands("A", "t", later(7262)), "a lease that ran out");
        t.release("A", later(7262));
        t.landed("A", later(7262));
        assert!(!t.leased("A", later(7262)), "nothing of one that let go");
    }

    #[test]
    fn a_cancelled_wait_leaves_the_queue_and_a_granted_lock_goes_back() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let (_, token) = waiting(t.ask("B", "k", now)).expect("B waits");
        t.cancel("k", token, now);
        t.release("A", now);
        assert!(granted(t.ask("C", "k", now)), "B's place is gone: C has the lock");
        t.release("C", now);
        assert!(granted(t.ask("D", "k", now)), "nothing is left queued behind C");
    }

    #[test]
    fn a_transaction_that_ends_while_queued_leaves_the_queue_and_its_wait_fails() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let (mut b, _) = waiting(t.ask("B", "k", now)).expect("B waits");
        let (mut c, _) = waiting(t.ask("C", "k", now)).expect("C waits");
        t.release("B", now);
        assert!(b.try_recv().is_err(), "B's wait ends without a grant");
        t.release("A", now);
        assert!(c.try_recv().is_ok(), "C is next: B left the queue");
    }

    #[test]
    fn a_retry_replaces_its_place_instead_of_doubling_it() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let (_, first) = waiting(t.ask("B", "k", now)).expect("B waits");
        let (mut again, second) = waiting(t.ask("B", "k", now)).expect("B asks again: its first place is replaced");
        assert_ne!(first, second);
        assert_eq!(t.locks["k"].queue.len(), 1, "one place, not two");
        t.release("A", now);
        assert!(again.try_recv().is_ok(), "the new place is the one granted");
    }

    #[test]
    fn a_place_given_up_to_a_newer_ask_is_granted_to_no_one() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        let (mut first, _) = waiting(t.ask("B", "k", now)).expect("B waits");
        let later = now + Duration::from_secs(61); // (A's lease lapsed: k is free when B's statement is sent again)
        assert!(granted(t.ask("B", "k", later)), "B's newer ask takes k");
        assert!(first.try_recv().is_err(), "B's older wait isn't granted k too: it ends, and its transaction with it");
    }

    #[test]
    fn a_renewal_keeps_an_idle_holders_lock() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        t.renew("A", now + Duration::from_secs(50)); // (A is idle: only its renewal reaches the table)
        assert!(waiting(t.ask("B", "k", now + Duration::from_secs(70))).is_some(), "renewed at 50 s: its lease runs to 110 s");
        t.renew("A", now + Duration::from_secs(100));
        assert!(waiting(t.ask("C", "k", now + Duration::from_secs(150))).is_some(), "renewed again at 100 s: held to 160 s");
    }

    #[test]
    fn an_owner_that_let_go_is_refused_for_a_lease_then_may_ask_again() {
        // (L4: a request still on its way after the release must not take the locks back)
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        t.release("A", now);
        assert!(matches!(t.ask("A", "k", now + Duration::from_secs(1)), Ask::Ended), "A let go: refused");
        assert!(granted(t.ask("B", "k", now + Duration::from_secs(1))), "its key is free for others");
        t.sweep(now + Duration::from_secs(61));
        assert!(granted(t.ask("A", "j", now + Duration::from_secs(61))), "the refusal ended with its lease");
    }

    #[test]
    fn a_renewal_of_an_owner_holding_nothing_is_harmless() {
        let (mut t, now) = (lease_table(), Instant::now());
        t.renew("nobody", now);
        assert!(granted(t.ask("A", "k", now)), "the lock is free as before");
    }

    #[test]
    fn a_sweep_drops_a_lapsed_holder_and_the_owner_with_no_keys() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(granted(t.ask("A", "k", now)));
        assert!(granted(t.ask("A", "j", now)));
        t.sweep(now + Duration::from_secs(61));
        assert!(t.locks.is_empty(), "A's leases lapsed: nothing is left");
        assert!(t.held.is_empty(), "nor an owner with no keys");
    }

    #[tokio::test]
    async fn nowait_refuses_a_held_key_at_once() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &["k".to_string()], None, None).await.expect("A takes k");
        let t0 = Instant::now();
        let err = take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], Some(Duration::ZERO), None).await.expect_err("B is refused, not waited for");
        assert_eq!(crate::codes::of(&err), "55P03");
        assert!(t0.elapsed() < Duration::from_millis(40), "NOWAIT waits for nothing ({:?})", t0.elapsed());
        release(&lake, "A");
        take(&crate::node_state::NodeState::unhosted(), &lake, "C", &["k".to_string()], Some(Duration::ZERO), None).await.expect("free: NOWAIT takes it");
        release(&lake, "C");
    }

    #[tokio::test]
    async fn take_waits_for_the_holder_and_times_out_with_55p03() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &["k".to_string()], None, None).await.expect("A takes k");
        let err = take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], Some(Duration::from_millis(120)), None).await.expect_err("B times out");
        assert_eq!(crate::codes::of(&err), "55P03");
        let waiter = tokio::spawn({
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, "C", &["k".to_string()], None, None).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        release(&lake, "A");
        waiter.await.expect("the task").expect("C is granted k when A lets go");
        release(&lake, "C");
    }

    #[tokio::test]
    async fn a_waiter_whose_future_is_dropped_leaves_the_queue() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &["k".to_string()], None, None).await.expect("A takes k");
        let gone = tokio::spawn({
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], None, None).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        gone.abort();
        let _ = gone.await;
        release(&lake, "A");
        take(&crate::node_state::NodeState::unhosted(), &lake, "C", &["k".to_string()], Some(Duration::from_millis(500)), None).await.expect("C gets k: B left");
        release(&lake, "C");
    }

    #[tokio::test]
    async fn a_statement_sent_again_takes_over_the_wait_and_the_older_one_fails() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &["k".to_string()], None, None).await.expect("A takes k");
        let older = tokio::spawn({
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], None, None).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await; // (B's first statement waits; its client gave up and sends it again)
        let newer = tokio::spawn({
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], None, None).await }
        });
        let err = older.await.expect("joined").expect_err("the older wait ends");
        assert_eq!(crate::codes::of(&err), "55P03", "and fails its transaction: `txn::failed`");
        release(&lake, "A");
        newer.await.expect("joined").expect("the newer one gets k");
        release(&lake, "B");
    }

    /// A stop lets a lock wait go on while it waits for the transactions at work (ADR-082): the waiter is granted once
    /// the holder lets go, as the stop's sweep makes an idle holder do. A restart, and a stop past its bound (a second
    /// signal), end a wait at once with 57P01.
    #[tokio::test]
    async fn a_stop_lets_a_lock_wait_go_on_within_its_bound() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        let k = || vec!["k".to_string()];
        let stopping = crate::node_state::NodeState::unhosted();
        take(&stopping, &lake, "A", &k(), None, None).await.expect("A takes k");
        stopping.drain.stop_begins();
        stopping.drain.begin();
        let waiter = tokio::spawn({
            let (lake, node) = (lake.clone(), stopping.clone());
            async move { take(&node, &lake, "B", &["k".to_string()], None, None).await }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!waiter.is_finished(), "B still waits: the stop waits for its transaction");
        release(&lake, "A");
        waiter.await.expect("joined").expect("B gets k once A lets go");
        // (a restart to rejoin or follow drains with no stop begun: its waits end at once)
        let restarting = crate::node_state::NodeState::unhosted();
        restarting.drain.begin();
        let err = take(&restarting, &lake, "C", &k(), None, None).await.expect_err("a restart's wait ends");
        assert_eq!(crate::codes::of(&err), "57P01");
        // (past the stop's bound: a second signal hurries it)
        stopping.drain.hurried.store(true, std::sync::atomic::Ordering::SeqCst);
        let err = take(&stopping, &lake, "D", &k(), None, None).await.expect_err("past the bound, the wait ends");
        assert_eq!(crate::codes::of(&err), "57P01");
        release(&lake, "B");
    }

    #[test]
    fn a_closed_table_admits_no_new_appender_until_it_opens() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(t.enter("A", "x", now), "an appender enters an open table");
        let x = ["x".to_string()];
        let first = t.close(&x);
        assert!(!t.enter("B", "x", now), "a new appender waits while the table is closed");
        assert!(t.enter("A", "x", now), "one already appending goes on");
        assert!(t.appending("x", now), "A's append is what a closer waits for");
        t.leave("A", "x");
        assert!(!t.appending("x", now), "once A left, a closer need not wait for it");
        let (mut c, gone) = (t.wait_at_gate("C", "x"), t.wait_at_gate("D", "x"));
        drop(gone);
        let second = t.close(&x);
        let mut e = t.wait_at_gate("E", "x");
        assert!(!t.busy("x", first, now) && t.busy("x", second, now), "the second closer waits for C, which came before it");
        t.open("x", first, now);
        assert!(c.try_recv().is_ok() && t.appending("x", now), "C appends as the first opens, with the second waiting");
        assert!(e.try_recv().is_err(), "E came after the second");
        t.leave("C", "x");
        assert!(!t.busy("x", second, now), "D stopped waiting, and E is let in after it");
        t.open("x", second, now);
        assert!(e.try_recv().is_ok());
        assert!(t.enter("B", "x", now), "open again: B enters");
    }

    #[test]
    fn a_release_takes_its_owner_out_of_every_table_and_a_lapsed_appender_stops_holding_a_closer() {
        let (mut t, now) = (lease_table(), Instant::now());
        assert!(t.enter("A", "x", now) && t.enter("A", "y", now));
        t.release("A", now);
        assert!(!t.appending("x", now) && !t.appending("y", now), "a release leaves no append in flight");
        assert!(t.enter("B", "x", now) && t.enter("C", "y", now));
        assert!(t.appending("x", now));
        assert!(!t.appending("x", now + Duration::from_secs(61)), "a lapsed lease (60 s) no longer holds a closer");
    }

    #[test]
    fn a_key_is_a_resource_of_its_table_apart_by_the_separator() {
        assert_eq!(resources("t", &[vec!["1".into()], vec!["a".into(), "b".into()]]), vec!["t\u{1}1".to_string(), "t\u{1}a\u{1}b".to_string()]);
    }

    #[tokio::test]
    async fn a_closer_waits_for_the_appends_in_flight() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &[], None, Some("x")).await.expect("A is appending to x");
        let closer = tokio::spawn({
            let lake = lake.clone();
            async move { close(&lake, &["x".to_string()]).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!closer.is_finished(), "the closer waits for A's append");
        release(&lake, "A"); // (its append is answered)
        let gate = closer.await.expect("the task").expect("the gate");
        drop(gate);
    }

    #[tokio::test]
    async fn a_new_appender_waits_at_the_gate_until_it_is_dropped() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        let gate = close(&lake, &["x".to_string()]).await.expect("no appender: the gate is closed at once");
        let waiting = tokio::spawn({
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, "B", &[], Some(Duration::from_secs(5)), Some("x")).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!waiting.is_finished(), "B waits while the table is closed");
        drop(gate);
        waiting.await.expect("the task").expect("B enters once the gate opens");
        release(&lake, "B");
    }

    /// Who waits at a gate goes on as soon as it may, not at its next look (`TICK`): a COMMIT waits for the appends in flight with
    /// the lake's turn in its hand, and every other writer of the lake waits behind it. An appender gets in between two closers.
    #[tokio::test]
    async fn a_gate_is_passed_as_soon_as_it_can_be() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        let appends = |owner: String| {
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, &owner, &[], None, Some("x")).await }
        };
        let closes = || {
            let lake = lake.clone();
            tokio::spawn(async move { close(&lake, &["x".to_string()]).await })
        };
        let soon = || tokio::time::sleep(Duration::from_millis(1));
        tokio::time::pause(); // (from here the clock moves only while every task waits for it)
        let start = tokio::time::Instant::now();
        for round in 0..20 {
            let (first, next) = (format!("A{round}"), format!("B{round}"));
            appends(first.clone()).await.expect("the first appends to x");
            let closer = closes();
            soon().await;
            release(&lake, &first);
            let gate = closer.await.expect("the task").expect("the gate");
            let waiting = tokio::spawn(appends(next.clone()));
            soon().await;
            let closer = closes(); // (before the first opens, as COMMITs overlap: the one that waited is in all the same)
            soon().await;
            assert!(!closer.is_finished(), "it came after an appender that waits");
            drop(gate);
            waiting.await.expect("the task").expect("the next enters");
            soon().await;
            assert!(!closer.is_finished(), "the closer after it waits for its append");
            release(&lake, &next);
            closer.await.expect("the task").expect("the gate");
        }
        assert!(start.elapsed() < TICK * 4, "20 rounds of four waits: {:?}", start.elapsed());
    }

    /// A COMMIT whose flush takes long keeps its gate as long. The next one isn't refused for it, nor an appender between the two;
    /// and the next one waits before it takes its turn of the lake's lock, as another table's COMMITs would wait behind it.
    #[tokio::test]
    async fn a_closer_behind_a_long_flush_is_not_refused() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        let x = ["x".to_string()];
        tokio::time::pause();
        let ends = |f: std::pin::Pin<Box<dyn Future<Output = Result<()>>>>| tokio::time::timeout(Duration::from_millis(1), f);
        assert!(ends(Box::pin(let_by(&lake, &x))).await.is_ok(), "nobody waits");
        let first = close(&lake, &x).await.expect("the gate");
        assert!(ends(Box::pin(let_by(&lake, &x))).await.is_ok(), "nor behind a closer alone: their flushes are shared");
        let waiting = tokio::spawn({
            let lake = lake.clone();
            async move { take(&crate::node_state::NodeState::unhosted(), &lake, "A", &[], None, Some("x")).await }
        });
        tokio::time::sleep(Duration::from_millis(1)).await;
        let second = tokio::spawn({
            let lake = lake.clone();
            async move {
                let_by(&lake, &["x".to_string()]).await?;
                close(&lake, &["x".to_string()]).await
            }
        });
        let third = tokio::spawn({
            let lake = lake.clone();
            async move { close(&lake, &["x".to_string()]).await }
        });
        tokio::time::sleep(GATE_WAIT * 3).await;
        assert!(!waiting.is_finished() && !second.is_finished() && !third.is_finished());
        drop(first);
        waiting.await.expect("the task").expect("it is let in");
        tokio::time::sleep(Duration::from_millis(1)).await;
        release(&lake, "A");
        assert!(third.await.expect("the task").is_ok(), "it waited for the first's flush, then for A, and not for long");
        assert!(second.await.expect("the task").is_ok());
        // (an append that never ends is waited for as long as before)
        take(&NodeState::unhosted(), &lake, "B", &[], None, Some("x")).await.expect("B appends");
        let from = Instant::now();
        let refused = close(&lake, &x).await.err().expect("B is in flight");
        assert!(crate::codes::of(&refused) == "40001" && from.elapsed() >= GATE_WAIT && from.elapsed() < GATE_WAIT * 2);
    }

    #[tokio::test]
    async fn a_waiter_renews_the_keys_it_holds_while_it_waits() {
        let t = Arc::new(Mutex::new(Table::new(Duration::from_millis(300))));
        let now = Instant::now();
        assert!(granted(t.lock().unwrap().ask("B", "k0", now)), "B holds k0");
        assert!(granted(t.lock().unwrap().ask("A", "k1", now)), "A holds k1");
        let (rx, token) = waiting(t.lock().unwrap().ask("B", "k1", now)).expect("B waits for k1");
        let waiter = tokio::spawn({
            let t = t.clone();
            async move { wait_for(&NodeState::unhosted(), &t, "B", "k1", rx, token, None).await }
        });
        // (B's lease, 300 ms, would have lapsed twice over; A's, which holds k1, is renewed here so that it doesn't lapse first:
        // a lapsed holder gives k1 to B, and B would stop renewing once its wait ended)
        for _ in 0..14 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            t.lock().unwrap().renew("A", Instant::now());
        }
        {
            let mut table = t.lock().unwrap();
            table.settle("k0", Instant::now());
            assert!(table.holds("k0", "B"), "B keeps k0 while it waits: its lease is renewed on each tick");
        }
        t.lock().unwrap().release("A", Instant::now());
        waiter.await.expect("the task").expect("B is granted k1 once A lets go");
    }

    #[tokio::test]
    async fn a_write_dropped_before_its_append_lets_its_locks_go() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &["k".to_string()], None, None).await.expect("A takes k");
        drop(Hold::new((Arc::downgrade(&lake), None, "A".to_string()))); // (its statement failed before the append was sent)
        take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], Some(Duration::ZERO), None).await.expect("B takes k at once: A's locks went with its drop");
        release(&lake, "B");
    }

    /// Its answer lets them go, though the statement is dropped before it comes (its client went away): else each writer of its rows
    /// and each COMMIT to its table waited for the lease's end.
    #[tokio::test]
    async fn a_sent_append_keeps_its_locks_until_its_answer() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        let node = NodeState::unhosted();
        for left in [false, true] {
            take(&node, &lake, "A", &["k".to_string()], None, Some("x")).await.expect("A takes k, appending to x");
            let mut hold = Hold::new((Arc::downgrade(&lake), None, "A".to_string()));
            let (answer, answered) = oneshot::channel();
            let mut append = Box::pin(async {
                let said = hold.append(&node, async { Ok(answered.await?) }).await;
                hold.finish(true);
                said
            });
            assert!(futures::poll!(&mut append).is_pending());
            let mut append = Some(append);
            if left {
                append = None;
            }
            tokio::task::yield_now().await;
            let refused = take(&node, &lake, "B", &["k".to_string()], Some(Duration::ZERO), None).await.expect_err("B is refused: A's append may still land");
            assert_eq!(crate::codes::of(&refused), "55P03");
            assert!(answer.send(crate::log::Ack::default()).is_ok(), "it is waited for");
            match append {
                Some(append) => drop(append.await.expect("its answer")),
                None => tokio::time::sleep(Duration::from_millis(20)).await,
            }
            take(&node, &lake, "B", &["k".to_string()], Some(Duration::ZERO), None).await.expect("B takes k once A's answer came");
            let closes = tokio::time::timeout(TICK, close(&lake, &["x".to_string()])).await;
            drop(closes.expect("nothing appends to x").expect("the gate"));
            release(&lake, "B");
            table(&lake).expect("its table").lock().unwrap().ended.clear(); // (A and B once more)
        }
    }

    #[tokio::test]
    async fn an_append_whose_answer_was_lost_keeps_its_locks_to_the_lease() {
        let lake = Lake::open(&format!("memory://test-locks-{}", uuid::Uuid::new_v4()), true, false, NodeState::unhosted()).await.expect("a lake");
        take(&crate::node_state::NodeState::unhosted(), &lake, "A", &["k".to_string()], None, Some("x")).await.expect("A takes k, appending to x");
        let mut hold = Hold::new((Arc::downgrade(&lake), None, "A".to_string()));
        let lost = hold.append(&NodeState::unhosted(), async { Err(crate::log::Refusal { why: "the request failed in transit: the leader may still commit it".into(), lost: true }.into()) }).await;
        assert!(lost.is_err_and(|e| crate::log::unanswered(&e)));
        hold.finish(true);
        let refused = take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], Some(Duration::ZERO), None).await.expect_err("B is refused: A's append may still land");
        assert_eq!(crate::codes::of(&refused), "55P03");
        let closer = tokio::spawn({
            let lake = lake.clone();
            async move { close(&lake, &["x".to_string()]).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!closer.is_finished(), "a closer waits for A's lost append too, while its lease lasts");
        // (the lease's end: nothing renews A's locks once `finish` has run, so its lease lapses and both let go)
        table(&lake).expect("its table").lock().unwrap().leases.insert("A".to_string(), Instant::now());
        drop(closer.await.expect("the task").expect("the gate"));
        take(&crate::node_state::NodeState::unhosted(), &lake, "B", &["k".to_string()], Some(Duration::ZERO), None).await.expect("B takes k once A's lease lapsed");
        release(&lake, "B");
    }

    #[test]
    fn only_a_lost_answer_is_unanswered() {
        let lost: anyhow::Error = crate::log::Refusal { why: "gone".into(), lost: true }.into();
        let refused: anyhow::Error = crate::log::Refusal::from("no table t".to_string()).into();
        assert!(crate::log::unanswered(&lost));
        assert!(!crate::log::unanswered(&refused), "a refusal is an answer: its locks go");
        assert!(!crate::log::unanswered(&anyhow::anyhow!("not sent")));
    }
}
