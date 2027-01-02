//! Writes that wait for the lake's lock, checked side by side and landed in one commit (ADR-222, invariant 692).
//!
//! A write into a table with an enforced UNIQUE, or into one that live views are kept from, holds the lake's whole lock
//! (`lake_lock`) from its checks until its commit is in: nothing else may commit between what it looked at and its rows. Each
//! then waits for a commit of its own, so on a store that answers in 20 ms a lake took 40 such writes a second, however many
//! clients sent them, where plain inserts share a flush.
//!
//! The writes that come while the lock is another's make a group. Once the lock is the group's (`land`), its writes read the lake
//! as it is then, all at once, each as if it held the lock alone; what each would commit goes to the group (`handed`), which
//! commits it as one flush. That stands as their commits one after the other would, in any order, as long as no two of them write
//! the same row or give a UNIQUE the same value (`Written`): one that meets another writes nothing in the group and runs again
//! under the lock alone. So does one the group's commit wasn't taken with, and one that takes much longer than the others.
use crate::change::With;
use crate::lake_lock::LakeLock;
use crate::log::{Append, Outcome, Refusal, Sequencer};
use crate::store::{table_key, Lake};
use anyhow::Result;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch};
use datafusion::arrow::row::{RowConverter, SortField};
use std::collections::{hash_map::Entry, BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// The most writes that land in one commit. One more begins the next group.
const MOST: usize = 256;
/// The most rows of a write that lands beside others: more take long to look at and to write, and the others would wait for them.
pub(crate) const FEW: usize = 1_000;
/// What a write may take beyond three times what the first of its group took to look (a test's: a machine with other tests on it).
const SPARE: Duration = Duration::from_millis(if cfg!(test) { 5_000 } else { 10 });

/// A lake's groups that take one more write, by the tables they write (`kin`).
#[derive(Default)]
pub(crate) struct Waiting(Mutex<HashMap<String, Arc<Group>>>);

impl crate::lake_state::LakeState for Waiting {
    const NAME: &'static str = "waiting_writes";
    const ABOUT: &'static str = "the writes that wait for its lock and land in one commit once it is theirs";
    fn make() -> Self { Waiting::default() }
}

/// The writes that share a turn of the lake's lock, until it is theirs (None: it takes no more).
struct Group(Mutex<Option<Vec<Member>>>);

/// A write in a group, as the group knows it.
struct Member {
    closes: Vec<String>,
    /// Told once the lock is the group's, with where to send what it would commit.
    begin: oneshot::Sender<mpsc::UnboundedSender<Said>>,
}

/// What write `n` of a group says, once: the rows it would commit, or that it ended with none.
type Said = (usize, Option<Sent>);

/// A write's rows for the group's commit.
struct Sent {
    pending: Vec<Append>,
    read: BTreeMap<String, u64>,
    answer: oneshot::Sender<Result<Outcome>>,
    /// Ends once the write is done with what it does under the lock.
    done: oneshot::Receiver<()>,
}

/// A write's place in a group that holds the lock.
pub(crate) struct Seat {
    n: usize,
    closed: Vec<String>, // (the tables the group closed for it, `locks::close`)
    hand: Mutex<Option<mpsc::UnboundedSender<Said>>>,
    done: Mutex<Option<oneshot::Sender<()>>>,
}

/// A write of a group that is to run again, alone under the lock: nothing of it was written.
#[derive(Debug)]
struct Alone;

impl std::fmt::Display for Alone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("could not serialize the write beside others that came with it. Run it again") }
}

impl std::error::Error for Alone {}

tokio::task_local! {
    static SEAT: Arc<Seat>;
}

fn held<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { m.lock().unwrap_or_else(PoisonError::into_inner) }

/// Does the running write's group hold `table` closed for it (`locks::close`), so that it closes it no more? False for one that
/// has the lock by itself. One whose group didn't close it (the table changed while it waited) runs again, alone.
pub(crate) fn closed(table: &str) -> Result<bool> {
    match SEAT.try_with(|s| s.closed.iter().any(|t| t == table)) {
        Ok(false) => Err(Alone.into()),
        out => Ok(out.is_ok()),
    }
}

/// Asked before a write under the lock commits anything but its rows: one in a group runs again, alone.
pub(crate) fn by_itself() -> Result<()> { SEAT.try_with(|_| Err(Alone.into())).unwrap_or(Ok(())) }

/// `work`, which looks at the lake and writes under its whole lock, in its turn: beside the writes that wait for it too, where it is
/// one of few rows into `tables` (`beside`, with those of them it closes, `seat`), else by itself.
pub(crate) async fn in_turn<T, F: Future<Output = Result<T>>>(lake: &Lake, lock: &LakeLock, beside: Option<(Vec<String>, Vec<String>)>, work: impl Fn() -> F) -> Result<T> {
    if let Some((tables, closes)) = beside {
        if let Some(_one) = lock.free().await {
            return work().await; // (nothing waits: it needs no company)
        }
        if let Some(seat) = seat(lake, &tables, closes).await {
            if let Some(out) = seat.run(work()).await? {
                return Ok(out);
            }
            crate::landing::goes_on().await; // (nothing was written: a stop that waited for it stops it here)
        }
    }
    let _one = lock.lock().await;
    work().await
}

/// Which writes a write of `tables` lands beside: those of the same tables, where a view follows one (it takes the change of one
/// table by its difference, and works its groups out again where two it reads change at once), else any such write. None: it holds
/// the lock by itself, as one of a merge table or of a table that isn't there does.
async fn kin(lake: &Lake, tables: &[String]) -> Option<String> {
    let mut followed = crate::views::any_followed(lake, tables).await.ok()?;
    for t in tables {
        let m = lake.cat.meta(&table_key(t)).await.ok()??;
        if !m.merge.is_empty() {
            return None;
        }
        followed |= m.looked_up || m.taken_back;
    }
    let mut same = tables.to_vec();
    same.sort();
    Some(if followed { same.join(crate::txn::KEY_SEP) } else { String::new() })
}

/// A place beside the writes that wait for the lock of `lake`, once it is theirs, for a write of few rows into `tables`; `closes`:
/// those it closes to the appends of others as it looks at them (`locks::close`), which are closed then. None: the write takes the
/// lock by itself. Whoever asks has found the lock another's (`LakeLock::free`): with nobody there it needs no group.
pub(crate) async fn seat(lake: &Lake, tables: &[String], closes: Vec<String>) -> Option<Seat> {
    if crate::machine::process().one_loop() || tables.is_empty() {
        return None;
    }
    let (lock, Some(crate::log::To::Local(seq))) = (crate::constraints::lock_of(lake)?, lake.to.get().cloned()) else { return None };
    let (kin, waiting) = (kin(lake, tables).await?, lake.state::<Waiting>().ok()?);
    let (begin, begun) = oneshot::channel();
    let (n, made) = waiting.join(&kin, Member { closes: closes.clone(), begin });
    if let Some(group) = made {
        let (lake, node) = (lake.arc(), lake.node.clone());
        let open = Open { waiting, kin, group };
        let work = async move { land(&lake, &seq, &lock, &open).await };
        // (a task of its own: the write that made the group may go away, its client gone, and the others' rows go in all the same)
        // In no session of its own, as a door's connection is: each write looks as whoever asked for it, in its own task.
        drop(node.tasks.spawn_as(crate::auth::Door, crate::panics::door(&node, work)));
    }
    Some(Seat { n, closed: closes, hand: Mutex::new(Some(begun.await.ok()?)), done: Mutex::default() })
}

impl Waiting {
    /// How many writes wait in the groups that take one more.
    #[cfg(test)]
    pub(crate) fn waits(&self) -> usize { held(&self.0).values().map(|g| held(&g.0).as_ref().map_or(0, Vec::len)).sum() }

    /// `m` in the group of `kin` that waits, or in a new one, which is given back: whoever made it lands it (`land`). Its place there.
    fn join(&self, kin: &str, m: Member) -> (usize, Option<Arc<Group>>) {
        let mut groups = held(&self.0);
        if let Some(group) = groups.get(kin) {
            if let Some(members) = held(&group.0).as_mut().filter(|members| members.len() < MOST) {
                members.push(m);
                return (members.len() - 1, None);
            }
        }
        let group = Arc::new(Group(Mutex::new(Some(vec![m]))));
        groups.insert(kin.to_string(), group.clone());
        (0, Some(group))
    }

    /// The writes of `group`, which takes no more.
    fn shut(&self, kin: &str, group: &Arc<Group>) -> Vec<Member> {
        let mut groups = held(&self.0);
        if groups.get(kin).is_some_and(|g| Arc::ptr_eq(g, group)) {
            groups.remove(kin); // (a full one has another in its place already)
        }
        let members = held(&group.0).take();
        members.unwrap_or_default()
    }
}

/// A group that takes writes until its task has the lock, and none once that task is gone: who waits in it goes by itself then.
struct Open {
    waiting: Arc<Waiting>,
    kin: String,
    group: Arc<Group>,
}

impl Open {
    fn shut(&self) -> Vec<Member> { self.waiting.shut(&self.kin, &self.group) }
}

impl Drop for Open {
    fn drop(&mut self) { drop(self.shut()); }
}

impl Seat {
    /// `work`, in this place of its group, as under the lake's whole lock; `None` where it wrote nothing and is to run again, alone
    /// under the lock.
    pub(crate) async fn run<T>(self, work: impl Future<Output = Result<T>>) -> Result<Option<T>> {
        let out = SEAT.scope(Arc::new(self), crate::views::LOCKED.scope(true, work)).await;
        match out {
            Err(e) if e.is::<Alone>() => Ok(None),
            out => out.map(Some),
        }
    }

    /// `pending`, for the group's commit, and what the log said of it. Once only: a write that asks again after its answer runs alone.
    async fn land(&self, pending: &[Append], with: &With) -> Result<Outcome> {
        let few = with.rows_alone() && pending.iter().map(|a| a.batch.num_rows()).sum::<usize>() <= FEW;
        let hand = held(&self.hand).take_if(|_| few).ok_or(Alone)?;
        let way = crate::landing::under_way()?;
        let ((answer, said), (over, done)) = (oneshot::channel(), oneshot::channel());
        *held(&self.done) = Some(over);
        let mine = Sent { pending: pending.iter().map(Append::again).collect(), read: with.read.clone(), answer, done };
        hand.send((self.n, Some(mine))).map_err(|_| Alone)?; // (the group is written: this one took too long)
        // (the group's own task ended before it said: its commit may be in)
        let out = said.await.map_err(|_| lost(pending, "the commit it went in ended before it said whether it landed"))??;
        if matches!(&out, Outcome::Acks(acks) if acks.iter().all(|a| a.clean())) {
            way.landed();
        }
        Ok(out)
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        if let Some(hand) = held(&self.hand).take() {
            let _ = hand.send((self.n, None));
        }
    }
}

/// What the writer of `pending` hears where nobody can say whether it landed.
fn lost(pending: &[Append], why: &str) -> anyhow::Error { Refusal { why: why.into(), lost: true }.told(pending.first().map_or("", |a| &a.src.producer)) }

/// `pending`, landed with the writes of the running one's group, where it has a place in one (`change::submit_with`).
pub(crate) async fn handed(pending: &[Append], with: &With) -> Option<Result<Outcome>> {
    let seat = SEAT.try_with(Arc::clone).ok()?;
    Some(seat.land(pending, with).await)
}

/// The group's turn of the lake's lock: its writes look at the lake side by side, and what they would commit goes in as one flush.
async fn land(lake: &Lake, seq: &Sequencer, lock: &LakeLock, open: &Open) {
    let _one = lock.lock().await;
    let members = open.shut();
    let closes: Vec<String> = members.iter().flat_map(|m| m.closes.clone()).collect::<BTreeSet<_>>().into_iter().collect();
    // (the tables they change stay closed to the appends of others until it is all in, as for a change by itself. Where one doesn't
    // close, each write is by itself, and hears why)
    let _gate = match closes.is_empty() {
        true => None,
        false => match crate::locks::close(lake, &closes).await {
            Ok(gate) => Some(gate),
            Err(_) => return,
        },
    };
    let (hand, mut said) = mpsc::unbounded_channel();
    let begun = members.into_iter().enumerate().filter_map(|(n, m)| m.begin.send(hand.clone()).is_ok().then_some(n)).collect();
    drop(hand);
    let (here, apart) = told_apart(lake, gathered(&mut said, begun).await).await;
    for s in apart {
        let _ = s.answer.send(Err(Alone.into()));
    }
    // (the lock is let go once each of them is done with what it does under it)
    for done in crate::views::LOCKED.scope(true, landed(lake, seq, here)).await {
        let _ = done.await;
    }
}

/// What the writes `begun` send, until each has said. One that takes much longer than the first to be there runs by itself.
async fn gathered(said: &mut mpsc::UnboundedReceiver<Said>, mut begun: HashSet<usize>) -> Vec<Sent> {
    let (began, mut sent, mut until) = (crate::clock::Instant::now(), vec![], None::<Duration>);
    while !begun.is_empty() {
        let next = match until {
            None => said.recv().await,
            Some(until) => tokio::time::timeout(until.saturating_sub(began.elapsed()), said.recv()).await.unwrap_or(None),
        };
        let Some((n, rows)) = next else { break };
        begun.remove(&n);
        if let Some(rows) = rows {
            until.get_or_insert_with(|| began.elapsed() * 3 + SPARE);
            sent.push(rows);
        }
    }
    said.close(); // (who comes now is told so, and who is here already lands)
    sent.extend(std::iter::from_fn(|| said.try_recv().ok()).filter_map(|(_, rows)| rows));
    sent
}

/// `sent`: those that may land in one commit, and those that meet one of them.
async fn told_apart(lake: &Lake, sent: Vec<Sent>) -> (Vec<Sent>, Vec<Sent>) {
    if sent.len() < 2 {
        return (sent, vec![]);
    }
    let (mut written, mut here, mut apart) = (Written::default(), vec![], vec![]);
    for s in sent {
        // (one that can't be told apart from the others is by itself)
        match written.takes(lake, &s.pending).await.unwrap_or(false) {
            true => here.push(s),
            false => apart.push(s),
        }
    }
    (here, apart)
}

/// What the writes of a group write, each thing once: a row by its key (an append table's by its `_row_id`), a value of a UNIQUE,
/// and a producer's mark.
#[derive(Default)]
struct Written {
    values: HashMap<String, (RowConverter, HashSet<Box<[u8]>>)>,
    marks: HashSet<String>,
}

impl Written {
    /// Whether `pending` writes nothing that is written here, which it is from then on.
    async fn takes(&mut self, lake: &Lake, pending: &[Append]) -> Result<bool> {
        let marks: Vec<&String> = pending.iter().map(|a| &a.src.producer).filter(|p| !p.is_empty()).collect();
        if marks.iter().any(|m| self.marks.contains(*m)) {
            return Ok(false); // (a job sent again: it hears that the first is in)
        }
        let mut new = vec![];
        for a in pending.iter().filter(|a| a.batch.num_rows() > 0) {
            for (of, columns, no_nulls) in written(lake, a).await? {
                let (rows, there) = match self.values.entry(of.clone()) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => e.insert((RowConverter::new(columns.iter().map(|c| SortField::new(c.data_type().clone())).collect())?, HashSet::new())),
                };
                for (i, row) in rows.convert_columns(&columns)?.iter().enumerate() {
                    if no_nulls && columns.iter().any(|c| c.is_null(i)) {
                        continue;
                    }
                    if there.contains(row.as_ref()) {
                        return Ok(false);
                    }
                    new.push((of.clone(), Box::<[u8]>::from(row.as_ref())));
                }
            }
        }
        self.marks.extend(marks.into_iter().cloned());
        for (of, row) in new {
            self.values.entry(of).and_modify(|(_, there)| drop(there.insert(row)));
        }
        Ok(true)
    }
}

/// What append `a` writes: the keys of its rows, and the values they give each UNIQUE (its rows with a NULL there give none), each
/// under a name of its own. They are compared as they are written: a jsonb in a key or a UNIQUE is in one spelling by then (`typed::as_held`).
async fn written(lake: &Lake, a: &Append) -> Result<Vec<(String, Vec<ArrayRef>, bool)>> {
    if let (Some(of), Some(ids)) = (crate::sys::deleted_of(&a.table), a.batch.column_by_name(crate::text::ROW_ID)) {
        return Ok(vec![(of.to_string(), vec![ids.clone()], false)]);
    }
    let meta = lake.cat.meta(&table_key(&a.table)).await?.ok_or(Alone)?;
    let named = meta.logical_ref(); // (the rows are under SQL's names)
    let mut out = vec![];
    if !named.key.is_empty() {
        out.push((a.table.clone(), crate::rules::keys::spelled(&a.batch, &named.key)?, false));
    }
    for c in named.constraints.iter().filter(|c| c.is_checked_unique()) {
        let values = crate::rules::keys::spelled(&*crate::over::rows(&named, &a.batch, &c.columns)?, &c.columns)?; // (what it works out from a row too)
        // (a keyed table's rows that say a key is gone give a UNIQUE no value; a table with no key may have a column of that name)
        let values = if named.key.is_empty() { values } else { kept(&a.batch, values)? };
        out.push((format!("{}\u{1}{}", a.table, c.name), values, true));
    }
    Ok(out)
}

/// `columns` of a keyed table's rows `b`, without the rows that say a key is gone: they give a UNIQUE no value.
fn kept(b: &RecordBatch, columns: Vec<ArrayRef>) -> Result<Vec<ArrayRef>> {
    let Some(gone) = b.column_by_name("_deleted").and_then(|c| c.as_boolean_opt()) else { return Ok(columns) };
    let stays: BooleanArray = gone.iter().map(|g| Some(g != Some(true))).collect();
    Ok(columns.iter().map(|c| datafusion::arrow::compute::filter(c, &stays)).collect::<std::result::Result<_, _>>()?)
}

/// `sent`, written as one flush, whole or not at all. One the log refuses hears so, as it would by itself, and the others are
/// packed again without it. What each does under the lock after its answer is waited for by whoever gets this.
async fn landed(lake: &Lake, seq: &Sequencer, mut sent: Vec<Sent>) -> Vec<oneshot::Receiver<()>> {
    let mut over = vec![];
    while !sent.is_empty() {
        let pending: Vec<Append> = sent.iter().flat_map(|s| s.pending.iter().map(Append::again)).collect();
        let mut with = With::default();
        for (table, at) in sent.iter().flat_map(|s| &s.read) {
            with.read.entry(table.clone()).and_modify(|had| *had = (*at).min(*had)).or_insert(*at);
        }
        let out = crate::change::submit_with(lake, seq, &pending, &with).await;
        // (an ack a part, each append's in its order: `log::pack_as`)
        let acks = match out {
            Ok(Outcome::Acks(acks)) if acks.len() >= pending.len() => acks,
            Err(e) if crate::log::unanswered(&e) => {
                let why = format!("{e:#}");
                sent.drain(..).for_each(|s| drop(s.answer.send(Err(lost(&s.pending, &why))))); // (it may be in)
                break;
            }
            _ => vec![], // (nothing was written: a view that refuses a row of one of them, a table loaded meanwhile)
        };
        let whole = !acks.is_empty() && acks.iter().all(|a| a.clean());
        let (mut at, mut left, mut told) = (0, vec![], 0);
        for s in std::mem::take(&mut sent) {
            let mine = acks.get(at..at + s.pending.len()).unwrap_or_default().to_vec();
            at += s.pending.len();
            if !whole && mine.iter().all(|a| a.clean()) {
                left.push(s);
                continue;
            }
            told += 1;
            let _ = s.answer.send(Ok(Outcome::Acks(mine)));
            over.push(s.done);
        }
        // (nothing was written, for no one's rows by name: each runs by itself, and hears why)
        if told == 0 {
            left.drain(..).for_each(|s: Sent| drop(s.answer.send(Err(Alone.into()))));
        }
        sent = left;
    }
    over
}
