//! A term is a lake's leadership: its number names the one catalog writer, until a newer term is claimed.
//! This module keeps the term records in the bucket (`cluster/term`, `cluster/alive`, `cluster/left`), the lock
//! files that show whether a claimer on this machine is still here, and the calls that claim, mark and let go
//! of a term, so the lake modules need not name the cluster.

use crate::store::Store;
use anyhow::Result;
use futures::{StreamExt, TryStreamExt};
use object_store::{path::Path, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};
use crate::clock::Instant;
use crate::node_state::{At, Claims, Reading};
use std::time::Duration;

pub const LEASE: Duration = Duration::from_secs(5);

/// How long a claimer has to mark its term after its bell rang (`deaf`). It looks every second, and a mark is one
/// request: the rest is a slow bucket's margin, as long as the lease a follower gives a leader it stopped hearing.
const HEARD: Duration = LEASE;

/// How long a node's record may stand before its mark (`held`): a claimer writes its mark as its record is in, and the
/// rest is a slow bucket's or a busy machine's margin. One killed between the two is passed as late as one that doesn't
/// answer its bell.
const CLAIMING: Duration = HEARD;
const KEEP: u64 = 16; // (the newest terms whose leadership records a lake keeps: `prune`)

#[derive(Serialize, Deserialize, Clone)]
pub struct Term {
    pub n: u64,
    pub addr: String, // the leader of this term
    /// The claim's lock file on the machine that claimed it (`Claims`), or empty (older releases, or a
    /// temp folder that couldn't take one): 32 hex characters, never a path.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub lock: String,
    /// Its claimer answers the inbox's bell with a mark (`listen`), so a writer elsewhere that rang it and saw no mark
    /// knows it is gone (`deaf`). An older release's claimer doesn't; and a replicating node's silence is never taken for
    /// its end (`answers_bell`): its mark alone decides.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bell: bool,
}

impl Term {
    /// Term `n`, of which nothing else is known or asked (0: no term yet).
    pub fn unnamed(n: u64) -> Term { Term { n, addr: String::new(), lock: String::new(), bell: false } }
}

/// Is a claim's silence when rung its end (`Term::bell`)? Not a node's that replicates (`--ack replicated`): its followers
/// hold acknowledged changes the bucket doesn't have yet, and only a leader that reaches them may commit past them
/// (`replica::recover`). A writer that can't reach them waits for its mark to go stale, as its followers take over in a
/// lease (invariant 17). `--ack auto` answers: alone, or with one follower, it acknowledges once durable, and a lone node
/// that died is passed in 5 s, not 30 (`wait_for`); in a lake of 3 or more, a writer that takes its term over still
/// recovers what the followers hold first, and lets the term go when it can't reach them while the mark is fresh
/// (`replica::Unreached`).
fn answers_bell(addr: &str, ack: crate::replica::Ack) -> bool { addr.is_empty() || !matches!(ack, crate::replica::Ack::Replicated { .. }) }

/// How long ago the newest claimer of a term before `n` marked itself, on the bucket's time as `node` reckons it (`age`)
/// (None: no mark is left, every one let its term go): what `replica::recover` gives the members it can't reach.
pub(crate) async fn marked_before(store: &Store, n: u64, node: At<'_>) -> Option<Duration> {
    let metas: Vec<_> = store.list(Some(&Path::from("cluster/alive"))).try_collect().await.ok()?;
    let newest = metas.iter().filter(|m| m.location.filename().and_then(|f| f.parse::<u64>().ok()).is_some_and(|k| k < n)).map(|m| m.last_modified).max()?;
    Some(Duration::from_millis(age(store, newest, Some(node)).await.max(0) as u64))
}

/// A claimer that let term `n` go to members that may lead (`replica::Unreached`) waits for one of them to claim a newer
/// one, as long as a mark takes to go stale (30 s), so that it claims nothing in their way meanwhile.
pub async fn newer_claimed(store: &Store, n: u64) {
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if latest(store).await.ok().flatten().is_some_and(|t| t.n > n) {
            return;
        }
    }
}

/// The newest term, if any.
pub async fn latest(store: &Store) -> Result<Option<Term>> {
    let Some(newest) = newest(store).await? else { return Ok(None) };
    Ok(Some(record(store, &newest.at).await?))
}

/// The newest term as a listing of the lake's leadership records shows it, with no record read: `prune` keeps them few.
pub struct Newest {
    at: Path, // its record, which names it by its number (`cluster/term/{n:020}`)
    since: chrono::DateTime<chrono::Utc>, // when the bucket stamped it
    n: Option<u64>, // None: a record not named so
    pub over: Option<u64>, // its number, when its leader said that it is over (`step_down`): nobody leads
}

/// The newest term, if any.
pub async fn newest(store: &Store) -> Result<Option<Newest>> {
    let all: Vec<_> = store.list(Some(&Path::from("cluster"))).try_collect().await?;
    let Some(m) = all.iter().filter(|m| m.location.as_ref().starts_with("cluster/term/")).max_by_key(|m| &m.location) else { return Ok(None) };
    let (at, since) = (m.location.clone(), m.last_modified);
    let n = at.filename().and_then(|n| n.parse().ok());
    Ok(Some(Newest { over: n.filter(|n| all.iter().any(|m| m.location == left_by(*n))), at, since, n }))
}

/// Was `t` a node's, by its record (a one-off writer's names no address)? One that can't be read counts as one.
pub async fn led(store: &Store, t: &Term) -> bool { !t.addr.is_empty() || record(store, &Path::from(format!("cluster/term/{:020}", t.n))).await.map_or(true, |t| !t.addr.is_empty()) }

/// Is term `n` nobody's yet, for certain?
pub async fn free(store: &Store, n: u64) -> bool { matches!(store.head(&Path::from(format!("cluster/term/{n:020}"))).await, Err(object_store::Error::NotFound { .. })) }

async fn record(store: &Store, at: &Path) -> Result<Term> { Ok(serde_json::from_slice(&store.get(at).await?.bytes().await?)?) }

fn mark_of(n: u64) -> Path { Path::from(format!("cluster/alive/{n:020}")) }

/// Try to become leader of term `n`: put-if-absent, so at most one node succeeds. (`addr` is
/// empty for a `pondra sql` INSERT recording its files: nothing to follow, just wait for it.)
pub async fn claim(store: &Store, n: u64, addr: &str, node: At<'_>) -> Result<Option<Term>> {
    Ok(claim_beside(store, n, addr, node, std::future::ready(())).await?.map(|(term, ())| term))
}

/// `claim`, with `beside` run beside the listing of the terms and our mark, so once our record is in: what it reads of the
/// term before is read by the leader of this one. Its answer comes with the term.
pub async fn claim_beside<T>(store: &Store, n: u64, addr: &str, node: At<'_>, beside: impl std::future::Future<Output = T>) -> Result<Option<(Term, T)>> {
    let claims = &node.claims;
    // (its id goes into the record: a process here can tell when we're gone; none reaches a lake in our memory)
    let lock = if crate::memory_lake::held_in_memory(store) { None } else { new_lock() };
    let bell = answers_bell(addr, crate::replica::Ack::given(node.node));
    let term = Term { n, addr: addr.into(), lock: lock.as_ref().map(|(id, ..)| id.clone()).unwrap_or_default(), bell };
    let lock = lock.map(|(_, path, f)| (path, f));
    let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
    match store.put_opts(&Path::from(format!("cluster/term/{n:020}")), serde_json::to_vec(&term)?.into(), opts).await {
        Ok(_) => {
            // (the term listing and our alive mark go at once, together: one round trip, not two. A newer term in the
            // listing means this claim was made from an older view, or it raced the next number and lost: a newer leader
            // holds the lake, so our mark goes, the lock with it, and we step aside. Our record stays: a later prune removes it.)
            let (listed, marked, beside) = futures::join!(stamped(store, "cluster/term"), mark_alive(store, n), beside);
            let read = node.wall_us(); // (as the listing came back: what our record's stamp in it is set against, `read_clock`)
            let listed = match (listed, marked) {
                (Ok(listed), Ok(())) => listed,
                (Err(e), _) | (_, Err(e)) => {
                    discard(lock);
                    return Err(e);
                }
            };
            if let Some((_, _, at)) = listed.iter().find(|(k, ..)| *k == n) {
                read_clock(node, *at, read);
            }
            let listed: Vec<(u64, Path)> = listed.into_iter().map(|(k, at, _)| (k, at)).collect();
            if listed.iter().any(|(k, _)| *k > n) {
                let _ = store.delete(&mark_of(n)).await;
                discard(lock);
                return Ok(None);
            }
            if let Some(held) = lock {
                claims.0.lock().unwrap().insert(n, held);
            }
            // (capped: a bucket that stalls can't hold the claim; the next claim prunes what this one didn't)
            let _ = tokio::time::timeout(Duration::from_secs(10), prune(store, n, &listed)).await;
            Ok(Some((term, beside)))
        }
        Err(object_store::Error::AlreadyExists { .. }) => {
            discard(lock); // someone else won the term
            Ok(None)
        }
        Err(e) => {
            discard(lock);
            Err(e.into())
        }
    }
}

/// The term a one-off writer claims: the next term with no address, once the lake has no holder (`holder`). While it is
/// held, `live` decides: an `Err` refuses (no claim is made), and an `Ok` waits for the holder (`wait_for`) and looks
/// again. (A backup waits for another one-off writer this way; a page's lake alone refuses one, `members::Alone::lead`.)
pub async fn claim_one_off(store: &Store, live: impl Fn(&Term) -> Result<()>, node: At<'_>) -> Result<Term> {
    loop {
        match holder(store, Some(node)).await? {
            Holder::Led(t) | Holder::Recording(t) => {
                live(&t)?;
                wait_for(store, &t, Some(node)).await;
            }
            Holder::Free(t) => {
                if let Some(term) = claim(store, t.map_or(1, |t| t.n + 1), "", node).await? {
                    return Ok(term);
                }
            }
        }
    }
}

/// The term a page takes at once on a store its caller holds alone: the next term over the newest, alive or not (`claim_one_off`
/// waits for a live one). Only a store no other process writes may take one, a kept page's folder under its Web Lock, where the
/// newest term's holder is gone. The old term's records stay until the next `claim` trims them.
pub async fn claim_owned(store: &Store, node: At<'_>) -> Result<Term> {
    loop {
        if let Some(term) = claim(store, latest(store).await?.map_or(1, |t| t.n + 1), "", node).await? {
            return Ok(term);
        }
    }
}

/// The numbered records under one leadership prefix (`cluster/term`, `cluster/alive` or `cluster/left`), each as its
/// number and location. A name that isn't a number is left out.
async fn numbered(store: &Store, prefix: &str) -> Result<Vec<(u64, Path)>> {
    Ok(stamped(store, prefix).await?.into_iter().map(|(k, at, _)| (k, at)).collect())
}

/// The same, each with when the bucket stamped it (its clock's).
async fn stamped(store: &Store, prefix: &str) -> Result<Vec<(u64, Path, chrono::DateTime<chrono::Utc>)>> {
    let metas: Vec<_> = store.list(Some(&Path::from(prefix))).try_collect().await?;
    Ok(metas.into_iter().filter_map(|m| Some((m.location.filename()?.parse::<u64>().ok()?, m.location, m.last_modified))).collect())
}

/// How far off the bucket's clock may be from a claimer's before its catalog ticks on the bucket's instead, in ms: past
/// what a stamp cut to the second (S3's) and the round trips of a reading hide.
pub(crate) const OFF_MS: i64 = 2_000;

/// What a claim reads of the bucket's clock: its new term record's stamp (`at`), from the listing it makes anyway, against
/// its machine's clock as that listing came back (`read_us`). The bucket is ahead by about the difference: a little
/// more, since the stamp was made as the record landed, a round trip before, and S3 cuts it to the second. Past `OFF_MS`
/// the lake's catalog ticks on its bucket's time from then on (`At::bucket_us`), a second over the reading so as not to
/// tick behind it, and the node says so once for that bucket. SlateDB refuses a tick behind the catalog's last: a leader
/// whose clock was more than 10 s behind the last leader's failed its first write, and again after every restart. The
/// lake's leases are judged on that time too (`age`). The reading is that bucket's alone (`NodeState::clocks`): another
/// lake the node claims, in another bucket or a folder, leaves it be (11-29 audit M2).
fn read_clock(node: At<'_>, at: chrono::DateTime<chrono::Utc>, read_us: u64) {
    let ahead = at.timestamp_millis() - (read_us / 1000) as i64;
    let set = if ahead.abs() > OFF_MS { ahead + 1_000 } else { 0 };
    let was = node.node.read_clock(node.lake, |r| std::mem::replace(r, Reading { ahead_ms: set, at: Some(Instant::now()) }).ahead_ms);
    if was != set && set != 0 {
        let (secs, way) = ((ahead.abs() as f64) / 1000.0, if ahead > 0 { "behind" } else { "ahead of" });
        eprintln!("this machine's clock is {secs:.1} s {way} the bucket's: its catalog ticks, and its leases are judged, on the bucket's time; keep its clock within a second or two (NTP)");
    }
}

/// What a node taking its own term back after a restart reads of the bucket's clock (`read_clock`): the reading its claim
/// made went with the process it restarted (a follower that claims the next term restarts to lead it). Its alive mark is
/// stamped again and read back: two calls, on a restart only.
pub async fn reread_clock(store: &Store, n: u64, node: At<'_>) {
    if mark_alive(store, n).await.is_err() {
        return; // (no reading: its catalog ticks on its own clock, as before)
    }
    let read = node.wall_us();
    if let Ok(m) = store.head(&mark_of(n)).await {
        read_clock(node, m.last_modified, read);
    }
}

/// How often a node reads the bucket's clock again to judge a mark by it (`age`), at most.
const READ_AGAIN: Duration = Duration::from_secs(60);

/// How old a mark stamped at `at` (by the bucket's clock) is, in ms, on the bucket's time as `node` reckons it
/// (`At::bucket_us`, its reading of that lake's bucket's; this machine's clock with no node). One that looks stale (30
/// s), or stamped more than `OFF_MS` ahead, is judged again once the node has read the bucket's clock (`read_bucket`),
/// unless it did in the last `READ_AGAIN`: a machine whose clock is ahead must not take a live leader for gone and claim its lake (a `pondra sql`
/// write fenced a live server so, and a member starting deposed it), nor one behind wait out a dead leader's mark. With
/// no node, which keeps no reading, the bucket's clock is read for that mark alone: DROP DATABASE, its PURGE, a branch's
/// drop and `pondra serve <folder>`'s sweep judge so before they delete a lake (`ddl::unled`; an asking node's reading is
/// of its own lake's bucket), and on this machine's clock a minute ahead a live leader's mark looked a minute old (11-29
/// audit H2).
async fn age(store: &Store, at: chrono::DateTime<chrono::Utc>, node: Option<At<'_>>) -> i64 {
    let age = || age_now(at, node);
    let a = age();
    match node {
        _ if a < 30_000 && a >= -OFF_MS => a,
        Some(n) if read_bucket(store, n).await => age(),
        Some(_) => a,
        // (the bucket ahead by its stamp less this machine's time as the stamp came back; one that can't be stamped is a
        // reach that can't write either, so it deletes and marks nothing: its own clock stands)
        None => match stamp_clock(store, crate::clock::wall_us).await {
            Some((stamp, read)) => crate::log::now_ms() as i64 + (stamp.timestamp_millis() - (read / 1000) as i64) - at.timestamp_millis(),
            None => a,
        },
    }
}

/// Stamps `cluster/clock` and reads the stamp back, two calls: the bucket's clock, and this machine's as the stamp came
/// back (`wall_us`, in µs). None when the bucket refused (a reach with read-only credentials). (A stamp another process
/// made since ours is later, and still the bucket's: no matter.)
async fn stamp_clock(store: &Store, wall_us: impl Fn() -> u64) -> Option<(chrono::DateTime<chrono::Utc>, u64)> {
    let clock = Path::from("cluster/clock");
    store.put(&clock, Vec::<u8>::new().into()).await.ok()?;
    let read = wall_us();
    Some((store.head(&clock).await.ok()?.last_modified, read))
}

/// Reads the bucket's clock (`read_clock`): stamps `cluster/clock` and reads the stamp back, two calls. False, with no
/// call, when the node read it in the last `READ_AGAIN` (a claim's reading counts), and false when the bucket refused (a
/// reach with read-only credentials): the reading it had stands.
async fn read_bucket(store: &Store, node: At<'_>) -> bool {
    let due = node.node.read_clock(node.lake, |r| {
        if r.at.is_some_and(|at| at.elapsed() < READ_AGAIN) {
            return false;
        }
        r.at = Some(Instant::now()); // (a refused one isn't tried again before then either)
        true
    });
    if !due {
        return false;
    }
    match stamp_clock(store, || node.wall_us()).await {
        Some((stamp, read)) => {
            read_clock(node, stamp, read);
            true
        }
        None => false,
    }
}

/// A node's claims, which tell its own terms' claimers apart from others on this machine (`gone_here`, `Ear`).
fn claims_of<'a>(node: Option<At<'a>>) -> Option<&'a Claims> { node.map(|n| &*n.node.claims) }

/// Deletes the leadership records below the newest `KEEP` terms (`n` is the newest). The claim's own listing of
/// `cluster/term` decides: only a lake holding more than twice `KEEP` terms lists `alive` and `left` (one round trip, both
/// at once) and deletes everything below the floor in one call (S3 deletes in batches). So most claims pay nothing more
/// than the listing they make. Nothing reads a superseded record (`superseded`). Errors are ignored: a record that didn't
/// go goes at a later claim.
async fn prune(store: &Store, n: u64, terms: &[(u64, Path)]) {
    if terms.len() <= 2 * KEEP as usize {
        return;
    }
    let floor = (n + 1).saturating_sub(KEEP); // (the newest KEEP terms stay: floor ..= n)
    let (alive, left) = futures::join!(numbered(store, "cluster/alive"), numbered(store, "cluster/left"));
    let rest = alive.unwrap_or_default().into_iter().chain(left.unwrap_or_default());
    let gone: Vec<object_store::Result<Path>> = terms.iter().cloned().chain(rest).filter(|(k, _)| *k < floor).map(|(_, at)| Ok(at)).collect();
    store.delete_stream(futures::stream::iter(gone).boxed()).collect::<Vec<_>>().await;
}

/// Is term `n` the newest still, for certain? The next one is nobody's, and its own record is there (`superseded`).
pub(crate) async fn newest_still(store: &Store, n: u64) -> bool {
    let (free, there) = futures::join!(free(store, n + 1), claimed(store, n));
    free && there
}

/// Is the leader of term `m` superseded? A newer term exists, or its own record is gone: `prune` keeps
/// the newest `KEEP`, so a term with `KEEP` newer ones after it has no record. Only a record that isn't
/// there counts (NotFound): a bucket that can't be reached says nothing, and a leader isn't restarted for it.
pub async fn superseded(store: &Store, m: u64) -> bool {
    if store.head(&Path::from(format!("cluster/term/{:020}", m + 1))).await.is_ok() {
        return true;
    }
    matches!(store.head(&Path::from(format!("cluster/term/{m:020}"))).await, Err(object_store::Error::NotFound { .. }))
}

/// The holder of term `n` is still here (the leader: every 10 s).
pub async fn mark_alive(store: &Store, n: u64) -> Result<()> {
    store.put(&mark_of(n), Vec::<u8>::new().into()).await?;
    Ok(())
}

/// The leader of term `n` marks it alive every 10 s, and whenever the bell rings (`listen`), until the task ends
/// (`write::lead`, a backup taken here, and a guest that leads: the node's stop ends it with its other tasks, before it gives its term back).
pub fn mark_every(tasks: &crate::spawns::Tasks, store: Store, n: u64) -> tokio::task::JoinHandle<()> {
    tasks.spawn_node(crate::spawns::Vital::Own, async move {
        let (mut due, mut bell) = (Instant::now() + Duration::from_secs(10), None);
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if listen(&store, &mut bell).await || Instant::now() >= due {
                let ok = mark_alive(&store, n).await.is_ok();
                due = Instant::now() + Duration::from_secs(if ok { 10 } else { 0 });
            }
        }
    })
}

pub const BELL: &str = "inbox/bell";

/// Ring the bell (`id`, the body, tells one ring from the next): did it ring? R2 takes one write a second to a key: a
/// ring refused (429) means another just rang, so a request in the inbox is answered (and the leader looks every 30 s
/// anyway: C5); but the leader may hear nothing new, so no writer waits for its answer to this one (`terms::Ear`).
pub async fn ring(store: &Store, id: &str) -> bool { store.put(&Path::from(BELL), id.as_bytes().to_vec().into()).await.is_ok() }

/// A claimer's ear: has the inbox's bell rung since the last look (`heard`)? One HEAD a second, a cheap request class
/// on S3 and R2, and its own turns of the bucket (`budget::urgent`), so a node busy with a scan still hears it. A first
/// look counts as a ring: one may have come while the claimer started, and the writer that rang waits for its mark.
pub async fn listen(store: &Store, heard: &mut Option<Option<(chrono::DateTime<chrono::Utc>, Option<String>)>>) -> bool {
    let bell = store.head(&Path::from(BELL)).await.ok().map(|m| (m.last_modified, m.e_tag));
    heard.replace(bell.clone()) != Some(bell)
}

/// What this process heard of claimers on other machines (`deaf`): None, one that didn't mark its term when rung (gone,
/// whatever its mark says: `alive`); Some, when one last did (it isn't rung again for `RUNG_AGAIN`). Keyed by the
/// store, the term and its lock file's id. The process's, not a node's: what is heard of a claimer elsewhere is the same
/// for any node here, and the CLI's `alive` reads it too; an answer older than `RUNG_AGAIN` is let go as one is written,
/// so it doesn't grow with each term.
static RUNG: Mutex<BTreeMap<(String, u64, String), Option<Instant>>> = Mutex::new(BTreeMap::new());

/// A claimer that answered its bell isn't rung again by `deaf` for this long: its mark, every 10 s, says it is alive
/// meanwhile, and goes stale in 30 s if it isn't. (A waiter or a follower outside the cluster's network rings this often,
/// no more. A request left in the inbox rings whatever: `inbox::send`.)
const RUNG_AGAIN: Duration = Duration::from_secs(30);

fn rung_key(store: &Store, t: &Term) -> (String, u64, String) { (store.to_string(), t.n, t.lock.clone()) }

/// How `Ear::rung` rings the bell: whatever (`ring`, for a request left in the inbox); only when there is an answer to
/// watch for (`deaf`); or for a claimer a follower can't reach, here too and just after an answer (`ring_slow`).
#[derive(Clone, Copy, PartialEq)]
enum Ring {
    Always,
    Watched,
    Slow,
}

/// A writer's watch on a claimer's mark, from the moment it rang the bell (`deaf`, `inbox::send`).
pub struct Ear {
    key: (String, u64, String),
    mark: Path,
    before: (chrono::DateTime<chrono::Utc>, Option<String>),
    rang: tokio::time::Instant,
}

impl Ear {
    /// Ring the inbox's bell (`id` its body), and watch whether term `t`'s claimer marks itself after it. None when its
    /// answer can't tell (see `deaf`), or the bucket refused the ring (the claimer may hear nothing new); the bell rings
    /// anyway, for the request just left in the inbox (`inbox::send`).
    pub async fn ring(store: &Store, t: Option<&Term>, id: &str, claims: Option<&Claims>) -> Option<Ear> { Ear::rung(store, t, id, Ring::Always, claims).await }

    /// `ring`, as `how` says (`Ring`).
    async fn rung(store: &Store, t: Option<&Term>, id: &str, how: Ring, claims: Option<&Claims>) -> Option<Ear> {
        let watch = match t {
            Some(t) => Ear::before(store, t, claims, how == Ring::Slow).await,
            None => None,
        };
        if watch.is_none() && how != Ring::Always {
            return None;
        }
        let rung = ring(store, id).await;
        let (key, mark, before) = watch.filter(|_| rung)?;
        Some(Ear { key, mark, before, rang: tokio::time::Instant::now() })
    }

    /// Ring term `t`'s claimer for a follower whose beats it stopped answering, though they weren't refused (`Cluster`'s
    /// `still_there`): on this machine too, where its lock file says only that its process lives, not that it runs
    /// (frozen, or busy). None when its claimer doesn't answer the bell (an older release's, a replicating one's) or the
    /// ring or its mark can't be read: it can't tell then.
    pub async fn ring_slow(store: &Store, t: &Term) -> Option<Ear> { Ear::rung(store, Some(t), &uuid::Uuid::new_v4().to_string(), Ring::Slow, None).await }

    /// Has it been `HEARD` since the ring? A claimer that marked itself once since then may have hung after: `Cluster`'s
    /// `still_there` rings it again, and keeps its term only on a new mark.
    pub fn old(&self) -> bool { self.rang.elapsed() >= HEARD }

    /// What a ring of term `t`'s claimer watches: its mark as it is now. None when its answer can't tell: an older
    /// release's claimer, one on this machine or that answered in `RUNG_AGAIN` (not `slow`: see `ring_slow`), or a mark
    /// that can't be read.
    async fn before(store: &Store, t: &Term, claims: Option<&Claims>, slow: bool) -> Option<((String, u64, String), Path, (chrono::DateTime<chrono::Utc>, Option<String>))> {
        // (its own claim, or one made on this machine by this user: the lock file decides, `gone_here`. A lake in this
        // process's memory has no claimer elsewhere)
        let held = claims.is_some_and(|c| c.0.lock().unwrap().contains_key(&t.n));
        let here = || held || lock_path(t).is_some_and(|p| p.exists()) || crate::memory_lake::held_in_memory(store);
        let key = rung_key(store, t);
        let lately = || RUNG.lock().unwrap_or_else(PoisonError::into_inner).get(&key).copied().flatten().is_some_and(|at| at.elapsed() < RUNG_AGAIN);
        if !t.bell || (!slow && (here() || lately())) {
            return None;
        }
        let mark = mark_of(t.n);
        let m = store.head(&mark).await.ok()?; // (no mark: `alive` says it's gone already)
        Some((key, mark, (m.last_modified, m.e_tag)))
    }

    /// Since the ring: Some(true), the claimer is gone (no mark in `HEARD`); Some(false), it marked itself, or let its
    /// term go; None, not yet.
    pub async fn gone(&self, store: &Store) -> Option<bool> {
        let now = match store.head(&self.mark).await {
            Ok(m) => (m.last_modified, m.e_tag),
            Err(_) => return Some(false), // (it let its term go, or stepped down: `alive` sees that itself)
        };
        let gone = match now != self.before {
            true => false,
            false if self.rang.elapsed() < HEARD => return None,
            false => true,
        };
        let mut rung = RUNG.lock().unwrap_or_else(PoisonError::into_inner);
        rung.retain(|_, at| at.is_none_or(|at| at.elapsed() < RUNG_AGAIN)); // (an old answer is let go as one is written; a `None` stays)
        rung.insert(self.key.clone(), (!gone).then(Instant::now));
        Some(gone)
    }
}

/// A writer elsewhere waits for term `t`'s claimer: is it gone, though its mark is fresh? Rings the bell, and a claimer
/// that doesn't mark itself in `HEARD` is (killed, or its machine is gone: nothing marks its term then), and `alive` says
/// so from then on, here (invariant 17). False at once where its answer can't tell: an older release's claimer
/// (`Term::bell`), one on this machine (`gone_here` decides), or one that answered in the last `RUNG_AGAIN`: then the bell
/// isn't rung. False too when the bucket refused the ring.
pub async fn deaf(store: &Store, t: &Term, node: Option<At<'_>>) -> bool {
    let Some(ear) = Ear::rung(store, Some(t), &uuid::Uuid::new_v4().to_string(), Ring::Watched, claims_of(node)).await else { return false };
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let Some(gone) = ear.gone(store).await {
            return gone;
        }
    }
}

/// A writer that would wait for holder `t` (a one-off writer recording, or a leader it can't reach): a second, then it
/// looks again. A holder that doesn't answer its bell (`deaf`) is gone, and `alive` says so from then on, so the wait is
/// over at once and the next look claims the lake. Each writer that waits for a one-off writer waits this way
/// (`Cluster::join`, `Cluster::guest`, `write::deliver`, `claim_one_off`), so a killed one is passed in about 5 s. One on
/// this machine is waited for by its lock file, which costs the bucket nothing: the wait is over as soon as it lets go.
pub async fn wait_for(store: &Store, t: &Term, node: Option<At<'_>>) {
    if deaf(store, t, node).await {
        return;
    }
    let (asked, step) = (tokio::time::Instant::now(), Duration::from_millis(if held_here(t) { 10 } else { 1000 }));
    loop {
        tokio::time::sleep(step).await;
        if asked.elapsed() >= Duration::from_secs(1) || !held_here(t) {
            return;
        }
    }
}

/// The age of a record stamped `at`, by the bucket's clock as `node` has it now: what `age` begins with.
fn age_now(at: chrono::DateTime<chrono::Utc>, node: Option<At<'_>>) -> i64 { node.map_or(crate::log::now_ms() as i64, |n| (n.bucket_us() / 1000) as i64) - at.timestamp_millis() }

/// `deaf` said so of term `t`'s claimer, in this process.
fn deaf_here(store: &Store, t: &Term) -> bool { RUNG.lock().unwrap_or_else(PoisonError::into_inner).get(&rung_key(store, t)).is_some_and(Option::is_none) }

/// Is the holder of term `t` alive? A claim made on this machine is alive while its process holds
/// its lock file; anywhere else, it is alive if it marked itself alive in the last 30 s (on the bucket's time as `node`
/// reckons it: `age`), and didn't leave its bell unanswered when this process rang it (`deaf`).
pub async fn alive(store: &Store, t: &Term, node: Option<At<'_>>) -> bool {
    if gone_here(t, claims_of(node)) || deaf_here(store, t) {
        return false; // a claimer on this machine that ended can't be alive, whatever its mark says; nor one elsewhere that didn't answer
    }
    // (a leader that stepped down isn't alive, whatever its mark says: its last mark, in flight
    // as it stepped down, can land after `release` took it away)
    marked(store, store.head(&mark_of(t.n)).await, node).await && !stepped_down(store, t.n).await
}

/// Until the leader of term `t`, which one that never beats waits for an answer of, is gone: looked at every ten seconds
/// (`alive`: two requests), and once more five seconds after a look that finds it gone, so that an answer it sent as it let
/// go comes first. A frozen leader is passed so in about 45 s, and one that marks itself is waited for as long as it works.
pub async fn over(store: &Store, t: &Term, node: Option<At<'_>>) {
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        if !alive(store, t, node).await {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if !alive(store, t, node).await {
                return;
            }
        }
    }
}

/// Does a term's mark, as read, say that its holder is here (`alive`, past the checks made here, and `stepped_down`)?
async fn marked(store: &Store, mark: object_store::Result<object_store::ObjectMeta>, node: Option<At<'_>>) -> bool {
    match mark {
        Ok(m) => age(store, m.last_modified, node).await < 30_000,
        Err(object_store::Error::NotFound { .. }) => false,
        // (a mark that can't be read just now says nothing of its leader: a failed or lost read must not make a live
        // leader look gone, or a `pondra sql` writing beside it claims the next term and fences it out. The sim found it)
        Err(_) => true,
    }
}

/// A one-off writer is done: whoever comes next doesn't wait for its mark to go stale, nor for its
/// lock file to be let go.
pub async fn release(store: &Store, n: u64, claims: &Claims) {
    let _ = store.delete(&mark_of(n)).await;
    let held = claims.0.lock().unwrap().remove(&n);
    discard(held);
}

/// This user's folder of claim lock files, in the temp folder: per user on macOS and Windows, and
/// named by the user's id on Linux, where `/tmp` is shared. Made 0700, and used only while it is
/// ours alone, so no other user can take a lock away (and make a live leader look gone): `scratch::own_dir`.
/// Its base is the temp folder, never the spill folder: every process on the machine must find the
/// same one (invariant 370). None: the claims go on without locks, and the mark decides.
/// A platform with no disk (a page: `Scratch::disk`) has no temp folder (`temp_dir` panics there), so there are none.
pub fn lock_dir() -> Option<PathBuf> {
    if !crate::scratch::process().disk() {
        return None;
    }
    crate::scratch::own_dir(&std::env::temp_dir(), "pondra-terms").ok()
}

/// Where term `t`'s lock file would be here: its id is trusted only as 32 hex characters (it comes
/// from the bucket, so it must never become a path).
pub fn lock_path(t: &Term) -> Option<PathBuf> {
    let ok = t.lock.len() == 32 && t.lock.bytes().all(|b| b.is_ascii_hexdigit());
    ok.then(|| lock_dir().map(|d| d.join(format!("{}.lock", t.lock)))).flatten()
}

pub fn open_lock(path: &std::path::Path) -> std::io::Result<std::fs::File> { std::fs::OpenOptions::new().read(true).write(true).open(path) }

/// A new claim's lock file: a random id (written into the term record) and the file, locked by this
/// process. None when the folder can't take one: the claim goes on without it, and the next writer
/// waits for the mark, as before.
fn new_lock() -> Option<(String, PathBuf, std::fs::File)> {
    let dir = lock_dir()?;
    sweep_locks(&dir);
    let id = uuid::Uuid::new_v4().simple().to_string();
    let path = dir.join(format!("{id}.lock"));
    let f = std::fs::OpenOptions::new().read(true).write(true).create_new(true).open(&path).ok()?;
    if f.try_lock().is_ok() {
        return Some((id, path, f));
    }
    discard(Some((path, f)));
    None
}

/// Removes the lock files of claims whose process has ended: files a day old that nobody holds. Best
/// effort. (The age keeps the sweep off any claim made just now.)
fn sweep_locks(dir: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for e in entries.flatten() {
        let path = e.path();
        let old = e.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|age| age > Duration::from_secs(24 * 3600));
        if !old || !path.extension().is_some_and(|x| x == "lock") {
            continue;
        }
        let Ok(f) = open_lock(&path) else { continue };
        if f.try_lock().is_ok() {
            drop(f); // (Windows can't delete a file that's open)
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// Lets go of a claim's lock file and removes it (best effort).
fn discard(held: Option<(PathBuf, std::fs::File)>) {
    if let Some((path, f)) = held {
        drop(f); // (Windows can't delete a file that's open)
        let _ = std::fs::remove_file(path);
    }
}

/// What a claim's lock file says: nothing while its process runs, `restarting <ms>` from when it
/// restarts itself (`restart`) until it takes the lock back (`relock`).
pub fn say(f: &std::fs::File, what: &str) {
    use std::io::{Seek, Write};
    let mut f = f;
    let _ = f.set_len(0).and_then(|_| f.seek(std::io::SeekFrom::Start(0))).and_then(|_| f.write_all(what.as_bytes()));
}

/// Does a process on this machine hold term `t`'s lock file?
fn held_here(t: &Term) -> bool { lock_path(t).and_then(|p| open_lock(&p).ok()).is_some_and(|f| f.try_lock().is_err()) }

/// Has the process that claimed term `t` on this machine ended? Its lock file is here, nobody holds
/// it, and it didn't say it was restarting in the last 30 s (an exec lets go of the lock, and so does
/// a restart on Windows: the claimer is coming back, so it isn't gone). A claim made on another
/// machine, or by another user, has no file here: its mark decides, as invariant 17 asks.
pub fn gone_here(t: &Term, claims: Option<&Claims>) -> bool {
    let Some(path) = lock_path(t) else { return false };
    if claims.is_some_and(|c| c.0.lock().unwrap().contains_key(&t.n)) {
        return false; // this very process holds it (its node's claims)
    }
    let Ok(mut f) = open_lock(&path) else { return false };
    if f.try_lock().is_err() {
        return false; // its claimer holds it (a lock taken here ends with `f`)
    }
    let mut said = String::new();
    let _ = std::io::Read::read_to_string(&mut f, &mut said);
    let restarting = said.strip_prefix("restarting ").and_then(|ms| ms.parse::<u64>().ok());
    !restarting.is_some_and(|ms| crate::log::now_ms().saturating_sub(ms) < 30_000)
}

/// Who holds a lake's leadership, as a writer or a guest reads it: the newest term when it is alive, led by a node
/// (`Led`) or recorded by a one-off writer, which has no address (`Recording`); otherwise `Free`, with the newest term if
/// there is one, so that the next claim numbers from it.
pub enum Holder {
    Led(Term),
    Recording(Term),
    Free(Option<Term>),
}

/// The lake's holder now (`Holder`). (A node's start, a guest and a one-off writer each look here first.)
pub async fn holder(store: &Store, node: Option<At<'_>>) -> Result<Holder> { held(store, newest(store).await?, node).await }

/// `holder`, of the newest term as it was listed. A lake whose newest term is over is free, with that term's number and nothing
/// else of it: its record isn't read (`led`).
/// A node's term with no mark is one that let it go, or one being claimed just now, whose record is in and its mark not
/// yet (`claim_beside`): nodes started together would each take the next one over it, and the lake lose its leader as its
/// first client writes. So a record younger than `CLAIMING` is looked at again until its mark is there. (A one-off
/// writer lets its term go that young each time, and nobody waits for that one.)
pub async fn held(store: &Store, newest: Option<Newest>, node: Option<At<'_>>) -> Result<Holder> {
    let Some(newest) = newest else { return Ok(Holder::Free(None)) };
    if let Some(n) = newest.over {
        return Ok(Holder::Free(Some(Term::unnamed(n))));
    }
    // (its record, its mark, and whether it stepped down since it was listed: one round trip)
    let of = |n: u64| async move {
        let mark = mark_of(n);
        futures::join!(store.head(&mark), stepped_down(store, n))
    };
    let (t, mark) = futures::join!(record(store, &newest.at), futures::future::OptionFuture::from(newest.n.map(of)));
    let (t, looked) = (t?, tokio::time::Instant::now());
    let gone = || gone_here(&t, claims_of(node)) || deaf_here(store, &t);
    let young = || looked.elapsed() < CLAIMING && age_now(newest.since, node).unsigned_abs() < CLAIMING.as_millis() as u64;
    let alive = match mark {
        Some((mut mark, mut over)) if newest.n == Some(t.n) => {
            while !over && matches!(mark, Err(object_store::Error::NotFound { .. })) && !t.addr.is_empty() && !gone() && young() {
                tokio::time::sleep(Duration::from_millis(100)).await;
                (mark, over) = of(t.n).await;
            }
            !over && !gone() && marked(store, mark, node).await
        }
        _ => alive(store, &t, node).await, // (a record not named by its number: its mark read after it)
    };
    Ok(match alive {
        true if t.addr.is_empty() => Holder::Recording(t),
        true => Holder::Led(t),
        false => Holder::Free(Some(t)),
    })
}

/// The leader of term `n` stops, drained (`drain.rs`): it says so (`cluster/left/{n}`), so its
/// followers take over at once instead of waiting out the lease, and releases its term. `log_end`: the number of the
/// catalog log's last file, when its catalog closed whole, so no write of this term can come after it (`Kv::log_end`);
/// a one-off writer that finds the log ending there goes on from it without opening the store (`log_left_at`, ADR-094).
/// None: the file is empty, as every release before wrote it, and says only that the leader is gone.
pub async fn step_down(store: &Store, n: u64, claims: &Claims, log_end: Option<u64>) {
    let says = log_end.map_or(String::new(), |end| end.to_string());
    let (path, create) = (left_by(n), PutOptions { mode: PutMode::Create, ..Default::default() });
    let _ = futures::join!(store.put_opts(&path, says.into(), create), release(store, n, claims));
}

/// Where the leader of term `n` says it left (`step_down`).
fn left_by(n: u64) -> Path { Path::from(format!("cluster/left/{n:020}")) }

/// Is term `n` claimed? (One request, where `latest` lists and reads.)
pub async fn claimed(store: &Store, n: u64) -> bool { store.head(&Path::from(format!("cluster/term/{n:020}"))).await.is_ok() }

/// Has the leader of term `n` stepped down?
pub async fn stepped_down(store: &Store, n: u64) -> bool { store.head(&left_by(n)).await.is_ok() }

/// The number of the log's last file as the leader of term `n` left it, if it said so (`step_down`): nothing of that term
/// or of one before comes after it, now or later. None: it is still there, was killed, or didn't close whole.
pub async fn log_left_at(store: &Store, n: u64) -> Option<u64> { log_end(store.get(&left_by(n)).await.ok()?).await }

async fn log_end(left: object_store::GetResult) -> Option<u64> { std::str::from_utf8(&left.bytes().await.ok()?).ok()?.parse().ok() }

/// `log_left_at`, which also reads the bucket's clock by its answer (`net::BucketTime`), for a writer that claims nothing to read it
/// by (`read_clock`): its catalog ticks on the bucket's time all the same. None too where the answer tells no time.
/// (The bucket answered between the two times this machine's clock had: only what is outside of them is a clock that is
/// off, so an answer heard late is none.)
pub async fn log_left_at_by(store: &Store, n: u64, node: At<'_>) -> Option<u64> {
    let sent = chrono::DateTime::from_timestamp_micros(node.wall_us() as i64)?;
    let left = store.get(&left_by(n)).await.ok()?;
    let heard = chrono::DateTime::from_timestamp_micros(node.wall_us() as i64)?;
    let crate::net::BucketTime(at) = *left.extensions.get()?;
    read_clock(node, at, at.clamp(sent, heard.max(sent)).timestamp_micros() as u64);
    log_end(left).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn elsewhere(n: u64, bell: bool) -> Term { Term { n, addr: String::new(), lock: String::new(), bell } }

    #[tokio::test(start_paused = true)] // (on paused time: its waits pass at once, on the clock `alive` and `deaf` read)
    async fn a_claimer_that_marks_when_rung_is_alive() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let node = crate::node_state::NodeState::unhosted();
        let t = elsewhere(9_001, true);
        mark_alive(&store, 9_001).await.unwrap();
        let marks = mark_every(&node.tasks, store.clone(), 9_001); // (its first look counts as a ring: a mark a second in)
        assert!(!deaf(&store, &t, Some(node.at("memory://t"))).await);
        assert!(alive(&store, &t, Some(node.at("memory://t"))).await);
        let rang = (tokio::time::Instant::now(), bell(&store).await);
        assert!(!deaf(&store, &t, Some(node.at("memory://t"))).await, "answered a moment ago: not rung again");
        assert!(rang.0.elapsed() < Duration::from_millis(100));
        assert_eq!(bell(&store).await, rang.1, "the bell isn't rung");
        marks.abort();
    }

    /// The bell's last ring (its body), if it rang.
    async fn bell(store: &Store) -> Option<bytes::Bytes> { Some(store.get(&Path::from(BELL)).await.ok()?.bytes().await.unwrap()) }

    #[test]
    fn a_replicating_node_s_silence_isnt_its_end() {
        use crate::replica::Ack::{Auto, Durable, Replicated};
        assert!(answers_bell("", Durable) && answers_bell("", Replicated { copies: 2 }), "a one-off writer has no followers");
        assert!(answers_bell("10.0.0.1:8080", Durable));
        assert!(!answers_bell("10.0.0.1:8080", Replicated { copies: 2 }), "its followers hold acknowledged changes: its mark alone decides");
        assert!(answers_bell("10.0.0.1:8080", Auto { copies: 2 }), "a lone node acknowledges once durable, and is passed in 5 s when it dies");
    }

    #[tokio::test(start_paused = true)] // (on paused time: its waits pass at once, on the clock `alive` and `deaf` read)
    async fn a_claimer_that_doesnt_mark_when_rung_is_gone() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let node = crate::node_state::NodeState::unhosted();
        let t = elsewhere(9_002, true);
        mark_alive(&store, 9_002).await.unwrap(); // (fresh: its process was killed a moment after)
        assert!(alive(&store, &t, Some(node.at("memory://t"))).await);
        let rang = tokio::time::Instant::now();
        assert!(deaf(&store, &t, Some(node.at("memory://t"))).await);
        assert!(rang.elapsed() >= HEARD);
        assert!(!alive(&store, &t, Some(node.at("memory://t"))).await, "gone, whatever its mark says");
        // (an older release's claimer doesn't answer the bell: its mark alone decides)
        let old = elsewhere(9_003, false);
        mark_alive(&store, 9_003).await.unwrap();
        let rung = bell(&store).await;
        assert!(!deaf(&store, &old, Some(node.at("memory://t"))).await && alive(&store, &old, Some(node.at("memory://t"))).await);
        assert_eq!(bell(&store).await, rung, "nothing to watch for: no ring");
        assert!(marked_before(&store, 9_003, node.at("memory://t")).await.is_some_and(|d| d < Duration::from_secs(30)), "9,002's mark, a moment ago");
        assert!(marked_before(&store, 9_002, node.at("memory://t")).await.is_none(), "no term before it was marked");
    }

    #[tokio::test(start_paused = true)] // (on paused time: its waits pass at once, on the clock `alive` and `deaf` read)
    async fn a_one_off_writer_passes_a_recorder_that_doesnt_answer_its_bell() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let node = crate::node_state::NodeState::unhosted();
        let killed = Term { n: 9_004, addr: String::new(), lock: String::new(), bell: true };
        store.put(&Path::from(format!("cluster/term/{:020}", 9_004)), serde_json::to_vec(&killed).unwrap().into()).await.unwrap();
        mark_alive(&store, 9_004).await.unwrap(); // (fresh: its process was killed a moment after, and nothing marks it again)
        let waited = tokio::time::Instant::now();
        let won = claim_one_off(&store, |_| Ok(()), node.at("memory://t")).await.unwrap();
        assert_eq!(won.n, 9_005, "the killed recorder's term is passed");
        assert!(waited.elapsed() < Duration::from_secs(10), "passed within 10 s");
        release(&store, 9_005, &node.claims).await;
    }

    /// Term `n`'s record, as one with no lock file here writes it: a node's at `addr`, or a one-off writer's ("").
    async fn recorded(store: &Store, n: u64, addr: &str) {
        let t = Term { addr: addr.into(), ..elsewhere(n, true) };
        store.put(&Path::from(format!("cluster/term/{n:020}")), serde_json::to_vec(&t).unwrap().into()).await.unwrap();
    }

    #[tokio::test(start_paused = true)] // (on paused time: its waits pass at once)
    async fn a_term_being_claimed_is_not_free() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let node = crate::node_state::NodeState::unhosted();
        let found = async || {
            let looked = tokio::time::Instant::now();
            (holder(&store, Some(node.at("memory://t"))).await.unwrap(), looked.elapsed())
        };
        let at_once = Duration::from_millis(50);
        // (a term that is over, its leader says, and a one-off writer's that let it go: free at once, however young. They come
        // first: a record's age is on the wall's clock, which each wait below moves on)
        recorded(&store, 9_011, "10.0.0.1:8080").await;
        step_down(&store, 9_011, &node.claims, None).await;
        assert!(matches!(found().await, (Holder::Free(Some(t)), took) if t.n == 9_011 && took < at_once));
        recorded(&store, 9_012, "").await;
        assert!(matches!(found().await, (Holder::Free(Some(t)), took) if t.n == 9_012 && took < at_once));
        // (a node's record is in, and its mark comes later: a look between the two finds no free lake)
        recorded(&store, 9_013, "10.0.0.1:8080").await;
        let marks = tokio::spawn({
            let store = store.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                mark_alive(&store, 9_013).await.unwrap();
            }
        });
        assert!(matches!(found().await, (Holder::Led(t), _) if t.n == 9_013), "its claimer leads, once it has marked itself");
        marks.await.unwrap();
        // (one killed between the two never marks itself: free, no later than one that doesn't answer its bell. By then its
        // record is older than that, and a look finds it free at once)
        recorded(&store, 9_014, "10.0.0.1:8080").await;
        assert!(matches!(found().await, (Holder::Free(Some(t)), took) if t.n == 9_014 && took > at_once && took <= CLAIMING + Duration::from_millis(100)));
        assert!(matches!(found().await, (Holder::Free(Some(t)), took) if t.n == 9_014 && took < at_once));
    }

    #[tokio::test]
    async fn a_one_off_writer_refused_by_a_live_holder_claims_nothing() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let node = crate::node_state::NodeState::unhosted();
        let recording = Term { n: 9_006, addr: String::new(), lock: String::new(), bell: true };
        store.put(&Path::from(format!("cluster/term/{:020}", 9_006)), serde_json::to_vec(&recording).unwrap().into()).await.unwrap();
        mark_alive(&store, 9_006).await.unwrap();
        let asked = tokio::time::Instant::now();
        let refused = claim_one_off(&store, |_| Err(anyhow::anyhow!("a live recorder")), node.at("memory://t")).await;
        assert!(refused.is_err(), "live says no: refused");
        assert!(asked.elapsed() < Duration::from_millis(500), "refused at once, not after a wait");
        assert_eq!(latest(&store).await.unwrap().map(|t| t.n), Some(9_006), "no term was claimed");
    }

    /// The numbers of the records under `prefix`, sorted.
    async fn numbers(store: &Store, prefix: &str) -> Vec<u64> {
        let metas: Vec<_> = store.list(Some(&Path::from(prefix))).try_collect().await.unwrap();
        let mut out: Vec<u64> = metas.iter().filter_map(|m| m.location.filename()?.parse().ok()).collect();
        out.sort();
        out
    }

    /// Two nodes in one process lead two lakes at the same term number: one's release lets go of its own claim alone (one
    /// map for the process, keyed by the term's number, let go of the other's lock too, and its lake looked ended here).
    #[tokio::test]
    async fn two_nodes_claims_at_one_term_keep_apart() {
        if lock_dir().is_none() {
            return; // (no folder for lock files here: nothing to tell apart)
        }
        let (a, b) = (crate::node_state::NodeState::unhosted(), crate::node_state::NodeState::unhosted());
        let folder = || crate::store::open_store(&std::env::temp_dir().join(format!("pondra-claims-{}", uuid::Uuid::new_v4().simple())).to_string_lossy(), None).unwrap().1;
        let (lake_a, lake_b) = (folder(), folder());
        let ta = claim(&lake_a, 1, "", a.at("memory://a")).await.unwrap().expect("lake a's first term");
        claim(&lake_b, 1, "", b.at("memory://b")).await.unwrap().expect("lake b's first term");
        release(&lake_b, 1, &b.claims).await;
        assert!(a.claims.0.lock().unwrap().contains_key(&1), "a's claim is a's still");
        assert!(!b.claims.0.lock().unwrap().contains_key(&1), "b's is gone");
        assert!(!gone_here(&ta, None), "lake a's claimer still holds its lock file");
        release(&lake_a, 1, &a.claims).await;
    }

    #[tokio::test]
    async fn a_wait_on_this_machine_ends_as_the_term_is_let_go() {
        if lock_dir().is_none() {
            return; // (no folder for lock files here: a wait is a second)
        }
        let (a, b) = (crate::node_state::NodeState::unhosted(), crate::node_state::NodeState::unhosted());
        let lake = crate::store::open_store(&std::env::temp_dir().join(format!("pondra-wait-{}", uuid::Uuid::new_v4().simple())).to_string_lossy(), None).unwrap().1;
        let t = claim(&lake, 1, "", a.at("memory://a")).await.unwrap().expect("the lake's first term");
        let asked = tokio::time::Instant::now();
        let recording = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            release(&lake, 1, &a.claims).await;
        };
        tokio::join!(wait_for(&lake, &t, Some(b.at("memory://a"))), recording);
        assert!((Duration::from_millis(200)..Duration::from_millis(600)).contains(&asked.elapsed()), "{:?}", asked.elapsed());
        assert!(matches!(holder(&lake, Some(b.at("memory://a"))).await.unwrap(), Holder::Free(Some(t)) if t.n == 1));
    }

    #[tokio::test]
    async fn a_claim_keeps_the_newest_sixteen_once_the_lake_has_more_than_thirty_two() {
        let node = crate::node_state::NodeState::unhosted();
        let dir = std::env::temp_dir().join(format!("pondra-prune-{}", uuid::Uuid::new_v4().simple()));
        let folder = crate::store::open_store(&dir.to_string_lossy(), None).unwrap().1;
        let url = format!("memory://prune-{}", uuid::Uuid::new_v4().simple());
        let memory = crate::memory_lake::store(&url);
        for store in [folder.clone(), memory.clone()] {
            // (40 terms; each leader marked alive and never let go, a crash's marks too; three terms stepped down)
            for n in 1..=40u64 {
                let term = Term { n, addr: String::new(), lock: String::new(), bell: false };
                store.put(&Path::from(format!("cluster/term/{n:020}")), serde_json::to_vec(&term).unwrap().into()).await.unwrap();
                store.put(&Path::from(format!("cluster/alive/{n:020}")), Vec::<u8>::new().into()).await.unwrap();
            }
            for n in [2u64, 9, 30] {
                store.put(&Path::from(format!("cluster/left/{n:020}")), Vec::<u8>::new().into()).await.unwrap();
            }
            assert_eq!(numbers(&store, "cluster/term").await.len(), 40);
            let won = claim(&store, 41, "", node.at("memory://t")).await.unwrap().expect("term 41 is none's");
            assert_eq!(won.n, 41);
            // (41 is more than 32: the claim's own listing deletes what is below the newest 16, before it returns)
            let (want, kept_left) = ((26..=41).collect::<Vec<u64>>(), vec![30u64]);
            assert_eq!(numbers(&store, "cluster/term").await, want, "the newest 16 terms stay");
            assert_eq!(numbers(&store, "cluster/alive").await, want, "the crashed term's mark is gone with its term");
            assert_eq!(numbers(&store, "cluster/left").await, kept_left, "the stepped-down terms below the newest 16 are gone");
            assert_eq!(latest(&store).await.unwrap().map(|t| t.n), Some(41), "latest answers the newest");
            release(&store, 41, &node.claims).await;
        }
        crate::memory_lake::forget_memory(&url);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(start_paused = true)] // (on paused time: its waits pass at once)
    async fn holder_tells_a_led_a_recorded_and_a_free_lake_apart() {
        async fn with_term(n: u64, addr: &str, marked: bool) -> Store {
            let store: Store = Arc::new(object_store::memory::InMemory::new());
            let term = Term { n, addr: addr.into(), lock: String::new(), bell: false };
            store.put(&Path::from(format!("cluster/term/{n:020}")), serde_json::to_vec(&term).unwrap().into()).await.unwrap();
            if marked {
                mark_alive(&store, n).await.unwrap();
            }
            store
        }
        let node = crate::node_state::NodeState::unhosted();
        let empty: Store = Arc::new(object_store::memory::InMemory::new());
        assert!(matches!(holder(&empty, Some(node.at("memory://t"))).await.unwrap(), Holder::Free(None)), "no term: free");
        assert!(matches!(holder(&with_term(4, "10.0.0.1:9000", true).await, Some(node.at("memory://t"))).await.unwrap(), Holder::Led(t) if t.n == 4), "alive with an address: led");
        assert!(matches!(holder(&with_term(5, "", true).await, Some(node.at("memory://t"))).await.unwrap(), Holder::Recording(t) if t.n == 5), "alive with none: recording");
        assert!(matches!(holder(&with_term(6, "10.0.0.1:9000", false).await, Some(node.at("memory://t"))).await.unwrap(), Holder::Free(Some(t)) if t.n == 6), "not marked: free, numbered from it");
    }

    #[tokio::test(start_paused = true)] // (on paused time: a bucket 50 ms away, whose waits pass at once)
    async fn the_holder_is_looked_up_in_two_round_trips_and_a_lake_left_in_one() {
        let trip = Duration::from_millis(50);
        let node = crate::node_state::NodeState::unhosted();
        // (the listing, then the record, its mark and whether its leader stepped down side by side; the listing alone shows a term that is over)
        for (marked, over, trips) in [(false, false, 2u32), (true, false, 2), (true, true, 1)] {
            let store: Store = Arc::new(object_store::memory::InMemory::new());
            let addr = if marked { "10.0.0.1:9000" } else { "" }; // (not marked: one that let it go; a node's as young as this is waited for, `CLAIMING`)
            let term = Term { n: 7, addr: addr.into(), lock: String::new(), bell: false };
            store.put(&Path::from(format!("cluster/term/{:020}", 7)), serde_json::to_vec(&term).unwrap().into()).await.unwrap();
            if marked {
                mark_alive(&store, 7).await.unwrap();
            }
            if over {
                store.put(&Path::from(format!("cluster/left/{:020}", 7)), Vec::<u8>::new().into()).await.unwrap();
            }
            let far: Store = Arc::new(object_store::throttle::ThrottledStore::new(store, object_store::throttle::ThrottleConfig { wait_get_per_call: trip, wait_list_per_call: trip, ..Default::default() }));
            let began = tokio::time::Instant::now();
            let found = holder(&far, Some(node.at("memory://t"))).await.unwrap();
            assert_eq!(began.elapsed(), trip * trips, "marked {marked}, over {over}: the holder took {:?}, {trips} round trips of {trip:?} wanted", began.elapsed());
            match marked && !over {
                true => assert!(matches!(found, Holder::Led(t) if t.n == 7)),
                false => assert!(matches!(found, Holder::Free(Some(t)) if t.n == 7)),
            }
        }
    }

    #[tokio::test]
    async fn a_claim_behind_a_newer_term_steps_aside() {
        let store: Store = Arc::new(object_store::memory::InMemory::new());
        let node = crate::node_state::NodeState::unhosted();
        for n in 30..=50u64 {
            let term = Term { n, addr: String::new(), lock: String::new(), bell: false };
            store.put(&Path::from(format!("cluster/term/{n:020}")), serde_json::to_vec(&term).unwrap().into()).await.unwrap();
        }
        assert!(claim(&store, 20, "", node.at("memory://t")).await.unwrap().is_none(), "term 50 is newer: a claim of 20 steps aside");
        assert_eq!(latest(&store).await.unwrap().map(|t| t.n), Some(50), "latest stays the newest");
        assert!(numbers(&store, "cluster/alive").await.is_empty(), "a claim that steps aside marks nothing alive");
    }

    #[tokio::test]
    async fn a_leader_is_superseded_by_a_newer_term_or_by_its_own_going() {
        async fn terms_at(ns: &[u64]) -> Store {
            let store: Store = Arc::new(object_store::memory::InMemory::new());
            for n in ns {
                store.put(&Path::from(format!("cluster/term/{n:020}")), Vec::<u8>::new().into()).await.unwrap();
            }
            store
        }
        assert!(superseded(&terms_at(&[5, 6]).await, 5).await, "term 6 is there: 5 is superseded");
        assert!(superseded(&terms_at(&[20]).await, 5).await, "5 and 6 are both pruned: 5's own record is gone");
        assert!(!superseded(&terms_at(&[4, 5]).await, 5).await, "5 is the newest: its record is there and 6 isn't");
        assert!(!superseded(&terms_at(&[5]).await, 5).await, "only 5 is there: nothing newer");
    }
}
