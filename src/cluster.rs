//! Cluster mode. Every node is the same binary pointed at the same bucket; there is no
//! coordination service. The bucket and plain HTTP are enough:
//!
//! * The leader is the one catalog writer. Leadership is a term number: `cluster/term/{n}` is
//!   created put-if-absent, so exactly one node wins each term, and SlateDB fencing guarantees
//!   an older leader can no longer commit (it exits).
//! * Followers answer SQL from the bucket themselves and forward writes to the leader.
//! * Liveness is HTTP: followers heartbeat the leader every second and get back the member list,
//!   which decides who runs which streaming-task shard. If the leader stays unreachable for
//!   `LEASE` and no other member has heard from it either, a follower claims the next term and
//!   restarts itself as the leader. (The check keeps one badly connected follower from
//!   deposing a healthy leader.)
//! * The leader also marks itself alive in the bucket every 10 s (`cluster/alive/{n}`), for
//!   machines outside the cluster: a node starting on an idle lake leads at once instead of
//!   waiting out a lease, and a `pondra sql` INSERT never deposes a leader it merely can't reach.
//!   A claimer also holds a lock file in this machine's temp folder (named in its term record), so
//!   a process on the same machine knows at once that a killed claimer is gone. Another machine
//!   has no file to look at: it rings the inbox's bell, which a claimer answers with a mark within
//!   a second or two (`listen`), and one that doesn't answer in `HEARD` is gone (`deaf`); but not a
//!   replicating leader, whose followers hold acknowledged changes: its mark alone decides. A leader
//!   killed and started again takes the next term: only its own restart takes its term back.
use crate::calls::Call;
use crate::log::now_ms;
use crate::needs::Need;
use crate::kv;
use crate::members::{self, Members};
use crate::lifecycle::{Beside, Guest};
use crate::replica::ReplicaLog;
use crate::store::{Frame, Lake, Store};
use crate::unled::{Began, Unled};
use crate::terms::{alive, claim, deaf, free, gone_here, held, holder, latest, led, listen, lock_dir, lock_path, log_left_at_by, mark_alive, newest, Newest, open_lock, reread_clock, say, stepped_down, superseded, wait_for, Ear, Holder, Term, LEASE};
use anyhow::Result;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use crate::clock::Instant;
use std::time::Duration;

const STARTUP: Duration = Duration::from_secs(30); // a new leader may need this long to open the catalog

/// What a node says to its leader beside its release: the oldest start (ms, its clock) of its running statements and the
/// header that says it (`readings.rs`, which its host knows and this module doesn't name), None while none runs.
pub type Said = Arc<dyn Fn() -> Option<(&'static str, u64)> + Send + Sync>;
const CUT_OFF: Duration = Duration::from_secs(15); // a leader that hasn't reached the bucket this long steps aside
const THERE: Duration = Duration::from_secs(60); // how long past its lease a leader followers can't reach but that is there keeps its term (`still_there`)
pub const CUT_OFF_HEADER: &str = "x-pondra-cut-off"; // (a heartbeat's answer from a leader cut off)
/// How long a node's spread parts must have been quiet before it halts or restarts to follow a newer leader (`before_following`,
/// `retire`). A spread's steps on one member can be this far apart (in production, the coordinator's /healthz probes of a member
/// it has lost, up to 5 s, before its stand-in reruns). A node with no part running halts or restarts at once.
const QUIET: Duration = Duration::from_secs(5);

pub struct Cluster {
    pub addr: String, // a node is known by its address
    pub reader: bool, // read-only nodes never lead, run tasks or accept writes
    pub leader: Term, // what the node starts with: the term it follows, or the term that was left, for a node that starts late (`leader()`)
    /// The term this node claimed after it started late (ADR-105, `leads`): from then on it is the term led (`leader()`).
    led: OnceLock<Term>,
    beats: Mutex<BTreeMap<String, (Instant, String, u32, Vec<Need>)>>, // leader: follower -> last heartbeat, its release, format and offers
    view: Mutex<Vec<String>>,                // follower: live nodes, as told by the leader
    view_releases: Mutex<Option<BTreeMap<String, String>>>, // follower: their releases, as told with them (None: a leader that doesn't)
    view_offers: Mutex<Option<BTreeMap<String, Vec<Need>>>>, // follower: their offers (`Cluster::offers`), as told with them (None: a leader that doesn't)
    view_least: Mutex<Option<u32>>,          // follower: the newest format every node knows, as told with them (None: a leader that doesn't)
    last_ok: Mutex<Instant>,                 // follower: last heartbeat the leader answered
    heard: std::sync::atomic::AtomicBool,    // follower: the leader has answered us at least once
    /// A follower's mirror tasks (`mirror`), kept so a node started beside this one can start once they have stopped (`stop_mirror`).
    mirrored: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    cut_off: std::sync::atomic::AtomicBool,       // leader: it can't reach the bucket (`keep_alive`)
    others: std::sync::atomic::AtomicBool,        // leader cut off: another node was there meanwhile
    may_lead: bool, // false: our store is another node's (pondra://), which leads: we never claim a term (`served.rs`)
    /// This node serves its lake's store (`--serve-store`, read once at its start): it holds the lake's only copy,
    /// so it never steps aside (`cut_off`), and its followers reach the store through its door (`served.rs`).
    pub serves_store: bool,
    /// The term was ours before this process started, and taken back (`coming_back`): its mark is as old as the
    /// restart, so `keep_alive` marks it at once.
    taken_back: bool,
    rang: tokio::sync::watch::Sender<u64>, // leader: rings of the inbox's bell heard (`keep_alive`), which `inbox::serve` drains on
    /// Its term came after one a node led, or is its own taken back (`join`): members of that term may run statements
    /// it hasn't heard of yet (`after_a_node`).
    after_a_node: bool,
    /// A guest that writes through the bucket's inbox (`inboxed`): it reads as a reader does, and its writes go to the
    /// leader through the inbox, since the leader doesn't answer from here (`write::by_inbox`).
    by_inbox: bool,
    /// A writer that took no term (`alone`), or a node that starts late and claims its term later (`join`). None: any other.
    unled: Option<Arc<Unled>>,
    /// The node it is (`node_state.rs`): its lifecycle, and its claims' lock files (`Claims`).
    node: Arc<crate::node_state::NodeState>,
}

impl Cluster {
    /// Keeps the mirror tasks `mirror` started, so `stop_mirror` can stop them.
    pub fn mirroring(&self, handles: Vec<tokio::task::JoinHandle<()>>) { self.mirrored.lock().unwrap_or_else(std::sync::PoisonError::into_inner).extend(handles) }

    /// Stops the mirror tasks and waits until they have ended: when it returns, nothing more goes into the replica log. Each
    /// frame and its `hold` are synchronous, so aborting between frames tears no replica write.
    pub async fn stop_mirror(&self) {
        // The guard is taken and dropped in its own statement: it isn't held across the await (the future isn't `Send`).
        let hs = std::mem::take(&mut *self.mirrored.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        for h in hs {
            h.abort();
            let _ = h.await;
        }
    }

    /// Follow a live leader; lead if nobody leads (or the latest term is ours, and we're coming back
    /// from our own restart: `coming_back`). `may_lead` false: our store is another node's (`pondra://`),
    /// which leads its lake; we follow it, and wait for it, and never claim a term (invariant 299). `serves_store`
    /// is the node's own `--serve-store` (`served.rs`), kept for `cut_off`. `found`: the start is beside a node that found a
    /// newer term led elsewhere, and follows it (`Beside::Follow`).
    /// The view is the catalog as read beside the claim, when this node claimed the term with the view proven (`claimed`):
    /// a leader that has it opens its lake over it, and starts without opening the store (ADR-096). None otherwise.
    /// `late`: the node may start late, where the lake was left whole (ADR-105, `alone`); it then claims its term later (`late::lead`).
    pub async fn join(store: &Store, lake: &str, addr: &str, reader: bool, may_lead: bool, serves_store: bool, mut found: bool, late: bool, node: Arc<crate::node_state::NodeState>) -> Result<(Arc<Cluster>, Option<kv::View>)> {
        let (mut said, mut taken_back, mut after_a_node) = (false, false, false);
        // A node that starts late (ADR-105) begins with the look `alone` makes: where the lake was left whole, it answers from that
        // look, with the term that was left as its leader, and claims its own term later (`late::lead`). Otherwise the newest term
        // it found goes to the first round's look, so nothing is listed twice, as `guest` does.
        let mut seen: Option<Newest> = None;
        if late && may_lead && !reader && !found && crate::store::place(lake)? == crate::store::Place::Bucket {
            let (newest, alone) = alone(store, lake, &node, addr).await?;
            if let Some((n, unled, view)) = alone {
                let mut cluster = made(addr, Term { n, addr: addr.into(), lock: String::new(), bell: false }, false, true, serves_store, (false, true), node.clone());
                Arc::get_mut(&mut cluster).expect("made just now: no other handle").unled = Some(unled);
                return Ok((cluster, Some(view)));
            }
            seen = newest;
        }
        let (leader, view) = loop {
            let looked = match seen.take() {
                Some(newest) => held(store, Some(newest), Some(node.at(lake))).await,
                None => holder(store, Some(node.at(lake))).await,
            };
            let now = match looked {
                Ok(h) => h,
                // (the holder went away since it answered: look again, rather than end the node)
                Err(_) if !may_lead => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Err(e) => return Err(e),
            };
            match now {
                Holder::Led(t) | Holder::Recording(t) | Holder::Free(Some(t)) if reader => break (t, None), // (we only read anyway)
                Holder::Free(None) if reader => break (Term::unnamed(0), None),
                Holder::Led(t) if !may_lead => break (t, None),
                _ if !may_lead => {
                    // (the node that serves this store leads it: wait for it, never take its place)
                    if !std::mem::replace(&mut said, true) {
                        eprintln!("waiting for the node that serves {store} to lead it");
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                // (ours, alive or not. One we're coming back to after our own restart is taken back: the exec let go of its
                // lock. A term that stepped down is over, and taken again it would look dead to everyone (`alive`): the next
                // one, as any other restart of ours takes. So `left` is read only when we may be coming back: a plain
                // restart claims at once, a round trip and a request less)
                Holder::Led(t) | Holder::Free(Some(t)) if t.addr == addr => {
                    after_a_node = true; // (ours: its members may still follow it, or this node's next term)
                    if coming_back(&t, Some(&node.claims)) && !stepped_down(store, t.n).await {
                        relock(&t, &node);
                        reread_clock(store, t.n, node.at(lake)).await;
                        taken_back = true;
                        break (t, None);
                    }
                    if let Some((t, view)) = kv::claimed(store, t.n, addr, node.at(lake)).await? {
                        break (t, view); // (or someone else just did: look again)
                    }
                }
                // (a leader elsewhere that doesn't answer from here, and didn't mark itself when we rang, is gone: the next
                // term, once it looks dead. Following it would wait for it instead)
                Holder::Led(t) => {
                    // (one just found is followed as it is. It answers once it has its members' copies (`replica::recover`), and
                    // this node gives its own once it has started: asked first, each waited for the other, and writes for both,
                    // 11 s for a leader started again on a slow bucket instead of 6. One that is gone, `follow` passes)
                    if std::mem::take(&mut found) || answers(&t, &node).await || !deaf(store, &t, Some(node.at(lake))).await {
                        break (t, None);
                    }
                }
                Holder::Recording(t) => wait_for(store, &t, Some(node.at(lake))).await, // a `pondra sql` INSERT is recording: wait
                Holder::Free(t) => {
                    let before = t.as_ref().map_or(0, |t| t.n);
                    let was_led = async { futures::future::OptionFuture::from(t.as_ref().map(|t| led(store, t))).await.unwrap_or(false) }; // (a one-off writer's term has no members)
                    let (was_led, claim) = futures::join!(was_led, kv::claimed(store, before, addr, node.at(lake)));
                    after_a_node = was_led;
                    if let Some((t, view)) = claim? {
                        break (t, view); // (or someone else just did: look again)
                    }
                }
            }
        };
        if leader.addr != addr {
            crate::calls::follow(&node, &leader.addr, leader.n);
        }
        Ok((made(addr, leader, reader, may_lead, serves_store, (taken_back, after_a_node), node.clone()), view))
    }

    /// A guest's cluster (`node.rs`: a program's node for its own statements, which ends after them). Not `join`:
    /// its "the latest term is mine" would take back another guest's stale empty-address term, and its loops restart by
    /// exec without the job. A live leader that answers is followed, as a follower that never beats (so it is never
    /// listed, and gets no work). A live leader that doesn't answer from here is the reads of a `Reads` guest; a `Writes`
    /// one that may lead the lake reads the same way and is `by_inbox`: its writes go through the bucket's inbox
    /// (`write::by_inbox`; `PONDRA_NO_DIRECT` makes a write take that for an answering leader too). A term with no address
    /// that is alive is a one-off writer recording: a read reads beside it, a write waits for it. With nobody alive, a read
    /// reads, and a write claims the next term with no address and leads it (invariant 17). `may_lead` false is a store
    /// another node serves (`pondra://`): it is never led, so a write whose holder doesn't answer is an error, not a wait.
    /// A lake on a read-only reach (`write::across`) is refused by `Node::start` before this runs.
    /// A writer that leads comes with the catalog as it stands, when it may go on from it without opening the store (`claimed`).
    pub async fn guest(store: &Store, lake: &str, guest: Guest, may_lead: bool, node: Arc<crate::node_state::NodeState>) -> Result<(Arc<Cluster>, Option<kv::View>)> {
        let writes = guest != Guest::Reads;
        let not_led = || anyhow::anyhow!("the node that serves this store doesn't lead it or answer from here, and a write can't go another way: start it, or read");
        // (a third try after two lost races claims: whoever writes beside it then waits for it)
        let mut seen = None;
        if guest == Guest::WritesOnce && may_lead && crate::store::place(lake)? == crate::store::Place::Bucket && node.settings.parse::<u32>("PONDRA_TRIES").unwrap_or(0) < 2 {
            let (found, alone) = alone(store, lake, &node, "").await?;
            if let Some((after, unled, view)) = alone {
                let mut writer = made("", Term::unnamed(after), false, true, false, (false, false), node.clone());
                Arc::get_mut(&mut writer).expect("made just now: no other handle").unled = Some(unled);
                return Ok((writer, Some(view)));
            }
            seen = Some(found);
        }
        loop {
            let newest = match seen.take() {
                Some(newest) => newest,
                None => newest(store).await?,
            };
            match held(store, newest, Some(node.at(lake))).await? {
                Holder::Led(t) => {
                    let follower = made("", t.clone(), false, false, false, (false, false), node.clone());
                    if (!writes || !crate::env::is_set("PONDRA_NO_DIRECT")) && follower.leader_alive().await {
                        crate::calls::follow(&node, &t.addr, t.n); // (a script's later statement, its leader started again meanwhile: `calls::TERM`)
                        return Ok((follower, None));
                    }
                    return match (writes, may_lead) {
                        (false, _) => Ok((made("", t, true, may_lead, false, (false, false), node.clone()), None)),
                        (true, false) => Err(not_led()),
                        (true, true) => Ok((inboxed(t, may_lead, node.clone()), None)),
                    };
                }
                // (another one-off writer is recording: a read reads beside it, a write waits for it to finish)
                Holder::Recording(t) => {
                    if !writes {
                        return Ok((made("", t, true, may_lead, false, (false, false), node.clone()), None));
                    }
                    wait_for(store, &t, Some(node.at(lake))).await;
                }
                // (nobody alive: a read reads what is there, and a write claims the next term and leads it)
                Holder::Free(t) => {
                    if !writes {
                        return Ok((made("", t.unwrap_or(Term::unnamed(0)), true, may_lead, false, (false, false), node.clone()), None));
                    }
                    if !may_lead {
                        return Err(not_led());
                    }
                    let before = t.map_or(0, |t| t.n);
                    if let Some((term, view)) = kv::claimed(store, before, "", node.at(lake)).await? {
                        return Ok((made("", term, false, true, false, (false, false), node.clone()), view));
                    }
                    // (someone else claimed it just now: look again)
                }
            }
        }
    }

    /// This writer, if it took no term (`alone`), or a node that starts late (`join`).
    pub(crate) fn unled(&self) -> Option<&Arc<Unled>> { self.unled.as_ref() }

    /// The term this node leads or follows: the one it claimed after it started late (`leads`), else the one it started with. A
    /// node that starts late starts with the term that was left, and its own address, so it is the leader before its claim.
    pub fn leader(&self) -> &Term { self.led.get().unwrap_or(&self.leader) }

    /// A node that started late has claimed its term (`late::lead`): from here `leader()` is that term.
    pub fn leads(&self, term: Term) { let _ = self.led.set(term); }

    /// Leader side of a heartbeat: our term and the live members, or nothing while this leader
    /// can't reach the bucket (the follower takes over: `follow`). (`said`: the follower's release
    /// and format, `format::said`; the answer keeps its shape, which every release reads.)
    pub fn beat(&self, addr: String, said: (String, u32), offers: Vec<Need>) -> Option<(u64, Vec<String>)> {
        self.beats.lock().unwrap().insert(addr, (Instant::now(), said.0, said.1, offers));
        (!self.unreached()).then(|| (self.leader().n, self.nodes()))
    }

    /// Leader: each ring of the inbox's bell this node hears (`inbox::serve` drains on it).
    pub fn rings(&self) -> tokio::sync::watch::Receiver<u64> { self.rang.subscribe() }

    /// Leader: the live members' releases, this node's too.
    pub fn releases(&self) -> BTreeMap<String, String> {
        let beats = self.beats.lock().unwrap();
        let mut out: BTreeMap<String, String> = beats.iter().filter(|(_, (t, ..))| t.elapsed() < LEASE).map(|(a, (_, v, _, _))| (a.clone(), if v.is_empty() { "older".into() } else { v.clone() })).collect();
        out.insert(self.addr.clone(), self.node.release.clone());
        out
    }

    /// Leader: the live members' offers (`NodeState::reported`), this node's too: what a query's placement reads (`Members::offers`).
    pub fn offers(&self) -> BTreeMap<String, Vec<Need>> {
        let beats = self.beats.lock().unwrap();
        let mut out: BTreeMap<String, Vec<Need>> = beats.iter().filter(|(_, (t, ..))| t.elapsed() < LEASE).map(|(a, (.., o))| (a.clone(), o.clone())).collect();
        out.insert(self.addr.clone(), self.node.reported());
        out
    }

    /// Has this node heard from the leader within the lease? Peers ask before taking over.
    pub fn leader_ok(&self) -> bool { self.is_leader() || self.last_ok.lock().unwrap().elapsed() < LEASE }

    /// What peers asking `/cluster/leader` get: our leader's term, and whether we still hear it.
    pub fn leader_status(&self) -> (u64, bool) { (self.leader().n, self.leader_ok() && !self.unreached()) }

    fn unreached(&self) -> bool { self.cut_off.load(std::sync::atomic::Ordering::Relaxed) }

    /// Leader: "still here" in the bucket every 10 s (`cluster/alive/{n}`), for machines outside
    /// the cluster. One that hasn't reached its bucket for `CUT_OFF` (no mark written, no answer
    /// to anything else: `budget::answered`; slow is still there) can't commit, though its
    /// followers may reach it and the bucket both: it answers their heartbeats that it is cut off,
    /// and one that has reached the bucket for a few seconds takes the next term (a new leader
    /// fences it), instead of every write waiting for as long as its link to the bucket is down.
    /// Once it reaches the bucket again it follows whoever leads now, or leads on if nobody took
    /// over (the bucket was down for everyone). Meanwhile, if another node is there to lead, it
    /// turns requests away (`cut_off`: `server::guard`, `audit::statement`): it can't commit, and
    /// what it reads may be stale.
    pub fn keep_alive(self: Arc<Self>, store: Store, lake: &str, node: &crate::node_state::NodeState) {
        let marked = Arc::new(std::sync::atomic::AtomicU64::new(now_ms()));
        let (me, m) = (self.clone(), marked.clone());
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            // (the claim marked it a moment ago: C5, a key at most once a second. A term taken back after a
            // restart was last marked before the restart, so it is marked a second in, not ten: invariant 17's
            // 30 s count from that mark)
            let (mut due, mut bell) = (Instant::now() + Duration::from_secs(if me.taken_back { 1 } else { 10 }), None);
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                // (a ring is marked at once: a writer that can't reach us rang, and watches for the mark, `deaf`)
                let rang = listen(&store, &mut bell).await;
                if rang {
                    me.rang.send_modify(|n| *n += 1); // (and the inbox is drained: `inbox::serve`)
                }
                if !rang && Instant::now() < due {
                    continue;
                }
                let ok = mark_alive(&store, me.leader().n).await.is_ok();
                if ok {
                    m.store(now_ms(), std::sync::atomic::Ordering::Relaxed);
                    // (a newer term claimed meanwhile: cut off a moment ago, or paused for longer
                    // than a lease. SlateDB's fencing stops our commits; this stops our reads too.)
                    if superseded(&store, me.leader().n).await {
                        me.node.life.restart("a newer term has a leader", &[]);
                    }
                }
                due = Instant::now() + Duration::from_secs(if ok { 10 } else { 0 }); // (C5: a key at most once a second, each look)
            }
        });
        let bucket = crate::store::bucket_url(lake);
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let mut cut = false;
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let heard = marked.load(std::sync::atomic::Ordering::Relaxed).max(bucket.as_deref().map_or(0, |b| crate::buckets::get().answered.map_or(0, |answered| answered(b))));
                if cut != (now_ms().saturating_sub(heard) > CUT_OFF.as_millis() as u64) {
                    cut = !cut;
                    self.cut_off.store(cut, std::sync::atomic::Ordering::Relaxed);
                    self.others.store(false, std::sync::atomic::Ordering::Relaxed);
                    eprintln!("{}", if cut { "this leader can't reach the bucket: it tells its followers, and one that reaches it takes over" } else { "this leader reaches the bucket again, and still leads" });
                }
                if cut && self.nodes().len() > 1 {
                    self.others.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            }
        });
    }

    /// Follower loop: heartbeat the leader; if it's gone for `LEASE`, claim the next term. `untaken`: its lake's bell for a
    /// flush the leader didn't take (`log::Kept::untaken`); `heard`: told the lake's live nodes at each beat answered (what its
    /// acks wait for: `log::Kept::copies`). Each beat says `said`'s headers too.
    pub fn follow(self: Arc<Self>, store: Store, lake: &str, untaken: Arc<tokio::sync::Notify>, heard: Box<dyn Fn(usize) + Send + Sync>, said: Said, node: &crate::node_state::NodeState) {
        let lake = lake.to_string(); // (its bucket's clock judges the leader's mark: `NodeState::at`)
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let mut reached: Option<Instant> = None; // (since when we reach the bucket the leader says it can't)
            let mut missed = false; // (the last beat went unanswered)
            let mut there_since: Option<Instant> = None; // (since when the leader, past its lease, is still there by its bell's answer)
            let mut ear: Option<Ear> = None; // (its bell, rung at the first slow beat: `still_there`)
            loop {
                // A drained leader closes its door, then steps down (`node::run::Held::stop`): its followers take over
                // then, not at their next beat up to a second on (invariant 210). So a beat unanswered is asked again
                // every tenth of a second while the leader's lease lasts, and a flush the leader didn't take
                // (`log::Kept::untaken`) asks at once. Each look asks the bucket one HEAD (`stepped_down`). Past the lease,
                // once a second again: a takeover's own questions (a peer, the bucket's newest term) are never asked faster.
                let pause = if missed && self.leader_ok() { Duration::from_millis(100) } else { Duration::from_secs(1) };
                tokio::select! {
                    _ = tokio::time::sleep(pause) => {}
                    _ = untaken.notified(), if self.leader_ok() => {}
                }
                let beat = said().into_iter().fold(Call::post(format!("/cluster/beat?from={}", self.addr), bytes::Bytes::new()), |c, (k, at)| c.header(k, at.to_string())).header(crate::format::OFFERS_HEADER, crate::format::offers_header(&self.node.reported()));
                let sent = Instant::now();
                // (a leader started again at its own address claims the next term at once, and answers nothing until it has its
                // members' copies (`replica::recover`): while a beat after a missed one waits there, that term is looked for, so
                // this member follows it while that leader opens the lake, not once its lease is out)
                let answer = tokio::select! {
                    answer = crate::calls::call(&self.node, &self.leader().addr, beat.timeout(Duration::from_secs(2))) => answer,
                    t = self.next(&store), if missed && self.may_lead && self.leader_ok() => {
                        self.before_following(Some(&t), &said).await;
                        self.node.life.restart(&format!("term {} has a newer leader", t.n), &[])
                    }
                };
                missed = !answer.as_ref().is_ok_and(|r| r.ok() || r.headers.contains_key(CUT_OFF_HEADER)); // (a leader cut off answers: its branch below keeps its pace)
                // (refused at once: nothing listens at the leader's address. Answered with an error, or not in time: a
                // process may be there, slow to reach)
                let slow = missed && (answer.is_ok() || sent.elapsed() >= Duration::from_secs(1)); // (…and wasn't refused at once: the leader may be there, slow to reach: `still_there`)
                if slow && ear.is_none() && self.may_lead {
                    // (rung now, not at the lease: its answer, a mark in `HEARD`, is in by then or soon after, so a
                    // frozen leader is passed about as soon as before)
                    ear = Ear::ring_slow(&store, self.leader()).await;
                }
                if self.may_lead && answer.as_ref().is_ok_and(|r| r.headers.contains_key(CUT_OFF_HEADER)) {
                    // The leader says it can't reach the bucket: no lease to wait out, no peer to
                    // ask. Take the next term once this node has reached the bucket for a few
                    // seconds (claiming needs it): if the bucket was down for everyone, the leader
                    // reaches it again in those seconds, and keeps leading.
                    match latest(&store).await {
                        Ok(Some(t)) if t.n > self.leader().n => {
                            self.before_following(Some(&t), &said).await;
                            self.node.life.restart(&format!("term {} has a newer leader", t.n), &[]);
                        }
                        Ok(_) if reached.get_or_insert_with(Instant::now).elapsed() >= Duration::from_secs(3) => {
                            if let Ok(ours) = self.claim_next(&store, &lake, &said).await {
                                let why = "the leader can't reach the bucket: the next term was claimed";
                                if ours {
                                    self.won(why).await;
                                }
                                self.node.life.restart(why, &[]);
                            }
                        }
                        Ok(_) => {}
                        Err(_) => reached = None, // (nor can we: wait)
                    }
                    continue;
                }
                reached = None;
                match answer.and_then(crate::calls::Reply::checked) {
                    Ok(r) => {
                        let releases = r.headers.get(crate::format::RELEASES_HEADER).and_then(|v| serde_json::from_slice(v.as_bytes()).ok());
                        let offers = crate::format::offers_of(&r.headers);
                        let least = crate::format::least_said(&r.headers);
                        let (term, nodes): (u64, Vec<String>) = r.json().await.unwrap_or_default();
                        if term != self.leader().n {
                            self.before_following(latest(&store).await.ok().flatten().as_ref(), &said).await;
                            self.node.life.restart("a new leader answers at the leader's address", &[]);
                        }
                        // (a holder away past the lease may hold another lake now: a lake in memory started
                        // again claims the same first term, so the term alone doesn't tell them apart)
                        if !self.may_lead && !self.leader_ok() {
                            self.node.life.restart("its holder answers again after the lease: it may hold another lake now (a lake in memory started again)", &[]);
                        }
                        heard(nodes.len());
                        *self.view.lock().unwrap() = nodes;
                        *self.view_releases.lock().unwrap() = releases;
                        *self.view_offers.lock().unwrap() = offers;
                        *self.view_least.lock().unwrap() = least;
                        *self.last_ok.lock().unwrap() = Instant::now();
                        self.heard.store(true, std::sync::atomic::Ordering::Relaxed);
                        (there_since, ear) = (None, None);
                    }
                    // A leader that stepped down is gone for good: the next term at once.
                    Err(_) if self.may_lead && stepped_down(&store, self.leader().n).await => {
                        let why = "the leader stepped down";
                        match latest(&store).await {
                            Ok(Some(t)) if t.n > self.leader().n => self.before_following(Some(&t), &said).await,
                            _ => if self.claim_next(&store, &lake, &said).await.unwrap_or(false) {
                                self.won(why).await
                            },
                        }
                        self.node.life.restart(why, &[]);
                    }
                    // A member that lost the leader takes over after the lease (if no peer still
                    // hears it). One that never reached it — say, outside the cluster's network —
                    // only once the leader is gone (`alive`): it never deposes a live one.
                    Err(_) if self.may_lead && if self.heard.load(std::sync::atomic::Ordering::Relaxed) { !self.leader_ok() } else { !alive(&store, self.leader(), Some(self.node.at(&lake))).await || deaf(&store, self.leader(), Some(self.node.at(&lake))).await } => match latest(&store).await {
                        Ok(Some(t)) if t.n > self.leader().n => { // follow it
                            self.before_following(Some(&t), &said).await;
                            self.node.life.restart(&format!("term {} has a newer leader", t.n), &[]);
                        }
                        Ok(_) if self.peer_sees_leader().await => {}     // only our link to the leader is down
                        Ok(_) if slow && still_there(&store, self.leader(), &mut ear, &mut there_since).await => {} // a leader there, slow to reach
                        Ok(_) => {
                            let why = "the leader stopped answering (and no peer hears it): the next term was claimed";
                            // (we win the term, or someone else does)
                            if self.claim_next(&store, &lake, &said).await.unwrap_or(false) {
                                self.won(why).await;
                            }
                            self.node.life.restart(why, &[]);
                        }
                        Err(_) => {} // can't reach the bucket either: wait
                    },
                    Err(_) => {}
                }
            }
        });
    }

    /// The term after our leader's, once one is claimed: looked for every quarter of a second, a request each.
    async fn next(&self, store: &Store) -> Term {
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if !crate::terms::claimed(store, self.leader().n + 1).await {
                continue;
            }
            if let Some(t) = latest(store).await.ok().flatten().filter(|t| t.n > self.leader().n) {
                return t;
            }
        }
    }

    /// Read-only nodes: no heartbeat, no vote, no takeover. They only notice when leadership
    /// moves, and restart to follow the new leader's commit stream (see `mirror`). What `said` says is told the leader
    /// each second while there is any, and once more when it stops: the leader keeps it as a follower's from its beat.
    pub fn watch_leader(self: Arc<Self>, store: Store, streamed: bool, down: Arc<std::sync::atomic::AtomicBool>, said: Said, node: &crate::node_state::NodeState) {
        node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let (mut gone, mut told) = (0, false);
            loop {
                // While the leader's commit stream is down, look for a new leader every second
                // (it is elected within the lease), not every fifteen: the reads are fresh again
                // about as soon as the followers' are. (A few bucket reads a second, only then.)
                for _ in 0..15 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let now = said().is_some();
                    if now || told {
                        told = now;
                        self.tell(&self.leader().addr, &said).await;
                    }
                    let newer = match down.load(std::sync::atomic::Ordering::Relaxed) {
                        true => latest(&store).await.ok().flatten().filter(|t| t.n != self.leader().n),
                        false => None,
                    };
                    if let Some(t) = newer {
                        self.before_following(Some(&t), &said).await;
                        self.node.life.restart("another leads", &[]);
                    }
                }
                // Following a leader that has been gone for two checks: reopen reading the
                // catalog's WAL as well, or what it committed in its last seconds (not yet in the
                // files our view reads) would stay invisible until a new leader appears.
                gone = if streamed && !self.leader_alive().await { gone + 1 } else { 0 };
                let newer = match gone >= 2 {
                    true => None, // (gone: it restarts at once)
                    false => latest(&store).await.ok().flatten().filter(|t| t.n != self.leader().n),
                };
                if gone >= 2 || newer.is_some() {
                    if let Some(t) = newer {
                        self.before_following(Some(&t), &said).await;
                    }
                    self.node.life.restart("the leader is gone or another leads", &[]);
                }
            }
        });
    }

    /// Leader: its term came after one a node led, or is its own taken back (`join`). That term's members may still run
    /// statements, which they tell it of at their next beat or word (`before_following`): until they can have, every
    /// file stays (`readings::unheard`). A lake's first leader, or one after a one-off writer's term, has none to wait for.
    pub fn after_a_node(&self) -> bool { self.is_leader() && self.after_a_node }

    /// Does the leader of our term answer? (A read-only node follows its commit stream only then.)
    pub async fn leader_alive(&self) -> bool { answers(self.leader(), &self.node).await }

    /// Does another member still hear our leader (same term)?
    async fn peer_sees_leader(&self) -> bool {
        let peers = self.view.lock().unwrap().clone(); // the last member list we were given
        for peer in peers.iter().filter(|p| **p != self.addr && **p != self.leader().addr) {
            let ok = crate::calls::call(&self.node, peer, Call::get("/cluster/leader").timeout(Duration::from_secs(1))).await;
            if let Ok(r) = ok {
                if r.json::<(u64, bool)>().await.is_ok_and(|(term, ok)| ok && term == self.leader().n) {
                    return true;
                }
            }
        }
        false
    }

    /// Tell `to` (a leader) the oldest start of this node's running statements (`said`), as a beat does: its expiry keeps the
    /// files they read (`readings.rs`). A miss is told again next second.
    async fn tell(&self, to: &str, said: &Said) {
        let told = said().into_iter().fold(Call::post(format!("/cluster/said?from={}", self.addr), bytes::Bytes::new()), |c, (k, at)| c.header(k, at.to_string()));
        let _ = crate::calls::call(&self.node, to, told.timeout(Duration::from_secs(2))).await; // (missed: said again next second)
    }

    /// Term `t` is newer than ours and another node leads it: this node follows it (`before_following`). At our leader's own
    /// address too, where it started again: none of its commit stream is taken for our term's (`mirror`).
    fn led_elsewhere(&self, t: &Term) -> bool { t.n > self.leader().n && !t.addr.is_empty() && t.addr != self.addr }

    /// This node follows its leader no more: its job runner starts no new turn (`Drain::follows`), new requests are turned away
    /// (`Drain::begin`), and its view is emptied, so no shard and no new spread part is placed here (`before_following`, `won`).
    /// What it still waits for of that leader ends in five seconds (`calls::lead`).
    fn stop_following(&self) {
        crate::calls::over(&self.node);
        self.node.drain.follows();
        self.node.drain.begin();
        *self.view.lock().unwrap() = vec![];
        *self.view_releases.lock().unwrap() = None;
        *self.view_offers.lock().unwrap() = None;
        *self.view_least.lock().unwrap() = None;
    }

    /// Before following `t`, this node's host starts a node beside it that follows `t` (`beside`), which this node's old node
    /// then retires from; where it can't, this node restarts once its requests answer, for at most `follow_bound`, while it
    /// tells `t`'s leader what they read (`tell`). Either way new requests are turned away, its view is emptied (no shard or
    /// spread part is placed here), and a run already going finishes or fails, fenced by its progress mark.
    async fn before_following(&self, t: Option<&Term>, said: &Said) {
        let Some(t) = t.filter(|t| self.led_elsewhere(t)) else { return };
        let bound = follow_bound(&self.node);
        if bound.is_zero() {
            return;
        }
        self.stop_following();
        let tell = async {
            loop {
                self.tell(&t.addr, said).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        // (the new node's first beat comes only once it has started, while this node says its oldest statement to the leader
        // from the first second: so this node tells too, until it halts: `a_new_leader_deletes_no_file_a_followers_old_node_still_reads`)
        if self.beside(&format!("term {} is led by {}", t.n, t.addr), Beside::Follow).await {
            return tell.await; // (until the host halts this node, once its requests and parts answered: `kept::retire`)
        }
        let left = tokio::select! {
            left = self.node.drain.settle(0, bound, QUIET, |left| eprintln!("term {} is led by {}: this node restarts to follow it once its {left} running request(s) and spread part(s) answer (at most {} s)", t.n, t.addr, bound.as_secs_f64())) => left,
            _ = tell => 0,
        };
        if left > 0 {
            eprintln!("restarting with {left} request(s) still running after {} s (PONDRA_FOLLOW_DRAIN_SECS)", bound.as_secs_f64());
        }
        if self.node.drain.stopping() {
            std::future::pending::<()>().await // (a stop began meanwhile: it ends the node, and a restart would run the binary again)
        }
    }

    /// This node's host starts a node beside it (`Lifecycle::hand_over`, ADR-077): one that leads the term this node claimed,
    /// or one that follows the newest term. This node follows no more (`stop_following`, done by the caller), and its mirror has
    /// ended before it asks (`stop_mirror`, awaited), so nothing more goes into the replica log the new node is handed
    /// (invariant 497). False where the host can't. (On a host that can't hand over, the stop is harmless: an aborted mirror
    /// never calls its `down`, so the old node's catalog stays at the leader's last published mark, and it takes no new request.)
    async fn beside(&self, why: &str, beside: Beside) -> bool {
        self.stop_mirror().await;
        self.node.life.hand_over(why, beside)
    }

    /// This node claimed the term after its leader's (`claim_next`: Ok(true)), with `why`: a node beside it leads it
    /// (`beside`), and this task waits for this node's halt. Returns where the host can't: the caller restarts to lead.
    /// (Then this node already follows no more, so its rejoin waits for spread parts placed here meanwhile, at most its bound.)
    async fn won(&self, why: &str) {
        self.stop_following();
        if self.beside(why, Beside::Lead(self.leader().n + 1)).await {
            std::future::pending::<()>().await
        }
    }

    /// Claims the term after our leader's (`claim`): Ok(true) if it is ours. Ok(false): another node claimed it first, so this node
    /// follows that term (`before_following`) before its caller restarts. Err: the claim failed, and may have gone through.
    async fn claim_next(&self, store: &Store, lake: &str, said: &Said) -> Result<bool> {
        match claim(store, self.leader().n + 1, &self.addr, self.node.at(lake)).await? {
            Some(_) => Ok(true),
            None => {
                let t = latest(store).await.ok().flatten();
                self.before_following(t.as_ref(), said).await;
                Ok(false)
            }
        }
    }
}

impl Members for Cluster {
    fn me(&self) -> &str { &self.addr }
    fn leader(&self) -> &Term { self.leader() }
    fn reader(&self) -> bool { self.reader }
    fn by_inbox(&self) -> bool { self.by_inbox }

    /// Live members, sorted: shard `s` of a task runs on the one that owns it by key range (`place::Shards`).
    fn nodes(&self) -> Vec<String> {
        if !self.is_leader() {
            return if self.leader_ok() { self.view.lock().unwrap().clone() } else { vec![] }; // cut off: run no shards
        }
        let beats = self.beats.lock().unwrap();
        let mut nodes: Vec<String> = beats.iter().filter(|(_, (t, ..))| t.elapsed() < LEASE).map(|(a, _)| a.clone()).collect();
        nodes.push(self.addr.clone());
        nodes.sort();
        nodes
    }

    /// Leader: has it gone `CUT_OFF` without reaching the bucket, with another node there to take
    /// over, now or at any time since? It turns requests away then. (One that took over beats to
    /// its own term, so after a lease this one would look alone, and held every write sent to it
    /// until its client gave up.) A leader alone all along serves what it can, as it always did:
    /// nobody else can lead, and its writes wait for the bucket.
    fn cut_off(&self) -> bool {
        // (a holder never steps aside: it is the store's only copy, and nobody else could lead; a store it
        // can't reach is for the holder to fix, while its followers wait)
        !self.serves_store && self.unreached() && (self.others.load(std::sync::atomic::Ordering::Relaxed) || self.nodes().len() > 1)
    }

    /// (a leader from its followers' beats, a follower from its leader's answer: `format::LEAST_HEADER`)
    fn least_known(&self) -> Option<u32> {
        if !self.is_leader() {
            return *self.view_least.lock().unwrap();
        }
        self.beats.lock().unwrap().values().filter(|(t, ..)| t.elapsed() < LEASE).map(|(_, _, f, _)| *f).min()
    }

    /// Of the live members `live`, those that say this node's release, so make its plans: the leader knows each one's from
    /// its beats, a follower from the leader's answer (`format::RELEASES_HEADER`). One with none on record is left out, as
    /// one of another release is. Under a leader that doesn't say them, every live member, as before: plans that differ are
    /// still found when they come back (`spmd::run`).
    fn offers(&self) -> BTreeMap<String, Vec<Need>> {
        if self.is_leader() {
            return self.offers();
        }
        // (a follower's view from its leader's answer; an older leader says none: then only this member's own)
        match self.view_offers.lock().unwrap().as_ref() {
            Some(o) => o.clone(),
            None => BTreeMap::from([(self.addr.clone(), self.node.reported())]),
        }
    }

    fn alike(&self, live: Vec<String>) -> Vec<String> {
        if self.is_leader() {
            let r = self.releases();
            return live.into_iter().filter(|n| r.get(n).is_some_and(|v| *v == self.node.release)).collect();
        }
        // (filtered under the lock, the follower's map not cloned: it is the leader's answer, kept as it came)
        match self.view_releases.lock().unwrap().as_ref() {
            Some(r) => live.into_iter().filter(|n| r.get(n).is_some_and(|v| *v == self.node.release)).collect(),
            None => live,
        }
    }

    fn as_any(&self) -> &dyn std::any::Any { self }
}

/// The node's own cluster, when `app` is a node's: a door that needs what only a node has (beats, releases, the
/// leader's status) asks here, and answers 404 when there is none.
pub fn of(app: &crate::app::App) -> Option<&Cluster> { app.members.as_any().downcast_ref::<Cluster>() }

/// How long a node that follows a newer term led elsewhere lets its requests answer before it halts (beside the node that
/// follows, `retire`) or restarts (where its host can't start one: `before_following`): `PONDRA_FOLLOW_DRAIN_SECS`, 300; 0: as a
/// claimer's restart, at once. No claim waits on it, so no lease bounds it, as `drain::rejoin`'s cap does a claimer's. Its
/// own settings first, as `tier.rs` reads its own, else the table's.
pub(crate) fn follow_bound(node: &crate::node_state::NodeState) -> Duration {
    node.settings.parse::<f64>("PONDRA_FOLLOW_DRAIN_SECS").and_then(|s| Duration::try_from_secs_f64(s).ok()).unwrap_or_else(|| crate::env::secs("PONDRA_FOLLOW_DRAIN_SECS"))
}

/// The old node, which a node started beside it leads or follows from now (ADR-077 part 2: `node::kept`), before it halts:
/// its running requests and spread parts answer, as long as they run and for at most `follow_bound`, as a follower's do
/// before it restarts (`before_following`). The node beside it counts what they read: its lake adopted this one's `Readings`.
pub(crate) async fn retire(node: &crate::node_state::NodeState) {
    let bound = follow_bound(node);
    let left = node.drain.settle(0, bound, QUIET, |left| eprintln!("the node beside serves now: this one halts once its {left} running request(s) and spread part(s) answer (at most {} s)", bound.as_secs_f64())).await;
    if left > 0 {
        eprintln!("the node retiring halts with {left} request(s) still running after {} s (PONDRA_FOLLOW_DRAIN_SECS)", bound.as_secs_f64());
    }
}

/// Does term `t`'s leader answer from here, as its leader?
async fn answers(t: &Term, node: &crate::node_state::NodeState) -> bool {
    let r = crate::calls::call(node, &t.addr, Call::get("/cluster/leader").timeout(Duration::from_secs(2))).await;
    match r {
        Ok(r) => r.json::<(u64, bool)>().await.is_ok_and(|(term, _)| term == t.n),
        Err(_) => false,
    }
}

/// The lake's newest term, and where its leader left the lake whole, the term's number and the catalog as it stands with when this was
/// looked at: a write that is one file of the catalog's log needs no term then (ADR-098). The log's own create condition decides
/// who writes next, and the term after is asked for once the log's files are listed: a leader claims before it writes any, so
/// one whose file is in the view is seen. None where the newest leader didn't say where its log ends, where something waits in the
/// inbox, or where the store's upkeep is due with the next file: the writer claims, and does them. Two round trips. `addr` is the
/// claimer's (a node that starts late, ADR-105, which then leads only a lake whose members' list is empty: `kv::Viewed::alone`); ""
/// for a guest, which is not judged so.
async fn alone(store: &Store, lake: &str, node: &Arc<crate::node_state::NodeState>, addr: &str) -> Result<(Option<Newest>, Option<(u64, Arc<Unled>, kv::View)>)> {
    let (began, at) = (Began::now(), node.at(lake));
    let (say, said) = tokio::sync::oneshot::channel();
    let left = async {
        let newest = newest(store).await?;
        let Some(n) = newest.as_ref().and_then(|t| t.over) else { return Ok((newest, None)) };
        let _ = say.send(n);
        anyhow::Ok((newest, log_left_at_by(store, n, at).await.map(|end| (n, end))))
    };
    let unclaimed = async { free(store, said.await.ok()? + 1).await.then_some(()) };
    let seen = async { futures::join!(kv::view_then(store, unclaimed), crate::inbox::empty(store)) };
    let ((newest, left), ((view, unclaimed), empty)) = match futures::future::select(std::pin::pin!(left), std::pin::pin!(seen)).await {
        futures::future::Either::Left((left, seen)) => match left? {
            left @ (_, Some(_)) => (left, seen.await),
            (newest, None) => return Ok((newest, None)), // (led, or left in a way that asks for a claim: known already, so nothing is waited for)
        },
        futures::future::Either::Right((seen, left)) => (left.await?, seen),
    };
    let alone = match (left, view, unclaimed.flatten()) {
        // (a node that lives leads alone only in a lake with no other member listed: a guest's writes don't wait for that)
        (Some((n, end)), Some(mut view), Some(())) if empty && view.last() >= end && !view.due() && (addr.is_empty() || view.alone()) => {
            let unled = Unled::new(store, at, node.clone(), began, (n, view.last()), addr);
            view.unled(unled.clone());
            Some((n, unled, view))
        }
        _ => None,
    };
    Ok((newest, alone))
}

/// A cluster as a node's start decided it (`Cluster::join`, `Cluster::guest`): the term it follows or leads, and what it is
/// (`came`: its term taken back, and whether it came after one a node led).
fn made(addr: &str, leader: Term, reader: bool, may_lead: bool, serves_store: bool, came: (bool, bool), node: Arc<crate::node_state::NodeState>) -> Arc<Cluster> {
    let (taken_back, after_a_node) = came;
    let (view, view_releases, view_offers) = (Mutex::new(vec![]), Mutex::new(None), Mutex::new(None)); // a follower runs no shards until the leader lists it
    // (a node that never leads gets no startup grace: a holder that changed under its name shows at
    // its first answer, not 30 s later, so the restart check in `follow` can fire)
    let last_ok = Mutex::new(if may_lead { Instant::now() + STARTUP } else { Instant::now() }); // until we first hear from the leader
    let (beats, heard) = (Default::default(), Default::default());
    Arc::new(Cluster { addr: addr.into(), reader, leader, led: OnceLock::new(), beats, view, view_releases, view_offers, view_least: Default::default(), last_ok, heard, mirrored: Default::default(), cut_off: Default::default(), others: Default::default(), may_lead, serves_store, taken_back, after_a_node, rang: tokio::sync::watch::Sender::new(0), by_inbox: false, unled: None, node })
}

/// A guest that writes through the bucket's inbox (`Cluster::guest`): it reads the lake as a `Reads` guest does, and says so.
fn inboxed(t: Term, may_lead: bool, node: Arc<crate::node_state::NodeState>) -> Arc<Cluster> {
    let mut guest = made("", t, true, may_lead, false, (false, false), node);
    Arc::get_mut(&mut guest).expect("made just now: no other handle").by_inbox = true;
    guest
}

/// A node that just started under a leader, reading the commit stream (its view reads no WAL):
/// what the leader has committed, then until this node holds it too (`Lake::caught_up` waits on
/// it, and refuses meanwhile). Restarted after a failover, its catalog view lacks what the new
/// leader took over from the old one's WAL until the new leader flushes it, a moment after it
/// leads. A new leader answers only once it has recovered what its followers held (up to 20 s,
/// `replica::recover`), and an answer from an older catalog given up waiting sooner is what made a
/// table just made "not found". After 30 s the leader is waited for as long as it holds its term:
/// one that keeps its mark but doesn't answer is still opening the lake (replaying its catalog's
/// WAL took one 11.5 minutes on R2 on 10-25), and this node's own catalog lacks what it took over,
/// so reads answered from it went back 26 minutes (reviews/soak-day-4205277.md). A leader that never
/// answers loses its term to its followers (`follow`), and this node starts again. A node that `lives` says on its stderr that
/// its leader refuses it; a guest's one statement says so itself.
pub fn catch_up(lake: Arc<Lake>, store: Store, leader: Term, lives: bool) {
    lake.caught.send_replace(false);
    let node = lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let (since, mut said) = (tokio::time::Instant::now(), 0);
        // (its last commit; a leader older than this one tells only its log's end, which a table's commit doesn't move)
        let ask = |path: String| {
            let (node, leader, lake) = (lake.node.clone(), leader.addr.clone(), lake.clone());
            async move {
                let r = crate::calls::call(&node, &leader, Call::get(&path).timeout(Duration::from_secs(2))).await.map_err(|_| None)?;
                if let status @ (401 | 403) = r.status {
                    refused(&lake, &leader, status, r.text().await.unwrap_or_default(), lives);
                    return Err(Some(status));
                }
                lake.heard_from_leader(); // (it answers us now)
                match r.ok() {
                    true => r.json::<u64>().await.map_err(|_| None),
                    false => Err(Some(r.status)),
                }
            }
        };
        let upto = loop {
            // (only a leader that has no such route is asked for its log's end: one that refused this node, before it had
            // the nodes' key, would have passed it at once with a catalog that lacked the leader's users, and the node
            // was open to anyone. CI's run 41359432087, attempt 2)
            // (its term's: the node that claimed it answers only once it leads, with what its followers held too)
            match ask(format!("/cluster/committed?term={}", leader.n)).await {
                Ok(c) => break Some((true, c)),
                Err(Some(404)) => {
                    if let Ok(upto) = ask("/cluster/visible".into()).await {
                        break Some((false, upto));
                    }
                }
                Err(_) => {}
            }
            if since.elapsed() < Duration::from_secs(30) {
                // (a leader that just took over answers a moment after this node started: every 50 ms for a second, then 200)
                tokio::time::sleep(Duration::from_millis(if since.elapsed() < Duration::from_secs(1) { 50 } else { 200 })).await;
                continue;
            }
            if !alive(&store, &leader, Some(lake.node.at(&lake.url))).await {
                break None;
            }
            let mins = since.elapsed().as_secs() / 60;
            if mins > said {
                said = mins;
                eprintln!("the leader at {} holds its term but hasn't answered in {mins} min (it is opening the lake): reads here wait for it", leader.addr);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        match upto {
            Some((true, c)) => {
                // (its stream brings it within a round trip, unless it is from before that leader's start and in the log alone (ADR-096):
                // read there, not waited for until the leader has folded its log)
                if !crate::write::holds(&lake, c, Duration::from_millis(150)).await {
                    if let Err(e) = lake.cat.ahead().await {
                        eprintln!("the catalog's log isn't readable here: {e:#}");
                    }
                }
                if !crate::write::holds(&lake, c, Duration::from_secs(30)).await {
                    eprintln!("this node's catalog hasn't reached its leader's commit {c} in 30 s: answering from it anyway");
                }
            }
            Some((false, upto)) => {
                let mut hwm = lake.hwm.subscribe();
                if tokio::time::timeout(Duration::from_secs(30), async { while lake.visible() < upto { let _ = tokio::time::timeout(Duration::from_millis(50), hwm.changed()).await; } }).await.is_err() {
                    eprintln!("this node's catalog hasn't reached its leader's commit {upto} in 30 s: answering from it anyway");
                }
            }
            // A leader whose mark is old by now died before we started: this node takes over, or
            // follows whoever does, in a moment, and starts again (`follow`). Answering from this
            // catalog meanwhile would miss what it committed last (a lone node killed, then the shell).
            None => {
                let gone = tokio::time::Instant::now() + Duration::from_secs(60);
                while tokio::time::Instant::now() < gone && !alive(&store, &leader, Some(lake.node.at(&lake.url))).await {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                eprintln!("the leader at {} is gone and nobody took over in 60 s: answering from this node's own catalog", leader.addr);
            }
        }
        lake.caught.send_replace(true);
    });
}

/// The leader refuses this node's calls (`catch_up`): its statements are told why, not "still catching up"
/// (`Lake::caught_up`), and once it has refused for a statement's wait, at once. Kept from its first refusal on, and said
/// on this node's stderr once it has stood that long. A `pondra sql` on a cluster whose nodes were started with a token,
/// run without it, waited, and every statement failed 57P03 (11-30, Google Cloud).
fn refused(lake: &Lake, leader: &str, status: u16, words: String, lives: bool) {
    let why = format!("the leader at {leader} refused this node ({status}: {}): a node calls its leader with the token its cluster's nodes were started with (PONDRA_ADMIN_TOKEN or --admin-token), or with the nodes' key, which it reads with the lake's master key (PONDRA_SECRET_KEY, the one its nodes have); without the token, or with a wrong token or master key, it can't catch up", words.trim());
    lake.refused_by_leader(why, lives);
}

/// The commit stream of the lake that `leader` leads, or why it keeps it from this node. (`published`: its reader asks the bucket only
/// for what the leader says is there, `Kv::heard`.)
pub async fn stream_of(node: &crate::node_state::NodeState, leader: &str) -> Result<crate::calls::Reply> {
    crate::calls::call(node, leader, Call::get("/cluster/log?published")).await.and_then(crate::calls::Reply::checked)
}

/// Follower or read-only node: follow the leader's commit stream (see `store.rs`). If it breaks,
/// reconnect; meanwhile reads stay where the stream was, just a little behind. A follower
/// (`replica`) of a leader that replicates commits also keeps every change on local disk and
/// says so: that is what lets the leader acknowledge a write before the bucket has it. `down` says whether the leader's
/// commit stream is down (`watch_leader` reads it: a read-only node then looks for a new leader). `follows` is the term this
/// node follows at `leader`. A newer one's leader there (this node's leader, started again) numbers its commits and row ids
/// over again, so none of its stream is taken: the stream ends, and the follow loop looks for the new term at once. None for
/// an attached lake, which no follow loop keeps: its stream goes on with whoever leads there (`members::follow`).
pub fn mirror(lake: Arc<Lake>, leader: String, follows: Option<u64>, me: String, replica: Option<Arc<ReplicaLog>>, down: Arc<std::sync::atomic::AtomicBool>) -> Vec<tokio::task::JoinHandle<()>> {
    // Acks, coalesced: however many changes arrive meanwhile, one request says "up to here".
    let (held, mut to_ack) = tokio::sync::watch::channel((0u64, 0u64, 0u64)); // term, first, last
    let l = leader.clone();
    let node = lake.node.clone();
    let acks = lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        while to_ack.changed().await.is_ok() {
            let (term, first, upto) = *to_ack.borrow_and_update();
            let ack = Call::post(format!("/cluster/ack?from={me}&term={term}&first={first}&upto={upto}"), bytes::Bytes::new());
            let _ = crate::calls::call(&node, &l, ack.timeout(Duration::from_secs(2))).await;
        }
    });
    // The stream is read by `members::follow`, which a joined page reads the same way. What is this node's alone (its replica
    // log, and the acks that say what it holds) rides on each frame, before the lake takes it.
    let mut term = None; // the leader's term, when its commits are replicated (`Frame::Start`)
    let frame = move |f: &Frame, lake: &Lake| {
        match (f, &replica) {
            (Frame::Start { term: t, .. }, _) if follows.is_some_and(|n| n != *t) => {
                lake.log.untaken.notify_one(); // (its follow loop looks now)
                return Err(if Some(*t) > follows { members::Open::Stop } else { members::Open::Retry }); // (an older one: that leader's node, on its way out)
            }
            (Frame::Start { term: t, replicated }, log) => {
                term = replicated.then_some(*t);
                log.iter().for_each(|log| log.start(*t));
            }
            (Frame::Change(d), log) => {
                if let (Some(log), Some(t)) = (log, term) {
                    match log.hold(t, d) {
                        Ok(Some((first, upto))) => drop(held.send_replace((t, first, upto))),
                        Ok(None) => {} // a newer leader exists: never ack this one again
                        Err(e) => eprintln!("keeping a replica: {e}"),
                    }
                }
            }
            (Frame::Durable(upto), log) => log.iter().for_each(|log| log.prune(*upto)),
            (Frame::Published(at), _) => lake.cat.heard(Some(*at)),
            (Frame::Committed(_), _) => {}
        }
        Ok(())
    };
    let down_open = down.clone(); // (the stream's: `open` says it is up)
    let node_open = lake.node.clone();
    let open = move || -> futures::future::BoxFuture<'static, std::result::Result<crate::calls::Reply, members::Open>> {
        let (down, node, leader) = (down_open.clone(), node_open.clone(), leader.clone());
        Box::pin(async move {
            match stream_of(&node, &leader).await {
                Ok(r) => {
                    down.store(false, std::sync::atomic::Ordering::Relaxed);
                    Ok(r)
                }
                Err(_) => Err(members::Open::Retry),
            }
        })
    };
    let gone = Arc::downgrade(&lake); // (the stream is down: its reader polls the bucket again)
    let down = move || {
        down.store(true, std::sync::atomic::Ordering::Relaxed);
        gone.upgrade().iter().for_each(|lake| lake.cat.heard(None));
    };
    let follow = lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, members::follow(Arc::downgrade(&lake), open, frame, down, true));
    vec![acks, follow]
}

/// Is this node coming back to its own term `t` after its own restart (an exec, Windows' new process,
/// the service supervisor's)? Then the term's lock file here is still held by the process on its way
/// out, or says `restarting`. Not when the process that claimed it ended (killed, and started again by
/// its service), nor when the file isn't here (it ran with another temp folder: a container started
/// again): taken back, the term's followers' lease ran out while the node opened the lake on a bucket,
/// one of them took the next term, and both opened the lake as leader, the first fenced by the second
/// (writes waited 12–15 s on simulated R2 for both). Such a node takes the next term as it starts. A
/// term with no lock file to look at (an older release's) is taken back, as before.
fn coming_back(t: &Term, claims: Option<&crate::node_state::Claims>) -> bool {
    match lock_path(t) {
        Some(path) => path.exists() && !gone_here(t, claims),
        None => t.lock.is_empty() || lock_dir().is_none(), // (no file named, or no folder here to look in: can't tell)
    }
}

/// Back after a restart, as the leader of term `t`: take its lock again (the exec, or the old
/// process's end, let go of it) and clear what it said. Windows may not have let the old process go
/// yet: then wait for its lock in the background.
fn relock(t: &Term, node: &Arc<crate::node_state::NodeState>) {
    // A claim handed over from the old node of this process (`Claims::hand`) is still locked by its own file: a second
    // open here would wait on that flock for good. So it only says what the term's file says, and keeps its lock.
    {
        let claims = node.claims.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, f)) = claims.get(&t.n) {
            say(f, "");
            return;
        }
    }
    let Some(path) = lock_path(t) else { return };
    let Ok(f) = open_lock(&path) else { return };
    let n = t.n;
    match f.try_lock() {
        Ok(()) => {
            say(&f, "");
            node.claims.0.lock().unwrap().insert(n, (path, f));
        }
        Err(std::fs::TryLockError::WouldBlock) => {
            let node = node.clone();
            std::thread::spawn(move || {
                if f.lock().is_ok() {
                    say(&f, "");
                    node.claims.0.lock().unwrap().insert(n, (path, f));
                }
            });
        }
        Err(_) => {} // the mark still covers it
    }
}

/// A leader (`Cluster::leader`) no follower hears, past its lease, whose beats weren't refused (`slow`): is it still there? Its bell was rung
/// at the first slow beat (`terms::Ear::ring_slow`): a leader that marked itself since is there, busy, and this
/// follower doesn't take its term, for up to `THERE` past the lease (`since`); one silent for `HEARD` is frozen or gone,
/// and passed. (A leader busy with a big fill on small machines, its link full of the fill's reads, kept missing beats
/// while it worked, and a follower took its term and ended the fill: 12-01 on Google Cloud, 2 vCPUs a node.) Its lock
/// file can't tell: a frozen process holds it as a busy one does. One no follower reaches for longer than `THERE` is
/// passed all the same, so writes through them don't stall for good; one that doesn't answer its bell (an older
/// release's, a replicating one's: no `ear`) is passed at its lease, as before.
/// Its bell is rung again each `HEARD` while it answers (`Ear::old`): a leader that marked itself once, then hung, is
/// passed about `HEARD` later, not at `THERE` (12-02 audit L2).
async fn still_there(store: &Store, leader: &Term, ear: &mut Option<Ear>, since: &mut Option<Instant>) -> bool {
    let Some(rung) = ear.as_ref() else { return false };
    let first = since.is_none();
    if since.get_or_insert_with(Instant::now).elapsed() >= THERE {
        return false;
    }
    match rung.gone(store).await {
        Some(true) => false, // (rung, and silent for `HEARD`)
        None => true,        // (rung, its answer not in yet: looked at again next beat)
        Some(false) => {
            if first {
                eprintln!("the leader at {} answered none of this node's beats for the lease, but it answered its bell: its term is kept up to {} s more", leader.addr, THERE.as_secs());
            }
            if rung.old() {
                // (rung again, it must mark itself again; a ring the bucket refused keeps the last answer)
                if let Some(again) = Ear::ring_slow(store, leader).await {
                    *ear = Some(again);
                }
            }
            true
        }
    }
}

#[cfg(test)]
mod tests {
    /// A leader started again at its own address leads a newer term there. A member's stream ends at that term's first frame,
    /// none of it taken (it numbers commits and row ids over again), and wakes the loop that looks for the term. An attached
    /// lake's, which no such loop keeps, goes on with it.
    #[tokio::test]
    async fn a_members_stream_ends_at_a_newer_term_and_an_attached_lakes_goes_on() {
        use super::{Call, Duration, Frame};
        use crate::calls::{Dial, Reply};
        use crate::node_state::{Given, NodeState};
        use futures::{future::BoxFuture, StreamExt};
        /// The leader's commit stream, a connection at a time: term 1's, then term 2's, then none.
        struct Twice(std::sync::atomic::AtomicU64);
        impl Dial for Twice {
            fn url(&self, to: &str) -> String { to.into() }
            fn unreached(&self, _: &anyhow::Error) -> bool { true }
            fn unsent(&self, _: &anyhow::Error) -> bool { true }
            fn call<'a>(&'a self, _: &'a NodeState, _: &'a str, _: Call) -> BoxFuture<'a, anyhow::Result<Reply>> {
                let term = 1 + self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async move {
                    anyhow::ensure!(term <= 2, "the leader is gone");
                    let sent = [Frame::Start { term, replicated: false }, Frame::Committed(10 * term)].map(|f| anyhow::Ok(f.encode()));
                    Ok(Reply::new(200, None, None, futures::stream::iter(sent).boxed()))
                })
            }
        }
        for follows in [Some(1), None] {
            let given = Given { dial: Some(std::sync::Arc::new(Twice(Default::default()))), ..Default::default() };
            let node = NodeState::claiming(crate::lifecycle::unhosted(), crate::settings::Values::now(), Default::default(), &given);
            let lake = crate::store::Lake::open(&format!("memory://mirror-{}", uuid::Uuid::new_v4().simple()), true, false, node).await.unwrap();
            let tasks = super::mirror(lake.clone(), "leader".into(), follows, "me".into(), None, Default::default());
            // (the frames it took are relayed; a stream's first Start is not)
            let took = || lake.cat.subscribe().0.iter().map(|f| match f {
                Frame::Start { term, .. } => format!("term {term}"),
                Frame::Committed(n) => format!("up to {n}"),
                _ => "another".into(),
            }).collect::<Vec<_>>();
            let wait = Duration::from_secs(20);
            if follows.is_some() {
                tokio::time::timeout(wait, lake.log.untaken.notified()).await.expect("the loop that looks for the term is woken");
                tokio::time::timeout(wait, async { while !tasks[1].is_finished() { tokio::time::sleep(Duration::from_millis(20)).await } }).await.expect("its stream has ended");
                assert_eq!(took(), ["up to 10"]);
            } else {
                tokio::time::timeout(wait, async { while took().len() < 3 { tokio::time::sleep(Duration::from_millis(20)).await } }).await.expect("the new term's stream is taken");
                assert_eq!(took(), ["up to 10", "term 2", "up to 20"]);
                assert!(!tasks[1].is_finished(), "it asks again");
            }
            tasks.iter().for_each(|t| t.abort());
        }
    }

    /// A node started beside one that found a newer term led elsewhere (`found`) follows that term without asking its leader
    /// first: the leader answers once it has its members' copies (`replica::recover`), this node's too, which this node gives
    /// once it has started. Any other start asks.
    #[tokio::test]
    async fn a_node_beside_follows_the_term_found_and_asks_nothing() {
        use super::Call;
        use crate::calls::{Dial, Reply};
        use crate::node_state::{Given, NodeState};
        use futures::future::BoxFuture;
        use std::sync::{atomic::AtomicUsize, atomic::Ordering::SeqCst, Arc};
        /// A leader that doesn't answer yet: how often it was asked.
        #[derive(Default)]
        struct Asked(AtomicUsize);
        impl Dial for Asked {
            fn url(&self, to: &str) -> String { to.into() }
            fn unreached(&self, _: &anyhow::Error) -> bool { true }
            fn unsent(&self, _: &anyhow::Error) -> bool { true }
            fn call<'a>(&'a self, _: &'a NodeState, _: &'a str, _: Call) -> BoxFuture<'a, anyhow::Result<Reply>> {
                self.0.fetch_add(1, SeqCst);
                Box::pin(async { anyhow::bail!("not there yet") })
            }
        }
        let store: super::Store = Arc::new(object_store::memory::InMemory::new());
        let leads = NodeState::unhosted();
        super::claim(&store, 1, "10.0.0.3:8080", leads.at("memory://found")).await.unwrap().expect("the first term");
        for (found, asked) in [(true, 0), (false, 1)] {
            let dial = Arc::new(Asked::default());
            let given = Given { dial: Some(dial.clone()), ..Default::default() };
            let node = NodeState::claiming(crate::lifecycle::unhosted(), crate::settings::Values::now(), Default::default(), &given);
            let (c, _) = super::Cluster::join(&store, "memory://found", "10.0.0.2:8080", false, true, false, found, false, node).await.unwrap();
            assert_eq!((c.leader().n, c.leader().addr.as_str(), dial.0.load(SeqCst)), (1, "10.0.0.3:8080", asked), "found: {found}");
        }
        leads.claims.clear();
    }

    /// A leader killed and started again at its own address claims the next term and answers no beat until it has its
    /// members' copies. A follower whose beat waits there finds that term and follows it, long before its lease on the old
    /// one is out.
    #[tokio::test(start_paused = true)]
    async fn a_follower_finds_the_next_term_while_its_beat_waits() {
        use super::{Call, Duration, Term};
        use crate::calls::{Dial, Reply};
        use crate::lifecycle::{Beside, Lifecycle, Unhosted};
        use crate::node_state::{Given, NodeState};
        use futures::future::BoxFuture;
        use std::sync::{atomic::AtomicUsize, atomic::Ordering::SeqCst, Arc};
        /// Refused once (the leader was killed), then never answered (it starts again).
        #[derive(Default)]
        struct Starts(AtomicUsize);
        impl Dial for Starts {
            fn url(&self, to: &str) -> String { to.into() }
            fn unreached(&self, _: &anyhow::Error) -> bool { true }
            fn unsent(&self, _: &anyhow::Error) -> bool { true }
            fn call<'a>(&'a self, _: &'a NodeState, _: &'a str, _: Call) -> BoxFuture<'a, anyhow::Result<Reply>> {
                let refused = self.0.fetch_add(1, SeqCst) == 0;
                Box::pin(async move {
                    if !refused {
                        std::future::pending::<()>().await;
                    }
                    anyhow::bail!("refused")
                })
            }
        }
        /// A host that starts a node beside, and says which.
        struct Hosts(tokio::sync::mpsc::UnboundedSender<Beside>);
        impl Lifecycle for Hosts {
            fn stop(&self, why: String) { Unhosted.stop(why) }
            fn restart(&self, why: &str, carried: &[(&str, String)]) -> ! { Unhosted.restart(why, carried) }
            fn say(&self, line: &str) { Unhosted.say(line) }
            fn one_off(&self) -> bool { false }
            fn owns_process(&self) -> bool { true }
            fn program(&self) -> anyhow::Result<std::path::PathBuf> { Unhosted.program() }
            fn lead_elsewhere<'a>(&'a self, dir: &'a str, reaches: &'a crate::reaches::Reaches) -> BoxFuture<'a, anyhow::Result<()>> { Unhosted.lead_elsewhere(dir, reaches) }
            fn hand_over(&self, _: &str, beside: Beside) -> bool { self.0.send(beside).is_ok() }
        }
        let store: super::Store = Arc::new(object_store::memory::InMemory::new());
        let (again, at) = (NodeState::unhosted(), "10.0.0.1:8080");
        super::mark_alive(&store, 9_121).await.unwrap(); // (the old term's mark is fresh: only the next term says it is over)
        super::claim(&store, 9_122, at, again.at("memory://next")).await.unwrap().expect("the next term");
        let (tx, mut told) = tokio::sync::mpsc::unbounded_channel();
        let given = Given { dial: Some(Arc::new(Starts::default())), ..Default::default() };
        let node = NodeState::claiming(Arc::new(Hosts(tx)), crate::settings::Values::now(), Default::default(), &given);
        let old = Term { n: 9_121, addr: at.into(), lock: String::new(), bell: false };
        let c = super::made("10.0.0.2:8080", old, false, true, false, (false, false), node.clone());
        let t0 = tokio::time::Instant::now();
        c.follow(store, "memory://next", Default::default(), Box::new(|_| {}), Arc::new(|| None), &node);
        let beside = tokio::time::timeout(Duration::from_secs(60), told.recv()).await.expect("it follows");
        assert_eq!(beside, Some(Beside::Follow));
        assert!(t0.elapsed() < Duration::from_secs(2), "a beat, then a quarter of a second into the next: {:?}", t0.elapsed());
        again.claims.clear();
    }

    /// A leader followers can't reach but that answers its bell keeps its term; one that answered once and then hung is
    /// passed about `HEARD` after its last answer, not at `THERE` (12-02 audit L2: one mark after the first ring kept it
    /// for 60 s).
    #[tokio::test(start_paused = true)] // (on paused time: its waits pass at once, on the clock the ear reads)
    async fn a_slow_leader_that_hangs_after_answering_its_bell_is_passed_in_seconds() {
        use super::{listen, mark_alive, Ear, Store, Term};
        use std::time::Duration;
        let store: Store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let leader = Term { n: 9_101, addr: "10.0.0.1:8080".into(), lock: String::new(), bell: true };
        mark_alive(&store, leader.n).await.unwrap();
        // (the leader: it marks itself when rung, as `terms::mark_every` does each second)
        let marks = tokio::spawn({
            let (store, n) = (store.clone(), leader.n);
            async move {
                let mut bell = None;
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if listen(&store, &mut bell).await {
                        mark_alive(&store, n).await.unwrap();
                    }
                }
            }
        });
        let (mut ear, mut since) = (Ear::ring_slow(&store, &leader).await, None);
        assert!(ear.is_some(), "rung");
        let t0 = tokio::time::Instant::now();
        while t0.elapsed() < Duration::from_secs(20) {
            assert!(super::still_there(&store, &leader, &mut ear, &mut since).await, "it answers its bell: kept, {:?} in", t0.elapsed());
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        marks.abort(); // (it hangs: no mark from now on)
        let hung = tokio::time::Instant::now();
        while super::still_there(&store, &leader, &mut ear, &mut since).await {
            assert!(hung.elapsed() < Duration::from_secs(15), "a hung leader is passed in about HEARD, not THERE");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// A claim the old node handed over (`Claims::hand`) is still held by this process: `relock` keeps it, clears what the
    /// term's file says, and opens no second file on it (a second flock would wait on the first for good).
    #[test]
    fn relock_keeps_a_handed_over_claim() {
        let Some(dir) = super::lock_dir() else { return }; // (no folder for lock files here: nothing to relock)
        let id = "0123456789abcdef0123456789abcdef";
        let path = dir.join(format!("{id}.lock"));
        let f = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&path).unwrap();
        f.try_lock().unwrap();
        let node = crate::node_state::NodeState::unhosted();
        node.claims.0.lock().unwrap().insert(1, (path.clone(), f));
        super::say(&node.claims.0.lock().unwrap()[&1].1, "restarting 1");
        let t = super::Term { n: 1, addr: String::new(), lock: id.into(), bell: false };
        super::relock(&t, &node);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "", "what the term's file says is cleared");
        assert!(node.claims.0.lock().unwrap().contains_key(&1), "the claim is still held");
        node.claims.clear();
        std::fs::remove_file(&path).unwrap();
    }

    /// `stop_mirror` ends the mirror tasks it was given and waits for them: a task that held a clone of `x` lets it go.
    #[tokio::test]
    async fn stop_mirror_ends_the_mirror_tasks() {
        use std::sync::Arc;
        let node = crate::node_state::NodeState::unhosted();
        let c = super::made("10.0.0.2:8080", super::Term { n: 9_102, addr: String::new(), lock: String::new(), bell: false }, false, false, false, (false, false), node);
        let x = Arc::new(());
        let held = x.clone();
        let h = tokio::spawn(async move {
            let _held = held;
            std::future::pending::<()>().await
        });
        c.mirroring(vec![h]);
        c.stop_mirror().await;
        assert_eq!(Arc::strong_count(&x), 1, "the task ended, and let its clone go");
    }
}
