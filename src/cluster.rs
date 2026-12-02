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
use crate::dial::Call;
use crate::log::now_ms;
use crate::members::{self, Members};
use crate::lifecycle::Guest;
use crate::replica::ReplicaLog;
use crate::store::{Frame, Lake, Store};
use crate::terms::{alive, claim, deaf, gone_here, holder, latest, listen, lock_dir, lock_path, mark_alive, open_lock, reread_clock, say, stepped_down, superseded, wait_for, Ear, Holder, Term, LEASE};
use anyhow::Result;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use crate::clock::Instant;
use std::time::Duration;

const STARTUP: Duration = Duration::from_secs(30); // a new leader may need this long to open the catalog

/// What a node says to its leader beside its release, as headers: the oldest start of its running statements
/// (`readings.rs`), which its host knows and this module doesn't name.
pub type Said = Arc<dyn Fn() -> Vec<(&'static str, String)> + Send + Sync>;
const CUT_OFF: Duration = Duration::from_secs(15); // a leader that hasn't reached the bucket this long steps aside
const THERE: Duration = Duration::from_secs(60); // how long past its lease a leader followers can't reach but that is there keeps its term (`still_there`)
pub const CUT_OFF_HEADER: &str = "x-pondra-cut-off"; // (a heartbeat's answer from a leader cut off)

pub struct Cluster {
    pub addr: String, // a node is known by its address
    pub reader: bool, // read-only nodes never lead, run tasks or accept writes
    pub leader: Term, // fixed for this process's lifetime: a new leader means a restart
    beats: Mutex<BTreeMap<String, (Instant, String, u32)>>, // leader: follower -> last heartbeat, its release and format
    view: Mutex<Vec<String>>,                // follower: live nodes, as told by the leader
    view_releases: Mutex<Option<BTreeMap<String, String>>>, // follower: their releases, as told with them (None: a leader that doesn't)
    last_ok: Mutex<Instant>,                 // follower: last heartbeat the leader answered
    heard: std::sync::atomic::AtomicBool,    // follower: the leader has answered us at least once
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
    /// A guest that writes through the bucket's inbox (`inboxed`): it reads as a reader does, and its writes go to the
    /// leader through the inbox, since the leader doesn't answer from here (`write::by_inbox`).
    by_inbox: bool,
    /// The node it is (`node_state.rs`): its lifecycle, and its claims' lock files (`Claims`).
    node: Arc<crate::node_state::NodeState>,
}

impl Cluster {
    /// Follow a live leader; lead if nobody leads (or the latest term is ours, and we're coming back
    /// from our own restart: `coming_back`). `may_lead` false: our store is another node's (`pondra://`),
    /// which leads its lake; we follow it, and wait for it, and never claim a term (invariant 299). `serves_store`
    /// is the node's own `--serve-store` (`served.rs`), kept for `cut_off`.
    pub async fn join(store: &Store, lake: &str, addr: &str, reader: bool, may_lead: bool, serves_store: bool, node: Arc<crate::node_state::NodeState>) -> Result<Arc<Cluster>> {
        let (mut said, mut taken_back) = (false, false);
        let leader = loop {
            let now = match holder(store, Some(node.at(lake))).await {
                Ok(h) => h,
                // (the holder went away since it answered: look again, rather than end the node)
                Err(_) if !may_lead => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Err(e) => return Err(e),
            };
            match now {
                Holder::Led(t) | Holder::Recording(t) | Holder::Free(Some(t)) if reader => break t, // (we only read anyway)
                Holder::Free(None) if reader => break Term { n: 0, addr: String::new(), lock: String::new(), bell: false },
                Holder::Led(t) if !may_lead => break t,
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
                    if coming_back(&t, Some(&node.claims)) && !stepped_down(store, t.n).await {
                        relock(&t, &node);
                        reread_clock(store, t.n, node.at(lake)).await;
                        taken_back = true;
                        break t;
                    }
                    if let Some(t) = claim(store, t.n + 1, addr, node.at(lake)).await? {
                        break t; // (or someone else just did: look again)
                    }
                }
                // (a leader elsewhere that doesn't answer from here, and didn't mark itself when we rang, is gone: the next
                // term, once it looks dead. Following it would wait for it instead)
                Holder::Led(t) => {
                    if answers(&t, &node).await || !deaf(store, &t, Some(node.at(lake))).await {
                        break t;
                    }
                }
                Holder::Recording(t) => wait_for(store, &t, Some(node.at(lake))).await, // a `pondra sql` INSERT is recording: wait
                Holder::Free(t) => {
                    if let Some(t) = claim(store, t.map_or(1, |t| t.n + 1), addr, node.at(lake)).await? {
                        break t; // (or someone else just did: look again)
                    }
                }
            }
        };
        Ok(made(addr, leader, reader, may_lead, serves_store, taken_back, node.clone()))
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
    pub async fn guest(store: &Store, lake: &str, guest: Guest, may_lead: bool, node: Arc<crate::node_state::NodeState>) -> Result<Arc<Cluster>> {
        let writes = guest == Guest::Writes;
        let not_led = || anyhow::anyhow!("the node that serves this store doesn't lead it or answer from here, and a write can't go another way: start it, or read");
        loop {
            match holder(store, Some(node.at(lake))).await? {
                Holder::Led(t) => {
                    let follower = made("", t.clone(), false, false, false, false, node.clone());
                    if (!writes || !crate::env::is_set("PONDRA_NO_DIRECT")) && follower.leader_alive().await {
                        return Ok(follower);
                    }
                    return match (writes, may_lead) {
                        (false, _) => Ok(made("", t, true, may_lead, false, false, node.clone())),
                        (true, false) => Err(not_led()),
                        (true, true) => Ok(inboxed(t, may_lead, node.clone())),
                    };
                }
                // (another one-off writer is recording: a read reads beside it, a write waits for it to finish)
                Holder::Recording(t) => {
                    if !writes {
                        return Ok(made("", t, true, may_lead, false, false, node.clone()));
                    }
                    wait_for(store, &t, Some(node.at(lake))).await;
                }
                // (nobody alive: a read reads what is there, and a write claims the next term and leads it)
                Holder::Free(t) => {
                    if !writes {
                        return Ok(made("", t.unwrap_or(Term { n: 0, addr: String::new(), lock: String::new(), bell: false }), true, may_lead, false, false, node.clone()));
                    }
                    if !may_lead {
                        return Err(not_led());
                    }
                    if let Some(term) = claim(store, t.map_or(1, |t| t.n + 1), "", node.at(lake)).await? {
                        return Ok(made("", term, false, true, false, false, node.clone()));
                    }
                    // (someone else claimed it just now: look again)
                }
            }
        }
    }

    /// Leader side of a heartbeat: our term and the live members, or nothing while this leader
    /// can't reach the bucket (the follower takes over: `follow`). (`said`: the follower's release
    /// and format, `format::said`; the answer keeps its shape, which every release reads.)
    pub fn beat(&self, addr: String, said: (String, u32)) -> Option<(u64, Vec<String>)> {
        self.beats.lock().unwrap().insert(addr, (Instant::now(), said.0, said.1));
        (!self.unreached()).then(|| (self.leader.n, self.nodes()))
    }

    /// Leader: each ring of the inbox's bell this node hears (`inbox::serve` drains on it).
    pub fn rings(&self) -> tokio::sync::watch::Receiver<u64> { self.rang.subscribe() }

    /// Leader: the live members' releases, this node's too.
    pub fn releases(&self) -> BTreeMap<String, String> {
        let beats = self.beats.lock().unwrap();
        let mut out: BTreeMap<String, String> = beats.iter().filter(|(_, (t, ..))| t.elapsed() < LEASE).map(|(a, (_, v, _))| (a.clone(), if v.is_empty() { "older".into() } else { v.clone() })).collect();
        out.insert(self.addr.clone(), self.node.release.clone());
        out
    }

    /// Has this node heard from the leader within the lease? Peers ask before taking over.
    pub fn leader_ok(&self) -> bool { self.is_leader() || self.last_ok.lock().unwrap().elapsed() < LEASE }

    /// What peers asking `/cluster/leader` get: our leader's term, and whether we still hear it.
    pub fn leader_status(&self) -> (u64, bool) { (self.leader.n, self.leader_ok() && !self.unreached()) }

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
                let ok = mark_alive(&store, me.leader.n).await.is_ok();
                if ok {
                    m.store(now_ms(), std::sync::atomic::Ordering::Relaxed);
                    // (a newer term claimed meanwhile: cut off a moment ago, or paused for longer
                    // than a lease. SlateDB's fencing stops our commits; this stops our reads too.)
                    if superseded(&store, me.leader.n).await {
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
                let heard = marked.load(std::sync::atomic::Ordering::Relaxed).max(bucket.as_deref().map_or(0, crate::budget::answered));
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
            let mut slow = false; // (…and wasn't refused at once: the leader may be there, slow to reach: `still_there`)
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
                let beat = said().into_iter().fold(Call::post(format!("/cluster/beat?from={}", self.addr), bytes::Bytes::new()), |c, (k, v)| c.header(k, v));
                let sent = Instant::now();
                let answer = crate::dial::call(&self.node, &self.leader.addr, beat.timeout(Duration::from_secs(2))).await;
                missed = !answer.as_ref().is_ok_and(|r| r.ok() || r.headers.contains_key(CUT_OFF_HEADER)); // (a leader cut off answers: its branch below keeps its pace)
                // (refused at once: nothing listens at the leader's address. Answered with an error, or not in time: a
                // process may be there, slow to reach)
                slow = missed && (answer.is_ok() || sent.elapsed() >= Duration::from_secs(1));
                if slow && ear.is_none() && self.may_lead {
                    // (rung now, not at the lease: its answer, a mark in `HEARD`, is in by then or soon after, so a
                    // frozen leader is passed about as soon as before)
                    ear = Ear::ring_slow(&store, &self.leader).await;
                }
                if self.may_lead && answer.as_ref().is_ok_and(|r| r.headers.contains_key(CUT_OFF_HEADER)) {
                    // The leader says it can't reach the bucket: no lease to wait out, no peer to
                    // ask. Take the next term once this node has reached the bucket for a few
                    // seconds (claiming needs it): if the bucket was down for everyone, the leader
                    // reaches it again in those seconds, and keeps leading.
                    match latest(&store).await {
                        Ok(Some(t)) if t.n > self.leader.n => self.node.life.restart(&format!("term {} has a newer leader", t.n), &[]),
                        Ok(_) if reached.get_or_insert_with(Instant::now).elapsed() >= Duration::from_secs(3) => {
                            if claim(&store, self.leader.n + 1, &self.addr, self.node.at(&lake)).await.is_ok() {
                                self.node.life.restart("the leader can't reach the bucket: the next term was claimed", &[]);
                            }
                        }
                        Ok(_) => {}
                        Err(_) => reached = None, // (nor can we: wait)
                    }
                    continue;
                }
                reached = None;
                match answer.and_then(crate::dial::Reply::checked) {
                    Ok(r) => {
                        let releases = r.headers.get(crate::format::RELEASES_HEADER).and_then(|v| serde_json::from_slice(v.as_bytes()).ok());
                        let (term, nodes): (u64, Vec<String>) = r.json().await.unwrap_or_default();
                        if term != self.leader.n {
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
                        *self.last_ok.lock().unwrap() = Instant::now();
                        self.heard.store(true, std::sync::atomic::Ordering::Relaxed);
                        (there_since, ear) = (None, None);
                    }
                    // A leader that stepped down is gone for good: the next term at once.
                    Err(_) if self.may_lead && stepped_down(&store, self.leader.n).await => {
                        if !matches!(latest(&store).await, Ok(Some(t)) if t.n > self.leader.n) {
                            claim(&store, self.leader.n + 1, &self.addr, self.node.at(&lake)).await.ok();
                        }
                        self.node.life.restart("the leader stepped down", &[]);
                    }
                    // A member that lost the leader takes over after the lease (if no peer still
                    // hears it). One that never reached it — say, outside the cluster's network —
                    // only once the leader is gone (`alive`): it never deposes a live one.
                    Err(_) if self.may_lead && if self.heard.load(std::sync::atomic::Ordering::Relaxed) { !self.leader_ok() } else { !alive(&store, &self.leader, Some(self.node.at(&lake))).await || deaf(&store, &self.leader, Some(self.node.at(&lake))).await } => match latest(&store).await {
                        Ok(Some(t)) if t.n > self.leader.n => self.node.life.restart(&format!("term {} has a newer leader", t.n), &[]), // follow it
                        Ok(_) if self.peer_sees_leader().await => {}     // only our link to the leader is down
                        Ok(_) if slow && still_there(&store, &self.leader, &mut ear, &mut there_since).await => {} // a leader there, slow to reach
                        Ok(_) => {
                            claim(&store, self.leader.n + 1, &self.addr, self.node.at(&lake)).await.ok(); // we win the term, or someone else does
                            self.node.life.restart("the leader stopped answering (and no peer hears it): the next term was claimed", &[]);
                        }
                        Err(_) => {} // can't reach the bucket either: wait
                    },
                    Err(_) => {}
                }
            }
        });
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
                    let now = said();
                    if !now.is_empty() || told {
                        told = !now.is_empty();
                        let told = now.into_iter().fold(Call::post(format!("/cluster/said?from={}", self.addr), bytes::Bytes::new()), |c, (k, v)| c.header(k, v));
                        let _ = crate::dial::call(&self.node, &self.leader.addr, told.timeout(Duration::from_secs(2))).await; // (missed: said again next second)
                    }
                    if down.load(std::sync::atomic::Ordering::Relaxed) && matches!(latest(&store).await, Ok(Some(t)) if t.n != self.leader.n) {
                        self.node.life.restart("another leads", &[]);
                    }
                }
                // Following a leader that has been gone for two checks: reopen reading the
                // catalog's WAL as well, or what it committed in its last seconds (not yet in the
                // files our view reads) would stay invisible until a new leader appears.
                gone = if streamed && !self.leader_alive().await { gone + 1 } else { 0 };
                if gone >= 2 || matches!(latest(&store).await, Ok(Some(t)) if t.n != self.leader.n) {
                    self.node.life.restart("the leader is gone or another leads", &[]);
                }
            }
        });
    }

    /// Does the leader of our term answer? (A read-only node follows its commit stream only then.)
    pub async fn leader_alive(&self) -> bool { answers(&self.leader, &self.node).await }

    /// Does another member still hear our leader (same term)?
    async fn peer_sees_leader(&self) -> bool {
        let peers = self.view.lock().unwrap().clone(); // the last member list we were given
        for peer in peers.iter().filter(|p| **p != self.addr && **p != self.leader.addr) {
            let ok = crate::dial::call(&self.node, peer, Call::get("/cluster/leader").timeout(Duration::from_secs(1))).await;
            if let Ok(r) = ok {
                if r.json::<(u64, bool)>().await.is_ok_and(|(term, ok)| ok && term == self.leader.n) {
                    return true;
                }
            }
        }
        false
    }
}

impl Members for Cluster {
    fn me(&self) -> &str { &self.addr }
    fn leader(&self) -> &Term { &self.leader }
    fn reader(&self) -> bool { self.reader }
    fn by_inbox(&self) -> bool { self.by_inbox }

    /// Live members, sorted: shard `s` of a task runs on `nodes[s % nodes.len()]`.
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

    /// Leader: the newest format every live follower knows (None: no followers).
    fn least_known(&self) -> Option<u32> { self.beats.lock().unwrap().values().filter(|(t, ..)| t.elapsed() < LEASE).map(|(_, _, f)| *f).min() }

    /// Of the live members `live`, those that say this node's release, so make its plans: the leader knows each one's from
    /// its beats, a follower from the leader's answer (`format::RELEASES_HEADER`). One with none on record is left out, as
    /// one of another release is. Under a leader that doesn't say them, every live member, as before: plans that differ are
    /// still found when they come back (`spmd::run`).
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

/// Does term `t`'s leader answer from here, as its leader?
async fn answers(t: &Term, node: &crate::node_state::NodeState) -> bool {
    let r = crate::dial::call(node, &t.addr, Call::get("/cluster/leader").timeout(Duration::from_secs(2))).await;
    match r {
        Ok(r) => r.json::<(u64, bool)>().await.is_ok_and(|(term, _)| term == t.n),
        Err(_) => false,
    }
}

/// A cluster as a node's start decided it (`Cluster::join`, `Cluster::guest`): the term it follows or leads, and what it is.
fn made(addr: &str, leader: Term, reader: bool, may_lead: bool, serves_store: bool, taken_back: bool, node: Arc<crate::node_state::NodeState>) -> Arc<Cluster> {
    let (view, view_releases) = (Mutex::new(vec![]), Mutex::new(None)); // a follower runs no shards until the leader lists it
    // (a node that never leads gets no startup grace: a holder that changed under its name shows at
    // its first answer, not 30 s later, so the restart check in `follow` can fire)
    let last_ok = Mutex::new(if may_lead { Instant::now() + STARTUP } else { Instant::now() }); // until we first hear from the leader
    let (beats, heard) = (Default::default(), Default::default());
    Arc::new(Cluster { addr: addr.into(), reader, leader, beats, view, view_releases, last_ok, heard, cut_off: Default::default(), others: Default::default(), may_lead, serves_store, taken_back, rang: tokio::sync::watch::Sender::new(0), by_inbox: false, node })
}

/// A guest that writes through the bucket's inbox (`Cluster::guest`): it reads the lake as a `Reads` guest does, and says so.
fn inboxed(t: Term, may_lead: bool, node: Arc<crate::node_state::NodeState>) -> Arc<Cluster> {
    let mut guest = made("", t, true, may_lead, false, false, node);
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
/// answers loses its term to its followers (`follow`), and this node starts again.
pub fn catch_up(lake: Arc<Lake>, store: Store, leader: Term) {
    lake.caught.send_replace(false);
    let node = lake.node.clone();
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let (since, mut said) = (tokio::time::Instant::now(), 0);
        // (its last commit; a leader older than this one tells only its log's end, which a table's commit doesn't move)
        let ask = |path: String| {
            let (node, leader, lake) = (lake.node.clone(), leader.addr.clone(), lake.clone());
            async move {
                let r = crate::dial::call(&node, &leader, Call::get(&path).timeout(Duration::from_secs(2))).await.map_err(|_| None)?;
                if let status @ (401 | 403) = r.status {
                    refused(&lake, &leader, status, r.text().await.unwrap_or_default());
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
fn refused(lake: &Lake, leader: &str, status: u16, words: String) {
    let why = format!("the leader at {leader} refused this node ({status}: {}): a node calls its leader with the token its cluster's nodes were started with (PONDRA_ADMIN_TOKEN or --admin-token), or with the nodes' key, which it reads with the lake's master key (PONDRA_SECRET_KEY, the one its nodes have); without the token, or with a wrong token or master key, it can't catch up", words.trim());
    lake.refused_by_leader(why);
}

/// Follower or read-only node: follow the leader's commit stream (see `store.rs`). If it breaks,
/// reconnect; meanwhile our own catalog view keeps us correct, just a little behind. A follower
/// (`replica`) of a leader that replicates commits also keeps every change on local disk and
/// says so: that is what lets the leader acknowledge a write before the bucket has it. `down` says whether the leader's
/// commit stream is down (`watch_leader` reads it: a read-only node then looks for a new leader).
pub fn mirror(lake: Arc<Lake>, leader: String, me: String, replica: Option<Arc<ReplicaLog>>, down: Arc<std::sync::atomic::AtomicBool>) {
    // Acks, coalesced: however many changes arrive meanwhile, one request says "up to here".
    let (held, mut to_ack) = tokio::sync::watch::channel((0u64, 0u64, 0u64)); // term, first, last
    let l = leader.clone();
    let node = lake.node.clone();
    lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        while to_ack.changed().await.is_ok() {
            let (term, first, upto) = *to_ack.borrow_and_update();
            let ack = Call::post(format!("/cluster/ack?from={me}&term={term}&first={first}&upto={upto}"), bytes::Bytes::new());
            let _ = crate::dial::call(&node, &l, ack.timeout(Duration::from_secs(2))).await;
        }
    });
    // The stream is read by `members::follow`, which a joined page reads the same way. What is this node's alone (its replica
    // log, and the acks that say what it holds) rides on each frame, before the lake takes it.
    let mut term = None; // the leader's term, when its commits are replicated (`Frame::Start`)
    let frame = move |f: &Frame, _: &Lake| match (f, &replica) {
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
        (Frame::Committed(_), _) => {}
    };
    let down_open = down.clone(); // (the stream's: `open` says it is up)
    let node_open = lake.node.clone();
    let open = move || -> futures::future::BoxFuture<'static, std::result::Result<crate::dial::Reply, members::Open>> {
        let (down, node, leader) = (down_open.clone(), node_open.clone(), leader.clone());
        Box::pin(async move {
            match crate::dial::call(&node, &leader, Call::get("/cluster/log")).await.and_then(crate::dial::Reply::checked) {
                Ok(r) => {
                    down.store(false, std::sync::atomic::Ordering::Relaxed);
                    Ok(r)
                }
                Err(_) => Err(members::Open::Retry),
            }
        })
    };
    lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, members::follow(Arc::downgrade(&lake), open, frame, move || down.store(true, std::sync::atomic::Ordering::Relaxed), true));
}

/// A client (a connection pool) for calls between nodes, sending `token` (none: unsigned), the `release` it says it runs, and who
/// calls (ADR-039).
pub fn client(token: Option<String>, release: &str) -> reqwest::Client {
    let mut headers: reqwest::header::HeaderMap = token.iter().filter_map(|t| format!("Bearer {t}").parse().ok()).map(|v| (reqwest::header::AUTHORIZATION, v)).collect();
    headers.extend(crate::format::headers(release).into_iter().filter_map(|(k, v)| Some((reqwest::header::HeaderName::from_static(k), v.parse().ok()?)))); // (who calls: ADR-039)
    // (a member that is gone without refusing, its host blackholed, is passed in 5 s, not the system's ~2 min: a node's calls
    // to its members treat a connect that times out as a member not reached, `Http::unreached`)
    let client = |b: reqwest::ClientBuilder| crate::tls::client(b.connect_timeout(std::time::Duration::from_secs(5))).default_headers(headers.clone()).build(); // (HTTPS between nodes: `tls.rs`)
    client(reqwest::Client::builder()).unwrap_or_else(|e| {
        // (a minimal container image with no CA certificates: nodes talk plain HTTP anyway)
        eprintln!("HTTPS calls out will fail: {e} (install the ca-certificates package)");
        client(reqwest::Client::builder().tls_certs_only([])).expect("an HTTP client")
    })
}

/// The client node `node` calls its lake's other nodes with: its token (`NodeState::token`: this process's, else its lake's
/// own key for its nodes, known once the lake is open: the client is made again then). Kept on the node (`Calls`).
pub fn http(node: &crate::node_state::NodeState) -> reqwest::Client { held(&node.calls.client, node.token(), |t| for_nodes(node.net.as_ref(), t, &node.release)) }

/// The client `kept` holds if it was made with `token`, else one `make` makes with it now, kept.
pub fn held(kept: &std::sync::Mutex<Option<(Option<String>, reqwest::Client)>>, token: Option<String>, make: impl FnOnce(Option<String>) -> reqwest::Client) -> reqwest::Client {
    let mut kept = kept.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((_, c)) = kept.as_ref().filter(|(t, _)| *t == token) {
        return c.clone();
    }
    let made = make(token.clone());
    *kept = Some((token, made.clone()));
    made
}

/// A client for the lake's nodes signed with `token`, made by `net` (`net::Net::nodes`), else as a native host makes one
/// (`client`): the calls between nodes go through the form's `Net` (audit 11-09 L5).
pub fn for_nodes(net: &dyn crate::net::Net, token: Option<String>, release: &str) -> reqwest::Client { net.nodes(token.as_deref()).unwrap_or_else(|| client(token, release)) }

/// A client with this process's own token (`node_state::process_token`) and no node's key, for a call no node makes: a store's
/// door's (`served.rs`, whose link is made at its first request, before any lake's key is known).
pub fn process_http() -> reqwest::Client { for_nodes(crate::net::process(), crate::node_state::process_token(), crate::node_state::BUILD) } // (no node makes it: this build's release)

/// The node's dial: HTTP between nodes, signed by the calling node's token (`http`).
pub struct Http;

impl crate::dial::Dial for Http {
    fn url(&self, to: &str) -> String {
        if to.contains("://") { to.to_string() } else { crate::tls::url(to) }
    }

    fn call<'a>(&'a self, node: &'a crate::node_state::NodeState, to: &'a str, c: crate::dial::Call) -> futures::future::BoxFuture<'a, anyhow::Result<crate::dial::Reply>> {
        Box::pin(send_call(node, crate::dial::Dial::url(self, to), c))
    }

    fn unreached(&self, e: &anyhow::Error) -> bool {
        e.downcast_ref::<reqwest::Error>().is_some_and(|e| e.is_connect() || e.is_timeout())
    }
}

/// One call over `http(node)`: the request as the node's own calls have always sent it, and the answer as a `Reply`.
async fn send_call(node: &crate::node_state::NodeState, url: String, c: crate::dial::Call) -> anyhow::Result<crate::dial::Reply> {
    use crate::dial::{Reply, Verb};
    let verb = match c.verb {
        Verb::Get => reqwest::Method::GET,
        Verb::Post => reqwest::Method::POST,
        Verb::Delete => reqwest::Method::DELETE,
    };
    let mut req = http(node).request(verb, format!("{url}{}", c.path));
    if c.json {
        req = req.header("content-type", "application/json");
    }
    if let Some(body) = c.body {
        req = req.body(body);
    }
    if let Some(d) = c.timeout {
        req = req.timeout(d);
    }
    if let Some(k) = c.bearer {
        req = req.bearer_auth(k);
    }
    if let Some(user) = c.user {
        req = req.header(crate::auth::AS_USER, user);
    }
    for (k, v) in c.headers {
        req = req.header(k, v);
    }
    let res = req.send().await?;
    let status = res.status().as_u16();
    let sqlstate = res.headers().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()).map(str::to_string);
    let failed = res.error_for_status_ref().err().map(anyhow::Error::from);
    let headers = res.headers().clone();
    let body = futures::TryStreamExt::map_err(res.bytes_stream(), anyhow::Error::from);
    Ok(Reply::new(status, sqlstate, failed, futures::StreamExt::boxed(body)).with_headers(headers))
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
    use std::sync::Mutex;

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

    /// A member whose host doesn't answer a connect (blackholed: here a listener whose queue is full, so the system drops
    /// the next connect's SYN) is passed in seconds, as not reached, not after the system's ~2 min of SYN retries.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_member_that_never_answers_a_connect_is_passed_in_seconds() {
        use std::time::Duration;
        let s = tokio::net::TcpSocket::new_v4().unwrap();
        s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let l = s.listen(1).unwrap();
        let addr = l.local_addr().unwrap();
        let mut held = vec![]; // (connected, never accepted: the queue fills, then a connect hangs)
        while let Ok(c) = tokio::time::timeout(Duration::from_secs(1), tokio::net::TcpStream::connect(addr)).await {
            held.push(c.unwrap());
            assert!(held.len() < 64, "the listener's queue never filled");
        }
        let t = std::time::Instant::now();
        let call = super::client(None, "test").post(format!("http://{addr}/cluster/beat")).send();
        let e = tokio::time::timeout(Duration::from_secs(20), call).await.expect("passed in seconds, not minutes").unwrap_err();
        assert!(e.is_connect() || e.is_timeout(), "taken for a member not reached (`Http::unreached`): {e}");
        assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
        drop((held, l));
    }

    /// A node started again at its own address after it stepped down leads the next term, and reads two objects to decide
    /// it (the newest term's record and its alive mark, side by side): whether that term stepped down (`cluster/left`) is
    /// asked only by a node that may be coming back from its own restart (`coming_back`: its lock still held here), a round
    /// trip and a request less a plain restart. One that is coming back asks, and takes its term back.
    #[tokio::test]
    async fn a_restart_at_its_own_address_asks_whether_its_term_left_only_when_coming_back() {
        use std::sync::{atomic::Ordering::Relaxed, Arc};
        let node = crate::node_state::NodeState::unhosted();
        let store = crate::store::counted(Arc::new(object_store::memory::InMemory::new()), &node.metrics);
        let (addr, reads) = ("127.0.0.1:9", || node.metrics.object_reads.load(Relaxed));
        let first = crate::terms::claim(&store, 1, addr, node.at("memory://r")).await.unwrap().expect("term 1");
        crate::terms::step_down(&store, first.n, &node.claims).await;
        let before = reads();
        let again = super::Cluster::join(&store, "memory://r", addr, false, true, false, node.clone()).await.unwrap();
        assert_eq!((again.leader.n, again.taken_back), (2, false), "the next term, claimed");
        assert_eq!(reads() - before, 2, "the term's record and its mark: not `left`");
        let before = reads();
        let back = super::Cluster::join(&store, "memory://r", addr, false, true, false, node.clone()).await.unwrap(); // (its lock held here: an exec's restart)
        assert_eq!((back.leader.n, back.taken_back), (2, true), "its own term, taken back");
        assert!(reads() - before > 2, "and `left` asked: {}", reads() - before);
    }

    /// A form's `Net` that makes the nodes' clients itself, counting each it makes and the token it was given.
    #[derive(Default)]
    struct Own(Mutex<Vec<Option<String>>>);

    impl crate::net::Net for Own {
        fn client(&self, _: crate::net::Policy) -> reqwest::Client { reqwest::Client::new() }
        fn nodes(&self, token: Option<&str>) -> Option<reqwest::Client> {
            self.0.lock().unwrap().push(token.map(str::to_string));
            Some(reqwest::Client::new())
        }
    }

    /// The calls between nodes go through the form's `Net` (audit 11-09 L5): it makes their client, signed with the node's
    /// token, once a token, and again when the token changes.
    #[test]
    fn the_nodes_client_is_made_by_the_forms_net() {
        let net = Own::default();
        let kept = Mutex::new(None);
        for token in ["the-lakes-key", "the-lakes-key", "an-admin-token"] {
            super::held(&kept, Some(token.to_string()), |t| super::for_nodes(&net, t, crate::node_state::BUILD));
        }
        assert_eq!(*net.0.lock().unwrap(), [Some("the-lakes-key".to_string()), Some("an-admin-token".to_string())]);
    }
}
