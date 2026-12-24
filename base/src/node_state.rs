//! The node as the code below the hosts sees it (redesign §8, step 2): what its host does when it must stop or start
//! again ([`Lifecycle`](crate::lifecycle::Lifecycle)), and what its stop waits for and refuses: whether it drains, the
//! requests and uses its doors hold, and its HTTP door's state. Every lake the node opens is handed it (`Lake::open`), so
//! a door reaches it through its App's lake (`app.lake.node`). It is never a static: two nodes in one process drain and
//! restart apart. What a stop does with it is the hosts' (`drain::drain`, `drain::close_door`, `idle::ended`).
use crate::lifecycle::Life;
use futures::{Stream, StreamExt};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

/// Where a node stops on purpose (`Given::stops`): true for a point (`store::maybe_crash`'s names) it stops at now.
pub type Stops = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// What a host gives the node it starts beside what its process has: none for a native host (`Given::default()`), and for
/// the sim's member (`sim::Cluster`) how it reaches the others, where it stops on purpose, whom to tell each start's state
/// to (its host keeps it beside the others, `Host::beside`, and the sim's network reaches its router).
#[derive(Clone, Default)]
pub struct Given {
    #[cfg(feature = "lake")]
    pub dial: Option<Arc<dyn crate::calls::Dial>>,
    pub stops: Option<Stops>,
    pub started: Option<Arc<dyn Fn(&Arc<NodeState>) + Send + Sync>>,
    /// Does all its work stay on the runtime it runs on, none of it moved to the process's queries' runtime
    /// (`spawns::queries`)? The sim's members: their time is their test's (paused), and a process holds many of them.
    pub one_runtime: bool,
    /// How far its machine's clock reads from the true time, in ms: 0, but for the sim's member whose clock is set off
    /// (`sim::Faults::clock_off`).
    pub clock_off_ms: i64,
    /// The release it says it runs, and so which plans it makes: its build's (`format::VERSION`), but for the sim's member
    /// set to say another (`sim::Faults::say_release`). A query spreads only over the members that say the same one.
    pub release: Option<String>,
    /// Does a shuffle it coordinates keep its pieces in the lake's store (`spmd::pieces`), not with the members that made
    /// them? No, but for the sim's member set to (`sim::Faults::keep_pieces_in_store`).
    pub pieces_in_store: bool,
    /// Does a shuffle it coordinates run its steps one after another, never all at once (`spmd::Shuffle::streamed`)? No,
    /// but for the sim's member set to (`sim::Faults::step_shuffles`), or a node run with `PONDRA_DEBUG_STEPPED`.
    pub shuffles_stepped: bool,
    /// The facts it reports on its beat (`needs::reported`), as its host gave: None, but for the sim's member set to
    /// (`sim::Faults::say_reported`). Read when asked, not at its making: `python::init` runs after it is made.
    pub reported: Option<Vec<crate::needs::Need>>,
}

impl NodeState {
    /// The facts it reports on its beat: its host's, else what this process offers (`needs::reported`), read now.
    pub fn reported(&self) -> Vec<crate::needs::Need> { self.reported.clone().unwrap_or_else(crate::needs::reported) }

    /// Does it stop at `point` now, as its host gave (`Given::stops`)?
    pub fn stops_at(&self, point: &str) -> bool { self.stops.as_ref().is_some_and(|s| s(point)) }

    /// Microseconds since the Unix epoch on its machine's clock: the core's (`clock::wall_us`), off as its host gave
    /// (`Given::clock_off_ms`, the sim's).
    pub fn wall_us(&self) -> u64 { (crate::clock::wall_us() as i64 + self.clock_off_ms * 1000).max(0) as u64 }

    /// It as it reaches the lake at `lake` (its URL or folder): what it reads of that lake's bucket's clock is that
    /// bucket's (`At`).
    pub fn at<'a>(&'a self, lake: &'a str) -> At<'a> { At { node: self, lake } }

    /// What it last read of the clock of the bucket `lake` is in (`clocks`): none read yet, the bucket's time is its
    /// machine's.
    pub(crate) fn reading(&self, lake: &str) -> Reading { let key = self.clock_key(lake); self.clocks.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get(&key).copied().unwrap_or_default() }

    /// Changes what it read of the clock of the bucket `lake` is in (`terms::read_clock`), under the lock.
    pub fn read_clock<R>(&self, lake: &str, change: impl FnOnce(&mut Reading) -> R) -> R { let key = self.clock_key(lake); change(self.clocks.lock().unwrap_or_else(std::sync::PoisonError::into_inner).entry(key).or_default()) }

    /// The key what it reads of a lake's bucket's clock is kept under (`clocks`): the bucket (`bucket_of`) and the endpoint the
    /// lake is reached with (`reaches`), as two servers can each hold a bucket of one name.
    fn clock_key(&self, lake: &str) -> String {
        let params = self.reaches.of(lake).and_then(|r| r.params);
        clock_key_of(lake, params.as_ref())
    }
}

/// The pure part of `NodeState::clock_key`: `bucket_of(lake)` and `@`, then the endpoint the bucket secret's settings name, as
/// `ext::build` reads it (`endpoint`; an R2 account's `account_id`; an Azure connection string's `BlobEndpoint`). Empty when
/// none is named, which is the environment's, as every such lake shares it.
fn clock_key_of(lake: &str, params: Option<&std::collections::BTreeMap<String, String>>) -> String {
    let get = |k: &str| params.and_then(|p| p.get(k)).map(String::as_str);
    let blob = get("connection_string").and_then(|c| c.split(';').filter_map(|kv| kv.split_once('=')).find(|(k, _)| k.eq_ignore_ascii_case("blobendpoint")).map(|(_, v)| v));
    format!("{}@{}", bucket_of(lake), get("endpoint").or(get("account_id")).or(blob).unwrap_or_default())
}

/// A node as it reaches one lake (`NodeState::at`). That lake's catalog ticks on its bucket's time, and its leases are
/// judged on it (`bucket_us`): another lake the node reaches may be in another bucket, with a clock of its own.
#[derive(Clone, Copy)]
pub struct At<'a> {
    pub node: &'a NodeState,
    /// The lake: its URL or folder.
    pub lake: &'a str,
}

impl std::ops::Deref for At<'_> {
    type Target = NodeState;
    fn deref(&self) -> &NodeState { self.node }
}

impl At<'_> {
    /// The lake's bucket's time as the node reckons it, in microseconds: its machine's, moved by how far it last found
    /// that bucket's clock ahead (`Reading`). What the lake's catalog ticks on (`kv::slate`).
    pub fn bucket_us(&self) -> u64 { (self.node.wall_us() as i64 + self.node.reading(self.lake).ahead_ms * 1000).max(0) as u64 }
}

/// What a node read of one bucket's clock (`terms::read_clock`, `NodeState::clocks`).
#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub struct Reading {
    /// How far ahead of its machine's clock the bucket's is, in ms, once more than `terms::OFF_MS`; 0 until then.
    pub ahead_ms: i64,
    /// When it read it: it reads it again to judge a mark at most once a minute (`terms::read_bucket`).
    pub at: Option<crate::clock::Instant>,
}

/// The bucket a lake is in, by which a node keeps what it read of its clock: `scheme://bucket`, or "" for a folder on
/// this machine, named as a path or a `file://` URL (its clock is this machine's).
fn bucket_of(lake: &str) -> String {
    match lake.split_once("://") {
        Some(("file", _)) | None => String::new(),
        Some((scheme, rest)) => format!("{scheme}://{}", rest.split('/').next().unwrap_or_default()),
    }
}

/// This build's release: what a node says it runs unless told another (`NodeState::release`), and what a client no node
/// makes says (`dial::process_http`).
pub const BUILD: &str = env!("CARGO_PKG_VERSION");

/// A node's lifecycle and its doors' state, shared by every lake it opens.
pub struct NodeState {
    /// What its host does when it must stop or start again.
    pub life: Life,
    /// The machine it runs on: its process's (`machine::install`), or, for the sim's members, one of its own.
    pub machine: crate::machine::Mach,
    /// The clients its calls out are made with, by whom each goes to: its process's host's (`net::install`), or its own.
    #[cfg(feature = "lake")]
    pub net: std::sync::Arc<dyn crate::net::Net>,
    /// How it calls its lake's other nodes (`Calls`).
    #[cfg(feature = "lake")]
    pub calls: Calls,
    /// How it reaches another member, or another lake's leader: its host's dial (`dial::native`: HTTP, or a page's), or the
    /// sim's, which reaches the members in its process.
    #[cfg(feature = "lake")]
    pub dial: std::sync::Arc<dyn crate::calls::Dial>,
    /// The release it says it runs (`Given::release`; its build's, `BUILD`, the package's version): what its calls
    /// say (`x-pondra-version`), and which plans it makes.
    pub release: String,
    /// A shuffle it coordinates keeps its pieces in the lake's store (`Given::pieces_in_store`).
    pub pieces_in_store: bool,
    /// A shuffle it coordinates runs its steps one after another (`Given::shuffles_stepped`).
    pub shuffles_stepped: bool,
    /// The facts it reports on its beat (`Given::reported`), or none given: `needs::reported`.
    reported: Option<Vec<crate::needs::Need>>,
    /// Where it stops on purpose, as its host gave (`Given::stops`: the sim's member), beside `PONDRA_CRASH`'s points.
    pub(crate) stops: Option<Stops>,
    /// Does all its work stay on the runtime it runs on (`Given::one_runtime`: the sim's member)?
    pub one_runtime: bool,
    /// How far its machine's clock reads off (`Given::clock_off_ms`), in ms.
    clock_off_ms: i64,
    /// What it read of each bucket's clock (`Reading`), by the bucket and its endpoint (`clock_key`): a lake's catalog ticks, and its leases
    /// are judged, on its own bucket's time (`At::bucket_us`). One reading for the node, which each lake's claim
    /// overwrote, set a lake in a bucket on a folder's time once the node claimed one there (11-29 audit M2).
    clocks: std::sync::Mutex<std::collections::HashMap<String, Reading>>,
    /// The SSD tiers its lakes have open, by folder (`store::disk_tier`): a lake and a branch's base that read the same
    /// files share one, so neither evicts what the other indexes. Held weakly: a tier goes with the last lake that reads it.
    /// (`Any`, since `cache::Disk` is above this layer: tools/layers.txt)
    pub tiers: std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, std::sync::Weak<dyn std::any::Any + Send + Sync>>>,
    /// The space it spills into past its memory: its process's host's (`scratch::install`), or this machine's folders.
    #[cfg(feature = "lake")]
    pub scratch: std::sync::Arc<dyn crate::scratch::Scratch>,
    /// Its settings, read once as it started (`settings::Values`).
    pub settings: crate::settings::Values,
    /// Its counters, which `/metrics` and `/stats` say (`metrics::Metrics`).
    pub metrics: Arc<crate::metrics::Metrics>,
    /// Why its lake's last move out of memory failed, when its host started it again on the lake in memory after one
    /// (`node::Options::move_failed`): `/stats` and `pondra.databases` say it.
    pub move_failed: std::sync::OnceLock<String>,
    /// What its drain refuses and waits for (`drain.rs`).
    pub drain: Drain,
    /// A write done through it wasn't in its own reads in time, and it said so (`write::seen_here`): once, until one is.
    pub behind: AtomicBool,
    /// What counts as a use of it, for `--idle-exit` (`idle.rs`).
    pub idle: Idle,
    /// Its budget of the process's memory (`ledger::Ledger` on the process's `ledger::Root`): the line its lakes' queries
    /// and caches share, made as its first lake opens (`store::lake_pool`).
    pub line: std::sync::OnceLock<Arc<crate::ledger::Ledger>>,
    /// Its tiering jobs' slots, in MB of the data behind them: a quarter of its memory for queries (`tier::run_job`).
    pub jobs: std::sync::OnceLock<tokio::sync::Semaphore>,
    /// When its background work may run, while its foreground runs (`pace::Pacer`: R1).
    pub pacer: crate::pace::Pacer,
    /// A short id of its own, random, made with it: what tells its files in its process's space from another node's
    /// here, which would name them alike (a shuffle's folders: `spill::dir`).
    pub id: String,
    /// Its claims' lock files (`Claims`), which its lifecycle may hold too (a restart says in them that it is coming back).
    pub claims: Arc<Claims>,
    /// Its doors take tokens (`auth::Auth::on`): then nothing it serves is open, attached lakes included (`users::across`).
    pub tokens: std::sync::atomic::AtomicBool,
    /// Has it begun to serve (`node::serve`): then its lakes' catalog upkeep starts (`kv::slate`), and a statement that needs a
    /// port to listen on is offered (`statements`).
    pub serving: tokio::sync::watch::Sender<bool>,
    /// When its start began: what `PONDRA_TRACE_START`'s times count from (`trace`).
    began: crate::clock::Instant,
    /// What it started, which its stop ends (`spawns::Tasks`): every task says whose work it is.
    #[cfg(feature = "lake")]
    pub tasks: crate::spawns::Tasks,
    /// How it reaches lakes on other servers, as the statements that named them said (`reaches::Reaches`): each store it
    /// opens reads its own (`store::open_store`). It starts with what its starter handed it (`PONDRA_REACH`).
    pub reaches: crate::reaches::Reaches,
}

impl NodeState {
    /// A node's state, before its doors open: not draining, nothing in flight, on its process's machine, with its process's
    /// settings as they are now.
    pub fn new(life: Life) -> Arc<NodeState> { NodeState::starting(life, crate::settings::Values::now()) }

    /// A node's state with the settings it starts with (`node::Options::settings`).
    pub fn starting(life: Life, settings: crate::settings::Values) -> Arc<NodeState> { NodeState::make(life, crate::machine::installed(), settings) }

    /// A node's state on a machine of its own (the sim's member: one with little memory, say).
    pub fn on(life: Life, machine: crate::machine::Mach) -> Arc<NodeState> { NodeState::make(life, machine, crate::settings::Values::now()) }

    /// A node's state whose claims its lifecycle holds too (`node::Native`: a restart says in them that it is coming back), with
    /// what its host gave it (`Given`).
    pub fn claiming(life: Life, settings: crate::settings::Values, claims: Arc<Claims>, given: &Given) -> Arc<NodeState> { NodeState::made(life, crate::machine::installed(), settings, claims, given) }

    fn make(life: Life, machine: crate::machine::Mach, settings: crate::settings::Values) -> Arc<NodeState> { NodeState::made(life, machine, settings, Default::default(), &Given::default()) }

    fn made(life: Life, machine: crate::machine::Mach, settings: crate::settings::Values, claims: Arc<Claims>, given: &Given) -> Arc<NodeState> {
        let reaches = crate::reaches::Reaches::inherited(settings.get(crate::reaches::REACH_VAR));
        Arc::new(NodeState { reaches, #[cfg(feature = "lake")] tasks: crate::spawns::Tasks::new(life.clone()).kept_on_one_runtime(given.one_runtime), life, machine, #[cfg(feature = "lake")] net: crate::net::installed(), #[cfg(feature = "lake")] calls: Default::default(), #[cfg(feature = "lake")] dial: given.dial.clone().unwrap_or_else(crate::calls::native), stops: given.stops.clone(), one_runtime: given.one_runtime, clock_off_ms: given.clock_off_ms, release: given.release.clone().unwrap_or_else(|| BUILD.into()), pieces_in_store: given.pieces_in_store, shuffles_stepped: given.shuffles_stepped || crate::env::is_set("PONDRA_DEBUG_STEPPED"), reported: given.reported.clone(), clocks: Default::default(), tiers: Default::default(), #[cfg(feature = "lake")] scratch: crate::scratch::installed(), settings, metrics: Default::default(), move_failed: Default::default(), drain: Drain::default(), behind: Default::default(), idle: Idle::default(), line: Default::default(), jobs: Default::default(), pacer: Default::default(), id: uuid::Uuid::new_v4().as_simple().to_string()[..8].to_string(), claims, tokens: Default::default(), serving: tokio::sync::watch::Sender::new(false), began: crate::clock::Instant::now() })
    }

    /// The state of a lake a test opens, with no node around it (`lifecycle::Unhosted`).
    pub fn unhosted() -> Arc<NodeState> { NodeState::new(crate::lifecycle::unhosted()) }

    /// A cold start's step and its time since this node's start began, with `PONDRA_TRACE_START` (`tools/cold_trace.sh`,
    /// C5). The catalog's open times its own steps (`store::trace_since`).
    pub fn trace(&self, what: &str) {
        if self.settings.is_set("PONDRA_TRACE_START") {
            eprintln!("start: {what} {:.2} s", self.began.elapsed().as_secs_f64());
        }
    }

    /// When this node's start began, in microseconds on the wall clock: when its counters began counting (an OpenTelemetry
    /// push's start time, `telemetry`).
    pub fn began_wall_us(&self) -> u64 {
        crate::clock::wall_us().saturating_sub(self.began.elapsed().as_micros() as u64)
    }
}

/// How a node calls its lake's other nodes (`dial::http`): the key they call each other with when no admin token is set
/// (`users::node_key`, known once its lake is open: `calls::set_node_key`), and the client made with its token (`token`),
/// made again when the token or the certificate shown changes (`dial::held`).
#[cfg(feature = "lake")]
#[derive(Default)]
pub struct Calls {
    pub(crate) key: std::sync::RwLock<Option<String>>,
    pub(crate) follows: std::sync::RwLock<Option<(String, u64)>>, // the leader this node follows, and its term (`calls::follow`)
    pub(crate) over: tokio::sync::watch::Sender<bool>, // that leader is gone (`calls::over`)
    #[cfg(feature = "doors")]
    pub client: Mutex<Option<(Option<String>, u64, reqwest::Client)>>,
}

/// This process's own token for calls between nodes: `PONDRA_TOKEN` (a `pondra sql` writer's), else `PONDRA_ADMIN_TOKEN` (a
/// node's), else `PONDRA_NODE_KEY`. (A variable set empty is no token, as `env::get` takes it: compose passes an unset one on
/// empty, and "Bearer " sent in place of the nodes' key left a follower unable to reach its leader)
#[cfg(feature = "lake")]
pub fn process_token() -> Option<String> {
    crate::env::get("PONDRA_TOKEN").or_else(|| crate::env::get("PONDRA_ADMIN_TOKEN")).or_else(|| crate::env::get("PONDRA_NODE_KEY"))
}

#[cfg(feature = "lake")]
impl NodeState {
    /// The token this node calls its lake's other nodes with: this process's own (`process_token`), else its lake's key for
    /// its nodes, once known.
    pub fn token(&self) -> Option<String> { process_token().or_else(|| self.calls.key.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()) }
}

/// The HTTP door's state, in order: not opened, serving, closing (its streams end and its answers go out), closed.
#[derive(Clone, Copy, Default, PartialEq, PartialOrd, Debug)]
pub enum Door {
    #[default]
    Unopened,
    Open,
    Closing,
    Closed,
}

/// A node's drain (`drain.rs`): whether it began, the requests in flight that came before it and the spread parts it runs
/// (`part`), the HTTP door's state, when the drain began (its `PONDRA_DRAIN_SECS` are counted from it), and whether a second
/// signal came.
pub struct Drain {
    draining: AtomicBool,
    // (each request holds its own node's count: one that outlives its node's stop counts down that node's)
    in_flight: Arc<AtomicUsize>,
    pub door: tokio::sync::watch::Sender<Door>,
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the doors' drain and idle exit read it: a page has neither)
    pub started: Mutex<Option<tokio::time::Instant>>,
    // (whether the HTTP door took a connection: only then may a client still be reading an answer's last bytes)
    pub took: AtomicBool,
    pub hurried: AtomicBool,
    // (the doors besides HTTP's that close with it, Flight's, counted while each serves)
    pub others: Arc<AtomicUsize>,
    // (set by `drain::drain` before anything else: a restart waiting to follow a new leader doesn't run the binary again)
    stopping: AtomicBool,
    // (set by `cluster::Cluster::before_following`: this node waits to restart to follow a newer term)
    following: AtomicBool,
    // (the spread parts this node runs for a query, held while each runs: `part`)
    parts: Idle,
}

impl Default for Drain {
    fn default() -> Drain {
        Drain { draining: AtomicBool::new(false), in_flight: Default::default(), door: tokio::sync::watch::channel(Door::Unopened).0, started: Mutex::new(None), took: AtomicBool::new(false), hurried: AtomicBool::new(false), others: Default::default(), stopping: AtomicBool::new(false), following: AtomicBool::new(false), parts: Idle::default() }
    }
}

impl Drain {
    /// Is this node stopping?
    pub fn draining(&self) -> bool { self.draining.load(SeqCst) }

    /// The drain begins (`drain::drain`): no request counted from here on.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))]
    pub fn begin(&self) { self.draining.store(true, SeqCst) }

    /// The requests in flight now that came before the drain.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))]
    pub fn in_flight(&self) -> usize { self.in_flight.load(SeqCst) }

    /// The spread parts running now that were counted (`part`).
    pub fn parts(&self) -> usize { self.parts.using() }

    /// A spread part's mark, held while its work runs or its answer streams (`peers.rs`): counted if it comes before the drain,
    /// or while this node waits to follow a newer leader (`following`), but not once a stop began. So a follow waits for the
    /// parts that come meanwhile (`settle`), and a stop or a rejoin doesn't.
    pub fn part(&self) -> Option<Use> {
        // (begun, then the flags read, as `busy` does: a part that comes before the drain is counted, one that comes after isn't)
        let used = self.parts.begin();
        if self.draining() && !(self.following() && !self.stopping()) {
            return None;
        }
        Some(used)
    }

    /// Held by a request's work while it runs (`panics::door`): counted if it came before the drain.
    pub fn busy(&self) -> Busy {
        // (counted, then the flag read: with `drain` storing the flag, then reading the count, one of
        // them sees the other, so no request that came before the drain goes uncounted)
        self.in_flight.fetch_add(1, SeqCst);
        if self.draining() {
            self.in_flight.fetch_sub(1, SeqCst);
            return Busy(None);
        }
        Busy(Some(self.in_flight.clone()))
    }

    /// The request's count, held again by the body of an answer sent in pieces, which goes on after its response: counted
    /// whatever the drain says, so it is taken only while the request's own `Busy` (`panics::door`) is held.
    pub fn carried(&self) -> Busy {
        self.in_flight.fetch_add(1, SeqCst);
        Busy(Some(self.in_flight.clone()))
    }

    /// Waits until no more than `own` requests are in flight and no spread part runs (`part`), or `bound` has passed, and gives
    /// how many others are left. With `quiet` non-zero, the wait also needs the last part to have begun or ended `quiet` ago
    /// (a part's next step may be on its way). Once a second has passed with some still running, `waiting` is told how many,
    /// once. One wait, for a restart and a stop alike (`drain::rejoin`, `drain::drain`, `cluster::Cluster::before_following`).
    pub async fn settle(&self, own: usize, bound: std::time::Duration, quiet: std::time::Duration, waiting: impl Fn(usize)) -> usize {
        self.settle_with(own, bound, quiet, || 0, waiting).await
    }

    /// `settle`, also waiting while `also` gives more than 0: what else the stop waits for besides the requests in flight
    /// (the transactions at work, `txn::finishing`: `drain::drain`).
    pub async fn settle_with(&self, own: usize, bound: std::time::Duration, quiet: std::time::Duration, also: impl Fn() -> usize, waiting: impl Fn(usize)) -> usize {
        let start = crate::clock::Instant::now();
        let mut said = false;
        loop {
            // (`also` is read first: a statement taken from a transaction holds a `carried` count before its COMMIT takes the
            // transaction out of the book, so it shows in one of the two reads)
            let also = also();
            let left = self.in_flight().saturating_sub(own) + self.parts() + also;
            let last = self.parts.last();
            let quiet_now = quiet.is_zero() || last == 0 || self.parts.now().saturating_sub(last) >= quiet.as_millis() as u64;
            if (left == 0 && quiet_now) || start.elapsed() >= bound {
                return left;
            }
            if !said && left > 0 && start.elapsed() >= std::time::Duration::from_secs(1) {
                said = true;
                waiting(left);
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Is the stop's wait still on: `most` (`PONDRA_DRAIN_SECS`) not passed since the drain began, and no second signal? Past
    /// it, no statement of a transaction is taken any more (`pg.rs`'s `stopping`): the row locks are let go and the leader
    /// checkpoints and gives up its term. Before the wait starts (the grace), on.
    pub fn waits(&self, most: std::time::Duration) -> bool {
        let started = *self.started.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        !self.hurried.load(SeqCst) && started.map_or(true, |start| start.elapsed() < most)
    }

    /// The drain of a stop began (`drain::drain`, before anything else). A restart waiting to follow a new leader
    /// (`cluster::Cluster::before_following`) then doesn't run the binary again under the stop. (`draining` can't tell:
    /// that restart begins the drain too.)
    pub fn stop_begins(&self) { self.stopping.store(true, SeqCst) }

    /// Has a stop begun (`stop_begins`)?
    pub fn stopping(&self) -> bool { self.stopping.load(SeqCst) }

    /// This node waits to restart to follow a newer term led elsewhere (`cluster::Cluster::before_following`): its job runner
    /// starts no new turn (`jobs::start`).
    pub fn follows(&self) { self.following.store(true, SeqCst) }

    /// Does this node wait to restart to follow another leader (`follows`)?
    pub fn following(&self) -> bool { self.following.load(SeqCst) }

    /// A second signal while draining: a node stopping now doesn't wait for its door (`drain::close_door`).
    pub fn hurry(&self) { self.hurried.store(true, SeqCst) }

    /// The HTTP door is serving (its task, when it starts): `close_door` waits for it to close.
    pub fn door_open(&self) { self.door.send_replace(Door::Open); }

    /// The HTTP door took a connection (`tls::Doors`): its close waits the 250 ms that let an answer's last bytes out.
    pub fn took(&self) { self.took.store(true, SeqCst) }

    /// The HTTP door's serve has ended (its task, when it ends).
    pub fn door_closed(&self) { self.door.send_replace(Door::Closed); }

    /// Held by a door besides HTTP's while it serves (Flight's): `close_door` waits for it to be dropped, as it waits for
    /// the HTTP door to close. The door closes gracefully on `closing`, and its serve returns once its connections have
    /// closed: an answer whose last messages a slow client hasn't read yet is still in its connection when the answer's
    /// own `Busy` is dropped.
    pub fn serving(&self) -> Serving {
        self.others.fetch_add(1, SeqCst);
        Serving(self.others.clone())
    }

    /// Resolves once this node's door starts closing.
    pub fn closing(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut door = self.door.subscribe();
        async move { drop(door.wait_for(|d| *d >= Door::Closing).await) } // (its guard isn't Send: dropped here)
    }

    /// The stream, ended once the door starts closing. A stream that never ends by itself (a commit feed, a watch, a live
    /// query's lines) would hold a graceful close for its whole bound; its client reconnects, as it does when a node goes.
    pub fn endless<S: Stream + Send + 'static>(&self, s: S) -> impl Stream<Item = S::Item> + Send { s.take_until(self.closing()) }
}

/// A request's place in its node's count of requests in flight (`Drain::busy`): None for one that came once the drain
/// began, which a door then doesn't take (Kafka's: `kafka::conn`).
pub struct Busy(Option<Arc<AtomicUsize>>);

impl Busy {
    /// Whether it is counted.
    pub fn counted(&self) -> bool { self.0.is_some() }
}

impl Drop for Busy {
    fn drop(&mut self) {
        if let Some(count) = &self.0 {
            count.fetch_sub(1, SeqCst);
        }
    }
}

/// A door besides HTTP's serving (`Drain::serving`).
pub struct Serving(Arc<AtomicUsize>);

impl Drop for Serving {
    fn drop(&mut self) { self.0.fetch_sub(1, SeqCst); }
}

/// Requests a draining node still takes: the cluster's own (a leader's followers, a query's other
/// nodes) and the health checks.
pub fn still_taken(path: &str) -> bool { path.starts_with("/cluster/") || matches!(path, "/healthz" | "/ready" | "/stats" | "/metrics") }

/// What counts as a use of a node, for `--idle-exit` (`idle.rs` says what does): the uses open now, and when the last
/// one began or ended.
pub struct Idle {
    // (each use holds its own node's count, as `Busy` does)
    uses: Arc<Uses>,
    /// Whether the wait for scheduled tasks was said (once a node).
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the doors' drain and idle exit read it: a page has neither)
    pub said: AtomicBool,
}

/// The uses open now, and when the last one began or ended: milliseconds since `born`, counted from 1 (0: none yet).
struct Uses {
    open: AtomicUsize,
    last: AtomicU64,
    born: crate::clock::Instant,
}

impl Uses {
    fn now(&self) -> u64 { self.born.elapsed().as_millis() as u64 + 1 }
}

impl Default for Idle {
    fn default() -> Idle {
        Idle { uses: Arc::new(Uses { open: AtomicUsize::new(0), last: AtomicU64::new(0), born: crate::clock::Instant::now() }), said: AtomicBool::new(false) }
    }
}

impl Idle {
    /// A use begins: held while it lasts.
    pub fn begin(&self) -> Use {
        self.uses.open.fetch_add(1, SeqCst);
        self.uses.last.store(self.uses.now(), SeqCst);
        Use(self.uses.clone())
    }

    /// The uses open now.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))]
    pub fn using(&self) -> usize { self.uses.open.load(SeqCst) }

    /// Milliseconds since the node's state was made, counted from 1: what [`Idle::last`] counts in.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))]
    pub fn now(&self) -> u64 { self.uses.now() }

    /// When the last use began or ended ([`Idle::now`]'s count); 0 until the first.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))]
    pub fn last(&self) -> u64 { self.uses.last.load(SeqCst) }
}

/// The lock files of the terms a node claimed (`terms::claim`), or took back after a restart (`cluster::relock`): each locked
/// until the term is let go (`terms::release`), the node stops (`clear`), the term is handed to another node of this process
/// (`hand`), or the process ends, however it ends: the OS lets go at whichever comes first. Keyed by term number. (A node
/// holds one claim per term number: one lake at a time.)
#[derive(Default)]
pub struct Claims(pub Mutex<std::collections::BTreeMap<u64, (std::path::PathBuf, std::fs::File)>>);

impl Claims {
    /// Let go of every claim's lock (the node stops). The files stay, for the next claimer to see it ended.
    pub fn clear(&self) { self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear() }

    /// Moves term `n`'s claim into `to`, the same open file, so its flock is never let go: dropping the `File` would let the
    /// lock go, and another process could then read term `n` as gone (`terms::gone_here`). Returns whether `n` was held.
    pub fn hand(&self, n: u64, to: &Claims) -> bool {
        // The entry leaves this map in its own statement, so the guard is gone before `to` is locked: two claims handing
        // to each other would otherwise hold both locks at once.
        let held = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&n);
        let Some(entry) = held else { return false };
        to.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(n, entry);
        true
    }
}

/// Held while a use lasts (`Idle::begin`).
pub struct Use(Arc<Uses>);

impl Drop for Use {
    fn drop(&mut self) {
        self.0.last.store(self.0.now(), SeqCst);
        self.0.open.fetch_sub(1, SeqCst);
    }
}

/// A body that keeps its request a use until it has been sent, or dropped (a live query's lines, a Flight stream).
#[cfg(feature = "doors")]
pub fn kept<B: axum::body::HttpBody>(body: B, used: Use) -> impl axum::body::HttpBody<Data = B::Data, Error = B::Error> {
    http_body_util::BodyExt::map_frame(body, move |frame| {
        let _ = &used;
        frame
    })
}

/// The requests that aren't a use: the ones a cluster sends all the time (a follower's beat, its feed of the
/// leader's commits, which a joined page's follow of it is, though: `peers::feed`) and the health checks, which never
/// stop while a node runs.
pub fn background(path: &str) -> bool { matches!(path, "/cluster/beat" | "/cluster/log" | "/healthz" | "/ready" | "/stats" | "/metrics") }

#[cfg(test)]
mod tests {
    use super::*;

    /// One bucket name on two endpoints (a MinIO server and AWS) keeps two readings, and a folder or `file://` lake keys to the
    /// environment's endpoint, with no endpoint named.
    #[test]
    fn clock_keys_by_endpoint() {
        let at = |e: &str| std::collections::BTreeMap::from([("endpoint".to_string(), e.to_string())]);
        let (minio, aws) = (at("http://minio.internal:9000"), at("https://s3.amazonaws.com"));
        assert_ne!(clock_key_of("s3://lake", Some(&minio)), clock_key_of("s3://lake", Some(&aws)), "two endpoints, two readings");
        assert_eq!(clock_key_of("s3://lake/prefix", Some(&minio)), "s3://lake@http://minio.internal:9000");
        assert_eq!(clock_key_of("s3://lake", None), "s3://lake@", "no reach: the environment's endpoint");
        assert_eq!(clock_key_of("file:///srv/lake", None), "@");
        assert_eq!(clock_key_of("/srv/lake", None), "@");
    }

    /// Two nodes in one process drain apart (step 2's gate): one's drain refuses its own new requests and waits for its
    /// own in flight, and the other's go on as before.
    #[test]
    fn two_nodes_drain_apart() {
        let (a, b) = (NodeState::unhosted(), NodeState::unhosted());
        let (held, other) = (a.drain.busy(), b.drain.busy());
        a.drain.begin();
        assert!(a.drain.draining() && !b.drain.draining());
        assert!(!a.drain.busy().counted(), "a new request of the draining node is refused");
        assert!(b.drain.busy().counted(), "the other node takes its new requests");
        assert_eq!((a.drain.in_flight(), b.drain.in_flight()), (1, 1), "each counts its own");
        drop(held);
        assert_eq!(a.drain.in_flight(), 0);
        drop(other);
        let used = a.idle.begin();
        assert_eq!((a.idle.using(), b.idle.using()), (1, 0));
        drop(used);
        assert!(a.idle.last() > 0 && b.idle.last() == 0);
    }

    /// A spread part counts while this node follows a newer leader, and one that came before a drain, but not one that comes
    /// during a stop or after a plain drain. `settle` with a quiet time waits for the part to end and the quiet time after it.
    #[tokio::test(start_paused = true)]
    async fn a_part_counts_while_following_but_not_while_stopping() {
        let node = NodeState::unhosted();
        let d = &node.drain;
        d.follows();
        d.begin();
        let held = d.part();
        assert!(held.is_some() && d.parts() == 1, "a part that comes while following counts");
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            drop(held);
        });
        let said = std::sync::Mutex::new(vec![]);
        let t = tokio::time::Instant::now();
        assert_eq!(d.settle(0, std::time::Duration::from_secs(10), std::time::Duration::from_secs(1), |n| said.lock().unwrap().push(n)).await, 0);
        assert!(t.elapsed() >= std::time::Duration::from_secs(4) && t.elapsed() < std::time::Duration::from_millis(4100), "the part ended at 3 s, a second quiet: {:?}", t.elapsed());
        assert_eq!(*said.lock().unwrap(), vec![1], "told once, while the part ran");
        d.stop_begins();
        d.begin();
        assert!(d.part().is_none() && d.parts() == 0, "a part during a stop doesn't count");
        let plain = NodeState::unhosted();
        let before = plain.drain.part();
        plain.drain.begin();
        assert_eq!(plain.drain.parts(), 1, "a part that came before a drain counts");
        assert!(plain.drain.part().is_none(), "a part after a plain drain doesn't");
        drop(before);
    }

    /// A held term's lock moves to the other node's claims and stays held: another open of the file still finds it locked,
    /// and the first claims no longer has it.
    #[test]
    fn hand_keeps_the_lock() {
        let p = std::env::temp_dir().join(format!("pondra-hand-{}.lock", std::process::id()));
        let file = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&p).unwrap();
        file.try_lock().unwrap();
        let (from, to) = (Claims::default(), Claims::default());
        from.0.lock().unwrap().insert(7, (p.clone(), file));
        assert!(from.hand(7, &to), "term 7 was held");
        let other = std::fs::OpenOptions::new().read(true).write(true).open(&p).unwrap();
        assert!(matches!(other.try_lock(), Err(std::fs::TryLockError::WouldBlock)), "the lock is still held");
        assert!(!from.0.lock().unwrap().contains_key(&7), "the first claims let it go");
        assert!(to.0.lock().unwrap().contains_key(&7), "the second claims holds it");
        assert!(!from.hand(7, &to), "nothing left to hand");
        drop(to);
        std::fs::remove_file(&p).unwrap();
    }
}
