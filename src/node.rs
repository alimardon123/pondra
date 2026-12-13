//! A node: one lake served, from its start to its stop (ADR-061). The program (`cli.rs`) starts one
//! with its signals and standard input around it; a library will start and stop one in its own process.
//! A guest (`Options::guest`) is a node a program starts for its own statements: it answers them and ends.
//!
//! This file is the lake half: what a node is made of that a page has too (`stop`), the host it runs under (`Host`: the
//! supervisor's events and the lake's moves, `hosted`), and what a node does when it must stop or start again (`Native`, the
//! `Lifecycle` every lake it opens is handed), the program's own path (`exe`) and the lead of a lake nobody leads
//! (`lead_once`).
//! The doors half is `node/run.rs`.
use crate::{app, backup, branch, ddl, ext, format, learned, log, python, replica, runs, spmd, store, terms, users};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, atomic::{AtomicBool, Ordering::SeqCst}};
use std::time::Duration;
use tokio::sync::mpsc;
use crate::members::Members;

#[cfg(feature = "doors")] mod run;
#[cfg(feature = "doors")] pub(crate) mod kept;
#[cfg(feature = "doors")] pub use run::{Node, Options};
#[cfg(feature = "doors")] pub use kept::State;
#[cfg(feature = "doors")] pub(crate) use run::{request, Held};

pub use crate::lifecycle::{Guest, Restarting};

/// What a member's start takes besides its lake: `pondra serve`'s flags for the lake (the node's `Options` holds one),
/// a library's, a guest's.
#[derive(Clone)]
pub struct Start {
    pub(crate) reader: bool,
    pub(crate) flush_ms: u64,
    pub(crate) tier_secs: f64,
    pub(crate) task_ms: u64,
    pub(crate) retain_secs: u64,
    pub(crate) backlog: u64,
    pub(crate) python: Option<String>,
    pub(crate) auth: std::sync::Arc<crate::auth::Auth>,
}

impl Default for Start {
    /// `pondra serve`'s defaults: its flags read them (`cli.rs`).
    fn default() -> Start {
        Start { reader: false, flush_ms: 0, tier_secs: 10.0, task_ms: 1000, retain_secs: 60, backlog: 10_000_000, python: None, auth: Arc::new(crate::auth::Auth::new(None, None, None)) }
    }
}

/// The node stops, for good, with this reason, when its own work can't go on (a vital loop's panic, the catalog's
/// compactor, a lake a newer Pondra wrote). Where a host supervises the node, it is told (`Event::Failed`) and this
/// returns: it stops the node as it stops it on a close, so a leader makes what it committed durable, checkpoints its
/// catalog and gives up its term, and the next node leads at once (invariant 210). A library's host then stays; `pondra
/// serve` then ends with status 1 (`cli.rs`). A node with no host in a library's process (a command's own) only says
/// why: the process is the host program's. Elsewhere (a guest, a command of the command line's) the process ends here
/// with status 1, as a supervisor expects of a stop and with no core: what it made goes first (an exit runs no destructor).
fn stop(why: String, host: Option<&Host>) {
    // (to the process's stderr itself, not `eprintln!`: a test binary keeps the macro's lines for the test that printed
    // them, and an exit below drops them unsaid. CI's unit tests then ended with status 1 and no reason, 12-07)
    let _ = std::io::Write::write_all(&mut std::io::stderr(), format!("stopping: {why}\n").as_bytes());
    match host {
        Some(h) if !h.events.is_closed() => drop(h.events.send(Event::Failed(why))),
        _ if hosted() => {}
        _ => {
            crate::memory::leave();
            std::process::exit(1)
        }
    }
}

/// A node's host: what it is told when the node's own work fails or must start again (`Event`), and where the node's
/// lake moves go (`memory::set_location`). A library's supervisor and `pondra serve` each make one (`Host::new`) and give
/// it to every node they start (`Options::host`): it outlives each node, as the host does. A node with none (a guest, a
/// command's own, a test's) stops its process on a failure, and can't move its lake. A folder of lakes' server keeps
/// each of its databases' nodes in its own process (`Host::beside`).
#[derive(Clone)]
pub struct Host {
    events: mpsc::UnboundedSender<Event>,
    moves: mpsc::UnboundedSender<crate::lifecycle::Move>,
    /// Does the host keep the node in its process beside others, and reach it there (each database of `pondra serve
    /// <folder>`, `dbserver.rs`)? Then the node binds no port of its own (`Options::database`), a restart is in place, as a
    /// library's is, and the process isn't the node's: the host and its other nodes go on.
    beside: bool,
}

#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (a library's and `pondra serve`'s, the doors half's)
/// The host's ends of what its nodes tell it: their failures, restarts and the close (`events`), and their lakes'
/// moves (`moves`). A dropped end tells each node that its host is gone: it stops its process, and can't move.
pub struct Told {
    pub(crate) events: mpsc::UnboundedReceiver<Event>,
    pub(crate) moves: mpsc::UnboundedReceiver<crate::lifecycle::Move>,
}

impl Host {
    /// A host, and its ends of what the nodes it starts tell it.
    pub fn new() -> (Host, Told) {
        let (events, events_rx) = mpsc::unbounded_channel();
        let (moves, moves_rx) = mpsc::unbounded_channel();
        (Host { events, moves, beside: false }, Told { events: events_rx, moves: moves_rx })
    }

    /// A host that keeps its node in its process beside others (`beside`), and its end of what the node tells it. Its
    /// node's lake can't move: a database is its folder's (its end of the moves is let go of at once).
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (a lakes server's: the doors half's)
    pub(crate) fn beside() -> (Host, Told) {
        let (events, events_rx) = mpsc::unbounded_channel();
        let (moves, _) = mpsc::unbounded_channel();
        let (_, moves_rx) = mpsc::unbounded_channel();
        (Host { events, moves, beside: true }, Told { events: events_rx, moves: moves_rx })
    }

    /// Does it keep its node in its process beside others (`Host::beside`)?
    pub(crate) fn keeps_beside(&self) -> bool { self.beside }

    /// Tells the host `e` (a library's close, which is the host's own).
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the library's close sends it)
    pub(crate) fn tell(&self, e: Event) { let _ = self.events.send(e); }

    /// Can a lake move: is the host still there to stop the node and start it on the target?
    fn movable(&self) -> bool { !self.moves.is_closed() }
}

/// Is this process a library's (`library::Opened::open`), not the program's?
pub fn hosted() -> bool { crate::machine::hosted() }

/// What a node's host is told: a restart or a failure from the node's own work, or the close of the node
/// (a library's `Opened`).
#[cfg_attr(not(feature = "doors"), allow(dead_code))] // (the library's supervisor is the doors half's)
pub(crate) enum Event {
    /// Halt the node and start it again (`Lifecycle::restart`).
    Restart(String),
    /// Stop the node and say why until it is opened again.
    Failed(String),
    /// `Opened::close`.
    Close,
}

/// The lifecycle of a node in this process (`lifecycle::Lifecycle`): the program's, a library's (`hosted`) or a page's.
/// A guest's (`Options::guest`) ends with its statement. Every lake the node opens, and its member, is handed it.
pub struct Native {
    guest: bool,
    settings: crate::settings::Values, // (the node's, which the processes it starts are handed: `lead_elsewhere`)
    host: Option<Host>, // (who is told of its failures and restarts, and takes its lake's moves: `Options::host`)
    claims: Arc<crate::node_state::Claims>, // (the node's: its restart says in them that it is coming back, `restart_with`)
    node: std::sync::OnceLock<std::sync::Weak<crate::node_state::NodeState>>, // (the node it is the lifecycle of: its restart lets its requests answer first)
}

/// A node's state as the code below the hosts sees it, with this host's lifecycle: a guest's when `guest`.
/// It has no host: a failure ends the process (in a library's, it is only said), and its lake can't move.
pub fn native(guest: bool) -> Arc<crate::node_state::NodeState> { native_with(guest, crate::settings::Values::now(), None, &Default::default()) }

/// `native`, the node starting with `settings` (`Options::settings`) under `host` (`Options::host`).
pub(crate) fn native_with(guest: bool, settings: crate::settings::Values, host: Option<Host>, given: &crate::node_state::Given) -> Arc<crate::node_state::NodeState> {
    let claims = Arc::<crate::node_state::Claims>::default();
    let native = Arc::new(Native { guest, settings: settings.clone(), host, claims: claims.clone(), node: Default::default() });
    let node = crate::node_state::NodeState::claiming(native.clone(), settings, claims, given);
    let _ = native.node.set(Arc::downgrade(&node));
    node
}

impl crate::lifecycle::Lifecycle for Native {
    fn stop(&self, why: String) { stop(why, self.host.as_ref()) }
    fn restart(&self, why: &str, carried: &[(&str, String)]) -> ! {
        let node = self.node.get().and_then(std::sync::Weak::upgrade);
        restart_with(self.guest, &self.claims, why, carried, self.host.as_ref(), node.as_deref())
    }
    /// (a library's host and a `pondra sql` guest's shell show only trouble, so there it is not said)
    fn say(&self, line: &str) {
        if !hosted() && !self.guest {
            eprintln!("{line}");
        }
    }
    fn one_off(&self) -> bool { self.guest }
    fn owns_process(&self) -> bool { !hosted() && !self.host.as_ref().is_some_and(Host::keeps_beside) }
    fn program(&self) -> anyhow::Result<PathBuf> { exe() }
    fn lead_elsewhere<'a>(&'a self, dir: &'a str, reaches: &'a crate::reaches::Reaches) -> futures::future::BoxFuture<'a, anyhow::Result<()>> { Box::pin(lead_once(dir, &self.settings, reaches)) }
    fn movable(&self) -> bool { self.host.as_ref().is_some_and(Host::movable) }
    fn move_lake(&self, m: crate::lifecycle::Move) -> anyhow::Result<()> {
        let sent = self.host.as_ref().is_some_and(|h| h.moves.send(m).is_ok());
        anyhow::ensure!(sent, crate::lifecycle::NO_MOVE);
        Ok(())
    }
}

/// A page's lifecycle (redesign §8): what ends is the page's member, never its worker. A stop ends the member, which
/// answers every request with why from then on (`Paged::stopped`, 57P01), until the page closes and the module's page is
/// claimed again. A restart is a stop said as one (57P03), and then the task that asked unwinds with [`Restarting`]. A page
/// can't unwind (the page's std is built to abort), so there the module traps, and the program that runs the page opens
/// it again: a kept page's tables are in its folder, and an in-memory page's are gone.
pub struct PageLife {
    stopped: Mutex<Option<(&'static str, String)>>, // (the SQLSTATE and the words every request answers once the member ended)
    say: Option<fn(&str)>,
}

impl PageLife {
    /// A page's lifecycle, saying its lines with `say` (`page::Options::say`), or nowhere.
    pub fn new(say: Option<fn(&str)>) -> Arc<PageLife> { Arc::new(PageLife { stopped: Mutex::new(None), say }) }

    /// The SQLSTATE and the words of how the member ended (`stop`, `restart`), or None while it lives.
    pub fn stopped(&self) -> Option<(&'static str, String)> { self.stopped.lock().unwrap_or_else(PoisonError::into_inner).clone() }

    fn end(&self, code: &'static str, words: String) {
        if let Some(say) = self.say {
            say(&words)
        }
        self.stopped.lock().unwrap_or_else(PoisonError::into_inner).get_or_insert((code, words)); // (the first end is the one said)
    }
}

impl crate::lifecycle::Lifecycle for PageLife {
    fn stop(&self, why: String) { self.end("57P01", format!("this page's lake stopped ({why}): close the page and open it again")) }
    fn restart(&self, why: &str, _: &[(&str, String)]) -> ! {
        self.end("57P03", Restarting(why.to_string()).to_string());
        std::panic::resume_unwind(Box::new(Restarting(why.to_string())))
    }
    fn say(&self, line: &str) {
        if let Some(say) = self.say {
            say(line)
        }
    }
    fn one_off(&self) -> bool { false }
    fn owns_process(&self) -> bool { true } // (the page's worker is its own: no host shares it)
    fn program(&self) -> anyhow::Result<PathBuf> { anyhow::bail!("a page has no pondra program to start") }
    fn lead_elsewhere<'a>(&'a self, dir: &'a str, _: &'a crate::reaches::Reaches) -> futures::future::BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move { anyhow::bail!("a page leads its own lake only, not {dir}") })
    }
}

/// The node starts again to rejoin its cluster (`Lifecycle::restart`), with settings of the command line's own for the
/// next run (`pondra sql`'s job and its tries: `env.rs`), on top of what this process was given. A guest sent back five times gives up: its statement
/// fails, saying why. In a library the node is halted and started again in place: the supervisor is told, and the
/// task that asked unwinds, past the panic hook (a host's error reporting sees no panic for a takeover); the supervisor
/// lets the node's requests answer before it halts it (`drain::rejoin`). In the program `node`'s requests answer first
/// too, then the same binary runs again (`run::exec_again`). A guest's one statement is the one restarting: it waits for
/// nothing. On a page there is no program to run again, so a restart is a stop until the page decides otherwise (L2's
/// answer in the design).
fn restart_with(guest: bool, claims: &crate::node_state::Claims, why: &str, carried: &[(&str, String)], host: Option<&Host>, node: Option<&crate::node_state::NodeState>) -> ! {
    if guest && crate::write::tries() >= 5 {
        let _ = std::io::Write::write_all(&mut std::io::stderr(), format!("gave up after 5 restarts: {why}\n").as_bytes()); // (a guest that is sent back five times is a statement that fails: it says why, past a test's capture as `stop`)
        crate::memory::leave();
        std::process::exit(1);
    }
    eprintln!("restarting to rejoin the cluster: {why}");
    // (a guest's claims don't say it: its lock is let go by the exec, and counts as gone at once, so the next writer
    // doesn't wait on it)
    if !guest {
        coming_back(claims);
    }
    if hosted() || host.is_some_and(Host::keeps_beside) {
        if let Some(h) = host {
            h.tell(Event::Restart(why.to_string())); // (in place: a library's host keeps its process, a lakes server its other databases)
        }
        std::panic::resume_unwind(Box::new(Restarting(why.to_string())))
    }
    #[cfg(feature = "doors")]
    {
        if let Some(node) = node.filter(|_| !guest) {
            let own = crate::panics::own(); // (a request that asked: read in its task, before the wait)
            answered_first(node, own);
            coming_back(claims); // (said again as the process lets go: the wait took some of the while it is believed)
        }
        run::exec_again(guest, carried);
    }
    #[cfg(not(feature = "doors"))]
    {
        let _ = (carried, node); // (a page carries nothing: nothing runs again)
        stop(format!("{why}"), host); // (a page: a restart is a stop, until the page decides otherwise)
        unreachable!("stop ends an unhosted process")
    }
}

/// Our claims' lock files say we're coming back: an exec, a new process on Windows, or a node halted in place lets go of
/// them for a moment, and nobody here may take that for our end within 30 s of this (`terms::gone_here`).
pub(crate) fn coming_back(claims: &crate::node_state::Claims) {
    if let Ok(held) = claims.0.lock() {
        held.values().for_each(|(_, f)| crate::terms::say(f, &format!("restarting {}", crate::log::now_ms())));
    }
}

/// The program's node lets its requests in flight answer before it runs again (`drain::rejoin`). A restart is asked from a
/// task of the node's, which can't await, so the wait holds its thread (`block_in_place`) while the runtime's other threads
/// run the requests. With no runtime of many threads to hand the task's others to, it waits for nothing, as before.
#[cfg(feature = "doors")]
fn answered_first(node: &crate::node_state::NodeState, own: usize) {
    let Ok(rt) = tokio::runtime::Handle::try_current() else { return };
    if rt.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
        return;
    }
    tokio::task::block_in_place(|| rt.block_on(crate::drain::rejoin(node, own)));
}

/// The program a node starts helpers with (`pondra lead`, Python workers looked for beside it): this
/// executable in the program; in a library, the one the packages ship beside it (`PONDRA_LAUNCHER`,
/// which `pondra.open` gives), since the host's executable is Python or Node.
pub fn exe() -> anyhow::Result<PathBuf> {
    if cfg!(target_arch = "wasm32") {
        anyhow::bail!("a page has no pondra program to start"); // (`std::env::current_exe` isn't there)
    }
    match hosted() {
        false => Ok(std::env::current_exe()?),
        true => crate::env::get("PONDRA_LAUNCHER").map(PathBuf::from).ok_or_else(|| {
            anyhow::anyhow!("this needs the pondra program, and the library was opened without it: give PONDRA_LAUNCHER, the path of the pondra binary (pondra.open gives the one its package ships)")
        }),
    }
}

/// Leads the lake at `dir` for a moment, making it if nothing is there yet, and answers its inbox, in a `pondra lead`
/// process of its own (`run::lead_once`). For a lake nobody leads, and for a writer whose leader is gone (`inbox::send`).
/// A node never leads another lake itself: that lake's catalog writer would outlive the moment in the node, and a
/// later leader of it would fence it out.
#[cfg(feature = "doors")]
pub async fn lead_once(dir: &str, values: &crate::settings::Values, reaches: &crate::reaches::Reaches) -> anyhow::Result<()> {
    // (another process would lead a lake of its own memory, gone when it ends)
    anyhow::ensure!(!crate::memory_lake::in_memory(dir), "{dir} is in a process's memory, where a lake is made by opening it (pondra.open(), pondra :memory:) and led by that process alone: attach or make a database in a folder or a bucket");
    run::lead_once(dir, values, reaches).await
}

/// A page starts no process, so it leads no lake but its own.
#[cfg(not(feature = "doors"))]
pub async fn lead_once(_dir: &str, _values: &crate::settings::Values, _reaches: &crate::reaches::Reaches) -> anyhow::Result<()> {
    Err(crate::needs::lacking("leading a lake", crate::needs::Need::Processes))
}

/// The member's App over its opened lake (`Node::start`, and a page's open): its SQL attachments synced, the
/// followers' changes a leader inherits recovered, its sequencer and log started, its first user made. `replica` is
/// what this follower holds for its leader (a node's folder; None elsewhere).
pub async fn start_app(lake: Arc<crate::store::Lake>, members: Arc<dyn crate::members::Members>, replica: Option<Arc<crate::replica::ReplicaLog>>, s: &Start) -> anyhow::Result<crate::app::App> {
    if let Some(key) = s.auth.owner_key() {
        let _ = lake.owner_key.set(key.to_string()); // (whose tasks this process runs with its owner's files: `runs::signed`)
    }
    let lives = !lake.node.life.one_off();
    let leader = members.is_leader();
    let term = members.leader().n;
    let reader = s.reader || members.reader();
    let (addr, dir) = (members.me(), lake.url.as_str()); // (what the first user's message names: this member, and its lake)
    let l = lake.clone();
    ddl::sync(&l, lives).await?;
    lake.node.trace("attachments synced");
    if lives {
        every(&lake.node, Duration::from_secs(1), move || { let l = l.clone(); async move { ddl::sync(&l, true).await } });
        let l = lake.clone();
        lake.node.tasks.spawn_node(crate::spawns::Vital::Own, async move { l.warm().await.map_err(|e| eprintln!("warming the SSD tier: {e:#}")) });
    }
    // Followers keep the leader's changes that aren't in the bucket yet (replicated acks);
    // a new leader first commits what they hold from the previous one.
    lake.node.trace("warming");
    let recovered = match (leader, &replica) {
        (true, Some(own)) => {
            // (the members are asked with the nodes' key: one that just restarted holds an
            // unsigned call until it has caught up, and it catches up from this leader)
            if crate::calls::node_key(&lake.node).is_none() {
                if let Some(k) = users::node_key_made(&lake).await {
                    crate::calls::set_node_key(&lake.node, k);
                }
            }
            Some(replica::recover(&lake, &addr, term, Some(own)).await)
        }
        // (a guest that leads recovers as `write::lead` does: no followers' changes to hold, and no key to ask for)
        (true, None) if !lives => Some(replica::recover(&lake, "", term, None).await),
        _ => None,
    };
    match recovered {
        // (a node outside the members that can't reach them: it let its term go, and they lead; it follows them, and a
        // guest starts over through them, as `write::deliver` does: audit 10-31 L11)
        Some(Err(e)) if e.downcast_ref::<replica::Unreached>().is_some() => {
            eprintln!("{e:#}");
            // (the term's marks end here, before the wait, and its mark goes again after them: a mark through the wait kept
            // the let-go term fresh, so the next claim, this node's again, found the members' leader alive and let go
            // again, forever, whatever was left of the cluster after all its nodes were killed. 12-01, #1069's CI)
            lake.node.tasks.abort_all();
            crate::terms::release(&lake.store, term, &lake.node.claims).await;
            crate::terms::newer_claimed(&lake.store, term).await;
            lake.node.life.restart("not leading past members this node can't reach", &[])
        }
        Some(r) => {
            r?;
        }
        None => {}
    }
    lake.node.trace("followers' changes recovered");
    let lock: Arc<crate::lake_lock::LakeLock> = Default::default(); // (the lake's: everything that rewrites table metadata)
    let pace = (s.tier_secs > 0.0).then(|| log::Pace { rows: s.backlog, lock: lock.clone() }); // rows waiting to be tiered
    if leader && lives {
        lake.cat.keep_records().await?; // (its catalog hooks' records made whole, then kept by every write: a guest's statement reads past them)
        lake.node.trace("the catalog's records kept");
    }
    let seq = if leader { Some(log::Sequencer::start(lake.clone(), pace).await?) } else { None };
    let to = match &seq {
        Some(s) => log::To::Local(s.clone()),
        None => log::To::leader(&lake, members.leader().addr.clone()),
    };
    let _ = lake.to.set(to.clone()); // (a follower's sequences' values: the leader's sequencer)
    let log = (!reader).then(|| Arc::new(log::Log::start(lake.clone(), Duration::from_millis(s.flush_ms), to)));
    lake.node.trace("the sequencer");
    python::init(s.python.clone(), lake.node.life.program().ok()); // (the Python beside the program is one to try: `python::candidates`)
    if s.auth.on() {
        lake.node.tokens.store(true, std::sync::atomic::Ordering::Relaxed); // (this node's doors take tokens: `auth::tokens_on`)
    }
    let app = app::App { lake: lake.clone(), members: members.clone(), log, seq, lock, retain_ms: s.retain_secs * 1000, results: Default::default(), replica: replica.clone(), auth: s.auth.clone(), tables: Default::default(), log_pass: Default::default(), merging: Default::default() };
    if let Some(ledger) = lake.ledger() {
        ledger.charge("answers", Arc::downgrade(&app.results) as std::sync::Weak<dyn crate::ledger::Charged>); // (the remembered answers: `/metrics`' `cache_bytes`)
        // (the lake's state its doors use, made as it starts, so `/metrics` names it before its first use: what lookups
        // keep (the statements worked out as point queries and the log tails' keys), the answers kept for their pages, its
        // functions' answers, the logs and manifests of the Delta and Iceberg tables it reads, and its queries' planning
        // facts; each is charged to the lake's line as it is made, `Lake::state`)
        lake.state::<crate::serve::PointPlans>()?;
        lake.state::<crate::serve::TailKeys>()?;
        lake.state::<crate::pages::Pages>()?;
        lake.state::<crate::pyfn::Answered>()?;
        lake.state::<crate::read_delta::Logs>()?;
        lake.state::<crate::read_iceberg::Manifests>()?;
        lake.state::<crate::query::FactsKept>()?;
    }
    crate::constraints::share_lock(&app.lake, app.lock.clone()); // a checked append of this lake takes this lock (`constraints::leader`); the Log is reachable only through the App
    learned::start(&lake); // (the history this node's planner learns from: nothing is read until a query is planned)
    // (a lake served with tokens is not one a node may make a first user of: an accidental node with none must
    // not write to it, and is refused by `server.rs` instead)
    if leader && app.auth.network() && !app.auth.on() && !users::signed(&app.lake).await {
        // (on the network with no token nobody could sign in: the lake's first user is made before
        // anyone is served, and its token said once. A failure stops the node; a restart tries again.)
        let _guard = app.lock.lock().await;
        match users::first_user(&app.lake).await {
            Ok(Some(token)) => eprintln!(
                "This lake now asks everyone to sign in: it is served on {addr} with no token.\n\
                 Its first user is pondra, a superuser. Its token (shown once, kept only as a hash):\n  {token}\n\
                 The console: http://{addr}/ (Sign in, with the token). Postgres: user pondra, the token as its password.\n\
                 Another token: pondra token --dir {dir}. Or set --admin-token on every node."),
            Ok(None) => {}
            Err(e) => {
                terms::release(&lake.store, term, &lake.node.claims).await; // (another node may lead it: not one with no first user)
                return Err(e.context("a node on the network with no token makes the lake's first user before it serves, and that failed: set --admin-token, or listen on 127.0.0.1"));
            }
        }
    }
    Ok(app)
}

/// The member's own loops over its App, each as a node that lives keeps it (none for a guest): the leader's keys,
/// tasks, tiering, checkpoints and emission, a follower's catalog refresh, streaming tasks, the store's upkeep. Each is
/// the node's own work, and says so where it starts (`own`).
pub fn keep(app: &crate::app::App, s: &Start) {
    let lives = !app.lake.node.life.one_off();
    let leader = app.seq.is_some();
    let reader = s.reader || app.members.reader();
    let lake = app.lake.clone();
    if leader && lives {
        let (l, c, tokens) = (app.lake.clone(), app.members.clone(), app.auth.on()); // (beside serving, not before it: C5)
        app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            // (what failed is said, unless the node's stop closed the catalog under it: a process that opens and closes a
            // lake at once stops this mid-step, and a library prints nothing while all goes well, `inprocess_check.py quiet`)
            let say = |what: String| if !l.cat.closed() { eprintln!("{what}") };
            let made = users::kept(&l).await == "none";
            match users::make_keys(&l).await {
                Err(e) => say(format!("the lake's keys (sessions', the nodes'): {e:#}")), // (sessions' signing key, and the nodes' own: `users.rs`)
                // (into every node's view at once: a node restarted before the next checkpoint
                // couldn't check the nodes' key, and held its new leader's calls 10 s)
                Ok(()) if made => l.cat.checkpoint().await.unwrap_or_else(|e| say(format!("checkpoint: {e:#}"))),
                Ok(()) => {}
            }
            if backup::frozen(&l) {
                return; // (a backup's secrets and keys stay as its runs wrote them: ADR-070)
            }
            if tokens {
                // (once, and for good: a node started by hand without them is then never open: `users::signed`)
                if let Err(e) = users::mark_signed(&l).await {
                    say(format!("the lake's tokens aren't remembered: {e:#}"));
                }
            }
            match ext::rewrap(&l).await {
                Ok(0) => {}
                Ok(n) => eprintln!("rewrapped {n} secret{} with the master key in use now", if n == 1 { "" } else { "s" }),
                Err(e) => say(format!("secrets not rewrapped: {e:#}")),
            }
            // (sealed once every node can read them sealed: tried each minute until then)
            let mut said = false;
            while let Err(e) = async { users::seal_keys(&l).await?; branch::seal_keys(&l).await }.await {
                if !c.is_leader() || l.cat.closed() {
                    break;
                }
                if !std::mem::replace(&mut said, true) {
                    say(format!("the lake's keys stay as they are for now: {e:#}"));
                }
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
        });
        let (a, c) = (app.clone(), app.members.clone());
        app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            // (a branch's pins in bases on other servers, renewed while it is used here: `branch::lapse`; the agent branches that expired go: `agent::expire`)
            while c.is_leader() {
                branch::renew(&a.lake).await;
                if let Err(e) = crate::agent::expire(&a).await {
                    eprintln!("agent branches not expired: {e:#}");
                }
                tokio::time::sleep(branch::renew_every()).await;
            }
        });
    }
    if lives {
        let l = app.lake.clone();
        let node = app.lake.node.clone();
        let closing = app.lake.node.drain.closing();
        app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            // (a follower's catalog shows the leader's keys once the leader has flushed them)
            let mut said = false;
            for _ in 0..600 {
                match users::node_key(&l).await {
                    Ok(k) => {
                        crate::calls::set_node_key(&node, k); // (nodes call each other with it when no admin token is set: dial::http)
                        // (and a new one when a leader seals keys that were in the clear: `users::seal_keys`)
                        tokio::pin!(closing);
                        loop {
                            tokio::select! {
                                () = &mut closing => return,
                                () = tokio::time::sleep(users::NODE_KEY_LOOK) => {}
                            }
                            if let Some(k) = users::sealed_node_key(&l).await.filter(|k| crate::calls::node_key(&node).as_deref() != Some(k)) {
                                crate::calls::set_node_key(&node, k);
                                eprintln!("this node took the lake's new keys from the bucket");
                            }
                        }
                    }
                    Err(e) if !said && format!("{e:#}").contains("master key") => {
                        said = true; // (sealed by a master key this node doesn't have: said at once, since waiting won't help)
                        eprintln!("{e:#}");
                    }
                    Err(_) => {}
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            eprintln!("the lake's key for its nodes isn't readable here: with users and no --admin-token, this node can't call the others");
        });
    }
    if app.members.is_leader() && !app.members.reader() && lives && !backup::frozen(&lake) {
        // (a lake opened somewhere it didn't publish from — moved by SET LOCATION, or copied — publishes its
        // Iceberg tables here at once: `iceberg::Published::location`. Only then: the pass loads every
        // published table's manifests, and a lake that stayed where it was has nothing new for it)
        let (a, l) = (app.clone(), lake.clone());
        lake.node.tasks.spawn_node(crate::spawns::Vital::Own, async move {
            if !crate::iceberg::elsewhere(&l).await {
                return;
            }
            let _lock = a.lock.lock().await; // (the lock tiering publishes under: `app::App::tier_step`)
            if let Err(e) = crate::outside::publish_all(&l).await {
                eprintln!("publishing at start: {e:#}");
            }
        });
    }
    // Finished shuffles are forgotten here, and what they spilled deleted.
    if lives {
        let l = lake.clone();
        every(&app.lake.node, Duration::from_secs(30), move || { let l = l.clone(); async move { spmd::gc(&l); Ok(()) } });
    }
    if leader && lives {
        // The leader's SSD tier learns of objects other nodes wrote from its own commits (and its hot
        // columns of the files they replaced).
        let l = lake.clone();
        app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
            let (_, mut commits) = l.cat.subscribe();
            loop {
                match commits.recv().await {
                    Ok(store::Frame::Change(d)) => l.arrived(&d),
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue, // (just fewer prefetches)
                    Err(_) => break,
                }
            }
        });
        // (the tiering rounds are the job kinds `tiering`, `tiering backlog` and `compaction` (`app::KINDS`: `jobs::Wakes::Round`, the paces
        // in `jobs::start`'s `Paces`))
        // Persist the catalog's memtable when it is due (`Catalog::checkpoint_due`: every five seconds when something
        // changed, every second under a load), so a restart (or a new leader, reader or `pondra sql`) replays only a few
        // of the catalog's WAL files; and write its snapshot, for a `pondra sql` read to open from, a minute after the
        // last at most (`Catalog::snapshot_due`). Looked at each second.
        let (l, term) = (lake.clone(), app.members.leader().n);
        every(&app.lake.node, Duration::from_secs(1), move || {
            let l = l.clone();
            async move {
                l.cat.checkpoint_due().await?;
                l.cat.snapshot_due(term).await
            }
        });
        if lake.cat.replicas > 1 {
            replica::members(lake.clone(), app.members.clone());
        }
        format::raise(lake.clone(), app.members.clone()); // (once every node knows this build's format: ADR-039)
    }
    if !leader {
        if lives {
            format::watch(lake.clone());
        }
        // How far our own catalog view is: all a reader has, and a follower's fallback.
        if lives {
            let l = lake.clone();
            every(&app.lake.node, Duration::from_millis(250), move || { let l = l.clone(); async move { l.refresh().await } });
        }
    }
    if lives {
        // (the node's background jobs: `app::KINDS`, and the extensions'; the tiering rounds by `round`, as the node tiers by itself)
        crate::jobs::start(app, leader && app.log.is_some(), reader, crate::jobs::Paces { quiet: Duration::from_millis(s.task_ms), round: (s.tier_secs > 0.0).then(|| Duration::from_secs_f64(s.tier_secs)), every: crate::env::parse::<u64>("PONDRA_TEST_EVERY_SECS").map(Duration::from_secs) });
    }
    if lives {
        app.lake.node.serving.send_replace(true); // (the catalog's compactor and garbage collector start now: C5)
    }
    crate::oom::start(); // (the memory line: a query that grows the node past it is stopped, not the node: `oom.rs`)
    if lives {
        runs::mark_stopped(app.clone()); // (runs whose node stopped under them: `stopped`)
        if leader {
            let l = app.lake.clone(); // (what it inherited, replayed from the WAL, into every node's view)
            lake.node.tasks.spawn_node(crate::spawns::Vital::Own, async move { l.cat.checkpoint().await.map_err(|e| eprintln!("checkpoint: {e:#}")) });
        }
    }
}

/// Is a page's member open in this process (`open_page`)? Set when one opens, and set back by `end_page` as its last step:
/// a waiting `open_page` takes it only once the member before has let go of everything (its tasks, its catalog, its term).
static PAGED: AtomicBool = AtomicBool::new(false);

/// Is a live `page::Page` holding this module's page (`claim_page`)? Set by the claim, set back by `unclaim_page` alone: a
/// freed page's member closes in the background, after the page made after it may have claimed it.
static CLAIMED: AtomicBool = AtomicBool::new(false);

/// Claims this module's page for a `page::Page` (`Page::claim`), refused 55006 while a live page holds it.
pub fn claim_page() -> anyhow::Result<()> {
    if CLAIMED.swap(true, SeqCst) {
        return Err(crate::codes::coded("55006", "a page is open in this module already: close it (close() or free()) first, or open the other in a Worker"));
    }
    Ok(())
}

/// Gives the module's page back (`claim_page`): its page is closed, or dropped.
pub fn unclaim_page() {
    CLAIMED.store(false, SeqCst);
}

/// A page's member (designs/page-lake-p2.md): a lake in the page's memory, led by the page alone (`members::Alone`),
/// started as every member is (`start_app`, `keep`). One at a time in a process, as a node is: `close` ends it. `term` is the
/// term it leads, 0 for a joined page, which claims none (`open_joined`); `marks` keeps that term alive (a finished task for one).
/// `ended` is the sign-in a joined page follows its node with has ended (`ended`); an own page's never does. `follow` is the
/// task that follows a joined page's node's stream (`open_joined`), aborted at the page's end (`end_page`).
pub struct Paged { pub app: crate::app::App, url: String, term: u64, marks: tokio::task::JoinHandle<()>, follow: Option<tokio::task::JoinHandle<()>>, ended: Arc<AtomicBool>, superuser: AtomicBool, pub(crate) life: Arc<PageLife> }

/// Takes the module's page (`PAGED`) for a page's member. A freed page's member may still be closing in the background,
/// which sets PAGED back when it has ended: then this waits for it, 10 ms at a time, for 30 s at most, and is refused 55006
/// after that.
async fn claim_paged() -> anyhow::Result<()> {
    // (`swap` checks and sets at once, so two opens can't both take it)
    let mut sleeps = 0;
    while PAGED.swap(true, SeqCst) {
        if sleeps == 3_000 {
            return Err(crate::codes::coded("55006", "the page freed before this one is still closing: reload, or open this one in a Worker"));
        }
        sleeps += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}

/// Opens a page's member (`Paged`), its lake on `store` when one is given (a kept page's folder), else in memory, and its
/// queries holding the page's share of its device's line (`store::memory_limit`). Set back if the open fails.
pub async fn open_page(store: Option<crate::store::Store>, life: Arc<PageLife>) -> anyhow::Result<Paged> {
    claim_paged().await?;
    let url = crate::memory_lake::place(":memory:");
    let owned = store.is_some(); // (a given store is a kept page's folder, under its Web Lock: no other writer, so its term is taken at once)
    if let Some(given) = store {
        crate::memory_lake::give(&url, given); // (a kept page's objects stay in its folder when the page closes: `end_page` forgets the URL only)
    }
    let node = crate::node_state::NodeState::new(life.clone());
    let here = node.clone(); // (what a failed open ends: the tasks it started, `end_page`)
    let store = crate::store::counted(crate::memory_lake::store(&url), &node.metrics); // (its term's claims and marks the page's: `Counted`)
    let lead = if owned { crate::members::Alone::lead_owned(&store, node.at(&url)).await } else { crate::members::Alone::lead(&store, node.at(&url)).await };
    let (alone, marks) = match lead {
        Ok(led) => led,
        Err(e) => {
            crate::memory_lake::forget_memory(&url);
            PAGED.store(false, SeqCst);
            return Err(e);
        }
    };
    let term = alone.leader().n;
    let start = Start::default();
    let mut lake = None;
    let made = async {
        let l = crate::store::Lake::open(&url, true, false, node.clone()).await?;
        lake = Some(l.clone());
        start_app(l, alone.clone(), None, &start).await
    }
    .await;
    match made {
        Ok(app) => {
            keep(&app, &start);
            Ok(Paged { app, url, term, marks, follow: None, ended: Default::default(), superuser: AtomicBool::new(false), life })
        }
        Err(e) => {
            end_page(marks, None, lake, &here, &store, term, &url).await; // (a failed open leaves nothing running)
            Err(e)
        }
    }
}

/// Ends what `open_page` started, as a node's stop does (`node::run::Held::stop` and `Node::stop`): its term's marks, its
/// loops, its catalog, its term, its lake in memory, and the module's per-node state, so another `open_page` starts
/// afresh. `Paged::close` and a failed open both end this way.
async fn end_page(marks: tokio::task::JoinHandle<()>, follow: Option<tokio::task::JoinHandle<()>>, lake: Option<Arc<crate::store::Lake>>, node: &crate::node_state::NodeState, store: &crate::store::Store, term: u64, url: &str) {
    let claims = &node.claims;
    marks.abort(); // (a dropped handle aborts nothing: its mark would land again after the release)
    if let Some(follow) = follow {
        follow.abort(); // (the node's stream ends as the page closes, not at the node's next commit)
    }
    node.tasks.abort_all();
    if let Some(lake) = lake {
        let _ = lake.cat.close().await;
    }
    if term > 0 {
        crate::terms::release(store, term, claims).await; // (a joined page claimed no term: `open_joined`'s is 0, and its store takes no write)
    }
    crate::memory_lake::forget_memory(url);
    claims.clear(); // (its claims' locks let go as it stops: `Claims`)
    PAGED.store(false, SeqCst); // (last: the next `open_page` starts once this one has let go of everything)
}

/// Opens a joined page's member (`Paged`): a read-only follower of the lake the cluster at `node` leads (designs/
/// l2-page-joins-cluster.md, J5). Its catalog is the node's (`kv::remote`, under the sign-in `auth`), its files are read from
/// `store` (the node's lake files through its door), and its commit stream is followed (`members::follow`), with a refresh every
/// 3 s (a node's is 250 ms, but each of a page's is a request). It claims no term and writes nothing to the cluster, so closing
/// it changes nothing there. The sign-in's end stops both loops and sets `ended` (a 401 or 403 from the node, or the refresh's
/// closed error).
pub async fn open_joined(node: &str, auth: &str, store: crate::store::Store, life: Arc<PageLife>) -> anyhow::Result<Paged> {
    claim_paged().await?;
    let url = crate::memory_lake::place(":memory:");
    crate::memory_lake::give(&url, store);
    let store = crate::memory_lake::store(&url);
    let node = node.trim_end_matches('/').to_string();
    let members: Arc<dyn Members> = Arc::new(crate::members::Joined::new(&node, auth)); // (the page's calls go to this node, with this sign-in: `dial::Joined`)
    let kv: Arc<dyn crate::kv::Kv> = Arc::new(crate::kv::remote::Remote::new(&node, auth));
    let marks = crate::spawns::untracked(async {}); // (a joined page claims no term, so it runs no mark: this task is finished)
    let start = Start::default();
    let mut lake = None;
    let here = crate::node_state::NodeState::new(life.clone()); // (what a failed open ends: the tasks it started, `end_page`)
    let made = async {
        let l = crate::store::Lake::open_on(&url, true, kv, here.clone()).await?;
        lake = Some(l.clone());
        start_app(l, members, None, &start).await
    }
    .await;
    match made {
        Ok(app) => {
            let (superuser, slug) = whoami(&node, auth).await; // (the sign-in's: a superuser's joins stage their rows, `page::joined_part`)
            if let (Some(slug), Some(joined)) = (slug, app.members.joined()) {
                joined.set_slug(slug);
            }
            let (following, refreshing) = (Arc::downgrade(&app.lake), Arc::downgrade(&app.lake));
            let (from, auth) = (app.lake.node.clone(), auth.to_string()); // (the join's sign-in alone, no token of ours: `dial::Joined`)
            let ended = Arc::new(AtomicBool::new(false)); // (the sign-in ended: neither loop asks again)
            let (said, refreshed) = (ended.clone(), ended.clone());
            let open = move || -> futures::future::BoxFuture<'static, Result<crate::calls::Reply, crate::members::Open>> {
                let (from, node, auth, said) = (from.clone(), node.clone(), auth.clone(), said.clone());
                Box::pin(async move {
                    let page = crate::calls::joined(&node, &auth);
                    match crate::calls::Dial::call(&*page, &from, &node, crate::calls::Call::get("/cluster/log")).await {
                        Ok(r) if r.ok() => Ok(r),
                        // (the sign-in ended: the stream is not followed again)
                        Ok(r) if matches!(r.status, 401 | 403) => {
                            eprintln!("this page's sign-in at its node ended ({}): it no longer follows the lake", r.status);
                            said.store(true, SeqCst);
                            Err(crate::members::Open::Stop)
                        }
                        _ => Err(crate::members::Open::Retry),
                    }
                })
            };
            let follow = app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, crate::members::follow(following, open, |_, _| {}, || {}, false)); // (a page relays nothing: its node's feed is its stream)
            app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, crate::page_records::run(&app)); // (the page's own statements go to this node each second: `abort_all` ends it)
            app.lake.node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    let Some(live) = refreshing.upgrade().filter(|_| !refreshed.load(SeqCst)) else { return };
                    if let Err(e) = live.refresh().await {
                        // (the Remote's closed error: the node refused the sign-in, so the catalog is no longer followed)
                        if e.downcast_ref::<crate::kv::Error>().is_some_and(|k| k.closed()) {
                            refreshed.store(true, SeqCst);
                        }
                        eprintln!("refreshing the joined lake's catalog: {e:#}");
                    }
                }
            });
            Ok(Paged { app, url, term: 0, marks, follow: Some(follow), ended, superuser: AtomicBool::new(superuser), life })
        }
        Err(e) => {
            end_page(marks, None, lake, &here, &store, 0, &url).await; // (a failed open leaves nothing running)
            Err(e)
        }
    }
}

/// What the sign-in a joined page follows its node with is, as the node's `GET /whoami` says it (asked once as `open_joined` opens
/// the member, and again after a refusal of a staged write: `Paged::ask_superuser_again`): whether it is a superuser's, which
/// decides whether the page's INSERTs are its own to stage (`page::joined_part`), and its slug, the folder it stages them in
/// (`auth::slug`). Not known (no answer in 10 s, or a sign-in refused): neither.
async fn whoami(node: &str, auth: &str) -> (bool, Option<String>) {
    let asked = crate::fetch::send(crate::net::process().client(crate::net::Policy::ENDPOINT).get(format!("{node}/whoami")).header(reqwest::header::AUTHORIZATION, auth));
    let answer = async {
        let r = asked.await.ok().filter(|r| r.status().is_success())?;
        let who: serde_json::Value = r.json().await.ok()?;
        Some((who["superuser"].as_bool()?, who["slug"].as_str().map(str::to_string)))
    };
    tokio::time::timeout(Duration::from_secs(10), answer).await.ok().flatten().unwrap_or((false, None))
}

impl Paged {
    /// Whether the sign-in a joined page follows its node with is a superuser's (`whoami`). Always false for a page of its own,
    /// which has no node to write through.
    pub fn superuser(&self) -> bool {
        self.superuser.load(SeqCst)
    }

    /// Asks the node again whether the sign-in is a superuser's, after it refused a staged write with a 403 (`page::own_answer`):
    /// a user demoted since the join takes the page's own INSERTs no more, and they go whole to the node.
    pub async fn ask_superuser_again(&self) {
        if let Some(joined) = self.app.members.joined() {
            self.superuser.store(whoami(joined.node(), joined.auth()).await.0, SeqCst);
        }
    }

    /// Whether the sign-in a joined page follows its node with has ended (`open_joined`): its requests are then refused.
    pub fn ended(&self) -> bool {
        self.ended.load(SeqCst)
    }

    /// The SQLSTATE and the words of how the member's lake ended (its lifecycle's stop or restart: `PageLife`), or None while
    /// it lives. Every request is answered with them from then on.
    pub fn stopped(&self) -> Option<(&'static str, String)> {
        self.life.stopped()
    }

    /// Says the sign-in has ended, as a node refusing it does (`page::Page::ask`): the page answers 28000 from then on.
    pub fn set_ended(&self) {
        self.ended.store(true, SeqCst)
    }

    /// Ends the page's member (`end_page`), so another `open_page` starts afresh.
    pub async fn close(self) {
        let Paged { app, url, term, marks, follow, .. } = self;
        let _ = tokio::time::timeout(Duration::from_secs(2), crate::page_records::flush(&app)).await; // (what the page's statements wait to go to its node: once, within 2 s)
        let lake = app.lake.clone();
        drop(app);
        end_page(marks, follow, Some(lake.clone()), &lake.node, &lake.store, term, &url).await;
    }
}

/// Run `job` forever, starting every `period` (right away if a run took longer; a zero period
/// disables it).
fn every<F, Fut>(node: &crate::node_state::NodeState, period: Duration, job: F)
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = anyhow::Result<()>> + Send,
{
    if period.is_zero() {
        return;
    }
    node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            if let Err(e) = job().await {
                eprintln!("background job failed: {e:#}");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    /// A node started again at its own address after it stepped down leads the next term, and reads two objects to decide
    /// it (the newest term's record and its alive mark, side by side): whether that term stepped down (`cluster/left`) is
    /// asked only by a node that may be coming back from its own restart (`cluster::coming_back`: its lock still held
    /// here), a round trip and a request less a plain restart. One that is coming back asks, and takes its term back.
    #[tokio::test]
    async fn a_restart_at_its_own_address_asks_whether_its_term_left_only_when_coming_back() {
        use std::sync::{atomic::Ordering::Relaxed, Arc};
        let (before, after) = (crate::node_state::NodeState::unhosted(), crate::node_state::NodeState::unhosted());
        let store = crate::store::counted(Arc::new(object_store::memory::InMemory::new()), &after.metrics);
        let (addr, reads) = ("127.0.0.1:9", || after.metrics.object_reads.load(Relaxed));
        let first = crate::terms::claim(&store, 1, addr, before.at("memory://r")).await.unwrap().expect("term 1");
        crate::terms::step_down(&store, first.n, &before.claims).await;
        drop(before); // (the process that led it ended)
        let start = reads();
        let again = crate::cluster::Cluster::join(&store, "memory://r", addr, false, true, false, after.clone()).await.unwrap();
        assert_eq!(again.leader.n, 2, "the next term, claimed");
        assert_eq!(reads() - start, 2, "the term's record and its mark: not `left`");
        let start = reads();
        let back = crate::cluster::Cluster::join(&store, "memory://r", addr, false, true, false, after.clone()).await.unwrap(); // (its lock held here: an exec's restart)
        assert_eq!(back.leader.n, 2, "its own term, taken back");
        assert!(reads() - start > 2, "and `left` asked: {}", reads() - start);
    }

    /// A node's host is its own value, handed to it (`Options::host`), not the process's: the node tells it of a failure
    /// and hands it a move while it is there, and can't move once it is gone. A node with none can't move.
    #[test]
    fn a_nodes_host_is_told_of_its_failure_and_takes_its_moves() {
        use crate::lifecycle::{Lifecycle, Move, NO_MOVE};
        let to = |to: &str| Move { from: "memory://a".into(), to: to.into(), copied: Default::default() };
        let (host, mut told) = super::Host::new();
        let node = super::Native { guest: false, settings: crate::settings::Values::now(), host: Some(host), claims: Default::default(), node: Default::default() };
        assert!(node.movable());
        node.move_lake(to("/tmp/b")).unwrap();
        assert_eq!(told.moves.try_recv().map(|m| m.to).ok().as_deref(), Some("/tmp/b"));
        node.stop("the test's own".into()); // (told, and returns: the host stops the node)
        assert!(matches!(told.events.try_recv(), Ok(super::Event::Failed(why)) if why == "the test's own"));
        drop(told); // (the host is gone)
        assert!(!node.movable());
        assert_eq!(node.move_lake(to("/tmp/c")).unwrap_err().to_string(), NO_MOVE);
        let alone = super::Native { guest: false, settings: crate::settings::Values::now(), host: None, claims: Default::default(), node: Default::default() };
        assert!(!alone.movable());
        assert_eq!(alone.move_lake(to("/tmp/d")).unwrap_err().to_string(), NO_MOVE);
    }

    /// A lake of its own, with its own node, led alone and run as a guest's (`pondra sql`'s) is: its statements go through
    /// `on_node`, as the leader's doors send them, and no loop of the leader's runs beside them (a tiering round's minute
    /// sweep would read every table inside a statement's count). The returned mark is aborted by the caller.
    async fn lake_app() -> (crate::app::App, tokio::task::JoinHandle<()>) {
        let url = format!("memory://catalog-counts-{}", uuid::Uuid::new_v4().simple());
        let node = super::native(true); // (a guest's: `node::start_app` starts no loops)
        let (alone, marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
        let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
        let app = super::start_app(lake, alone, None, &super::Start::default()).await.unwrap();
        (app, marks)
    }

    /// A table made here, then turned by hand into one whose versions Iceberg keeps (I9: what `CREATE TABLE … USING iceberg`
    /// will make): its entry points at a metadata file in its folder, with no files of its own and `publish` as given. The
    /// folder (`data/{folder}`) is returned, for objects a test puts there.
    async fn kept_by_iceberg(app: &crate::app::App, name: &str, publish: &[&str]) -> String {
        let node = crate::auth::Principal::node();
        run_sql(app, &node, &format!("CREATE TABLE {name} (id BIGINT)")).await.unwrap();
        let key = crate::store::table_key(name);
        let mut m = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().expect("its entry");
        let folder = format!("data/{}", m.folder(name));
        m.ext = Some(crate::table_record::Spec { format: "iceberg".into(), urls: vec![format!("{folder}/metadata/00001-x.metadata.json")], options: Default::default() });
        m.files.clear();
        m.publish = publish.iter().map(|p| p.to_string()).collect();
        app.lake.cat.commit(vec![(key, crate::store::json(&m))], &[]).await.unwrap();
        folder
    }

    /// Puts an Iceberg metadata file with one column and no snapshot at `{folder}/metadata/00001-x.metadata.json` (the path
    /// `kept_by_iceberg` names): a table that reads as empty.
    async fn empty_iceberg_metadata(app: &crate::app::App, folder: &str) {
        let body = r#"{"format-version":2,"current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}],"current-snapshot-id":-1,"snapshots":[]}"#;
        app.lake.put(&format!("{folder}/metadata/00001-x.metadata.json"), body).await.unwrap();
    }

    /// The format another than Pondra's that keeps table `name` (None: Pondra's own).
    async fn kept_as(app: &crate::app::App, name: &str) -> Option<String> {
        app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(name)).await.unwrap().expect("its entry").kept_by().map(String::from)
    }

    /// An own table's current metadata: the file its entry points at (lake-relative), and its JSON.
    async fn own_metadata(app: &crate::app::App, name: &str) -> (String, serde_json::Value) {
        let m = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(name)).await.unwrap().expect("its entry");
        let pointer = m.ext.as_ref().expect("kept by another format").urls[0].clone();
        let v = serde_json::from_slice(&app.lake.object(&pointer).await.unwrap()).unwrap();
        (pointer, v)
    }

    /// Every kept drop of `name` past its time (`dt/{name}/…` kept for none): the next `tier::expire` lets it go.
    async fn drop_past_its_time(app: &crate::app::App, name: &str) {
        let kept = app.lake.cat.scan::<crate::ddl::Dropped>(&format!("dt/{name}/"), &format!("dt/{name}0")).await.unwrap();
        assert!(!kept.is_empty(), "{name}'s drop is kept");
        let puts = kept.into_iter().map(|(k, mut d)| { d.keep_ms = 0; (k, crate::store::json(&d)) }).collect();
        app.lake.cat.commit(puts, &[]).await.unwrap();
    }

    /// An own table over rows added in batches: `CREATE TABLE {name} (id BIGINT, v TEXT)`, published as Iceberg, then a metadata
    /// file per batch (`version-hint.text` names the newest). Its entry is turned into an own table at the FIRST version (its
    /// files and its publish list cleared). Returns its folder (`data/{f}`) and its metadata files, oldest first.
    async fn kept_with_rows(app: &crate::app::App, name: &str, batches: &[&str]) -> (String, Vec<String>) {
        let node = crate::auth::Principal::node();
        run_sql(app, &node, &format!("CREATE TABLE {name} (id BIGINT, v TEXT)")).await.unwrap();
        run_sql(app, &node, &format!("ALTER TABLE {name} SET (publish = 'iceberg')")).await.unwrap();
        let key = crate::store::table_key(name);
        let folder = format!("data/{}", app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().expect("its entry").folder(name));
        let mut versions = vec![];
        for batch in batches {
            run_sql(app, &node, &format!("INSERT INTO {name} VALUES {batch}")).await.unwrap();
            app.tier_all(0).await.unwrap();
            crate::outside::publish_all(&app.lake).await.unwrap();
            let dir = format!("{folder}/metadata");
            let v = String::from_utf8(app.lake.object(&format!("{dir}/version-hint.text")).await.unwrap().to_vec()).unwrap();
            versions.push(format!("{dir}/v{}.metadata.json", v.trim()));
        }
        let mut m = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().expect("its entry");
        m.ext = Some(crate::table_record::Spec { format: "iceberg".into(), urls: vec![versions[0].clone()], options: Default::default() });
        m.files.clear();
        m.sealed = None;
        m.publish.clear();
        app.lake.cat.commit(vec![(key, crate::store::json(&m))], &[]).await.unwrap();
        (folder, versions)
    }

    /// Points an own table's entry at `metadata` (lake-relative), and commits it: nothing is read until a statement does.
    async fn point_at(app: &crate::app::App, name: &str, metadata: &str) {
        let key = crate::store::table_key(name);
        let mut m = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().expect("its entry");
        m.ext.as_mut().expect("kept by another format").urls = vec![metadata.to_string()];
        app.lake.cat.commit(vec![(key, crate::store::json(&m))], &[]).await.unwrap();
    }

    /// A statement's DDL sent again with its job is carried out once (`write::apply_once`): the second answer is a duplicate,
    /// both as a request over HTTP's route and as one through the inbox, and the table is renamed once.
    #[tokio::test]
    async fn a_ddl_sent_again_with_its_job_is_carried_out_once() {
        use crate::ddl::Ddl;
        use crate::write::{handle, Request};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE t (id BIGINT)").await.unwrap();
            let seq = app.seq.as_ref().unwrap();
            let req = || Request::Ddl(Ddl::RenameTable { name: "t".into(), to: "u".into(), stays: false, binding: None }, Some("j1#ddl0".into()));
            handle(&app.lake, seq, &app.lock, req()).await.unwrap();
            let again = handle(&app.lake, seq, &app.lock, req()).await.unwrap();
            assert_eq!(again, serde_json::json!({"duplicate": true}));
            let (kind, body) = req().inbox().unwrap();
            assert_eq!(kind, "ddl-once");
            let through_inbox = Request::from_inbox(&kind, bytes::Bytes::from(body)).unwrap();
            assert_eq!(handle(&app.lake, seq, &app.lock, through_inbox).await.unwrap(), serde_json::json!({"duplicate": true}));
            assert!(run_sql(&app, &node, "SELECT id FROM u").await.is_ok());
            assert!(run_sql(&app, &node, "SELECT id FROM t").await.is_err());
        })
        .await
    }

    /// `CREATE SCHEMA … IF NOT EXISTS` sent again with its job answers as a duplicate, not as `unchanged`.
    #[tokio::test]
    async fn an_if_not_exists_sent_again_answers_as_a_duplicate() {
        use crate::ddl::Ddl;
        use crate::write::{handle, Request};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let seq = app.seq.as_ref().unwrap();
            let req = || Request::Ddl(Ddl::CreateSchema { name: "s".into(), if_not_exists: true, defaults: Default::default() }, Some("j2#ddl0".into()));
            let first = handle(&app.lake, seq, &app.lock, req()).await.unwrap();
            assert!(first.get("unchanged").is_none() && first.get("duplicate").is_none(), "the first makes it: {first}");
            let second = handle(&app.lake, seq, &app.lock, req()).await.unwrap();
            assert_eq!(second, serde_json::json!({"duplicate": true}));
        })
        .await
    }

    /// A DDL sent without a job goes to the routes and bodies it always had, and applies as before: no mark, so a second
    /// one of it finds nothing to rename. Only a DDL with a job has a mark (`once_mark`).
    #[tokio::test]
    async fn a_ddl_without_a_job_goes_and_applies_as_before() {
        use crate::ddl::{Ddl, Step};
        use crate::write::{handle, once_mark, Request};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE t (id BIGINT)").await.unwrap();
            let seq = app.seq.as_ref().unwrap();
            let rename = Ddl::RenameTable { name: "t".into(), to: "v".into(), stays: false, binding: None };
            let plain = Request::Ddl(rename.clone(), None);
            let body = serde_json::to_vec(&rename).unwrap();
            assert_eq!(plain.http().unwrap(), ("/cluster/ddl".to_string(), body.clone()));
            assert_eq!(plain.inbox().unwrap().0, "ddl");
            let sent = Request::Ddl(rename.clone(), Some("j3#ddl0".into()));
            assert_eq!(sent.http().unwrap().0, "/cluster/ddl/once");
            assert_eq!(sent.inbox().unwrap().0, "ddl-once");
            assert_eq!(sent.older().unwrap().http().unwrap(), ("/cluster/ddl".to_string(), body.clone()));
            assert!(plain.older().is_none());
            let (kind, bytes) = plain.inbox().unwrap();
            let back = Request::from_inbox(&kind, bytes::Bytes::from(bytes)).unwrap();
            assert!(matches!(back, Request::Ddl(_, None)));
            handle(&app.lake, seq, &app.lock, back).await.unwrap();
            assert!(run_sql(&app, &node, "SELECT id FROM v").await.is_ok());
            assert!(handle(&app.lake, seq, &app.lock, Request::Ddl(rename.clone(), None)).await.is_err(), "no mark: it runs again, and finds no t");
            assert_eq!(once_mark(None, &rename), None);
            assert_eq!(once_mark(Some(""), &rename), None);
            assert_eq!(once_mark(Some("j3"), &rename).as_deref(), Some("ddl:j3:rename_table"));
            assert_eq!(once_mark(Some("j3"), &Ddl::RefreshView { name: "x".into() }), None);
            assert_eq!(once_mark(Some("j3"), &Ddl::Pin { lake: "x".into(), ms: None, lease: false, release: None }), None);
            assert_eq!(once_mark(Some("j3"), &Ddl::Staged { name: "x".into(), job: "j3".into(), step: Step::Swap }), None);
        })
        .await
    }

    /// `DROP TABLE a, b` is two DDLs under one statement job: each leaves its own mark, so a run again with the same job
    /// answers both as duplicates, and neither answers the other. A statement whose client named no job leaves none.
    #[tokio::test]
    async fn each_ddl_of_a_statement_has_its_own_mark() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE a (id BIGINT)", "CREATE TABLE b (id BIGINT)"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let drop_both = || crate::write::parse("DROP TABLE a, b").unwrap();
            crate::write::on_node(&app, drop_both(), Some("j-drop".into()), &node).await.unwrap();
            assert!(run_sql(&app, &node, "SELECT id FROM a").await.is_err());
            assert!(run_sql(&app, &node, "SELECT id FROM b").await.is_err());
            crate::write::on_node(&app, drop_both(), Some("j-drop".into()), &node).await.unwrap();
            for i in 0..2 {
                let key = crate::store::producer_key(&format!("ddl:j-drop#ddl{i}:drop_table"));
                assert_eq!(app.lake.cat.get::<u64>(&key).await.unwrap(), Some(1), "{key}");
            }
            // (no job named, on its leader: the job made here is never sent again, so its DDL commits no mark)
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE c (id BIGINT)").unwrap(), None, &node).await.unwrap();
            let marks = app.lake.cat.scan::<u64>("p/ddl:", "p/ddl;").await.unwrap();
            assert_eq!(marks.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(), ["p/ddl:j-drop#ddl0:drop_table", "p/ddl:j-drop#ddl1:drop_table"]);
        })
        .await
    }

    /// J6: a job's input is read from the commits that wrote it, each row once over two runs: what the first two commits
    /// added; then an UPDATE's new version and the old one it replaced, and a DELETE's row. None of the other rows the
    /// table's tiered file holds is read beside them, and the rows a streaming task takes have no system columns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wrote_reads_each_row_once() {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::{DataType, Int64Type};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let mut at = 0;
            for sql in ["CREATE TABLE t (id BIGINT, v TEXT)", "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')", "INSERT INTO t VALUES (4, 'd'), (5, 'e')"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                at = app.lake.visible();
            }
            let first = at;
            app.tier_all(0).await.unwrap(); // (the five rows in a file of the table's now)
            let mut versions = vec![];
            for sql in ["UPDATE t SET v = 'x' WHERE id = 2", "DELETE FROM t WHERE id = 5"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                versions.push(app.lake.visible());
            }
            let second = app.lake.visible();
            let rows = |bs: &[datafusion::arrow::record_batch::RecordBatch]| {
                let mut rows = vec![];
                for b in bs {
                    let v = cast(b.column_by_name("v").expect("v"), &DataType::Utf8).unwrap();
                    let at = b.column_by_name(crate::text::VERSION).map(|c| cast(c, &DataType::Int64).unwrap());
                    for i in 0..b.num_rows() {
                        let at = at.as_ref().map_or(0, |c| c.as_primitive::<Int64Type>().value(i) as u64);
                        rows.push((b.column_by_name("id").expect("id").as_primitive::<Int64Type>().value(i), v.as_string::<i32>().value(i).to_string(), at));
                    }
                }
                rows.sort();
                rows
            };
            let one = crate::jobs::wrote(&app.lake, &crate::jobs::Input::commits("t", 0, first)).await.unwrap();
            let ids = |rows: Vec<(i64, String, u64)>| rows.into_iter().map(|(id, v, _)| (id, v)).collect::<Vec<_>>();
            let pairs = |r: &[(i64, &str)]| r.iter().map(|(i, v)| (*i, v.to_string())).collect::<Vec<_>>();
            assert_eq!(ids(rows(&one.added)), pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, "d"), (5, "e")]), "the first run: what the inserts wrote");
            assert!(rows(&one.gone).is_empty(), "nothing taken away yet");
            let two = crate::jobs::wrote(&app.lake, &crate::jobs::Input::commits("t", first, second)).await.unwrap();
            let (put, gone) = (rows(&two.added), rows(&two.gone));
            assert_eq!(put, [(2, "x".to_string(), versions[0])], "the second run: the update's new version, with its commit");
            assert_eq!(gone, [(2, "b".to_string(), versions[0]), (5, "e".to_string(), versions[1])], "the old version it replaced, and the deleted row, each with the commit that took it away");
            assert_eq!(two.added.iter().chain(&two.gone).map(|b| b.num_rows()).sum::<usize>(), 3, "no other row of the tiered file is read");
            // (a view's run reads the same rows as frames, in the table's columns and their commit)
            let (frame, taken) = crate::jobs::change(&app.lake, &crate::jobs::Input::commits("t", first, second)).await.unwrap();
            let frame = frame.collect().await.unwrap();
            assert_eq!(frame[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["id", "v", crate::text::VERSION]);
            assert_eq!(rows(&frame), put);
            assert_eq!(rows(&taken.expect("rows taken away").collect().await.unwrap()), gone);
            // (a streaming task's shard reads the new rows alone, as the log's readers take them)
            let new = crate::jobs::added(&app.lake, &crate::jobs::Input::commits("t", first, second)).await.unwrap();
            assert_eq!(new.iter().flat_map(|b| b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>()).collect::<std::collections::BTreeSet<_>>(), ["id".to_string(), "v".to_string()].into());
            assert_eq!(ids(rows(&new)), pairs(&[(2, "x")]));
            assert!(new.iter().all(|b| b.column_by_name("v").is_some_and(|c| c.null_count() == 0)));
            // (a range past the line (`jobs::few`), 40 one-row commits and an UPDATE's, tiered: a view's run reads it from the
            // table's files by version (`jobs::scanned`), the same rows its commits wrote and took away)
            for i in 0..40 {
                let sql = format!("INSERT INTO t VALUES ({}, 'n{i}')", 100 + i);
                crate::write::on_node(&app, crate::write::parse(&sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            crate::write::on_node(&app, crate::write::parse("UPDATE t SET v = 'y' WHERE id = 100").unwrap(), None, &node).await.unwrap();
            let third = app.lake.visible();
            app.tier_all(0).await.unwrap();
            let long = crate::jobs::Input::commits("t", second, third);
            assert!(crate::jobs::few(&app.lake, &crate::jobs::Input::commits("t", first, second)).await.unwrap(), "two commits: read from them");
            assert!(!crate::jobs::few(&app.lake, &long).await.unwrap(), "41 commits: past the line");
            let from_commits = crate::jobs::wrote(&app.lake, &long).await.unwrap();
            assert_eq!(rows(&from_commits.added).len(), 41, "40 inserts and the update's new version");
            let (frame, taken) = crate::jobs::change(&app.lake, &long).await.unwrap();
            // (by version a row written and replaced within the range is only taken away, where the commits give it on both
            // sides (`Wrote`): a run touches the same keys either way)
            let replaced = ids(rows(&from_commits.gone));
            assert_eq!(replaced, pairs(&[(100, "n0")]), "the update's old version");
            let kept: Vec<(i64, String, u64)> = rows(&from_commits.added).into_iter().filter(|(id, v, _)| !replaced.contains(&(*id, v.clone()))).collect();
            assert_eq!(rows(&frame.collect().await.unwrap()), kept, "by version: the rows its commits wrote that the table holds, with their commit");
            assert_eq!(ids(rows(&taken.expect("the update's old version").collect().await.unwrap())), replaced, "and the one they took away");
        })
        .await
    }

    /// A remembered answer is kept by the versions of the tables it reads (sqlp1205/R1): a commit to another table keeps it;
    /// one to a table it reads, to a view over one (through a view over a view too), to a view's definition, to a grant or
    /// to a schema's table doesn't. A point plan is kept by its table's entry: a commit to another table or a row's change
    /// keeps it, an ALTER TABLE doesn't (`PointPlans`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_is_kept_by_the_versions_of_what_it_reads() {
        use futures::TryStreamExt;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            // (the answer as the door sends it, and whether a remembered one: `chosen`'s note)
            let run = |sql: &str| {
                let sql = sql.to_string();
                let (app, node) = (&app, node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.clone(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let (answer, chosen) = crate::chosen::recorded(crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("json"), rows: None })).await;
                    let body: Vec<bytes::Bytes> = answer.unwrap_or_else(|e| panic!("{sql}: {e:#}")).expect("an answer").encoded().try_collect().await.unwrap();
                    (body.concat(), chosen.iter().any(|c| c.starts_with("remembered")))
                }
            };
            for sql in ["CREATE TABLE a (v BIGINT)", "CREATE TABLE b (v BIGINT)", "CREATE TABLE k (id BIGINT PRIMARY KEY, v BIGINT)", "CREATE SCHEMA s", "CREATE TABLE s.t (v BIGINT)", "INSERT INTO a VALUES (1)", "INSERT INTO k VALUES (1, 10)", "INSERT INTO s.t VALUES (1)"] {
                run(sql).await;
            }
            const N: &str = "SELECT count(*) AS n FROM a";
            let (first, _) = run(N).await;
            let (again, kept) = run(N).await;
            assert!(kept && again == first, "asked again: remembered");
            run("INSERT INTO b VALUES (1)").await;
            assert!(run(N).await.1, "a commit to another table keeps the answer");
            run("INSERT INTO a VALUES (2)").await;
            let (two, kept) = run(N).await;
            assert!(!kept && two.windows(5).any(|w| w == b"\"n\":2"), "a commit to a table it reads: not kept, and the new count");
            run("DELETE FROM a").await;
            let (none, kept) = run(N).await;
            assert!(!kept && none.windows(5).any(|w| w == b"\"n\":0"), "a DELETE from it (unkeyed): not kept");
            run("INSERT INTO a VALUES (3)").await;
            run("CREATE VIEW va AS SELECT v FROM a").await;
            run("CREATE VIEW vva AS SELECT v FROM va").await;
            const V: &str = "SELECT count(*) AS n FROM vva";
            run(V).await;
            assert!(run(V).await.1, "a view over a view: asked again, remembered");
            run("INSERT INTO a VALUES (4)").await;
            assert!(!run(V).await.1, "a view over a view: a commit to the table under it");
            run(V).await;
            run("CREATE OR REPLACE VIEW va AS SELECT v FROM a WHERE v > 0").await;
            assert!(!run(V).await.1, "a view's definition replaced");
            run("CREATE USER ann PASSWORD 'ann-password-1'").await;
            run(N).await;
            assert!(run(N).await.1, "asked again, before a grant");
            run("GRANT SELECT ON a TO ann").await;
            assert!(!run(N).await.1, "a grant");
            run(N).await;
            run("INSERT INTO s.t VALUES (2)").await;
            const S: &str = "SELECT count(*) AS n FROM s.t";
            run(S).await;
            assert!(run(S).await.1, "a schema's table: asked again, remembered");
            run("INSERT INTO s.t VALUES (3)").await;
            assert!(!run(S).await.1, "a schema's table, committed to");
            // Point plans: `SELECT … WHERE id = 1` on a keyed table is kept by its entry.
            let (point, scope) = ("SELECT v FROM k WHERE id = 1", node.scope.clone());
            let plan = || async { crate::serve::point(&app.lake, point, &scope).await.unwrap().expect("a point query") };
            let p1 = plan().await;
            assert!(std::sync::Arc::ptr_eq(&p1, &plan().await), "worked out once");
            run("INSERT INTO b VALUES (2)").await;
            assert!(std::sync::Arc::ptr_eq(&p1, &plan().await), "a commit to another table keeps the plan");
            run("UPDATE k SET v = 20 WHERE id = 1").await;
            assert!(run(point).await.0.windows(2).any(|w| w == b"20"), "the lookup returns the new row");
            assert!(std::sync::Arc::ptr_eq(&p1, &plan().await), "a row's change keeps the plan: its entry didn't move");
            run("ALTER TABLE k ADD COLUMN w BIGINT").await;
            assert!(!std::sync::Arc::ptr_eq(&p1, &plan().await), "worked out again after an ALTER TABLE");
        })
        .await;
    }

    /// An extension's statement asks queries as its caller (`pondra:request`, step 15-4): the node's sees every row, a user's
    /// only the rows its grant's filter leaves, and a write is refused, nothing written.
    #[cfg(feature = "doors")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_extensions_statement_queries_as_its_caller() {
        use futures::TryStreamExt;
        std::env::set_var("PONDRA_ALLOW_UNSIGNED_EXTENSIONS", "true");
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            // (one statement as `by`: its JSON rows, or its refusal's words)
            let run = |sql: String, by: crate::auth::Principal| {
                let app = &app;
                async move {
                    let req = crate::routines::Request { sql, ..Default::default() };
                    let who = crate::routines::Who::signed(by.clone(), by.role, false);
                    let answer = crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("json"), rows: None }).await;
                    let bytes: Vec<bytes::Bytes> = answer.map_err(|e| format!("{e:#}"))?.expect("an answer").encoded().try_collect().await.map_err(|e| format!("{e:#}"))?;
                    Ok::<_, String>(serde_json::from_slice::<serde_json::Value>(&bytes.concat()).unwrap_or_default())
                }
            };
            let widgets = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/extensions/widgets-0.1.wasm");
            // (a file on this machine's disk: the node's owner's to install from, as the shell's statements are, `ext::owner`)
            let install = format!("INSTALL widgets FROM '{widgets}'");
            crate::ext::scope(true, run(install.clone(), node.clone())).await.unwrap_or_else(|e| panic!("{install}: {e}"));
            for sql in ["CREATE TABLE m (region TEXT, v BIGINT)", "INSERT INTO m VALUES ('eu', 1), ('us', 2)", "CREATE USER ann PASSWORD 'ann-password-1'", "GRANT SELECT ON m TO ann WHERE region = 'eu'"] {
                run(sql.into(), node.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
            // (the rows the extension was given: its answer's `ipc`, Arrow IPC in hex)
            let given = |answer: serde_json::Value| {
                let hex = answer[0]["ipc"].as_str().unwrap_or_default().to_string();
                let bytes: Vec<u8> = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
                let batches = crate::answer::read_ipc(&bytes).unwrap();
                batches.iter().map(|b| b.num_rows()).sum::<usize>()
            };
            const PEEK: &str = "PEEK WIDGETS SELECT region, v FROM m ORDER BY region";
            assert_eq!(given(run(PEEK.into(), node.clone()).await.unwrap()), 2, "the node's own: every row");
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap();
            assert_eq!(given(run(PEEK.into(), ann).await.unwrap()), 1, "ann's: the rows its grant's filter leaves");
            let e = run("PEEK WIDGETS INSERT INTO m VALUES ('asia', 9)".into(), node.clone()).await.unwrap_err();
            assert!(e.contains("a statement's query reads"), "a write is refused: {e}");
            assert_eq!(run("SELECT count(*) AS n FROM m".into(), node.clone()).await.unwrap()[0]["n"], 2, "and nothing written");
        })
        .await;
    }

    /// Live screens asking the same text under the same grants share one run a commit (review pick fapp1207/L1): 50 asking
    /// at once, one runs and the rest are given its bytes; asked again before a commit, none runs; after a commit to what it
    /// reads, one. Each reader whose grants filter its rows runs once, and that reader's screens share its run (another
    /// sign-in of it too); a text that moves with the clock runs for each screen.
    #[cfg(feature = "doors")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_screens_asking_alike_share_one_run() {
        use futures::TryStreamExt;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let answer = crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("json"), rows: None }).await;
                    let _: Vec<bytes::Bytes> = answer.unwrap_or_else(|e| panic!("{sql}: {e:#}")).expect("an answer").encoded().try_collect().await.unwrap();
                }
            };
            for sql in ["CREATE TABLE m (region TEXT, v BIGINT)", "INSERT INTO m VALUES ('eu', 1), ('us', 2)", "CREATE USER ann PASSWORD 'ann-password-1'", "CREATE USER bob PASSWORD 'bob-password-1'",
                "CREATE USER cy PASSWORD 'cy-password-1'", "GRANT SELECT ON m TO ann WHERE region = 'eu'", "GRANT SELECT ON m TO bob WHERE region = 'us'", "GRANT SELECT ON m TO cy WHERE region = 'eu'"] {
                run(sql).await;
            }
            // (n screens asking at once: their rows, and how many ran rather than being given a run's answer)
            let screens = |sql: &'static str, scope: crate::rights::Scope, n: usize| {
                let app = &app;
                async move {
                    let all = futures::future::join_all((0..n).map(|_| crate::chosen::recorded(crate::statement::shared_json(app, sql, &scope)))).await;
                    let ran = all.iter().filter(|(_, chosen)| !chosen.iter().any(|c| c.starts_with("remembered"))).count();
                    let rows: Vec<bytes::Bytes> = all.into_iter().map(|(a, _)| a.unwrap_or_else(|e| panic!("{sql}: {e:#}")).0).collect();
                    // (a text that moves with the clock answers each screen at its own moment)
                    assert!(sql.contains("now()") || rows.windows(2).all(|w| w[0] == w[1]), "{sql}: every screen the same rows");
                    (String::from_utf8_lossy(&rows[0]).into_owned(), ran)
                }
            };
            const M: &str = "SELECT region, sum(v) AS v FROM m GROUP BY region ORDER BY region";
            let whole = node.scope.clone();
            let (rows, ran) = screens(M, whole.clone(), 50).await;
            assert!(ran == 1 && rows.contains("\"us\""), "50 screens at once: one run ({ran}), {rows}");
            assert_eq!(screens(M, whole.clone(), 50).await.1, 0, "asked again before a commit: no run");
            run("INSERT INTO m VALUES ('eu', 5)").await;
            let (rows, ran) = screens(M, whole.clone(), 50).await;
            assert!(ran == 1 && rows.contains("6"), "after a commit to what it reads: one run ({ran}), {rows}");
            let user = |name: &'static str| { let lake = app.lake.clone(); async move { crate::users::principal(&lake, name).await.unwrap().scope } };
            let (ann, bob, cy) = (user("ann").await, user("bob").await, user("cy").await);
            let (eu, ran) = screens(M, ann, 20).await;
            assert!(ran == 1 && eu.contains("\"eu\"") && !eu.contains("\"us\""), "a reader whose grants filter its rows: its own run ({ran}), {eu}");
            let (us, ran) = screens(M, bob, 20).await;
            assert!(ran == 1 && us.contains("\"us\"") && !us.contains("\"eu\""), "another filter: another run ({ran}), {us}");
            assert_eq!(screens(M, cy, 20).await, (eu.clone(), 1), "a reader whose grants are ann's: the same rows, a run of its own (a key holds its names)");
            assert_eq!(screens(M, user("ann").await, 20).await, (eu, 0), "ann signed in again: ann's run");
            assert_eq!(screens("SELECT count(*) AS n, now() AS at FROM m", whole, 5).await.1, 5, "a text that moves with the clock: a run each");
        })
        .await;
    }

    /// What `reading` says a run read (sqlp1205/R1): the tables its statements read where they say them all, and None
    /// where they don't (a listing, the system's lists, `information_schema`, an unknown name, a table function, a table
    /// that ages out, a function the engine doesn't have, a SQL function of the lake's users): such an answer is kept by
    /// the catalog's version, as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_run_says_the_tables_it_read_where_it_says_them_all() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            for sql in ["CREATE TABLE r_t (id BIGINT PRIMARY KEY, v BIGINT)", "CREATE TABLE tt (id BIGINT PRIMARY KEY, ts TIMESTAMP)", "ALTER TABLE tt SET (ttl = 'ts:60')", "CREATE FUNCTION twice(x BIGINT) RETURNS BIGINT RETURN x * 3", "CREATE MATERIALIZED VIEW r_mv AS SELECT v, count(*) AS n FROM r_t GROUP BY v"] {
                run(sql).await.unwrap();
            }
            let reads = |sql: &str| {
                let (lake, scope, sql) = (app.lake.clone(), node.scope.clone(), sql.to_string());
                async move {
                    let (ctx, tables) = crate::query::reading(crate::query::session_for(&lake, &sql, "", None, &scope)).await;
                    ctx.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    tables
                }
            };
            let set = |names: &[&str]| Some(names.iter().map(|n| n.to_string()).collect::<std::collections::BTreeSet<String>>());
            assert_eq!(reads("SELECT v FROM r_t").await, set(&["r_t"]), "a table read: its name");
            for sql in ["SELECT * FROM pondra.tables", "SELECT * FROM information_schema.tables", "SELECT * FROM nosuch", "SELECT v FROM r_t WHERE v IN (SELECT n FROM \"parts:r_mv\")", "SELECT * FROM range(1, 3)", "SELECT * FROM tt", "SELECT twice(v) FROM r_t", "SELECT file_read('/etc/hostname')"] {
                assert_eq!(reads(sql).await, None, "{sql}: not all it reads");
            }
        })
        .await;
    }

    /// Each version a table's writes leave is told later from its newest record alone (step 14b-3, `stamps::files_at`): an
    /// append table's rounds and a keyed table's, whose folds replace files, each version's files as its write left them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn each_version_a_tables_writes_leave_is_told_from_its_record() {
        use std::collections::BTreeSet;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            run("CREATE TABLE a (id BIGINT, v BIGINT)".into()).await;
            run("CREATE TABLE k (id BIGINT, v BIGINT, PRIMARY KEY (id))".into()).await;
            let entry = async |t: &str| lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap();
            let mut seen: Vec<(&str, u64, BTreeSet<String>)> = vec![];
            for round in 0..12u64 {
                let lo = round * 100;
                run(format!("INSERT INTO a SELECT value, value FROM range({lo}, {})", lo + 100)).await;
                run(format!("INSERT INTO k SELECT value, value FROM range({lo}, {})", lo + 100)).await;
                run(format!("UPDATE k SET v = v + 1 WHERE id % 7 = {}", round % 7)).await; // (newer versions of old keys: folds)
                app.tier_all(0).await.unwrap();
                for t in ["a", "k"] {
                    let m = entry(t).await;
                    seen.push((t, m.at, m.files.iter().map(|f| f.path.clone()).collect()));
                }
            }
            let (a, k) = (entry("a").await, entry("k").await);
            assert!(a.stamped > 0 && k.stamped > 0 && !k.replaced.is_empty(), "both stamped, and k's folds replaced files");
            for (t, c, files) in &seen {
                let last = if *t == "a" { &a } else { &k };
                let told: BTreeSet<String> = crate::stamps::files_at(last, *c).expect("told").map(|f| f.path.clone()).collect();
                assert_eq!(&told, files, "{t} as of {c}");
            }
            marks.abort();
        })
        .await
    }

    /// Phase 0 answers a key lookup with no planning (ADR-036 §6), and leaves what isn't one to SQL: a key's literal or
    /// parameter, a key with no row, a count, a write, a parameter with no value, and an alias read as its value
    /// (`statement::lookup`; here, for the rows a node's `App` writes).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn phase_0_answers_a_key_lookup_with_no_planning_and_leaves_the_rest_to_sql() {
        use datafusion::arrow::record_batch::RecordBatch;
        use std::collections::HashMap;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let by = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &by);
            run("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR, v BIGINT)").await.unwrap();
            run("INSERT INTO t VALUES (1, 'one', 10), (2, 'two', 20)").await.unwrap();
            let scope = crate::auth::Principal::node().scope;
            let json = |b: &RecordBatch| -> serde_json::Value { serde_json::from_slice(&crate::answer::json([b]).unwrap()).unwrap() };
            let params = |v: serde_json::Value| -> HashMap<String, serde_json::Value> { serde_json::from_value(v).unwrap() };
            let looked = |sql: &'static str, p: HashMap<String, serde_json::Value>| {
                let (lake, scope) = (app.lake.clone(), scope.clone());
                async move {
                    Ok::<_, anyhow::Error>(match crate::statement::lookup(&lake, sql, &p, &scope).await? {
                        Some(l) => Some(l.row(&lake).await?.expect("outside a transaction, a row or none")),
                        None => None,
                    })
                }
            };
            let one = looked("SELECT * FROM t WHERE id = 1", HashMap::new()).await.unwrap().expect("a lookup");
            assert_eq!(json(&one), serde_json::json!([{"id": 1, "name": "one", "v": 10}]));
            let two = looked("SELECT * FROM t WHERE id = $1", params(serde_json::json!({"1": 2}))).await.unwrap().expect("a parameter's lookup");
            assert_eq!(json(&two), serde_json::json!([{"id": 2, "name": "two", "v": 20}]));
            let none = looked("SELECT * FROM t WHERE id = 3", HashMap::new()).await.unwrap().expect("a lookup with no row");
            assert_eq!(none.num_rows(), 0, "a key with no row: no rows");
            assert!(looked("SELECT * FROM t WHERE id = $1", HashMap::new()).await.unwrap().is_none(), "a parameter with no value: SQL's");
            assert!(looked("SELECT count(*) FROM t", HashMap::new()).await.unwrap().is_none(), "not a key lookup: SQL's");
            assert!(looked("INSERT INTO t VALUES (4, 'four', 40)", HashMap::new()).await.unwrap().is_none(), "a write: SQL's");
            let renamed = looked("SELECT name AS n FROM t WHERE id = 1", HashMap::new()).await.unwrap().expect("a lookup with an alias");
            assert_eq!(json(&renamed), serde_json::json!([{"n": "one"}]), "the alias's column holds the value, not NULL");
            marks.abort();
        })
        .await
    }

    /// A key written as a whole-number constant is looked up as its value (`serve::folded`); one past an i64, or past its
    /// column's type (`2147483647 + 1` for an INT key), is SQL's, and answers as SQL does with the key on the right (which
    /// is never a lookup).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_constant_key_is_looked_up_and_one_its_type_cant_hold_is_sqls() {
        use std::collections::HashMap;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ti (id INT PRIMARY KEY, v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ti VALUES (86415, 'a'), (-5, 'b'), (2147483647, 'max')").await.unwrap();
            let looked = |sql: String| {
                let (lake, scope) = (app.lake.clone(), node.scope.clone());
                async move { crate::statement::lookup(&lake, &sql, &HashMap::new(), &scope).await.unwrap().is_some() }
            };
            for (key, want) in [("7 * 12345", "a"), ("-5", "b"), ("(2147483640 + 7) * 1", "max")] {
                let sql = format!("SELECT v FROM ti WHERE id = {key}");
                assert!(looked(sql.clone()).await, "{key}: a lookup");
                assert_eq!(run_sql(&app, &node, &sql).await.unwrap(), want, "{key}");
            }
            for past in ["2147483647 + 1", "9223372036854775807 + 1", "-2147483647 - 2"] {
                let (left, right) = (format!("SELECT v FROM ti WHERE id = {past}"), format!("SELECT v FROM ti WHERE {past} = id"));
                assert!(!looked(left.clone()).await, "{past}: SQL's");
                match (run_sql(&app, &node, &left).await, run_sql(&app, &node, &right).await) {
                    (Ok(a), Ok(b)) => assert_eq!(a, b, "{past}: as SQL answers it"),
                    (Err(_), Err(_)) => {}
                    (a, b) => panic!("{past}: {a:?} against SQL's {b:?}"),
                }
            }
            marks.abort();
        })
        .await
    }

    /// One name for each type (step 8, `type_names.rs`): `DESCRIBE`, `SHOW COLUMNS` and an answer's header name a table's
    /// column types by one name (`information_schema.columns` in Postgres's own words, D2b), Postgres's (`format_type`'s words, lower case), DuckDB's or
    /// pgvector's for a type Postgres lacks, however a CREATE spelled them; and each is a name `CAST` takes at the SQL door,
    /// back to the same type. Cast to the names a CREATE wrote, the columns are described by the same names again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_type_is_described_by_a_name_cast_takes() {
        use datafusion::arrow::array::AsArray;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: String| crate::write::on_node(&app, crate::write::parse(&sql).unwrap(), None, &node);
            // (each type as a CREATE writes it, and its one name; `VECTOR(3)` is the SQL door's word for `REAL[3]`,
            // `friendly::spell`, which a statement here doesn't pass through; no TIMESTAMP(3): a table's column of it holds
            // microseconds, so it is described as TIMESTAMP is)
            let types = [("INT", "integer"), ("BIGINT", "bigint"), ("SMALLINT", "smallint"), ("TINYINT", "tinyint"), ("VARCHAR", "text"),
                ("DOUBLE", "double precision"), ("REAL", "real"), ("DECIMAL(10, 2)", "numeric(10,2)"), ("DATE", "date"), ("TIME", "time without time zone"),
                ("TIMESTAMP", "timestamp without time zone"), ("TIMESTAMP WITH TIME ZONE", "timestamp with time zone"),
                ("BOOLEAN", "boolean"), ("BYTEA", "bytea"), ("INTERVAL", "interval"), ("INT[]", "integer[]"), ("VARCHAR[]", "text[]"), ("REAL[3]", "vector(3)"),
                ("STRUCT<a INT, \"B\" VARCHAR>", "struct(a integer, \"B\" text)")];
            let named = |i: usize| format!("c{i}");
            let columns = types.iter().enumerate().map(|(i, (t, _))| format!("{} {t}", named(i))).collect::<Vec<_>>().join(", ");
            run(format!("CREATE TABLE every ({columns})")).await.unwrap_or_else(|e| panic!("{columns}: {e:#}"));
            let expected: Vec<(String, String)> = types.iter().enumerate().map(|(i, (_, n))| (named(i), n.to_string())).collect();
            let pairs = |b: Vec<datafusion::arrow::array::RecordBatch>, n: usize, t: usize| -> Vec<(String, String)> {
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| (b.column(n).as_string::<i32>().value(i).to_string(), b.column(t).as_string::<i32>().value(i).to_string()))).collect()
            };
            let (app, scope) = (&app, &node.scope);
            let ask = |sql: String| async move { app.query(&sql, Some("0"), scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) };
            assert_eq!(pairs(ask("DESCRIBE every".into()).await, 0, 1), expected, "DESCRIBE");
            assert_eq!(pairs(ask("SHOW COLUMNS FROM every".into()).await, 3, 4), expected, "SHOW COLUMNS");
            // (`information_schema.columns` is Postgres's, in its words: an array is `ARRAY`, a numeric's precision and scale
            // and a varchar's length are columns of their own, and what Postgres lacks is a `character varying`: D2b)
            let postgres = ["integer", "bigint", "smallint", "smallint", "text", "double precision", "real", "numeric", "date", "time without time zone",
                "timestamp without time zone", "timestamp with time zone", "boolean", "bytea", "interval", "ARRAY", "ARRAY", "ARRAY", "character varying"];
            let listed = ask("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'every' ORDER BY ordinal_position".into()).await;
            assert_eq!(pairs(listed, 0, 1), postgres.iter().enumerate().map(|(i, t)| (named(i), t.to_string())).collect::<Vec<_>>(), "information_schema.columns");
            let written = types.iter().enumerate().map(|(i, (t, _))| format!("CAST({} AS {t}) AS {}", named(i), named(i))).collect::<Vec<_>>().join(", ");
            run(format!("CREATE VIEW cast_back AS SELECT {written} FROM every")).await.unwrap_or_else(|e| panic!("{written}: {e:#}"));
            // (a query's bare TIMESTAMP is microseconds, as a table's column: `friendly::spell`, so each name casts back to itself)
            assert_eq!(pairs(ask("DESCRIBE cast_back".into()).await, 0, 1), expected, "each written type cast back");
            // (and each one name is a type the SQL door casts to, the same type again: an answer's columns named as DESCRIBE named them)
            let one = (0..types.len()).map(|i| format!("CAST(NULL AS {}) AS {}", types[i].1, named(i))).collect::<Vec<_>>().join(", ");
            let sql = format!("SELECT {one}");
            let front = crate::routines::expand_front(&app.lake, &sql, scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            let answer = app.query_front(&front, &[], Some("0"), scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            let header: Vec<(String, String)> = answer[0].schema().fields().iter().map(|f| (f.name().clone(), crate::type_names::name(f.data_type()))).collect();
            assert_eq!(header, expected, "each one name cast to, at the SQL door");
        })
        .await;
    }

    /// A column declared as a type its Arrow type doesn't say (a uuid, json or varchar(3) column is text, an inet one bytes,
    /// an enum's text) is described by that type, from the catalog: DESCRIBE and SHOW COLUMNS at the SQL door (through its
    /// front) say `uuid`, `character varying(3)`, the enum's name. A view of it, and a plan's answer, name its Arrow type's
    /// (`text`): no query plan carries a declared type (type names D, L1 12-09). A header that names types (typed, agent,
    /// MCP's) is marked after the plan, from the statement, as the Postgres door marks its answer (piece E).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_declared_type_is_described_from_the_catalog() {
        use datafusion::arrow::array::AsArray;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            run("CREATE TYPE mood AS ENUM ('sad', 'ok')").await.unwrap();
            run("CREATE TABLE held (id INT, u UUID, j JSON, b JSONB, v VARCHAR(3), ip INET, m mood, e ENUM('x', 'y'), plain VARCHAR)").await.unwrap();
            run("INSERT INTO held VALUES (1, '0f0e5a1c-0000-4000-8000-000000000000', '{}', '{}', 'abc', '10.0.0.1', 'ok', 'x', 'p')").await.unwrap();
            run("CREATE VIEW held_v AS SELECT u, v FROM held").await.unwrap();
            let scope = &node.scope;
            let door = |sql: &str| {
                let (app, sql) = (&app, sql.to_string());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    app.query_front(&front, &[], Some("0"), scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"))
                }
            };
            let pairs = |b: Vec<datafusion::arrow::array::RecordBatch>, n: usize, t: usize| -> Vec<(String, String)> {
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| (b.column(n).as_string::<i32>().value(i).to_string(), b.column(t).as_string::<i32>().value(i).to_string()))).collect()
            };
            let want: Vec<(String, String)> = [("id", "integer"), ("u", "uuid"), ("j", "json"), ("b", "jsonb"), ("v", "character varying(3)"), ("ip", "inet"), ("m", "mood"), ("e", "enum('x', 'y')"), ("plain", "text")]
                .iter().map(|(c, t)| (c.to_string(), t.to_string())).collect();
            assert_eq!(pairs(door("DESCRIBE held").await, 0, 1), want, "DESCRIBE");
            assert_eq!(pairs(door("SHOW COLUMNS FROM held").await, 3, 4), want, "SHOW COLUMNS");
            assert_eq!(pairs(door("SHOW COLUMNS IN held").await, 1, 2)[0], ("public".to_string(), "held".to_string()), "its schema and table");
            assert_eq!(pairs(door("DESCRIBE held_v").await, 0, 1), vec![("u".to_string(), "text".to_string()), ("v".to_string(), "text".to_string())], "a view: its query's types");
            let answer = door("SELECT u, v FROM held").await;
            let header: Vec<String> = answer[0].schema().fields().iter().map(|f| crate::type_names::name(f.data_type())).collect();
            assert_eq!(header, ["text", "text"], "an answer's header: Arrow's types");
            // A header that names types (piece E): `?format=typed`'s `sql`, an agent answer's `type` and MCP's rows
            // (`How::types`) are marked from the front's tree by the Postgres door's own trace (`pg_types::stamped`), so each
            // names what that door sends: a plain uuid, json, jsonb, varchar(n) or named enum column its type, an expression
            // over one its Arrow type's, a cast to uuid uuid. An inline `ENUM('x', 'y')` column has no type of its own: text.
            use futures::TryStreamExt;
            run("INSERT INTO held VALUES (2, '0f0e5a1c-0000-4000-8000-000000000001', '[]', '[]', 'xyz', '10.0.0.2', 'sad', 'y', 'q')").await.unwrap();
            const MARKED: &str = "SELECT u, j, b, plain, upper(u) AS up, CAST(lower(u) AS UUID) AS cu, v, m, coalesce(u, u) AS co, e, upper(v) AS uv, coalesce(v, 'x') AS cv FROM held ORDER BY id";
            let want = ["uuid", "json", "jsonb", "text", "text", "uuid", "character varying(3)", "mood", "uuid", "text", "text", "text"];
            let asked = |how: crate::statement::How<'static>, takes: crate::answer::Takes<'static>| {
                let (app, node) = (&app, node.clone());
                async move {
                    let req = crate::routines::Request { sql: MARKED.into(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    crate::statement::run(app, req, how, who, takes).await.unwrap_or_else(|e| panic!("{MARKED}: {e:#}")).expect("an answer")
                }
            };
            let body = |a: crate::answer::Answer| async move { serde_json::from_slice::<serde_json::Value>(&a.encoded().try_collect::<Vec<bytes::Bytes>>().await.unwrap().concat()).unwrap() };
            let names = |v: &serde_json::Value, key: &str| -> Vec<String> { v["columns"].as_array().unwrap().iter().map(|c| c[key].as_str().unwrap().to_string()).collect() };
            let typed = body(asked(crate::statement::How::NONE, crate::answer::Takes::Format { format: Some("typed"), rows: Some(1) }).await).await;
            assert_eq!(names(&typed, "sql"), want, "?format=typed: {typed}");
            // (a text no pass of the front's changes keeps no tree there: the plan's own parse of it is traced)
            let plain_text = crate::routines::Request { sql: "SELECT coalesce(u, u) AS co, plain FROM held".into(), ..Default::default() };
            let who = crate::routines::Who::signed(node.clone(), node.role, false);
            let typed_plain = body(crate::statement::run(&app, plain_text, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("typed"), rows: Some(1) }).await.unwrap().expect("an answer")).await;
            assert_eq!(names(&typed_plain, "sql"), ["uuid", "text"], "a text the front leaves as it is: {typed_plain}");
            let agent = body(asked(crate::statement::How::NONE, crate::answer::Takes::Format { format: Some("agent"), rows: None }).await).await;
            assert_eq!(names(&agent, "type"), want, "?format=agent: {agent}");
            let rows = crate::statement::whole(Some(asked(crate::statement::How { types: true, ..crate::statement::How::NONE }, crate::answer::Takes::Rows).await)).await.unwrap().rows;
            let mcp: Vec<String> = rows[0].schema().fields().iter().map(|f| crate::type_names::of_field(f)).collect();
            assert_eq!(mcp, want, "MCP's rows");
            // (a later page of a kept typed answer is written from the rows kept, which are these marked ones: `pages::keep`)
            let page = crate::answer::typed(&rows[..], 1, &|_| None).map(|b| names(&serde_json::from_slice(&b).unwrap(), "sql")).unwrap();
            assert_eq!(page, want, "a page written from the kept rows");
            let plain = crate::statement::whole(Some(asked(crate::statement::How::NONE, crate::answer::Takes::Rows).await)).await.unwrap().rows;
            // (rows no header names aren't traced: a plain column keeps the scan's own mark (`TableMeta::read_schema`), a cast to
            // uuid its cast's, and a function's answer none, which only the trace names: `co`)
            let marks: Vec<(String, Option<&str>)> = plain[0].schema().fields().iter().map(|f| (f.name().clone(), crate::column_types::of(f).map(|t| t.name))).collect();
            assert_eq!(marks.iter().map(|(_, t)| t.unwrap_or("")).collect::<Vec<_>>(), ["uuid", "json", "jsonb", "", "", "uuid", "", "", "", "", "", ""], "rows no header names: not traced: {marks:?}");
            // (the Postgres door's own marks for the same text, `pg_types::columns`, name the same)
            let pg = crate::pg_types::typed(&plain[0].schema(), &crate::pg_types::columns(&app.lake, MARKED, scope).await);
            assert_eq!(pg.fields().iter().map(|f| crate::type_names::of_field(f)).collect::<Vec<_>>(), want, "as the Postgres door marks them");
        })
        .await;
    }

    /// The Postgres door's information_schema lists every row the SQL door's (DataFusion's) lists, for a lake with one of each
    /// thing a listing names: a table, a view, a materialized view, an external table, a table renamed, a schema, a session's
    /// temporary table and another database (attached as it was at a moment), whose tables, views, columns and schemas it
    /// lists under its name (type names D2a, L1 12-09). The rows it leaves out are the SQL door's doubles of that database, as
    /// a schema of this one, which the console never showed. It lists information_schema's own tables too, and says a
    /// column in Postgres's words. Both doors' rows are printed (`PARITY_DIFF`). Since D2b the SQL door answers the Postgres
    /// door's rows, and DataFusion's are read from a session directly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn information_schema_rows_of_both_doors() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let scope = &node.scope;
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move {
                    let done = async {
                        let text = crate::routines::expand_front(&app.lake, &sql, &node.scope).await?.text;
                        let stmt = crate::write::parse(&text).ok_or_else(|| anyhow::anyhow!("not a statement"))?;
                        crate::write::on_node(app, stmt, None, node).await
                    };
                    if let Err(e) = done.await {
                        eprintln!("PARITY_DIFF setup failed: {sql}: {e:#}"); // (the rest still runs: one build shows every difference)
                    }
                }
            };
            let dir = std::env::temp_dir().join(format!("pondra-parity-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&dir).unwrap();
            let csv = dir.join("e.csv");
            std::fs::write(&csv, "a,b\n1,x\n").unwrap();
            run("CREATE TYPE mood AS ENUM ('sad', 'ok')".into()).await;
            run("CREATE TABLE t (id INT NOT NULL, u UUID, v VARCHAR(3), m mood, l BIGINT[], d DECIMAL(10, 2), ts TIMESTAMP)".into()).await;
            run("INSERT INTO t VALUES (1, '0f0e5a1c-0000-4000-8000-000000000000', 'abc', 'ok', [1], 1.5, TIMESTAMP '2026-01-01 00:00:00')".into()).await;
            run("CREATE VIEW v AS SELECT id, v FROM t".into()).await;
            run("CREATE MATERIALIZED VIEW mv AS SELECT id, count(*) AS n FROM t GROUP BY id".into()).await;
            crate::ext::scope(true, run(format!("CREATE EXTERNAL TABLE ext STORED AS CSV LOCATION '{}' OPTIONS ('format.has_header' 'true')", csv.display()))).await; // (the node's owner: a path on its disk)
            run("CREATE SCHEMA s".into()).await;
            run("CREATE TABLE s.old (a BIGINT)".into()).await;
            run("ALTER TABLE s.old RENAME TO renamed".into()).await;
            let at = app.lake.visible();
            run(format!("ATTACH memory AS back AT (VERSION => {at})")).await;
            if let Err(e) = in_session(&app, "s1", "CREATE TEMP TABLE tmp (a INT)").await {
                eprintln!("PARITY_DIFF setup failed: {e:#}");
            }
            let shown = |b: &anyhow::Result<Vec<datafusion::arrow::array::RecordBatch>>| match b {
                Ok(b) => datafusion::arrow::util::pretty::pretty_format_batches(b).unwrap().to_string(),
                Err(e) => format!("ERROR {e:#}"),
            };
            let rows = |b: &anyhow::Result<Vec<datafusion::arrow::array::RecordBatch>>| -> std::collections::BTreeSet<Vec<String>> {
                let b = b.as_ref().unwrap_or_else(|e| panic!("{e:#}"));
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, i).unwrap()).collect())).collect()
            };
            let session = || crate::temp::named(&app.lake, Some("s1".into()));
            let both = |sql: &'static str| {
                let (app, session, rows) = (&app, &session, &rows);
                async move {
                    // (DataFusion's own, as the SQL door answered before D2b, and as a session's listing still reads it)
                    let datafusion = async { crate::engine::collect(crate::engine::sql(&crate::query::session_for(&app.lake, sql, "", None, scope).await?, sql).await?).await };
                    let old = crate::ext::scope(true, crate::temp::SESSION.scope(session(), datafusion)).await;
                    let new = crate::ext::scope(true, crate::temp::SESSION.scope(session(), crate::pg_catalog::over_http(&app.lake, sql, scope))).await;
                    eprintln!("PARITY_DIFF === {sql}\n--- DataFusion's (the SQL door's before D2b)\n{}\n--- the Postgres door's\n{}\n", shown(&old), shown(&new));
                    // (D2b: the SQL door's is the Postgres door's, row for row)
                    let door = crate::ext::scope(true, crate::temp::SESSION.scope(session(), app.query(sql, Some("0"), scope))).await;
                    assert_eq!(rows(&door), rows(&new), "{sql}: the SQL door's information_schema is the Postgres door's");
                    (old, new)
                }
            };
            let home = crate::ddl::lake_name(&app.lake);
            let (schemata, new_schemata) = both("SELECT catalog_name, schema_name FROM information_schema.schemata").await;
            let (schemata, new_schemata) = (rows(&schemata), rows(&new_schemata));
            // Every row the SQL door lists today is the Postgres door's too, but a database attached listed again as a schema of
            // this one (`memory.back.t`; its own name lists it, `back.public.t`): exactly the rows the console's Data tree never
            // showed, which leaves out a schema named as a catalog is (`console.js`, `catalog()`)
            let catalogs: std::collections::BTreeSet<&String> = schemata.iter().map(|r| &r[0]).collect();
            let kept = |old: &std::collections::BTreeSet<Vec<String>>, new: &std::collections::BTreeSet<Vec<String>>, what: &str| {
                let gone: std::collections::BTreeSet<&Vec<String>> = old.difference(new).collect();
                let doubled: std::collections::BTreeSet<&Vec<String>> = old.iter().filter(|r| catalogs.contains(&r[1])).collect();
                assert_eq!(gone, doubled, "{what}: the rows the SQL door lists and the Postgres door doesn't, and those the console hid");
                doubled.len()
            };
            assert_eq!(kept(&schemata, &new_schemata, "schemata"), 1, "memory.back");
            let (old, new) = both("SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables").await;
            let (old, new) = (rows(&old), rows(&new));
            assert_eq!(kept(&old, &new, "tables"), 2, "memory.back.t and memory.back.v");
            let view = |r: &Vec<String>| old.contains(&[r.as_slice(), &["VIEW".to_string()]].concat()); // (DataFusion's views lists its tables too)
            for (c, sc, t, k) in [(home.as_str(), "pg_temp_1", "tmp", "BASE TABLE"), ("back", "information_schema", "columns", "VIEW"), (home.as_str(), "information_schema", "table_constraints", "VIEW")] {
                assert!(new.contains(&vec![c.to_string(), sc.to_string(), t.to_string(), k.to_string()]), "tables: {c}.{sc}.{t} {k}");
            }
            assert!(!new.iter().any(|r| catalogs.contains(&r[1])), "an attached database is listed by its own name alone");
            let (old, new) = both("SELECT table_catalog, table_schema, table_name, column_name FROM information_schema.columns").await;
            kept(&rows(&old), &rows(&new), "columns");
            let (views, new_views) = both("SELECT table_catalog, table_schema, table_name FROM information_schema.views").await;
            kept(&rows(&views).into_iter().filter(view).collect(), &rows(&new_views), "views");
            // (and in Postgres's words: a column's place from 1, NOT NULL as NO, a declared type, a view's definition; the same in
            // a database attached, read from its own catalog as this one is: L1's review of D2a)
            let (_, new) = both("SELECT table_catalog, column_name, ordinal_position, is_nullable, data_type, udt_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 't' AND column_name IN ('id', 'u', 'm') ORDER BY 1, 3").await;
            let h = home.as_str();
            let want = [[h, "id", "1", "NO", "integer", "int4"], [h, "u", "2", "YES", "uuid", "uuid"], [h, "m", "4", "YES", "USER-DEFINED", "mood"], ["back", "id", "1", "NO", "integer", "int4"], ["back", "u", "2", "YES", "uuid", "uuid"], ["back", "m", "4", "YES", "USER-DEFINED", "mood"]];
            assert_eq!(rows(&new), want.iter().map(|r| r.iter().map(|x| x.to_string()).collect()).collect(), "columns, in Postgres's words");
            // (SHOW ALL TABLES: a table's columns in their places, by their one names, as DESCRIBE names them: `pondra.parts`, D2b)
            let all = crate::routines::show("SHOW ALL TABLES").expect("the front's"); // (a door's front says it so: `host::own`)
            let all = crate::temp::SESSION.scope(session(), app.query(&all, Some("0"), scope)).await;
            let t = ["id", "u", "v", "m", "l", "d", "ts"].join(", ");
            let types = ["integer", "uuid", "character varying(3)", "mood", "bigint[]", "numeric(10,2)", "timestamp without time zone"].join(", ");
            let row: Vec<String> = [h, "public", "t", &format!("[{t}]"), &format!("[{types}]"), "false"].iter().map(|x| x.to_string()).collect();
            assert!(rows(&all).contains(&row), "SHOW ALL TABLES: {}", shown(&all));
            let _ = both("SELECT * FROM information_schema.views WHERE table_name = 'v'").await; // (printed: the columns each door has)
            let _ = both("SELECT * FROM information_schema.columns WHERE table_name = 't' AND column_name = 'd'").await;
            let _ = both("SELECT * FROM information_schema.tables WHERE table_name = 't'").await;
            std::fs::remove_dir_all(&dir).ok();
        })
        .await;
    }

    /// Step 8 R: every function a statement may call, the lake's own and the session's others, comes from one listing at both
    /// doors. The SQL door's `information_schema.routines` and `parameters` are the Postgres door's; every name DataFusion's
    /// own listing has is still listed (under `pg_catalog`, by Postgres's type names); the lake's SQL function, table macro
    /// and procedure are listed at the SQL door too; and `SHOW FUNCTIONS` reads the one listing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn routines_of_both_doors() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let scope = &node.scope;
            for sql in ["CREATE FUNCTION twice(x BIGINT) RETURNS BIGINT RETURN x * 2", "CREATE MACRO tm(n) AS TABLE SELECT n AS x", "CREATE PROCEDURE noop() AS BEGIN SELECT 1; END"] {
                let text = crate::routines::expand_front(&app.lake, sql, scope).await.unwrap().text;
                crate::write::on_node(&app, crate::write::parse(&text).expect("a statement"), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let rows = |b: anyhow::Result<Vec<datafusion::arrow::array::RecordBatch>>| -> std::collections::BTreeSet<Vec<String>> {
                let b = b.unwrap_or_else(|e| panic!("{e:#}"));
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, i).unwrap()).collect())).collect()
            };
            let app = &app;
            let rows = &rows;
            let datafusion = |sql: &'static str| async move { crate::engine::collect(crate::engine::sql(&crate::query::session_for(&app.lake, sql, "", None, scope).await?, sql).await?).await };
            let both = |sql: &'static str| async move {
                let (door, pg) = (rows(app.query(sql, Some("0"), scope).await), rows(crate::pg_catalog::over_http(&app.lake, sql, scope).await));
                assert_eq!(door, pg, "{sql}: the SQL door's is the Postgres door's");
                door
            };
            let routines = both("SELECT routine_schema, routine_name, routine_type, data_type, function_type, is_deterministic FROM information_schema.routines").await;
            let parameters = both("SELECT specific_schema, specific_name, ordinal_position, parameter_mode, is_result, parameter_name, data_type, rid FROM information_schema.parameters").await;
            // (none lost: every name DataFusion's own listing has)
            let theirs = rows(datafusion("SELECT DISTINCT routine_name FROM information_schema.routines").await);
            let ours: std::collections::BTreeSet<&String> = routines.iter().map(|r| &r[1]).collect();
            let lost: Vec<&Vec<String>> = theirs.iter().filter(|r| !ours.contains(&r[0])).collect();
            assert!(lost.is_empty(), "names DataFusion lists and the one listing doesn't: {lost:?}");
            assert!(theirs.len() > 300, "the session's every function: {}", theirs.len());
            let has = |r: &[&str]| routines.contains(&r.iter().map(|s| s.to_string()).collect::<Vec<_>>());
            assert!(has(&["public", "twice", "FUNCTION", "bigint", "SCALAR", "NO"]), "the lake's SQL function, at the SQL door too");
            assert!(has(&["public", "tm", "FUNCTION", "record", "TABLE", "NO"]), "its table macro");
            assert!(has(&["public", "noop", "PROCEDURE", "", "", "NO"]), "its procedure");
            let builtin = |name: &str| routines.iter().filter(|r| r[0] == "pg_catalog" && r[1] == name).cloned().collect::<Vec<_>>();
            eprintln!("ROUTINES character_length {:?} abs {:?} upper {:?} array_agg {:?}", builtin("character_length"), builtin("abs"), builtin("upper"), builtin("array_agg"));
            assert!(builtin("character_length").iter().any(|r| r[2] == "FUNCTION" && r[4] == "SCALAR"), "a built-in: {:?}", builtin("character_length"));
            assert_eq!(builtin("upper").iter().map(|r| r[3].as_str()).collect::<Vec<_>>(), ["text"], "DataFusion's String: text");
            for t in ["integer", "bigint", "text", "boolean", "double precision", "numeric", "date", "timestamp without time zone", "timestamp with time zone", "interval", "ARRAY"] {
                assert!(routines.iter().any(|r| r[0] == "pg_catalog" && r[3] == t), "a built-in returning {t}, by Postgres's name");
            }
            for (name, kind) in [("sum", "AGGREGATE"), ("row_number", "WINDOW"), ("generate_series", "TABLE")] {
                assert!(routines.iter().any(|r| r[0] == "pg_catalog" && r[1] == name && r[4] == kind), "{name}: {kind}");
            }
            // (Postgres's type names, not Arrow's or DataFusion's: lowercase words, or ARRAY)
            let said: std::collections::BTreeSet<&String> = routines.iter().map(|r| &r[3]).chain(parameters.iter().map(|r| &r[6])).filter(|t| !t.is_empty()).collect();
            eprintln!("ROUTINES types {said:?}");
            let odd: Vec<&&String> = said.iter().filter(|t| t.as_str() != "ARRAY" && t.chars().any(|c| c.is_ascii_uppercase())).collect();
            assert!(odd.is_empty(), "types not by Postgres's names: {odd:?}");
            let twice: Vec<&Vec<String>> = parameters.iter().filter(|r| r[1].starts_with("twice_")).collect();
            assert_eq!(twice.iter().map(|r| r[2..].join(" ")).collect::<Vec<_>>(), ["1 IN NO x bigint 0", "1 OUT YES  bigint 0"], "its argument, then its result");
            // (SHOW FUNCTIONS: every name DataFusion's own lists, and the lake's functions; not its procedure)
            let shown_by = |sql: &'static str| async move { rows(app.query(&crate::routines::show(sql).expect("the front's"), Some("0"), scope).await) }; // (a door's front says it so: `host::own`)
            let shown = shown_by("SHOW FUNCTIONS").await;
            let shown_names: std::collections::BTreeSet<&String> = shown.iter().map(|r| &r[0]).collect();
            let before = rows(datafusion("SHOW FUNCTIONS").await);
            let lost: Vec<&String> = before.iter().map(|r| &r[0]).filter(|n| !shown_names.contains(n)).collect();
            assert!(lost.is_empty(), "SHOW FUNCTIONS no longer names {lost:?}");
            assert!(shown_names.contains(&"tm".to_string()) && !shown_names.contains(&"noop".to_string()), "the lake's table macro, not its procedure");
            let one = shown_by("SHOW FUNCTIONS LIKE 'twi%'").await;
            assert_eq!(one.into_iter().collect::<Vec<_>>(), vec![vec!["twice", "bigint", "[x]", "[bigint]", "SCALAR", "", ""].into_iter().map(String::from).collect::<Vec<_>>()]);
            // (the built-ins are kept for the lake (`pg_catalog::Listed`), its own functions read fresh: one made since is listed once)
            let sql = "CREATE FUNCTION thrice(x BIGINT) RETURNS BIGINT RETURN x * 3";
            let text = crate::routines::expand_front(&app.lake, sql, scope).await.unwrap().text;
            crate::write::on_node(app, crate::write::parse(&text).expect("a statement"), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            let again = both("SELECT routine_schema, routine_name, routine_type, data_type, function_type, is_deterministic FROM information_schema.routines").await;
            assert_eq!(again.len(), routines.len() + 1, "the same listing, and thrice");
            assert!(again.contains(&["public", "thrice", "FUNCTION", "bigint", "SCALAR", "NO"].map(String::from).to_vec()), "a function made after the built-ins were kept");
        })
        .await;
    }

    /// Step 8 R3: `pg_proc` lists the built-ins too, as `information_schema.routines` does: under `pg_catalog`, one row a
    /// signature, by kind (psql's `\dfS`, a tool's function tree, JDBC's `getFunctions`). Every name DataFusion's own listing
    /// has; the lake's own once each; the type functions a driver joins a type's `typreceive` on (Npgsql's) once each; and
    /// `\dfS`'s result and arguments for a built-in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pg_proc_lists_the_built_ins() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let scope = &node.scope;
            for sql in ["CREATE FUNCTION twice(x BIGINT) RETURNS BIGINT RETURN x * 2", "CREATE PROCEDURE noop() AS BEGIN SELECT 1; END"] {
                let text = crate::routines::expand_front(&app.lake, sql, scope).await.unwrap().text;
                crate::write::on_node(&app, crate::write::parse(&text).expect("a statement"), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let rows = |b: anyhow::Result<Vec<datafusion::arrow::array::RecordBatch>>| -> Vec<Vec<String>> {
                let b = b.unwrap_or_else(|e| panic!("{e:#}"));
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, i).unwrap()).collect())).collect()
            };
            let (app, rows) = (&app, &rows);
            let pg = |sql: &'static str| async move { rows(crate::pg_catalog::over_http(&app.lake, sql, scope).await) };
            let procs = pg("SELECT n.nspname, p.proname, p.prokind, p.proretset, p.provolatile, p.prorettype, p.pronargs, p.proargtypes, p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace").await;
            let of = |name: &str| procs.iter().filter(|r| r[1] == name).collect::<Vec<_>>();
            // (none lost: every name DataFusion's own listing has, under pg_catalog)
            let theirs = rows(async { crate::engine::collect(crate::engine::sql(&crate::query::session_for(&app.lake, "SELECT DISTINCT routine_name FROM information_schema.routines", "", None, scope).await?, "SELECT DISTINCT routine_name FROM information_schema.routines").await?).await }.await);
            assert!(theirs.len() > 300, "the session's every function: {}", theirs.len());
            let lost: Vec<&Vec<String>> = theirs.iter().filter(|r| !procs.iter().any(|p| p[0] == "pg_catalog" && p[1] == r[0])).collect();
            assert!(lost.is_empty(), "names DataFusion lists and pg_proc doesn't: {lost:?}");
            let oids: std::collections::BTreeSet<&String> = procs.iter().map(|r| &r[8]).collect();
            assert_eq!(oids.len(), procs.len(), "one oid a row");
            let mut signatures = std::collections::BTreeMap::new();
            procs.iter().for_each(|r| signatures.entry([&r[1], &r[2], &r[7]]).or_insert_with(Vec::new).push(r));
            let twice: Vec<_> = signatures.values().filter(|rows| rows.len() > 1).collect();
            assert!(twice.is_empty(), "one row a name, kind and argument types, as Postgres keeps one: {twice:?}");
            eprintln!("PG_PROC abs {:?} upper {:?} sum {:?}", of("abs"), of("upper"), of("sum"));
            assert!(of("abs").iter().all(|r| r[0] == "pg_catalog" && r[2] == "f"), "{:?}", of("abs"));
            assert!(!of("sum").is_empty() && of("sum").iter().all(|r| r[2] == "a"), "an aggregate: {:?}", of("sum"));
            assert!(!of("row_number").is_empty() && of("row_number").iter().all(|r| r[2] == "w"), "a window function: {:?}", of("row_number"));
            assert!(of("generate_series").iter().any(|r| r[3] == "true" && r[5] == "2249"), "a table function returns a set of records: {:?}", of("generate_series"));
            assert!(of("upper").iter().any(|r| r[5] == "25" && r[6] == "1" && r[7] == "25" && r[4] == "i"), "upper(text) returns text: {:?}", of("upper"));
            assert!(of("random").iter().all(|r| r[4] == "v"), "random is volatile: {:?}", of("random"));
            // (the lake's own, once each: its row, not a built-in's)
            assert_eq!(of("twice").iter().map(|r| [r[0].as_str(), r[2].as_str(), r[5].as_str()]).collect::<Vec<_>>(), [["public", "f", "20"]]);
            assert_eq!(of("noop").iter().map(|r| [r[0].as_str(), r[2].as_str()]).collect::<Vec<_>>(), [["public", "p"]]);
            // (a type's receive function, once: Npgsql joins pg_type to pg_proc on it, `pg::pg_said`)
            let joined = pg("SELECT count(*) FROM pg_type t LEFT JOIN pg_proc p ON p.proname = t.typreceive").await;
            assert_eq!(joined, pg("SELECT count(*) FROM pg_type").await, "a type joins one function");
            // (psql's `\dfS`, as psql 16 asks it)
            let dfs = pg("SELECT n.nspname as \"Schema\", p.proname as \"Name\", pg_catalog.pg_get_function_result(p.oid) as \"Result data type\", pg_catalog.pg_get_function_arguments(p.oid) as \"Argument data types\", CASE p.prokind WHEN 'a' THEN 'agg' WHEN 'w' THEN 'window' WHEN 'p' THEN 'proc' ELSE 'func' END as \"Type\" FROM pg_catalog.pg_proc p LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace WHERE pg_catalog.pg_function_is_visible(p.oid) ORDER BY 1, 2, 4").await;
            let shown = |name: &str| dfs.iter().filter(|r| r[1] == name).map(|r| r[2..].join(" | ")).collect::<Vec<_>>();
            eprintln!("DFS upper {:?} sum {:?} generate_series {:?} twice {:?}", shown("upper"), shown("sum"), shown("generate_series"), shown("twice"));
            assert!(shown("upper").iter().any(|r| r.starts_with("text | ") && r.ends_with("text | func")), "{:?}", shown("upper"));
            assert!(shown("sum").iter().all(|r| r.ends_with("| agg")) && !shown("sum").is_empty(), "{:?}", shown("sum"));
            assert!(shown("generate_series").iter().all(|r| r.starts_with("SETOF record |")), "{:?}", shown("generate_series"));
            assert_eq!(shown("twice").iter().map(|r| r.to_lowercase()).collect::<Vec<_>>(), ["bigint | x bigint | func"]);
        })
        .await;
    }

    /// A caller granted some of a table's columns (L1's check on D2b): `pondra.parts`, `information_schema.columns` (the SQL
    /// door's is the Postgres door's) and SHOW ALL TABLES name those columns alone, placed 1, 2, … among them, and name neither
    /// the column it may not read nor a table it has no grant on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_column_the_caller_may_not_read_is_in_no_listing() {
        use crate::users::{Access, Grant, On};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE t (id BIGINT, secret VARCHAR, v VARCHAR(3))", "CREATE TABLE other (x BIGINT)"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let ann = crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec!["id".into(), "v".into()], rows: None }])));
            let ask = |sql: String| {
                let (app, ann) = (&app, &ann);
                async move {
                    let b = app.query(&sql, Some("0"), ann).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, i).unwrap()).collect::<Vec<_>>())).collect::<Vec<_>>()
                }
            };
            let want = |rows: &[&[&str]]| rows.iter().map(|r| r.iter().map(|x| x.to_string()).collect::<Vec<_>>()).collect::<Vec<_>>();
            let parts = ask("SELECT object, name, position, type FROM pondra.parts WHERE kind = 'column' AND object IN ('t', 'other') ORDER BY object, position".into()).await;
            assert_eq!(parts, want(&[&["t", "id", "1", "bigint"], &["t", "v", "2", "character varying(3)"]]), "pondra.parts");
            let columns = ask("SELECT table_name, column_name, ordinal_position FROM information_schema.columns WHERE table_name IN ('t', 'other') ORDER BY 1, 3".into()).await;
            assert_eq!(columns, want(&[&["t", "id", "1"], &["t", "v", "2"]]), "information_schema.columns");
            let all = ask(crate::routines::show("SHOW ALL TABLES").expect("the front's")).await;
            let listed: Vec<(&str, &str, &str)> = all.iter().filter(|r| r[2] == "t" || r[2] == "other").map(|r| (r[2].as_str(), r[3].as_str(), r[4].as_str())).collect();
            assert_eq!(listed, [("t", "[id, v]", "[bigint, character varying(3)]")], "SHOW ALL TABLES");
            assert!(!format!("{parts:?}{columns:?}{all:?}").contains("secret"), "the column it may not read is named nowhere");
        })
        .await;
    }

    /// V4 of the views design (his yes 12-02): a view read AT (…) is its query as it is now, each table and view in it read
    /// at the one moment, worked out once: as of each commit and as of its time, the rows its query gives written with
    /// each table AT (…), through a view over a view, a join, an update, a delete and a tiering. A table's own AT in a
    /// view wins; a view of files is refused by name.
    #[tokio::test]
    async fn a_view_is_read_at_a_moment_as_its_tables_were() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let text = crate::routines::expand_front(&app.lake, &sql, &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).text; // (`t AT (…)` in a view's query)
                    let stmt = crate::write::parse(&text).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    tokio::time::sleep(std::time::Duration::from_millis(3)).await; // (each commit its own millisecond: AT TIMESTAMP below)
                }
            };
            let query = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move { app.query_front(&crate::routines::expand_front(&app.lake, &sql, &scope).await?, &[], Some("0"), &scope).await }
            };
            let rows = |sql: String| {
                let query = &query;
                async move {
                    let b = query(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE a (id BIGINT, v BIGINT)".into()).await;
            run("CREATE TABLE b (id BIGINT, w BIGINT)".into()).await;
            run("CREATE VIEW ab AS SELECT a.id, a.v, b.w FROM a JOIN b ON a.id = b.id".into()).await;
            run("CREATE VIEW top AS SELECT id, v + w AS s FROM ab WHERE v > 0".into()).await;
            let mut seen = vec![]; // (each commit, and a time after it and before the next)
            for sql in ["INSERT INTO a VALUES (1, 10), (2, 20)", "INSERT INTO b VALUES (1, 100), (2, 200)", "UPDATE a SET v = 11 WHERE id = 1", "tier",
                "INSERT INTO a VALUES (3, 30)", "INSERT INTO b VALUES (3, 300)", "DELETE FROM b WHERE id = 2", "UPDATE b SET w = 101 WHERE id = 1"] {
                match sql {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => run(sql.into()).await,
                }
                seen.push((lake.visible(), crate::log::now_ms()));
                tokio::time::sleep(std::time::Duration::from_millis(3)).await;
            }
            let written = |at: &str| format!("SELECT a.id, a.v + b.w AS s FROM a AT ({at}) AS a JOIN b AT ({at}) AS b ON a.id = b.id WHERE a.v > 0 ORDER BY id");
            for (v, ms) in &seen {
                let want = rows(written(&format!("VERSION => {v}"))).await;
                assert_eq!(rows(format!("SELECT id, s FROM top AT (VERSION => {v}) ORDER BY id")).await, want, "as of version {v}");
                assert_eq!(rows(format!("SELECT id, s FROM top AT (TIMESTAMP => to_timestamp_millis({ms})) ORDER BY id")).await, want, "as of the time after version {v}");
            }
            let (first, last) = (seen[1].0, seen.last().unwrap().0);
            assert_ne!(rows(written(&format!("VERSION => {first}"))).await, rows(written(&format!("VERSION => {last}"))).await, "the rows moved");
            // (a table's own AT wins: b as of its second commit, a as of the view's)
            run(format!("CREATE VIEW held AS SELECT a.id, a.v, b.w FROM a JOIN b AT (VERSION => {first}) AS b ON a.id = b.id")).await;
            let held = |at: &str| format!("SELECT a.id, a.v, b.w FROM a AT ({at}) AS a JOIN b AT (VERSION => {first}) AS b ON a.id = b.id ORDER BY id");
            assert_eq!(rows(format!("SELECT * FROM held AT (VERSION => {}) ORDER BY id", seen[2].0)).await, rows(held(&format!("VERSION => {}", seen[2].0))).await);
            assert_eq!(rows(format!("SELECT * FROM held AT (VERSION => {last}) ORDER BY id")).await, rows(held(&format!("VERSION => {last}"))).await);
            // (both the view and its table's own AT, in one query: each by a name of its own)
            let both = |h: &str| format!("SELECT h.id, h.w, b.w AS now_w FROM {h} AS h JOIN b AT (VERSION => {last}) AS b ON h.id = b.id ORDER BY h.id");
            let inline = format!("({})", held(&format!("VERSION => {last}")).replace(" ORDER BY id", ""));
            assert_eq!(rows(both(&format!("held AT (VERSION => {last})"))).await, rows(both(&inline)).await, "the view's table and the query's own, each read");
            // (a view over a view the reader names too, in one query: each read once, at its own moment)
            let twice = format!("SELECT t.id, t.s, x.s AS then FROM top AS t JOIN top AT (VERSION => {first}) AS x ON t.id = x.id ORDER BY t.id");
            let then = format!("({})", written(&format!("VERSION => {first}")).replace(" ORDER BY id", ""));
            assert_eq!(rows(twice).await, rows(format!("SELECT t.id, t.s, x.s AS then FROM top AS t JOIN {then} AS x ON t.id = x.id ORDER BY t.id")).await);
            // (V4 piece 2: a subquery and a CTE read AT (…) as their tables were then, a view in one too)
            let joined = "SELECT a.id, a.v + b.w AS s FROM a JOIN b ON a.id = b.id WHERE a.v > 0";
            for (v, ms) in &seen {
                let want = rows(written(&format!("VERSION => {v}"))).await;
                assert_eq!(rows(format!("SELECT id, s FROM ({joined}) AT (VERSION => {v}) AS q ORDER BY id")).await, want, "a subquery as of version {v}");
                let then = format!("({})", written(&format!("VERSION => {v}")).replace(" ORDER BY id", ""));
                let now = |q: &str| format!("SELECT q.id, q.s, b.w FROM b JOIN {q} AS q ON b.id = q.id ORDER BY q.id");
                assert_eq!(rows(now(&format!("({joined}) AT (TIMESTAMP => to_timestamp_millis({ms}))"))).await, rows(now(&then)).await, "joined to a table as it is, by the time after version {v}");
                let cte = format!("WITH j AS (SELECT a.id, a.v, b.w FROM a JOIN b ON a.id = b.id), q AS (SELECT id, v + w AS s FROM j WHERE v > 0) SELECT id, s FROM q AT (VERSION => {v}) ORDER BY id");
                assert_eq!(rows(cte).await, want, "a CTE, and the CTE it reads, as of version {v}");
                let around = format!("WITH j AS (SELECT a.id, a.v, b.w FROM a JOIN b ON a.id = b.id) SELECT id, s FROM (SELECT id, v + w AS s FROM j WHERE v > 0) AT (VERSION => {v}) AS q ORDER BY id");
                assert_eq!(rows(around).await, want, "a subquery reading the query's CTE, as of version {v}");
                assert_eq!(rows(format!("SELECT id, s FROM (SELECT * FROM top) AT (VERSION => {v}) AS q ORDER BY id")).await, want, "a view in a subquery as of version {v}");
                // (a door's wrap of a statement for its version, `SELECT * FROM (<q>) AT (…) AS q`: an ORDER BY with a LIMIT holds, its
                // rows and their order; a bare ORDER BY in a derived table isn't kept, AT or not: DataFusion's
                // `sql_parser.enable_subquery_sort_elimination`)
                let then = written(&format!("VERSION => {v}")).replace("ORDER BY id", "ORDER BY id DESC LIMIT 2");
                assert_eq!(rows(format!("SELECT * FROM ({joined} ORDER BY id DESC LIMIT 2) AT (VERSION => {v}) AS q")).await, rows(then).await, "a LIMIT in a subquery as of version {v}");
            }
            // (a table's own AT in one wins, and a view's own AT; a CTE named as a table reads the table in its own query)
            let own = format!("SELECT * FROM (SELECT a.id, a.v, b.w FROM a JOIN b AT (VERSION => {first}) AS b ON a.id = b.id) AT (VERSION => {last}) AS q ORDER BY id");
            assert_eq!(rows(own).await, rows(held(&format!("VERSION => {last}"))).await);
            let views = format!("SELECT * FROM (SELECT * FROM held AT (VERSION => {})) AT (VERSION => {last}) AS q ORDER BY id", seen[2].0);
            assert_eq!(rows(views).await, rows(held(&format!("VERSION => {}", seen[2].0))).await, "the view's own moment");
            let shadow = format!("WITH a AS (SELECT * FROM a AT (VERSION => {first})) SELECT id, v FROM a AT (VERSION => {last}) ORDER BY id");
            assert_eq!(rows(shadow).await, rows(format!("SELECT id, v FROM a AT (VERSION => {first}) ORDER BY id")).await);
            // (the subquery and one of its tables read by the query too, in one query: each by a name of its own)
            let both = format!("SELECT q.id, q.s, a.v FROM ({joined}) AT (VERSION => {first}) AS q JOIN a AT (VERSION => {first}) AS a ON q.id = a.id ORDER BY q.id");
            let inline = format!("SELECT q.id, q.s, a.v FROM ({}) AS q JOIN a AT (VERSION => {first}) AS a ON q.id = a.id ORDER BY q.id", written(&format!("VERSION => {first}")).replace(" ORDER BY id", ""));
            assert_eq!(rows(both).await, rows(inline).await);
            // (a query wrapped whole answers in its order, read at a moment or not, by a key it selects or one it doesn't, a
            // LIMIT in it or not: `wrap_order`, the doors' `SELECT * FROM (<q>) AT (…) AS q`)
            for tail in ["ORDER BY id DESC", "ORDER BY id DESC LIMIT 2", "ORDER BY a.v DESC, id"] {
                let then = written(&format!("VERSION => {first}")).replace("ORDER BY id", tail);
                assert_eq!(rows(format!("SELECT * FROM ({joined} {tail}) AT (VERSION => {first}) AS q")).await, rows(then).await, "{tail}, as of version {first}");
                assert_eq!(rows(format!("SELECT * FROM ({joined} {tail}) AS q")).await, rows(format!("{joined} {tail}")).await, "{tail}, as it is");
            }
            // (one its reader holds nothing on: none, as a plain read says)
            let e = query("SELECT * FROM nothing_here AT (VERSION => 1)".into()).await.unwrap_err().to_string();
            assert!(e.contains("no table nothing_here"), "{e}");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// M18a: a change under a GROUP BY view that can't subtract (a max, a min, a sum with no count) goes through, and works
    /// the groups it touches out again in its own commit, behind markers in the view's table. After each INSERT, UPDATE,
    /// DELETE, MERGE and tiering round (which folds the view's table, keeping its newest markers, or compacts it), the view
    /// == its query, and so does a rollup of it keeping a max too.
    #[tokio::test]
    async fn a_view_keeping_a_max_works_the_groups_a_change_touches_out_again() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE o (id BIGINT, k VARCHAR, g BIGINT, v BIGINT)".into()).await;
            run("CREATE MATERIALIZED VIEW hi AS SELECT k, g, max(v) AS m, min(v) AS l, sum(v) AS s FROM o GROUP BY k, g".into()).await;
            run("CREATE MATERIALIZED VIEW hi_k AS SELECT k, max(m) AS m, min(l) AS l, sum(s) AS s FROM hi GROUP BY k".into()).await;
            // (sums and counts, which subtract a change, but of a column that may be NULL: a group whose values all go has the
            // sum NULL, not 0, so it works its groups out again too: `TableMeta::null_sums`)
            let nulls = "SELECT k, count(*) AS n, count(v) AS nv, sum(v) AS s FROM o GROUP BY k";
            run(format!("CREATE MATERIALIZED VIEW nulls AS {nulls}")).await;
            // (a transaction's commit to a table a view follows takes the lake's whole lock, which sees the commits in flight
            // that a turn of it doesn't: the groups are worked out again from what the lake holds)
            assert!(crate::views::any_followed(&lake, &["o".to_string()]).await.unwrap() && crate::views::any_followed(&lake, &["hi".to_string()]).await.unwrap());
            assert!(!crate::views::any_followed(&lake, &["hi_k".to_string()]).await.unwrap(), "no view follows it");
            let query = |by: &str| format!("SELECT {by}, max(v) AS m, min(v) AS l, sum(v) AS s FROM o GROUP BY {by} ORDER BY {by}");
            for sql in ["INSERT INTO o VALUES (1, 'a', 1, 5), (2, 'a', 2, 9), (3, 'b', 1, 4), (4, 'c', 1, 7), (7, NULL, 1, 3)", "UPDATE o SET v = 1 WHERE id = 2", "tier",
                "DELETE FROM o WHERE id = 1", "INSERT INTO o VALUES (5, 'b', 1, 8), (8, 'a', 1, 0)", "UPDATE o SET v = v + 10 WHERE k IS NULL",
                "MERGE INTO o t USING (VALUES (3, 'b', 1, 0), (6, 'd', 2, 2)) AS s(id, k, g, v) ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.k, s.g, s.v)",
                "tier", "UPDATE o SET k = 'c' WHERE k = 'b'", "INSERT INTO o VALUES (9, 'c', 2, 100)", "DELETE FROM o WHERE k = 'd'", "tier", "tier", "DELETE FROM o WHERE v = 100", "UPDATE o SET v = NULL WHERE k = 'a'", "DELETE FROM o WHERE k = 'c' AND v > 7", "tier"] {
                match sql {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => run(sql.into()).await,
                }
                assert_eq!(rows("SELECT k, g, m, l, s FROM hi ORDER BY k, g".into()).await, rows(query("k, g")).await, "after {sql}");
                assert_eq!(rows("SELECT k, m, l, s FROM hi_k ORDER BY k".into()).await, rows(query("k")).await, "the rollup, after {sql}");
                assert_eq!(rows("SELECT k, n, nv, s FROM nulls ORDER BY k".into()).await, rows(format!("{nulls} ORDER BY k")).await, "the sums of NULLs, after {sql}");
            }
            assert!(lake.cat.meta(&crate::store::table_key("nulls")).await.unwrap().unwrap().null_sums);
            // (a sum of a column its table declares NOT NULL never reads NULL for a group with rows: it subtracts a change, also
            // through a filter and an expression of it, and the groups that lose every row go)
            run("CREATE TABLE p (id BIGINT, k VARCHAR, amount BIGINT NOT NULL, maybe BIGINT)".into()).await;
            let sums = "SELECT k, count(*) AS n, sum(amount) AS s, sum(amount * 2) AS d FROM p WHERE id > 0 GROUP BY k";
            run(format!("CREATE MATERIALIZED VIEW sums AS {sums}")).await;
            run("CREATE MATERIALIZED VIEW maybes AS SELECT k, sum(maybe) AS s FROM p GROUP BY k".into()).await;
            for sql in ["INSERT INTO p VALUES (1, 'a', 5, 1), (2, 'a', 9, NULL), (3, 'b', 4, 2)", "UPDATE p SET amount = 1 WHERE id = 2", "tier", "DELETE FROM p WHERE k = 'b'", "DELETE FROM p WHERE id = 1"] {
                match sql {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => run(sql.into()).await,
                }
                assert_eq!(rows("SELECT k, n, s, d FROM sums ORDER BY k".into()).await, rows(format!("{sums} ORDER BY k")).await, "the sums of a NOT NULL column, after {sql}");
            }
            let (sums, maybes) = (lake.cat.meta(&crate::store::table_key("sums")).await.unwrap().unwrap(), lake.cat.meta(&crate::store::table_key("maybes")).await.unwrap().unwrap());
            assert!(!sums.null_sums && maybes.null_sums, "NOT NULL: {}, nullable: {}", sums.null_sums, maybes.null_sums);
            // (12-10 audit H1: a DROP NOT NULL lets the column be NULL, so the views that sum it work the groups a change touches out
            // again from then on, a group whose values are all NULL summing NULL, not 0: at once, through a view of the table, and
            // in a transaction's commit; one that only counts still subtracts)
            run("CREATE VIEW pv AS SELECT k, amount AS a FROM p".into()).await;
            let via = "SELECT k, count(*) AS n, sum(a) AS s FROM pv GROUP BY k";
            run(format!("CREATE MATERIALIZED VIEW via AS {via}")).await;
            run("CREATE MATERIALIZED VIEW counted AS SELECT k, count(*) AS n FROM p GROUP BY k".into()).await;
            let null_sums = |name: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.meta(&crate::store::table_key(name)).await.unwrap().unwrap().null_sums }
            };
            assert!(!null_sums("via").await, "through a view of p: amount is NOT NULL");
            run("ALTER TABLE p ALTER COLUMN amount DROP NOT NULL".into()).await;
            assert!(null_sums("sums").await && null_sums("via").await && !null_sums("counted").await, "sums: {}, via: {}, counted: {}", null_sums("sums").await, null_sums("via").await, null_sums("counted").await);
            for sql in ["INSERT INTO p VALUES (10, 'z', NULL, NULL), (11, 'z', 5, NULL)", "DELETE FROM p WHERE id = 11", "tier", "UPDATE p SET amount = NULL WHERE k = 'a'"] {
                match sql {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => run(sql.into()).await,
                }
                let sums = "SELECT k, count(*) AS n, sum(amount) AS s, sum(amount * 2) AS d FROM p WHERE id > 0 GROUP BY k"; // (the view's query)
                assert_eq!(rows("SELECT k, n, s, d FROM sums ORDER BY k".into()).await, rows(format!("{sums} ORDER BY k")).await, "the sums once NULL, after {sql}");
                assert_eq!(rows("SELECT k, n, s FROM via ORDER BY k".into()).await, rows(format!("{via} ORDER BY k")).await, "through pv, after {sql}");
            }
            run("CREATE TABLE p2 (id BIGINT, k VARCHAR, amount BIGINT NOT NULL)".into()).await;
            let sums2 = "SELECT k, count(*) AS n, sum(amount) AS s FROM p2 GROUP BY k";
            run(format!("CREATE MATERIALIZED VIEW sums2 AS {sums2}")).await;
            run_sql(&app, &node, "BEGIN; ALTER TABLE p2 ALTER COLUMN amount DROP NOT NULL; INSERT INTO p2 VALUES (1, 'z', NULL), (2, 'z', 5); COMMIT").await.unwrap();
            assert!(null_sums("sums2").await, "set in the transaction's commit");
            run("DELETE FROM p2 WHERE id = 2".into()).await;
            assert_eq!(rows("SELECT k, n, s FROM sums2 ORDER BY k".into()).await, rows(format!("{sums2} ORDER BY k")).await, "a sum NULL again after the transaction's DROP NOT NULL");
            let meta = lake.cat.meta(&crate::store::table_key("hi")).await.unwrap().unwrap();
            assert!(meta.resets && !meta.columns().any(|(c, _)| c == crate::store::RESET), "resets: {}", meta.resets);
            // (a change under the view goes through: nothing is refused for it; one that only adds marks nothing)
            assert!(crate::views::cannot_follow(&lake, "o").await.unwrap().is_empty());
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A GROUP BY view of tables it joins (M18b): an INSERT, UPDATE or DELETE of a table it joins (an append one, a keyed
    /// one), as a change of its source, works the groups it touches out again in its commit. Views of sums and counts, of a
    /// max and min, of two joined tables, and of a LEFT JOIN each hold their query after every write and
    /// tiering round; a rollup of the max view too. Dropped, they leave the joined tables' INSERTs plain appends again.
    #[tokio::test]
    async fn a_view_of_a_join_follows_writes_to_the_tables_it_joins() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE o (id BIGINT, g VARCHAR, c VARCHAR, v BIGINT)".into()).await;
            run("CREATE TABLE m (g VARCHAR, who VARCHAR)".into()).await;
            run("CREATE TABLE r (who VARCHAR PRIMARY KEY, w BIGINT)".into()).await;
            run("INSERT INTO m VALUES ('east', 'p'), ('west', 'q')".into()).await;
            let views = [
                ("n", "c, n, s", "SELECT o.c, count(*) AS n, sum(o.v) AS s FROM o JOIN m ON o.g = m.g GROUP BY o.c", "c"),
                ("hi", "who, hi, lo", "SELECT m.who, max(o.v) AS hi, min(o.v) AS lo FROM o JOIN m ON o.g = m.g GROUP BY m.who", "who"),
                ("three", "w, n, s", "SELECT r.w, count(*) AS n, sum(o.v) AS s FROM o JOIN m ON o.g = m.g JOIN r ON m.who = r.who GROUP BY r.w", "w"),
                ("lj", "c, n", "SELECT o.c, count(m.who) AS n FROM o LEFT JOIN m ON o.g = m.g GROUP BY o.c", "c"),
            ];
            for (name, _, sql, _) in views {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await;
            }
            for (name, ..) in views {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert!(v.inline() && !v.looks_up.is_empty(), "{name}: kept from each write, following the tables it joins");
            }
            run("CREATE MATERIALIZED VIEW top AS SELECT who, max(hi) AS hi, min(lo) AS lo FROM hi GROUP BY who".into()).await;
            let mut filed = 0;
            for sql in ["INSERT INTO o VALUES (1, 'east', 'a', 5), (2, 'west', 'b', 9), (3, 'north', 'a', 4), (4, 'east', 'b', 7)",
                "INSERT INTO m VALUES ('north', 'r')", "INSERT INTO r VALUES ('p', 1), ('q', 2), ('r', 1)", "UPDATE m SET who = 'q' WHERE g = 'east'", "tier",
                "DELETE FROM m WHERE g = 'west'", "INSERT INTO o VALUES (5, 'west', 'c', 3)", "INSERT INTO m VALUES ('west', 'p'), ('west', 'r')",
                "UPDATE r SET w = 3 WHERE who = 'p'", "DELETE FROM o WHERE id = 1", "UPDATE o SET v = 100 WHERE id = 4", "tier", "DELETE FROM r WHERE who = 'r'",
                "files", "DELETE FROM m", "INSERT INTO m VALUES ('east', 'p')", "files", "tier"] {
                match sql {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    "files" => {
                        // (files written apart and committed into m, as `/cluster/files` and Iceberg REST commits are: `adopt::file`)
                        filed += 1;
                        let f = crate::write::write_files(&lake, &lake.session(), "m", "SELECT 'north' AS g, 'q' AS who UNION ALL SELECT 'west', 'p'", &format!("files-{filed}"), None).await.unwrap().expect("files to record");
                        app.record_files(f).await.unwrap();
                    }
                    _ => run(sql.into()).await,
                }
                for (name, columns, query, by) in views {
                    assert_eq!(rows(format!("SELECT {columns} FROM {name} ORDER BY {by}")).await, rows(format!("SELECT * FROM ({query}) ORDER BY {by}")).await, "{name}, after {sql}");
                }
                assert_eq!(rows("SELECT who, hi, lo FROM top ORDER BY who".into()).await, rows(format!("SELECT * FROM ({}) ORDER BY who", views[1].2)).await, "the rollup, after {sql}");
            }
            // (inner and outer joins: the groups each write touches, M18d, F2)
            let whole = crate::rerun::WHOLE.lock().unwrap().clone();
            for name in ["n", "hi", "three", "lj"] {
                assert!(!whole.contains(&format!("{}/{name}", lake.url)), "{name} was worked out whole: {whole:?}");
            }
            let looked_up = |t: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.meta(&crate::store::table_key(t)).await.unwrap().unwrap().looked_up }
            };
            assert!(looked_up("m").await && looked_up("r").await && !looked_up("o").await);
            let v: crate::views::View = lake.cat.get(&crate::views::view_key("three")).await.unwrap().unwrap();
            assert_eq!(v.looks_up, ["m", "r"]);
            run("DROP MATERIALIZED VIEW three".into()).await;
            assert!(looked_up("m").await && !looked_up("r").await, "r: no view joins it now");
            for name in ["top", "hi", "n", "lj"] {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            assert!(!looked_up("m").await);
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// M18c: a row view of tables it joins (no GROUP BY, inner joins) keeps each row's source row id, so an UPDATE, DELETE or
    /// MERGE of its source goes through and a write to a table it joins (an append one with two rows for a key, a keyed
    /// one) works the source rows it touches out again in its commit. Each view, a row view of one of them and two GROUP BYs
    /// of one (sums and counts; a max), holds its query after every write and tiering round.
    #[tokio::test]
    async fn a_row_view_of_a_join_follows_writes_to_the_tables_it_joins() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE o (id BIGINT, g VARCHAR, v BIGINT)".into()).await;
            run("CREATE TABLE m (g VARCHAR, who VARCHAR)".into()).await;
            run("CREATE TABLE r (who VARCHAR PRIMARY KEY, w BIGINT)".into()).await;
            run("INSERT INTO m VALUES ('east', 'p'), ('west', 'q')".into()).await;
            run("INSERT INTO o VALUES (1, 'east', 5), (2, 'west', 9)".into()).await; // (rows it fills from)
            let views = [
                ("j", "id, v, who", "SELECT o.id, o.v, m.who FROM o JOIN m ON o.g = m.g"),
                ("j3", "id, who, w", "SELECT o.id, m.who, r.w FROM o JOIN m ON o.g = m.g JOIN r ON m.who = r.who WHERE o.v > 3"),
                ("jf", "id, who", "SELECT id, who FROM (SELECT o.id, o.v, m.who FROM o JOIN m ON o.g = m.g) WHERE v > 4"),
                ("jn", "who, n, s", "SELECT who, count(*) AS n, sum(v) AS s FROM (SELECT o.id, o.v, m.who FROM o JOIN m ON o.g = m.g) GROUP BY who"),
                ("jx", "who, hi", "SELECT who, max(v) AS hi FROM (SELECT o.id, o.v, m.who FROM o JOIN m ON o.g = m.g) GROUP BY who"),
                ("jd", "who, g", "SELECT DISTINCT m.who, o.g FROM o JOIN m ON o.g = m.g"),
                ("od", "g", "SELECT DISTINCT g FROM o WHERE v > 3"),
                ("jl", "id, v, who", "SELECT o.id, o.v, m.who FROM o LEFT JOIN m ON o.g = m.g"),
                ("ju", "id, g", "SELECT o.id, o.g FROM o LEFT JOIN m ON o.g = m.g WHERE m.who IS NULL"),
            ];
            run(format!("CREATE MATERIALIZED VIEW j AS {}", views[0].2)).await;
            run(format!("CREATE MATERIALIZED VIEW j3 AS {}", views[1].2)).await;
            run("CREATE MATERIALIZED VIEW jf AS SELECT id, who FROM j WHERE v > 4".into()).await;
            run("CREATE MATERIALIZED VIEW jn AS SELECT who, count(*) AS n, sum(v) AS s FROM j GROUP BY who".into()).await;
            run("CREATE MATERIALIZED VIEW jx AS SELECT who, max(v) AS hi FROM j GROUP BY who".into()).await;
            for (name, _, sql) in &views[5..] {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert!(v.inline(), "{name}: a DISTINCT is a GROUP BY of what it selects, kept from each write (M18c2)");
            }
            for name in ["jl", "ju"] {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert_eq!(v.looks_up, ["m"], "{name}: a row view that LEFT JOINs m to its source follows m's writes (M18d)");
            }
            for name in ["j", "j3"] {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert!(v.inline() && !v.looks_up.is_empty() && !v.ids, "{name}: kept from each write, following the tables it joins");
                assert!(lake.cat.meta(&crate::store::table_key(&format!("{name}$deleted"))).await.unwrap().is_some(), "{name}: its $deleted from the start");
            }
            let jf: crate::views::View = lake.cat.get(&crate::views::view_key("jf")).await.unwrap().unwrap();
            assert!(jf.ids, "a row view of a row view of a join carries its ids");
            assert!(crate::views::cannot_follow(&lake, "o").await.unwrap().is_empty(), "nothing is refused for a change of o");
            let mut filed = 0;
            for sql in ["tier", "INSERT INTO o VALUES (3, 'north', 4), (4, 'east', 7)", "INSERT INTO m VALUES ('north', 'r'), ('west', 'p')",
                "INSERT INTO r VALUES ('p', 1), ('q', 2), ('r', 1)", "UPDATE m SET who = 'q' WHERE g = 'east'", "tier",
                "UPDATE o SET v = 100 WHERE id = 4", "DELETE FROM m WHERE who = 'p'", "INSERT INTO o VALUES (5, 'west', 3), (6, 'south', 8)", "files",
                "MERGE INTO o t USING (VALUES (2, 'south', 1), (7, 'west', 6)) AS s(id, g, v) ON t.id = s.id WHEN MATCHED THEN UPDATE SET g = s.g, v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.g, s.v)",
                "UPDATE r SET w = 3 WHERE who = 'q'", "DELETE FROM o WHERE id = 1", "tier", "INSERT INTO m VALUES ('south', 'q')", "DELETE FROM r WHERE who = 'r'",
                "DELETE FROM m", "files", "INSERT INTO m VALUES ('east', 'p'), ('west', 'q')", "tier", "tier"] {
                match sql {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    "files" => {
                        // (files written apart and committed into m, as `/cluster/files` and Iceberg REST commits are: `adopt::file`)
                        filed += 1;
                        let f = crate::write::write_files(&lake, &lake.session(), "m", "SELECT 'south' AS g, 'r' AS who UNION ALL SELECT 'west', 'p'", &format!("files-{filed}"), None).await.unwrap().expect("files to record");
                        app.record_files(f).await.unwrap();
                    }
                    _ => run(sql.into()).await,
                }
                for (name, columns, query) in views {
                    assert_eq!(rows(format!("SELECT {columns} FROM {name} ORDER BY {columns}")).await, rows(format!("SELECT {columns} FROM ({query}) ORDER BY {columns}")).await, "{name}, after {sql}");
                }
            }
            // (each write's touched rows or groups worked out, never the whole view: `rerun::shape`, M18d)
            let whole = crate::rerun::WHOLE.lock().unwrap().clone();
            for name in ["j", "j3", "jd", "jx", "jl", "ju"] {
                assert!(!whole.contains(&format!("{}/{name}", lake.url)), "{name} was worked out whole: {whole:?}");
            }
            for name in ["ju", "jl", "od", "jd", "jx", "jn", "jf", "j3", "j"] {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            assert!(!lake.cat.meta(&crate::store::table_key("m")).await.unwrap().unwrap().looked_up, "no view joins m now");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// G1c: the join rule against a whole run: seeded random writes to both sides of an inner join keep a GROUP BY view of the
    /// join and a row view of it equal to their queries after every write and tiering round, and neither is ever worked out
    /// whole (in `cargo test`; tools/random_views.py checks the same shapes against a node, with more of them).
    #[tokio::test]
    async fn the_join_rule_equals_a_whole_run() {
        fn next(x: &mut u64) -> u64 {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
            *x
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE o (id BIGINT, g VARCHAR, v BIGINT)".into()).await;
            run("CREATE TABLE m (g VARCHAR, who VARCHAR)".into()).await;
            run("INSERT INTO o VALUES (1,'a',1),(2,'b',2),(3,'c',3),(4,'a',4)".into()).await; // (rows the views fill from)
            run("INSERT INTO m VALUES ('a','p'),('b','q'),('c','r')".into()).await;
            // (name, the columns compared, their ORDER BY, the query)
            let views = [
                ("jn", "who, n, s, hi", "who", "SELECT m.who, count(*) AS n, sum(o.v) AS s, max(o.v) AS hi FROM o JOIN m ON o.g = m.g GROUP BY m.who"),
                ("jr", "id, v, who", "id, v, who", "SELECT o.id, o.v, m.who FROM o JOIN m ON o.g = m.g"),
            ];
            for (name, _, _, sql) in &views {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert!(v.inline() && !v.looks_up.is_empty(), "{name}: kept from each write, following the tables it joins");
            }
            let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
            let gs = ["a", "b", "c", "d"];
            let mgs = ["a", "b", "c", "d", "e"]; // (`e` matches nothing)
            let whos = ["p", "q", "r"];
            let mut counter: u64 = 5; // (the next unused id)
            for i in 0..200 {
                let sql = match next(&mut x) % 7 {
                    0 => {
                        let n = 1 + next(&mut x) % 3;
                        let mut vals = vec![];
                        for _ in 0..n {
                            let g = gs[next(&mut x) as usize % gs.len()];
                            let v = next(&mut x) % 10;
                            vals.push(format!("({counter}, '{g}', {v})"));
                            counter += 1;
                        }
                        format!("INSERT INTO o VALUES {}", vals.join(", "))
                    }
                    1 => {
                        let g = mgs[next(&mut x) as usize % mgs.len()];
                        let who = whos[next(&mut x) as usize % whos.len()];
                        format!("INSERT INTO m VALUES ('{g}', '{who}')")
                    }
                    2 => {
                        let id = 1 + next(&mut x) % (counter - 1);
                        let g = gs[next(&mut x) as usize % gs.len()];
                        format!("UPDATE o SET g = '{g}' WHERE id = {id}")
                    }
                    3 => {
                        let v = next(&mut x) % 10;
                        let g = gs[next(&mut x) as usize % gs.len()];
                        format!("UPDATE o SET v = {v} WHERE g = '{g}'")
                    }
                    4 => {
                        let who = whos[next(&mut x) as usize % whos.len()];
                        let g = mgs[next(&mut x) as usize % mgs.len()];
                        format!("UPDATE m SET who = '{who}' WHERE g = '{g}'")
                    }
                    5 => {
                        let id = 1 + next(&mut x) % (counter - 1);
                        format!("DELETE FROM o WHERE id = {id}")
                    }
                    _ => {
                        let g = mgs[next(&mut x) as usize % mgs.len()];
                        let who = whos[next(&mut x) as usize % whos.len()];
                        format!("DELETE FROM m WHERE g = '{g}' AND who = '{who}'")
                    }
                };
                run(sql.clone()).await;
                let mut checks = vec![format!("after step {i}: {sql}")];
                if (i + 1) % 50 == 0 {
                    app.tier_all(0).await.unwrap();
                    checks.push(format!("tier after step {i}"));
                }
                for at in &checks {
                    for (name, cols, order, query) in &views {
                        assert_eq!(rows(format!("SELECT {cols} FROM {name} ORDER BY {order}")).await, rows(format!("SELECT * FROM ({query}) ORDER BY {order}")).await, "{name}, {at}");
                    }
                }
            }
            // (each write's touched groups or rows worked out, never the whole view: `rerun::shape`, `plain_joins`)
            let whole = crate::rerun::WHOLE.lock().unwrap().clone();
            for name in ["jn", "jr"] {
                assert!(!whole.contains(&format!("{}/{name}", lake.url)), "{name} was worked out whole: {whole:?}");
            }
            for name in ["jn", "jr"] {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// Views of a keyed table (PRIMARY KEY) kept from each change: the table's UPDATE, DELETE and upserts hand them the rows
    /// they replace (`change::appends`, `log::Append::followed`), which a view of sums and counts subtracts, one of a max works
    /// its groups out again from, and a row view (filled through the table's fold, with its rows' ids, B2) takes its rows of
    /// back, as does a row view of that view; their delete markers are no rows of theirs. Each equals its query right after an
    /// INSERT, a DELETE, UPDATEs of a value, of the group column and of the key, upserts of keys it holds, a MERGE, a NULL group
    /// filled and emptied, a key deleted and given again (one statement after another, and in one transaction), and
    /// transactions, with no refresh between: still kept from each change. A view that looks across the table's rows (a
    /// window) runs whole (`Step::Keyed`). A row view without its rows' ids (one made before) and a GROUP BY with no aggregate
    /// have a change of the table refused, as an append table's is. The table's entry says such views follow it
    /// (`TableMeta::taken_back`) until the last is dropped.
    #[tokio::test]
    async fn views_of_a_keyed_table_take_back_the_rows_its_changes_replace() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run_sql(&app, &node, "CREATE TABLE kt (id BIGINT PRIMARY KEY, g VARCHAR, v BIGINT)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO kt VALUES (1, 'p', 1), (2, 'p', 2), (3, 'q', 3)").await.unwrap();
            // (name, the columns compared, the query)
            let views = [
                ("kg", "g, s, n", "SELECT g, sum(v) AS s, count(*) AS n FROM kt GROUP BY g"),
                ("kx", "g, hi", "SELECT g, max(v) AS hi FROM kt GROUP BY g"),
                ("kw", "id, run", "SELECT id, sum(v) OVER (ORDER BY id) AS run FROM kt"),
                ("kr", "id, g, w", "SELECT id, g, v * 2 AS w FROM kt WHERE v > 2"),
                ("kc", "id, w", "SELECT id, w + 1 AS w FROM kr WHERE g <> 'r'"),
            ];
            // (a node from before would drop kt's flag as it writes kt's entry again: the first such view waits for every node to know it)
            crate::format::as_if_a_node_knew(&lake, crate::format::TAKEN_BACK - 1);
            let e = run_sql(&app, &node, &format!("CREATE MATERIALIZED VIEW kg AS {}", views[0].2)).await.unwrap_err();
            assert!(format!("{e:#}").contains(&format!("format {}", crate::format::TAKEN_BACK)), "{e:#}");
            assert!(lake.cat.get::<crate::views::View>(&crate::views::view_key("kg")).await.unwrap().is_none(), "refused whole");
            crate::format::as_if_a_node_knew(&lake, crate::format::TAKEN_BACK);
            for (name, _, sql) in &views {
                run_sql(&app, &node, &format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await.unwrap();
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                match *name {
                    "kw" => assert!(v.rerun.as_ref().is_some_and(|r| r.full.is_some() && r.reason.starts_with("kt is keyed: ")), "kw: run whole, {:?}", v.rerun.map(|r| r.reason)),
                    _ => assert!(v.rerun.is_none(), "{name}: kept from each change, not {:?}", v.rerun.map(|r| r.reason)),
                }
                assert_eq!(v.ids, name.starts_with("kr") || name.starts_with("kc"), "{name}: its rows keep their source rows' ids");
            }
            let flagged = |t: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap().taken_back }
            };
            assert!(flagged("kt").await, "kt's changes go to the leader, which hands its views the rows they replace");
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::TAKEN_BACK);
            let steps = [
                "INSERT INTO kt VALUES (6, 'q', 6)",
                "DELETE FROM kt WHERE id = 1",
                "UPDATE kt SET v = 10 WHERE id = 2",
                "UPDATE kt SET v = 0 WHERE id = 6", // (out of kr's WHERE: its row goes)
                "UPDATE kt SET g = 'p' WHERE id = 3", // (q -> p: the group q keeps 6 alone)
                "INSERT INTO kt VALUES (2, 'q', 5), (4, 'q', 4) ON CONFLICT (id) DO UPDATE SET g = excluded.g, v = excluded.v",
                "INSERT OR REPLACE INTO kt VALUES (3, 'r', 9)",
                "BEGIN; INSERT INTO kt VALUES (5, 'p', 7); UPDATE kt SET v = 8 WHERE id = 5; DELETE FROM kt WHERE id = 5; COMMIT",
                "BEGIN; UPDATE kt SET v = 11 WHERE id = 4; DELETE FROM kt WHERE id = 6; COMMIT",
                "INSERT INTO kt VALUES (9, NULL, 3), (10, NULL, 4)", // (a NULL group)
                "UPDATE kt SET g = 'q' WHERE id = 9",
                "UPDATE kt SET id = 7 WHERE id = 4", // (the key)
                "MERGE INTO kt USING (SELECT 2 AS id, 'p' AS g, 20 AS v UNION ALL SELECT 8 AS id, 'q' AS g, 8 AS v) AS s ON kt.id = s.id WHEN MATCHED THEN UPDATE SET g = s.g, v = s.v WHEN NOT MATCHED THEN INSERT (id, g, v) VALUES (s.id, s.g, s.v)",
                "DELETE FROM kt WHERE id = 10", // (the NULL group empties)
                "DELETE FROM kt WHERE id = 3",
                "INSERT INTO kt VALUES (3, 'q', 1)", // (a key deleted, then given again)
                "BEGIN; DELETE FROM kt WHERE id = 8; INSERT INTO kt VALUES (8, 'p', 2); COMMIT",
            ];
            for at in steps {
                run_sql(&app, &node, at).await.unwrap_or_else(|e| panic!("{at}: {e:#}"));
                for (name, cols, query) in &views {
                    if *name == "kw" {
                        run_sql(&app, &node, "REFRESH MATERIALIZED VIEW kw").await.unwrap(); // (run whole: no leader loop runs it here)
                    }
                    assert_eq!(rows(format!("SELECT {cols} FROM {name} ORDER BY {cols}")).await, rows(format!("SELECT {cols} FROM ({query}) ORDER BY {cols}")).await, "{name}, right after {at}");
                }
            }
            let mut old: crate::views::View = lake.cat.get(&crate::views::view_key("kr")).await.unwrap().unwrap();
            old.ids = false; // (as one made before keeps it)
            lake.cat.commit(vec![(crate::views::view_key("kr"), crate::store::json(&old))], &[]).await.unwrap();
            let refused = run_sql(&app, &node, "UPDATE kt SET v = 12 WHERE id = 7").await.expect_err("kr has no ids");
            assert!(format!("{refused:#}").contains("kr (isn't row by row"), "{refused:#}");
            // (a GROUP BY with no aggregate can't take a change back: a group would stay after its last row went)
            run_sql(&app, &node, "CREATE TABLE kd (id BIGINT PRIMARY KEY, g VARCHAR)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO kd VALUES (1, 'a'), (2, 'b')").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW kdg AS SELECT g FROM kd GROUP BY g").await.unwrap();
            let refused = run_sql(&app, &node, "DELETE FROM kd WHERE id = 1").await.expect_err("kdg can't take it back");
            assert!(format!("{refused:#}").contains("kdg"), "{refused:#}");
            // (the views kept from each change dropped, kt's changes are the node's own again; kw runs whole)
            for v in ["kc", "kr", "kg", "kx"] {
                assert!(flagged("kt").await, "{v} and others still follow kt");
                run_sql(&app, &node, &format!("DROP MATERIALIZED VIEW {v}")).await.unwrap();
            }
            assert!(!flagged("kt").await, "no view kept from each change follows kt");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// What follows a table a change of its rows was let through for (`views::can_follow`) is worked out once and kept while
    /// nothing it read changes: a loader's batches into a keyed table (the log's rows) keep it; a view made ends it, as does a
    /// write of the view's entry (a view marked to work its groups out again).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_follows_a_table_is_kept_across_its_loaders_batches() {
        use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
        use std::sync::Arc;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ft (id BIGINT PRIMARY KEY, g VARCHAR, v BIGINT)").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW ftg AS SELECT g, sum(coalesce(v, 0)) AS s, count(*) AS n FROM ft GROUP BY g").await.unwrap();
            let lake = app.lake.clone();
            let kept = || lake.state::<crate::views::Kept>().unwrap().follows_kept(&lake.cat, "ft");
            let filled = || async {
                while crate::views::filling(&lake, "ft").await.unwrap().is_some() {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            };
            filled().await;
            for seq in 1..=4i64 {
                let src = crate::log::Src { producer: "door-ft".into(), seq: seq as u64, prev: None, door: false, for_table: None };
                let batch = RecordBatch::try_from_iter([
                    ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
                    ("g", Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef),
                    ("v", Arc::new(Int64Array::from(vec![seq, seq])) as ArrayRef),
                    ("_deleted", Arc::new(BooleanArray::from(vec![false, false])) as ArrayRef),
                ])
                .unwrap();
                let w = crate::writer::Writer::open(&app, Some(node.clone()), "ft", crate::rules::How::Load, crate::writer::Ask::Load { deletes: true })
                    .await.unwrap_or_else(|e| panic!("open: {:#}", anyhow::Error::from(e)));
                let q = w.put(crate::rules::Rows::Named(batch, crate::rules::LeftOut::None), src).await.unwrap_or_else(|e| panic!("put: {:#}", anyhow::Error::from(e)));
                q.ack.await.unwrap();
                // (the first batch replaces nothing, so nothing asks; each after it replaces both keys)
                assert_eq!(kept(), seq > 1, "batch {seq}: kept from the second batch on, across the batches after it");
            }
            let got = run_sql(&app, &node, "SELECT g, s, n FROM ftg ORDER BY g").await.unwrap();
            assert_eq!(got, run_sql(&app, &node, "SELECT g, sum(coalesce(v, 0)) AS s, count(*) AS n FROM ft GROUP BY g ORDER BY g").await.unwrap());
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW ftr AS SELECT id, v FROM ft").await.unwrap();
            assert!(!kept(), "a view made since: worked out again");
            filled().await;
            crate::views::can_follow(&lake, "ft").await.unwrap();
            assert!(kept(), "worked out again, and kept");
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW ftm AS SELECT g, max(v) AS m FROM ft GROUP BY g").await.unwrap();
            filled().await;
            crate::views::can_follow(&lake, "ft").await.unwrap(); // (ftm can't subtract: marked to work its groups out again, a write of its entry)
            assert!(!kept(), "a view marked as it was worked out: not kept from that answer");
            crate::views::can_follow(&lake, "ft").await.unwrap();
            assert!(kept(), "the next answer marks nothing: kept");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// What a table's columns were filled from is kept only once the lake is at `format::FED` (12-10 audit L5): below it a write
    /// that feeds a column keeps nothing and is not refused; once every node knows the format, the same write keeps its sources.
    #[test]
    fn fed_columns_wait_for_their_format() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(fed_format_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn fed_format_steps() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            crate::format::alone(&lake).await.unwrap(); // (tags are kept from format 6: `about::lists_kept`)
            for sql in ["CREATE TABLE people (id BIGINT, email TEXT)", "INSERT INTO people VALUES (1, 'a@x.com')", "CREATE TABLE copy (id BIGINT, address TEXT)"] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let fed = || async { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("copy")).await.unwrap().expect("copy").fed };
            let feed = "INSERT INTO copy SELECT id, email FROM people";
            crate::format::as_if_a_node_knew(&lake, crate::format::FED - 1);
            Box::pin(in_session(&app, "s", feed)).await.expect("a write below the format is not refused");
            assert!(fed().await.is_empty(), "below format {}, none kept", crate::format::FED);
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::FED);
            crate::format::as_if_a_node_knew(&lake, crate::format::FED);
            Box::pin(in_session(&app, "s", feed)).await.unwrap();
            assert!(!fed().await.is_empty(), "kept once every node knows format {}", crate::format::FED);
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::FED);
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// Keyed views B3: a loader's batches into a keyed table that views kept from each change follow go through its leader's lock
    /// (`log::routed`), which looks the batch's keys up once and hands the views the rows they replace (`constraints::append`):
    /// new keys, replaced ones, a key twice in one batch (the row the table keeps), delete markers (one of a key the table doesn't
    /// hold), and, by `order_by`, a late row the table doesn't keep and a tie the later row wins. Each view equals its query after
    /// each batch. Another engine's change to such a table is refused, naming the views (`views::not_taken_back`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_loaders_batches_hand_a_keyed_tables_views_the_rows_they_replace() {
        use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
        use std::sync::Arc;
        type Row = (i64, Option<&'static str>, Option<i64>, i64, bool); // (id, g, v, ts, _deleted)
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for (t, with) in [("lt", ""), ("lo", " WITH (order_by = 'ts')")] {
                run_sql(&app, &node, &format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, g VARCHAR, v BIGINT, ts BIGINT){with}")).await.unwrap();
            }
            let views = [
                ("ltg", "g, s, n", "SELECT g, sum(v) AS s, count(*) AS n FROM lt GROUP BY g"),
                ("ltr", "id, g, v", "SELECT id, g, v FROM lt WHERE v > 0"),
                ("log", "g, s, n", "SELECT g, sum(v) AS s, count(*) AS n FROM lo GROUP BY g"),
                ("lor", "id, g, v, ts", "SELECT id, g, v, ts FROM lo WHERE v > 0"),
            ];
            for (name, _, sql) in &views {
                run_sql(&app, &node, &format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await.unwrap();
            }
            let mut seq = 0;
            let mut send = |t: &'static str, rows: Vec<Row>| {
                seq += 1;
                let (app, node, src) = (app.clone(), node.clone(), crate::log::Src { producer: format!("door-{t}"), seq, prev: None, door: false, for_table: None });
                async move {
                    let batch = RecordBatch::try_from_iter([
                        ("id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef),
                        ("g", Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())) as ArrayRef),
                        ("v", Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())) as ArrayRef),
                        ("ts", Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))) as ArrayRef),
                        ("_deleted", Arc::new(BooleanArray::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())) as ArrayRef),
                    ])
                    .unwrap();
                    let w = crate::writer::Writer::open(&app, Some(node.clone()), t, crate::rules::How::Load, crate::writer::Ask::Load { deletes: true })
                        .await.unwrap_or_else(|e| panic!("open: {:#}", anyhow::Error::from(e)));
                    let q = w.put(crate::rules::Rows::Named(batch, crate::rules::LeftOut::None), src).await.unwrap_or_else(|e| panic!("put: {:#}", anyhow::Error::from(e)));
                    assert!(!q.ack.await.unwrap().duplicate);
                }
            };
            let gone = |id| (id, None, None, 0, true);
            let batches: [(&str, &str, Vec<Row>); 9] = [
                ("lt", "new keys", vec![(1, Some("a"), Some(1), 0, false), (2, Some("a"), Some(2), 0, false), (3, Some("b"), Some(3), 0, false)]),
                ("lt", "replaced keys, 2 twice", vec![(1, Some("b"), Some(10), 0, false), (2, Some("a"), Some(5), 0, false), (2, Some("b"), Some(6), 0, false), (4, Some("a"), Some(4), 0, false)]),
                ("lt", "markers, 9 not held, 4 given then deleted", vec![gone(3), gone(9), (4, Some("a"), Some(7), 0, false), gone(4)]),
                ("lt", "4 again, 1 and 5 out of ltr", vec![(4, Some("b"), Some(-1), 0, false), (5, Some("a"), Some(0), 0, false), (1, Some("a"), Some(-2), 0, false)]),
                ("lo", "new keys", vec![(1, Some("a"), Some(1), 10, false), (2, Some("a"), Some(2), 10, false)]),
                ("lo", "a late row of 1: kept out", vec![(1, Some("b"), Some(5), 5, false)]),
                ("lo", "2 twice: the greater ts, though first", vec![(2, Some("b"), Some(3), 20, false), (2, Some("a"), Some(4), 15, false)]),
                ("lo", "1 at its ts: the later wins, and a late marker of 2", vec![(1, Some("c"), Some(9), 10, false), (2, None, None, 19, true)]),
                ("lo", "2 deleted at a later ts", vec![(2, None, None, 25, true)]),
            ];
            for (t, at, rows) in batches {
                send(t, rows).await;
                same(&app, &node, &views, &format!("{t}: {at}")).await;
            }
            assert_eq!(answer(&app, &node, "SELECT id, g, v FROM lo ORDER BY id").await, answer(&app, &node, "SELECT 1 AS id, 'c' AS g, 9 AS v").await, "lo keeps 1's row at ts 10, the later");
            // (B4: what keys found before the lock, brought up to now from the log since, is what they find now, `txn::replaced_since`:
            // a key replaced twice since, one deleted, one new; by `order_by` a late row, a tie the later wins, a marker that came late)
            let rows_of = |found: &[RecordBatch]| {
                let mut rows: Vec<String> = found.iter().flat_map(|b| (0..b.num_rows()).map(move |i| b.columns().iter().map(|c| datafusion::arrow::util::display::array_value_to_string(c, i).unwrap()).collect::<Vec<_>>().join("|"))).collect();
                rows.sort();
                rows
            };
            let since: [(&str, Vec<Vec<Row>>); 2] = [
                ("lt", vec![vec![(1, Some("x"), Some(3), 0, false), gone(2)], vec![(6, Some("a"), Some(1), 0, false), (1, Some("y"), Some(4), 0, false)]]),
                ("lo", vec![vec![(1, Some("x"), Some(3), 5, false), (3, Some("a"), Some(1), 1, false)], vec![(1, Some("y"), Some(4), 10, false), (3, None, None, 0, true)]]),
            ];
            let entry = |t: &'static str| { let lake = app.lake.clone(); async move { lake.cat.meta(&crate::store::table_key(t)).await.unwrap().unwrap() } };
            let probe = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(1..8)) as ArrayRef)]).unwrap();
            let brought_up = |t: &'static str, found: crate::txn::Found| {
                let (lake, probe) = (app.lake.clone(), probe.clone());
                async move {
                    let meta = lake.cat.meta(&crate::store::table_key(t)).await.unwrap().unwrap();
                    let now = crate::txn::replaced_by(&lake, t, &meta.logical_ref(), &probe, lake.visible()).await.unwrap();
                    let brought = crate::txn::replaced_since(&lake, t, &meta.logical_ref(), &probe, Some(found)).await.unwrap();
                    assert_eq!(rows_of(&brought), rows_of(&now), "{t}: found before, and what came since");
                }
            };
            for (t, more) in since {
                let (found, was) = (crate::txn::found_before(&app.lake, t, &probe).await.expect("views take its rows back"), entry(t).await.at);
                for rows in more {
                    send(t, rows).await;
                }
                assert_eq!(entry(t).await.at, was, "{t}: the log's rows write no entry, so the log since is what's read");
                brought_up(t, found).await;
                same(&app, &node, &views, t).await;
            }
            // (SQL changes since, by a filter: the rows they replace go through the log too)
            let found = crate::txn::found_before(&app.lake, "lt", &probe).await.expect("views take lt's rows back");
            for sql in ["DELETE FROM lt WHERE v > 3", "UPDATE lt SET v = v + 10, g = 'c' WHERE g = 'a'", "INSERT INTO lt VALUES (7, 'b', 2, 0)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            brought_up("lt", found).await;
            same(&app, &node, &views, "lt: SQL changes").await;
            let meta: crate::store::TableMeta = app.lake.cat.get(&crate::store::table_key("lt")).await.unwrap().unwrap();
            let refused = crate::views::not_taken_back(&app.lake, "lt", &meta).await.expect_err("views take lt's rows back");
            assert!(format!("{refused:#}").contains("ltg") && format!("{refused:#}").contains("ltr"), "{refused:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A keyed load's lookup of keys at once (`txn::replaced_by`, the point branch: `serve::found_many`) finds what `IN` finds,
    /// as the query does (`txn::by_query`, compared here): the row the table keeps of each key, through the fold of its log and
    /// its files (a key replaced, one deleted, one never held), for keys of another type than the column's (cast as `IN` casts
    /// them) and text keys.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_loads_lookup_of_many_keys_finds_what_in_finds() {
        use datafusion::arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
        use std::sync::Arc;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE TABLE ki (id BIGINT PRIMARY KEY, g VARCHAR, v BIGINT)",
                "INSERT INTO ki SELECT value AS id, 'a' AS g, value AS v FROM range(0, 60)",
                "INSERT INTO ki SELECT value AS id, 'b' AS g, value * 10 AS v FROM range(20, 40) ON CONFLICT (id) DO UPDATE SET g = excluded.g, v = excluded.v",
                "DELETE FROM ki WHERE id % 7 = 0",
                "CREATE TABLE ks (name VARCHAR PRIMARY KEY, v BIGINT)",
                "INSERT INTO ks SELECT concat('k', CAST(value AS VARCHAR)) AS name, value AS v FROM range(0, 40)",
                "UPDATE ks SET v = -v WHERE v % 3 = 0",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let found = |t: &'static str, cols: &'static [&'static str], keys: ArrayRef| {
                let app = app.clone();
                async move {
                    let meta = app.lake.cat.meta(&crate::store::table_key(t)).await.unwrap().unwrap();
                    assert!(crate::txn::point_table(t, &meta) && crate::constraints::pointable(&meta, keys.len()), "the point branch");
                    let probe = RecordBatch::try_from_iter([(cols[0], keys)]).unwrap();
                    let shown = |b: &RecordBatch, i| cols.iter().map(|c| datafusion::arrow::util::display::array_value_to_string(b.column_by_name(c).unwrap(), i).unwrap()).collect::<Vec<_>>().join(" ");
                    let got = crate::txn::replaced_by(&app.lake, t, &meta.logical_ref(), &probe, app.lake.visible()).await.unwrap();
                    let mut rows: Vec<String> = got.iter().flat_map(|b| (0..b.num_rows()).map(move |i| shown(b, i))).collect();
                    rows.sort();
                    // (the query finds the same rows, as of now)
                    let query = crate::txn::by_query(&app.lake, t, &meta.logical_ref(), &probe, app.lake.visible()).await.unwrap();
                    let mut queried: Vec<String> = query.iter().flat_map(|b| (0..b.num_rows()).map(move |i| shown(b, i))).collect();
                    queried.sort();
                    assert_eq!(rows, queried, "{t}");
                    rows
                }
            };
            let want = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let mut rows: Vec<String> = run_sql(&app, &node, &sql).await.unwrap().lines().map(str::to_string).collect();
                    rows.sort();
                    rows
                }
            };
            let ids: Vec<i32> = (0..90).step_by(2).collect();
            let got = found("ki", &["id", "g", "v"], Arc::new(Int32Array::from(ids.clone()))).await;
            let listed = ids.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
            assert_eq!(got, want(format!("SELECT id, g, v FROM ki WHERE id IN ({listed})")).await);
            assert_eq!(got.len(), 25, "30 held, 5 of them deleted: {got:?}");
            assert!(got.contains(&"20 b 200".to_string()) && got.contains(&"2 a 2".to_string()), "{got:?}");
            let names: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
            let got = found("ks", &["name", "v"], Arc::new(StringArray::from(names.clone()))).await;
            let listed = names.iter().map(|n| format!("'{n}'")).collect::<Vec<_>>().join(", ");
            assert_eq!(got, want(format!("SELECT name, v FROM ks WHERE name IN ({listed})")).await);
            assert_eq!(got.len(), 40);
            // (while other requests run, a lookup is one partition, `txn::looked_up_in`: the same rows)
            let parts = || crate::txn::looked_up_in(&app.lake, datafusion::prelude::SessionContext::new()).state().config().target_partitions();
            assert!(parts() > 1 || std::thread::available_parallelism().map_or(true, |n| n.get() == 1), "alone: split as any query is");
            let (_a, _b) = (app.lake.node.drain.busy(), app.lake.node.drain.busy());
            assert_eq!(parts(), 1, "beside other requests: one partition");
            assert_eq!(found("ki", &["id", "g", "v"], Arc::new(Int32Array::from(ids.clone()))).await.len(), 25);
            assert_eq!(found("ks", &["name", "v"], Arc::new(StringArray::from(names))).await, got);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A keyed load's keys found at once (`txn::replaced_by`, `serve::found_many`) are found as one query finds them
    /// (`txn::by_query`), formatted and sorted with the system columns: keys in the files and the log (replaced in a newer file,
    /// deleted, replaced in the log, absent, a duplicate); a two-column key; a text key asked as Utf8View; a table with a TTL;
    /// and a row replaced between a view's read and the lock (`found_in`, `replaced_since`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_loads_keys_find_by_point_what_the_query_finds() {
        use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
        use datafusion::arrow::compute::cast;
        use datafusion::arrow::datatypes::DataType;
        use std::sync::Arc;
        // (the answers of a load's keys: `replaced_by` (the point branch) and `by_query`, each formatted and sorted; the gate first)
        async fn both(app: &crate::app::App, t: &str, probe: &RecordBatch, distinct: &RecordBatch, cols: &[&str]) -> (Vec<String>, Vec<String>) {
            let meta = app.lake.cat.meta(&crate::store::table_key(t)).await.unwrap().unwrap();
            assert!(crate::txn::point_table(t, &meta) && crate::constraints::pointable(&meta, probe.num_rows()), "{t}: the point branch");
            let now = app.lake.visible();
            let point = crate::txn::replaced_by(&app.lake, t, &meta.logical_ref(), probe, now).await.unwrap();
            let query = crate::txn::by_query(&app.lake, t, &meta.logical_ref(), distinct, now).await.unwrap();
            (formatted(&point, cols), formatted(&query, cols))
        }
        fn formatted(bs: &[RecordBatch], cols: &[&str]) -> Vec<String> {
            let mut rows: Vec<String> = bs.iter().flat_map(|b| (0..b.num_rows()).map(move |i| cols.iter().map(|c| datafusion::arrow::util::display::array_value_to_string(b.column_by_name(c).unwrap(), i).unwrap()).collect::<Vec<_>>().join(" "))).collect();
            rows.sort();
            rows
        }
        async fn meta_of(app: &crate::app::App, t: &str) -> Arc<crate::store::TableMeta> {
            app.lake.cat.meta(&crate::store::table_key(t)).await.unwrap().unwrap()
        }
        let ints = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let sys = [crate::text::VERSION, crate::text::CREATED, crate::text::ROW_ID];
            // kp: a file, a newer file, and the log
            for sql in ["CREATE TABLE kp (id BIGINT PRIMARY KEY, g VARCHAR, v BIGINT)", "INSERT INTO kp SELECT value AS id, 'a' AS g, value AS v FROM range(0, 300)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            assert!(!meta_of(&app, "kp").await.files.is_empty(), "tiered into files");
            for sql in [
                "INSERT INTO kp SELECT value AS id, 'b' AS g, value * 10 AS v FROM range(100, 150) ON CONFLICT (id) DO UPDATE SET g = excluded.g, v = excluded.v",
                "DELETE FROM kp WHERE id % 10 = 3",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            assert_eq!(meta_of(&app, "kp").await.files.len(), 2, "a newer file shadows the older one");
            for sql in [
                "INSERT INTO kp SELECT value AS id, 'c' AS g, value * 100 AS v FROM range(140, 160) ON CONFLICT (id) DO UPDATE SET g = excluded.g, v = excluded.v",
                "DELETE FROM kp WHERE id = 145",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let kp_cols = ["id", "g", "v", sys[0], sys[1], sys[2]];
            let asked = [5, 13, 100, 120, 145, 149, 155, 299, 999, 5];
            let probe = RecordBatch::try_from_iter([("id", ints(asked.to_vec()))]).unwrap();
            let distinct = RecordBatch::try_from_iter([("id", ints(vec![5, 13, 100, 120, 145, 149, 155, 299, 999]))]).unwrap();
            let (point, query) = both(&app, "kp", &probe, &distinct, &kp_cols).await;
            assert_eq!(point, query, "kp");
            assert_eq!(point.len(), 6, "5, 100, 120, 149, 155, 299: {point:?}");
            // kc: a two-column key, with keys sharing an `a`, a missing `b`, and a deleted key
            for sql in ["CREATE TABLE kc (a BIGINT, b VARCHAR, v BIGINT, PRIMARY KEY (a, b))", "INSERT INTO kc SELECT value / 3 AS a, concat('b', CAST(value % 3 AS VARCHAR)) AS b, value AS v FROM range(0, 30)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            for sql in ["UPDATE kc SET v = -v WHERE a = 4", "DELETE FROM kc WHERE a = 7 AND b = 'b1'"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let kc_keys = |a: Vec<i64>, b: Vec<&str>| RecordBatch::try_from_iter([("a", ints(a)), ("b", Arc::new(StringArray::from(b)) as ArrayRef)]).unwrap();
            let kc_cols = ["a", "b", "v", sys[0], sys[1], sys[2]];
            let probe = kc_keys(vec![4, 4, 4, 7, 9, 12], vec!["b0", "b2", "zz", "b1", "b2", "b0"]);
            let distinct = kc_keys(vec![4, 4, 4, 7, 9, 12], vec!["b0", "b2", "zz", "b1", "b2", "b0"]);
            let (point, query) = both(&app, "kc", &probe, &distinct, &kc_cols).await;
            assert_eq!(point, query, "kc");
            assert_eq!(point.len(), 3, "4 b0, 4 b2, 9 b2: {point:?}");
            // kt: a text key, asked as Utf8View
            for sql in ["CREATE TABLE kt (name VARCHAR PRIMARY KEY, v BIGINT)", "INSERT INTO kt SELECT concat('n', CAST(value AS VARCHAR)) AS name, value AS v FROM range(0, 50)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            for sql in ["UPDATE kt SET v = -1 WHERE name = 'n3'", "DELETE FROM kt WHERE name = 'n4'"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let view = |names: Vec<&str>| {
                let names = Arc::new(StringArray::from(names)) as ArrayRef;
                RecordBatch::try_from_iter([("name", cast(&names, &DataType::Utf8View).unwrap())]).unwrap()
            };
            let kt_cols = ["name", "v", sys[0], sys[1], sys[2]];
            let (point, query) = both(&app, "kt", &view(vec!["n3", "n4", "n10", "n49", "nope", "n3"]), &view(vec!["n3", "n4", "n10", "n49", "nope"]), &kt_cols).await;
            assert_eq!(point, query, "kt");
            assert_eq!(point.len(), 3, "n3, n10, n49: {point:?}");
            // ktl: rows older than the TTL are gone from both answers
            for sql in [
                "CREATE TABLE ktl (id BIGINT PRIMARY KEY, ts TIMESTAMP, v BIGINT)",
                "ALTER TABLE ktl SET (ttl = 'ts:3600')",
                "INSERT INTO ktl SELECT value AS id, now() AS ts, value AS v FROM range(0, 5)",
                "INSERT INTO ktl SELECT value + 10 AS id, TIMESTAMP '2000-01-01' AS ts, value AS v FROM range(0, 5)",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let ktl_cols = ["id", "ts", "v", sys[0], sys[1], sys[2]];
            let probe = RecordBatch::try_from_iter([("id", ints(vec![1, 3, 11, 13, 7]))]).unwrap();
            let distinct = RecordBatch::try_from_iter([("id", ints(vec![1, 3, 11, 13, 7]))]).unwrap();
            let (point, query) = both(&app, "ktl", &probe, &distinct, &ktl_cols).await;
            assert_eq!(point, query, "ktl");
            assert_eq!(point.len(), 2, "1 and 3 only: {point:?}");
            // kp again, a row replaced between the view's read and the lock: `replaced_since` gives what the whole lookup does
            let meta = meta_of(&app, "kp").await;
            let mut taken = (*meta).clone();
            taken.taken_back = true;
            let rows = RecordBatch::try_from_iter([("id", ints(asked.to_vec())), ("g", Arc::new(StringArray::from(vec!["x"; asked.len()])) as ArrayRef), ("v", ints(vec![0; asked.len()]))]).unwrap();
            let found = crate::txn::found_in(&app.lake, "kp", &taken.logical_ref(), &rows).await;
            assert!(found.is_some(), "a table a view takes rows back from is looked up before the lock");
            for sql in ["UPDATE kp SET v = -1 WHERE id = 5", "DELETE FROM kp WHERE id = 299"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let meta_now = meta_of(&app, "kp").await;
            assert_eq!(meta_now.at, meta.at, "the log since, not the whole lookup again");
            let since = crate::txn::replaced_since(&app.lake, "kp", &meta_now.logical_ref(), &rows, found).await.unwrap();
            let now = app.lake.visible();
            let want = crate::txn::by_query(&app.lake, "kp", &meta_now.logical_ref(), &RecordBatch::try_from_iter([("id", ints(vec![5, 13, 100, 120, 145, 149, 155, 299, 999]))]).unwrap(), now).await.unwrap();
            assert_eq!(formatted(&since, &kp_cols), formatted(&want, &kp_cols), "replaced since, as the query finds it");
            let whole = crate::txn::replaced_by(&app.lake, "kp", &meta_now.logical_ref(), &rows, now).await.unwrap();
            assert_eq!(formatted(&since, &kp_cols), formatted(&whole, &kp_cols), "replaced since, as the point branch finds it");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A view's answer on `app`, as its own query gives it, pretty-printed (`same` compares them).
    async fn answer(app: &crate::app::App, node: &crate::auth::Principal, sql: &str) -> String {
        let front = crate::routines::expand_front(&app.lake, sql, &node.scope).await.unwrap();
        let b = app.query_front(&front, &[], Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
    }
    /// Each view equal to its query after `at`; one that runs its query again is run first (no leader loop runs it here).
    async fn same(app: &crate::app::App, node: &crate::auth::Principal, views: &[(&str, &str, &str)], at: &str) {
        for (name, cols, query) in views {
            let v: crate::views::View = app.lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
            if v.rerun.is_some() {
                run_sql(app, node, &format!("REFRESH MATERIALIZED VIEW {name}")).await.unwrap();
            }
            let (got, want) = (answer(app, node, &format!("SELECT {cols} FROM {name} ORDER BY {cols}")).await, answer(app, node, &format!("SELECT * FROM ({query}) ORDER BY {cols}")).await);
            assert_eq!(got, want, "{name}, {at}");
        }
    }

    /// F2: outer joins kept from the change. Seeded random writes to all three tables (an UPDATE of `m` that unmatches a key,
    /// then one that matches it again, and a transaction that deletes from `m` and `n` together, among them) keep GROUP BY
    /// views over LEFT joins to their source (their NULL groups too) and a row view over a LEFT JOIN to its source equal to
    /// their queries after every write and tiering round, none worked out whole; views with their source on a NULL side, of a
    /// RIGHT or FULL join (run whole), and views of a table joined twice (worked out whole in each write's commit), equal
    /// theirs too.
    #[tokio::test]
    async fn full_join_kept_from_the_change() {
        fn next(x: &mut u64) -> u64 {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
            *x
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            run("CREATE TABLE o (id BIGINT, g VARCHAR, h VARCHAR, v BIGINT)".into()).await;
            run("CREATE TABLE m (g VARCHAR, who VARCHAR)".into()).await;
            run("CREATE TABLE n (h VARCHAR, tag VARCHAR)".into()).await;
            run("INSERT INTO o VALUES (1,'a','x',1),(2,'b','y',2),(3,'c','x',3),(4,'a','z',4),(5,'d','y',5)".into()).await; // (rows the views fill from)
            run("INSERT INTO m VALUES ('a','p'),('b','q'),('e','r')".into()).await; // (`d`, `e` and `z` match nothing at first)
            run("INSERT INTO n VALUES ('x','t1'),('y','t2')".into()).await;
            // (name, the columns compared, the query)
            let views = [
                ("fg", "g, n, nw, s", "SELECT coalesce(o.g, m.g) AS g, count(o.id) AS n, count(m.who) AS nw, sum(o.v) AS s FROM o FULL JOIN m ON o.g = m.g GROUP BY coalesce(o.g, m.g)"),
                ("lw", "who, n, s", "SELECT m.who, count(*) AS n, sum(o.v) AS s FROM o LEFT JOIN m ON o.g = m.g GROUP BY m.who"),
                ("rg", "g, n, hi", "SELECT m.g, count(o.id) AS n, max(o.v) AS hi FROM o RIGHT JOIN m ON o.g = m.g GROUP BY m.g"),
                ("two", "who, tag, c", "SELECT m.who, n.tag, count(*) AS c FROM o LEFT JOIN m ON o.g = m.g LEFT JOIN n ON o.h = n.h GROUP BY m.who, n.tag"),
                ("lr", "id, v, who", "SELECT o.id, o.v, m.who FROM o LEFT JOIN m ON o.g = m.g WHERE m.who IS NULL OR o.v > 2"),
                ("fr", "id, mg, who", "SELECT o.id, m.g AS mg, m.who FROM o FULL JOIN m ON o.g = m.g"),
                ("tw", "who, n", "SELECT m2.who, count(*) AS n FROM o JOIN m m1 ON o.g = m1.g JOIN m m2 ON m1.g = m2.g GROUP BY m2.who"),
                ("tr", "id, w1, w2", "SELECT o.id, m1.who AS w1, m2.who AS w2 FROM o JOIN m m1 ON o.g = m1.g JOIN m m2 ON m1.g = m2.g"),
            ];
            for (name, _, sql) in &views {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                match *name {
                    "fr" | "fg" | "rg" => assert!(v.rerun.as_ref().is_some_and(|r| r.full.is_some()), "{name}: o on a NULL side runs whole"),
                    _ => assert!(v.inline() && !v.looks_up.is_empty(), "{name}: kept from each write, following the tables it joins"),
                }
            }
            let mut x: u64 = 0x2545_F491_4F6C_DD1D;
            let gs = ["a", "b", "c", "d"];
            let hs = ["x", "y", "z"];
            let mgs = ["a", "b", "c", "d", "e"]; // (`e` matches nothing)
            let whos = ["p", "q", "r"];
            let tags = ["t1", "t2", "t3"];
            let mut counter: u64 = 6; // (the next unused id)
            for i in 0..200 {
                // (every 25th step: an UPDATE of `m` that unmatches `a` and one that matches it again, and a transaction that
                // deletes from `m` and `n` together, then the rows back)
                let steps: Vec<String> = if (i + 1) % 25 == 0 {
                    vec!["UPDATE m SET g = 'zz' WHERE g = 'a'".into(), "UPDATE m SET g = 'a' WHERE g = 'zz'".into(), "BEGIN; DELETE FROM m WHERE g = 'b'; DELETE FROM n WHERE h = 'y'; COMMIT".into(), "INSERT INTO m VALUES ('b', 'q')".into(), "INSERT INTO n VALUES ('y', 't2')".into()]
                } else {
                    vec![match next(&mut x) % 9 {
                        0 => {
                            let n = 1 + next(&mut x) % 3;
                            let mut vals = vec![];
                            for _ in 0..n {
                                let g = gs[next(&mut x) as usize % gs.len()];
                                let h = hs[next(&mut x) as usize % hs.len()];
                                let v = next(&mut x) % 10;
                                vals.push(format!("({counter}, '{g}', '{h}', {v})"));
                                counter += 1;
                            }
                            format!("INSERT INTO o VALUES {}", vals.join(", "))
                        }
                        1 => {
                            let g = mgs[next(&mut x) as usize % mgs.len()];
                            let who = whos[next(&mut x) as usize % whos.len()];
                            format!("INSERT INTO m VALUES ('{g}', '{who}')")
                        }
                        2 => {
                            let id = 1 + next(&mut x) % (counter - 1);
                            let g = gs[next(&mut x) as usize % gs.len()];
                            let h = hs[next(&mut x) as usize % hs.len()];
                            format!("UPDATE o SET g = '{g}', h = '{h}' WHERE id = {id}")
                        }
                        3 => {
                            let v = next(&mut x) % 10;
                            let g = gs[next(&mut x) as usize % gs.len()];
                            format!("UPDATE o SET v = {v} WHERE g = '{g}'")
                        }
                        4 => {
                            let who = whos[next(&mut x) as usize % whos.len()];
                            let g = mgs[next(&mut x) as usize % mgs.len()];
                            format!("UPDATE m SET who = '{who}' WHERE g = '{g}'")
                        }
                        5 => {
                            let id = 1 + next(&mut x) % (counter - 1);
                            format!("DELETE FROM o WHERE id = {id}")
                        }
                        6 => {
                            let g = mgs[next(&mut x) as usize % mgs.len()];
                            let who = whos[next(&mut x) as usize % whos.len()];
                            format!("DELETE FROM m WHERE g = '{g}' AND who = '{who}'")
                        }
                        7 => {
                            let h = hs[next(&mut x) as usize % hs.len()];
                            let tag = tags[next(&mut x) as usize % tags.len()];
                            format!("INSERT INTO n VALUES ('{h}', '{tag}')")
                        }
                        _ => {
                            let h = hs[next(&mut x) as usize % hs.len()];
                            format!("DELETE FROM n WHERE h = '{h}'")
                        }
                    }]
                };
                for sql in &steps {
                    if sql.starts_with("BEGIN") {
                        run_sql(&app, &node, sql).await.unwrap();
                    } else {
                        run(sql.clone()).await;
                    }
                    same(&app, &node, &views, &format!("after step {i}: {sql}")).await;
                }
                if (i + 1) % 50 == 0 {
                    app.tier_all(0).await.unwrap();
                    same(&app, &node, &views, &format!("tier after step {i}")).await;
                }
            }
            // (none worked out whole, but the two of views of a table joined twice: `rerun::shape`, `plain_joins`)
            let whole = crate::rerun::WHOLE.lock().unwrap().clone();
            for name in ["lw", "two", "lr"] {
                assert!(!whole.contains(&format!("{}/{name}", lake.url)), "{name} was worked out whole: {whole:?}");
            }
            for name in ["tw", "tr"] {
                assert!(whole.contains(&format!("{}/{name}", lake.url)), "{name} joins m twice: worked out whole");
            }
            for (name, ..) in views {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// F2 on tables the writes reach from both sides of an outer join: an append table and a keyed one, NULL keys on both
    /// sides, a key that goes 0 → n → 0 and n → 0 → n in one transaction, matches moved by keyed UPDATEs, and a table
    /// read inside a nested join on the padded side. Each view equal to its query after every step and a tiering round; the
    /// ones kept from the change (their source on no NULL side) never worked out whole, the others run whole.
    #[tokio::test]
    async fn outer_joins_of_an_append_and_a_keyed_table() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            run("CREATE TABLE o2 (id BIGINT, g VARCHAR, v BIGINT)".into()).await;
            run("CREATE TABLE mk (id BIGINT PRIMARY KEY, g VARCHAR, who VARCHAR)".into()).await;
            run("CREATE TABLE k3 (who VARCHAR, tag VARCHAR)".into()).await;
            run("INSERT INTO k3 VALUES ('p', 't1'), ('q', 't2'), ('w', 't3')".into()).await;
            // (name, the columns compared, the query)
            let views = [
                ("fg", "g, n, nk, s", "SELECT coalesce(o2.g, mk.g) AS g, count(o2.id) AS n, count(mk.id) AS nk, sum(o2.v) AS s FROM o2 FULL JOIN mk ON o2.g = mk.g GROUP BY coalesce(o2.g, mk.g)"),
                ("rg", "g, n, hi", "SELECT mk.g, count(o2.id) AS n, max(o2.v) AS hi FROM o2 RIGHT JOIN mk ON o2.g = mk.g GROUP BY mk.g"),
                ("lw", "who, n, s", "SELECT mk.who, count(*) AS n, sum(o2.v) AS s FROM o2 LEFT JOIN mk ON o2.g = mk.g GROUP BY mk.who"),
                ("lr", "id, v, who", "SELECT o2.id, o2.v, mk.who FROM o2 LEFT JOIN mk ON o2.g = mk.g"),
                ("nj", "tag, n", "SELECT k3.tag, count(o2.id) AS n FROM o2 RIGHT JOIN (mk LEFT JOIN k3 ON mk.who = k3.who) ON o2.g = mk.g GROUP BY k3.tag"),
                ("ne", "g, n", "SELECT o2.g, count(mk.id) AS n FROM o2 LEFT JOIN mk ON o2.v >= mk.id GROUP BY o2.g"),
            ];
            for (name, _, sql) in &views {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {sql}")).await;
            }
            let steps = [
                "INSERT INTO o2 VALUES (1, NULL, 1), (2, 'a', 2)",
                "INSERT INTO mk VALUES (1, NULL, 'n'), (2, 'a', 'p')",
                "BEGIN; INSERT INTO o2 VALUES (3, 'q', 3); INSERT INTO mk VALUES (3, 'q', 'w'); COMMIT",
                "BEGIN; INSERT INTO mk VALUES (4, 'r', 'x'), (5, 'r', 'y'); INSERT INTO o2 VALUES (4, 'r', 4); DELETE FROM mk WHERE g = 'r'; COMMIT",
                "BEGIN; DELETE FROM mk WHERE g = 'a'; INSERT INTO mk VALUES (6, 'a', 'p2'); COMMIT",
                "UPDATE mk SET g = NULL WHERE id = 3",
                "UPDATE mk SET g = 'r' WHERE id = 1",
                "DELETE FROM mk WHERE id = 6",
                "UPDATE o2 SET g = NULL WHERE id = 2",
                "BEGIN; UPDATE o2 SET g = 'q' WHERE id = 1; UPDATE mk SET g = 'q' WHERE id = 2; DELETE FROM o2 WHERE id = 4; COMMIT",
                "UPDATE k3 SET tag = 't9' WHERE who = 'p'",
                "DELETE FROM k3 WHERE who = 'q'",
                "INSERT INTO k3 VALUES ('q', 't2')",
            ];
            for sql in steps {
                if sql.starts_with("BEGIN") {
                    run_sql(&app, &node, sql).await.unwrap();
                } else {
                    run(sql.to_string()).await;
                }
                same(&app, &node, &views, sql).await;
            }
            app.tier_all(0).await.unwrap();
            same(&app, &node, &views, "after a tiering round").await;
            // (the ones kept from the change never worked out whole: `rerun::WHOLE` names the views a write had to work out
            // again; o2 is on a NULL side of fg, rg and nj, which run whole)
            let whole = crate::rerun::WHOLE.lock().unwrap().clone();
            for (name, ..) in views {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert_eq!(v.rerun.is_some(), matches!(name, "fg" | "rg" | "nj"), "{name}: run whole when o2 is padded");
                assert!(!whole.contains(&format!("{}/{name}", lake.url)), "{name} was worked out whole: {whole:?}");
            }
            for (name, ..) in views {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// G1d: what a run of a view kept by key reads, counted from the lake's records with no file read
    /// (`rerun::sized`), in the log and in files; a change of most of the table is run whole (`rules_of_change::pick`,
    /// `rerun::to_run`), unless a WHERE under the view's keys may leave it out of every key (`Change::cut`), and the views
    /// stay their queries.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_runs_change_is_counted_from_the_lakes_records() {
        use crate::rerun::Work;
        use crate::rules_of_change::{pick, Change, Pick};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            let views = [("med", "SELECT g, median(v) AS m FROM o GROUP BY g"), ("low", "SELECT g, median(v) AS m FROM o WHERE g = 'c' GROUP BY g")];
            let tables = vec!["o".to_string()];
            // (each view equals its query, after the leader's turns at it: a guest runs no loop)
            let caught_up = |after: &'static str| {
                let (app, rows) = (app.clone(), &rows);
                async move {
                    for (name, query) in views {
                        let want = rows(format!("SELECT g, m FROM ({query}) ORDER BY g")).await;
                        let mut got = String::new();
                        for _ in 0..400 {
                            app.run_tasks().await.unwrap();
                            got = rows(format!("SELECT g, m FROM {name} ORDER BY g")).await;
                            if got == want {
                                break;
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        }
                        assert!(got == want, "{name} after {after}: {got} != {want}");
                    }
                    // (and no run of either still going: one `run_tasks` took that starts after the next write would take it in)
                    for _ in 0..400 {
                        if !views.iter().any(|(name, _)| crate::rerun::running(&app.lake, name)) {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    assert!(!views.iter().any(|(name, _)| crate::rerun::running(&app.lake, name)), "a run still going after {after}");
                }
            };
            // (a view's producer's mark, by its job id (J5a): its last run's `done`)
            async fn mark(lake: &crate::store::Lake, name: &str) -> u64 {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(crate::views::job_id(name, &v)))).await.unwrap().unwrap()
            }
            // (what a run of `name` as of `now` works out from its last run's `done`, and why)
            async fn ran(lake: &crate::store::Lake, name: &str, done: u64, now: u64) -> (Work, String) {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                crate::rerun::to_run(lake, name, &v, v.rerun.as_ref().unwrap(), Some(done), now, false, false).await.unwrap().expect("a run")
            }
            run("CREATE TABLE o (g VARCHAR, v BIGINT)".into()).await;
            run("INSERT INTO o VALUES ('a', 1), ('a', 2), ('b', 3), ('c', 4)".into()).await;
            for (name, query) in views {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {query}")).await;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert!(v.rerun.as_ref().unwrap().full.is_none(), "{name}: kept by key");
            }
            caught_up("made").await;
            let done = mark(&lake, "med").await;
            // (three rows, all in the log)
            run("INSERT INTO o VALUES ('a', 5), ('d', 6), ('d', 7)".into()).await;
            let now = lake.visible();
            let (moved, c, _) = crate::rerun::sized(&lake, "med", &tables, done, now).await.unwrap();
            assert_eq!((moved, c), (true, Change { wrote: 3, took: 0, tables: 7, view: 3, ..Default::default() }), "all in the log");
            assert_eq!(crate::rerun::sized(&lake, "med", &tables, now, now).await.unwrap(), (false, Change::default(), false), "nothing moved: nothing counted");
            let (w, why) = ran(&lake, "med", done, now).await;
            assert!(matches!(w, Work::Keys(_)), "{why}");
            assert_eq!(why, pick(&c).1);
            // (the same three, in files now)
            app.tier_all(0).await.unwrap();
            assert_eq!(crate::rerun::sized(&lake, "med", &tables, done, now).await.unwrap(), (true, Change { wrote: 3, took: 0, tables: 7, view: 3, ..Default::default() }, false), "in files now");
            caught_up("three rows").await;
            let done = mark(&lake, "med").await;
            // (thirty rows, most of the table: run whole)
            let thirty = (0..30).map(|i| format!("('{}', {i})", ["a", "b", "e"][i % 3])).collect::<Vec<_>>().join(", ");
            run(format!("INSERT INTO o VALUES {thirty}")).await;
            let now = lake.visible();
            let (moved, c, _) = crate::rerun::sized(&lake, "med", &tables, done, now).await.unwrap();
            assert!(moved, "{c:?}");
            assert_eq!((c.wrote, c.took, c.tables), (30, 0, 37), "{c:?}");
            assert_eq!(pick(&c).0, Pick::Whole, "{}", pick(&c).1);
            let (w, why) = ran(&lake, "med", done, now).await;
            assert!(matches!(w, Work::Every), "{why}");
            assert_eq!(why, pick(&c).1);
            // (none of the thirty is 'c': they touch no key of `low`, whose WHERE may leave them out of every key)
            let d = mark(&lake, "low").await;
            let (_, l, _) = crate::rerun::sized(&lake, "low", &tables, d, now).await.unwrap();
            let (w, why) = ran(&lake, "low", d, now).await;
            assert!(matches!(w, Work::Keys(_)), "{why}");
            assert_eq!(why, pick(&Change { cut: true, ..l }).1);
            caught_up("thirty rows").await;
            // (G1d-2: a view.rerun run's row says its pick (`recorded_why`), but a commit's runs fold into their minute's row, written
            // when the minute is over: the asserts above, `to_run`'s pick as the run gets it, are what this test can see of it)
            for name in ["med", "low"] {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// G1e: a run of a view of a window over a RANGE frame reads, of the one key a row written touched, only the rows within
    /// the span the frame reaches from it (`rerun::Span`), where before it read every row of the key, and the view stays its
    /// query (the plan's one changed key in 10M rows, here 100,000).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn range_window_reads_the_span() {
        use crate::rerun::Work;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            let query = "SELECT k, t, x, sum(x) OVER (PARTITION BY k ORDER BY t RANGE BETWEEN 100 PRECEDING AND CURRENT ROW) AS s FROM ev";
            // (the view's two queries, and the same over its query)
            let pairs = |src: &str| {
                [format!("SELECT k, count(*) AS n, sum(s) AS total FROM {src} GROUP BY k ORDER BY k"), format!("SELECT t, x, s FROM {src} WHERE k = 'k1' AND t BETWEEN 49800 AND 50300 ORDER BY t, x")]
            };
            let same = |after: &'static str| {
                let (app, rows) = (app.clone(), &rows);
                async move {
                    for (got_sql, want_sql) in pairs("roll").into_iter().zip(pairs(&format!("({query}) AS q"))) {
                        let want = rows(want_sql).await;
                        let mut got = String::new();
                        for _ in 0..400 {
                            app.run_tasks().await.unwrap();
                            got = rows(got_sql.clone()).await;
                            if got == want {
                                break;
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        }
                        assert!(got == want, "roll after {after}: {got_sql}: {got} != {want}");
                    }
                }
            };
            // (a view's producer's mark, by its job id (J5a): its last run's `done`)
            async fn mark(lake: &crate::store::Lake, name: &str) -> u64 {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(crate::views::job_id(name, &v)))).await.unwrap().unwrap()
            }
            // (what a run of `name` as of `now` works out from its last run's `done`, and why)
            async fn ran(lake: &crate::store::Lake, name: &str, done: u64, now: u64) -> (Work, String) {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                crate::rerun::to_run(lake, name, &v, v.rerun.as_ref().unwrap(), Some(done), now, false, false).await.unwrap().expect("a run")
            }
            // (rows into the run's window, from its own metrics, and rows out of the run)
            async fn windowed(lake: &crate::store::Lake, name: &str, now: u64, work: &Work) -> (usize, usize) {
                use datafusion::physical_plan::ExecutionPlan;
                fn into_window(p: &std::sync::Arc<dyn ExecutionPlan>) -> usize {
                    let here = if p.name().contains("WindowAggExec") { p.metrics().and_then(|m| m.output_rows()).unwrap_or(0) } else { 0 };
                    here + p.children().into_iter().map(into_window).sum::<usize>()
                }
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                let (touched, _) = crate::rerun::as_scan(work).await.unwrap();
                let (ctx, plan) = crate::rerun::work_plan(lake, &v, now, touched.as_ref()).await.unwrap();
                let df = ctx.execute_logical_plan(plan).await.unwrap();
                let task = std::sync::Arc::new(df.task_ctx());
                let exec = df.create_physical_plan().await.unwrap();
                let out = datafusion::physical_plan::collect(exec.clone(), task).await.unwrap();
                (into_window(&exec), out.iter().map(|b| b.num_rows()).sum())
            }
            run("CREATE TABLE ev (k VARCHAR, t BIGINT, x BIGINT)".into()).await;
            run("INSERT INTO ev SELECT 'k' || CAST(value % 4 AS VARCHAR) AS k, value AS t, value % 10 AS x FROM range(100000)".into()).await;
            app.tier_all(0).await.unwrap();
            run(format!("CREATE MATERIALIZED VIEW roll AS {query}")).await;
            let v: crate::views::View = lake.cat.get(&crate::views::view_key("roll")).await.unwrap().unwrap();
            assert!(v.rerun.as_ref().unwrap().full.is_none(), "roll: kept by key");
            same("made").await;
            let done = mark(&lake, "roll").await;
            run("INSERT INTO ev VALUES ('k1', 50001, 7)".into()).await;
            let now = lake.visible();
            let (w, why) = ran(&lake, "roll", done, now).await;
            let Work::Span(keys, s) = &w else { panic!("not by its span: {why}") };
            let i = |v: i64| datafusion::common::ScalarValue::Int64(Some(v));
            assert_eq!((s.read.clone(), s.out.clone()), ((i(49901), i(50101)), (i(50001), i(50101))), "{why}");
            assert!(why.ends_with("their rows read only where the frames of the rows changed reach: t from 49901 to 50101"), "{why}");
            assert_eq!(windowed(&lake, "roll", now, &w).await, (52, 27), "the span: read, and worked out");
            assert_eq!(windowed(&lake, "roll", now, &Work::Keys(keys.clone())).await, (25_001, 25_001), "the whole key: as before");
            same("one row").await;
            run("DROP MATERIALIZED VIEW roll".into()).await;
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// G1e: views of windows over RANGE frames (ascending, descending wholly FOLLOWING, over a timestamp; each with a count)
    /// equal their queries after seeded random writes at and across their spans' edges, rows with no ORDER BY value among
    /// them, and tiering; most runs go by their span.
    #[tokio::test]
    async fn a_frames_span_equals_a_whole_run() {
        fn next(x: &mut u64) -> u64 {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
            *x
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            // (a view's producer's mark, by its job id (J5a): its last run's `done`)
            async fn mark(lake: &crate::store::Lake, name: &str) -> u64 {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(crate::views::job_id(name, &v)))).await.unwrap().unwrap()
            }
            // (how a run of `name` as of now goes: its work's kind, or none at all)
            async fn way(lake: &crate::store::Lake, name: &str) -> &'static str {
                use crate::rerun::Work;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                let done = mark(lake, name).await;
                match crate::rerun::to_run(lake, name, &v, v.rerun.as_ref().unwrap(), Some(done), lake.visible(), false, false).await.unwrap() {
                    None => "none",
                    Some((Work::Span(..), _)) => "span",
                    Some((Work::Keys(_), _)) => "keys",
                    Some((Work::Every, _)) => "every",
                    Some((Work::Top(..), _)) => "top",
                }
            }
            run("CREATE TABLE ev (id BIGINT, k VARCHAR, t BIGINT, ts TIMESTAMP, x BIGINT)".into()).await;
            let ts_of = |t: u64| format!("TIMESTAMP '2026-01-01 00:00:00' + INTERVAL '{t} seconds'");
            let ks = ["a", "b", "c"];
            let seed: Vec<String> = (1..=40u64).map(|i| format!("({i}, '{}', {}, {}, {})", ks[(i % 3) as usize], i % 20, ts_of(i % 20), i % 7)).collect();
            run(format!("INSERT INTO ev VALUES {}", seed.join(", "))).await;
            let w = "OVER (PARTITION BY k ORDER BY t RANGE BETWEEN 3 PRECEDING AND 2 FOLLOWING)";
            let wd = "OVER (PARTITION BY k ORDER BY t DESC RANGE BETWEEN 1 FOLLOWING AND 4 FOLLOWING)";
            let wt = "OVER (PARTITION BY k ORDER BY ts RANGE BETWEEN INTERVAL '5 seconds' PRECEDING AND CURRENT ROW)";
            // (name, the columns compared, the query: each count moves with every row into or out of a frame)
            let views = [
                ("sp", "id, k, t, x, s, n", format!("SELECT id, k, t, x, sum(x) {w} AS s, count(*) {w} AS n FROM ev")),
                ("sd", "id, k, t, hi, n", format!("SELECT id, k, t, max(x) {wd} AS hi, count(*) {wd} AS n FROM ev")),
                ("st", "id, k, ts, lo, n", format!("SELECT id, k, ts, min(x) {wt} AS lo, count(*) {wt} AS n FROM ev")),
            ];
            for (name, _, query) in &views {
                run(format!("CREATE MATERIALIZED VIEW {name} AS {query}")).await;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert!(v.rerun.as_ref().unwrap().full.is_none(), "{name}: kept by key");
            }
            // (each view equals its query, after the leader's turns at it: a guest runs no loop)
            let caught_up = |after: String| {
                let (app, rows, views) = (app.clone(), &rows, &views);
                async move {
                    for (name, cols, query) in views.iter() {
                        let want = rows(format!("SELECT * FROM ({query}) ORDER BY id")).await;
                        let mut got = String::new();
                        for _ in 0..400 {
                            app.run_tasks().await.unwrap();
                            got = rows(format!("SELECT {cols} FROM {name} ORDER BY id")).await;
                            if got == want {
                                break;
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        }
                        assert!(got == want, "{name} after {after}: {got} != {want}");
                    }
                }
            };
            caught_up("made".into()).await;
            let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
            let mut counter: u64 = 41; // (the next unused id)
            let mut tally = std::collections::BTreeMap::<String, usize>::new();
            for i in 0..120 {
                let (op, t, id, k, val) = (next(&mut x) % 7, next(&mut x) % 24, 1 + next(&mut x) % (counter - 1), ks[next(&mut x) as usize % 3], next(&mut x) % 10);
                let sql = match op {
                    0 => {
                        let n = 1 + next(&mut x) % 3;
                        let mut vals = vec![];
                        for _ in 0..n {
                            let (ti, ki, xi) = (next(&mut x) % 24, ks[next(&mut x) as usize % 3], next(&mut x) % 10);
                            let (tv, tsv) = match next(&mut x) % 10 == 0 {
                                true => ("NULL".to_string(), "NULL".to_string()),
                                false => (ti.to_string(), ts_of(ti)),
                            };
                            vals.push(format!("({counter}, '{ki}', {tv}, {tsv}, {xi})"));
                            counter += 1;
                        }
                        format!("INSERT INTO ev VALUES {}", vals.join(", "))
                    }
                    1 => format!("UPDATE ev SET x = {val} WHERE id = {id}"),
                    2 => format!("UPDATE ev SET t = {t}, ts = {} WHERE id = {id}", ts_of(t)),
                    3 => format!("UPDATE ev SET k = '{k}' WHERE id = {id}"),
                    4 => format!("DELETE FROM ev WHERE id = {id}"),
                    5 => format!("UPDATE ev SET t = t + 3, ts = ts + INTERVAL '3 seconds' WHERE id = {id}"),
                    _ => format!("DELETE FROM ev WHERE k = '{k}' AND t = {t}"),
                };
                run(sql.clone()).await;
                for (name, _, _) in &views {
                    *tally.entry(format!("{name} {}", way(&lake, name).await)).or_default() += 1;
                }
                if (i + 1) % 40 == 0 {
                    app.tier_all(0).await.unwrap();
                }
                caught_up(format!("step {i}: {sql}")).await;
            }
            eprintln!("G1e spans: {tally:?}");
            for (name, _, _) in &views {
                let spans = tally.get(&format!("{name} span")).copied().unwrap_or(0);
                assert!(spans >= 10, "{name} went by its span {spans} times: {tally:?}");
            }
            for (name, _, _) in &views {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// M10a: a materialized view with a key and no SCD type (type 1, the default) keeps each key's newest row of its query:
    /// by `sequence_by` (a late row stays behind), else by the commit that changed it; a key whose newest row `delete_when`
    /// holds for is gone; over a join too. After every write each equals its query ranked so; while rows are only added the
    /// one-table views keep their newest rows from the change (`top.rs`, commit order too). SHOW CREATE says it as written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_keyed_view_keeps_each_keys_newest_row() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE clicks (u VARCHAR, page VARCHAR, ts BIGINT)".into()).await;
            run("CREATE TABLE changes (id BIGINT, name VARCHAR, at BIGINT, op VARCHAR)".into()).await;
            run("CREATE TABLE customers (id BIGINT, name VARCHAR)".into()).await;
            run("CREATE TABLE addresses (customer_id BIGINT, city VARCHAR)".into()).await;
            run("INSERT INTO clicks VALUES ('a', 'home', 10), ('b', 'home', 11)".into()).await; // (rows its first run reads)
            run("INSERT INTO customers VALUES (1, 'ann'), (2, 'bo')".into()).await;
            run("INSERT INTO addresses VALUES (1, 'oslo')".into()).await;
            // (each view, its columns, and its query ranked as it keeps it)
            let views = [
                ("last", "(PRIMARY KEY (u)) WITH (sequence_by = ts)", "SELECT u, page, ts FROM clicks", "u, page, ts",
                    "SELECT u, page, ts FROM (SELECT *, row_number() OVER (PARTITION BY u ORDER BY ts DESC) AS r FROM clicks) WHERE r = 1"),
                ("cur", "(PRIMARY KEY (u))", "SELECT u, page FROM clicks WHERE page <> 'gone'", "u, page",
                    "SELECT u, page FROM (SELECT *, row_number() OVER (PARTITION BY u ORDER BY _version DESC) AS r FROM clicks WHERE page <> 'gone') WHERE r = 1"),
                ("dim", "(PRIMARY KEY (id)) WITH (sequence_by = at, delete_when = gone)", "SELECT id, name, at, op = 'D' AS gone FROM changes", "id, name, at",
                    "SELECT id, name, at FROM (SELECT *, row_number() OVER (PARTITION BY id ORDER BY at DESC) AS r FROM (SELECT id, name, at, op = 'D' AS gone FROM changes)) WHERE r = 1 AND NOT gone"),
                ("cust", "(PRIMARY KEY (id))", "SELECT c.id, c.name, a.city FROM customers c JOIN addresses a ON a.customer_id = c.id", "id, name, city",
                    "SELECT id, name, city FROM (SELECT c.id, c.name, a.city, row_number() OVER (PARTITION BY c.id ORDER BY greatest(c._version, a._version) DESC) AS r FROM customers c JOIN addresses a ON a.customer_id = c.id) WHERE r = 1"),
            ];
            for (name, list, query, _, _) in &views {
                run(format!("CREATE MATERIALIZED VIEW {name} {list} AS {query}")).await;
            }
            let same = |name: &'static str, columns: &'static str, reference: &'static str, after: &'static str| {
                let (app, rows) = (app.clone(), &rows);
                async move {
                    let want = rows(format!("SELECT {columns} FROM ({reference}) ORDER BY {columns}")).await;
                    for _ in 0..400 {
                        app.run_tasks().await.unwrap(); // (the leader's turn at its views: a guest runs no loop)
                        if rows(format!("SELECT {columns} FROM {name} ORDER BY {columns}")).await == want {
                            return;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    panic!("{name} after {after}: {} != {want}", rows(format!("SELECT {columns} FROM {name} ORDER BY {columns}")).await);
                }
            };
            for sql in ["made", "INSERT INTO clicks VALUES ('a', 'cart', 20)", "INSERT INTO clicks VALUES ('a', 'late', 5), ('c', 'home', 1)",
                "INSERT INTO clicks VALUES ('b', 'pay', 9)", "tier", "UPDATE clicks SET page = 'basket' WHERE page = 'cart'", "DELETE FROM clicks WHERE page = 'pay'",
                "INSERT INTO clicks VALUES ('c', 'gone', 30)", "DELETE FROM clicks WHERE u = 'b'",
                "INSERT INTO changes VALUES (1, 'ann', 1, 'I'), (2, 'bo', 1, 'I')", "INSERT INTO changes VALUES (1, 'anne', 2, 'U')", "INSERT INTO changes VALUES (2, 'bo', 3, 'D')",
                "INSERT INTO changes VALUES (2, 'old', 2, 'U')", "INSERT INTO changes VALUES (2, 'bob', 4, 'I')", "DELETE FROM changes WHERE at = 4",
                "INSERT INTO addresses VALUES (2, 'rome')", "UPDATE customers SET name = 'anna' WHERE id = 1", "INSERT INTO addresses VALUES (1, 'bergen')",
                "DELETE FROM addresses WHERE city = 'bergen'", "tier"] {
                match sql {
                    "made" => {}
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => run(sql.into()).await,
                }
                for (name, _, _, columns, reference) in views {
                    same(name, columns, reference, sql).await;
                }
            }
            let ran = crate::rerun::FROM_CHANGE.lock().unwrap().clone();
            for name in ["last", "cur"] {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                let r = v.rerun.as_ref().expect("kept by key");
                assert!(r.full.is_none() && r.keys == ["u"], "{name}: by key, {r:?}");
                assert!(ran.contains(&r.id), "{name}: its newest rows were kept from the change while rows were only added ({})", r.reason);
                assert!(r.reason.contains(if name == "cur" { "newest row" } else { "first row" }), "{name}: {}", r.reason);
            }
            // (a key's newest row over tables joined on the key: that key's rows of each, so kept by key too, each table's
            // writes working out the keys they touched)
            let v: crate::views::View = lake.cat.get(&crate::views::view_key("cust")).await.unwrap().unwrap();
            let r = v.rerun.as_ref().expect("kept by key");
            assert!(r.full.is_none() && r.keys == ["id"] && r.joins.len() == 2, "cust: by key over its join, {r:?}");
            for (name, list, query, columns, _) in &views {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                let meta = lake.cat.meta(&crate::store::table_key(name)).await.unwrap().unwrap();
                let said = crate::objects::materialized_sql(name, &v, Some(&meta));
                let key = list.split(" WITH").next().unwrap();
                assert!(said.contains(&format!("\n  {}\n)", &key[1..key.len() - 1])) && said.contains(&format!("AS\n{query}")), "{name}: {said}");
                assert_eq!(said.contains(" WITH ("), list.contains("WITH"), "{name}: {said}");
                let shown: Vec<String> = meta.columns().map(|(c, _)| c.to_string()).filter(|c| !c.starts_with('_')).collect();
                assert_eq!(shown.join(", "), *columns, "{name}: its columns are its query's, without delete_when's");
                // (made again the same, asked again: nothing; with another key, refused)
                run(format!("CREATE MATERIALIZED VIEW IF NOT EXISTS {name} {list} AS {query}")).await;
            }
            for name in ["cust", "dim", "cur", "last"] {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A view over a table with a renamed column is read through `query::named`'s view, not its scan: its window and its
    /// ORDER BY … LIMIT still look across the table's rows, so each write works them out whole, and a DELETE is allowed.
    /// A change's rows, in SQL's columns, take that view's place (`rerun::cut_read`): the first rows kept from an insert
    /// and the keys a window partitioned by the renamed column works out come out of the column's values, not NULLs (a
    /// GROUP BY on it, kept from each change, too). After every write each equals its query, and the refresh each takes
    /// says so.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_view_over_a_renamed_column_looks_across_its_rows() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE t (a BIGINT, v BIGINT)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO t VALUES (1, 10), (1, 11), (2, 20)").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE t RENAME COLUMN v TO w").await.unwrap();
            // (name, query, its columns)
            let views = [
                ("r", "SELECT a, w, row_number() OVER (PARTITION BY a ORDER BY w DESC) AS rn FROM t", "a, w, rn"),
                ("top2", "SELECT a, w FROM t ORDER BY w DESC LIMIT 2", "a, w"),
                ("g", "SELECT w, count(*) AS n FROM t GROUP BY w", "w, n"),
                ("p", "SELECT a, w, row_number() OVER (PARTITION BY w ORDER BY a) AS rn FROM t", "a, w, rn"),
            ];
            for (name, query, _) in views {
                run_sql(&app, &node, &format!("CREATE MATERIALIZED VIEW {name} AS {query}")).await.unwrap();
            }
            let same = |name: &'static str, columns: &'static str, reference: &'static str, after: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let want = run_sql(&app, &node, &format!("SELECT {columns} FROM ({reference}) ORDER BY {columns}")).await.unwrap();
                    let mut got = String::new();
                    for _ in 0..400 {
                        app.run_tasks().await.unwrap(); // (the leader's turn at its views: a guest runs no loop)
                        got = run_sql(&app, &node, &format!("SELECT {columns} FROM {name} ORDER BY {columns}")).await.unwrap();
                        if got == want {
                            return;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    }
                    panic!("{name} after {after}: {got} != {want}");
                }
            };
            for sql in ["made", "INSERT INTO t VALUES (1, 12), (2, 21)", "DELETE FROM t WHERE w = 10", "INSERT INTO t VALUES (3, 5)",
                "tier", "UPDATE t SET w = 30 WHERE a = 3"] {
                match sql {
                    "made" => {}
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => _ = run_sql(&app, &node, sql).await.unwrap(),
                }
                for (name, query, columns) in views {
                    same(name, columns, query, sql).await;
                }
            }
            // (a row written while rows are only added is kept from the change; a delete or an update works the whole view out)
            for (name, refresh) in [("r", "by key"), ("top2", "full"), ("g", "incremental"), ("p", "by key")] {
                let flow = run_sql(&app, &node, &format!("SELECT refresh FROM pondra.flows WHERE name = '{name}'")).await.unwrap();
                assert_eq!(flow, refresh, "{name}: its refresh over a renamed column");
            }
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// The node's runner (`jobs::start`) runs each kind of job it is due: a view `cust` is kept by it, and a backup
    /// (`frozen`) runs none, so a row written meanwhile is kept only once the lake is a lake again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_runner_runs_each_kind_and_a_backup_runs_none() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE customers (id BIGINT, name VARCHAR)".into()).await;
            run("CREATE TABLE addresses (customer_id BIGINT, city VARCHAR)".into()).await;
            run("INSERT INTO customers VALUES (1, 'ann'), (2, 'bo')".into()).await;
            run("INSERT INTO addresses VALUES (1, 'oslo')".into()).await;
            run("CREATE MATERIALIZED VIEW cust (PRIMARY KEY (id)) AS SELECT c.id, c.name, a.city FROM customers c JOIN addresses a ON a.customer_id = c.id".into()).await;
            run("INSERT INTO addresses VALUES (2, 'rome')".into()).await; // (a row the view doesn't have yet: no runner has run since)
            lake.cat.frozen.store(true, std::sync::atomic::Ordering::Relaxed);
            crate::jobs::start(&app, true, false, crate::jobs::Paces { quiet: std::time::Duration::from_millis(50), round: None, every: None });
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert!(!rows("SELECT id, city FROM cust ORDER BY id".into()).await.contains("rome"), "a backup runs no job");
            lake.cat.frozen.store(false, std::sync::atomic::Ordering::Relaxed);
            let mut kept = false;
            for _ in 0..400 {
                if rows("SELECT id, city FROM cust ORDER BY id".into()).await.contains("rome") {
                    kept = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            assert!(kept, "the runner keeps the view once the lake is no backup: {}", rows("SELECT id, city FROM cust ORDER BY id".into()).await);
            run("DROP MATERIALIZED VIEW cust".into()).await;
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// M10b: a view with a key and `scd = 2` (no sequence_by) keeps a version of each key's row from each commit that changed
    /// it, one only when a value changed: two commits in one run each give theirs; a gone key's version ends, and one back
    /// opens another; `track` opens one only when its columns change, updating the open one in place for another column;
    /// `scd = 0` keeps each key's first row until it leaves. A view over a join (run whole) steps through its commits too.
    /// Each version's times are the commits' times; SHOW CREATE says it as written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_keyed_view_keeps_a_version_from_each_commit() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            // (each row as `id name city start end`, the times in µs, NULL as -)
            let lines = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap();
                    let bs = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    let mut out = vec![];
                    for b in &bs {
                        for i in 0..b.num_rows() {
                            out.push(b.columns().iter().map(|c| match c.is_valid(i) {
                                true => datafusion::arrow::util::display::array_value_to_string(c, i).unwrap(),
                                false => "-".to_string(),
                            }).collect::<Vec<_>>().join(" "));
                        }
                    }
                    out
                }
            };
            let progress = |name: &'static str| {
                let lake = lake.clone();
                async move {
                    let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                    lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(crate::views::job_id(name, &v)))).await.unwrap().unwrap_or(0)
                }
            };
            let views = ["hist", "moves", "first", "lived"];
            // (each view's runs up to the last commit that moved its tables: customers', or for lived either's)
            let settle = |customers: u64, either: u64| {
                let (app, progress) = (app.clone(), &progress);
                async move {
                    for name in views {
                        let upto = if name == "lived" { either } else { customers };
                        for i in 0.. {
                            app.run_tasks().await.unwrap(); // (the leader's turn at its views: a guest runs no loop)
                            if progress(name).await >= upto {
                                break;
                            }
                            assert!(i < 400, "{name}: its runs never reached commit {upto}");
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        }
                    }
                }
            };
            // (a commit's time, in µs)
            let at = |n: u64| {
                let lake = lake.clone();
                async move { lake.cat.segments(&crate::store::seg_key(n), &crate::store::seg_key(n + 1)).await.unwrap()[0].1.ts_ms as i64 * 1000 }
            };
            run("CREATE TABLE customers (id BIGINT, name VARCHAR, city VARCHAR)".into()).await;
            run("CREATE TABLE addresses (customer_id BIGINT, street VARCHAR)".into()).await;
            run("INSERT INTO customers VALUES (1, 'ann', 'oslo'), (2, 'bo', 'rome')".into()).await;
            run("INSERT INTO addresses VALUES (1, 'main st')".into()).await;
            let made = [
                ("hist", "(PRIMARY KEY (id)) WITH (scd = 2)", "SELECT id, name, city FROM customers"),
                ("moves", "(PRIMARY KEY (id)) WITH (scd = 2, track = (city))", "SELECT id, name, city FROM customers"),
                ("first", "(PRIMARY KEY (id)) WITH (scd = 0)", "SELECT id, name, city FROM customers"),
                ("lived", "(PRIMARY KEY (id)) WITH (scd = 2)", "SELECT c.id, a.street FROM customers c JOIN addresses a ON a.customer_id = c.id"),
            ];
            let v0 = lake.visible();
            for (name, list, query) in &made {
                run(format!("CREATE MATERIALIZED VIEW {name} {list} AS {query}")).await;
            }
            settle(v0, v0).await;
            // (each view's first versions open as of its first run)
            let mut s0 = std::collections::BTreeMap::new();
            for name in ["hist", "moves", "lived"] {
                s0.insert(name, lines(format!("SELECT CAST(min(__start_at) AS BIGINT) FROM {name}")).await[0].clone());
            }
            let mut c = vec![];
            for sql in ["UPDATE customers SET city = 'bergen' WHERE id = 1", "UPDATE customers SET city = 'paris' WHERE id = 1"] {
                run(sql.into()).await;
                c.push(lake.visible());
            }
            settle(c[1], c[1]).await; // (both commits in one run: a version each)
            for sql in ["UPDATE customers SET name = 'bob' WHERE id = 2", "DELETE FROM customers WHERE id = 1", "INSERT INTO customers VALUES (1, 'ann', 'oslo')",
                "UPDATE customers SET city = city", "INSERT INTO addresses VALUES (2, 'side st')"] {
                run(sql.into()).await;
                c.push(lake.visible());
                settle(c[c.len().min(6) - 1], c[c.len() - 1]).await;
            }
            _ = app.tier_all(0).await.unwrap();
            for _ in 0..3 {
                app.run_tasks().await.unwrap(); // (a run after the tables are tiered: nothing new)
            }
            let mut t = vec![];
            for n in &c {
                t.push(at(*n).await.to_string());
            }
            let (a, b, cc, d, e, g) = (&t[0], &t[1], &t[2], &t[3], &t[4], &t[6]);
            let q = |name: &str, cols: &str| format!("SELECT {cols}, CAST(__start_at AS BIGINT), CAST(__end_at AS BIGINT) FROM {name} ORDER BY id, __start_at, __end_at NULLS LAST");
            let h = &s0["hist"];
            assert_eq!(lines(q("hist", "id, name, city")).await, [
                format!("1 ann oslo {h} {a}"), format!("1 ann bergen {a} {b}"), format!("1 ann paris {b} {d}"), format!("1 ann oslo {e} -"),
                format!("2 bo rome {h} {cc}"), format!("2 bob rome {cc} -"),
            ], "hist: a version from each commit that changed a value, none from one that changed none");
            let m = &s0["moves"];
            assert_eq!(lines(q("moves", "id, name, city")).await, [
                format!("1 ann oslo {m} {a}"), format!("1 ann bergen {a} {b}"), format!("1 ann paris {b} {d}"), format!("1 ann oslo {e} -"),
                format!("2 bob rome {m} -"),
            ], "moves: a name changed in place, only a city opens a version");
            assert_eq!(lines("SELECT id, name, city FROM first ORDER BY id".into()).await, ["1 ann oslo", "2 bo rome"], "first: each key's first row, 1's again after it left");
            let l = &s0["lived"];
            assert_eq!(lines(q("lived", "id, street")).await, [format!("1 main st {l} {d}"), format!("1 main st {e} -"), format!("2 side st {g} -")], "lived: over a join, run whole");
            for (name, list, query) in &made {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                let meta = lake.cat.meta(&crate::store::table_key(name)).await.unwrap().unwrap();
                let said = crate::objects::materialized_sql(name, &v, Some(&meta));
                let with = list.split(" WITH ").nth(1).unwrap();
                assert!(said.contains("(\n  PRIMARY KEY (id)\n)") && said.contains(&format!(" WITH {with} AS\n{query}")), "{name}: {said}");
                let shown: Vec<String> = meta.columns().map(|(c, _)| c.to_string()).filter(|c| !c.starts_with("_") || c.starts_with("__")).collect();
                assert_eq!(shown.iter().any(|c| c == "__end_at"), *name != "first", "{name}: {shown:?}");
                run(format!("CREATE MATERIALIZED VIEW IF NOT EXISTS {name} {list} AS {query}")).await; // (asked again, the same: nothing)
            }
            for name in views {
                run(format!("DROP MATERIALIZED VIEW {name}")).await;
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// M18b2: a flush whose GROUP BY view's rows read a joined table goes back to be packed again when that table was written
    /// after it was packed (an append to the view's source, packed before an UPDATE of the joined table commits); a write to the
    /// joined table that works the view's groups out again goes back when the source was written after it was packed; and while
    /// such a write is packed and sequenced, appends to the source wait (`views::holding`). Packed again, each is right.
    #[tokio::test]
    async fn a_write_packed_before_a_joined_table_changed_is_packed_again() {
        use crate::log::{Append, Outcome, Src};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (lake, seq) = (app.lake.clone(), app.seq.clone().expect("the leader's sequencer"));
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |sql: &'static str| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            let right = || {
                let rows = &rows;
                async move { assert_eq!(rows("SELECT who, n, s FROM w ORDER BY who").await, rows("SELECT m.who, count(*) AS n, sum(o.v) AS s FROM o JOIN m ON o.g = m.g GROUP BY m.who ORDER BY who").await) }
            };
            run("CREATE TABLE o (g VARCHAR, v BIGINT)").await;
            run("CREATE TABLE m (g VARCHAR, who VARCHAR)").await;
            run("INSERT INTO m VALUES ('east', 'p'), ('west', 'q')").await;
            run("CREATE MATERIALIZED VIEW w AS SELECT m.who, count(*) AS n, sum(o.v) AS s FROM o JOIN m ON o.g = m.g GROUP BY m.who").await;
            run("INSERT INTO o VALUES ('east', 1), ('west', 2)").await;
            let mut n = 0;
            let mut append = |table: &str, sql_rows: Vec<(&str, &str)>| {
                n += 1;
                let schema = std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                    datafusion::arrow::datatypes::Field::new("g", datafusion::arrow::datatypes::DataType::Utf8, true),
                    match table {
                        "o" => datafusion::arrow::datatypes::Field::new("v", datafusion::arrow::datatypes::DataType::Int64, true),
                        _ => datafusion::arrow::datatypes::Field::new("who", datafusion::arrow::datatypes::DataType::Utf8, true),
                    },
                ]));
                let g = datafusion::arrow::array::StringArray::from(sql_rows.iter().map(|r| r.0).collect::<Vec<_>>());
                let second: datafusion::arrow::array::ArrayRef = match table {
                    "o" => std::sync::Arc::new(datafusion::arrow::array::Int64Array::from(sql_rows.iter().map(|r| r.1.parse::<i64>().unwrap()).collect::<Vec<_>>())),
                    _ => std::sync::Arc::new(datafusion::arrow::array::StringArray::from(sql_rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                };
                let batch = datafusion::arrow::record_batch::RecordBatch::try_new(schema, vec![std::sync::Arc::new(g), second]).unwrap();
                Append { table: table.into(), src: Src { producer: format!("m18b2-{n}"), seq: 1, prev: None, door: false, for_table: None }, batch, ack: tokio::sync::oneshot::channel().0, placed: None, rules: None, also: vec![], followed: None }
            };
            let outcome = |f: crate::log::Flush| {
                let seq = seq.clone();
                async move { seq.enqueue(f).await.unwrap().await.unwrap() }
            };
            let retried = |o: &Outcome| matches!(o, Outcome::Retry(r) if r.is_empty());

            // An append to o packed as m was, then m changes: it goes back, and packed again it reads m as it is.
            let early = append("o", vec![("east", "10")]);
            let packed = crate::log::pack(&lake, std::slice::from_ref(&early)).await.unwrap();
            assert!(packed.packed > 0, "packed as of a commit");
            run("UPDATE m SET who = 'q' WHERE g = 'east'").await;
            assert!(retried(&outcome(packed).await), "packed before m changed: packed again");
            assert!(matches!(outcome(crate::log::pack(&lake, &[early]).await.unwrap()).await, Outcome::Acks(_)));
            right().await;

            // A write to m that works w's groups out again, packed before an append to o commits: it goes back too.
            let write = append("m", vec![("east", "r")]);
            let reworked = crate::views::LOCKED.scope(true, crate::log::pack(&lake, std::slice::from_ref(&write))).await.unwrap();
            assert!(reworked.parts.iter().any(|p| p.table == "w" && p.rows > 0), "w's groups worked out again");
            run("INSERT INTO o VALUES ('east', 100)").await;
            assert!(retried(&outcome(reworked).await), "o written since: packed again");

            // While such a write holds o's appends (packed and sequenced), an append to o goes back; once it's in, it's taken.
            let hold = crate::views::LOCKED.scope(true, crate::views::holding(&lake, &seq, std::slice::from_ref(&write))).await.unwrap();
            assert!(hold.is_some(), "o, the source of a view that joins m, held");
            let waits = crate::log::pack(&lake, &[append("o", vec![("west", "1000")])]).await.unwrap();
            assert!(retried(&outcome(waits).await), "held");
            let reworked = crate::views::LOCKED.scope(true, crate::log::pack(&lake, std::slice::from_ref(&write))).await.unwrap();
            assert!(matches!(outcome(crate::log::Flush { hold, checked: true, ..reworked }).await, Outcome::Acks(_)), "its own hold lets it through");
            assert!(matches!(outcome(crate::log::pack(&lake, &[append("o", vec![("west", "1000")])]).await.unwrap()).await, Outcome::Acks(_)), "let go");
            right().await;

            // Rows for m through a door (`Log::append`: HTTP, Kafka, Flight) go to the leader's lock, and w's groups are
            // worked out again there, as an INSERT's are.
            let door = append("m", vec![("west", "p"), ("north", "q")]);
            app.log().unwrap().append(door.table, door.src, door.batch).await.unwrap();
            right().await;
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// `ATTACH memory AS nov1 AT (…)` (V4 piece 3): this database as it was at a moment, by a name of its own. Its tables
    /// (a schema's too) and its views read as `t AT (…)` reads them, by a version and by a time, beside the tables as
    /// they are; one made after isn't there; nothing is written into it; SHOW CREATE says it; DETACH lets it go.
    #[tokio::test]
    async fn a_database_is_attached_as_it_was_at_a_moment() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let said = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let text = crate::routines::expand_front(&app.lake, &sql, &node.scope).await?.text;
                    let stmt = crate::write::parse(&text).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    let out = crate::write::on_node(&app, stmt, None, &node).await;
                    tokio::time::sleep(std::time::Duration::from_millis(3)).await; // (each commit its own millisecond)
                    out
                }
            };
            let run = |sql: &str| {
                let (said, sql) = (&said, sql.to_string());
                async move { said(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let query = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move { app.query_front(&crate::routines::expand_front(&app.lake, &sql, &scope).await?, &[], Some("0"), &scope).await }
            };
            let rows = |sql: String| {
                let query = &query;
                async move {
                    let b = query(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE a (id BIGINT, v BIGINT)").await;
            run("CREATE SCHEMA s").await;
            run("CREATE TABLE s.b (id BIGINT, w BIGINT)").await;
            run("CREATE VIEW ab AS SELECT a.id, a.v, b.w FROM a JOIN s.b AS b ON a.id = b.id").await;
            run("INSERT INTO a VALUES (1, 10), (2, 20)").await;
            run("INSERT INTO s.b VALUES (1, 100), (2, 200)").await;
            for sql in ["CREATE TABLE gone (x BIGINT)", "CREATE TABLE moved (x BIGINT)", "CREATE TABLE swapped (x BIGINT)", "CREATE TABLE rep (x BIGINT)", "INSERT INTO rep VALUES (7)"] {
                run(sql).await;
            }
            let (v, ms) = (lake.visible(), crate::log::now_ms());
            tokio::time::sleep(std::time::Duration::from_millis(3)).await;
            run("UPDATE a SET v = 11 WHERE id = 1").await;
            run("DELETE FROM s.b WHERE id = 2").await;
            run("CREATE TABLE later (x BIGINT)").await;
            run(&format!("ATTACH memory AS nov1 AT (VERSION => {v})")).await;
            run(&format!("ATTACH memory AS back AT (TIMESTAMP => to_timestamp_millis({ms}))")).await;
            for db in ["nov1", "back"] {
                for (then, at) in [("a", "a"), ("s.b", "s.b"), ("ab", "ab")] {
                    let want = rows(format!("SELECT * FROM {at} AT (VERSION => {v}) ORDER BY id")).await;
                    assert_eq!(rows(format!("SELECT * FROM {db}.{then} ORDER BY id")).await, want, "{db}.{then}");
                }
                let beside = format!("SELECT n.id, n.v AS now, t.v AS then FROM a AS n JOIN {db}.a AS t ON n.id = t.id ORDER BY n.id");
                assert!(rows(beside).await.contains("| 1  | 11  | 10   |"), "{db}: beside the table as it is");
                let e = query(format!("SELECT * FROM {db}.later")).await.unwrap_err();
                assert_eq!(crate::codes::of(&e), "22023", "{db}: a table made after isn't there: {e:#}");
            }
            assert_ne!(rows("SELECT * FROM a ORDER BY id".into()).await, rows("SELECT * FROM nov1.a ORDER BY id".into()).await, "the rows moved");
            // (information_schema lists a moment's tables as a read of them has them, L1's review of #1550: a table made since
            // isn't listed, and a column added since is listed as the read gives it; a read at a moment has the table's
            // columns now, one added since NULL, `past::rows_then`)
            run("ALTER TABLE a ADD COLUMN z BIGINT").await;
            let pg = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let b = crate::ext::scope(true, crate::pg_catalog::over_http(&app.lake, &sql, &scope)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            for db in ["nov1", "back"] {
                let listed = pg(format!("SELECT column_name FROM information_schema.columns WHERE table_catalog = '{db}' AND table_name = 'a' ORDER BY ordinal_position")).await;
                let read = rows(format!("SELECT * FROM {db}.a")).await;
                assert!(listed.contains("| id ") && listed.contains("| v "), "{db}: {listed}");
                assert_eq!(listed.contains("| z "), read.contains("| z "), "{db}: z listed as its read has it: {listed}\n{read}");
                let later = pg(format!("SELECT table_name FROM information_schema.tables WHERE table_catalog = '{db}' AND table_name IN ('a', 'later')")).await;
                assert!(later.contains("| a ") && !later.contains("later "), "{db}: a table made after isn't listed: {later}");
            }
            assert!(pg("SELECT column_name FROM information_schema.columns WHERE table_name = 'a' AND table_schema = 'public'".into()).await.contains("| z "), "this lake's a has z now");
            // (after the moment: one dropped, one renamed, one rebuilt by rename-and-swap; one replaced in place, which reads its old rows)
            for sql in ["DROP TABLE gone", "ALTER TABLE moved RENAME TO moved2", "ALTER TABLE swapped RENAME TO swapped_old", "CREATE TABLE swapped (x BIGINT)", "CREATE OR REPLACE TABLE rep (x BIGINT)"] {
                run(sql).await;
            }
            for db in ["nov1", "back"] {
                for gone in ["gone", "moved", "swapped"] {
                    let e = query(format!("SELECT * FROM {db}.{gone}")).await.unwrap_err();
                    assert_eq!(crate::codes::of(&e), "22023", "{db}.{gone}: {e:#}");
                    assert!(format!("{e:#}").contains("isn't read at a moment"), "{db}.{gone}: {e:#}");
                }
                assert_eq!(rows(format!("SELECT * FROM {db}.rep")).await, rows(format!("SELECT * FROM rep AT (VERSION => {v})")).await, "{db}: replaced in place, its old rows");
            }
            for sql in ["INSERT INTO nov1.a VALUES (9, 9)", "UPDATE nov1.a SET v = 0", "DELETE FROM nov1.s.b", "CREATE TABLE nov1.c (x INT)", "DROP TABLE nov1.a", "ALTER TABLE nov1.a ADD COLUMN x INT"] {
                let e = said(sql.into()).await.expect_err(sql);
                assert_eq!(crate::codes::of(&e), "25006", "{sql}: {e:#}");
            }
            let shown = rows("SHOW CREATE DATABASE nov1".into()).await;
            assert!(shown.contains(&format!("ATTACH memory AS nov1 AT (VERSION => {v})")), "{shown}");
            let e = said(format!("ATTACH memory AS soon AT (VERSION => {})", v + 100)).await.expect_err("a version to come");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            let e = said("ATTACH nowhere AS x AT (VERSION => 1)".into()).await.expect_err("no database");
            assert_eq!(crate::codes::of(&e), "3D000", "{e:#}");
            let e = said("ATTACH nov1 AS x AT (VERSION => 1)".into()).await.expect_err("a moment's moment");
            assert_eq!(crate::codes::of(&e), "42809", "{e:#}");
            run("DETACH nov1").await;
            assert!(query("SELECT * FROM nov1.a".into()).await.is_err(), "detached");
            assert_eq!(rows("SELECT * FROM back.a ORDER BY id".into()).await, rows(format!("SELECT * FROM a AT (VERSION => {v}) ORDER BY id")).await, "the other stays");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// 12-05 L3: a moment keeps its database's URL (`attach_at.rs`): `shop` detached, another attached as `shop`, and `nov1`
    /// (which stood at the first) is refused by name (22023) rather than read from the other.
    #[tokio::test]
    async fn a_moment_refuses_another_database_under_its_name() {
        use crate::auth::Principal;
        crate::auth::as_node(async {
            let ((app, marks), (shop, shop_marks), (other, other_marks)) = (lake_app().await, lake_app().await, lake_app().await);
            let node = Principal::node();
            for (db, sql) in [(&shop, "CREATE TABLE t (x BIGINT)"), (&shop, "INSERT INTO t VALUES (1)"), (&other, "CREATE TABLE t (x BIGINT)")] {
                crate::write::on_node(db, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.lake.attach("shop", shop.lake.clone()).unwrap();
            let v = shop.lake.visible();
            let sql = format!("ATTACH shop AS nov1 AT (VERSION => {v})");
            crate::write::on_node(&app, crate::write::parse(&sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            app.lake.attached.write().unwrap().retain(|(n, _)| n != "shop"); // (DETACH shop: an attached-at-start one is only let go of this way)
            app.lake.attach("shop", other.lake.clone()).unwrap();
            let e = app.query("SELECT * FROM nov1.t", Some("0"), &node.scope).await.expect_err("another database under the name");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("DETACH nov1"), "{e:#}");
            marks.abort();
            shop_marks.abort();
            other_marks.abort();
        })
        .await
    }

    /// `ALTER TABLE … ADD PRIMARY KEY` (step 10, T5): a key two rows give is refused (23505) and so is a NULL one (23502), the
    /// table as it was; then the table is made again as a keyed one with its rows, its ALWAYS identity numbering on by its own
    /// sequence, and from then on a plain INSERT of a key it holds is refused. A second key is refused (42P16), and so is a column
    /// it hasn't (42703).
    #[test]
    fn an_added_primary_key_writes_the_table_again_under_it() {
        // (its steps are statements run inside the ALTER's own (`add_key_on_node`), as a CREATE OR REPLACE's are: in a debug
        // build two statements' frames pass the 8 MiB a node's thread has, as `page.rs`'s joined steps do)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(added_primary_key_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn added_primary_key_steps() {
        use crate::auth::Principal;
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let code = |r: anyhow::Result<serde_json::Value>| r.err().map(|e| (crate::codes::of(&e).to_string(), format!("{e:#}"))).expect("refused");
            run("CREATE TABLE t (id BIGINT GENERATED ALWAYS AS IDENTITY, k BIGINT, w VARCHAR)").await.unwrap();
            run("ALTER TABLE t RENAME COLUMN w TO v").await.unwrap();
            run("COMMENT ON COLUMN t.v IS 'what it says'").await.unwrap();
            crate::format::require(&app.lake, crate::format::LISTS, "a table's columns").await.unwrap(); // (a column's meaning needs format 6)
            run("ALTER TABLE t ALTER COLUMN v SET (label = 'Value')").await.unwrap();
            run("INSERT INTO t (k, v) VALUES (1, 'a'), (2, 'b'), (2, 'c')").await.unwrap();
            let (c, said) = code(run("ALTER TABLE t ADD PRIMARY KEY (k)").await);
            assert_eq!(c, "23505", "{said}");
            assert!(said.contains("could not create unique index \"t_pkey\": Key (k)=(2) is duplicated"), "{said}");
            run("DELETE FROM t WHERE v = 'c'").await.unwrap();
            run("INSERT INTO t (k, v) VALUES (NULL, 'n')").await.unwrap();
            let (c, said) = code(run("ALTER TABLE t ADD CONSTRAINT t_pkey PRIMARY KEY (k)").await);
            assert_eq!((c.as_str(), said.as_str()), ("23502", "column \"k\" of relation \"t\" contains null values"));
            let (c, said) = code(run("ALTER TABLE t ADD PRIMARY KEY (nope)").await);
            assert_eq!(c, "42703", "{said}");
            let was = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await.unwrap().unwrap();
            assert!(was.key.is_empty(), "refused: as it was");
            assert!(was.list().columns.iter().find(|c| c.name == "v").is_some_and(|c| c.about.is_some()), "its label held, though its entry was written before the lake rose to format 6");
            run("DELETE FROM t WHERE k IS NULL").await.unwrap();
            run("ALTER TABLE t ADD PRIMARY KEY (k)").await.unwrap();
            let m = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await.unwrap().unwrap();
            assert_eq!(m.key, vec!["k".to_string()]);
            let id = |m: &crate::store::TableMeta| m.list().columns.iter().find(|c| c.name == "id").and_then(|c| c.identity.clone()).map(|i| (i.always, i.sequence));
            assert_eq!(id(&m), id(&was), "its identity, ALWAYS, by the same sequence");
            assert!(m.list().columns.iter().find(|c| c.name == "v").is_some_and(|c| c.about.is_some()), "its column's label kept");
            let comment = app.lake.cat.get::<String>(&crate::objects::comment_key("column", "t/v")).await.unwrap();
            assert_eq!(comment.as_deref(), Some("what it says"), "its renamed column's comment, under the name it is stored by now");
            run("INSERT INTO t (k, v) VALUES (3, 'd')").await.unwrap();
            let (c, said) = code(run("INSERT INTO t (k, v) VALUES (1, 'x')").await);
            assert_eq!(c, "23505", "a key it holds: {said}");
            let b = app.query("SELECT id, k FROM t ORDER BY k", Some("0"), &node.scope).await.unwrap();
            let ids: Vec<(i64, i64)> = b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| (b.column(0).as_primitive::<Int64Type>().value(i), b.column(1).as_primitive::<Int64Type>().value(i)))).collect();
            assert_eq!(ids, vec![(1, 1), (2, 2), (5, 3)], "its rows, and the next number after the four taken");
            let (c, said) = code(run("ALTER TABLE t ADD PRIMARY KEY (v)").await);
            assert_eq!((c.as_str(), said.as_str()), ("42P16", "multiple primary keys for table \"t\" are not allowed"));
            marks.abort();
        })
        .await
    }

    /// A string literal with `''` or `\'` in it, in what the lake stores as text (a view, a materialized view, a macro, a table
    /// made from a query, a row written from one), answers its value as it was written: the text stored is read back as it
    /// means (`text::print`), not as sqlparser's own print of the quote.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_quoted_literal_in_a_stored_object_answers_its_value() {
        use datafusion::arrow::array::RecordBatch;
        use datafusion::arrow::util::display::array_value_to_string;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            // (each answer as its cells' text, row by row)
            let ask = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let batches: Vec<RecordBatch> = app.query(sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<String>>())).collect::<Vec<_>>()
                }
            };
            // (a macro's call is expanded by the front, which `app.query` doesn't run: the text it expands to is asked)
            let ask_expanded = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let text = crate::routines::expand(&app.lake, sql, &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    let batches: Vec<RecordBatch> = app.query(&text, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql} as {text}: {e:#}"));
                    batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<String>>())).collect::<Vec<_>>()
                }
            };
            run("CREATE TABLE t (g BIGINT, s TEXT)").await;
            run("INSERT INTO t VALUES (1, 'x'), (2, 'y')").await;
            run(r"CREATE VIEW v AS SELECT 'a''''b' AS x, 'it\''s' AS y, g FROM t").await;
            run(r"CREATE MATERIALIZED VIEW mv AS SELECT 'a''''b' AS x, 'it\''s' AS y, g FROM t").await;
            run("CREATE MACRO m(a) AS a || 'x''''y'").await;
            run("CREATE MACRO tm() AS TABLE SELECT 'a''''b' AS x").await;
            run("INSERT INTO t SELECT 3, 'a''''b'").await;
            run("CREATE TABLE c AS SELECT 'a''''b' AS x").await;
            assert_eq!(ask("SELECT DISTINCT x, y FROM v").await, [["a''b", r"it\'s"]]);
            assert_eq!(ask("SELECT DISTINCT x, y FROM mv").await, [["a''b", r"it\'s"]]);
            assert_eq!(ask_expanded("SELECT m('p')").await, [["px''y"]]);
            assert_eq!(ask_expanded("SELECT x FROM tm()").await, [["a''b"]]);
            assert_eq!(ask("SELECT s FROM t WHERE g = 3").await, [["a''b"]]);
            assert_eq!(ask("SELECT x FROM c").await, [["a''b"]]);
            marks.abort();
        })
        .await
    }

    /// A quote in a string survives what rewrites a stored text: a CHECK added by ALTER (named, and unnamed as a rule)
    /// keeps refusing `a''b` and letting `a'b` in once its column is renamed (`rules::alter::check_renamed`), and a view
    /// holding `'a''''b'` answers it as written after its own column moves (`rules::alter::moved`) and after its table's
    /// columns move under its `*` (`rules::alter::frozen`, `ddl::keep_readers`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_quoted_literal_survives_a_rename_and_a_column_move() {
        use datafusion::arrow::array::RecordBatch;
        use datafusion::arrow::util::display::array_value_to_string;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.map(|_| ()).map_err(|e| format!("{e:#}"))
                }
            };
            let ask = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let batches: Vec<RecordBatch> = app.query(sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<String>>())).collect::<Vec<_>>()
                }
            };
            for sql in [
                "CREATE TABLE q (id BIGINT, s TEXT)",
                "ALTER TABLE q ADD CONSTRAINT no_ab CHECK (s <> 'a''''b')",
                "ALTER TABLE q ADD CHECK (s <> 'c''''d')",
                "ALTER TABLE q RENAME COLUMN s TO t",
                "INSERT INTO q VALUES (1, 'x'), (2, 'a''b'), (3, 'c''d')",
                "CREATE VIEW v AS SELECT id, 'a''''b' AS lit FROM q",
                "CREATE VIEW w AS SELECT *, 'a''''b' AS lit FROM q",
                "ALTER VIEW v ALTER COLUMN lit FIRST",
                "ALTER TABLE q ALTER COLUMN t FIRST",
            ] {
                run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            }
            // (a quote lost would make the checks `s <> 'a''b'`: refusing a'b and letting a''b in)
            for sql in ["INSERT INTO q VALUES (4, 'a''''b')", "INSERT INTO q VALUES (5, 'c''''d')"] {
                assert!(run(sql).await.is_err(), "{sql}: let in");
            }
            assert_eq!(ask("SELECT count(*) FROM q").await, [["3"]]);
            assert_eq!(ask("SELECT DISTINCT lit FROM v").await, [["a''b"]]);
            assert_eq!(ask("SELECT DISTINCT lit FROM w").await, [["a''b"]]);
            marks.abort();
        })
        .await
    }

    /// An UPDATE of a key column moves the row (step 10): its old key gone and its new one written in one commit, the row keeping
    /// its id; onto a key another row holds, 23505 and nothing changed; every key moved by one statement, taken (the key is
    /// checked once the statement is done); every row onto one key, 23505; the key it left, free.
    #[tokio::test]
    async fn an_update_of_a_key_column_moves_the_row() {
        use crate::auth::Principal;
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let code = |r: anyhow::Result<serde_json::Value>| r.err().map(|e| (crate::codes::of(&e).to_string(), format!("{e:#}"))).expect("refused");
            let rows = || async {
                let b = app.query("SELECT id, _row_id FROM m ORDER BY v", Some("0"), &node.scope).await.unwrap();
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| (b.column(0).as_primitive::<Int64Type>().value(i), b.column(1).as_primitive::<Int64Type>().value(i)))).collect::<Vec<_>>()
            };
            run("CREATE TABLE m (id BIGINT PRIMARY KEY, v VARCHAR)").await.unwrap();
            run("INSERT INTO m VALUES (1, 'a'), (2, 'b'), (3, 'c')").await.unwrap();
            let was = rows().await;
            let (c, said) = code(run("UPDATE m SET id = 2 WHERE id = 1").await);
            assert_eq!(c, "23505", "{said}");
            assert!(said.contains("Key (id)=(2) already exists"), "{said}");
            assert_eq!(rows().await, was, "refused: as it was");
            run("UPDATE m SET id = id + 1").await.unwrap();
            let ids: Vec<i64> = was.iter().map(|(_, id)| *id).collect();
            assert_eq!(rows().await, vec![(2, ids[0]), (3, ids[1]), (4, ids[2])], "every key moved, each row keeping its id");
            let (c, said) = code(run("UPDATE m SET id = 9").await);
            assert_eq!(c, "23505", "{said}");
            run("UPDATE m SET id = 10 WHERE v = 'a'").await.unwrap();
            run("INSERT INTO m VALUES (2, 'd')").await.unwrap();
            let b = app.query("SELECT id FROM m ORDER BY id", Some("0"), &node.scope).await.unwrap();
            let all: Vec<i64> = b.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
            assert_eq!(all, vec![2, 3, 4, 10], "the key it left is free, and one row a key");
            marks.abort();
        })
        .await
    }

    /// A guest's lake keeps no answer for its later pages (`pages::keep`): the guest ends with its statement, so an
    /// `agent` answer `pondra sql` prints names no `pages` id nobody could read (12-01 audit L12).
    #[tokio::test]
    async fn a_guest_keeps_no_pages() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        let url = format!("memory://guest-pages-{}", uuid::Uuid::new_v4().simple());
        let rows = datafusion::arrow::record_batch::RecordBatch::try_from_iter([("x", std::sync::Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef)]).unwrap();
        let guest = crate::store::Lake::open(&url, true, false, super::native(true)).await.unwrap();
        assert!(crate::pages::keep(&guest, &[rows.clone()]).is_none(), "a guest ends with its statement");
        let lives = crate::store::Lake::open(&format!("{url}-node"), true, false, crate::node_state::NodeState::unhosted()).await.unwrap();
        assert!(crate::pages::keep(&lives, &[rows]).is_some(), "a node that goes on keeps it");
    }

    /// A stream that goes on ends with the commit that takes its caller's sign-in, with no time passing (`rights::follow_until`,
    /// step 6 piece 4: on paused time, a wait for a poll would pass a second); a commit that moves no rights leaves it be;
    /// its credential's end ends it then; the nodes' own never end. (Its caller signed in with nothing it can sign in with
    /// again, at a node that isn't open: asked again, it ends.)
    #[tokio::test(start_paused = true)]
    async fn a_stream_ends_with_the_commit_that_takes_its_sign_in() {
        use crate::auth::{Principal, Role};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let ann = |until: Option<u64>| Principal { name: "ann".into(), epoch: app.lake.cat.rights_version(), until, ..Principal::of(Role::Read) };
            let follow = |who: Principal| tokio::spawn(crate::rights::follow_until(app.clone(), Some(who), false, None, |_| true));
            let (stream, token, operator) = (follow(ann(None)), follow(Principal::token(Role::Admin)), tokio::spawn(crate::rights::follow_until(app.clone(), Some(ann(None)), true, None, |_| true)));
            run("CREATE TABLE x (a BIGINT)").await.unwrap();
            run("INSERT INTO x VALUES (1)").await.unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            assert!(!stream.is_finished(), "commits that move no rights leave it be");
            let t = crate::clock::now();
            run("CREATE USER bob PASSWORD 'bob-password-1'").await.unwrap();
            stream.await.unwrap();
            assert!(t.elapsed() < std::time::Duration::from_secs(1), "ended with the commit, not at a poll: {:?}", t.elapsed());
            assert!(!token.is_finished() && !operator.is_finished(), "the nodes' own never end");
            let t = crate::clock::now();
            let until = crate::clock::wall_ms() + 3_000;
            follow(ann(Some(until))).await.unwrap();
            assert!(crate::clock::wall_ms() >= until && t.elapsed() < std::time::Duration::from_secs(4), "ended as its credential did: {:?}", t.elapsed());
            token.abort();
            operator.abort();
            marks.abort();
        })
        .await;
    }

    /// A Kafka fetch's long poll ends with the commit that takes its reader's grant, with no time passing, and the rows
    /// written after it never reach it (step 6 piece 4, the fetch onto `rights::moved_or_ended`); a commit that moves no
    /// rights leaves it waiting, and one that writes its topic answers it.
    #[tokio::test(start_paused = true)]
    async fn a_kafka_fetch_ends_with_the_commit_that_takes_its_grant() {
        use crate::auth::{Credential, Principal};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            for sql in ["CREATE TABLE t (a BIGINT)", "CREATE TABLE x (a BIGINT)", "CREATE USER ann PASSWORD 'ann-password-1'", "GRANT SELECT ON t TO ann"] {
                run(sql).await.unwrap();
            }
            let ann = crate::signin::again(&app, &Credential::Password { user: "ann".into(), password: "ann-password-1".into() }).await.unwrap();
            let end = || crate::log::ord(app.lake.visible() + 1, 0);
            let wait = std::time::Duration::from_secs(30);
            let fetch = |offset: u64| {
                let (app, ann) = (app.clone(), ann.clone());
                tokio::spawn(async move { crate::kafka::fetch_one(&app, &ann, "t", offset, wait).await.unwrap() })
            };
            // (a reply's last four bytes are its one partition's records' length: 0, none)
            let none = |reply: &[u8]| reply.ends_with(&0i32.to_be_bytes());
            let rows = fetch(end());
            run("INSERT INTO t VALUES (1)").await.unwrap();
            assert!(!none(&rows.await.unwrap()), "a row of its topic answers it");
            let waiting = fetch(end());
            run("INSERT INTO x VALUES (1)").await.unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            assert!(!waiting.is_finished(), "commits that move no rights leave it waiting");
            // (on paused time a wait that didn't end would run to the next timer: the 100 ms, not the fetch's 30 s)
            let soon = std::time::Duration::from_millis(100);
            run("REVOKE SELECT ON t FROM ann").await.unwrap();
            let ended = tokio::time::timeout(soon, waiting).await.expect("ended with the commit, not at its wait's end");
            assert!(none(&ended.unwrap()), "answered with nothing");
            // (and one let in before the revoke, asked after it: answered at once, its next request signing in again)
            let late = fetch(end());
            run("INSERT INTO t VALUES (2)").await.unwrap();
            assert!(none(&tokio::time::timeout(soon, late).await.expect("answered at once").unwrap()), "no row written after the revoke");
            // (a token of the node's own, whose rights the catalog's don't move: its rows, though they moved since it was made)
            let token = crate::auth::Principal::token(crate::auth::Role::Read);
            assert!(!none(&crate::kafka::fetch_one(&app, &token, "t", 0, wait).await.unwrap()), "an operator's fetch reads its rows");
            marks.abort();
        })
        .await;
    }

    /// Consumers at one offset share one fetch step (`kafka::Fetched`): two asking at once are answered from one read, with
    /// the same bytes, and a table dropped and made again under its name gives none of the old rows.
    #[tokio::test(start_paused = true)]
    async fn kafka_consumers_at_one_offset_share_a_step() {
        use crate::auth::Principal;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            for sql in ["CREATE TABLE t (a BIGINT)", "INSERT INTO t VALUES (1), (2), (3)"] {
                run(sql).await.unwrap();
            }
            let token = Principal::token(crate::auth::Role::Read);
            let wait = std::time::Duration::from_secs(1);
            let kept = Default::default(); // (a connection's last fetch's steps: held while it is)
            let first = crate::kafka::fetch_held(&app, &token, "t", 0, wait, std::sync::Arc::clone(&kept)).await.unwrap();
            let second = crate::kafka::fetch_one(&app, &token, "t", 0, wait).await.unwrap();
            assert!(!first.is_empty() && first == second, "two asking at one offset get the same rows");
            let fetched = app.lake.state::<crate::kafka::Fetched>().unwrap();
            assert_eq!(fetched.1.load(std::sync::atomic::Ordering::Relaxed), 1, "the step is read once");
            assert!(crate::ledger::Charged::held(&*fetched) > 0, "the step held for the connection is charged");
            drop(kept);
            run("DROP TABLE t").await.unwrap();
            run("CREATE TABLE t (a BIGINT)").await.unwrap();
            let again = crate::kafka::fetch_one(&app, &token, "t", 0, wait).await.unwrap();
            assert!(again.ends_with(&0i32.to_be_bytes()), "none of the dropped table's rows");
            marks.abort();
        })
        .await;
    }

    /// The write-set rule (designs/redesign/redesign.md §4, step 5 piece 10e): a statement reads and writes the catalog
    /// records of what it names, not of every table. Among 2,000 tables, each reads and writes fewer than 50. (Here, with
    /// the node: a test in `write` may not start one, a floor below.)
    #[test]
    fn a_statement_reads_and_writes_only_its_write_set() {
        // (on a node's runtime, whose threads have the 8 MB a request has: a CREATE TABLE AS SELECT's path takes about
        // 2.5 MB in a release build, past the 2 MB of a test's own thread)
        let rt = crate::spawns::runtime().build().unwrap();
        rt.block_on(rt.spawn(crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (lake, counts) = (app.lake.clone(), app.lake.node.metrics.clone()); // (this lake's own counters: its node's)
            let spec = r#"{"columns": [["id", "Int64"], ["a", "Int64"]]}"#;
            for i in 0..2000 {
                crate::write::create_table(&lake, &format!("t{i}"), spec).await.unwrap();
            }
            let node = crate::auth::Principal::node();
            // (as a living leader does at its start: the catalog's records of the folders tables use made whole, then kept
            // by each write, so a new table's folder check reads its folder's alone: piece 10c)
            lake.cat.keep_records().await.unwrap();
            let within = 50;
            let statements = [
                ("INSERT", "INSERT INTO t0 VALUES (1, 1)", within),
                ("UPDATE", "UPDATE t0 SET a = 2 WHERE id = 1", within),
                ("DELETE", "DELETE FROM t0 WHERE id = 1", within),
                ("CREATE VIEW", "CREATE VIEW v0 AS SELECT * FROM t0", within),
                ("DROP TABLE", "DROP TABLE t1", within),
                ("ALTER TABLE RENAME TO", "ALTER TABLE t2 RENAME TO t2b", within),
                ("CREATE TABLE", "CREATE TABLE n0 (a BIGINT)", within),
                ("CREATE TABLE AS SELECT", "CREATE TABLE c0 AS SELECT * FROM t0", within),
            ];
            for (what, sql, most) in statements {
                let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                let (reads0, writes0) = (counts.catalog_reads.load(std::sync::atomic::Ordering::Relaxed), counts.catalog_writes.load(std::sync::atomic::Ordering::Relaxed));
                crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                let reads = counts.catalog_reads.load(std::sync::atomic::Ordering::Relaxed) - reads0;
                let writes = counts.catalog_writes.load(std::sync::atomic::Ordering::Relaxed) - writes0;
                eprintln!("{what}: read {reads}, wrote {writes}"); // (the numbers, with --nocapture)
                assert!(reads < most && writes < 50, "{what} ({sql}) read {reads} and wrote {writes} catalog records of 2,000 tables; under {most} and 50");
            }
            marks.abort(); // (a dropped handle aborts nothing: its mark would land again after the lake is gone)
            crate::memory_lake::forget_memory(&lake.url);
        })))
        .unwrap();
    }

    /// A table's first read reads its own segments of the log, not every one since its mark (step 5, piece 10): t0 written
    /// once, then 1,000 commits to nine other tables, and its first SELECT reads under 20 catalog records. Its row, one
    /// written after that read, and another table's rows, written before and after its own mark, are all read.
    #[test]
    fn a_tables_first_read_reads_its_own_segments() {
        let rt = crate::spawns::runtime().build().unwrap();
        rt.block_on(rt.spawn(crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, counts) = (crate::auth::Principal::node(), app.lake.node.metrics.clone());
            for i in 0..10 {
                run_sql(&app, &node, &format!("CREATE TABLE t{i} (x BIGINT)")).await.unwrap();
            }
            run_sql(&app, &node, "INSERT INTO t0 VALUES (1)").await.unwrap();
            for i in 0..1000 {
                run_sql(&app, &node, &format!("INSERT INTO t{} VALUES ({i})", 1 + i % 9)).await.unwrap();
            }
            let reads = || counts.catalog_reads.load(std::sync::atomic::Ordering::Relaxed);
            let before = reads();
            assert_eq!(run_sql(&app, &node, "SELECT x FROM t0").await.unwrap(), "1");
            let read = reads() - before;
            eprintln!("t0's first SELECT: read {read}"); // (the number, with --nocapture)
            assert!(read < 20, "t0's first SELECT read {read} catalog records, after 1,000 commits to other tables; under 20");
            run_sql(&app, &node, "INSERT INTO t0 VALUES (2)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO t5 VALUES (-1)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT x FROM t0 ORDER BY x").await.unwrap(), "1\n2", "t0's rows, one written after its read");
            assert_eq!(run_sql(&app, &node, "SELECT count(*), min(x), max(x) FROM t5").await.unwrap(), "112 -1 994", "t5's rows");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })))
        .unwrap();
    }

    /// The records of who reads what (`ddl::depends_hook`) say what a scan of every view, stored view and task says
    /// (`ddl::readers_scanned`), after each statement that makes, moves, replaces or drops a reader; and every `dep/` record,
    /// `dep/%task/` and `dep/%fn/` and `writes` too, is what a scan of the entries derives (`ddl::records_under`). (Here, with
    /// the node: a task made as its server makes one, `tasks::create`.)
    #[tokio::test]
    async fn the_dependency_records_say_what_a_scan_says() {
        use crate::ddl::{lake_name, readers, readers_scanned, records_under, refusing_readers, DEPENDS};
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let me = lake_name(&lake);
            let node = crate::auth::Principal::node();
            let says = |step: &'static str| {
                let lake = lake.clone();
                async move {
                    for name in ["t", "u", "mv", "v", "w", "one", "feed", "feed_out", "nothing"] {
                        let got = readers(&lake, name).await.unwrap();
                        assert_eq!(got, readers_scanned(&lake, name).await.unwrap(), "{step}: what reads {name}");
                    }
                    let (mut kept, mut scanned) = (records_under(&lake, &[DEPENDS.into()], true).await.unwrap(), records_under(&lake, &[DEPENDS.into()], false).await.unwrap());
                    kept.sort();
                    scanned.sort();
                    assert_eq!(kept, scanned, "{step}: every record, as a scan derives it");
                }
            };
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            run("CREATE TABLE t (x BIGINT)".into()).await;
            run("CREATE TABLE u (x BIGINT)".into()).await;
            lake.cat.keep_records().await.unwrap();
            assert!(lake.cat.records_kept());
            says("two tables").await;
            for (step, sql) in [
                ("a view", "CREATE VIEW v AS SELECT * FROM t".to_string()),
                ("a materialized view", "CREATE MATERIALIZED VIEW mv AS SELECT x, count(*) AS n FROM t GROUP BY x".to_string()),
                ("a view naming a table in three parts", format!("CREATE VIEW w AS SELECT * FROM {me}.public.u")),
                ("a view that reads no table", "CREATE VIEW one AS SELECT 1 AS one".to_string()),
            ] {
                run(sql).await;
                says(step).await;
            }
            crate::tasks::create(&lake, "feed", &serde_json::from_value(j!({"source": "t", "target": "feed_out", "sql": "SELECT * FROM t"})).unwrap(), &node.scope).await.unwrap();
            says("a task").await;
            assert_eq!(readers(&lake, "t").await.unwrap(), ["materialized view mv", "view v", "task feed"]);
            for (step, sql) in [
                ("a view replaced to read another table", "CREATE OR REPLACE VIEW v AS SELECT * FROM u"),
                ("a view dropped", "DROP VIEW v"),
            ] {
                run(sql.to_string()).await;
                says(step).await;
            }
            assert_eq!(readers(&lake, "t").await.unwrap(), ["materialized view mv", "task feed"]);
            assert_eq!(readers(&lake, "u").await.unwrap(), ["view w"]);
            for (step, sql) in [
                ("a scheduled task", "CREATE TASK nightly SCHEDULE '5 minutes' AS SELECT count(*) FROM t"),
                ("a function", "CREATE MACRO m(a) AS (SELECT count(*) FROM t)"),
                ("an index", "CREATE INDEX ix_t ON t (x)"),
                ("a share", "CREATE SHARE s"),
                ("a table in a share", "ALTER SHARE s ADD TABLE t"),
            ] {
                run(sql.to_string()).await;
                says(step).await;
            }
            assert_eq!(readers(&lake, "t").await.unwrap(), ["materialized view mv", "task feed", "task nightly", "function m", "index ix_t", "share s"]);
            // (a DROP or an ALTER refuses for the views and streaming tasks only, as it did: the rest go with the table, or
            // are M13b's to refuse)
            assert_eq!(refusing_readers(&lake, "t").await.unwrap(), ["materialized view mv", "task feed"]);
            run("CREATE TABLE plain (x BIGINT)".into()).await;
            run("CREATE INDEX ix_plain ON plain (x)".into()).await;
            run("CREATE MACRO m_plain(a) AS (SELECT count(*) FROM plain)".into()).await;
            run("CREATE SHARE s_plain".into()).await;
            run("ALTER SHARE s_plain ADD TABLE plain".into()).await;
            run("DROP TABLE plain".into()).await; // (accepted with an index, a function and a share reading it, as before)
            run("CREATE MACRO m_call(a) AS (a + 1)".into()).await;
            run("CREATE VIEW calls_m AS SELECT m_call(1) AS y".into()).await;
            for (step, sql) in [
                ("a task after a task", "CREATE TASK tail AFTER nightly AS SELECT 1"),
                ("a materialized view after a task", "CREATE MATERIALIZED VIEW mv_after AFTER nightly AS SELECT x, count(*) AS n FROM t GROUP BY x"),
            ] {
                run(sql.to_string()).await;
                says(step).await;
            }
            let refused = crate::write::on_node(&app, crate::write::parse("DROP MACRO m_call").unwrap(), None, &node).await.unwrap_err(); // (a view calling it refuses the drop: 2BP01)
            assert_eq!(crate::codes::of(&refused), "2BP01", "{refused:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A DROP that something still reads or calls is refused (2BP01): a view a view reads, a materialized view a plain view
    /// reads, a function a view calls, a task that runs AFTER a task. A replace lets them go; CASCADE takes the readers with the
    /// object, through `statement::run` (which takes CASCADE apart in `routines::steps`); a schema's DROP CASCADE takes its own
    /// objects and the views outside that read them (`a_schema_cascade…`). Run on a lake that keeps no records, and on one whose records are kept.
    #[tokio::test]
    async fn a_drop_a_reader_is_left_by_is_refused_and_cascade_takes_it() {
        crate::auth::as_node(async {
            for keep in [false, true] {
                let (app, marks) = lake_app().await;
                let lake = app.lake.clone();
                let node = crate::auth::Principal::node();
                let make = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                        crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    }
                };
                // (the refusal's code and words, for a statement that must be refused)
                let refused = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                        let e = crate::write::on_node(&app, stmt, None, &node).await.err().unwrap_or_else(|| panic!("{sql}: not refused"));
                        (crate::codes::of(&e), format!("{e:#}"))
                    }
                };
                // (through `statement::run`, as a door runs it: CASCADE is taken apart there)
                let through = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                        let who = crate::routines::Who::signed(node.clone(), node.role, false);
                        let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await;
                        crate::statement::whole(ran.unwrap_or_else(|e| panic!("{sql}: {e:#}"))).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    }
                };
                make("CREATE TABLE t (x BIGINT)").await;
                if keep {
                    lake.cat.keep_records().await.unwrap();
                    assert!(lake.cat.records_kept());
                }
                make("CREATE VIEW v AS SELECT * FROM t").await;
                make("CREATE VIEW w AS SELECT * FROM v").await;
                make("CREATE MACRO m(a) AS (a + 1)").await;
                make("CREATE VIEW c AS SELECT m(1) AS y").await;
                make("CREATE MATERIALIZED VIEW mv AS SELECT x, count(*) AS n FROM t GROUP BY x").await;
                make("CREATE VIEW pv AS SELECT * FROM mv").await;
                make("CREATE TASK x SCHEDULE '1 hour' AS SELECT count(*) FROM t").await;
                make("CREATE TASK y AFTER x AS SELECT count(*) FROM t").await;
                assert_eq!(refused("DROP VIEW v").await, ("2BP01", "v is read by view w: DROP VIEW v CASCADE drops them too, or drop them first".into()), "keep {keep}");
                assert_eq!(refused("DROP MATERIALIZED VIEW mv").await, ("2BP01", "mv is followed by view pv: DROP MATERIALIZED VIEW mv CASCADE drops them too, or drop them first".into()), "keep {keep}");
                assert_eq!(refused("DROP FUNCTION m").await, ("2BP01", "m is called by view c: DROP FUNCTION m CASCADE drops them too, or drop them first".into()), "keep {keep}");
                assert_eq!(refused("DROP TASK x").await, ("2BP01", "x is waited for by task y: drop them first".into()), "keep {keep}");
                make("CREATE MATERIALIZED VIEW mv_x AFTER x AS SELECT x, count(*) AS n FROM t GROUP BY x").await;
                assert_eq!(refused("DROP TASK x").await, ("2BP01", "x is waited for by materialized view mv_x, task y: drop them first".into()), "keep {keep}: a materialized view after it too");
                make("DROP MATERIALIZED VIEW mv_x").await;
                // (a replace is not a DROP: each object is made again with its readers left as they are)
                make("CREATE OR REPLACE VIEW v AS SELECT * FROM t WHERE true").await;
                make("CREATE OR REPLACE MACRO m(a) AS (a + 2)").await;
                make("CREATE OR REPLACE MATERIALIZED VIEW mv AS SELECT x, count(*) AS n FROM t GROUP BY x").await;
                // (a schema's DROP CASCADE: a view over a view and a view calling a macro of the schema, none refused)
                make("CREATE SCHEMA s").await;
                make("CREATE TABLE s.t2 (x BIGINT)").await;
                make("CREATE VIEW s.a AS SELECT * FROM s.t2").await;
                make("CREATE VIEW s.b AS SELECT * FROM s.a").await;
                make("CREATE MACRO s.dbl(a) AS (a * 2)").await;
                make("CREATE VIEW s.c AS SELECT s.dbl(x) AS y FROM s.t2").await;
                make("DROP SCHEMA s CASCADE").await;
                // (CASCADE takes the readers with the object, and each reader of a reader first)
                through("DROP VIEW v CASCADE").await;
                through("DROP MATERIALIZED VIEW mv CASCADE").await;
                through("DROP FUNCTION m CASCADE").await;
                assert!(crate::ddl::refusing_readers(&lake, "t").await.unwrap().is_empty(), "keep {keep}: no view or task reads t any more");
                assert!(crate::ddl::callers(&lake, "m").await.unwrap().is_empty());
                marks.abort();
                crate::memory_lake::forget_memory(&lake.url);
            }
        })
        .await
    }

    /// `DROP SCHEMA s CASCADE` (M2) drops the views and materialized views outside `s` that read its objects, deepest first, then
    /// the schema with its objects. A streaming task outside that reads one refuses the DROP (2BP01) before anything is dropped,
    /// through the statement and through the DROP's own arm. EXPLAIN lists the drops in that order. UNDROP brings them back.
    #[tokio::test]
    async fn a_schema_cascade_drops_the_views_outside_it_and_a_task_refuses_it() {
        crate::auth::as_node(async {
            for keep in [false, true] {
                let (app, marks) = lake_app().await;
                let lake = app.lake.clone();
                let node = crate::auth::Principal::node();
                let make = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                        crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    }
                };
                // (through `statement::run`, as a door runs it: CASCADE is taken apart there; EXPLAIN's rows are returned)
                let run = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                        let who = crate::routines::Who::signed(node.clone(), node.role, false);
                        let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                        anyhow::Ok(crate::statement::whole(ran).await?.rows)
                    }
                };
                if keep {
                    lake.cat.keep_records().await.unwrap();
                }
                make("CREATE SCHEMA s").await;
                make("CREATE TABLE s.t (x BIGINT)").await;
                make("CREATE VIEW s.v AS SELECT * FROM s.t").await;
                make("CREATE MACRO s.f(a) AS (a + 1)").await;
                make("CREATE VIEW w AS SELECT * FROM s.v").await; // (public.w reads s.v)
                make("CREATE VIEW x AS SELECT s.f(1) AS y").await; // (public.x calls s.f)
                make("CREATE MATERIALIZED VIEW m AS SELECT x, count(*) AS n FROM s.t GROUP BY x").await; // (public.m over s.t)
                crate::tasks::create(&lake, "feed", &serde_json::from_value(serde_json::json!({"source": "s.t", "target": "feed_out", "sql": "SELECT * FROM s.t"})).unwrap(), &node.scope).await.unwrap();
                // (a streaming task outside reads s.t: DROP SCHEMA refuses, through the statement and the arm, and nothing goes)
                let e = run("DROP SCHEMA s CASCADE").await.expect_err("refused: a task reads s.t");
                assert!(crate::codes::of(&e) == "2BP01" && format!("{e:#}").contains("task feed"), "keep {keep}: {e:#}");
                let e = crate::write::on_node(&app, crate::write::parse("DROP SCHEMA s CASCADE").unwrap(), None, &node).await.expect_err("the DROP's own arm refuses too");
                assert!(crate::codes::of(&e) == "2BP01" && format!("{e:#}").contains("schema s is read by") && format!("{e:#}").contains("task feed"), "keep {keep}: {e:#}");
                let e = run("EXPLAIN DROP SCHEMA s CASCADE").await.expect_err("EXPLAIN refuses as the DROP does");
                assert_eq!(crate::codes::of(&e), "2BP01", "keep {keep}: {e:#}");
                for sql in ["SELECT * FROM s.v", "SELECT * FROM w", "SELECT * FROM x", "SELECT * FROM m"] {
                    run(sql).await.unwrap_or_else(|e| panic!("keep {keep}: {sql} is still there: {e:#}"));
                }
                run("DROP TASK feed").await.unwrap();
                // (the plan: the views outside that read s, deepest first, then the schema's own DROP, last)
                let said: Vec<String> = run("EXPLAIN DROP SCHEMA s CASCADE").await.expect("EXPLAIN DROP SCHEMA s CASCADE")
                    .iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(" "))).collect();
                assert_eq!(said, ["drop DROP MATERIALIZED VIEW \"m\"", "drop DROP VIEW \"w\"", "drop DROP VIEW \"x\"", "drop DROP SCHEMA s CASCADE"], "keep {keep}");
                run("DROP SCHEMA s CASCADE").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                for sql in ["SELECT * FROM w", "SELECT * FROM x", "SELECT * FROM m", "SELECT * FROM s.v"] {
                    assert!(run(sql).await.is_err(), "keep {keep}: {sql} is gone with the schema");
                }
                // (UNDROP SCHEMA brings s's objects back, and UNDROP VIEW brings w and x back with them)
                run("UNDROP SCHEMA s").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                run("UNDROP VIEW w").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                run("UNDROP VIEW x").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                for sql in ["SELECT * FROM s.t", "SELECT * FROM s.v", "SELECT * FROM w", "SELECT * FROM x"] {
                    run(sql).await.unwrap_or_else(|e| panic!("keep {keep}: {sql} after UNDROP: {e:#}"));
                }
                marks.abort();
                crate::memory_lake::forget_memory(&lake.url);
            }
        })
        .await
    }

    /// An ALTER of a column (DROP, RENAME, TYPE) is refused only by a view that names it (`rules::alter::reads_column`, read as
    /// `column_readers`), or by a materialized view or task over the table, whatever it names: a view that doesn't name the
    /// column doesn't stop it (Postgres's rule for a view's column), and a RENAME's new name counts as a column it reads.
    /// A RENAME carries the plain views it can instead (`a_rename_carries_the_plain_views_that_name_the_column`).
    #[tokio::test]
    async fn an_alter_of_a_column_is_refused_only_by_a_view_that_names_it() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let refused = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    let e = crate::write::on_node(&app, stmt, None, &node).await.err().unwrap_or_else(|| panic!("{sql}: not refused"));
                    (crate::codes::of(&e).to_string(), format!("{e:#}"))
                }
            };
            run("CREATE TABLE t (id BIGINT, note VARCHAR, other VARCHAR)").await.unwrap();
            run("CREATE VIEW v AS SELECT id FROM t").await.unwrap();
            run("ALTER TABLE t DROP COLUMN note").await.unwrap(); // (v reads no column but id: it goes ahead)
            run("CREATE VIEW w AS SELECT id, other FROM t").await.unwrap();
            run("CREATE TABLE u (id BIGINT, o2 VARCHAR)").await.unwrap();
            run("CREATE VIEW j AS SELECT t.id, other, u.o2 FROM t JOIN u ON t.id = u.id").await.unwrap();
            let (c, said) = refused("ALTER TABLE t RENAME COLUMN other TO o2").await;
            assert_eq!(c, "0A000", "{said}");
            assert!(said.contains("t is used by view j,") && !said.contains("view w"), "w is carried, j is not: {said}");
            run("DROP VIEW j").await.unwrap();
            run("ALTER TABLE t RENAME COLUMN other TO o2").await.unwrap(); // (w is carried: it reads o2 as other)
            let (c, said) = refused("ALTER TABLE t DROP COLUMN o2").await;
            assert_eq!(c, "2BP01", "{said}");
            assert!(said.contains("t is used by view w,"), "{said}");
            run("DROP VIEW w").await.unwrap();
            run("CREATE VIEW s AS SELECT * FROM t").await.unwrap();
            let (c, said) = refused("ALTER TABLE t DROP COLUMN o2").await;
            assert_eq!(c, "2BP01", "{said}");
            assert!(said.contains("t is used by view s,") && !said.contains("view v"), "{said}");
            run("DROP VIEW s").await.unwrap();
            run("CREATE MATERIALIZED VIEW m AS SELECT id FROM t").await.unwrap();
            let (c, said) = refused("ALTER TABLE t DROP COLUMN o2").await;
            assert_eq!(c, "2BP01", "{said}");
            assert!(said.contains("materialized view m"), "{said}");
            marks.abort();
        })
        .await
    }

    /// A statement's rows as text, in their order (a row's cells joined by spaces).
    fn texts(batches: Vec<datafusion::arrow::array::RecordBatch>) -> Vec<String> {
        use datafusion::arrow::util::display::array_value_to_string;
        batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(" "))).collect()
    }

    /// A RENAME COLUMN carries the plain views that name the column (`rules::alter::column_renamed`): a view that names it
    /// plainly reads the new name, keeping its own column names and comments (SHOW CREATE). A view the rename can't tell (a
    /// join naming it unqualified) refuses, and so does a rename kept in a transaction, which carries nothing.
    #[tokio::test]
    async fn a_rename_carries_the_plain_views_that_name_the_column() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let write = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await }
            };
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                    anyhow::Ok(crate::statement::whole(ran).await?.rows)
                }
            };
            write("CREATE TABLE t (id BIGINT, note VARCHAR)").await.unwrap();
            write("INSERT INTO t VALUES (1, 'a')").await.unwrap();
            run("CREATE VIEW v AS SELECT id, note FROM t -- notes").await.unwrap();
            write("ALTER TABLE t RENAME COLUMN note TO remark").await.unwrap();
            assert_eq!(texts(run("SELECT note FROM v").await.unwrap()), ["a"]);
            let shown = texts(run("SHOW CREATE VIEW v").await.unwrap()).join("\n");
            assert!(shown.contains("remark AS note") && shown.contains("-- notes"), "{shown}");
            write("CREATE TABLE u (id BIGINT)").await.unwrap();
            run("CREATE VIEW w2 AS SELECT t.id, remark FROM t JOIN u ON t.id = u.id").await.unwrap();
            let e = write("ALTER TABLE t RENAME COLUMN remark TO note2").await.expect_err("a join naming it unqualified refuses");
            assert_eq!(crate::codes::of(&e), "0A000");
            assert!(format!("{e:#}").contains("view w2"), "{e:#}");
            run("DROP VIEW w2").await.unwrap();
            let e = run("BEGIN; ALTER TABLE t RENAME COLUMN remark TO note2; COMMIT").await.expect_err("a rename kept in a transaction carries nothing");
            assert_eq!(crate::codes::of(&e), "0A000");
            let _ = run("ROLLBACK").await;
            write("ALTER TABLE t RENAME COLUMN remark TO note2").await.unwrap();
            assert!(texts(run("SHOW CREATE VIEW v").await.unwrap()).join("\n").contains("note2 AS note"));
            assert_eq!(texts(run("SELECT note FROM v").await.unwrap()), ["a"]);
            marks.abort();
        })
        .await
    }

    /// A table's rename carries the plain views that read it and the grants on it (`ddl::carried_readers`, `users::tables_renamed`),
    /// and a view's rename carries the views of it. A transaction's dbt swap keeps its readers on the name it takes (`ddl::staying`),
    /// and so does a rename run at once in one. A view the rename can't rewrite refuses, naming it.
    #[tokio::test]
    async fn a_rename_carries_the_plain_views_that_read_the_table() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let write = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await }
            };
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                    anyhow::Ok(crate::statement::whole(ran).await?.rows)
                }
            };
            write("CREATE TABLE t (id BIGINT)").await.unwrap();
            write("INSERT INTO t VALUES (1)").await.unwrap();
            run("CREATE VIEW v AS SELECT t.id FROM t").await.unwrap();
            run("CREATE VIEW vv AS SELECT * FROM v").await.unwrap();
            run("CREATE ROLE r").await.unwrap();
            run("GRANT SELECT ON t TO r").await.unwrap();
            write("ALTER TABLE t RENAME TO u").await.unwrap();
            assert!(texts(run("SHOW CREATE VIEW v").await.unwrap()).join("\n").contains("FROM u"));
            assert_eq!(texts(run("SELECT id FROM v").await.unwrap()), ["1"]);
            assert_eq!(texts(run("SELECT on_name FROM pondra.grants WHERE grantee = 'r'").await.unwrap()), ["u"], "r's grant is on u");
            assert_eq!(texts(run("SELECT name FROM pondra.depends WHERE reader = 'v'").await.unwrap()), ["u"], "v reads u");
            run("ALTER VIEW v RENAME TO w").await.unwrap();
            assert!(texts(run("SHOW CREATE VIEW vv").await.unwrap()).join("\n").contains("FROM w"));
            assert_eq!(texts(run("SELECT id FROM vv").await.unwrap()), ["1"]);
            // (dbt's table swap: the view of u reads the new rows, and the grant stays on u)
            run("CREATE TABLE u_tmp (id BIGINT)").await.unwrap();
            run("INSERT INTO u_tmp VALUES (2)").await.unwrap();
            run("BEGIN; ALTER TABLE u RENAME TO u_bak; ALTER TABLE u_tmp RENAME TO u; GRANT SELECT ON u TO r; COMMIT").await.unwrap();
            assert_eq!(texts(run("SELECT id FROM w").await.unwrap()), ["2"]);
            assert_eq!(texts(run("SELECT id FROM vv").await.unwrap()), ["2"]);
            let grants = texts(run("SELECT on_name FROM pondra.grants WHERE grantee = 'r'").await.unwrap());
            assert!(!grants.is_empty() && grants.iter().all(|g| g == "u"), "{grants:?}");
            run("DROP TABLE u_bak CASCADE").await.unwrap();
            assert_eq!(texts(run("SELECT id FROM vv").await.unwrap()), ["2"]);
            // (dbt's view swap, the same way)
            run("BEGIN; CREATE VIEW w_tmp AS SELECT id FROM u; ALTER VIEW w RENAME TO w_bak; ALTER VIEW w_tmp RENAME TO w; COMMIT").await.unwrap();
            run("DROP VIEW w_bak CASCADE").await.unwrap();
            assert_eq!(texts(run("SELECT id FROM vv").await.unwrap()), ["2"]);
            // (a view whose alias is the new name can't be carried: the rename refuses, naming it)
            run("CREATE VIEW y AS SELECT id FROM u AS z").await.unwrap();
            let e = write("ALTER TABLE u RENAME TO z").await.expect_err("a view the rename can't rewrite refuses");
            assert_eq!(crate::codes::of(&e), "0A000");
            assert!(format!("{e:#}").contains("view y"), "{e:#}");
            marks.abort();
        })
        .await
    }

    /// A RENAME's readers follow by the most specific setting given: a reader's own `binding` (ALTER VIEW … SET), the RENAME's
    /// (`WITH (binding = …)`), the database's (ALTER DATABASE … SET), else the built-in rule (`ddl::readers_follow`). A rename
    /// kept in a transaction, and a dbt swap in one, go by the same rule.
    #[tokio::test]
    async fn a_rename_says_whether_its_readers_follow() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let here = crate::ddl::lake_name(&app.lake);
            let run = |sql: &str| {
                let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                    anyhow::Ok(crate::statement::whole(ran).await?.rows)
                }
            };
            // (what a query or SHOW CREATE gives as text, and a refusal's SQLSTATE)
            let text = |sql: &str| {
                let f = run(sql);
                async move { texts(f.await.unwrap()).join("\n") }
            };
            let refused = |sql: &str| {
                let f = run(sql);
                async move { crate::codes::of(&f.await.expect_err("a refusal")) }
            };
            for sql in [
                "CREATE TABLE t (id BIGINT)", "INSERT INTO t VALUES (1)", "CREATE VIEW a AS SELECT t.id FROM t",
                "CREATE VIEW b AS SELECT t.id FROM t", "CREATE VIEW d AS SELECT t.id FROM t", "ALTER VIEW b SET (binding = 'name')",
                "CREATE ROLE r", "GRANT SELECT ON t TO r",
            ] {
                run(sql).await.unwrap();
            }
            // (the built-in rule: a plain rename moves a view and a grant; b's own 'name' holds it on t)
            // (a view that names a missing table can't be read, so each name a stay leaves is made again)
            run("ALTER TABLE t RENAME TO t2").await.unwrap();
            run("CREATE TABLE t (id BIGINT)").await.unwrap();
            run("INSERT INTO t VALUES (5)").await.unwrap();
            assert!(text("SHOW CREATE VIEW a").await.contains("FROM t2"));
            assert!(text("SHOW CREATE VIEW d").await.contains("FROM t2"));
            assert_eq!(text("SELECT id FROM a").await, "1", "a reads t2, the renamed table");
            let b = text("SHOW CREATE VIEW b").await;
            assert!(b.contains("FROM t") && !b.contains("t2"), "{b}");
            assert_eq!(text("SELECT id FROM b").await, "5", "b still reads t");
            assert_eq!(text("SELECT on_name FROM pondra.grants WHERE grantee = 'r'").await, "t2");
            // (the RENAME's own setting beats the built-in rule: a and d stay on t2, and the grant with them)
            run("ALTER TABLE t2 RENAME TO t3 WITH (binding = 'name')").await.unwrap();
            run("CREATE TABLE t2 (id BIGINT)").await.unwrap();
            run("INSERT INTO t2 VALUES (6)").await.unwrap();
            assert!(text("SHOW CREATE VIEW a").await.contains("FROM t2"));
            assert!(text("SHOW CREATE VIEW d").await.contains("FROM t2"));
            assert_eq!(text("SELECT id FROM a").await, "6", "a stays on the name, and reads what takes it");
            assert_eq!(text("SELECT on_name FROM pondra.grants WHERE grantee = 'r'").await, "t2");
            // (a reader's own setting beats the RENAME's: e stays on x; a view's RENAME takes its setting too)
            for sql in [
                "CREATE TABLE x (id BIGINT)", "CREATE VIEW e AS SELECT x.id FROM x", "ALTER VIEW e SET (binding = 'name')",
                "ALTER TABLE x RENAME TO x2 WITH (binding = 'object')", "ALTER VIEW b RENAME TO b2 WITH (binding = 'name')",
            ] {
                run(sql).await.unwrap();
            }
            run("CREATE TABLE x (id BIGINT)").await.unwrap();
            let e = text("SHOW CREATE VIEW e").await;
            assert!(e.contains("FROM x") && !e.contains("x2"), "{e}");
            // (the database's default: an unset view stays on a plain rename; the RENAME's 'object' makes it follow; a view's own
            // 'object' follows too; RESET takes the default away)
            run(&format!("ALTER DATABASE {here} SET (binding = 'name')")).await.unwrap();
            for sql in ["CREATE TABLE p (id BIGINT)", "CREATE VIEW f AS SELECT p.id FROM p", "ALTER TABLE p RENAME TO p2"] {
                run(sql).await.unwrap();
            }
            run("CREATE TABLE p (id BIGINT)").await.unwrap();
            let f = text("SHOW CREATE VIEW f").await;
            assert!(f.contains("FROM p") && !f.contains("p2"), "{f}");
            for sql in [
                "CREATE TABLE q (id BIGINT)", "CREATE VIEW h AS SELECT q.id FROM q", "ALTER TABLE q RENAME TO q2 WITH (binding = 'object')",
                "CREATE TABLE s (id BIGINT)", "CREATE VIEW k AS SELECT s.id FROM s", "ALTER VIEW k SET (binding = 'object')",
                "ALTER TABLE s RENAME TO s2",
            ] {
                run(sql).await.unwrap();
            }
            assert!(text("SHOW CREATE VIEW h").await.contains("FROM q2"));
            assert!(text("SHOW CREATE VIEW k").await.contains("FROM s2"));
            run(&format!("ALTER DATABASE {here} RESET (binding)")).await.unwrap();
            for sql in ["CREATE TABLE m (id BIGINT)", "CREATE VIEW n AS SELECT m.id FROM m", "ALTER TABLE m RENAME TO m2"] {
                run(sql).await.unwrap();
            }
            assert!(text("SHOW CREATE VIEW n").await.contains("FROM m2"));
            // (the words and the codes refused: a RENAME's other option, a bad word, and the database's bad word)
            assert_eq!(refused("ALTER TABLE x2 RENAME TO y WITH (other = 1)").await, "42601");
            assert_eq!(refused("ALTER TABLE x2 RENAME TO y WITH (binding = 'maybe')").await, "22023");
            assert_eq!(refused(&format!("ALTER DATABASE {here} SET (binding = 'maybe')")).await, "22023");
            // (a rename kept in a transaction: the statement's 'name' keeps an unset view; a view's rename at once, 'object', moves its reader)
            for sql in [
                "CREATE TABLE k1 (id BIGINT)", "CREATE VIEW vk AS SELECT k1.id FROM k1",
                "BEGIN; ALTER TABLE k1 RENAME TO k2 WITH (binding = 'name'); COMMIT",
                "CREATE VIEW vw AS SELECT k2.id FROM k2", "CREATE VIEW vr AS SELECT id FROM vw",
                "BEGIN; ALTER VIEW vw RENAME TO vw2 WITH (binding = 'object'); COMMIT",
            ] {
                run(sql).await.unwrap();
            }
            run("CREATE TABLE k1 (id BIGINT)").await.unwrap();
            assert!(text("SHOW CREATE VIEW vk").await.contains("FROM k1"));
            assert!(text("SHOW CREATE VIEW vr").await.contains("FROM vw2"));
            // (dbt's swap in one transaction: a view set 'object' follows the table to its backup; an unset one stays on the
            // name, which reads the new table, and survives the backup's drop)
            for sql in [
                "CREATE TABLE dm (id BIGINT)", "INSERT INTO dm VALUES (1)", "CREATE TABLE dm_new (id BIGINT)", "INSERT INTO dm_new VALUES (2)",
                "CREATE VIEW dv AS SELECT dm.id FROM dm", "CREATE VIEW du AS SELECT dm.id FROM dm", "ALTER VIEW dv SET (binding = 'object')",
                "BEGIN; ALTER TABLE dm RENAME TO dm_bak; ALTER TABLE dm_new RENAME TO dm; COMMIT",
            ] {
                run(sql).await.unwrap();
            }
            assert!(text("SHOW CREATE VIEW dv").await.contains("FROM dm_bak"));
            let du = text("SHOW CREATE VIEW du").await;
            assert!(du.contains("FROM dm") && !du.contains("dm_bak"), "{du}");
            assert_eq!(text("SELECT id FROM du").await, "2");
            run("DROP TABLE dm_bak CASCADE").await.unwrap();
            assert_eq!(text("SELECT id FROM du").await, "2");
            marks.abort();
        })
        .await
    }

    /// One statement's answer on `app` as `texts` gives it (one line per row, the columns joined by spaces).
    async fn run_sql(app: &crate::app::App, node: &crate::auth::Principal, sql: &str) -> anyhow::Result<String> {
        let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
        let who = crate::routines::Who::signed(node.clone(), node.role, false);
        let ran = crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
        Ok(texts(crate::statement::whole(ran).await?.rows).join("\n"))
    }

    /// A schema's and a database's default table and file format (I11): CREATE SCHEMA's WITH and ALTER's SET and RESET keep the
    /// two keys and their formats, refuse the rest and a schema's meaning in the same list, and public has none of its own;
    /// `set::table_format` and `file_format` resolve each to the nearest that is set: the schema's, the database's, else Pondra's.
    #[tokio::test]
    async fn a_schemas_and_a_databases_default_format_is_read_checked_and_resolved() {
        use crate::set::{file_format, table_format, Source};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let here = crate::ddl::lake_name(&app.lake);
            run_sql(&app, &node, "CREATE SCHEMA s WITH (default_table_format = 'pondra')").await.unwrap();
            assert_eq!(table_format(&app.lake, "s").await.unwrap(), ("pondra".to_string(), Source::Schema), "the schema's own");
            let e = run_sql(&app, &node, "CREATE SCHEMA s2 WITH (nope = 1)").await.expect_err("a key it doesn't take");
            assert_eq!(crate::codes::of(&e), "42601", "{e:#}");
            let e = run_sql(&app, &node, "ALTER SCHEMA s SET (default_table_format = 'delta')").await.expect_err("a format that comes later");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("Delta tables come in 1.1"), "{e:#}");
            let e = run_sql(&app, &node, "ALTER SCHEMA s SET (label = 'x', default_table_format = 'pondra')").await.expect_err("a meaning and a default in one list");
            assert!(crate::codes::of(&e) == "0A000" && format!("{e:#}").contains("two statements"), "{e:#}");
            run_sql(&app, &node, "ALTER SCHEMA s SET (label = 'Sales')").await.expect("a meaning alone is the schema's own, as before");
            assert_eq!(table_format(&app.lake, "s").await.unwrap().1, Source::Schema, "and the default stays");
            let e = run_sql(&app, &node, "ALTER SCHEMA public SET (default_table_format = 'pondra')").await.expect_err("public has no record");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            let e = run_sql(&app, &node, "ALTER SCHEMA nope SET (default_table_format = 'pondra')").await.expect_err("no such schema");
            assert_eq!(crate::codes::of(&e), "3F000", "{e:#}");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} SET (default_file_format = 'parquet')")).await.unwrap();
            assert_eq!(file_format(&app.lake, "public").await.unwrap(), ("parquet".to_string(), Source::Database), "public's is the database's");
            assert_eq!(file_format(&app.lake, "s").await.unwrap().1, Source::Database, "and so is a schema's that sets none");
            run_sql(&app, &node, "ALTER SCHEMA s RESET (default_table_format)").await.unwrap();
            assert_eq!(table_format(&app.lake, "s").await.unwrap(), ("pondra".to_string(), Source::Pondra), "RESET falls back to Pondra's own");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} SET (default_table_format = 'pondra')")).await.unwrap();
            assert_eq!(table_format(&app.lake, "s").await.unwrap().1, Source::Database, "the database's, now the schema has none");
            let e = run_sql(&app, &node, &format!("ALTER DATABASE {here} SET (default_table_format = 'DEFAULT')")).await.expect_err("DEFAULT is RESET's");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} RESET (default_file_format, default_table_format)")).await.unwrap();
            assert_eq!(file_format(&app.lake, "public").await.unwrap(), ("parquet".to_string(), Source::Pondra), "RESET of the last key: Pondra's own");
            marks.abort();
        })
        .await
    }

    /// Runs `views::emit_all` until `sql` answers `want`: an EMIT FINAL view's groups come when a node emits, and the test app
    /// starts no loop of its own.
    async fn emit_until(app: &crate::app::App, node: &crate::auth::Principal, sql: &str, want: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            crate::views::emit_all(app).await.unwrap();
            let got = run_sql(app, node, sql).await.unwrap();
            if got == want {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{sql}: {got:?}, not {want:?}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Runs the streaming tasks (`App::run_tasks`, the leader's turn: the test app starts no loop) until `sql` answers `want`.
    async fn tasks_until(app: &crate::app::App, node: &crate::auth::Principal, sql: &str, want: &str) {
        for _ in 0..200 {
            app.run_tasks().await.unwrap();
            if run_sql(app, node, sql).await.unwrap() == want {
                return;
            }
        }
        panic!("{sql} never answered {want:?}: {:?}", run_sql(app, node, sql).await.unwrap());
    }

    /// `sql` by `ddl::apply`, its topic named as the front names it (`feeds::tests`).
    async fn on_topic(app: &crate::app::App, node: &crate::auth::Principal, sql: &str) -> anyhow::Result<()> {
        let topic = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["kafka://127.0.0.1:9/clicks".into()], format: "kafka".into(), options: Default::default() });
        let named = sql.replace("'kafka://127.0.0.1:9/clicks'", &format!("\"{topic}\""));
        let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(&named) else { panic!("{named}") };
        for d in ds {
            crate::ddl::apply(&app.lake, d, node).await?;
        }
        Ok(())
    }

    /// Waits for materialized view `name` to be filled (`App::settle`, as its CREATE waits).
    async fn filled(app: &crate::app::App, name: &str) {
        app.settle(&crate::ddl::Ddl::CreateMaterialized { name: name.into(), sql: String::new(), options: Default::default(), text: None }).await.unwrap()
    }

    /// `v` as the 12-09 H1 tests make it: the materialized view, its rows, its column's label.
    async fn v_stands(app: &crate::app::App, node: &crate::auth::Principal, why: &str) {
        assert!(app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await.unwrap().is_some(), "{why}: the materialized view");
        assert_eq!(run_sql(app, node, "SELECT n FROM v ORDER BY id").await.unwrap(), "10\n20", "{why}: its rows");
        let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap().unwrap();
        assert!(meta.output_about("n").is_some_and(|a| a.get("label") == Some(&serde_json::json!("Count"))), "{why}: its label");
    }

    /// Setup P of the 12-09 H1 tests: `per1`, an EMIT FINAL view with its three groups closed (as the rename test makes it).
    async fn per1_made(app: &crate::app::App, node: &crate::auth::Principal) {
        run_sql(app, node, "CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)").await.unwrap();
        run_sql(app, node, "CREATE MATERIALIZED VIEW per1 WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL").await.unwrap();
        run_sql(app, node, "INSERT INTO clicks VALUES ('a', '2026-01-01 10:00:10'), ('b', '2026-01-01 10:00:20'), ('a', '2026-01-01 10:01:05'), ('c', '2026-01-01 10:02:30')").await.unwrap();
        emit_until(app, node, "SELECT count(*) AS c FROM per1", "3").await;
    }

    /// A view that ends in EMIT FINAL takes the forms only a parse hook reads, as any view does: a column's inline settings
    /// (`front::expand_front` hands it to `write` as written, which reads it without those words).
    #[tokio::test]
    async fn an_emit_final_view_takes_a_columns_inline_settings() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::format::require(&app.lake, crate::format::LISTS, "a view's label").await.unwrap(); // (a label is a table's meaning: format 6)
            run_sql(&app, &node, "CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW per1 WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n WITH (label = 'Count') FROM clicks GROUP BY 1, 2 EMIT FINAL").await.unwrap();
            run_sql(&app, &node, "INSERT INTO clicks VALUES ('a', '2026-01-01 10:00:10'), ('b', '2026-01-01 10:00:20'), ('a', '2026-01-01 10:01:05'), ('c', '2026-01-01 10:02:30')").await.unwrap();
            emit_until(&app, &node, "SELECT count(*) AS c FROM per1", "3").await;
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("per1")).await.unwrap().unwrap();
            assert!(meta.output_about("n").is_some_and(|a| a.get("label") == Some(&serde_json::json!("Count"))), "its label");
            marks.abort();
        })
        .await
    }

    /// 12-09 audit H1: a replace refused by its topic's trial (its options, its columns, its key facts or its inline settings)
    /// leaves the materialized view it replaces as it was: the trial is made before the drop, a topic's too.
    #[tokio::test]
    async fn a_refused_replace_leaves_the_materialized_view_as_it_was() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::format::require(&app.lake, crate::format::LISTS, "a view's label").await.unwrap(); // (a label is a table's meaning: format 6)
            for sql in ["CREATE TABLE t (id BIGINT, n BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20)", "CREATE MATERIALIZED VIEW v AS SELECT id, n AS n WITH (label = 'Count') FROM t"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            v_stands(&app, &node, "before").await;
            const K: &str = "FROM 'kafka://127.0.0.1:9/clicks'";
            let e = on_topic(&app, &node, &format!("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT key AS key WITH (private = true), value {K}")).await.expect_err("private");
            assert_eq!(crate::codes::of(&e), "42809", "{e:#}");
            v_stands(&app, &node, "private").await;
            for sql in [
                format!("CREATE OR REPLACE MATERIALIZED VIEW v (CONSTRAINT v_k PRIMARY KEY (nope) NOT ENFORCED) AS SELECT key, value {K}"),
                format!("CREATE OR REPLACE MATERIALIZED VIEW v WITH (start = 'sometime') AS SELECT key, value {K}"),
                format!("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT nope {K}"),
            ] {
                on_topic(&app, &node, &sql).await.expect_err(&sql);
                v_stands(&app, &node, &sql).await;
            }
            // (EMIT FINAL: per1's replace is refused by its trial, and its count stands)
            per1_made(&app, &node).await;
            let e = run_sql(&app, &node, "CREATE OR REPLACE MATERIALIZED VIEW per1 WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(nope) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL").await.expect_err("an unknown column");
            assert_eq!(crate::codes::of(&e), "42703", "{e:#}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS c FROM per1").await.unwrap(), "3", "per1's count stands");
            on_topic(&app, &node, &format!("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT key, value {K}")).await.expect("a topic's view replaces v");
            marks.abort();
        })
        .await
    }

    /// 12-09 audit H1 and L4: a replace that fails after its drop (a query reading the view it replaces, through a view, a fill or
    /// a commit that fails) puts the view back as it was: its rows, comment, key facts, meaning and SUSPEND (`ddl::Before`).
    #[tokio::test]
    async fn a_replace_failing_after_its_drop_puts_the_view_back() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::format::require(&app.lake, crate::format::LISTS, "a view's label").await.unwrap(); // (a label is a table's meaning: format 6)
            for sql in ["CREATE TABLE t (id BIGINT, n BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20)", "CREATE MATERIALIZED VIEW v AS SELECT id, n AS n WITH (label = 'Count') FROM t", "CREATE VIEW pv AS SELECT * FROM v", "COMMENT ON MATERIALIZED VIEW v IS 'kept'"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let e = run_sql(&app, &node, "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n FROM v").await.expect_err("v reads itself");
            assert!(format!("{e:#}").contains("can't be made again from a query that reads it"), "{e:#}");
            v_stands(&app, &node, "reads itself").await;
            // (a new query reading v through pv is refused before anything is dropped: the staged way (`Ddl::Staged`) finds it so too)
            run_sql(&app, &node, "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n FROM pv").await.expect_err("through pv");
            v_stands(&app, &node, "through pv").await;
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "v")).await.unwrap().is_some_and(|c| c == "kept"), "the comment stands");
            assert_eq!(run_sql(&app, &node, "SELECT n FROM pv ORDER BY id").await.unwrap(), "10\n20", "pv reads v");
            per1_made(&app, &node).await;
            let e = run_sql(&app, &node, "CREATE OR REPLACE MATERIALIZED VIEW per1 AS SELECT date_bin(INTERVAL '1 minute', w) AS w, u, count(*) AS n FROM per1 GROUP BY 1, 2 EMIT FINAL").await.expect_err("reads per1");
            assert!(format!("{e:#}").contains("can't be made again from a query that reads it"), "{e:#}");
            emit_until(&app, &node, "SELECT count(*) AS c FROM per1", "3").await;
            // (step 0 stops here)
            let e = crate::ddl::failed_after_drop(&app.lake, "v", anyhow::anyhow!("a fill failed"), &node).await.unwrap();
            assert_eq!(format!("{e:#}"), "a fill failed");
            filled(&app, "v").await;
            v_stands(&app, &node, "after the drop").await;
            let e = crate::ddl::failed_after_drop(&app.lake, "per1", anyhow::anyhow!("a commit failed"), &node).await.unwrap();
            assert_eq!(format!("{e:#}"), "a commit failed");
            filled(&app, "per1").await;
            emit_until(&app, &node, "SELECT count(*) AS c FROM per1", "3").await;
            // (a topic's view: its key fact and its label stand, and its feed is back)
            on_topic(&app, &node, "CREATE MATERIALIZED VIEW f (CONSTRAINT f_k PRIMARY KEY (key) NOT ENFORCED) AS SELECT key AS key WITH (label = 'Key'), value FROM 'kafka://127.0.0.1:9/clicks'").await.unwrap();
            let e = crate::ddl::failed_after_drop(&app.lake, "f", anyhow::anyhow!("a fill failed"), &node).await.unwrap();
            assert_eq!(format!("{e:#}"), "a fill failed");
            assert!(app.lake.cat.get::<crate::views::Feed>(&crate::views::feed_key("f")).await.unwrap().is_some(), "f's feed is back");
            let f = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("f")).await.unwrap().unwrap();
            assert!(f.output_about("key").is_some_and(|a| a.get("label") == Some(&serde_json::json!("Key"))), "f's label");
            assert!(crate::facts::key_facts_in(&app.lake, "f").await.unwrap().is_some_and(|fs| format!("{fs:?}").contains("key")), "f's key fact");
            // (a suspended view keeps its SUSPEND)
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW s AS SELECT id, median(n) AS m FROM t GROUP BY id").await.unwrap();
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW s SUSPEND").await.unwrap();
            let e = crate::ddl::failed_after_drop(&app.lake, "s", anyhow::anyhow!("a fill failed"), &node).await.unwrap();
            assert_eq!(format!("{e:#}"), "a fill failed");
            let s = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("s")).await.unwrap().unwrap();
            assert!(s.rerun.is_some_and(|r| r.suspended), "s is still suspended");
            // (a view whose table publishes is never replaced the staged way: its back-up puts it back as today's path does)
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW pubv AS SELECT id, n FROM t").await.unwrap();
            let mut pub_table = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("pubv")).await.unwrap().unwrap();
            pub_table.publish = vec!["delta".into()];
            app.lake.cat.commit(vec![(crate::store::table_key("pubv"), crate::store::json(&pub_table))], &[]).await.unwrap();
            let e = crate::ddl::failed_after_drop(&app.lake, "pubv", anyhow::anyhow!("a fill failed"), &node).await.unwrap();
            assert_eq!(format!("{e:#}"), "a fill failed");
            filled(&app, "pubv").await;
            assert_eq!(run_sql(&app, &node, "SELECT n FROM pubv ORDER BY id").await.unwrap(), "10\n20", "pubv is back with its rows");
            marks.abort();
        })
        .await
    }

    /// 12-10 M1: a staged materialized view takes `v`'s place in one commit (`ddl::swap_in`): `v` answers the staged query under the
    /// staged view's id, its grants and comment stay, the old view's producers go, and it runs on.
    #[tokio::test]
    async fn a_staged_view_takes_the_views_place_in_one_commit() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE t (id BIGINT, g VARCHAR, v BIGINT)", "INSERT INTO t VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)",
                "CREATE MATERIALIZED VIEW v AS SELECT g, sum(v) AS s, count(*) AS n FROM t GROUP BY g", "CREATE USER ann PASSWORD 'ann-password-1'",
                "GRANT SELECT ON v TO ann", "COMMENT ON MATERIALIZED VIEW v IS 'kept'", "CREATE MATERIALIZED VIEW v_next AS SELECT g, max(v) AS top FROM t GROUP BY g"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            filled(&app, "v_next").await;
            let old = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await.unwrap().unwrap();
            let old_job = crate::views::job_id("v", &old).to_string();
            let staged = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v_next")).await.unwrap().unwrap();
            let staged_job = crate::views::job_id("v_next", &staged).to_string();
            let answer = crate::ddl::swap_in(&app.lake, "v", "v_next").await.unwrap();
            assert_eq!(answer["view"], "v");
            assert!(answer.get("renamed").is_none(), "{answer}");
            assert_eq!(run_sql(&app, &node, "SELECT g, top FROM v ORDER BY g").await.unwrap(), "a 20\nb 5", "v answers the staged query");
            let now = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await.unwrap().unwrap();
            assert_eq!(now.id.as_deref(), Some(staged_job.as_str()), "v takes the staged view's id");
            assert!(app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v_next")).await.unwrap().is_none(), "no v/v_next");
            assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v_next")).await.unwrap().is_none(), "no t/v_next");
            let left: Vec<String> = app.lake.cat.scan_raw("p/", "p0").await.unwrap().into_keys().filter(|k| k.trim_start_matches("p/").split(':').any(|part| part == old_job)).collect();
            assert!(left.is_empty(), "no producer of v's old id is left: {left:?}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS n FROM pondra.flows WHERE name = 'v'").await.unwrap(), "1", "one v in pondra.flows");
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap();
            assert_eq!(run_sql(&app, &ann, "SELECT count(*) AS n FROM v").await.unwrap(), "2", "ann still reads v");
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "v")).await.unwrap().is_some_and(|c| c == "kept"), "the comment stands");
            run_sql(&app, &node, "INSERT INTO t VALUES (4, 'b', 7)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT g, top FROM v ORDER BY g").await.unwrap(), "a 20\nb 7", "v runs on");
            marks.abort();
        })
        .await
    }

    /// The `Ddl::Staged` step for `sql`, a `CREATE OR REPLACE MATERIALIZED VIEW` as a statement parses it, as a statement sends it.
    fn staged_make(name: &str, job: &str, sql: &str) -> crate::ddl::Ddl {
        let Some(crate::write::Stmt::Ddl(mut ds)) = crate::write::parse(sql) else { panic!("{sql}") };
        crate::ddl::Ddl::Staged { name: name.into(), job: job.into(), step: crate::ddl::Step::Make(Box::new(ds.remove(0))) }
    }

    /// A staged step of `name` other than `Make` (`Swap`, `Drop`), by the same job.
    fn staged_step(name: &str, job: &str, step: crate::ddl::Step) -> crate::ddl::Ddl {
        crate::ddl::Ddl::Staged { name: name.into(), job: job.into(), step }
    }

    /// The catalog's keys that name a staged view or table (`$next-`), of any kind.
    async fn staged_keys(app: &crate::app::App) -> Vec<String> {
        app.lake.cat.scan_raw("", "\x7f").await.unwrap().into_keys().filter(|k| k.contains("$next-")).collect()
    }

    /// `t` (id, g, v) with rows, and `v` over it: a GROUP BY view with a comment on it, as the staged tests start from.
    async fn grouped_v(app: &crate::app::App, node: &crate::auth::Principal) {
        for sql in ["CREATE TABLE t (id BIGINT, g VARCHAR, v BIGINT)", "INSERT INTO t VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)",
            "CREATE MATERIALIZED VIEW v AS SELECT g, sum(v) AS s, count(*) AS n FROM t GROUP BY g", "COMMENT ON MATERIALIZED VIEW v IS 'kept'"] {
            run_sql(app, node, sql).await.unwrap();
        }
    }

    /// CREATE OR REPLACE MATERIALIZED VIEW in steps (audit 12-10 M1): `Make` makes the new view under `sys::next` while `v` stands and
    /// answers; `Swap` takes its place in one commit, its comment stays on it, and it runs on; the same statement again is answered as done.
    #[tokio::test]
    async fn staged_steps_make_and_swap() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            grouped_v(&app, &node).await;
            let job = "stage-1";
            let sql = "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, max(v) AS top FROM t GROUP BY g";
            let made = crate::ddl::apply(&app.lake, staged_make("v", job, sql), &node).await.unwrap();
            let staged = crate::sys::next("v", job);
            assert_eq!(made["staged"], staged.as_str(), "{made}");
            assert_eq!(run_sql(&app, &node, "SELECT g, s FROM v ORDER BY g").await.unwrap(), "a 30\nb 5", "v answers its old query while the new one fills");
            filled(&app, &staged).await;
            run_sql(&app, &node, "INSERT INTO t VALUES (4, 'b', 7)").await.unwrap(); // (the staged view runs on: its second run reads its own table by name)
            let swapped = crate::ddl::apply(&app.lake, staged_step("v", job, crate::ddl::Step::Swap), &node).await.unwrap();
            assert_eq!(swapped["view"], "v", "{swapped}");
            assert!(swapped.get("renamed").is_none(), "{swapped}");
            assert_eq!(run_sql(&app, &node, "SELECT g, top FROM v ORDER BY g").await.unwrap(), "a 20\nb 7", "v answers the new query over every row");
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "v")).await.unwrap().is_some_and(|c| c == "kept"), "the comment stays on v");
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            run_sql(&app, &node, "INSERT INTO t VALUES (5, 'a', 99)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT g, top FROM v ORDER BY g").await.unwrap(), "a 99\nb 7", "an insert reaches v");
            let again = crate::ddl::apply(&app.lake, staged_make("v", job, sql), &node).await.unwrap();
            assert!(again.get("staged").is_none() && again["materialized"] == true, "a retry of a swapped statement is done: {again}");
            assert!(staged_keys(&app).await.is_empty(), "and makes nothing");
            marks.abort();
        })
        .await
    }

    /// Two `Make`s of one job leave one staged view; `Drop` lets it go with no `$next-` key left and `v` as it was; a `Swap` after that
    /// is refused, as the view it would take is gone.
    #[tokio::test]
    async fn a_staged_view_is_made_once_per_job_and_dropped_or_refused() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            grouped_v(&app, &node).await;
            let job = "stage-2";
            let sql = "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, max(v) AS top FROM t GROUP BY g";
            crate::ddl::apply(&app.lake, staged_make("v", job, sql), &node).await.unwrap();
            crate::ddl::apply(&app.lake, staged_make("v", job, sql), &node).await.unwrap();
            let views = app.lake.cat.scan_raw("v/", "v0").await.unwrap().into_keys().filter(|k| k.contains("$next-")).count();
            assert_eq!(views, 1, "one staged view");
            let staged = crate::sys::next("v", job);
            let dropped = crate::ddl::apply(&app.lake, staged_step("v", job, crate::ddl::Step::Drop), &node).await.unwrap();
            assert_eq!(dropped["dropped"], staged.as_str(), "{dropped}");
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            assert_eq!(run_sql(&app, &node, "SELECT g, s FROM v ORDER BY g").await.unwrap(), "a 30\nb 5", "v as it was");
            let e = crate::ddl::apply(&app.lake, staged_step("v", job, crate::ddl::Step::Swap), &node).await.expect_err("its view is gone");
            assert!(format!("{e:#}").contains("its new view is gone"), "{e:#}");
            marks.abort();
        })
        .await
    }

    /// An EMIT FINAL view's replace is staged too: `Make` and `Drop` leave no `$next-` key, and the view answers as it did.
    #[tokio::test]
    async fn an_emit_final_views_staged_make_is_dropped_clean() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            per1_made(&app, &node).await;
            let job = "stage-3";
            let sql = "CREATE OR REPLACE MATERIALIZED VIEW per1 WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL";
            let made = crate::ddl::apply(&app.lake, staged_make("per1", job, sql), &node).await.unwrap();
            assert_eq!(made["staged"], crate::sys::next("per1", job).as_str(), "{made}");
            crate::ddl::apply(&app.lake, staged_step("per1", job, crate::ddl::Step::Drop), &node).await.unwrap();
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            emit_until(&app, &node, "SELECT count(*) AS c FROM per1", "3").await;
            marks.abort();
        })
        .await
    }

    /// The staged way doesn't fit a plain view made materialized, a topic-fed view, a topic's query, or a view whose table publishes:
    /// each is replaced as today, with no `staged` key in its answer.
    #[tokio::test]
    async fn a_replace_the_staged_way_does_not_fit_takes_todays_path() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE t (id BIGINT, n BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20)", "CREATE VIEW pv AS SELECT id, n FROM t",
                "CREATE MATERIALIZED VIEW m AS SELECT id, n FROM t", "CREATE MATERIALIZED VIEW tv AS SELECT id, n FROM t"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let made = crate::ddl::apply(&app.lake, staged_make("pv", "fb-1", "CREATE OR REPLACE MATERIALIZED VIEW pv AS SELECT id, n FROM t"), &node).await.unwrap();
            assert!(made.get("staged").is_none(), "a plain view made materialized: {made}");
            filled(&app, "pv").await; // (made by `ddl::apply`, which doesn't wait for the fill: a statement's settle does)
            assert_eq!(run_sql(&app, &node, "SELECT n FROM pv ORDER BY id").await.unwrap(), "10\n20");
            const K: &str = "'kafka://127.0.0.1:9/clicks'";
            let topic = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["kafka://127.0.0.1:9/clicks".into()], format: "kafka".into(), options: Default::default() });
            let named = |sql: &str| sql.replace(K, &format!("\"{topic}\""));
            on_topic(&app, &node, &format!("CREATE MATERIALIZED VIEW f AS SELECT key, value FROM {K}")).await.unwrap();
            let made = crate::ddl::apply(&app.lake, staged_make("f", "fb-2", &named(&format!("CREATE OR REPLACE MATERIALIZED VIEW f AS SELECT key, value FROM {K}"))), &node).await.unwrap();
            assert!(made.get("staged").is_none(), "a topic-fed view: {made}");
            let made = crate::ddl::apply(&app.lake, staged_make("tv", "fb-3", &named(&format!("CREATE OR REPLACE MATERIALIZED VIEW tv AS SELECT key, value FROM {K}"))), &node).await.unwrap();
            assert!(made.get("staged").is_none(), "a topic's query: {made}");
            let mut table = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("m")).await.unwrap().unwrap();
            table.publish = vec!["delta".into()];
            app.lake.cat.commit(vec![(crate::store::table_key("m"), crate::store::json(&table))], &[]).await.unwrap();
            let made = crate::ddl::apply(&app.lake, staged_make("m", "fb-4", "CREATE OR REPLACE MATERIALIZED VIEW m AS SELECT id, n FROM t WHERE n > 0"), &node).await.unwrap();
            assert!(made.get("staged").is_none(), "a view that publishes: {made}");
            filled(&app, "m").await;
            assert_eq!(run_sql(&app, &node, "SELECT n FROM m ORDER BY id").await.unwrap(), "10\n20");
            marks.abort();
        })
        .await
    }

    /// CREATE OR REPLACE MATERIALIZED VIEW through SQL takes the staged steps (`replace::view_staged`): a new query whose first run fails
    /// is refused naming `v`, not the staged view, and `v` is as it was: its id, its rows, `t/v`'s `made`; no staged key is left, and an
    /// insert still reaches `v`.
    #[tokio::test]
    async fn a_failed_replace_leaves_the_view_as_it_was() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            grouped_v(&app, &node).await;
            let before = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await.unwrap().unwrap();
            let made = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap().unwrap().made;
            let e = run_sql(&app, &node, "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, sum(100 / (v - v)) AS s, count(*) AS n FROM t GROUP BY g").await.expect_err("its first run divides by zero");
            assert!(!format!("{e:#}").contains("$next-"), "{e:#}");
            assert!(format!("{e:#}").contains("v"), "{e:#}");
            let now = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await.unwrap().unwrap();
            assert_eq!(now.id, before.id, "v's id");
            assert_eq!(run_sql(&app, &node, "SELECT g, s FROM v ORDER BY g").await.unwrap(), "a 30\nb 5", "v's rows");
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap().unwrap();
            assert_eq!(meta.made, made, "t/v's made");
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            run_sql(&app, &node, "INSERT INTO t VALUES (4, 'b', 7)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT g, s FROM v ORDER BY g").await.unwrap(), "a 30\nb 12", "an insert still reaches v");
            marks.abort();
        })
        .await
    }

    /// A SQL replace of a materialized view answers the new view under its own name, with no staged key, and a grant on it stays: a
    /// user reads the new view after the swap. A second replace works too, and `v`'s folder is a new one (the staged table's).
    #[tokio::test]
    async fn a_replace_swaps_the_new_view_in() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            grouped_v(&app, &node).await;
            run_sql(&app, &node, "CREATE USER ann PASSWORD 'ann-password-1'").await.unwrap();
            run_sql(&app, &node, "GRANT SELECT ON v TO ann").await.unwrap();
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap();
            let sql = "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, max(v) AS top FROM t GROUP BY g";
            let answer = crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap();
            assert_eq!(answer["view"], "v", "{answer}");
            assert!(answer.get("staged").is_none(), "{answer}");
            assert_eq!(run_sql(&app, &node, "SELECT g, top FROM v ORDER BY g").await.unwrap(), "a 20\nb 5", "v answers the new query");
            assert_eq!(run_sql(&app, &ann, "SELECT g, top FROM v ORDER BY g").await.unwrap(), "a 20\nb 5", "ann reads it after the swap");
            assert_eq!(run_sql(&app, &node, "SELECT on_name FROM pondra.grants WHERE grantee = 'ann'").await.unwrap(), "v", "ann's grant on v stays");
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            let first = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap().unwrap().folder("v").to_string();
            let sql = "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, min(v) AS low FROM t GROUP BY g";
            let again = crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap();
            assert!(again.get("staged").is_none() && again["view"] == "v", "{again}");
            assert_eq!(run_sql(&app, &node, "SELECT g, low FROM v ORDER BY g").await.unwrap(), "a 10\nb 5", "a second replace works");
            let second = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap().unwrap().folder("v").to_string();
            assert_ne!(first, second, "v's folder differs from the first replace's");
            marks.abort();
        })
        .await
    }

    /// An EMIT FINAL view replaced through SQL answers its new view under its own name, with no staged key left. (A window view's
    /// `window` option is retired: SQL makes none, so the EMIT FINAL view is the case with more than one table.)
    #[tokio::test]
    async fn an_emit_final_view_replaces_through_sql() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            per1_made(&app, &node).await;
            let sql = "CREATE OR REPLACE MATERIALIZED VIEW per1 WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL";
            let answer = crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap();
            assert_eq!(answer["view"], "per1", "{answer}");
            assert!(answer.get("staged").is_none(), "{answer}");
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            emit_until(&app, &node, "SELECT count(*) AS c FROM per1", "3").await;
            marks.abort();
        })
        .await
    }

    /// A new query that reads `v` through a plain view `pv` is refused with the self-read message, and nothing staged is kept.
    #[tokio::test]
    async fn a_staged_replace_reading_itself_through_a_view_is_refused() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE t (id BIGINT, n BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20)", "CREATE MATERIALIZED VIEW v AS SELECT id, n FROM t",
                "CREATE VIEW pv AS SELECT * FROM v"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let e = crate::ddl::apply(&app.lake, staged_make("v", "rt-1", "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n FROM pv"), &node).await.expect_err("v reads itself through pv");
            assert!(format!("{e:#}").contains("v can't be made again from a query that reads it"), "{e:#}");
            assert!(staged_keys(&app).await.is_empty(), "no $next- key is left");
            assert_eq!(run_sql(&app, &node, "SELECT n FROM v ORDER BY id").await.unwrap(), "10\n20", "v stands");
            marks.abort();
        })
        .await
    }

    /// While a materialized view `m` follows `v`, a staged replace of `v` is refused as today's replace is, before anything is made.
    #[tokio::test]
    async fn a_staged_replace_is_refused_while_a_view_follows_it() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE t (id BIGINT, n BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20)", "CREATE MATERIALIZED VIEW v AS SELECT id, n FROM t",
                "CREATE MATERIALIZED VIEW m AS SELECT id, n FROM v"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let e = crate::ddl::apply(&app.lake, staged_make("v", "fl-1", "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n FROM t WHERE n > 0"), &node).await.expect_err("m follows v");
            assert!(format!("{e:#}").contains("v is followed by"), "{e:#}");
            assert!(staged_keys(&app).await.is_empty(), "nothing made");
            assert_eq!(run_sql(&app, &node, "SELECT n FROM v ORDER BY id").await.unwrap(), "10\n20", "v stands");
            marks.abort();
        })
        .await
    }

    /// DROP SCHEMA CASCADE while `s.v`'s staged view exists: the staged view goes, and nothing named `$next-` is kept to be undropped.
    #[tokio::test]
    async fn drop_schema_cascade_keeps_no_staged_view() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE SCHEMA s", "CREATE TABLE s.t (id BIGINT, n BIGINT)", "INSERT INTO s.t VALUES (1, 10)", "CREATE MATERIALIZED VIEW s.v AS SELECT id, n FROM s.t"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            crate::ddl::apply(&app.lake, staged_make("s.v", "ds-1", "CREATE OR REPLACE MATERIALIZED VIEW s.v AS SELECT id, n FROM s.t WHERE n > 0"), &node).await.unwrap();
            assert!(!staged_keys(&app).await.is_empty(), "the staged view is there");
            run_sql(&app, &node, "DROP SCHEMA s CASCADE").await.unwrap();
            assert!(staged_keys(&app).await.is_empty(), "nothing named $next- is kept to UNDROP");
            marks.abort();
        })
        .await
    }

    /// A staged view a node left behind is let go by the sweep once older than `PONDRA_STAGED_SECS`; `v` stands as it was.
    #[tokio::test]
    async fn a_staged_view_left_behind_is_swept() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            grouped_v(&app, &node).await;
            crate::ddl::apply(&app.lake, staged_make("v", "sw-1", "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, max(v) AS top FROM t GROUP BY g"), &node).await.unwrap();
            // (made long ago, as a node that died mid-replace left it: no setting changed, which other tests would read)
            let mut tables = app.lake.cat.scan::<crate::store::TableMeta>("t/", "t0").await.unwrap();
            for (_, m) in tables.iter_mut().filter(|(k, _)| crate::sys::staged_any(&k[2..])) {
                m.made = m.made.map(|(at, _)| (at, 0));
            }
            crate::replace::drop_stale_staged(&app.lake, &mut tables).await.unwrap();
            assert!(staged_keys(&app).await.is_empty(), "the sweep let the staged view go");
            assert_eq!(run_sql(&app, &node, "SELECT g, s FROM v ORDER BY g").await.unwrap(), "a 30\nb 5", "v as it was");
            marks.abort();
        })
        .await
    }

    /// `pondra.flows` lists the view that stands, and no staged view.
    #[tokio::test]
    async fn pondra_flows_lists_no_staged_view() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            grouped_v(&app, &node).await;
            crate::ddl::apply(&app.lake, staged_make("v", "fl-2", "CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT g, max(v) AS top FROM t GROUP BY g"), &node).await.unwrap();
            assert!(!staged_keys(&app).await.is_empty(), "the staged view is there");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS n FROM pondra.flows WHERE name LIKE '%$next-%'").await.unwrap(), "0");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS n FROM pondra.flows WHERE name = 'v'").await.unwrap(), "1");
            marks.abort();
        })
        .await
    }

    /// A user's `$next-` name is refused (42602): the staged names are the leader's.
    #[tokio::test]
    async fn a_users_next_name_is_refused() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE t (id BIGINT)").await.unwrap();
            let e = run_sql(&app, &node, "CREATE MATERIALIZED VIEW \"v$next-0123abcd\" AS SELECT id FROM t").await.expect_err("a $ name");
            assert_eq!(crate::codes::of(&e), "42602", "{e:#}");
            marks.abort();
        })
        .await
    }

    /// 12-09 audit L5: a readers' binding (a database's or a view's) waits for every node to know format 24 (`NAMED`), as a
    /// table's new name does; RESET doesn't wait.
    #[tokio::test]
    async fn a_readers_binding_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            let here = crate::ddl::lake_name(&lake);
            run_sql(&app, &node, "CREATE TABLE a (v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "CREATE VIEW av AS SELECT a.v FROM a").await.unwrap();
            crate::format::as_if_a_node_knew(&lake, crate::format::NAMED - 1);
            for sql in [format!("ALTER DATABASE {here} SET (binding = 'name')"), "ALTER VIEW av SET (binding = 'name')".to_string()] {
                let e = run_sql(&app, &node, &sql).await.expect_err(&sql);
                assert_eq!(crate::codes::of(&e), "0A000", "{sql}: {e:#}");
                assert!(format!("{e:#}").contains("a setting for a rename's readers (binding)"), "{sql}: {e:#}");
            }
            assert!(lake.cat.get::<serde_json::Value>(crate::ddl::DEFAULT_KEY).await.unwrap().is_none(), "the database's default is not set");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} RESET (binding)")).await.expect("a reset waits for nothing");
            run_sql(&app, &node, "ALTER VIEW av RESET (binding)").await.expect("a reset waits for nothing");
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::NAMED, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::NAMED);
            run_sql(&app, &node, &format!("ALTER DATABASE {here} SET (binding = 'name')")).await.expect("every node knows the format");
            run_sql(&app, &node, "ALTER VIEW av SET (binding = 'name')").await.expect("every node knows the format");
            marks.abort();
        })
        .await
    }

    /// The catalog keys under `v/`, `t/`, `w/` and `p/` that name `old` (its `$open` and `_final` tables too).
    async fn keys_naming(app: &crate::app::App, old: &str) -> Vec<String> {
        let mut found = vec![];
        for (from, to) in [("v/", "v0"), ("t/", "t0"), ("w/", "w0"), ("p/", "p0")] {
            for (key, _) in app.lake.cat.scan::<serde_json::Value>(from, to).await.unwrap() {
                let names = key[from.len()..].split(|c: char| c == '/' || c == ':').any(|part| part == old || part == format!("{old}_final") || part.starts_with(&format!("{old}$")));
                if names {
                    found.push(key);
                }
            }
        }
        found
    }

    /// `ALTER MATERIALIZED VIEW m RENAME TO n` (`ddl::rename_view`): the view keeps its rows and goes on following under the new
    /// name. Its plain readers, comment, index and dependency records follow it, and no catalog key names the old name. An avg view
    /// (its answers worked out as read) renames too, and an EMIT FINAL view keeps each group once across the rename. A materialized view
    /// that follows it is carried; refused under a taken name, and when one would stay on its name (`binding = 'name'`, a transaction).
    #[tokio::test]
    async fn a_materialized_view_is_renamed_and_goes_on_following() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE TABLE t (v VARCHAR)", "INSERT INTO t VALUES ('a'), ('a'), ('b')",
                "CREATE MATERIALIZED VIEW m AS SELECT v, count(*) AS n FROM t GROUP BY v",
                "CREATE VIEW pv AS SELECT * FROM m", "COMMENT ON MATERIALIZED VIEW m IS 'counts per value'", "CREATE INDEX mi ON m (v)",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM pv ORDER BY v").await.unwrap(), "a 2\nb 1");
            // (the rename: n has m's rows, pv reads n, and an INSERT into t shows in n)
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW m RENAME TO n").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM n ORDER BY v").await.unwrap(), "a 2\nb 1", "n has m's rows");
            assert!(run_sql(&app, &node, "SELECT * FROM m").await.is_err(), "m is gone");
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM pv ORDER BY v").await.unwrap(), "a 2\nb 1", "pv reads n");
            run_sql(&app, &node, "INSERT INTO t VALUES ('b'), ('c')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM pv ORDER BY v").await.unwrap(), "a 2\nb 2\nc 1", "an insert shows in n");
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "n")).await.unwrap().is_some_and(|c| c == "counts per value"), "the comment is on n");
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "m")).await.unwrap().is_none(), "none on m");
            assert!(app.lake.cat.get::<crate::index::Index>(&crate::index::key("mi")).await.unwrap().is_some_and(|i| i.table == "n"), "the index is on n");
            assert_eq!(run_sql(&app, &node, "SELECT name FROM pondra.depends WHERE reader = 'pv'").await.unwrap(), "n", "pondra.depends names n");
            assert_eq!(keys_naming(&app, "m").await, Vec::<String>::new(), "no catalog key names m");

            // (an avg view, whose answers are worked out as it is read, is renamed, and the plain view over it reads the same rows)
            for sql in [
                "CREATE TABLE t2 (v VARCHAR, x BIGINT)", "INSERT INTO t2 VALUES ('a', 1), ('a', 2), ('b', 5)",
                "CREATE MATERIALIZED VIEW ma AS SELECT v, avg(x) AS a FROM t2 GROUP BY v", "CREATE VIEW pva AS SELECT * FROM ma",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let before = run_sql(&app, &node, "SELECT v, a FROM pva ORDER BY v").await.unwrap();
            assert_eq!(before.lines().count(), 2, "{before}");
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW ma RENAME TO mb").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, a FROM pva ORDER BY v").await.unwrap(), before, "pva reads the same rows from mb");
            assert_eq!(keys_naming(&app, "ma").await, Vec::<String>::new(), "no catalog key names ma");

            // (EMIT FINAL: the groups closed before the rename are in per2 once, and the ones closed after it go there too)
            run_sql(&app, &node, "CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW per1 WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL").await.unwrap();
            run_sql(&app, &node, "INSERT INTO clicks VALUES ('a', '2026-01-01 10:00:10'), ('b', '2026-01-01 10:00:20'), ('a', '2026-01-01 10:01:05'), ('c', '2026-01-01 10:02:30')").await.unwrap();
            emit_until(&app, &node, "SELECT count(*) AS c FROM per1", "3").await;
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW per1 RENAME TO per2").await.unwrap();
            assert_eq!(keys_naming(&app, "per1").await, Vec::<String>::new(), "no catalog key names per1");
            run_sql(&app, &node, "INSERT INTO clicks VALUES ('d', '2026-01-01 10:05:00')").await.unwrap();
            emit_until(&app, &node, "SELECT count(*) AS c FROM per2", "4").await;
            for _ in 0..3 {
                crate::views::emit_all(&app).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            assert_eq!(run_sql(&app, &node, "SELECT u FROM per2 ORDER BY u").await.unwrap(), "a\na\nb\nc", "each group once");

            // (a materialized view that follows n is carried by its rename: m2 reads x, and an insert shows through both. Refused while
            // it would stay on n, by a 'name' binding, in a transaction too, and under a taken name)
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW m2 AS SELECT v, sum(n) AS s FROM n GROUP BY v").await.unwrap();
            let e = run_sql(&app, &node, "ALTER MATERIALIZED VIEW n RENAME TO x WITH (binding = 'name')").await.expect_err("m2 would stay on n");
            assert_eq!(crate::codes::of(&e), "2BP01");
            assert!(format!("{e:#}").contains("m2"), "{e:#}");
            let e = run_sql(&app, &node, "BEGIN; ALTER MATERIALIZED VIEW n RENAME TO x; COMMIT").await.expect_err("m2 follows n, in a transaction");
            assert!(format!("{e:#}").contains("m2"), "{e:#}");
            let _ = run_sql(&app, &node, "ROLLBACK").await;
            let e = run_sql(&app, &node, "ALTER MATERIALIZED VIEW n RENAME TO pv").await.expect_err("pv is taken");
            assert!(format!("{e:#}").contains("pv"), "{e:#}");
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW n RENAME TO x").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM x ORDER BY v").await.unwrap(), "a 2\nb 2\nc 1", "x has n's rows");
            assert_eq!(run_sql(&app, &node, "SELECT v, s FROM m2 ORDER BY v").await.unwrap(), "a 2\nb 2\nc 1", "m2 reads x");
            run_sql(&app, &node, "INSERT INTO t VALUES ('a')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM x ORDER BY v").await.unwrap(), "a 3\nb 2\nc 1", "an insert shows in x");
            assert_eq!(run_sql(&app, &node, "SELECT v, s FROM m2 ORDER BY v").await.unwrap(), "a 3\nb 2\nc 1", "and through m2");
            marks.abort();
        })
        .await
    }

    /// A materialized view's positions are keyed by its id (`View::id`, step 11 J5): a rename moves none. Its runs go on under one
    /// job across the rename, and a drop takes its marks by that id.
    #[tokio::test]
    async fn a_rename_moves_no_position() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE TABLE src_p (id INT, v VARCHAR)", "INSERT INTO src_p VALUES (1, 'a'), (2, 'a'), (3, 'b')",
                "CREATE MATERIALIZED VIEW byk AS SELECT v, count(*) AS n, median(id) AS m FROM src_p GROUP BY v",
                "ALTER MATERIALIZED VIEW byk SUSPEND", "REFRESH MATERIALIZED VIEW byk", "INSERT INTO src_p VALUES (4, 'c'), (5, 'c')",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let id = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("byk")).await.unwrap().unwrap().id;
            let id = id.expect("a view made now has an id");
            let mark = |job: String| {
                let lake = app.lake.clone();
                async move { lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(&job))).await.unwrap() }
            };
            let before = mark(id.clone()).await.expect("its first run's mark");
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW byk RENAME TO byk2").await.unwrap();
            let v2 = app.lake.cat.get::<crate::views::View>(&crate::views::view_key("byk2")).await.unwrap().unwrap();
            assert_eq!(v2.id.as_deref(), Some(id.as_str()), "v/byk2's id is the same");
            assert_eq!(mark(id.clone()).await, Some(before), "the rename moved no position");
            assert_eq!(keys_naming(&app, "byk").await, Vec::<String>::new(), "no catalog key names byk");
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW byk2").await.unwrap();
            let want = "a 2\nb 1\nc 2";
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM byk2 ORDER BY v").await.unwrap(), want, "each row once");
            assert!(mark(id.clone()).await.unwrap() > before, "the mark is past the rename's");
            run_sql(&app, &node, "INSERT INTO src_p VALUES (6, 'a')").await.unwrap();
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW byk2").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM byk2 ORDER BY v").await.unwrap(), "a 3\nb 1\nc 2", "the next run goes on by key");
            let want_job = vec![Some(format!("rerun:{id}"))];
            let jobs = "SELECT DISTINCT job FROM pondra.runs WHERE kind = 'view.rerun' AND routine IN ('byk', 'byk2')";
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while run_log_texts(&app, jobs).await.unwrap() != want_job && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            assert_eq!(run_log_texts(&app, jobs).await.unwrap(), want_job, "its runs under one job across the rename");
            run_sql(&app, &node, "DROP MATERIALIZED VIEW byk2").await.unwrap();
            assert_eq!(mark(id.clone()).await, None, "a drop takes its marks by its id");
            let deleted = crate::store::producer_key(&format!("{}:deleted", crate::rerun::producer(&id)));
            assert!(app.lake.cat.get::<u64>(&deleted).await.unwrap().is_none(), "and its deleted rows' mark");
            marks.abort();
        })
        .await
    }

    /// A view made before step 11 J5 keeps its marks by its name (`format::JOB_IDS`): a node from before reads them under the name,
    /// so a rename is refused until every node knows the format, and then its name is its id, and its marks stay where they are.
    #[tokio::test]
    async fn a_view_made_before_keeps_its_marks_by_name() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::format::as_if_a_node_knew(&app.lake, crate::format::JOB_IDS - 1);
            for sql in [
                "CREATE TABLE src_o (id INT, v VARCHAR)", "INSERT INTO src_o VALUES (1, 'a'), (2, 'a'), (3, 'b')",
                "CREATE MATERIALIZED VIEW old_v AS SELECT v, count(*) AS n, median(id) AS m FROM src_o GROUP BY v",
                "ALTER MATERIALIZED VIEW old_v SUSPEND", "REFRESH MATERIALIZED VIEW old_v",
                "CREATE TABLE clicks_o (u VARCHAR, ts TIMESTAMP)",
                "CREATE MATERIALIZED VIEW per_o WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks_o GROUP BY 1, 2 EMIT FINAL",
                "INSERT INTO clicks_o VALUES ('a', '2026-01-01 10:00:10'), ('b', '2026-01-01 10:00:20'), ('a', '2026-01-01 10:01:05'), ('c', '2026-01-01 10:02:30')",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            emit_until(&app, &node, "SELECT count(*) AS c FROM per_o", "3").await;
            let view = |name: &'static str| {
                let lake = app.lake.clone();
                async move { lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap() }
            };
            let mark = |producer: &'static str| {
                let lake = app.lake.clone();
                async move { lake.cat.get::<u64>(&crate::store::producer_key(producer)).await.unwrap() }
            };
            let old = view("old_v").await;
            assert!(old.id.is_none(), "a view made now, at a format below JOB_IDS, has no id");
            assert!(crate::format::of(&app.lake.cat).await.unwrap().format < crate::format::JOB_IDS);
            let before = mark("rerun:old_v").await;
            assert!(before.is_some(), "its mark is by its name");
            let e0 = mark("emit:per_o$open").await.expect("its emission's mark");
            assert!(view("per_o$open").await.id.is_none(), "an EMIT FINAL view made before has no id either");
            run_sql(&app, &node, "INSERT INTO src_o VALUES (4, 'c')").await.unwrap();
            // (refused while a node from before may run: a rename takes the view's name as its id, which only the new format keeps)
            let e = run_sql(&app, &node, "ALTER MATERIALIZED VIEW old_v RENAME TO new_v").await.expect_err("a node from before knows only the format before");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("format {}", crate::format::JOB_IDS)), "{e:#}");
            crate::format::as_if_a_node_knew(&app.lake, crate::format::JOB_IDS);
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW old_v RENAME TO new_v").await.unwrap();
            let new = view("new_v").await;
            assert_eq!(new.id.as_deref(), Some("old_v"), "its old name is its id");
            assert!(crate::format::of(&app.lake.cat).await.unwrap().format >= crate::format::JOB_IDS);
            assert_eq!(mark("rerun:old_v").await, before, "the rename moved no mark");
            assert_eq!(mark("rerun:new_v").await, None, "and none is under the new name");
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW new_v").await.unwrap();
            let by_v = "SELECT v, count(*) AS n FROM src_o GROUP BY v ORDER BY v";
            let want = run_sql(&app, &node, by_v).await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM new_v ORDER BY v").await.unwrap(), want, "its rows are the source's groups");
            assert!(mark("rerun:old_v").await > before, "its run moved the mark");
            // (a new view under the old name is its own: it has an id that is not the old name, and its marks are its own)
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW old_v AS SELECT v, count(*) AS n, median(id) AS m FROM src_o GROUP BY v").await.unwrap();
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW old_v SUSPEND").await.unwrap();
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW old_v").await.unwrap();
            let again = view("old_v").await;
            assert!(again.id.is_some() && again.id.as_deref() != Some("old_v"), "{:?}", again.id);
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM old_v ORDER BY v").await.unwrap(), want, "the new view's rows");
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM new_v ORDER BY v").await.unwrap(), want, "and the renamed one's");
            // (an EMIT FINAL view made before keeps its groups once across its rename: its id is its entry's name `{name}$open`)
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW per_o RENAME TO per_n").await.unwrap();
            let per_n = view("per_n$open").await;
            assert_eq!(per_n.id.as_deref(), Some("per_o$open"), "its entry's name is its id");
            assert_eq!(mark("emit:per_o$open").await, Some(e0), "its emission's mark stays");
            assert_eq!(mark("emit:per_n$open").await, None, "none under the new name");
            run_sql(&app, &node, "INSERT INTO clicks_o VALUES ('d', '2026-01-01 10:05:00')").await.unwrap();
            emit_until(&app, &node, "SELECT count(*) AS c FROM per_n", "4").await;
            for _ in 0..3 {
                crate::views::emit_all(&app).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            assert_eq!(run_sql(&app, &node, "SELECT u FROM per_n ORDER BY u").await.unwrap(), "a\na\nb\nc", "each group once across its first rename");
            marks.abort();
        })
        .await
    }

    /// Audit 12-09 L2: a view whose WHERE calls now() runs whole, on a timer (`rerun::deciding`): kept from each change, a row
    /// recent when it came stayed for good. A now() in its projection stamps each row as it arrives, and stays kept from each change.
    #[tokio::test]
    async fn a_view_filtered_by_now_runs_whole() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ev (id INT, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ev VALUES (1, now()), (2, now() - INTERVAL '2 days')").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW recent AS SELECT id FROM ev WHERE ts > now() - INTERVAL '1 day'").await.unwrap();
            let flow = run_sql(&app, &node, "SELECT refresh, reason FROM pondra.flows WHERE name = 'recent'").await.unwrap();
            assert!(flow.starts_with("full ") && flow.contains("now() answers otherwise as time passes"), "{flow}");
            assert_eq!(run_sql(&app, &node, "SELECT id FROM recent").await.unwrap(), "1", "only the row that is recent");
            // (a now() in a projection stamps each row as it arrives: the view stays kept from each change)
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW seen AS SELECT id, now() AS at FROM ev").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT refresh FROM pondra.flows WHERE name = 'seen'").await.unwrap(), "incremental", "seen stamps its rows");
            marks.abort();
        })
        .await
    }

    /// A table named `{v}_final` is `v`'s only when `v` keeps windows (`views::kept_table`): beside a plain materialized view `x`, a
    /// user's `x_final` is a table of its own. It is listed as a table, renamed as one and its columns altered as one, and `x`'s
    /// RENAME, replace and DROP leave it where it is, with its rows. A plain `z`'s DETACH is not refused by a user's `z_final`, and
    /// DROP SCHEMA takes the schema's own `s.y_final` beside a plain `s.y`. M16's form of a window view, a plain `m` beside an EMIT
    /// FINAL `m_final`, keeps `m_final`'s table through `m`'s DROP.
    #[tokio::test]
    async fn a_plain_views_drop_leaves_a_table_named_like_its_final() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE TABLE t (v VARCHAR)", "INSERT INTO t VALUES ('a'), ('a'), ('b')",
                "CREATE TABLE x_final (id BIGINT)", "INSERT INTO x_final VALUES (1), (2)",
                "CREATE MATERIALIZED VIEW x AS SELECT v, count(*) AS n FROM t GROUP BY v",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            assert_eq!(run_sql(&app, &node, "SELECT kind FROM pondra.tables WHERE name = 'x_final'").await.unwrap(), "table", "x_final is listed as a table");
            // (its own rename is not refused as x's part)
            run_sql(&app, &node, "ALTER TABLE x_final RENAME TO x_kept").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE x_kept RENAME TO x_final").await.unwrap();
            // (nor are its columns x's query's: `ddl::query_owned`)
            run_sql(&app, &node, "ALTER TABLE x_final RENAME COLUMN id TO k").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE x_final RENAME COLUMN k TO id").await.unwrap();
            // (x's rename leaves x_final where it is, and x takes its name back beside it)
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW x RENAME TO y").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT id FROM x_final ORDER BY id").await.unwrap(), "1\n2", "x's rename leaves x_final");
            assert!(run_sql(&app, &node, "SELECT * FROM y_final").await.is_err(), "no y_final");
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW y RENAME TO x").await.unwrap();
            // (x's replace and its drop leave x_final with its rows)
            run_sql(&app, &node, "CREATE OR REPLACE MATERIALIZED VIEW x AS SELECT v, count(*) AS n FROM t GROUP BY v").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT id FROM x_final ORDER BY id").await.unwrap(), "1\n2", "x's replace leaves x_final");
            run_sql(&app, &node, "DROP MATERIALIZED VIEW x").await.unwrap();
            assert!(run_sql(&app, &node, "SELECT * FROM x").await.is_err(), "x is gone");
            assert_eq!(run_sql(&app, &node, "SELECT id FROM x_final ORDER BY id").await.unwrap(), "1\n2", "x's drop leaves x_final with its rows");
            // (a plain z's DETACH is not refused as a view that keeps windows: z_final is not its. `ddl::detach_view`)
            for sql in [
                "CREATE TABLE z_final (id BIGINT)",
                "CREATE MATERIALIZED VIEW z AS SELECT v, count(*) AS n FROM t GROUP BY v",
                "ALTER MATERIALIZED VIEW z DETACH",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            // (DROP SCHEMA takes a schema's own s.y_final beside a plain s.y: the filter before its tables' drops)
            for sql in [
                "CREATE SCHEMA s", "CREATE TABLE s.src (v VARCHAR)", "CREATE TABLE s.y_final (id BIGINT)",
                "CREATE MATERIALIZED VIEW s.y AS SELECT v, count(*) AS n FROM s.src GROUP BY v",
                "DROP SCHEMA s CASCADE",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("s.y_final")).await.unwrap().is_none(), "the schema's drop takes s.y_final");
            // (M16's form of a window view: a plain m and an EMIT FINAL m_final, each a view of its own)
            for sql in [
                "CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)",
                "CREATE MATERIALIZED VIEW m AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, count(*) AS n FROM clicks GROUP BY 1",
                "CREATE MATERIALIZED VIEW m_final WITH (lateness = '0 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, count(*) AS n FROM clicks GROUP BY 1 EMIT FINAL",
                "DROP MATERIALIZED VIEW m",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS c FROM m_final").await.unwrap(), "0", "m's drop leaves m_final's table");
            assert!(app.lake.cat.get::<serde_json::Value>(&crate::views::view_key("m_final$open")).await.unwrap().is_some(), "and m_final's view");
            marks.abort();
        })
        .await
    }

    /// A window view (its options retired by M16, given here past the parser as a view made before has them) keeps `{v}_final`
    /// beside its table (`views::kept_table`): a DROP TABLE of it is refused as the view's part, and the view's RENAME and DROP take it.
    #[tokio::test]
    async fn a_window_views_rename_and_drop_take_its_final_table() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)").await.unwrap();
            let options = std::collections::BTreeMap::from([("window".to_string(), "w".to_string()), ("size_secs".to_string(), "60".to_string())]);
            let sql = "SELECT date_bin(INTERVAL '1 minute', ts) AS w, count(*) AS n FROM clicks GROUP BY 1".to_string();
            let made = crate::ddl::Ddl::CreateMaterialized { name: "per1".into(), sql, options, text: None };
            crate::write::on_node(&app, crate::write::Stmt::Ddl(vec![made]), None, &node).await.unwrap();
            assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("per1_final")).await.unwrap().is_some(), "per1 keeps per1_final");
            let e = run_sql(&app, &node, "DROP TABLE per1_final").await.expect_err("per1_final is per1's part");
            assert!(format!("{e:#}").contains("materialized view per1"), "{e:#}");
            run_sql(&app, &node, "ALTER MATERIALIZED VIEW per1 RENAME TO per2").await.unwrap();
            assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("per2_final")).await.unwrap().is_some(), "the rename takes it to per2_final");
            assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("per1_final")).await.unwrap().is_none(), "and leaves no per1_final");
            run_sql(&app, &node, "DROP MATERIALIZED VIEW per2").await.unwrap();
            assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("per2_final")).await.unwrap().is_none(), "the drop takes it");
            marks.abort();
        })
        .await
    }

    /// Runs `views::join_all` until `sql` answers `want`: a stream join's pairs come when its leader joins them, and the test app
    /// starts no loop of its own.
    async fn join_until(app: &crate::app::App, node: &crate::auth::Principal, sql: &str, want: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            crate::views::join_all(app).await.unwrap();
            let got = run_sql(app, node, sql).await.unwrap();
            if got == want {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "{sql}: {got:?}, not {want:?}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// Whether a view's rerun is marked by a rename it hasn't run since (`Rerun::renamed`).
    async fn renamed_mark(app: &crate::app::App, view: &str) -> bool {
        let v = app.lake.cat.get::<crate::views::View>(&crate::views::view_key(view)).await.unwrap().unwrap();
        v.rerun.unwrap().renamed.is_some()
    }

    /// No `v/` value names `old` any more: each materialized view's sources, joins and query (`rerun::follows`, `text::mentions`).
    async fn views_name_no(app: &crate::app::App, old: &str) {
        for (key, v) in app.lake.cat.scan::<crate::views::View>("v/", "v0").await.unwrap() {
            assert!(!crate::rerun::follows(&v).iter().any(|t| t == old) && !crate::text::mentions(&v.sql, old), "{key} names {old}");
        }
    }

    /// `ALTER TABLE t RENAME TO u` carries the materialized views that follow t (`ddl::rename`, `ddl::carried_readers`): each keeps its
    /// rows and goes on following under the new name. A group-by view, a row-by-row view, a view that joins a second table, and a
    /// stream join made before its rows are carried. A streaming task that follows t is carried too (`a_table_rename_carries_its_streaming_tasks`).
    /// Refused, naming them: a view that would stay
    /// on the name (`binding = 'name'`, the database's default, a rename in a transaction). One kept by key with changes it hasn't
    /// run, and a view of versions, are carried, marked so their next run works every key out (`Rerun::renamed`), and (a node from
    /// before is refused a table's rename first, `format::NAMED`). A view behind only on a table that keeps its name is not
    /// marked. A swap is still refused.
    #[tokio::test]
    async fn a_table_rename_carries_its_materialized_views() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            let here = crate::ddl::lake_name(&app.lake);
            for sql in [
                "CREATE TABLE src_t (v VARCHAR)", "INSERT INTO src_t VALUES ('a'), ('a'), ('b')",
                "CREATE MATERIALIZED VIEW src_g AS SELECT v, count(*) AS n FROM src_t GROUP BY v",
                "CREATE MATERIALIZED VIEW src_r AS SELECT v FROM src_t",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            // (a group-by view and a row-by-row one keep their rows, and an insert into the new name shows in both)
            run_sql(&app, &node, "ALTER TABLE src_t RENAME TO src_u").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM src_g ORDER BY v").await.unwrap(), "a 2\nb 1", "src_g keeps its rows");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS n FROM src_r").await.unwrap(), "3", "src_r keeps its rows");
            run_sql(&app, &node, "INSERT INTO src_u VALUES ('b')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM src_g ORDER BY v").await.unwrap(), "a 2\nb 2", "an insert into src_u shows in src_g");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS n FROM src_r").await.unwrap(), "4", "and in src_r");
            assert!(run_sql(&app, &node, "SELECT * FROM src_t").await.is_err(), "src_t is gone");
            assert_eq!(run_sql(&app, &node, "SELECT name FROM pondra.depends WHERE reader = 'src_g'").await.unwrap(), "src_u", "pondra.depends names src_u");
            views_name_no(&app, "src_t").await;

            // (a group-by view that joins a second table: the joined table renames too, and a write to it still reworks the groups)
            for sql in [
                "CREATE TABLE src_c (id VARCHAR, city VARCHAR)", "INSERT INTO src_c VALUES ('c1', 'x'), ('c2', 'y')",
                "CREATE TABLE src_o (cust VARCHAR, amt BIGINT)", "INSERT INTO src_o VALUES ('c1', 5), ('c2', 7)",
                "CREATE MATERIALIZED VIEW src_j AS SELECT c.city, sum(o.amt) AS s FROM src_o o JOIN src_c c ON o.cust = c.id GROUP BY c.city",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            run_sql(&app, &node, "ALTER TABLE src_c RENAME TO src_d").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT city, s FROM src_j ORDER BY city").await.unwrap(), "x 5\ny 7", "src_j keeps its groups");
            run_sql(&app, &node, "INSERT INTO src_o VALUES ('c3', 1)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO src_d VALUES ('c3', 'z')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT city, s FROM src_j ORDER BY city").await.unwrap(), "x 5\ny 7\nz 1", "a write to src_d reworks the groups");
            views_name_no(&app, "src_c").await;

            // (a stream join made before its rows: one side renames, more rows come, and each pair comes once)
            for sql in [
                "CREATE TABLE src_ls (k VARCHAR, ts TIMESTAMP)", "CREATE TABLE src_rs (k VARCHAR, ts TIMESTAMP)",
                "CREATE MATERIALIZED VIEW src_sj WITH (join = 'streams', time = 'ts', within_secs = 600) AS SELECT l.k, r.k AS rk FROM src_ls l JOIN src_rs r ON l.k = r.k AND r.ts BETWEEN l.ts AND l.ts + INTERVAL '10 minutes'",
                "INSERT INTO src_ls VALUES ('a', '2026-01-01 10:00:00'), ('b', '2026-01-01 10:00:00')", "INSERT INTO src_rs VALUES ('a', '2026-01-01 10:01:00')",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            join_until(&app, &node, "SELECT count(*) AS n FROM src_sj", "1").await;
            run_sql(&app, &node, "ALTER TABLE src_ls RENAME TO src_lt").await.unwrap();
            run_sql(&app, &node, "INSERT INTO src_lt VALUES ('c', '2026-01-01 10:02:00')").await.unwrap();
            run_sql(&app, &node, "INSERT INTO src_rs VALUES ('c', '2026-01-01 10:02:30'), ('b', '2026-01-01 10:01:00')").await.unwrap();
            join_until(&app, &node, "SELECT k, rk FROM src_sj ORDER BY k", "a a\nb b\nc c").await;

            // (refused, naming the followers: a view that would stay on the name, by its 'name' binding, by the database's default,
            // and in a transaction; a streaming task; a view kept by key with changes it hasn't run)
            for sql in ["CREATE TABLE src_w (v VARCHAR)", "CREATE MATERIALIZED VIEW src_wm AS SELECT v FROM src_w"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let e = run_sql(&app, &node, "ALTER TABLE src_w RENAME TO src_w2 WITH (binding = 'name')").await.expect_err("src_wm would stay on src_w");
            assert_eq!(crate::codes::of(&e), "2BP01");
            assert!(format!("{e:#}").contains("src_wm"), "{e:#}");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} SET (binding = 'name')")).await.unwrap();
            for sql in ["CREATE TABLE src_dt (v VARCHAR)", "CREATE MATERIALIZED VIEW src_dm AS SELECT v FROM src_dt"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let e = run_sql(&app, &node, "ALTER TABLE src_dt RENAME TO src_dt2").await.expect_err("the database keeps src_dm on the name");
            assert!(format!("{e:#}").contains("src_dm"), "{e:#}");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} RESET (binding)")).await.unwrap();
            run_sql(&app, &node, "ALTER TABLE src_dt RENAME TO src_dt2").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE src_bt (v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW src_bm AS SELECT v FROM src_bt").await.unwrap();
            let e = run_sql(&app, &node, "BEGIN; ALTER TABLE src_bt RENAME TO src_bt2; COMMIT").await.expect_err("src_bm would stay on src_bt");
            assert!(format!("{e:#}").contains("src_bm"), "{e:#}");
            let _ = run_sql(&app, &node, "ROLLBACK").await;
            run_sql(&app, &node, "BEGIN; ALTER TABLE src_bt RENAME TO src_bt2 WITH (binding = 'object'); COMMIT").await.unwrap();
            run_sql(&app, &node, "INSERT INTO src_bt2 VALUES ('q')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v FROM src_bm").await.unwrap(), "q", "src_bm follows the rename in a transaction with 'object'");
            run_sql(&app, &node, "CREATE TABLE src_sa (v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE src_sb (v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW src_sm AS SELECT v FROM src_sa").await.unwrap();
            assert!(run_sql(&app, &node, "ALTER TABLE src_sa SWAP WITH src_sb").await.is_err(), "a swap is still refused");
            run_sql(&app, &node, "CREATE TABLE src_tk (v VARCHAR)").await.unwrap();
            crate::tasks::create(&lake, "feed_tk", &serde_json::from_value(serde_json::json!({"source": "src_tk", "target": "src_tk_out", "sql": "SELECT * FROM src_tk"})).unwrap(), &node.scope).await.unwrap();
            // (a streaming task that follows it is carried: it reads the new name, as `a_table_rename_carries_its_streaming_tasks` checks)
            run_sql(&app, &node, "ALTER TABLE src_tk RENAME TO src_tk2").await.expect("feed_tk is carried, not refused");
            let feed = lake.cat.get::<crate::tasks::Task>(&crate::tasks::task_key("feed_tk")).await.unwrap().unwrap();
            assert_eq!(feed.source, "src_tk2");
            assert_eq!(feed.sql, "SELECT * FROM src_tk2", "its sql names the new name");
            // (a view kept by key with changes it hasn't run, made as it is suspended, so the changes come after its last run: the
            // rename carries it, marked, and its next run works every key out, and the run after goes on by key)
            for sql in [
                "CREATE TABLE src_rk (id INT, v VARCHAR)", "INSERT INTO src_rk VALUES (1, 'a'), (2, 'a'), (3, 'b')",
                "CREATE MATERIALIZED VIEW src_rkm AS SELECT v, count(*) AS n, median(id) AS m FROM src_rk GROUP BY v",
                "ALTER MATERIALIZED VIEW src_rkm SUSPEND", "REFRESH MATERIALIZED VIEW src_rkm",
                "INSERT INTO src_rk VALUES (4, 'c')", "DELETE FROM src_rk WHERE id = 2",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            run_sql(&app, &node, "ALTER TABLE src_rk RENAME TO src_rk2").await.expect("src_rkm is carried, not refused");
            assert!(renamed_mark(&app, "src_rkm").await, "src_rkm has changes it hasn't run: the rename marks it");
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW src_rkm").await.unwrap();
            let want = run_sql(&app, &node, "SELECT v, count(*) AS n FROM src_rk2 GROUP BY v ORDER BY v").await.unwrap();
            assert_eq!(want, "a 1\nb 1\nc 1", "the groups as src_rk2 has them");
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM src_rkm ORDER BY v").await.unwrap(), want, "src_rkm's rows are src_rk2's, the changed key too");
            run_sql(&app, &node, "INSERT INTO src_rk2 VALUES (5, 'a')").await.unwrap();
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW src_rkm").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v, n FROM src_rkm ORDER BY v").await.unwrap(), "a 2\nb 1\nc 1", "and the next run goes on by key");
            views_name_no(&app, "src_rk").await;

            // (a view of versions, suspended with a change to a key it hasn't run: carried, marked, and the key has its new version)
            for sql in [
                "CREATE TABLE src_vc (id BIGINT, name VARCHAR)", "INSERT INTO src_vc VALUES (1, 'ann'), (2, 'bo')",
                "CREATE MATERIALIZED VIEW src_vh (PRIMARY KEY (id)) WITH (scd = 2) AS SELECT id, name FROM src_vc",
                "ALTER MATERIALIZED VIEW src_vh SUSPEND", "REFRESH MATERIALIZED VIEW src_vh",
                "UPDATE src_vc SET name = 'ann2' WHERE id = 1",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            run_sql(&app, &node, "ALTER TABLE src_vc RENAME TO src_vc2").await.unwrap();
            assert!(renamed_mark(&app, "src_vh").await, "src_vh has a change it hasn't run: the rename marks it");
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW src_vh").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) AS n FROM src_vh WHERE id = 1").await.unwrap(), "2", "key 1 has two versions");
            assert_eq!(run_sql(&app, &node, "SELECT name FROM src_vh WHERE id = 1 AND __end_at IS NULL").await.unwrap(), "ann2", "and its open one has the new name");
            views_name_no(&app, "src_vc").await;

            // (a view that joins two tables (run whole, as a median across a join is), behind only on the one that keeps its name, and one up to
            // date, are carried without the mark)
            for sql in [
                "CREATE TABLE src_jo (cust VARCHAR, amt BIGINT)", "INSERT INTO src_jo VALUES ('c1', 5)",
                "CREATE TABLE src_jc (id VARCHAR, city VARCHAR)", "INSERT INTO src_jc VALUES ('c1', 'x')",
                "CREATE MATERIALIZED VIEW src_jm AS SELECT c.city, median(o.amt) AS s FROM src_jo o JOIN src_jc c ON o.cust = c.id GROUP BY c.city",
                "ALTER MATERIALIZED VIEW src_jm SUSPEND", "REFRESH MATERIALIZED VIEW src_jm",
                "INSERT INTO src_jc VALUES ('c2', 'y')",
                "CREATE TABLE src_ub (id INT, v VARCHAR)", "INSERT INTO src_ub VALUES (1, 'a')",
                "CREATE MATERIALIZED VIEW src_ubm AS SELECT v, count(*) AS n, median(id) AS m FROM src_ub GROUP BY v",
                "REFRESH MATERIALIZED VIEW src_ubm",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            run_sql(&app, &node, "ALTER TABLE src_jo RENAME TO src_jo2").await.unwrap();
            assert!(!renamed_mark(&app, "src_jm").await, "src_jm changed only on src_jc, which keeps its name");
            run_sql(&app, &node, "ALTER TABLE src_ub RENAME TO src_ub2").await.unwrap();
            assert!(!renamed_mark(&app, "src_ubm").await, "src_ubm is up to date");
            marks.abort();
        })
        .await
    }

    /// `ALTER TABLE t RENAME TO u` carries the streaming tasks that read or write t (`ddl::carried_readers`, `tasks::caught_up`): the
    /// task goes on reading and writing the new name, with no row read twice or missed. A task whose source is renamed must have
    /// read its newest rows (55006 until it has); a table made under a dropped table's name doesn't have that table's rows read; a
    /// task on the name (`binding = 'name'`) refuses 2BP01.
    #[tokio::test]
    async fn a_table_rename_carries_its_streaming_tasks() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            let task = |source: &str, target: &str| serde_json::from_value::<crate::tasks::Task>(serde_json::json!({"source": source, "target": target, "sql": format!("SELECT * FROM {source}")})).unwrap();
            run_sql(&app, &node, "CREATE TABLE ev (v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ev VALUES ('a'), ('b')").await.unwrap();
            crate::tasks::create(&lake, "copy", &task("ev", "ev_out"), &node.scope).await.unwrap();
            tasks_until(&app, &node, "SELECT v FROM ev_out ORDER BY v", "a\nb").await;
            // (1) the source is caught up, so it renames: its marks move to the rename's end, and it reads the new name from there
            let before = lake.visible();
            run_sql(&app, &node, "ALTER TABLE ev RENAME TO ev2").await.unwrap();
            let moved = lake.cat.get::<crate::tasks::Task>(&crate::tasks::task_key("copy")).await.unwrap().unwrap();
            assert_eq!((moved.source.as_str(), moved.sql.as_str()), ("ev2", "SELECT * FROM ev2"), "k/copy reads ev2");
            let mark = lake.cat.get::<u64>(&crate::store::producer_key("task:copy")).await.unwrap().unwrap();
            assert!(mark >= before, "its mark is the rename's end: {mark} >= {before}");
            run_sql(&app, &node, "INSERT INTO ev2 VALUES ('c')").await.unwrap();
            tasks_until(&app, &node, "SELECT v FROM ev_out ORDER BY v", "a\nb\nc").await;
            // (2) the target alone renames, with a row of the source not yet read: its marks stay, so that row lands once in the new target
            run_sql(&app, &node, "INSERT INTO ev2 VALUES ('d')").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE ev_out RENAME TO ev_out2").await.expect("a target alone renames");
            tasks_until(&app, &node, "SELECT v FROM ev_out2 ORDER BY v", "a\nb\nc\nd").await;
            run_sql(&app, &node, "INSERT INTO ev2 VALUES ('e')").await.unwrap();
            tasks_until(&app, &node, "SELECT v FROM ev_out2 ORDER BY v", "a\nb\nc\nd\ne").await;
            // (3) a table made under a dropped table's name: the dropped table's rows in the log under that name are not read
            run_sql(&app, &node, "CREATE TABLE gone (v VARCHAR)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO gone VALUES ('x1'), ('x2'), ('x3'), ('x4'), ('x5')").await.unwrap();
            run_sql(&app, &node, "DROP TABLE gone").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE ev2 RENAME TO gone").await.unwrap();
            app.run_tasks().await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT v FROM ev_out2 ORDER BY v").await.unwrap(), "a\nb\nc\nd\ne", "no row of the dropped table is read");
            run_sql(&app, &node, "INSERT INTO gone VALUES ('y')").await.unwrap();
            tasks_until(&app, &node, "SELECT v FROM ev_out2 ORDER BY v", "a\nb\nc\nd\ne\ny").await;
            // (4) behind: a row of the source not yet read refuses the rename (55006, naming the task); once read, it goes through
            run_sql(&app, &node, "INSERT INTO gone VALUES ('z')").await.unwrap();
            let e = run_sql(&app, &node, "ALTER TABLE gone RENAME TO ev3").await.expect_err("the task hasn't read gone's newest row");
            assert_eq!(crate::codes::of(&e), "55006", "{e:#}");
            assert!(format!("{e:#}").contains("task copy"), "{e:#}");
            tasks_until(&app, &node, "SELECT v FROM ev_out2 ORDER BY v", "a\nb\nc\nd\ne\ny\nz").await;
            run_sql(&app, &node, "ALTER TABLE gone RENAME TO ev3").await.expect("caught up now");
            run_sql(&app, &node, "INSERT INTO ev3 VALUES ('w')").await.unwrap();
            tasks_until(&app, &node, "SELECT v FROM ev_out2 ORDER BY v", "a\nb\nc\nd\ne\nw\ny\nz").await;
            // (5) a task on the name refuses a rename that would leave it there
            run_sql(&app, &node, "CREATE TABLE nm (v VARCHAR)").await.unwrap();
            crate::tasks::create(&lake, "nametk", &task("nm", "nm_out"), &node.scope).await.unwrap();
            let e = run_sql(&app, &node, "ALTER TABLE nm RENAME TO nm2 WITH (binding = 'name')").await.expect_err("nametk would stay on nm");
            assert_eq!(crate::codes::of(&e), "2BP01", "{e:#}");
            assert!(format!("{e:#}").contains("task nametk"), "{e:#}");
            marks.abort();
        })
        .await
    }

    /// 12-09 audit M2: a streaming task whose run fails waits alone: the other task on the node still runs, and the failing
    /// one's backoff is its own (`tasks::Kept::turns`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failing_streaming_task_waits_alone() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            let task = |sql: &str, target: &str| serde_json::from_value::<crate::tasks::Task>(serde_json::json!({"source": "src", "target": target, "sql": sql})).unwrap();
            run_sql(&app, &node, "CREATE TABLE src (id BIGINT, n BIGINT)").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE ta (id BIGINT, x BIGINT)").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE tb (id BIGINT, n BIGINT)").await.unwrap();
            crate::tasks::create(&lake, "a", &task("SELECT id, 10 / (n - n) AS x FROM src", "ta"), &node.scope).await.unwrap();
            crate::tasks::create(&lake, "b", &task("SELECT id, n FROM src", "tb"), &node.scope).await.unwrap();
            run_sql(&app, &node, "INSERT INTO src VALUES (1, 1), (2, 2), (3, 3)").await.unwrap();
            tasks_until(&app, &node, "SELECT count(*) FROM tb", "3").await;
            let k = app.lake.state::<crate::tasks::Kept>().unwrap();
            assert!(matches!(k.turn_of("task:a"), Some((n, true)) if n >= 1), "a's turn backs off: {:?}", k.turn_of("task:a"));
            assert_eq!(k.turn_of("task:b"), Some((0, false)), "b's turn is its own");
            marks.abort();
        })
        .await
    }

    /// 12-10 audit leftover (after M2): a task whose progress can't be read stops no other task's run. Its error is the
    /// job's once the others' runs end (`tasks::run_all`), naming it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unreadable_task_progress_stops_no_other_run() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            let task = |target: &str| serde_json::from_value::<crate::tasks::Task>(serde_json::json!({"source": "src", "target": target, "sql": "SELECT id FROM src"})).unwrap();
            run_sql(&app, &node, "CREATE TABLE src (id BIGINT)").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE ta (id BIGINT)").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE tb (id BIGINT)").await.unwrap();
            crate::tasks::create(&lake, "a", &task("ta"), &node.scope).await.unwrap();
            crate::tasks::create(&lake, "b", &task("tb"), &node.scope).await.unwrap();
            lake.cat.commit(vec![(crate::store::producer_key("task:a"), b"not a mark".to_vec())], &[]).await.unwrap();
            run_sql(&app, &node, "INSERT INTO src VALUES (1), (2), (3)").await.unwrap();
            for _ in 0..200 {
                let e = crate::tasks::run_all(&app).await.expect_err("a's progress is unreadable");
                assert!(format!("{e:#}").contains("streaming task task:a's progress"), "{e:#}");
                if run_sql(&app, &node, "SELECT count(*) FROM tb").await.unwrap() == "3" {
                    break;
                }
            }
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM tb").await.unwrap(), "3", "b runs though a's turn fails");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ta").await.unwrap(), "0");
            marks.abort();
        })
        .await
    }

    /// 12-09 audit M1: a job kind's panic is its failure (`jobs::run_of`), as an error's is: noted with its message.
    #[tokio::test]
    async fn a_kinds_panic_is_its_failure() {
        static P: crate::jobs::Kind = crate::jobs::Kind { name: "p", wakes: crate::jobs::Wakes::Commits, on: crate::jobs::On::Writers, counted: "tasks", run: |_| Box::pin(async { panic!("boom") }), extension: "a", backups: false, vital: false };
        let (app, marks) = lake_app().await;
        let e = crate::jobs::run_of(&P, app.clone()).await.expect_err("a panic");
        assert!(format!("{e:#}").contains("internal error: boom"), "{e:#}");
        marks.abort();
    }

    /// 12-09 audit L3: a dropped task's tick turn goes at the next look (`runs::ticks`); a running one's stays until its run
    /// ends, and goes at the look after.
    #[tokio::test]
    async fn a_dropped_tasks_tick_turn_goes() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TASK x SCHEDULE '1 hour' AS SELECT 1").await.unwrap();
            run_sql(&app, &node, "CREATE TASK y SCHEDULE '1 hour' AS SELECT 1").await.unwrap();
            let k = app.lake.state::<crate::runs::Kept>().unwrap();
            drop(k.ticking().take("task:x", "x", |_| (), |_| true));
            drop(k.ticking().take("task:y", "y", |_| (), |_| true));
            run_sql(&app, &node, "DROP TASK x").await.unwrap();
            crate::runs::ticks(app.clone()).await.unwrap();
            assert!(k.ticking().with("task:x", |_| ()).is_none(), "x's turn goes");
            assert!(k.ticking().with("task:y", |_| ()).is_some(), "y's stays");
            let held = k.ticking().take("task:y", "y", |_| (), |_| true).expect("y's turn, held");
            run_sql(&app, &node, "DROP TASK y").await.unwrap();
            crate::runs::ticks(app.clone()).await.unwrap();
            assert!(k.ticking().with("task:y", |_| ()).is_some(), "a running one stays");
            drop(held);
            crate::runs::ticks(app.clone()).await.unwrap();
            assert!(k.ticking().with("task:y", |_| ()).is_none(), "its turn goes at the next look");
            marks.abort();
        })
        .await
    }

    /// A view's watermark is kept by its table's identity, not its name (`views::kept_as`): a table made under a dropped table's
    /// name starts afresh, and a renamed table keeps its state (its newest time, read again from its files).
    #[tokio::test]
    async fn a_watermark_follows_its_table_not_its_name() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            // (µs since the epoch: 2099-01-01, 2026-01-01, 2030-01-01)
            const Y2099: i64 = 4_070_908_800_000_000;
            const Y2026: i64 = 1_767_225_600_000_000;
            const Y2030: i64 = 1_893_456_000_000_000;
            run_sql(&app, &node, "CREATE TABLE w1 (k INT, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO w1 VALUES (1, '2099-01-01 00:00:00')").await.unwrap();
            assert_eq!(crate::views::watermark(&lake, "w1", "ts", 0, None).await.unwrap(), Some(Y2099));
            run_sql(&app, &node, "DROP TABLE w1").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE w1 (k INT, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO w1 VALUES (1, '2026-01-01 00:00:00')").await.unwrap();
            assert_eq!(crate::views::watermark(&lake, "w1", "ts", 0, None).await.unwrap(), Some(Y2026), "a table made under a dropped one's name starts afresh");
            // (a rename keeps the state: the renamed table's watermark is its own, and a table made under the old name starts afresh)
            run_sql(&app, &node, "CREATE TABLE w2 (k INT, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO w2 VALUES (1, '2030-01-01 00:00:00')").await.unwrap();
            assert_eq!(crate::views::watermark(&lake, "w2", "ts", 0, None).await.unwrap(), Some(Y2030));
            run_sql(&app, &node, "ALTER TABLE w2 RENAME TO w3").await.unwrap();
            assert_eq!(crate::views::watermark(&lake, "w3", "ts", 0, None).await.unwrap(), Some(Y2030), "a renamed table keeps its watermark");
            run_sql(&app, &node, "CREATE TABLE w2 (k INT, ts TIMESTAMP)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO w2 VALUES (1, '2026-01-01 00:00:00')").await.unwrap();
            assert_eq!(crate::views::watermark(&lake, "w2", "ts", 0, None).await.unwrap(), Some(Y2026), "a table made under a renamed one's old name starts afresh");
            marks.abort();
        })
        .await
    }

    /// A view and a materialized view replace each other in place (M15): a reader of the name reads the new object, its
    /// comment, column label, key fact and grant stay, an index on a materialized view goes when it is a view, and what
    /// can't be kept refuses (a follower, a question, a name taken without OR REPLACE), a failed replace puts the view back.
    #[tokio::test]
    async fn a_view_and_a_materialized_view_replace_each_other_in_place() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let write = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await }
            };
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                    anyhow::Ok(crate::statement::whole(ran).await?.rows)
                }
            };
            let is_view = |app: &crate::app::App| {
                let lake = app.lake.clone();
                async move { lake.cat.get::<crate::ddl::StoredView>(&crate::ddl::query_key("v")).await.unwrap().is_some() }
            };
            let is_mv = |app: &crate::app::App| {
                let lake = app.lake.clone();
                async move { lake.cat.get::<crate::views::View>(&crate::views::view_key("v")).await.unwrap().is_some() }
            };
            write("CREATE TABLE t (id BIGINT, n BIGINT)").await.unwrap();
            write("INSERT INTO t VALUES (1, 10), (2, 20)").await.unwrap();
            write("CREATE ROLE r").await.unwrap();
            run("CREATE VIEW v AS SELECT id, n FROM t").await.unwrap();
            run("COMMENT ON VIEW v IS 'the view'").await.unwrap();
            run("ALTER VIEW v ALTER COLUMN n SET (label = 'Count')").await.unwrap();
            run("ALTER VIEW v ADD CONSTRAINT v_pkey PRIMARY KEY (id) NOT ENFORCED").await.unwrap();
            run("GRANT SELECT ON v TO r").await.unwrap();
            run("CREATE VIEW w AS SELECT * FROM v").await.unwrap();

            // (a query that doesn't plan: the view is put back)
            assert!(run("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT nope FROM t").await.is_err());
            assert!(is_view(&app).await && !is_mv(&app).await, "refused: still the view");

            run("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n FROM t").await.unwrap();
            assert!(is_mv(&app).await && !is_view(&app).await);
            assert_eq!(texts(run("SELECT n FROM w ORDER BY id").await.unwrap()), ["10", "20"]);
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "v")).await.unwrap().is_some_and(|c| c == "the view"));
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap().unwrap();
            assert!(meta.output_about("n").is_some_and(|a| a.get("label") == Some(&serde_json::json!("Count"))), "its column's label");
            assert!(crate::facts::key_facts_in(&app.lake, "v").await.unwrap().is_some_and(|f| !f.is_empty()), "its key fact");
            assert_eq!(texts(run("SELECT on_name FROM pondra.grants WHERE grantee = 'r'").await.unwrap()), ["v"], "r's grant on it");

            // (an inline setting the new one can't take refuses the replace while the old one stands; one it can take is put: 12-08 audit H3)
            let e = run("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n AS n WITH (private = true) FROM t").await.expect_err("private is a measure's");
            assert_eq!(crate::codes::of(&e), "42809", "{e:#}");
            assert!(is_mv(&app).await, "refused: still the materialized view");
            assert_eq!(texts(run("SELECT n FROM v ORDER BY id").await.unwrap()), ["10", "20"], "and its rows");
            run("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT id, n AS n WITH (label = 'Count') FROM t").await.expect("a setting it can take");
            assert!(is_mv(&app).await, "replaced");
            // (a fact the new query can't take refuses the replace while the old one stands: 12-08 audit H3)
            assert!(run("CREATE OR REPLACE MATERIALIZED VIEW v (CONSTRAINT v_k PRIMARY KEY (nope) NOT ENFORCED) AS SELECT id, n FROM t").await.is_err());
            assert!(is_mv(&app).await, "refused: still the materialized view");

            // (a materialized view made from v's name follows it: its replace refuses, and v stays)
            run("CREATE MATERIALIZED VIEW m2 AS SELECT * FROM v").await.unwrap();
            let e = run("CREATE OR REPLACE VIEW v AS SELECT id, n FROM t").await.expect_err("a follower refuses the replace");
            assert_eq!(crate::codes::of(&e), "2BP01");
            assert!(format!("{e:#}").contains("m2"), "{e:#}");
            assert!(is_mv(&app).await, "still the materialized view");
            run("DROP MATERIALIZED VIEW m2").await.unwrap();

            // (an index on the materialized view goes when it is a view again)
            run("CREATE INDEX v_id ON v (id)").await.unwrap();
            run("CREATE OR REPLACE VIEW v AS SELECT id, n FROM t").await.unwrap();
            assert!(is_view(&app).await && !is_mv(&app).await);
            assert_eq!(texts(run("SELECT n FROM w ORDER BY id").await.unwrap()), ["10", "20"]);
            assert!(app.lake.cat.get::<String>(&crate::objects::comment_key("relation", "v")).await.unwrap().is_some_and(|c| c == "the view"));
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("v")).await.unwrap();
            assert!(meta.is_none(), "a view has no table's entry");
            assert!(app.lake.cat.get::<serde_json::Value>(&crate::index::key("v_id")).await.unwrap().is_none(), "the index is gone");
            assert_eq!(texts(run("SELECT on_name FROM pondra.grants WHERE grantee = 'r'").await.unwrap()), ["v"], "r's grant still there");

            // (a name taken by a view refuses a plain MATERIALIZED VIEW, and a question refuses the replace to one)
            let e = run("CREATE MATERIALIZED VIEW v AS SELECT id, n FROM t").await.expect_err("taken by a view");
            assert_eq!(crate::codes::of(&e), "42P07");
            run("CREATE VIEW vq AS SELECT id, n, sum(n) AS MEASURE total FROM t").await.unwrap();
            run("ALTER VIEW vq ADD QUESTION how_many 'How many?' AS SELECT MEASURE(total) FROM vq").await.unwrap();
            let e = run("CREATE OR REPLACE MATERIALIZED VIEW vq AS SELECT id, n FROM t").await.expect_err("a question only a view keeps");
            assert_eq!(crate::codes::of(&e), "0A000");
            assert!(format!("{e:#}").contains("only a view keeps"), "{e:#}");
            marks.abort();
        })
        .await
    }

    /// A RENAME or a DROP of a column carries the grants on it (`users::columns_followed`): a column list takes the new name,
    /// a row filter reads it, a stale name in a list leaves, a DROP that a row filter reads refuses until it is revoked, and a
    /// transaction's RENAME of a column a grant names refuses.
    #[tokio::test]
    async fn a_rename_and_a_drop_carry_the_grants_on_the_column() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let write = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await }
            };
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                    anyhow::Ok(crate::statement::whole(ran).await?.rows)
                }
            };
            let grants = |name: &'static str| {
                let app = app.clone();
                async move { app.lake.cat.get::<crate::users::User>(&crate::users::user_key(name)).await.unwrap().unwrap().grants }
            };
            let read = |sql: &'static str, name: &'static str| {
                let app = app.clone();
                async move {
                    let p = crate::users::principal(&app.lake, name).await.unwrap();
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(p.clone(), p.role, false);
                    anyhow::Ok(crate::statement::whole(crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?).await?.rows)
                }
            };
            for sql in ["CREATE TABLE t (id BIGINT, note VARCHAR, other BIGINT)", "INSERT INTO t VALUES (1, 'a', 10), (2, 'x', 20), (3, 'b', 30)",
                        "CREATE TABLE u (note VARCHAR)", "CREATE SCHEMA s", "CREATE TABLE s.t (note VARCHAR)",
                        "CREATE ROLE r", "CREATE ROLE r2", "CREATE ROLE r3", "CREATE ROLE r5", "CREATE ROLE ru", "CREATE ROLE rw", "CREATE ROLE rs",
                        "GRANT SELECT (id, note) ON t TO r", "GRANT SELECT (note) ON t TO r3", "GRANT SELECT (id, remark) ON t TO r5",
                        "GRANT SELECT, UPDATE ON t TO r2 WHERE note <> 'x'", "GRANT SELECT (note) ON u TO ru", "GRANT SELECT ON t TO rw",
                        "GRANT SELECT (note) ON s.t TO rs"] {
                write(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let (u_before, rw_before, rs_before) = (grants("ru").await, grants("rw").await, grants("rs").await);
            write("ALTER TABLE t RENAME COLUMN note TO remark").await.unwrap();
            let cols = |g: Vec<crate::users::Grant>| g.into_iter().map(|g| g.columns).collect::<Vec<_>>();
            assert_eq!(cols(grants("r").await), [vec!["id", "remark"]]);
            assert_eq!(cols(grants("r3").await), [vec!["remark"]]);
            assert_eq!(cols(grants("r5").await), [vec!["id"]]);
            let r2 = grants("r2").await;
            assert!(r2.iter().all(|g| g.rows.as_deref() == Some("remark <> 'x'")) && r2.len() == 2, "{r2:?}");
            assert_eq!(grants("ru").await, u_before);
            assert_eq!(grants("rw").await, rw_before);
            write("ALTER TABLE s.t RENAME COLUMN note TO remark").await.unwrap();
            assert_eq!(grants("rs").await.iter().map(|g| g.columns.clone()).collect::<Vec<_>>(), [vec!["remark"]]);
            assert_ne!(grants("rs").await, rs_before);
            assert_eq!(read("SELECT remark FROM t", "r").await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>(), 3);
            assert_eq!(read("SELECT * FROM t", "r2").await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>(), 2);
            // (a transaction keeps no grant's change: a rename of a column a grant names refuses, one no grant names goes)
            let e = run("BEGIN; ALTER TABLE t RENAME COLUMN id TO id2; COMMIT").await.expect_err("r names id");
            assert_eq!(crate::codes::of(&e), "0A000");
            let _ = run("ROLLBACK").await;
            run("BEGIN; ALTER TABLE t RENAME COLUMN other TO extra; COMMIT").await.unwrap();
            // (a DROP that a row filter reads refuses, naming both of r2's filters, until they are revoked)
            let e = write("ALTER TABLE t DROP COLUMN remark").await.expect_err("r2's filters read it");
            assert_eq!(crate::codes::of(&e), "2BP01");
            assert!(format!("{e:#}").contains("the row filter of SELECT granted to r2") && format!("{e:#}").contains("the row filter of UPDATE granted to r2"), "{e:#}");
            run("REVOKE SELECT, UPDATE ON t FROM r2 WHERE remark <> 'x'").await.unwrap();
            write("ALTER TABLE t DROP COLUMN remark").await.unwrap();
            assert_eq!(cols(grants("r").await), [vec!["id"]]);
            assert!(grants("r3").await.is_empty());
            assert_eq!(cols(grants("r5").await), [vec!["id"]]);
            marks.abort();
        })
        .await
    }

    /// `EXPLAIN DROP … CASCADE` (M13b) says the drops the DROP would make, deepest first and the object last, and drops none of
    /// them: a table read by a view read by a materialized view gives three rows, all still there after. A streaming task that
    /// reads the table refuses it as the DROP does; a schema's CASCADE lists its drops too (`a_schema_cascade…`); a role that can't see the view gets 42501 and
    /// no name of it.
    #[tokio::test]
    async fn explain_drop_cascade_says_what_it_would_drop_and_drops_nothing() {
        use crate::users::{Access, Grant, On};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            // (as a door runs a statement, `statement::run`: EXPLAIN and DROP alike)
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                    anyhow::Ok(crate::statement::whole(ran).await?.rows)
                }
            };
            for sql in ["CREATE TABLE t (x BIGINT)", "CREATE VIEW pv AS SELECT * FROM t", "CREATE MATERIALIZED VIEW m AS SELECT x, count(*) AS n FROM pv GROUP BY x"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let said = texts(run("EXPLAIN DROP TABLE t CASCADE").await.expect("EXPLAIN DROP TABLE t CASCADE"));
            assert_eq!(said, ["drop DROP MATERIALIZED VIEW \"m\"", "drop DROP VIEW \"pv\"", "drop DROP TABLE t"]);
            run("SELECT * FROM m").await.expect("m is still there");
            run("SELECT count(*) FROM t").await.expect("t is still there");
            // (a streaming task that reads t, which a scheduled one doesn't: the EXPLAIN and the DROP refuse it the same way, and
            // neither drops anything)
            crate::tasks::create(&lake, "feed", &serde_json::from_value(serde_json::json!({"source": "t", "target": "feed_out", "sql": "SELECT * FROM t"})).unwrap(), &node.scope).await.unwrap();
            let (explained, dropped) = (run("EXPLAIN DROP TABLE t CASCADE").await.expect_err("refused"), run("DROP TABLE t CASCADE").await.expect_err("refused"));
            assert_eq!((crate::codes::of(&explained), format!("{explained:#}")), (crate::codes::of(&dropped), format!("{dropped:#}")));
            run("DROP TASK feed").await.unwrap();
            // (a schema with nothing outside to drop: its one drop is the row, as the DROP takes it; `a_schema_cascade…` lists more)
            assert_eq!(texts(run("EXPLAIN DROP SCHEMA s CASCADE").await.expect("EXPLAIN DROP SCHEMA s CASCADE")), ["drop DROP SCHEMA s CASCADE"]);
            // (a role granted SELECT on t only sees the table, not the views over it: 42501, naming neither view)
            let ann = crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec![], rows: None }])));
            let e = crate::routines::explained_drop(&lake, "EXPLAIN DROP TABLE t CASCADE", &ann).await.expect_err("a view it can't see");
            assert_eq!((crate::codes::of(&e), format!("{e:#}")), ("42501", "t: EXPLAIN DROP lists objects this role can't see".to_string()));
            // (nothing above dropped anything: pv still reads t, and m still reads pv)
            run("SELECT * FROM pv").await.expect("pv is still there");
            run("SELECT * FROM m").await.expect("m is still there");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// `pondra.depends` lists the edges `ddl::edges` gives, one row each, as a query reads them: a view, a materialized view, a
    /// streaming task, a macro, a view calling another macro, an index and a share over `t`. The rows are the same before the
    /// records are kept (a lake that keeps none derives them from its entries) and after. A user granted only SELECT on `t` sees
    /// the rows whose reader they may read (no view or materialized view they aren't granted, no share), and the task's
    /// target, a table they aren't granted (the task made it), is hidden from them too.
    #[tokio::test]
    async fn the_depends_table_says_what_the_records_say() {
        use crate::users::{Access, Grant, On};
        use datafusion::arrow::array::{Array, RecordBatch};
        use datafusion::arrow::util::display::array_value_to_string;
        // (the rows as text, a NULL as None: `kind` is NULL where this lake has no object of the name)
        fn rows_of(batches: &[RecordBatch]) -> Vec<Vec<Option<String>>> {
            batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| (!b.column(c).is_null(r)).then(|| array_value_to_string(b.column(c), r).unwrap())).collect::<Vec<Option<String>>>())).collect()
        }
        let row = |(name, kind, reader, reader_kind, how): (Option<&str>, Option<&str>, &str, &str, &str)| -> Vec<Option<String>> {
            [name, kind, Some(reader), Some(reader_kind), Some(how)].into_iter().map(|s| s.map(str::to_string)).collect()
        };
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            run("CREATE TABLE t (x BIGINT)").await;
            run("CREATE VIEW v AS SELECT * FROM t").await;
            run("CREATE MATERIALIZED VIEW mv AS SELECT x, count(*) AS n FROM t GROUP BY x").await;
            crate::tasks::create(&lake, "feed", &serde_json::from_value(serde_json::json!({"source": "t", "target": "feed_out", "sql": "SELECT * FROM t"})).unwrap(), &node.scope).await.unwrap();
            run("CREATE MACRO m(a) AS (SELECT count(*) FROM t)").await;
            run("CREATE MACRO m_call(a) AS (a + 1)").await;
            run("CREATE VIEW calls_m AS SELECT m_call(1) AS y").await;
            run("CREATE INDEX ix_t ON t (x)").await;
            run("CREATE SHARE s").await;
            run("ALTER SHARE s ADD TABLE t").await;
            // (a macro or view that names no relation (`m_call`, `calls_m`) reads none: only the function it calls)
            let all = [
                (Some("t"), Some("table"), "m", "function", "reads"),
                (Some("t"), Some("table"), "ix_t", "index", "indexes"),
                (Some("t"), Some("table"), "mv", "materialized view", "source"),
                (Some("t"), Some("table"), "s", "share", "shares"),
                (Some("t"), Some("table"), "feed", "task", "source"),
                (Some("feed_out"), Some("table"), "feed", "task", "target"), // (a streaming task makes its target)
                (Some("m_call"), Some("function"), "calls_m", "view", "calls"),
                (Some("t"), Some("table"), "v", "view", "reads"),
            ];
            let want: Vec<Vec<Option<String>>> = all.into_iter().map(row).collect();
            // (each ask's text is its own: an answer is kept under its text and scope)
            let ask = |tag: &'static str, scope: crate::rights::Scope| {
                let app = app.clone();
                async move {
                    let sql = format!("/* {tag} */ SELECT name, kind, reader, reader_kind, how FROM pondra.depends ORDER BY reader_kind, reader, how");
                    rows_of(&app.query(&sql, Some("0"), &scope).await.unwrap_or_else(|e| panic!("{tag}: {e:#}")))
                }
            };
            // (the catalog keeps no records yet: the rows are derived from the entries)
            assert!(!lake.cat.records_kept());
            assert_eq!(ask("scanned", node.scope.clone()).await, want, "a lake with no records: derived from its entries");
            lake.cat.keep_records().await.unwrap();
            assert!(lake.cat.records_kept());
            assert_eq!(ask("records", node.scope.clone()).await, want, "a lake that keeps its records: the same rows");
            let ann = crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec![], rows: None }])));
            assert_eq!(ask("ann", ann).await, [all[0], all[1], all[4]].into_iter().map(row).collect::<Vec<_>>(), "SELECT on t: the macro's read, the index on t and the task's source, no view or materialized view, no share, no target she isn't granted");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A write's source query names its columns as a read's does (`history::named_columns`, 12-10 audit M7): an INSERT …
    /// SELECT's and a CREATE TABLE … AS's, in the note the statement's history row is made from.
    #[tokio::test]
    async fn a_writes_query_columns_are_in_the_history() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let named = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    let (out, note) = crate::history::noted(crate::write::on_node(&app, stmt, None, &node)).await;
                    out.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    note.columns.unwrap_or_default().into_iter().map(|(t, c)| format!("{}.{c}", t.rsplit('.').next().unwrap_or_default())).collect::<Vec<_>>()
                }
            };
            named("CREATE TABLE t1 (a BIGINT, b BIGINT)").await;
            named("CREATE TABLE t2 (a BIGINT)").await;
            let inserted = named("INSERT INTO t2 SELECT a FROM t1").await;
            assert!(inserted.contains(&"t1.a".to_string()), "an INSERT … SELECT names its query's columns: {inserted:?}");
            let made = named("CREATE TABLE t3 AS SELECT b FROM t1").await;
            assert!(made.contains(&"t1.b".to_string()), "a CREATE TABLE … AS names its query's columns: {made:?}");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// `pondra.lineage` (step 12, G1) joins up the edges Pondra records, from where the data comes to where it goes: the
    /// catalog's (a view, a materialized view, a task's source and target; not a share's, an index's or a call's), a view's
    /// measures defined from others (`how` = `measure`, the measures in the column columns; a private one is no end), and
    /// the history's statements that read one object and wrote another (an edge per user, the last time, the count and the
    /// version read; an UPDATE that reads its own table, or a statement that failed, is none). A user granted only SELECT on `t`
    /// sees the edges whose both ends she may read, and the history as `pondra.history` shows it to her: her own statements.
    #[tokio::test]
    async fn lineage_joins_up_the_edges_the_catalog_the_measures_and_the_history_record() {
        use crate::users::{Access, Grant, On};
        use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use std::sync::Arc;
        use datafusion::arrow::util::display::array_value_to_string;
        fn rows_of(batches: &[RecordBatch]) -> Vec<String> {
            batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| if b.column(c).is_null(r) { "-".to_string() } else { array_value_to_string(b.column(c), r).unwrap() }).collect::<Vec<_>>().join(" "))).collect()
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            run("CREATE TABLE t (x BIGINT, cost BIGINT)").await;
            run("CREATE TABLE copy_t (x BIGINT)").await;
            run("CREATE VIEW v AS SELECT * FROM t").await;
            run("CREATE MATERIALIZED VIEW mv AS SELECT x, count(*) AS n FROM t GROUP BY x").await;
            crate::tasks::create(&lake, "feed", &serde_json::from_value(serde_json::json!({"source": "t", "target": "feed_out", "sql": "SELECT * FROM t"})).unwrap(), &node.scope).await.unwrap();
            run("CREATE INDEX ix_t ON t (x)").await;
            run("CREATE VIEW sales AS SELECT x, sum(x) AS MEASURE revenue, sum(cost) AS MEASURE spent, revenue - spent AS MEASURE profit, profit / revenue AS MEASURE margin FROM t").await;
            // (the history's rows, as `pondra.history` keeps them: ann's INSERT … SELECT twice, bob's once, an UPDATE of t
            // reading t, and a failed statement)
            let list = |v: Vec<Vec<&str>>| -> ArrayRef {
                let mut b = datafusion::arrow::array::ListBuilder::new(datafusion::arrow::array::StringBuilder::new());
                for l in v {
                    l.into_iter().for_each(|s| b.values().append_value(s));
                    b.append(true);
                }
                Arc::new(b.finish())
            };
            let schema = Arc::new(Schema::new(vec![
                Field::new("user", DataType::Utf8, true), Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true), Field::new("version", DataType::Int64, true),
                Field::new("outcome", DataType::Utf8, true), Field::new("reads", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true), Field::new("writes", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true),
            ]));
            let history = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(StringArray::from(vec!["ann", "ann", "bob", "ann", "ann"])),
                Arc::new(TimestampMicrosecondArray::from(vec![1_000_000, 2_000_000, 3_000_000, 4_000_000, 5_000_000]).with_timezone("UTC")),
                Arc::new(Int64Array::from(vec![7, 9, 9, 10, 11])),
                Arc::new(StringArray::from(vec!["ok", "ok", "ok", "ok", "error"])),
                list(vec![vec!["t"], vec!["t"], vec!["v"], vec!["t"], vec!["t"]]),
                list(vec![vec!["copy_t"], vec!["copy_t"], vec!["copy_t"], vec!["t"], vec!["copy_t"]]),
            ]).unwrap();
            let history: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![history]]).unwrap());
            let ask = |scope: crate::rights::Scope| {
                let (lake, history) = (lake.clone(), history.clone());
                async move {
                    let ctx = datafusion::prelude::SessionContext::new();
                    let seen = crate::history::visible(&ctx, history, &scope).ok();
                    ctx.register_table("lineage", Box::pin(crate::lineage::table(&lake, &ctx, seen, &scope)).await.unwrap()).unwrap();
                    let sql = "SELECT source, source_kind, source_column, target, target_kind, target_column, how, who, at, statements, version FROM lineage ORDER BY how, source, source_column, target, target_column, who";
                    rows_of(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
                }
            };
            let all = [
                "t table - mv materialized view - materialized view - - - -",
                "sales view profit sales view margin measure - - - -",
                "sales view revenue sales view margin measure - - - -",
                "sales view revenue sales view profit measure - - - -",
                "sales view spent sales view profit measure - - - -",
                "t table - copy_t table - query ann 1970-01-01T00:00:02Z 2 9",
                "v view - copy_t table - query bob 1970-01-01T00:00:03Z 1 9",
                "feed task - feed_out table - task - - - -",
                "t table - feed task - task - - - -",
                "t table - sales view - view - - - -",
                "t table - v view - view - - - -",
            ];
            assert_eq!(Box::pin(ask(node.scope.clone())).await, all, "everything, to the node");
            let grants = Arc::new(Access::granted(vec![
                Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec![], rows: None },
                Grant { privilege: "select".into(), on: On::Table("copy_t".into()), columns: vec![], rows: None },
            ]));
            let ann = crate::auth::Principal { name: "ann".into(), scope: crate::rights::Scope::granted(grants), ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
            assert_eq!(Box::pin(ask(ann.scope)).await, [all[5], all[8]], "SELECT on t and copy_t: the task's source, her own statements' edge; no view, no target she isn't granted, no measure of a view she can't read, not bob's");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// `pondra.usage` (step 12) counts each table's and view's statements in the history: reads by how many users, the last,
    /// the top readers, writes and the last; one nobody used has a row of 0s. A failed statement counts for nothing. A user
    /// granted SELECT on `t` and `copy_t` sees those two, counted from her own statements, as `pondra.history` shows her.
    #[tokio::test]
    async fn usage_counts_each_objects_statements_from_the_history() {
        use crate::users::{Access, Grant, On};
        use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
        use datafusion::arrow::util::display::array_value_to_string;
        use std::sync::Arc;
        fn rows_of(batches: &[RecordBatch]) -> Vec<String> {
            batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| if b.column(c).is_null(r) { "-".to_string() } else { array_value_to_string(b.column(c), r).unwrap() }).collect::<Vec<_>>().join(" | "))).collect()
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE t (x BIGINT)", "CREATE TABLE copy_t (x BIGINT)", "CREATE TABLE u (x BIGINT)", "CREATE VIEW v AS SELECT * FROM t"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let list = |v: Vec<Vec<&str>>| -> ArrayRef {
                let mut b = datafusion::arrow::array::ListBuilder::new(datafusion::arrow::array::StringBuilder::new());
                for l in v {
                    l.into_iter().for_each(|s| b.values().append_value(s));
                    b.append(true);
                }
                Arc::new(b.finish())
            };
            let schema = Arc::new(Schema::new(vec![
                Field::new("user", DataType::Utf8, true), Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), true),
                Field::new("outcome", DataType::Utf8, true), Field::new("reads", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true), Field::new("writes", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true),
                Field::new("class", DataType::Utf8, true),
            ]));
            // (ann's INSERT … SELECT twice, bob's from v, ann's UPDATE of t, ann's failed statement, carl's SELECT, and dan's
            // CREATE VIEW over u, which is no use of u)
            let history = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(StringArray::from(vec!["ann", "ann", "bob", "ann", "ann", "carl", "dan"])),
                Arc::new(TimestampMicrosecondArray::from(vec![1_000_000, 2_000_000, 3_000_000, 4_000_000, 5_000_000, 6_000_000, 7_000_000]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["ok", "ok", "ok", "ok", "failed", "ok", "ok"])),
                list(vec![vec!["t"], vec!["t"], vec!["v"], vec!["t"], vec!["t"], vec!["t"], vec!["u_v", "u"]]),
                list(vec![vec!["copy_t"], vec!["copy_t"], vec!["copy_t"], vec!["t"], vec!["copy_t"], vec![], vec![]]),
                Arc::new(StringArray::from(vec!["write", "write", "write", "write", "write", "read", "ddl"])),
            ]).unwrap();
            let history: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(datafusion::datasource::MemTable::try_new(schema, vec![vec![history]]).unwrap());
            let ask = |scope: crate::rights::Scope| {
                let (lake, history) = (lake.clone(), history.clone());
                async move {
                    let ctx = datafusion::prelude::SessionContext::new();
                    let seen = crate::history::visible(&ctx, history, &scope).ok();
                    ctx.register_table("usage", Box::pin(crate::usage::table(&lake, &ctx, seen, &scope)).await.unwrap()).unwrap();
                    rows_of(&ctx.sql("SELECT * FROM usage ORDER BY name").await.unwrap().collect().await.unwrap())
                }
            };
            assert_eq!(ask(node.scope.clone()).await, [
                "copy_t | table | 0 | 0 | - | - | 3 | 1970-01-01T00:00:03Z",
                "t | table | 4 | 2 | 1970-01-01T00:00:06Z | ann (3), carl (1) | 1 | 1970-01-01T00:00:04Z",
                "u | table | 0 | 0 | - | - | 0 | -",
                "v | view | 1 | 1 | 1970-01-01T00:00:03Z | bob (1) | 0 | -",
            ], "everything, to the node: u is unused");
            let grants = Arc::new(Access::granted(vec![
                Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec![], rows: None },
                Grant { privilege: "select".into(), on: On::Table("copy_t".into()), columns: vec![], rows: None },
            ]));
            let ann = crate::auth::Principal { name: "ann".into(), scope: crate::rights::Scope::granted(grants), ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
            assert_eq!(ask(ann.scope).await, [
                "copy_t | table | 0 | 0 | - | - | 2 | 1970-01-01T00:00:02Z",
                "t | table | 3 | 1 | 1970-01-01T00:00:04Z | ann (3) | 1 | 1970-01-01T00:00:04Z",
            ], "what she may read, from her own statements");
            assert_eq!(ask(crate::rights::Scope::everything()).await.len(), 4, "a scope that names no one: every object, no statement");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// The monitors' sweep (step 12) keeps each changed table's newest version, as `pondra.table_metrics` tells it, once: a
    /// sweep with nothing new keeps nothing more, and one on a node that starts to lead reads which versions were kept from
    /// the rows. `pondra.table_metrics` shows a kept version older than the ones a table's record tells, none it tells twice.
    #[test]
    fn the_monitors_keep_each_changed_tables_newest_version() {
        // (in a debug build a statement's write path and this test's own frames pass the 8 MiB a test's thread has, as
        // `an_added_primary_key_writes_the_table_again_under_it`'s do)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(monitors_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn monitors_steps() {
        use datafusion::arrow::array::{Array, RecordBatch};
        use datafusion::arrow::util::display::array_value_to_string;
        fn rows_of(batches: &[RecordBatch]) -> Vec<String> {
            batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| if b.column(c).is_null(r) { "-".to_string() } else { array_value_to_string(b.column(c), r).unwrap() }).collect::<Vec<_>>().join(" "))).collect()
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { Box::pin(crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let read = |sql: &'static str| {
                let (lake, scope) = (lake.clone(), node.scope.clone());
                Box::pin(async move {
                    let ctx = crate::query::session_for(&lake, "", "", None, &scope).await.unwrap();
                    let kept = match lake.cat.meta(&crate::store::table_key(crate::monitors::TABLE)).await.unwrap() {
                        Some(meta) => Some(crate::query::named(&ctx, crate::query::table_view(&lake, &ctx, crate::monitors::TABLE, &meta, false, None, &scope).await.unwrap(), &meta, false).unwrap()),
                        None => None,
                    };
                    if let Some(k) = &kept {
                        ctx.register_table("kept", k.clone()).unwrap();
                    }
                    ctx.register_table("table_metrics", Box::pin(crate::table_metrics::table(&lake, kept, &scope)).await.unwrap()).unwrap();
                    rows_of(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
                })
            };
            let sweep = || (crate::monitors::KIND.run)(app.clone());
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            run("CREATE TABLE t (x BIGINT)").await;
            run("INSERT INTO t VALUES (1), (5)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            sweep().await.unwrap();
            let kept = "SELECT table_name, column_name, rows, min, max FROM kept ORDER BY version, column_name NULLS FIRST";
            assert_eq!(read(kept).await, ["t - 2 - -", "t x - 1 5"], "its newest version: its rows, and its column's range");
            sweep().await.unwrap();
            assert_eq!(read(kept).await.len(), 2, "nothing new: nothing more kept");
            run("INSERT INTO t VALUES (9)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            crate::monitors::forget(&lake); // (as a node that starts to lead: which versions were kept, from the rows)
            sweep().await.unwrap();
            assert_eq!(read(kept).await, ["t - 2 - -", "t x - 1 5", "t - 3 - -", "t x - 1 9"], "the version since, once");
            // (a record that tells only its newest version, as one past `stamps::MOMENTS` would: the one before is the kept one)
            let key = crate::store::table_key("t");
            let mut meta = (*lake.cat.meta(&key).await.unwrap().unwrap()).clone();
            let newest = *meta.moments.last().unwrap();
            meta.moments.retain(|m| *m == newest);
            lake.cat.commit(vec![(key, crate::store::json(&meta))], &[]).await.unwrap();
            let shown = "SELECT column_name, rows, min, max, version = (SELECT max(version) FROM table_metrics) FROM table_metrics ORDER BY version, column_name NULLS FIRST";
            assert_eq!(read(shown).await, ["- 2 - - false", "x - 1 5 false", "- 3 - - true", "x - 1 9 true"], "the kept version, then the one the record tells");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// `pondra.anomalies` (step 12) finds a column added since the monitors kept the table's last version, as `schema`,
    /// with nothing set up; a user granted the table's other columns doesn't see it. (Its seasonal findings, which need
    /// weeks of versions, are `seasonal.rs`'s tests.)
    #[test]
    fn anomalies_tell_a_column_added_since_the_version_kept() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(anomalies_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn anomalies_steps() {
        use crate::users::{Access, Grant, On};
        use datafusion::arrow::array::{Array, RecordBatch};
        use datafusion::arrow::util::display::array_value_to_string;
        fn rows_of(batches: &[RecordBatch]) -> Vec<String> {
            batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| if b.column(c).is_null(r) { "-".to_string() } else { array_value_to_string(b.column(c), r).unwrap() }).collect::<Vec<_>>().join(" "))).collect()
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { Box::pin(crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let ask = |scope: crate::rights::Scope| {
                let lake = lake.clone();
                Box::pin(async move {
                    let ctx = crate::query::session_for(&lake, "", "", None, &scope).await.unwrap();
                    let kept = match lake.cat.meta(&crate::store::table_key(crate::monitors::TABLE)).await.unwrap() {
                        Some(meta) => Some(crate::query::named(&ctx, crate::query::table_view(&lake, &ctx, crate::monitors::TABLE, &meta, false, None, &scope).await.unwrap(), &meta, false).unwrap()),
                        None => None,
                    };
                    ctx.register_table("anomalies", Box::pin(crate::anomalies::table(&lake, kept, &scope)).await.unwrap()).unwrap();
                    rows_of(&ctx.sql("SELECT table_name, column_name, kind, observed FROM anomalies ORDER BY table_name, column_name").await.unwrap().collect().await.unwrap())
                })
            };
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            run("CREATE TABLE t (x BIGINT, y TEXT)").await;
            run("INSERT INTO t VALUES (1, 'a'), (5, NULL)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            assert_eq!(ask(node.scope.clone()).await, Vec::<String>::new(), "nothing kept, no history: nothing to say");
            (crate::monitors::KIND.run)(app.clone()).await.unwrap();
            assert_eq!(ask(node.scope.clone()).await, Vec::<String>::new(), "as it was kept");
            run("ALTER TABLE t ADD COLUMN z BIGINT").await;
            assert_eq!(ask(node.scope.clone()).await, ["t z schema added"], "a column added since the version kept");
            // (one query reading both: each plans the monitors' rows against tables of its own)
            let both = Box::pin(app.query("SELECT (SELECT count(*) FROM pondra.table_metrics) AS m, (SELECT count(*) FROM pondra.anomalies) AS a", None, &node.scope)).await;
            assert!(both.is_ok(), "{:#}", both.err().unwrap());
            let grants = std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("t".into()), columns: vec!["x".into(), "y".into()], rows: None }]));
            let ann = crate::auth::Principal { name: "ann".into(), scope: crate::rights::Scope::granted(grants), ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
            assert_eq!(ask(ann.scope).await, Vec::<String>::new(), "granted x and y: not z, nor that it was added");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A column keeps its kept history through a rename, and one dropped and added again starts anew (audit M2, 12-12):
    /// `pondra.table_metrics` shows a kept version's column by its name now, and `pondra.anomalies` says renamed, not added.
    /// A `pondra$monitors` made before its rows named columns by stored name gets the column (L1).
    #[test]
    fn kept_history_follows_a_column_by_its_stored_name() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(kept_history_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn kept_history_steps() {
        use datafusion::arrow::array::{Array, RecordBatch};
        use datafusion::arrow::util::display::array_value_to_string;
        fn rows_of(batches: &[RecordBatch]) -> Vec<String> {
            batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| (0..b.num_columns()).map(|c| if b.column(c).is_null(r) { "-".to_string() } else { array_value_to_string(b.column(c), r).unwrap() }).collect::<Vec<_>>().join(" "))).collect()
        }
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { Box::pin(crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let read = |sql: &'static str| {
                let (lake, scope) = (lake.clone(), node.scope.clone());
                Box::pin(async move {
                    let ctx = crate::query::session_for(&lake, "", "", None, &scope).await.unwrap();
                    let kept = match lake.cat.meta(&crate::store::table_key(crate::monitors::TABLE)).await.unwrap() {
                        Some(meta) => Some(crate::query::named(&ctx, crate::query::table_view(&lake, &ctx, crate::monitors::TABLE, &meta, false, None, &scope).await.unwrap(), &meta, false).unwrap()),
                        None => None,
                    };
                    if let Some(k) = &kept {
                        ctx.register_table("kept", k.clone()).unwrap();
                    }
                    ctx.register_table("table_metrics", Box::pin(crate::table_metrics::table(&lake, kept.clone(), &scope)).await.unwrap()).unwrap();
                    ctx.register_table("anomalies", Box::pin(crate::anomalies::table(&lake, kept, &scope)).await.unwrap()).unwrap();
                    rows_of(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
                })
            };
            let findings = "SELECT table_name, column_name, kind, observed FROM anomalies ORDER BY table_name, column_name";
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            // (a pondra$monitors made before its rows named columns by stored name: the sweep gives it the column it lacks)
            let old: Vec<(String, String)> = crate::monitors::columns().into_iter().filter(|(c, _)| c != "stored").collect();
            let mut old_meta = crate::store::TableMeta::with_columns(old);
            (old_meta.ttl, old_meta.tiered) = (Some(("at".into(), 90 * 86400)), lake.visible());
            lake.cat.commit(vec![(crate::store::table_key(crate::monitors::TABLE), crate::store::json(&old_meta))], &[]).await.unwrap();
            run("CREATE TABLE t (x BIGINT, y TEXT)").await;
            run("INSERT INTO t VALUES (1, 'a'), (5, NULL)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            (crate::monitors::KIND.run)(app.clone()).await.unwrap();
            let meta = lake.cat.meta(&crate::store::table_key(crate::monitors::TABLE)).await.unwrap().unwrap();
            assert!(meta.live().any(|(_, name, _)| name == "stored"), "a monitors table from before stored names has them now");
            // (a rename is a version; the sweep keeps it; the record then tells only its newest, as `monitors_steps` trims it)
            run("ALTER TABLE t RENAME COLUMN y TO w").await;
            (crate::monitors::KIND.run)(app.clone()).await.unwrap();
            let key = crate::store::table_key("t");
            let mut meta = (*lake.cat.meta(&key).await.unwrap().unwrap()).clone();
            let newest = *meta.moments.last().unwrap();
            meta.moments.retain(|m| *m == newest);
            lake.cat.commit(vec![(key, crate::store::json(&meta))], &[]).await.unwrap();
            let shown = "SELECT column_name, version = (SELECT max(version) FROM table_metrics) FROM table_metrics ORDER BY version, column_name NULLS FIRST";
            assert_eq!(read(shown).await, ["- false", "w false", "x false", "- true", "w true", "x true"], "the kept version's y is w by its name now");
            assert_eq!(read(findings).await, ["t w schema renamed"], "renamed, not added");
            // (dropped and added again under the same name: a new stored name, so the old x's history is not its)
            run("ALTER TABLE t DROP COLUMN x").await;
            run("ALTER TABLE t ADD COLUMN x BIGINT").await;
            (crate::monitors::KIND.run)(app.clone()).await.unwrap();
            let found = read(findings).await;
            assert!(found.contains(&"t x schema added".to_string()) && found.contains(&"t x schema dropped".to_string()), "{found:?}");
            assert_eq!(read("SELECT count(*) FROM table_metrics WHERE column_name = 'x' AND min IS NOT NULL").await, ["0"], "the new x shows no kept values of the old one");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// `pondra.health` (step 12) gives a table's facts a row each, as the tables that hold them show them: the table, its
    /// newest write, each check with the rows that broke it, a column's tag; each broken check's next query runs and finds
    /// the rows it names. A user who may not read the table sees none of its rows.
    #[test]
    fn health_lists_a_tables_facts_and_the_query_to_run_next() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(health_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn health_steps() {
        use crate::users::{Access, Grant, On};
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let json = |b: Vec<datafusion::arrow::array::RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            for sql in ["CREATE TABLE t (a BIGINT, b TEXT, CONSTRAINT small EXPECT (a < 100), CONSTRAINT positive CHECK (a > 0) ON VIOLATION DROP ROW)",
                "INSERT INTO t VALUES (-1, 'x'), (5, 'y'), (500, 'z')", "ALTER TABLE t ALTER COLUMN b SET TAG pii", "CREATE TABLE u (x BIGINT)"] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            Box::pin(app.tier_all(0)).await.unwrap();
            let health = "SELECT fact, column_name, name, detail, rows, ok, next_action FROM pondra.health WHERE table_name = 't' ORDER BY fact, name";
            let shown = json(Box::pin(app.query(health, None, &node.scope)).await.unwrap());
            let version = shown.as_array().unwrap().iter().find(|r| r["fact"] == "newest").map(|r| r["detail"].clone()).unwrap_or_default();
            assert_eq!(shown, j!([
                {"fact": "check", "name": "positive", "detail": "a > 0", "rows": 1, "ok": false, "next_action": "SELECT row, time FROM pondra.rejects WHERE object = 't' AND rule = 'positive'"},
                {"fact": "check", "name": "small", "detail": "a < 100", "rows": 1, "ok": false, "next_action": "SELECT * FROM \"t\" WHERE NOT (a < 100)"},
                {"fact": "newest", "name": "write", "detail": version, "rows": 2,
                 "next_action": "SELECT version, at, change, rows FROM pondra.table_metrics WHERE table_name = 't' AND column_name IS NULL ORDER BY version DESC LIMIT 48"},
                {"fact": "object", "name": "table", "rows": 2},
                {"fact": "tag", "column_name": "b", "name": "pii"},
            ]));
            // (each next query runs, and finds what its fact says)
            let next = |i: usize| shown[i]["next_action"].as_str().unwrap().to_string();
            let rejected = json(Box::pin(app.query(&next(0), None, &node.scope)).await.unwrap());
            assert!(rejected.as_array().unwrap().len() == 1 && rejected[0]["row"].as_str().unwrap().contains("-1"), "{rejected}");
            assert_eq!(json(Box::pin(app.query(&next(1), None, &node.scope)).await.unwrap()), j!([{"a": 500, "b": "z"}]));
            let versions = json(Box::pin(app.query(&next(2), None, &node.scope)).await.unwrap());
            assert!(versions.as_array().unwrap().iter().any(|r| r["change"] == "write" && r["rows"] == 2), "{versions}");
            // (a user granted u alone sees none of t's rows, and u's own)
            let grants = std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("u".into()), columns: vec![], rows: None }]));
            let ann = crate::auth::Principal { name: "ann".into(), scope: crate::rights::Scope::granted(grants), ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
            let seen = json(Box::pin(app.query("SELECT table_name, fact FROM pondra.health WHERE table_name IN ('t', 'u') ORDER BY 1, 2", None, &ann.scope)).await.unwrap());
            let seen: Vec<&serde_json::Value> = seen.as_array().unwrap().iter().collect();
            assert!(seen.iter().all(|r| r["table_name"] == "u") && seen.iter().any(|r| r["fact"] == "object"), "{seen:?}");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// K1: the monitors' sweep counts the rows breaking each NOT ENFORCED key fact, a table's UNIQUE and a view's PRIMARY
    /// KEY and FOREIGN KEY, and `pondra.health` shows each with its count and the query that shows the rows; a fact is
    /// counted again only once its object's version moved (a view's: the table it reads), also by a node that starts to
    /// lead, which reads what was counted from the rows.
    #[test]
    fn the_monitors_count_the_rows_breaking_a_not_enforced_key() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(key_counts_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn key_counts_steps() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let json = |b: Vec<datafusion::arrow::array::RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            let ask = |sql: String| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move { json(Box::pin(app.query(&sql, None, &scope)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"))) }
            };
            let keys = "SELECT table_name, name, rows, ok FROM pondra.health WHERE fact = 'key' ORDER BY table_name, name".to_string();
            // (the counts kept: a row each)
            let counts = || {
                let lake = lake.clone();
                async move {
                    let node = crate::auth::Principal::node().scope;
                    let ctx = crate::query::session_for(&lake, "", "", None, &node).await.unwrap();
                    let meta = lake.cat.meta(&crate::store::table_key(crate::monitors::TABLE)).await.unwrap().unwrap();
                    ctx.register_table("kept", crate::query::named(&ctx, crate::query::table_view(&lake, &ctx, crate::monitors::TABLE, &meta, false, None, &node).await.unwrap(), &meta, false).unwrap()).unwrap();
                    ctx.sql("SELECT * FROM kept WHERE fact IS NOT NULL").await.unwrap().count().await.unwrap()
                }
            };
            let sweep = || (crate::monitors::KIND.run)(app.clone());
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            for sql in ["CREATE TABLE p (id BIGINT PRIMARY KEY)", "INSERT INTO p VALUES (1)",
                "CREATE TABLE c (id BIGINT, code BIGINT, CONSTRAINT one_code UNIQUE (code) NOT ENFORCED)", "INSERT INTO c VALUES (1, 5), (2, 5), (3, NULL), (4, 6)",
                "CREATE TABLE o (id BIGINT, customer BIGINT)", "INSERT INTO o VALUES (1, 1), (2, 1), (3, 9)", "CREATE VIEW v AS SELECT * FROM o",
                "ALTER VIEW v ADD CONSTRAINT v_pk PRIMARY KEY (id) NOT ENFORCED", "ALTER VIEW v ADD CONSTRAINT v_p FOREIGN KEY (customer) REFERENCES p (id) NOT ENFORCED"] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            Box::pin(app.tier_all(0)).await.unwrap(); // (each table's first version)
            let before = ask("SELECT name, rows, ok, detail FROM pondra.health WHERE fact = 'key' AND table_name = 'c'".into()).await;
            assert_eq!(before, j!([{"name": "one_code", "detail": "UNIQUE (code) NOT ENFORCED: not counted yet (the monitors count it within the hour)"}]));
            sweep().await.unwrap();
            assert_eq!(ask(keys.clone()).await, j!([
                {"table_name": "c", "name": "one_code", "rows": 1, "ok": false},
                {"table_name": "v", "name": "v_p", "rows": 1, "ok": false},
                {"table_name": "v", "name": "v_pk", "rows": 0, "ok": true},
            ]), "p's own enforced key isn't counted: its writes hold it");
            // (each broken fact's next query shows its rows)
            let next = |table: &str, name: &str| format!("SELECT next_action FROM pondra.health WHERE table_name = '{table}' AND name = '{name}'");
            let shown = |v: serde_json::Value| v[0]["next_action"].as_str().unwrap().to_string();
            assert_eq!(ask(shown(ask(next("c", "one_code")).await)).await, j!([{"code": 5, "n": 2}]));
            assert_eq!(ask(shown(ask(next("v", "v_p")).await)).await, j!([{"id": 3, "customer": 9}]));
            assert_eq!(counts().await, 3);
            sweep().await.unwrap();
            assert_eq!(counts().await, 3, "nothing moved: nothing counted again");
            Box::pin(in_session(&app, "s", "INSERT INTO o VALUES (3, 1)")).await.unwrap();
            Box::pin(app.tier_all(0)).await.unwrap(); // (a new version of o: its rows in a file, as the next tier round writes them)
            sweep().await.unwrap();
            assert_eq!(counts().await, 5, "v's table moved: its two facts counted again, c's not");
            assert_eq!(ask(keys.clone()).await[2], j!({"table_name": "v", "name": "v_pk", "rows": 1, "ok": false}));
            crate::monitors::forget(&lake);
            sweep().await.unwrap();
            assert_eq!(counts().await, 5, "a node that starts to lead reads what was counted from the rows");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// Step 12: "at 100,000 tables the monitors' upkeep grows with commits, not tables", K1 included. Among 2,000 tables
    /// and 100 views, once the first sweep has looked at every one (as the daily one does), a sweep reads under 50 catalog
    /// records with nothing written, and again after a write to one table and to the one holding a NOT ENFORCED key. A
    /// write to the table a view with a key reads has the view's key counted: its query planned, which reads each stored
    /// view's record once as every query's does (`query::stored_views`), and nothing of the 2,000 tables. (The records,
    /// with --nocapture.)
    #[test]
    fn the_monitors_sweep_reads_what_was_written_not_every_table() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(upkeep_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn upkeep_steps() {
        use std::sync::atomic::Ordering::Relaxed;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move { Box::pin(crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            crate::format::alone(&lake).await.unwrap(); // (format 17: every entry stamped from here)
            for i in 0..2000 {
                crate::write::create_table(&lake, &format!("t{i}"), r#"{"columns": [["x", "Int64"]]}"#).await.unwrap();
            }
            for i in 0..100 {
                let sql = format!("CREATE VIEW v{i} AS SELECT x FROM t{i}");
                Box::pin(crate::write::on_node(&app, crate::write::parse(&sql).unwrap(), None, &node)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            run("ALTER VIEW v0 ADD CONSTRAINT v0_x PRIMARY KEY (x) NOT ENFORCED").await;
            run("CREATE TABLE k (code BIGINT, CONSTRAINT one_code UNIQUE (code) NOT ENFORCED)").await;
            run("INSERT INTO k VALUES (1), (1)").await;
            run("INSERT INTO t0 VALUES (1)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            let swept = || {
                let app = app.clone();
                async move {
                    let r = app.lake.node.metrics.catalog_reads.load(Relaxed);
                    (crate::monitors::KIND.run)(app.clone()).await.unwrap();
                    app.lake.node.metrics.catalog_reads.load(Relaxed) - r
                }
            };
            let whole = swept().await;
            assert!(whole >= 2000, "the first sweep looks at every table: read {whole}");
            let idle = swept().await;
            run("INSERT INTO t1 VALUES (2)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            let one = swept().await;
            run("INSERT INTO k VALUES (2)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            let key = swept().await;
            run("INSERT INTO t0 VALUES (3)").await;
            Box::pin(app.tier_all(0)).await.unwrap();
            let view = swept().await;
            eprintln!("monitors' sweeps among 2,000 tables and 100 views: the first {whole} records, then {idle} idle, {one} after a write, {key} after a write to the key's table, {view} to the keyed view's");
            for (what, n) in [("nothing written", idle), ("a write to one table", one), ("a write to the key's table", key), ("a write to the keyed view's table", view.saturating_sub(100))] {
                assert!(n < 50, "a sweep after {what} read {n} catalog records of 2,000 tables (past the 100 views' when it plans); under 50");
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// The folder records the catalog keeps (`ddl::folder_hook`, step 5 piece 10c) say what every table says
    /// (`ddl::folder_users`) after each statement that moves a folder's use: a rename (the folder stays), a new table under
    /// the old name (`a__2`), a drop (kept), an undrop, a clone (a share), a clone's source dropped, a purge. A leader's start
    /// makes them whole for a table made before they were kept. (Here, with the node: a rename and a drop need the leader's
    /// sequencer.)
    #[tokio::test]
    async fn the_folder_records_say_what_every_table_says() {
        use crate::ddl::{folder_used, folder_users, free_folder, Use, FOLDER_USES};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let by = |uses: &mut Vec<(String, Use)>| uses.sort_by_key(|(n, u)| (n.clone(), format!("{u:?}")));
            let says = |lake: std::sync::Arc<crate::store::Lake>, step: &'static str| async move {
                let mut every = folder_users(&lake).await.unwrap();
                let recorded: std::collections::BTreeSet<String> = lake.cat.scan::<String>(FOLDER_USES, "fu0").await.unwrap().into_iter()
                    .map(|(k, _)| k[FOLDER_USES.len()..].split_once('/').unwrap().0.replace("%2F", "/").replace("%25", "%")).collect();
                assert!(recorded.iter().all(|f| every.contains_key(f)), "{step}: a record of a folder no table uses: {recorded:?} {:?}", every.keys().collect::<Vec<_>>());
                for (folder, uses) in every.iter_mut() {
                    let mut kept = folder_used(&lake, folder).await.unwrap();
                    by(uses);
                    by(&mut kept);
                    assert_eq!(&kept, uses, "{step}: folder {folder}");
                }
            };
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            run("CREATE TABLE a (x BIGINT)").await; // (before they are kept: a guest's start keeps none)
            assert!(!lake.cat.records_kept());
            lake.cat.keep_records().await.unwrap();
            assert!(lake.cat.records_kept());
            says(lake.clone(), "made whole at the start").await;
            for (step, sql) in [
                ("a second table", "CREATE TABLE b (x BIGINT)"),
                ("a rename", "ALTER TABLE a RENAME TO a2"),
                ("a new table under the old name", "CREATE TABLE a (x BIGINT)"),
                ("a drop", "DROP TABLE b"),
                ("an undrop", "UNDROP TABLE b"),
                ("a clone", "CREATE TABLE c CLONE a2"),
                ("a clone's source dropped", "DROP TABLE a2"),
                ("a purge", "DROP TABLE b PURGE"),
            ] {
                run(sql).await;
                says(lake.clone(), step).await;
            }
            let a = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("a")).await.unwrap().unwrap();
            assert_eq!(a.folder.as_deref(), Some("a__2"), "the renamed table keeps folder a: the new one takes the next");
            assert_eq!(free_folder(&lake, "a").await.unwrap().as_deref(), Some("a__3"), "a, kept for the dropped a2, and a__2 are used");
            assert_eq!(free_folder(&lake, "d").await.unwrap(), None);
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// I2's keyed past (step 5), with `PONDRA_KEYED_PAST`: an upsert table nobody else reads keeps one row per key in its
    /// files and every version its folds and merges let go in its history, which
    /// only `AT` reads. Two versions of a key in its first round and in its second, then eight rounds of one more each (a
    /// merge among them): each version is in a file or in the history, once, and reads see the newest as before.
    #[tokio::test]
    async fn a_keyed_tables_versions_let_go_are_kept_in_its_history() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let url = format!("memory://keyed-past-{}", uuid::Uuid::new_v4().simple());
            let node = super::native_with(true, crate::settings::Values::now().with("PONDRA_KEYED_PAST", "1"), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"], ["v", "Int64"]], "key": ["id"]}"#).await.unwrap();
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(&sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")); }
            };
            run("INSERT INTO k VALUES (1, 10), (2, 20)".into()).await;
            run("UPDATE k SET v = 11 WHERE id = 1".into()).await;
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            assert!(meta.past_from.is_some() && meta.files.iter().all(|f| f.until == 0), "its past is kept from its first round");
            assert_eq!((meta.files.iter().map(|f| f.rows).sum::<u64>(), meta.versions.iter().map(|f| f.rows).sum::<u64>()), (2, 1), "(1, 10) let go in the round");
            run("UPDATE k SET v = 12 WHERE id = 1".into()).await;
            run("UPDATE k SET v = 13 WHERE id = 1".into()).await;
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            assert_eq!((meta.files.iter().map(|f| f.rows).sum::<u64>(), meta.versions.iter().map(|f| f.rows).sum::<u64>()), (3, 2), "a fold whose key came twice lets (1, 12) go; (1, 11) waits in the older file");
            for i in 0..8 {
                run(format!("UPDATE k SET v = {} WHERE id = 1", 100 + i)).await;
                app.tier_all(0).await.unwrap();
            }
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            let (live, kept) = (meta.files.iter().map(|f| f.rows).sum::<u64>(), meta.versions.iter().map(|f| f.rows).sum::<u64>());
            assert!(meta.files.len() < 9, "a merge ran: {} files", meta.files.len());
            assert_eq!(live + kept, 13, "each of the thirteen versions once, in a file or the history ({live} + {kept})");
            assert!(meta.versions.iter().all(|f| f.until > 0), "each history file knows when its last version leaves the past");
            let b = app.query("SELECT v FROM k WHERE id = 1", Some("0"), &node.scope).await.unwrap();
            assert_eq!(b[0].column(0).as_primitive::<Int64Type>().value(0), 107, "reads see the newest");
            let b = app.query("SELECT count(*) FROM k", Some("0"), &node.scope).await.unwrap();
            assert_eq!(b[0].column(0).as_primitive::<Int64Type>().value(0), 2);
        })
        .await
    }

    /// 11-30 audit H1 and M8: a keyed table keeps its past only in a lake at `format::HISTORY`, which a tier round moves it
    /// to once every node knows it. While a node of a release before runs (whose leader would take the history files for
    /// the table's own), it keeps none and says so; once that node has gone, its next round moves the lake on and its past
    /// starts there. A clone's or a replaced one's past begins at its own first round, never with the setting off.
    #[tokio::test]
    async fn a_keyed_tables_past_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let url = format!("memory://keyed-format-{}", uuid::Uuid::new_v4().simple());
            let node = super::native_with(true, crate::settings::Values::now().with("PONDRA_KEYED_PAST", "1"), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            crate::format::as_if_a_node_knew(&lake, crate::format::HISTORY - 1);
            crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"], ["v", "Int64"]], "key": ["id"]}"#).await.unwrap();
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(&sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")); }
            };
            let meta = |t: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap() }
            };
            assert!(meta("k").await.past_from.is_none(), "made while a node of a release before runs: no past from its making");
            run("INSERT INTO k VALUES (1, 10), (2, 20)".into()).await;
            for v in 11..14 {
                run(format!("UPDATE k SET v = {v} WHERE id = 1")).await;
                app.tier_all(0).await.unwrap();
            }
            let m = meta("k").await;
            assert!(m.past_from.is_none() && m.versions.is_empty(), "no past kept while a node of a release before runs");
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::HISTORY, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::HISTORY);
            run("UPDATE k SET v = 14 WHERE id = 1".into()).await;
            app.tier_all(0).await.unwrap();
            assert!(meta("k").await.past_from.is_some(), "every node knows the format: the past is kept from this round");
            assert_eq!(crate::format::of(&lake.cat).await.unwrap().format, crate::format::HISTORY);
            crate::format::as_if_a_node_knew(&lake, crate::format::NAMED); // (a clone takes its name: format::NAMED)
            run("CREATE TABLE c CLONE k".into()).await;
            assert!(meta("c").await.past_from.is_none(), "a clone's past begins at its own first round");
        })
        .await
    }

    /// A view that moves at a cron schedule's ticks or after tasks (M17) waits for every node to know format 13
    /// (`format::MOVES`): a node from before runs it as its tables change, and drops its schedule when it writes the view's
    /// entry again. A pace (`SCHEDULE '1 hour'`) is a lag, which a node from before keeps.
    #[tokio::test]
    async fn a_scheduled_view_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let url = format!("memory://moves-format-{}", uuid::Uuid::new_v4().simple());
            let node = crate::node::native_with(true, crate::settings::Values::now(), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = crate::node::start_app(lake.clone(), alone, None, &crate::node::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.map_err(|e| (crate::codes::of(&e), format!("{e:#}"))) }
            };
            run("CREATE TABLE t (id BIGINT)").await.unwrap();
            const SCHEDULED: &str = "CREATE MATERIALIZED VIEW hourly SCHEDULE 'cron 0 * * * * UTC' AS SELECT count(*) AS n FROM t";
            crate::format::as_if_a_node_knew(&lake, crate::format::MOVES - 1);
            let (code, msg) = run(SCHEDULED).await.unwrap_err();
            assert_eq!(code, "0A000", "{msg}");
            assert!(msg.contains("format 13"), "{msg}");
            // (one at a pace, a lag a node from before reads, and one that moves as its tables change don't wait)
            run("CREATE MATERIALIZED VIEW paced SCHEDULE '1 hour' AS SELECT count(*) AS n FROM t").await.unwrap_or_else(|e| panic!("a pace: {e:?}"));
            run("CREATE MATERIALIZED VIEW whole AS SELECT count(*) AS n FROM t").await.unwrap_or_else(|e| panic!("one that moves as its tables change: {e:?}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::MOVES, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::MOVES);
            run(SCHEDULED).await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::MOVES, "every node knows the format: the schedule is kept");
            // (and one held still, format 15: a node from before would run it on)
            crate::format::as_if_a_node_knew(&lake, crate::format::SUSPENDED - 1);
            let (code, msg) = run("ALTER MATERIALIZED VIEW hourly SUSPEND").await.unwrap_err();
            assert!(code == "0A000" && msg.contains("format 15"), "{code} {msg}");
            crate::format::as_if_a_node_knew(&lake, crate::format::SUSPENDED);
            run("ALTER MATERIALIZED VIEW hourly SUSPEND").await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            run("ALTER MATERIALIZED VIEW hourly RESUME").await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
        })
        .await
    }

    /// M17a: a schedule on a view kept from each change picks by key where it can be, else whole. Between ticks it holds
    /// still; REFRESH works it out as its way says. A check or EMIT FINAL with a schedule is refused.
    #[tokio::test]
    async fn a_schedule_on_a_view_kept_from_each_change_picks_by_key_or_whole() {
        crate::auth::as_node(async {
            let url = format!("memory://schedule-way-{}", uuid::Uuid::new_v4().simple());
            let node = crate::node::native_with(true, crate::settings::Values::now(), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = crate::node::start_app(lake.clone(), alone, None, &crate::node::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, sql).await.map_err(|e| (crate::codes::of(&e), format!("{e:#}"))) } // (REFRESH too: the whole statement path)
            };
            let rows = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move {
                    let front = crate::routines::expand_front(&app.lake, sql, &node.scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            run("CREATE TABLE t (k VARCHAR, v BIGINT)").await.unwrap();
            run("INSERT INTO t VALUES ('a', 1), ('b', 2)").await.unwrap();
            run("CREATE MATERIALIZED VIEW sums SCHEDULE '1 hour' AS SELECT k, sum(v) AS s, count(*) AS n FROM t GROUP BY k").await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            let sums = lake.cat.get::<crate::views::View>(&crate::views::view_key("sums")).await.unwrap().unwrap();
            let by_key = sums.rerun.as_ref().expect("a schedule keeps a view as its way says");
            assert!(by_key.full.is_none() && by_key.reason.contains("SCHEDULE '1 hour'"), "by key: {}", by_key.reason);
            // (a row view has no keys, so it runs whole)
            // (12-11 audit L4: CREATE says so)
            let (made, heard) = crate::routines::with_notices(run("CREATE MATERIALIZED VIEW picked SCHEDULE '1 hour' AS SELECT k, v FROM t WHERE v > 1")).await;
            made.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            assert!(heard.iter().any(|n| n.text.contains("picked has no key to work out by: at each tick (SCHEDULE '1 hour') its whole query is run again")), "{heard:?}");
            let picked = lake.cat.get::<crate::views::View>(&crate::views::view_key("picked")).await.unwrap().unwrap();
            assert!(picked.rerun.as_ref().is_some_and(|r| r.full.is_some()), "a row view runs whole");
            // (no leader loop runs a tick here: the view holds still until its lag is up or it is refreshed)
            run("INSERT INTO t VALUES ('a', 5)").await.unwrap();
            assert_eq!(rows("SELECT k, s, n FROM sums ORDER BY k").await, rows("SELECT * FROM (VALUES ('a', 1, 1), ('b', 2, 1)) AS w(k, s, n) ORDER BY k").await, "it holds still between ticks");
            run("REFRESH MATERIALIZED VIEW sums").await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            assert_eq!(rows("SELECT k, s, n FROM sums ORDER BY k").await, rows("SELECT * FROM (VALUES ('a', 6, 2), ('b', 2, 1)) AS w(k, s, n) ORDER BY k").await, "REFRESH works the groups out again");
            // (a view with a check reaches the gate; EMIT FINAL is refused before it)
            let (code, msg) = run("CREATE MATERIALIZED VIEW chk (CONSTRAINT pos CHECK (v > 0) ON VIOLATION DROP ROW) SCHEDULE '1 hour' AS SELECT k, v FROM t").await.unwrap_err();
            assert!(code == "0A000" && msg.contains("SCHEDULE '1 hour'"), "{code} {msg}");
            run("CREATE TABLE c (u VARCHAR, ts TIMESTAMP)").await.unwrap();
            let (code, msg) = run("CREATE MATERIALIZED VIEW w SCHEDULE '1 hour' AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM c GROUP BY 1, 2 EMIT FINAL").await.unwrap_err();
            assert_eq!(code, "0A000", "{msg}");
        })
        .await
    }

    /// M17b: refresh is retired, refused 0A000 naming what to write, in CREATE and CREATE OR REPLACE (EXPLAIN's: explain_view's
    /// tests). A view asked for by key before keeps its way and runs; SHOW CREATE gives it without refresh, and that runs.
    #[tokio::test]
    async fn refresh_is_retired_and_a_view_asked_by_it_before_runs_on() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            for sql in ["CREATE TABLE t (k VARCHAR, v BIGINT)", "INSERT INTO t VALUES ('a', 1), ('b', 2)"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            for sql in [
                "CREATE MATERIALIZED VIEW r WITH (refresh = 'full') AS SELECT k, sum(v) AS s FROM t GROUP BY k",
                "CREATE OR REPLACE MATERIALIZED VIEW r WITH (refresh = 'by key') AS SELECT k, sum(v) AS s FROM t GROUP BY k",
                "CREATE MATERIALIZED VIEW r WITH (refresh = 'incremental') SCHEDULE '1 hour' AS SELECT k, sum(v) AS s FROM t GROUP BY k",
            ] {
                let e = run_sql(&app, &node, sql).await.expect_err(sql);
                assert_eq!(crate::codes::of(&e), "0A000", "{sql}: {e:#}");
                assert!(format!("{e:#}").contains("refresh is retired:") && format!("{e:#}").contains("EXPLAIN CREATE MATERIALIZED VIEW"), "{sql}: {e:#}");
            }
            // (one made before M17b with refresh = 'by key': its entry says asked)
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW old_k AS SELECT k, median(v) AS m FROM t GROUP BY k").await.unwrap();
            let key = crate::views::view_key("old_k");
            let mut v = lake.cat.get::<crate::views::View>(&key).await.unwrap().unwrap();
            let r = v.rerun.as_mut().expect("kept by key");
            r.asked = true;
            r.reason = "asked for (refresh = 'by key')".into();
            lake.cat.commit(vec![(key.clone(), crate::store::json(&v))], &[]).await.unwrap();
            crate::views::forget(&lake);
            run_sql(&app, &node, "INSERT INTO t VALUES ('a', 5)").await.unwrap();
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW old_k").await.unwrap();
            let want = run_sql(&app, &node, "SELECT k, median(v) AS m FROM t GROUP BY k ORDER BY k").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT k, m FROM old_k ORDER BY k").await.unwrap(), want, "it runs as it was made");
            let meta = lake.cat.meta(&crate::store::table_key("old_k")).await.unwrap().unwrap();
            let shown = crate::objects::materialized_sql("old_k", &v, Some(&meta));
            assert!(!shown.contains("refresh"), "{shown}");
            run_sql(&app, &node, "DROP MATERIALIZED VIEW old_k").await.unwrap();
            run_sql(&app, &node, &shown).await.unwrap_or_else(|e| panic!("{shown}: {e:#}"));
            run_sql(&app, &node, "REFRESH MATERIALIZED VIEW old_k").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT k, m FROM old_k ORDER BY k").await.unwrap(), want, "its SHOW CREATE makes it again");
            marks.abort();
        })
        .await
    }

    /// M17c: CREATE MATERIALIZED VIEW answers with one notice saying how the view is kept and why, in EXPLAIN's words
    /// (`explain_view::notice`): from each change, by key, run whole, at a schedule's ticks, EMIT FINAL's groups,
    /// sessions and a view over a topic. Asked again as it is, it says the same; CREATE OR REPLACE kept in place says it too.
    #[tokio::test]
    async fn create_says_how_a_view_is_kept() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            async fn heard(app: &crate::app::App, node: &crate::auth::Principal, sql: &str) -> Vec<String> {
                let (ran, heard) = crate::routines::with_notices(run_sql(app, node, sql)).await;
                ran.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                heard.into_iter().map(|n| n.text).collect()
            }
            for sql in ["CREATE TABLE t (k VARCHAR, v BIGINT, ts TIMESTAMP)", "INSERT INTO t VALUES ('a', 1, TIMESTAMP '2026-12-10 10:00:00'), ('b', 2, TIMESTAMP '2026-12-10 10:00:30')"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            const STEPS: &str = "; EXPLAIN CREATE MATERIALIZED VIEW shows how each step is kept";
            let sums = heard(&app, &node, "CREATE MATERIALIZED VIEW sums AS SELECT k, sum(v) AS s, count(*) AS n FROM t GROUP BY k").await;
            assert_eq!(sums, [format!("how sums is kept: from each change: a write's rows are worked into it in the write's own commit{STEPS}")]);
            assert_eq!(heard(&app, &node, "CREATE MATERIALIZED VIEW sums AS SELECT k, sum(v) AS s, count(*) AS n FROM t GROUP BY k").await, sums, "asked again as it is: the same");
            let mid = heard(&app, &node, "CREATE MATERIALIZED VIEW mid AS SELECT k, median(v) AS m FROM t GROUP BY k").await;
            assert_eq!(mid, [format!("how mid is kept: by key: median() needs every row of a group: the groups a change touches are worked out again{STEPS}")]);
            let top2 = heard(&app, &node, "CREATE MATERIALIZED VIEW top2 AS SELECT k, v FROM t ORDER BY v DESC LIMIT 2").await;
            assert!(top2.len() == 1 && top2[0].starts_with("how top2 is kept: run whole: ORDER BY or LIMIT over ") && top2[0].ends_with(STEPS), "{top2:?}");
            let hourly = heard(&app, &node, "CREATE MATERIALIZED VIEW hourly SCHEDULE '1 hour' AS SELECT k, sum(v) AS s, count(*) AS n FROM t GROUP BY k").await;
            assert!(hourly.len() == 1 && hourly[0].starts_with("how hourly is kept: by key: SCHEDULE '1 hour': the groups the commits since its last tick touched are worked out again"), "{hourly:?}");
            let per_min = heard(&app, &node, "CREATE MATERIALIZED VIEW per_min WITH (lateness = '2 seconds') AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, k, count(*) AS n FROM t GROUP BY 1, 2 EMIT FINAL").await;
            assert!(per_min.len() == 1 && per_min[0].starts_with("how per_min is kept: each w group once it is over (EMIT FINAL): "), "{per_min:?}");
            let visits = heard(&app, &node, "CREATE MATERIALIZED VIEW visits WITH (lateness = '2 seconds') AS SELECT k, count(*) AS n FROM t GROUP BY k, SESSION(ts, INTERVAL '30 minutes') EMIT FINAL").await;
            assert_eq!(visits, ["how visits is kept: each session once it is over: rows of a key with no gap of 30 minutes in ts, rows up to 2 seconds late"], "no steps: no pointer");
            // (a view over a topic keeps no entry: EXPLAIN's words for one, no steps; its topic named as `on_topic` names it)
            let topic = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["kafka://127.0.0.1:9/clicks".into()], format: "kafka".into(), options: Default::default() });
            let Some(crate::write::Stmt::Ddl(d)) = crate::write::parse(&format!("CREATE MATERIALIZED VIEW f AS SELECT key, value FROM \"{topic}\"")) else { panic!("a statement") };
            let fed = crate::ddl::apply(&app.lake, d.into_iter().next().unwrap(), &node).await.unwrap();
            assert_eq!(fed["notice"], "how f is kept: a topic's records, each once, as they arrive", "{fed}");
            // (CREATE OR REPLACE with only its columns' order changed: its rows kept, and it says how, as CREATE did)
            let answer = crate::write::on_node(&app, crate::write::parse("CREATE OR REPLACE MATERIALIZED VIEW sums AS SELECT k, count(*) AS n, sum(v) AS s FROM t GROUP BY k").unwrap(), None, &node).await.unwrap();
            assert!(answer["rows"].as_str().is_some_and(|r| r.starts_with("kept")) && answer["notice"] == sums[0].as_str(), "{answer}");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2 (P0, kept by key from P7 on): a GROUP BY over joins that moves at ticks, kept by key, misses no step.
    /// Step i reads the tables before i as they are now, table i as its change, and those after i as they were at
    /// the last tick, exactly (`query::session_as_of`). Range 1 pins each: rows that meet only now ('g': c0 and its
    /// orders), a pair that met only then, read after a tier round and a purge ('b': c3 and its orders), a keyed table's
    /// replaced row ('silver': k2), a NULL side never cut (vl: c4, no orders), HAVING over whole groups (vl2: c5, two
    /// orders to one). vi2 and vk2, whose keys cut every table they read, run by key (their tick's change meets one band of c and of o, a file each of five: their pick reads less than a whole run, P6); the others are checked for their
    /// rows. Range 2: a past let go since the last tick runs whole. Range 3: another engine's commit taking rows out of c
    /// and o runs whole (its rows are in no `$deleted`). After every tick each view holds its query's rows. Range 1's purge doesn't send its tick whole: c and o keep their past from their first DELETE on (`past::kept_since` names no purge).
    #[tokio::test]
    async fn a_join_views_tick_misses_no_step() {
        // (each view: its name, its columns, its query, its order)
        const VIEWS: [(&str, &str, &str, &str); 7] = [
            ("vi", "seg, n, s", "SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", "seg"),
            // (through a plain view: written in, its table is the view's own, cut like c, Q8)
            ("vs", "c_id, seg, n, s", "SELECT cs.c_id, cs.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN cs ON o.c_id = cs.c_id GROUP BY cs.c_id, cs.seg", "c_id, seg"),
            ("vi2", "c_id, seg, n, s", "SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", "c_id, seg"),
            ("vk", "tier, n, s", "SELECT k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier", "tier"),
            ("vk2", "c_id, tier, n, s", "SELECT k.c_id, k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.c_id, k.tier", "c_id, tier"),
            ("vl", "c_id, n", "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5", "c_id"),
            ("vl2", "c_id, n", "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) >= 2", "c_id"),
        ];
        // (keys that cut every table the view reads: kept by key; the others may go whole by what each run reads)
        const BY_KEY: [&str; 3] = ["vi2", "vs", "vk2"];
        // (each view REFRESHed, then its rows against its query run now)
        async fn check(app: &crate::app::App, node: &crate::auth::Principal, after: &str) {
            for (name, cols, query, by) in VIEWS {
                run_sql(app, node, &format!("REFRESH MATERIALIZED VIEW {name}")).await.unwrap_or_else(|e| panic!("{name}, after {after}: {e:#}"));
                let got = run_sql(app, node, &format!("SELECT {cols} FROM {name} ORDER BY {by}")).await.unwrap();
                let want = run_sql(app, node, &format!("SELECT {cols} FROM ({query}) ORDER BY {by}")).await.unwrap();
                assert_eq!(got, want, "{name}, after {after}");
            }
        }
        crate::auth::as_node(async {
            let url = format!("memory://join-ticks-{}", uuid::Uuid::new_v4().simple());
            let node = super::native_with(true, crate::settings::Values::now().with("PONDRA_KEYED_PAST", "1"), None, &Default::default());
            let (alone, marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let meta = |t: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap() }
            };
            let paths = |m: &crate::store::TableMeta| m.files.iter().map(|f| f.path.clone()).collect::<std::collections::BTreeSet<String>>();
            for sql in [
                "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)",
                "CREATE TABLE c (c_id BIGINT, seg VARCHAR)",
                "CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)",
                "CREATE VIEW cs AS SELECT c_id, seg FROM c",
                // (their tiers: c2 'silver')
                "INSERT INTO k SELECT value AS c_id, CASE value % 3 WHEN 0 THEN 'bronze' WHEN 1 THEN 'gold' ELSE 'silver' END AS tier FROM range(1, 201)",
            ] {
                run(sql.into()).await;
            }
            // (200 customers in five segments, c3 in 'b' with c8, c13, …, and 2,000 orders, ten a customer: c4's and c5's go
            // to c6, so c4 has none and c5 only orders 2001 and 2002. In five bands of 40 customers, a file of c and one of o
            // each, one INSERT a band: a tick's change near c3 meets band 1 alone, which is what its pick counts there, P6)
            for lo in [1, 41, 81, 121, 161] {
                let hi = lo + 39;
                run(format!("INSERT INTO c SELECT value AS c_id, CASE value % 5 WHEN 0 THEN 'a' WHEN 1 THEN 'c' WHEN 2 THEN 'd' WHEN 3 THEN 'b' ELSE 'e' END AS seg FROM range({lo}, {})", hi + 1)).await;
                run(format!("INSERT INTO o SELECT o_id, c_id, amt FROM (SELECT value AS o_id, CASE WHEN value > 2000 THEN 5 WHEN value % 200 + 1 IN (4, 5) THEN 6 ELSE value % 200 + 1 END AS c_id, CASE value WHEN 2001 THEN 10 WHEN 2002 THEN 20 ELSE value % 97 + 1 END AS amt FROM range(1, 2003)) WHERE c_id BETWEEN {lo} AND {hi}")).await;
                app.tier_all(0).await.unwrap();
            }
            for t in ["c", "o"] {
                assert_eq!(meta(t).await.files.len(), 5, "{t}: a file a band");
            }
            for (name, _, query, _) in VIEWS {
                run(format!("CREATE MATERIALIZED VIEW {name} SCHEDULE '1 day' AS {query}")).await;
            }
            assert!(crate::tier::keeps_past(&meta("k").await), "k keeps its past: a tick reads it as it was at the last one");
            check(&app, &node, "made").await;
            // (range 1, no tick inside it)
            let done = done_of(&lake, "vi2").await;
            for sql in [
                // ('g': c0, below band 1, and its two orders meet only as they are now)
                "INSERT INTO c VALUES (0, 'g')",
                "INSERT INTO o VALUES (2003, 0, 7), (2004, 0, 8)",
                // ('b': c3 and its orders meet only as they were at the last tick)
                "DELETE FROM o WHERE c_id = 3",
                "DELETE FROM c WHERE c_id = 3",
                // ('silver': k2's replaced row)
                "UPDATE k SET tier = 'gold' WHERE c_id = 2",
                // (vl: c4, with no orders, goes)
                "DELETE FROM c WHERE c_id = 4",
                // (vl2: c5's two orders down to one)
                "DELETE FROM o WHERE o_id = 2001",
            ] {
                run(sql.into()).await;
            }
            app.tier_all(0).await.unwrap();
            app.checkpoint().await.unwrap(); // (the deleted rows purged out of their files: only a read as of the last tick finds 'b')
            for t in ["c", "o"] {
                let m = meta(t).await;
                assert!(m.rows_at > done && m.purged() > done, "{t}: its files moved past the last tick ({done}), and its deleted rows were purged");
                // (the purge doesn't send the tick whole: each keeps its past from its first DELETE on (`past_from`, set as
                // its first change took rows out), so `past::kept_since` names no purge; c0's rows came in a file of their own)
                assert!(crate::past::kept_since(&m).is_none(), "{t}: its past kept whole since its first change: {:?}", m.past_from);
                assert_eq!(m.files.len(), 6, "{t}: band 1's file purged in place, and c0's");
            }
            for name in BY_KEY {
                let (kind, why) = way_of(&lake, name).await;
                assert_eq!(kind, "keys", "{name} after range 1 is kept by key: {why}");
            }
            check(&app, &node, "range 1").await;
            // (range 2: c's and o's past let go past the last tick, as a purge's `settle` does once its retention has passed)
            let done = done_of(&lake, "vi2").await;
            for sql in ["INSERT INTO c VALUES (202, 'h')", "INSERT INTO o VALUES (2005, 202, 5)", "DELETE FROM c WHERE c_id = 8"] {
                run(sql.into()).await;
            }
            let (c_before, o_before) = (paths(&meta("c").await), paths(&meta("o").await));
            app.tier_all(0).await.unwrap();
            let c_new: Vec<String> = paths(&meta("c").await).difference(&c_before).cloned().collect();
            let o_new: Vec<String> = paths(&meta("o").await).difference(&o_before).cloned().collect();
            assert!(!c_new.is_empty() && !o_new.is_empty(), "the round put c202 and o2005 in new files");
            assert!(lake.visible() > done, "range 2 committed past the last tick");
            for t in ["c", "o"] {
                let mut m = meta(t).await;
                m.past_from = Some((lake.visible(), crate::log::now_ms()));
                lake.cat.commit(vec![(crate::store::table_key(t), crate::store::json(&m))], &[]).await.unwrap();
            }
            for (name, ..) in VIEWS {
                let (kind, why) = way_of(&lake, name).await;
                assert_eq!(kind, "every", "{name}: a table's past was let go since its last tick: {why}");
            }
            check(&app, &node, "range 2").await;
            // (range 3: another engine's commit takes range 2's new files out of c and o, c202 and o2005 among them, which met
            // at the last tick: their rows go to no `$deleted`, so a read as of that tick lacks them (F1 item 6): whole)
            let out = |t: &str, removed: Vec<String>| crate::adopt::FileCommit { table: t.into(), job: format!("another-engine-{t}"), removed, ..Default::default() };
            {
                let _held = app.lock.lock().await; // (a file commit is the leader's, under the lake's lock, as `App::record_files` takes it)
                crate::adopt::file(&lake, app.seq.as_ref().expect("the leader's sequencer"), &[out("c", c_new), out("o", o_new)]).await.unwrap();
            }
            for (name, ..) in VIEWS {
                let (kind, why) = way_of(&lake, name).await;
                assert_eq!(kind, "every", "{name}: another engine took rows out of a table it reads: {why}");
            }
            check(&app, &node, "range 3").await;
            marks.abort();
        })
        .await
    }

    /// 12-04 audit M1: an EMIT FINAL view that slides (HOP) waits for every node to know format 14 (`format::WINDOWS`): a
    /// node from before reads it as a tumbling window and writes wrong rows. A tumbling one doesn't wait.
    #[tokio::test]
    async fn a_sliding_window_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let url = format!("memory://windows-format-{}", uuid::Uuid::new_v4().simple());
            let node = crate::node::native_with(true, crate::settings::Values::now(), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = crate::node::start_app(lake.clone(), alone, None, &crate::node::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.map_err(|e| (crate::codes::of(&e), format!("{e:#}"))) }
            };
            run("CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)").await.unwrap();
            const HOP: &str = "CREATE MATERIALIZED VIEW per5 AS SELECT window_start AS w, u, count(*) AS n FROM clicks GROUP BY u, HOP(ts, INTERVAL '1 minute', INTERVAL '5 minutes') EMIT FINAL";
            crate::format::as_if_a_node_knew(&lake, crate::format::WINDOWS - 1);
            let (code, msg) = run(HOP).await.unwrap_err();
            assert_eq!(code, "0A000", "{msg}");
            assert!(msg.contains("format 14"), "{msg}");
            run("CREATE MATERIALIZED VIEW per1 AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL").await
                .unwrap_or_else(|e| panic!("a tumbling window: {e:?}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::WINDOWS, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::WINDOWS);
            run(HOP).await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::WINDOWS, "every node knows the format: the window slides");
        })
        .await
    }

    /// A view kept by key (its newest row, M10a) waits for every node to know format 18 (`format::KEYED`): a node from before
    /// runs it as a plain rerun. A plain view doesn't wait; CREATE keeps whether a Top fits the view's run (`Rerun::top`).
    #[tokio::test]
    async fn a_keyed_view_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let url = format!("memory://keyed-format-{}", uuid::Uuid::new_v4().simple());
            let node = crate::node::native_with(true, crate::settings::Values::now(), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = crate::node::start_app(lake.clone(), alone, None, &crate::node::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.map_err(|e| (crate::codes::of(&e), format!("{e:#}"))) }
            };
            run("CREATE TABLE t (id BIGINT, n BIGINT)").await.unwrap();
            const KEYED_VIEW: &str = "CREATE MATERIALIZED VIEW newest (PRIMARY KEY (id)) AS SELECT id, n FROM t";
            crate::format::as_if_a_node_knew(&lake, crate::format::KEYED - 1);
            let (code, msg) = run(KEYED_VIEW).await.unwrap_err();
            assert_eq!(code, "0A000", "{msg}");
            assert!(msg.contains("format 18"), "{msg}");
            run("CREATE MATERIALIZED VIEW whole AS SELECT count(*) AS n FROM t").await.unwrap_or_else(|e| panic!("a plain view: {e:?}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::KEYED, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::KEYED);
            run(KEYED_VIEW).await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::KEYED, "every node knows the format: the view is kept by key");
            run("CREATE MATERIALIZED VIEW by_sum (PRIMARY KEY (id)) AS SELECT id, sum(n) AS s FROM t GROUP BY id").await.unwrap_or_else(|(code, msg)| panic!("{code} {msg}"));
            for (name, fits) in [("newest", true), ("by_sum", false), ("whole", false)] {
                let view = lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert_eq!(view.rerun.unwrap().top, Some(fits), "{name}: whether a Top fits its run, as CREATE found it");
            }
        })
        .await
    }

    /// J8 piece 2 (P7): a GROUP BY over joins kept by key (one that moves at ticks) waits for every node to know its format
    /// (`format::JOINED_KEYS`): a node from before runs its ticks as windows over a join, and refuses each. One that moves
    /// with every commit is made whole and doesn't wait.
    #[tokio::test]
    async fn a_group_by_over_joins_kept_by_key_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)", "CREATE TABLE c (c_id BIGINT, seg VARCHAR)"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            const AT_TICKS: &str = "CREATE MATERIALIZED VIEW jm SCHEDULE '1 day' AS SELECT c.seg, median(o.amt) AS m FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg";
            crate::format::as_if_a_node_knew(&lake, crate::format::JOINED_KEYS - 1);
            let e = run_sql(&app, &node, AT_TICKS).await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("format {}", crate::format::JOINED_KEYS)), "{e:#}");
            run_sql(&app, &node, "CREATE MATERIALIZED VIEW jw AS SELECT c.seg, median(o.amt) AS m FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg").await
                .unwrap_or_else(|e| panic!("with every commit: {e:#}"));
            let v: crate::views::View = lake.cat.get(&crate::views::view_key("jw")).await.unwrap().unwrap();
            assert!(v.rerun.as_ref().is_some_and(|r| r.full.is_some()), "jw runs whole");
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::JOINED_KEYS, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::JOINED_KEYS);
            run_sql(&app, &node, AT_TICKS).await.unwrap_or_else(|e| panic!("{e:#}"));
            by_key_over_joins(&lake, "jm").await;
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::JOINED_KEYS, "every node knows it: kept by key");
            marks.abort();
        })
        .await
    }

    /// 12-08 audit L2: a table that takes a name after it was made keeps the mark (`TableMeta::takes_name`), which a node from
    /// before drops when it writes the entry again, so the rename waits for every node to know format 24 (`NAMED`).
    #[tokio::test]
    async fn a_tables_new_name_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let lake = app.lake.clone();
            run_sql(&app, &node, "CREATE TABLE a (v VARCHAR)").await.unwrap();
            crate::format::as_if_a_node_knew(&lake, crate::format::NAMED - 1);
            let e = run_sql(&app, &node, "ALTER TABLE a RENAME TO b").await.expect_err("a node from before drops the mark");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("a table that takes a name after it was made"), "{e:#}");
            assert!(lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("a")).await.unwrap().is_some(), "refused: a is still there");
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::NAMED, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::NAMED);
            run_sql(&app, &node, "ALTER TABLE a RENAME TO b").await.expect("every node knows the format: the rename goes through");
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::NAMED, "and the format is NAMED's");
            marks.abort();
        })
        .await
    }

    /// 12-01 audit M8: a table's, a view's or a schema's own meaning is kept on its catalog entry, which a node from before
    /// drops when it writes the entry again, so it waits for every node to know format 12; a column's meaning does not.
    #[tokio::test]
    async fn an_objects_meaning_waits_for_every_node_to_know_its_format() {
        crate::auth::as_node(async {
            let url = format!("memory://meaning-format-{}", uuid::Uuid::new_v4().simple());
            let node = crate::node::native_with(true, crate::settings::Values::now(), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = crate::node::start_app(lake.clone(), alone, None, &crate::node::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.map_err(|e| (crate::codes::of(&e), format!("{e:#}"))) }
            };
            run("CREATE TABLE t (id BIGINT)").await.unwrap();
            run("CREATE VIEW v AS SELECT id FROM t").await.unwrap();
            run("CREATE SCHEMA s").await.unwrap();
            crate::format::require(&lake, crate::format::LISTS, "a table's columns").await.unwrap(); // (a table's meaning needs format 6 first)
            let own = ["ALTER TABLE t SET (label = 'Orders')", "ALTER VIEW v SET (label = 'V')", "ALTER SCHEMA s SET (label = 'S')"];
            crate::format::as_if_a_node_knew(&lake, crate::format::MEANING - 1);
            for sql in own {
                let (code, msg) = run(sql).await.unwrap_err();
                assert_eq!(code, "0A000", "{sql}: {msg}");
                assert!(msg.contains("format 12"), "{sql}: {msg}");
            }
            run("ALTER TABLE t ALTER COLUMN id SET (label = 'Id')").await.unwrap_or_else(|e| panic!("a column's meaning: {e:?}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::MEANING, "and the lake stays where that node reads it");
            crate::format::as_if_a_node_knew(&lake, crate::format::MEANING);
            for sql in own {
                run(sql).await.unwrap_or_else(|(code, msg)| panic!("{sql}: {code} {msg}"));
            }
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::MEANING, "every node knows the format: the meaning is kept");
        })
        .await
    }

    /// I2's keyed past, PR B: a keyed table's history files merge among themselves, 8 of about one size at a time, every
    /// version kept; and once its retention has passed they go, the table written to or not.
    #[tokio::test]
    async fn a_keyed_tables_history_merges_and_goes_after_its_retention() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let url = format!("memory://keyed-history-{}", uuid::Uuid::new_v4().simple());
            let node = super::native_with(true, crate::settings::Values::now().with("PONDRA_KEYED_PAST", "1"), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"], ["v", "Int64"]], "key": ["id"]}"#).await.unwrap();
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(&sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")); }
            };
            let meta = || async { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap() };
            run("INSERT INTO k VALUES (1, 10), (2, 20)".into()).await;
            app.tier_all(0).await.unwrap();
            // (each round two versions of key 1: its fold lets the first go, one history file a round)
            for i in 0..12 {
                run(format!("UPDATE k SET v = {} WHERE id = 1", 100 + 2 * i)).await;
                run(format!("UPDATE k SET v = {} WHERE id = 1", 101 + 2 * i)).await;
                app.tier_all(0).await.unwrap();
            }
            let m = meta().await;
            let (live, kept) = (m.files.iter().map(|f| f.rows).sum::<u64>(), m.versions.iter().map(|f| f.rows).sum::<u64>());
            assert_eq!(live + kept, 26, "each of the 26 versions once, in a file or the history ({live} + {kept})");
            assert!(m.versions.len() < 8 && m.versions.iter().any(|f| f.rows >= 8), "history files merged: {:?}", m.versions.iter().map(|f| f.rows).collect::<Vec<_>>());
            assert!(m.versions.iter().all(|f| f.until > 0));
            // (each version knows the version its next came in, after its own: as of n, `_version <= n < _dead_in`)
            let sys = crate::sys::with_sys(&m);
            let read = crate::query::files_once(&lake, &lake.session(), &m.versions.iter().collect::<Vec<_>>(), &sys, &crate::tier::history_schema(&sys).unwrap()).await.unwrap();
            for b in read.select_columns(&["_version", "_dead_in"]).unwrap().collect().await.unwrap() {
                let (v, dead) = (b.column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>(), b.column(1).as_primitive::<datafusion::arrow::datatypes::Int64Type>());
                assert!((0..b.num_rows()).all(|i| dead.is_valid(i) && dead.value(i) > v.value(i)), "{v:?} {dead:?}");
            }
            let b = app.query("SELECT v FROM k WHERE id = 1", Some("0"), &node.scope).await.unwrap();
            assert_eq!(b[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0), 123, "reads see the newest");
            // (its retention down to nothing: the next maintain lets every history file go, with nothing new to tier)
            let mut m = meta().await;
            m.retention_secs = Some(0);
            lake.cat.commit(vec![(crate::store::table_key("k"), crate::store::json(&m))], &[]).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let me = app.members.me().to_string();
            assert!(crate::tier::maintain(&lake, "k", std::slice::from_ref(&me), &me, false, None).await.unwrap(), "maintain changed it");
            let after = meta().await;
            assert!(after.versions.is_empty(), "its history went");
            assert!(m.versions.iter().all(|f| after.garbage.iter().any(|(p, _)| *p == f.path)), "to garbage, deleted after the grace");
            let (v, ms) = after.past_from.unwrap();
            assert!(m.versions.iter().all(|f| v >= f.ord && ms >= f.until), "its past is whole only from after the versions that went: ({v}, {ms})");
        })
        .await
    }

    /// I2's keyed past, PR D: `PONDRA_KEYED_PAST` is on unless set off, and a keyed table keeps its past from its making,
    /// so it is read as it was before any tier round. Set off, a keyed table keeps only each key's newest version, and AT
    /// refuses it as before.
    #[tokio::test]
    async fn a_keyed_tables_past_is_kept_from_its_making_unless_set_off() {
        use datafusion::arrow::array::AsArray;
        crate::auth::as_node(async {
            for off in [false, true] {
                let url = format!("memory://keyed-making-{}", uuid::Uuid::new_v4().simple());
                let values = match off { true => crate::settings::Values::now().with("PONDRA_KEYED_PAST", "0"), false => crate::settings::Values::now() };
                let node = super::native_with(true, values, None, &Default::default());
                let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
                let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
                let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
                let node = crate::auth::Principal::node();
                for sql in ["CREATE TABLE u (id BIGINT PRIMARY KEY, name VARCHAR)", "INSERT INTO u VALUES (1, 'Ann')"] {
                    crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
                let b = app.query("SELECT max(_version) AS v FROM u", Some("0"), &node.scope).await.unwrap();
                let v = b[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0);
                crate::write::on_node(&app, crate::write::parse("UPDATE u SET name = 'Annie' WHERE id = 1").unwrap(), None, &node).await.unwrap();
                let sql = format!("SELECT CAST(name AS VARCHAR) AS name FROM u AT (VERSION => {v})");
                let then = match crate::routines::expand_front(&app.lake, &sql, &node.scope).await {
                    Ok(front) => app.query_front(&front, &[], Some("0"), &node.scope).await,
                    Err(e) => Err(e),
                };
                match off {
                    false => {
                        let b = then.unwrap();
                        assert_eq!(datafusion::arrow::util::display::array_value_to_string(b[0].column(0), 0).unwrap(), "Ann", "as it was, with no tier round yet");
                    }
                    true => assert!(format!("{:#}", then.unwrap_err()).contains("keeps only each key's newest version"), "set off: refused"),
                }
            }
        })
        .await
    }

    /// `sql`'s one BIGINT column as `ctx` reads it, in order (J8 piece 2's as-of reads).
    async fn bigints_in(ctx: datafusion::prelude::SessionContext, sql: &str) -> Vec<i64> {
        use datafusion::arrow::array::AsArray;
        let batches = crate::engine::sql(&ctx, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).collect().await.unwrap();
        batches.iter().flat_map(|b| b.column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().to_vec()).collect()
    }

    /// J8 piece 2, F1: a read as of commit n (`query::session_as_of`) leaves out a row added after n that a tier round has
    /// put in the table's files; `session_for` as of n, which reads the files as they are with the log to n, shows it.
    #[tokio::test]
    async fn session_as_of_leaves_out_a_row_added_since_after_a_tier_round() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE a (v BIGINT)", "INSERT INTO a VALUES (1)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let n = lake.visible();
            run_sql(&app, &node, "INSERT INTO a VALUES (2)").await.unwrap();
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("a")).await.unwrap().unwrap();
            assert!(meta.rows_at > n, "the tier round moved a's files past {n}");
            const SQL: &str = "SELECT v FROM a ORDER BY v";
            assert_eq!(bigints_in(crate::query::session_for(&lake, SQL, "", Some(n), &node.scope).await.unwrap(), SQL).await, [1, 2], "its files as they are");
            assert_eq!(bigints_in(crate::query::session_as_of(&lake, SQL, n, &node.scope).await.unwrap(), SQL).await, [1], "as of {n}");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2, F1: once CHECKPOINT has purged a row deleted after commit n out of its file (`tier::purge`, by position),
    /// `session_for` as of n no longer reads it; a read as of n (`query::session_as_of`) brings it back from `{t}$deleted`.
    #[tokio::test]
    async fn session_as_of_reads_a_row_deleted_since_after_a_purge() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE b (v BIGINT)", "INSERT INTO b VALUES (1), (2)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap(); // (its rows in its files)
            let n = lake.visible();
            run_sql(&app, &node, "DELETE FROM b WHERE v = 2").await.unwrap();
            app.checkpoint().await.unwrap(); // (a tier round, then each changed table purged: `App::checkpoint`)
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("b")).await.unwrap().unwrap();
            assert!(meta.purged() > n, "CHECKPOINT purged b past {n}");
            const SQL: &str = "SELECT v FROM b ORDER BY v";
            assert_eq!(bigints_in(crate::query::session_for(&lake, SQL, "", Some(n), &node.scope).await.unwrap(), SQL).await, [1], "its files as they are: the purged row is gone");
            assert_eq!(bigints_in(crate::query::session_as_of(&lake, SQL, n, &node.scope).await.unwrap(), SQL).await, [1, 2], "as of {n}: back from b$deleted");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2, F1: a GROUP BY over joins reads each table as of its last run's commit d, so `rerun::whole(.., true)` is
    /// false for a table that can't be read so (`past::as_of`): its past let go after d (false for any view), keyed with a
    /// ttl (no past kept), or made again after d. A table changed since, but read as of d, is true.
    #[tokio::test]
    async fn whole_is_false_when_a_joined_tables_past_was_let_go_since() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE a (v BIGINT)", "CREATE TABLE b (v BIGINT)", "CREATE TABLE e (v BIGINT)", "CREATE TABLE k (id BIGINT PRIMARY KEY, ts TIMESTAMP)", "ALTER TABLE k SET (ttl = 'ts:60')", "INSERT INTO a VALUES (1)", "INSERT INTO b VALUES (1)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let d = lake.visible();
            let meta = |t: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap() }
            };
            // (a's past let go after d, as a purge's `settle` does once its retention has passed)
            let mut m = meta("a").await;
            m.past_from = Some((d + 1, crate::log::now_ms()));
            lake.cat.commit(vec![(crate::store::table_key("a"), crate::store::json(&m))], &[]).await.unwrap();
            // (b made again after d: a commit first, so the log's end is past d)
            for sql in ["INSERT INTO e VALUES (1)", "DROP TABLE b", "CREATE TABLE b (v BIGINT)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            assert!(meta("b").await.made.is_some_and(|(v, _)| v > d), "b made again after {d}");
            assert!(!crate::tier::keeps_past(&meta("k").await), "k, keyed with a ttl, keeps no past");
            let whole = |t: &'static str, joined: bool| {
                let lake = lake.clone();
                async move { crate::rerun::whole(&lake, &[t.to_string()], d, joined).await.unwrap() }
            };
            assert!(!whole("a", false).await && !whole("a", true).await, "a's past let go after {d}: whole for no view");
            assert!(whole("k", false).await && !whole("k", true).await, "k keeps no past: whole for a view of it alone, not for a join's steps");
            assert!(whole("b", false).await && !whole("b", true).await, "b made again after {d}: not for a join's steps");
            assert!(whole("e", false).await && whole("e", true).await, "e changed since {d}, and read as of it");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2, F1 item 6: another engine's commit that takes files out of a table (`adopt::file`) puts their rows in no
    /// `$deleted`, so a read as of an earlier commit lacks them: `rerun::sized` says so for a range it falls in, and not for
    /// a range of Pondra's own inserts and deletes.
    #[tokio::test]
    async fn sized_says_when_another_engines_commit_took_files_out() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE c (c_id BIGINT, seg VARCHAR)", "INSERT INTO c VALUES (1, 'a'), (2, 'b')"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let d = lake.visible();
            for sql in ["INSERT INTO c VALUES (3, 'c')", "DELETE FROM c WHERE c_id = 1"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let tables = ["c".to_string()];
            // (c stands for the view's own table too: `sized` reads only its entry)
            let (moved, _, filed_out) = crate::rerun::sized(&lake, "c", &tables, d, lake.visible()).await.unwrap();
            assert!(moved && !filed_out, "Pondra's own insert and delete: moved, nothing taken out by another engine");
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("c")).await.unwrap().unwrap();
            let path = meta.files.first().expect("c's rows in a file").path.clone();
            let d2 = lake.visible();
            let out = crate::adopt::FileCommit { table: "c".into(), job: "another-engine-c".into(), removed: vec![path], ..Default::default() };
            {
                let _held = app.lock.lock().await; // (a file commit is the leader's, under the lake's lock, as `App::record_files` takes it)
                crate::adopt::file(&lake, app.seq.as_ref().expect("the leader's sequencer"), &[out]).await.unwrap();
            }
            assert!(lake.visible() > d2, "the file commit is a commit");
            let (moved, _, filed_out) = crate::rerun::sized(&lake, "c", &tables, d2, lake.visible()).await.unwrap();
            assert!(moved && filed_out, "another engine took a file of c out");
            assert!(crate::rerun::sized(&lake, "c", &tables, d, lake.visible()).await.unwrap().2, "and over both ranges");
            marks.abort();
        })
        .await
    }

    /// `batches`' columns `cols` as text, a row a line (`,` between values), sorted (J8 piece 2's moved rows).
    fn moved_text(batches: &[datafusion::arrow::array::RecordBatch], cols: &[&str]) -> Vec<String> {
        use datafusion::arrow::util::display::array_value_to_string;
        let mut rows: Vec<String> = batches.iter().flat_map(|b| (0..b.num_rows()).map(move |r| cols.iter().map(|c| array_value_to_string(b.column_by_name(c).expect("a moved row's column"), r).unwrap()).collect::<Vec<_>>().join(","))).collect();
        rows.sort();
        rows
    }

    /// J8 piece 2, F2: what a step reads of an append table that commits (d, n] inserted into and deleted from
    /// (`rerun::moved_rows`): the row inserted as added, the row deleted as gone, in the table's SQL columns only.
    #[tokio::test]
    async fn moved_rows_of_an_append_table_are_its_inserts_and_deletes() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE a (v BIGINT, w VARCHAR)", "INSERT INTO a VALUES (1, 'x'), (2, 'y')"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let d = lake.visible();
            for sql in ["INSERT INTO a VALUES (3, 'z')", "DELETE FROM a WHERE v = 1"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let moved = crate::rerun::moved_rows(&lake, "a", d, lake.visible(), &crate::auth::Principal::node().scope).await.unwrap();
            assert_eq!(moved_text(&moved.added, &["v", "w"]), ["3,z"]);
            assert_eq!(moved_text(&moved.gone, &["v", "w"]), ["1,x"]);
            for b in moved.added.iter().chain(&moved.gone) {
                assert_eq!(b.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["v", "w"], "the table's SQL columns, nothing more");
            }
            marks.abort();
        })
        .await
    }

    /// J8 piece 2, F2 (risk 2): a step reads the rows commits (d, n] added exactly as of n. Once CHECKPOINT has purged a
    /// row added in (d, n] and deleted after n out of its file, the table's files with the log to n have lost it;
    /// `moved_rows` still reads it (`change` through `query::session_as_of`), and nothing gone.
    #[tokio::test]
    async fn moved_rows_reads_a_row_added_then_purged_since() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE a (v BIGINT)", "INSERT INTO a VALUES (1)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let d = lake.visible();
            run_sql(&app, &node, "INSERT INTO a VALUES (2)").await.unwrap();
            let n = lake.visible();
            app.tier_all(0).await.unwrap(); // (row 2 in a file)
            run_sql(&app, &node, "DELETE FROM a WHERE v = 2").await.unwrap();
            app.checkpoint().await.unwrap(); // (a tier round, then each changed table purged: `App::checkpoint`)
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("a")).await.unwrap().unwrap();
            assert!(meta.purged() > n, "CHECKPOINT purged a past {n}");
            let moved = crate::rerun::moved_rows(&lake, "a", d, n, &crate::auth::Principal::node().scope).await.unwrap();
            assert_eq!(moved_text(&moved.added, &["v"]), ["2"], "as of {n}: back from a$deleted");
            assert!(moved.gone.is_empty(), "nothing taken away in ({d}, {n}]");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2, F2 (risks 2 and 3): what a step reads of a keyed table whose commits (d, n] moved key 1 to another group
    /// and deleted key 2, read after a tier round: its rows of those keys as of d (gone: key 1's old row and key 2's) and
    /// as of n (added: key 1's new row). Key 3, untouched, is in neither.
    #[tokio::test]
    async fn moved_rows_of_a_keyed_table_are_its_keys_rows_then_and_now() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)", "INSERT INTO k VALUES (1, 'silver'), (2, 'gold'), (3, 'bronze')"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let d = lake.visible();
            for sql in ["UPDATE k SET tier = 'gold' WHERE c_id = 1", "DELETE FROM k WHERE c_id = 2"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let n = lake.visible();
            app.tier_all(0).await.unwrap(); // (its files past d: read as of d through its past, `past::keyed`)
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            assert!(crate::tier::keeps_past(&meta) && meta.rows_at > d, "k keeps its past, and a tier round moved its files past {d}");
            let moved = crate::rerun::moved_rows(&lake, "k", d, n, &crate::auth::Principal::node().scope).await.unwrap();
            assert_eq!(moved_text(&moved.gone, &["c_id", "tier"]), ["1,silver", "2,gold"], "as of {d}");
            assert_eq!(moved_text(&moved.added, &["c_id", "tier"]), ["1,gold"], "as of {n}");
            let none = crate::rerun::moved_rows(&lake, "k", n, n, &crate::auth::Principal::node().scope).await.unwrap();
            assert!(none.added.is_empty() && none.gone.is_empty(), "no commit in ({n}, {n}]: no key, no rows");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2, F2 (risk 12): a keyed table whose past was let go after d can't be read as of d. `moved_rows` refuses
    /// with 40001 (the run then works every key out, `or_whole`), never an empty change.
    #[tokio::test]
    async fn moved_rows_of_a_keyed_table_without_its_past_refuses() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in ["CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)", "INSERT INTO k VALUES (1, 'silver')"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let d = lake.visible();
            run_sql(&app, &node, "UPDATE k SET tier = 'gold' WHERE c_id = 1").await.unwrap();
            let n = lake.visible();
            app.tier_all(0).await.unwrap();
            // (its past let go after n, as a purge's `settle` does once its retention has passed)
            let mut m = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            m.past_from = Some((n + 1, crate::log::now_ms()));
            lake.cat.commit(vec![(crate::store::table_key("k"), crate::store::json(&m))], &[]).await.unwrap();
            assert!(!crate::past::as_of(&m, d) && m.rows_at > d, "k can't be read as of {d}, and its files moved past it");
            let e = crate::rerun::moved_rows(&lake, "k", d, n, &crate::auth::Principal::node().scope).await.err().expect("refused");
            assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2: view `name`, a GROUP BY over joins that moves at ticks, is kept by key as CREATE made it (P7): no full
    /// run, and the tables it joins followed.
    async fn by_key_over_joins(lake: &crate::store::Lake, name: &str) {
        let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
        let r = v.rerun.as_ref().expect("a view that runs its query again");
        assert!(r.full.is_none() && !r.joins.is_empty(), "{name} is kept by key over its joins: {}", r.reason);
    }

    /// J8 piece 2 (P5, F4 item 5): the tables a GROUP BY over joins kept by key follows (`rerun::joins`): each one it reads,
    /// as its shape reads them, a keyed one too. Refused (the view runs whole): a stored view among them (Q8), a table
    /// read twice, a keyed table with a ttl (F1 item 7), keys that cut none of its tables. A GROUP BY of one table, a keyed
    /// one too, joins none.
    #[tokio::test]
    async fn joins_lists_the_tables_a_group_by_over_joins_reads_or_refuses() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in [
                "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)",
                "CREATE TABLE c (c_id BIGINT, seg VARCHAR)",
                "CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)",
                "CREATE TABLE kt (c_id BIGINT PRIMARY KEY, ts TIMESTAMP)",
                "ALTER TABLE kt SET (ttl = 'ts:60')",
                "CREATE VIEW sv AS SELECT c_id, seg FROM c",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            // (`sql`'s plan as `views::made` plans it, then the tables it joins, or why not)
            let joins = |sql: &'static str, source: &'static str| {
                let (lake, scope) = (lake.clone(), node.scope.clone());
                async move {
                    let planned = crate::sys::planned(sql).unwrap();
                    let ctx = crate::query::session_for(&lake, &planned, "", None, &scope).await.unwrap();
                    let plan = crate::engine::sql(&ctx, &planned).await.unwrap().into_unoptimized_plan();
                    crate::rerun::joins(&lake, &plan, sql, source, &scope).await.map_err(|e| format!("{e:#}"))
                }
            };
            assert_eq!(joins("SELECT c.c_id, c.seg, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", "o").await.unwrap(), ["o", "c"]);
            assert_eq!(joins("SELECT c.seg, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.seg", "c").await.unwrap(), ["c", "o"]);
            assert_eq!(joins("SELECT k.tier, count(*) AS n FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier", "o").await.unwrap(), ["o", "k"], "a keyed table under a GROUP BY's join");
            for (sql, source, why) in [
                ("SELECT sv.seg, count(*) AS n FROM o JOIN sv ON o.c_id = sv.c_id GROUP BY sv.seg", "o", "stored view"),
                ("SELECT a.seg, count(*) AS n FROM c AS a JOIN c AS b ON a.c_id = b.c_id GROUP BY a.seg", "c", "twice"),
                ("SELECT kt.c_id, count(*) AS n FROM o JOIN kt ON o.c_id = kt.c_id GROUP BY kt.c_id", "o", "ttl"),
                ("SELECT o.amt + c.c_id AS x, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY o.amt + c.c_id", "o", "can be cut"),
            ] {
                let e = joins(sql, source).await.expect_err(sql);
                assert!(e.contains(why), "{sql}: {e}");
            }
            for (sql, source) in [("SELECT seg, count(*) AS n FROM c GROUP BY seg", "c"), ("SELECT tier, count(*) AS n FROM k GROUP BY tier", "k")] {
                assert_eq!(joins(sql, source).await.unwrap(), Vec::<String>::new(), "{sql}: one table");
            }
            marks.abort();
        })
        .await
    }

    /// J8 piece 2 (P5, Q7): a GROUP BY over joins worked out at a run's touched keys (`rerun::worked_out` with them) gives
    /// those groups' rows as its whole query does: an inner join's (group NULL too), a keyed table's (cut over its query),
    /// a LEFT JOIN's (a group with no row on the padded side; a NULL join key; a padded group), with each table its keys
    /// don't cut read whole. It reads exactly as of the run's commit: rows added since and tiered into files aren't in it.
    /// Each view, kept by key (`by_key_over_joins`), follows the tables it joins, its source first.
    #[tokio::test]
    async fn a_join_view_worked_out_at_its_keys_is_its_query_there_as_of_the_run() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in [
                "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)",
                "CREATE TABLE c (c_id BIGINT, seg VARCHAR)",
                "CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)",
                "INSERT INTO c VALUES (1, 'a'), (2, 'b'), (3, 'b'), (4, 'c'), (5, NULL)",
                "INSERT INTO k VALUES (1, 'gold'), (2, 'silver'), (3, 'bronze')",
                "INSERT INTO o VALUES (10, 1, 5), (11, 1, 7), (12, 2, 3), (13, 3, 4), (14, 3, 6), (15, 5, 2), (16, 9, 1), (17, NULL, 8)",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            run_sql(&app, &node, "INSERT INTO o VALUES (18, 2, 9)").await.unwrap(); // (a row in the log beside the files)
            // (each view: its name, query, columns, the tables it follows, and the keys a run works out, `__k0`, …)
            let views: [(&str, &str, &[&str], &[&str], &str); 5] = [
                ("vi", "SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", &["seg", "n", "s"], &["o", "c"], "SELECT column1 AS __k0 FROM (VALUES ('b'), (NULL))"),
                ("vi2", "SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", &["c_id", "seg", "n", "s"], &["o", "c"], "SELECT column1 AS __k0, column2 AS __k1 FROM (VALUES (1, 'a'), (5, NULL), (9, NULL))"),
                ("vk2", "SELECT k.c_id, k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.c_id, k.tier", &["c_id", "tier", "n", "s"], &["o", "k"], "SELECT column1 AS __k0, column2 AS __k1 FROM (VALUES (1, 'gold'), (3, 'bronze'))"),
                ("vl", "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5", &["c_id", "n"], &["c", "o"], "SELECT column1 AS __k0 FROM (VALUES (1), (4))"),
                ("vlo", "SELECT o.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o LEFT JOIN c ON o.c_id = c.c_id GROUP BY o.c_id, c.seg", &["c_id", "seg", "n", "s"], &["o", "c"], "SELECT column1 AS __k0, column2 AS __k1 FROM (VALUES (1, 'a'), (9, NULL), (NULL, NULL))"),
            ];
            for (name, query, _, follows, _) in views {
                run_sql(&app, &node, &format!("CREATE MATERIALIZED VIEW {name} SCHEDULE '1 day' AS {query}")).await.unwrap_or_else(|e| panic!("{name}: {e:#}"));
                by_key_over_joins(&lake, name).await;
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                assert_eq!(crate::rerun::follows(&v), follows, "{name}");
            }
            let n = lake.visible();
            let mut wants = vec![];
            for (name, _, cols, _, keys) in views {
                let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
                let keys = datafusion::prelude::SessionContext::new().sql(keys).await.unwrap().collect().await.unwrap();
                let at: Vec<String> = (0..keys[0].num_columns()).map(|i| format!("__k{i}")).collect();
                let picked = moved_text(&keys, &at.iter().map(String::as_str).collect::<Vec<_>>());
                let whole = moved_text(&crate::rerun::worked_out(&lake, &v, n, None).await.unwrap(), cols);
                let want: Vec<String> = whole.into_iter().filter(|r| picked.contains(&r.split(',').take(at.len()).collect::<Vec<_>>().join(","))).collect();
                assert!(!want.is_empty(), "{name}: its keys have groups");
                wants.push((name, v, keys, cols, want));
            }
            // (rows after n, tiered into files: a read of the files with the log cut at n would hold them)
            for sql in ["INSERT INTO o VALUES (19, 1, 100), (20, NULL, 1)", "INSERT INTO c VALUES (6, 'b')", "INSERT INTO o VALUES (21, 6, 50)"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("o")).await.unwrap().unwrap();
            assert!(meta.rows_at > n, "o's files moved past {n}");
            for (name, v, keys, cols, want) in wants {
                let got = moved_text(&crate::rerun::worked_out(&lake, &v, n, Some(&crate::rerun::scan(keys).unwrap())).await.unwrap(), cols);
                assert_eq!(got, want, "{name}: its groups at its keys, as of {n}");
            }
            marks.abort();
        })
        .await
    }

    /// View `name`'s last run's `done`: its producer's mark, by its job id (J5a).
    async fn done_of(lake: &crate::store::Lake, name: &str) -> u64 {
        let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
        lake.cat.get::<u64>(&crate::store::producer_key(&crate::rerun::producer(crate::views::job_id(name, &v)))).await.unwrap().unwrap()
    }

    /// How a run of view `name` as of now goes from its last run (`rerun::to_run`, as the REFRESH after it runs it): its
    /// work's kind, and why.
    async fn way_of(lake: &crate::store::Lake, name: &str) -> (&'static str, String) {
        use crate::rerun::Work;
        let v: crate::views::View = lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
        let done = done_of(lake, name).await;
        match crate::rerun::to_run(lake, name, &v, v.rerun.as_ref().unwrap(), Some(done), lake.visible(), false, false).await.unwrap() {
            None => ("none", String::new()),
            Some((Work::Keys(_), why)) => ("keys", why),
            Some((Work::Span(..), why)) => ("span", why),
            Some((Work::Every, why)) => ("every", why),
            Some((Work::Top(..), why)) => ("top", why),
        }
    }

    /// REFRESHes view `name`, then holds its rows (`cols`, in `by`'s order) to its query's as it now reads (`View::sql`).
    async fn refreshed_as_its_query(app: &crate::app::App, name: &str, cols: &str, by: &str, after: &str) {
        let node = crate::auth::Principal::node();
        run_sql(app, &node, &format!("REFRESH MATERIALIZED VIEW {name}")).await.unwrap_or_else(|e| panic!("{name}, after {after}: {e:#}"));
        let v: crate::views::View = app.lake.cat.get(&crate::views::view_key(name)).await.unwrap().unwrap();
        let got = run_sql(app, &node, &format!("SELECT {cols} FROM {name} ORDER BY {by}")).await.unwrap();
        let want = run_sql(app, &node, &format!("SELECT {cols} FROM ({}) ORDER BY {by}", v.sql)).await.unwrap();
        assert_eq!(got, want, "{name}, after {after}");
    }

    /// Do view `name`'s steps from `done` to `now` (`rerun::touched_joined`) touch every group whose rows changed: its
    /// rows as of `done` (`before`, as `moved_text` gives them in `cols`, the first `n` its keys) against those as of `now`?
    /// And worked out at those keys (`rerun::worked_out`), do its touched groups come out as a whole run gives them?
    /// Both asserted; and whether a group changed.
    #[allow(clippy::too_many_arguments)]
    async fn steps_hold(lake: &crate::store::Lake, name: &str, v: &crate::views::View, cols: &[&str], n: usize, before: &[String], done: u64, now: u64) -> bool {
        let scope = crate::auth::Principal::node().scope;
        let after = moved_text(&crate::rerun::worked_out(lake, v, now, None).await.unwrap(), cols);
        let key = |r: &String| r.split(',').take(n).collect::<Vec<_>>().join(",");
        let changed: std::collections::BTreeSet<String> = before.iter().filter(|r| !after.contains(r)).chain(after.iter().filter(|r| !before.contains(r))).map(key).collect();
        let touched = crate::rerun::touched_joined(lake, v, done, now, &scope).await.unwrap().expect("a step the join rule takes");
        let at: Vec<String> = (0..n).map(|i| format!("__k{i}")).collect();
        let keys: std::collections::BTreeSet<String> = moved_text(&touched, &at.iter().map(String::as_str).collect::<Vec<_>>()).into_iter().collect();
        assert!(changed.is_subset(&keys), "{name}: the tick changed {changed:?}, its steps touched {keys:?}");
        if !touched.is_empty() {
            let got = moved_text(&crate::rerun::worked_out(lake, v, now, Some(&crate::rerun::scan(touched).unwrap())).await.unwrap(), cols);
            let want: Vec<String> = after.iter().filter(|&r| keys.contains(&key(r))).cloned().collect();
            assert_eq!(got, want, "{name}: its touched groups worked out as a whole run gives them");
        }
        !changed.is_empty()
    }

    /// J8 piece 2 (P5): GROUP BYs over an inner join, a keyed table's join and LEFT JOINs (either side preserved), kept by
    /// key (`by_key_over_joins`), hold their queries' rows after each of ten ticks of random commits to every table: rows
    /// in and out, a row's join key moved (to NULL, or to no row's), a group's key moved, a keyed row replaced or deleted,
    /// and a tier round every third tick (keys read from files and from the log alike).
    /// Wherever a tick's pick read its change (from its keys, or whole by what it reads), its steps touch every group the
    /// tick changed, and their work-out is a whole run's (`steps_hold`), at least once each.
    #[tokio::test]
    async fn join_views_kept_by_key_hold_their_queries_over_random_commits() {
        fn next(x: &mut u64) -> u64 {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
            *x
        }
        // (each view: its name, columns, query and order)
        const VIEWS: [(&str, &str, &str, &str); 5] = [
            ("ji", "seg, n, s", "SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", "seg"),
            ("ji2", "c_id, seg, n, s", "SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", "c_id, seg"),
            ("jk", "tier, n, s", "SELECT k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier", "tier"),
            ("jl", "c_id, n, s", "SELECT c.c_id, count(o.o_id) AS n, sum(o.amt) AS s FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id", "c_id"),
            ("jl2", "c_id, seg, n, s", "SELECT o.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o LEFT JOIN c ON o.c_id = c.c_id GROUP BY o.c_id, c.seg", "c_id, seg"),
        ];
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let view = |name: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap() }
            };
            for sql in [
                "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)",
                "CREATE TABLE c (c_id BIGINT, seg VARCHAR)",
                "CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)",
                "INSERT INTO c SELECT value AS c_id, CASE value % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE NULL END AS seg FROM range(1, 9)",
                "INSERT INTO k SELECT value AS c_id, CASE value % 2 WHEN 0 THEN 'gold' ELSE 'silver' END AS tier FROM range(1, 9)",
                "INSERT INTO o SELECT value AS o_id, CASE WHEN value % 10 = 0 THEN NULL ELSE value % 10 END AS c_id, value % 7 AS amt FROM range(1, 41)",
            ] {
                run(sql.into()).await;
            }
            for (name, cols, query, by) in VIEWS {
                run(format!("CREATE MATERIALIZED VIEW {name} SCHEDULE '1 day' AS {query}")).await;
                by_key_over_joins(&lake, name).await;
                refreshed_as_its_query(&app, name, cols, by, "made").await;
            }
            let (mut x, mut o_id) = (0x2545_f491_4f6c_dd1d_u64, 40_u64);
            let mut stepped = std::collections::BTreeMap::<&str, usize>::new();
            let seg = |r: u64| ["'a'", "'b'", "'c'", "NULL"][(r % 4) as usize];
            let id = |r: u64| match r % 10 {
                0 => "NULL".to_string(),
                i => i.to_string(), // (9: no c or k row has it, until one is moved there)
            };
            for tick in 0..10 {
                // (each view's rows as of its last run, before the tick's commits: its steps are held to them)
                let mut before = vec![];
                for (name, cols, ..) in VIEWS {
                    let cols: Vec<&str> = cols.split(", ").collect();
                    before.push(moved_text(&crate::rerun::worked_out(&lake, &view(name).await, lake.visible(), None).await.unwrap(), &cols));
                }
                for _ in 0..3 {
                    let r = next(&mut x);
                    let (a, b) = (r >> 8, r >> 24);
                    let sql = match r % 10 {
                        0 | 1 => {
                            o_id += 1;
                            format!("INSERT INTO o VALUES ({o_id}, {}, {})", id(a), b % 7)
                        }
                        2 => format!("DELETE FROM o WHERE o_id = {}", 1 + a % o_id),
                        3 => format!("UPDATE o SET c_id = {} WHERE o_id = {}", id(a), 1 + b % o_id),
                        4 => format!("UPDATE c SET seg = {} WHERE c_id = {}", seg(a), 1 + b % 9),
                        5 => format!("UPDATE c SET c_id = {} WHERE c_id = {}", id(a), 1 + b % 9),
                        6 => format!("DELETE FROM c WHERE c_id = {}", 1 + a % 9),
                        7 => format!("INSERT INTO c VALUES ({}, {})", id(a), seg(b)),
                        8 => format!("INSERT OR REPLACE INTO k VALUES ({}, {})", 1 + a % 9, ["'gold'", "'silver'", "NULL"][(b % 3) as usize]), // (k is keyed: a plain INSERT of a key it holds is refused, 23505)
                        _ => format!("DELETE FROM k WHERE c_id = {}", 1 + a % 9),
                    };
                    run(sql).await;
                }
                if tick % 3 == 2 {
                    app.tier_all(0).await.unwrap();
                }
                for ((name, cols, _, by), before) in VIEWS.into_iter().zip(before) {
                    let (kind, why) = way_of(&lake, name).await;
                    assert!(["keys", "every", "none"].contains(&kind), "{name}, tick {tick}: {kind} ({why})");
                    // (from its keys, or whole by what it reads: either way its pick read the change, and its steps read it
                    // exactly)
                    if kind == "keys" || why.contains("most of what it reads") {
                        let (n, at) = (by.split(", ").count(), cols.split(", ").collect::<Vec<_>>());
                        let done = done_of(&lake, name).await;
                        *stepped.entry(name).or_default() += steps_hold(&lake, name, &view(name).await, &at, n, &before, done, lake.visible()).await as usize;
                    }
                    refreshed_as_its_query(&app, name, cols, by, &format!("tick {tick}")).await;
                }
            }
            for (name, ..) in VIEWS {
                assert!(stepped.get(name).is_some_and(|n| *n > 0), "{name}'s steps were held to a tick that changed it: {stepped:?}");
            }
            marks.abort();
        })
        .await
    }

    /// J8 piece 2 (P5): for each of P0's views (`a_join_views_tick_misses_no_step`'s: those whose keys cut every table they
    /// read, and those that read one whole), the keys a tick's steps touch (`rerun::touched_joined`), read after a tier
    /// round and a purge, hold every group whose rows the tick changed: each end is read exactly (F1). Worked out at those
    /// keys (`rerun::worked_out`), the view gives their groups' rows as a whole run does.
    #[tokio::test]
    async fn a_ticks_steps_touch_every_group_it_changed() {
        // (each view: its name, query, columns, and how many of them are its keys)
        const VIEWS: [(&str, &str, &[&str], usize); 6] = [
            ("vi", "SELECT c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg", &["seg", "n", "s"], 1),
            ("vi2", "SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg", &["c_id", "seg", "n", "s"], 2),
            ("vk", "SELECT k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier", &["tier", "n", "s"], 1),
            ("vk2", "SELECT k.c_id, k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.c_id, k.tier", &["c_id", "tier", "n", "s"], 2),
            ("vl", "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) < 5", &["c_id", "n"], 1),
            ("vl2", "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON o.c_id = c.c_id GROUP BY c.c_id HAVING count(o.o_id) >= 2", &["c_id", "n"], 1),
        ];
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let view = |name: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap() }
            };
            for sql in [
                "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)",
                "CREATE TABLE c (c_id BIGINT, seg VARCHAR)",
                "CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)",
                // (20 customers in five segments: c3 in 'b', with c8, c13 and c18; c5 in 'a')
                "INSERT INTO c SELECT value AS c_id, CASE value % 5 WHEN 0 THEN 'a' WHEN 1 THEN 'c' WHEN 2 THEN 'd' WHEN 3 THEN 'b' ELSE 'e' END AS seg FROM range(1, 21)",
                // (their tiers: c2 and c5 'silver', c3 'bronze')
                "INSERT INTO k SELECT value AS c_id, CASE value % 3 WHEN 0 THEN 'bronze' WHEN 1 THEN 'gold' ELSE 'silver' END AS tier FROM range(1, 21)",
                // (100 orders, five a customer: c4's and c5's go to c6, so c4 has none)
                "INSERT INTO o SELECT value AS o_id, CASE WHEN value % 20 + 1 IN (4, 5) THEN 6 ELSE value % 20 + 1 END AS c_id, value % 97 + 1 AS amt FROM range(1, 101)",
                // (c5: two orders)
                "INSERT INTO o VALUES (1001, 5, 10), (1002, 5, 20)",
            ] {
                run(sql.into()).await;
            }
            app.tier_all(0).await.unwrap();
            for (name, query, ..) in VIEWS {
                run(format!("CREATE MATERIALIZED VIEW {name} SCHEDULE '1 day' AS {query}")).await;
                by_key_over_joins(&lake, name).await;
            }
            let done = lake.visible();
            let mut before = vec![];
            for (name, _, cols, _) in VIEWS {
                before.push(moved_text(&crate::rerun::worked_out(&lake, &view(name).await, done, None).await.unwrap(), cols));
            }
            for sql in [
                // ('g': c21 and its two orders meet only as they are now)
                "INSERT INTO c VALUES (21, 'g')",
                "INSERT INTO o VALUES (1003, 21, 7), (1004, 21, 8)",
                // ('b': c3 and its orders meet only as they were)
                "DELETE FROM o WHERE c_id = 3",
                "DELETE FROM c WHERE c_id = 3",
                // ('silver': k2's replaced row)
                "UPDATE k SET tier = 'gold' WHERE c_id = 2",
                // (vl: c4, with no orders, goes)
                "DELETE FROM c WHERE c_id = 4",
                // (vl and vl2: c5's two orders down to one)
                "DELETE FROM o WHERE o_id = 1001",
            ] {
                run(sql.into()).await;
            }
            app.tier_all(0).await.unwrap();
            app.checkpoint().await.unwrap(); // (the deleted rows purged out of their files: only a read as of `done` finds 'b')
            for t in ["c", "o"] {
                let m = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap();
                assert!(m.rows_at > done && m.purged() > done, "{t}: its files moved past {done}, and its deleted rows were purged");
            }
            let now = lake.visible();
            for ((name, _, cols, n), before) in VIEWS.into_iter().zip(before) {
                assert!(steps_hold(&lake, name, &view(name).await, cols, n, &before, done, now).await, "{name}: the tick changed a group");
            }
            marks.abort();
        })
        .await
    }

    /// J8 piece 2 (P6): what a read of a table kept to a span of a column reads (`rerun::overlapping`), from its records:
    /// the rows of the files whose bounds meet the span, and its log's rows, which no bound rules out; all of it with no
    /// span, or one on a column it hasn't; a keyed table's all, its past too. A span of another integer type is cast.
    #[tokio::test]
    async fn a_span_reads_the_files_whose_ranges_meet_it() {
        use crate::rerun::Near;
        use datafusion::common::ScalarValue;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            run("CREATE TABLE o (o_id BIGINT, c_id BIGINT)".into()).await;
            // (four files of 100 rows: customers 1-50, 51-100, 101-150, 151-200; then three rows in the log)
            for lo in [1, 51, 101, 151] {
                run(format!("INSERT INTO o SELECT value AS o_id, {lo} + value % 50 AS c_id FROM range(0, 100)")).await;
                app.tier_all(0).await.unwrap();
            }
            run("INSERT INTO o VALUES (1001, 7), (1002, 7), (1003, 400)".into()).await;
            let m = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("o")).await.unwrap().unwrap();
            assert_eq!(m.files.len(), 4, "a file a band");
            let held = crate::rerun::held(&lake, &["o"], lake.visible()).await.unwrap()[0];
            assert_eq!((held.filed, held.rest, held.past, held.keyed), (400, 3, 0, false));
            let near = |column: &str, lo: ScalarValue, hi: ScalarValue| vec![Near { column: column.into(), lo, hi }];
            let int = |n: i64| ScalarValue::Int64(Some(n));
            for (said, n, want) in [
                ("no span: all of it", vec![], 403),
                ("one file, and the log", near("c_id", int(7), int(7)), 103),
                ("two files meet it", near("c_id", int(40), int(60)), 203),
                ("none: the log alone", near("c_id", int(300), int(500)), 3),
                ("a column it hasn't: all of it", near("nothing", int(7), int(7)), 403),
                ("an INT span, cast", near("c_id", ScalarValue::Int32(Some(7)), ScalarValue::Int32(Some(7))), 103),
            ] {
                assert_eq!(crate::rerun::overlapping(&lake, "o", &held, &n).await.unwrap(), want, "{said}");
            }
            run("CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)".into()).await;
            run("INSERT INTO k SELECT value AS c_id, 'gold' AS tier FROM range(1, 51)".into()).await;
            app.tier_all(0).await.unwrap();
            let k = crate::rerun::held(&lake, &["k"], lake.visible()).await.unwrap()[0];
            assert!(k.keyed && k.filed + k.rest == 50, "{k:?}");
            assert_eq!(crate::rerun::overlapping(&lake, "k", &k, &near("c_id", int(7), int(7))).await.unwrap(), 50 + k.past, "keyed: all of it");
            marks.abort();
        })
        .await
    }

    /// 12-10 audit M5: a view deciding by now() (`WHERE ts > now() - INTERVAL '1 day'`) whose timed run finds no row crossed
    /// its bound since its last run skips it (`rerun::ages_out`): a file whose bounds meet the span from the run's now() to
    /// the present, or a row in the log, runs it.
    #[tokio::test]
    async fn a_now_view_skips_a_timed_run_no_row_aged_through() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            run("CREATE TABLE ev (id BIGINT, ts TIMESTAMP)".into()).await;
            for (id, ts) in [(1, "2020-01-01 00:00:00"), (2, "2020-06-01 00:00:00")] {
                run(format!("INSERT INTO ev VALUES ({id}, '{ts}')")).await;
                app.tier_all(0).await.unwrap(); // (a file each: each file's bounds are its one row's)
            }
            run("CREATE MATERIALIZED VIEW recent AS SELECT count(*) AS n, median(id) AS m FROM ev WHERE ts > now() - INTERVAL '1 day'".into()).await;
            let v = lake.cat.get::<crate::views::View>(&crate::views::view_key("recent")).await.unwrap().unwrap();
            assert!(v.rerun.as_ref().and_then(|r| r.full.as_ref()).is_some_and(|f| f.timed), "run whole and timed: {:?}", v.rerun);
            let ms = |d: &str| chrono::DateTime::parse_from_rfc3339(&format!("{d}T00:00:00Z")).unwrap().timestamp_millis() as u64;
            let ages = |ran: &str, now: &str| crate::rerun::ages_out(&lake, &v, lake.visible(), ms(ran), ms(now));
            assert!(!ages("2020-03-01", "2020-03-05").await.unwrap(), "02-29..03-04 meets neither file");
            assert!(ages("2020-05-30", "2020-06-05").await.unwrap(), "06-01 lies in 05-29..06-04");
            run("INSERT INTO ev VALUES (3, '2020-03-02 00:00:00')".into()).await;
            assert!(ages("2020-03-01", "2020-03-05").await.unwrap(), "a row in the log, or in a file that meets the span");
            marks.abort();
        })
        .await
    }

    /// J8 piece 2 (P6): a run of a GROUP BY over joins kept by key weighs what its steps and its work-out read (F5,
    /// `rerun::by_steps`), from c's and o's records: four files each, one a band of 50 customers. An order for c8: jb's
    /// step reads band 1 of c, its work-out band 1 of c and of o and o's log (1 + 50 + 50 + 101 rows, against 701 whole),
    /// so it runs from its keys; jbl, whose o a LEFT JOIN pads, counts its step five times and o whole four more times
    /// (`join_delta` reads o as it was and as it is), 2,456 rows, so it runs whole. Orders for c8 and c190: jb's change
    /// meets every band, and it runs whole. Each holds its query's rows after each. jb's step reads one of c's files, as
    /// counted; after a run from its keys a tenth slower than its last whole one (at least 50 ms), it runs whole for eight
    /// runs.
    #[tokio::test]
    async fn a_join_views_pick_reads_the_files_its_change_meets() {
        const VIEWS: [(&str, &str, &str); 2] = [("jb", "c_id, seg, n, s", "c_id, seg"), ("jbl", "c_id, n", "c_id")];
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let view = |name: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap() }
            };
            run("CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)".into()).await;
            run("CREATE TABLE c (c_id BIGINT, seg VARCHAR)".into()).await;
            // (four bands of 50 customers, a file of each table a band: the band's even customers four orders each)
            for (b, lo) in [1_u64, 51, 101, 151].into_iter().enumerate() {
                run(format!("INSERT INTO c SELECT value AS c_id, CASE value % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END AS seg FROM range({lo}, {})", lo + 50)).await;
                run(format!("INSERT INTO o SELECT {} + value AS o_id, {} + value % 25 * 2 AS c_id, value % 7 AS amt FROM range(0, 100)", 1000 * b, lo + 1)).await;
                app.tier_all(0).await.unwrap();
            }
            for t in ["c", "o"] {
                let m = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap();
                assert_eq!(m.files.len(), 4, "{t}: a file a band");
            }
            for (name, query) in [
                ("jb", "SELECT c.c_id, c.seg, count(*) AS n, sum(o.amt) AS s FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.c_id, c.seg"),
                ("jbl", "SELECT c.c_id, count(o.o_id) AS n FROM c LEFT JOIN o ON c.c_id = o.c_id GROUP BY c.c_id"),
            ] {
                run(format!("CREATE MATERIALIZED VIEW {name} SCHEDULE '1 day' AS {query}")).await;
                by_key_over_joins(&lake, name).await;
            }
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "made").await;
            }
            // (1: an order for c8, in band 1)
            run("INSERT INTO o VALUES (9001, 8, 3)".into()).await;
            let (kind, why) = way_of(&lake, "jb").await;
            assert!(kind == "keys" && why.contains("at least 202 rows read"), "jb: {kind} ({why})");
            // (its step reads c at band 1 alone, as counted: one of c's four files (`rerun::bounded`))
            let scanned = || lake.node.metrics.files_scanned.load(std::sync::atomic::Ordering::Relaxed);
            let before = scanned();
            crate::rerun::touched_joined(&lake, &view("jb").await, done_of(&lake, "jb").await, lake.visible(), &node.scope).await.unwrap().expect("a step the join rule takes");
            assert_eq!(scanned() - before, 1, "jb's step read one file of c");
            // (F5 item 4b, Q10: its last run here from its keys a tenth slower than its last whole one, at least 50 ms, sends it whole, for
            // eight whole runs)
            let r = view("jb").await.rerun.expect("kept by key");
            let (ms, every, keys) = (std::time::Duration::from_millis, crate::rerun::Work::Every, crate::rerun::Work::Keys(vec![]));
            crate::rerun::timing(&lake, "jb", &r, &every, ms(100));
            crate::rerun::timing(&lake, "jb", &r, &keys, ms(140));
            assert_eq!(way_of(&lake, "jb").await.0, "keys", "40 ms slower: under the 50 ms floor");
            crate::rerun::timing(&lake, "jb", &r, &keys, ms(160));
            let (kind, why) = way_of(&lake, "jb").await;
            assert!(kind == "every" && why.contains("took 160 ms here, its last whole run 100 ms"), "jb: {kind} ({why})");
            for _ in 0..7 {
                crate::rerun::timing(&lake, "jb", &r, &every, ms(100));
            }
            assert_eq!(way_of(&lake, "jb").await.0, "every", "seven whole runs since");
            crate::rerun::timing(&lake, "jb", &r, &every, ms(100));
            assert_eq!(way_of(&lake, "jb").await.0, "keys", "eight: from its keys again");
            // (past the floor the slack is a tenth of the whole run)
            crate::rerun::timing(&lake, "jb", &r, &every, ms(2000));
            crate::rerun::timing(&lake, "jb", &r, &keys, ms(2150));
            assert_eq!(way_of(&lake, "jb").await.0, "keys", "150 ms over 2 s: under a tenth");
            crate::rerun::timing(&lake, "jb", &r, &keys, ms(2250));
            assert_eq!(way_of(&lake, "jb").await.0, "every", "250 ms over 2 s: past a tenth");
            crate::rerun::forget_timings(&lake, "jbl"); // (its rules decide, not a busy runner's clock: the weighing gate would answer first)
            let (kind, why) = way_of(&lake, "jbl").await;
            assert!(kind == "every" && why.contains("from the change, at least 2456"), "jbl, its o padded: {kind} ({why})");
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "an order for c8").await;
            }
            // (2: orders for c8 and c190: the change meets every band of c and of o, 805 rows against about 704 whole)
            run("INSERT INTO o VALUES (9002, 8, 1), (9003, 190, 2)".into()).await;
            let (kind, why) = way_of(&lake, "jb").await;
            assert!(kind == "every" && why.contains("run whole"), "jb: {kind} ({why})");
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "orders for c8 and c190").await;
            }
            marks.abort();
        })
        .await
    }

    /// J8 piece 2 (P5): a GROUP BY over joins kept by key runs from its steps' keys alone: a row in group (a, 5) touches it,
    /// not (a, 7) nor (b, 5). It works every key out, saying why, where its steps can't read its change exactly:
    /// - a keyed table it joins, its past let go since its last run (its steps, asked, refuse with 40001);
    /// - another engine's commit that took a file of a table it joins out (F1 item 6);
    /// - a rename of a table it joins (`Rerun::renamed`), after which it follows the new name and runs by key again.
    /// A column added to a table it joins leaves its rows right. After each tick each view holds its query's rows.
    #[tokio::test]
    async fn a_join_view_runs_from_its_steps_or_whole_where_they_cant_read_its_change() {
        // (each view: its name, columns and order)
        const VIEWS: [(&str, &str, &str); 2] = [("jv", "seg, amt, n", "seg, amt"), ("jk", "tier, n, s", "tier")];
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")) }
            };
            let view = |name: &'static str| {
                let lake = lake.clone();
                async move { lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap() }
            };
            for sql in [
                "CREATE TABLE o (o_id BIGINT, c_id BIGINT, amt BIGINT)",
                "CREATE TABLE c (c_id BIGINT, seg VARCHAR)",
                "CREATE TABLE k (c_id BIGINT PRIMARY KEY, tier VARCHAR)",
                "INSERT INTO c VALUES (1, 'a'), (2, 'b')",
                "INSERT INTO k VALUES (1, 'gold'), (2, 'silver')",
                "INSERT INTO o VALUES (10, 1, 5), (11, 1, 7), (12, 2, 5)",
                // (twenty orders more, so a tick's few rows are read from the change: `rules_of_change::pick`)
                "INSERT INTO o SELECT value + 100 AS o_id, value % 2 + 1 AS c_id, value % 3 AS amt FROM range(1, 21)",
                "CREATE MATERIALIZED VIEW jv SCHEDULE '1 day' AS SELECT c.seg, o.amt, count(*) AS n FROM o JOIN c ON o.c_id = c.c_id GROUP BY c.seg, o.amt",
                "CREATE MATERIALIZED VIEW jk SCHEDULE '1 day' AS SELECT k.tier, count(*) AS n, sum(o.amt) AS s FROM o JOIN k ON o.c_id = k.c_id GROUP BY k.tier",
            ] {
                run(sql).await;
            }
            for (name, cols, by) in VIEWS {
                by_key_over_joins(&lake, name).await;
                refreshed_as_its_query(&app, name, cols, by, "made").await;
            }
            // (1: a row in group (a, 5): its steps touch that group alone)
            run("INSERT INTO o VALUES (13, 1, 5)").await;
            let v = view("jv").await;
            match crate::rerun::to_run(&lake, "jv", &v, v.rerun.as_ref().unwrap(), Some(done_of(&lake, "jv").await), lake.visible(), false, false).await.unwrap() {
                Some((crate::rerun::Work::Keys(keys), _)) => assert_eq!(moved_text(&keys, &["__k0", "__k1"]), ["a,5"], "(a, 7) and (b, 5) untouched"),
                _ => panic!("jv runs from its steps' keys"),
            }
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "a row in (a, 5)").await;
            }
            // (2: k's row replaced and tiered, then its past let go since jk's last run, as a purge's `settle` does once its
            // retention has passed: whole; its steps, asked, refuse (40001), never an empty change)
            let done = done_of(&lake, "jk").await;
            run("UPDATE k SET tier = 'gold' WHERE c_id = 2").await;
            let n = lake.visible();
            app.tier_all(0).await.unwrap();
            let mut m = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            m.past_from = Some((n + 1, crate::log::now_ms()));
            lake.cat.commit(vec![(crate::store::table_key("k"), crate::store::json(&m))], &[]).await.unwrap();
            let (kind, why) = way_of(&lake, "jk").await;
            assert_eq!(kind, "every", "jk: {why}");
            let e = crate::rerun::touched_joined(&lake, &view("jk").await, done, n, &node.scope).await.err().expect("refused");
            assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "k's past let go").await;
            }
            // (3: another engine's commit takes a file of c out: its rows go to no `$deleted`, so a step's read of c as of
            // jv's last run lacks them (F1 item 6): whole)
            run("INSERT INTO c VALUES (3, 'a')").await;
            app.tier_all(0).await.unwrap();
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "c tiered").await;
            }
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("c")).await.unwrap().unwrap();
            let path = meta.files.first().expect("c's rows in a file").path.clone();
            let out = crate::adopt::FileCommit { table: "c".into(), job: "another-engine-c".into(), removed: vec![path], ..Default::default() };
            {
                let _held = app.lock.lock().await; // (a file commit is the leader's, under the lake's lock, as `App::record_files` takes it)
                crate::adopt::file(&lake, app.seq.as_ref().expect("the leader's sequencer"), &[out]).await.unwrap();
            }
            crate::rerun::forget_timings(&lake, "jv"); // (its rules decide, not a busy runner's clock: the weighing gate would answer first)
            let (kind, why) = way_of(&lake, "jv").await;
            // (or P8's early gate, timing's: its weighing would cost more than half a whole run, so whole either way)
            assert!(kind == "every" && (why.contains("another engine's commit") || why.contains("its last weighing")), "jv: {kind} ({why})");
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "another engine's commit").await;
            }
            // (4: a column added to c, then rows in)
            for sql in ["ALTER TABLE c ADD COLUMN x BIGINT", "INSERT INTO c VALUES (4, 'b', 1)", "INSERT INTO o VALUES (14, 4, 7)"] {
                run(sql).await;
            }
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "a column added to c").await;
            }
            // (5: c renamed with a change jv hasn't run: that change is under the old name, so jv's next run works every key
            // out (`ran_before`); it follows c2 from then on, by key)
            run("INSERT INTO c VALUES (5, 'c', NULL)").await;
            run("ALTER TABLE c RENAME TO c2").await;
            crate::rerun::forget_timings(&lake, "jv"); // (its rules decide, not a busy runner's clock: the weighing gate would answer first)
            let (kind, why) = way_of(&lake, "jv").await;
            assert!(kind == "every" && why.contains("rename"), "jv: {kind} ({why})");
            assert_eq!(crate::rerun::follows(&view("jv").await), ["o", "c2"]);
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "c renamed").await;
            }
            run("INSERT INTO o VALUES (15, 4, 7)").await;
            let (kind, why) = way_of(&lake, "jv").await;
            // (from its steps' keys, or whole where its pick counts more read so (P6), or where its last run from its keys took
            // longer here than a whole one (P6's measured guard: a busy CI runner's 70 ms against 13), or its weighing would
            // cost more than the run it could save (P8): either way its steps read c2 now)
            let whole = ["most of what it reads", "its last run from its steps' keys", "its last weighing"];
            assert!(kind == "keys" || whole.iter().any(|w| why.contains(w)), "jv after the rename: {kind} ({why})");
            let touched = crate::rerun::touched_joined(&lake, &view("jv").await, done_of(&lake, "jv").await, lake.visible(), &node.scope).await.unwrap().expect("a step the join rule takes");
            assert_eq!(moved_text(&touched, &["__k0", "__k1"]), ["b,7"], "jv's step read c2's row for c4");
            for (name, cols, by) in VIEWS {
                refreshed_as_its_query(&app, name, cols, by, "a row in after the rename").await;
            }
            marks.abort();
        })
        .await
    }

    /// I2's keyed past, PR C (his pick 11-29: exact to the statement): a keyed table that keeps its past is read as it
    /// was at every commit since it began to, through folds, merges, two changes to a key in one round, deletes and a key
    /// that comes back, as of a version and as of a time. Before its past was whole it is refused, and RESTORE takes it
    /// back to a commit, by key.
    #[tokio::test]
    async fn a_keyed_table_is_read_as_it_was_at_every_commit() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        use std::collections::BTreeMap;
        crate::auth::as_node(async {
            let url = format!("memory://keyed-at-{}", uuid::Uuid::new_v4().simple());
            let node = super::native_with(true, crate::settings::Values::now().with("PONDRA_KEYED_PAST", "1"), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
            let node = crate::auth::Principal::node();
            crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"], ["v", "Int64"], ["_deleted", "Boolean"]], "key": ["id"]}"#).await.unwrap();
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move {
                    crate::write::on_node(app, crate::write::parse(&sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await; // (each commit its own millisecond: AT TIMESTAMP below)
                }
            };
            let query = |sql: String| {
                let (app, scope) = (&app, node.scope.clone());
                async move { app.query_front(&crate::routines::expand_front(&app.lake, &sql, &scope).await?, &[], Some("0"), &scope).await }
            };
            let rows = |sql: String| {
                let query = &query;
                async move {
                    let b = query(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    b.iter().flat_map(|b| (0..b.num_rows()).map(|i| (b.column(0).as_primitive::<Int64Type>().value(i), b.column(1).as_primitive::<Int64Type>().value(i))).collect::<Vec<_>>()).collect::<BTreeMap<i64, i64>>()
                }
            };
            let (mut model, mut seen) = (BTreeMap::new(), vec![]);
            run("INSERT INTO k (id, v) VALUES (1, 10), (2, 20), (3, 30)".into()).await;
            model.extend([(1, 10), (2, 20), (3, 30)]);
            app.tier_all(0).await.unwrap(); // (its first round: its past is kept from here on)
            seen.push((lake.visible(), model.clone()));
            for round in 0..12i64 {
                run(format!("UPDATE k SET v = {} WHERE id = 1", 100 + round)).await;
                model.insert(1, 100 + round);
                seen.push((lake.visible(), model.clone()));
                if round % 3 == 0 {
                    run(format!("UPDATE k SET v = {} WHERE id = 1", 200 + round)).await; // (twice in a round)
                    model.insert(1, 200 + round);
                    seen.push((lake.visible(), model.clone()));
                }
                if round == 4 {
                    run("DELETE FROM k WHERE id = 2".into()).await;
                    model.remove(&2);
                    seen.push((lake.visible(), model.clone()));
                }
                if round == 7 {
                    run("INSERT INTO k (id, v) VALUES (2, 77), (4, 40)".into()).await; // (2 comes back)
                    model.extend([(2, 77), (4, 40)]);
                    seen.push((lake.visible(), model.clone()));
                }
                if round == 9 {
                    run("DELETE FROM k WHERE id = 3".into()).await;
                    model.remove(&3);
                    seen.push((lake.visible(), model.clone()));
                }
                app.tier_all(0).await.unwrap();
            }
            run("UPDATE k SET v = 999 WHERE id = 4".into()).await; // (one in the log, not yet folded)
            model.insert(4, 999);
            seen.push((lake.visible(), model.clone()));
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            assert!(!meta.versions.is_empty() && meta.files.len() < 13, "it has a history, and a merge ran: {} files", meta.files.len());
            for (v, want) in &seen {
                assert_eq!(&rows(format!("SELECT id, v FROM k AT (VERSION => {v}) ORDER BY id")).await, want, "as of version {v}");
            }
            // (as of a time: the newest change by then, and so the table as it was from it until the next)
            for (v, want) in seen.iter().step_by(5) {
                let b = query(format!("SELECT max(_updated_at) FROM k AT (VERSION => {v})")).await.unwrap();
                let us = b[0].column(0).as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().value(0);
                assert_eq!(&rows(format!("SELECT id, v FROM k AT (TIMESTAMP => to_timestamp_micros({us})) ORDER BY id")).await, want, "as of the time of version {v}");
            }
            let b = query(format!("SELECT _version, _row_id FROM k AT (VERSION => {}) WHERE id = 1", seen[3].0)).await.unwrap();
            assert_eq!(b[0].num_rows(), 1, "with its system columns");
            // (its past whole only from a later commit, as once its history's oldest versions went: refused before it)
            let (first, (last, _)) = (seen[0].0, seen.last().unwrap());
            let mut m = meta.clone();
            m.past_from = Some((seen[2].0, 0));
            lake.cat.commit(vec![(crate::store::table_key("k"), crate::store::json(&m))], &[]).await.unwrap();
            let e = query(format!("SELECT * FROM k AT (VERSION => {first})")).await.unwrap_err();
            assert!(format!("{e:#}").contains("its past is kept from version"), "{e:#}");
            assert_eq!(rows(format!("SELECT id, v FROM k AT (VERSION => {}) ORDER BY id", seen[2].0)).await, seen[2].1);
            // (RESTORE: back to the commit before key 2 was deleted, by key)
            let (at, want) = seen.iter().find(|(_, m)| m.get(&2) == Some(&20) && m.get(&1).is_some_and(|v| *v >= 104)).unwrap().clone();
            let who = crate::routines::Who::signed(crate::auth::Principal::node(), crate::auth::Role::Admin, false);
            let req = crate::routines::Request { sql: format!("RESTORE TABLE k TO VERSION AS OF {at}"), ..Default::default() };
            crate::statement::run_rows(&app, req, crate::statement::How::NONE, who).await.unwrap_or_else(|e| panic!("RESTORE: {e:#}"));
            assert_eq!(rows("SELECT id, v FROM k ORDER BY id".into()).await, want, "restored to version {at}");
            assert_eq!(rows(format!("SELECT id, v FROM k AT (VERSION => {last}) ORDER BY id")).await, model, "and its past before the restore stays");
        })
        .await
    }

    /// G1: a keyed table keeping its past merges outside the lake's lock as every table does (`tier::maintain`, R1b), its
    /// history with it. Read as of any version before the merge, it answers the same once the merge is swapped in beside a
    /// fold that landed meanwhile (the versions the merge let go are in its history); a merge whose files changed meanwhile
    /// (a compaction under the lock, as CHECKPOINT's) is let go, its files and its history deleted, the table as that left
    /// it. (Run under the lock, the merge would wait for the commit holding it here, and never run.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_keyed_tables_merge_beside_the_writes_keeps_its_past() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        use futures::TryStreamExt;
        use std::collections::BTreeMap;
        use std::sync::atomic::Ordering::Relaxed;
        crate::auth::as_node(async {
            let url = format!("memory://keyed-beside-{}", uuid::Uuid::new_v4().simple());
            let node = super::native_with(true, crate::settings::Values::now().with("PONDRA_KEYED_PAST", "1"), None, &Default::default());
            let (alone, _marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = super::start_app(lake.clone(), alone, None, &super::Start::default()).await.unwrap();
            let (node, me) = (crate::auth::Principal::node(), app.members.me().to_string());
            crate::write::create_table(&lake, "k", r#"{"columns": [["id", "Int64"], ["v", "Int64"], ["_deleted", "Boolean"]], "key": ["id"]}"#).await.unwrap();
            let run = |sql: String| {
                let (app, node) = (&app, &node);
                async move {
                    crate::write::on_node(app, crate::write::parse(&sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let rows = |at: u64| {
                let (app, scope) = (&app, node.scope.clone());
                async move {
                    let sql = format!("SELECT id, v FROM k AT (VERSION => {at}) ORDER BY id");
                    let b = app.query_front(&crate::routines::expand_front(&app.lake, &sql, &scope).await.unwrap(), &[], Some("0"), &scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    let rows = b.iter().flat_map(|b| (0..b.num_rows()).map(|i| (b.column(0).as_primitive::<Int64Type>().value(i), b.column(1).as_primitive::<Int64Type>().value(i))).collect::<Vec<_>>()).collect::<Vec<_>>();
                    assert!(rows.windows(2).all(|w| w[0].0 < w[1].0), "{sql}: one row a key, {rows:?}");
                    rows.into_iter().collect::<BTreeMap<i64, i64>>()
                }
            };
            let entry = || async { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap() };
            // (the table's files its entry doesn't name: a file, its deletes, its history or garbage)
            let unnamed = || async {
                let m = entry().await;
                let named: std::collections::HashSet<&String> = m.files.iter().chain(&m.versions).flat_map(|f| std::iter::once(&f.path).chain(f.delete_files())).chain(m.garbage.iter().chain(&m.garbage_deletes).map(|(p, _)| p)).collect();
                let all: Vec<String> = lake.store.list(Some(&object_store::path::Path::from(format!("data/{}", m.folder("k"))))).map_ok(|o| o.location.to_string()).try_collect().await.unwrap();
                all.into_iter().filter(|p| p.ends_with(".parquet") && !named.contains(p)).collect::<Vec<_>>()
            };
            let merged = || lake.node.pacer.times().iter().filter(|(k, _, _)| matches!(*k, "squash" | "compact")).map(|t| t.1).sum::<f64>();
            let counts = || { let m = &lake.node.metrics; [&m.merges_swapped, &m.merges_let_go, &m.merges_under_lock].map(|c| c.load(Relaxed)) };
            let (mut model, mut seen) = (BTreeMap::from([(1, 10), (2, 20), (3, 30)]), vec![]);
            run("INSERT INTO k (id, v) VALUES (1, 10), (2, 20), (3, 30)".into()).await;
            app.tier_all(0).await.unwrap(); // (its first round: its past is kept from here on)
            seen.push((lake.visible(), model.clone()));
            for let_go in [false, true] {
                // (eight rounds' folds, their merge held back by the pacer's rest; a key changed twice in a round leaves a
                // version in its history at once)
                lake.node.pacer.hold(std::time::Duration::from_secs(600));
                for round in 0..8i64 {
                    let (id, v) = (1 + round % 3, 100 * i64::from(let_go) + round);
                    for v in if round == 0 { vec![v + 50, v] } else { vec![v] } {
                        run(format!("UPDATE k SET v = {v} WHERE id = {id}")).await;
                        model.insert(id, v);
                        seen.push((lake.visible(), model.clone()));
                    }
                    app.tier_all(0).await.unwrap();
                }
                let was = entry().await;
                let generations = was.files.iter().map(|f| f.ord).collect::<std::collections::BTreeSet<_>>().len();
                assert!(!was.versions.is_empty() && generations >= 8, "a history, and eight generations to merge: {generations}");
                run(format!("UPDATE k SET v = {} WHERE id = 2", 1000 + i64::from(let_go))).await; // (in the log: folded meanwhile)
                model.insert(2, 1000 + i64::from(let_go));
                seen.push((lake.visible(), model.clone()));
                let (ran, [swapped, let_gone, under]) = (merged(), counts());
                lake.node.pacer.hold(std::time::Duration::ZERO);
                let held = app.lock.lock().await; // (a commit holds the lock)
                let task = {
                    let (lake, lock, me) = (lake.clone(), app.lock.clone(), me.clone());
                    tokio::spawn(async move { crate::tier::maintain(&lake, "k", std::slice::from_ref(&me), &me, false, Some(&lock)).await })
                };
                for i in 0.. {
                    if merged() > ran {
                        break;
                    }
                    assert!(i < 6000, "the merge never ran beside the commit holding the lock");
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                // (meanwhile, under the lock: the change's fold, as a round's; or a compaction of the files it read, as
                // CHECKPOINT's)
                match let_go {
                    false => drop(crate::tier::tier_table(&lake, "k", *lake.hwm.borrow(), std::slice::from_ref(&me), &me).await.unwrap()),
                    true => assert!(crate::tier::maintain(&lake, "k", std::slice::from_ref(&me), &me, true, None).await.unwrap()),
                }
                let before = entry().await;
                drop(held);
                let done = task.await.unwrap().unwrap();
                let after = entry().await;
                match let_go {
                    false => {
                        assert!(done && counts() == [swapped + 1, let_gone, under], "swapped in, not under the lock: {:?}", counts());
                        let newest = before.files.iter().map(|f| f.ord).max();
                        assert!(after.files.len() < before.files.len() && after.files.iter().map(|f| f.ord).max() == newest, "merged, beside the file folded meanwhile");
                        let kept = |m: &crate::store::TableMeta| m.versions.iter().map(|f| f.path.clone()).collect::<std::collections::BTreeSet<_>>();
                        assert!(kept(&after).is_superset(&kept(&before)) && after.versions.len() > before.versions.len(), "the versions it let go in its history");
                    }
                    true => {
                        assert!(!done && counts() == [swapped, let_gone + 1, under + 1], "let go: {:?}", counts());
                        let paths = |fs: &[crate::store::DataFile]| fs.iter().map(|f| f.path.clone()).collect::<Vec<_>>();
                        assert_eq!((paths(&after.files), paths(&after.versions)), (paths(&before.files), paths(&before.versions)), "the table as the compaction left it");
                    }
                }
                assert_eq!(unnamed().await, Vec::<String>::new(), "no file the merge wrote is left unnamed");
                for (v, want) in &seen {
                    assert_eq!(&rows(*v).await, want, "as of version {v}");
                }
            }
            // (published, it keeps no past from then on, before any round: a merge meanwhile would let versions go unkept)
            run("ALTER TABLE k SET (publish = 'delta')".into()).await;
            let sql = format!("SELECT * FROM k AT (VERSION => {})", seen[1].0);
            let then = match crate::routines::expand_front(&app.lake, &sql, &node.scope).await {
                Ok(front) => app.query_front(&front, &[], Some("0"), &node.scope).await,
                Err(e) => Err(e),
            };
            assert!(entry().await.past_from.is_none() && format!("{:#}", then.unwrap_err()).contains("keeps only each key's newest version"));
        })
        .await
    }

    /// L2's numbers, 12-02: a key lookup sent as SQL with its key as a parameter is answered as a lookup, ahead of the
    /// front and a script (`statement::point_first`), and answers what SQL answers it, as one with its key written in
    /// does: a key holding a comma is that key's, not the one before the comma. What SQL reads otherwise than the text
    /// written in its place (a number for a text key, NULL, an expression) is SQL's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_lookup_sent_with_its_key_as_a_parameter_answers_as_sql_does() {
        use futures::TryStreamExt;
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE kv (k VARCHAR PRIMARY KEY, v BIGINT, note VARCHAR)", "INSERT INTO kv VALUES ('a', 1, 'x'), ('a,b', 2, 'y'), ('O''Brien', 3, NULL)",
                        "CREATE TABLE ids (id BIGINT PRIMARY KEY, name VARCHAR)", "INSERT INTO ids VALUES (1, 'one'), (-2, 'minus two')"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            // (as the HTTP door asks: `{"sql": …, "params": {…}}`, its answer in JSON)
            let json = |sql: String, params: serde_json::Value| {
                let (app, node) = (&app, node.clone());
                async move {
                    let params = params.as_object().cloned().unwrap_or_default().into_iter().collect();
                    let req = crate::routines::Request { sql, params, ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let answer = crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("json"), rows: None }).await?.expect("an answer");
                    let parts: Vec<bytes::Bytes> = answer.encoded().try_collect().await?;
                    anyhow::Ok(serde_json::from_slice::<serde_json::Value>(&parts.concat())?)
                }
            };
            let plans = app.lake.state::<crate::serve::PointPlans>().unwrap();
            for (sql, params, written) in [
                ("SELECT v, note FROM kv WHERE k = $1", j!({"1": "a,b"}), "SELECT v, note FROM kv WHERE k = 'a,b'"),
                ("SELECT * FROM kv WHERE k = $1", j!({"1": "O'Brien"}), "SELECT * FROM kv WHERE k = 'O''Brien'"),
                ("SELECT name FROM ids WHERE id = $1", j!({"1": -2}), "SELECT name FROM ids WHERE id = -2"),
                ("SELECT name AS n, ids.id FROM ids WHERE id = $id", j!({"id": 1}), "SELECT name AS n, ids.id FROM ids WHERE id = 1"),
                ("SELECT name FROM ids WHERE id = $1", j!({"1": 7}), "SELECT name FROM ids WHERE id = 7"),
            ] {
                let want = json(format!("{written} AND true"), j!({})).await.unwrap_or_else(|e| panic!("{written}: {e:#}")); // (planned: SQL's answer)
                assert_eq!(json(sql.into(), params.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")), want, "{sql} {params}");
                assert!(plans.holds(sql), "{sql}: answered as a lookup, its text as sent");
                assert_eq!(json(written.into(), j!({})).await.unwrap(), want, "{written}");
            }
            assert_eq!(json("SELECT v FROM kv WHERE k = 'a'".into(), j!({})).await.unwrap(), j!([{"v": 1}]), "the key before the comma, its own");
            for params in [j!({"1": 1}), j!({"1": null}), j!({"1": {"sql": "'a' || ''"}}), j!({"2": "a"})] {
                let sql = "SELECT v FROM kv WHERE k = $1";
                match (json(sql.into(), params.clone()).await, json(format!("{sql} AND true"), params.clone()).await) {
                    (Ok(got), Ok(want)) => assert_eq!(got, want, "{params}: as SQL answers it"),
                    (Err(_), Err(_)) => {} // (refused, as SQL refuses it)
                    (got, want) => panic!("{params}: {got:?}, where SQL answers {want:?}"),
                }
            }
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// 12-04 audit L4: an attached lake's view with measures is one its asker sees by grants naming it, as a read of it asks
    /// (`Scope::sees_named`): this lake's ON ALL TABLES shows none of it, even with the table under it granted by name.
    #[tokio::test]
    async fn an_attached_lakes_view_with_measures_takes_grants_naming_it() {
        use crate::front::Host;
        use crate::users::{Access, Grant, On};
        crate::auth::as_node(async {
            let ((app, _marks), (other, _its)) = (lake_app().await, lake_app().await);
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE orders (region VARCHAR, amount BIGINT)", "CREATE VIEW sales AS SELECT region, sum(amount) AS MEASURE revenue FROM orders"] {
                crate::write::on_node(&other, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.lake.attach("shop", other.lake.clone()).unwrap();
            let seen = |on: Vec<On>| {
                let grants = on.into_iter().map(|on| Grant { privilege: "select".into(), on, columns: vec![], rows: None }).collect();
                let host = crate::host::Asking::of(&app.lake, &crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(grants))));
                async move {
                    let mut names: Vec<String> = host.measure_views("SELECT region, MEASURE(revenue) FROM shop.sales GROUP BY region").await.unwrap().keys().cloned().collect();
                    names.sort();
                    names
                }
            };
            let whole = crate::host::Asking::of(&app.lake, &node.scope).measure_views("SELECT * FROM shop.sales").await.unwrap();
            assert!(whole.contains_key("shop.sales") && whole.contains_key("shop.public.sales"), "{:?}", whole.keys());
            assert!(seen(vec![On::Lake, On::Table("shop.orders".into())]).await.is_empty(), "this lake's ON ALL TABLES shows none of another's");
            assert_eq!(seen(vec![On::Table("shop.sales".into())]).await, ["shop.public.sales", "shop.sales"], "granted by name, under both its names");
        })
        .await
    }

    /// 12-02 audit M1: a view with measures its asker may not read is no view with measures to them. `pondra.rows_behind`
    /// and `pondra.measures` of it, and a read of its measures, are answered as for a name nobody made, never written over
    /// the tables under it, which the asker may read: those would show the view's measures and the rows its own rights
    /// hide. One who may read it reads all three.
    #[tokio::test]
    async fn a_view_one_may_not_read_shows_no_measures() {
        use crate::users::{Access, Grant, On};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE orders (region VARCHAR, amount BIGINT)", "INSERT INTO orders VALUES ('north', 5), ('south', 7)",
                        "CREATE VIEW sales AS SELECT region, sum(amount) AS MEASURE revenue FROM orders WHERE amount > 6"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let granted = crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("orders".into()), columns: vec![], rows: None }])));
            let ann = crate::auth::Principal { name: "ann".into(), scope: granted, ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
            // (as every door runs a statement, `statement::run`: MCP's query tool's way)
            let read = |sql: &'static str, who: crate::auth::Principal| {
                let app = &app;
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(who.clone(), who.role, false);
                    anyhow::Ok(crate::statement::whole(crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?).await?.rows)
                }
            };
            let forms = [("SELECT * FROM pondra.rows_behind(sales.revenue)", "SELECT * FROM pondra.rows_behind(nope.revenue)"),
                         ("SELECT * FROM pondra.measures('sales', ['revenue'])", "SELECT * FROM pondra.measures('nope', ['revenue'])"),
                         ("SELECT region, MEASURE(revenue) FROM sales GROUP BY region", "SELECT region, MEASURE(revenue) FROM nope GROUP BY region")];
            for (sql, none) in forms {
                // (to ann, the view is as one that isn't there: the same answer as a name nobody made)
                let e = read(sql, ann.clone()).await.expect_err(sql);
                let not_there = read(none, node.clone()).await.expect_err(none);
                assert_eq!(crate::codes::of(&e), crate::codes::of(&not_there), "{sql}: {e:#}; {none}: {not_there:#}");
                assert!(!format!("{e:#}").contains("amount > 6"), "{sql}: {e:#}");
                let rows: usize = read(sql, node.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")).iter().map(|b| b.num_rows()).sum();
                assert_eq!(rows, 1, "{sql}: one who may read the view");
            }
            let rows: usize = read("SELECT * FROM orders", ann.clone()).await.unwrap().iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, 2, "the table, as granted");
        })
        .await
    }

    /// 11-29 audit H1 (#904): AT before a CREATE OR REPLACE reads the table it replaced, another object, as UNDROP takes it
    /// back. A user granted SELECT on the name after the replace (whose new table left the salaries out) is refused it,
    /// naming the replace; one who may read every table reads it; the new table reads as before.
    #[tokio::test]
    async fn a_replaced_tables_past_is_read_only_by_one_who_may_read_every_table() {
        use crate::users::{Access, Grant, On};
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move { crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")); }
            };
            run("CREATE TABLE pay (id BIGINT, salary BIGINT)").await;
            run("INSERT INTO pay VALUES (1, 100)").await;
            let b = app.query("SELECT max(_version) FROM pay", Some("0"), &node.scope).await.unwrap();
            let v = b[0].column(0).as_primitive::<Int64Type>().value(0);
            run("CREATE OR REPLACE TABLE pay AS SELECT id FROM pay").await;
            let ann = crate::rights::Scope::granted(std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("pay".into()), columns: vec![], rows: None }])));
            let past = format!("SELECT * FROM pay AT (VERSION => {v})");
            let read = |scope: &crate::rights::Scope| {
                let (app, past, scope) = (&app, past.clone(), scope.clone());
                async move { app.query_front(&crate::routines::expand_front(&app.lake, &past, &scope).await?, &[], Some("0"), &scope).await }
            };
            let e = read(&ann).await.expect_err("the table replaced is another one");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            assert!(format!("{e:#}").contains("CREATE OR REPLACE"), "{e:#}");
            let b = read(&node.scope).await.unwrap();
            assert_eq!((b[0].num_columns(), b[0].column(1).as_primitive::<Int64Type>().value(0)), (2, 100), "one who may read every table reads the old one");
            let b = app.query("SELECT * FROM pay", Some("0"), &ann).await.unwrap();
            assert_eq!(b[0].num_columns(), 1, "the new table, as granted");
        })
        .await
    }

    /// 11-30 audit M2 (#932's siblings): the log's readers start where a table was made (`TableMeta::begins`). After a
    /// CREATE OR REPLACE, the change feed (MCP `changes`, `/watch?changes`) and the log's tail (`/watch`, Kafka's fetch
    /// floors its offset the same way) give none of the rows the replaced table had under the name, salaries and all.
    #[tokio::test]
    async fn a_replaced_tables_log_is_not_read_as_the_new_ones() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE pay (id BIGINT, salary BIGINT)", "INSERT INTO pay VALUES (1, 100)", "CREATE OR REPLACE TABLE pay AS SELECT id + 10 AS id FROM pay", "INSERT INTO pay VALUES (12)"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let ids = |b: Vec<datafusion::arrow::record_batch::RecordBatch>| b.iter().flat_map(|b| b.column_by_name("id").expect("id").as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<i64>>();
            assert_eq!(ids(crate::change::feed(&app.lake, "pay", 0, None).await.unwrap()), [12], "the change feed from 0: the new table's changes");
            assert_eq!(ids(crate::query::tail_of(&app.lake, "pay", 0, None, false, false, true).await.unwrap()), [12], "the log from 0");
            let begins = app.lake.cat.meta(&crate::store::table_key("pay")).await.unwrap().unwrap().begins();
            let below = app.lake.cat.segments(&crate::store::seg_key(1), &crate::store::seg_key(begins + 1)).await.unwrap();
            assert!(below.iter().any(|(_, s)| s.parts.contains_key("pay")), "the replaced table's rows are still in the log below it, under the name");
            let b = app.query("SELECT id FROM pay ORDER BY id", Some("0"), &node.scope).await.unwrap();
            assert_eq!(ids(b), [11, 12], "the table reads as before");
        })
        .await
    }

    /// A table that takes a name after it was made (a rename, a clone, an UNDROP) starts its log's readers there too
    /// (`TableMeta::name_since`): the change feed and the log's tail give none of the rows a dropped table, made later than it,
    /// left under that name, nor another table's under the name an UNDROP gives back.
    #[tokio::test]
    async fn a_table_that_takes_a_name_reads_no_other_tables_log_under_it() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sqls: &[&str]| {
                let (app, node, sqls) = (app.clone(), node.clone(), sqls.iter().map(|s| s.to_string()).collect::<Vec<_>>());
                async move {
                    for sql in sqls {
                        crate::write::on_node(&app, crate::write::parse(&sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    }
                }
            };
            let ids = |b: Vec<datafusion::arrow::record_batch::RecordBatch>| b.iter().flat_map(|b| b.column_by_name("id").expect("id").as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<i64>>();
            let log = |t: &'static str| {
                let lake = app.lake.clone();
                async move { (ids(crate::change::feed(&lake, t, 0, None).await.unwrap()), ids(crate::query::tail_of(&lake, t, 0, None, false, false, true).await.unwrap())) }
            };
            // a rename: t, made first, takes the name pay a dropped table logged rows under after t was made
            run(&["CREATE TABLE t (id BIGINT)", "CREATE TABLE pay (id BIGINT)", "INSERT INTO pay VALUES (1)", "DROP TABLE pay", "INSERT INTO t VALUES (2)",
                "ALTER TABLE t RENAME TO pay", "INSERT INTO pay VALUES (3)"]).await;
            assert_eq!(log("pay").await, (vec![3], vec![3]), "the renamed table's feed and tail from 0: none of the dropped one's rows");
            let b = app.query("SELECT id FROM pay ORDER BY id", Some("0"), &node.scope).await.unwrap();
            assert_eq!(ids(b), [2, 3], "the renamed table reads its own rows");
            // a clone: c, of a table made before a dropped c logged its rows
            run(&["CREATE TABLE src (id BIGINT)", "CREATE TABLE c (id BIGINT)", "INSERT INTO c VALUES (5)", "DROP TABLE c", "INSERT INTO src VALUES (6)",
                "CREATE TABLE c CLONE src", "INSERT INTO c VALUES (7)"]).await;
            assert_eq!(log("c").await, (vec![7], vec![7]), "the clone's feed and tail from 0: none of the dropped c's rows");
            // an UNDROP: u comes back where another table logged rows under its name while it was away
            run(&["CREATE TABLE u (id BIGINT)", "DROP TABLE u", "CREATE TABLE u (id BIGINT)", "INSERT INTO u VALUES (8)", "ALTER TABLE u RENAME TO w",
                "UNDROP TABLE u", "INSERT INTO u VALUES (9)"]).await;
            assert_eq!(log("u").await, (vec![9], vec![9]), "the undropped table's feed and tail from 0: none of w's rows, logged as u's");
            // a swap: a and b trade names, each under the other's old name after its rows are in files
            run(&["CREATE TABLE a (id BIGINT)", "CREATE TABLE b (id BIGINT)", "INSERT INTO a VALUES (10)", "INSERT INTO b VALUES (11)",
                "ALTER TABLE a SWAP WITH b", "INSERT INTO a VALUES (12)", "INSERT INTO b VALUES (13)"]).await;
            assert_eq!(log("a").await, (vec![12], vec![12]), "none of the old a's rows");
            assert_eq!(log("b").await, (vec![13], vec![13]), "none of the old b's rows");
            let b = app.query("SELECT id FROM a ORDER BY id", Some("0"), &node.scope).await.unwrap();
            assert_eq!(ids(b), [11, 12], "a reads b's rows");
            // EMIT FINAL: the view's table, made in the same log, begins at its own mark
            const PER1: &str = "CREATE MATERIALIZED VIEW per1 AS SELECT date_bin(INTERVAL '1 minute', ts) AS w, u, count(*) AS n FROM clicks GROUP BY 1, 2 EMIT FINAL";
            run(&["CREATE TABLE clicks (u VARCHAR, ts TIMESTAMP)", PER1, "DROP MATERIALIZED VIEW per1"]).await;
            let end = app.lake.visible();
            run(&[PER1]).await;
            let begins = app.lake.cat.meta(&crate::store::table_key("per1")).await.unwrap().unwrap().begins();
            assert!(end > 0 && begins >= end, "remade per1 begins at {begins}, before {end}");
        })
        .await
    }

    /// J3b: a tier step leaves a table being merged outside the lake's lock (`tier::BeingMerged`) to its next run where its
    /// fold would let the merge go: a published upsert table's folds put positions in its older files (`Brief::shadows`,
    /// `tier::Swap::fits`), and a purge changes a table's files. Another table's fold leaves a merge be: it is tiered as ever.
    #[tokio::test]
    async fn a_tier_step_leaves_a_table_being_merged_where_its_fold_would_let_the_merge_go() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move {
                    crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            let meta = |t: &'static str| {
                let lake = app.lake.clone();
                async move { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(t)).await.unwrap().unwrap() }
            };
            run("CREATE TABLE k (id BIGINT PRIMARY KEY, v BIGINT) WITH (publish = 'delta')").await;
            run("CREATE TABLE a (id BIGINT)").await;
            run("CREATE TABLE c (id BIGINT) WITH (publish = 'delta')").await;
            run("INSERT INTO k VALUES (1, 1)").await;
            run("INSERT INTO c VALUES (1), (2)").await;
            app.tier_all(0).await.unwrap(); // (k's first fold: one generation, so its folds shadow from here on)
            run("INSERT INTO k VALUES (2, 2)").await;
            run("INSERT INTO a VALUES (1)").await;
            run("DELETE FROM c WHERE id = 1").await;
            run("INSERT INTO c VALUES (3)").await;
            let names = (
                crate::tier::BeingMerged::of(&app.lake, "k").unwrap(),
                crate::tier::BeingMerged::of(&app.lake, "a").unwrap(),
                crate::tier::BeingMerged::of(&app.lake, "c").unwrap(),
            );
            let (k, a) = (meta("k").await.tiered, meta("a").await.tiered);
            let (c, purged, deleted) = (meta("c").await.tiered, meta("c").await.purged(), meta("c$deleted").await.tiered);
            app.tier(0, true).await.unwrap();
            assert_eq!(meta("k").await.tiered, k, "k's fold would let its merge go: left to the next step");
            assert!(meta("a").await.tiered > a, "a's fold leaves its merge be: tiered");
            assert_eq!((meta("c").await.tiered, meta("c").await.purged()), (c, purged), "c's purge would let its merge go: neither its fold nor its purge");
            assert!(meta("c$deleted").await.tiered > deleted, "c's tombstones are tiered: they are no merge's");
            app.tier(0, false).await.unwrap(); // (the names held: nothing is left out, a merge the step lets go goes again)
            assert!(meta("k").await.tiered > k, "its merge over (or not held): tiered");
            assert!(meta("c").await.purged() > purged, "and c's purge goes on");
            drop(names);
        })
        .await
    }

    /// 11-30 audit M2: a table made in place of one that publishes Delta goes on in the same log, as Delta's own replace
    /// keeps its history, under a Delta table id of its own, by which a share knows the versions before for another
    /// table's (`read_delta::shared_version`). The same table keeps its id from version to version.
    #[tokio::test]
    async fn a_table_made_in_place_of_a_published_one_is_another_delta_table() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (&app, &node);
                async move {
                    crate::write::on_node(app, crate::write::parse(sql).unwrap(), None, node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    app.tier_all(0).await.unwrap();
                    crate::outside::publish_all(&app.lake).await.unwrap();
                }
            };
            let id = |v: Option<i64>| {
                let lake = app.lake.clone();
                async move {
                    let reach = crate::ext::Asking { lake: &lake, scope: &crate::rights::Scope::nothing() };
                    let folder = lake.cat.meta(&crate::store::table_key("pay")).await.unwrap().unwrap().folder("pay").to_string();
                    let log = crate::read_delta::replay(&reach, &format!("{}/data/{folder}", lake.url.trim_end_matches('/')), v).await.unwrap();
                    (log.version, log.metadata["id"].as_str().unwrap_or_default().to_string())
                }
            };
            run("CREATE TABLE pay (id BIGINT, salary BIGINT) WITH (publish = 'delta')").await;
            run("INSERT INTO pay VALUES (1, 100)").await;
            let (v, first) = id(None).await;
            run("INSERT INTO pay VALUES (2, 200)").await;
            assert_eq!(id(None).await.1, first, "the same table: the same id");
            run("CREATE OR REPLACE TABLE pay WITH (publish = 'delta') AS SELECT id FROM pay").await;
            let (now, other) = id(None).await;
            assert!(now > v && other != first && !first.is_empty(), "another table, in the same log: an id of its own ({first} at {v}, {other} at {now})");
            assert_eq!(id(Some(v)).await.1, first, "its versions before are the other table's");
        })
        .await
    }

    /// Phase 6 (step 8): a statement the front made is planned from its tree, handed down as a value rather than found
    /// again by its text in a statement's context (none here), and rewritten as a tree (`sys::planned_front`). A tree and
    /// a text that differ show which one is planned: the tree's answer, or, under the one-parse check, its refusal of a
    /// tree that isn't its text's parse. With no tree, the text is planned.
    #[tokio::test]
    async fn a_statement_the_front_made_is_planned_from_its_tree() {
        use crate::front::Expanded;
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let tree = |sql: &str| Some(std::sync::Arc::new(crate::parsed::generic(sql)));
            let one = |b: Vec<datafusion::arrow::record_batch::RecordBatch>| b[0].column(0).as_primitive::<Int64Type>().value(0);
            let front = Expanded { text: "SELECT 1 AS a".into(), tree: tree("SELECT 2 AS a"), sent: crate::codes::Places::Lost };
            match (app.query_front(&front, &[], Some("0"), &node.scope).await, crate::parsed::checked()) {
                (Err(e), true) => assert!(format!("{e:#}").contains("one parse"), "{e:#}"),
                (r, checked) => assert_eq!((one(r.unwrap()), checked), (2, false), "planned from the tree"),
            }
            assert_eq!(one(app.query_front(&Expanded::of_text("SELECT 1 AS a".into()), &[], Some("0"), &node.scope).await.unwrap()), 1, "no tree: its text");
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            crate::write::on_node(&app, crate::write::parse("INSERT INTO t VALUES (7)").unwrap(), None, &node).await.unwrap();
            let sql = "SELECT *, _row_id FROM t";
            let b = app.query_front(&Expanded { text: sql.into(), tree: tree(sql), sent: crate::codes::Places::Lost }, &[], Some("0"), &node.scope).await.unwrap();
            let names: Vec<String> = b[0].schema().fields().iter().map(|f| f.name().clone()).collect();
            assert_eq!(names, ["a", "_row_id"], "`*` without the system columns, rewritten in the tree");
            // (in a statement's context, with no tree: its text parsed once and rewritten as a tree, an ASOF JOIN's too, which
            // its plan and what it names take as a value; its print kept as no text's parse, so nothing found the tree by it)
            for ddl in ["CREATE TABLE trades (sym BIGINT, ts BIGINT)", "CREATE TABLE quotes (sym BIGINT, ts BIGINT, px BIGINT)", "INSERT INTO trades VALUES (1, 5)", "INSERT INTO quotes VALUES (1, 1, 10), (1, 4, 40), (1, 6, 60)"] {
                crate::write::on_node(&app, crate::write::parse(ddl).unwrap(), None, &node).await.unwrap();
            }
            let asof = "SELECT q.px FROM trades t ASOF JOIN quotes q MATCH_CONDITION (t.ts >= q.ts) ON t.sym = q.sym";
            crate::context::scope(async {
                let b = app.query_front(&Expanded::of_text(sql.into()), &[], Some("0"), &node.scope).await.unwrap();
                assert_eq!(b[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["a", "_row_id"]);
                assert_eq!(one(app.query_front(&Expanded::of_text(asof.into()), &[], Some("0"), &node.scope).await.unwrap()), 40, "the latest quote at or before the trade");
                for sql in [sql, asof] {
                    let printed = crate::sys::planned_front(&Expanded::of_text(sql.into()), true).unwrap().text;
                    assert!(printed != sql && crate::parsed::already(&printed).is_none(), "its print is no text's parse: {printed}");
                }
                // (the files door plans the ASOF query from its front's tree too: its answer is the same, and its print is no text's parse)
                let asof_front = Expanded { text: asof.into(), tree: tree(asof), sent: crate::codes::Places::Lost };
                let answer = crate::statement::query(&app, &asof_front, &crate::statement::How { spread: Some("0"), ..crate::statement::How::NONE }, true, &node.scope, crate::answer::Takes::Rows).await.unwrap();
                let b = crate::statement::whole(answer).await.unwrap().rows;
                assert_eq!(one(b), 40, "the files door: the latest quote at or before the trade");
                let printed = crate::sys::planned_front(&Expanded::of_text(asof.into()), true).unwrap().text;
                assert!(crate::parsed::already(&printed).is_none(), "its print is no text's parse after the files door: {printed}");
            })
            .await;
        })
        .await
    }

    /// P1 (step 8, rst1204): every statement of `tests/paths/statements.sql` takes the path `tests/paths/choices.txt`
    /// pins for it (`chosen.rs`): the phase that answered it, here or spread, and its plan's choices. A change that flips
    /// one fails here showing the flipped statements, old and new, for review; `PONDRA_BLESS=1` writes the file again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn every_statement_takes_its_pinned_path() {
        use futures::TryStreamExt;
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/paths");
        let statements = std::fs::read_to_string(format!("{dir}/statements.sql")).unwrap();
        let (setup, pinned) = statements.split_once("\n-- pinned\n").expect("a `-- pinned` line");
        let lines = |text: &str| text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with("--")).map(str::to_string).collect::<Vec<_>>();
        let said = crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (&app, node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.clone(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let (answer, chosen) = crate::chosen::recorded(crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("json"), rows: None })).await;
                    let _: Vec<bytes::Bytes> = answer.unwrap_or_else(|e| panic!("{sql}: {e:#}")).expect("an answer").encoded().try_collect().await.unwrap(); // (run to its end)
                    chosen
                }
            };
            for sql in lines(setup) {
                match sql.as_str() {
                    "tier" => _ = app.tier_all(0).await.unwrap(),
                    _ => _ = run(sql).await,
                }
            }
            // (the paths a warm node takes: a scan reads a file's hot columns once a read before loaded them, in the
            // background, so the statements run again, each time once the loads they started are done and the answers they
            // left remembered are let go, until two runs agree)
            let mut said = String::new();
            for _ in 0..6 {
                crate::ledger::Charged::give_back(app.results.as_ref(), usize::MAX);
                let mut now = String::new();
                for sql in lines(pinned) {
                    let chosen = run(sql.clone()).await;
                    now.push_str(&format!("{sql}\n{}\n", chosen.iter().map(|c| format!("  {c}\n")).collect::<String>()));
                }
                while crate::hot::of(&app.lake).usage().2 > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                let same = now == said;
                said = now;
                if same {
                    break;
                }
            }
            said
        })
        .await;
        let path = format!("{dir}/choices.txt");
        let head = "# The path each statement of statements.sql takes (P1, `src/chosen.rs`), written by\n# `PONDRA_BLESS=1 … every_statement_takes_its_pinned_path`. A change here is a change of plan: say why in its PR.\n\n";
        if crate::env::is_set("PONDRA_BLESS") {
            return std::fs::write(&path, format!("{head}{said}")).unwrap();
        }
        let pinned = std::fs::read_to_string(&path).unwrap_or_default();
        let blocks = |text: &str| text.split("\n\n").filter(|b| !b.starts_with('#') && !b.trim().is_empty()).map(|b| b.trim_end().to_string()).collect::<Vec<_>>();
        let (was, now) = (blocks(&pinned), blocks(&said));
        let flipped: Vec<String> = now.iter().filter(|b| !was.contains(b)).map(|b| {
            let sql = b.lines().next().unwrap_or_default();
            let before = was.iter().find(|w| w.lines().next() == Some(sql)).map_or("(not pinned)".to_string(), |w| w.lines().skip(1).collect::<Vec<_>>().join("\n"));
            format!("{sql}\n was:\n{before}\n now:\n{}", b.lines().skip(1).collect::<Vec<_>>().join("\n"))
        }).collect();
        let gone: Vec<&String> = was.iter().filter(|w| !now.iter().any(|b| b.lines().next() == w.lines().next())).collect();
        assert!(flipped.is_empty() && gone.is_empty(), "paths changed (PONDRA_BLESS=1 writes them, once reviewed):\n\n{}\n{}", flipped.join("\n\n"), gone.iter().map(|g| format!("no longer pinned: {}", g.lines().next().unwrap_or_default())).collect::<Vec<_>>().join("\n"));
    }

    /// SmithDB review K1: a top-N of a table's newest rows reads its files newest first through the filter and projection
    /// between (`hot::TopFirst`), so the first file sets its bound and the rest are pruned as they open, by the ranges and
    /// the no-NULLs their entries keep: `DESC` puts NULLs first, so its bound is `at IS NULL OR at > b`. Before, going down
    /// none was left out, and going up as many as the luck of their order gave.
    #[tokio::test]
    async fn a_top_n_of_the_newest_rows_reads_the_newest_file_alone() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let fill = (0..6).map(|f| format!("INSERT INTO t SELECT value + {} AS at, value % 7 AS v FROM range(10000)", f * 10000)); // (more than a batch each; 8 of a size would merge)
            for sql in std::iter::once("CREATE TABLE t (at BIGINT, v BIGINT)".to_string()).chain(fill) {
                crate::write::on_node(&app, crate::write::parse(&sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                app.tier_all(0).await.unwrap(); // (a file each)
            }
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await.unwrap().unwrap();
            assert_eq!(meta.files.len(), 6);
            let run = |sql: String| {
                let (lake, scope) = (app.lake.clone(), node.scope.clone());
                async move {
                    let ctx = crate::query::session_for(&lake, &sql, "", None, &scope).await.unwrap();
                    // (one partition: its files open one after another, as a big table's many do in each)
                    ctx.state_ref().write().config_mut().options_mut().execution.target_partitions = 1;
                    crate::engine::sql(&ctx, &sql).await.unwrap().collect().await.unwrap()
                }
            };
            // (a lake held in memory loads a file's columns on its first read, `hot`: once the last query's loads are done,
            // they are let go of, so the next reads the table's files from the store, the path this is about)
            let cold = || async {
                let hot = crate::hot::of(&app.lake);
                for _ in 0..2000 {
                    if hot.usage().2 == 0 {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                assert_eq!(hot.usage().2, 0, "the last query's loads are done");
                hot.trim(usize::MAX);
                assert_eq!(hot.usage().0, 0, "no column is held");
            };
            let read = regex::Regex::new(r"files_ranges_pruned_statistics=(\d+) total → (\d+) matched").unwrap();
            for (order, top) in [("DESC", [59999, 59998, 59997]), ("ASC", [0, 1, 2])] {
                let sql = format!("SELECT at FROM t WHERE v >= 0 ORDER BY at {order} LIMIT 3");
                cold().await;
                let b = run(sql.clone()).await;
                assert_eq!(b.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<_>>(), top, "{order}");
                cold().await;
                let told = datafusion::arrow::util::pretty::pretty_format_batches(&run(format!("EXPLAIN ANALYZE {sql}")).await).unwrap().to_string();
                let opened = read.captures(&told).map(|c| (c[1].parse::<usize>().unwrap(), c[2].parse::<usize>().unwrap()));
                assert!(opened.is_some_and(|(all, read)| all == 6 && read <= 2), "{order}: the first file sets the bound, the others are pruned as they open: {told}");
            }
        })
        .await
    }

    /// A query's bucket requests (the catalog's measure, his 12-02 pick): EXPLAIN ANALYZE says them in a row of its own,
    /// those it made as it ran, each one the node counted too; a read writes and deletes nothing. A plain EXPLAIN runs
    /// nothing and says none. (A lake in memory here, whose reads it may say none of: a bucket's, where a cold `sum(v)` says
    /// its 2 reads, are `tools/catalog_bench.py`'s.)
    #[tokio::test]
    async fn explain_analyze_says_a_querys_bucket_requests() {
        use datafusion::arrow::array::AsArray;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE f (id BIGINT)", "INSERT INTO f SELECT value FROM range(0, 1000)"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let said = |b: &[datafusion::arrow::array::RecordBatch]| {
                b.iter().flat_map(|b| (0..b.num_rows()).map(move |i| (b.column(0).as_string::<i32>().value(i).to_string(), b.column(1).as_string::<i32>().value(i).to_string())))
                    .find(|(what, _)| what == "Bucket requests").map(|(_, n)| n)
            };
            let explained = app.query("EXPLAIN SELECT sum(id) FROM f", Some("0"), &node.scope).await.unwrap();
            assert_eq!(said(&explained), None, "a plain EXPLAIN ran nothing");
            // (no column held, none on its way: the query reads the table's file from the store, `hot`)
            let hot = crate::hot::of(&app.lake);
            for _ in 0..2000 {
                if hot.usage().2 == 0 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            hot.trim(usize::MAX);
            assert_eq!((hot.usage().0, hot.usage().2), (0, 0), "no column held or on its way");
            let reads = || app.lake.node.metrics.object_reads.load(std::sync::atomic::Ordering::Relaxed);
            let before = reads();
            let analyzed = app.query("EXPLAIN ANALYZE SELECT sum(id) FROM f", Some("0"), &node.scope).await.unwrap();
            let node_reads = reads() - before;
            let told = said(&analyzed).expect("a row of its own");
            let n = |name: &str| regex::Regex::new(&format!(r"{name}=(\d+)")).unwrap().captures(&told).map(|c| c[1].parse::<u64>().unwrap()).unwrap_or_else(|| panic!("{name}: {told}"));
            eprintln!("EXPLAIN ANALYZE: {told}; the node's reads meanwhile {node_reads}"); // (the numbers, with --nocapture)
            assert!(n("reads") + n("lists") <= node_reads + app.lake.node.metrics.object_lists.load(std::sync::atomic::Ordering::Relaxed), "each counted by the node too: {told}, the node's {node_reads}");
            assert_eq!(n("writes") + n("deletes"), 0, "a read writes nothing: {told}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A table's files are planned from their catalog entries (step 5 piece 14b): no footer is read to plan a query over
    /// them, and an aggregate their exact ranges answer reads no file at all. Here the files are gone from the store
    /// after tiering: a plan of a filter still comes, and `min` and `max` of an integer column still answer. (A file
    /// written before its entry kept its text columns' sizes is planned from its footer, as before.)
    #[tokio::test]
    async fn a_tables_files_are_planned_without_reading_a_footer() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE f (id BIGINT, v DOUBLE, s TEXT)", "INSERT INTO f SELECT value, value * 0.5, 's' || value FROM range(1, 1001)"] {
                let stmt = crate::write::parse(sql).unwrap();
                crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("f")).await.unwrap().unwrap();
            assert!(!meta.files.is_empty() && meta.files.iter().all(|f| f.sizes.get("s").is_some_and(|b| *b > 0)), "each file keeps its text's size");
            for f in &meta.files {
                lake.delete(&f.path).await;
            }
            let q = |sql: &'static str| app.query(sql, Some("0"), &node.scope);
            q("EXPLAIN SELECT id FROM f WHERE id > 500").await.expect("planned from the entries, no footer read");
            let b = q("SELECT min(id), max(id) FROM f").await.expect("answered from the entries' exact ranges");
            assert_eq!((b[0].column(0).as_primitive::<Int64Type>().value(0), b[0].column(1).as_primitive::<Int64Type>().value(0)), (1, 1000));
            assert!(q("SELECT max(v) FROM f").await.is_err(), "a float's range leaves NaN out: its files are read");
            // (and as a read with the memory columns off, or maintenance's, takes them: `query::files_once`)
            let files: Vec<&crate::store::DataFile> = meta.files.iter().collect();
            let read = crate::query::files_once(&lake, &lake.session(), &files, &meta, &meta.read_schema().unwrap()).await.expect("a read of the files");
            read.create_physical_plan().await.expect("planned from the entries, no footer read");
            assert_eq!(lake.node.metrics.footers_planned.load(std::sync::atomic::Ordering::Relaxed), 0, "no footer read to plan");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A table partitioned by several fields, Iceberg's bucket among them (step 5, I3-a): each file holds one day and one
    /// bucket of its rows, its part the two joined (`partition::split`), and its rows read back whole.
    #[tokio::test]
    async fn a_table_partitions_by_a_day_and_a_bucket() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE TABLE p (id BIGINT, ts TIMESTAMP, s TEXT) WITH (partition_by = 'day(ts), bucket(4, id)')",
                "INSERT INTO p SELECT value, to_timestamp_seconds(1794657600 + value * 3600), 's' || value FROM range(1, 41)",
            ] {
                let stmt = crate::write::parse(sql).unwrap();
                crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("p")).await.unwrap().unwrap();
            let parts: std::collections::BTreeSet<&str> = meta.files.iter().map(|f| f.part.as_str()).collect();
            assert!(parts.len() > 4 && parts.len() <= 12, "three days, four buckets: {parts:?}");
            assert!(parts.iter().all(|p| p.split_once('/').is_some_and(|(day, b)| day.starts_with("2026-11-1") && b.parse::<u32>().is_ok_and(|b| b < 4))), "{parts:?}");
            let q = |sql: &'static str| app.query(sql, Some("0"), &node.scope);
            let b = q("SELECT count(*), sum(id) FROM p").await.unwrap();
            assert_eq!((b[0].column(0).as_primitive::<Int64Type>().value(0), b[0].column(1).as_primitive::<Int64Type>().value(0)), (40, 820));
            // (I3-b: a point lookup reads its value's bucket's file, not its day's other buckets', whose ids span it)
            let scanned = || lake.node.metrics.files_scanned.load(std::sync::atomic::Ordering::Relaxed);
            for (sql, rows, files) in [("SELECT count(*) FROM p WHERE id = 7", 1, 1), ("SELECT count(*) FROM p WHERE id IN (7, 8)", 2, 2), ("SELECT count(*) FROM p WHERE id = 7 AND s = 's7'", 1, 1)] {
                let before = scanned();
                let b = q(sql).await.unwrap();
                assert_eq!(b[0].column(0).as_primitive::<Int64Type>().value(0), rows, "{sql}");
                assert!(scanned() - before <= files, "{sql}: {} files read", scanned() - before);
            }
            // (I3-c: ALTER TABLE … SET (partition_by = …) splits the files from then on by the new spec, and the ones before
            // keep theirs by its id; each prunes by its own, and '' stops partitioning)
            for sql in [
                "ALTER TABLE p SET (partition_by = 'day(ts)')",
                "INSERT INTO p SELECT value, to_timestamp_seconds(1794657600 + value * 3600), 's' || value FROM range(41, 61)",
                "ALTER TABLE p SET (partition_by = '')",
                "INSERT INTO p VALUES (61, to_timestamp_seconds(1794657600), 's61')",
            ] {
                let stmt = crate::write::parse(sql).unwrap();
                crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("p")).await.unwrap().unwrap();
            assert_eq!((meta.spec, meta.partition.as_deref(), meta.specs.get(&0).map(String::as_str), meta.specs.get(&1).map(String::as_str)), (2, None, Some("day(ts), bucket(4, id)"), Some("day(ts)")));
            let mut all = meta.files.clone();
            for m in crate::manifest::list(&lake, &meta).await.unwrap() {
                all.extend(crate::manifest::files(&lake, &m).await.unwrap());
            }
            for f in &all {
                let fields = meta.spec_of(f).map_or(0, |s| crate::partition::Spec::parse(s).unwrap().fields.len());
                assert_eq!(crate::partition::values(&f.part, fields.max(1)).len(), fields.max(1), "{} under spec {}: {}", f.path, f.spec, f.part);
                assert!(f.spec != 2 || f.part.is_empty(), "unpartitioned now: {}", f.part);
            }
            assert!([0, 1, 2].iter().all(|s| all.iter().any(|f| f.spec == *s)), "a file of each spec");
            let b = q("SELECT count(*), sum(id) FROM p").await.unwrap();
            assert_eq!((b[0].column(0).as_primitive::<Int64Type>().value(0), b[0].column(1).as_primitive::<Int64Type>().value(0)), (61, 1891));
            for (sql, rows) in [("SELECT count(*) FROM p WHERE id = 7", 1), ("SELECT count(*) FROM p WHERE id = 50", 1), ("SELECT count(*) FROM p WHERE id IN (7, 50, 61)", 3)] {
                let b = q(sql).await.unwrap();
                assert_eq!(b[0].column(0).as_primitive::<Int64Type>().value(0), rows, "{sql}");
            }
            // (a keyed table isn't partitioned; an earlier spec's column stays; a published table's every spec publishes, I3-d)
            for (sql, refused) in [
                ("CREATE TABLE k (id BIGINT PRIMARY KEY, ts TIMESTAMP)", None),
                ("ALTER TABLE k SET (partition_by = 'day(ts)')", Some("has a key")),
                ("ALTER TABLE p DROP COLUMN id", Some("partition_by column")),
                ("ALTER TABLE p SET (publish = 'iceberg')", None),
                ("ALTER TABLE p SET (partition_by = 'bucket(2, id)')", None),
                ("INSERT INTO p VALUES (62, to_timestamp_seconds(1794657600), 's62')", None),
            ] {
                let stmt = crate::write::parse(sql).unwrap();
                let got = crate::write::on_node(&app, stmt, None, &node).await;
                match refused {
                    None => { got.unwrap_or_else(|e| panic!("{sql}: {e:#}")); }
                    Some(why) => assert!(got.as_ref().is_err_and(|e| format!("{e:#}").contains(why)), "{sql}: {:?}", got.map(|_| ())),
                }
            }
            // (I3-d: the published table lists every spec, ours k as Iceberg's k + 1 and one with no partitions as 0, a field
            // again keeping its id; each file in a manifest of its own spec's)
            app.tier_all(0).await.unwrap();
            crate::outside::publish_all(&lake).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("p")).await.unwrap().unwrap();
            let dir = format!("data/{}/metadata", meta.folder("p"));
            let v = String::from_utf8(lake.object(&format!("{dir}/version-hint.text")).await.unwrap().to_vec()).unwrap();
            let body: serde_json::Value = serde_json::from_slice(&lake.object(&format!("{dir}/v{v}.metadata.json")).await.unwrap()).unwrap();
            let specs: Vec<(i64, Vec<u64>)> = body["partition-specs"].as_array().unwrap().iter().map(|s| (s["spec-id"].as_i64().unwrap(), s["fields"].as_array().unwrap().iter().map(|f| f["field-id"].as_u64().unwrap()).collect())).collect();
            assert_eq!(specs, [(0, vec![]), (1, vec![1000, 1001]), (2, vec![1000]), (4, vec![1002])]);
            assert_eq!((body["default-spec-id"].as_i64(), body["last-partition-id"].as_i64()), (Some(4), Some(1002)));
            let list = body["snapshots"].as_array().unwrap().last().unwrap()["manifest-list"].as_str().unwrap().to_string();
            let list = list.strip_prefix(&lake.full("")).unwrap_or(&list);
            let ids: std::collections::BTreeSet<i64> = crate::avro::records(&lake.object(list).await.unwrap()).unwrap().iter().map(|m| m["partition_spec_id"].as_i64().unwrap()).collect();
            assert_eq!(ids, [0, 1, 2, 4].into());
            // (audit 11-21 H1: one ALTER that changes the spec and publishes the table; its files before keep their own spec
            // as published, so a round doesn't read a one-field part under the two-field spec and fail)
            for sql in [
                "CREATE TABLE c (id BIGINT, ts TIMESTAMP) WITH (partition_by = 'day(ts)')",
                "INSERT INTO c SELECT value, to_timestamp_seconds(1794657600 + value * 3600) FROM range(1, 41)",
                "ALTER TABLE c SET (partition_by = 'bucket(4, id), day(ts)', publish = 'iceberg')",
                "INSERT INTO c SELECT value, to_timestamp_seconds(1794657600 + value * 3600) FROM range(41, 61)",
            ] {
                let stmt = crate::write::parse(sql).unwrap();
                crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                app.tier_all(0).await.unwrap();
            }
            crate::outside::publish_all(&lake).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("c")).await.unwrap().unwrap();
            let dir = format!("data/{}/metadata", meta.folder("c"));
            let v = String::from_utf8(lake.object(&format!("{dir}/version-hint.text")).await.unwrap().to_vec()).unwrap();
            let body: serde_json::Value = serde_json::from_slice(&lake.object(&format!("{dir}/v{v}.metadata.json")).await.unwrap()).unwrap();
            let list = body["snapshots"].as_array().unwrap().last().unwrap()["manifest-list"].as_str().unwrap().to_string();
            let list = list.strip_prefix(&lake.full("")).unwrap_or(&list);
            let manifests = crate::avro::records(&lake.object(list).await.unwrap()).unwrap();
            let ids: std::collections::BTreeSet<i64> = manifests.iter().map(|m| m["partition_spec_id"].as_i64().unwrap()).collect();
            assert_eq!((ids, body["default-spec-id"].as_i64()), ([1, 2].into(), Some(2)));
            let rows: i64 = manifests.iter().filter(|m| m["content"].as_i64() == Some(0)).map(|m| m["added_rows_count"].as_i64().unwrap_or(0) + m["existing_rows_count"].as_i64().unwrap_or(0)).sum();
            assert_eq!(rows, 60);
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A MERGE's clauses in one join (`change::one_pass`, zip1128/M1), into a keyed and an append table: each row takes the
    /// first clause of its kind whose condition holds, a value is worked out only for the rows its clause takes (the
    /// UPDATE's `t.v / s.x` never sees the DELETE's x = 0), a clause's columns left out take their default, and a target
    /// row two source rows match is refused (21000; an UPDATE … FROM's words), with nothing written. An upsert of several
    /// rows takes it too.
    #[tokio::test]
    async fn a_merge_answers_as_its_clauses_do_in_one_join() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.map(|_| ()).map_err(|e| (crate::codes::of(&e).to_string(), format!("{e:#}")))
                }
            };
            let rows = |t: &str| {
                let (app, node, sql) = (app.clone(), node.clone(), format!("SELECT CAST(id AS TEXT) || ':' || coalesce(CAST(v AS TEXT), '-') || ':' || coalesce(CAST(s AS TEXT), '-') AS r FROM {t} ORDER BY id"));
                async move {
                    let b = app.query(&sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    b.iter().flat_map(|b| { let c = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8).unwrap(); (0..c.len()).map(move |i| c.as_string::<i32>().value(i).to_string()).collect::<Vec<_>>() }).collect::<Vec<_>>()
                }
            };
            for (t, key) in [("k", " PRIMARY KEY"), ("a", "")] {
                run(format!("CREATE TABLE {t} (id BIGINT{key}, v BIGINT, s TEXT DEFAULT 'none')")).await.unwrap();
                run(format!("INSERT INTO {t} VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd')")).await.unwrap();
                let merge = format!("MERGE INTO {t} USING (VALUES (1, 0), (2, 5), (3, 7), (5, 0), (6, 9)) AS s(id, x) ON {t}.id = s.id \
                    WHEN MATCHED AND s.x = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET v = {t}.v / s.x \
                    WHEN NOT MATCHED AND s.x > 0 THEN INSERT VALUES (s.id, s.x, 'new') WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)");
                run(merge).await.unwrap_or_else(|e| panic!("{t}: {e:?}"));
                assert_eq!(rows(t).await, ["2:4:b", "3:4:c", "4:40:d", "5:-:none", "6:9:new"], "{t}");
                for (twice, code, words) in [
                    (format!("MERGE INTO {t} USING (VALUES (2), (2)) AS s(id) ON {t}.id = s.id WHEN MATCHED THEN UPDATE SET v = 0 WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)"), "21000", "MERGE command cannot affect row a second time"),
                    (format!("UPDATE {t} SET v = 0 FROM (VALUES (4), (4)) AS s(id) WHERE {t}.id = s.id"), "", "matches more than one source row"),
                    // (a NOT MATCHED clause sees the source alone: the target's columns aren't NULL there, they aren't in scope)
                    (format!("MERGE INTO {t} USING (VALUES (8, 1)) AS s(id, x) ON {t}.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.id, {t}.v, 'z')"), "", "No field named"),
                ] {
                    let (got, why) = run(twice.clone()).await.expect_err(&twice);
                    assert!(why.contains(words) && (code.is_empty() || got == code), "{twice}: {got} {why}");
                }
                assert_eq!(rows(t).await, ["2:4:b", "3:4:c", "4:40:d", "5:-:none", "6:9:new"], "{t}: nothing written");
                // (dbt's MERGE: a NOT MATCHED clause's bare names are the source's, the one table it sees, though the target has them too)
                let dbt = format!("merge into {t} as DBT_INTERNAL_DEST using (VALUES (6, 60, 'six'), (9, 90, 'nine')) as DBT_INTERNAL_SOURCE(id, v, s) \
                    on (DBT_INTERNAL_SOURCE.id = DBT_INTERNAL_DEST.id) when matched then update set v = DBT_INTERNAL_SOURCE.v \
                    when not matched then insert (id, v, s) values (id, v, s)");
                run(dbt).await.unwrap_or_else(|e| panic!("{t}: {e:?}"));
                assert_eq!(rows(t).await, ["2:4:b", "3:4:c", "4:40:d", "5:-:none", "6:60:new", "9:90:nine"], "{t}");
            }
            run("INSERT INTO k VALUES (2, 1, 'u'), (4, 2, 'u'), (7, 7, 'n') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v, s = EXCLUDED.s WHERE k.v > 10".into()).await.unwrap();
            assert_eq!(rows("k").await, ["2:4:b", "3:4:c", "4:2:u", "5:-:none", "6:60:new", "7:7:n", "9:90:nine"]);
            // As lazy as Postgres (11-29 audit M1): a clause's WHEN is worked out only for the rows of its kind no earlier clause
            // took, so a NOT MATCHED's `10 / s.d` never meets a matched row's 0, nor a second MATCHED's `100 / (v - 4)` a row the
            // first took; nor where the clauses run one by one (a NOT MATCHED BY SOURCE), nor in a boolean's value (11-30 audit
            // M1). A WHEN or ON with a volatile function is refused (0A000): each column and each clause works a condition out
            // again. (L1) A target row two source rows match is refused only when a WHEN MATCHED takes it twice: one only NOT
            // MATCHED clauses look at, or a second match no clause takes, changes nothing.
            for (t, key) in [("mk", " PRIMARY KEY"), ("ma", "")] {
                run(format!("CREATE TABLE {t} (id BIGINT{key}, v BIGINT, s TEXT DEFAULT 'none')")).await.unwrap();
                run(format!("INSERT INTO {t} VALUES (1, 4, 'a'), (2, 4, 'b'), (3, 40, 'c')")).await.unwrap();
                for sql in [
                    format!("MERGE INTO {t} USING (VALUES (1, 0), (11, 2)) AS s(id, d) ON {t}.id = s.id WHEN MATCHED THEN UPDATE SET s = 'm' WHEN NOT MATCHED AND 10 / s.d > 1 THEN INSERT VALUES (s.id, s.d, 'n')"),
                    format!("MERGE INTO {t} USING (VALUES (2), (3)) AS s(id) ON {t}.id = s.id WHEN MATCHED AND {t}.v = 4 THEN UPDATE SET s = 'four' WHEN MATCHED AND 100 / ({t}.v - 4) > 0 THEN UPDATE SET v = 41"),
                    format!("MERGE INTO {t} USING (VALUES (1, 5), (1, 6)) AS s(id, x) ON {t}.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.x, 'z')"),
                    format!("MERGE INTO {t} USING (VALUES (2, 1), (2, 2)) AS s(id, x) ON {t}.id = s.id WHEN MATCHED AND s.x = 1 THEN UPDATE SET v = 5"),
                    format!("MERGE INTO {t} USING (VALUES (2), (3)) AS s(id) ON {t}.id = s.id WHEN MATCHED AND {t}.v = 5 THEN UPDATE SET s = 'five' WHEN MATCHED AND 100 / ({t}.v - 5) > 0 THEN UPDATE SET s = 'big' WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                ] {
                    run(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
                }
                assert_eq!(rows(t).await, ["1:4:m", "2:5:five", "3:41:big", "11:2:n"], "{t}");
                for sql in [
                    format!("MERGE INTO {t} USING (VALUES (11, 3)) AS s(id, x) ON {t}.id = s.id WHEN MATCHED AND random() < 2 THEN UPDATE SET v = s.x WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.x, 'r')"),
                    format!("MERGE INTO {t} USING (VALUES (11, 3)) AS s(id, x) ON {t}.id = s.id AND random() < 2 WHEN MATCHED THEN UPDATE SET v = s.x"),
                    format!("MERGE INTO {t} USING (VALUES (11, 3)) AS s(id, x) ON {t}.id = s.id WHEN MATCHED AND (SELECT random()) < 2 THEN DELETE WHEN NOT MATCHED BY SOURCE THEN DELETE"),
                    // (a source that draws one, read by each clause in turn: 12-01 audit M1)
                    format!("MERGE INTO {t} USING (SELECT id, random() AS r FROM (VALUES (2), (3)) AS v(id)) AS s ON {t}.id = s.id WHEN MATCHED AND s.r < 0.5 THEN DELETE WHEN MATCHED THEN UPDATE SET s = 'kept' WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                    // (one no WHEN MATCHED looks at twice, and one in a view, its query inlined as the MERGE is planned)
                    format!("MERGE INTO {t} USING (SELECT id, random() AS r FROM (VALUES (2), (12)) AS v(id)) AS s ON {t}.id = s.id WHEN NOT MATCHED AND s.r < 0.5 THEN INSERT VALUES (s.id, 0, 'x') WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                    format!("MERGE INTO {t} USING {t}rv AS s ON {t}.id = s.id WHEN MATCHED AND s.r < 0.5 THEN DELETE WHEN MATCHED THEN UPDATE SET s = 'kept' WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                ] {
                    if sql.contains(&format!("{t}rv")) {
                        run(format!("CREATE VIEW {t}rv AS SELECT id, random() AS r FROM (VALUES (2), (3)) AS v(id)")).await.unwrap();
                    }
                    let (got, why) = run(sql.clone()).await.expect_err("volatile");
                    assert!(got == "0A000" && why.contains("volatile function"), "{sql}: {got} {why}");
                }
                assert_eq!(rows(t).await, ["1:4:m", "2:5:five", "3:41:big", "11:2:n"], "{t}: refused, nothing written");
                // (but ON false matches nothing: its NOT MATCHED BY SOURCE clauses take every target row and read no source row,
                // and one NOT MATCHED clause reads each source row once, so a source that draws is taken; pondra.spark's
                // insertInto(overwrite=True) of a frame with rand(): 12-02 audit M5)
                run(format!("CREATE TABLE {t}o (id BIGINT{key}, v BIGINT, s TEXT)")).await.unwrap();
                run(format!("INSERT INTO {t}o VALUES (1, 1, 'old')")).await.unwrap();
                let drawn = format!("MERGE INTO {t}o USING (SELECT id, random() AS r FROM (VALUES (2), (3)) AS v(id)) AS s ON false WHEN NOT MATCHED THEN INSERT VALUES (s.id, CAST(s.r * 0 AS BIGINT), 'drawn') WHEN NOT MATCHED BY SOURCE THEN DELETE");
                run(drawn.clone()).await.unwrap_or_else(|e| panic!("{drawn}: {e:?}"));
                assert_eq!(rows(&format!("{t}o")).await, ["2:0:drawn", "3:0:drawn"]);
                let two = drawn.replace("WHEN NOT MATCHED THEN", "WHEN NOT MATCHED AND s.r < 0.5 THEN INSERT VALUES (s.id, 1, 'low') WHEN NOT MATCHED THEN");
                let (got, why) = run(two.clone()).await.expect_err("two NOT MATCHED clauses read a drawn row twice");
                assert!(got == "0A000" && why.contains("volatile function"), "{two}: {got} {why}");
                // (where the clauses run one by one, a WHEN of one side's columns is still worked out only on rows of its kind:
                // never under the join, on a matched row's 0 or an unmatched one's)
                for sql in [
                    format!("MERGE INTO {t} USING (VALUES (1, 0), (12, 2)) AS s(id, d) ON {t}.id = s.id WHEN NOT MATCHED AND 10 / s.d > 1 THEN INSERT VALUES (s.id, s.d, 'p') WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                    format!("MERGE INTO {t} USING (VALUES (1, 5), (13, 0)) AS s(id, d) ON {t}.id = s.id WHEN MATCHED AND 10 / s.d > 1 THEN UPDATE SET s = 'q' WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                    format!("MERGE INTO {t} USING (VALUES (2)) AS s(id) ON {t}.id = s.id WHEN NOT MATCHED BY SOURCE AND 100 / ({t}.v - 5) < -50 THEN DELETE"),
                    // (and from a table with no alias, its names bare or with its schema: 12-01 audit M1)
                    format!("MERGE INTO {t} USING {t}s.src ON {t}.id = {t}s.src.id WHEN NOT MATCHED AND 10 / d > 1 THEN INSERT VALUES ({t}s.src.id, {t}s.src.d, 'u') WHEN NOT MATCHED BY SOURCE AND {t}.id = 99 THEN DELETE"),
                ] {
                    if sql.contains(&format!("{t}s.src")) {
                        run(format!("CREATE SCHEMA {t}s")).await.unwrap();
                        run(format!("CREATE TABLE {t}s.src (id BIGINT, d BIGINT)")).await.unwrap();
                        run(format!("INSERT INTO {t}s.src VALUES (2, 0), (14, 2)")).await.unwrap();
                    }
                    run(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
                }
                assert_eq!(rows(t).await, ["2:5:five", "3:41:big", "11:2:n", "12:2:p", "14:2:u"], "{t}: one by one");
                run(format!("CREATE TABLE {t}b (id BIGINT{key}, v BIGINT, s BOOLEAN)")).await.unwrap();
                run(format!("INSERT INTO {t}b VALUES (1, 4, NULL), (2, 6, NULL)")).await.unwrap();
                run(format!("MERGE INTO {t}b USING (VALUES (1), (2), (7)) AS s(id) ON {t}b.id = s.id WHEN MATCHED AND {t}b.v <> 4 THEN UPDATE SET s = (100 / ({t}b.v - 4) > 0) WHEN NOT MATCHED THEN INSERT VALUES (s.id, 0, false)")).await.unwrap_or_else(|e| panic!("{t}b: {e:?}"));
                assert_eq!(rows(&format!("{t}b")).await, ["1:4:-", "2:6:true", "7:0:false"], "{t}b");
                // (a source that reads the target with `*`: the table's columns, not the system columns its queries name for
                // the target, in one pass and one by one: L1's 12-01 report)
                for (id, by_source) in [(107, ""), (108, &*format!(" WHEN NOT MATCHED BY SOURCE AND {t}b.id = 99 THEN DELETE"))] {
                    let sql = format!("MERGE INTO {t}b USING (SELECT * FROM {t}b WHERE id = 7) AS c(i, w, x) ON false WHEN NOT MATCHED THEN INSERT VALUES (c.i + {}, c.w, c.x){by_source}", id - 7);
                    run(sql.clone()).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
                }
                assert_eq!(rows(&format!("{t}b")).await, ["1:4:-", "2:6:true", "7:0:false", "107:0:false", "108:0:false"], "{t}b: *");
                let (got, why) = run(format!("MERGE INTO {t} USING (VALUES (2, 1), (2, 1)) AS s(id, x) ON {t}.id = s.id WHEN MATCHED AND s.x = 1 THEN UPDATE SET v = 6")).await.expect_err("twice");
                assert!(got == "21000" && why.contains("MERGE command cannot affect row a second time"), "{t}: {got} {why}");
            }
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A MERGE's INSERT in a Spark session's zone reads its text and dates there (`spark_stored`, as the Spark front marks its
    /// values), through the one join a MERGE's clauses take (`change::one_pass`, whose CASE drops a value's marks) and a MERGE
    /// of an INSERT alone, into a keyed and an append table; its UPDATE's SET is read as a comparison with the column reads it
    /// (`spark_compared`) (12-05 audit H3). Los Angeles is UTC-8 in January: its 10:00 is 18:00 UTC, its midnight 08:00.
    #[tokio::test]
    async fn a_merges_insert_in_a_spark_zone_reads_its_text_there() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.map(|_| ()).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
                }
            };
            let rows = |t: &str| {
                let (app, node, sql) = (app.clone(), node.clone(), format!("SELECT CAST(id AS TEXT) || ':' || CAST(CAST(date_part('epoch', ts) AS BIGINT) AS TEXT) AS r FROM {t} ORDER BY id"));
                async move {
                    let b = app.query(&sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    b.iter().flat_map(|b| { let c = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8).unwrap(); (0..c.len()).map(move |i| c.as_string::<i32>().value(i).to_string()).collect::<Vec<_>>() }).collect::<Vec<_>>()
                }
            };
            let z = "'America/Los_Angeles'";
            for (t, key) in [("zk", " PRIMARY KEY"), ("za", "")] {
                run(format!("CREATE TABLE {t} (id BIGINT{key}, ts TIMESTAMP)")).await;
                run(format!("INSERT INTO {t} VALUES (2, TIMESTAMP '2024-01-01 00:00:00')")).await;
                run(format!("MERGE INTO {t} AS x USING (VALUES (8, '2024-01-08 10:00:00'), (2, '2024-01-09 10:00:00')) AS s(id, v) ON x.id = s.id \
                    WHEN MATCHED THEN UPDATE SET ts = spark_compared(s.v, x.ts, {z}) WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (spark_stored(s.id, {z}), spark_stored(s.v, {z}))")).await;
                run(format!("MERGE INTO {t} AS x USING (VALUES (9, DATE '2024-01-10')) AS s(id, d) ON x.id = s.id \
                    WHEN NOT MATCHED THEN INSERT (id, ts) VALUES (spark_stored(s.id, {z}), spark_stored(s.d, {z}))")).await;
                assert_eq!(rows(t).await, ["2:1704823200", "8:1704736800", "9:1704873600"], "{t}");
            }
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A table's or a view's columns made from a `*` over two tables that share a name are refused (42701), as Postgres refuses
    /// them; the tree alone doesn't show it (12-11 audit L10). Named apart, or through USING, they are made.
    #[tokio::test]
    async fn a_star_over_two_tables_sharing_a_name_makes_no_table() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE a (id BIGINT, x BIGINT)", "CREATE TABLE b (id BIGINT, y BIGINT)", "INSERT INTO a VALUES (1, 2)", "INSERT INTO b VALUES (1, 3)"] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            for made in ["CREATE TABLE ab AS", "CREATE VIEW ab AS", "CREATE MATERIALIZED VIEW ab AS"] {
                let e = run_sql(&app, &node, &format!("{made} SELECT * FROM a JOIN b ON a.id = b.id")).await.expect_err(made);
                assert_eq!((crate::codes::of(&e), format!("{e:#}").contains("column \"id\" specified more than once")), ("42701", true), "{made}: {e:#}");
            }
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'ab'").await.unwrap(), "0", "nothing made");
            run_sql(&app, &node, "CREATE TABLE ab AS SELECT * FROM a JOIN b USING (id)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT id, x, y FROM ab").await.unwrap(), "1 2 3");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// Text that names an offset is the instant it names in a Spark session in UTC, where none is given, as in Paris (12-09 audit
    /// H2): written by INSERT VALUES, INSERT SELECT, a cast, a TIMESTAMP literal and UPDATE's SET, and found by a comparison.
    /// Text with no offset is wall-clock time in the zone. 2024-01-02 03:04:05+02 is 01:04:05 UTC; 03:04:05 in Paris 02:04:05 UTC.
    #[tokio::test]
    async fn offset_text_is_one_instant_in_every_spark_zone() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let query = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let b = app.query(&sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    b.iter().flat_map(|b| { let c = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8).unwrap(); (0..c.len()).map(move |i| c.as_string::<i32>().value(i).to_string()).collect::<Vec<_>>() }).collect::<Vec<_>>()
                }
            };
            let o = "'2024-01-02 03:04:05+02'";
            for (zone, t, local) in [(None, "zu", 1704164645), (Some("Europe/Paris"), "zp", 1704161045)] {
                let spark = |sql: String| match zone {
                    Some(z) => crate::sparksql::statements_set(&sql, &[Some(z)]),
                    None => crate::sparksql::statements(&sql),
                }
                .unwrap()
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>();
                let run = |sql: String| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                        crate::write::on_node(&app, stmt, None, &node).await.map(|_| ()).unwrap_or_else(|e| panic!("{sql}: {e:#}"))
                    }
                };
                run(format!("CREATE TABLE {t} (id BIGINT, ts TIMESTAMP, s TEXT)")).await;
                for sql in [
                    format!("INSERT INTO {t} VALUES (1, {o}, {o}), (6, '2024-01-02 03:04:05', NULL)"),
                    format!("INSERT INTO {t} SELECT 2, s, s FROM {t} WHERE id = 1"),
                    format!("INSERT INTO {t} SELECT 3, CAST(s AS TIMESTAMP), s FROM {t} WHERE id = 1"),
                    format!("INSERT INTO {t} VALUES (4, TIMESTAMP {o}, {o}), (5, NULL, {o})"),
                    format!("UPDATE {t} SET ts = s WHERE id = 5"),
                ] {
                    for each in spark(sql) {
                        run(each).await;
                    }
                }
                let epochs = query(format!("SELECT CAST(id AS TEXT) || ':' || CAST(CAST(date_part('epoch', ts) AS BIGINT) AS TEXT) AS r FROM {t} ORDER BY id")).await;
                let instant = |id: u8| format!("{id}:1704157445");
                assert_eq!(epochs, [instant(1), instant(2), instant(3), instant(4), instant(5), format!("6:{local}")], "{zone:?}");
                let found = spark(format!("SELECT count(*) AS n FROM {t} WHERE ts = {o}")).remove(0);
                assert_eq!(query(found).await, ["5"], "{zone:?}");
            }
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A statement runs on a task without its session's tables of functions (`query::task_with_peak`): its calls were bound as
    /// it was planned, ours and the Spark front's, scalar and aggregate alike. A plan that lists them keeps them: DataFusion's
    /// `information_schema.routines`, read through a view (which the Postgres door's listing doesn't stand in for).
    #[tokio::test]
    async fn a_statement_runs_its_calls_without_its_sessions_tables_of_functions() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            run("CREATE TABLE calls (g BIGINT, v BIGINT, s TEXT)").await.unwrap();
            run("INSERT INTO calls VALUES (1, 2, 'ab cd'), (1, 3, 'x'), (2, 5, NULL)").await.unwrap();
            let ask = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let batches = app.query(&sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    let text = |c: &dyn Array| datafusion::arrow::compute::cast(c, &datafusion::arrow::datatypes::DataType::Utf8).unwrap();
                    batches.iter().flat_map(|b| {
                        let columns: Vec<_> = b.columns().iter().map(|c| text(c.as_ref())).collect();
                        (0..b.num_rows()).map(move |i| columns.iter().map(|c| if c.is_null(i) { String::new() } else { c.as_string::<i32>().value(i).to_string() }).collect::<Vec<_>>().join("|"))
                    }).collect::<Vec<_>>()
                }
            };
            // (ours: a scalar and an aggregate)
            assert_eq!(ask("SELECT g, safe_divide(sum(v), 2) AS h, CAST(product(v) AS BIGINT) AS p FROM calls GROUP BY g ORDER BY g".into()).await, ["1|2.5|6", "2|2.5|5"]);
            // (the Spark front's: its sum and its initcap)
            let spark = crate::sparksql::statements("SELECT g, sum(v) AS t, max(initcap(s)) AS i FROM calls GROUP BY g ORDER BY g").unwrap().remove(0).to_string();
            assert!(spark.contains("spark_sum") && spark.contains("spark_initcap"), "{spark}");
            assert_eq!(ask(spark).await, ["1|5|X", "2|5|"]);
            run("CREATE VIEW listed AS SELECT routine_name FROM information_schema.routines").await.unwrap();
            assert_eq!(ask("SELECT count(*) > 0 AS found FROM listed WHERE routine_name = 'safe_divide'".into()).await, ["true"]);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A bulk INSERT … SELECT's rows (`write::write_rows`, which COPY INTO and a member's share of a spread INSERT write through
    /// too) are shaped as every other write's (`rules::shape`, step 9 piece 2d-ii): by position into the table's live columns,
    /// a renamed one's and one added after a drop (stored `a~2`) too, the columns left out taking their DEFAULT, cast as an
    /// INSERT's values are (2.6 into an INT is 3: the plan's cast made it 2), each CHECK met under SQL's names, a value that
    /// won't go refused in Postgres's words, and `now()` in a DEFAULT the SELECT's own, one instant for every batch.
    #[tokio::test]
    async fn a_bulk_inserts_rows_are_shaped_as_every_writes() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| {
                let (app, node, sql) = (app.clone(), node.clone(), sql.to_string());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.map(|_| ()).map_err(|e| (crate::codes::of(&e).to_string(), format!("{e:#}")))
                }
            };
            // (each row's first column as text, NULL as `-`)
            let text = |sql: &str| {
                let (app, node, sql) = (app.clone(), node.clone(), sql.to_string());
                async move {
                    let b = app.query(&sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    let text = |c: &dyn Array| datafusion::arrow::compute::cast(c, &datafusion::arrow::datatypes::DataType::Utf8).unwrap();
                    b.iter().flat_map(|b| { let c = text(b.column(0).as_ref()); (0..c.len()).map(move |i| match c.is_valid(i) { true => c.as_string::<i32>().value(i).to_string(), false => "-".into() }).collect::<Vec<_>>() }).collect::<Vec<_>>()
                }
            };
            for sql in ["CREATE TABLE r (a BIGINT, b BIGINT, c TEXT, CONSTRAINT positive CHECK (b > 0))", "ALTER TABLE r DROP COLUMN a", "ALTER TABLE r RENAME COLUMN b TO n", "ALTER TABLE r RENAME COLUMN c TO b", "ALTER TABLE r ADD COLUMN a INT", "ALTER TABLE r ALTER COLUMN a SET DEFAULT 2.6"] {
                run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            }
            run("INSERT INTO r SELECT value + 1, 'x' FROM range(2)").await.unwrap();
            run("INSERT INTO r SELECT 5, 'y', 4").await.unwrap();
            assert_eq!(text("SELECT n || ':' || b || ':' || a FROM r ORDER BY n").await, ["1:x:3", "2:x:3", "5:y:4"]);
            for (sql, code, words) in [
                ("INSERT INTO r SELECT 0, 'z'", "23514", "violates check constraint \"positive\""),
                ("INSERT INTO r SELECT 6, 'z', 3000000000", "22003", "out of range"),
                ("INSERT INTO r SELECT 'six', 'z'", "22P02", "invalid input syntax for type bigint"),
                ("INSERT INTO r SELECT 6, 'z', 1, 2", "42601", "more expressions than target columns"),
            ] {
                let (got, why) = run(sql).await.expect_err(sql);
                assert!(got == code && why.contains(words), "{sql}: {got} {why}");
            }
            assert_eq!(text("SELECT count(*) FROM r").await, ["3"], "nothing written");
            // (a jsonb column added after a drop: its refusal names it as SQL does, not as stored)
            for sql in ["CREATE TABLE j (id BIGINT, doc JSONB)", "ALTER TABLE j DROP COLUMN doc", "ALTER TABLE j ADD COLUMN doc JSONB"] {
                run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            }
            run(r#"INSERT INTO j SELECT 1, '{"b": 1,  "a": 2}'"#).await.unwrap();
            assert_eq!(text("SELECT CAST(doc AS TEXT) FROM j").await, [r#"{"a": 2, "b": 1}"#], "written as jsonb writes it");
            let (got, why) = run("INSERT INTO j SELECT 2, '{nope'").await.expect_err("not JSON");
            assert!(got == "22P02" && why.contains("json") && !why.contains("doc~"), "{got} {why}");
            // (more than one batch: one instant, the SELECT's, and a uuid of each row's own)
            run("CREATE TABLE w (id BIGINT, s TIMESTAMPTZ, at TIMESTAMPTZ DEFAULT now(), u UUID DEFAULT uuid())").await.unwrap();
            run("INSERT INTO w SELECT value, now() FROM range(20000)").await.unwrap();
            assert_eq!(text("SELECT count(*) FROM w WHERE s = at").await, ["20000"], "now() is the SELECT's");
            assert_eq!(text("SELECT count(DISTINCT at) FROM w").await, ["1"]);
            assert_eq!(text("SELECT count(DISTINCT u) FROM w").await, ["20000"]);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A table's JSON column is marked as one where queries plan over it (`TableMeta::read_schema`, step 5 piece 14c,
    /// E1): from its rows in memory and from its files, and through a view. Every write that
    /// reads the table back (an UPDATE, a DELETE, an INSERT … SELECT from itself, a CREATE TABLE AS, a tiering round, a
    /// union with text) takes the marked columns as before. (Here, with the node: an UPDATE needs the leader's sequencer.)
    #[tokio::test]
    async fn a_tables_json_column_is_marked_where_queries_plan_over_it() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            // (each answer's columns, first row, as text, and its rows: `arrow_metadata` reads a field's mark as planned)
            let first = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let b = app.query(sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    let b = datafusion::arrow::compute::concat_batches(&b[0].schema(), &b).unwrap();
                    let text = |c: &dyn Array| datafusion::arrow::compute::cast(c, &datafusion::arrow::datatypes::DataType::Utf8).unwrap();
                    let row = b.columns().iter().map(|c| text(c.as_ref())).map(|c| c.as_string::<i32>().is_valid(0).then(|| c.as_string::<i32>().value(0).to_string())).collect::<Vec<_>>();
                    (row, b.num_rows())
                }
            };
            let s = |v: &str| Some(v.to_string());
            let marked = "SELECT arrow_metadata(doc, 'pg_type'), arrow_metadata(js, 'pg_type'), arrow_metadata(t, 'pg_type') FROM j WHERE id = 1";
            run("CREATE TABLE j (id BIGINT, doc JSONB, js JSON, t TEXT)").await;
            run(r#"INSERT INTO j VALUES (1, '{"a": 1}', '{"b": 2}', 'x'), (2, '{"a": 2}', '[3]', 'y')"#).await;
            let want = (vec![s("jsonb"), s("json"), None], 1);
            assert_eq!(first(marked).await, want, "its rows in memory");
            app.tier_all(0).await.unwrap();
            assert_eq!(first(marked).await, want, "its rows in a file");
            run(r#"UPDATE j SET doc = '{"a": 3}' WHERE id = 2"#).await;
            run("DELETE FROM j WHERE id = 1").await;
            run("INSERT INTO j SELECT id + 10, doc, js, t FROM j").await;
            run("CREATE TABLE c AS SELECT * FROM j").await;
            run("CREATE VIEW v AS SELECT id, doc FROM j").await;
            app.tier_all(0).await.unwrap();
            assert_eq!(first("SELECT doc FROM j ORDER BY id").await, (vec![s(r#"{"a": 3}"#)], 2));
            assert_eq!(first("SELECT count(*) FROM c").await.0, vec![s("2")]);
            assert_eq!(first("SELECT arrow_metadata(doc, 'pg_type') FROM v").await, (vec![s("jsonb")], 2), "through a view");
            run("CREATE TABLE k (u UUID)").await;
            run("INSERT INTO k VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')").await;
            assert_eq!(first("SELECT arrow_metadata(u, 'pg_type') FROM k").await, (vec![s("uuid")], 1), "a uuid column, marked by its entry too");
            assert_eq!(first("SELECT doc FROM j UNION ALL SELECT t FROM j").await.1, 4);
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A keyed table's files keep their columns' ranges (step 5 piece 11a), and its reads skip a file they rule out,
    /// unopened, for a filter on any column: each part of the merge on read is filtered alone (`query::upsert_view`). The
    /// answers stay whole: an update's newest version, in a file a filter on another column skips, still shadows the old
    /// one that filter finds. The lake moves to format 8 before the last round, so its files keep their ranges in both forms,
    /// text and typed (`bounds::Ranged`), as a lake upgraded keeps them until its files are rewritten. (Here, with the node:
    /// an UPDATE needs the leader's sequencer, and files its tiering.)
    #[tokio::test]
    async fn a_keyed_tables_reads_skip_the_files_their_ranges_rule_out() {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            let node = crate::auth::Principal::node();
            let run = |sql: String| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(&sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            crate::format::as_if_a_node_knew(&lake, crate::format::BOUNDS - 1); // (a node of a release before: the lake stays below 8 until moved here, and keeps no keyed past)
            run("CREATE TABLE k (id BIGINT, v BIGINT, PRIMARY KEY (id))".into()).await;
            for (lo, hi) in [(1, 1000), (1001, 2000)] {
                run(format!("INSERT INTO k SELECT value, value FROM range({lo}, {})", hi + 1)).await; // (v = id)
                app.tier_all(0).await.unwrap();
            }
            crate::format::alone(&lake).await.unwrap(); // (format 8 from here: the update's file keeps its ranges typed)
            run("UPDATE k SET v = -5 WHERE id = 5".into()).await;
            app.tier_all(0).await.unwrap();
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("k")).await.unwrap().unwrap();
            assert_eq!(meta.files.len(), 3, "a file a round: {:?}", meta.files.iter().map(|f| (f.ord, &f.stats, &f.bounds)).collect::<Vec<_>>());
            let ranges = |f: &crate::store::DataFile| (crate::bounds::Ranged::longs(f, "id"), crate::bounds::Ranged::longs(f, "v"));
            let newest = meta.files.iter().max_by_key(|f| f.ord).unwrap();
            assert_eq!(ranges(newest), (Some((5, 5)), Some((-5, -5))));
            assert!(newest.stats.is_empty() && !newest.bounds.is_empty(), "written at format 8: its ranges typed");
            assert!(meta.files.iter().filter(|f| f.ord != newest.ord).all(|f| f.bounds.is_empty() && !f.stats.is_empty()), "written before: as text");
            assert!(meta.files.iter().all(|f| f.sketch.is_empty()), "a keyed file's sketches would count a key's old versions");
            let count = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let skipped = || app.lake.node.metrics.files_skipped.load(std::sync::atomic::Ordering::Relaxed);
                    let before = skipped();
                    let b = app.query(sql, Some("0"), &node.scope).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    (b[0].column(0).as_primitive::<Int64Type>().value(0), skipped() - before)
                }
            };
            for (sql, rows, skips) in [
                ("SELECT count(*) FROM k WHERE id = 1500", 1, true),     // (the two files of ids 1-1000 and of 5 unopened)
                ("SELECT count(*) FROM k WHERE v = 5", 0, true),         // (id 5's old version, shadowed by a file it skips)
                ("SELECT count(*) FROM k WHERE v = -5", 1, true),
                ("SELECT count(*) FROM k WHERE v BETWEEN 1 AND 1000", 999, true),
                ("SELECT count(*) FROM k", 2000, false),
            ] {
                let (n, skipped) = count(sql).await;
                assert_eq!(n, rows, "{sql}");
                assert_eq!(skipped > 0, skips, "{sql}: {skipped} files skipped");
            }
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    #[test]
    fn a_claimed_page_refuses_a_second_claim_by_55006() {
        super::claim_page().expect("the first claim is taken");
        let refused = super::claim_page().expect_err("a second claim is refused while the first holds the page");
        assert_eq!(crate::codes::of(&refused), "55006");
        super::unclaim_page();
        super::claim_page().expect("the page is claimable again once it is given back");
        super::unclaim_page();
    }

    /// A page's lifecycle keeps how its member ended: a stop's 57P01 with why and the way out, said to the page's console;
    /// a restart's 57P03, after which the task that asked unwinds with `Restarting`. The first end is the one kept. It has no
    /// program and leads no other lake. (No page is claimed or opened here: `page::tests` says why. tests/page_lake.rs step 11
    /// runs a page through it.)
    #[test]
    fn a_page_life_keeps_its_first_end_and_unwinds_on_a_restart() {
        use crate::lifecycle::Lifecycle;
        static SAID: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
        fn said(line: &str) { SAID.lock().unwrap().push(line.to_string()) }
        let stopped = super::PageLife::new(Some(said));
        assert!(stopped.stopped().is_none(), "a member that lives has not ended");
        stopped.stop("a test's stop".into());
        let (code, words) = stopped.stopped().expect("a stop is kept");
        assert_eq!(code, "57P01");
        assert!(words.contains("a test's stop") && words.contains("open it again"), "{words}");
        assert_eq!(SAID.lock().unwrap().as_slice(), [words.clone()], "the stop is said to the page's console");
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| stopped.restart("a later restart", &[]))).expect_err("a restart doesn't return");
        assert!(unwound.downcast_ref::<super::Restarting>().is_some(), "it unwinds with Restarting");
        assert_eq!(stopped.stopped().map(|(c, _)| c), Some("57P01"), "the first end is the one kept");
        let restarted = super::PageLife::new(None);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| restarted.restart("a test's restart", &[])));
        let (code, words) = restarted.stopped().expect("a restart is kept");
        assert_eq!(code, "57P03");
        assert!(words.contains("a test's restart"), "{words}");
        assert!(restarted.program().is_err() && !restarted.one_off() && restarted.owns_process());
        let elsewhere = futures::executor::block_on(restarted.lead_elsewhere("s3://b/l", &Default::default())).expect_err("a page leads its own lake only");
        assert!(elsewhere.to_string().contains("s3://b/l"), "{elsewhere}");
    }

    /// A table's checks that don't fail a write (`TableMeta::expect`): `small` keeps a row it fails and counts it, `positive`
    /// leaves it out and keeps it in `pondra$rejects`. Given by hand, as no SQL words say them yet: the table's entry, the
    /// expectations' table, and the rejects' table, committed together.
    async fn give_checks(app: &crate::app::App, table: &str) {
        use crate::table_record::{Expect, OnViolation::{Drop, Keep}};
        let key = crate::store::table_key(table);
        let mut meta = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
        meta.expect = vec![Expect { name: "small".into(), check: "a < 100".into(), on: Keep, id: "k1".into() }, Expect { name: "positive".into(), check: "a > 0".into(), on: Drop, id: "d1".into() }];
        let mut puts = vec![(key, crate::store::json(&meta)), (crate::store::table_key(crate::views::EXPECTED), crate::store::json(&crate::views::expected_table(&app.lake)))];
        puts.extend(crate::rejects::made(&app.lake, None).await.unwrap());
        app.lake.cat.commit(puts, &[]).await.unwrap();
    }

    /// One statement of a session named `session`, run as a door runs it (`temp::named`); its error names the statement.
    /// Q3 (step 12): a column's tags follow its values, into a view and a view of that, and into the tables an `INSERT …
    /// SELECT`, a `CREATE TABLE … AS`, a task's statement and a `MERGE` fill, as `pondra.tags` shows them: `inherited`, with
    /// the column the tag is set on. A count of a tagged column takes none, an object's own tags don't follow, and a tag
    /// set on the column itself wins. A user who may read only the view sees its tag, the column it comes from unnamed.
    #[test]
    fn tags_follow_a_columns_values() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(tags_follow_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn tags_follow_steps() {
        use crate::users::{Access, Grant, On};
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            crate::format::alone(&lake).await.unwrap(); // (tags are kept from format 6: `about::lists_kept`)
            let node = crate::auth::Principal::node();
            let json = |b: Vec<datafusion::arrow::array::RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            for sql in [
                "CREATE TABLE people (id BIGINT, email TEXT, name TEXT)",
                "INSERT INTO people VALUES (1, 'a@x.com', 'ann'), (2, 'b@x.com', 'bob')",
                "ALTER TABLE people ALTER COLUMN email SET TAG pii = 'email'",
                "ALTER TABLE people SET TAG domain = 'crm'",
                "CREATE VIEW contacts AS SELECT id, lower(email) AS mail, name FROM people",
                "CREATE VIEW mails AS SELECT mail FROM contacts",
                "CREATE VIEW counted AS SELECT count(email) AS n FROM people",
                "CREATE TABLE copy (id BIGINT, address TEXT)",
                "INSERT INTO copy SELECT id, email FROM people",
                "CREATE TABLE made AS SELECT name, email AS e FROM people",
                "CREATE TABLE dim (id BIGINT PRIMARY KEY, email TEXT)",
                "MERGE INTO dim USING people s ON dim.id = s.id WHEN NOT MATCHED THEN INSERT (id, email) VALUES (s.id, s.email)",
                "CREATE TABLE own (id BIGINT, email TEXT)",
                "ALTER TABLE own ALTER COLUMN email SET TAG pii = 'address'",
                "INSERT INTO own SELECT id, email FROM people",
                "CREATE TABLE archive (who TEXT, contact TEXT)",
                "CREATE TASK nightly SCHEDULE 'cron 0 2 * * * UTC' AS INSERT INTO archive SELECT name, mail FROM contacts",
                "EXECUTE TASK nightly",
            ] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            // (the task runs as its tick does, aside: its rows, once there)
            Box::pin(crate::runs::ticks(app.clone())).await.unwrap();
            let archived = "SELECT count(*) AS n FROM archive";
            for _ in 0..200 {
                if json(Box::pin(app.query(archived, None, &node.scope)).await.unwrap())[0]["n"] == 2 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            assert_eq!(json(Box::pin(app.query(archived, None, &node.scope)).await.unwrap()), j!([{"n": 2}]), "the task ran");
            let tags = "SELECT object, column_name, tag, value, source FROM pondra.tags WHERE inherited ORDER BY object, column_name, tag";
            assert_eq!(json(Box::pin(app.query(tags, None, &node.scope)).await.unwrap()), j!([
                {"object": "archive", "column_name": "contact", "tag": "pii", "value": "email", "source": "people.email"},
                {"object": "contacts", "column_name": "mail", "tag": "pii", "value": "email", "source": "people.email"},
                {"object": "copy", "column_name": "address", "tag": "pii", "value": "email", "source": "people.email"},
                {"object": "dim", "column_name": "email", "tag": "pii", "value": "email", "source": "people.email"},
                {"object": "made", "column_name": "e", "tag": "pii", "value": "email", "source": "people.email"},
                {"object": "mails", "column_name": "mail", "tag": "pii", "value": "email", "source": "people.email"},
            ]), "a count (counted.n) takes none, nor do the names; own's email keeps its own pii; domain stays on people");
            let own = "SELECT value, inherited FROM pondra.tags WHERE object = 'own' AND tag = 'pii'";
            assert_eq!(json(Box::pin(app.query(own, None, &node.scope)).await.unwrap()), j!([{"value": "address", "inherited": false}]));
            // (a user who may read the view alone: its tag, not where it is set)
            let grants = std::sync::Arc::new(Access::granted(vec![Grant { privilege: "select".into(), on: On::Table("contacts".into()), columns: vec![], rows: None }]));
            let ann = crate::auth::Principal { name: "ann".into(), scope: crate::rights::Scope::granted(grants), ..crate::auth::Principal::of(crate::auth::Role::Read) }.asking();
            let seen = "SELECT object, column_name, tag, source FROM pondra.tags WHERE inherited";
            assert_eq!(json(Box::pin(app.query(seen, None, &ann.scope)).await.unwrap()), j!([{"object": "contacts", "column_name": "mail", "tag": "pii"}]));
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// A write's column lineage is noted once it ran (`column_lineage::note`, under the writer's rights): a refused `INSERT …
    /// SELECT` (its writer may not read the source) notes none, a ROLLBACK forgets what its transaction's writes would
    /// note, and a COMMIT notes what `t`'s column came from.
    #[test]
    fn a_refused_or_rolled_back_write_notes_no_lineage() {
        // (a debug build's write path and this test's frames pass a test thread's 8 MiB: `monitors_steps`)
        std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(refused_write_steps()))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn refused_write_steps() {
        use crate::users::{Access, Grant, On};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let lake = app.lake.clone();
            crate::format::alone(&lake).await.unwrap(); // (tags are kept from format 6: `about::lists_kept`)
            for sql in ["CREATE TABLE hidden_hr (ssn VARCHAR)", "INSERT INTO hidden_hr VALUES ('123')", "ALTER TABLE hidden_hr ALTER COLUMN ssn SET TAG pii = 'ssn'", "CREATE TABLE t (c VARCHAR)"] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            // (ann may write t, and may not read hidden_hr)
            let grants = std::sync::Arc::new(Access::granted(vec![Grant { privilege: "insert".into(), on: On::Table("t".into()), columns: vec![], rows: None }]));
            let ann = crate::auth::Principal { name: "ann".into(), scope: crate::rights::Scope::granted(grants), ..crate::auth::Principal::of(crate::auth::Role::Write) }.asking();
            let refused = crate::write::parse("INSERT INTO t SELECT ssn FROM hidden_hr").unwrap();
            assert!(Box::pin(crate::write::on_node(&app, refused, None, &ann)).await.is_err(), "a write from a table its writer may not read: refused");
            assert!(fed_of_t(&app).await.is_empty(), "a refused write notes no lineage");
            for sql in ["BEGIN", "INSERT INTO t SELECT ssn FROM hidden_hr", "ROLLBACK"] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            assert!(fed_of_t(&app).await.is_empty(), "a ROLLBACK notes no lineage");
            for sql in ["BEGIN", "INSERT INTO t SELECT ssn FROM hidden_hr", "COMMIT"] {
                Box::pin(in_session(&app, "s", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            assert_eq!(fed_of_t(&app).await, [("hidden_hr".to_string(), "ssn".to_string())], "a COMMIT notes what t's column came from");
            marks.abort();
            crate::memory_lake::forget_memory(&lake.url);
        })
        .await
    }

    /// An answer of Postgres's catalog is remembered (L1, for the Data tree's refresh): under the lake's catalog version, its
    /// speaker and the databases attached, so asked again it is the same answer, and after a new table, as another speaker
    /// or in a session with a temporary table it is another (or none). One that sizes tables by the log's rows never is.
    /// `pondra.parts` likewise, but not while a view reads files.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catalog_answer_is_remembered_under_its_speaker_and_version() {
        use futures::TryStreamExt;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let (scope, q) = (&node.scope, "SELECT relname FROM pg_catalog.pg_class");
            // (the answer as the door sends it, and whether a remembered one: `chosen`'s note)
            let run = |sql: &'static str| {
                let (app, node) = (&app, node.clone());
                async move {
                    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                    let who = crate::routines::Who::signed(node.clone(), node.role, false);
                    let (answer, chosen) = crate::chosen::recorded(crate::statement::run(app, req, crate::statement::How::NONE, who, crate::answer::Takes::Format { format: Some("json"), rows: None })).await;
                    let body: Vec<bytes::Bytes> = answer.unwrap_or_else(|e| panic!("{sql}: {e:#}")).expect("an answer").encoded().try_collect().await.unwrap();
                    (body.concat(), chosen.iter().any(|c| c.starts_with("remembered")))
                }
            };
            let first = app.remembers(q, scope).await.expect("remembered");
            assert_eq!(app.remembers(q, scope).await, Some(first), "asked again: the same");
            let (one, _) = run(q).await;
            let (again, kept) = run(q).await;
            assert!(kept && again == one, "through the door, asked again: remembered (kept under the version it is found by)");
            assert!(!matches!(crate::pg_catalog::speaking_as("ann", false, app.remembers(q, scope)).await, Some(v) if v == first), "another speaker's is its own");
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (x BIGINT)").unwrap(), None, &node).await.unwrap();
            assert!(!matches!(app.remembers(q, scope).await, Some(v) if v == first), "a new table: another answer");
            let (now, kept) = run(q).await;
            assert!(!kept && now.windows(3).any(|w| w == b"\"t\""), "through the door, after a new table: made again, with it");
            assert_eq!(app.remembers("SELECT relname, reltuples FROM pg_catalog.pg_class", scope).await, None, "sized by the log's rows: never");
            in_session(&app, "s1", "CREATE TEMP TABLE tmp (a INT)").await.unwrap();
            let in_s1 = crate::temp::SESSION.scope(crate::temp::named(&app.lake, Some("s1".into())), app.remembers(q, scope)).await;
            assert_eq!(in_s1, None, "a session with its own tables, made with no commit: never");
            // (pondra.parts, every column as the catalog lists them, is too; not while a view reads files, whose columns are
            // the files', which change with no commit)
            let parts = "SELECT object, name FROM pondra.parts";
            assert!(app.remembers(parts, scope).await.is_some(), "pondra.parts: remembered");
            // (a view of files as CREATE EXTERNAL TABLE stores it: a node here may not name a path on its own disk)
            let f = crate::ddl::StoredView { sql: "SELECT 1 AS a".into(), external: true, facts: vec![], authored: None, about: Default::default(), own: Default::default(), questions: vec![] };
            app.lake.cat.commit(vec![(crate::ddl::query_key("f"), crate::store::json(&f))], &[]).await.unwrap();
            assert_eq!(app.remembers(parts, scope).await, None, "a view of a file: its columns move with no commit");
            assert!(app.remembers("SELECT relname FROM pg_catalog.pg_class", scope).await.is_some(), "a listing of no columns still is");
            marks.abort();
        })
        .await
    }

    /// The columns `t`'s entry says it is fed from (`TableMeta::fed`), each as `(object, column)`.
    /// A write from a session's temporary table, over a lake table of its name, notes no lineage from the lake's table: its
    /// query is planned with the writer's session (12-11 audit L8 asked whether it was).
    #[test]
    fn a_write_from_a_temporary_table_notes_none_of_the_lakes() {
        std::thread::Builder::new()
            .stack_size(32 << 20) // (as `a_refused_or_rolled_back_write_notes_no_lineage`: the write path's debug frames)
            .spawn(|| tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                crate::auth::as_node(async {
                    let (app, marks) = lake_app().await;
                    crate::format::alone(&app.lake).await.unwrap();
                    for sql in ["CREATE TABLE s (c VARCHAR)", "CREATE TABLE u (c VARCHAR)", "CREATE TABLE t (c VARCHAR)", "CREATE TEMP TABLE s (c VARCHAR)", "INSERT INTO s VALUES ('x')", "INSERT INTO t SELECT c FROM s"] {
                        Box::pin(in_session(&app, "s1", sql)).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    }
                    assert!(fed_of_t(&app).await.is_empty(), "t's c came from the session's own s: none of the lake's");
                    Box::pin(in_session(&app, "s1", "INSERT INTO t SELECT c FROM u")).await.unwrap();
                    assert_eq!(fed_of_t(&app).await, [("u".to_string(), "c".to_string())], "from the lake's u: noted");
                    marks.abort();
                    crate::memory_lake::forget_memory(&app.lake.url);
                })
                .await
            }))
            .unwrap()
            .join()
            .unwrap();
    }

    async fn fed_of_t(app: &crate::app::App) -> Vec<(String, String)> {
        let meta = app.lake.cat.meta(&crate::store::table_key("t")).await.unwrap().unwrap();
        meta.fed.values().flatten().cloned().collect()
    }

    /// `App::choose` keeps a query here by the first check that holds, in the run's order: `?spread=0`, typed parameters, a
    /// session's temporary table, its temporary secrets; and on one node, that it is one node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_query_is_kept_here_by_the_first_check_that_holds() {
        use crate::guard::{Look, Why};
        use crate::spmd::Chosen;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let scope = &node.scope;
            let none: &crate::engine::Params = &[];
            let typed = [("p".to_string(), datafusion::scalar::ScalarValue::Int64(Some(1)))];
            assert!(matches!(app.choose("SELECT 1", None, none, Some("0"), Look::Explain, scope).await.unwrap(), Chosen::Here(Why::SpreadOff)));
            assert!(matches!(app.choose("SELECT 1", None, &typed, None, Look::Explain, scope).await.unwrap(), Chosen::Here(Why::Params)));
            in_session(&app, "s1", "CREATE TEMP TABLE tmp (a INT)").await.unwrap();
            let s1 = crate::temp::named(&app.lake, Some("s1".into()));
            let kept = crate::temp::SESSION.scope(s1, app.choose("SELECT a FROM tmp", None, none, None, Look::Explain, scope)).await.unwrap();
            assert!(matches!(kept, Chosen::Here(Why::TempTable)), "a session's temporary table");
            in_session(&app, "s2", "CREATE TEMPORARY SECRET s (TYPE http, BEARER_TOKEN 'x')").await.unwrap();
            let s2 = crate::temp::named(&app.lake, Some("s2".into()));
            let kept = crate::temp::SESSION.scope(s2, app.choose("SELECT 1", None, none, None, Look::Explain, scope)).await.unwrap();
            assert!(matches!(kept, Chosen::Here(Why::Secrets)), "a session's temporary secrets");
            let alone = app.choose("SELECT 1", None, none, None, Look::Explain, scope).await.unwrap();
            assert!(matches!(alone, Chosen::Here(Why::OneNode)), "one node: one node");
            marks.abort();
        })
        .await
    }

    /// A plain EXPLAIN on one node answers what it always has: DataFusion's two plans, and no row of where its query would run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_plain_explain_on_one_node_answers_as_before() {
        use datafusion::arrow::array::{Array, AsArray};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let batches = app.query("EXPLAIN SELECT 1", None, &node.scope).await.unwrap();
            let types: Vec<String> = batches
                .iter()
                .flat_map(|b| {
                    let c = b.column(0).as_string::<i32>();
                    (0..c.len()).map(|i| c.value(i).to_string()).collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(types, ["logical_plan", "physical_plan"]);
            marks.abort();
        })
        .await
    }

    async fn in_session(app: &crate::app::App, session: &str, sql: &str) -> anyhow::Result<()> {
        if let Some(at) = crate::temp::sessions(&app.lake) {
            at.with(session, false, |_| Ok(()))?; // (held as a session, as a door holds one)
        }
        let who = crate::routines::Who::signed(crate::auth::Principal::node(), crate::auth::Role::Admin, false);
        let req = crate::routines::Request { sql: sql.into(), ..Default::default() };
        let run = crate::statement::run_rows(app, req, crate::statement::How::NONE, who);
        crate::temp::SESSION.scope(crate::temp::named(&app.lake, Some(session.into())), run).await.map(|_| ()).map_err(|e| e.context(sql.to_string()))
    }

    /// The run of each row left out (`pondra$rejects`' `run`), in the order `findings` reads them.
    async fn left_out_runs(app: &crate::app::App) -> Vec<String> {
        let (lake, scope) = (&app.lake, &crate::auth::Principal::node().scope);
        let meta = std::sync::Arc::new(lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(crate::rejects::TABLE)).await.unwrap().unwrap());
        let ctx = crate::query::session_for(lake, "SELECT 1", "", None, scope).await.unwrap();
        let left_out = crate::query::table_view(lake, &ctx, crate::rejects::TABLE, &meta, false, None, scope).await.unwrap();
        ctx.register_table("rejects", left_out).unwrap();
        let batches = ctx.sql("SELECT run FROM rejects ORDER BY \"row\"").await.unwrap().collect().await.unwrap();
        let runs = serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&batches).unwrap()).unwrap();
        runs.as_array().unwrap().iter().map(|r| r["run"].as_str().unwrap().to_string()).collect()
    }

    /// A table's findings as its readers see them: its rows; `pondra$expectations` (the counts per expectation,
    /// `views::EXPECTED`) and `pondra$rejects` (`rejects::TABLE`, the rows left out). No SQL name reaches either, so each is
    /// read as `query.rs` reads `pondra.checks`: its table's provider made by `table_view` and registered in a session.
    async fn findings(app: &crate::app::App, view: &str) -> (serde_json::Value, serde_json::Value, serde_json::Value) {
        let (lake, scope) = (&app.lake, &crate::auth::Principal::node().scope);
        let json = |b: Vec<datafusion::arrow::array::RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
        let rows = json(app.query(&format!("SELECT a FROM {view} ORDER BY a"), None, scope).await.unwrap());
        let meta = std::sync::Arc::new(lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(crate::views::EXPECTED)).await.unwrap().unwrap());
        let ctx = crate::query::session_for(lake, "SELECT 1", "", None, scope).await.unwrap();
        let expected = crate::query::table_view(lake, &ctx, crate::views::EXPECTED, &meta, false, None, scope).await.unwrap();
        ctx.register_table("expectations", expected).unwrap();
        let counts = ctx.sql(&format!("SELECT expectation, CAST(sum(failed) AS BIGINT) AS n FROM expectations WHERE view = '{view}' GROUP BY expectation ORDER BY expectation")).await.unwrap().collect().await.unwrap();
        let counts = json(counts);
        // (no rule has left a row out yet: no rejects table)
        let rejects = match lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(crate::rejects::TABLE)).await.unwrap() {
            Some(meta) => {
                let left_out = crate::query::table_view(lake, &ctx, crate::rejects::TABLE, &std::sync::Arc::new(meta), false, None, scope).await.unwrap();
                ctx.register_table("rejects", left_out).unwrap();
                json(ctx.sql("SELECT rule, \"row\" FROM rejects ORDER BY \"row\"").await.unwrap().collect().await.unwrap())
            }
            None => serde_json::json!([]),
        };
        (rows, counts, rejects)
    }

    /// A table's checks' findings commit with a plain INSERT's rows: the kept row is counted, the dropped one is left out
    /// and kept in `pondra$rejects` with its rule and its row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tables_checks_findings_commit_with_a_plain_insert() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            crate::write::on_node(&app, crate::write::parse("INSERT INTO t VALUES (1), (500), (-3)").unwrap(), None, &node).await.unwrap();
            let (rows, counts, rejects) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 1}, {"a": 500}]), "the kept rows");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]), "the counts");
            assert_eq!(rejects.as_array().map(Vec::len), Some(1), "one row left out: {rejects}");
            assert_eq!(rejects[0]["rule"], "positive");
            assert_eq!(serde_json::from_str::<serde_json::Value>(rejects[0]["row"].as_str().unwrap()).unwrap(), j!({"a": -3}));
            marks.abort();
        })
        .await
    }

    /// A door's batch sent again with the same source is a duplicate: its findings are counted once, not doubled.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_doors_batch_counts_once_when_sent_again() {
        use datafusion::arrow::{array::{Int64Array, RecordBatch}, datatypes::{DataType, Field, Schema}};
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            let schema = std::sync::Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
            let batch = RecordBatch::try_new(schema, vec![std::sync::Arc::new(Int64Array::from(vec![1, 500, -3]))]).unwrap();
            let src = crate::log::Src { producer: "door-1".into(), seq: 1, prev: None, door: false, for_table: None };
            let send = |batch: RecordBatch, src: crate::log::Src| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let w = crate::writer::Writer::open(&app, Some(node.clone()), "t", crate::rules::How::Load, crate::writer::Ask::Load { deletes: false })
                        .await.unwrap_or_else(|e| panic!("open: {:#}", anyhow::Error::from(e)));
                    let q = w.put(crate::rules::Rows::Named(batch, crate::rules::LeftOut::None), src).await.unwrap_or_else(|e| panic!("put: {:#}", anyhow::Error::from(e)));
                    q.ack.await.unwrap()
                }
            };
            assert!(!send(batch.clone(), src.clone()).await.duplicate, "the first send is new");
            assert!(send(batch, src).await.duplicate, "the same batch sent again is a duplicate");
            let (rows, counts, rejects) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 1}, {"a": 500}]), "the kept rows, once");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]), "the counts, not doubled");
            assert_eq!(rejects.as_array().map(Vec::len), Some(1), "the rejects, not doubled: {rejects}");
            marks.abort();
        })
        .await
    }

    /// A table with a UNIQUE constraint is checked by its leader (`log::routed`): its findings still commit with its rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_checked_tables_findings_commit_with_its_rows() {
        use datafusion::arrow::{array::{Int64Array, RecordBatch}, datatypes::{DataType, Field, Schema}};
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE u (a BIGINT UNIQUE)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "u").await;
            let schema = std::sync::Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
            let batch = RecordBatch::try_new(schema, vec![std::sync::Arc::new(Int64Array::from(vec![1, 500, -3]))]).unwrap();
            let src = crate::log::Src { producer: "door-2".into(), seq: 1, prev: None, door: false, for_table: None };
            let w = crate::writer::Writer::open(&app, Some(node.clone()), "u", crate::rules::How::Load, crate::writer::Ask::Load { deletes: false })
                .await.unwrap_or_else(|e| panic!("open: {:#}", anyhow::Error::from(e)));
            let q = w.put(crate::rules::Rows::Named(batch, crate::rules::LeftOut::None), src).await.unwrap_or_else(|e| panic!("put: {:#}", anyhow::Error::from(e)));
            assert!(!q.ack.await.unwrap().duplicate, "the batch is new");
            let (rows, counts, rejects) = findings(&app, "u").await;
            assert_eq!(rows, j!([{"a": 1}, {"a": 500}]), "the kept rows");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]), "the counts, on u");
            assert_eq!(rejects.as_array().map(Vec::len), Some(1), "the rejects: {rejects}");
            assert_eq!(rejects[0]["rule"], "positive");
            marks.abort();
        })
        .await
    }

    /// A transaction's findings commit and roll back with its rows: a statement undone by `ROLLBACK TO` leaves none of its
    /// findings, and a transaction rolled back leaves none. Its sessions are named, as a door names them (`temp::named`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transactions_findings_commit_and_roll_back_with_its_rows() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            for sql in ["BEGIN", "INSERT INTO t VALUES (-1)", "SAVEPOINT s", "INSERT INTO t VALUES (-2), (300)", "ROLLBACK TO s", "INSERT INTO t VALUES (200)", "COMMIT"] {
                in_session(&app, "txn-1", sql).await.unwrap();
            }
            let (rows, counts, rejects) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 200}]), "t holds 200");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]), "the counts of the statements kept");
            assert_eq!(rejects.as_array().map(Vec::len), Some(1), "only -1 is left out: {rejects}");
            assert_eq!(serde_json::from_str::<serde_json::Value>(rejects[0]["row"].as_str().unwrap()).unwrap(), j!({"a": -1}));
            for sql in ["BEGIN", "INSERT INTO t VALUES (-5)", "ROLLBACK"] {
                in_session(&app, "txn-2", sql).await.unwrap();
            }
            let (rows2, counts2, rejects2) = findings(&app, "t").await;
            assert_eq!((rows2, counts2, rejects2), (rows, counts, rejects), "the rolled back transaction leaves nothing more");
            marks.abort();
        })
        .await
    }

    /// An UPDATE's new version that a check leaves out keeps the row's old version; a kept one is counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_updates_new_version_left_out_keeps_its_old_row() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            crate::write::on_node(&app, crate::write::parse("INSERT INTO t VALUES (5), (50), (95)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            crate::write::on_node(&app, crate::write::parse("UPDATE t SET a = a - 10 WHERE a = 5").unwrap(), None, &node).await.unwrap();
            crate::write::on_node(&app, crate::write::parse("UPDATE t SET a = a + 10 WHERE a = 95").unwrap(), None, &node).await.unwrap();
            let (rows, counts, rejects) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 5}, {"a": 50}, {"a": 105}]), "the old 5 stays; 95 became 105");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]), "the counts");
            assert_eq!(rejects.as_array().map(Vec::len), Some(1), "one new version left out: {rejects}");
            assert_eq!(rejects[0]["rule"], "positive");
            assert_eq!(serde_json::from_str::<serde_json::Value>(rejects[0]["row"].as_str().unwrap()).unwrap(), j!({"a": -5}));
            marks.abort();
        })
        .await
    }

    /// The same on a keyed table: a changed row left out keeps its old version, a key-moving UPDATE leaves its row in place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_keyed_tables_change_left_out_keeps_its_old_row() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE k (id BIGINT PRIMARY KEY, a BIGINT)").unwrap(), None, &node).await.unwrap();
            crate::write::on_node(&app, crate::write::parse("INSERT INTO k VALUES (1, 5), (2, 95)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "k").await;
            for sql in ["UPDATE k SET a = a - 10 WHERE id = 1", "UPDATE k SET a = a + 10 WHERE id = 2", "UPDATE k SET id = 3, a = -1 WHERE id = 1"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap();
            }
            let (rows, counts, rejects) = findings(&app, "k").await;
            assert_eq!(rows, j!([{"a": 5}, {"a": 105}]), "row 1 keeps 5; row 2 became 105");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 2}, {"expectation": "small", "n": 1}]), "the counts");
            assert_eq!(rejects.as_array().map(Vec::len), Some(2), "two new versions left out: {rejects}");
            assert!(rejects.as_array().unwrap().iter().all(|r| r["rule"] == "positive"), "{rejects}");
            let ids = app.query("SELECT id FROM k ORDER BY id", None, &node.scope).await.unwrap();
            let ids = serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&ids).unwrap()).unwrap();
            assert_eq!(ids, j!([{"id": 1}, {"id": 2}]), "the key moved by a left-out change stays");
            marks.abort();
        })
        .await
    }

    /// Upserts' findings commit once: a proposal left out is not counted again when it is written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_upserts_findings_are_counted_once() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE k (id BIGINT PRIMARY KEY, a BIGINT)").unwrap(), None, &node).await.unwrap();
            crate::write::on_node(&app, crate::write::parse("INSERT INTO k VALUES (1, 5), (2, 95)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "k").await;
            for sql in [
                "INSERT INTO k VALUES (1, -7) ON CONFLICT (id) DO UPDATE SET a = excluded.a",
                "INSERT INTO k VALUES (9, -2) ON CONFLICT (id) DO NOTHING",
                "INSERT INTO k VALUES (1, -8), (10, 200) ON CONFLICT (id) DO UPDATE SET a = excluded.a",
            ] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap();
            }
            let (rows, counts, rejects) = findings(&app, "k").await;
            assert_eq!(rows, j!([{"a": 5}, {"a": 95}, {"a": 200}]), "1 keeps 5, 9 is left out, 10 is inserted");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 3}, {"expectation": "small", "n": 1}]), "each row counted once");
            assert_eq!(rejects.as_array().map(Vec::len), Some(3), "three rejects: {rejects}");
            marks.abort();
        })
        .await
    }

    /// A transaction's change left out keeps the old rows, and its findings commit with it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transactions_change_left_out_keeps_its_old_row() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE k (id BIGINT PRIMARY KEY, a BIGINT)").unwrap(), None, &node).await.unwrap();
            crate::write::on_node(&app, crate::write::parse("INSERT INTO k VALUES (1, 5), (2, 95)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "k").await;
            for sql in ["BEGIN", "UPDATE k SET a = a - 10 WHERE id = 1", "UPDATE k SET a = a + 10 WHERE id = 2", "COMMIT"] {
                in_session(&app, "txn-3", sql).await.unwrap();
            }
            let (rows, counts, rejects) = findings(&app, "k").await;
            assert_eq!(rows, j!([{"a": 5}, {"a": 105}]), "row 1 keeps 5; row 2 became 105");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]), "the counts");
            assert_eq!(rejects.as_array().map(Vec::len), Some(1), "one new version left out: {rejects}");
            marks.abort();
        })
        .await
    }

    /// A row no door shaped is refused by a table with such checks, and the table stays empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rows_no_door_shaped_are_refused_by_a_table_with_such_checks() {
        use datafusion::arrow::{array::{Int64Array, RecordBatch}, datatypes::{DataType, Field, Schema}};
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            let schema = std::sync::Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
            let batch = RecordBatch::try_new(schema, vec![std::sync::Arc::new(Int64Array::from(vec![1]))]).unwrap();
            let src = crate::log::Src { producer: "task-1".into(), seq: 1, prev: None, door: false, for_table: None };
            let e = match app.log().unwrap().append("t".into(), src, batch).await {
                Ok(_) => panic!("a row no door shaped is refused"),
                Err(e) => e,
            };
            assert_eq!(crate::codes::of(&anyhow::Error::from(e)), "0A000", "refused by name");
            let (rows, _, _) = findings(&app, "t").await;
            assert_eq!(rows, j!([]), "the table stays empty");
            marks.abort();
        })
        .await
    }

    /// A bulk INSERT's findings commit with its files, once: a second record of the same files is a duplicate.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_bulk_inserts_findings_commit_with_its_files_once() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            let f = crate::write::write_files(&app.lake, &app.lake.session(), "t", "SELECT value AS a FROM range(-2, 8) UNION ALL SELECT 500", "bulk-1", None).await.unwrap().expect("files to record");
            app.record_files(f.clone()).await.unwrap();
            let again = app.record_files(f).await.unwrap();
            assert_eq!(again["duplicate"], true, "the same files sent again: {again}");
            let (rows, counts, rejects) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 1}, {"a": 2}, {"a": 3}, {"a": 4}, {"a": 5}, {"a": 6}, {"a": 7}, {"a": 500}]), "the kept rows");
            assert_eq!(counts, j!([{"expectation": "positive", "n": 3}, {"expectation": "small", "n": 1}]), "the counts, once");
            assert_eq!(rejects.as_array().map(Vec::len), Some(3), "three rejects: {rejects}");
            assert!(rejects.as_array().unwrap().iter().all(|r| r["rule"] == "positive"), "{rejects}");
            let mut left: Vec<serde_json::Value> = rejects.as_array().unwrap().iter().map(|r| serde_json::from_str(r["row"].as_str().unwrap()).unwrap()).collect();
            left.sort_by_key(|r| r["a"].as_i64());
            assert_eq!(left, vec![j!({"a": -2}), j!({"a": -1}), j!({"a": 0})], "the rows left out");
            assert_eq!(left_out_runs(&app).await, ["bulk-1", "bulk-1", "bulk-1"], "every reject names its write's run");
            marks.abort();
        })
        .await
    }

    /// A table made with checks that keep or leave out a row (a definition that has them, as a project file's or another
    /// door's spec): the lake moves to the format that knows them, the tables their findings go to are made with it, each check
    /// gets its own id; its writes meet them; `pondra.checks` and SHOW CREATE TABLE show them; RENAME COLUMN rewrites them,
    /// DROP COLUMN and DROP CONSTRAINT take them away, and their names are taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_made_with_such_checks_keeps_shows_and_changes_them() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (lake, scope) = (&app.lake, &crate::auth::Principal::node().scope);
            let spec = j!({"columns": [["a", "Int64"], ["b", "Utf8"]], "expect": [{"name": "small", "check": "a < 100", "on": "keep"}, {"name": "positive", "check": "a > 0", "on": "drop"}]});
            crate::write::create_table(lake, "t", &spec.to_string()).await.unwrap();
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::RULES, "the lake is at a format that knows them (a new one starts past it, at `TOLD`)");
            let meta = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await.unwrap().unwrap();
            assert!(meta.expect.iter().all(|e| !e.id.is_empty()) && meta.expect[0].id != meta.expect[1].id, "{:?}", meta.expect);
            in_session(&app, "s", "INSERT INTO t VALUES (-1, 'x'), (5, 'y'), (500, 'z')").await.unwrap();
            let (rows, counts, _) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 5}, {"a": 500}]));
            assert_eq!(counts, j!([{"expectation": "positive", "n": 1}, {"expectation": "small", "n": 1}]));
            let json = |b: Vec<datafusion::arrow::array::RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            let shown = json(app.query("SELECT object, rule, on_violation, failed_rows FROM pondra.checks ORDER BY rule", None, scope).await.unwrap());
            assert_eq!(shown, j!([{"object": "t", "rule": "positive", "on_violation": "drop", "failed_rows": 1}, {"object": "t", "rule": "small", "on_violation": "keep", "failed_rows": 1}]));
            let made = format!("{}", json(app.query_front(&crate::routines::expand_front(lake, "SHOW CREATE TABLE t", scope).await.unwrap(), &[], Some("0"), scope).await.unwrap()));
            assert!(made.contains("CONSTRAINT small EXPECT (a < 100)") && made.contains("CONSTRAINT positive CHECK (a > 0) ON VIOLATION DROP ROW"), "{made}");
            let e = in_session(&app, "s", "ALTER TABLE t ADD CONSTRAINT small CHECK (a < 1000)").await.expect_err("its name is taken");
            assert!(format!("{e:#}").contains("already exists"), "{e:#}");
            in_session(&app, "s", "ALTER TABLE t RENAME COLUMN a TO amount").await.unwrap();
            let rules = |m: crate::store::TableMeta| m.expect.iter().map(|e| format!("{} {}", e.name, e.check)).collect::<Vec<_>>();
            let meta = || async { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await.unwrap().unwrap() };
            assert_eq!(rules(meta().await), ["small amount < 100", "positive amount > 0"], "renamed with its column (bare: as users type it)");
            in_session(&app, "s", "ALTER TABLE t DROP CONSTRAINT small").await.unwrap();
            assert_eq!(rules(meta().await), ["positive amount > 0"]);
            in_session(&app, "s", "ALTER TABLE t DROP COLUMN amount").await.unwrap();
            assert!(rules(meta().await).is_empty(), "the check reading it went with it");
            marks.abort();
        })
        .await
    }

    /// A table's checks from their words, through a door's statements: CREATE TABLE with a CHECK, a DROP ROW and an
    /// EXPECT; its writes meet them; ALTER TABLE … ADD … EXPECT keeps the rows there; a plain ADD CHECK given no name is
    /// numbered past the names taken (it was refused as "already exists" the second time); a taken name is 42710.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tables_checks_from_their_words_hold_keep_and_count() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            in_session(&app, "s", "CREATE TABLE t (a BIGINT CHECK (a <> 13), CHECK (a > 0) ON VIOLATION DROP ROW, EXPECT (a < 100))").await.unwrap();
            let e = in_session(&app, "s", "INSERT INTO t VALUES (13)").await.expect_err("a CHECK must hold");
            assert!(format!("{e:#}").contains("violates check constraint \"t_a_check\""), "{e:#}");
            in_session(&app, "s", "INSERT INTO t VALUES (-1), (5), (500)").await.unwrap();
            let (rows, counts, _) = findings(&app, "t").await;
            assert_eq!(rows, j!([{"a": 5}, {"a": 500}]));
            assert_eq!(counts, j!([{"expectation": "t_a_check1", "n": 1}, {"expectation": "t_a_expect", "n": 1}]));
            in_session(&app, "s", "ALTER TABLE t ADD CONSTRAINT big EXPECT (a < 50)").await.unwrap(); // (500 stays)
            in_session(&app, "s", "ALTER TABLE t ADD CHECK (a <> 7)").await.unwrap();
            in_session(&app, "s", "ALTER TABLE t ADD CHECK (a <> 8)").await.unwrap();
            let e = in_session(&app, "s", "ALTER TABLE t ADD CONSTRAINT big CHECK (a > 1) ON VIOLATION DROP ROW").await.expect_err("taken");
            assert!(format!("{e:#}").contains("already exists"), "{e:#}");
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("t")).await.unwrap().unwrap();
            assert_eq!(meta.checks.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["t_a_check", "t_a_check2", "t_a_check3"]);
            assert_eq!(meta.expect.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["t_a_check1", "t_a_expect", "big"]);
            assert_eq!((findings(&app, "t").await.0), j!([{"a": 5}, {"a": 500}]), "the rows there stay");
            in_session(&app, "s", "INSERT INTO t VALUES (60)").await.unwrap();
            let (_, counts, _) = findings(&app, "t").await;
            assert_eq!(counts, j!([{"expectation": "big", "n": 1}, {"expectation": "t_a_check1", "n": 1}, {"expectation": "t_a_expect", "n": 1}]));
            let e = in_session(&app, "s", "CREATE TEMP TABLE tt (a INT, EXPECT (a > 0))").await.expect_err("a temporary table's");
            assert!(format!("{e:#}").contains("temporary table"), "{e:#}");
            marks.abort();
        })
        .await
    }

    /// A row a node wrote before a link was added (checked against no rules: `Part::rules` of `Some(vec![])`) is refused by the
    /// leader as stale, 40001, and never lands; the same row written through SQL is refused by the link (23503).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_checked_before_a_link_was_added_is_refused() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let json = |b: Vec<RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            let count = |sql: &'static str| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, sql, &scope).await.unwrap();
                    json(app.query_front(&front, &[], Some("0"), &scope).await.unwrap())
                }
            };
            run("CREATE TABLE p (id BIGINT UNIQUE NOT ENFORCED)").await.unwrap();
            run("CREATE TABLE c (pid BIGINT)").await.unwrap();
            run("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL").await.unwrap();
            // (a node that hadn't seen the ALTER: its orphan row checked against no rules)
            let orphan = || {
                let batch = RecordBatch::try_from_iter([("pid", std::sync::Arc::new(Int64Array::from(vec![9])) as ArrayRef)]).unwrap();
                crate::log::Append { table: "c".into(), src: crate::log::Src { producer: "old-node".into(), seq: 1, prev: None, door: false, for_table: None }, batch, ack: tokio::sync::oneshot::channel().0, placed: None, rules: Some(vec![]), also: vec![], followed: None }
            };
            let f = crate::log::pack(&app.lake, &[orphan()]).await.unwrap();
            let ack = match app.seq.as_ref().expect("the leader's sequencer").submit(f).await.unwrap() {
                crate::log::Outcome::Acks(a) => a[0],
                _ => panic!("the sequencer answers the part"),
            };
            assert!(ack.stale && !ack.duplicate, "stale {} duplicate {}", ack.stale, ack.duplicate);
            let e = crate::log::answer(&orphan(), ack).err().expect("refused to the writer");
            let e = anyhow::Error::new(e);
            assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
            assert!(format!("{e:#}").contains("its checks or the views that join it changed while its rows were written"), "{e:#}");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 0}]), "no orphan landed");
            // (the same row through SQL, against the link)
            let e = run("INSERT INTO c VALUES (9)").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 0}]));
            marks.abort();
        })
        .await
    }

    /// A table whose rows its leader checks (an enforced UNIQUE): a row a node checked before a link was added (rule ids
    /// `Some(vec![])`) is refused 40001 by the leader's checked append and never lands; a row checked against the table's rules
    /// now commits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_routed_tables_row_checked_before_a_link_was_added_is_refused() {
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let json = |b: Vec<RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            let count = |sql: &'static str| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, sql, &scope).await.unwrap();
                    json(app.query_front(&front, &[], Some("0"), &scope).await.unwrap())
                }
            };
            run("CREATE TABLE p (id BIGINT UNIQUE NOT ENFORCED)").await.unwrap();
            run("INSERT INTO p VALUES (1)").await.unwrap();
            run("CREATE TABLE c (id BIGINT UNIQUE, pid BIGINT)").await.unwrap(); // (an enforced UNIQUE: routed)
            run("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL").await.unwrap();
            let rows = |id: i64, pid: i64| {
                RecordBatch::try_from_iter([
                    ("id", std::sync::Arc::new(Int64Array::from(vec![id])) as ArrayRef),
                    ("pid", std::sync::Arc::new(Int64Array::from(vec![pid])) as ArrayRef),
                ])
                .unwrap()
            };
            let leader = |batch: RecordBatch, producer: &str, rules: Option<Vec<String>>| {
                let src = crate::log::Src { producer: producer.into(), seq: 1, prev: None, door: false, for_table: None };
                crate::constraints::leader(app.lake.clone(), app.seq.clone().expect("the leader's sequencer"), "c".into(), src, batch, vec![], rules)
            };
            // (a node that hadn't seen the ALTER: its orphan row checked against no rules)
            let e = match leader(rows(1, 9), "old-node", Some(vec![])).await {
                Ok(_) => panic!("refused: checked before the link"),
                Err(e) => e,
            };
            assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
            assert!(format!("{e:#}").contains("its checks or the views that join it changed while its rows were written"), "{e:#}");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 0}]), "no orphan landed");
            // (the same node, sent again checked against the table as it is now)
            let ids: Vec<String> = app.lake.cat.meta(&crate::store::table_key("c")).await.unwrap().unwrap().rule_ids().map(str::to_string).collect();
            leader(rows(2, 1), "new-node", Some(ids)).await.expect("a row checked against the table's rules commits");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 1}]));
            marks.abort();
        })
        .await
    }

    /// A transaction's rows that missed a link another session added while it ran are refused at COMMIT, 40001, and none lands:
    /// from a session on the leader (the rules they were shaped for at hand) and from a follower's (its rows as IPC, the ids
    /// of the rules they met alone: `Commit::met`); a follower's whose rows met the table's rules commits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transactions_rows_that_missed_a_link_added_meanwhile_are_refused_at_commit() {
        use base64::Engine;
        use datafusion::arrow::array::{ArrayRef, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let json = |b: Vec<RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            let count = |sql: &'static str| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, sql, &scope).await.unwrap();
                    json(app.query_front(&front, &[], Some("0"), &scope).await.unwrap())
                }
            };
            run("CREATE TABLE p (id BIGINT UNIQUE NOT ENFORCED)").await.unwrap();
            run("INSERT INTO p VALUES (1)").await.unwrap();
            run("CREATE TABLE c (pid BIGINT)").await.unwrap();
            in_session(&app, "txn-1", "BEGIN").await.unwrap();
            in_session(&app, "txn-1", "INSERT INTO c VALUES (9)").await.unwrap(); // (shaped for no rules)
            run("ALTER TABLE c ADD CONSTRAINT k FOREIGN KEY (pid) REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL").await.unwrap();
            let e = in_session(&app, "txn-1", "COMMIT").await.expect_err("its row missed the link");
            assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
            assert!(format!("{e:#}").contains("its checks or the views that join it changed while its rows were written"), "{e:#}");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 0}]), "no orphan landed");
            // (a follower's COMMIT, as it reaches the leader over HTTP)
            let sent = |pid: i64, met: Vec<String>| -> crate::txn::Commit {
                let batch = RecordBatch::try_from_iter([("pid", std::sync::Arc::new(Int64Array::from(vec![pid])) as ArrayRef)]).unwrap();
                let rows = base64::engine::general_purpose::STANDARD.encode(crate::answer::ipc(&[batch]).unwrap());
                serde_json::from_value(serde_json::json!({"id": format!("f{pid}"), "tables": [["c", rows, ""]], "met": {"c": met}})).unwrap()
            };
            let commit = |c: crate::txn::Commit| crate::txn::commit_here(&app.lake, app.seq.as_ref().expect("the leader's sequencer"), &app.lock, c);
            let e = commit(sent(9, vec![])).await.expect_err("its row missed the link");
            assert_eq!(crate::codes::of(&e), "40001", "{e:#}");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 0}]), "no orphan landed");
            let ids: Vec<String> = app.lake.cat.meta(&crate::store::table_key("c")).await.unwrap().unwrap().rule_ids().map(str::to_string).collect();
            commit(sent(1, ids)).await.expect("its row met the link");
            assert_eq!(count("SELECT count(*) AS n FROM c").await, serde_json::json!([{"n": 1}]));
            marks.abort();
        })
        .await
    }

    /// A transaction's rows of a table it made with an EXPECT commit, though the leader makes the table again from its words
    /// with new ids for its rules: the rows were shaped for the same rules. So do its rows of a table whose EXPECT it dropped
    /// with its column after writing them. Neither is refused as stale (40001): only rows that missed a rule the table has are.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transactions_rows_shaped_for_its_own_changes_to_a_tables_rules_commit() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            for sql in ["BEGIN", "CREATE TABLE t (a BIGINT, EXPECT (a < 100))", "INSERT INTO t VALUES (5), (500)", "COMMIT"] {
                in_session(&app, "txn-1", sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            // (its counts are under the name it was made under in the transaction, and its rule's id, which `pondra.checks` reads)
            assert_eq!(findings(&app, "t").await.0, j!([{"a": 5}, {"a": 500}]), "both rows kept");
            in_session(&app, "s", "CREATE TABLE u (a BIGINT, b BIGINT, EXPECT (b < 100))").await.unwrap();
            for sql in ["BEGIN", "INSERT INTO u VALUES (1, 500)", "ALTER TABLE u DROP COLUMN b", "COMMIT"] {
                in_session(&app, "txn-2", sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            assert_eq!(findings(&app, "u").await.0, j!([{"a": 1}]), "its row is in, without b");
            marks.abort();
        })
        .await
    }

    /// A bulk insert whose checks changed while its rows were written is refused, and the table holds no rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_bulk_insert_whose_checks_changed_meanwhile_is_refused() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            crate::write::on_node(&app, crate::write::parse("CREATE TABLE t (a BIGINT)").unwrap(), None, &node).await.unwrap();
            give_checks(&app, "t").await;
            let f = crate::write::write_files(&app.lake, &app.lake.session(), "t", "SELECT value AS a FROM range(-2, 8) UNION ALL SELECT 500", "bulk-2", None).await.unwrap().expect("files to record");
            let key = crate::store::table_key("t");
            let mut meta = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
            meta.expect[0].id = "k2".into();
            app.lake.cat.commit(vec![(key, crate::store::json(&meta))], &[]).await.unwrap();
            let e = app.record_files(f).await.expect_err("the checks changed meanwhile");
            assert_eq!(crate::codes::of(&e), "40001", "refused as a conflict: {e:#}");
            let (rows, _, _) = findings(&app, "t").await;
            assert_eq!(rows, j!([]), "the table holds no rows");
            marks.abort();
        })
        .await
    }

    /// Step 9 T4-2a: a table's FOREIGN KEY said NOT ENFORCED is a link, read from its words: checked on each write (counted, or
    /// left out with ON VIOLATION DROP ROW), kept with an id that CREATE OR ALTER keeps and SHOW CREATE writes back, and
    /// refused by name where a temporary table takes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_link_is_made_checked_and_shown_from_its_words() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let show = |sql: &'static str| {
                let (app, scope) = (app.clone(), node.scope.clone());
                async move {
                    let front = crate::routines::expand_front(&app.lake, sql, &scope).await.unwrap();
                    let b = app.query_front(&front, &[], Some("0"), &scope).await.unwrap();
                    datafusion::arrow::util::pretty::pretty_format_batches(&b).unwrap().to_string()
                }
            };
            let entry = |name: &str| {
                let (lake, name) = (app.lake.clone(), name.to_string());
                async move { lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(&name)).await.unwrap().unwrap() }
            };
            run("CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT)").await.unwrap();
            run("INSERT INTO customers VALUES (1, 'a')").await.unwrap();
            run("CREATE TABLE shops (id INT, CONSTRAINT shops_pkey PRIMARY KEY (id) NOT ENFORCED)").await.unwrap();
            run("INSERT INTO shops VALUES (1)").await.unwrap();
            let orders = "CREATE TABLE orders (a BIGINT, customer BIGINT REFERENCES customers NOT ENFORCED, shop INT, CONSTRAINT has_shop FOREIGN KEY (shop) REFERENCES public.shops (id) NOT ENFORCED ON VIOLATION DROP ROW)";
            run(orders).await.unwrap();
            assert!(crate::format::of(&app.lake.cat).await.unwrap().format >= crate::format::LINKS, "the lake moved to LINKS");
            let meta = entry("orders").await;
            let find = |m: &crate::store::TableMeta, name: &str| m.constraints.iter().find(|c| c.name == name).cloned().unwrap_or_else(|| panic!("{name}"));
            let (customer, shop) = (find(&meta, "orders_customer_fkey"), find(&meta, "has_shop"));
            assert_eq!((customer.on, customer.references.clone()), (Some(crate::rules::OnViolation::Keep), Some(("customers".to_string(), vec!["id".to_string()]))));
            assert_eq!((shop.on, shop.references.clone()), (Some(crate::rules::OnViolation::Drop), Some(("shops".to_string(), vec!["id".to_string()]))));
            assert!(!customer.id.is_empty() && !shop.id.is_empty() && customer.id != shop.id, "each link is given an id");
            run("INSERT INTO orders VALUES (1, 1, 1), (2, 9, 1), (3, NULL, 9)").await.unwrap();
            let (rows, counts, _) = findings(&app, "orders").await;
            assert_eq!(rows, serde_json::json!([{"a": 1}, {"a": 2}]), "the row whose shop is no shop's is left out; a row with no customer passes");
            assert_eq!(counts, serde_json::json!([{"expectation": "has_shop", "n": 1}, {"expectation": "orders_customer_fkey", "n": 1}]));
            let shown = show("SHOW CREATE TABLE orders").await;
            assert!(shown.contains("CONSTRAINT has_shop FOREIGN KEY (shop) REFERENCES shops(id) NOT ENFORCED ON VIOLATION DROP ROW"), "{shown}");
            assert_eq!(shown.matches("ON VIOLATION").count(), 1, "{shown}");
            // (said again the same, the ids stay)
            run(&orders.replacen("CREATE TABLE", "CREATE OR ALTER TABLE", 1)).await.unwrap();
            let again = entry("orders").await;
            assert_eq!((find(&again, "orders_customer_fkey").id, find(&again, "has_shop").id), (customer.id.clone(), shop.id.clone()));
            // (the row with customer 9 is already there: a FAIL link refuses to be added over it)
            let e = run("ALTER TABLE orders ADD CONSTRAINT o_c FOREIGN KEY (customer) REFERENCES customers (id) NOT ENFORCED ON VIOLATION FAIL").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            assert!(format!("{e:#}").contains("1 row already there has a key no row of \"customers\" holds"), "{e:#}");
            run("DELETE FROM orders WHERE customer = 9").await.unwrap();
            run("ALTER TABLE orders ADD CONSTRAINT o_c FOREIGN KEY (customer) REFERENCES customers (id) NOT ENFORCED ON VIOLATION FAIL").await.unwrap();
            let e = run("INSERT INTO orders VALUES (4, 42, 1)").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            assert!(format!("{e:#}").contains("violates foreign key constraint \"o_c\""), "{e:#}");
            let shown = show("SHOW CREATE TABLE orders").await;
            assert!(shown.contains("CONSTRAINT o_c FOREIGN KEY (customer) REFERENCES customers(id) NOT ENFORCED ON VIOLATION FAIL"), "{shown}");
            // (dropped and added again, it counts from 0: a new id)
            run("ALTER TABLE orders DROP CONSTRAINT has_shop").await.unwrap();
            run("ALTER TABLE orders ADD CONSTRAINT has_shop FOREIGN KEY (shop) REFERENCES shops (id) NOT ENFORCED ON VIOLATION DROP ROW").await.unwrap();
            assert_ne!(find(&entry("orders").await, "has_shop").id, shop.id, "a new id");
            let temp = in_session(&app, "tmp", "CREATE TEMP TABLE tt (c BIGINT REFERENCES customers (id) NOT ENFORCED ON VIOLATION FAIL)").await.unwrap_err();
            assert!(format!("{temp:#}").contains("a temporary table's FOREIGN KEY isn't checked"), "{temp:#}");
            marks.abort();
        })
        .await
    }

    /// Step 9 T4-2b: a MATCH FULL link breaks on a key part NULL (counted, or refused by its words), `pondra.checks` lists the
    /// links and, as 'unchecked', a FOREIGN KEY made before links (not a materialized view's), and a link's rejects give its
    /// clause as their reason.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn links_show_in_checks_and_rejects_and_an_old_key_is_unchecked() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let json = |b: Vec<datafusion::arrow::array::RecordBatch>| serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&b).unwrap()).unwrap();
            run("CREATE TABLE customers (id BIGINT PRIMARY KEY)").await.unwrap();
            run("INSERT INTO customers VALUES (1)").await.unwrap();
            run("CREATE TABLE spots (x INT, y INT, PRIMARY KEY (x, y) NOT ENFORCED)").await.unwrap();
            run("INSERT INTO spots VALUES (1, 1)").await.unwrap();
            run("CREATE TABLE orders (a BIGINT, customer BIGINT REFERENCES customers NOT ENFORCED ON VIOLATION DROP ROW, x INT, y INT, CONSTRAINT at_spot FOREIGN KEY (x, y) REFERENCES spots MATCH FULL NOT ENFORCED)").await.unwrap();
            run("INSERT INTO orders VALUES (1, 1, 1, 1), (2, 9, 1, 1), (3, 1, 1, NULL), (4, 1, NULL, NULL), (5, NULL, 7, 7)").await.unwrap();
            let (rows, counts, _) = findings(&app, "orders").await;
            assert_eq!(rows, j!([{"a": 1}, {"a": 3}, {"a": 4}, {"a": 5}]), "a key part NULL breaks at_spot, an all-NULL key passes; the row with no such customer is left out");
            assert_eq!(counts, j!([{"expectation": "at_spot", "n": 2}, {"expectation": "orders_customer_fkey", "n": 1}]));

            // (a FOREIGN KEY made before links: by hand, as an older release left it: no `on`, no id)
            run("CREATE TABLE old (c BIGINT REFERENCES customers NOT ENFORCED)").await.unwrap();
            let key = crate::store::table_key("old");
            let mut old = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
            old.constraints[0].on = None;
            old.constraints[0].id = String::new();
            app.lake.cat.commit(vec![(key, crate::store::json(&old))], &[]).await.unwrap();
            run("INSERT INTO old VALUES (42)").await.unwrap();
            run("CREATE MATERIALIZED VIEW mv (FOREIGN KEY (id) REFERENCES customers (id) NOT ENFORCED) AS SELECT id FROM customers").await.unwrap();

            let shown = json(app.query("SELECT object, rule, condition, on_violation, failed_rows FROM pondra.checks WHERE object IN ('orders', 'old', 'mv') ORDER BY object, rule", None, &node.scope).await.unwrap());
            let shown: Vec<serde_json::Value> = shown.as_array().unwrap().iter().map(|r| j!([r["object"], r["rule"], r["condition"], r["on_violation"], r.get("failed_rows").cloned().unwrap_or(serde_json::Value::Null)])).collect();
            assert_eq!(
                shown,
                vec![
                    j!(["old", "old_c_fkey", "FOREIGN KEY (c) REFERENCES customers(id)", "unchecked", null]),
                    j!(["orders", "at_spot", "FOREIGN KEY (x, y) REFERENCES spots(x, y) MATCH FULL", "keep", 2]),
                    j!(["orders", "orders_customer_fkey", "FOREIGN KEY (customer) REFERENCES customers(id)", "drop", 1]),
                ],
                "a materialized view's FOREIGN KEY is a fact, not listed"
            );
            let rejects = json(app.query("SELECT rule, reason FROM pondra.rejects WHERE object = 'orders'", None, &node.scope).await.unwrap());
            assert_eq!(rejects, j!([{"rule": "orders_customer_fkey", "reason": "FOREIGN KEY (customer) REFERENCES customers(id)"}]), "a link's reject gives its clause");

            // (rows (1, NULL) and (7, 7) break it: refused while they are there)
            let e = run("ALTER TABLE orders ADD CONSTRAINT at_spot2 FOREIGN KEY (x, y) REFERENCES spots (x, y) MATCH FULL NOT ENFORCED ON VIOLATION FAIL").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            assert!(format!("{e:#}").contains("2 rows already there have a key no row of \"spots\" holds"), "{e:#}");
            run("DELETE FROM orders WHERE a IN (3, 5)").await.unwrap();
            run("ALTER TABLE orders ADD CONSTRAINT at_spot2 FOREIGN KEY (x, y) REFERENCES spots (x, y) MATCH FULL NOT ENFORCED ON VIOLATION FAIL").await.unwrap();
            let e = run("INSERT INTO orders VALUES (6, 1, 1, NULL)").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            assert!(format!("{e:#}").contains("\"at_spot2\": MATCH FULL does not allow mixing of null and nonnull key values."), "{e:#}");
            run("INSERT INTO orders VALUES (7, 1, NULL, NULL)").await.unwrap();
            marks.abort();
        })
        .await
    }

    /// Step 9 T4-2c: a link added to a table with rows counts the rows already there that break it. FAIL refuses the ADD and keeps
    /// nothing; Keep adds it and says how many break it (said once, by the node that ran it, never in its answer); a FAIL link
    /// over rows that break none is added with no notice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_links_rows_already_there_are_counted_when_it_is_added() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            run("CREATE TABLE customers (id BIGINT PRIMARY KEY)").await.unwrap();
            run("INSERT INTO customers VALUES (1), (2)").await.unwrap();
            run("CREATE TABLE orders (id BIGINT, customer BIGINT)").await.unwrap();
            run("INSERT INTO orders VALUES (1, 1), (2, 3), (3, NULL), (4, 3)").await.unwrap();
            let e = run("ALTER TABLE orders ADD CONSTRAINT o_fk FOREIGN KEY (customer) REFERENCES customers NOT ENFORCED ON VIOLATION FAIL").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            assert!(format!("{e:#}").contains("2 rows already there have a key no row of \"customers\" holds"), "{e:#}");
            let entry = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("orders")).await.unwrap().unwrap();
            assert!(!entry.constraints.iter().any(|c| c.name == "o_fk"), "nothing kept");
            run("INSERT INTO orders VALUES (5, 9)").await.unwrap(); // (nothing kept: no check)
            let answer = run("ALTER TABLE orders ADD CONSTRAINT o_keep FOREIGN KEY (customer) REFERENCES customers NOT ENFORCED").await.unwrap();
            assert_eq!(answer["notice"], serde_json::json!(crate::write::already_breaking("o_keep", "orders", 3)));
            assert!(answer.get("link").is_none(), "the link is the node's, never in the answer");
            run("DELETE FROM orders WHERE customer NOT IN (1, 2)").await.unwrap();
            let answer = run("ALTER TABLE orders ADD CONSTRAINT o_fail FOREIGN KEY (customer) REFERENCES customers NOT ENFORCED ON VIOLATION FAIL").await.unwrap();
            assert!(answer.get("notice").is_none(), "{answer}");
            let e = run("INSERT INTO orders VALUES (6, 7)").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:#}");
            marks.abort();
        })
        .await
    }

    /// A FAIL link refuses an INSERT … SELECT as it refuses an INSERT VALUES: 23503, its words, nothing landed; and a one-row
    /// INSERT's parent is found by a point lookup on its key (`constraints::held_now`), a NULL key held, as by a query.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fail_link_refuses_an_insert_select_with_its_code() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            run("CREATE TABLE p (id BIGINT PRIMARY KEY)").await.unwrap();
            run("INSERT INTO p VALUES (1)").await.unwrap();
            run("CREATE TABLE f (id BIGINT, pid BIGINT, CONSTRAINT fail_p FOREIGN KEY (pid) REFERENCES p NOT ENFORCED ON VIOLATION FAIL)").await.unwrap();
            for sql in ["INSERT INTO f VALUES (1, 9)", "INSERT INTO f SELECT id, pid FROM (VALUES (1, 9), (2, 1)) AS v (id, pid)"] {
                let e = run(sql).await.unwrap_err();
                assert_eq!(crate::codes::of(&e), "23503", "{sql}: {e:?}");
                assert!(format!("{e:#}").contains("violates foreign key constraint \"fail_p\""), "{sql}: {e:#}");
            }
            run("INSERT INTO f VALUES (3, 1), (4, NULL)").await.unwrap();
            let n = app.query("SELECT count(*) AS n FROM f", None, &node.scope).await.unwrap();
            let n: serde_json::Value = serde_json::from_slice(&crate::answer::json(&n).unwrap()).unwrap();
            assert_eq!(n, serde_json::json!([{"n": 2}]), "only the held and the NULL rows landed");
            marks.abort();
        })
        .await
    }

    /// A self-reference of a bulk INSERT … SELECT is checked over all the statement's rows, as Postgres checks a statement's
    /// FOREIGN KEYs after it: a hierarchy whose parent row is in the next 8,192-row batch loads whole, and a row whose boss no
    /// row holds is refused, counted or left out as its clause says (`write::settled`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_self_reference_of_a_bulk_insert_is_checked_over_all_its_rows() {
        use serde_json::json as j;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let ask = |sql: &str| {
                let (app, scope, sql) = (app.clone(), node.scope.clone(), sql.to_string());
                async move { serde_json::from_slice::<serde_json::Value>(&crate::answer::json(&app.query(&sql, None, &scope).await.unwrap()).unwrap()).unwrap() }
            };
            let hierarchy = |t: &str| format!("INSERT INTO {t} SELECT value AS id, CASE WHEN value < 20000 THEN value + 1 END AS boss FROM range(1, 20001)");
            let bad = |t: &str| format!("INSERT INTO {t} SELECT value AS id, CASE WHEN value IN (20003, 20007, 20013) THEN 999999 ELSE 1 END AS boss FROM range(20001, 20014)");
            for (table, clause) in [("emp_fail", " ON VIOLATION FAIL"), ("emp_keep", ""), ("emp_drop", " ON VIOLATION DROP ROW")] {
                run(&format!("CREATE TABLE {table} (id BIGINT UNIQUE NOT ENFORCED, boss BIGINT, CONSTRAINT up FOREIGN KEY (boss) REFERENCES {table} (id) NOT ENFORCED{clause})")).await.unwrap();
                assert_eq!(run(&hierarchy(table)).await.unwrap()["rows"], j!(20000), "{table}: the hierarchy's rows");
                assert_eq!(ask(&format!("SELECT COALESCE(sum(failed_rows), 0) AS n FROM pondra.checks WHERE object = '{table}'")).await, j!([{"n": 0}]), "{table}: no row fails");
                assert_eq!(ask(&format!("SELECT count(*) AS n FROM pondra.rejects WHERE object = '{table}'")).await, j!([{"n": 0}]), "{table}: nothing left out");
            }

            let e = run(&bad("emp_fail")).await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "23503", "{e:?}");
            assert!(format!("{e:#}").contains("violates foreign key constraint \"up\": Key (boss)=(999999) is not present in table \"emp_fail\""), "{e:#}");
            assert_eq!(ask("SELECT count(*) AS n FROM emp_fail").await, j!([{"n": 20000}]), "refused: the 20,000 rows stay alone");

            assert_eq!(run(&bad("emp_keep")).await.unwrap()["rows"], j!(13), "KEEP loads all 13");
            assert_eq!(ask("SELECT COALESCE(sum(failed_rows), 0) AS n FROM pondra.checks WHERE object = 'emp_keep'").await, j!([{"n": 3}]), "and counts 3");

            assert_eq!(run(&bad("emp_drop")).await.unwrap()["rows"], j!(10), "DROP ROW loads the 10 held or NULL");
            assert_eq!(ask("SELECT count(*) AS n FROM emp_drop WHERE boss = 999999").await, j!([{"n": 0}]), "the 3 are left out");
            assert_eq!(ask("SELECT count(_row_id) AS n FROM emp_drop WHERE id > 20000").await, j!([{"n": 10}]), "the kept rows keep their ids");
            assert_eq!(
                ask("SELECT rule, reason FROM pondra.rejects WHERE object = 'emp_drop' ORDER BY reason").await,
                j!([{"rule": "up", "reason": "FOREIGN KEY (boss) REFERENCES emp_drop(id)"}, {"rule": "up", "reason": "FOREIGN KEY (boss) REFERENCES emp_drop(id)"}, {"rule": "up", "reason": "FOREIGN KEY (boss) REFERENCES emp_drop(id)"}]),
                "the 3 rejects give the clause"
            );
            marks.abort();
        })
        .await
    }

    /// Step 9 T4-2c: `violations` counts a key fact's broken rows once, as the node reads them: a FOREIGN KEY's orphans (a NULL
    /// key part is no orphan), MATCH FULL's partial NULLs, a view's own rows only, a self-reference; and a UNIQUE's and a PRIMARY KEY's
    /// duplicates (K1), with a PRIMARY KEY's NULL keys.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_facts_broken_rows_are_counted_once() {
        use crate::constraints::{violations, Constraint, Kind};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            let fk = |columns: &[&str], parent: &str, keys: &[&str], full: bool| Constraint {
                name: "fk".into(),
                kind: Kind::ForeignKey,
                columns: columns.iter().map(|c| c.to_string()).collect(),
                references: Some((parent.to_string(), keys.iter().map(|k| k.to_string()).collect())),
                full,
                enforced: false,
                on: Some(crate::rules::OnViolation::Keep),
                id: String::new(),
            };
            run("CREATE TABLE customers (id BIGINT PRIMARY KEY)").await.unwrap();
            run("INSERT INTO customers VALUES (1), (2)").await.unwrap();
            run("CREATE TABLE orders (id BIGINT, customer BIGINT)").await.unwrap();
            run("INSERT INTO orders VALUES (1, 3), (2, 3), (3, NULL), (4, 1)").await.unwrap();
            run("CREATE VIEW v AS SELECT * FROM orders WHERE id > 1").await.unwrap();
            let customers = fk(&["customer"], "customers", &["id"], false);
            assert_eq!(violations(&app.lake, "orders", &customers, app.lake.visible()).await.unwrap(), Some(2), "a NULL key is no orphan");
            assert_eq!(violations(&app.lake, "v", &customers, app.lake.visible()).await.unwrap(), Some(1), "a view counts its own rows");

            run("CREATE TABLE pp (a BIGINT, b BIGINT, PRIMARY KEY (a, b))").await.unwrap();
            run("INSERT INTO pp VALUES (1, 1)").await.unwrap();
            run("CREATE TABLE cc (x BIGINT, y BIGINT)").await.unwrap();
            run("INSERT INTO cc VALUES (1, 1), (1, NULL), (NULL, NULL), (2, 2)").await.unwrap();
            assert_eq!(violations(&app.lake, "cc", &fk(&["x", "y"], "pp", &["a", "b"], false), app.lake.visible()).await.unwrap(), Some(1), "MATCH SIMPLE");
            assert_eq!(violations(&app.lake, "cc", &fk(&["x", "y"], "pp", &["a", "b"], true), app.lake.visible()).await.unwrap(), Some(2), "MATCH FULL");

            run("CREATE TABLE emp (id BIGINT PRIMARY KEY, boss BIGINT)").await.unwrap();
            run("INSERT INTO emp VALUES (1, NULL), (2, 1), (3, 9)").await.unwrap();
            assert_eq!(violations(&app.lake, "emp", &fk(&["boss"], "emp", &["id"], false), app.lake.visible()).await.unwrap(), Some(1), "a self-reference");

            // (K1: a UNIQUE's rows past each key's first, a key with a NULL passed over; a PRIMARY KEY's those and its NULL keys)
            let unique = |columns: &[&str]| Constraint { name: "u".into(), kind: Kind::Unique, columns: columns.iter().map(|c| c.to_string()).collect(), references: None, full: false, enforced: false, on: None, id: String::new() };
            let key = |columns: &[&str]| Constraint { kind: Kind::PrimaryKey, ..unique(columns) };
            let lake = &app.lake;
            let count = move |object: &'static str, c: Constraint| async move { violations(lake, object, &c, lake.visible()).await.unwrap() };
            assert_eq!(count("customers", unique(&["id"])).await, Some(0), "a key that holds");
            assert_eq!(count("orders", unique(&["customer"])).await, Some(1), "3, 3, NULL, 1: one row past its key's first");
            assert_eq!(count("orders", key(&["customer"])).await, Some(2), "and the NULL key, which a PRIMARY KEY doesn't take");
            assert_eq!(count("v", unique(&["customer"])).await, Some(0), "a view counts its own rows: 3, NULL, 1");
            assert_eq!(count("v", key(&["customer"])).await, Some(1));
            assert_eq!(count("cc", unique(&["x", "y"])).await, Some(0), "(1, 1), (1, NULL), (NULL, NULL), (2, 2)");
            assert_eq!(count("cc", key(&["x", "y"])).await, Some(2), "a NULL in any part of the key");
            run("INSERT INTO cc VALUES (1, 1), (1, 1), (1, NULL)").await.unwrap();
            assert_eq!(count("cc", unique(&["x", "y"])).await, Some(2), "a key's every row past its first");
            assert_eq!(count("cc", key(&["x", "y"])).await, Some(5));
            assert_eq!(count("cc", unique(&[])).await, None, "a fact with no columns isn't counted");
            marks.abort();
        })
        .await
    }

    /// A link's parent is found by the leader when its table is made: one that isn't there, isn't a table, has no key, has no
    /// such key or a key of another type is refused with Postgres's SQLSTATE, and nothing is kept for it. One that matches is
    /// taken (a self-reference too). An ALTER TABLE naming a missing parent leaves the table's constraints as they were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_links_parent_is_resolved_by_its_leader() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            run("CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT)").await.unwrap();
            run("CREATE VIEW v AS SELECT 1 AS id").await.unwrap();
            run("CREATE TABLE plain (id INT, code TEXT UNIQUE NOT ENFORCED)").await.unwrap();
            for (sql, code) in [
                ("CREATE TABLE c1 (x INT REFERENCES nowhere NOT ENFORCED)", "42P01"),
                ("CREATE TABLE c2 (x INT REFERENCES v NOT ENFORCED)", "42809"),
                ("CREATE TABLE c3 (x INT REFERENCES plain NOT ENFORCED)", "42704"),
                ("CREATE TABLE c4 (x INT REFERENCES customers (nope) NOT ENFORCED)", "42703"),
                ("CREATE TABLE c5 (x INT REFERENCES plain (id) NOT ENFORCED)", "42830"),
                ("CREATE TABLE c6 (x INT, y INT, FOREIGN KEY (x, y) REFERENCES customers (id) NOT ENFORCED)", "42830"),
                ("CREATE TABLE c7 (x TEXT REFERENCES customers NOT ENFORCED)", "42804"),
            ] {
                let e = run(sql).await.unwrap_err();
                assert_eq!(crate::codes::of(&e), code, "{sql}: {e:#}");
                let name = sql.split_whitespace().nth(2).unwrap();
                assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(name)).await.unwrap().is_none(), "{name} is not made");
            }
            for sql in [
                "CREATE TABLE c8 (x INT REFERENCES customers NOT ENFORCED)",
                "CREATE TABLE c9 (x TEXT REFERENCES plain (code) NOT ENFORCED)",
                "CREATE TABLE emp (id INT PRIMARY KEY, boss INT REFERENCES emp NOT ENFORCED)",
            ] {
                run(sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let e = run("ALTER TABLE c8 ADD CONSTRAINT bad FOREIGN KEY (x) REFERENCES nowhere (id) NOT ENFORCED").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "42P01", "{e:#}");
            let c8 = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("c8")).await.unwrap().unwrap();
            assert_eq!(c8.constraints.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(), ["c8_x_fkey"]);
            marks.abort();
        })
        .await
    }

    /// A parent is held by its links (`ddl::labelled`): a DROP, or a DROP or TYPE of a column a link uses, is refused by name; a
    /// DROP of a column no link uses runs; a self-reference holds nothing. The records say what a scan derives (kept or not).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parent_is_held_by_its_links() {
        use crate::ddl::{records_under, DEPENDS};
        crate::auth::as_node(async {
            for keep in [false, true] {
                let (app, marks) = lake_app().await;
                let lake = app.lake.clone();
                let node = crate::auth::Principal::node();
                let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
                let query = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                        let who = crate::routines::Who::signed(node.clone(), node.role, false);
                        let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                        anyhow::Ok(crate::statement::whole(ran).await?.rows)
                    }
                };
                if keep {
                    lake.cat.keep_records().await.unwrap();
                }
                run("CREATE TABLE customers (id BIGINT PRIMARY KEY, code INT UNIQUE NOT ENFORCED, name TEXT)").await.unwrap();
                run("INSERT INTO customers VALUES (1, 5, 'x')").await.unwrap();
                run("CREATE TABLE orders (a BIGINT, customer BIGINT REFERENCES customers NOT ENFORCED, code INT REFERENCES customers (code) NOT ENFORCED)").await.unwrap();
                run("CREATE TABLE emp (a BIGINT, id BIGINT PRIMARY KEY, boss BIGINT REFERENCES emp NOT ENFORCED)").await.unwrap();
                if keep {
                    let (mut kept, mut scanned) = (records_under(&lake, &[DEPENDS.into()], true).await.unwrap(), records_under(&lake, &[DEPENDS.into()], false).await.unwrap());
                    kept.sort();
                    scanned.sort();
                    assert_eq!(kept, scanned, "the records a scan derives");
                }
                let e = run("DROP TABLE customers").await.unwrap_err();
                assert_eq!(crate::codes::of(&e), "2BP01", "keep {keep}: {e:#}");
                assert_eq!(format!("{e:#}"), "customers is referenced by constraint orders_customer_fkey on table orders, constraint orders_code_fkey on table orders: DROP TABLE customers CASCADE drops them too, or drop them first", "keep {keep}");
                for sql in ["ALTER TABLE customers DROP COLUMN code", "ALTER TABLE customers ALTER COLUMN code TYPE BIGINT"] {
                    let e = run(sql).await.unwrap_err();
                    assert_eq!(crate::codes::of(&e), "2BP01", "keep {keep}: {sql}: {e:#}");
                    assert_eq!(format!("{e:#}"), "customers is used by constraint orders_code_fkey on table orders, which names its columns: drop it first", "keep {keep}: {sql}");
                }
                run("ALTER TABLE customers DROP COLUMN name").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let said = query("SELECT name, kind, reader, reader_kind, how FROM pondra.depends WHERE how = 'references' ORDER BY reader").await.unwrap();
                assert_eq!(texts(said), ["customers table orders table references"], "keep {keep}: one row per child and parent");
                run("TRUNCATE customers").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                run("DROP TABLE emp").await.unwrap_or_else(|e| panic!("keep {keep}: a self-reference holds nothing: {e:#}"));
                marks.abort();
            }
        })
        .await
    }

    /// A DROP … CASCADE takes a parent's links with the views that read it (`views_reading`: one step each, the child kept),
    /// and UNDROP brings no link back with a parent: a child undropped after its parent went answers the notice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cascade_drops_a_parents_links_and_undrop_brings_none_back() {
        crate::auth::as_node(async {
            for keep in [false, true] {
                let (app, marks) = lake_app().await;
                let lake = app.lake.clone();
                let node = crate::auth::Principal::node();
                let make = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                        crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    }
                };
                // (through `statement::run`, as a door runs it: CASCADE is taken apart there; EXPLAIN's rows are returned)
                let run = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                        let who = crate::routines::Who::signed(node.clone(), node.role, false);
                        let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                        anyhow::Ok(crate::statement::whole(ran).await?.rows)
                    }
                };
                if keep {
                    lake.cat.keep_records().await.unwrap();
                }
                make("CREATE TABLE customers (id BIGINT PRIMARY KEY)").await;
                make("CREATE TABLE orders (a BIGINT, customer BIGINT REFERENCES customers NOT ENFORCED)").await;
                make("CREATE VIEW v AS SELECT * FROM customers").await;
                let plan = texts(run("EXPLAIN DROP TABLE customers CASCADE").await.unwrap());
                assert_eq!(plan, ["drop DROP VIEW \"v\"", "drop ALTER TABLE \"orders\" DROP CONSTRAINT orders_customer_fkey", "drop DROP TABLE customers"], "keep {keep}");
                run("DROP TABLE customers CASCADE").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let orders = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("orders")).await.unwrap().unwrap();
                assert!(orders.constraints.is_empty(), "keep {keep}: orders keeps no constraint: {:?}", orders.constraints);
                run("UNDROP TABLE customers").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                run("DROP TABLE customers").await.unwrap_or_else(|e| panic!("keep {keep}: no link came back: {e:#}"));

                make("CREATE TABLE p2 (id BIGINT PRIMARY KEY)").await;
                make("CREATE TABLE c2 (a BIGINT, x BIGINT REFERENCES p2 NOT ENFORCED)").await;
                run("DROP TABLE c2").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                run("DROP TABLE p2").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let answer = crate::write::on_node(&app, crate::write::parse("UNDROP TABLE c2").unwrap(), None, &node).await.unwrap();
                assert_eq!(answer["notice"], "c2's constraint c2_x_fkey references p2, which isn't there: no row holds its keys until a table p2 is made (or ALTER TABLE c2 DROP CONSTRAINT c2_x_fkey)", "keep {keep}");
                run("INSERT INTO c2 VALUES (1, 1)").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                assert_eq!(texts(run("SELECT rule, failed_rows FROM pondra.checks WHERE rule = 'c2_x_fkey'").await.unwrap()), ["c2_x_fkey 1"], "keep {keep}: the row is an orphan, counted");
                run("UNDROP TABLE p2").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let e = run("DROP TABLE p2").await.unwrap_err();
                assert_eq!(crate::codes::of(&e), "2BP01", "keep {keep}: the link is back: {e:#}");

                make("CREATE SCHEMA s").await;
                make("CREATE TABLE s.p (id BIGINT PRIMARY KEY)").await;
                make("CREATE TABLE s.c (x BIGINT REFERENCES s.p NOT ENFORCED)").await;
                make("CREATE TABLE outside (x BIGINT REFERENCES s.p NOT ENFORCED)").await;
                let e = crate::write::on_node(&app, crate::write::parse("DROP SCHEMA s CASCADE").unwrap(), None, &node).await.unwrap_err();
                assert_eq!(format!("{e:#}"), "schema s is referenced by constraint outside_x_fkey on table outside: drop them first", "keep {keep}");
                run("DROP SCHEMA s CASCADE").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let outside = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("outside")).await.unwrap().unwrap();
                assert!(outside.constraints.is_empty(), "keep {keep}: outside keeps no constraint");
                run("UNDROP SCHEMA s").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let e = run("DROP TABLE s.p").await.unwrap_err();
                assert!(crate::codes::of(&e) == "2BP01" && format!("{e:#}").contains("constraint c_x_fkey on table s.c"), "keep {keep}: in-schema links came back: {e:#}");
                marks.abort();
            }
        })
        .await
    }

    /// A parent's renames carry its links (`moved`, `column_changed`'s RENAME, `replace`): a column's or the table's new name is the
    /// one its links name, the links still count their rows after both, a CREATE OR REPLACE keeps the links its key columns
    /// still have, and a self-reference follows its own renames.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parents_renames_carry_its_links() {
        use crate::ddl::{records_under, DEPENDS};
        let refer = |m: &crate::store::TableMeta, c: &str| m.constraints.iter().find(|x| x.name == c).and_then(|x| x.references.clone());
        crate::auth::as_node(async {
            for keep in [false, true] {
                let (app, marks) = lake_app().await;
                let lake = app.lake.clone();
                let node = crate::auth::Principal::node();
                let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
                let query = |sql: &'static str| {
                    let (app, node) = (app.clone(), node.clone());
                    async move {
                        let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
                        let who = crate::routines::Who::signed(node.clone(), node.role, false);
                        let ran = crate::statement::run(&app, req, crate::statement::How::NONE, who, crate::answer::Takes::Rows).await?;
                        anyhow::Ok(crate::statement::whole(ran).await?.rows)
                    }
                };
                if keep {
                    lake.cat.keep_records().await.unwrap();
                }
                run("CREATE TABLE customers (id BIGINT PRIMARY KEY, code INT UNIQUE NOT ENFORCED, name TEXT)").await.unwrap();
                run("INSERT INTO customers VALUES (1, 5, 'x')").await.unwrap();
                run("CREATE TABLE orders (a BIGINT, customer BIGINT REFERENCES customers NOT ENFORCED, code INT REFERENCES customers (code) NOT ENFORCED)").await.unwrap();
                run("CREATE TABLE emp (a BIGINT, id BIGINT PRIMARY KEY, boss BIGINT REFERENCES emp NOT ENFORCED)").await.unwrap();

                run("ALTER TABLE customers RENAME COLUMN code TO ref").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let orders = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("orders")).await.unwrap().unwrap();
                assert_eq!(refer(&orders, "orders_code_fkey"), Some(("customers".to_string(), vec!["ref".to_string()])), "keep {keep}: the link names the new column");

                run("ALTER TABLE customers RENAME TO clients").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let orders = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("orders")).await.unwrap().unwrap();
                assert_eq!(refer(&orders, "orders_code_fkey").map(|r| r.0), Some("clients".to_string()), "keep {keep}");
                assert_eq!(refer(&orders, "orders_customer_fkey").map(|r| r.0), Some("clients".to_string()), "keep {keep}");
                let said = query("SELECT name, kind, reader, reader_kind, how FROM pondra.depends WHERE how = 'references' ORDER BY reader").await.unwrap();
                assert_eq!(texts(said), ["clients table orders table references"], "keep {keep}");
                if keep {
                    let (mut kept, mut scanned) = (records_under(&lake, &[DEPENDS.into()], true).await.unwrap(), records_under(&lake, &[DEPENDS.into()], false).await.unwrap());
                    kept.sort();
                    scanned.sort();
                    assert_eq!(kept, scanned, "keep {keep}: the records a scan derives");
                }

                run("INSERT INTO orders VALUES (1, 1, 5), (2, 1, 9), (3, 2, 5)").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let counts = query("SELECT rule, failed_rows FROM pondra.checks WHERE rule LIKE 'orders_%' ORDER BY rule").await.unwrap();
                assert_eq!(texts(counts), ["orders_code_fkey 1", "orders_customer_fkey 1"], "keep {keep}: still checked after both renames");

                let e = run("DROP TABLE clients").await.unwrap_err();
                assert_eq!(crate::codes::of(&e), "2BP01", "keep {keep}: {e:#}");
                assert!(format!("{e:#}").starts_with("clients is referenced by constraint"), "keep {keep}: {e:#}");

                let e = run("CREATE OR REPLACE TABLE clients (id BIGINT PRIMARY KEY)").await.unwrap_err();
                assert_eq!(crate::codes::of(&e), "2BP01", "keep {keep}: {e:#}");
                assert!(format!("{e:#}").contains("orders_code_fkey"), "keep {keep}: {e:#}");
                run("CREATE OR REPLACE TABLE clients (id BIGINT PRIMARY KEY, ref INT UNIQUE NOT ENFORCED)").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let orders = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("orders")).await.unwrap().unwrap();
                assert_eq!(refer(&orders, "orders_code_fkey"), Some(("clients".to_string(), vec!["ref".to_string()])), "keep {keep}: the replace keeps it");
                assert_eq!(refer(&orders, "orders_customer_fkey"), Some(("clients".to_string(), vec!["id".to_string()])), "keep {keep}");

                run("ALTER TABLE emp RENAME COLUMN id TO emp_id").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                run("ALTER TABLE emp RENAME TO staff").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let staff = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("staff")).await.unwrap().unwrap();
                assert_eq!(refer(&staff, "emp_boss_fkey"), Some(("staff".to_string(), vec!["emp_id".to_string()])), "keep {keep}: a self-reference follows its renames");
                run("INSERT INTO staff VALUES (1, 1, NULL), (2, 2, 1), (3, 3, 9)").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                let counts = query("SELECT rule, failed_rows FROM pondra.checks WHERE rule LIKE 'emp_%' ORDER BY rule").await.unwrap();
                assert_eq!(texts(counts), ["emp_boss_fkey 1"], "keep {keep}");
                run("DROP TABLE staff").await.unwrap_or_else(|e| panic!("keep {keep}: {e:#}"));
                marks.abort();
            }
        })
        .await
    }

    /// A parent in a transaction (`txn::kept_ddl`, `write_changes`): a DROP of it while its child is there is refused by name, and
    /// dropping both in one transaction goes through at COMMIT.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_parent_in_a_transaction() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let make = |sql: &'static str| {
                let (app, node) = (app.clone(), node.clone());
                async move {
                    let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                    crate::write::on_node(&app, stmt, None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                }
            };
            make("CREATE TABLE customers (id BIGINT PRIMARY KEY)").await;
            make("CREATE TABLE orders (a BIGINT, customer BIGINT REFERENCES customers NOT ENFORCED)").await;
            in_session(&app, "t", "BEGIN").await.unwrap();
            let e = in_session(&app, "t", "ALTER TABLE customers RENAME TO clients").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").ends_with("customers is referenced by constraint orders_customer_fkey on table orders: rename it outside a transaction, where the constraint follows it"), "{e:#}");
            in_session(&app, "t", "ROLLBACK").await.unwrap();
            in_session(&app, "t", "BEGIN").await.unwrap();
            let e = in_session(&app, "t", "DROP TABLE customers").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "2BP01", "{e:#}");
            in_session(&app, "t", "ROLLBACK").await.unwrap();
            in_session(&app, "t", "BEGIN").await.unwrap();
            in_session(&app, "t", "DROP TABLE orders").await.unwrap();
            in_session(&app, "t", "DROP TABLE customers").await.unwrap();
            in_session(&app, "t", "COMMIT").await.unwrap();
            for name in ["customers", "orders"] {
                assert!(app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(name)).await.unwrap().is_none(), "{name} is gone");
            }
            marks.abort();
        })
        .await
    }

    /// A FOREIGN KEY made before links (a fact: `on` None) said again plainly by CREATE OR ALTER stays a fact; said with ON
    /// VIOLATION it is refused (0A000), as it would change what the table does.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fact_said_again_by_create_or_alter_stays_a_fact() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let run = |sql: &str| crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node);
            run("CREATE TABLE customers (id BIGINT PRIMARY KEY)").await.unwrap();
            run("CREATE TABLE orders2 (id BIGINT PRIMARY KEY, customer BIGINT REFERENCES customers NOT ENFORCED)").await.unwrap();
            // (a FOREIGN KEY as a node from before links kept it: its `on` none, its parent as written, no id)
            let key = crate::store::table_key("orders2");
            let mut meta = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
            for c in meta.constraints.iter_mut().filter(|c| c.kind == crate::table_record::Kind::ForeignKey) {
                (c.on, c.references, c.id) = (None, Some(("customers".into(), vec![])), String::new());
            }
            app.lake.cat.commit(vec![(key.clone(), crate::store::json(&meta))], &[]).await.unwrap();
            run("CREATE OR ALTER TABLE orders2 (id BIGINT PRIMARY KEY, customer BIGINT REFERENCES customers NOT ENFORCED)").await.unwrap();
            let after = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
            assert!(after.constraints.iter().all(|c| c.on.is_none()), "{:?}", after.constraints);
            let e = run("CREATE OR ALTER TABLE orders2 (id BIGINT PRIMARY KEY, customer BIGINT REFERENCES customers NOT ENFORCED ON VIOLATION FAIL)").await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("was made before FOREIGN KEYs were checked"), "{e:#}");
            marks.abort();
        })
        .await
    }

    /// The run log's first column as text (null: None), read as a query reads it.
    /// `pondra.table_metrics` read with a filter on `table_name` works out the tables it names, and with none every table's
    /// (12-10 audit M8): each table's rows, by its name.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn table_metrics_reads_the_tables_its_filter_names() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE ma (x BIGINT)", "CREATE TABLE mb (x BIGINT)", "INSERT INTO ma VALUES (1)", "INSERT INTO mb VALUES (2)"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let names = |sql: &'static str| {
                let app = &app;
                async move {
                    let mut n = run_log_texts(app, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
                    n.sort();
                    n.dedup();
                    n
                }
            };
            let (ma, mb) = (Some("ma".to_string()), Some("mb".to_string()));
            assert_eq!(names("SELECT table_name FROM pondra.table_metrics WHERE table_name = 'ma'").await, [ma.clone()]);
            assert_eq!(names("SELECT table_name FROM pondra.table_metrics WHERE table_name IN ('ma', 'mb')").await, [ma.clone(), mb.clone()]);
            let all = names("SELECT table_name FROM pondra.table_metrics").await;
            assert!(all.contains(&ma) && all.contains(&mb), "every table with no filter: {all:?}");
        })
        .await;
    }

    /// `pondra.anomalies` and `pondra.health` work out only the tables their filter names (audit M1, 12-12): the metrics
    /// `table_metrics::read` gives for the wanted tables are those tables' alone, and the anomalies provider pushes a
    /// `table_name` filter down (`Inexact`, as `pondra.table_metrics`' does).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn anomalies_and_health_read_the_tables_their_filter_names() {
        use datafusion::arrow::array::{Array, AsArray, RecordBatch};
        use datafusion::logical_expr::TableProviderFilterPushDown;
        use datafusion::prelude::{col, lit};
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE aa (x BIGINT)", "CREATE TABLE ab (x BIGINT)", "INSERT INTO aa VALUES (1)", "INSERT INTO ab VALUES (2)"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let health = run_log_texts(&app, "SELECT DISTINCT table_name FROM pondra.health WHERE table_name = 'aa'").await.unwrap();
            assert_eq!(health, [Some("aa".to_string())], "health of aa only");
            let tables = |bs: &[RecordBatch]| {
                let mut out: Vec<String> = bs.iter().flat_map(|b| {
                    let c = b.column_by_name("table_name").unwrap().as_string::<i32>().clone();
                    (0..c.len()).map(|i| c.value(i).to_string()).collect::<Vec<_>>()
                }).collect();
                out.sort();
                out.dedup();
                out
            };
            let state = crate::query::session_for(&app.lake, "", "", None, &node.scope).await.unwrap().state();
            let wanted = std::collections::HashSet::from(["aa".to_string()]);
            let (only, _) = crate::table_metrics::read(&app.lake, &state, None, &node.scope, Some(&wanted)).await.unwrap();
            assert_eq!(tables(&only), vec!["aa"], "the wanted table's rows alone");
            let (every, _) = crate::table_metrics::read(&app.lake, &state, None, &node.scope, None).await.unwrap();
            assert!(tables(&every).contains(&"aa".to_string()) && tables(&every).contains(&"ab".to_string()), "every table with no filter: {:?}", tables(&every));
            let provider = crate::anomalies::table(&app.lake, None, &node.scope).await.unwrap();
            assert_eq!(provider.supports_filters_pushdown(&[&col("table_name").eq(lit("aa"))]).unwrap(), vec![TableProviderFilterPushDown::Inexact]);
        })
        .await;
    }

    async fn run_log_texts(app: &crate::app::App, sql: &str) -> anyhow::Result<Vec<Option<String>>> {
        use datafusion::arrow::array::{Array, StringArray};
        let mut out = vec![];
        for b in app.query(sql, None, &crate::auth::Principal::node().scope).await? {
            let c = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8)?;
            let c = c.as_any().downcast_ref::<StringArray>().ok_or_else(|| anyhow::anyhow!("not text"))?;
            out.extend((0..c.len()).map(|i| c.is_valid(i).then(|| c.value(i).to_string())));
        }
        Ok(out)
    }

    /// A run log made by a build before step 11 J4 (twelve columns) gets the new ones once, at its end: its old rows keep
    /// them null, a run written now fills them, and a run marked stopped by this build keeps its kind and try (`stopped`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_old_run_log_gets_the_new_columns() -> anyhow::Result<()> {
        use crate::runs::{columns, stopped, Run, Started, TABLE};
        use datafusion::arrow::array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
        use std::sync::Arc;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let me = app.members.me().to_string();
            let old: Vec<(String, String)> = columns()[..12].to_vec();
            anyhow::ensure!(old.last().is_some_and(|(c, _)| c == "_deleted"), "the old columns end at _deleted");
            // (the entry as a build before step 11 J4 made it)
            let mut entry = crate::store::TableMeta::with_columns(old.clone());
            entry.key = vec!["id".into()];
            entry.ttl = Some(("started".into(), 30 * 86400));
            entry.tiered = app.lake.visible();
            entry.ids = true;
            app.lake.cat.commit(vec![(crate::store::table_key(TABLE), crate::store::json(&entry))], &[]).await?;
            // (a row as that build wrote it: its twelve columns)
            let now = crate::log::now_ms();
            let arrays: Vec<ArrayRef> = old
                .iter()
                .map(|(name, ty)| -> ArrayRef {
                    match ty.as_str() {
                        "Utf8" => Arc::new(StringArray::from(vec![Some(match name.as_str() { "id" => "old-run", "status" => "ok", _ => "x" })])),
                        "Boolean" => Arc::new(BooleanArray::from(vec![None::<bool>])),
                        _ => Arc::new(TimestampMicrosecondArray::from(vec![Some(now as i64 * 1000)]).with_timezone("UTC")),
                    }
                })
                .collect();
            let batch = RecordBatch::try_new(crate::answer::schema(&old)?, arrays)?;
            app.log()?.append(TABLE.into(), crate::log::Src { producer: "old-node".into(), seq: 1, prev: None, door: false, for_table: None }, batch).await?;
            // (a view's filling as this build runs it: its first line makes the log grow, and its row is written)
            let run = Run::job(&app, "test", "v", "j", serde_json::json!({}), Started::of("view.rerun"));
            tokio::time::timeout(std::time::Duration::from_secs(10), run.ended(&app, "ok", None, vec![])).await??;
            // (a task's second try, running when its node stopped under it: twenty columns, started a second ago)
            let started = now - 1000;
            let text = |v: Option<&str>| Arc::new(StringArray::from(vec![v])) as ArrayRef;
            let time = |ms: u64| Arc::new(TimestampMicrosecondArray::from(vec![Some(ms as i64 * 1000)]).with_timezone("UTC")) as ArrayRef;
            let int = |v: Option<i64>| Arc::new(Int64Array::from(vec![v])) as ArrayRef;
            let arrays = vec![
                text(Some("task-row")), text(Some("t")), text(Some("schedule")), text(Some(me.as_str())), text(Some("task:t:1")), text(Some("{}")),
                time(started), Arc::new(TimestampMicrosecondArray::from(vec![None::<i64>]).with_timezone("UTC")) as ArrayRef,
                text(Some("running")), text(None), text(None), Arc::new(BooleanArray::from(vec![None::<bool>])) as ArrayRef,
                text(Some("task")), text(None), int(Some(2)), text(None), text(None), text(None), text(None), int(None),
            ];
            let batch = RecordBatch::try_new(crate::answer::schema(&columns())?, arrays)?;
            app.log()?.append(TABLE.into(), crate::log::Src { producer: "new-node".into(), seq: 1, prev: None, door: false, for_table: None }, batch).await?;
            stopped(&app, crate::log::now_ms(), Some(me.as_str())).await?;
            let want = Some("stopped task 2".to_string());
            let mut got = vec![];
            for _ in 0..34 {
                got = run_log_texts(&app, "SELECT status || ' ' || kind || ' ' || CAST(attempt AS VARCHAR) FROM pondra.runs WHERE id = 'task-row'").await?;
                if got == [want.clone()] {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert_eq!(got, vec![want], "the stopped run keeps its kind and try");
            // (the entry: its new columns at the end, and none added twice)
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(TABLE)).await?.ok_or_else(|| anyhow::anyhow!("no run log"))?;
            assert_eq!(meta.to_columns(), columns(), "the new columns, at the end");
            crate::runs::create_log(&app.lake).await?;
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(TABLE)).await?.ok_or_else(|| anyhow::anyhow!("no run log"))?;
            assert_eq!(meta.to_columns(), columns(), "asked again: none added twice");
            assert_eq!(run_log_texts(&app, "SELECT kind FROM pondra.runs WHERE id = 'old-run'").await?, vec![None], "the old row stays, its new columns null");
            assert_eq!(run_log_texts(&app, "SELECT kind FROM pondra.runs WHERE routine = 'v'").await?, vec![Some("view.rerun".to_string())], "a run written now says its kind");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
    }

    /// A job kind's run that found nothing to do has no row; one that committed says what it wrote, and one that failed its
    /// error (`runs::ran`; asked, so each is written as it ends).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_job_run_is_a_row_only_when_it_did_something_or_failed() -> anyhow::Result<()> {
        use crate::runs::{ran, Did, Started};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let how = || Started { by: Some("asked".into()), ..Started::of("view.rerun") };
            let began = crate::log::now_ms();
            ran(&app, how(), "idle", "rerun:idle", began, 0, &Ok(Did::Nothing), None);
            ran(&app, how(), "busy", "rerun:busy", began, 0, &Ok(Did::Wrote(5)), Some("every group"));
            ran(&app, how(), "broken", "rerun:broken", began, 0, &Err(anyhow::anyhow!("boom")), None);
            let sql = "SELECT routine || ' ' || status || ' ' || job || ' ' || coalesce(notices, error) || ' / ' || coalesce(why, '-') FROM pondra.runs WHERE kind = 'view.rerun' ORDER BY routine";
            let want = vec![Some("broken failed rerun:broken boom / -".to_string()), Some("busy ok rerun:busy 5 rows written / every group".to_string())];
            let mut got = vec![];
            for _ in 0..34 {
                got = run_log_texts(&app, sql).await?;
                if got == want {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert_eq!(got, want, "a run that found nothing to do has no row");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
    }

    /// 12-11 audit L5: a view's run that fails after its pick keeps the pick's why in its row (`rerun::here` notes it on
    /// its turn as `to_run` answers; `runs::recorded_why` writes it).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_view_run_says_its_pick() -> anyhow::Result<()> {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE TABLE dz (k INT, x INT)", "INSERT INTO dz VALUES (1, 1), (2, 2)",
                "CREATE MATERIALIZED VIEW dzv AS SELECT k, median(100 / x) AS m FROM dz GROUP BY k", "INSERT INTO dz VALUES (1, 0)",
            ] {
                run_sql(&app, &node, sql).await.unwrap();
            }
            let _ = run_sql(&app, &node, "REFRESH MATERIALIZED VIEW dzv").await; // (its run divides by zero)
            let sql = "SELECT coalesce(why, '-') FROM pondra.runs WHERE kind = 'view.rerun' AND routine = 'dzv' AND status = 'failed'";
            let mut got = vec![];
            for _ in 0..34 {
                got = run_log_texts(&app, sql).await?;
                if !got.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert!(!got.is_empty() && got.iter().all(|w| w.as_deref().is_some_and(|w| w != "-")), "a failed run's row says its pick: {got:?}");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
    }

    /// 12-10 audit M4: a user reads the runs of the views it sees, not every view's runs and errors (`runs::visible`); the
    /// node reads them all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_user_reads_the_runs_of_the_views_it_sees() -> anyhow::Result<()> {
        use crate::auth::{Credential, Principal};
        use crate::runs::{ran, Did, Started};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = Principal::node();
            for sql in ["CREATE TABLE t (a BIGINT)", "CREATE MATERIALIZED VIEW seen AS SELECT a FROM t", "CREATE MATERIALIZED VIEW hidden AS SELECT a FROM t", "CREATE USER ann PASSWORD 'ann-password-1'", "GRANT SELECT ON seen TO ann"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await?;
            }
            let how = || Started { by: Some("asked".into()), ..Started::of("view.rerun") };
            // (a view's runs' job: `rerun:{its id}`, as `rerun::run_all` writes them)
            let job = |name: &'static str| {
                let lake = app.lake.clone();
                async move { crate::rerun::producer(crate::views::job_id(name, &lake.cat.get::<crate::views::View>(&crate::views::view_key(name)).await.unwrap().unwrap())) }
            };
            let began = crate::log::now_ms();
            ran(&app, how(), "seen", &job("seen").await, began, 0, &Ok(Did::Wrote(1)), None);
            ran(&app, how(), "hidden", &job("hidden").await, began, 0, &Err(anyhow::anyhow!("a secret")), None);
            let sql = "SELECT routine || ' ' || status FROM pondra.runs WHERE kind = 'view.rerun' AND routine IN ('seen', 'hidden') ORDER BY routine, status";
            let (mut got, want) = (vec![], vec![Some("hidden failed".to_string()), Some("seen ok".to_string())]);
            for _ in 0..34 {
                got = run_log_texts(&app, sql).await?;
                if got == want {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert_eq!(got, want, "the node reads every view's runs");
            // (ann's rights as she signs in: a grant made later is hers at her next sign-in)
            async fn ann(app: &crate::app::App) -> anyhow::Result<Principal> {
                crate::signin::again(app, &Credential::Password { user: "ann".into(), password: "ann-password-1".into() }).await.map_err(anyhow::Error::msg)
            }
            async fn read(app: &crate::app::App, sql: &str, ann: &Principal) -> Vec<String> {
                let mut read = vec![];
                for b in app.query(sql, None, &ann.scope).await.unwrap() {
                    let c = datafusion::arrow::compute::cast(b.column(0), &datafusion::arrow::datatypes::DataType::Utf8).unwrap();
                    let c = c.as_any().downcast_ref::<datafusion::arrow::array::StringArray>().expect("text");
                    read.extend((0..datafusion::arrow::array::Array::len(c)).map(|i| c.value(i).to_string()));
                }
                read
            }
            let her = ann(&app).await?;
            assert_eq!(read(&app, sql, &her).await, ["seen ok"], "ann sees seen alone, so reads its runs alone");
            // (12-11 audit L2: hidden dropped and another made under its name, which ann may read: she reads the new one's
            // runs, never the old one's, by its id)
            for sql in ["DROP MATERIALIZED VIEW hidden", "CREATE MATERIALIZED VIEW hidden AS SELECT a FROM t", "GRANT SELECT ON hidden TO ann"] {
                crate::write::on_node(&app, crate::write::parse(sql).unwrap(), None, &node).await?;
            }
            let her = ann(&app).await?;
            assert_eq!(read(&app, sql, &her).await, ["seen ok"], "the old hidden's failed run stays hidden from her");
            ran(&app, how(), "hidden", &job("hidden").await, crate::log::now_ms(), 0, &Ok(Did::Wrote(1)), None);
            let mut seen = vec![];
            for _ in 0..34 {
                seen = read(&app, sql, &her).await;
                if seen.len() == 2 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert_eq!(seen, ["hidden ok", "seen ok"], "the new hidden's run is hers to read");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
    }

    /// A job's ok runs that a commit started fold into one row (its notices say how many runs and rows), written when the
    /// writers end here; its failed run is a row of its own at once (`runs::ran`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_jobs_ok_runs_fold_into_a_row_a_minute() -> anyhow::Result<()> {
        use crate::runs::{ran, Did, Started};
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let how = || Started { by: Some("commit 1".into()), ..Started::of("view.rerun") };
            let began = crate::log::now_ms();
            ran(&app, how(), "folded", "rerun:folded", began, 0, &Ok(Did::Wrote(2)), None);
            ran(&app, how(), "folded", "rerun:folded", began, 0, &Ok(Did::Ran), None);
            ran(&app, how(), "folded", "rerun:folded", began, 0, &Ok(Did::Wrote(3)), None);
            ran(&app, how(), "folded", "rerun:folded", began, 0, &Err(anyhow::anyhow!("boom")), None);
            crate::history::end_writers(&app.lake).await;
            let sql = "SELECT status || ' ' || job || ' ' || coalesce(notices, error) FROM pondra.runs WHERE kind = 'view.rerun' AND routine = 'folded' ORDER BY status";
            let want = vec![Some("failed rerun:folded boom".to_string()), Some("ok rerun:folded 3 runs, 5 rows written".to_string())];
            let mut got = vec![];
            for _ in 0..34 {
                got = run_log_texts(&app, sql).await?;
                if got == want {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert_eq!(got, want, "the minute's ok runs are one row");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
    }

    /// J9: a view kept by key's run has the most its statements held at once (`query::peaked`: one pool for the run's
    /// sessions) as its row's `peak_memory`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_by_key_runs_row_has_its_peak_memory() -> anyhow::Result<()> {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in ["CREATE TABLE o (g VARCHAR, v BIGINT)", "INSERT INTO o VALUES ('a', 1), ('a', 2), ('b', 3), ('c', 4)", "CREATE MATERIALIZED VIEW med AS SELECT g, median(v) AS m FROM o GROUP BY g",
                        "INSERT INTO o VALUES ('a', 5), ('d', 6), ('d', 7)"] {
                let stmt = crate::write::parse(sql).unwrap_or_else(|| panic!("{sql}: not a statement"));
                crate::write::on_node(&app, stmt, None, &node).await?;
            }
            let v: crate::views::View = app.lake.cat.get(&crate::views::view_key("med")).await?.expect("med");
            assert!(v.rerun.as_ref().is_some_and(|r| r.full.is_none()), "kept by key");
            let sql = "SELECT g FROM med WHERE g = 'd'";
            for _ in 0..400 {
                app.run_tasks().await?;
                if run_log_texts(&app, sql).await? == [Some("d".to_string())] && !crate::rerun::running(&app.lake, "med") {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            assert_eq!(run_log_texts(&app, sql).await?, [Some("d".to_string())], "the run took the new rows in");
            crate::history::end_writers(&app.lake).await; // (its ok run waits in its minute's fold until then)
            let sql = "SELECT CAST(peak_memory AS VARCHAR) FROM pondra.runs WHERE kind = 'view.rerun' AND routine = 'med'";
            let mut got = vec![];
            for _ in 0..34 {
                got = run_log_texts(&app, sql).await?;
                if !got.is_empty() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }
            assert!(!got.is_empty() && got.iter().all(|p| p.as_deref().and_then(|p| p.parse::<i64>().ok()).is_some_and(|p| p > 0)), "each run's peak: {got:?}");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
    }

    // (I9a, worker A)
    /// The objects under a folder, by path.
    async fn under(app: &crate::app::App, folder: &str) -> Vec<String> {
        let listed: Vec<object_store::ObjectMeta> = futures::TryStreamExt::try_collect(app.lake.store.list(Some(&object_store::path::Path::from(folder)))).await.unwrap();
        listed.iter().map(|o| o.location.to_string()).collect()
    }

    /// A kept table's folder is never swept as ours (its objects a day old and unlisted by any entry of ours), nor by its own upkeep while its
    /// metadata can't be read (I9g-2: this one's pointer names no object; the failure is counted): the folder of a table gone (`gone`) is,
    /// which shows the sweep ran.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kept_tables_folder_survives_the_orphan_sweep() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let folder = kept_by_iceberg(&app, "ice", &[]).await;
            let (mine, gone) = (format!("{folder}/data/f.parquet"), "data/nobody/g.parquet");
            for p in [mine.as_str(), gone] {
                object_store::ObjectStoreExt::put(&app.lake.store, &object_store::path::Path::from(p), bytes::Bytes::from_static(b"x").into()).await.unwrap();
            }
            app.lake.node.read_clock(&app.lake.url, |r| r.ahead_ms = 25 * 3_600_000); // (objects a day old)
            crate::tier::expire(&app.lake, 0).await.unwrap();
            crate::tier::own_upkeeps(&app.lake, &app.lock, 0).await; // (the compaction step's next start: its upkeep fails reading its metadata)
            assert_eq!(under(&app, &folder).await, [mine.clone()], "the kept folder's object survives the sweep");
            assert!(app.lake.node.metrics.failures().iter().any(|(k, n)| *k == "tiering" && *n == 1), "the failed upkeep is counted: {:?}", app.lake.node.metrics.failures());
            assert!(under(&app, "data/nobody").await.is_empty(), "a folder no table holds is swept: the sweep ran");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// Publishing a kept table writes nothing into its folder (its metadata is its format's); DROP and UNDROP keep its metadata
    /// object, though its publish names the format; the REST door doesn't serve it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_kept_tables_metadata_is_neither_published_nor_dropped() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let folder = kept_by_iceberg(&app, "ice", &["iceberg"]).await;
            let metadata = format!("{folder}/metadata/00001-x.metadata.json");
            object_store::ObjectStoreExt::put(&app.lake.store, &object_store::path::Path::from(metadata.as_str()), bytes::Bytes::from_static(b"{}").into()).await.unwrap();
            let meta = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().unwrap();
            let why = crate::outside::refused(&meta, "iceberg").expect("refused");
            assert!(why.contains("kept by iceberg"), "{why}");
            assert!(crate::iceberg::unserved(&meta).is_some_and(|why| why.contains("kept by iceberg")), "the REST door doesn't serve it");
            let before = under(&app, &format!("{folder}/metadata")).await;
            crate::outside::publish_all(&app.lake).await.unwrap();
            assert_eq!(under(&app, &format!("{folder}/metadata")).await, before, "nothing published into its folder");
            run_sql(&app, &node, "DROP TABLE ice").await.unwrap();
            assert_eq!(under(&app, &format!("{folder}/metadata")).await, [metadata.clone()], "its metadata object is kept by the drop"); // (a listing of a file's own path lists nothing)
            run_sql(&app, &node, "UNDROP TABLE ice").await.unwrap();
            assert_eq!(under(&app, &format!("{folder}/metadata")).await, [metadata.clone()], "and by the undrop"); // (a listing of a file's own path lists nothing)
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// A branch of a lake holding a kept table is refused, naming the table; so is CLONE of one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_branch_or_clone_of_a_kept_table_is_refused() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            kept_by_iceberg(&app, "ice", &[]).await;
            let err = run_sql(&app, &node, "CREATE TABLE c CLONE ice").await.unwrap_err();
            assert_eq!(crate::codes::of(&err), "0A000");
            assert!(format!("{err:#}").contains("ice's versions are kept by iceberg"), "{err:#}");
            // (a branch made of this lake: its base's pin written, as `pin_in` writes it, so the make reads the base)
            let me = format!("memory://branch-{}", uuid::Uuid::new_v4().simple());
            let pin = crate::branch::Pin { lake: me.clone(), ms: crate::log::now_ms(), at_ms: 0, lease: false, by: None, release: None };
            app.lake.cat.commit(vec![(crate::branch::pin_key(&me), crate::store::json(&pin))], &[]).await.unwrap();
            let branch = crate::store::Lake::open(&format!("memory://branch-lake-{}", uuid::Uuid::new_v4().simple()), true, false, super::native(true)).await.unwrap();
            let made = crate::branch::Make { base: app.lake.url.clone(), me, lakes: Default::default(), schemas: vec![], data: true, secrets: vec![], owner: None, owner_name: None, agent: None };
            let err = crate::branch::make(&branch, made, &crate::rights::Scope::everything()).await.unwrap_err();
            assert_eq!(crate::codes::of(&err), "0A000");
            assert!(format!("{err:#}").contains("ice's versions are kept by iceberg"), "{err:#}");
            marks.abort();
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    // (I9a, worker B)
    /// A table another format keeps (`kept_by_iceberg`) is refused where its rows would be written, its columns or constraints
    /// changed, its changes read or it followed, as if it were Pondra's; a COMMENT and a RENAME still change only
    /// Pondra's record, and nothing is written by the refused statements.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_iceberg_keeps_is_refused_where_it_would_be_written_or_followed_as_ours() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let folder = kept_by_iceberg(&app, "ice", &[]).await;
            empty_iceberg_metadata(&app, &folder).await; // (SELECT, AT and the refusals below plan a read: its metadata is one with no snapshot)
            for sql in [
                "DELETE FROM ice WHERE id = 1",
                "ALTER TABLE ice ADD COLUMN v BIGINT",
                "ALTER TABLE ice RENAME COLUMN id TO key",
                "BEGIN; ALTER TABLE ice ADD COLUMN w BIGINT; COMMIT",
                "ALTER TABLE ice ADD CONSTRAINT ice_pos CHECK (id > 0)",
                "CREATE OR REPLACE TABLE ice (id BIGINT)",
                "CREATE MATERIALIZED VIEW m AS SELECT count(*) AS n FROM ice",
                "SELECT * FROM changes('ice')",
            ] {
                let e = run_sql(&app, &node, sql).await.expect_err(sql);
                assert_eq!(crate::codes::of(&e), "0A000", "{sql}: {e:#}");
                assert!(format!("{e:#}").contains("kept by iceberg"), "{sql}: {e:#}");
            }
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0", "nothing was written through the log");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice AT (TIMESTAMP => now())").await.unwrap(), "0", "its past is its format's (I9f): no snapshot yet, empty");
            run_sql(&app, &node, "COMMENT ON TABLE ice IS 'the iceberg one'").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE ice RENAME TO ice2").await.unwrap();
            let moved = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice2")).await.unwrap().expect("renamed");
            assert_eq!(moved.kept_by(), Some("iceberg"), "still kept by iceberg");
            let e = crate::follow::read(&app.lake, "ice2", 0, app.lake.visible(), crate::follow::Kind::Rows).await.expect_err("a follow");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
        })
        .await
    }

    /// An own table is read as its current metadata lists it, by the grants of who reads it: its rows as the node reads them,
    /// the column grant's, none for a user with no grant (42P01), and a table function over its folder or its metadata refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_iceberg_keeps_is_read_from_its_current_metadata() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let (folder, versions) = kept_with_rows(&app, "ice", &["(1,'a'),(2,'b'),(3,'c')"]).await;
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3");
            assert_eq!(run_sql(&app, &node, "SELECT v FROM ice WHERE id = 2").await.unwrap(), "b");
            assert_eq!(run_sql(&app, &node, "SELECT id FROM ice WHERE id >= 2 ORDER BY id").await.unwrap(), "2\n3");
            for sql in ["CREATE USER ann PASSWORD 'ann-password-1'", "GRANT SELECT ON ice TO ann", "CREATE USER bob PASSWORD 'bob-password-1'", "GRANT SELECT (id) ON ice TO bob", "CREATE USER dan PASSWORD 'dan-password-1'"] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap();
            assert_eq!(run_sql(&app, &ann, "SELECT count(*) FROM ice").await.unwrap(), "3", "ann reads it with no secret in the lake");
            let bob = crate::users::principal(&app.lake, "bob").await.unwrap();
            assert_eq!(run_sql(&app, &bob, "SELECT id FROM ice ORDER BY id").await.unwrap(), "1\n2\n3");
            let e = run_sql(&app, &bob, "SELECT v FROM ice").await.expect_err("v isn't bob's");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            let dan = crate::users::principal(&app.lake, "dan").await.unwrap();
            let e = run_sql(&app, &dan, "SELECT count(*) FROM ice").await.expect_err("dan has no grant");
            assert_eq!(crate::codes::of(&e), "42P01", "{e:#}");
            let e = run_sql(&app, &ann, &format!("SELECT count(*) FROM iceberg_scan('{}/{folder}')", app.lake.url)).await.expect_err("a folder");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            let e = run_sql(&app, &ann, &format!("SELECT count(*) FROM iceberg_scan('{}/{}')", app.lake.url, versions[0])).await.expect_err("a metadata file");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A moved metadata pointer is read at once, and each metadata file is read once and remembered by its path (a table's
    /// read of the other one comes from the cache, not from its folder's newest).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_moved_metadata_pointer_is_read_at_once_and_each_metadata_once() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let (_folder, versions) = kept_with_rows(&app, "ice", &["(1,'a'),(2,'b'),(3,'c')", "(4,'d'),(5,'e')"]).await;
            assert_ne!(versions[0], versions[1], "two versions");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3");
            point_at(&app, "ice", &versions[1]).await;
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "5", "read at once: the pointer moved");
            point_at(&app, "ice", &versions[0]).await;
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3", "and back");
            let kept = app.lake.state::<crate::table_formats::Current>().unwrap();
            assert!(kept.holds(&app.lake.full(&versions[0])) && kept.holds(&app.lake.full(&versions[1])), "each metadata file, by its path");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A spread read of an own table plans every part with the metadata its coordinator dealt it from, whatever the member's
    /// own entry says by then: each part survives a serde round trip, and the rows of the parts are the rows of that version.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_spread_read_of_a_table_iceberg_keeps_reads_its_coordinators_metadata() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let (_folder, versions) = kept_with_rows(&app, "ice", &["(1,'a'),(2,'b'),(3,'c')", "(4,'d'),(5,'e')"]).await;
            let dealt = crate::spmd::dealt(&app.lake, "ice", 2, &node.scope).await.unwrap();
            assert!(dealt.iter().all(|p| p.pointer.as_deref() == Some(versions[0].as_str())), "every part dealt from the first version: {:?}", dealt.iter().map(|p| &p.pointer).collect::<Vec<_>>());
            point_at(&app, "ice", &versions[1]).await; // (the member's own entry moves after the deal)
            let parts: Vec<crate::spmd::Part> = dealt.iter().map(|p| serde_json::from_str(&serde_json::to_string(p).unwrap()).unwrap()).collect();
            let mut rows = 0;
            for p in &parts {
                let whole = crate::spmd::whole_of(&app.lake, p, &node.scope).await.unwrap();
                assert_eq!(whole.ext.as_ref().map(|s| s.urls[0].as_str()), Some(versions[0].as_str()), "the coordinator's metadata");
                rows += p.files.iter().map(|f| f.rows).sum::<u64>();
            }
            assert_eq!(rows, 3, "the first version's three rows, dealt");
            let mut ids = vec![];
            for p in parts {
                for b in crate::spmd::part_rows(&app.lake, "SELECT id FROM ice", p, &node.scope).await.unwrap() {
                    let col = b.column(0).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().expect("ids");
                    ids.extend(col.values().iter().copied());
                }
            }
            ids.sort_unstable();
            assert_eq!(ids, vec![1i64, 2, 3], "every row of the dealt version, once");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// An own table's metadata is read only inside its own folder: another table's metadata (not in its folder) is refused, and
    /// a copy of it in the folder whose manifests are the other table's is refused outside the folder, as the node and a user alike.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_iceberg_keeps_is_read_only_inside_its_own_folder() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let (ice, ice_versions) = kept_with_rows(&app, "ice", &["(1,'a')"]).await;
            let (_other, other_versions) = kept_with_rows(&app, "other", &["(9,'z')"]).await;
            run_sql(&app, &node, "CREATE USER ann PASSWORD 'ann-password-1'").await.unwrap();
            run_sql(&app, &node, "GRANT SELECT ON ice TO ann").await.unwrap();
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap();
            point_at(&app, "ice", &other_versions[0]).await;
            let e = run_sql(&app, &node, "SELECT count(*) FROM ice").await.expect_err("another table's metadata");
            assert!(format!("{e:#}").contains("isn't a metadata file in its folder"), "{e:#}");
            let copy = format!("{ice}/metadata/00009-copy.metadata.json");
            let bytes = app.lake.object(&other_versions[0]).await.unwrap();
            app.lake.put(&copy, bytes).await.unwrap();
            point_at(&app, "ice", &copy).await;
            for who in [&node, &ann] {
                let e = run_sql(&app, who, "SELECT count(*) FROM ice").await.expect_err("a copy of another's metadata");
                assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
                assert!(format!("{e:#}").contains("outside the folder"), "{e:#}");
            }
            point_at(&app, "ice", &ice_versions[0]).await;
            assert_eq!(run_sql(&app, &ann, "SELECT count(*) FROM ice").await.unwrap(), "1", "its own again");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// I9c: `CREATE TABLE … USING iceberg` makes the table's first metadata, its entry pointing at it, the lake raised to
    /// format 29 first; a node from before refuses it, and the table reads empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_made_using_iceberg_is_its_first_metadata_and_reads_empty() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            const MAKE: &str = "CREATE TABLE ice (a INT, b TEXT) USING iceberg";
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::OWN_TABLES);
            crate::format::as_if_a_node_knew(&lake, crate::format::OWN_TABLES - 1);
            let e = run_sql(&app, &node, MAKE).await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("format {}", crate::format::OWN_TABLES)), "{e:#}");
            assert!(lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().is_none());
            crate::format::as_if_a_node_knew(&lake, crate::format::OWN_TABLES);
            run_sql(&app, &node, MAKE).await.unwrap_or_else(|e| panic!("{e:#}"));
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::OWN_TABLES);
            let m = lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().expect("its entry");
            assert_eq!(m.kept_by(), Some("iceberg"));
            let uuid = crate::table_formats::outside_id(&lake.url, "ice", m.made, "iceberg");
            let pointer = format!("data/{}/metadata/00000-{uuid}.metadata.json", m.folder("ice"));
            assert_eq!(m.ext.as_ref().unwrap().urls[0], pointer);
            let v: serde_json::Value = serde_json::from_slice(&lake.object(&pointer).await.unwrap()).unwrap();
            assert_eq!(v["format-version"], 2);
            assert_eq!(v["current-snapshot-id"], -1);
            assert_eq!(v["table-uuid"], uuid.as_str());
            let names: Vec<&str> = v["schemas"][0]["fields"].as_array().unwrap().iter().map(|f| f["name"].as_str().unwrap()).collect();
            assert_eq!(names, ["a", "b"]);
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0");
            assert!(run_sql(&app, &node, "SHOW CREATE TABLE ice").await.unwrap().contains("USING iceberg"));
            let described = run_sql(&app, &node, "DESCRIBE ice").await.unwrap();
            assert!(described.lines().any(|l| l.starts_with("a ")) && described.lines().any(|l| l.starts_with("b ")), "{described}");
            run_sql(&app, &node, "CREATE TABLE own (a INT) USING pondra").await.unwrap();
            assert_eq!(kept_as(&app, "own").await, None);
            assert!(!run_sql(&app, &node, "SHOW CREATE TABLE own").await.unwrap().contains("USING"));
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// I9c: what a CREATE TABLE … USING iceberg can't yet make (its metadata doesn't hold it, or it is a transaction, a temporary
    /// table, a CLONE or a replace) is refused (0A000) before the lake is raised, and makes no table.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_create_using_iceberg_refuses_what_its_metadata_doesnt_hold_yet() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            for sql in [
                "CREATE TABLE r (a INT PRIMARY KEY) USING iceberg",
                "CREATE TABLE r (k INT PRIMARY KEY, v BIGINT MERGE sum) USING iceberg",
                "CREATE TABLE r (a INT CHECK (a > 0)) USING iceberg",
                "CREATE TABLE r (a INT, EXPECT (a < 100)) USING iceberg",
                "CREATE TABLE r (a INT UNIQUE) USING iceberg",
                "CREATE TABLE r (a INT DEFAULT 1) USING iceberg",
                "CREATE TABLE r (id BIGINT GENERATED ALWAYS AS IDENTITY) USING iceberg",
                "CREATE TABLE r (a INT NOT NULL) USING iceberg",
                "CREATE TABLE r (a INT, ts TIMESTAMP) USING iceberg TTL ts + INTERVAL '1 hour'",
                "CREATE TABLE r (a INT, ts TIMESTAMP) USING iceberg SEQUENCE BY ts",
                "CREATE TABLE r (a INT) USING iceberg WITH (file_format = 'vortex')",
                "CREATE TABLE r (a INT) USING iceberg WITH (publish = 'delta')",
                "CREATE OR REPLACE TABLE r (a INT) USING iceberg",
                "BEGIN; CREATE TABLE r (a INT) USING iceberg; COMMIT",
            ] {
                let e = run_sql(&app, &node, sql).await.expect_err(sql);
                assert_eq!(crate::codes::of(&e), "0A000", "{sql}: {e:#}");
                assert!(format!("{e:#}").contains("kept by iceberg"), "{sql}: {e:#}");
            }
            assert!(lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("r")).await.unwrap().is_none());
            assert!(crate::format::of(&lake.cat).await.unwrap().format < crate::format::OWN_TABLES);
            let e = run_sql(&app, &node, "CREATE TABLE r (a INT) USING delta").await.expect_err("a Delta table");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("tables kept as Delta come in 1.1"), "{e:#}");
            let e = in_session(&app, "s1", "CREATE TEMPORARY TABLE tt (a INT) USING iceberg").await.expect_err("a temporary table");
            assert!(format!("{e:#}").contains("temporary table"), "{e:#}");
            crate::format::as_if_a_node_knew(&lake, crate::format::OWN_TABLES);
            run_sql(&app, &node, "CREATE TABLE ice (id BIGINT) USING iceberg").await.unwrap();
            let e = run_sql(&app, &node, "CREATE TABLE c CLONE ice").await.expect_err("a clone of an own table");
            assert!(format!("{e:#}").contains("ice's versions are kept by iceberg"), "{e:#}");
            let e = run_sql(&app, &node, "CREATE OR REPLACE TABLE ice (id BIGINT)").await.expect_err("a replace of an own table");
            assert!(format!("{e:#}").contains("ice's versions are kept by iceberg"), "{e:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// I9c: a default_table_format of iceberg makes a plain CREATE TABLE an own table, but no temporary table or view; a table
    /// that is there keeps its own format, and a database's default is stored (the lake raised first, `ddl::own_default`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_default_table_format_of_iceberg_makes_a_plain_create_iceberg_s_but_no_temporary_table_or_view() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let (node, lake) = (crate::auth::Principal::node(), app.lake.clone());
            let here = crate::ddl::lake_name(&app.lake);
            run_sql(&app, &node, "CREATE SCHEMA s WITH (default_table_format = 'iceberg')").await.unwrap();
            assert!(crate::format::of(&lake.cat).await.unwrap().format >= crate::format::OWN_TABLES);
            run_sql(&app, &node, "CREATE TABLE s.t (a INT)").await.unwrap();
            assert_eq!(kept_as(&app, "s.t").await.as_deref(), Some("iceberg"));
            run_sql(&app, &node, "CREATE TABLE s.p (a INT) USING pondra").await.unwrap();
            assert_eq!(kept_as(&app, "s.p").await, None);
            run_sql(&app, &node, "CREATE VIEW s.v AS SELECT 1 AS a").await.unwrap();
            assert!(lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("s.v")).await.unwrap().is_none());
            let e = run_sql(&app, &node, "CREATE TABLE s.k (id INT PRIMARY KEY)").await.expect_err("a key");
            assert!(format!("{e:#}").contains("kept by iceberg"), "{e:#}");
            run_sql(&app, &node, "CREATE TABLE s.c AS SELECT 1 AS a").await.unwrap();
            assert_eq!(kept_as(&app, "s.c").await.as_deref(), Some("iceberg"));
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM s.c").await.unwrap(), "1");
            run_sql(&app, &node, "ALTER SCHEMA s RESET (default_table_format)").await.unwrap();
            run_sql(&app, &node, &format!("ALTER DATABASE {here} SET (default_table_format = 'iceberg')")).await.unwrap();
            in_session(&app, "s1", "CREATE TEMP TABLE tt (a INT)").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE d (a INT)").await.unwrap();
            assert_eq!(kept_as(&app, "d").await.as_deref(), Some("iceberg"));
            run_sql(&app, &node, "BEGIN; CREATE TABLE IF NOT EXISTS s.p (a INT); COMMIT").await.unwrap();
            let e = run_sql(&app, &node, "CREATE OR ALTER TABLE s.p (a INT) USING iceberg").await.expect_err("a format change");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("CREATE doesn't change a table's format"), "{e:#}");
            run_sql(&app, &node, &format!("ALTER DATABASE {here} RESET (default_table_format)")).await.unwrap();
            run_sql(&app, &node, "CREATE TABLE e (a INT)").await.unwrap();
            assert_eq!(kept_as(&app, "e").await, None);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// An own table's pointer moves (I9d, `App::record_pointer`): only from the metadata its entry names, once per job, and only
    /// to a metadata file in its own folder; a plain table has none to move.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_tables_pointer_moves_only_from_where_it_is_and_once_a_job() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE plain (a INT)").await.unwrap();
            let (first, body) = own_metadata(&app, "ice").await;
            let dir = first.rsplit_once('/').unwrap().0.to_string();
            let next = format!("{dir}/00001-moved.metadata.json");
            app.lake.put(&next, serde_json::to_vec(&body).unwrap()).await.unwrap();
            let p = |table: &str, job: &str, from: &str, to: &str| crate::adopt::Pointer { table: table.into(), job: job.into(), from: from.into(), to: to.into() };
            let out = app.record_pointer(p("ice", "move-1", &first, &next)).await.unwrap();
            assert_eq!(out["committed"], true, "{out}");
            assert_eq!(own_metadata(&app, "ice").await.0, next);
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0");
            // (the same job again, from where it came: its move is in, and the answer names where the table is)
            let out = app.record_pointer(p("ice", "move-1", &next, &first)).await.unwrap();
            assert_eq!(out["duplicate"], true, "{out}");
            assert_eq!(out["at"], next.as_str());
            // (another job that read the first file, a move already made past it)
            let out = app.record_pointer(p("ice", "move-2", &first, &first)).await.unwrap();
            assert_eq!(out["moved"], next.as_str(), "{out}");
            assert_eq!(own_metadata(&app, "ice").await.0, next, "the pointer stays where it is");
            let e = app.record_pointer(p("ice", "move-3", &next, "data/elsewhere/metadata/00002-x.metadata.json")).await.unwrap_err();
            assert!(format!("{e:#}").contains("isn't a metadata file in its folder"), "{e:#}");
            let e = app.record_pointer(p("plain", "move-4", "x", "y")).await.unwrap_err();
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// Rows that come through the log into an own table are refused by the leader (I9d's net, `log::kept`): a node that doesn't
    /// refuse them first still can't land them, and the table stays empty.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rows_through_the_log_into_an_own_table_are_refused_by_the_leader() {
        use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray};
        use datafusion::arrow::record_batch::RecordBatch;
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            let append = || {
                let batch = RecordBatch::try_from_iter([
                    ("a", std::sync::Arc::new(Int32Array::from(vec![9])) as ArrayRef),
                    ("b", std::sync::Arc::new(StringArray::from(vec!["z"])) as ArrayRef),
                ])
                .unwrap();
                crate::log::Append { table: "ice".into(), src: crate::log::Src { producer: "a-node".into(), seq: 1, prev: None, door: false, for_table: None }, batch, ack: tokio::sync::oneshot::channel().0, placed: None, rules: Some(vec![]), also: vec![], followed: None }
            };
            let f = crate::log::pack(&app.lake, &[append()]).await.unwrap();
            let ack = match app.seq.as_ref().expect("the leader's sequencer").submit(f).await.unwrap() {
                crate::log::Outcome::Acks(a) => a[0],
                _ => panic!("the sequencer answers the part"),
            };
            assert!(ack.refused && ack.kept && !ack.duplicate, "refused {} kept {} duplicate {}", ack.refused, ack.kept, ack.duplicate);
            let e = anyhow::Error::new(crate::log::answer(&append(), ack).err().unwrap());
            assert!(format!("{e:#}").contains("ice's versions are kept by another format"), "{e:#}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0", "no row landed");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// An INSERT into an own Iceberg table is its next snapshot on its metadata chain: each commit names its parent, its files are
    /// the rows' and its manifests', and a query's rows from an own table of this lake go in too (I9d, `write_outside::own`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_insert_into_an_own_iceberg_table_is_its_next_snapshot_on_its_metadata_chain() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            let (p0, m0) = own_metadata(&app, "ice").await;
            let dir = p0.rsplit_once('/').unwrap().0.to_string();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x'), (2, 'y')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "2");
            assert_eq!(run_sql(&app, &node, "SELECT b FROM ice WHERE a = 2").await.unwrap(), "y");
            let (p1, m1) = own_metadata(&app, "ice").await;
            assert!(p1.starts_with(&format!("{dir}/00001-")), "{p1}");
            assert_eq!(m1["table-uuid"], m0["table-uuid"]);
            assert_eq!(m1["snapshots"].as_array().unwrap().len(), 1);
            assert_eq!(m1["current-snapshot-id"], m1["snapshots"][0]["snapshot-id"]);
            assert_eq!(m1["snapshots"][0]["summary"]["operation"], "append");
            assert_eq!(m1["snapshots"][0]["summary"]["added-records"], "2");
            assert_eq!(m1["metadata-log"][0]["metadata-file"], app.lake.full(&p0).as_str());
            run_sql(&app, &node, "INSERT INTO ice (b, a) VALUES ('z', 3)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice WHERE b = 'z'").await.unwrap(), "3");
            run_sql(&app, &node, "CREATE TABLE src (a INT, b TEXT)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO src VALUES (10, 'p'), (11, 'q')").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice SELECT a, b FROM src").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "5");
            let (p3, m3) = own_metadata(&app, "ice").await;
            assert!(p3.starts_with(&format!("{dir}/00003-")), "{p3}");
            let snaps = m3["snapshots"].as_array().unwrap();
            assert_eq!(snaps.len(), 3);
            assert_eq!(m3["snapshot-log"].as_array().unwrap().len(), 3);
            assert_eq!(m3["metadata-log"].as_array().unwrap().len(), 3);
            for w in snaps.windows(2) {
                assert_eq!(w[1]["parent-snapshot-id"], w[0]["snapshot-id"]);
            }
            let last = &snaps[2]["snapshot-id"];
            assert_eq!(&m3["current-snapshot-id"], last);
            assert_eq!(&m3["refs"]["main"]["snapshot-id"], last);
            assert_eq!(snaps[2]["summary"]["total-records"], "5");
            let data = under(&app, &format!("{}/data", dir.trim_end_matches("/metadata"))).await;
            assert!(!data.is_empty());
            assert!(data.iter().all(|f| f.rsplit('/').next().is_some_and(|n| n.starts_with("pondra-") && n.ends_with(".parquet"))), "{data:?}");
            let meta = under(&app, &dir).await;
            assert_eq!(meta.iter().filter(|f| f.ends_with("-m0.avro")).count(), 3, "{meta:?}");
            assert_eq!(meta.iter().filter(|f| f.contains("/snap-")).count(), 3, "{meta:?}");
            assert_eq!(meta.iter().filter(|f| f.ends_with(".metadata.json")).count(), 4, "{meta:?}");
            // (a query's rows from another own table of this lake: its files are read as any reader's, and the table takes them)
            run_sql(&app, &node, "CREATE TABLE ice2 (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice2 VALUES (7, 'q')").await.unwrap();
            let p2 = own_metadata(&app, "ice2").await.0;
            crate::ext::scope(true, run_sql(&app, &node, &format!("INSERT INTO ice SELECT a, b FROM iceberg_scan('{}')", app.lake.full(&p2)))).await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "6");
            // (rows from files outside the lake, the node's owner's: planned outside the table's folder, written inside it; L3's #1683 review)
            let outside = std::env::temp_dir().join(format!("pondra-i9d-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&outside).unwrap();
            let csv = outside.join("rows.csv");
            std::fs::write(&csv, "a,b\n8,r\n").unwrap();
            crate::ext::scope(true, run_sql(&app, &node, &format!("INSERT INTO ice SELECT a, b FROM read_csv('{}')", csv.display()))).await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT b FROM ice WHERE a = 8").await.unwrap(), "r");
            std::fs::remove_dir_all(&outside).ok();
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// TRUNCATE of an own Iceberg table is a snapshot of no files (operation delete) answering the rows it removed, a DELETE with no
    /// WHERE the same; CREATE … AS makes an own table with its rows (I9d).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_is_truncated_by_a_snapshot_of_no_files_and_made_with_create_as() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x'), (2, 'y')").await.unwrap();
            let out = crate::write::on_node(&app, crate::write::parse("TRUNCATE ice").unwrap(), None, &node).await.unwrap();
            assert_eq!(out["rows"], 2);
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0");
            let (_, m) = own_metadata(&app, "ice").await;
            let snaps = m["snapshots"].as_array().unwrap();
            assert_eq!(snaps.len(), 2);
            assert_eq!(snaps[1]["summary"]["operation"], "delete");
            assert_eq!(snaps[1]["summary"]["total-records"], "0");
            assert_eq!(snaps[1]["summary"]["added-data-files"], "0");
            run_sql(&app, &node, "INSERT INTO ice VALUES (3, 'z')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "1");
            run_sql(&app, &node, "DELETE FROM ice").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0");
            run_sql(&app, &node, "CREATE TABLE src (a INT, b TEXT)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO src VALUES (10, 'p'), (11, 'q')").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE made USING iceberg AS SELECT a, b FROM src").await.unwrap();
            assert_eq!(kept_as(&app, "made").await.as_deref(), Some("iceberg"));
            assert_eq!(run_sql(&app, &node, "SELECT b FROM made ORDER BY a").await.unwrap(), "p\nq");
            let (p, m) = own_metadata(&app, "made").await;
            assert!(p.contains("/metadata/00001-"), "{p}");
            assert_eq!(m["snapshots"].as_array().unwrap().len(), 1);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// Concurrent INSERTs into an own Iceberg table each land in their own snapshot on one chain, and a job sent twice lands once
    /// (I9d: the leader moves the pointer on top of each other's, `write_outside::written`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_inserts_into_an_own_iceberg_table_all_land_and_a_job_lands_once() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            let runs = futures::future::join_all((0..4).map(|i| {
                let (app, node) = (&app, &node);
                async move { run_sql(app, node, &format!("INSERT INTO ice VALUES ({i})")).await }
            }))
            .await;
            assert!(runs.iter().all(Result::is_ok), "{runs:?}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "4");
            let (p, m) = own_metadata(&app, "ice").await;
            assert!(p.contains("/00004-"), "{p}");
            let snaps = m["snapshots"].as_array().unwrap();
            assert_eq!(snaps.len(), 4);
            let ids: std::collections::HashSet<String> = snaps.iter().map(|s| s["snapshot-id"].to_string()).collect();
            assert_eq!(ids.len(), 4);
            for w in snaps.windows(2) {
                assert_eq!(w[1]["parent-snapshot-id"], w[0]["snapshot-id"]);
            }
            let insert = || crate::write::on_node(&app, crate::write::parse("INSERT INTO ice VALUES (100)").unwrap(), Some("ice-job-1".into()), &node);
            let out = insert().await.unwrap();
            assert_eq!(out["rows"], 1);
            let again = insert().await.unwrap();
            assert_eq!(again["duplicate"], true);
            assert_eq!(again["snapshot"], out["snapshot"]);
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "5");
            let (_, m) = own_metadata(&app, "ice").await;
            assert_eq!(m["snapshots"].as_array().unwrap().len(), 5);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// A metadata file put beside an own table's pointer, with a version hint, is never read: the table is what its entry names (I9d).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_metadata_file_put_beside_an_own_tables_pointer_is_never_read() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            let (p0, m0) = own_metadata(&app, "ice").await;
            let dir = p0.rsplit_once('/').unwrap().0.to_string();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1), (2)").await.unwrap();
            app.lake.put(&format!("{dir}/00099-rogue.metadata.json"), serde_json::to_vec(&m0).unwrap()).await.unwrap();
            app.lake.put(&format!("{dir}/version-hint.text"), "99").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "2");
            run_sql(&app, &node, "INSERT INTO ice VALUES (3)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3");
            let (p, m) = own_metadata(&app, "ice").await;
            assert!(p.starts_with(&format!("{dir}/00002-")), "{p}");
            assert_eq!(m["snapshots"].as_array().unwrap().len(), 2);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    /// An own Iceberg table's UPDATE, DELETE … WHERE, RETURNING and transactions stay refused by name, and its INSERT takes the
    /// INSERT right, not the SELECT one (I9d, `write::own_target`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_tables_update_delete_and_transactions_stay_refused_and_its_insert_takes_the_insert_right() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x')").await.unwrap();
            for sql in ["UPDATE ice SET b = 'y'", "DELETE FROM ice WHERE a = 1", "BEGIN; INSERT INTO ice VALUES (2, 'y'); COMMIT", "BEGIN; TRUNCATE ice; COMMIT", "INSERT INTO ice VALUES (2, 'y') RETURNING a"] {
                let e = run_sql(&app, &node, sql).await.expect_err(sql);
                assert_eq!(crate::codes::of(&e), "0A000", "{sql}: {e:#}");
                assert!(format!("{e:#}").contains("kept by iceberg"), "{sql}: {e:#}");
            }
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "1");
            run_sql(&app, &node, "CREATE USER ann PASSWORD 'ann-password-1'").await.unwrap();
            run_sql(&app, &node, "GRANT SELECT, INSERT ON ice TO ann").await.unwrap();
            run_sql(&app, &node, "CREATE USER bob PASSWORD 'bob-password-1'").await.unwrap();
            run_sql(&app, &node, "GRANT SELECT ON ice TO bob").await.unwrap();
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap();
            let bob = crate::users::principal(&app.lake, "bob").await.unwrap();
            run_sql(&app, &ann, "INSERT INTO ice VALUES (2, 'y')").await.unwrap();
            let e = run_sql(&app, &bob, "INSERT INTO ice VALUES (3, 'z')").await.expect_err("bob reads only");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "2");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
        })
        .await
    }

    // (I9e: DROP, UNDROP, RENAME and PURGE of an own Iceberg table; its folder goes whole when its drop expires)
    /// DROP keeps an own table's folder as it is, its rows_in_files unknown; UNDROP brings it back with its pointer and folder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_dropped_comes_back_with_its_pointer_and_its_folder() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x'), (2, 'y')").await.unwrap();
            let (p0, _) = own_metadata(&app, "ice").await;
            let folder = p0.split("/metadata/").next().unwrap().to_string();
            let before = under(&app, &folder).await;
            run_sql(&app, &node, "DROP TABLE ice").await.unwrap();
            assert!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.is_err(), "dropped");
            assert_eq!(under(&app, &folder).await, before, "nothing is deleted at the drop");
            assert_eq!(run_sql(&app, &node, "SELECT rows_in_files IS NULL AND bytes_in_files IS NULL FROM pondra.dropped WHERE name = 'ice'").await.unwrap(), "true");
            run_sql(&app, &node, "CREATE TABLE ice (a INT)").await.unwrap();
            let e = run_sql(&app, &node, "UNDROP TABLE ice").await.expect_err("the name is taken");
            assert_eq!(crate::codes::of(&e), "42P07", "{e:#}");
            run_sql(&app, &node, "ALTER TABLE ice RENAME TO other").await.unwrap();
            let other = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("other")).await.unwrap().expect("its entry");
            assert_eq!(other.folder.as_deref(), Some("ice__2"));
            run_sql(&app, &node, "UNDROP TABLE ice").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "2");
            assert_eq!(own_metadata(&app, "ice").await.0, p0);
            assert!(run_sql(&app, &node, "SHOW CREATE TABLE ice").await.unwrap().contains("USING iceberg"));
            run_sql(&app, &node, "INSERT INTO ice VALUES (3, 'z')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3");
            assert!(own_metadata(&app, "ice").await.0.starts_with(&format!("{folder}/metadata/00002-")));
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// A dropped own table's folder stays while its drop is kept (the sweep doesn't take it, a new table of the name takes another)
    /// and goes whole when the drop expires; a Pondra table's files stay until the sweep, and so does an external table's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_tables_folder_stays_while_its_drop_is_kept_and_goes_whole_when_it_expires() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x'), (2, 'y')").await.unwrap();
            let (p0, _) = own_metadata(&app, "ice").await;
            let folder = p0.split("/metadata/").next().unwrap().to_string();
            run_sql(&app, &node, "CREATE TABLE plain (a INT)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO plain VALUES (1)").await.unwrap();
            run_sql(&app, &node, "DROP TABLE ice").await.unwrap();
            run_sql(&app, &node, "DROP TABLE plain").await.unwrap();
            let (ice_objects, plain_objects) = (under(&app, &folder).await, under(&app, "data/plain").await);
            assert!(ice_objects.len() >= 5, "{ice_objects:?}");
            assert!(ice_objects.iter().any(|p| p.ends_with(".parquet")), "{ice_objects:?}");
            assert!(ice_objects.iter().any(|p| p.ends_with(".metadata.json")), "{ice_objects:?}");
            assert!(!plain_objects.is_empty(), "plain's rows went to a file");
            // (the sweep before expiry: an object a day old that no entry lists goes; the kept folder's stay)
            object_store::ObjectStoreExt::put(&app.lake.store, &object_store::path::Path::from("data/nobody/g.parquet"), bytes::Bytes::from_static(b"x").into()).await.unwrap();
            app.lake.node.read_clock(&app.lake.url, |r| r.ahead_ms = 25 * 3_600_000); // (objects a day old)
            crate::tier::expire(&app.lake, 0).await.unwrap(); // (the sweep runs once an hour: first)
            app.tier_all(0).await.unwrap();
            app.lake.node.read_clock(&app.lake.url, |r| r.ahead_ms = 0);
            assert_eq!(under(&app, &folder).await, ice_objects, "the kept folder survives the tiering and the sweep");
            assert!(under(&app, "data/nobody").await.is_empty(), "a folder no table holds is swept: the sweep ran");
            drop_past_its_time(&app, "ice").await;
            drop_past_its_time(&app, "plain").await;
            let e = run_sql(&app, &node, "UNDROP TABLE ice").await.expect_err("its drop is past its time");
            assert_eq!(crate::codes::of(&e), "42P01", "{e:#}");
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (7)").await.unwrap();
            assert!(own_metadata(&app, "ice").await.0.starts_with("data/ice__2/metadata/"), "the expired drop still keeps ice's folder");
            let sibling = under(&app, "data/ice__2").await;
            crate::tier::expire(&app.lake, 0).await.unwrap();
            assert!(under(&app, &folder).await.is_empty(), "the folder goes whole: {:?}", under(&app, &folder).await);
            assert_eq!(under(&app, "data/ice__2").await, sibling, "a sibling folder is untouched (a path segment, not a prefix)");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "1");
            let dropped: Vec<String> = crate::ddl::dropped(&app.lake).await.unwrap().into_iter().map(|(n, _)| n).collect();
            assert!(!dropped.iter().any(|n| n == "ice" || n == "plain"), "{dropped:?}");
            assert_eq!(under(&app, "data/plain").await, plain_objects, "a Pondra table's files wait for the sweep, not its drop's expiry");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// An external table's files stay through its drop and the drop's expiry (its `dk/` record only goes).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_external_tables_files_stay_through_its_drop_and_the_drops_expiry() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            let dir = std::env::temp_dir().join(format!("pondra-i9e-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&dir).unwrap();
            let csv = dir.join("e.csv");
            std::fs::write(&csv, "a,b\n1,x\n").unwrap();
            crate::ext::scope(true, run_sql(&app, &node, &format!("CREATE EXTERNAL TABLE ext STORED AS CSV LOCATION '{}' OPTIONS ('format.has_header' 'true')", csv.display()))).await.unwrap();
            crate::ext::scope(true, run_sql(&app, &node, "DROP TABLE ext")).await.unwrap(); // (wrapped in the owner's scope as the CREATE is)
            let kept = app.lake.cat.scan::<crate::undrop::Kept>(crate::undrop::PREFIX, "dk0").await.unwrap();
            assert!(kept.iter().any(|(k, _)| k.contains("/ext/")), "{:?}", kept.iter().map(|(k, _)| k).collect::<Vec<_>>());
            let puts = kept.into_iter().map(|(k, mut d)| { d.at_ms = 0; (k, crate::store::json(&d)) }).collect();
            app.lake.cat.commit(puts, &[]).await.unwrap();
            crate::tier::expire(&app.lake, 0).await.unwrap();
            assert!(csv.exists(), "an external table's file is never deleted by the drop's expiry");
            assert!(!crate::undrop::all(&app.lake).await.unwrap().iter().any(|(n, _)| n == "ext"), "its drop expired");
            std::fs::remove_dir_all(&dir).ok();
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// RENAME of an own table keeps its pointer, folder, grants and inserts (no code: the rename moves the whole entry).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_renamed_keeps_its_pointer_folder_and_grants_and_takes_inserts() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x'), (2, 'y')").await.unwrap();
            let (p0, _) = own_metadata(&app, "ice").await;
            let folder = p0.split("/metadata/").next().unwrap().to_string();
            run_sql(&app, &node, "CREATE USER ann PASSWORD 'ann-password-1'").await.unwrap();
            run_sql(&app, &node, "GRANT SELECT, INSERT ON ice TO ann").await.unwrap();
            run_sql(&app, &node, "ALTER TABLE ice RENAME TO ice2").await.unwrap();
            let ann = crate::users::principal(&app.lake, "ann").await.unwrap(); // (made after the rename: it reads the grants the rename moved)
            assert_eq!(own_metadata(&app, "ice2").await.0, p0);
            let ice2 = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice2")).await.unwrap().expect("its entry");
            assert_eq!(ice2.folder.as_deref(), Some("ice"));
            assert!(run_sql(&app, &node, "SHOW CREATE TABLE ice2").await.unwrap().contains("USING iceberg"));
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice2").await.unwrap(), "2");
            assert_eq!(run_sql(&app, &ann, "SELECT count(*) FROM ice2").await.unwrap(), "2");
            run_sql(&app, &ann, "INSERT INTO ice2 VALUES (3, 'z')").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice2").await.unwrap(), "3");
            assert!(own_metadata(&app, "ice2").await.0.starts_with(&format!("{folder}/metadata/00002-")));
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            assert!(own_metadata(&app, "ice").await.0.starts_with("data/ice__2/metadata/"), "the renamed table keeps ice's folder");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// PURGE of an own table isn't undropped, and its folder goes at the next round (`set_aside` keeps it for none).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_purged_isnt_undropped_and_its_folder_goes_at_the_next_round() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1)").await.unwrap();
            let (p0, _) = own_metadata(&app, "ice").await;
            let folder = p0.split("/metadata/").next().unwrap().to_string();
            run_sql(&app, &node, "DROP TABLE ice PURGE").await.unwrap();
            assert!(!under(&app, &folder).await.is_empty(), "nothing is deleted inside the DROP");
            let e = run_sql(&app, &node, "UNDROP TABLE ice").await.expect_err("purged");
            assert_eq!(crate::codes::of(&e), "42P01", "{e:#}");
            crate::tier::expire(&app.lake, 0).await.unwrap();
            assert!(under(&app, &folder).await.is_empty(), "its folder goes at the next round: {:?}", under(&app, &folder).await);
            let dropped: Vec<String> = crate::ddl::dropped(&app.lake).await.unwrap().into_iter().map(|(n, _)| n).collect();
            assert!(!dropped.iter().any(|n| n == "ice"), "{dropped:?}");
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            assert!(own_metadata(&app, "ice").await.0.starts_with("data/ice/metadata/"), "the folder is free again");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// An own table is the project's in apply and export: listed, planned as unchanged, and an ALTER of it refused in the plan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_is_the_projects_table_in_apply_and_export() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            let now = crate::apply::current(&app.lake).await.unwrap();
            let c = now.get("table ice").expect("an own table is the project's");
            assert!(c.sql.contains("USING iceberg"), "{}", c.sql);
            assert_eq!(c.shape.as_ref().map(|s| s.folder.as_str()), Some("ice"));
            let exported = crate::apply::export(&app.lake).await.unwrap();
            assert!(exported["objects/ice.sql"].contains("USING iceberg"), "{:?}", exported.keys().collect::<Vec<_>>());
            let toml = ("pondra.toml".to_string(), "[project]\nname = \"sales\"\n".to_string());
            let ask = |sql: &str| crate::apply::Ask { files: [toml.clone(), ("objects/ice.sql".to_string(), format!("{sql};\n"))].into(), ..Default::default() };
            let scope = crate::rights::Scope::everything();
            let same = crate::apply::plan(&app.lake, &crate::apply::project(&ask(&c.sql)).unwrap(), false, false, &scope).await.unwrap();
            assert!(same.refused.is_empty(), "{:?}", same.refused);
            assert!(!same.steps.iter().any(|s| s.name == "ice"), "{:?}", same.steps.iter().map(|s| (&s.mark, &s.name)).collect::<Vec<_>>());
            let more = crate::apply::plan(&app.lake, &crate::apply::project(&ask("CREATE TABLE ice (a INT, b TEXT, c INT) USING iceberg")).unwrap(), false, false, &scope).await.unwrap();
            assert!(!more.steps.iter().any(|s| s.name == "ice"), "{:?}", more.steps.iter().map(|s| (&s.mark, &s.name)).collect::<Vec<_>>());
            assert!(more.refused.iter().any(|r| r.contains("kept by iceberg")), "{:?}", more.refused);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    // (I9f: AT on an own Iceberg table)
    /// One step of the moment tests: each snapshot (and each moment taken between them) its own millisecond.
    async fn sleep3() {
        tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    }

    /// A statement the write door runs, as `a_database_is_attached_as_it_was_at_a_moment` runs its ATTACH: `expand_front`,
    /// `write::parse`, `write::on_node`.
    async fn written(app: &crate::app::App, node: &crate::auth::Principal, sql: &str) -> anyhow::Result<()> {
        let text = crate::routines::expand_front(&app.lake, sql, &node.scope).await?.text;
        let stmt = crate::write::parse(&text).ok_or_else(|| anyhow::anyhow!("{sql}: not a statement"))?;
        crate::write::on_node(app, stmt, None, node).await.map(|_| ())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_is_read_at_each_of_its_snapshots_by_id_and_by_time() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            sleep3().await;
            let empty_ms = crate::log::now_ms();
            sleep3().await;
            for row in ["(1, 'x')", "(2, 'y')", "(3, 'z')"] {
                run_sql(&app, &node, &format!("INSERT INTO ice VALUES {row}")).await.unwrap();
                sleep3().await;
            }
            let (_, m) = own_metadata(&app, "ice").await;
            let snaps = m["snapshots"].as_array().unwrap();
            assert_eq!(snaps.len(), 3, "{m}");
            let ids: Vec<i64> = snaps.iter().map(|s| s["snapshot-id"].as_i64().unwrap()).collect();
            let ts: Vec<i64> = snaps.iter().map(|s| s["timestamp-ms"].as_i64().unwrap()).collect();
            assert!(ts.windows(2).all(|w| w[0] < w[1]), "{ts:?}");
            for (k, want) in ["1", "1\n2", "1\n2\n3"].into_iter().enumerate() {
                for sql in [
                    format!("SELECT a FROM ice AT (VERSION => {}) ORDER BY a", ids[k]),
                    format!("SELECT a FROM ice VERSION AS OF {} ORDER BY a", ids[k]),
                    format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({})) ORDER BY a", ts[k]),
                ] {
                    assert_eq!(run_sql(&app, &node, &sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}")), want, "{sql}");
                }
            }
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (TIMESTAMP => to_timestamp_millis({empty_ms}))")).await.unwrap(), "0", "made, not yet written: empty");
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (VERSION => {})", ids[0])).await.unwrap(), "1");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3", "a past read leaves the current snapshot alone");
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice AS n JOIN ice AT (VERSION => {}) AS t ON n.a = t.a", ids[1])).await.unwrap(), "2");
            run_sql(&app, &node, "CREATE USER bob PASSWORD 'bob-password-1'").await.unwrap();
            run_sql(&app, &node, "GRANT SELECT (a) ON ice TO bob").await.unwrap();
            run_sql(&app, &node, "CREATE USER dan PASSWORD 'dan-password-1'").await.unwrap();
            let bob = crate::users::principal(&app.lake, "bob").await.unwrap();
            let dan = crate::users::principal(&app.lake, "dan").await.unwrap();
            assert_eq!(run_sql(&app, &bob, &format!("SELECT a FROM ice AT (VERSION => {}) ORDER BY a", ids[1])).await.unwrap(), "1\n2");
            let e = run_sql(&app, &bob, &format!("SELECT b FROM ice AT (VERSION => {})", ids[1])).await.expect_err("b isn't granted");
            assert_eq!(crate::codes::of(&e), "42501", "{e:#}");
            let e = run_sql(&app, &dan, &format!("SELECT count(*) FROM ice AT (VERSION => {})", ids[1])).await.expect_err("dan has no grant");
            assert_eq!(crate::codes::of(&e), "42P01", "{e:#}");
            run_sql(&app, &node, "CREATE VIEW iv AS SELECT a FROM ice").await.unwrap();
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM iv AT (TIMESTAMP => to_timestamp_millis({}))", ts[1])).await.unwrap(), "2");
            let e = run_sql(&app, &node, &format!("SELECT count(*) FROM iv AT (VERSION => {})", ids[1])).await.expect_err("a view's commit isn't a snapshot");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("snapshots"), "{e:#}");
            let here = crate::ddl::lake_name(&app.lake);
            written(&app, &node, &format!("ATTACH {here} AS back AT (TIMESTAMP => to_timestamp_millis({}))", ts[0])).await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT a FROM back.ice ORDER BY a").await.unwrap(), "1");
            let v = app.lake.visible();
            written(&app, &node, &format!("ATTACH {here} AS nov1 AT (VERSION => {v})")).await.unwrap();
            let e = run_sql(&app, &node, "SELECT a FROM nov1.ice").await.expect_err("a database's version isn't a snapshot");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("isn't one of its snapshots"), "{e:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_read_before_its_truncate_has_its_old_rows() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x'), (2, 'y')").await.unwrap();
            let s1 = own_metadata(&app, "ice").await.1["current-snapshot-id"].as_i64().unwrap();
            sleep3().await;
            let before_ms = crate::log::now_ms();
            sleep3().await;
            crate::write::on_node(&app, crate::write::parse("TRUNCATE ice").unwrap(), None, &node).await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "0");
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice AT (VERSION => {s1}) ORDER BY a")).await.unwrap(), "1\n2");
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({before_ms})) ORDER BY a")).await.unwrap(), "1\n2");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice AT (OFFSET => 0)").await.unwrap(), "0");
            run_sql(&app, &node, &format!("INSERT INTO ice SELECT a, b FROM ice AT (VERSION => {s1})")).await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice ORDER BY a").await.unwrap(), "1\n2");
            let e = run_sql(&app, &node, &format!("RESTORE TABLE ice TO VERSION AS OF {s1}")).await.expect_err("RESTORE of an own table");
            assert_eq!(crate::codes::of(&e), "0A000", "{e:#}");
            assert!(format!("{e:#}").contains("RESTORE: not yet"), "{e:#}");
            run_sql(&app, &node, "ALTER TABLE ice RENAME TO ice2").await.unwrap();
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice2 AT (VERSION => {s1}) ORDER BY a")).await.unwrap(), "1\n2");
            run_sql(&app, &node, "DROP TABLE ice2").await.unwrap();
            let e = run_sql(&app, &node, &format!("SELECT count(*) FROM ice2 AT (VERSION => {s1})")).await.expect_err("dropped");
            assert_eq!(crate::codes::of(&e), "42P01", "{e:#}");
            run_sql(&app, &node, "UNDROP TABLE ice2").await.unwrap();
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice2 AT (VERSION => {s1})")).await.unwrap(), "2");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_made_again_under_its_name_has_no_past_before_it() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x')").await.unwrap();
            let s_old = own_metadata(&app, "ice").await.1["current-snapshot-id"].as_i64().unwrap();
            sleep3().await;
            let old_ms = crate::log::now_ms();
            sleep3().await;
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({old_ms}))")).await.unwrap(), "1");
            run_sql(&app, &node, "DROP TABLE ice").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (9, 'n')").await.unwrap();
            let (path, m) = own_metadata(&app, "ice").await;
            assert!(path.starts_with("data/ice__2/metadata/"), "{path}");
            let s_new = m["current-snapshot-id"].as_i64().unwrap();
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice AT (VERSION => {s_new})")).await.unwrap(), "9");
            let e = run_sql(&app, &node, &format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({old_ms}))")).await.expect_err("a time before it was made");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("was made at version"), "{e:#}");
            let e = run_sql(&app, &node, &format!("SELECT a FROM ice AT (VERSION => {s_old})")).await.expect_err("the old table's snapshot");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("no snapshot {s_old}")), "{e:#}");
            // (Pondra's own, copied: tools/history_check.py:327-332 "AT before the table was made: refused by name"; past.rs:77-80)
            run_sql(&app, &node, "CREATE TABLE p (a INT)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO p VALUES (1)").await.unwrap();
            sleep3().await;
            let p_ms = crate::log::now_ms();
            sleep3().await;
            run_sql(&app, &node, "DROP TABLE p").await.unwrap();
            run_sql(&app, &node, "CREATE TABLE p (a INT)").await.unwrap();
            let e = run_sql(&app, &node, &format!("SELECT * FROM p AT (TIMESTAMP => to_timestamp_millis({p_ms}))")).await.expect_err("a Pondra table's time before it was made");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("was made at version"), "{e:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_refuses_a_snapshot_it_doesnt_have() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT, b TEXT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1, 'x')").await.unwrap();
            let s = own_metadata(&app, "ice").await.1["current-snapshot-id"].as_i64().unwrap();
            let missing = if s == 1 { 2 } else { 1 };
            let e = run_sql(&app, &node, &format!("SELECT * FROM ice AT (VERSION => {missing})")).await.expect_err("no such snapshot");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("ice AT (…): no snapshot {missing}")), "{e:#}");
            let e = run_sql(&app, &node, "SELECT * FROM ice AT (TIMESTAMP => to_timestamp_millis(0))").await.expect_err("a time before it was made");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("was made at version"), "{e:#}");
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (VERSION => {s})")).await.unwrap(), "1");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    // (I9g: an own Iceberg table's upkeep)
    /// A moment past the default retention (`ddl::KEEP_MS`, 7 days): an upkeep then lets every snapshot but the current one go.
    const UPKEEP_LATER: u64 = 8 * 24 * 3_600_000;

    /// An own table's snapshot ids and their times, oldest first, from its metadata.
    fn snapshots_of(m: &serde_json::Value) -> (Vec<i64>, Vec<i64>) {
        let s = m["snapshots"].as_array().cloned().unwrap_or_default();
        (s.iter().map(|x| x["snapshot-id"].as_i64().unwrap()).collect(), s.iter().map(|x| x["timestamp-ms"].as_i64().unwrap()).collect())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_tables_objects_stay_flat_over_a_hundred_inserts_once_its_snapshots_expire() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            let folder = own_metadata(&app, "ice").await.0.split("/metadata/").next().unwrap().to_string();
            let upkeep = || crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms() + UPKEEP_LATER, 0, None, false, &app.lock);
            // (R3: what it let go is garbage, deleted past the grace, 0 here. A round tiers first, as the node's do: the statements' history
            // rows wait in the log until then, and hold its floor, and with it every table's garbage, `tier::expire_with`)
            // (twice: a retention round reads the log's floor its round before set, `floors`, so the second sees the first's)
            let let_go = || async {
                sleep3().await;
                app.tier_all(0).await.unwrap();
                crate::tier::expire(&app.lake, 0).await.unwrap();
                sleep3().await;
                crate::tier::expire(&app.lake, 0).await.unwrap();
            };
            let mut counts = vec![];
            for i in 0..50 {
                crate::write::on_node(&app, crate::write::parse("TRUNCATE ice").unwrap(), None, &node).await.unwrap();
                run_sql(&app, &node, &format!("INSERT INTO ice VALUES ({i})")).await.unwrap();
                upkeep().await.unwrap();
                let_go().await;
                counts.push(under(&app, &folder).await.len());
            }
            assert!(counts.iter().all(|c| *c == counts[0]) && counts[0] <= 6, "{counts:?}");
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice").await.unwrap(), "49");
            for i in 0..50 {
                run_sql(&app, &node, &format!("INSERT INTO ice VALUES ({})", 100 + i)).await.unwrap();
                upkeep().await.unwrap();
                let_go().await;
                let objects = under(&app, &folder).await;
                let metas = objects.iter().filter(|p| p.ends_with(".metadata.json")).count();
                let snaps = objects.iter().filter(|p| p.contains("/metadata/snap-")).count();
                assert_eq!((metas, snaps), (1, 1), "{objects:?}");
                let parquets = objects.iter().filter(|p| p.ends_with(".parquet")).count();
                assert_eq!(parquets, i + 2, "every row's file is live: {objects:?}");
            }
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "51");
            let (_, m) = own_metadata(&app, "ice").await;
            assert_eq!(m["snapshots"].as_array().map_or(0, Vec::len), 1);
            assert_eq!(m["metadata-log"].as_array().map_or(0, Vec::len), 0);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_tables_snapshot_at_a_pinned_moment_is_kept_and_read_at_it() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1)").await.unwrap();
            sleep3().await;
            run_sql(&app, &node, "INSERT INTO ice VALUES (2)").await.unwrap();
            sleep3().await;
            let pin_ms = crate::log::now_ms();
            sleep3().await;
            run_sql(&app, &node, "INSERT INTO ice VALUES (3)").await.unwrap();
            sleep3().await;
            run_sql(&app, &node, "INSERT INTO ice VALUES (4)").await.unwrap();
            let (ids, ts) = snapshots_of(&own_metadata(&app, "ice").await.1);
            assert_eq!((ids.len(), ts.len()), (4, 4));
            let pin = crate::branch::Pin { lake: "memory://no-such-branch".into(), ms: pin_ms, at_ms: crate::log::now_ms(), lease: false, by: None, release: None };
            app.lake.cat.commit(vec![("pn/i9g".to_string(), crate::store::json(&pin))], &[]).await.unwrap();
            let held = crate::pins::held(&app.lake).await.unwrap();
            assert_eq!(held.map(|h| h.0), Some(pin_ms), "the pin is the oldest moment held: {held:?}");
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms() + UPKEEP_LATER, 0, held, false, &app.lock).await.unwrap();
            let (kept, _) = snapshots_of(&own_metadata(&app, "ice").await.1);
            assert_eq!(kept, ids[1..].to_vec(), "the snapshot current at the pin stays");
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({pin_ms})) ORDER BY a")).await.unwrap(), "1\n2");
            assert_eq!(run_sql(&app, &node, &format!("SELECT a FROM ice AT (VERSION => {}) ORDER BY a", ids[1])).await.unwrap(), "1\n2");
            let e = run_sql(&app, &node, &format!("SELECT a FROM ice AT (VERSION => {})", ids[0])).await.expect_err("let go");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("no snapshot {}", ids[0])), "{e:#}");
            let e = run_sql(&app, &node, &format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({}))", ts[1] - 1)).await.expect_err("before its oldest kept");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("its past is kept from"), "{e:#}");
            app.lake.cat.commit(vec![], &["pn/i9g".to_string()]).await.unwrap();
            assert!(crate::pins::held(&app.lake).await.unwrap().is_none());
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms() + UPKEEP_LATER, 0, None, false, &app.lock).await.unwrap();
            let (kept, _) = snapshots_of(&own_metadata(&app, "ice").await.1);
            assert_eq!(kept, vec![ids[3]], "the pin gone: only the current one");
            let e = run_sql(&app, &node, &format!("SELECT a FROM ice AT (TIMESTAMP => to_timestamp_millis({pin_ms}))")).await.expect_err("the pin's moment is let go");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("its past is kept from"), "{e:#}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "4");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_table_read_before_its_oldest_kept_snapshot_is_refused() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            sleep3().await;
            for n in [1, 2, 3] {
                run_sql(&app, &node, &format!("INSERT INTO ice VALUES ({n})")).await.unwrap();
                sleep3().await;
            }
            let (p0, m) = own_metadata(&app, "ice").await;
            let (ids, ts) = snapshots_of(&m);
            assert_eq!(ids.len(), 3);
            // (within its retention nothing goes, and nothing is written)
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms(), 60_000, None, false, &app.lock).await.unwrap();
            assert_eq!(own_metadata(&app, "ice").await.0, p0, "guard: an idle table is left as it is");
            let key = crate::store::table_key("ice");
            let e = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
            assert!(e.past_from.is_none());
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms() + UPKEEP_LATER, 0, None, false, &app.lock).await.unwrap();
            let e = app.lake.cat.get::<crate::store::TableMeta>(&key).await.unwrap().unwrap();
            assert_eq!(e.past_from.map(|p| p.1), Some(ts[2] as u64), "its past is kept from its oldest kept snapshot");
            let (kept, _) = snapshots_of(&own_metadata(&app, "ice").await.1);
            assert_eq!(kept, vec![ids[2]]);
            let e = run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (TIMESTAMP => to_timestamp_millis({}))", ts[1])).await.expect_err("before its past");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("its past is kept from"), "{e:#}");
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (TIMESTAMP => to_timestamp_millis({}))", ts[2])).await.unwrap(), "3");
            let e = run_sql(&app, &node, &format!("SELECT * FROM ice AT (VERSION => {})", ids[0])).await.expect_err("let go");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains(&format!("no snapshot {}", ids[0])), "{e:#}");
            let e = run_sql(&app, &node, "SELECT * FROM ice AT (TIMESTAMP => to_timestamp_millis(0))").await.expect_err("a time before it was made");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            assert!(format!("{e:#}").contains("was made at version"), "{e:#}");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "3");
            let past_before = e_past(&app, "ice").await;
            run_sql(&app, &node, "INSERT INTO ice VALUES (4)").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "4");
            let (_, m) = own_metadata(&app, "ice").await;
            assert_eq!(m["snapshots"].as_array().map_or(0, Vec::len), 2);
            assert_eq!(m["snapshots"][1]["parent-snapshot-id"].as_i64(), Some(ids[2]));
            assert_eq!(e_past(&app, "ice").await, past_before, "a write keeps its past_from");
            let e = run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (TIMESTAMP => to_timestamp_millis({}))", ts[1])).await.expect_err("still before its past");
            assert_eq!(crate::codes::of(&e), "22023", "{e:#}");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// An own table's entry's `past_from`.
    async fn e_past(app: &crate::app::App, name: &str) -> Option<(u64, u64)> {
        app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key(name)).await.unwrap().unwrap().past_from
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_insert_landing_while_an_own_iceberg_tables_upkeep_reads_wins_and_the_upkeep_goes_again() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (2)").await.unwrap();
            let folder = own_metadata(&app, "ice").await.0.split("/metadata/").next().unwrap().to_string();
            let (p2, _) = own_metadata(&app, "ice").await;
            // (the upkeep reads, outside the lake's lock)
            let (from, up) = crate::tier::own_read(&app.lake, "ice", crate::log::now_ms() + UPKEEP_LATER, 0, None, false).await.unwrap().expect("an own table");
            assert_eq!(from, p2);
            assert!(up.to.is_some(), "it wrote its next metadata, letting the first snapshot go");
            // (an INSERT lands meanwhile)
            run_sql(&app, &node, "INSERT INTO ice VALUES (3)").await.unwrap();
            let (p3, m3) = own_metadata(&app, "ice").await;
            assert_ne!(p3, p2);
            // (the move, under the lock: beaten)
            assert!(!crate::tier::own_point(&app.lake, &app.lock, "ice", &from, &up).await.unwrap(), "beaten by the INSERT");
            assert_eq!(own_metadata(&app, "ice").await.0, p3);
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice ORDER BY a").await.unwrap(), "1\n2\n3");
            let e = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().unwrap();
            assert!(e.garbage.is_empty() && e.past_from.is_none(), "nothing let go");
            assert!(under(&app, &folder).await.contains(&up.to.clone().unwrap()), "its file is left for the orphan pass");
            // (the upkeep goes again)
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms() + UPKEEP_LATER, 0, None, false, &app.lock).await.unwrap();
            let (_, m) = own_metadata(&app, "ice").await;
            assert_eq!(m["snapshots"].as_array().map_or(0, Vec::len), 1);
            assert_eq!(m["snapshots"][0]["snapshot-id"], m3["current-snapshot-id"]);
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice ORDER BY a").await.unwrap(), "1\n2\n3");
            let e = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().unwrap();
            assert!(!e.garbage.is_empty() && e.past_from.is_some());
            sleep3().await;
            crate::tier::expire(&app.lake, 0).await.unwrap();
            let e = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().unwrap();
            assert!(e.garbage.is_empty(), "{:?}", e.garbage);
            let parquets = under(&app, &folder).await.iter().filter(|p| p.ends_with(".parquet")).count();
            assert_eq!(parquets, 3, "every row's file is live: the one snapshot's list names the three manifests");
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice ORDER BY a").await.unwrap(), "1\n2\n3");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_hourly_round_upkeeps_live_own_iceberg_tables_and_leaves_a_dropped_one_whole() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg WITH (retention = '0 seconds')").await.unwrap();
            let e = app.lake.cat.get::<crate::store::TableMeta>(&crate::store::table_key("ice")).await.unwrap().unwrap();
            assert_eq!(e.retention_secs, Some(0));
            for n in [1, 2, 3] {
                run_sql(&app, &node, &format!("INSERT INTO ice VALUES ({n})")).await.unwrap();
            }
            run_sql(&app, &node, "CREATE TABLE gone (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO gone VALUES (1)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO gone VALUES (2)").await.unwrap();
            let g1 = own_metadata(&app, "gone").await.1["snapshots"][0]["snapshot-id"].as_i64().unwrap();
            run_sql(&app, &node, "DROP TABLE gone").await.unwrap();
            let gone_objects = under(&app, "data/gone").await;
            crate::tier::expire(&app.lake, 0).await.unwrap(); // (the first round in this test: the sweep's hourly turn queues the live own tables)
            crate::tier::own_upkeeps(&app.lake, &app.lock, 0).await; // (the compaction step's next start, outside the lake's lock)
            let (_, m) = own_metadata(&app, "ice").await;
            assert_eq!(m["snapshots"].as_array().map_or(0, Vec::len), 1, "the hourly round upkept it");
            assert_eq!(run_sql(&app, &node, "SELECT a FROM ice ORDER BY a").await.unwrap(), "1\n2\n3");
            assert_eq!(under(&app, "data/gone").await, gone_objects, "a dropped table's folder is left whole");
            crate::tier::own_upkeep(&app.lake, "gone", crate::log::now_ms() + UPKEEP_LATER, 0, None, false, &app.lock).await.unwrap();
            assert_eq!(under(&app, "data/gone").await, gone_objects, "a dropped table has no entry, so no upkeep");
            run_sql(&app, &node, "UNDROP TABLE gone").await.unwrap();
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM gone").await.unwrap(), "2");
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM gone AT (VERSION => {g1})")).await.unwrap(), "1");
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// An object of `p`'s path, written with the lake's own store (`x`): a lost race's, a killed writer's, an upkeep's left.
    async fn put_x(app: &crate::app::App, p: &str) {
        object_store::ObjectStoreExt::put(&app.lake.store, &object_store::path::Path::from(p), bytes::Bytes::from_static(b"x").into()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_own_iceberg_tables_orphans_go_once_a_day_old_and_nothing_its_snapshots_name_goes() {
        crate::auth::as_node(async {
            let (app, marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            run_sql(&app, &node, "CREATE TABLE ice (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (1)").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice VALUES (2)").await.unwrap();
            let folder = own_metadata(&app, "ice").await.0.split("/metadata/").next().unwrap().to_string();
            let s1 = own_metadata(&app, "ice").await.1["snapshots"][0]["snapshot-id"].as_i64().unwrap();
            run_sql(&app, &node, "CREATE TABLE ice2 (a INT) USING iceberg").await.unwrap();
            run_sql(&app, &node, "INSERT INTO ice2 VALUES (1)").await.unwrap();
            let lost = vec![format!("{folder}/metadata/99999-lost.metadata.json"), format!("{folder}/metadata/lost-m0.avro"), format!("{folder}/data/pondra-lost.parquet")];
            for p in lost.iter().cloned().chain(["data/ice2/data/pondra-lost.parquet".to_string()]) {
                put_x(&app, &p).await;
            }
            let all = under(&app, &folder).await;
            let sibling = under(&app, "data/ice2").await;
            let chain: Vec<String> = all.iter().filter(|p| !lost.contains(*p)).cloned().collect();
            // (young: a day's grace)
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms(), 0, None, true, &app.lock).await.unwrap();
            assert_eq!(under(&app, &folder).await, all, "guard: a day's grace");
            app.lake.node.read_clock(&app.lake.url, |r| r.ahead_ms = 25 * 3_600_000); // (objects a day old)
            // (a pinned moment newer than them)
            let now = crate::log::now_ms();
            crate::tier::own_upkeep(&app.lake, "ice", now, 0, Some((now, now)), true, &app.lock).await.unwrap();
            assert_eq!(under(&app, &folder).await, all, "nothing older than the pinned moment goes");
            crate::tier::own_upkeep(&app.lake, "ice", crate::log::now_ms(), 0, None, true, &app.lock).await.unwrap();
            assert_eq!(under(&app, &folder).await, chain, "the lost objects go, what the chain names stays");
            assert_eq!(under(&app, "data/ice2").await, sibling, "a path segment, never a sibling's folder");
            assert_eq!(run_sql(&app, &node, "SELECT count(*) FROM ice").await.unwrap(), "2");
            assert_eq!(run_sql(&app, &node, &format!("SELECT count(*) FROM ice AT (VERSION => {s1})")).await.unwrap(), "1", "nothing a kept snapshot names went");
            // (the round's turn: a new lost object, the hourly sweep queues the live own tables, and each one's folder is due)
            put_x(&app, &format!("{folder}/data/pondra-lost2.parquet")).await;
            crate::tier::expire(&app.lake, 0).await.unwrap();
            crate::tier::own_upkeeps(&app.lake, &app.lock, 0).await;
            assert_eq!(under(&app, &folder).await, chain, "the round's turn sweeps its folder");
            assert!(!under(&app, "data/ice2").await.iter().any(|p| p.ends_with("pondra-lost.parquet")), "its sibling's folder is swept by its own upkeep");
            // (once a day: this folder was looked at already today)
            put_x(&app, &format!("{folder}/data/pondra-lost3.parquet")).await;
            crate::tier::queue_upkeeps(&app.lake, vec![("ice".to_string(), folder["data/".len()..].to_string())]).unwrap();
            crate::tier::own_upkeeps(&app.lake, &app.lock, 0).await;
            assert!(under(&app, &folder).await.contains(&format!("{folder}/data/pondra-lost3.parquet")), "a folder looked at today is not again");
            app.lake.node.read_clock(&app.lake.url, |r| r.ahead_ms = 0);
            marks.abort();
            crate::memory_lake::forget_memory(&app.lake.url);
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }

    /// apply's `current` as it was before the listing (step 5 piece 3), verbatim from origin/main: its seven scans and the
    /// statements they write. `current_reads_the_listing_and_says_what_the_scans_said` holds the listing's `current` to it.
    async fn current_by_scans(lake: &crate::store::Lake) -> anyhow::Result<std::collections::BTreeMap<String, crate::apply::Current>> {
        use crate::apply::{key, Current, Kind};
        use crate::applies::Shape;
        use std::collections::BTreeMap;
        use crate::objects::{ident, materialized_sql, name_sql as quoted, routine_sql, table_sql, task_sql};
        use crate::store::TableMeta;
        let mut out = BTreeMap::new();
        let mut put = |kind: Kind, name: &str, sql: String, meta: Option<TableMeta>, shape: Option<Shape>| {
            out.insert(key(kind, name), Current { sql, meta, shape });
        };
        for s in crate::ddl::schemas(lake).await?.into_iter().filter(|s| s != crate::text::PUBLIC) {
            put(Kind::of("schema").unwrap(), &s, format!("CREATE SCHEMA {}", ident(&s)), None, None);
        }
        let materialized: BTreeMap<String, crate::views::View> = lake.cat.scan::<crate::views::View>("v/", "v0").await?.into_iter().map(|(k, v)| (k[2..].to_string(), v)).collect();
        // (a materialized view kept by another record, a topic's feed: its table is that view's, not a table of its own)
        let kept = crate::objects::kept_views(lake).await?;
        for (k, meta) in lake.cat.scan::<TableMeta>("t/", "t0").await? {
            let name = &k[2..];
            // (a window view's _final is made with it, views::kept_table: a table named so beside any other view is the project's own)
            let made = |n: &str| materialized.contains_key(n) || kept.contains_key(n) || n.strip_suffix("_final").is_some_and(|v| materialized.get(v).and_then(|w| crate::views::kept_table(v, w)).as_deref() == Some(n));
            if crate::sys::hidden(name) || made(name) || meta.ext.is_some() || meta.outside.is_some() {
                continue;
            }
            let m = meta.logical();
            let shape = Shape { folder: meta.folder(name).to_string(), columns: meta.live().map(|(s, n, _)| (s.to_string(), n.to_string())).collect() };
            put(Kind::of("table").unwrap(), name, table_sql(&quoted(name), &m), Some(m), Some(shape));
        }
        for (k, s) in lake.cat.scan::<crate::seq::Sequence>("sq/", "sq0").await? {
            if s.owned.is_none() {
                // (an identity column's goes with its table, as its statement says)
                put(Kind::of("sequence").unwrap(), &k[3..], crate::seq::create_sql(&quoted(&k[3..]), &s), None, None);
            }
        }
        for (k, i) in lake.cat.scan::<crate::index::Index>("ix/", "ix0").await? {
            let meta = lake.cat.get::<TableMeta>(&crate::store::table_key(&i.table)).await?;
            let sql = crate::index::create_sql(&ident(crate::text::split(&k[3..]).1), &quoted(&i.table), &i, meta.as_ref());
            put(Kind::of("index").unwrap(), &k[3..], sql, None, None);
        }
        for (k, t) in lake.cat.scan::<crate::types::Type>("ty/", "ty0").await? {
            put(Kind::of("type").unwrap(), &k[3..], crate::types::create_sql(&quoted(&k[3..]), &t), None, None);
        }
        for (name, v) in &materialized {
            let meta = lake.cat.get::<TableMeta>(&crate::store::table_key(name)).await?;
            put(Kind::of("materialized view").unwrap(), name, materialized_sql(&quoted(name), v, meta.as_ref()), None, None);
        }
        for (name, k) in &kept {
            if let Some((sql, _)) = k.written(&quoted(name)) {
                put(Kind::of("materialized view").unwrap(), name, sql, None, None);
            }
        }
        for (k, v) in lake.cat.scan::<crate::ddl::StoredView>("q/", "q0").await? {
            let name = &k[2..];
            put(Kind::of("view").unwrap(), name, format!("CREATE VIEW {}{} AS\n{}", quoted(name), crate::facts::in_list(&v.facts), crate::views::shown(v.sql.trim())), None, None);
        }
        for (name, r) in crate::routines::listed(lake).await?.iter() {
            let kind = match r.what() {
                "procedure" => Kind::of("procedure").unwrap(),
                "macro" => Kind::of("macro").unwrap(),
                _ => Kind::of("function").unwrap(),
            };
            put(kind, name, routine_sql(&quoted(name), r), None, None);
        }
        for (name, t) in crate::runs::tasks(lake).await?.iter() {
            put(Kind::of("task").unwrap(), name, task_sql(&quoted(name), t), None, None);
        }
        for (k, u) in lake.cat.scan::<crate::users::User>("u/", "u0").await? {
            let name = &k[2..];
            if u.login {
                continue; // (a user is the environment's, not the project's)
            }
            put(Kind::of("role").unwrap(), name, format!("CREATE ROLE {}", ident(name)), None, None);
        }
        Ok(out)
    }

    /// Step 5 piece 3: apply's `current` reads the listing for this lake (`objects::made`) and says what the seven scans said
    /// (`current_by_scans`), key by key: each statement's bytes, its meta and its shape. The two known differences are the
    /// bugs the listing fixes: an EMIT FINAL view `pm` is `materialized view pm` (not `materialized view pm$open` with a
    /// `table pm`), and no `role public`. Every kind the listing has is made here, and `list` keeps the families' order.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn current_reads_the_listing_and_says_what_the_scans_said() {
        crate::auth::as_node(async {
            let (app, _marks) = lake_app().await;
            let node = crate::auth::Principal::node();
            for sql in [
                "CREATE SCHEMA s2",
                "CREATE TABLE clicks (a BIGINT, v TEXT)",
                "INSERT INTO clicks VALUES (1, 'a'), (3, 'c')",
                "CREATE TABLE s2.t (id BIGINT PRIMARY KEY, a TEXT, b BIGINT)",
                "ALTER TABLE s2.t RENAME COLUMN a TO name",
                "ALTER TABLE s2.t DROP COLUMN b",
                "ALTER TABLE s2.t ADD COLUMN b BIGINT",
                "CREATE TABLE ident (id BIGINT GENERATED BY DEFAULT AS IDENTITY, v TEXT)",
                "CREATE TABLE ev (ts TIMESTAMP, k BIGINT)",
                "CREATE SEQUENCE sq",
                "CREATE INDEX ix ON clicks (v)",
                "CREATE TYPE mood AS ENUM ('sad', 'ok')",
                "CREATE VIEW v1 AS select   a::bigint as x FROM clicks where a != 3",
                "CREATE VIEW vk (PRIMARY KEY (a) NOT ENFORCED) AS SELECT a, v FROM clicks",
                "CREATE MATERIALIZED VIEW mv AS SELECT a, count(*) AS n FROM clicks GROUP BY a",
                "CREATE MATERIALIZED VIEW pm AS SELECT date_trunc('minute', ts) AS minute, count(*) AS n FROM ev GROUP BY date_trunc('minute', ts) EMIT FINAL",
                "CREATE FUNCTION twice(x BIGINT) RETURNS BIGINT RETURN x * 2",
                "CREATE MACRO plus_one(x) AS x + 1",
                "CREATE MACRO tm(n) AS TABLE SELECT n AS x",
                "CREATE FUNCTION tf(n BIGINT) RETURNS TABLE (x BIGINT) LANGUAGE sql AS $$ SELECT n AS x $$",
                "CREATE PROCEDURE noop() AS BEGIN SELECT 1; END",
                "CREATE TASK tk SCHEDULE '1 day' AS SELECT 1",
                "CREATE ROLE analyst",
                "CREATE USER ana PASSWORD 'pw-ana-1234'",
                "GRANT SELECT ON clicks TO analyst",
                "GRANT SELECT ON clicks TO PUBLIC",
                "CREATE SECRET k (TYPE s3, KEY_ID 'a', SECRET 'b')",
                "CREATE CONNECTION landing TYPE s3 WITH (url = 's3://bucket/incoming')",
                "CREATE SHARE acme",
                "ALTER SHARE acme ADD TABLE clicks",
                "CREATE RECIPIENT partner",
                "GRANT SELECT ON SHARE acme TO RECIPIENT partner",
            ] {
                run_sql(&app, &node, sql).await.unwrap_or_else(|e| panic!("{sql}: {e:#}"));
            }
            // (a topic-fed view, made as apply's `topic_fed` makes one: its table is the topic's)
            let topic = crate::ext_names::name(&crate::ext_names::Spec { urls: vec!["kafka://127.0.0.1:9/clicks".into()], format: "kafka".into(), options: Default::default() });
            let named = "CREATE MATERIALIZED VIEW kclicks AS SELECT key, value FROM 'kafka://127.0.0.1:9/clicks'".replace("'kafka://127.0.0.1:9/clicks'", &format!("\"{topic}\""));
            let Some(crate::write::Stmt::Ddl(ds)) = crate::write::parse(&named) else { panic!("{named}") };
            for d in ds {
                crate::ddl::apply(&app.lake, d, &node).await.unwrap();
            }
            // (an external table over a CSV file: the node's owner's, as `ext::scope` says)
            let dir = std::env::temp_dir().join(format!("pondra-olo-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&dir).unwrap();
            let csv = dir.join("c1.csv");
            std::fs::write(&csv, "a,b\n1,x\n").unwrap();
            crate::ext::scope(true, run_sql(&app, &node, &format!("CREATE EXTERNAL TABLE c1 STORED AS CSV LOCATION '{}' OPTIONS ('format.has_header' 'true')", csv.display()))).await.unwrap();

            let now = crate::apply::current(&app.lake).await.unwrap();
            let then = current_by_scans(&app.lake).await.unwrap();
            for k in ["schema s2", "table clicks", "table s2.t", "table ident", "table ev", "sequence sq", "index ix", "type mood", "view v1", "view vk", "view c1", "materialized view mv", "materialized view pm", "materialized view kclicks", "function twice", "macro plus_one", "macro tm", "function tf", "procedure noop", "task tk", "role analyst"] {
                assert!(now.contains_key(k), "made by the listing: {k}; it has {:?}", now.keys().collect::<Vec<_>>());
            }
            let known = ["materialized view pm$open", "table pm", "role public"];
            for k in known {
                assert!(then.contains_key(k) && !now.contains_key(k), "the known difference {k}");
            }
            assert!(!then.contains_key("materialized view pm") && now.contains_key("materialized view pm"), "the known difference pm");
            let scanned: Vec<&String> = then.keys().filter(|k| !known.contains(&k.as_str())).collect();
            let listed: Vec<&String> = now.keys().filter(|k| k.as_str() != "materialized view pm").collect();
            assert_eq!(listed, scanned, "the same objects, key by key");
            for k in &listed {
                let (a, b) = (&now[*k], &then[*k]);
                assert_eq!(a.sql, b.sql, "{k}: its statement");
                assert_eq!(serde_json::to_value(&a.meta).unwrap(), serde_json::to_value(&b.meta).unwrap(), "{k}: its meta");
                assert_eq!(a.shape, b.shape, "{k}: its shape");
            }
            // (the EMIT FINAL view is written as SHOW CREATE writes it)
            let shown = run_sql(&app, &node, "SHOW CREATE MATERIALIZED VIEW pm").await.unwrap();
            assert_eq!(now["materialized view pm"].sql, shown.trim_end_matches(';'), "pm, as SHOW CREATE writes it (its statement, without the `;` SHOW CREATE ends it with)");

            // (the families of the listing come in the order `list` always had: the floor's, then what extensions add)
            let all = crate::objects::list(&app.lake, &crate::rights::Scope::everything()).await.unwrap();
            let floor = ["schema", "relation", "type", "routine", "task", "secret", "user", "database", "share", "recipient", "identity provider", "extension"];
            let mut families: Vec<&str> = vec![];
            for o in &all {
                if let Some(f) = crate::objects::kind(o.kind).map(|k| k.family).filter(|f| floor.contains(f)) {
                    if families.last() != Some(&f) {
                        families.push(f);
                    }
                }
            }
            let at: Vec<usize> = families.iter().map(|f| floor.iter().position(|x| x == f).unwrap()).collect();
            assert!(at.windows(2).all(|w| w[0] < w[1]), "the families in order: {families:?}");
            for f in ["schema", "relation", "type", "routine", "task", "secret", "user", "share", "recipient"] {
                assert!(families.contains(&f), "a {f} is listed: {families:?}");
            }
            Ok::<(), anyhow::Error>(())
        })
        .await
        .unwrap();
    }
}
