//! The doors half of a node (`node.rs` is the lake half): the options a node is started with, its start and its stop,
//! and the requests its router answers. Declared by `node.rs` under feature `doors`, as the doors' own code is.
use crate::*;
use super::{late, Guest, Start};
use crate::members::Members;
use std::{sync::{Arc, OnceLock}, time::Duration};

/// What a node is started with: `pondra serve`'s options for one lake, worked out (cli.rs).
#[derive(Clone)]
pub struct Options {
    pub(crate) dir: String,
    /// The address the HTTP door listens on (`--addr`).
    pub(crate) listen: String,
    /// How the other nodes reach this one, if not `listen` (`--advertise`).
    pub(crate) advertise: Option<String>,
    pub(crate) start: crate::node::Start,
    pub(crate) pg: Option<String>,
    pub(crate) kafka: Option<String>,
    pub(crate) kafka_advertise: Option<String>,
    pub(crate) flight: Option<String>,
    pub(crate) attach: Vec<String>,
    pub(crate) attach_found: Option<String>,
    /// What a guest is for (`Options::guest`); None for a node that lives.
    pub(crate) guest: Option<Guest>,
    /// Its settings, read once: its process's as it is opened (`settings::Values::now`), after its flags are given.
    pub(crate) settings: crate::settings::Values,
    /// Why its lake's last move out of memory failed (`memory::move_failed`): its host starts it again on the lake in
    /// memory after one, and it says why (`NodeState::move_failed`). None once a move lands.
    pub(crate) move_failed: Option<String>,
    /// Its host (`node::Host`): told when the node's own work fails or must start again, and takes its lake's moves. None
    /// for a guest, a command's own node and a test's: a failure ends the process, and the lake can't move.
    pub(crate) host: Option<crate::node::Host>,
    /// What its host gives it beside its process's own (`node_state::Given`): nothing, but for the sim's member.
    pub(crate) given: crate::node_state::Given,
    /// The ports its host bound once, for every start of the node (`Ports`): None where no host binds them (a database
    /// of a folder, a member, a guest, a test), and each start binds its own as it did before.
    pub(crate) ports: Option<Arc<Ports>>,
    /// For one start only: its host sets it on the clone it starts, never on the options it keeps (a later restart in
    /// place would hand over again: a stale claim, a stale log, a halted lake). None for every other start.
    pub(crate) handover: Option<Arc<Handover>>,
    /// The node may start late (ADR-105): where the lake was left whole, it answers at once and claims its term later
    /// (`late::lead`). True from every constructor; cleared for every start after the first, so a node sent back by a lost race
    /// claims as it starts (`kept::supervising`). Only a node that lives and is not handed over starts so (`start_body`).
    pub(crate) late: bool,
}

/// What a node started beside its old node is handed by it (ADR-077 part 2): what it starts (`beside`: a node that leads the
/// claimed term, or one that follows the newest term, which hands no claim), the replica log (one folder per lake and
/// address, which two openers would each prune), and the old lake, whose request-scoped states it adopts (`Lake::adopt`).
pub(crate) struct Handover {
    /// What is started: `Lead(term)` hands the old node's claim (`claims`); `Follow` hands no claim.
    pub(crate) beside: crate::lifecycle::Beside,
    pub(crate) claims: Arc<crate::node_state::Claims>, // the old node's: its entry `term` is handed (`Claims::hand`)
    pub(crate) replica: Option<Arc<replica::ReplicaLog>>,
    pub(crate) from: std::sync::Weak<store::Lake>,
}

/// The ports a kept node's host binds once, for every start of the node (ADR-077): a restart in place serves the same
/// sockets, so a connection that comes between two starts waits in the backlog instead of being refused.
#[derive(Default)]
pub(crate) struct Ports {
    /// The sockets, None once let go (`let_go`): every holder of the ports lets them go at once, so a final stop closes them
    /// though its supervisor keeps a copy of the options for a restart (audit 12-20 L6).
    bound: std::sync::Mutex<Option<Bound>>,
    /// The Postgres cancel registry every start's Postgres door shares. Postgres sends a cancel on a new connection to the
    /// same port, and the node that takes it after a handover must find a session still running on the old one, whose pid is
    /// no other's there.
    pg_cancels: pg::Cancels,
}

#[derive(Default)]
struct Bound {
    http: Option<std::net::TcpListener>,
    pg: Option<std::net::TcpListener>,
    kafka: Option<std::net::TcpListener>,
    flight: Option<std::net::TcpListener>,
}

impl Ports {
    /// Binds the ports `o` gives and makes `o.ports` hold them (`pondra serve`, a library). A port given as 0
    /// (`127.0.0.1:0`) is rewritten to the one its socket got, so the node's address is the real one; a host name is kept
    /// as given. Its errors are said as the start said them: the HTTP door's `listening on …`, and `--{flag} {addr}: …`
    /// for the others (`Ports::doors`).
    pub(crate) fn bind(o: &mut Options) -> anyhow::Result<()> {
        use anyhow::Context;
        let mut b = Ports::doors(&o.pg, &o.kafka, &o.flight)?;
        if !o.listen.is_empty() {
            b.http = Some(listening(&o.listen).with_context(|| format!("listening on {}", o.listen))?);
        }
        for (given, bound) in [(Some(&mut o.listen), &b.http), (o.pg.as_mut(), &b.pg), (o.kafka.as_mut(), &b.kafka), (o.flight.as_mut(), &b.flight)] {
            if let (Some(given), Some(l)) = (given, bound) {
                rewrite(given, l)?;
            }
        }
        o.ports = Some(Arc::new(Ports::of(b)));
        Ok(())
    }

    fn of(b: Bound) -> Ports { Ports { bound: std::sync::Mutex::new(Some(b)), pg_cancels: pg::cancels() } }

    /// The Postgres, Kafka and Flight ports given, bound. A taken one stops the start, naming it, as HTTP's does: beside a
    /// Postgres on 5432, psql would otherwise talk to that one.
    fn doors(pg: &Option<String>, kafka: &Option<String>, flight: &Option<String>) -> anyhow::Result<Bound> {
        let bind = |flag: &str, a: &Option<String>| a.as_deref().map(|a| listening(a).map_err(|e| anyhow::anyhow!("--{flag} {a}: {e}"))).transpose();
        Ok(Bound { http: None, pg: bind("pg", pg)?, kafka: bind("kafka", kafka)?, flight: bind("flight", flight)? })
    }

    /// A clone of one bound port (`door` picks it), made tokio's: the node's door serves it (`Doors::serve`, `pg::serve`),
    /// and the socket stays the host's, so the next start takes the same one. None where no such port is given, or the
    /// ports were let go.
    fn taken(&self, door: fn(&Bound) -> &Option<std::net::TcpListener>) -> anyhow::Result<Option<tokio::net::TcpListener>> {
        let bound = self.bound.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(l) = bound.as_ref().and_then(|b| door(b).as_ref()) else { return Ok(None) };
        let l = l.try_clone()?;
        l.set_nonblocking(true)?; // (a clone shares the socket's flags, but tokio's `from_std` needs this set on the clone it takes)
        Ok(Some(tokio::net::TcpListener::from_std(l)?))
    }

    /// Lets the sockets go, for every holder: once the running node's accept loops end at its door's close, a connection
    /// is refused instead of waiting in the backlog of a node that won't start again (a final stop, a failure).
    pub(crate) fn let_go(&self) { drop(self.bound.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()) }
}

/// `addr` bound, non-blocking: tokio's `from_std` panics on a blocking socket, and each start's clone is made from it.
fn listening(addr: &str) -> std::io::Result<std::net::TcpListener> {
    // (`8080` and `:8080` are ports alone, which some servers read as this machine's and others as every network's)
    if let Ok(port) = addr.trim_start_matches(':').parse::<u16>() {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("an address is host:port: 127.0.0.1:{port} for this machine alone, 0.0.0.0:{port} for any network")));
    }
    let l = std::net::TcpListener::bind(addr)?;
    l.set_nonblocking(true)?;
    Ok(l)
}

/// The address a given port 0 becomes: the one its socket got. An address that isn't an IP one (a host name) is kept as given.
fn rewrite(given: &mut String, bound: &std::net::TcpListener) -> anyhow::Result<()> {
    if given.parse::<std::net::SocketAddr>().is_ok_and(|a| a.port() == 0) {
        *given = bound.local_addr()?.to_string();
    }
    Ok(())
}

impl Options {
    /// `pondra serve --lake dir --addr listen`, every other option as `serve`'s default: the node a
    /// library opens (ADR-061 §2).
    pub fn local(dir: &str, listen: &str) -> Options {
        Options { dir: dir.into(), listen: listen.into(), advertise: None, start: Start::default(),
                  pg: None, kafka: None, kafka_advertise: None, flight: None, attach: vec![], attach_found: None, guest: None, settings: crate::settings::Values::now(), move_failed: None, host: None, given: Default::default(), ports: None, handover: None, late: true }
    }

    /// The sim's member `name` of the lake at `dir` (`sim::Cluster`): a node that lives, and what the sim gives it (`given`).
    /// Its host keeps it beside the others (`Host::beside`): no port of its own, its router reached by the sim's network.
    #[cfg(any(test, feature = "sim"))]
    pub(crate) fn member(dir: &str, name: &str, given: crate::node_state::Given) -> Options {
        Options { advertise: Some(name.to_string()), given, ..Options::local(dir, "") }
    }

    /// A guest for `dir`: the node a program starts for its own statements, which answers them and ends. No
    /// address and no doors, and none of the loops a node that lives keeps (`Node::start`). Its tokens are the
    /// environment's, and its own calls are signed with a key it makes, as a library's node's are.
    pub fn guest(dir: &str, attach: Vec<String>, guest: Guest) -> Options {
        // (a lake in this process's memory is new: nobody wrote it, so a guest that only reads leads it, and reads its empty
        // catalog, as `pondra sql --dir :memory: "SELECT 1"` asks; a reader would find no lake there. An empty folder is still
        // refused, which catches a mistyped path)
        let guest = if crate::memory_lake::in_memory(dir) { Guest::Writes } else { guest };
        let auth = auth::Auth::from_env().owned_by(Some(uuid::Uuid::new_v4().simple().to_string()));
        Options { dir: dir.into(), listen: String::new(), advertise: None, start: Start { tier_secs: 0.0, auth: Arc::new(auth), ..Start::default() },
                  pg: None, kafka: None, kafka_advertise: None, flight: None, attach, attach_found: None, guest: Some(guest), settings: crate::settings::Values::now(), move_failed: None, host: None, given: Default::default(), ports: None, handover: None, late: true }
    }

    /// Database `dir` of a folder of lakes (`pondra serve <folder>`, `dbserver.rs`): a node that lives in its server's
    /// process, which `host` is (`Host::beside`), reached there (its router called, its Postgres door handed the
    /// connections), so it binds no port. It sees the folder's other lakes (`attach_found`), and other nodes reach it at
    /// `advertise`, its path on the server. Its settings are the process's, with the server's address
    /// (`PONDRA_SERVER_URL`: where its DROP and UNDROP DATABASE go) and without `--idle-exit`'s, since the server stops it
    /// once idle.
    /// `kafka` is the server's Kafka address, as clients are told it (`kafka::advertised`), if it serves Kafka: the node's
    /// Kafka door takes the connections its server hands it, and binds no port of its own, as its Postgres door doesn't.
    pub(crate) fn database(dir: &str, advertise: String, folder: &str, start: Start, server: &str, host: crate::node::Host, kafka: Option<String>) -> Options {
        let settings = crate::settings::Values::now().with("PONDRA_SERVER_URL", format!("http://{server}")).without("PONDRA_IDLE_EXIT_SECS");
        Options { dir: dir.into(), listen: String::new(), advertise: Some(advertise), start, pg: None, kafka: None, kafka_advertise: kafka, flight: None,
                  attach: vec![], attach_found: Some(folder.into()), guest: None, settings, move_failed: None, host: Some(host), given: Default::default(), ports: None, handover: None, late: true }
    }
}

/// What a node holds as it starts (its term when it leads, then its lake), so a stop at any point gives back what was taken (ADR-061, invariant 300).
#[derive(Default)]
pub(crate) struct Held {
    term: OnceLock<(store::Store, u64)>,
    lake: OnceLock<Arc<store::Lake>>,
    /// Set by a guest that only reads: its catalog closes in a task of its own, which the answer doesn't wait for (a
    /// reader owes nothing: no term, nothing to make durable, and the close waits on its poller's cycle in flight).
    detach: OnceLock<()>,
    /// The node's state (`node_state.rs`), set as its start begins: what its drain and its door's close act on.
    node: OnceLock<Arc<crate::node_state::NodeState>>,
    /// The one-off writer it is, if it took no term: it may claim one after all (`led`).
    unled: OnceLock<Arc<crate::unled::Unled>>,
    /// The node's replica log once its start opened it or was handed it: what a handover hands (`Node::handing_over`).
    replica: OnceLock<Arc<replica::ReplicaLog>>,
}

impl Held {
    /// Says the node's claims that it is coming back (`node::coming_back`), when its node is set: a start beside that fails
    /// lets the term's lock go, and the start in place after it takes the term back.
    pub(crate) fn coming_back(&self) {
        if let Some(node) = self.node.get() {
            super::coming_back(&node.claims);
        }
    }

    /// Ends every task the node started but the one asking (`NodeState::tasks`). The loops of its states end as they go,
    /// with its lake (`spawns::Loops`).
    pub(crate) fn abort_tasks(&self) {
        if let Some(node) = self.node.get() {
            node.tasks.abort_all();
        }
    }

    /// The term this node leads, to be given back: its own, or the one that a writer with none claimed after all. It claims none from here.
    async fn led(&self) -> Option<&(store::Store, u64)> {
        if let Some(unled) = self.unled.get() {
            if let Some(term) = unled.over().await {
                let _ = self.term.set(term);
            }
        }
        self.term.get()
    }

    /// What a node does once drained (`drain.rs`, which the program runs first, with a second signal
    /// racing it): what it committed is made durable, the catalog is checkpointed, and a leader gives up
    /// its term, so the next node leads at once instead of waiting out the lease (invariant 210). A node
    /// stopped before its lake is open gives up its term without the durable wait and the checkpoint.
    /// In between, what the node started ends (ADR-061 §4): the HTTP door closes (`drain::close_door`), then its
    /// loops, then its catalog's own work, so nothing of it writes the lake once its term is given back (a keep-alive
    /// left running would write the leader's mark again).
    pub(crate) async fn stop(&self) {
        // (a claim under way waits for the bucket, which may not answer: a term it takes later is given up by its lease)
        let (term, lake) = (tokio::time::timeout(Duration::from_secs(10), self.led()).await.ok().flatten(), self.lake.get());
        let t0 = crate::clock::Instant::now();
        let tr = |w: &str| if crate::env::is_set("PONDRA_TRACE_START") { eprintln!("stop: {w} {:.2} s", t0.elapsed().as_secs_f64()) };
        // (a lake in memory goes with its node: no other node will read what it made durable)
        if let (Some(_), Some(l)) = (term, lake.filter(|l| !crate::memory_lake::in_memory(&l.url))) {
            // (what it committed in the bucket, with replicated acks too; the catalog's
            // memtable written out: the next leader replays no WAL, C5)
            if tokio::time::timeout(Duration::from_secs(10), l.cat.wait_durable(l.cat.committed())).await.is_ok() {
                crate::replica::let_go(l).await; // (all in the bucket: no follower's copy counts, and the next leader asks none)
                tr("durable");
                if let Err(e) = l.cat.checkpoint_last().await {
                    eprintln!("the catalog's log stays as it is for now: {e:#}");
                }
            }
            tr("checkpoint");
        }
        // (after the checkpoint, as a leader's followers may still call the door until then; before the tasks end, so
        // the answers the door is writing go out whole first)
        if let Some(node) = self.node.get() {
            crate::drain::close_door(node).await;
        }
        tr("door");
        self.abort_tasks();
        tr("tasks");
        match lake {
            Some(l) if self.detach.get().is_some() => {
                // (untracked: the next `abort_all` of this process must not stop a close half done)
                let l = l.clone();
                crate::spawns::untracked(async move { let _ = l.cat.close().await; });
            }
            Some(l) => l.leave(term.map(|(_, n)| *n)).await,
            None => {}
        }
        // (a start that failed before its lake opened has only its term to give back; so has a detached one, which leads nothing)
        if let (Some((store, n)), Some(node)) = (term.filter(|_| lake.is_none() || self.detach.get().is_some()), self.node.get()) {
            terms::step_down(store, *n, &node.claims, None).await; // (the node's claims: `Claims`)
        }
        tr("term"); // (the catalog closed and the term given back: `resilience_check.py` reads this line)
    }
}

/// A node serving one lake: started, serving, then stopped. One at a time in a process, as often as
/// wanted (ADR-061 §3).
pub struct Node {
    /// What this node holds, given back by `stop`.
    held: Arc<Held>,
    /// The HTTP door, served on a task of its own: `serving` waits on it. None for a guest, which has no door.
    served: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
    /// What the door serves: a library's host calls it straight (`library::Opened::ask`).
    router: axum::Router,
    /// The Postgres door its host hands the connections to, for a node a host reaches in its process (`Options::database`).
    pg: Option<Arc<pg::Door>>,
    /// The Flight door its host hands the calls to, as `pg`.
    flight: Option<flight::Gate>,
    /// The Kafka door, likewise: the connections whose sign-in names this node's database (`dbserver.rs`).
    kafka: Option<Arc<kafka::Door>>,
    /// The key this node's own calls are signed with (`Auth::owner_key`): `ask` sends it as the owner.
    owner: Option<String>,
    /// A guest's App, for `finish`: what it drains and waits for before it stops.
    guest: Option<app::App>,
    /// What `--idle-exit` looks at for work left (`idle::ended`).
    work: crate::idle::Work,
    /// The snapshot a one-off writer with no term writes beside its statement, when many files of the log follow the last one
    /// (`Lake::snapshot_beside`): its end waits for it.
    snapshot: Option<tokio::task::JoinHandle<()>>,
    /// A guest that follows its leader in a bucket: its lake's own lines go to the leader as `later` once it stops (`stop`).
    leaving: bool,
}

/// A one-off writer with no term that finds this many files of the log after its newest snapshot writes one, beside its own file, so a read never lays many over it.
const SNAPSHOT_BEHIND: u64 = 8;

/// A guest that reads opens its lake beside its term look (`Node::start`): this is that open, made at the same time as the
/// look and kept if the look finds no leader to stream from. One that finds a leader lets it finish and closes it, as
/// `close_after` does: an open is never aborted midway, since a reader dropped midway runs its poller for ever.
struct Beside(Option<tokio::task::JoinHandle<anyhow::Result<Arc<store::Lake>>>>);

/// A speculative open nothing keeps: it finishes, then its catalog closes, in a task of its own (untracked, so no
/// `abort_all` cuts the close short, and the poller stops with the close).
fn close_after(open: tokio::task::JoinHandle<anyhow::Result<Arc<store::Lake>>>) {
    crate::spawns::untracked(async move {
        if let Ok(Ok(lake)) = open.await {
            let _ = lake.cat.close().await;
        }
    });
}

/// Closes a lake's catalog in a task of its own, as `close_after` does (for a lake the start doesn't keep).
fn close_lake(lake: Arc<store::Lake>) {
    crate::spawns::untracked(async move {
        let _ = lake.cat.close().await;
    });
}

impl Beside {
    /// `reader`: a node that lives and only reads (no handover), which opens its lake here too, polled as a reader is
    /// (`READER_POLL`): a guest that reads polls never, for its one statement (`READER_ONE_SNAPSHOT`).
    fn start(dir: &str, guest: Option<Guest>, reader: bool, here: &Arc<crate::node_state::NodeState>) -> Beside {
        let poll = match guest {
            Some(Guest::Reads) => Some(store::READER_ONE_SNAPSHOT),
            None if reader => Some(store::READER_POLL),
            _ => None,
        };
        Beside(poll.map(|poll| {
            let (dir, here) = (dir.to_string(), here.clone());
            crate::spawns::untracked(async move { store::Lake::open_polled(&dir, false, false, poll, here).await })
        }))
    }

    /// The open, if the start keeps it: `streamed` false is a lake read beside its leader or with nobody leading, the
    /// open's own case. A guest that reads and is streamed keeps it too once it follows the log from here (`Catalog::follow`):
    /// where the store can't, it is closed, and the start opens it streamed as before. None when the start opens the lake itself
    /// (streamed, or nothing was begun).
    async fn keep(&mut self, streamed: bool, reads: bool) -> Option<anyhow::Result<Arc<store::Lake>>> {
        let open = self.0.take()?;
        if !streamed {
            return Some(match open.await {
                Ok(lake) => lake,
                Err(e) => Err(anyhow::Error::new(e)),
            });
        }
        if !reads {
            close_after(open);
            return None;
        }
        let Ok(Ok(lake)) = open.await else { return None };
        let followed = lake.cat.follow().await;
        match followed {
            Ok(true) => Some(Ok(lake)),
            Ok(false) => {
                close_lake(lake);
                None
            }
            Err(e) => {
                close_lake(lake);
                Some(Err(e))
            }
        }
    }
}

impl Drop for Beside {
    fn drop(&mut self) {
        if let Some(open) = self.0.take() {
            close_after(open); // (a start that ends before its look does, with an error, lets the open finish, then closes it)
        }
    }
}

impl Node {
    /// Everything `pondra serve` did before it served, then the HTTP door served on a task of its own.
    /// `held` takes what this start takes (the term, then the lake), so a stop during the start gives it back.
    /// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    pub(crate) fn start(o: Options, held: Arc<Held>) -> futures::future::BoxFuture<'static, anyhow::Result<Node>> {
        Box::pin(Self::start_body(o, held))
    }

    /// `start`'s body, as its box polls it.
    async fn start_body(o: Options, held: Arc<Held>) -> anyhow::Result<Node> {
        let Options { dir, listen, advertise, start, pg, kafka, kafka_advertise, flight, attach: attached, attach_found, guest, settings, move_failed, host, given, ports, handover, late: may_late } = o;
        // (a guest answers one program's statements and ends: none of the loops and doors a node that lives keeps, so
        // every `lives` below keeps them for a node that lives only)
        let lives = guest.is_none();
        // (the machine, the network and AES, installed by the program's start; a library's process or a test's installs them here,
        // its first node's start, as the host it is)
        crate::machine::install(Arc::new(crate::os::Os::default()));
        crate::net::install(Arc::new(crate::os::Net::default()));
        crate::cipher::install(&crate::crypto::Aes); // (Spark SQL's aes_encrypt: `sparksql::aes`)
        // (what this node does when it must stop or start again, and what its stop waits for: its lakes and its member hold it)
        let routed = host.as_ref().is_some_and(crate::node::Host::keeps_beside); // (its host reaches it in this process: no door of its own, `Options::database`)
        let here = crate::node::native_with(!lives, settings, host, &given);
        if let Some(h) = &handover {
            if let crate::lifecycle::Beside::Lead(term) = h.beside {
                // (the term's lock moves here, still held: the old node lets go of nothing)
                if !h.claims.hand(term, &here.claims) {
                    eprintln!("term {term}'s lock wasn't held by the node that claimed it: this node takes the term again as it joins");
                }
            }
            if here.settings.is_set("PONDRA_TEST_FAIL_BESIDE") {
                match h.beside {
                    crate::lifecycle::Beside::Lead(term) => anyhow::bail!("leading term {term} beside the node that claimed it: PONDRA_TEST_FAIL_BESIDE"), // (a test's failed start beside)
                    crate::lifecycle::Beside::Follow => anyhow::bail!("following beside the node that found a newer term: PONDRA_TEST_FAIL_BESIDE"),
                }
            }
            // (a test's slow start beside: `sim::tests::a_new_leader_deletes_no_file_a_followers_old_node_still_reads`)
            if let Some(ms) = here.settings.parse::<u64>("PONDRA_TEST_BESIDE_PAUSE_MS") {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
        }
        if let Some(started) = &given.started {
            started(&here); // (the sim keeps it, to end its tasks when it kills the member)
        }
        let _ = held.node.set(here.clone()); // (a stop drains and closes this node's door: `Held::stop`)
        if let Some(why) = move_failed {
            let _ = here.move_failed.set(why); // (its lake stayed in memory: `/stats` and `pondra.databases` say why)
        }
        if lives {
            // (the spill folders of processes that ended, swept beside the start and not on it: a crashed one's may be
            // gigabytes, and a cold start waits for nothing but what serving needs, invariant 182)
            std::thread::spawn(crate::scratch::sweep_all);
        }
        let serve_store = lives && here.settings.flag("PONDRA_SERVE_STORE"); // (read once, here: the checks, the cluster and the store's door all take this start's answer)
        crate::served::checked(&dir, start.reader, start.auth.admin_set(), serve_store)?; // (who may serve or open a store: `served.rs`)
        crate::origins::check()?; // (a page's origins that aren't origins stop the node here, before it joins or serves: `origins.rs`)
        crate::set::node_language_refused()?; // (a lean build's node set to Spark SQL stops here, by name: 12-10 audit H4)
        let owner = start.auth.owner_key().map(str::to_string); // (what `ask` signs with)
        // (a guest that only reads finds its lake there or says so: it leaves no folder at a mistyped path)
        if guest == Some(Guest::Reads) && store::place(&dir)? == store::Place::Folder && !std::path::Path::new(&dir).exists() {
            return Err(store::no_lake(&dir));
        }
        crate::own_keys::look_at(&dir, &here.reaches).await; // (before its bucket's store is made)
        let store = store::counted(store::open_store(&dir, Some(&here.reaches))?.1, &here.metrics); // (its terms, marks and members' requests the node's: `Counted`)
        let tr = |what: &str| here.trace(what); // (timed from this start: `NodeState::trace`)
        let addr = advertise.unwrap_or_else(|| listen.clone()); // (how others reach it: its cluster name)
        crate::tls::advertised(&addr); // (where a renewal of the certificate it shows must name too)
        if let Some(at) = dir.strip_prefix("pondra://") {
            // (a lake whose node is away, or not up yet: wait for it, as a follower waits for its leader; a guest waits 10 s at most)
            let at = at.trim_end_matches('/');
            match lives {
                true => crate::served_store::wait_up(at).await,
                false => tokio::time::timeout(Duration::from_secs(10), crate::served_store::wait_up(at)).await.map_err(|_| anyhow::anyhow!("{dir} doesn't answer: the node that serves it must be up"))?,
            }
        }
        // (a guest that writes can't lead a lake read through another server: refused by name, as `write::deliver` refuses it)
        if guest.is_some_and(|g| g != Guest::Reads) && here.reaches.of(&dir).is_some_and(|r| r.read_only) {
            return Err(crate::write::read_only_refused(&dir));
        }
        // (a guest that reads, or a node that lives and only reads, begins its lake's open here, beside the term look: the look and
        // the open are each requests to the bucket, and the start waits for the later of them, not for both in turn)
        let mut beside = Beside::start(&dir, guest, start.reader && handover.is_none(), &here);
        let found = handover.as_ref().is_some_and(|h| h.beside == crate::lifecycle::Beside::Follow);
        // (a node that lives starts late where the lake was left whole: `cluster::alone`, ADR-105. Not one that is handed over, that
        // another node starts beside, or that serves the folder's other lakes; and not one whose auth can't be told apart)
        let starts_late = may_late && guest.is_none() && handover.is_none() && attach_found.is_none() && !(start.auth.network() && !start.auth.on());
        // (a node that a program started for itself, with no door for others, leads once something needs it; any other is asked by
        // others, so it leads at once: a folder's lakes, which their server's doors are for, never start late)
        let host_only = start.auth.owner_key().is_some() && pg.is_none() && kafka.is_none() && flight.is_none();
        let (cluster, view) = match guest {
            None => cluster::Cluster::join(&store, &dir, &addr, start.reader, !store::served(&dir), serve_store, found, starts_late, here.clone()).await?,
            Some(g) => cluster::Cluster::guest(&store, &dir, g, !store::served(&dir), here.clone()).await.map_err(|e| e.context(dir.clone()))?,
        };
        // (a guest that reads is a reader from here on: no log, whose history and audit lines would go to a leader it doesn't have)
        let reader = start.reader || cluster.reader;
        let leader = cluster.is_leader();
        // (the node that serves its store leads it: its followers' store is in this process, invariant 299)
        anyhow::ensure!(!serve_store || leader, "--serve-store: {dir} is led by the node at {}; the node that serves a lake's store leads it (stop that node first)", cluster.leader().addr);
        // (a one-off writer that took no term gives none back, unless it claims one after all, and marks none until then; a node
        // that starts late has none to give back until it claims one, `late::lead`)
        let unled = cluster.unled().cloned();
        let late = unled.as_ref().is_some_and(|u| u.lives());
        let behind = view.as_ref().map_or(0, |v| v.behind());
        if let Some(unled) = &unled {
            let _ = held.unled.set(unled.clone());
        }
        if leader && unled.is_none() {
            // (taken before the trace below, so a stop that follows the trace line finds it)
            let _ = held.term.set((store.clone(), cluster.leader().n)); // (given back by a stop from here on: `Held::stop`)
        }
        tr("the lease");
        if leader {
            // "Still here", in the bucket, from the start: for machines outside the cluster. (A guest marks its term
            // as `write::lead` does: its task ends with the node. A late node's is begun when it leads: `late::lead`.)
            if lives && !late {
                cluster.clone().keep_alive(store.clone(), &dir, &here); // (beside the catalog's opening, not before it: C5)
            } else if unled.is_none() {
                let _ = terms::mark_every(&here.tasks, store.clone(), cluster.leader().n);
            }
        }
        // Read-only nodes follow the leader's commit stream too (when a live one is there to ask),
        // so their reads are as fresh as a follower's instead of waiting for catalog polls.
        // (a guest's mode said whether its leader answers: a guest that follows one streams, and asks no more. A node started
        // beside to follow a term does too: its leader may answer a moment later, and what this node's reads show never goes
        // back from what the one before it showed)
        let streamed = !leader && !cluster.leader().addr.is_empty() && (!reader || found || (lives && cluster.leader_alive().await));
        // (a guest that follows its leader in a bucket sends its own lines to it as they go, when it stops: `Node::stop`, `Kept::leaving`)
        let leaving = streamed && !lives && store::place(&dir).is_ok_and(|p| p == store::Place::Bucket);
        // (a guest that reads one snapshot for one statement, or is streamed, reads the catalog's snapshot and its log, and follows the log
        // from there: `READER_ONE_SNAPSHOT`; an inbox guest polls as a follower does: its `seen_there` waits for the leader's mark, which a
        // snapshot never shows)
        // (a node that follows the commit stream answers from it, and polls less: `FOLLOWER_POLL`)
        let poll = match guest {
            Some(Guest::Reads) => store::READER_ONE_SNAPSHOT,
            Some(_) if streamed => store::READER_ONE_SNAPSHOT,
            None if streamed => store::FOLLOWER_POLL,
            _ => store::READER_POLL,
        };
        let opened = match beside.keep(streamed, guest == Some(Guest::Reads)).await {
            Some(lake) => lake,
            // (a leader opens over the catalog it read beside its claim, or whole: `kv::claimed`, ADR-096)
            None if leader => store::Lake::open_as(&dir, view, here.clone()).await,
            None => store::Lake::open_polled(&dir, leader, streamed, poll, here.clone()).await,
        };
        let lake = match opened {
            // (a lake a newer Pondra wrote, or a place a move didn't finish: this binary must not lead or serve it,
            // nor hold the term; and a restart would find the same place again)
            Err(e) if e.downcast_ref::<format::Newer>().is_some() || crate::memory_lake::torn(&e) => {
                if leader && unled.is_none() {
                    terms::release(&store, cluster.leader().n, &here.claims).await;
                }
                return Err(e);
            }
            // (a guest answers with the error: `Node::open` gives back what it took)
            Err(e) if !lives => return Err(e),
            Err(e) if leader => {
                eprintln!("opening the lake as leader failed: {e:#}"); // e.g. a newer leader fenced us
                tokio::time::sleep(Duration::from_secs(1)).await;
                here.life.restart("opening the lake as leader failed", &[])
            }
            // A new lake whose first leader hasn't made the catalog yet (nodes started
            // together), or never will (it died first): look again, until it has or its
            // mark goes stale and this node takes over.
            Err(e) if ["failed to find latest transactional object", store::Lake::NO_LAKE].iter().any(|m| format!("{e:#}").contains(m)) => {
                tokio::time::sleep(Duration::from_secs(1)).await;
                here.life.restart("the lake has no catalog yet: its leader is still making it", &[])
            }
            // (a lake read through its holder's door whose holder went away after it answered, as this node opened it: stopped,
            // or starting again. The node waits for it again, as its start does, instead of ending: `wait_up`)
            Err(e) if store::served(&dir) && crate::served_store::unreached(&e) => here.life.restart(&format!("its holder went away as the lake opened: {e:#}"), &[]),
            lake => lake?,
        };
        let _ = held.lake.set(lake.clone()); // (a stop from here on makes the lake durable first: `Held::stop`)
        // Adopted right here, before anything serves and before `start_app` makes and charges `Pages`: adopting later would
        // replace a state already charged. Peers take the pieces of the old node's spread parts through this node's router,
        // and a client pages an answer the old node made, so both states must be this lake's from the start. The old lake's
        // entries are marked handed, so their stop runs with this lake (`States::adopt`). `Readings` is adopted too, made on
        // the old lake first so there is one to share: a statement the old node begins later counts in the same one, and
        // the new leader counts the old node's running statements without a feed over HTTP.
        if let Some(from) = handover.as_ref().and_then(|h| h.from.upgrade()) {
            lake.adopt::<crate::spmd::Shuffles>(&from);
            lake.adopt::<crate::pages::Pages>(&from);
            let _ = from.state::<crate::readings::Readings>();
            lake.adopt::<crate::readings::Readings>(&from);
        }
        if lives && cluster.after_a_node() {
            crate::readings::unheard(&lake); // (the term before's members may still read files it would let go of)
        }
        if lives {
            sharing::set_endpoint(&lake, &addr); // (where a recipient's profile points: `sharing.rs`)
        }
        if (guest == Some(Guest::Reads) || cluster.by_inbox()) && !streamed {
            let _ = held.detach.set(()); // (a reader owes nothing: its close is let go, `Held::stop`; an inbox guest's writes are answered before it)
        }
        tr("the lake open");
        // (what a program of one statement commits is one file of the log, sent as it ends: `Node::finish`)
        if leader && guest == Some(Guest::WritesOnce) {
            lake.cat.answer_staged(true);
        }
        // (a late node writes no snapshot beside its statements before it leads: `late::lead`)
        let snapshot = match &unled {
            Some(u) if !u.lives() && behind >= SNAPSHOT_BEHIND => Some(lake.snapshot_beside(cluster.leader().n).await),
            _ => None,
        };
        for spec in &attached {
            attach(&lake, spec, &addr, lives).await?;
        }
        if let Some(folder) = &attach_found {
            let found = ddl::attach_found(&lake, folder).await;
            if !found.is_empty() {
                eprintln!("attached the lakes in {folder}: {}", found.join(", "));
            }
        }
        if let Some(said) = ddl::kept_name_taken(&lake).await {
            eprintln!("{said}");
        }
        // The lakes attached in SQL (`ATTACH … AS …`), and later ATTACHes and DETACHes.
        tr("lakes attached");
        let replica = if !lives || reader || crate::memory_lake::in_memory(&dir) { None } else if let Some(r) = handover.as_ref().and_then(|h| h.replica.clone()) { Some(r) } else { Some(replica::ReplicaLog::open(replica::dir(&dir, &addr)?)?) }; // (a lake in memory has no followers to hold changes for; a guest is on no network; a handed-over log is the old node's, open already)
        if let Some(r) = &replica {
            let _ = held.replica.set(r.clone()); // (what a handover hands: `Node::handing_over`)
        }
        if let Some(h) = &handover {
            runs::beside(&lake, h.from.clone(), cluster::follow_bound(&here));
        }
        // (a leader that lives has a file of its own in the log before it answers anything: `Catalog::begin`)
        let begin = (leader && lives && !late && store::place(&dir)? == store::Place::Bucket).then(|| lake.cat.begin());
        let (app, begun) = futures::join!(node::start_app(lake.clone(), cluster.clone(), replica.clone(), &start), futures::future::OptionFuture::from(begin));
        begun.transpose()?;
        let app = app?;
        if let Some(from) = handover.as_ref().and_then(|h| h.from.upgrade()) {
            history::hand(&from, &app);
        }
        tr("the app");
        if leader && !lives {
            // (a guest that leads its lake runs no leader's loop to raise it, `format::raise`: it moves on as it opens)
            crate::format::alone(&lake).await.unwrap_or_else(|e| eprintln!("the lake's format: {e:#}"));
        }
        // A follower's reads wait until it holds what its leader had, and it says so before its first door opens: a connection that
        // waited at the door while the node before this one retired is answered the moment it does. Said after the doors, one read
        // in a failover was answered from this node's own view, older than what the node before it had shown (CI, 12-26).
        if !leader && streamed && lives {
            cluster::catch_up(lake.clone(), store.clone(), cluster.leader().clone(), lives); // (a view that replays the WAL has it)
        }
        // Each door serves a clone of its socket: its host's, bound once for every start (`Ports::bind`), else bound here,
        // a taken one stopping the start (`Ports::doors`). Its accept loop ends as the node's door closes.
        let ports = match ports {
            Some(p) => p,
            None => Arc::new(Ports::of(Ports::doors(&pg, &kafka, &flight)?)),
        };
        // (a late node's doors take connections once it rules the lake: `Unled::wait_ruled`)
        if let Some(l) = ports.taken(|b| &b.pg)? {
            let (a, cancels, ruled) = (app.clone(), ports.pg_cancels.clone(), unled.clone()); // (the registry every start's door shares: `Ports::pg_cancels`)
            here.tasks.spawn_node(crate::spawns::Vital::Stop, async move { ruling(ruled).await; pg::serve(a, l, crate::tls::pg(), crate::tls::listening(), cancels).await.map_err(|e| eprintln!("postgres protocol: {e:#}")) });
        }
        if let (Some(kafka_addr), Some(l)) = (kafka, ports.taken(|b| &b.kafka)?) {
            let advertise = kafka::advertised(&kafka_addr, &addr, kafka_advertise.clone())?; // (the address clients are told: `--kafka-advertise`, else the host of `--addr` with this port; a database's node has no `kafka`)
            let (a, ruled) = (app.clone(), unled.clone());
            here.tasks.spawn_node(crate::spawns::Vital::Stop, async move { ruling(ruled).await; kafka::serve(a, l, advertise).await.map_err(|e| eprintln!("kafka protocol: {e:#}")) });
        }
        if let Some(l) = ports.taken(|b| &b.flight)? {
            let (a, ruled) = (app.clone(), unled.clone());
            here.tasks.spawn_node(crate::spawns::Vital::Stop, async move { ruling(ruled).await; flight::serve(a, l).await.map_err(|e| eprintln!("flight: {e:#}")) });
        }
        if let (true, Some(seq)) = (lives && !late, &app.seq) {
            inbox::serve(lake.clone(), seq.clone(), app.lock.clone(), cluster.rings()); // writers that can't reach us (`late::lead` begins it for a late node)
        }
        if late {
            // (a late node leads its lake when a request asks, a second write comes or five seconds pass: `late::lead`. Its host
            // alone may ask it, when it has no door of its own, and then it waits for one of those: `host_only`)
            if let Some(unled) = &unled {
                if !host_only {
                    unled.ask();
                }
            }
            let Some(unled) = unled.clone() else { anyhow::bail!("a late node has its writer") };
            let late_start = late::Late { unled, cluster: cluster.clone(), app: app.clone(), replica: replica.clone(), start: start.clone(), addr: addr.clone(), dir: dir.clone(), store: store.clone(), here: here.clone() };
            here.tasks.spawn_node(crate::spawns::Vital::Stop, late::lead(late_start));
        }
        if !leader {
            if streamed && !lives {
                crate::users::node_key_in_hand(&lake).await; // (a guest's calls to its leader are signed with the nodes' key, which it waits for, 10 s at most)
                cluster::catch_up(lake.clone(), store.clone(), cluster.leader().clone(), lives); // (it has no door: its own statement waits)
            }
            let down = Arc::new(std::sync::atomic::AtomicBool::new(false)); // (is the leader's commit stream down: the mirror says, a reader's watch reads)
            if lives {
                let weak = Arc::downgrade(&lake); // (its running statements, said to the leader: their files stay, `readings.rs`)
                let said: crate::cluster::Said = Arc::new(move || weak.upgrade().and_then(|l| crate::readings::said(&l)));
                match reader {
                    false => cluster.clone().follow(store, &lake.url, lake.log.untaken.clone(), crate::log::heard(&lake.log), said, &here),
                    true => cluster.clone().watch_leader(store, streamed, down.clone(), said, &here), // a reader never votes or leads
                }
            }
            if streamed {
                cluster.mirroring(cluster::mirror(lake.clone(), cluster.leader().addr.clone(), Some(cluster.leader().n), addr.clone(), replica, down.clone()));
                if !lives {
                    // (it never beats, `follow`: a leader that goes away without a word, frozen say, is found by its term's mark)
                    let (its, url, of, this) = (lake.store.clone(), lake.url.clone(), cluster.leader().clone(), here.clone());
                    here.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
                        crate::terms::over(&its, &of, Some(this.at(&url))).await;
                        crate::calls::over(&this);
                    });
                    // (a guest synced the lakes attached in SQL once, in `start_app`, from a view that skips the WAL, and
                    // syncs no more: an ATTACH its leader made in the last few seconds wasn't there yet, and `pondra sql`
                    // found no such table until the leader's next checkpoint. Once it holds what its leader had: again.)
                    let _ = lake.caught_up().await;
                    ddl::sync(&lake, false).await?;
                    if leaving && (guest != Some(Guest::Reads) || crate::history::on()) {
                        // (its lines and its rows need a block of row ids, which the leader gives by a commit: asked for now, beside its
                        // statement; with no history a guest that reads has neither)
                        let (ids, to) = (lake.clone(), crate::log::To::leader(&lake, cluster.leader().addr.clone()));
                        here.tasks.spawn_node(crate::spawns::Vital::Stop, async move { let _ = crate::log::ids(&ids, &to, 0).await; });
                    }
                }
            }
        }
        if lives && !late {
            let role = if reader { "reader" } else if leader { "leader" } else { "follower" };
            here.life.say(&format!("pondra {role} (term {}) serving {dir} on {addr}", cluster.leader().n));
        }
        // No Nagle: a small answer goes out at once, not after the client's delayed ACK (the
        // Postgres, Kafka and Flight ports do the same).
        tr("listening");
        let listener = match lives && !routed {
            // (a host's bound port is served with the node's close as its stop: the next start takes the same socket)
            true => Some(match ports.taken(|b| &b.http)? {
                Some(l) => tls::Doors::serve(l, tls::Door::Http, &here.tasks, crate::auth::Door, here.drain.closing()).await?.for_node(here.clone()),
                None => tls::Doors::bind(&listen, tls::Door::Http, &here.tasks, crate::auth::Door).await?.for_node(here.clone()), // (TLS too: `tls.rs`)
            }),
            false => None,
        };
        // (a folder's server asks each of its nodes for a cancel's connection, `dbserver.rs`: a start's own registry is enough)
        let pg_door = routed.then(|| Arc::new(pg::Door::new(app.clone(), crate::tls::pg(), crate::tls::listening(), pg::cancels_among(&start.clients)))); // (its host hands it the connections: `Node::pg`)
        let flight_door = routed.then(|| flight::door(app.clone())); // (and the Flight calls naming it: `Node::flight`)
        // (likewise its Kafka door, when its server serves Kafka: `Options::database`; a Kafka door's address is the server's)
        let kafka_door = match (routed, &kafka_advertise) {
            (true, Some(a)) => Some(Arc::new(kafka::Door::new(app.clone(), a)?)),
            _ => None,
        };
        if !late {
            node::keep(&app, &start);
        }
        let guest_app = (!lives).then(|| app.clone());
        let work = crate::idle::Work::of(&app);
        // (the HTTP door, a loop the node can't do without: a panic in it aborts, as invariant 178 says; `serving` waits on it.
        // A late node's router asks for its lake to be led first, where a request needs it: `late::before`)
        let router = match late {
            true => server::router(app.clone()).layer(axum::middleware::from_fn_with_state(app, late::before)),
            false => server::router(app),
        };
        let served = listener.map(|listener| {
            let (door, here) = (router.clone(), here.clone());
            let node = here.clone();
            node.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
                // (closing once `drain::close_door` runs: no new connections, each one's answer finished, then the serve ends)
                here.drain.door_open();
                let out = axum::serve(listener, door.into_make_service_with_connect_info::<tls::Peer>()).with_graceful_shutdown(here.drain.closing()).await.map_err(anyhow::Error::from); // (who asks: `console::save_settings`)
                here.drain.door_closed();
                out
            })
        });
        if routed {
            // (its host's routes are its door: open from here, and closed once its stop begins closing it, so the streams
            // that never end by themselves end then, as behind a door of its own: `drain::close_door`. The door's work, as
            // a door of its own's is: `auth::Door`)
            let door = here.clone();
            door.drain.door_open();
            here.tasks.spawn_as(crate::auth::Door, async move {
                door.drain.closing().await;
                door.drain.door_closed();
            });
        }
        Ok(Node { held, served, router, pg: pg_door, flight: flight_door, kafka: kafka_door, owner, guest: guest_app, work, snapshot, leaving })
    }

    /// The node's state (`node_state.rs`): its lifecycle, its drain and its uses.
    fn here(&self) -> &Arc<crate::node_state::NodeState> { self.held.node.get().expect("a started node's state") }

    /// What the node started beside this one is handed (`Handover`, ADR-077 part 2). First this node stops taking connections
    /// (`drain::shut_door`: they wait in the backlog for the new node, and its requests in flight answer). A node that leads
    /// the claimed term also says in its claims that it is coming back (`node::coming_back`): a start beside that fails lets
    /// the term's lock go, and the start in place after it takes the term back. A node that follows is handed the replica
    /// log and the lake but no claim.
    pub(crate) fn handing_over(&self, beside: crate::lifecycle::Beside) -> Handover {
        let here = self.here();
        crate::drain::shut_door(here);
        if let crate::lifecycle::Beside::Lead(_) = beside {
            super::coming_back(&here.claims);
        }
        Handover { beside, claims: here.claims.clone(), replica: self.held.replica.get().cloned(), from: self.held.lake.get().map_or_else(std::sync::Weak::new, Arc::downgrade) }
    }

    /// The node that claimed, once the node beside it leads (`kept::retire`): until its requests and spread parts answered
    /// (`cluster::retire`), and what they left for the history and the audit log is written (`history::hand`).
    pub(crate) async fn retire(&self) {
        crate::cluster::retire(self.here()).await;
        if let Some(lake) = self.held.lake.get() {
            history::end_writers(lake).await;
        }
    }

    /// Drains the node before its stop (`drain::drain`): it stops being ready, turns new requests away, and waits for the
    /// ones in flight and the transactions at work, rolling back the others (ADR-079).
    pub(crate) async fn drain(&self) {
        let at = self.held.lake.get().and_then(|l| crate::temp::sessions(l));
        // (the transactions at work are waited for; the rest are rolled back now: `txn::finishing`)
        crate::drain::drain(self.here(), || at.as_ref().map_or(0, |at| crate::txn::finishing(at))).await;
        // (the transactions' row locks go to their leaders now, as the drain ends: other waits end at once, not at the lease)
        if let Some(at) = &at {
            crate::locks::release_all(at);
        }
    }

    /// Lets the node's requests in flight answer before it is halted to start again in place (`drain::rejoin`; the task
    /// that asked has unwound already), closes its HTTP door (`drain::close_door`: a kept-alive connection to the halted
    /// node is closed or answered by the next one, never 503 from this one), then says again in its claims that it is
    /// coming back (`node::coming_back`).
    pub(crate) async fn rejoining(&self) {
        crate::drain::rejoin(self.here(), 0).await;
        crate::drain::close_door(self.here()).await;
        let _ = self.held.led().await; // (a claim under way is known first: a late node's, which this start then keeps)
        super::coming_back(&self.here().claims);
    }

    /// A second signal while draining: the stop doesn't wait for the door (`Drain::hurry`).
    pub(crate) fn hurry(&self) { self.here().drain.hurry() }

    /// Resolves once nobody has used the node for `secs` and it has nothing left to do (`idle::ended`, `--idle-exit`).
    pub(crate) fn idle(&self, secs: f64) -> impl std::future::Future<Output = ()> + Send + 'static { crate::idle::ended(secs, self.here().clone(), self.work.clone()) }

    /// What it has left to do, for a host that stops idle nodes itself (`dbserver.rs`).
    pub(crate) fn work(&self) -> crate::idle::Work { self.work.clone() }

    /// What the HTTP door serves, for a request made in this process (`library::Opened::ask`).
    pub(crate) fn router(&self) -> axum::Router { self.router.clone() }

    /// The Postgres door its host hands connections to, for a node its host reaches in this process (`Options::database`).
    pub(crate) fn pg(&self) -> Option<Arc<pg::Door>> { self.pg.clone() }

    /// The Flight door its host hands the calls naming this database to, as `pg`.
    pub(crate) fn flight(&self) -> Option<flight::Gate> { self.flight.clone() }
    /// The Kafka door its host hands connections to, for a node its host reaches in this process (`Options::database`).
    pub(crate) fn kafka(&self) -> Option<Arc<kafka::Door>> { self.kafka.clone() }

    /// Until the HTTP door stops. An error ends the program, as it did when `serve` ran the door inline. A guest has
    /// no door: nothing ends this, and the program ends with its statement.
    pub(crate) async fn serving(&mut self) -> anyhow::Result<()> {
        match self.served.as_mut() {
            Some(served) => served.await?,
            None => std::future::pending().await,
        }
    }

    /// One request, made in this process to the node's own router as its owner (`request`), with no port: how a guest
    /// asks its statement, as a library's host asks its node (`library::Opened::ask`).
    pub async fn ask(&self, method: &str, path: &str, body: Vec<u8>) -> anyhow::Result<http::Response<axum::body::Body>> {
        use tower::ServiceExt;
        let req = request(method, path, &[], body, self.owner.as_deref())?;
        let answer = self.router.clone().oneshot(req);
        // (a late node's requests wait for its claim in its router instead: `late::before`)
        let answer = match (self.held.unled.get(), self.held.lake.get()) {
            (Some(unled), Some(lake)) if !unled.lives() => unled.beside(&lake.cat, answer).await,
            _ => answer.await,
        };
        Ok(answer.unwrap_or_else(|never| match never {}))
    }

    /// Ends a guest once its statement is answered: a guest that leads drains the inbox (the writers that couldn't reach
    /// it) and waits for what it committed to be durable, then it stops, on every path, so its term is given back. What
    /// the drain or the wait gave is returned after the stop. A node that lives is only stopped.
    pub async fn finish(mut self) -> anyhow::Result<()> {
        let Some(app) = self.guest.clone() else {
            self.stop().await;
            return Ok(());
        };
        let drained = async {
            // (a writer that took no term is done once its file is in the log, its history's line in it, unless it claimed one after all)
            if self.held.unled.get().is_some() {
                history::end_writers(&app.lake).await;
                let snapshot = futures::future::OptionFuture::from(self.snapshot.take().map(|s| tokio::time::timeout(Duration::from_secs(10), s)));
                futures::join!(app.lake.cat.wait_durable(app.lake.cat.committed()), snapshot);
                if self.held.led().await.is_none() {
                    return Ok(());
                }
            }
            if let Some(seq) = &app.seq {
                history::hurry_writers(&app.lake); // (its statement's line goes in beside the inbox's listing)
                app.lake.cat.answer_staged(false); // (what the inbox's writers are told is in the bucket)
                inbox::drain(&app.lake, seq, &app.lock, false).await?;
                app.lake.cat.wait_durable(app.lake.cat.committed()).await; // (no cap: the answer is printed after this, and a leader's acks are durable already)
                // (what it wrote is durable: a long log is tiered on the way out; one that fails is left to the next)
                if let Err(e) = app.tidy_one_off().await {
                    eprintln!("the log stays untiered for now: {e:#}");
                }
            }
            anyhow::Ok(())
        }
        .await;
        if let Some(at) = crate::temp::sessions(&app.lake) {
            crate::locks::release_all(&at); // (the row locks go to their leaders now, as `drain::drain` ends)
        }
        self.stop().await; // (on every path: an early `?` would leave the term marked, and the next open in this process waiting on it)
        drained
    }

    /// Once drained (`drain.rs`, run by the program first): gives back what the node holds (`Held::stop`).
    /// `start` for a library: what the start takes is given back if it fails.
    pub async fn open(o: Options) -> anyhow::Result<Node> { Node::open_in(o, Arc::new(Held::default())).await }

    /// [`Node::open`] into `held`, which the caller keeps: a start whose future it drops (a library's supervisor told to
    /// restart or close meanwhile) still ends the tasks it started (`Held::abort_tasks`).
    pub(crate) async fn open_in(o: Options, held: Arc<Held>) -> anyhow::Result<Node> {
        match Node::start(o, held.clone()).await {
            Ok(node) => Ok(node),
            Err(e) => {
                held.stop().await;
                if let Some(node) = held.node.get() {
                    node.claims.clear(); // (its claims' locks let go as it stops: `Claims`)
                }
                Err(e)
            }
        }
    }

    /// Stops the node, once the program drained it (`drain.rs`): its log writers write what they
    /// were sent (through the log, so while it still leads), it gives back what it holds
    /// (`Held::stop`), and its state goes with it (its lake's and its own: nothing of it is in a static), so the next node in this process
    /// starts as in a process of its own (ADR-061 §3, invariant 301).
    pub async fn stop(self) {
        if let Some(unled) = self.held.unled.get() {
            unled.end(); // (a claim not begun now is not begun: the writer's last lines go out without one)
        }
        if let Some(lake) = self.held.lake.get() {
            if self.leaving {
                lake.log.leaving.store(true, std::sync::atomic::Ordering::Relaxed); // (its last lines go to the leader as `later`)
            }
            history::end_writers(lake).await;
        }
        self.held.stop().await;
        if let Some(node) = self.held.node.get() {
            node.claims.clear(); // (its claims' locks let go as it stops: `Claims`)
        }
    }
}

/// Waits until a late node has ruled its lake (`Unled::wait_ruled`): the doors that take connections for it wait for that. A node
/// that didn't start late has none, and doesn't wait.
async fn ruling(unled: Option<Arc<crate::unled::Unled>>) {
    if let Some(unled) = unled {
        unled.wait_ruled().await;
    }
}

/// One request for a node's router, as its HTTP door takes it: `method` and `path` (with its query), `headers`, and
/// `body`, made in this process as the owner `owner` (its key, which the owner's files and rights go by), with no port
/// (`library::Opened::ask`, `Node::ask`).
pub(crate) fn request(method: &str, path: &str, headers: &[(String, String)], body: Vec<u8>, owner: Option<&str>) -> anyhow::Result<http::Request<axum::body::Body>> {
    let mut req = http::Request::builder().method(method).uri(path);
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    if let Some(key) = owner {
        req = req.header("x-pondra-owner", key);
    }
    let mut req = req.body(axum::body::Body::from(body))?;
    let from = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
    req.extensions_mut().insert(axum::extract::ConnectInfo(crate::tls::Peer { addr: from, tls: false, signed: false, local: true }));
    Ok(req)
}

/// `--attach name=dir`: read another lake as `name.table`. A node keeps it fresh the way a
/// read-only node does: its leader's commit stream when that answers, and its own catalog view.
/// A leader that keeps its stream from this node (one that asks for a login: this node has the key of its own lake's nodes, not
/// theirs) leaves the view alone, which then reads the lake's log too, as one attached in SQL does.
pub(crate) async fn attach(home: &store::Lake, spec: &str, me: &str, follow: bool) -> anyhow::Result<()> {
    let (name, dir) = spec.split_once('=').ok_or_else(|| anyhow::anyhow!("--attach takes name=dir"))?;
    ddl::database_name(name)?; // (the names the catalog attached keep working; a new `--attach _x=` is refused)
    crate::own_keys::look_at(dir, &home.node.reaches).await;
    let leader = crate::terms::latest(&crate::store::open_store(dir, Some(&home.node.reaches))?.1).await?.map(|t| t.addr).filter(|a| !a.is_empty());
    let live = match (&leader, follow) {
        (Some(a), true) => tokio::time::timeout(Duration::from_secs(2), cluster::stream_of(&home.node, a)).await.is_ok_and(|r| r.is_ok()),
        _ => false,
    };
    let other = ddl::attach(home, name, dir, follow, live).await?;
    if let (true, Some(a)) = (live, leader) {
        let down = Arc::new(std::sync::atomic::AtomicBool::new(false)); // (its own flag: an attached lake's stream says nothing of the home lake's leader)
        cluster::mirror(other.clone(), a, None, me.to_string(), None, down.clone());
        // (its view leaves the lake's log out: what is there alone from before the stream is read now, and what comes while the
        // stream is down, each second)
        other.cat.ahead().await?;
        let other = Arc::downgrade(&other);
        node::every(&home.node, Duration::from_secs(1), move || {
            let other = down.load(std::sync::atomic::Ordering::Relaxed).then(|| other.upgrade()).flatten();
            async move { futures::future::OptionFuture::from(other.as_ref().map(|o| o.cat.ahead())).await.transpose().map(|_| ()) }
        });
    }
    Ok(())
}

/// The program's restart: the same binary runs again with the same arguments, in place (exec) on unix; elsewhere a
/// new process starts and this one leaves. `carried` goes to the new process on top of what this one was given.
pub(crate) fn exec_again(guest: bool, carried: &[(&str, String)]) -> ! {
    crate::memory::leave(); // (what this process made goes first: exec and `process::exit` run no destructor)
    let mut args = std::env::args_os();
    let mut cmd = std::process::Command::new(args.next().expect("argv[0]"));
    // (a guest's rerun keeps its job, so a write it recorded once isn't recorded again by the rerun: `write::job`)
    let mut carry = carried.to_vec();
    if guest && !carried.iter().any(|(k, _)| *k == "PONDRA_JOB") {
        carry.push(("PONDRA_JOB", crate::write::job().to_string()));
        carry.push(("PONDRA_TRIES", (crate::write::tries() + 1).to_string()));
    }
    // (its settings by its environment: an exec keeps this process's input, whose line of settings was taken, so the
    // program run again isn't asked for another, `--settings-stdin`)
    cmd.args(args.filter(|a| a != "--settings-stdin")).envs(crate::env::given()).envs(carry.iter().map(|(k, v)| (k, v)));
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        panic!("restart failed: {}", cmd.exec()); // replaces this process; only returns on failure
    }
    #[cfg(not(unix))]
    if crate::env::is_set("PONDRA_SUPERVISED") {
        std::process::exit(75); // (`pondra server`'s supervisor starts it again: one node, as exec keeps it elsewhere)
    }
    #[cfg(not(unix))]
    match cmd.spawn() {
        // No exec() on Windows: start the replacement, then leave (it binds our address once we're gone).
        Ok(_) => std::process::exit(0),
        Err(e) => panic!("restart failed: {e}"),
    }
}

/// Leads the lake at `dir` in a `pondra lead` process of its own, which answers the lake's inbox and ends
/// (`node::lead_once` says why it is not the node itself). It is handed the node's `values` (`settings::Line`) and the
/// places it reaches (`reaches`).
pub(crate) async fn lead_once(dir: &str, values: &crate::settings::Values, reaches: &crate::reaches::Reaches) -> anyhow::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut cmd = tokio::process::Command::from(crate::env::program(crate::node::exe()?));
    cmd.args(["lead", "--dir", dir]).env_remove("PONDRA_JOB").env_remove("PONDRA_TRIES").stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped());
    let line = crate::settings::Line::of(values).with(crate::reaches::REACH_VAR, reaches.handed()).hand(cmd.as_std_mut()); // (and the keys this node reaches other places with)
    let mut child = cmd.spawn()?;
    let mut input = child.stdin.take().expect("a pipe");
    let _ = input.write_all(line.as_bytes()).await; // (one that ended at once says why on its stderr, below)
    drop(input);
    let out = child.wait_with_output().await?;
    anyhow::ensure!(out.status.success(), "couldn't lead the lake at {dir}: {}", String::from_utf8_lossy(&out.stderr).trim());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two Postgres doors made with one registry share it: a cancel that comes to the second finds the connection the first
    /// registered. After a handover the old node's session is still running, and the new node must find it. A door made with
    /// a registry of its own doesn't.
    #[cfg(unix)]
    #[tokio::test]
    async fn doors_sharing_a_registry_find_each_others_connections() {
        let url = format!("memory://pg-cancels-{}", uuid::Uuid::new_v4().simple());
        let node = crate::node::native(true); // (a guest's: `node::start_app` starts no loops)
        let (alone, marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
        let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
        let app = crate::node::start_app(lake, alone, None, &crate::node::Start::default()).await.unwrap();
        let shared = pg::cancels();
        let a = pg::Door::new(app.clone(), None, crate::tls::listening(), shared.clone());
        let b = pg::Door::new(app.clone(), None, crate::tls::listening(), shared.clone());
        assert!(Arc::ptr_eq(&a.cancels, &b.cancels), "one registry");
        let apart = pg::Door::new(app.clone(), None, crate::tls::listening(), pg::cancels());
        let one = Wire::enter(Arc::new(a), Arc::new(marks), "u").await;
        assert!(b.cancels.cancel(one.pid(), &one.key[4..]), "the second door finds the first's connection");
        assert!(!b.cancels.cancel(one.pid(), b"not its key"), "by its own key alone");
        assert!(!apart.cancels.cancel(one.pid(), &one.key[4..]), "a registry of its own finds nothing");
        one.close();
    }

    /// A connection to the Postgres door of a lake of its own, spoken to in the protocol's own messages, as a driver sends them.
    #[cfg(unix)]
    struct Wire {
        socket: tokio::net::UnixStream,
        key: Vec<u8>, // (its BackendKeyData's, which a cancel request names it by)
        door: Arc<pg::Door>,
        marks: Arc<tokio::task::JoinHandle<()>>,
    }

    /// A message: its kind and its body.
    #[cfg(unix)]
    type Message = (char, Vec<u8>);

    /// The kind of what comes last from a connection: its end.
    #[cfg(unix)]
    const END: char = '\0';

    #[cfg(unix)]
    impl Wire {
        async fn open() -> Wire { Wire::on(crate::node::native(true)).await }

        /// `open`, its node starting with these settings of its own.
        async fn with(settings: &[(&'static str, &str)]) -> Wire {
            Wire::on(crate::node::native_with(true, crate::settings::Values::of(settings), None, &Default::default())).await
        }

        async fn on(node: Arc<crate::node_state::NodeState>) -> Wire {
            let url = format!("memory://pg-wire-{}", uuid::Uuid::new_v4().simple());
            let (alone, marks) = crate::members::Alone::lead(&crate::memory_lake::store(&url), node.at(&url)).await.unwrap();
            let lake = crate::store::Lake::open(&url, true, false, node).await.unwrap();
            let app = crate::node::start_app(lake, alone, None, &crate::node::Start::default()).await.unwrap();
            let door = pg::Door::new(app, None, crate::tls::listening(), pg::cancels());
            Wire::enter(Arc::new(door), Arc::new(marks), "u").await
        }

        /// A connection to `door` as `user`: signed in on an open lake, else asked who it is.
        async fn enter(door: Arc<pg::Door>, marks: Arc<tokio::task::JoinHandle<()>>, user: &str) -> Wire {
            let mut wire = Wire::knock(door, marks, &[&b"\0\x03\0\0user\0"[..], user.as_bytes(), b"\0database\0lake\0\0"].concat()).await;
            loop {
                match wire.next().await {
                    ('K', key) => wire.key = key,
                    ('R', asked) if asked != [0u8; 4] => return wire,
                    ('Z', _) => return wire,
                    (END, _) => panic!("{user} was let go"),
                    _ => {}
                }
            }
        }

        /// A connection to `door` whose first message is `first`, the one that has no kind.
        async fn knock(door: Arc<pg::Door>, marks: Arc<tokio::task::JoinHandle<()>>, first: &[u8]) -> Wire {
            use tokio::io::AsyncWriteExt;
            let (mut socket, theirs) = tokio::net::UnixStream::pair().unwrap();
            door.take_passed(theirs, ("127.0.0.1:1".parse().unwrap(), false));
            socket.write_all(&[&(first.len() as u32 + 4).to_be_bytes(), first].concat()).await.unwrap();
            Wire { socket, key: vec![], door, marks }
        }

        /// Another connection to the same door.
        async fn beside(&self, user: &str) -> Wire { Wire::enter(self.door.clone(), self.marks.clone(), user).await }

        /// Its number, as its BackendKeyData said it.
        fn pid(&self) -> i32 { i32::from_be_bytes(self.key[..4].try_into().unwrap()) }

        /// Asks the door to stop what this connection runs, as psql's Ctrl-C does: on a connection of its own, by this one's
        /// key. The door has passed it on once that connection ends.
        async fn cancel(&self) {
            let mut asks = Wire::knock(self.door.clone(), self.marks.clone(), &[&80_877_102u32.to_be_bytes()[..], &self.key].concat()).await;
            assert_eq!(asks.heard(END).await, "end");
        }

        fn close(self) {
            self.marks.abort();
            crate::memory_lake::forget_memory(&self.door.lake().url);
        }

        /// The next message, or the connection's end. (Neither in 10 s: a client left waiting fails its test, and doesn't hang it.)
        async fn next(&mut self) -> Message {
            use tokio::io::AsyncReadExt;
            let read = async {
                let Ok(kind) = self.socket.read_u8().await else { return (END, vec![]) };
                let mut body = vec![0; self.socket.read_u32().await.unwrap() as usize - 4];
                self.socket.read_exact(&mut body).await.unwrap();
                (kind as char, body)
            };
            tokio::time::timeout(Duration::from_secs(10), read).await.expect("the door says something")
        }

        /// What came back, up to the first message of the kind `last` and with it, or to the connection's end.
        async fn until(&mut self, last: char) -> Vec<Message> {
            let mut out = vec![];
            loop {
                out.push(self.next().await);
                if out.last().is_some_and(|(kind, _)| [last, END].contains(kind)) {
                    return out;
                }
            }
        }

        /// `until`, as a line (`line`).
        async fn heard(&mut self, last: char) -> String { line(&self.until(last).await) }

        /// What came back, up to and without its ReadyForQuery.
        async fn answer(&mut self) -> Vec<Message> {
            let mut out = self.until('Z').await;
            assert_eq!(out.pop().map(|(kind, _)| kind), Some('Z'), "the connection ended: {}", line(&out));
            out
        }

        /// Sends `messages` at once, and reads nothing. (A door that ended the connection takes no more: what it said is read still.)
        async fn send(&mut self, messages: &[Message]) {
            use tokio::io::AsyncWriteExt;
            let sent: Vec<u8> = messages.iter().flat_map(|(kind, body)| [&[*kind as u8][..], &(body.len() as u32 + 4).to_be_bytes(), body].concat()).collect();
            let _ = self.socket.write_all(&sent).await;
        }

        async fn ask(&mut self, messages: &[Message]) -> Vec<Message> {
            self.send(messages).await;
            self.answer().await
        }

        /// Each of `table`: what is sent at once, and the line that answers it, to its ReadyForQuery. After the last, the
        /// connection answers a query alone: nothing is left unsaid, and no transaction open.
        async fn holds<const N: usize>(&mut self, table: [(Vec<Message>, &str); N]) {
            for (sent, answered) in table.into_iter().chain([(vec![query("SELECT 42")], "T, D 42, C SELECT 1, Z I")]) {
                self.send(&sent).await;
                let sent: Vec<String> = sent.iter().map(|(kind, body)| format!("{kind} {}", String::from_utf8_lossy(body))).collect();
                assert_eq!(self.heard('Z').await, answered, "{sent:?}");
            }
        }

        /// `sql` as a simple query: its rows' first column, as text.
        async fn sql(&mut self, sql: &str) -> Vec<String> {
            let said = self.ask(&[query(sql)]).await;
            assert_eq!(refused(&said), None, "{sql}");
            said.iter().filter(|(kind, _)| *kind == 'D').map(|(_, body)| String::from_utf8(cells(body)[0].clone().unwrap_or_default()).unwrap()).collect()
        }

        /// What a Describe says of `sql` prepared as `name`, its parameters' types given so: theirs and its columns', by name,
        /// a statement that answers no rows (NoData) said so.
        async fn described(&mut self, name: &str, sql: &str, given: &[u32]) -> (Vec<String>, Vec<String>) {
            let said = self.ask(&[parse(name, sql, given), ('D', [&b"S"[..], name.as_bytes(), b"\0"].concat()), ('S', vec![])]).await;
            assert_eq!(refused(&said), None, "{sql}");
            let [_, ('t', params), columns] = &said[..] else { panic!("{sql}: {said:?}") };
            (params[2..].chunks(4).map(named).collect(), columns_of(columns))
        }

        /// How many of the catalog's records its node has read: a plan looks up each table it names there, so one plan more is seen.
        fn looked_up(&self) -> u64 { self.door.lake().node.metrics.catalog_reads.load(std::sync::atomic::Ordering::Relaxed) }

        /// Binds `values` to the statement prepared as `name`, all in the format `sent`, and runs it with no Describe
        /// between: its rows, in the format `asked`, or its error's code.
        async fn run(&mut self, name: &str, sent: u16, values: &[Option<&[u8]>], asked: u16) -> Result<Vec<Vec<Option<Vec<u8>>>>, String> {
            let said = self.ask(&[bound(name, sent, values, asked), ('E', b"\0\0\0\0\0".to_vec()), ('S', vec![])]).await;
            match refused(&said) {
                Some(code) => Err(code),
                None => Ok(said.iter().filter(|(kind, _)| *kind == 'D').map(|(_, body)| cells(body)).collect()),
            }
        }

        /// Binds texts to the statement prepared as `name`, asks what that portal answers and runs it, as pgjdbc and pgx do: its
        /// columns' types, and its rows' first column, or its error's code.
        async fn portal(&mut self, name: &str, values: &[Option<&str>]) -> (Vec<String>, Result<Vec<String>, String>) {
            let values: Vec<Option<&[u8]>> = values.iter().map(|v| v.map(str::as_bytes)).collect();
            let said = self.ask(&[bound(name, 0, &values, 0), ('D', b"P\0".to_vec()), execute("", 0), SYNC]).await;
            let columns = said.iter().find(|(kind, _)| ['T', 'n'].contains(kind)).map_or(vec![], columns_of);
            let rows = said.iter().filter(|(kind, _)| *kind == 'D').map(|(_, body)| String::from_utf8(cells(body)[0].clone().unwrap_or_default()).unwrap()).collect();
            (columns, refused(&said).map_or(Ok(rows), Err))
        }

        /// `sql` prepared with no type given, bound texts and run, no Describe anywhere: its rows' first column.
        async fn untyped(&mut self, sql: &str, values: &[&str]) -> Result<Vec<String>, String> {
            assert_eq!(refused(&self.ask(&[parse("", sql, &[]), ('S', vec![])]).await), None, "{sql}");
            let values: Vec<Option<&[u8]>> = values.iter().map(|v| Some(v.as_bytes())).collect();
            Ok(self.run("", 0, &values, 0).await?.into_iter().map(|row| String::from_utf8(row[0].clone().unwrap_or_default()).unwrap()).collect())
        }
    }

    #[cfg(unix)]
    fn parse(name: &str, sql: &str, given: &[u32]) -> Message {
        let given = [(given.len() as u16).to_be_bytes().to_vec(), given.iter().flat_map(|t| t.to_be_bytes()).collect()].concat();
        ('P', [name.as_bytes(), b"\0", sql.as_bytes(), b"\0", &given].concat())
    }

    /// A Bind of `values` to the statement `name`, all in the format `sent`, its rows asked in the format `asked`.
    #[cfg(unix)]
    fn bound(name: &str, sent: u16, values: &[Option<&[u8]>], asked: u16) -> Message {
        let mut bind = [&b"\0"[..], name.as_bytes(), b"\0", &1u16.to_be_bytes()[..], &sent.to_be_bytes(), &(values.len() as u16).to_be_bytes()].concat();
        for v in values {
            bind.extend(v.map_or(-1, |v| v.len() as i32).to_be_bytes());
            bind.extend(v.unwrap_or_default());
        }
        bind.extend([1u16.to_be_bytes(), asked.to_be_bytes()].concat());
        ('B', bind)
    }

    /// A type's name, by its oid as a message has it.
    #[cfg(unix)]
    fn named(oid: &[u8]) -> String {
        let oid = u32::from_be_bytes(oid.try_into().unwrap());
        postgres_types::Type::from_oid(oid).map_or(oid.to_string(), |t| t.name().to_string())
    }

    /// The types of a RowDescription's columns, by name; a NoData said so.
    #[cfg(unix)]
    fn columns_of(said: &Message) -> Vec<String> {
        let ('T', body) = said else {
            assert_eq!(said.0, 'n', "{said:?}");
            return vec!["no data".to_string()];
        };
        let mut rest = &body[2..];
        let mut types = vec![];
        while !rest.is_empty() {
            let name = rest.iter().position(|b| *b == 0).unwrap() + 1; // (then its table's oid and its place there)
            types.push(named(&rest[name + 6..name + 10]));
            rest = &rest[name + 18..];
        }
        types
    }

    #[cfg(unix)]
    fn query(sql: &str) -> Message { ('Q', [sql.as_bytes(), b"\0"].concat()) }

    /// A Bind of the statement `name`, which takes no values, as `portal`.
    #[cfg(unix)]
    fn bind(portal: &str, name: &str) -> Message { ('B', [portal.as_bytes(), b"\0", name.as_bytes(), &[0; 7]].concat()) }

    /// An Execute of `portal`, for at most `rows` rows (0: all of them).
    #[cfg(unix)]
    fn execute(portal: &str, rows: i32) -> Message { ('E', [portal.as_bytes(), b"\0", &rows.to_be_bytes()].concat()) }

    /// A COPY's rows.
    #[cfg(unix)]
    fn data(rows: &str) -> Message { ('d', rows.as_bytes().to_vec()) }

    /// A COPY's client gives it up, saying why.
    #[cfg(unix)]
    fn fail(why: &str) -> Message { ('f', [why.as_bytes(), b"\0"].concat()) }

    /// A COPY's rows are all sent.
    #[cfg(unix)]
    const DONE: Message = ('c', Vec::new());
    #[cfg(unix)]
    const SYNC: Message = ('S', Vec::new());
    #[cfg(unix)]
    const FLUSH: Message = ('H', Vec::new());

    /// `said` as one line: `C COPY 2` a statement's tag, `D 1` a row by its first value, `Z T` a ReadyForQuery and its status,
    /// `E 22P02` an error's code, `FATAL 08P01` one that ends the connection, `end` that end, and another message by its kind
    /// (`G`: a COPY waits for its rows). A COPY's rows on their way out are one `d`, however many messages hold them. A
    /// notice and a setting's value, which may come at any time, are left out.
    #[cfg(unix)]
    fn line(said: &[Message]) -> String {
        let mut out: Vec<String> = vec![];
        for (kind, body) in said {
            let text = |b: &[u8]| String::from_utf8_lossy(b).trim_end_matches('\0').to_string();
            let one = match *kind {
                'N' | 'S' => continue,
                'd' if out.last().is_some_and(|before| before == "d") => continue,
                'C' | 'Z' => format!("{kind} {}", text(body)),
                'D' => format!("D {}", text(&cells(body)[0].clone().unwrap_or_default())),
                'E' => format!("{} {}", if field(body, "S") == "FATAL" { "FATAL" } else { "E" }, field(body, "C")),
                END => "end".to_string(),
                kind => kind.to_string(),
            };
            out.push(one);
        }
        out.join(", ")
    }

    /// An error's field: `C` its code, `M` its words, `S` how grave it is.
    #[cfg(unix)]
    fn field(error: &[u8], name: &str) -> String {
        let field = error.split(|b| *b == 0).find_map(|field| field.strip_prefix(name.as_bytes()));
        String::from_utf8(field.unwrap_or_default().to_vec()).unwrap()
    }

    /// The code of the error among `said`, if there is one.
    #[cfg(unix)]
    fn refused(said: &[Message]) -> Option<String> { said.iter().find(|(kind, _)| *kind == 'E').map(|(_, error)| field(error, "C")) }

    /// A DataRow's values.
    #[cfg(unix)]
    fn cells(body: &[u8]) -> Vec<Option<Vec<u8>>> {
        let mut rest = &body[2..];
        let mut out = vec![];
        while let Some((len, after)) = rest.split_first_chunk::<4>() {
            let len = usize::try_from(i32::from_be_bytes(*len)).ok();
            let (cell, after) = after.split_at(len.unwrap_or(0));
            out.push(len.map(|_| cell.to_vec()));
            rest = after;
        }
        out
    }

    /// The tables the tests below describe and run over.
    #[cfg(unix)]
    const TABLES: [&str; 2] = [
        "CREATE TABLE p (i INT PRIMARY KEY, b BIGINT, si SMALLINT, s TEXT, n NUMERIC(10, 2), d DATE, t TIMESTAMP, iv INTERVAL, u UUID, j JSONB, y BYTEA, bo BOOLEAN, tags TEXT[], ia INT[], f DOUBLE PRECISION)",
        "CREATE TABLE q (i INT, s TEXT, x INT)",
    ];

    /// A Describe says each parameter's type as Postgres 16 says it (each line here is its answer), by where the parameter
    /// stands, in a write as in a query; and that a statement that answers no rows has none (NoData), parameters or not.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_describe_says_a_parameters_type_as_postgres_does() {
        let mut wire = Wire::open().await;
        for table in TABLES {
            wire.sql(table).await;
        }
        for (sql, params, columns) in [
            ("INSERT INTO q (i, s, x) VALUES ($1, $2, $3)", "int4 text int4", "no data"),
            ("INSERT INTO q (x, s) VALUES ($1, $2), ($3, $4) RETURNING i, s", "int4 text int4 text", "int4 text"),
            ("INSERT INTO q (x, s) SELECT $1, $2", "int4 text", "no data"),
            ("INSERT INTO p (i, j, u, tags, y) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (i) DO UPDATE SET b = $6, d = EXCLUDED.d", "int4 jsonb uuid _text bytea int8", "no data"),
            ("UPDATE p SET b = $1, u = $2, j = $3 WHERE i = $4 RETURNING n", "int8 uuid jsonb int4", "numeric"),
            ("UPDATE p SET b = $1 FROM q WHERE p.i = q.i AND q.s = $2", "int8 text", "no data"),
            ("DELETE FROM p USING q WHERE p.i = q.i AND q.x = $1", "int4", "no data"),
            ("DELETE FROM q WHERE i = ANY($1) RETURNING s", "_int4", "text"),
            ("SELECT i FROM p LIMIT $1 OFFSET $2", "int8 int8", "int4"),
            ("SELECT i FROM p WHERE i = ANY($1) AND u = ANY($2) AND s <> ALL($3)", "_int4 _uuid _text", "int4"),
            ("SELECT i FROM p WHERE $1 = ANY(ia)", "int4", "int4"),
            ("SELECT i FROM p WHERE j @> $1 AND tags @> $2 AND j ? $3 AND j ?| $4", "jsonb _text text _text", "int4"),
            ("SELECT i FROM p WHERE (i, s) = ($1, $2) AND d BETWEEN $3 AND $4 AND NOT $5", "int4 text date date bool", "int4"),
            ("SELECT coalesce(i, $1), CASE WHEN $2 THEN s ELSE $3 END, round(n, $4), left(s, $5) FROM p", "int4 bool text int4 int4", "int4 text numeric text"),
            ("SELECT t + $1, iv * $2 FROM p", "interval float8", "timestamp interval"),
            ("SELECT i + $1, si * $2 FROM p WHERE b > $3 + 1", "int4 int2 int4", "int4 int2"),
            ("SELECT $1, $2::int[]", "text _int4", "text _int4"),
            // (of two places, the first that types it, in the order Postgres reads them: FROM, the items, WHERE, ORDER BY)
            ("SELECT i FROM p WHERE b >= $1 AND b < $1 + 100", "int8", "int4"),
            ("SELECT i FROM p WHERE n >= $1 AND n < $1 + 10", "numeric", "int4"),
            ("SELECT i FROM p WHERE d BETWEEN $1 AND $1 + 6", "date", "int4"),
            ("SELECT i FROM p WHERE f >= $1 AND f < $1 + 1", "float8", "int4"),
            ("SELECT i FROM p WHERE t >= $1 AND t < $1 + interval '1 day'", "timestamp", "int4"),
            ("SELECT i FROM p WHERE t BETWEEN $1 AND $1 + interval '7 days'", "timestamp", "int4"),
            ("SELECT i FROM p WHERE iv >= $1 AND iv < $1 * 2", "interval", "int4"),
            ("SELECT i FROM p WHERE b < $1 + 100 AND b >= $1", "int4", "int4"),
            ("SELECT i FROM p WHERE b >= $1 AND b < $1 + $2", "int8 int8", "int4"),
            ("SELECT i FROM p WHERE t >= $1 AND t < $1 + $2", "timestamp interval", "int4"),
            ("SELECT * FROM (SELECT i FROM p WHERE b = $1) z WHERE i = $1", "int8", "int4"),
            ("SELECT i + $1 FROM p WHERE b = $1", "int4", "int4"),
            ("SELECT i FROM p WHERE b = $1 ORDER BY i + $1", "int8", "int4"),
            ("SELECT i FROM p WHERE b = $1 OR $1::int IS NULL", "int8", "int4"),
            ("SELECT i FROM p WHERE $1::int IS NULL OR b = $1", "int4", "int4"),
            ("SELECT d + $1::interval FROM p", "interval", "timestamp"),
            // (a WITH that writes, each part's by the parts before it)
            ("WITH a AS (INSERT INTO q (i) VALUES ($1) RETURNING i) SELECT i + $2 FROM a", "int4 int4", "int4"),
            ("WITH a AS (UPDATE p SET b = $1 RETURNING i, b) SELECT b FROM a WHERE i = $2", "int8 int4", "int8"),
            ("WITH n AS (SELECT i FROM p WHERE b = $1), a AS (DELETE FROM q USING n WHERE q.i = n.i RETURNING q.s) SELECT s FROM a WHERE s = $2", "int8 text", "text"),
            ("WITH a AS (INSERT INTO q (i) VALUES ($1) RETURNING i) INSERT INTO p (i, b) SELECT i, $2 FROM a", "int4 int8", "no data"),
            ("WITH a AS (DELETE FROM q RETURNING i) UPDATE p SET n = $1 FROM a WHERE p.i = a.i", "numeric", "no data"),
        ] {
            let split = |s: &str| if s == "no data" { vec![s.to_string()] } else { s.split(' ').map(String::from).collect() };
            assert_eq!(wire.described("", sql, &[]).await, (split(params), split(columns)), "{sql}");
        }
        // (a type the client gives at its Parse is said as given, and an item of it is answered as it: pgjdbc refuses another)
        let (varchar, int4, int8) = (1043, 23, 20);
        assert_eq!(wire.described("", "INSERT INTO q (s, i) VALUES ($1, $2)", &[varchar]).await.0, ["varchar", "int4"]);
        assert_eq!(wire.described("", "SELECT i FROM p WHERE i = $1", &[int8]).await.0, ["int8"]);
        for sql in ["SELECT $1", "VALUES ($1)", "UPDATE q SET x = x RETURNING x + $1", "SELECT max($1)", "SELECT min($1) FROM q", "SELECT $1::int4", "SELECT max($1) OVER ()"] {
            assert_eq!(wire.described("", sql, &[int4]).await, (vec!["int4".to_string()], vec!["int4".to_string()]), "{sql}");
        }
        wire.close();
    }

    /// A value whose type its client left to the statement is read as the type it has there: a text as that type's text, a
    /// binary one as that type's bytes, never as a text (a bytea's `\x4142` stays those six bytes).
    #[cfg(unix)]
    #[tokio::test]
    async fn an_untyped_value_is_read_as_the_type_it_has_in_its_statement() {
        let mut wire = Wire::open().await;
        for table in TABLES {
            wire.sql(table).await;
        }
        wire.sql("INSERT INTO p (i, s, tags, j) VALUES (1, 'a', ARRAY['x', 'y'], '{\"k\": 1}'), (2, 'b', ARRAY['y'], '{\"m\": 2}'), (3, 'c', NULL, NULL)").await;
        wire.sql("UPDATE p SET b = 5000000050, t = '2024-01-01 10:00:00' WHERE i = 2").await;
        for (sql, values, rows) in [
            ("SELECT i FROM p ORDER BY i LIMIT $1 OFFSET $2", &["1", "1"][..], &["2"][..]),
            ("SELECT i FROM p WHERE i = ANY($1) ORDER BY i", &["{1,3}"], &["1", "3"]),
            ("SELECT i FROM p WHERE s = ANY($1) ORDER BY i", &["{a,b}"], &["1", "2"]),
            ("SELECT i FROM p WHERE s = ANY($1)", &["{}"], &[]),
            ("SELECT i FROM p WHERE tags @> $1", &["{x}"], &["1"]),
            ("SELECT i FROM p WHERE j ? $1", &["m"], &["2"]),
            ("DELETE FROM p WHERE i = ANY($1) RETURNING s", &["{3}"], &["c"]),
            ("SELECT i FROM p WHERE b >= $1 AND b < $1 + 100", &["5000000000"], &["2"]),
            ("SELECT i FROM p WHERE t >= $1 AND t < $1 + interval '1 day'", &["2024-01-01"], &["2"]),
            ("INSERT INTO p (i, tags, ia) VALUES (9, $1, $2) RETURNING tags", &["{a,\"b,c\",NULL}", "{1,2}"], &["{a,\"b,c\",NULL}"]),
        ] {
            assert_eq!(wire.untyped(sql, values).await, Ok(rows.iter().map(ToString::to_string).collect()), "{sql}");
        }
        // (a list the client typed itself, in a row, in either format)
        wire.ask(&[parse("ia", "INSERT INTO p (i, ia) VALUES ($1, $2) RETURNING ia", &[23, 1007]), SYNC]).await;
        assert_eq!(wire.portal("ia", &[Some("10"), Some("{1,NULL}")]).await, (vec!["_int4".to_string()], Ok(vec!["{1,NULL}".to_string()])));
        let seven = [1i32, 0, 23, 1, 1, 4, 7].map(i32::to_be_bytes).concat();
        assert_eq!(wire.run("ia", 1, &[Some(&11i32.to_be_bytes()), Some(&seven)], 0).await, Ok(vec![vec![Some(b"{7}".to_vec())]]));
        wire.ask(&[parse("y", "INSERT INTO p (i, y) VALUES ($1, $2)", &[]), ('S', vec![])]).await;
        for (i, bytes) in [(4u32, &br"\x4142"[..]), (5, b"\0\xff")] {
            assert_eq!(wire.run("y", 1, &[Some(&i.to_be_bytes()), Some(bytes)], 0).await, Ok(vec![]));
            wire.ask(&[parse("r", "SELECT y FROM p WHERE i = $1", &[23]), ('S', vec![])]).await;
            assert_eq!(wire.run("r", 1, &[Some(&i.to_be_bytes())], 1).await, Ok(vec![vec![Some(bytes.to_vec())]]));
            wire.ask(&[('C', b"Sr\0".to_vec()), ('S', vec![])]).await;
        }
        wire.close();
    }

    /// A prepared statement's rows go as its Describe told them, though the engine works its integers out as bigints: four
    /// bytes for an int4, and a value past one refused (22003), as Postgres refuses it. One whose table's column has
    /// another type since is refused (0A000) until it is described again, never sent as the type told; a RETURNING before
    /// it writes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_prepared_statements_rows_go_as_it_was_described() {
        let mut wire = Wire::open().await;
        wire.sql(TABLES[1]).await;
        wire.sql("INSERT INTO q (i, x) VALUES (7, 1)").await;
        assert_eq!(wire.described("sum", "SELECT i + $1 FROM q", &[]).await.1, ["int4"]);
        assert_eq!(wire.run("sum", 0, &[Some(b"3")], 1).await, Ok(vec![vec![Some(10i32.to_be_bytes().to_vec())]]));
        assert_eq!(wire.run("sum", 0, &[Some(b"2147483647")], 1).await, Err("22003".to_string()));
        wire.described("read", "SELECT i FROM q", &[]).await;
        wire.described("write", "INSERT INTO q (x) VALUES ($1) RETURNING i", &[]).await;
        assert_eq!(wire.run("read", 0, &[], 1).await, Ok(vec![vec![Some(7i32.to_be_bytes().to_vec())]]));
        assert_eq!(wire.described("half", "INSERT INTO q (x) VALUES ($1) RETURNING x / $2", &[]).await, (vec!["int4".to_string(); 2], vec!["int4".to_string()]));
        assert_eq!(wire.run("half", 0, &[Some(b"9"), Some(b"2")], 1).await, Ok(vec![vec![Some(4i32.to_be_bytes().to_vec())]]), "a write's too");
        for sql in ["DROP TABLE q", "CREATE TABLE q (i TEXT, s TEXT, x INT)", "INSERT INTO q (i, x) VALUES ('abcd', 1)"] {
            wire.sql(sql).await;
        }
        for _ in 0..2 {
            assert_eq!(wire.run("read", 0, &[], 1).await, Err("0A000".to_string()));
            assert_eq!(wire.run("write", 0, &[Some(b"2")], 1).await, Err("0A000".to_string()));
        }
        assert_eq!(wire.sql("SELECT count(*) FROM q").await, ["1"], "the refused write wrote nothing");
        assert_eq!(wire.described("again", "SELECT i FROM q", &[]).await.1, ["text"]);
        assert_eq!(wire.run("again", 0, &[], 1).await, Ok(vec![vec![Some(b"abcd".to_vec())]]));
        wire.close();
    }

    /// What a run's values alone make of a column is no change of the statement's columns, by a portal's Describe as by the
    /// statement's: a numeric is one whatever its digits, a list of floats one of floats, a date moved by whole days a
    /// timestamp as by hours, and a whole number a write's RETURNING works out an int4.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_values_digits_change_no_column() {
        let mut wire = Wire::open().await;
        for table in TABLES {
            wire.sql(table).await;
        }
        wire.sql("INSERT INTO p (i, d, f) VALUES (1, '2024-01-01', 2.5)").await;
        wire.sql("INSERT INTO q (x) VALUES (1)").await;
        let (int4, numeric, floats, numerics) = (23, 1700, 1022, 1231);
        let runs: [(&str, &[u32], &str, &[(&str, &str)]); 7] = [
            ("SELECT $1", &[numeric], "numeric", &[("1.5", "1.5"), ("100", "100")]),
            ("VALUES ($1)", &[numeric], "numeric", &[("1.5", "1.5"), ("100", "100")]),
            ("UPDATE q SET x = x RETURNING x + $1", &[numeric], "numeric", &[("1.5", "2.5"), ("100", "101")]),
            ("SELECT i FROM p WHERE f = ANY($1)", &[floats], "int4", &[("{2.5,3}", "1"), ("{3}", "")]),
            ("SELECT d + $1::interval FROM p", &[], "timestamp", &[("1 day", "2024-01-02 00:00:00"), ("1 hour", "2024-01-01 01:00:00")]),
            ("UPDATE p SET s = 'x' RETURNING d + $1::interval", &[], "timestamp", &[("1 day", "2024-01-02 00:00:00"), ("1 hour", "2024-01-01 01:00:00")]),
            ("INSERT INTO q (x) VALUES (9) RETURNING x / $1", &[int4], "int4", &[("2", "4"), ("3", "3")]),
        ];
        for (sql, given, column, values) in runs {
            let rows = |row: &str| -> Result<Vec<String>, String> { Ok(if row.is_empty() { vec![] } else { vec![row.to_string()] }) };
            for first in [0, 1] {
                wire.ask(&[parse("", sql, given), SYNC]).await; // (described by its first portal, with either value)
                for (value, row) in [values[first], values[1 - first]] {
                    assert_eq!(wire.portal("", &[Some(value)]).await, (vec![column.to_string()], rows(row)), "{sql} {value}, the portal's");
                }
            }
            assert_eq!(wire.described("", sql, given).await.1, [column], "{sql}");
            for &(value, row) in values {
                let ran: Result<Vec<String>, String> = wire.run("", 0, &[Some(value.as_bytes())], 0).await.map(|rows| rows.into_iter().map(|row| String::from_utf8(row[0].clone().unwrap()).unwrap()).collect());
                assert_eq!(ran, rows(row), "{sql} {value}, the statement's");
            }
        }
        for given in [floats, numerics] {
            wire.ask(&[parse("", "SELECT $1", &[given]), SYNC]).await;
            let (whole, ran) = wire.portal("", &[Some("{1,2}")]).await;
            assert!(ran.is_ok() && whole != ["_int8"], "{given}: {whole:?} {ran:?}");
            assert_eq!(wire.run("", 0, &[Some(b"{1.5,2}")], 0).await.map(|rows| rows.len()), Ok(1), "{given}, a fraction after whole ones");
            assert_eq!(wire.described("", "SELECT $1", &[given]).await.1, whole);
        }
        wire.close();
    }

    /// Nor does a NULL: what is worked out of a parameter has the parameter's type, in a write's RETURNING, in a WITH that writes
    /// and in a query, so a NULL's run is refused in none of them, and a portal's Describe with a NULL says the same columns.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_null_changes_no_column() {
        let mut wire = Wire::open().await;
        for table in TABLES {
            wire.sql(table).await;
        }
        for (i, (sql, column)) in [
            ("INSERT INTO p (i, f) VALUES ($1, $2) RETURNING i, $2 * 2", "float8"),
            ("INSERT INTO p (i, t) VALUES ($1, $2) RETURNING i, $2 + interval '1 day'", "timestamp"),
            ("WITH a AS (INSERT INTO p (i, f) VALUES ($1, $2) RETURNING i) SELECT i, $2 * 2 FROM a", "float8"),
        ].into_iter().enumerate() {
            let key = i.to_string();
            assert_eq!(wire.described("", sql, &[]).await.1, ["int4", column], "{sql}");
            assert_eq!(wire.run("", 0, &[Some(key.as_bytes()), None], 0).await, Ok(vec![vec![Some(key.clone().into_bytes()), None]]), "{sql}");
        }
        assert_eq!(wire.sql("SELECT i FROM p ORDER BY i").await, ["0", "1", "2"]);
        let (float8, timestamp, timestamptz, interval) = (701, 1114, 1184, 1186);
        for (sql, given, column) in [
            ("SELECT $1 * 2", float8, "float8"),
            ("SELECT $1 + interval '1 day'", timestamptz, "timestamptz"),
            ("SELECT date_trunc('day', $1)", timestamp, "timestamp"),
            ("SELECT DATE '2024-01-01' + $1", interval, "timestamp"),
        ] {
            assert_eq!(wire.described("", sql, &[given]).await.1, [column], "{sql}");
            assert_eq!(wire.run("", 0, &[None], 0).await, Ok(vec![vec![None]]), "{sql}");
            wire.ask(&[parse("", sql, &[given]), SYNC]).await;
            assert_eq!(wire.portal("", &[None]).await, (vec![column.to_string()], Ok(vec![String::new()])), "{sql}, the portal's");
        }
        wire.close();
    }

    /// An address given as an inet is one where it is itself an answer's column, in a query and in a write's RETURNING, a NULL
    /// too: told a text, its bytes could not be sent as one.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_inet_answered_is_told_an_inet() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE hosts (id INT, ip INET)").await;
        let (int4, inet, address) = (23, 869, Some(b"10.0.0.1".to_vec()));
        assert_eq!(wire.described("one", "SELECT $1", &[inet]).await, (vec!["inet".to_string()], vec!["inet".to_string()]));
        assert_eq!(wire.run("one", 0, &[Some(b"10.0.0.1")], 0).await, Ok(vec![vec![address.clone()]]));
        assert_eq!(wire.run("one", 0, &[Some(b"10.0.0.1")], 1).await, Ok(vec![vec![Some(vec![2, 32, 0, 4, 10, 0, 0, 1])]]), "as `inet_send` has it");
        assert_eq!(wire.run("one", 0, &[None], 0).await, Ok(vec![vec![None]]));
        assert_eq!(wire.described("new", "INSERT INTO hosts (id, ip) VALUES ($1, $2) RETURNING id, $2", &[int4, inet]).await.1, ["int4", "inet"]);
        assert_eq!(wire.run("new", 0, &[Some(b"1"), Some(b"10.0.0.1")], 0).await, Ok(vec![vec![Some(b"1".to_vec()), address]]));
        assert_eq!(wire.run("new", 0, &[Some(b"2"), None], 0).await, Ok(vec![vec![Some(b"2".to_vec()), None]]));
        assert_eq!(wire.sql("SELECT ip FROM hosts ORDER BY id").await, ["10.0.0.1", ""]);
        wire.close();
    }

    /// The rows made of a list have its items' type, in a select's items and in a FROM, of a list of numerics too: a WITH that
    /// writes, told so, runs, though its run reads whole numbers as bigints. A NULL list makes none.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_list_unnested_answers_its_items_type() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE w (a NUMERIC(10, 0))").await;
        for ids in ["SELECT unnest($1) AS id", "SELECT id FROM unnest($1) AS u (id)"] {
            let sql = format!("WITH ids AS ({ids}), a AS (INSERT INTO w SELECT id FROM ids) SELECT id FROM ids ORDER BY id");
            for (list, item) in [(1007, "int4"), (1231, "numeric")] {
                assert_eq!(wire.described("", &sql, &[list]).await.1, [item], "{sql}");
                let rows = ["1", "2"].map(|n| vec![Some(n.as_bytes().to_vec())]).to_vec();
                assert_eq!(wire.run("", 0, &[Some(b"{1,2}")], 0).await, Ok(rows), "{sql}, of {item}s");
                assert_eq!(wire.run("", 0, &[None], 0).await, Ok(vec![]), "{sql}, of {item}s, a NULL");
            }
        }
        assert_eq!(wire.sql("SELECT count(*) FROM w").await, ["8"]);
        wire.close();
    }

    /// A WITH that writes and answers other columns than its client was told is refused before it writes, and the parts whose
    /// rows only its next part reads are asked nothing.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_writing_with_is_refused_before_it_writes() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE w (a INT)").await;
        let int4 = vec!["int4".to_string()];
        assert_eq!(wire.described("all", "WITH n AS (INSERT INTO w (a) VALUES ($1) RETURNING *) SELECT * FROM n", &[]).await, (int4.clone(), int4));
        assert_eq!(wire.described("count", "WITH n AS (INSERT INTO w (a) VALUES ($1) RETURNING a, a * 2 AS twice) SELECT count(*) FROM n", &[]).await.1, ["int8"]);
        for name in ["all", "count"] {
            assert!(wire.run(name, 0, &[Some(b"1")], 0).await.is_ok(), "{name}");
        }
        wire.sql("ALTER TABLE w ADD COLUMN z INT").await;
        assert_eq!(wire.run("all", 0, &[Some(b"2")], 0).await, Err("0A000".to_string()));
        assert_eq!(wire.sql("SELECT count(*) FROM w").await, ["2"], "the refused one wrote nothing");
        assert_eq!(wire.run("count", 0, &[Some(b"3")], 0).await, Ok(vec![vec![Some(b"1".to_vec())]]));
        wire.close();
    }

    /// The same text parsed again, prepared under no name, answers its table's columns as they are now, and is refused once the
    /// table is gone: only its tree is the last one's.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_text_parsed_again_sees_its_table_now() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE w (a INT)").await;
        let (sql, int4) = ("SELECT * FROM w", "int4".to_string());
        for _ in 0..2 {
            assert_eq!(wire.described("", sql, &[]).await.1, [int4.clone()]);
        }
        wire.sql("ALTER TABLE w ADD COLUMN z INT").await;
        assert_eq!(wire.described("", sql, &[]).await.1, [int4.clone(), int4.clone()]);
        wire.sql("DROP TABLE w").await;
        let said = wire.ask(&[parse("", sql, &[]), ('D', b"S\0".to_vec()), SYNC]).await;
        assert!(line(&said).contains("E 42P01"), "{}", line(&said));
        wire.sql("CREATE TABLE w (a BIGINT)").await;
        assert_eq!(wire.described("", sql, &[]).await.1, ["int8"]);
        wire.close();
    }

    /// A WITH that writes, described and run many times, plans no more a run than one whose client asked for no Describe: whether
    /// it answers the columns told is asked of its answer.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_described_with_that_writes_plans_no_more_a_run() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE w (a INT)").await;
        let sql = "WITH n AS (INSERT INTO w (a) VALUES ($1) RETURNING *) SELECT * FROM n";
        wire.described("told", sql, &[]).await;
        wire.ask(&[parse("untold", sql, &[]), SYNC]).await;
        let mut least = [u64::MAX; 2];
        for _ in 0..3 {
            for (name, least) in ["told", "untold"].into_iter().zip(&mut least) {
                let before = wire.looked_up();
                assert_eq!(wire.run(name, 0, &[Some(b"1")], 0).await, Ok(vec![vec![Some(b"1".to_vec())]]), "{name}");
                *least = (*least).min(wire.looked_up() - before);
            }
        }
        assert!(least[0] <= least[1], "a run looked up {} records described, {} not", least[0], least[1]);
        wire.close();
    }

    /// A Bind that says a format for each column, with no Describe before it, finds them once: the portal's Describe behind it
    /// (pgx's `cache_describe`: a Parse, a Bind and a Describe of its portal each run) plans no more than behind a Bind that
    /// says one for all.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_bind_that_says_each_columns_format_plans_no_more() {
        let mut wire = Wire::open().await;
        wire.sql(TABLES[1]).await;
        wire.sql("INSERT INTO q (i, x) VALUES (7, 1), (8, 2)").await;
        let mut least = [u64::MAX; 2];
        for _ in 0..3 {
            for (formats, least) in [2u16, 1].into_iter().zip(&mut least) {
                let bind = [&[0u8; 6][..], &formats.to_be_bytes(), &vec![0u8; 2 * usize::from(formats)]].concat();
                let before = wire.looked_up();
                wire.send(&[parse("", "SELECT i + 1, x FROM q ORDER BY i", &[]), ('B', bind), ('D', b"P\0".to_vec()), execute("", 0), SYNC]).await;
                assert_eq!(wire.heard('Z').await, "1, 2, T, D 8, D 9, C SELECT 2, Z I");
                *least = (*least).min(wire.looked_up() - before);
            }
        }
        assert!(least[0] <= least[1], "looked up {} records with a format a column, {} with one", least[0], least[1]);
        wire.close();
    }

    /// Each ReadyForQuery says what the session's own transaction is: none (`I`), open (`T`), or failed (`E`), by whichever
    /// message of either protocol it failed at, and whatever the statements before it in its Query did.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_ready_for_query_says_what_its_sessions_transaction_is() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE z (a INT)").await;
        wire.sql("INSERT INTO z VALUES (0)").await;
        wire.holds([
            (vec![query("SELECT 1/0")], "E 22012, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query("SAVEPOINT s")], "C SAVEPOINT, Z T"),
            (vec![query("SELECT 1/0")], "E 22012, Z E"),
            (vec![query("SELECT 1")], "E 25P02, Z E"),
            (vec![query("ROLLBACK TO SAVEPOINT s")], "C ROLLBACK, Z T"),
            (vec![query("SELECT 1")], "T, D 1, C SELECT 1, Z T"),
            (vec![bind("", "nope"), SYNC], "E 26000, Z E"),
            (vec![query("ROLLBACK TO SAVEPOINT s")], "C ROLLBACK, Z T"),
            (vec![parse("", "SELECT 10 / a FROM z", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, E 22012, Z E"),
            (vec![query("COMMIT")], "C ROLLBACK, Z I"),
            (vec![query("BEGIN; SELECT 1/0")], "C BEGIN, E 22012, Z E"),
            (vec![query("ROLLBACK; BEGIN")], "C ROLLBACK, C BEGIN, Z T"),
            (vec![query("COMMIT; SELECT 1/0")], "C COMMIT, E 22012, Z I"),
        ]).await;
        // (a Parse fails here where its text is another language's, which is read then: Pondra's SQL is read as it runs)
        wire.holds([
            (vec![query("SET language = 'spark'")], "C SET, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![parse("", "FROM t SELECT a", &[]), SYNC], "E 42601, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// A Query of the setting the tests below change, as the session has it now.
    #[cfg(unix)]
    const NOW: &str = "SELECT current_setting('lock_timeout')";

    /// What a SET LOCAL sets holds to the end of the Query it was sent in, then goes back, and an error in the Query undoes
    /// its plain SETs too: in every line as Postgres 16 answers it. A BEGIN in it takes them into its transaction, and a COMMIT
    /// or a ROLLBACK keeps or undoes them where none is open. A COPY's rows are waited for in between.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_querys_set_local_holds_to_its_end_and_its_error_undoes_its_sets() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE SCHEMA crm", "CREATE TABLE o (a TEXT)", "CREATE TABLE crm.o (a TEXT)", "INSERT INTO o VALUES ('public')", "INSERT INTO crm.o VALUES ('crm')", "CREATE TABLE t (a INT)"] {
            wire.sql(sql).await;
        }
        let then = |sql: &str| vec![query(&format!("{sql}; {NOW}"))];
        wire.holds([
            (vec![query("SET LOCAL search_path TO crm; SELECT a FROM o")], "C SET, T, D crm, C SELECT 1, Z I"),
            (vec![query("SELECT a FROM o")], "T, D public, C SELECT 1, Z I"),
            (vec![query("SELECT set_config('search_path', 'crm', true); SELECT a FROM o")], "T, D crm, C SELECT 1, T, D crm, C SELECT 1, Z I"),
            (vec![query("SELECT a FROM o")], "T, D public, C SELECT 1, Z I"),
            (vec![query("SET LOCAL app.tenant = 'a'; SELECT current_setting('app.tenant')")], "C SET, T, D a, C SELECT 1, Z I"),
            (vec![query("SET lock_timeout = '3s'; SELECT 1/0")], "C SET, E 22012, Z I"),
            (vec![query(NOW)], "T, D 0, C SELECT 1, Z I"),
            (vec![query("SET lock_timeout = '3s'; SELECT 1")], "C SET, T, D 1, C SELECT 1, Z I"),
            (then("SET lock_timeout = '4s'; ROLLBACK"), "C SET, C ROLLBACK, T, D 3s, C SELECT 1, Z I"),
            (vec![query("SET lock_timeout = '5s'; COMMIT; SET lock_timeout = '6s'; SELECT 1/0")], "C SET, C COMMIT, C SET, E 22012, Z I"),
            (vec![query(NOW)], "T, D 5s, C SELECT 1, Z I"),
            (then("SET lock_timeout = '7s'; BEGIN; SET lock_timeout = '8s'; ROLLBACK"), "C SET, C BEGIN, C SET, C ROLLBACK, T, D 5s, C SELECT 1, Z I"),
            (then("SET LOCAL lock_timeout = '9s'; BEGIN"), "C SET, C BEGIN, T, D 9s, C SELECT 1, Z T"),
            (vec![query(NOW)], "T, D 9s, C SELECT 1, Z T"),
            (vec![query("COMMIT")], "C COMMIT, Z I"),
            (vec![query(NOW)], "T, D 5s, C SELECT 1, Z I"),
            (vec![query("SET lock_timeout = '7s'; BEGIN; SELECT 1/0")], "C SET, C BEGIN, E 22012, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (then("BEGIN; COMMIT; SET LOCAL lock_timeout = '1s'"), "C BEGIN, C COMMIT, C SET, T, D 1s, C SELECT 1, Z I"),
            ([then("SET LOCAL lock_timeout = '1s'; COPY t FROM STDIN"), vec![data("1\n"), DONE]].concat(), "C SET, G, C COPY 1, T, D 1s, C SELECT 1, Z I"),
            (vec![query("SET lock_timeout = '1s'; COPY t FROM STDIN"), data("x\n"), DONE], "C SET, G, E 22P02, Z I"),
            (vec![query(NOW)], "T, D 5s, C SELECT 1, Z I"),
            (then("DO LANGUAGE sql $$ SET LOCAL lock_timeout = '1s' $$"), "C DO, T, D 1s, C SELECT 1, Z I"),
            (vec![query("DO LANGUAGE sql $$ SET lock_timeout = '1s'; SELECT 1/0 $$")], "E 22012, Z I"),
            (vec![query(NOW)], "T, D 5s, C SELECT 1, Z I"),
        ]).await;
        // (a cancel is an error of the Query too)
        wire.send(&[query("SET lock_timeout = '1s'; COPY t FROM STDIN")]).await;
        assert_eq!(wire.heard('G').await, "C SET, G");
        wire.cancel().await;
        assert_eq!(wire.heard('Z').await, "E 57014, Z I");
        assert_eq!(wire.sql(NOW).await, ["5s"]);
        // (one sent alone holds for nothing, and is warned of; so is the word that ends no transaction)
        let warned = |said: &[Message]| said.iter().filter(|(kind, body)| *kind == 'N' && field(body, "C") == "25P01").count();
        assert_eq!(warned(&wire.ask(&[query("SET LOCAL lock_timeout = '1s'")]).await), 1);
        assert_eq!(wire.sql(NOW).await, ["5s"]);
        assert_eq!(warned(&wire.ask(&then("SET LOCAL lock_timeout = '1s'")).await), 0);
        assert_eq!(warned(&wire.ask(&then("SET LOCAL lock_timeout = '1s'; COMMIT; SET LOCAL lock_timeout = '1s'")).await), 1, "the COMMIT's");
        wire.close();
    }

    /// A pipeline's statements are one up to its Sync, whatever its client flushes in between, and up to the end of a Query
    /// that comes with no Sync before it: what they SET LOCAL holds to there, and an error, a Parse's too, undoes their SETs,
    /// as in Postgres 16, which warns of each SET LOCAL in one all the same.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_pipelines_set_local_holds_to_its_sync() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE z (a INT)").await;
        wire.sql("INSERT INTO z VALUES (0)").await;
        wire.sql("SET lock_timeout = '5s'").await;
        let each = |sqls: &[&str]| sqls.iter().flat_map(|sql| [parse("", sql, &[]), bind("", ""), execute("", 0)]).collect::<Vec<Message>>();
        let local = "SET LOCAL lock_timeout = '1s'";
        let now = || (vec![query(NOW)], "T, D 5s, C SELECT 1, Z I");
        wire.holds([
            ([each(&[local, NOW]), vec![SYNC]].concat(), "1, 2, C SET, 1, 2, D 1s, C SELECT 1, Z I"),
            now(),
            ([each(&[local]), vec![FLUSH], each(&[NOW]), vec![SYNC]].concat(), "1, 2, C SET, 1, 2, D 1s, C SELECT 1, Z I"),
            now(),
            ([each(&[local]), vec![query(NOW)]].concat(), "1, 2, C SET, T, D 1s, C SELECT 1, Z I"),
            now(),
            ([each(&["SET lock_timeout = '1s'", "SELECT 10 / a FROM z"]), vec![SYNC]].concat(), "1, 2, C SET, 1, 2, E 22012, Z I"),
            now(),
            ([each(&["SET lock_timeout = '1s'"]), vec![bind("", "nope"), SYNC]].concat(), "1, 2, C SET, E 26000, Z I"),
            now(),
            ([each(&["SET lock_timeout = '1s'", "BEGIN", "ROLLBACK", NOW]), vec![SYNC]].concat(), "1, 2, C SET, 1, 2, C BEGIN, 1, 2, C ROLLBACK, 1, 2, D 5s, C SELECT 1, Z I"),
        ]).await;
        let warned = |said: &[Message]| said.iter().filter(|(kind, body)| *kind == 'N' && field(body, "C") == "25P01").count();
        assert_eq!(warned(&wire.ask(&[each(&[NOW, local, NOW]), vec![SYNC]].concat()).await), 1);
        wire.close();
    }

    /// A temporary table's ON COMMIT is done at the end of the Query or the pipeline that made or wrote it, not at each
    /// statement's: what follows in it reads the rows, as in Postgres.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_temporary_tables_on_commit_waits_for_the_end_of_its_query() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE kept (a INT)").await;
        assert_eq!(wire.sql("CREATE TEMP TABLE d (a INT) ON COMMIT DROP; INSERT INTO d VALUES (1); SELECT a FROM d").await, ["1"]);
        assert_eq!(refused(&wire.ask(&[query("SELECT a FROM d")]).await).as_deref(), Some("42P01"), "gone with its Query");
        assert_eq!(wire.sql("CREATE TEMP TABLE e (a INT) ON COMMIT DELETE ROWS; INSERT INTO e VALUES (1); SELECT a FROM e").await, ["1"]);
        assert_eq!(wire.sql("SELECT count(*) FROM e").await, ["0"], "emptied, and there");
        // (a write run as a transaction of its own, for its RETURNING, is one statement of the Query)
        assert_eq!(wire.sql("INSERT INTO e VALUES (2); INSERT INTO kept VALUES (3) RETURNING a; SELECT a FROM e").await, ["3", "2"]);
        let sent = [parse("", "INSERT INTO e VALUES (4)", &[]), bind("", ""), execute("", 0), parse("", "SELECT a FROM e", &[]), bind("", ""), execute("", 0), SYNC];
        assert_eq!(line(&wire.ask(&sent).await), "1, 2, C INSERT 0 1, 1, 2, D 4, C SELECT 1");
        assert_eq!(wire.sql("SELECT count(*) FROM e").await, ["0"]);
        wire.close();
    }

    /// A Query's statements are answered one by one, up to the first that fails: what came before it, its error, and one
    /// ReadyForQuery. None after it runs. One with no statement at all is answered as empty.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_answers_its_statements_up_to_the_first_error() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.holds([
            (vec![query("SELECT 1; SELECT 2")], "T, D 1, C SELECT 1, T, D 2, C SELECT 1, Z I"),
            (vec![query("SELECT 1; SELECT 1/0; INSERT INTO t VALUES (9)")], "T, D 1, C SELECT 1, E 22012, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 0, C SELECT 1, Z I"),
            (vec![query("SELECT 1;; SELECT 2;")], "T, D 1, C SELECT 1, T, D 2, C SELECT 1, Z I"),
            (vec![query("")], "I, Z I"),
            (vec![query(";; -- nothing")], "I, Z I"),
        ]).await;
        wire.close();
    }

    /// After an error in the extended protocol, everything up to its Sync is dropped, a Query too.
    #[cfg(unix)]
    #[tokio::test]
    async fn what_follows_an_error_is_dropped_up_to_its_sync() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![bind("", "nope"), parse("", "SELECT 1", &[]), bind("", ""), execute("", 0), query("SELECT 2"), SYNC], "E 26000, Z I"),
            (vec![parse("", "SELECT 1", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, D 1, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A COPY … FROM STDIN in the middle of a Query waits for its client's rows, and what follows it runs once they are there:
    /// another COPY too. One that fails drops the rest, and what its client had sent for it.
    #[cfg(unix)]
    #[tokio::test]
    async fn what_follows_a_copy_in_a_query_runs_once_its_rows_are_there() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE stage (a INT)").await;
        wire.sql("CREATE TABLE target (a INT)").await;
        wire.holds([
            (vec![query("COPY stage FROM STDIN; INSERT INTO target SELECT a FROM stage; SELECT count(*) FROM target"), data("1\n2\n"), DONE], "G, C COPY 2, C INSERT 0 2, T, D 2, C SELECT 1, Z I"),
            (vec![query("COPY stage FROM STDIN; COPY target FROM STDIN; SELECT count(*) FROM stage"), data("3\n"), DONE, data("4\n5\n"), DONE], "G, C COPY 1, G, C COPY 2, T, D 3, C SELECT 1, Z I"),
            (vec![query("COPY stage FROM STDIN; INSERT INTO target VALUES (6)"), data("x\n"), DONE], "G, E 22P02, Z I"),
            (vec![query("COPY stage FROM STDIN; COPY target FROM STDIN"), data("x\n"), DONE, data("7\n"), DONE], "G, E 22P02, Z I"),
            (vec![query("SELECT count(*) FROM target")], "T, D 4, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A COPY … FROM STDIN by the extended protocol is answered once, whether its client sent a Sync before its rows (libpq)
    /// or not: one tag or one error, then one ReadyForQuery, at the Sync after its rows. A Flush among them is nothing.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_by_the_extended_protocol_is_answered_once() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        let copy = |then: &[Message]| [&[parse("", "COPY t FROM STDIN", &[]), bind("", ""), execute("", 0)][..], then].concat();
        wire.holds([
            (copy(&[SYNC, data("1\n2\n"), DONE, SYNC]), "1, 2, G, C COPY 2, Z I"),
            (copy(&[data("3\n"), DONE, SYNC]), "1, 2, G, C COPY 1, Z I"),
            (copy(&[FLUSH, data("4\n"), FLUSH, data("5\n"), DONE, SYNC]), "1, 2, G, C COPY 2, Z I"),
            (copy(&[SYNC, data("x\n"), DONE, SYNC]), "1, 2, G, E 22P02, Z I"),
            (copy(&[SYNC, data("6\n"), fail("no more"), SYNC]), "1, 2, G, E 57014, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 5, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A COPY … FROM STDIN whose client gives it up fails with the client's words, and one in whose middle a message comes that
    /// is no part of it fails by the protocol; the connection goes on, and rows that come after are nobody's. (Postgres ends
    /// the connection at the second: it refuses the message by its kind, its body unread. Here it was read whole.)
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_given_up_fails_and_the_connection_goes_on() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        let said = wire.ask(&[query("COPY t FROM STDIN; SELECT 1"), data("1\n"), fail("no more")]).await;
        assert_eq!((line(&said).as_str(), field(&said[said.len() - 1].1, "M").as_str()), ("G, E 57014", "COPY from stdin failed: no more"));
        wire.send(&[data("2\n"), DONE, fail("late")]).await;
        wire.holds([
            (vec![query("COPY t FROM STDIN"), data("3\n"), query("SELECT 1"), data("4\n"), DONE], "G, E 08P01, Z I"),
            (vec![parse("", "COPY t FROM STDIN", &[]), bind("", ""), execute("", 0), data("5\n"), query("SELECT 1"), DONE, SYNC], "1, 2, G, E 08P01, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 0, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A COPY … FROM STDIN in a transaction is part of it: one that fails, at a row or by its client, fails the transaction, and
    /// its COMMIT rolls back what came before.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_that_fails_fails_its_transaction() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        let extended = vec![parse("", "COPY t FROM STDIN", &[]), bind("", ""), execute("", 0), data("x\n"), DONE, SYNC];
        for (copy, failed) in [
            (vec![query("COPY t FROM STDIN; SELECT 1"), data("x\n"), DONE], "G, E 22P02, Z E"),
            (vec![query("COPY t FROM STDIN; SELECT 1"), data("3\n"), fail("no more")], "G, E 57014, Z E"),
            (extended, "1, 2, G, E 22P02, Z E"),
        ] {
            wire.holds([
                (vec![query("BEGIN; INSERT INTO t VALUES (1)")], "C BEGIN, C INSERT 0 1, Z T"),
                (vec![query("COPY t FROM STDIN"), data("2\n"), DONE], "G, C COPY 1, Z T"),
                (copy, failed),
                (vec![query("SELECT 1")], "E 25P02, Z E"),
                (vec![query("COMMIT")], "C ROLLBACK, Z I"),
                (vec![query("SELECT count(*) FROM t")], "T, D 0, C SELECT 1, Z I"),
            ]).await;
        }
        wire.close();
    }

    /// A COPY … FROM STDIN in a transaction counts and looks as its INSERTs do, in the session: from the start after its `TRUNCATE …
    /// RESTART IDENTITY`, so that none of its ids comes again after the COMMIT, the last of them its `lastval()`; and a parent row the
    /// transaction wrote is there for its rows. Each line as Postgres 16 answers it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_in_a_transaction_counts_as_its_inserts_do() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY, v INT)", "INSERT INTO t (v) VALUES (1), (2), (3)", "CREATE TABLE p (id INT PRIMARY KEY)", "CREATE TABLE c (p INT REFERENCES p (id) NOT ENFORCED ON VIOLATION FAIL)"] {
            wire.sql(sql).await;
        }
        let copy = |sql: &str, rows: &str| vec![query(sql), data(rows), DONE];
        wire.holds([
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query("TRUNCATE t RESTART IDENTITY")], "C TRUNCATE TABLE, Z T"),
            (vec![query("INSERT INTO t (v) VALUES (4)")], "C INSERT 0 1, Z T"),
            (copy("COPY t (v) FROM STDIN", "5\n6\n"), "G, C COPY 2, Z T"),
            (vec![query("SELECT lastval()")], "T, D 3, C SELECT 1, Z T"),
            (vec![query("INSERT INTO p VALUES (1)")], "C INSERT 0 1, Z T"),
            (copy("COPY c FROM STDIN", "1\n"), "G, C COPY 1, Z T"),
            (vec![query("COMMIT")], "C COMMIT, Z I"),
            (vec![query("INSERT INTO t (v) VALUES (7) RETURNING id")], "T, D 4, C INSERT 0 1, Z I"),
            (vec![query("SELECT id FROM t ORDER BY id")], "T, D 1, D 2, D 3, D 4, C SELECT 4, Z I"),
        ]).await;
        wire.close();
    }

    /// A refused COPY … FROM STDIN says which line of its data was wrong, and which value, in its CONTEXT: each is Postgres
    /// 16's answer.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refused_copy_says_where_as_postgres_does() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT, b TEXT, u UUID)").await;
        for (copy, rows, code, context) in [
            ("COPY t (a, b) FROM STDIN CSV", "1,a\n2,\"x\ny\",z\n", "22P04", "COPY t, line 3: \"2,\"x\ny\",z\""),
            ("COPY t (a, b) FROM STDIN", "1\ta\\\nb\nz\tb\n", "22P02", "COPY t, line 2, column a: \"z\""),
            ("COPY t (a, u) FROM STDIN CSV HEADER", "a,u\n1,\n2,abc\nz,\n", "22P02", "COPY t, line 3, column u: \"abc\""),
            ("COPY t FROM STDIN (HEADER match)", "", "22P04", "COPY t, line 1: \"\""),
            ("COPY t FROM STDIN (FORMAT csv, HEADER match)", "\\.\n", "22P04", "COPY t, line 1: \"\""),
        ] {
            let said = wire.ask(&[query(copy), data(rows), DONE]).await;
            let error = &said.last().unwrap().1;
            assert_eq!((field(error, "C").as_str(), field(error, "W").as_str()), (code, context), "{copy}");
        }
        // (a header that needn't match is read past, whatever it holds)
        wire.holds([
            (vec![query("COPY t FROM STDIN CSV HEADER"), data("a,\"b\n1,2\n"), DONE], "G, C COPY 0, Z I"),
            (vec![query("COPY t FROM STDIN CSV HEADER"), DONE], "G, C COPY 0, Z I"),
        ]).await;
        wire.close();
    }

    /// What a binary COPY's data starts with: its signature, no flags and no extension. And what ends it.
    #[cfg(unix)]
    const BINARY: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";
    #[cfg(unix)]
    const TRAILER: &[u8] = &[0xff, 0xff];

    /// A row of a binary COPY's data: its count, then each value's size and its bytes (None: NULL).
    #[cfg(unix)]
    fn tuple(values: &[Option<&[u8]>]) -> Vec<u8> {
        let mut row = (values.len() as i16).to_be_bytes().to_vec();
        for value in values {
            row.extend(value.map_or(-1, |v| v.len() as i32).to_be_bytes());
            row.extend_from_slice(value.unwrap_or_default());
        }
        row
    }

    /// The rows of a COPY … TO STDOUT among `said`.
    #[cfg(unix)]
    fn copied(said: &[Message]) -> Vec<u8> { said.iter().filter(|(kind, _)| *kind == 'd').flat_map(|(_, body)| body.clone()).collect() }

    /// A binary COPY … FROM STDIN loads what a binary COPY TO sends, a value of each type as it was, however its data is cut
    /// into messages; and its client is told that it reads binary.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_binary_copy_loads_what_one_sends() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TYPE mood AS ENUM ('ok', 'sad')").await;
        for table in ["p", "q"] {
            wire.sql(&format!(
                "CREATE TABLE {table} (i INT, s SMALLINT, b BIGINT, f REAL, d DOUBLE, n NUMERIC(12, 3), t TEXT, v VARCHAR(5), y BYTEA, o BOOLEAN, da DATE, ti TIME, ts TIMESTAMP, \
                 tz TIMESTAMPTZ, iv INTERVAL, u UUID, j JSON, jb JSONB, a INT[], ta TEXT[], fa DOUBLE[], ip INET, ve VECTOR(2), m mood)"
            )).await;
        }
        wire.sql(
            "INSERT INTO p VALUES (1, -2, 9007199254740993, 0.1, '-1e300', -1234.500, 'é, \"x\"', 'ab', '\\x00ff', true, '1969-12-31', '23:59:59.5', '2024-02-29 12:34:56.789', \
             '2024-02-29 12:34:56+02', '1 mon 2 days 03:04:05', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{\"b\": 1,  \"a\": 2}', '{\"b\": 1, \"a\": [2]}', '{1,NULL,-3}', \
             '{\"a,b\",NULL,\"\"}', '{0.5,-1e300}', '10.0.0.1', '[1,-2.5]', 'sad')",
        ).await;
        wire.sql("INSERT INTO p (i, d, t, a) VALUES (2, 'NaN', '', '{}'), (3, '-Infinity', NULL, NULL)").await;
        let sent = copied(&wire.ask(&[query("COPY (SELECT * FROM p ORDER BY i) TO STDOUT (FORMAT binary)")]).await);
        let mut copy = vec![query("COPY q FROM STDIN (FORMAT binary)")];
        copy.extend(sent.chunks(7).map(|part| ('d', part.to_vec())));
        copy.push(DONE);
        let said = wire.ask(&copy).await;
        assert_eq!(line(&said), "G, C COPY 3", "{:?}", said.iter().find(|(kind, _)| *kind == 'E').map(|(_, e)| field(e, "M")));
        let told = said.iter().find(|(kind, _)| *kind == 'G').map(|(_, body)| body[..5].to_vec());
        assert_eq!(told, Some(vec![1, 0, 24, 0, 1])); // (binary, 24 columns, the first of them binary)
        let mut rows = vec![];
        for table in ["p", "q"] {
            rows.push(String::from_utf8(copied(&wire.ask(&[query(&format!("COPY (SELECT * FROM {table} ORDER BY i) TO STDOUT"))]).await)).unwrap());
        }
        assert_eq!(rows[0].lines().count(), 3);
        assert_eq!(rows[0], rows[1]);
        wire.close();
    }

    /// A binary COPY … FROM STDIN is a COPY as any other: by the extended protocol, into a temporary table, of some columns, in a
    /// transaction and undone with it; its data may have no end marker; and a VECTOR's column takes pgvector's own `vector`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_binary_copy_is_a_copy_as_any_other() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT, b TEXT DEFAULT 'd', v VECTOR(2))").await;
        wire.sql("CREATE TEMP TABLE mine (a INT, b TEXT)").await;
        let sent = |rows: &[&[u8]]| ('d', [&[BINARY][..], rows].concat().concat());
        let one = |a: i32| tuple(&[Some(&a.to_be_bytes())]);
        let vector = tuple(&[Some(&5_i32.to_be_bytes()), Some(&[&[0, 2, 0, 0][..], &1.5_f32.to_be_bytes(), &(-2_f32).to_be_bytes()].concat())]);
        let copy = "COPY t (a) FROM STDIN (FORMAT binary)";
        wire.holds([
            (vec![query(copy), sent(&[&one(1), TRAILER]), DONE], "G, C COPY 1, Z I"),
            (vec![parse("", "COPY t (a) FROM STDIN WITH BINARY", &[]), bind("", ""), execute("", 0), sent(&[&one(2)]), DONE, SYNC], "1, 2, G, C COPY 1, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query(copy), sent(&[&one(3), TRAILER]), DONE], "G, C COPY 1, Z T"),
            (vec![query("SELECT count(*) FROM t")], "T, D 3, C SELECT 1, Z T"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![query("COPY t (a, v) FROM STDIN (FORMAT binary)"), sent(&[&vector, TRAILER]), DONE], "G, C COPY 1, Z I"),
            (vec![query("SELECT string_agg(concat(a, b), ' ' ORDER BY a) FROM t")], "T, D 1d 2d 5d, C SELECT 1, Z I"),
            (vec![query("COPY mine FROM STDIN (FORMAT binary)"), sent(&[&tuple(&[Some(&[0, 0, 0, 7]), Some(b"x")]), TRAILER]), DONE], "G, C COPY 1, Z I"),
            (vec![query("SELECT concat(a, b) FROM mine")], "T, D 7x, C SELECT 1, Z I"),
            (vec![query(copy), sent(&[]), DONE], "G, C COPY 0, Z I"),
            (vec![query("INSERT INTO t (a, v) VALUES (6, '[1.5,-2]')")], "C INSERT 0 1, Z I"),
        ]).await;
        assert_eq!(wire.sql("SELECT v FROM t WHERE a = 5").await, wire.sql("SELECT v FROM t WHERE a = 6").await);
        wire.close();
    }

    /// A binary COPY … FROM STDIN that is refused says why, on which row and in which column, as Postgres 16 does, and writes no
    /// row: a wrong header, a row or a value of another shape, and one its column doesn't take.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refused_binary_copy_says_where_as_postgres_does() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT, b TEXT, n NUMERIC(3, 1))").await;
        let one = tuple(&[Some(&[0, 0, 0, 1]), Some(b"x"), None]);
        let large = tuple(&[None, None, Some(&[0, 2, 0, 1, 0, 0, 0, 0, 0, 1, 9, 41])]); // (12345)
        for (sent, code, message, context) in [
            (vec![], "22P04", "COPY file signature not recognized", ""),
            (b"1\tx\t1\n2\ty\t2\n".to_vec(), "22P04", "COPY file signature not recognized", ""),
            ([BINARY, &one, &tuple(&[Some(&[0, 1]), None, None]), TRAILER].concat(), "08P01", "insufficient data left in message", "COPY t, line 2, column a"),
            ([BINARY, &tuple(&[Some(&[0; 8]), None, None]), TRAILER].concat(), "22P03", "incorrect binary data format", "COPY t, line 1, column a"),
            ([BINARY, &tuple(&[None, Some(&[0xff]), None]), TRAILER].concat(), "22021", "invalid byte sequence for encoding \"UTF8\": 0xff", "COPY t, line 1, column b"),
            ([BINARY, &one, &large, TRAILER].concat(), "22003", "", "COPY t, line 2, column n"),
            ([BINARY, &one, &tuple(&[None]), TRAILER].concat(), "22P04", "row field count is 1, expected 3", "COPY t, line 2"),
            ([BINARY, &one, TRAILER, b"more"].concat(), "22P04", "received copy data after EOF marker", "COPY t, line 2"),
            ([BINARY, &one[..one.len() - 1]].concat(), "22P04", "unexpected EOF in COPY data", "COPY t, line 1, column n"),
        ] {
            let said = wire.ask(&[query("COPY t FROM STDIN (FORMAT binary)"), ('d', sent.clone()), DONE]).await;
            let error = &said.iter().find(|(kind, _)| *kind == 'E').unwrap_or_else(|| panic!("{sent:x?} was taken")).1;
            assert_eq!((field(error, "C").as_str(), field(error, "W").as_str()), (code, context), "{sent:x?}");
            assert!(field(error, "M").starts_with(message), "{message}: {}", field(error, "M"));
        }
        assert_eq!(wire.sql("SELECT count(*) FROM t").await, ["0"]);
        wire.close();
    }

    /// A binary COPY past 32 MB is loaded a chunk at a time, as a text one is: its header is read once, and a row it refuses later is
    /// numbered from its first.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_long_binary_copy_is_loaded_in_chunks() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (b TEXT)").await;
        let row = tuple(&[Some(&vec![b'x'; 1 << 20])]);
        let mut copy = vec![query("COPY t FROM STDIN (FORMAT binary)"), ('d', BINARY.to_vec())];
        copy.extend((0..34).map(|_| ('d', row.clone())));
        copy.extend([('d', tuple(&[])), DONE]);
        let said = wire.ask(&copy).await;
        let error = &said.iter().find(|(kind, _)| *kind == 'E').expect("refused").1;
        assert_eq!((field(error, "M").as_str(), field(error, "W").as_str()), ("row field count is 0, expected 1", "COPY t, line 35"));
        assert_eq!(wire.sql("SELECT count(*) > 30 FROM t").await, ["t"]); // (its first chunk stays, as a text COPY's does)
        wire.close();
    }

    /// A TIMESTAMPTZ is shown on its session's clock, in an array and a COPY too: Postgres 16's answers. A TIMESTAMP has none.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_instant_is_shown_on_its_sessions_clock() {
        let mut wire = Wire::open().await;
        let [summer, old] = ["TIMESTAMPTZ '2024-07-01 12:00:00.5+00'", "TIMESTAMPTZ '1883-01-01 00:00:00+00'"];
        for (zone, shown) in [
            ("America/New_York", ["2024-07-01 08:00:00.5-04", "1882-12-31 19:03:58-04:56:02"]),
            ("Asia/Kolkata", ["2024-07-01 17:30:00.5+05:30", "1883-01-01 05:21:10+05:21:10"]),
            ("UTC", ["2024-07-01 12:00:00.5+00", "1883-01-01 00:00:00+00"]),
        ] {
            wire.sql(&format!("SET TIME ZONE '{zone}'")).await;
            assert_eq!([wire.sql(&format!("SELECT {summer}")).await, wire.sql(&format!("SELECT {old}")).await].concat(), shown, "{zone}");
            assert_eq!(wire.sql(&format!("SELECT ({summer})::text")).await, [shown[0]], "{zone}: as its text");
            assert_eq!(wire.sql(&format!("SELECT ARRAY[{summer}, NULL]")).await, [format!("{{\"{}\",NULL}}", shown[0])], "{zone}");
            assert_eq!(wire.sql("SELECT TIMESTAMP '2024-07-01 12:00:00.5'").await, ["2024-07-01 12:00:00.5"], "{zone}");
            let copied = wire.ask(&[query(&format!("COPY (SELECT {summer}) TO STDOUT"))]).await;
            assert_eq!(copied.iter().find(|(kind, _)| *kind == 'd').map(|(_, row)| String::from_utf8_lossy(row).into_owned()), Some(format!("{}\n", shown[0])), "{zone}");
        }
        wire.close();
    }

    /// A column that a COPY's FORCE_ option names is one of its table's, or its query's (else 42703), and one the COPY copies
    /// (else 42P10): Postgres 16's answers.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copys_options_name_columns_it_copies() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT, b TEXT)").await;
        for (copy, code) in [
            ("COPY t FROM STDIN (FORMAT csv, FORCE_NULL (z))", "42703"),
            ("COPY t (a) FROM STDIN (FORMAT csv, FORCE_NOT_NULL (z))", "42703"),
            ("COPY t (a) FROM STDIN (FORMAT csv, FORCE_NULL (b))", "42P10"),
            ("COPY t FROM STDIN (FORMAT csv, FORCE_NULL (a, a))", "42701"),
            ("COPY t TO STDOUT (FORMAT csv, FORCE_QUOTE (z))", "42703"),
            ("COPY t (a) TO STDOUT (FORMAT csv, FORCE_QUOTE (z))", "42703"),
            ("COPY t (a) TO STDOUT (FORMAT csv, FORCE_QUOTE (b))", "42P10"),
            ("COPY (SELECT a FROM t) TO STDOUT (FORMAT csv, FORCE_QUOTE (b))", "42703"),
        ] {
            assert_eq!(refused(&wire.ask(&[query(copy)]).await).as_deref(), Some(code), "{copy}");
        }
        wire.holds([(vec![query("COPY t (a) FROM STDIN (FORMAT csv, FORCE_NULL (a))"), data("1\n"), DONE], "G, C COPY 1, Z I")]).await;
        wire.close();
    }

    /// What a transaction does to its session's temporary tables goes with its ROLLBACK, a COPY's rows too, and stays with its COMMIT.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rollback_undoes_a_copy_into_a_temporary_table() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TEMP TABLE kept (a INT)").await;
        wire.sql("CREATE TEMP TABLE emptied (a INT) ON COMMIT DELETE ROWS").await;
        for (table, open, end, rows) in [("kept", true, "ROLLBACK", "0"), ("kept", true, "COMMIT", "1"), ("emptied", true, "COMMIT", "0"), ("kept", false, "", "2")] {
            if open {
                wire.sql("BEGIN").await;
            }
            let heard = wire.ask(&[query(&format!("COPY {table} FROM STDIN")), data("1\n"), DONE]).await;
            assert_eq!(line(&heard), "G, C COPY 1");
            let notices: Vec<String> = heard.iter().filter(|(kind, _)| *kind == 'N').map(|(_, body)| field(body, "M")).collect();
            assert_eq!(notices, [""; 0], "{table}: nothing ran at once");
            if open {
                wire.sql(end).await;
            }
            assert_eq!(wire.sql(&format!("SELECT count(*) FROM {table}")).await, [rows]);
        }
        wire.close();
    }

    /// Statements sent as one land or go together, what they do to the session's temporary tables too.
    #[cfg(unix)]
    #[tokio::test]
    async fn statements_sent_together_change_a_temporary_table_together() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TEMP TABLE kept (a INT)").await;
        for (sent, rows) in [
            ("INSERT INTO kept VALUES (1); SELECT 1/0", "0"),
            ("CREATE TEMP TABLE more (a INT); INSERT INTO kept VALUES (1); DROP TABLE kept; SELECT 1/0", "0"),
            ("INSERT INTO kept VALUES (1); BEGIN; INSERT INTO kept VALUES (2); ROLLBACK", "0"),
            ("INSERT INTO kept VALUES (1); INSERT INTO kept VALUES (2)", "2"),
            ("INSERT INTO kept VALUES (3); COMMIT; INSERT INTO kept VALUES (4); SELECT 1/0", "3"),
            ("DELETE FROM kept; CREATE TEMP TABLE more (a INT)", "0"),
        ] {
            wire.ask(&[query(sent)]).await;
            assert_eq!(wire.sql("SELECT count(*) FROM kept").await, [rows], "{sent}");
        }
        assert_eq!(wire.sql("SELECT count(*) FROM more").await, ["0"], "made by the last ones alone");
        wire.close();
    }

    /// A COPY … TO STDOUT's tag counts its rows, whatever else its messages hold: a header line, a binary COPY's own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copy_to_counts_its_rows_and_no_other_message() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.sql("INSERT INTO t VALUES (1), (2)").await;
        for format in ["(FORMAT csv, HEADER)", "(FORMAT binary)"] {
            let (rows, none) = (format!("COPY t TO STDOUT {format}"), format!("COPY (SELECT a FROM t WHERE a > 9) TO STDOUT {format}"));
            wire.holds([
                (vec![query(&rows)], "H, d, c, C COPY 2, Z I"),
                (vec![query(&none)], "H, d, c, C COPY 0, Z I"),
                (vec![parse("", &rows, &[]), bind("", ""), execute("", 0), SYNC], "1, 2, H, d, c, C COPY 2, Z I"),
                (vec![parse("", &none, &[]), bind("", ""), execute("", 0), SYNC], "1, 2, H, d, c, C COPY 0, Z I"),
            ]).await;
        }
        wire.holds([
            (vec![query("COPY t TO STDOUT; SELECT 1")], "H, d, c, C COPY 2, T, D 1, C SELECT 1, Z I"),
            (vec![query("COPY (SELECT a FROM t WHERE a > 9) TO STDOUT")], "H, c, C COPY 0, Z I"),
        ]).await;
        wire.close();
    }

    /// The next `n` changes a WATCH sends, each as `1 insert`: the row's first value and what happened to it. An error, and what
    /// ends the statement, count as one.
    #[cfg(unix)]
    async fn changes(wire: &mut Wire, n: usize) -> Vec<String> {
        let mut out = vec![];
        while out.len() < n {
            let (kind, body) = wire.next().await;
            let text = |cell: &Option<Vec<u8>>| String::from_utf8(cell.clone().unwrap_or_default()).unwrap();
            match kind {
                'D' => {
                    let row = cells(&body);
                    out.push(format!("{} {}", text(&row[0]), text(&row[row.len() - 2])));
                }
                'E' => out.push(format!("E {}: {}", field(&body, "C"), field(&body, "M"))),
                'C' | 'Z' | END => out.push(line(&[(kind, body)])),
                _ => {}
            }
        }
        out
    }

    /// `WATCH t` sends the rows there are, then each change as its commit makes it, and ends by an error alone, which says how
    /// to go on from the last change sent; `SINCE x` begins after x.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_watch_sends_each_change_as_it_commits() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (id INT, v TEXT)").await;
        wire.sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;
        let mut watching = wire.beside("u").await;
        watching.send(&[query("WATCH t")]).await;
        assert_eq!(changes(&mut watching, 2).await, ["1 insert", "2 insert"]);
        let steps: [(&str, &[&str]); 5] = [
            ("INSERT INTO t VALUES (3, 'c')", &["3 insert"]),
            ("UPDATE t SET v = 'x' WHERE id = 1", &["1 update_preimage", "1 update_postimage"]),
            ("DELETE FROM t WHERE id = 2", &["2 delete"]),
            ("BEGIN; INSERT INTO t VALUES (4, 'd'); INSERT INTO t VALUES (5, 'e'); COMMIT", &["4 insert", "5 insert"]),
            ("CREATE TABLE other (x INT); INSERT INTO other VALUES (1); INSERT INTO t VALUES (6, 'f')", &["6 insert"]),
        ];
        for (sql, told) in steps {
            wire.ask(&[query(sql)]).await;
            assert_eq!(changes(&mut watching, told.len()).await, told, "{sql}");
        }
        // (what ends it says how to go on, and that reads what it hadn't sent)
        wire.sql("ALTER TABLE t ADD COLUMN w INT").await;
        wire.sql("INSERT INTO t VALUES (7, 'g', 1)").await;
        let said = changes(&mut watching, 2).await;
        assert!(said[0].starts_with("E 0A000: ") && said[1] == "Z I", "{said:?}");
        let on = said[0].split_once("WATCH t SINCE ").expect("the statement that goes on").1.trim_end_matches('.').to_string();
        watching.send(&[query(&format!("WATCH t SINCE {on}"))]).await;
        assert_eq!(changes(&mut watching, 1).await, ["7 insert"], "since {on}");
        // (it waits for no commit to hear that its table is gone)
        wire.sql("DROP TABLE t").await;
        let said = changes(&mut watching, 2).await;
        assert!(said[0].starts_with("E 42P01: ") && said[1] == "Z I", "{said:?}");
        wire.close();
    }

    /// A WATCH is read as any query is: to STDOUT as a COPY, some rows at a time by a portal, and until its client stops it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_watch_is_copied_out_suspended_and_canceled() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (id INT PRIMARY KEY)").await;
        wire.sql("INSERT INTO t VALUES (1), (2)").await;
        let mut watching = wire.beside("u").await;
        watching.send(&[query("COPY (WATCH t SINCE 'now') TO STDOUT")]).await;
        assert_eq!(watching.heard('H').await, "H");
        wire.sql("INSERT INTO t VALUES (3)").await;
        let row = watching.until('d').await;
        assert!(row.last().unwrap().1.starts_with(b"3\t"), "{row:?}");
        watching.cancel().await;
        assert_eq!(watching.heard('Z').await, "E 57014, Z I");
        watching.send(&[parse("", "WATCH t", &[]), bind("", ""), execute("", 2), FLUSH]).await;
        assert_eq!(watching.heard('s').await, "1, 2, D 1, D 2, s");
        watching.send(&[execute("", 1), FLUSH]).await;
        assert_eq!(watching.heard('s').await, "D 3, s");
        watching.send(&[execute("", 1), FLUSH]).await;
        wire.sql("DELETE FROM t WHERE id = 1").await;
        assert_eq!(watching.heard('s').await, "D 1, s");
        watching.send(&[SYNC]).await;
        assert_eq!(watching.heard('Z').await, "Z I");
        assert_eq!(watching.sql("SELECT count(*) FROM t").await, ["2"], "its portal ended with its Sync");
        wire.close();
    }

    /// A list's column is one type wherever it is named: a Describe, `pg_typeof` and the catalog say the array that is sent, its
    /// NULLs in it. A struct, and a list of lists of any length, go as text. A row of a COPY … TO STDOUT that can't be sent (a
    /// NULL has no place in an array of two dimensions) ends it in an error, as any other statement's does, and the
    /// connection goes on.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_list_is_the_array_its_column_is_said_to_be() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (i INT, d DATE, n NUMERIC(10, 2), v VECTOR(2), ds DATE[])").await;
        for row in ["(i, d, n, v, ds) VALUES (1, '2024-01-01', 1.5, '[1,2]', ARRAY[DATE '2024-01-01', NULL])", "(i, v) VALUES (2, '[3,4]')", "(i) VALUES (3)"] {
            wire.sql(&format!("INSERT INTO t {row}")).await;
        }
        let lists = "SELECT array_agg(d ORDER BY i) AS a, array_agg(n ORDER BY i) AS b, array_agg(v ORDER BY i) AS c, named_struct('a', 1) AS e, array_agg(ds ORDER BY i) AS f FROM t WHERE i < 3";
        let types = ["_date", "_numeric", "_float4", "varchar", "varchar"].map(String::from).to_vec();
        assert_eq!(wire.described("lists", lists, &[]).await.1, types);
        let texts = ["{2024-01-01,NULL}", "{1.50,NULL}", "{{1,2},{3,4}}", "{'a': 1}", "[[2024-01-01, NULL], NULL]"].map(|t| Some(t.as_bytes().to_vec())).to_vec();
        assert_eq!(wire.run("lists", 0, &[], 0).await, Ok(vec![texts]));
        let dates = [1, 1, 1082, 2, 1, 4, 8766, -1].map(i32::to_be_bytes).concat(); // (as Postgres's `array_send` has it)
        assert_eq!(wire.run("lists", 0, &[], 1).await.unwrap()[0][0], Some(dates));
        assert_eq!(wire.sql("SELECT pg_typeof(ds) FROM t WHERE i = 1").await, ["date[]"]);
        assert_eq!(wire.sql("SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a JOIN pg_class k ON k.oid = a.attrelid WHERE k.relname = 't' AND a.attname IN ('v', 'ds') ORDER BY a.attnum").await, ["real[]", "date[]"]);
        assert_eq!(wire.sql("SELECT udt_name FROM information_schema.columns WHERE table_name = 't' AND column_name = 'ds'").await, ["_date"]);
        assert_eq!(wire.sql("SELECT array_agg(d::timestamp - TIMESTAMP '2023-12-30 12:00:00' ORDER BY i) FROM t WHERE i < 3").await, [r#"{"1 day 12:00:00",NULL}"#], "a time between two counts its days");
        let said = wire.ask(&[query("SELECT array_agg(v ORDER BY i) FROM t")]).await;
        let (_, error) = said.iter().find(|(kind, _)| *kind == 'E').expect("a NULL vector refused");
        let way_out = "FILTER (WHERE v IS NOT NULL)";
        assert!(field(error, "C") == "2202E" && field(error, "M").contains(way_out), "{}", field(error, "M"));
        assert_eq!(wire.sql(&format!("SELECT array_agg(v ORDER BY i) {way_out} FROM t")).await, ["{{1,2},{3,4}}"]);
        wire.holds([
            (vec![query("COPY (SELECT named_struct('a', i) FROM t) TO STDOUT")], "H, d, c, C COPY 3, Z I"),
            (vec![query("COPY (SELECT array_agg(v ORDER BY i) FROM t WHERE i < 3) TO STDOUT (FORMAT binary)")], "H, d, c, C COPY 1, Z I"),
            (vec![query("COPY (SELECT array_agg(v ORDER BY i) FROM t) TO STDOUT")], "H, E 2202E, Z I"),
            (vec![parse("", "COPY (SELECT array_agg(v ORDER BY i) FROM t) TO STDOUT", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, H, E 2202E, Z I"),
        ]).await;
        wire.close();
    }

    /// A COPY … FROM STDIN that waits for a client gone quiet ends at a cancel request, and at its `statement_timeout`: at once,
    /// where Postgres 16 looks only when that client's next message comes.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_request_or_its_timeout_ends_a_copy_that_waits_for_its_client() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.send(&[query("COPY t FROM STDIN; SELECT 1"), data("1\n")]).await;
        assert_eq!(wire.heard('G').await, "G");
        wire.cancel().await;
        assert_eq!(wire.heard('Z').await, "E 57014, Z I");
        wire.send(&[parse("", "COPY t FROM STDIN", &[]), bind("", ""), execute("", 0), SYNC]).await;
        assert_eq!(wire.heard('G').await, "1, 2, G");
        wire.cancel().await;
        assert_eq!(wire.heard('E').await, "E 57014");
        wire.holds([
            (vec![data("2\n"), DONE, SYNC], "Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 0, C SELECT 1, Z I"),
        ]).await;
        let mut late = wire.beside("u").await;
        late.send(&[query("SET statement_timeout = '200ms'; COPY t FROM STDIN")]).await;
        assert_eq!(late.heard('Z').await, "C SET, G, E 57014, Z I");
        wire.close();
    }

    /// Three rows, for a portal to be read a few at a time.
    #[cfg(unix)]
    const THREE: &str = "SELECT x FROM (VALUES (1), (2), (3)) v (x) ORDER BY x";

    /// A portal read in part, the unnamed one too, goes on after a Sync in its transaction, to its end.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_portal_read_in_part_goes_on_after_a_sync_in_its_transaction() {
        let mut wire = Wire::open().await;
        for portal in ["p", ""] {
            wire.holds([
                (vec![query("BEGIN")], "C BEGIN, Z T"),
                (vec![parse("", THREE, &[]), bind(portal, ""), execute(portal, 1), SYNC], "1, 2, D 1, s, Z T"),
                (vec![execute(portal, 1), SYNC], "D 2, s, Z T"),
                (vec![execute(portal, 0), SYNC], "D 3, C SELECT 1, Z T"),
                (vec![execute(portal, 0), SYNC], "C SELECT 0, Z T"),
                (vec![query("COMMIT")], "C COMMIT, Z I"),
            ]).await;
        }
        wire.close();
    }

    /// A portal or a statement that isn't there is said as Postgres says it, and so is a Describe or a Close of neither.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_name_that_isnt_there_is_refused_as_postgres_refuses_it() {
        let mut wire = Wire::open().await;
        for (sent, code, words) in [
            (execute("p", 0), "34000", "portal \"p\" does not exist"),
            (execute("", 0), "34000", "portal \"\" does not exist"),
            (('D', b"Pp\0".to_vec()), "34000", "portal \"p\" does not exist"),
            (bind("", "s"), "26000", "prepared statement \"s\" does not exist"),
            (bind("", ""), "26000", "unnamed prepared statement does not exist"),
            (('D', b"Ss\0".to_vec()), "26000", "prepared statement \"s\" does not exist"),
            (('D', b"Xs\0".to_vec()), "08P01", "invalid message subtype 88"),
            (('C', b"Xs\0".to_vec()), "08P01", "invalid message subtype 88"),
        ] {
            let said = wire.ask(&[sent, SYNC]).await;
            let [('E', error)] = &said[..] else { panic!("{words}: {said:?}") };
            assert_eq!((field(error, "C").as_str(), field(error, "M").as_str()), (code, words));
        }
        wire.close();
    }

    /// A portal goes with its transaction (34000 from then on): at its COMMIT, whether another begins before the next
    /// ReadyForQuery or not, and at the Sync that ends the one a client out of a transaction has. The unnamed one goes at a
    /// simple Query too.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_portal_ends_with_its_transaction() {
        let mut wire = Wire::open().await;
        for portal in ["p", ""] {
            wire.holds([
                (vec![query("BEGIN")], "C BEGIN, Z T"),
                (vec![parse("", THREE, &[]), bind(portal, ""), execute(portal, 1), SYNC], "1, 2, D 1, s, Z T"),
                (vec![query("COMMIT")], "C COMMIT, Z I"),
                (vec![execute(portal, 1), SYNC], "E 34000, Z I"),
                (vec![parse("", THREE, &[]), bind(portal, ""), execute(portal, 1), SYNC], "1, 2, D 1, s, Z I"),
                (vec![execute(portal, 1), SYNC], "E 34000, Z I"),
            ]).await;
        }
        wire.holds([
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![parse("", THREE, &[]), bind("", ""), execute("", 1), SYNC], "1, 2, D 1, s, Z T"),
            (vec![query("SELECT 9")], "T, D 9, C SELECT 1, Z T"),
            (vec![execute("", 1), SYNC], "E 34000, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        for (ends, answered) in [
            (vec![query("COMMIT; BEGIN")], "C COMMIT, C BEGIN, Z T"),
            (vec![query("ROLLBACK; BEGIN")], "C ROLLBACK, C BEGIN, Z T"),
            (vec![query("COMMIT AND CHAIN")], "C COMMIT, Z T"),
            (vec![query("ROLLBACK AND CHAIN")], "C ROLLBACK, Z T"),
            (vec![parse("", "COMMIT", &[]), bind("", ""), execute("", 0), parse("", "BEGIN", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, C COMMIT, 1, 2, C BEGIN, Z T"),
        ] {
            wire.holds([
                (vec![query("BEGIN")], "C BEGIN, Z T"),
                (vec![parse("", THREE, &[]), bind("p", ""), execute("p", 1), SYNC], "1, 2, D 1, s, Z T"),
                (ends, answered),
                (vec![execute("p", 1), SYNC], "E 34000, Z E"),
                (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            ]).await;
        }
        wire.close();
    }

    /// A ROLLBACK TO a savepoint ends the portals made since it, and leaves those made before. One made since a savepoint that
    /// was released is of the savepoint before that.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rollback_to_a_savepoint_ends_the_portals_made_since() {
        let mut wire = Wire::open().await;
        let begun = |portal: &str| vec![parse("", THREE, &[]), bind(portal, ""), execute(portal, 1), SYNC];
        wire.holds([
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (begun("before"), "1, 2, D 1, s, Z T"),
            (vec![query("SAVEPOINT a")], "C SAVEPOINT, Z T"),
            (begun("since"), "1, 2, D 1, s, Z T"),
            (vec![query("ROLLBACK TO a")], "C ROLLBACK, Z T"),
            (vec![execute("before", 1), SYNC], "D 2, s, Z T"),
            (vec![execute("since", 1), SYNC], "E 34000, Z E"),
            (vec![query("ROLLBACK TO a; SAVEPOINT b")], "C ROLLBACK, C SAVEPOINT, Z T"),
            (begun("since"), "1, 2, D 1, s, Z T"),
            (vec![query("RELEASE b; SAVEPOINT b; ROLLBACK TO b")], "C RELEASE, C SAVEPOINT, C ROLLBACK, Z T"),
            (vec![execute("since", 1), SYNC], "D 2, s, Z T"),
            (vec![query("ROLLBACK TO a")], "C ROLLBACK, Z T"),
            (vec![execute("since", 1), SYNC], "E 34000, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// The unnamed statement lasts past a Sync, until a simple Query; a named one, as long as its connection.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_simple_query_ends_the_unnamed_statement() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![parse("", "SELECT 1", &[]), parse("n", "SELECT 2", &[]), SYNC], "1, 1, Z I"),
            (vec![bind("", ""), execute("", 0), SYNC], "2, D 1, C SELECT 1, Z I"),
            (vec![query("SELECT 3")], "T, D 3, C SELECT 1, Z I"),
            (vec![bind("", ""), SYNC], "E 26000, Z I"),
            (vec![bind("", "n"), execute("", 0), SYNC], "2, D 2, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// An Execute that asks for fewer rows than none is given them all, and so is one that asks for as many as can be said
    /// (JDBC's `setMaxRows`), which costs no memory for the rows that aren't there.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_execute_for_any_number_of_rows_reads_every_row() {
        let mut wire = Wire::open().await;
        for rows in [-1, i32::MAX] {
            wire.holds([(vec![parse("", THREE, &[]), bind("", ""), execute("", rows), SYNC], "1, 2, D 1, D 2, D 3, C SELECT 3, Z I")]).await;
        }
        wire.close();
    }

    /// A portal is run once: read to its end it answers no more rows, and one whose statement answers none isn't run again
    /// (55000), as in Postgres.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_portal_is_run_once() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.holds([
            (vec![parse("", "SELECT 1", &[]), bind("", ""), execute("", 0), execute("", 0), SYNC], "1, 2, D 1, C SELECT 1, C SELECT 0, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![parse("", "INSERT INTO t VALUES (1)", &[]), bind("", ""), execute("", 0), execute("", 0), SYNC], "1, 2, C INSERT 0 1, E 55000, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// A portal read in part goes no further once its transaction failed (25P02), and on from where it was after a ROLLBACK TO
    /// a savepoint taken since.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_transactions_portal_goes_no_further() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![parse("", THREE, &[]), bind("p", ""), execute("p", 1), SYNC], "1, 2, D 1, s, Z T"),
            (vec![query("SAVEPOINT s")], "C SAVEPOINT, Z T"),
            (vec![query("SELECT 1/0")], "E 22012, Z E"),
            (vec![execute("p", 1), SYNC], "E 25P02, Z E"),
            (vec![query("ROLLBACK TO s")], "C ROLLBACK, Z T"),
            (vec![execute("p", 1), SYNC], "D 2, s, Z T"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// Each connection has a number of its own: the one its client is told, `pg_backend_pid()` says, and `pg_stat_activity`
    /// lists it by, with whose it is and what it does, until it ends.
    #[cfg(unix)]
    #[tokio::test]
    async fn each_connection_is_listed_by_its_own_number() {
        let mut one = Wire::open().await;
        let mut two = one.beside("ann").await;
        let (own, other) = (one.pid(), two.pid());
        assert_ne!(own, other);
        for (wire, pid) in [(&mut one, own), (&mut two, other)] {
            assert_eq!(wire.sql("SELECT pg_backend_pid()").await, [pid.to_string()]);
        }
        for sql in ["SET application_name = 'till'", "BEGIN", "SELECT 7"] {
            two.sql(sql).await;
        }
        let of = |what: &str| format!("SELECT {what} FROM pg_stat_activity WHERE pid = {other}");
        assert_eq!(one.sql(&of("usename || '|' || application_name || '|' || client_addr || '|' || state || '|' || query")).await, ["ann|till|127.0.0.1|idle in transaction|SELECT 7"]);
        assert_eq!(one.sql(&of("datname = current_database() AND backend_start <= query_start AND query_start <= state_change")).await, ["t"]);
        two.ask(&[query("SELECT 1/0")]).await;
        assert_eq!(one.sql(&of("state")).await, ["idle in transaction (aborted)"]);
        two.sql("ROLLBACK").await;
        assert_eq!(one.sql(&of("state")).await, ["idle"]);
        assert_eq!(one.sql("SELECT state || '|' || query FROM pg_stat_activity WHERE pid = pg_backend_pid()").await, ["active|SELECT state || '|' || query FROM pg_stat_activity WHERE pid = pg_backend_pid()"]);
        two.send(&[('X', vec![])]).await;
        while !one.sql(&of("pid")).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        one.close();
    }

    /// `pg_cancel_backend` stops what the connection of that number runs, and `pg_terminate_backend` ends the connection, at
    /// work or idle, its client told so, and its transaction with it. A number no connection has is warned of.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_connection_is_stopped_and_ended_by_its_number() {
        let mut one = Wire::open().await;
        one.sql("CREATE TABLE t (id INT PRIMARY KEY)").await;
        one.sql("INSERT INTO t VALUES (1)").await;
        for (stops, end, said) in [("pg_cancel_backend", 'Z', "E 57014, Z I"), ("pg_terminate_backend", END, "FATAL 57P01, end")] {
            let mut two = one.beside("u").await;
            two.send(&[query("SELECT pg_sleep(60)")]).await;
            let state = format!("SELECT state FROM pg_stat_activity WHERE pid = {}", two.pid());
            while one.sql(&state).await != ["active"] {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(one.sql(&format!("SELECT {stops}({})", two.pid())).await, ["t"]);
            assert_eq!(two.heard(end).await, said, "{stops}");
        }
        let mut idle = one.beside("u").await;
        for sql in ["BEGIN", "DELETE FROM t"] {
            idle.sql(sql).await;
        }
        assert_eq!(one.sql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state LIKE 'idle in%'").await, ["t"]);
        assert_eq!(idle.heard(END).await, "FATAL 57P01, end");
        assert_eq!(one.sql("DELETE FROM t WHERE id = 1 RETURNING id").await, ["1"], "the row its transaction held is another's to write");
        let said = one.ask(&[query("SELECT pg_terminate_backend(0)")]).await;
        assert_eq!(line(&said), "T, D f, C SELECT 1");
        assert!(said.iter().any(|(kind, body)| *kind == 'N' && field(body, "M") == "PID 0 is not a PostgreSQL backend process"));
        one.close();
    }

    /// A cancel request stops a portal that is read on (JDBC's fetchSize, then `Statement.cancel()`), not only the Execute that
    /// ran its query.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_request_stops_a_portal_that_is_read_on() {
        let mut wire = Wire::open().await;
        wire.sql("BEGIN").await;
        let said = wire.ask(&[parse("", "SELECT * FROM generate_series(1, 5000000)", &[]), bind("p", ""), execute("p", 1), SYNC]).await;
        assert_eq!((refused(&said), said.last().map(|(kind, _)| *kind)), (None, Some('s')));
        wire.send(&[execute("p", 0), SYNC]).await;
        wire.heard('D').await; // (its rows are on their way, and wait for a client that reads no more of them)
        wire.cancel().await;
        let rest = wire.heard('Z').await;
        assert!(rest.ends_with(", E 57014, Z E"), "{}", &rest[rest.len().saturating_sub(100)..]);
        wire.holds([(vec![query("ROLLBACK")], "C ROLLBACK, Z I")]).await;
        wire.close();
    }

    /// A portal whose rows failed while its client read none of them (the harness's `answers_big` stops them at the idle limit)
    /// gives those made by then, a part an Execute, then says why, though each Ready says its transaction failed; and what
    /// follows is refused for that.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_portal_stopped_while_it_waited_says_why_at_a_later_execute() {
        let mut wire = Wire::open().await;
        wire.sql("BEGIN").await;
        // (a batch is past the size an answer is gathered whole up to, `query::stream_bytes`: its rows go from the first one, made
        // two parts ahead of its client, whichever of the plan's parts runs ahead of the others on a busy machine)
        let sql = "SELECT 1 / (x - 250000), rpad(x::text, 200) FROM generate_series(1, 5000000) AS g(x)";
        let mut sent = vec![parse("", sql, &[]), bind("p", "")];
        let (mut rows, mut unheard) = (0, 0);
        let why = loop {
            sent.extend([execute("p", 5000), SYNC]);
            wire.send(&std::mem::take(&mut sent)).await;
            let said = wire.until('Z').await;
            rows += said.iter().filter(|(kind, _)| *kind == 'D').count();
            if let Some(why) = refused(&said) {
                break why;
            }
            let end = line(&said[said.len() - 2..]);
            assert!(["s, Z T", "s, Z E"].contains(&end.as_str()), "{end}");
            unheard += usize::from(end == "s, Z E");
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        // (the rows made by then may hold some from past the one that fails: a spread query's batches come in the order they are made)
        assert!(why == "22012" && unheard > 0 && rows < 1_000_000, "{why} after {rows} rows, {unheard} parts of them since they failed");
        wire.holds([(vec![execute("p", 1), SYNC], "E 25P02, Z E"), (vec![query("ROLLBACK")], "C ROLLBACK, Z I")]).await;
        wire.close();
    }

    /// A cancel request or a timeout that comes while a write's commit is on its way, an INSERT's or a transaction's, hears what
    /// the commit answers, as Postgres's does: "canceled" of a row that is in had its client write it again (H7). One that comes
    /// before the commit stops it, with nothing written.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_stop_while_a_commit_is_on_its_way_hears_what_it_answers() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        let app = wire.door.app().clone();
        let seq = app.seq.clone().expect("it leads its lake");
        let moment = || tokio::time::sleep(Duration::from_millis(300));
        for n in 0..4 {
            let (sql, said) = match n % 2 {
                0 => (format!("INSERT INTO t VALUES ({n})"), "C INSERT 0 1, Z I"),
                _ => (format!("BEGIN; INSERT INTO t VALUES ({n}); COMMIT"), "C BEGIN, C INSERT 0 1, C COMMIT, Z I"),
            };
            wire.sql(if n < 2 { "SET statement_timeout = 0" } else { "SET statement_timeout = '100ms'" }).await;
            let held = seq.hold(&["t".to_string()]).await.unwrap(); // (its rows wait at the sequencer until this goes)
            wire.send(&[query(&sql)]).await;
            moment().await;
            if n < 2 {
                wire.cancel().await;
                moment().await;
            }
            drop(held);
            assert_eq!(wire.heard('Z').await, said, "{sql}");
        }
        wire.sql("SET statement_timeout = 0; BEGIN; INSERT INTO t VALUES (9)").await;
        let busy = app.lock.lock().await; // (the COMMIT waits for the lake's lock, its commit not made yet)
        wire.send(&[query("COMMIT")]).await;
        moment().await;
        wire.cancel().await;
        assert!(wire.heard('Z').await.starts_with("E 57014, Z "));
        drop(busy);
        moment().await;
        wire.ask(&[query("ROLLBACK")]).await;
        assert_eq!(wire.sql("SELECT a FROM t ORDER BY a").await, ["0", "1", "2", "3"]);
        wire.close();
    }

    /// A RETURNING's rows are all that is left of a write that is in: a cancel request that comes while their client reads them,
    /// in one answer or on in a portal, hears them to the last, however long it takes ("canceled", its client wrote them again:
    /// 12-22). A stop that comes while they are worked out, a timeout's here, comes before the write lands, and nothing is in,
    /// as in Postgres; nor where a transaction holds the write.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_returnings_rows_are_heard_to_the_last_once_its_write_is_in() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE t (a INT)", "INSERT INTO t SELECT * FROM generate_series(1, 3000)", "CREATE TABLE s (a INT)", "SET statement_timeout = '500ms'"] {
            wire.sql(sql).await;
        }
        wire.holds([(vec![query("INSERT INTO s VALUES (1) RETURNING pg_sleep(7) IS NOT NULL")], "E 57014, Z I")]).await;
        wire.sql("SET statement_timeout = 0").await;
        assert!(wire.sql("SELECT a FROM s").await.is_empty(), "stopped as its rows were worked out: not in");
        // (read past the 5 s that a statement whose commit is in has to end by itself, `landing::MOMENT`)
        wire.send(&[query("UPDATE t SET a = a RETURNING repeat('x', 1000)")]).await;
        wire.heard('D').await;
        wire.cancel().await;
        tokio::time::sleep(Duration::from_millis(5500)).await;
        let rest = wire.until('Z').await;
        assert_eq!((refused(&rest), rows_in(&rest)), (None, 2999), "one answer, read slowly");
        for (begun, left) in [(vec![], (None, 2998)), (vec![query("BEGIN")], (Some("57014".to_string()), 0))] {
            let update = [parse("", "UPDATE t SET a = a + 1 RETURNING repeat('x', 1000)", &[]), bind("p", ""), execute("p", 1), FLUSH];
            wire.send(&[&begun[..], &update].concat()).await;
            let said = wire.until('s').await;
            assert_eq!((refused(&said), rows_in(&said)), (None, 1), "{}", line(&said));
            wire.send(&[execute("p", 0), SYNC]).await;
            wire.heard('D').await; // (the rest are on their way, more of them than its socket holds, to a client that reads no more yet)
            wire.cancel().await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let rest = wire.until('Z').await;
            match &left {
                (None, rows) => assert_eq!((refused(&rest), rows_in(&rest)), (None, *rows)),
                (code, _) => assert_eq!(refused(&rest), *code),
            }
        }
        wire.sql("ROLLBACK").await;
        assert_eq!(wire.sql("SELECT sum(a) FROM t").await, [(3000 * 3001 / 2 + 3000).to_string()], "the first is in, the second isn't");
        wire.close();
    }

    /// What lands statements sent as one, and a COMMIT, waits for the lake's lock where another change holds it: a cancel
    /// request ends that wait, with nothing written, and lets go of the row locks, which the client's next try asks for (they
    /// stood for a lease's 60 s).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_request_ends_a_landings_wait_and_lets_go_of_its_rows() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE t (a INT)", "CREATE TABLE k (id INT PRIMARY KEY, v INT)", "INSERT INTO k VALUES (1, 0)"] {
            wire.sql(sql).await;
        }
        let app = wire.door.app().clone();
        let one = |sql: &str| [parse("", sql, &[]), bind("", ""), execute("", 0)];
        let pipeline = || [&one("INSERT INTO t VALUES (1)")[..], &one("UPDATE k SET v = v + 1 WHERE id = 1"), &[SYNC]].concat();
        let sent = [
            (vec![query("INSERT INTO t VALUES (1); UPDATE k SET v = v + 1 WHERE id = 1")], "C INSERT 0 1, E 57014, Z I"),
            (pipeline(), "1, 2, C INSERT 0 1, 1, 2, C UPDATE 1, E 57014, Z I"),
            (vec![query("BEGIN; UPDATE k SET v = v + 1 WHERE id = 1; COMMIT")], "C BEGIN, C UPDATE 1, E 57014, Z I"),
        ];
        let mut other = wire.beside("u").await;
        other.sql("SET lock_timeout = '5s'").await;
        for (n, (messages, said)) in sent.into_iter().enumerate() {
            let busy = app.lock.lock().await; // (as a long change of another table holds it)
            wire.send(&messages).await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            wire.cancel().await;
            assert_eq!(wire.heard('Z').await, said);
            drop(busy);
            assert_eq!(other.sql("UPDATE k SET v = v + 10 WHERE id = 1 RETURNING v").await, [(10 * (n + 1)).to_string()], "{said}: nothing written, its row free");
        }
        assert_eq!(wire.sql("SELECT count(*) FROM t").await, ["0"]);
        wire.close();
    }

    /// A timeout stops a statement that runs by itself among others as soon as one sent alone: what landed before it, as it
    /// began, was the others' (a stop waited 5 s for it to answer for them).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_statement_by_itself_among_others_is_stopped_at_once() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE t (a INT)", "SET statement_timeout = '300ms'"] {
            wire.sql(sql).await;
        }
        let t = std::time::Instant::now();
        wire.send(&[query("INSERT INTO t VALUES (1); CREATE TABLE s AS SELECT pg_sleep(60) AS a")]).await;
        assert_eq!(wire.heard('Z').await, "C INSERT 0 1, E 57014, Z I");
        assert!(t.elapsed() < Duration::from_secs(4), "{:?}", t.elapsed());
        assert_eq!(wire.sql("SELECT count(*) FROM t").await, ["1"], "what came before it had landed, as the error's detail says");
        wire.close();
    }

    /// A query whose answer goes in more pieces than its door has room for, so that one read in part waits for its client.
    #[cfg(unix)]
    const LONG: &str = "SELECT repeat('x', 100) FROM generate_series(1, 200000)";

    /// Reads `LONG`'s first ten rows in a transaction, and leaves its portal there.
    #[cfg(unix)]
    async fn half_read(wire: &mut Wire) {
        wire.send(&[query("BEGIN"), parse("", LONG, &[]), bind("p", ""), execute("p", 10), SYNC]).await;
        assert_eq!(wire.heard('Z').await, "C BEGIN, Z T");
        let read = wire.until('Z').await;
        assert_eq!((refused(&read), rows_in(&read)), (None, 10));
    }

    /// The rows left of the portal `half_read` left.
    #[cfg(unix)]
    async fn rest_of(wire: &mut Wire) -> (Option<String>, usize) {
        wire.send(&[execute("p", 0), SYNC]).await;
        let read = wire.until('Z').await;
        (refused(&read), rows_in(&read))
    }

    #[cfg(unix)]
    fn rows_in(said: &[Message]) -> usize { said.iter().filter(|(kind, _)| *kind == 'D').count() }

    /// Portals read in part on every turn their node has give their turns to who waits, a third client; read on, they take one
    /// again, one after another where there is one, and go on to their last row (H6).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_portal_read_in_part_gives_its_turn_to_who_waits() {
        for turns in ["2", "1"] {
            let mut wire = Wire::with(&[("PONDRA_QUERIES", turns)]).await;
            let (mut one, mut other) = (wire.beside("u").await, wire.beside("u").await);
            half_read(&mut one).await;
            half_read(&mut other).await;
            assert_eq!(wire.sql("SELECT count(*) FROM generate_series(1, 10)").await, ["10"]);
            let left = futures::join!(rest_of(&mut one), rest_of(&mut other));
            assert_eq!(left, ((None, 199_990), (None, 199_990)));
            wire.close();
        }
    }

    /// A `statement_timeout` counts what its statement runs, not what a client that reads its portal in parts does between two
    /// of them, as Postgres's does (it said 57014 of a portal left for longer than that). One that runs on past it is stopped.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_portal_read_in_parts_times_out_only_by_what_it_runs() {
        let mut wire = Wire::open().await;
        wire.sql("SET statement_timeout = '2s'").await;
        half_read(&mut wire).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(rest_of(&mut wire).await, (None, 199_990));
        wire.holds([
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![parse("", "SELECT pg_sleep(60)", &[]), bind("", ""), execute("", 1), SYNC], "1, 2, E 57014, Z I"),
        ]).await;
        wire.close();
    }

    /// A client that goes while its query runs stops it, whatever it said on its way out (a driver says goodbye), and its turn is
    /// another's: it held it until it had a row to write. One that goes while its write runs leaves that to its end, as
    /// Postgres does.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_client_that_went_stops_its_read_and_not_its_write() {
        let mut wire = Wire::with(&[("PONDRA_QUERIES", "1")]).await;
        wire.sql("CREATE TABLE t (a INT)").await;
        let moment = || tokio::time::sleep(Duration::from_millis(300));
        let slow = "SELECT pg_sleep(60)";
        for asks in [vec![query(slow)], vec![parse("", slow, &[]), bind("", ""), execute("", 0), SYNC]] {
            let mut gone = wire.beside("u").await;
            gone.send(&asks).await;
            moment().await;
            gone.send(&[('X', vec![])]).await;
            drop(gone);
            assert_eq!(wire.sql("SELECT count(*) FROM generate_series(1, 10)").await, ["10"]);
        }
        let mut gone = wire.beside("u").await;
        gone.send(&[query("BEGIN; INSERT INTO t VALUES (1)")]).await;
        assert_eq!(gone.heard('Z').await, "C BEGIN, C INSERT 0 1, Z T");
        let app = wire.door.app().clone();
        let busy = app.lock.lock().await; // (the COMMIT waits for the lake's lock, its commit not made yet)
        gone.send(&[query("COMMIT")]).await;
        moment().await;
        drop(gone);
        tokio::time::sleep(Duration::from_millis(2500)).await;
        drop(busy);
        for _ in 0..50 {
            if wire.sql("SELECT a FROM t").await == ["1"] {
                break;
            }
            moment().await;
        }
        assert_eq!(wire.sql("SELECT a FROM t").await, ["1"]);
        wire.close();
    }

    /// What can't be followed (a message of a kind there is none of, a length no message has) ends its connection, and its
    /// transaction with it: a row that one had locked is another's to write.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_message_that_cant_be_read_ends_its_connection_and_lets_its_locks_go() {
        use tokio::io::AsyncWriteExt;
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE r (id INT PRIMARY KEY, a INT)").await;
        wire.sql("INSERT INTO r VALUES (1, 1)").await;
        for unread in [b"!\0\0\0\x04", b"S\0\0\0\x03"] {
            let mut holder = wire.beside("u").await;
            holder.send(&[query("BEGIN; UPDATE r SET a = 2 WHERE id = 1")]).await;
            assert_eq!(holder.heard('Z').await, "C BEGIN, C UPDATE 1, Z T");
            wire.holds([(vec![query("SET lock_timeout = '100ms'; UPDATE r SET a = 3 WHERE id = 1")], "C SET, E 55P03, Z I")]).await;
            holder.socket.write_all(unread).await.unwrap();
            assert_eq!(holder.heard('Z').await, "FATAL 08P01, end");
            wire.holds([(vec![query("SET lock_timeout = '5s'; UPDATE r SET a = 3 WHERE id = 1")], "C SET, C UPDATE 1, Z I")]).await;
        }
        wire.close();
    }

    /// A client that hasn't signed in can't have the door gather more than 256 KB of it: the message that would is refused,
    /// and ends the connection. So does any that is no part of its sign-in, a Query too.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_client_that_hasnt_signed_in_may_send_only_so_much() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE USER ann PASSWORD 'ann-password-1' SUPERUSER").await;
        let mut ann = wire.beside("ann").await;
        ann.send(&[query(&" ".repeat(300_000))]).await;
        assert_eq!(ann.heard('Z').await, "FATAL 08P01, end");
        let mut ann = wire.beside("ann").await;
        ann.send(&[query("SELECT 1")]).await;
        assert_eq!(ann.heard('Z').await, "FATAL 08P01, end");
        wire.close();
    }

    /// Text that can begin no statement is refused at its Parse, as Postgres refuses it, so what a client sent behind it is
    /// dropped. A comment ahead of a statement, a query in parentheses and no text at all are taken.
    #[cfg(unix)]
    #[tokio::test]
    async fn text_that_begins_no_statement_is_refused_at_its_parse() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![parse("", "1", &[]), bind("", ""), execute("", 0), SYNC], "E 42601, Z I"),
            (vec![parse("", " -- one\n = 1", &[]), SYNC], "E 42601, Z I"),
            (vec![parse("", "'SELECT 1'", &[]), SYNC], "E 42601, Z I"),
            (vec![parse("", "/* one */ (SELECT 1)", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, D 1, C SELECT 1, Z I"),
            (vec![parse("", "", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, I, Z I"),
        ]).await;
        wire.close();
    }

    /// A refused Parse of the unnamed statement leaves none, as Postgres lets the one before it go first: a Bind behind it finds
    /// no statement, never the older one. One of a name leaves what the name had.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refused_parse_leaves_no_unnamed_statement() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![parse("", "SELECT 1", &[]), parse("p", "SELECT 2", &[]), SYNC], "1, 1, Z I"),
            (vec![parse("", "1", &[]), SYNC], "E 42601, Z I"),
            (vec![bind("", ""), execute("", 0), SYNC], "E 26000, Z I"),
            (vec![parse("p", "1", &[]), SYNC], "E 42601, Z I"),
            (vec![bind("", "p"), execute("", 0), SYNC], "2, D 2, C SELECT 1, Z I"),
            (vec![parse("", "SELECT 3", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, D 3, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A message whose turn panics ends in an error (XX000), and in a sign-in with the connection, as any error there does:
    /// its task goes on to say so, and to let its session go. (An empty password message: pgwire's SASL reader takes its
    /// fields unseen.)
    #[cfg(unix)]
    #[tokio::test]
    async fn a_message_whose_turn_panics_is_answered_as_an_error() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE USER ann PASSWORD 'ann-password-1' SUPERUSER").await;
        let mut ann = wire.beside("ann").await;
        ann.send(&[('p', vec![])]).await;
        assert_eq!(ann.heard('Z').await, "FATAL XX000, end");
        wire.close();
    }

    /// A panic in an Execute fails its transaction as any error does, and the connection goes on: at its ROLLBACK, the row the
    /// transaction had locked is another's to write.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_panic_in_an_execute_lets_its_transactions_locks_go() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE r (id INT PRIMARY KEY, a INT)").await;
        wire.sql("INSERT INTO r VALUES (1, 1)").await;
        let (mut holder, panics) = (wire.beside("u").await, crate::pg::PANICS);
        holder.send(&[query("BEGIN; UPDATE r SET a = 2 WHERE id = 1")]).await;
        assert_eq!(holder.heard('Z').await, "C BEGIN, C UPDATE 1, Z T");
        wire.holds([(vec![query("SET lock_timeout = '100ms'; UPDATE r SET a = 3 WHERE id = 1")], "C SET, E 55P03, Z I")]).await;
        holder.holds([
            (vec![parse("", "SELECT 1", &[]), bind(panics, ""), execute(panics, 0), SYNC], "1, 2, E XX000, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.holds([(vec![query("SET lock_timeout = '5s'; UPDATE r SET a = 3 WHERE id = 1")], "C SET, C UPDATE 1, Z I")]).await;
        assert_eq!(wire.sql("SELECT a FROM r").await, ["3"]);
        wire.close();
    }

    /// A session quiet for its `idle_session_timeout` is ended, but not one in a transaction, which has a limit of its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_idle_session_ends_unless_it_is_in_a_transaction() {
        let mut wire = Wire::open().await;
        wire.send(&[query("SET idle_session_timeout = '200ms'; BEGIN")]).await; // (in one Query: no time between them to be idle in)
        assert_eq!(wire.heard('Z').await, "C SET, C BEGIN, Z T");
        tokio::time::sleep(Duration::from_millis(500)).await;
        wire.send(&[query("SELECT 1")]).await;
        assert_eq!(wire.heard('Z').await, "T, D 1, C SELECT 1, Z T");
        wire.send(&[query("COMMIT")]).await;
        assert_eq!((wire.heard('Z').await, wire.heard('Z').await), ("C COMMIT, Z I".to_string(), "FATAL 57P05, end".to_string()));
        wire.close();
    }

    /// A Bind that says some of its values' formats, or some of its columns', and not all is refused (08P01), with a Describe
    /// before it or not: one says none, one for them all, or each. A statement that answers no rows takes any number.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_bind_with_too_few_formats_is_refused() {
        let mut wire = Wire::open().await;
        let one = [0u8, 0, 0, 1, b'1']; // (a value: its length, then `1`)
        let values = [&[0u8; 2][..], &2u16.to_be_bytes(), &[0; 4], &3u16.to_be_bytes(), &one, &one, &one, &[0; 2]].concat();
        let columns = [&[0u8; 6][..], &2u16.to_be_bytes(), &[0; 4]].concat();
        wire.holds([
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![parse("", "SELECT $1::int, $2::int, $3::int", &[]), ('B', values), execute("", 0), SYNC], "1, E 08P01, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![parse("", "SELECT 1, 2, 3", &[]), ('B', columns.clone()), execute("", 0), SYNC], "1, E 08P01, Z I"),
            (vec![parse("", "SELECT 1, 2, 3", &[]), ('D', b"S\0".to_vec()), ('B', columns.clone()), SYNC], "1, t, T, E 08P01, Z I"),
            (vec![parse("", "SELECT 1, 2", &[]), ('B', columns.clone()), execute("", 0), SYNC], "1, 2, D 1, C SELECT 1, Z I"),
            (vec![parse("", "SET statement_timeout = 0", &[]), ('B', columns), execute("", 0), SYNC], "1, 2, C SET, Z I"),
        ]).await;
        wire.close();
    }

    /// A cancel request ends whichever COPY … FROM STDIN of a Query waits for its client, not the first alone.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cancel_request_ends_a_querys_second_copy() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.send(&[query("COPY t FROM STDIN; COPY t FROM STDIN"), data("1\n"), DONE]).await;
        assert_eq!((wire.heard('C').await.as_str(), wire.heard('G').await.as_str()), ("G, C COPY 1", "G"));
        wire.cancel().await;
        assert_eq!(wire.heard('Z').await, "E 57014, Z I");
        wire.close();
    }

    /// Each DEALLOCATE of a Query lets its own statement go. So does a Close, after which a DEALLOCATE finds none.
    #[cfg(unix)]
    #[tokio::test]
    async fn every_deallocate_of_a_query_lets_its_statement_go() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![parse("a", "SELECT 1", &[]), parse("b", "SELECT 2", &[]), SYNC], "1, 1, Z I"),
            (vec![query("DEALLOCATE a; DEALLOCATE b")], "C DEALLOCATE, C DEALLOCATE, Z I"),
            (vec![bind("", "b"), SYNC], "E 26000, Z I"),
            (vec![bind("", "a"), SYNC], "E 26000, Z I"),
            (vec![parse("c", "SELECT 3", &[]), ('C', b"Sc\0".to_vec()), SYNC], "1, 3, Z I"),
            (vec![query("DEALLOCATE c")], "E 26000, Z I"),
        ]).await;
        wire.close();
    }

    /// A session whose client hasn't sent its Sync yet isn't idle, however long that takes: `idle_session_timeout` counts from
    /// a ReadyForQuery.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_session_that_waits_for_its_sync_isnt_idle() {
        let mut wire = Wire::open().await;
        wire.send(&[query("SET idle_session_timeout = '200ms'"), parse("", "SELECT 1", &[]), FLUSH]).await;
        assert_eq!(wire.heard('1').await, "C SET, Z I, 1");
        tokio::time::sleep(Duration::from_millis(500)).await;
        wire.send(&[bind("", ""), execute("", 0), SYNC]).await;
        assert_eq!(wire.heard('Z').await, "2, D 1, C SELECT 1, Z I");
        wire.close();
    }

    /// A message shorter than its fields isn't read on into the next one, which came with it: its client is told, not left
    /// waiting for the answer to a Sync that was read as a row count, and the next is read as itself. One with more than its
    /// fields is refused too, and either, once an error is told, is dropped with the rest before its Sync.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_message_shorter_than_its_fields_isnt_read_on_into_the_next() {
        let mut wire = Wire::open().await;
        for unfit in [('E', vec![0]), ('E', vec![0; 6]), ('P', b"\0SELECT 1\0".to_vec()), ('B', b"\0\0\0\x01".to_vec()), ('D', b"S".to_vec()), ('C', vec![])] {
            wire.holds([(vec![unfit, SYNC], "E 08P01, Z I")]).await;
        }
        wire.holds([
            (vec![('Q', vec![])], "E 08P01, Z I"),
            (vec![('Q', b"SELECT 1".to_vec())], "E 08P01, Z I"),
            (vec![('S', vec![0])], "E 08P01, Z I"),
            (vec![bind("", "nope"), ('E', vec![0]), SYNC], "E 26000, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![('E', vec![0]), SYNC], "E 08P01, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// A client past `max_connections` is told so and let go before it is asked who it is, and the next is served once one has
    /// gone; a cancel request takes no place.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_client_past_the_most_is_refused() {
        let first = Wire::open().await;
        let registry = pg::cancels_among(&Arc::new(crate::backends::Places::of(2)));
        let door = Arc::new(pg::Door::new(first.door.app().clone(), None, crate::tls::listening(), registry));
        let (mut one, two) = (Wire::enter(door.clone(), first.marks.clone(), "a").await, Wire::enter(door.clone(), first.marks.clone(), "b").await);
        let hello = b"\0\x03\0\0user\0c\0\0";
        let said = Wire::knock(door.clone(), first.marks.clone(), hello).await.until(END).await;
        let [('E', error), (END, _)] = &said[..] else { panic!("{said:?}") };
        assert_eq!((field(error, "S"), field(error, "C"), field(error, "M")), ("FATAL".into(), "53300".into(), "sorry, too many clients already".into()));
        two.cancel().await;
        assert_eq!(one.sql("SELECT 1").await, ["1"], "those who are in go on");
        drop(two);
        while !Wire::knock(door.clone(), first.marks.clone(), hello).await.heard('Z').await.ends_with("Z I") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let most = crate::env::text("PONDRA_MAX_CONNECTIONS");
        for sql in ["SHOW max_connections", "SELECT current_setting('max_connections')", "SELECT setting FROM pg_settings WHERE name = 'max_connections'"] {
            assert_eq!(one.sql(sql).await, [most.as_str()], "{sql}");
        }
        assert_eq!(refused(&one.ask(&[query("SET max_connections = 10")]).await).as_deref(), Some("55P02"));
        first.close();
    }

    /// A `SELECT … FOR UPDATE` outside a transaction meets a row another one holds as one inside a transaction does: refused with
    /// NOWAIT or past `lock_timeout` (55P03), else answered once that one ends, as it left the row, with its own locks let go.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_locking_read_alone_waits_for_the_rows_holder() {
        let mut holder = Wire::open().await;
        let mut wire = holder.beside("w").await;
        holder.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)").await;
        holder.sql("INSERT INTO t VALUES (1, 10), (2, 20)").await;
        holder.holds([(vec![query("SELECT v FROM t WHERE id = 1 FOR UPDATE")], "T, D 10, C SELECT 1, Z I")]).await;
        holder.sql("BEGIN").await;
        assert_eq!(holder.sql("SELECT v FROM t WHERE id = 1 FOR UPDATE").await, ["10"]);
        wire.sql("SET lock_timeout = '50ms'").await;
        let sent = |sql: &str| vec![parse("", sql, &[]), bound("", 0, &[Some(b"1")], 0), execute("", 0), SYNC];
        wire.holds([
            (vec![query("SELECT v FROM t WHERE id = 1 FOR UPDATE NOWAIT")], "E 55P03, Z I"),
            (vec![query("SELECT v FROM t WHERE id = 1 FOR SHARE")], "E 55P03, Z I"),
            (sent("SELECT v FROM t WHERE id = $1 FOR UPDATE"), "1, 2, E 55P03, Z I"),
            (vec![query("SELECT v FROM t WHERE id = 2 FOR UPDATE NOWAIT")], "T, D 20, C SELECT 1, Z I"),
            (vec![query("SELECT v FROM t WHERE id = 1")], "T, D 10, C SELECT 1, Z I"),
            (vec![query("SELECT 'for update'")], "T, D for update, C SELECT 1, Z I"),
        ]).await;
        wire.sql("SET lock_timeout = 0").await;
        wire.send(&[query("SELECT v FROM t WHERE id = 1 FOR UPDATE")]).await;
        holder.sql("UPDATE t SET v = 11 WHERE id = 1").await;
        holder.sql("COMMIT").await;
        assert_eq!(wire.heard('Z').await, "T, D 11, C SELECT 1, Z I");
        holder.holds([(vec![query("SELECT v FROM t WHERE id = 1 FOR UPDATE NOWAIT")], "T, D 11, C SELECT 1, Z I")]).await;
        wire.sql("SET default_transaction_read_only = on").await;
        assert_eq!(refused(&wire.ask(&[query("SELECT v FROM t WHERE id = 1 FOR UPDATE")]).await).as_deref(), Some("25006"));
        holder.close();
    }

    /// What no row lock is taken for (a join, a view) is a plain read outside a transaction, whose locks Postgres lets go as it ends,
    /// and refused by name inside one, which would go on as if it held them. A lock clause in a subquery is refused in both.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_locking_read_that_locks_nothing_is_a_plain_one_outside_a_transaction() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)", "CREATE TABLE o (id BIGINT PRIMARY KEY, w BIGINT)", "INSERT INTO t VALUES (1, 10), (2, 20)", "INSERT INTO o VALUES (1, 5)", "CREATE VIEW seen AS SELECT id, v FROM t WHERE v > 10"] {
            wire.sql(sql).await;
        }
        for (sql, answer) in [
            ("SELECT s.v + o.w FROM (SELECT * FROM t) AS s JOIN o ON s.id = o.id FOR UPDATE", "15"),
            ("SELECT v FROM (SELECT * FROM t WHERE id = 1) AS s FOR UPDATE NOWAIT", "10"),
            ("SELECT v FROM seen FOR UPDATE", "20"),
        ] {
            wire.holds([
                (vec![query(sql)], format!("T, D {answer}, C SELECT 1, Z I").as_str()),
                (vec![query("BEGIN")], "C BEGIN, Z T"),
                (vec![query(sql)], "E 0A000, Z E"),
                (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            ]).await;
        }
        wire.holds([
            (vec![query("SELECT v FROM (SELECT v FROM t WHERE id = 1 FOR UPDATE) AS one")], "T, D 10, C SELECT 1, Z I"), // (a part that locks: `with_writes`)
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query("SELECT t.v + o.w FROM t JOIN o ON t.id = o.id FOR UPDATE OF t NOWAIT")], "T, D 15, C SELECT 1, Z T"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// A RowDescription says of each column that is a table's own what `pg_attribute` does: the table's oid, the column's number,
    /// its type, that type's length and its typmod, in a Describe and in a Query alike; of an expression, none of its table.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_column_goes_with_its_table_and_its_number() {
        let numbers = |said: &[Message]| -> Vec<String> {
            let Some((_, body)) = said.iter().find(|(kind, _)| *kind == 'T') else { panic!("{}", line(said)) };
            let (mut rest, mut out) = (&body[2..], vec![]);
            while !rest.is_empty() {
                let (_, after) = rest.split_at(rest.iter().position(|b| *b == 0).unwrap() + 1);
                let small = |at: usize| i16::from_be_bytes([after[at], after[at + 1]]);
                let large = |at: usize| i32::from_be_bytes(after[at..at + 4].try_into().unwrap());
                out.push(format!("{} {} {} {} {}", large(0), small(4), large(6), small(10), large(12)));
                rest = &after[18..];
            }
            out
        };
        let mut wire = Wire::open().await;
        wire.sql("CREATE TYPE mood AS ENUM ('sad', 'ok')").await;
        wire.sql("CREATE TABLE t (id BIGINT PRIMARY KEY, n NUMERIC(10,2), v VARCHAR(5), d DATE, ok BOOLEAN, u UUID, ts TIMESTAMP, m mood, i INT[], s TEXT)").await;
        wire.sql("CREATE VIEW w AS SELECT v AS name, n FROM t").await;
        let listed = "SELECT attrelid, attnum, atttypid, attlen, atttypmod FROM pg_attribute WHERE attnum > 0 AND attrelid = (SELECT oid FROM pg_class WHERE relname = 't') ORDER BY attnum";
        let text = |c: Option<Vec<u8>>| String::from_utf8(c.unwrap_or_default()).unwrap();
        let all: Vec<String> = wire.ask(&[query(listed)]).await.iter().filter(|(kind, _)| *kind == 'D').map(|(_, row)| cells(row).into_iter().map(text).collect::<Vec<_>>().join(" ")).collect();
        assert_eq!(all.len(), 10);
        for sql in ["SELECT * FROM t", "SELECT * FROM t WHERE id = 1", "SELECT x.* FROM (SELECT * FROM t) AS x"] {
            assert_eq!(numbers(&wire.ask(&[query(sql)]).await), all, "{sql}");
            assert_eq!(numbers(&wire.ask(&[parse("", sql, &[]), bind("", ""), ('D', b"S\0".to_vec()), ('D', b"P\0".to_vec()), execute("", 0), SYNC]).await), all, "{sql}, described");
        }
        let said = numbers(&wire.ask(&[query("SELECT n, n + 1, upper(v), id AS x FROM t")]).await);
        assert_eq!((&said[0], &said[3]), (&all[1], &all[0]));
        assert!(said[1].starts_with("0 0 1700 -1 -1") && said[2] == "0 0 25 -1 -1", "{said:?}");
        let view = numbers(&wire.ask(&[query("SELECT n FROM w")]).await);
        assert!(view[0].ends_with(" 2 1700 -1 655366") && !all.contains(&view[0]), "the view's own: {view:?}");
        wire.close();
    }

    /// A COPY's query, which this door reads by itself, is refused where it nests too deep, as any statement is (`balanced`): its
    /// tree, dropped level by level, ended the process.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_copys_query_too_deep_is_refused() {
        let mut wire = Wire::open().await;
        let copy = format!("COPY (SELECT {}) TO STDOUT", vec!["1"; 200_000].join(" + "));
        wire.holds([(vec![query(&copy)], "E 54001, Z I")]).await;
        wire.close();
    }

    /// `EXPLAIN (FORMAT JSON)` is one row of type json, the plan as Postgres's JSON has it, and `EXPLAIN EXECUTE` explains what a
    /// PREPARE or a Parse gave the name: together what sqlx's `query!` asks of the statement it parsed, its values all NULL,
    /// to learn which of its columns an outer join may leave NULL.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_explain_answers_json_and_explains_an_execute() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE a (k BIGINT PRIMARY KEY, n TEXT NOT NULL)", "CREATE TABLE b (k BIGINT PRIMARY KEY, n TEXT NOT NULL)", "INSERT INTO a VALUES (1, 'x'), (2, 'y')"] {
            wire.sql(sql).await;
        }
        wire.described("sqlx_s_1", "SELECT a.k, b.n AS x FROM a LEFT JOIN b ON a.k = b.k WHERE a.k = $1", &[]).await;
        let explain = "EXPLAIN (VERBOSE, FORMAT JSON) EXECUTE sqlx_s_1(NULL)";
        assert_eq!(wire.described("sqlx_s_2", explain, &[]).await, (vec![], vec!["json".to_string()]));
        let rows = wire.run("sqlx_s_2", 0, &[], 1).await.unwrap();
        let said: serde_json::Value = serde_json::from_slice(rows[0][0].as_deref().unwrap()).unwrap();
        let top = &said[0]["Plan"];
        assert_eq!((rows.len(), &top["Join Type"], &top["Output"]), (1, &"Left".into(), &serde_json::json!(["a.k", "b.n"])), "{said}");
        assert_eq!(top["Plans"][1]["Parent Relationship"], "Inner", "{said}");
        assert!(top["Plans"][1]["Output"].as_array().unwrap().contains(&"b.n".into()), "{said}");
        let plain = wire.sql("EXPLAIN (FORMAT JSON) SELECT n FROM a").await;
        let said: serde_json::Value = serde_json::from_str(&plain.join("\n")).unwrap();
        assert_eq!((&said[0]["Plan"]["Node Type"], &said[0]["Plan"]["Relation Name"]), (&"Seq Scan".into(), &"a".into()), "{said}");

        wire.sql("PREPARE p AS SELECT n FROM a WHERE k = $1").await;
        for explain in ["EXPLAIN EXECUTE p(1)", "EXPLAIN EXECUTE sqlx_s_1(1)", "EXPLAIN (COSTS on, FORMAT TEXT) SELECT n FROM a"] {
            let lines = wire.sql(explain).await;
            assert!(lines[0].contains("(cost=0.00.."), "{explain}: {lines:?}");
        }
        wire.holds([
            (vec![query("EXPLAIN EXECUTE nosuch")], "E 26000, Z I"),
            (vec![query("EXPLAIN (FORMAT nosuch) SELECT 1")], "E 22023, Z I"),
            (vec![query("EXPLAIN (FORMAT JSON, nosuch) SELECT 1")], "E 42601, Z I"),
        ]).await;
        wire.close();
    }

    /// A parameter's default that calls another function is a value like one the call gives, where the function is STRICT too,
    /// whose own look at its arguments (is any NULL?) read it before that function was put in.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_default_that_calls_a_function_is_taken_by_a_strict_one() {
        let mut wire = Wire::open().await;
        for sql in [
            "CREATE FUNCTION twice(x BIGINT) RETURNS BIGINT LANGUAGE sql AS 'select x * 2'",
            "CREATE FUNCTION plus(x BIGINT, y BIGINT DEFAULT twice(3)) RETURNS BIGINT LANGUAGE sql STRICT AS 'select x + y'",
            "CREATE FUNCTION again(x BIGINT DEFAULT plus(1)) RETURNS BIGINT LANGUAGE sql STRICT AS 'select x'",
        ] {
            wire.sql(sql).await;
        }
        for (sql, said) in [("SELECT plus(1)", "7"), ("SELECT plus(1, twice(1))", "3"), ("SELECT plus(NULL) IS NULL", "t"), ("SELECT plus(1, NULL) IS NULL", "t"), ("SELECT again()", "7")] {
            assert_eq!(wire.sql(sql).await, [said], "{sql}");
        }
        wire.close();
    }

    /// A SHOW's and an EXPLAIN's rows end in their word alone, as Postgres's, by either protocol; and an error and a notice say
    /// how grave they are in the field no server translates too (`V`), which postgres.js reads.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_answer_ends_and_an_error_is_graded_as_postgress() {
        let mut wire = Wire::open().await;
        for (sql, tag) in [("SHOW standard_conforming_strings", "SHOW"), ("show search_path;", "SHOW"), ("EXPLAIN SELECT 1", "EXPLAIN"), ("SELECT 1", "SELECT 1")] {
            for sent in [vec![query(sql)], vec![parse("", sql, &[]), bind("", ""), execute("", 0), SYNC]] {
                let said = line(&wire.ask(&sent).await);
                assert!(said.ends_with(&format!(", C {tag}")), "{sql}: {said}");
            }
        }
        let said = wire.ask(&[query("SELECT 1/0")]).await;
        let error = &said.iter().find(|(kind, _)| *kind == 'E').expect("an error").1;
        assert_eq!((field(error, "S"), field(error, "V")), ("ERROR".to_string(), "ERROR".to_string()));
        let said = wire.ask(&[query("COMMIT")]).await;
        let notice = &said.iter().find(|(kind, _)| *kind == 'N').expect("a warning").1;
        assert_eq!(field(notice, "V"), "WARNING");
        wire.close();
    }

    /// What a query makes ends as a SELECT of the rows it holds, a materialized view as a table, and in the statement's own words
    /// where IF NOT EXISTS left what was there, as in Postgres.
    #[cfg(unix)]
    #[tokio::test]
    async fn what_a_query_makes_ends_as_a_select_of_its_rows() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (id BIGINT, n BIGINT)").await;
        wire.sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)").await;
        wire.holds([
            (vec![query("CREATE MATERIALIZED VIEW v AS SELECT id, n FROM t WHERE n > 10")], "C SELECT 2, Z I"),
            (vec![parse("", "CREATE MATERIALIZED VIEW w AS SELECT n, count(*) AS c FROM t GROUP BY n", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, C SELECT 3, Z I"),
            (vec![query("CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT id, n FROM t")], "C CREATE MATERIALIZED VIEW, Z I"),
            (vec![query("CREATE TABLE c AS SELECT * FROM t")], "C SELECT 3, Z I"),
            (vec![query("CREATE TABLE IF NOT EXISTS c AS SELECT * FROM t")], "C CREATE TABLE AS, Z I"),
        ]).await;
        wire.close();
    }

    /// A write's own queries read Postgres's catalog as a SELECT does: an INSERT's and a CREATE TABLE AS's source, an UPDATE's
    /// values and its rows, a DELETE's, a MERGE's and a WITH's, on a table with a key and on one without, in a transaction
    /// and out of one, by either protocol (`'t'::regclass` was 42883, no such function).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_write_reads_postgress_catalog_as_a_select_does() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (id BIGINT)").await;
        let oid = wire.sql("SELECT 't'::regclass::oid").await.concat();
        for (table, key) in [("k", " PRIMARY KEY"), ("a", "")] {
            wire.sql(&format!("CREATE TABLE {table} (id BIGINT{key}, o BIGINT, s VARCHAR)")).await;
            let read = format!("SELECT id::text || ' ' || coalesce(o::text, '-') || ' ' || coalesce(s, '-') FROM {table} ORDER BY id");
            wire.sql(&format!("INSERT INTO {table} SELECT 1, 't'::regclass::oid, 't'::regclass::text")).await;
            wire.sql(&format!("INSERT INTO {table} VALUES (2, 't'::regclass::oid, 'x')")).await;
            wire.sql(&format!("INSERT INTO {table} (s, id) SELECT relname, 3 FROM pg_class WHERE oid = 't'::regclass")).await;
            assert_eq!(wire.sql(&read).await, [format!("1 {oid} t"), format!("2 {oid} x"), "3 - t".to_string()], "{table}");
            let insert = format!("INSERT INTO {table} (id, o) SELECT 4, 't'::regclass::oid");
            wire.holds([(vec![parse("", &insert, &[]), bind("", ""), execute("", 0), SYNC], "1, 2, C INSERT 0 1, Z I")]).await;
            wire.sql("BEGIN").await;
            wire.sql(&format!("UPDATE {table} SET o = 't'::regclass::oid WHERE id = 3")).await;
            wire.sql(&format!("UPDATE {table} SET s = 'u' WHERE id = 4 AND o = 't'::regclass")).await;
            wire.sql(&format!("DELETE FROM {table} WHERE id = 2 AND o = 't'::regclass")).await;
            wire.sql("COMMIT").await;
            assert_eq!(wire.sql(&read).await, [format!("1 {oid} t"), format!("3 {oid} t"), format!("4 {oid} u")], "{table}");
            wire.sql(&format!("UPDATE {table} SET s = 'w' WHERE id = 4 AND o = 't'::regclass")).await;
            wire.sql(&format!("DELETE FROM {table} WHERE id = 1 AND o = 't'::regclass")).await;
            wire.sql(&format!("MERGE INTO {table} USING (SELECT 3 AS id, 't'::regclass::text AS s) n ON {table}.id = n.id WHEN MATCHED THEN UPDATE SET s = 'm' || n.s")).await;
            wire.sql(&format!("WITH w AS (SELECT 5 AS id, 't'::regclass::oid AS o) INSERT INTO {table} (id, o) SELECT id, o FROM w")).await;
            assert_eq!(wire.sql(&read).await, [format!("3 {oid} mt"), format!("4 {oid} w"), format!("5 {oid} -")], "{table}");
        }
        wire.sql("CREATE TABLE c AS SELECT 't'::regclass::oid AS o, 't'::regclass::text AS s").await;
        assert_eq!(wire.sql("SELECT o::text || ' ' || s FROM c").await, [format!("{oid} t")]);
        wire.close();
    }

    /// VACUUM and DISCARD ALL, which Postgres runs in no transaction block, are refused among several statements sent as one
    /// Query, wherever they stand; alone they run, a comment around them or not.
    #[cfg(unix)]
    #[tokio::test]
    async fn what_runs_in_no_block_is_refused_among_several_statements() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![query("SELECT 1; DISCARD ALL")], "T, D 1, C SELECT 1, E 25001, Z I"),
            (vec![query("/* a */ vacuum; SELECT 1")], "E 25001, Z I"),
            (vec![query("DISCARD ALL;")], "C DISCARD ALL, Z I"),
            (vec![query("/* a */ VACUUM; -- b")], "C VACUUM, Z I"),
            (vec![query("DISCARD PLANS; SELECT 1")], "C DISCARD PLANS, T, D 1, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A first message of a protocol there is none of, and a password from a client that has signed in, are each told so before
    /// their connection ends.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_message_out_of_its_place_is_told_why_it_ends_its_connection() {
        let mut wire = Wire::open().await;
        let mut newer = Wire::knock(wire.door.clone(), wire.marks.clone(), b"\0\x04\0\0user\0u\0\0").await;
        let said = newer.until('Z').await;
        assert_eq!((line(&said).as_str(), field(&said[0].1, "M").as_str()), ("FATAL 0A000, end", "unsupported frontend protocol 4.0: server supports 3.0 to 3.2"));
        for kind in ['p', 'F'] {
            let mut late = wire.beside("u").await;
            late.send(&[(kind, b"password\0".to_vec())]).await;
            let said = late.until('Z').await;
            assert_eq!((line(&said).as_str(), field(&said[0].1, "M")), ("FATAL 08P01, end", format!("invalid frontend message type {}", kind as u8)));
        }
        wire.sql("SELECT 1").await;
        wire.close();
    }

    /// The door has the system ask whether a client on TCP that went quiet is still there (SO_KEEPALIVE): one whose machine went
    /// without a word would hold its transaction's locks, and its place, for good.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_client_gone_without_a_word_is_asked_after() {
        let wire = Wire::open().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let handle = std::os::fd::AsFd::as_fd(&socket).try_clone_to_owned().unwrap();
        wire.door.take(socket);
        assert!(tokio::net::TcpSocket::from_std_stream(handle.into()).keepalive().unwrap());
        wire.close();
    }

    /// A transaction its idle time ended ends its connection in Postgres's words, with what was dropped as the detail: it says
    /// nothing of a ROLLBACK, which this connection takes no more.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_idle_transactions_end_is_said_as_the_connections() {
        let mut wire = Wire::open().await;
        let mut idle = wire.beside("u").await;
        idle.sql("BEGIN; SET idle_in_transaction_session_timeout = '100ms'").await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        idle.send(&[query("SELECT 1")]).await;
        let said = idle.until('Z').await;
        assert_eq!(line(&said), "FATAL 25P03, end");
        assert_eq!(field(&said[0].1, "M"), "terminating connection due to idle-in-transaction timeout");
        let detail = field(&said[0].1, "D");
        assert!(detail.contains("its writes were dropped") && !detail.contains("ROLLBACK"), "{detail}");
        wire.sql("SELECT 1").await;
        wire.close();
    }

    /// The small statements Postgres's tools send answer as Postgres's: the code of an index, a table or a kind of type that isn't
    /// there, a unique index's tag, an unlogged table (made, and its query read, where the session's path says), a DEFERRABLE
    /// transaction, and the notice of a DROP … IF EXISTS that found nothing.
    #[cfg(unix)]
    #[tokio::test]
    async fn small_statements_answer_as_postgress() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![query("CREATE UNLOGGED TABLE t (a INT)")], "C CREATE TABLE, Z I"),
            (vec![query("CREATE UNIQUE INDEX t_a ON t (a)")], "C CREATE INDEX, Z I"),
            (vec![query("DROP INDEX nosuch")], "E 42704, Z I"),
            (vec![query("ALTER INDEX nosuch RENAME TO other")], "E 42P01, Z I"),
            (vec![query("ANALYZE t")], "C ANALYZE, Z I"),
            (vec![query("ANALYZE nosuch")], "E 42P01, Z I"),
            (vec![query("CREATE TYPE pair AS (a INT, b INT)")], "E 0A000, Z I"),
            (vec![query("BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY, DEFERRABLE")], "C BEGIN, Z T"),
            (vec![query("PREPARE TRANSACTION 'x'")], "E 0A000, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query("SAVEPOINT")], "E 42601, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        for (sql, said) in [
            ("DROP TABLE IF EXISTS nosuch", "table \"nosuch\" does not exist, skipping"),
            ("DROP VIEW IF EXISTS nosuch", "view \"nosuch\" does not exist, skipping"),
            ("DROP SCHEMA IF EXISTS nosuch", "schema \"nosuch\" does not exist, skipping"),
            ("DROP SEQUENCE IF EXISTS nosuch", "sequence \"nosuch\" does not exist, skipping"),
            ("DROP INDEX IF EXISTS nosuch, t_a", "index \"nosuch\" does not exist, skipping"),
        ] {
            let answer = wire.ask(&[query(sql)]).await;
            let notices: Vec<String> = answer.iter().filter(|(kind, _)| *kind == 'N').map(|(_, notice)| field(notice, "M")).collect();
            assert_eq!((refused(&answer), notices), (None, vec![said.to_string()]), "{sql}");
        }
        assert!(!wire.ask(&[query("DROP TABLE IF EXISTS t")]).await.iter().any(|(kind, _)| *kind == 'N'));
        // (in a schema that isn't there nothing is: alone, in a transaction, and beside one that is there, which goes)
        let gone = "schema \"nosuch\" does not exist, skipping";
        for sql in [
            "DROP TABLE IF EXISTS nosuch.t", "DROP TABLE IF EXISTS nosuch.t CASCADE", "DROP VIEW IF EXISTS nosuch.t", "DROP MATERIALIZED VIEW IF EXISTS nosuch.t", "DROP INDEX IF EXISTS nosuch.t",
            "DROP SEQUENCE IF EXISTS nosuch.t", "DROP TYPE IF EXISTS nosuch.t", "ALTER INDEX IF EXISTS nosuch.t RENAME TO u", "ALTER SEQUENCE IF EXISTS nosuch.t RESTART", "DROP TABLE IF EXISTS there, nosuch.t",
        ] {
            wire.sql("CREATE TABLE IF NOT EXISTS there (a INT)").await;
            for within in [false, true] {
                if within {
                    wire.sql("BEGIN").await;
                }
                let answer = wire.ask(&[query(sql)]).await;
                let notices: Vec<String> = answer.iter().filter(|(kind, _)| *kind == 'N').map(|(_, notice)| field(notice, "M")).collect();
                assert_eq!((refused(&answer), notices), (None, vec![gone.to_string()]), "{sql}");
                if within {
                    wire.sql("COMMIT").await;
                }
                assert_eq!(wire.sql("SELECT count(*) FROM pg_class WHERE relname = 'there'").await, [if sql.contains("there") { "0" } else { "1" }], "{sql}");
                wire.sql("CREATE TABLE IF NOT EXISTS there (a INT)").await;
            }
        }
        assert!(refused(&wire.ask(&[query("DROP TABLE nosuch.t")]).await).is_some());
        for sql in ["CREATE SCHEMA s", "SET search_path = s", "CREATE TABLE u (a INT)", "INSERT INTO u VALUES (7)", "CREATE UNLOGGED TABLE w AS SELECT a FROM u"] {
            wire.sql(sql).await;
        }
        assert_eq!(wire.sql("SELECT a FROM s.w").await, ["7"]);
        wire.close();
    }

    /// A transaction's list of indexes has the ones it made, none of a table it dropped, and those of a table it renamed under the new
    /// name: a migration that asks which index a column has (Django's) drops the right one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_transaction_lists_its_own_indexes() {
        let mut wire = Wire::open().await;
        for sql in ["CREATE TABLE a (id INT, k INT)", "CREATE INDEX a_k ON a (k)", "CREATE TABLE b (k INT)", "CREATE INDEX b_k ON b (k)"] {
            wire.sql(sql).await;
        }
        let list = "SELECT tablename || '.' || indexname || ' ' || (indexdef LIKE '% ON public.' || tablename || ' %') FROM pg_indexes ORDER BY 1";
        let named = "SELECT i.relname || ' ' || t.relname FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class t ON t.oid = x.indrelid ORDER BY 1";
        for (steps, lists, names) in [
            (vec!["CREATE INDEX a_id ON a (id, k)", "DROP TABLE b"], vec!["a.a_id true", "a.a_k true"], vec!["a_id a", "a_k a"]),
            (vec!["ALTER TABLE a RENAME TO c"], vec!["b.b_k true", "c.a_k true"], vec!["a_k c", "b_k b"]),
            (vec!["DROP TABLE b", "CREATE TABLE b (k INT)", "CREATE INDEX b_2 ON b (k)"], vec!["a.a_k true", "b.b_2 true"], vec!["a_k a", "b_2 b"]),
        ] {
            wire.sql("BEGIN").await;
            for sql in &steps {
                wire.sql(sql).await;
            }
            assert_eq!((wire.sql(list).await, wire.sql(named).await), (lists.iter().map(|s| s.to_string()).collect(), names.iter().map(|s| s.to_string()).collect()), "{steps:?}");
            wire.sql("ROLLBACK").await;
            assert_eq!(wire.sql(named).await, ["a_k a", "b_k b"], "{steps:?}");
        }
        wire.close();
    }

    /// A binary COPY of a query that casts to uuid sends the 16 bytes that a binary answer does, not the text's 36.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_binary_copy_sends_a_cast_uuid_as_its_bytes() {
        let mut wire = Wire::open().await;
        let said = wire.ask(&[query("COPY (SELECT '00112233-4455-6677-8899-aabbccddeeff'::uuid AS u) TO STDOUT (FORMAT binary)")]).await;
        assert_eq!(refused(&said), None);
        let sent: Vec<u8> = said.iter().filter(|(kind, _)| *kind == 'd').flat_map(|(_, body)| body.clone()).collect();
        let row: Vec<u8> = [0, 1, 0, 0, 0, 16].into_iter().chain((0..16).map(|i| i * 0x11)).collect(); // (one column, 16 bytes long)
        assert!(sent.windows(row.len()).any(|at| at == row), "{sent:x?}");
        wire.close();
    }

    /// What pg_dump writes of a serial column and of an identity (its sequence made alone and given to the column, the DEFAULT set
    /// from `nextval('…'::regclass)`, ADD GENERATED with its SEQUENCE NAME) makes columns that number on from its `setval`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_dumps_columns_number_on() {
        let mut wire = Wire::open().await;
        for sql in [
            "CREATE TABLE public.a (id integer NOT NULL, v text)",
            "CREATE SEQUENCE public.a_id_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1",
            "ALTER SEQUENCE public.a_id_seq OWNED BY public.a.id",
            "ALTER TABLE ONLY public.a ALTER COLUMN id SET DEFAULT nextval('public.a_id_seq'::regclass)",
            "INSERT INTO public.a VALUES (1, 'x'), (3, 'y')",
            "SELECT pg_catalog.setval('public.a_id_seq', 3, true)",
            "CREATE TABLE public.b (id bigint NOT NULL, v text)",
            "ALTER TABLE public.b ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (\n    SEQUENCE NAME public.b_ids\n    START WITH 1\n    INCREMENT BY 1\n    NO MINVALUE\n    NO MAXVALUE\n    CACHE 1\n)",
            "SELECT pg_catalog.setval('public.b_ids', 7, true)",
            "INSERT INTO a (v) VALUES ('z')",
            "INSERT INTO b (v) VALUES ('z')",
        ] {
            wire.sql(sql).await;
        }
        assert_eq!(wire.sql("SELECT max(id) FROM a").await, ["4"]);
        assert_eq!(wire.sql("SELECT id FROM b").await, ["8"]);
        assert_eq!(wire.sql("SELECT nextval('a_id_seq'::regclass)").await, ["5"]);
        wire.sql("CREATE TABLE c (n TEXT NOT NULL, i INT, d INT NOT NULL DEFAULT 1, k INT NOT NULL)").await;
        wire.holds([
            (vec![query("INSERT INTO b VALUES (1, 'given')")], "E 428C9, Z I"),
            (vec![query("ALTER TABLE b ALTER id ADD GENERATED BY DEFAULT AS IDENTITY")], "E 55000, Z I"),
            (vec![query("ALTER TABLE c ALTER i ADD GENERATED BY DEFAULT AS IDENTITY")], "E 55000, Z I"),
            (vec![query("ALTER TABLE c ALTER d ADD GENERATED BY DEFAULT AS IDENTITY")], "E 55000, Z I"),
            (vec![query("ALTER TABLE c ALTER n ADD GENERATED BY DEFAULT AS IDENTITY")], "E 22023, Z I"),
            (vec![query("ALTER TABLE c ALTER k ADD GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME a_id_seq)")], "E 42P07, Z I"),
            (vec![query("ALTER SEQUENCE a_id_seq OWNED BY nosuch.id")], "E 42P01, Z I"),
            (vec![query("ALTER SEQUENCE a_id_seq OWNED BY a.nosuch")], "E 42703, Z I"),
            (vec![query("ALTER SEQUENCE a_id_seq OWNED BY a")], "E 42601, Z I"),
            (vec![query("ALTER SEQUENCE b_ids OWNED BY a.id")], "E 0A000, Z I"),
        ]).await;
        wire.close();
    }

    /// A Parse of two statements is refused, and neither runs: what is put behind a `;` in a text runs nothing. A lone one's own
    /// `;`, one in a string, and a block's are no second statement.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_parse_takes_one_statement() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        let run = |sql: &str| vec![parse("", sql, &[]), bind("", ""), execute("", 0), SYNC];
        wire.holds([
            (run("INSERT INTO t VALUES (1); DROP TABLE t"), "E 42601, Z I"),
            (run("SELECT 1; ; SELECT 2;"), "E 42601, Z I"),
            (run("INSERT INTO t VALUES (2);"), "1, 2, C INSERT 0 1, Z I"),
            (run("SELECT a FROM t; ; -- all of it"), "1, 2, D 2, C SELECT 1, Z I"),
            (run("SELECT 'a;b' ;"), "1, 2, D a;b, C SELECT 1, Z I"),
            (run("BEGIN PRINT 'one'; PRINT 'two'; END"), "1, 2, C CALL, Z I"),
        ]).await;
        wire.close();
    }

    /// Text that isn't UTF-8 is refused (22021) and never read as U+FFFD: a Query's, a Parse's and its name's, a CopyFail's, and
    /// the names a client starts with. The numbers of a Parse's types aren't text.
    #[cfg(unix)]
    #[tokio::test]
    async fn text_that_isnt_utf8_is_refused() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (s TEXT)").await;
        let said = wire.ask(&[('Q', b"INSERT INTO t VALUES ('caf\xe9')\0".to_vec())]).await;
        let [('E', error)] = &said[..] else { panic!("{said:?}") };
        assert_eq!((field(error, "C").as_str(), field(error, "M").as_str()), ("22021", "invalid byte sequence for encoding \"UTF8\": 0xe9 0x27 0x29"));
        wire.holds([
            (vec![('P', b"\0SELECT '\xff'\0\0\0".to_vec()), bind("", ""), SYNC], "E 22021, Z I"),
            (vec![('P', b"\xff\0SELECT 1\0\0\0".to_vec()), SYNC], "E 22021, Z I"),
            (vec![parse("", "SELECT $1", &[1700]), SYNC], "1, Z I"),
            (vec![query("COPY t FROM STDIN"), ('f', b"\xff\0".to_vec())], "G, E 22021, Z I"),
            (vec![query("SELECT count(*) FROM t WHERE s <> 'caf\u{e9}'")], "T, D 0, C SELECT 1, Z I"),
        ]).await;
        for (first, answered) in [
            (&b"\0\x03\0\0user\0\xe9\0\0"[..], "FATAL 22021, end"),
            (b"\0\x03\0\0user\0u\0search_path\0\xe9\0\0", "FATAL 22021, end"),
            (b"\0\x03\0\0user\0u\0application_name\0\xe9\0\0", "R, K, Z I"),
        ] {
            assert_eq!(Wire::knock(wire.door.clone(), wire.marks.clone(), first).await.heard('Z').await, answered);
        }
        wire.close();
    }

    /// A Bind brings as many values as its statement takes, or is refused (08P01) with both counts; `$2` in a string is none of
    /// them, nor is one a PREPARE keeps for its EXECUTE, and a Describe counts them alike.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_bind_brings_as_many_values_as_its_statement_takes() {
        let mut wire = Wire::open().await;
        let one = Some(&b"1"[..]);
        wire.ask(&[parse("s", "SELECT $1::int + $2::int", &[]), SYNC]).await;
        for (values, words) in [(vec![one], "supplies 1"), (vec![one; 3], "supplies 3")] {
            let said = wire.ask(&[bound("s", 0, &values, 0), execute("", 0), SYNC]).await;
            let [('E', error)] = &said[..] else { panic!("{said:?}") };
            let words = format!("bind message {words} parameters, but prepared statement \"s\" requires 2");
            assert_eq!((field(error, "C"), field(error, "M")), ("08P01".to_string(), words));
        }
        wire.holds([
            (vec![bound("s", 0, &[one, one], 0), execute("", 0), SYNC], "2, D 2, C SELECT 1, Z I"),
            (vec![parse("", "SELECT 1", &[]), bound("", 0, &[one], 0), SYNC], "1, E 08P01, Z I"),
            (vec![parse("", "SELECT 1", &[23]), bind("", ""), SYNC], "1, E 08P01, Z I"),
            (vec![parse("", "", &[]), bound("", 0, &[one], 0), SYNC], "1, E 08P01, Z I"),
            (vec![parse("", "SELECT $1 || ' $2'", &[]), bound("", 0, &[one], 0), execute("", 0), SYNC], "1, 2, D 1 $2, C SELECT 1, Z I"),
            (vec![parse("", "PREPARE p AS SELECT $1::int + 1", &[]), bind("", ""), execute("", 0), SYNC], "1, 2, C PREPARE, Z I"),
        ]).await;
        assert_eq!(wire.sql("EXECUTE p(4)").await, ["5"]);
        assert_eq!(wire.described("", "SELECT ' $1'", &[]).await.0, Vec::<String>::new());
        wire.close();
    }

    /// A named statement and a named portal are made once (42P05, 42P03) until they are let go, the unnamed ones again each
    /// time. A failed transaction takes a Parse and a Bind of its end alone (25P02).
    #[cfg(unix)]
    #[tokio::test]
    async fn a_name_in_use_and_a_failed_transaction_are_refused_as_postgres_refuses_them() {
        let mut wire = Wire::open().await;
        wire.holds([
            (vec![parse("s", "SELECT 1", &[]), parse("s", "SELECT 2", &[]), SYNC], "1, E 42P05, Z I"),
            (vec![parse("", "SELECT 1", &[]), parse("", "SELECT 2", &[]), SYNC], "1, 1, Z I"),
            (vec![bind("p", "s"), bind("p", "s"), SYNC], "2, E 42P03, Z I"),
            (vec![bind("p", "s"), ('C', b"Pp\0".to_vec()), bind("p", "s"), bind("", "s"), bind("", "s"), SYNC], "2, 3, 2, 2, 2, Z I"),
            (vec![('C', b"Ss\0".to_vec()), parse("s", "SELECT 3", &[]), parse("end", "ROLLBACK", &[]), SYNC], "3, 1, 1, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query("SELECT 1/0")], "E 22012, Z E"),
            (vec![bind("", "s"), SYNC], "E 25P02, Z E"),
            (vec![parse("", "SELECT 1", &[]), SYNC], "E 25P02, Z E"),
            (vec![parse("", "COMMIT", &[]), parse("", "", &[]), SYNC], "1, 1, Z E"),
            (vec![bind("", "end"), execute("", 0), bind("", "s"), execute("", 0), SYNC], "2, C ROLLBACK, 2, D 3, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// COMMIT AND CHAIN commits and ROLLBACK AND CHAIN rolls back, each beginning the next transaction at once, with the
    /// access mode of the one it ends. An end that isn't built is refused, and a comment is none of its words: neither is
    /// answered as done with nothing done.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_chained_commit_commits_and_a_chained_rollback_rolls_back() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.holds([
            (vec![query("BEGIN; INSERT INTO t VALUES (1)")], "C BEGIN, C INSERT 0 1, Z T"),
            (vec![query("COMMIT AND CHAIN")], "C COMMIT, Z T"),
            (vec![query("INSERT INTO t VALUES (2)")], "C INSERT 0 1, Z T"),
            (vec![query("ROLLBACK AND CHAIN")], "C ROLLBACK, Z T"),
            (vec![query("COMMIT")], "C COMMIT, Z I"),
            (vec![query("SELECT a FROM t")], "T, D 1, C SELECT 1, Z I"),
            (vec![query("BEGIN READ ONLY; COMMIT AND CHAIN")], "C BEGIN, C COMMIT, Z T"),
            (vec![query("INSERT INTO t VALUES (3)")], "E 25006, Z E"),
            (vec![query("COMMIT AND CHAIN")], "C ROLLBACK, Z T"),
            (vec![query("ROLLBACK AND NO CHAIN")], "C ROLLBACK, Z I"),
            (vec![query("COMMIT AND CHAIN")], "E 25P01, Z I"),
            (vec![query("ROLLBACK AND CHAIN")], "E 25P01, Z I"),
            (vec![query("BEGIN -- the start")], "C BEGIN, Z T"),
            (vec![query("COMMIT PREPARED 'x'")], "E 0A000, Z E"),
            (vec![query("ROLLBACK -- the end")], "C ROLLBACK, Z I"),
        ]).await;
        wire.close();
    }

    /// A statement as a driver sends one: its Parse, its Bind and its Execute.
    #[cfg(unix)]
    fn step(sql: &str) -> Vec<Message> { vec![parse("", sql, &[]), bind("", ""), execute("", 0)] }

    /// What the tests below write is in these: `t`, which has no key, and `k`, which has one row, 10 under its key 1.
    #[cfg(unix)]
    async fn written_to(wire: &mut Wire) {
        for sql in ["CREATE TABLE t (a INT)", "CREATE TABLE k (id INT PRIMARY KEY, v INT)", "INSERT INTO k VALUES (1, 10)"] {
            wire.sql(sql).await;
        }
    }

    /// The statements of a Query are written together at its end, or not at all where one of them fails: in every line as
    /// Postgres 16 answers it. A BEGIN among them takes what came before it into its transaction, a COMMIT lands it, a
    /// ROLLBACK undoes it, and what follows either begins anew. None of them reads as in a transaction (`Z I`), nor does a word that needs one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_querys_statements_are_all_written_or_none() {
        let mut wire = Wire::open().await;
        written_to(&mut wire).await;
        wire.holds([
            (vec![query("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); SELECT count(*) FROM t")], "C INSERT 0 1, C INSERT 0 1, T, D 2, C SELECT 1, Z I"),
            (vec![query("INSERT INTO t VALUES (3); SELECT 1/0")], "C INSERT 0 1, E 22012, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 2, C SELECT 1, Z I"),
            (vec![query("UPDATE k SET v = 11 WHERE id = 1; INSERT INTO k VALUES (2, 20); SELECT v FROM k WHERE id = 1; INSERT INTO k VALUES (1, 0)")], "C UPDATE 1, C INSERT 0 1, T, D 11, C SELECT 1, E 23505, Z I"),
            (vec![query("SELECT v FROM k")], "T, D 10, C SELECT 1, Z I"),
            (vec![query("DELETE FROM k WHERE id = 1; INSERT INTO k VALUES (1, 12); INSERT INTO k VALUES (1, 13) ON CONFLICT (id) DO UPDATE SET v = excluded.v; SELECT v FROM k")], "C DELETE 1, C INSERT 0 1, C INSERT 0 1, T, D 13, C SELECT 1, Z I"),
        ]).await;
        // (a transaction's words among them)
        wire.holds([
            (vec![query("INSERT INTO t VALUES (3); BEGIN; INSERT INTO t VALUES (4)")], "C INSERT 0 1, C BEGIN, C INSERT 0 1, Z T"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![query("INSERT INTO t VALUES (3); BEGIN; SELECT 1/0")], "C INSERT 0 1, C BEGIN, E 22012, Z E"),
            (vec![query("COMMIT")], "C ROLLBACK, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 2, C SELECT 1, Z I"),
            (vec![query("INSERT INTO t VALUES (3); COMMIT; INSERT INTO t VALUES (4); SELECT 1/0")], "C INSERT 0 1, C COMMIT, C INSERT 0 1, E 22012, Z I"),
            (vec![query("INSERT INTO t VALUES (5); ROLLBACK; INSERT INTO t VALUES (6)")], "C INSERT 0 1, C ROLLBACK, C INSERT 0 1, Z I"),
            (vec![query("SELECT a FROM t ORDER BY a")], "T, D 1, D 2, D 3, D 6, C SELECT 4, Z I"),
            (vec![query("BEGIN; INSERT INTO t VALUES (7); COMMIT; INSERT INTO t VALUES (8); SELECT 1/0")], "C BEGIN, C INSERT 0 1, C COMMIT, C INSERT 0 1, E 22012, Z I"),
            (vec![query("INSERT INTO t VALUES (8); SAVEPOINT s")], "C INSERT 0 1, E 25P01, Z I"),
            (vec![query("INSERT INTO t VALUES (8); COMMIT AND CHAIN")], "C INSERT 0 1, E 25P01, Z I"),
            (vec![query("INSERT INTO t VALUES (8); BEGIN ISOLATION LEVEL REPEATABLE READ")], "C INSERT 0 1, E 25001, Z I"),
            (vec![query("INSERT INTO t VALUES (8); BEGIN READ ONLY; INSERT INTO t VALUES (9)")], "C INSERT 0 1, C BEGIN, E 25006, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 5, C SELECT 1, Z I"),
        ]).await;
        // (DDL among them too)
        wire.holds([
            (vec![query("CREATE TABLE u (a INT); INSERT INTO u VALUES (1); CREATE INDEX ui ON u (a); SELECT count(*) FROM u")], "C CREATE TABLE, C INSERT 0 1, C CREATE INDEX, T, D 1, C SELECT 1, Z I"),
            (vec![query("DROP TABLE u; SELECT 1/0")], "C DROP TABLE, E 22012, Z I"),
            (vec![query("ALTER TABLE u ADD COLUMN b INT; SELECT 1/0")], "C ALTER TABLE, E 22012, Z I"),
            (vec![query("SELECT * FROM u")], "T, D 1, C SELECT 1, Z I"),
            (vec![query("SELECT b FROM u")], "E 42703, Z I"),
            (vec![query("CREATE TABLE x AS SELECT 1 AS a; SELECT 1/0")], "C SELECT 1, E 22012, Z I"),
            (vec![query("SELECT a FROM x")], "E 42P01, Z I"),
        ]).await;
        wire.close();
    }

    /// The statements of a pipeline are written together at its Sync, or not at all where one of them fails or its client goes
    /// before it: in every line as Postgres 16 answers it. Nobody else reads them before it, and a writer of the same row waits
    /// for it, as for any transaction's. A Query sent with no Sync before it is part of the pipeline.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_pipelines_statements_are_all_written_at_its_sync_or_none() {
        let mut wire = Wire::open().await;
        written_to(&mut wire).await;
        let mut other = wire.beside("ann").await;
        let sent = |all: &[&str], then: Message| [all.iter().flat_map(|sql| step(sql)).collect(), vec![then]].concat();
        let ins = |n: u32| format!("INSERT INTO t VALUES ({n})");
        let (three, four, again) = (ins(3), ins(4), "INSERT INTO k VALUES (1, 0)");
        wire.holds([
            (sent(&[&ins(1), &ins(2)], SYNC), "1, 2, C INSERT 0 1, 1, 2, C INSERT 0 1, Z I"),
            (sent(&[&three, again, &four], SYNC), "1, 2, C INSERT 0 1, 1, 2, E 23505, Z I"),
            (sent(&[&three, "BEGIN", &four], SYNC), "1, 2, C INSERT 0 1, 1, 2, C BEGIN, 1, 2, C INSERT 0 1, Z T"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 2, C SELECT 1, Z I"),
            (sent(&[&three, "COMMIT", &four, again], SYNC), "1, 2, C INSERT 0 1, 1, 2, C COMMIT, 1, 2, C INSERT 0 1, 1, 2, E 23505, Z I"),
            (sent(&[&ins(5), "ROLLBACK", &ins(6)], SYNC), "1, 2, C INSERT 0 1, 1, 2, C ROLLBACK, 1, 2, C INSERT 0 1, Z I"),
            (vec![query("SELECT a FROM t ORDER BY a")], "T, D 1, D 2, D 3, D 6, C SELECT 4, Z I"),
        ]).await;
        // (its first, answered before its Sync)
        wire.send(&sent(&[&ins(7)], FLUSH)).await;
        assert_eq!(wire.heard('C').await, "1, 2, C INSERT 0 1");
        assert_eq!(other.sql("SELECT count(*) FROM t").await, ["4"]);
        wire.holds([(vec![SYNC], "Z I")]).await;
        assert_eq!(other.sql("SELECT count(*) FROM t").await, ["5"]);
        for (sql, answered, left) in [("SELECT 1/0", "E 22012, Z I", "5"), ("SELECT count(*) FROM t", "T, D 6, C SELECT 1, Z I", "6")] {
            wire.send(&sent(&[&ins(8)], FLUSH)).await;
            assert_eq!(wire.heard('C').await, "1, 2, C INSERT 0 1");
            wire.holds([(vec![query(sql)], answered)]).await;
            assert_eq!(other.sql("SELECT count(*) FROM t").await, [left], "after {sql}");
        }
        // (a row it changed)
        let more = "UPDATE k SET v = v + 1 WHERE id = 1";
        wire.send(&sent(&[more], FLUSH)).await;
        assert_eq!(wire.heard('C').await, "1, 2, C UPDATE 1");
        other.send(&[query(more)]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        wire.holds([(vec![SYNC], "Z I")]).await;
        assert_eq!(other.heard('Z').await, "C UPDATE 1, Z I");
        assert_eq!(wire.sql("SELECT v FROM k").await, ["12"]);
        // (one whose client goes: its row is free again)
        let mut gone = wire.beside("ben").await;
        gone.send(&sent(&[more], FLUSH)).await;
        assert_eq!(gone.heard('C').await, "1, 2, C UPDATE 1");
        drop(gone);
        wire.holds([(vec![query(more)], "C UPDATE 1, Z I"), (vec![query("SELECT v FROM k")], "T, D 13, C SELECT 1, Z I")]).await;
        wire.close();
    }

    /// What the statements sent as one wrote may be refused as it lands: a pipeline's client hears it at its Sync, a Query's
    /// before its last CommandComplete, and nothing of them is written. (In Postgres the other CREATE waits for the first.)
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refusal_as_they_land_ends_a_pipeline_or_a_query() {
        let mut wire = Wire::open().await;
        written_to(&mut wire).await;
        let mut other = wire.beside("ann").await;
        for (table, then, answered) in [("a", SYNC, "E 42P07, Z I"), ("b", query("SELECT 1"), "T, D 1, E 42P07, Z I")] {
            let make = format!("CREATE TABLE {table} (a INT)");
            wire.send(&[step("INSERT INTO t VALUES (1)"), step(&make), vec![FLUSH]].concat()).await;
            assert_eq!((wire.heard('C').await.as_str(), wire.heard('C').await.as_str()), ("1, 2, C INSERT 0 1", "1, 2, C CREATE TABLE"));
            other.sql(&make).await;
            wire.holds([(vec![then], answered), (vec![query("SELECT count(*) FROM t")], "T, D 0, C SELECT 1, Z I")]).await;
        }
        wire.close();
    }

    /// A statement that no transaction here holds runs among others as it runs alone, never refused for them and with no notice:
    /// what came before it lands first, and what comes after begins anew. An error after it says what stays written.
    #[cfg(unix)]
    #[tokio::test]
    async fn what_no_transaction_holds_runs_by_itself_among_others() {
        let mut wire = Wire::open().await;
        written_to(&mut wire).await;
        for (sql, answered, first) in [
            ("INSERT INTO t VALUES (1); UPDATE t SET a = 2 WHERE a = 1; INSERT INTO t VALUES (3); SELECT 1/0", "C INSERT 0 1, C UPDATE 1, C INSERT 0 1, E 22012", "2 statements"),
            ("INSERT INTO t SELECT a + 1 FROM t; INSERT INTO t VALUES (9); SELECT 1/0", "C INSERT 0 1, C INSERT 0 1, E 22012", "statement"),
            ("TRUNCATE t, k; INSERT INTO k VALUES (1, 10); DO LANGUAGE sql $$ INSERT INTO t VALUES (4) $$; SELECT 1/0", "C TRUNCATE TABLE, C INSERT 0 1, C DO, E 22012", "3 statements"),
        ] {
            let said = wire.ask(&[query(sql)]).await;
            assert_eq!(line(&said), answered, "{sql}");
            assert!(!said.iter().any(|(kind, _)| *kind == 'N'), "no notice: {sql}");
            let stays = format!("what the first {first} sent with it wrote stays written: one that a transaction can't hold commits by itself, and what came before it too");
            assert_eq!(field(&said.last().unwrap().1, "D"), stays, "{sql}");
        }
        assert_eq!(wire.sql("SELECT a FROM t").await, ["4"]);
        // (a COPY's rows land as they come: what came before it does first, and stays when it fails)
        let copied = |rows: &str| vec![query("INSERT INTO t VALUES (5); COPY t FROM STDIN; SELECT count(*) FROM t"), data(rows), DONE];
        wire.holds([
            (copied("6\n"), "C INSERT 0 1, G, C COPY 1, T, D 3, C SELECT 1, Z I"),
            (copied("x\n"), "C INSERT 0 1, G, E 22P02, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 4, C SELECT 1, Z I"),
            (vec![query("CREATE TABLE s (a INT); INSERT INTO s VALUES (1); CREATE TABLE r AS SELECT a FROM s; SELECT count(*) FROM r")], "C CREATE TABLE, C INSERT 0 1, C SELECT 1, T, D 1, C SELECT 1, Z I"),
            (vec![query("CREATE VIEW v AS SELECT a FROM s; SELECT a FROM v; DROP VIEW v")], "C CREATE VIEW, T, D 1, C SELECT 1, C DROP VIEW, Z I"),
            (vec![query("CREATE TEMP TABLE w (a INT); INSERT INTO w VALUES (1); SELECT count(*) FROM w")], "C CREATE TABLE, C INSERT 0 1, T, D 1, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// `LOCK TABLE` is taken where a transaction or a Query of several statements is open, and refused alone (25P01), by either
    /// protocol: in every mode but SHARE, which would keep other sessions' writes out and not each other (0A000).
    #[cfg(unix)]
    #[tokio::test]
    async fn lock_table_is_taken_in_a_transaction() {
        let mut wire = Wire::open().await;
        written_to(&mut wire).await;
        let share = "LOCK TABLE t, ONLY public.k IN ACCESS SHARE MODE";
        wire.holds([
            (vec![query(share)], "E 25P01, Z I"),
            ([step(share), vec![SYNC]].concat(), "1, 2, E 25P01, Z I"),
            (vec![query("LOCK t")], "E 25P01, Z I"),
            (vec![query(&format!("{share}; SELECT 1"))], "C LOCK TABLE, T, D 1, C SELECT 1, Z I"),
            (vec![query("BEGIN")], "C BEGIN, Z T"),
            (vec![query(share)], "C LOCK TABLE, Z T"),
            // (it reads nothing, so the transaction may still say how it reads: as Postgres)
            (vec![query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")], "C SET, Z T"),
            ([step("lock table k in row share mode nowait"), vec![SYNC]].concat(), "1, 2, C LOCK TABLE, Z T"),
            (vec![query("LOCK TABLE k IN ROW EXCLUSIVE MODE")], "C LOCK TABLE, Z T"),
            (vec![query("LOCK TABLE nope IN ACCESS SHARE MODE")], "E 42P01, Z E"),
            (vec![query(share)], "E 25P02, Z E"),
            (vec![query("ROLLBACK")], "C ROLLBACK, Z I"),
        ]).await;
        for (mode, answer) in [("", "C LOCK TABLE"), ("IN SHARE UPDATE EXCLUSIVE MODE", "C LOCK TABLE"), ("IN SHARE ROW EXCLUSIVE MODE", "C LOCK TABLE"), ("IN EXCLUSIVE MODE", "C LOCK TABLE"),
            ("IN ACCESS EXCLUSIVE MODE NOWAIT", "C LOCK TABLE"), ("IN SHARE MODE", "E 0A000")] {
            let said = wire.ask(&[query(&format!("BEGIN; LOCK TABLE t {mode}"))]).await;
            assert_eq!(line(&said), format!("C BEGIN, {answer}"), "{mode}");
            wire.sql("ROLLBACK").await;
        }
        // (nothing would hold it to the end of these: refused, not said to be taken)
        wire.holds([
            (vec![query("DO LANGUAGE sql $$ LOCK TABLE t; INSERT INTO t VALUES (1) $$")], "E 25P01, Z I"),
            (vec![query("SELECT 1; LOCK TABLE t")], "T, D 1, C SELECT 1, E 25P01, Z I"),
            (vec![query("SELECT count(*) FROM t")], "T, D 0, C SELECT 1, Z I"),
        ]).await;
        wire.close();
    }

    /// A `LOCK TABLE` in a mode that keeps itself out waits for the transaction that holds one on the table, and is refused with
    /// NOWAIT or past `lock_timeout` (55P03), naming it as Postgres does: two migrations that lock their history first run one
    /// after the other, and the second reads what the first wrote. A COMMIT and a ROLLBACK let go of it, a ROLLBACK TO doesn't.
    /// It keeps nobody's rows: another session writes and reads the table meanwhile, and locks it in a weak mode.
    #[cfg(unix)]
    #[tokio::test]
    async fn lock_table_waits_for_another_transactions() {
        let mut first = Wire::open().await;
        let mut second = first.beside("w").await;
        first.sql("CREATE SCHEMA m").await;
        first.sql("CREATE TABLE m.done (id BIGINT PRIMARY KEY)").await;
        first.sql("CREATE TABLE other (id BIGINT)").await;
        let lock = "LOCK TABLE m.done IN ACCESS EXCLUSIVE MODE";
        for sql in ["BEGIN", "SAVEPOINT a", lock, "ROLLBACK TO a", "LOCK TABLE m.done NOWAIT"] {
            first.sql(sql).await; // (the last one its own already: held once)
        }
        for (asked, words) in [("LOCK m.done NOWAIT", "could not obtain lock on relation \"m.done\""), ("SET LOCAL lock_timeout = '50ms'; LOCK TABLE other, m.done IN SHARE UPDATE EXCLUSIVE MODE", "lock")] {
            let said = second.ask(&[query(&format!("BEGIN; {asked}"))]).await;
            assert_eq!(refused(&said).as_deref(), Some("55P03"), "{asked}");
            assert!(said.iter().any(|(kind, error)| *kind == 'E' && field(error, "M").contains(words)), "{asked}: {said:?}");
            second.sql("ROLLBACK").await;
        }
        second.sql("INSERT INTO m.done VALUES (1)").await;
        assert_eq!(second.sql("BEGIN; LOCK TABLE m.done IN ROW EXCLUSIVE MODE; SELECT count(*) FROM m.done; COMMIT").await, ["1"]);
        second.sql("BEGIN").await;
        second.send(&[query(lock)]).await;
        first.sql("INSERT INTO m.done VALUES (2)").await;
        first.sql("COMMIT").await;
        assert_eq!(second.heard('Z').await, "C LOCK TABLE, Z T");
        assert_eq!(second.sql("SELECT count(*) FROM m.done").await, ["2"]);
        first.sql("BEGIN").await;
        first.send(&[query(lock)]).await;
        second.sql("ROLLBACK").await;
        assert_eq!(first.heard('Z').await, "C LOCK TABLE, Z T");
        first.sql("ROLLBACK").await;
        // (a Query of several statements holds it till its end, and an error lets go of it too)
        let said = second.ask(&[query(&format!("{lock}; SELECT 1 / 0"))]).await;
        assert_eq!(refused(&said).as_deref(), Some("22012"));
        first.holds([(vec![query(&format!("BEGIN; {lock} NOWAIT; COMMIT"))], "C BEGIN, C LOCK TABLE, C COMMIT, Z I")]).await;
        first.close();
    }

    /// Advisory locks (`advisory.rs`) are the lake's: another connection's try finds a session's lock held, a wait is answered as
    /// the holder lets go or its connection goes, and a transaction's lock goes with its end, COMMIT, ROLLBACK or an error alike.
    #[cfg(unix)]
    #[tokio::test]
    async fn advisory_locks_are_the_lakes_and_go_with_their_session() {
        let mut first = Wire::open().await;
        let mut second = first.beside("w").await;
        assert_eq!(first.sql("SELECT pg_advisory_lock(7)").await, [""]);
        assert_eq!(second.sql("SELECT pg_try_advisory_lock(7)").await, ["f"], "held by another connection's session");
        assert_eq!(first.sql("SELECT pg_try_advisory_lock(7)").await, ["t"], "its own take again, counted");
        for _ in 0..2 {
            assert_eq!(first.sql("SELECT pg_advisory_unlock(7)").await, ["t"]);
        }
        assert_eq!(first.sql("SELECT pg_advisory_unlock(7)").await, ["f"], "none left to let go of");
        // (a wait past the lock_timeout is refused as the lock's own 55P03)
        let mut third = first.beside("x").await;
        third.sql("SET lock_timeout = '50ms'").await;
        assert_eq!(first.sql("SELECT pg_advisory_lock(7)").await, [""]);
        assert_eq!(refused(&third.ask(&[query("SELECT pg_advisory_lock(7)")]).await).as_deref(), Some("55P03"));
        // (a wait is answered as the holder lets go)
        second.send(&[query("SELECT pg_advisory_lock(7)")]).await;
        tokio::time::sleep(Duration::from_millis(200)).await; // (it waits by now)
        assert_eq!(first.sql("SELECT pg_advisory_unlock(7)").await, ["t"]);
        assert!(second.heard('Z').await.contains("C SELECT 1"), "granted as the holder let go");
        assert_eq!(second.sql("SELECT pg_advisory_unlock(7)").await, ["t"]);
        // (a wait is answered as the holder's connection goes)
        let mut holder = first.beside("h").await;
        assert_eq!(holder.sql("SELECT pg_advisory_lock(8)").await, [""]);
        second.send(&[query("SELECT pg_advisory_lock(8)")]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(holder);
        assert!(second.heard('Z').await.contains("C SELECT 1"), "granted as the holder's connection went");
        assert_eq!(second.sql("SELECT pg_advisory_unlock(8)").await, ["t"]);
        // (a wait cancelled leaves no place behind: after the holder lets go, the cancelled one's next try is taken)
        assert_eq!(first.sql("SELECT pg_advisory_lock(9)").await, [""]);
        second.send(&[query("SELECT pg_advisory_lock(9)")]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        second.cancel().await;
        assert_eq!(second.heard('Z').await, "E 57014, Z I");
        assert_eq!(first.sql("SELECT pg_advisory_unlock(9)").await, ["t"]);
        assert_eq!(second.sql("SELECT pg_try_advisory_lock(9)").await, ["t"], "its cancelled wait left nothing");
        assert_eq!(second.sql("SELECT pg_advisory_unlock(9)").await, ["t"]);
        // (a transaction's lock goes with its COMMIT, its ROLLBACK, and an error that ends its implicit block)
        for (sql, lock) in [("COMMIT", 5), ("ROLLBACK", 4)] {
            first.sql("BEGIN").await;
            assert_eq!(first.sql(&format!("SELECT pg_advisory_xact_lock({lock})")).await, [""]);
            assert_eq!(second.sql(&format!("SELECT pg_try_advisory_lock({lock})")).await, ["f"], "{sql}: held by the transaction");
            first.sql(sql).await;
            assert_eq!(second.sql(&format!("SELECT pg_try_advisory_lock({lock})")).await, ["t"], "{sql}: gone with the transaction");
            assert_eq!(second.sql(&format!("SELECT pg_advisory_unlock({lock})")).await, ["t"]);
        }
        let said = first.ask(&[query("SELECT pg_advisory_xact_lock(3); SELECT 1 / 0")]).await;
        assert_eq!(refused(&said).as_deref(), Some("22012"));
        assert_eq!(second.sql("SELECT pg_try_advisory_lock(3)").await, ["t"], "gone with the error that ended its block");
        assert_eq!(second.sql("SELECT pg_advisory_unlock(3)").await, ["t"]);
        // (two sessions each waiting for the other's lock: the second is refused as a deadlock)
        assert_eq!(first.sql("SELECT pg_advisory_lock(10)").await, [""]);
        assert_eq!(second.sql("SELECT pg_advisory_lock(11)").await, [""]);
        first.send(&[query("SELECT pg_advisory_lock(11)")]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(second.sql("SELECT pg_try_advisory_lock(10)").await, ["f"], "a try closes no loop: it waits for nothing");
        assert_eq!(refused(&second.ask(&[query("SELECT pg_advisory_lock(10)")]).await).as_deref(), Some("40P01"));
        assert_eq!(second.sql("SELECT pg_advisory_unlock(11)").await, ["t"]);
        assert!(first.heard('Z').await.contains("C SELECT 1"));
        assert_eq!(first.sql("SELECT pg_advisory_unlock(11)").await, ["t"]);
        assert_eq!(first.sql("SELECT pg_advisory_unlock(10)").await, ["t"]);
        // (a row lock of one transaction and an advisory lock of another, each asked for by the other: a deadlock too)
        first.sql("CREATE TABLE adv_rows (id BIGINT PRIMARY KEY)").await;
        first.sql("INSERT INTO adv_rows VALUES (1)").await;
        first.sql("BEGIN").await;
        first.sql("UPDATE adv_rows SET id = id WHERE id = 1").await;
        second.sql("BEGIN").await;
        assert_eq!(second.sql("SELECT pg_advisory_xact_lock(12)").await, [""]);
        first.send(&[query("SELECT pg_advisory_xact_lock(12)")]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(refused(&second.ask(&[query("UPDATE adv_rows SET id = id WHERE id = 1")]).await).as_deref(), Some("40P01"));
        second.sql("ROLLBACK").await;
        assert!(first.heard('Z').await.contains("C SELECT 1"));
        first.sql("COMMIT").await;
        // (a table with no key is changed under the lake's lock, which the holder's COMMIT needs too: a wait there would hang both)
        first.sql("CREATE TABLE adv_plain (n BIGINT)").await;
        first.sql("INSERT INTO adv_plain VALUES (1)").await;
        for call in ["pg_advisory_xact_lock(13) IS NOT NULL", "pg_try_advisory_lock(13)"] {
            assert_eq!(refused(&first.ask(&[query(&format!("UPDATE adv_plain SET n = 2 WHERE {call}"))]).await).as_deref(), Some("0A000"), "{call}");
        }
        assert_eq!(second.sql("SELECT pg_try_advisory_lock(13)").await, ["t"], "none was taken");
        first.close();
    }

    /// The ids a transaction's `TRUNCATE … RESTART IDENTITY` starts again are everyone's before its locks go (`txn::commit_here`): a session
    /// whose LOCK waited for it numbers its rows after that one's, and one whose own TRUNCATE … RESTART IDENTITY waited (`txn::restarts`)
    /// empties that one's rows too, and starts again after it. So no id comes twice, as in Postgres.
    #[cfg(unix)]
    #[tokio::test]
    async fn ids_started_again_are_everyones_before_its_locks_go() {
        let mut first = Wire::open().await;
        let mut second = first.beside("w").await;
        for sql in ["CREATE TABLE t (id BIGINT GENERATED BY DEFAULT AS IDENTITY, v INT)", "INSERT INTO t (v) VALUES (1), (2), (3)"] {
            first.sql(sql).await;
        }
        for (waits, answered) in [("LOCK TABLE t; INSERT INTO t (v) VALUES (6) RETURNING id", "C LOCK TABLE, T, D 3, C INSERT 0 1, Z T"), ("TRUNCATE t RESTART IDENTITY; INSERT INTO t (v) VALUES (6) RETURNING id", "C TRUNCATE TABLE, T, D 1, C INSERT 0 1, Z T")] {
            for sql in ["BEGIN", "LOCK TABLE t", "TRUNCATE t RESTART IDENTITY", "INSERT INTO t (v) VALUES (4), (5)"] {
                first.sql(sql).await;
            }
            second.sql("BEGIN").await;
            second.send(&[query(waits)]).await;
            tokio::time::sleep(Duration::from_millis(200)).await; // (it has asked for the lock by now)
            first.sql("COMMIT").await;
            assert_eq!(second.heard('Z').await, answered, "{waits}");
            second.sql("COMMIT").await;
        }
        assert_eq!(first.sql("SELECT id FROM t").await, ["1"]);
        assert_eq!(first.sql("INSERT INTO t (v) VALUES (7) RETURNING id").await, ["2"]);
        // (two counters asked for in each other's order: one of the two is told, and the other goes on)
        first.sql("CREATE TABLE u (id BIGINT GENERATED BY DEFAULT AS IDENTITY, v INT)").await;
        for sql in ["BEGIN", "TRUNCATE t RESTART IDENTITY"] {
            first.sql(sql).await;
        }
        for sql in ["BEGIN", "TRUNCATE u RESTART IDENTITY"] {
            second.sql(sql).await;
        }
        first.send(&[query("TRUNCATE u RESTART IDENTITY")]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        second.holds([(vec![query("TRUNCATE t RESTART IDENTITY")], "E 40P01, Z E"), (vec![query("ROLLBACK")], "C ROLLBACK, Z I")]).await;
        assert_eq!(first.heard('Z').await, "C TRUNCATE TABLE, Z T");
        first.sql("COMMIT").await;
        first.close();
    }

    /// A statement sent alone pays for no transaction: by either protocol, as the last of a Query with nothing written before
    /// it, and after reads. (A transaction's commit leaves a mark of its own, `txn:…`, which these leave none of.)
    #[cfg(unix)]
    #[tokio::test]
    async fn a_statement_sent_alone_opens_no_transaction() {
        async fn marks(wire: &Wire) -> usize {
            let at = crate::store::producer_key;
            wire.door.lake().cat.scan_raw(&at("txn:"), &at("txn;")).await.unwrap().len()
        }
        let mut wire = Wire::open().await;
        written_to(&mut wire).await;
        let close = ('C', b"P\0".to_vec());
        let ins = "INSERT INTO t VALUES (1)";
        wire.holds([
            (vec![query(ins)], "C INSERT 0 1, Z I"),
            ([step(ins), vec![SYNC]].concat(), "1, 2, C INSERT 0 1, Z I"),
            ([step(ins), vec![close, SYNC]].concat(), "1, 2, C INSERT 0 1, 3, Z I"),
            ([step("UPDATE k SET v = 11 WHERE id = 1"), vec![SYNC]].concat(), "1, 2, C UPDATE 1, Z I"),
            (vec![query(&format!("SELECT 1; {ins}"))], "T, D 1, C SELECT 1, C INSERT 0 1, Z I"),
        ]).await;
        assert_eq!(marks(&wire).await, 0);
        wire.holds([(vec![query(&format!("{ins}; {ins}"))], "C INSERT 0 1, C INSERT 0 1, Z I")]).await;
        assert_eq!(marks(&wire).await, 1, "two sent as one: one commit");
        wire.close();
    }

    /// A Query is read whole before its first statement runs: one that no parser takes refuses them all, in every line as Postgres
    /// 16 answers it, and says where in the Query it is. One that Pondra reads some way of its own is no such statement.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_is_read_before_its_first_statement_runs() {
        let mut wire = Wire::open().await;
        wire.sql("CREATE TABLE t (a INT)").await;
        wire.sql("INSERT INTO t VALUES (1)").await;
        wire.holds([
            (vec![query("UPDATE t SET a = 2 WHERE a = 1; SELEC 2")], "E 42601, Z I"),
            (vec![query("CREATE TABLE x (a INT); INSERT INTO t VALUES (8")], "E 42601, Z I"),
            (vec![query("BEGIN; SELECT 1 +")], "E 42601, Z I"),
            (vec![query("SELECT a FROM x")], "E 42P01, Z I"),
            (vec![query("SELECT a FROM t")], "T, D 1, C SELECT 1, Z I"),
            (vec![query("CHECKPOINT; SELECT a FROM t")], "C CHECKPOINT, T, D 1, C SELECT 1, Z I"),
            (vec![query("CHECKPOINT; FROM t")], "C CHECKPOINT, T, D 1, C SELECT 1, Z I"),
        ]).await;
        let said = wire.ask(&[query("SELECT 1; SELEC 2")]).await;
        assert_eq!((line(&said).as_str(), field(&said[0].1, "P").as_str()), ("E 42601", "11"));
        wire.close();
    }
}
