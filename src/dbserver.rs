//! `pondra serve <folder of lakes>` (ADR-030, ADR-032): every lake in a folder served as a database, as a
//! database server serves its databases. The server holds no lake itself: each database is a
//! node of its own, in this process (`node::Options::database`, invariant 301), kept by a supervisor of
//! its own (`node::kept`), started the first time a connection or request names it and
//! stopped once nothing has used it for `PONDRA_DATABASE_IDLE_SECS` (600) and it has nothing
//! left to do (`idle::Work::left`, invariant 678): no rows to tier, and nothing of its lake that runs only
//! while a node does (a task or view on a schedule, a view fed by a topic). A database with such a thing is
//! started with the server (`Server::wakes`). A database's node binds no port: the server reaches it here.
//!
//! * Postgres (`--pg`): by the startup message's `database`, then the connection is its node's
//!   (handed to its Postgres door, `pg::Door`);
//! * Kafka (`--kafka`): by the sign-in's database (`sales/ann` as the user name, or OAUTHBEARER's `database=`
//!   extension), else the default; then the connection is its node's, handed whole to its Kafka door (`kafka::Door`);
//! * Arrow Flight (`--flight`): each call by its `database` header (gRPC metadata), else the default database, handed
//!   to that database's node's Flight door (`flight::Gate`, which signs it in as the node's own port would: `Flights`);
//! * HTTP: `/db/{name}/…` is that database's whole API (its node's router, called here), `/databases`
//!   lists them, `/` is the console, and anything else goes to the default database (`--default`,
//!   else `lake`, else the only one).
//!
//! A database's failure or restart is its own: the server and the other databases go on.
//! Every database sees the others as `name.schema.table` (its node attaches the folder's lakes).
//! Its node advertises `host:port/db/name`, so another node can join its cluster through here.
use crate::auth::{Auth, Role};
use crate::idle::Left;
use anyhow::{bail, Context, Result};
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use crate::clock::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;

/// A database's running node, kept by its supervisor (`node::kept::supervise`) in this process.
struct Node {
    /// What it is doing now: starting, running, restarting in place, failed or closed.
    state: Arc<std::sync::Mutex<crate::node::State>>,
    /// Its router and its Postgres door, while it runs.
    running: crate::node::kept::Slot,
    /// Its host, which the node tells of a failure or a restart, and the server of a close (`Host::beside`).
    host: crate::node::Host,
    /// Its supervisor, which ends once the node is closed.
    kept: tokio::task::JoinHandle<()>,
    activity: Arc<Activity>,
}

impl Node {
    /// Is it there to answer: not failed, nor closed? (A node restarting in place still is: it answers once started again.)
    fn serves(&self) -> bool {
        !self.kept.is_finished() && !matches!(*self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner), crate::node::State::Failed(_) | crate::node::State::Closed)
    }

    /// Its doors now, or why there are none (it is starting again in place).
    fn doors(&self) -> Result<crate::node::kept::Running, String> {
        if let Some(r) = self.running.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone() {
            return Ok(r);
        }
        Err(match self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone() {
            crate::node::State::Restarting(why) | crate::node::State::Failed(why) => why,
            _ => "the database's node is starting".into(),
        })
    }

    /// Drained (its requests in flight answered) and stopped, as on Ctrl-C, so the next node leads at once; its supervisor
    /// waited for 20 s at most (past that it finishes the stop on its own).
    async fn close(self) {
        self.host.tell(crate::node::Event::Close);
        let _ = tokio::time::timeout(Duration::from_secs(20), self.kept).await;
    }
}

/// What reaches a database's node: the connections and requests in flight, and when the last one
/// ended. A node is idle only when none is in flight (a statement running longer than
/// `PONDRA_DATABASE_IDLE_SECS` isn't cut off), counted from when the last one ended.
struct Activity {
    busy: std::sync::atomic::AtomicUsize,
    last: std::sync::Mutex<Instant>,
}

/// A connection or request in flight to a database's node, from when it is routed until its
/// answer has gone (a Postgres connection: until it closes).
struct Busy(Arc<Activity>);

impl Busy {
    fn new(a: &Arc<Activity>) -> Busy {
        a.busy.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Busy(a.clone())
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        *self.0.last.lock().unwrap() = Instant::now();
        self.0.busy.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Activity {
    fn idle(&self) -> bool { self.busy.load(std::sync::atomic::Ordering::SeqCst) == 0 && self.last.lock().unwrap().elapsed() >= idle() }
}

struct Server {
    folder: String,
    addr: String,       // (where other nodes and clients reach this server)
    default: Option<String>,
    start: crate::node::Start, // (what each database's node starts with: `pondra serve`'s flags for a lake)
    auth: Arc<Auth>,
    kafka: Option<String>, // (the Kafka address clients are told, if the server serves Kafka: each database's node is given it)
    nodes: Mutex<HashMap<String, Node>>,
    listed: std::sync::Mutex<Vec<String>>, // (the folder's databases when it was last listed: at its start, or by `databases`)
    starting: Mutex<()>, // (one database's node started at a time: two requests don't start two)
    awake: std::sync::Mutex<std::collections::BTreeMap<String, String>>, // (the databases that stay up for what runs in them, and those `wake` couldn't tell of)
    look: tokio::sync::Notify, // (one was undropped: `wakes` looks at it now)
    leaving: std::sync::Mutex<std::collections::HashSet<String>>, // (the databases being dropped or undropped now: `leave`)
    tasks: crate::spawns::Tasks, // (the server's own loops and connections, ended as it stops; a database's node has its own)
}

type Shared = Arc<Server>;

fn idle() -> Duration { crate::env::secs("PONDRA_DATABASE_IDLE_SECS") }

/// Does `path` hold lakes rather than be one (`pondra serve data`: each a database)? Not when it
/// holds one itself, or is new or empty (it becomes a lake). A folder that can't be listed is an error, never an empty one: a
/// lake made in it would hide its databases for good.
pub async fn holds_lakes(path: &str) -> anyhow::Result<bool> {
    Ok(!is_lake(path).await? && !crate::ddl::lakes_found(path, None).await?.is_empty()) // (dropped ones too: kept, they are still its)
}

/// Is there a lake at `dir` (a folder, or a bucket's prefix)? One being made counts: its first
/// node claims a term before it writes the catalog, and a node started at the same instant takes
/// it for the lake it is becoming (it exited, "holds other things than lakes").
pub async fn is_lake(dir: &str) -> Result<bool> {
    if !dir.contains("://") {
        let d = std::path::Path::new(dir);
        // (`cluster/`, not `cluster/term/`: a node claiming the first term makes one folder, then the
        // other, and a node started at the same moment looked in between)
        return Ok(d.join("catalog").is_dir() || d.join("cluster").is_dir());
    }
    let store = crate::store::open_store(dir, None)?.1; // (the database server's own folder or bucket, as the environment reaches it)
    for prefix in ["catalog", "cluster/term"] {
        if futures::StreamExt::next(&mut store.list(Some(&object_store::path::Path::from(prefix)))).await.transpose()?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Where database `name` is: a subfolder, or a prefix under the bucket's.
fn place(folder: &str, name: &str) -> String { format!("{}/{name}", folder.trim_end_matches('/')) }

/// The databases in the folder `folder`, by name.
async fn names(folder: &str) -> Result<Vec<String>> { Ok(crate::ddl::lakes_in(folder, None).await?.into_iter().map(|(n, _)| n).collect()) }

impl Server {
    /// The lakes in the folder: its subfolders that hold one, by name. Where it can't be listed, those of the last time it was.
    async fn databases(&self) -> Vec<String> {
        match names(&self.folder).await {
            Ok(all) => {
                self.listed.lock().unwrap().clone_from(&all);
                all
            }
            Err(e) => {
                eprintln!("listing the databases in {}: {e:#}", self.folder);
                self.listed.lock().unwrap().clone()
            }
        }
    }

    /// The database a request without `/db/` means.
    async fn default_db(&self) -> String {
        let all = self.databases().await;
        self.default.clone().or_else(|| all.iter().find(|d| *d == "lake").cloned()).or_else(|| (all.len() == 1).then(|| all[0].clone())).unwrap_or_else(|| "lake".into())
    }

    /// Is database `name` made when a client names it and it isn't there: the default database, on first use of a folder
    /// that holds no lake (`CREATE DATABASE` makes the others). Not where the folder can't be listed: it may hold some.
    async fn makes(&self, name: &str) -> bool {
        name == self.default.as_deref().unwrap_or("lake") && names(&self.folder).await.is_ok_and(|all| all.is_empty()) // (with none there, `default_db`'s answer)
    }

    /// A cancel request, as a client sends it (the number of a connection, then its key): it names no database, so each
    /// database's node here is asked whether the connection is its own (`backends::Backends::cancel`).
    async fn cancel(&self, asked: &[u8]) {
        let Some((pid, key)) = asked.split_first_chunk::<4>() else { return };
        let doors: Vec<_> = self.nodes.lock().await.values().filter_map(|n| n.doors().ok()?.pg).collect();
        let _ = doors.iter().any(|d| d.cancels.cancel(i32::from_be_bytes(*pid), key));
    }

    /// The node of database `name`, started if it isn't running: its doors (or why it has none for now: it is starting
    /// again in place), and the mark of this use (it isn't stopped until that is dropped).
    /// `create`: make the lake if there is none (the default database, on first use).
    async fn node(&self, name: &str, create: bool) -> Result<(Result<crate::node::kept::Running, String>, Busy)> {
        // (a new database's name is checked for the server's own; one that is there is only looked up)
        match create {
            true => crate::ddl::database_name(name)?,
            false => crate::ddl::check(name)?,
        }
        if let Some(n) = self.nodes.lock().await.get(name).filter(|n| n.serves()) {
            return Ok((n.doors(), Busy::new(&n.activity)));
        }
        let _one = self.starting.lock().await;
        let gone = {
            let mut nodes = self.nodes.lock().await;
            if let Some(n) = nodes.get(name).filter(|n| n.serves()) {
                return Ok((n.doors(), Busy::new(&n.activity))); // (another request started it meanwhile)
            }
            nodes.remove(name) // (one that failed: it starts again, as a node that ended does)
        };
        if let Some(n) = gone {
            n.close().await;
        }
        if self.leaving.lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(name) {
            return Err(being_dropped(name)); // (looked at with `starting` held, as `leave` adds it: no node starts once it is there)
        }
        let dir = place(&self.folder, name);
        if let Some(k) = crate::undrop::lake_kept(&dir, None).await? {
            bail!("database \"{name}\" does not exist: it was dropped, and is kept until {} (UNDROP DATABASE {name} brings it back)", crate::undrop::when(k.until()));
        }
        if !create && !is_lake(&dir).await? {
            bail!("database \"{name}\" does not exist (CREATE DATABASE {name})");
        }
        let (host, told) = crate::node::Host::beside();
        let options = crate::node::Options::database(&dir, format!("{}/db/{name}", self.addr), &self.folder, self.start.clone(), &self.addr, host.clone(), self.kafka.clone());
        let (state, running) = (Arc::new(std::sync::Mutex::new(crate::node::State::Starting)), crate::node::kept::Slot::default());
        let (first, started) = std::sync::mpsc::channel();
        // (its own task, not the server's: the server's end with its doors, before its databases are closed)
        let (st, ru) = (state.clone(), running.clone());
        let kept = crate::spawns::untracked(async move {
            let _ = crate::node::kept::supervise(options, st, ru, told, first).await;
        });
        let node = Node { state, running, host, kept, activity: Arc::new(Activity { busy: Default::default(), last: std::sync::Mutex::new(Instant::now()) }) };
        let first = tokio::task::spawn_blocking(move || started.recv_timeout(Duration::from_secs(120))).await?;
        if let Err(why) = first.map_err(|_| "it didn't start in two minutes".to_string()).and_then(|r| r) {
            node.close().await;
            bail!("the node of database {name} stopped as it started: {why}");
        }
        let busy = Busy::new(&node.activity);
        let doors = node.doors();
        self.nodes.lock().await.insert(name.to_string(), node);
        Ok((doors, busy))
    }

    /// Stop the nodes nobody used lately, once they have nothing left to do.
    async fn reap(&self) {
        let idle: Vec<(String, Option<crate::idle::Work>, bool)> = self.nodes.lock().await.iter().filter(|(_, n)| n.activity.idle()).map(|(k, n)| (k.clone(), n.doors().ok().map(|d| d.work), n.serves())).collect();
        for (name, work, serves) in idle {
            match work {
                Some(work) => match work.left().await {
                    Left::Nothing => _ = self.awakes().remove(&name),
                    Left::Rows => continue, // (it tiers first: another look next time)
                    Left::Waits(_) if self.start.reader => {} // (a reader runs none of it)
                    Left::Waits(what) => {
                        self.stays(&name, what);
                        continue;
                    }
                },
                None if serves => continue, // (starting again in place: another look once it has)
                None => _ = self.awakes().entry(name.clone()).or_default(), // (failed for good, whatever it had to do: `wake` looks)
            }
            let mut nodes = self.nodes.lock().await;
            if !nodes.get(&name).is_some_and(|n| n.activity.idle()) {
                continue; // (used again meanwhile)
            }
            if let Some(n) = nodes.remove(&name) {
                drop(nodes);
                n.close().await;
            }
        }
    }

    /// The databases to look at again, each with what it was last said to stay up for (`Server::awake`).
    fn awakes(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, String>> { self.awake.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

    /// Database `name` stays up for `what`, said once.
    fn stays(&self, name: &str, what: String) {
        let mut awake = self.awakes();
        if awake.get(name) != Some(&what) {
            eprintln!("database {name} stays up for {what}, which runs only while its node does");
            awake.insert(name.into(), what);
        }
    }

    /// Start the databases that something waits for (`idle::waits`) and that aren't running: all of the folder's looked at as
    /// the server starts, then, every ten minutes and as one is undropped, those to look at again (`awake`). So no catalog is
    /// read on a schedule for a database nothing waits for. A server of readers starts none: they run none of it.
    async fn wakes(&self) {
        if self.start.reader {
            return;
        }
        let mut names = self.databases().await;
        loop {
            for name in names {
                self.wake(&name).await;
            }
            let _ = tokio::time::timeout(Duration::from_secs(600), self.look.notified()).await;
            names = self.awakes().keys().cloned().collect();
        }
    }

    /// Start database `name` if something waits for it, by a read of its catalog.
    async fn wake(&self, name: &str) {
        if self.nodes.lock().await.get(name).is_some_and(Node::serves) {
            return;
        }
        let dir = place(&self.folder, name);
        let looked = async {
            if !is_lake(&dir).await? || crate::undrop::lake_kept(&dir, None).await?.is_some() {
                return Ok(None); // (dropped since)
            }
            let lake = crate::store::Lake::open(&dir, false, false, crate::node::native(false)).await?;
            crate::idle::waits(&lake).await
        };
        let started = match looked.await {
            Ok(Some(what)) => {
                self.stays(name, what);
                self.node(name, false).await.map(|_| ())
            }
            Ok(None) => {
                self.awakes().remove(name);
                return;
            }
            Err(e) => Err(e.context("looking for what runs in it")),
        };
        if let Err(e) = started {
            eprintln!("database {name}: {e:#}");
            self.awakes().entry(name.into()).or_default(); // (another look in ten minutes)
        }
    }

    /// `DROP DATABASE name` (by `by`): its node stopped, its folder kept as it was, marked dropped, for UNDROP DATABASE
    /// to bring back until `sweep` lets it go (`undrop::LAKE_MARK`); with `purge`, deleted at once. Refused while another
    /// process leads that lake.
    async fn drop_db(&self, name: &str, if_exists: bool, purge: bool, by: &str) -> Result<Value> {
        crate::ddl::check(name)?;
        let _leaves = self.leave(name).await?;
        let dir = place(&self.folder, name);
        if !is_lake(&dir).await? || crate::undrop::lake_kept(&dir, None).await?.is_some() {
            anyhow::ensure!(if_exists, "database \"{name}\" does not exist");
            return Ok(j!({"database": name, "dropped": false}));
        }
        let running = self.nodes.lock().await.remove(name);
        if let Some(n) = running {
            n.close().await;
        }
        self.awakes().remove(name);
        if purge {
            crate::ddl::delete_lake(&dir, None).await.with_context(|| format!("database {name}"))?; // (a bucket's prefix: every object under it)
            return Ok(j!({"database": name, "dropped": true}));
        }
        let kept = crate::undrop::keep_lake(&dir, by, None).await.with_context(|| format!("database {name}"))?;
        Ok(j!({"database": name, "dropped": true, "kept_until": kept.until()}))
    }

    /// Database `name` held while it is dropped, or undropped: no node of it starts, and no other DROP or UNDROP of it runs,
    /// until this is let go. A client that kept asking for it had it led again as its node ended, and the drop was refused,
    /// however often it was asked (12-22 hunt G3). The others start and stop as ever: a big one's PURGE takes minutes.
    async fn leave(&self, name: &str) -> Result<Leaves<'_>> {
        let _one = self.starting.lock().await; // (a start of it under way ends first)
        match self.leaving.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(name.to_string()) {
            true => Ok(Leaves(self, name.to_string())),
            false => Err(being_dropped(name)),
        }
    }

    /// `UNDROP DATABASE name`: the mark taken off its folder, a database again as it was dropped; its node starts as
    /// the next request for it comes, or by itself if something in it waits for one (`wake`).
    async fn undrop_db(&self, name: &str) -> Result<Value> {
        crate::ddl::check(name)?;
        let leaves = self.leave(name).await?;
        let dir = place(&self.folder, name);
        if crate::undrop::lake_kept(&dir, None).await?.is_none() {
            return Err(crate::codes::coded("3D000", format!("no dropped database {name} is kept (pondra.dropped lists those that are)")));
        }
        crate::undrop::unkeep_lake(&dir, None).await?;
        drop(leaves);
        self.awakes().entry(name.into()).or_default();
        self.look.notify_one();
        Ok(j!({"database": name, "undropped": true, "dir": dir}))
    }
}

/// A database being dropped or undropped (`Server::leave`).
struct Leaves<'a>(&'a Server, String);

impl Drop for Leaves<'_> {
    fn drop(&mut self) { self.0.leaving.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&self.1); }
}

/// What a request for a database is told while it is dropped, or undropped (`object_in_use`).
fn being_dropped(name: &str) -> anyhow::Error { crate::codes::coded("55006", format!("database \"{name}\" is being dropped, or brought back: ask again in a moment")) }

/// Run the server until stopped. Each database's node starts with `start` (`pondra serve`'s flags for a lake). `flight` is
/// the Flight address to listen on, if it serves Flight; `kafka_addr` the Kafka address, if it serves Kafka, and
/// `kafka_advertise` the address clients are told (`kafka::advertised`).
pub async fn serve(folder: String, addr: String, pg: Option<String>, flight: Option<String>, kafka_addr: Option<String>, kafka_advertise: Option<String>, default: Option<String>, start: crate::node::Start, auth: Arc<Auth>) -> Result<()> {
    let kafka_at = kafka_addr.as_deref().map(|k| crate::kafka::advertised(k, &addr, kafka_advertise)).transpose()?; // (a bad address fails the start, once)
    crate::tls::advertised(&addr); // (where a renewal of the certificate it shows must name too: its databases open later, `tls.rs`)
    let folder = match folder.contains("://") {
        true => folder.trim_end_matches('/').to_string(), // (a bucket's prefix)
        false => {
            crate::folders::make(&folder)?;
            std::fs::canonicalize(&folder)?.to_string_lossy().trim_start_matches(r"\\?\").to_string() // (Windows verbatim prefix)
        }
    };
    let tasks = crate::spawns::Tasks::new(crate::node::native(false).life.clone()); // (a panic in a loop of its own stops the process, as a node's)
    let listed = std::sync::Mutex::new(names(&folder).await?); // (not listed, it doesn't start: it would say its databases aren't there)
    let server: Shared = Arc::new(Server { folder: folder.clone(), addr: addr.clone(), default, start, auth, kafka: kafka_at, nodes: Default::default(), listed, starting: Default::default(), awake: Default::default(), look: Default::default(), leaving: Default::default(), tasks });
    let s = server.clone();
    server.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let stops = async {
            for round in 0u64.. {
                if round % 60 == 0 {
                    crate::undrop::sweep_lakes(&s.folder, crate::log::now_ms()).await; // (every ten minutes: the dropped databases whose time is up)
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
                s.reap().await;
            }
        };
        futures::join!(stops, s.wakes()); // (side by side: one database's slow start holds no other's stop)
    });
    // (the Postgres, Kafka and Flight doors' loops are one task, each doing nothing when its port isn't given: a port taken fails the start)
    let pg_listener = match &pg {
        Some(p) => Some(tokio::net::TcpListener::bind(p).await.with_context(|| format!("the Postgres port {p}"))?),
        None => None,
    };
    let mut kafka_doors = match &kafka_addr {
        Some(k) => Some(crate::tls::Doors::bind(k, crate::tls::Door::Kafka, &server.tasks, crate::auth::Door).await.with_context(|| format!("the Kafka port {k}"))?),
        None => None,
    };
    let flight_doors = match &flight {
        Some(at) => Some(crate::tls::Doors::bind(at, crate::tls::Door::Flight, &server.tasks, crate::auth::Door).await.with_context(|| format!("the Flight port {at}"))?), // (TLS too: `tls.rs`)
        None => None,
    };
    let s = server.clone();
    server.tasks.spawn_node(crate::spawns::Vital::Stop, async move {
        let postgres_accepts = async {
            let Some(listener) = pg_listener else { return std::future::pending::<()>().await };
            loop {
                let Ok((socket, _)) = listener.accept().await else { continue };
                let _ = socket.set_nodelay(true);
                let _ = crate::pg::keep_alive(&socket);
                let s2 = s.clone();
                s.tasks.spawn_as(crate::auth::Door, async move {
                    let s = s2;
                    if let Err(e) = postgres(&s, socket).await {
                        eprintln!("postgres connection: {e:#}");
                    }
                });
            }
        };
        let kafka_connections = async {
            let Some(doors) = kafka_doors.as_mut() else { return std::future::pending::<()>().await };
            while let Some((client, _)) = doors.next().await {
                let s2 = s.clone();
                s.tasks.spawn_as(crate::auth::Door, async move {
                    if let Err(e) = kafka(&s2, client).await {
                        eprintln!("kafka connection: {e:#}");
                    }
                });
            }
        };
        let flight_calls = async {
            let Some(doors) = flight_doors else { return std::future::pending::<()>().await };
            if let Err(e) = tonic::transport::Server::builder().add_service(Flights(s.clone())).serve_with_incoming(doors.stream()).await {
                eprintln!("flight: {e:#}");
            }
        };
        futures::join!(postgres_accepts, kafka_connections, flight_calls);
    });
    let app = Router::new()
        .route("/", get(crate::console::server_page))
        .route("/console/settings", get(crate::console::settings).put(crate::console::save_settings))
        .route("/console/{*file}", get(crate::console::file))
        .route("/databases", get(list).post(create))
        .route("/databases/{name}", axum::routing::delete(drop_db))
        .route("/databases/{name}/undrop", axum::routing::post(undrop_db))
        .route("/db/{name}", any(|State(s): State<Shared>, Path(name): Path<String>, req: Request| async move { route(&s, &name, "/", req).await }))
        .route("/db/{name}/{*rest}", any(|State(s): State<Shared>, Path((name, rest)): Path<(String, String)>, req: Request| async move { route(&s, &name, &format!("/{rest}"), req).await }))
        .fallback(|State(s): State<Shared>, req: Request| async move {
            let path = req.uri().path().to_string();
            let db = s.default_db().await;
            route(&s, &db, &path, req).await
        })
        .layer(axum::middleware::from_fn_with_state(server.clone(), plain))
        .with_state(server.clone());
    eprintln!("pondra serve: the lakes in {folder} as databases, on {addr}");
    let listener = crate::tls::Doors::bind(&addr, crate::tls::Door::Http, &server.tasks, crate::auth::Door).await?; // (TLS too: `tls.rs`)
    let stop = async {
        crate::cli::stopped(false).await;
    };
    axum::serve(listener, app.into_make_service_with_connect_info::<crate::tls::Peer>()).with_graceful_shutdown(stop).await?;
    server.tasks.abort_all(); // (its reaper and doors end before its databases' nodes are let go)
    let nodes: Vec<Node> = server.nodes.lock().await.drain().map(|(_, n)| n).collect();
    futures::future::join_all(nodes.into_iter().map(Node::close)).await; // (each drained and stopped, side by side)
    Ok(())
}

fn error(status: StatusCode, e: anyhow::Error) -> Response { crate::server::error_response(Some(status), &e) }

/// The token a request carries, and its role on this server.
fn role(s: &Server, req: &axum::http::HeaderMap) -> Role {
    s.auth.role(crate::auth::Credential::of_headers(req).token())
}

async fn list(State(s): State<Shared>, req: Request) -> Response {
    if role(&s, req.headers()) < Role::Read {
        return (StatusCode::UNAUTHORIZED, "this needs a token").into_response();
    }
    let running: Vec<String> = s.nodes.lock().await.keys().cloned().collect();
    let default = s.default_db().await;
    Json(s.databases().await.into_iter().map(|d| j!({"name": d, "running": running.contains(&d), "default": d == default})).collect::<Vec<_>>()).into_response()
}

/// `POST /databases` `{"name": "x"}`: a new, empty lake in the folder (what `CREATE DATABASE x` does).
async fn create(State(s): State<Shared>, req: Request) -> Response {
    if role(&s, req.headers()) < Role::Admin {
        return (StatusCode::UNAUTHORIZED, "this needs an admin token").into_response();
    }
    let Ok(body) = axum::body::to_bytes(req.into_body(), 1 << 20).await else { return StatusCode::BAD_REQUEST.into_response() };
    let name = serde_json::from_slice::<Value>(&body).ok().and_then(|v| v["name"].as_str().map(str::to_lowercase)).unwrap_or_default();
    match s.node(&name, true).await {
        Ok(_) => Json(j!({"database": name})).into_response(),
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

async fn drop_db(State(s): State<Shared>, Path(name): Path<String>, req: Request) -> Response {
    if role(&s, req.headers()) < Role::Admin {
        return (StatusCode::UNAUTHORIZED, "DROP DATABASE needs an admin token").into_response();
    }
    let if_exists = req.uri().query().is_some_and(|q| q.contains("if_exists=true"));
    let purge = req.uri().query().is_some_and(|q| q.contains("purge=true"));
    // (who dropped it, as the node it came through names its user: `pondra.dropped` shows it)
    let by = url::form_urlencoded::parse(req.uri().query().unwrap_or_default().as_bytes()).find(|(k, _)| k == "by").map(|(_, v)| v.to_string()).unwrap_or_default();
    match s.drop_db(&name.to_lowercase(), if_exists, purge, &by).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

async fn undrop_db(State(s): State<Shared>, Path(name): Path<String>, req: Request) -> Response {
    if role(&s, req.headers()) < Role::Admin {
        return (StatusCode::UNAUTHORIZED, "UNDROP DATABASE needs an admin token").into_response();
    }
    match s.undrop_db(&name.to_lowercase()).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

/// A request for database `name`, passed to its node's router in this process, as from this machine (the answer streamed
/// back as it comes). While the node starts again in place, 503 57P03 with why, which clients ask again on.
async fn route(s: &Server, name: &str, path: &str, req: Request) -> Response {
    use tower::ServiceExt;
    let name = name.to_lowercase();
    let create = s.makes(&name).await;
    let (doors, busy) = match s.node(&name, create).await {
        Ok(p) => p,
        Err(e) => return error(StatusCode::NOT_FOUND, e),
    };
    let router = match doors {
        Ok(d) => d.router,
        Err(why) => return (StatusCode::SERVICE_UNAVAILABLE, [("x-pondra-sqlstate", "57P03")], why).into_response(),
    };
    let (parts, body) = req.into_parts();
    let query = parts.uri.query().map(|q| format!("?{q}")).unwrap_or_default();
    let mut out = axum::http::Request::builder().method(parts.method).uri(format!("{path}{query}"));
    for (k, v) in parts.headers.iter().filter(|(k, _)| !matches!(k.as_str(), "host" | "content-length" | "transfer-encoding" | "connection")) {
        out = out.header(k, v);
    }
    let Ok(mut out) = out.body(body) else { return StatusCode::BAD_REQUEST.into_response() };
    // (from this machine, as the node's own door would see this server: who the client is, the `plain` layer said)
    let here = crate::tls::Peer { addr: std::net::SocketAddr::from(([127, 0, 0, 1], 0)), tls: false, signed: false, local: true };
    out.extensions_mut().insert(axum::extract::ConnectInfo(here));
    let res = router.oneshot(out).await.unwrap_or_else(|never| match never {});
    let (parts, body) = res.into_parts();
    let answer = futures::StreamExt::map(body.into_data_stream(), move |chunk| {
        let _ = &busy; // (in use until the whole answer has gone: a live query's for as long as it runs)
        chunk
    });
    Response::from_parts(parts, Body::from_stream(answer))
}

// ---------------------------------------------------------------- Arrow Flight

/// The server's Flight door (`--flight`): a call goes to the node of the database its `database` header names (gRPC
/// metadata, as `x-pondra-session` rides on HTTP; `FlightCallOptions(headers=[(b"database", b"sales")])` in pyarrow), else
/// to the default database, as an HTTP request outside `/db/` does. That node's door signs it in (`flight::Gate`): each
/// database's users, tokens and grants are its own. A database that doesn't exist is refused (3D000); one starting again
/// in place is unavailable for now (57P03), which a client asks again on.
#[derive(Clone)]
struct Flights(Shared);

impl tonic::server::NamedService for Flights {
    const NAME: &'static str = crate::flight::NAME;
}

impl tower::Service<axum::http::Request<tonic::body::Body>> for Flights {
    type Response = axum::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> { std::task::Poll::Ready(Ok(())) }

    fn call(&mut self, req: axum::http::Request<tonic::body::Body>) -> Self::Future {
        let s = self.0.clone();
        Box::pin(async move {
            let name = match req.headers().get("database").map(|v| v.to_str()) {
                Some(Ok(named)) => named.to_lowercase(),
                Some(Err(_)) => return Ok(crate::flight::refused("22023", "the database header is not text").into_http()),
                None => s.default_db().await,
            };
            let (door, busy) = match s.node(&name, s.makes(&name).await).await {
                Ok((Ok(d), busy)) => (d.flight, busy),
                Ok((Err(why), _)) => return Ok(crate::flight::refused("57P03", why).into_http()), // (starting again in place)
                Err(e) => {
                    let text = crate::ext::said(&e); // (as the Postgres door words it: "does not exist" is 3D000)
                    return Ok(crate::flight::refused(if text.contains("does not exist") { "3D000" } else { "XX000" }, text).into_http());
                }
            };
            let Some(mut door) = door else { return Ok(crate::flight::refused("XX000", "a database's node has a Flight door").into_http()) };
            let answer = tower::Service::call(&mut door, req).await?;
            // (in use until the whole answer has gone: a DoGet's stream, for as long as it runs)
            Ok(answer.map(|body| tonic::body::Body::new(http_body_util::BodyExt::map_frame(body, move |frame| {
                let _ = &busy;
                frame
            }))))
        })
    }
}

// ---------------------------------------------------------------- Postgres

/// A Postgres connection: its startup message says the database; from then on, the bytes go to
/// and from that database's node as they are.
/// A plain connection from another machine, when this server takes TLS: refused, saying why. With
/// no tokens, a browser's page from elsewhere is refused here too (`auth::cross_site`), and what the
/// browser said of its page goes no further: the databases' nodes are asked from this machine.
async fn plain(State(s): State<Shared>, axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<crate::tls::Peer>, mut req: Request, next: axum::middleware::Next) -> Response {
    if !peer.allowed() {
        return (StatusCode::FORBIDDEN, crate::net::PLAIN).into_response();
    }
    // (a password from another machine crosses only TLS, as a node's own door says: its node sees this machine)
    let credential = crate::auth::Credential::of_headers(req.headers()); // (read alike at every door: `auth::Credential`)
    if let Some(why) = credential.malformed() {
        return (StatusCode::UNAUTHORIZED, why).into_response();
    }
    let basic = matches!(credential, crate::auth::Credential::Password { .. });
    if (basic || req.uri().path().ends_with("/login")) && !peer.may_send_password() {
        return (StatusCode::FORBIDDEN, crate::net::PASSWORD_PLAIN).into_response();
    }
    if !s.auth.on() && !req.headers().contains_key("authorization") {
        if let Some(why) = crate::auth::cross_site(req.headers(), req.method(), Some(peer.addr), &s.addr) {
            return (StatusCode::FORBIDDEN, why).into_response();
        }
    }
    for k in ["origin", "sec-fetch-site", "sec-fetch-mode", "sec-fetch-dest", "sec-fetch-user"] {
        req.headers_mut().remove(k);
    }
    // (who the client is, for the node to count its failed sign-ins by, with the key this server gave its
    // nodes: `Peer::client`, behind a trusted proxy the client it names; whatever the client said goes)
    let client = format!("{} {}", crate::tls::lakes_key(), peer.client(req.headers()));
    req.headers_mut().insert(crate::tls::CLIENT, client.parse().expect("a key and an address are a header value"));
    // (and where it reached this server, with its database's path: a sign-in's redirect address, `Peer::origin`)
    let db = req.uri().path().strip_prefix("/db/").and_then(|r| r.split('/').next()).map(|d| format!("/db/{d}")).unwrap_or_default();
    match peer.origin(req.headers(), req.uri()).and_then(|o| format!("{} {o}{db}", crate::tls::lakes_key()).parse().ok()) {
        Some(origin) => req.headers_mut().insert(crate::tls::ORIGIN, origin),
        None => req.headers_mut().remove(crate::tls::ORIGIN),
    };
    next.run(req).await
}

async fn postgres(s: &Server, tcp: tokio::net::TcpStream) -> Result<()> {
    let addr = tcp.peer_addr()?;
    let mut client = crate::tls::Conn::Plain(tcp);
    let startup = loop {
        let len = client.read_i32().await? as usize;
        anyhow::ensure!((8..=10_000).contains(&len), "not a Postgres client");
        let mut body = vec![0; len - 4];
        client.read_exact(&mut body).await?;
        match (i32::from_be_bytes(body[..4].try_into()?), client.is_tls(), crate::tls::pg()) {
            (80_877_103, false, Some(tls)) => {
                // (SSL: the client's TLS ends here; its database's node is on this machine)
                client.write_all(b"S").await?;
                let crate::tls::Conn::Plain(tcp) = client else { unreachable!() };
                client = crate::tls::Conn::Tls(Box::new(tls.accept(tcp).await?));
            }
            (80_877_103 | 80_877_104, _, _) => client.write_all(b"N").await?, // (GSS: not here)
            (80_877_102, _, _) => {
                s.cancel(&body[4..]).await; // (all its connection is for)
                return Ok(());
            }
            _ => break [(len as i32).to_be_bytes().to_vec(), body].concat(),
        }
    };
    if !crate::tls::pg_allowed(client.is_tls(), addr) {
        let fields = [("S", "FATAL"), ("V", "FATAL"), ("C", "28000"), ("M", crate::net::PLAIN)];
        let body: Vec<u8> = fields.iter().flat_map(|(k, v)| [k.as_bytes(), v.as_bytes(), b"\0"].concat()).chain([0u8]).collect();
        client.write_all(&[b"E".to_vec(), ((body.len() + 4) as i32).to_be_bytes().to_vec(), body].concat()).await?;
        return Ok(());
    }
    let params: Vec<String> = startup[8..].split(|b| *b == 0).map(|p| String::from_utf8_lossy(p).to_string()).collect();
    let param = |k: &str| params.chunks(2).find(|p| p.len() == 2 && p[0] == k).map(|p| p[1].clone());
    let fallback = s.default_db().await;
    let name = param("database").or_else(|| param("user")).unwrap_or_else(|| fallback.clone()).to_lowercase();
    let fatal = |code: &str, text: &str| {
        let fields = [("S", "FATAL"), ("V", "FATAL"), ("C", code), ("M", text)];
        let body: Vec<u8> = fields.iter().flat_map(|(k, v)| [k.as_bytes(), v.as_bytes(), b"\0"].concat()).chain([0u8]).collect();
        [b"E".to_vec(), ((body.len() + 4) as i32).to_be_bytes().to_vec(), body].concat()
    };
    let (door, _busy) = match s.node(&name, s.makes(&name).await).await {
        Ok((Ok(d), busy)) => (d.pg, busy),
        Ok((Err(why), _)) => {
            client.write_all(&fatal("57P03", &why)).await?; // (starting again in place: the client connects again)
            return Ok(());
        }
        Err(e) => {
            let text = crate::ext::said(&e); // (the words a client is sent; "does not exist" survives said, so the code reads the same)
            let code = if text.contains("does not exist") { "3D000" } else { "XX000" };
            client.write_all(&fatal(code, &text)).await?;
            return Ok(());
        }
    };
    // (the connection is the node's from here: its startup message, then the client's bytes as they come)
    let door = door.context("a database's node has a Postgres door")?;
    let mut ours = handed(&door, (addr, client.is_tls())).await?;
    ours.write_all(&startup).await?;
    tokio::io::copy_bidirectional(&mut client, &mut ours).await?;
    Ok(())
}

/// A Kafka connection: its sign-in names its database (`sales/ann`, or OAUTHBEARER's `database=` extension), else the default.
/// The node's Kafka door takes the connection whole, from the request that named the database on (`kafka::hello` reads
/// up to it). The node is kept busy until the connection closes, as a Postgres connection keeps its own.
async fn kafka(s: &Server, mut client: crate::tls::Conn) -> Result<()> {
    let (named, first) = crate::kafka::hello(&mut client).await?;
    let name = match named {
        Some(n) => n, // (lowercased, as a database's name is: `kafka::hello`)
        None => s.default_db().await,
    };
    let (door, _busy) = match s.node(&name, s.makes(&name).await).await {
        Ok((Ok(d), busy)) => (d.kafka, busy),
        Ok((Err(_), _)) => return Ok(()), // (starting again in place: the connection closes, and the client connects again)
        Err(e) => {
            // (the words a client is sent: "does not exist" survives said, as Postgres's do)
            let words = crate::ext::said(&e);
            if let Some(refused) = crate::kafka::sasl_refused(&first, &words) {
                client.write_all(&refused).await?;
            }
            return Ok(());
        }
    };
    let door = door.context("a database's node has a Kafka door")?;
    if let Some(done) = door.take(client, Some(first)) {
        let _ = done.await;
    }
    Ok(())
}

/// A connection handed to a database's Postgres door, and this end of it: a pair of sockets in this process, no port.
#[cfg(unix)]
async fn handed(door: &crate::pg::Door, peer: crate::pg::Peer) -> Result<tokio::net::UnixStream> {
    let (ours, theirs) = tokio::net::UnixStream::pair()?;
    door.take_passed(theirs, peer);
    Ok(ours)
}

/// (Windows has no pair of sockets: a listener on this machine for this one connection, which takes ours alone)
#[cfg(not(unix))]
async fn handed(door: &crate::pg::Door, peer: crate::pg::Peer) -> Result<tokio::net::TcpStream> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let ours = tokio::net::TcpStream::connect(listener.local_addr()?).await?;
    ours.set_nodelay(true)?;
    loop {
        let (theirs, from) = listener.accept().await?;
        if from == ours.local_addr()? {
            door.take_handed(theirs, peer);
            return Ok(ours);
        }
    }
}

#[cfg(test)]
mod tests {
    /// A folder that can't be listed is an error, and none that isn't there is empty: `serve` made a lake at the root of a
    /// folder of databases whose listing failed once, and hid them all.
    #[tokio::test]
    async fn a_folder_that_cannot_be_listed_is_not_an_empty_one() {
        let at = std::env::temp_dir().join(format!("pondra-unlisted-{}", uuid::Uuid::new_v4().simple()));
        assert!(!super::holds_lakes(at.to_str().unwrap()).await.unwrap(), "not made yet");
        std::fs::write(&at, "no folder").unwrap(); // (listing a file fails, as a folder nobody may read does)
        assert!(super::holds_lakes(at.to_str().unwrap()).await.is_err());
        std::fs::remove_file(&at).unwrap();
    }
}
