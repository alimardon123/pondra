//! The node's lake and what runs on it: `App`, the handle every door and form takes, with its queries and the answers
//! kept for them, tiering, and the tasks and views filled from the log. The doors (`server.rs` and the rest) hold one
//! and call into it.
use crate::log::{Log, Sequencer};
use crate::store::*;
use crate::tier::tier_table;
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// When a lake's retention last ran (`App::retain`: every 10 s at most).
#[derive(Default)]
pub struct Retention {
    last: std::sync::atomic::AtomicU64,
}

impl crate::lake_state::LakeState for Retention {
    const NAME: &'static str = "retention";
    const ABOUT: &'static str = "when its retention last ran (every 10 s at most)";
    fn make() -> Self { Retention::default() }
}

/// The node, as its doors, its jobs and its loops hold it: one handle over its parts, so a clone is one count. A request clones
/// it once for each layer it passes, and a count for each part made that a fifth of a key lookup's CPU under full load (12-21).
#[derive(Clone)]
pub struct App(Arc<Parts>);

impl App {
    pub fn new(parts: Parts) -> Self { App(Arc::new(parts)) }
}

impl std::ops::Deref for App {
    type Target = Parts;
    fn deref(&self) -> &Parts { &self.0 }
}

/// What a node is made of (`App`).
pub struct Parts {
    pub lake: Arc<Lake>,
    pub members: Arc<dyn crate::members::Members>,
    pub log: Option<Arc<Log>>,       // this node's batcher; None on read-only nodes
    pub seq: Option<Arc<Sequencer>>, // the leader's sequencer
    pub lock: Arc<crate::lake_lock::LakeLock>, // serialises everything that rewrites table metadata (`lake_lock::LakeLock`)
    pub retain_ms: u64,
    pub results: Arc<Results>,       // recent query results (see `Results`)
    pub replica: Option<Arc<crate::replica::ReplicaLog>>, // what this follower holds for the leader
    pub auth: Arc<crate::auth::Auth>,
    pub tables: Arc<tokio::sync::Mutex<crate::tier::Tables>>, // what this node knows of each table: for the leader's tiering rounds and /metrics (`tier::refresh`)
    pub log_pass: Arc<tokio::sync::Mutex<crate::tier::LogPass>>, // the log as far as the leader's last round read it (`tier::LogPass`)
    pub merging: Arc<tokio::sync::Mutex<()>>, // held by a compaction step's merges, run outside the lake's lock: one step's at a time (`App::compact_step`)
    pub turns: &'static Turns,       // what its queries wait for (`turns`)
    pub folding: Arc<tokio::sync::Mutex<()>>, // held by a tier step, whose folds run outside the lake's lock: one step at a time (`App::tier_step`)
}

/// What a tier step has to do (`App::due`): the tables it folds, each after its tombstones where the log holds some (their
/// table, first), and those it purges.
struct Due {
    folds: Vec<(Option<String>, String)>,
    purges: Vec<String>,
}

/// Recent query results. By default a result is reused only while what it was made from is as it was (`KeptBy`: the
/// versions of the tables it read, `Catalog::seen`, or else the catalog's version, `Catalog::version`), so a dashboard's
/// repeated query costs a hash lookup until a commit changes what it reads, however many ask. With `?stale_ms=N` a
/// caller accepts one up to N ms old instead — for dashboards over tables that change every few milliseconds — and while one
/// request recomputes an expired result, the others keep getting the previous one.
pub struct Results(std::sync::Mutex<crate::ledger::ByteLru<String, Cached>>, std::sync::Mutex<HashMap<String, Arc<Flight>>>);

/// Arrivals so far, and (under the lock: one computation at a time) the arrivals the last
/// computation covers, with its result.
type Flight = (std::sync::atomic::AtomicU64, Mutex<(u64, Option<bytes::Bytes>)>);

struct Cached {
    kept: crate::store::KeptBy, // what it was made from (`Catalog::seen`, or the catalog's version)
    at: crate::clock::Instant,
    body: crate::answer::Remembered,
    refreshing: Option<crate::clock::Instant>, // a request is computing a newer one (stale mode)
}

impl Default for Results {
    fn default() -> Self { Results(std::sync::Mutex::new(crate::ledger::ByteLru::new(Self::MAX)), Default::default()) }
}

impl Results {
    const MAX: usize = 64 << 20;
    /// The biggest answer kept, by every door that keeps one: big results aren't what dashboards repeat.
    pub(crate) const BIGGEST: usize = 1 << 20;

    fn flight(&self, key: &str) -> Arc<Flight> {
        let mut f = self.1.lock().unwrap();
        if f.len() > 10_000 {
            f.clear(); // (a flight in progress keeps its own handle)
        }
        f.entry(key.to_string()).or_default().clone()
    }

    /// The answer under `key`, if it still holds with the catalog at version `now` (`KeptBy::holds`).
    fn get(&self, key: &str, now: u64, stale: Option<Duration>, cat: &crate::store::Catalog) -> Option<crate::answer::Remembered> {
        let mut c = self.0.lock().unwrap();
        let e = c.get_mut(key)?;
        let fresh_enough = stale.is_some_and(|s| e.at.elapsed() <= s);
        let someone_refreshing = stale.is_some() && e.refreshing.is_some_and(|t| t.elapsed() < Duration::from_secs(10));
        if e.kept.holds(cat, now) || fresh_enough || someone_refreshing {
            return Some(e.body.clone());
        }
        if stale.is_some() {
            e.refreshing = Some(crate::clock::Instant::now()); // this caller recomputes; the rest wait on nobody
        }
        None
    }

    fn put(&self, key: String, kept: crate::store::KeptBy, body: bytes::Bytes) {
        if body.len() > Self::BIGGEST {
            return; // (the body as kept, its JSON or CSV too: what the cache holds. Whether an answer may be kept is `query::answer_bytes`)
        }
        // (an answer kept as Arrow may have its rows read once, held beside its bytes: charged for both. The key starts with
        // `takes.kept_as()`, which is `arrow` for `KeptRows`: statement.rs's key format)
        let bytes = key.len() + body.len() * if key.starts_with("arrow|") { 2 } else { 1 }; // (its key is held too: a statement's text, and the values it was bound with)
        let left = self.0.lock().unwrap().put(key, Cached { kept, at: crate::clock::Instant::now(), body: crate::answer::Remembered::new(body), refreshing: None }, bytes);
        drop(left); // (let go of outside the lock)
    }
}

/// The remembered answers, as the node's line counts them (`cache_bytes{cache="answers"}`): the least recently asked give
/// their memory back first.
impl crate::ledger::Charged for Results {
    fn held(&self) -> usize { crate::ledger::Charged::held(&self.0) }

    fn give_back(&self, bytes: usize) -> usize { crate::ledger::Charged::give_back(&self.0, bytes) }

    fn gives_back(&self) -> bool { true }
}

impl App {
    /// Does nothing need a sign-in here? (No token set, no user who signs in, and the node listens on
    /// this machine only. A node on the network is never open: its leader made the lake's first user
    /// before it served (`users::first_user`), and a follower of a lake with none yet refuses everyone
    /// until one has a token (`pondra token`). Nor is a node a program started for itself (`owned`):
    /// it answers only that program, a token or a user. A node that just started asks once it holds
    /// what its leader had: a mirror seeded before the first user was flushed knows of none.)
    pub async fn open(&self) -> bool {
        if self.auth.on() || self.auth.network() || self.auth.owned() {
            return false;
        }
        if self.lake.caught_up().await.is_err() {
            return false; // (still catching up after 10 s: its catalog may lack its leader's users, so it is never open on its word)
        }
        if crate::users::signed(&self.lake).await {
            return false; // (served with tokens once: a node started without them answers no one, `users::signed`)
        }
        !crate::users::any(&self.lake).await
    }
}

tokio::task_local! {
    /// The query turn of the statement this task runs (`App::query_listed`).
    static TURN: Turn;
    /// Set around the query whose answer a door sends back (`answering`), with what its columns are headed by there.
    static ANSWERING: Option<Arc<crate::headings::Headings>>;
}

#[cfg(test)]
tokio::task_local! {
    /// What a test has happen once the version that an answer is to be kept under is read (`App::remembered`).
    pub(crate) static MEANWHILE: Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>;
}

/// `f`, a door's query whose rows it sends back: the one answer `MAX_ROWS` cuts (`App::run_query`). Any other query, one a
/// write, a script's loop, a variable or a procedure reads, runs whole, wherever it runs (11-20 audit H1).
/// Its columns go out under `headings`.
pub async fn answering<F: std::future::Future>(headings: Option<Arc<crate::headings::Headings>>, f: F) -> F::Output { ANSWERING.scope(headings, f).await }

/// A door's answer under `MAX_ROWS n` (`cap`): its first n rows, and when it had more, its batches saying so and the cut
/// said at every door (`answer::cut`, `answer::cut_said`), and true. The one cut: a query's (`App::run_query`), a write's
/// RETURNING's and a writing WITH's (`routines::one_of`).
pub fn cut(batches: Vec<RecordBatch>, cap: Option<u64>) -> anyhow::Result<(Vec<RecordBatch>, bool)> {
    let Some(n) = cap else { return Ok((batches, false)) };
    let (batches, cut) = crate::answer::cut(batches, n)?;
    if cut {
        crate::routines::heard(crate::answer::cut_said(n));
    }
    Ok((batches, cut))
}

/// The node's turns for queries: `PONDRA_QUERIES` run at once (4 a core, 16 at least), in the order
/// they asked, and a query that waits `PONDRA_QUEUE_SECS` (60) for one is refused (53300). Without
/// them a burst of clients ran at once, and the memory they used was DataFusion's to count only in
/// part (see `query::collect`), so the node could run out of it.
pub struct Turns {
    turns: tokio::sync::Semaphore,
    most: usize,
    wait: Duration,
}

static TURNS: std::sync::LazyLock<Turns> = std::sync::LazyLock::new(|| Turns::new(crate::env::value("PONDRA_QUERIES")));

/// The turns `node`'s queries take: its process's, whose nodes share the memory they use.
#[cfg_attr(not(test), allow(unused_variables))]
pub fn turns(node: &crate::node_state::NodeState) -> &'static Turns {
    #[cfg(test)] // (a test's node told how many has its own: a test that takes them all would hold up the others in its process)
    if let Some(most) = node.settings.parse("PONDRA_QUERIES") {
        return Box::leak(Box::new(Turns::new(most)));
    }
    &TURNS
}

/// A turn taken: its place among those that run, and in the gauge that counts them.
type Taken = (tokio::sync::SemaphorePermit<'static>, crate::metrics::Now);

impl Turns {
    fn new(most: usize) -> Turns {
        let most = most.max(1);
        Turns { turns: tokio::sync::Semaphore::new(most), most, wait: crate::env::secs("PONDRA_QUEUE_SECS") }
    }

    /// A turn for one query, once it is its turn (in line, counted as waiting), or 53300 past `most`. The line is in the order
    /// they came, so one that waits for as long as it takes (None) isn't kept out by those that come after it.
    async fn turn(&'static self, most: Option<Duration>) -> anyhow::Result<Taken> {
        let waiting = crate::metrics::Now::new(&crate::metrics::WAITING);
        let got = match most {
            Some(most) => tokio::time::timeout(most, self.turns.acquire()).await,
            None => Ok(self.turns.acquire().await),
        };
        drop(waiting);
        match got {
            Ok(Ok(permit)) => Ok((permit, crate::metrics::Now::new(&crate::metrics::RUNNING))),
            _ => Err(crate::codes::coded("53300", format!("this node is running {} queries, its most at once (PONDRA_QUERIES): try again, or ask another node", self.most))),
        }
    }
}

/// One query's turn, from its start until its answer is handed over whole. It is let go of while nobody takes that answer
/// (`rests`: a portal read in part, a client that stopped reading), for the query runs nothing then: sixteen such portals
/// kept every other client of a node waiting.
struct Turn {
    of: &'static Turns,
    taken: std::sync::Mutex<Option<Taken>>, // (None: it rests)
}

impl Turn {
    fn taken(&self) -> std::sync::MutexGuard<'_, Option<Taken>> { self.taken.lock().unwrap_or_else(|e| e.into_inner()) }
}

/// How long a door may take none of an answer before its query's turn goes to the next in line: longer than a client that
/// reads is between two pieces, so its query stands in line once.
const RESTS_AFTER: Duration = Duration::from_secs(1);

/// `wait`, for its door to take more of the answer of the query this task runs: past `RESTS_AFTER` with its turn let go of.
pub async fn rests<T>(wait: impl std::future::Future<Output = T>) -> T {
    let mut wait = std::pin::pin!(wait);
    if let Ok(taken) = tokio::time::timeout(RESTS_AFTER, wait.as_mut()).await {
        return taken;
    }
    let _ = TURN.try_with(|t| t.taken().take());
    wait.await
}

/// Takes a turn again for the query this task runs, where it let go of its own (`rests`): in line as any other, before more
/// of its plan runs, but never refused one: its client has rows of it, and its own timeout, a cancel or its client's going
/// ends the wait.
pub async fn goes_on() -> anyhow::Result<()> {
    if let Ok(Some(turns)) = TURN.try_with(|t| t.taken().is_none().then_some(t.of)) {
        let taken = turns.turn(None).await?;
        TURN.with(|t| *t.taken() = Some(taken));
    }
    Ok(())
}

/// Each table's job, four at a time: the answers of those that worked, and a line for `failed`
/// naming each that didn't.
async fn each<'a, T>(jobs: Vec<impl std::future::Future<Output = (&'a String, anyhow::Result<T>)>>, failed: &mut Vec<String>) -> Vec<T> {
    let mut done = vec![];
    for (table, r) in futures::stream::iter(jobs).buffer_unordered(4).collect::<Vec<_>>().await {
        match r {
            Ok(v) => done.push(v),
            Err(e) => failed.push(format!("{table}: {e:#}")),
        }
    }
    done
}

/// `e`, where its plan says it stood in `query`, the text planned (DataFusion's span, `engine::spot`), standing there:
/// not yet in its caller's text, which a script's statement's is only where the script says so (`codes::lifted`,
/// `codes::placed`). One that says a spot already keeps it. On an error's way out only.
fn spot_within(e: anyhow::Error, query: &str) -> anyhow::Error {
    if crate::codes::spotted(&e) {
        return e;
    }
    match crate::engine::spot(&e).and_then(|place| crate::codes::position(query, Some(place))) {
        Some(position) => crate::codes::At::within(e, query, position),
        None => e,
    }
}

/// Whether `error` is `sys::hide`'s EXCLUDE naming a column its table lacks: the query names a system column or `_deleted` as
/// the session decides it (`mentioned::columns`), and the error's words name one too.
fn excluded(query: &str, error: &str) -> bool {
    let (system, deleted) = crate::mentioned::columns(query);
    (system && crate::sys::mentioned(error)) || (deleted && crate::query::names_deleted(error))
}

/// Whether `query` is answered from Postgres's catalog (`pg_catalog::asked`), which reads its text: a request's typed
/// parameters are bound into the text first (`statement::one_statement` leaves it to the script runner).
pub(crate) fn postgres_catalog(query: &str) -> bool { catalog_reads(query).0 }

/// Whether `query` reads a catalog (`pg_catalog::reads`): Postgres's, answered from its own, and `pondra.parts`. The
/// results cache keeps their answers under who asks and from where too (`App::version_for`).
fn catalog_reads(query: &str) -> (bool, bool) { crate::pg_catalog::reads(query) }

/// The words that make an answer move, as `moves` finds them: the clock, by its names in other databases too, random values, the session's user, sequences, advisory locks, the
/// catalog's views that change without a commit. A word that is one of a longer name's end (`mynow()`) isn't one.
const MOVING: &[&str] = &["now()", "pg_sleep(", "statement_timestamp(", "transaction_timestamp(", "clock_timestamp(", "timeofday(", "get_current_timestamp(", "get_current_time(", "localtime", "getdate(", "sysdatetime(", "curdate(", "unix_timestamp()", "ago(", "today(", "random(", "current_", "session_user", "uuid(", "gen_random_uuid(", "uuid_generate_v4(", "gen_random_bytes(", "uuidv7(", "explain", "pondra.runs", "pondra.tasks", "pondra.audit", "pondra$audit", "pondra.history", "pondra$history", "pondra.lineage", "pondra.usage", "pondra.loads", "pondra.learned", "pondra.flows", "pondra.variables", "pondra.find", "pondra.describe", "pondra.tags", "pondra.dropped", "files(", "nextval(", "currval(", "lastval(", "setval(", "pg_advisory_", "pg_try_advisory_"]; // (files outside the lake change on their own; `files()` lists objects put since, and `pondra.dropped` those deleted; a view's failing runs, `pondra.flows`' `error`, commit nothing; an advisory lock taken or let go is no answer again)

/// Does `text` name a word that makes its answer move (`MOVING`), an `AT (OFFSET => …)` (a moment that moves: n seconds before
/// now) or a file's `ext:` name? A word counts only where a word starts (`pondra_uuid(x)` reads its argument, `uuid()` makes one),
/// and every occurrence of every word is seen (`find_overlapping_iter`), so one rejected doesn't hide another. ASCII case only:
/// a non-ASCII letter whose lower case is ASCII (the Kelvin sign) no longer matches its ASCII word here, as `to_lowercase` let it.
pub(crate) fn moves(text: &str) -> bool {
    // (AT (OFFSET => -n) is n seconds before now: a moment that moves. Expanded, a table as it was is named `"at:…"`, which holds
    // its AT (…) as written: `past_names::spelled`)
    static OFFSET: crate::text::Look = crate::text::Look::new(&["offset"], || regex::Regex::new(r"(?i)\bAT\s*\(\s*OFFSET\s*=>").expect("a regex"));
    static WORDS: std::sync::LazyLock<aho_corasick::AhoCorasick> = std::sync::LazyLock::new(|| aho_corasick::AhoCorasick::builder().ascii_case_insensitive(true).build(MOVING).expect("the words"));
    let starts = |i: usize| !text[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_');
    WORDS.find_overlapping_iter(text).any(|m| starts(m.start())) || OFFSET.is_match(text) || crate::ext_names::mentioned(text)
}

impl App {
    pub fn log(&self) -> anyhow::Result<&Log> { self.log.as_deref().ok_or_else(|| anyhow::anyhow!("read-only node")) }

    /// Phase 6's entry (step 8, l6/step8-run-plan.md): a statement as the front made it (`front::Expanded`), its `$n`
    /// bound to `params` once planned (`engine::bound`; here only, as the nodes a spread query is sent to get its text),
    /// planned and run. It is planned from its parse, handed down as a value: `front.tree`, the front's, rewritten as a tree
    /// (`sys::planned_front`), or with none its text's, parsed once where its session plans from a parse
    /// (`query::session_parsed`, `engine::planned_from`). A rewritten print is kept as no text's parse, so nothing finds the
    /// tree by that print. The text goes along for what reads it as text: its history, the nodes a spread query is sent to,
    /// the checks of what it reads (`here_only_for`).
    pub async fn query_front(&self, front: &crate::front::Expanded, params: &crate::engine::Params, spread: Option<&str>, scope: &crate::rights::Scope) -> anyhow::Result<Vec<RecordBatch>> {
        match self.query_planned(&crate::sys::planned_front(front, true)?, params, spread, scope).await {
            // (as `query`: `*` left as it is when `sys::hide`'s EXCLUDE names a column its table lacks, the tree rewritten
            // again without it; a plan's spot is one in that text, as `query_as` says it)
            Err(e) if crate::query::handed().is_none() && excluded(&front.text, &format!("{e:#}")) => {
                let again = crate::sys::planned_front(front, false)?;
                self.query_planned(&again, params, spread, scope).await.map_err(|e| spot_within(e, &again.text))
            }
            r => r,
        }
    }

    /// `query_as` for a statement the front made, planned from its tree (`query_front`), its work on the heap as there.
    #[inline(never)]
    fn query_planned<'a>(&'a self, front: &'a crate::front::Expanded, params: &'a crate::engine::Params, spread: Option<&'a str>, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, anyhow::Result<Vec<RecordBatch>>> {
        Box::pin(crate::ext::listing(self.query_listed(&front.text, front.tree.as_ref(), params, spread, false, scope)))
    }

    /// Run a query for `scope` (its asker's: `routines::Who`): across the cluster when the tables are big (`spread`: "1"
    /// always, "0" never).
    pub async fn query(&self, query: &str, spread: Option<&str>, scope: &crate::rights::Scope) -> anyhow::Result<Vec<RecordBatch>> {
        match self.query_as(&crate::sys::planned(query)?, None, spread, false, scope).await {
            // (`*` left as it is when `sys::hide`'s EXCLUDE names a column its table lacks: a
            // stored view's, say)
            Err(e) if crate::query::handed().is_none() && excluded(query, &format!("{e:#}")) => self.query_as(&crate::asof::as_of(query)?, None, spread, false, scope).await, // (an answer half sent is never run again)
            r => r,
        }
    }

    /// Run a query as rewritten (`sys::planned`: ASOF JOIN as DataFusion can plan it), planned from `tree`, its parse,
    /// where its caller has one (`sys::planned_front`'s, for the door whose SQL may read files here:
    /// `statement::run_once`); `files`: it may read files on this machine (`owner`). Its work — over 100 KB of it,
    /// planning and running a query — is made on the heap, here: a caller waiting for it holds a pointer, so
    /// procedures calling procedures 16 deep don't run out of stack.
    #[inline(never)]
    pub fn query_as<'a>(&'a self, query: &'a str, tree: Option<&'a crate::context::Parsed>, spread: Option<&'a str>, files: bool, scope: &'a crate::rights::Scope) -> futures::future::BoxFuture<'a, anyhow::Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            // (every door: files listed once a statement; a plan's spot is one in `query`, which a script's door may say: E1)
            crate::ext::listing(self.query_listed(query, tree, &[], spread, files, scope)).await.map_err(|e| spot_within(e, query))
        })
    }

    /// Whether `query` must run on this node alone: rows sent with the request are here only; so are
    /// the session's temporary tables, its transaction, settings and variables, a past it reads, and
    /// a Python table function's call; and a user granted some tables has its grants checked where
    /// the query is planned, here. So does a view that says `current_schema()` read under a path of
    /// the session's own: the other nodes read it with no session, as its reader's path says. And
    /// so do a session's queries while it holds temporary secrets, which only this node has, and one
    /// that reads a list read now (`pondra.metrics`), whose rows this node gathers from every member
    /// (`each_node`). `here_only_for`, for a query planned for `scope`.
    pub async fn here_only_for(&self, query: &str, scope: &crate::rights::Scope) -> bool {
        self.here_only_why(query, scope).await.is_some()
    }

    /// The reason `here_only_for` holds for `query`, the first check that does (in its order), with its words (`guard::Why`).
    pub(crate) async fn here_only_why(&self, query: &str, scope: &crate::rights::Scope) -> Option<crate::guard::Why> {
        use crate::guard::Why;
        if crate::query::sent() {
            return Some(Why::Sent);
        }
        if crate::lists::of_a_node(query) {
            return Some(Why::ListNow);
        }
        if crate::temp::mentioned(query) {
            return Some(Why::TempTable);
        }
        if let Some(name) = crate::temp::called(query) {
            return Some(Why::TempCall(name));
        }
        if crate::advisory::calls(query) {
            return Some(Why::Advisory);
        }
        if crate::temp::holds_secrets() {
            return Some(Why::Secrets);
        }
        if crate::past_names::mentioned(query) {
            return Some(Why::Past);
        }
        if crate::change_feed::read(query) {
            return Some(Why::Changes);
        }
        if crate::finish::reads_parts(query) {
            return Some(Why::Parts);
        }
        if crate::txn::open() {
            return Some(Why::Txn);
        }
        if crate::spmd::keeps_session(&self.lake).await {
            return Some(Why::Settings);
        }
        if crate::vars::mentioned(query) {
            return Some(Why::Variables);
        }
        if crate::routines::pinned(&self.lake, query, scope).await {
            return Some(Why::Pinned);
        }
        if !scope.whole() {
            return Some(Why::Grants);
        }
        if crate::path::reads_current(&self.lake, query, scope).await {
            return Some(Why::CurrentPath);
        }
        None
    }

    /// Where `query` runs, decided once (`spmd::Chosen`): the run path's checks in their order (`spread` "0", typed
    /// parameters, `here_only_why`, one node), then `spmd::ready`'s. `look`: `Run` probes, counts and prints as a run does;
    /// `Explain` only says. `tree`: its parse, for the parts planned here (`spmd::Slice::tree`).
    pub(crate) async fn choose(&self, query: &str, tree: Option<&crate::context::Parsed>, params: &crate::engine::Params, spread: Option<&str>, look: crate::guard::Look, scope: &crate::rights::Scope) -> anyhow::Result<crate::spmd::Chosen> {
        use crate::guard::Why;
        use crate::spmd::Chosen;
        if spread == Some("0") {
            return Ok(Chosen::Here(Why::SpreadOff));
        }
        // (typed parameters: here only, as the nodes it would be sent to are sent its text, which doesn't carry them)
        if !params.is_empty() {
            return Ok(Chosen::Here(Why::Params));
        }
        if let Some(why) = self.here_only_why(query, scope).await {
            return Ok(Chosen::Here(why));
        }
        let over = match crate::spmd::Over::of(&*self.members, &self.lake, query, tree).await {
            Ok(over) => over,
            Err(e) => return Ok(Chosen::Refused(e)),
        };
        if over.live < 2 {
            return Ok(Chosen::Here(Why::OneNode));
        }
        // (boxed: a query on one node carries none of its future)
        match Box::pin(crate::spmd::ready(&self.lake, &over, self.members.me(), query, tree, spread == Some("1"), look, scope)).await? {
            Ok(ready) => Ok(Chosen::May(over, ready)),
            Err(why) => Ok(Chosen::Here(why)),
        }
    }

    /// Where a plain EXPLAIN's query would run, and why, said without running anything (`choose` as `Look::Explain`, then
    /// `spmd::would`). It never fails the EXPLAIN: an error is its reason (`Why::Failed`).
    pub(crate) async fn choice(&self, query: &str, params: &crate::engine::Params, spread: Option<&str>, scope: &crate::rights::Scope) -> crate::guard::Choice {
        use crate::spmd::Chosen;
        let said = match self.choose(query, None, params, spread, crate::guard::Look::Explain, scope).await {
            Ok(Chosen::Here(why)) => return crate::guard::Choice::here(why),
            Ok(Chosen::May(over, ready)) => Box::pin(crate::spmd::would(&self.lake, &over, ready, self.members.me(), query, scope)).await,
            Ok(Chosen::Refused(e)) => Err(e),
            Err(e) => Err(e),
        };
        said.unwrap_or_else(|e| crate::guard::Choice::here(crate::guard::Why::Failed(format!("{e:#}"))))
    }

    /// A query on one of the node's turns (`Turns`): a query run inside another one this task runs
    /// (a procedure's, a view's) is served by the turn its caller holds, never waiting for one.
    /// `tree`: `query`'s parse, when the caller has it (`query_front`); `params`: its placeholders' values (`engine::bound`).
    async fn query_listed(&self, query: &str, tree: Option<&crate::context::Parsed>, params: &crate::engine::Params, spread: Option<&str>, files: bool, scope: &crate::rights::Scope) -> anyhow::Result<Vec<RecordBatch>> {
        if TURN.try_with(|_| ()).is_ok() {
            return self.run_query(query, tree, params, spread, files, false, scope).await; // (a query inside another one: never the door's answer)
        }
        let taken = std::sync::Mutex::new(Some(self.turns.turn(Some(self.turns.wait)).await?));
        TURN.scope(Turn { of: self.turns, taken }, self.run_query(query, tree, params, spread, files, true, scope)).await
    }

    /// `top`: the query a door sent (it took a turn), whose answer may go to the door in pieces (`query::collect_or_send`).
    async fn run_query(&self, query: &str, tree: Option<&crate::context::Parsed>, params: &crate::engine::Params, spread: Option<&str>, files: bool, top: bool, scope: &crate::rights::Scope) -> anyhow::Result<Vec<RecordBatch>> {
        use crate::metrics::add;
        let m = &self.lake.node.metrics; // (the node's own counters: `metrics::Metrics`)
        if postgres_catalog(query) {
            return crate::pg_catalog::over_http(&self.lake, query, scope).await; // (a request that speaks Postgres, reading its catalog: `?catalog=postgres`)
        }
        let start = crate::clock::Instant::now();
        add(&m.begun, 1); // (the foreground the pacer watches: `pace::slice`)
        crate::history::read_at(self.lake.visible()); // (its answer again: `t AT (VERSION => n)`)
        let explained = crate::explain::asked(query);
        let top = top && !explained; // (an explained query's operators' rows are kept whole)
        // (`MAX_ROWS`: the door's answer, at most this many rows, collected whole so its door can say it was cut before its
        // first byte. Only a door's answer (`answering`): never a query inside another one, nor one a write or a script reads)
        let answering = ANSWERING.try_with(|headings| headings.clone()).ok().filter(|_| top);
        let cap = scope.max_rows().filter(|_| answering.is_some());
        let headings = &answering.flatten().filter(|_| !explained);
        // (on the heap where it is made: the request scope and the planning that wrap it, and every caller's future, move
        // a pointer, not this future, which is big and which they copied four times a statement)
        let run = Box::pin(async {
            // (a plain EXPLAIN ANALYZE spreads as its query would, and answers what each member's steps ran: step 11.2)
            let analyzed = crate::explain::analyzed(query, tree);
            let spread_sql = analyzed.as_deref().unwrap_or(query);
            // (a plain EXPLAIN on a cluster says where its query would run, and why: `choice`, said and not run (E1))
            let told: Option<Vec<(String, String)>> = match explained && analyzed.is_none() && self.members.nodes().len() > 1 {
                true => match crate::explain::plain(query, tree) {
                    Some(q) => Some(Box::pin(self.choice(&q, params, spread, scope)).await.rows()), // (rows at once: 24 B held, not a Choice)
                    None => None,
                },
                false => None,
            };
            let me = self.members.me();
            // (the parse goes along for the parts planned here (`spmd::Slice::tree`); an EXPLAIN ANALYZE spreads its query,
            // another text, parsed where it is planned)
            let spread_tree = tree.filter(|_| analyzed.is_none());
            // (`choose` keeps it here, or says where it may spread; the spread is boxed, and only with nodes to spread over: its
            // future is 300 KB, which every query on one node carried)
            let (over, spread_out) = match self.choose(spread_sql, spread_tree, params, spread, crate::guard::Look::Run, scope).await {
                Ok(crate::spmd::Chosen::May(over, ready)) => {
                    let out = Box::pin(crate::spmd::query(&self.lake, &over, me, spread_sql, spread_tree, ready, analyzed.is_some(), scope)).await;
                    (over, out)
                }
                Ok(crate::spmd::Chosen::Here(_)) => (crate::spmd::Over::here(), Ok(None)),
                Ok(crate::spmd::Chosen::Refused(e)) => return Err(e), // (refused by name, before any work: not run here)
                Err(e) => (crate::spmd::Over::here(), Err(e)),
            };
            match spread_out {
                Ok(Some(batches)) => {
                    crate::chosen::note(|| format!("spread over {} nodes", over.nodes.len()));
                    crate::guard::ran_spread(&self.lake, spread_sql, start.elapsed()); // (an EXPLAIN ANALYZE's time is its query's: it ran its spread plan)
                    crate::history::spread(over.nodes.len());
                    return Ok((batches, true, None));
                }
                Ok(None) => crate::chosen::note(|| "here".into()),
                Err(e) => {
                    crate::chosen::note(|| "here, its spread having failed".into());
                    eprintln!("distributed query failed, running it here: {e:#}");
                }
            }
            let here = crate::clock::Instant::now();
            let members = (crate::lists::now(query) && self.members.nodes().len() > 1).then(|| (self.members.me().to_string(), self.members.nodes())); // (a list read now answers for every member: `each_node`)
            // (its parse: the one handed down, or its text's, made once where its session plans from one, for its plan too)
            let parse = tree.cloned().map_or_else(std::sync::OnceLock::new, std::sync::OnceLock::from);
            let ctx = crate::each_node::within(members, crate::query::session_parsed(&self.lake, query, &parse, scope)).await?;
            crate::query::mark("session with its tables");
            let ctx = if files { crate::engine::with_files(ctx) } else { ctx };
            crate::explain::prepare(&ctx, query); // (each operator's expected rows: `explain::expected`)
            let peak = &crate::query::peak_pool(&ctx); // (this statement's own memory pool: the peak its cost reports; the closure below runs again on a retry)
            let parse = &parse;
            let out = crate::query::frugally(&self.lake.node, &ctx, |ctx| async move {
                // (the plan of a statement like it, with its values and its tables as they are now: `kept_plans`)
                let form = cap.is_none().then(|| crate::kept_plans::asked(&self.lake, &ctx, query, params)).flatten();
                let kept = match &form {
                    Some(f) => Box::pin(f.plan(&ctx)).await,
                    None => None,
                };
                let (mut state, logical) = match kept {
                    Some(kept) => kept,
                    None => {
                        let df = crate::engine::sql_from(&ctx, query, parse.get(), params).await?; // (from its parse, handed down or made for what it names)
                        crate::query::mark("parsed to logical plan");
                        let (state, logical) = df.into_parts(); // (its columns noted as it was planned: `engine::sql_from`)
                        let logical = crate::query::capped(logical, cap)?; // (one row more than it may have: it was cut, `answer::cut`)
                        crate::spawns::long_step(); // (a table read while it was planned may have waited: `long_step`'s watch may be this thread's again)
                        let logical = state.optimize(&logical).map_err(|e| crate::query::said(&state, e))?; // (as `create_physical_plan`, the plan it optimized kept: what its filters were about, `learned.rs`)
                        if let Some(f) = &form {
                            Box::pin(f.keep(&ctx, parse.get(), &logical)).await;
                        }
                        (state, logical)
                    }
                };
                crate::slices::keep_order(&mut state, &logical); // (a sent table's query, planned over one partition and run over slices: `slices.rs`)
                crate::query::mark("optimized plan");
                let plan = state.query_planner().create_physical_plan(&logical, &state).await?;
                crate::query::mark("physical plan");
                crate::chosen::planned(&plan);
                let task = crate::query::task_with_peak(&state, peak, &plan)?;
                let out = match &logical {
                    // (where no tokio runtime runs the plan, a page, DataFusion's `AnalyzeExec` would start each partition of
                    // its input on a task and panic, taking the page with it: its input runs in this task, `engine::analyzed`)
                    datafusion::logical_expr::LogicalPlan::Analyze(a) if tokio::runtime::Handle::try_current().is_err() => {
                        crate::engine::analyzed(&plan, task, a.analyze_level).await?
                    }
                    _ if top && cap.is_none() => {
                        let headed = headings.as_ref().map_or_else(|| plan.clone(), |h| h.over(plan.clone()));
                        crate::query::collect_or_send(headed, task).await?
                    }
                    _ => crate::query::collect(plan.clone(), task).await?,
                };
                crate::query::mark("run to the end");
                crate::history::planned(&logical, &plan, peak.peak_reserved()); // (its shape; a slow statement's plan, with what each operator did; what it learned; its cost)
                // (no rows: still its columns, with the types its batches have, which the physical plan gives: not the planner's)
                anyhow::Ok(crate::engine::kept(out, &plan))
            }).await?;
            // How fast queries go here (`guard.rs`): every query's time, so a quick one is known to be
            // quick and stays here, and the bytes it read only for one long enough to say what rate
            // this node reads at. The time is taken before they are looked up, which isn't the query.
            let took = here.elapsed(); // (an answer handed in pieces: its time includes the client's reading, so it says nothing)
            if self.members.nodes().len() > 1 && crate::query::handed().is_none() {
                let bytes = match took >= Duration::from_millis(20) {
                    true => crate::spmd::reads_sql(&self.lake, query, parse.get(), scope).await.unwrap_or(0),
                    false => 0,
                };
                crate::guard::ran_here(&self.lake, query, bytes, took);
            }
            Ok((out, false, told))
        });
        let requests = crate::requests::Requests::within_current(); // (its bucket requests, its statement's too: EXPLAIN ANALYZE says them)
        let run = crate::requests::counting(requests.clone(), run);
        let (out, planned) = crate::learned::planning(&self.lake, query, run).await; // (planned with what runs learned, as its runs so far say)
        add(&m.queries, 1);
        add(&m.query_us, start.elapsed().as_micros() as u64);
        match out {
            Ok((batches, spread, told)) => {
                let handed = crate::query::handed(); // (rows sent in pieces: the batches went to the door, which holds none here)
                if handed.is_none() {
                    crate::learned::ran(&self.lake, query, planned, start.elapsed()); // (never worse: facts that made it slower twice are set aside)
                }
                add(&m.spread, spread as u64);
                crate::history::rows(handed.unwrap_or_else(|| batches.iter().map(|b| b.num_rows() as u64).sum()));
                // (a plain EXPLAIN's rows where its query would run, after DataFusion's: before `answered`, so its files' names read)
                let batches = match &told {
                    Some(rows) => crate::explain::with_rows(batches, rows)?,
                    None => batches,
                };
                let batches = if explained { crate::explain::answered(batches)? } else { batches }; // (files as SQL named them: a node's EXPLAIN and a page's alike)
                // (a spread one's members made theirs, which aren't known here: none said, not a part)
                let batches = if explained && !spread { crate::explain::with_requests(batches, query, requests.counts(), crate::store::bucket_url(&self.lake.url).is_some() && !crate::memory_lake::in_memory(&self.lake.url))? } else { batches };
                // (a cut answer is always collected, never streamed (`top && cap.is_none()` above), so its first batch carries
                // the cut mark before its first byte. If MAX_ROWS ever streams, the mark moves to its End's status)
                debug_assert!(cap.is_none() || handed.is_none(), "a cut answer handed over in pieces");
                let batches = match headings {
                    Some(h) => h.on(batches),
                    None => batches,
                };
                let (batches, _) = cut(batches, cap)?;
                Ok(batches.into_iter().map(crate::answer::compact).collect()) // (an answer kept or sent holds only its own strings)
            }
            Err(e) => {
                add(&m.query_errors, 1);
                Err(e)
            }
        }
    }

    /// Record an INSERT's files: here on the leader, or forwarded to it.
    pub async fn record_files(&self, f: crate::write::Files) -> anyhow::Result<Value> {
        let Some(seq) = &self.seq else { return crate::write::post(&self.lake.node, &self.members.leader().addr, &crate::write::Request::Files(f)).await };
        let _guard = self.lock.lock().await;
        crate::write::record(&self.lake, f, seq).await
    }

    /// Every write acknowledged so far in the bucket: what a session that asks for durable acks (`SET ack = 'durable'`,
    /// `set::durable`) waits for after each write, whatever the node's `--ack` (`replica::Ack`). The leader waits for its
    /// last commit to reach the bucket, at once when acks wait for it anyway; a follower asks its leader to
    /// (`/cluster/durable`), whose commits its own writes are.
    pub async fn durable(&self) -> anyhow::Result<()> {
        if self.seq.is_none() {
            let r = crate::calls::lead(&self.lake.node, &self.members.leader().addr, crate::calls::Call::post("/cluster/durable", bytes::Bytes::new())).await?;
            anyhow::ensure!(r.ok(), "leader: {}", r.text().await?);
            return Ok(());
        }
        self.lake.cat.wait_durable(self.lake.cat.committed()).await;
        Ok(())
    }

    /// Another engine's append (`iceberg_rest::update`), recorded by the leader under the lake's lock.
    pub async fn record_iceberg(&self, c: Vec<crate::adopt::Commit>) -> anyhow::Result<Value> {
        let Some(seq) = &self.seq else { return crate::write::post(&self.lake.node, &self.members.leader().addr, &crate::write::Request::Iceberg(c)).await };
        let _guard = self.lock.lock().await;
        let nodes = self.workers();
        crate::adopt::record(&self.lake, seq, c, &nodes, self.members.me(), self.retain_ms).await
    }

    /// An own table's metadata pointer moved (I9d, `write_outside::own`): checked and committed here under the lake's lock when
    /// this node leads, else asked of the leader (`/cluster/pointer`).
    pub async fn record_pointer(&self, p: crate::adopt::Pointer) -> anyhow::Result<Value> { self.record_pointers(vec![p]).await }

    /// Own tables' pointers moved together (a REST transaction's, I9 piece 10): all of them, or none (`write::record_pointer`).
    pub async fn record_pointers(&self, ps: Vec<crate::adopt::Pointer>) -> anyhow::Result<Value> {
        let Some(seq) = &self.seq else { return crate::write::post(&self.lake.node, &self.members.leader().addr, &crate::write::Request::Pointer(ps)).await };
        let _guard = self.lock.lock().await;
        crate::write::record_pointer(&self.lake, seq, ps).await
    }

    /// Table `table`'s entry once none of its changed rows waits in its files (`tier::whole`), as a door that hands its files to
    /// other engines asks for it: on the leader, under the lake's lock, else asked of the leader (`/cluster/whole`). While a tier
    /// step folds, a table whose files are whole yet is given as it is, only older, and is purged each step from then on
    /// (`tier::ask`): an ask that folded it too, under the lock, would throw the step's fold away. `null`: no such table.
    #[cfg(feature = "doors")]
    pub async fn made_whole(&self, table: String) -> anyhow::Result<Value> {
        if self.seq.is_none() {
            return crate::write::post(&self.lake.node, &self.members.leader().addr, &crate::write::Request::Whole(table)).await;
        }
        if self.folding.try_lock().is_err() {
            if let Some(meta) = self.lake.cat.get::<TableMeta>(&crate::store::table_key(&table)).await?.filter(|m| m.torn.is_none()) {
                crate::tier::ask(&self.lake, &table)?;
                return Ok(serde_json::to_value(meta)?);
            }
        }
        let _upkeep = self.upkeep().await;
        let nodes = self.workers();
        Ok(serde_json::to_value(crate::tier::whole(&self.lake, &table, &nodes, self.members.me(), self.retain_ms).await?)?)
    }

    /// Table `table` of `lake` (this node's, or an attached one) as a door reads it when it hands the table's files to other
    /// engines: its entry, if none of its changed rows waits in its files (`tier::unpurged`); else the leader's whole version
    /// (`made_whole`), asked in a task of the node's own, so a client that hangs up leaves the purge to finish. An ask that
    /// fails gives the entry as it is when its files are whole already (`torn` None: only older versions are whole); a torn
    /// one has no whole version to give, so the failure is the answer. None: no such table.
    #[cfg(feature = "doors")]
    pub async fn whole(&self, lake: &Arc<Lake>, table: &str) -> anyhow::Result<Option<Arc<TableMeta>>> {
        let Some(meta) = lake.table_meta_if(table).await? else { return Ok(None) };
        if meta.torn.is_none() && !crate::tier::unpurged(lake, table, &meta).await? {
            return Ok(Some(meta));
        }
        let asked = if Arc::ptr_eq(lake, &self.lake) {
            let (me, node, owned) = (self.clone(), self.lake.node.clone(), table.to_string());
            let task = node.tasks.spawn_node(crate::spawns::Vital::Own, crate::panics::door(&node, async move { me.made_whole(owned).await }));
            match task.await {
                Ok(Ok(answer)) => answer,
                Ok(Err(panic)) => Err(anyhow::anyhow!(panic)),
                Err(e) => Err(anyhow::anyhow!(e)),
            }
        } else {
            crate::write::send(&lake.url, crate::write::Request::Whole(table.to_string()), &lake.node).await
        };
        let entry = match asked {
            Ok(answer) => serde_json::from_value::<Option<TableMeta>>(answer)?,
            Err(_) if meta.torn.is_none() => return Ok(Some(meta)),
            Err(e) => return Err(e),
        };
        // (the answer's version is in this node's catalog too, so a plan that names it finds it here)
        if let Some(m) = &entry {
            let _ = crate::write::holds(lake, m.at, Duration::from_secs(5)).await;
        }
        Ok(entry.map(Arc::new))
    }

    /// Where this node gets commit numbers (`log::To::reserve`): its own sequencer, or the leader's.
    pub fn to(&self) -> crate::log::To {
        match &self.seq {
            Some(seq) => crate::log::To::Local(seq.clone()),
            None => crate::log::To::leader(&self.lake, self.members.leader().addr.clone()),
        }
    }

    /// The count of the lake's tables and their lines of `/metrics` (`prometheus::render`, `tier::metric_lines`), from what
    /// this node knows of each, brought up to date first (`tier::refresh`): a scrape reads what changed since the last.
    pub async fn table_lines(&self, per_table: bool) -> anyhow::Result<(usize, [Vec<(String, f64)>; 5])> {
        crate::tier::refresh(&self.lake, &self.tables).await?;
        let tables = self.tables.lock().await;
        Ok((tables.len(), crate::tier::metric_lines(&tables, per_table)))
    }

    /// The lake's lock, for the upkeep's own steps: writers that wait for what these make (the log tiered, `log::Pace`; room on
    /// the lake's disk) wait on while it is held. Nothing done under it may wait for a flush of its own.
    async fn upkeep(&self) -> (Option<crate::log::Counted>, tokio::sync::RwLockWriteGuard<'_, ()>) {
        let guard = self.lock.lock().await;
        (self.seq.as_ref().map(|s| s.tiering()), guard)
    }

    /// Retention (`tier::expire_with`) over the briefs, every 10 s at most: plenty, and its deletes stay off the
    /// path to fresh Delta versions. A step with nothing to merge runs it too, so the log an idle lake kept goes (its
    /// first read of a table with an old mark read every segment kept since: 15,400 records at 20,000 tables).
    async fn retain(&self) -> anyhow::Result<()> {
        let retention = self.lake.state::<Retention>()?;
        let now = crate::log::now_ms();
        if now.saturating_sub(retention.last.load(std::sync::atomic::Ordering::Relaxed)) < 10_000 { // (another round may have taken a later time meanwhile)
            return Ok(());
        }
        retention.last.store(now, std::sync::atomic::Ordering::Relaxed);
        crate::tier::refresh(&self.lake, &self.tables).await?; // (the round's briefs, as of now: what it tiered and merged)
        let mut pass = self.log_pass.lock().await;
        let briefs = self.tables.lock().await.clone();
        crate::tier::expire_with(&self.lake, self.retain_ms, &briefs, Some(&mut *pass)).await
    }

    /// What changed published for other engines (`outside::publish_all`), under the lake's lock its caller holds
    /// (`iceberg::record`). A table whose publish fails is named by `publish_all`; it mustn't stop the step's other work
    /// (storage would grow with no way out), so its error joins `failed` and the step carries on.
    async fn publish(&self, failed: &mut Vec<String>) {
        if let Err(e) = crate::outside::publish_all(&self.lake).await {
            failed.push(format!("publish: {e:#}"));
            self.lake.node.metrics.job_failed("publish");
        }
    }

    /// The tier step (`tier_all`'s first; the job kinds `tiering` and `tiering backlog`): the tables with at least `min_rows`
    /// rows in the log (0: all of them) tiered, the changed rows of those whose purge is due out of their files, and what
    /// changed published for other engines (which see a row about 30 ms after its ack: freshness.py). The folds run outside
    /// the lake's lock, taken only to land each (`tier::tier_table`), so no write waits for one, but well past `--backlog`, when
    /// every write is to (`Sequencer::behind`); then the purges and the publish under one hold of it (a table between its fold and its
    /// purge is torn, and no other engine is told of it: `TableMeta::torn`). One step at a time (`folding`). `leave`: a table
    /// being merged (`tier::being_merged`) is left to the next step where this one would let its merge go: not purged, and not
    /// folded where its folds shadow its older files or its purge is due (the paced `tiering` kind's). Without it (`tier_all`,
    /// the backlog kind) none is left out, and a merge it lets go goes again. A backup tends its clones' pins instead
    /// (`backup::tend`). Returns the rows tiered, and how long the tiering and purges took and then the publish, for the slow
    /// lines.
    async fn tier_step(&self, min_rows: u64, leave: bool, failed: &mut Vec<String>) -> anyhow::Result<(u64, Duration, Duration)> {
        if crate::backup::frozen(&self.lake) {
            return crate::backup::tend(&self.lake).await.map(|_| (0, Duration::ZERO, Duration::ZERO)); // (its tables never change: only its clones' pins are kept)
        }
        let _folding = self.folding.lock().await;
        let start = crate::clock::Instant::now();
        let (hwm, nodes) = (*self.lake.hwm.borrow(), &self.workers());
        let mut first = self.due(min_rows, leave, hwm, &[]).await?;
        if first.folds.is_empty() && first.purges.is_empty() {
            return Ok((0, Duration::ZERO, Duration::ZERO)); // (the pressure check, most of the time: the lock isn't taken for nothing)
        }
        if self.seq.as_ref().is_some_and(|s| s.behind(&self.lake, 0)) {
            first.folds.clear(); // (tiering is behind even its small writers: they wait for its folds, under the lock: `log::Pace`)
        }
        // Up to 4 tables at once: on object storage each round is a few storage round trips, so tables side by side finish in
        // the time of one (memory stays bounded: `tier::FOLD_ROWS` a job). Each table's work is its own: one that fails (rows
        // its files can't hold, say) is named once the step is done, and stops no other table's.
        let folds: Vec<_> = first.folds.iter().map(|(olds, t)| async move { (t, self.tier_one(olds.as_deref(), t, hwm, nodes, Some(&self.lock)).await) }).collect();
        let mut rows: u64 = each(folds, failed).await.iter().sum();
        let _upkeep = self.upkeep().await;
        let folded: Vec<String> = first.folds.into_iter().map(|(_, t)| t).collect();
        let due = self.due(min_rows, leave, hwm, &folded).await?; // (as of those folds, and of the merges that swapped or were let go: read under the lock)
        // (those not folded above: tiering is behind)
        let held: Vec<_> = due.folds.iter().filter(|(_, t)| !folded.contains(t)).map(|(olds, t)| async move { (t, self.tier_one(olds.as_deref(), t, hwm, nodes, None).await) }).collect();
        rows += each(held, failed).await.iter().sum::<u64>();
        // Changed rows out of the files (published tables: before they are published).
        let purge: Vec<_> = due.purges.iter().map(|t| async move { (t, crate::tier::purge(&self.lake, t, nodes, self.members.me(), self.retain_ms, false).await) }).collect();
        each(purge, failed).await;
        let tiered = start.elapsed();
        self.publish(failed).await; // what other engines read, as soon as it's tiered
        Ok((rows, tiered, start.elapsed() - tiered))
    }

    /// What a tier step has to do (`tier_step`, which says what `min_rows` and `leave` are), its briefs brought up to date
    /// first (`tier::refresh`): the log's rows are counted up to segment `hwm`. `folded`: the tables it folded already.
    async fn due(&self, min_rows: u64, leave: bool, hwm: u64, folded: &[String]) -> anyhow::Result<Due> {
        crate::tier::refresh(&self.lake, &self.tables).await?;
        let being = crate::tier::being_merged(&self.lake)?;
        let mut pass = self.log_pass.lock().await; // (before the briefs, which `/metrics` reads too: `retain` keeps it while it deletes)
        let tables = self.tables.lock().await;
        // (each table's rows after its own mark: an idle table keeps an old one, `tier::expire`. Of the log, what the
        // last round's pass didn't read: `tier::LogPass`)
        let backlog = pass.waiting(&self.lake, &tables, hwm).await?;
        let busy: Vec<String> = backlog.iter().filter(|(t, rows)| **rows >= min_rows && tables.contains_key(*t)).map(|(t, _)| t.clone()).collect();
        // (a table's tombstones, where the log holds some, are tiered with it, whatever `min_rows`, and before it: `tier_table`)
        let olds = |t: &str| Some(crate::sys::deleted(t)).filter(|d| backlog.get(d).is_some_and(|rows| *rows > 0));
        // (tables whose changed rows may wait in files: `tier::purge` says whether it's time. Those whose tombstones were
        // tiered since their last purge, or are this round; one whose purges settle (`tier::Brief::settles`), or whose
        // purged tombstones' files are past its retention while it has some (`kept_until`). Not every changed table every
        // round: an idle one's mark stays, `tier::expire`)
        let now = crate::log::now_ms();
        let due = |t: &str, b: &crate::tier::Brief| {
            let d = tables.get(&crate::sys::deleted(t));
            busy.contains(&crate::sys::deleted(t))
                || olds(t).is_some() && busy.iter().any(|b| b == t)
                || d.is_some_and(|d| b.purged < d.tiered)
                || b.settles.is_some_and(|at| now >= at + self.retain_ms)
                || b.kept_until.is_some_and(|at| now >= at) && d.is_some_and(|d| d.inline + d.sealed > 0)
        };
        let purges: Vec<String> = tables.iter().filter(|(t, b)| b.changed && due(t, b)).map(|(t, _)| t.clone()).collect();
        // (`leave`: a table being merged is left out where this step would let its merge go: its fold where its folds
        // shadow its older files or its purge is due, and its purge always, unless its fold is this step's)
        let mut busy: Vec<String> = busy.into_iter().filter(|t| !(leave && being.contains(t) && (tables.get(t).is_some_and(|b| b.shadows) || purges.contains(t)))).collect();
        let with: std::collections::HashSet<String> = busy.iter().filter_map(|t| olds(t)).collect();
        busy.retain(|t| !with.contains(t)); // (tombstones that go with their table)
        let purges: Vec<String> = purges.into_iter().filter(|t| !being.contains(t) || (!leave && (busy.contains(t) || folded.contains(t)))).collect();
        Ok(Due { folds: busy.into_iter().map(|t| (olds(&t), t)).collect(), purges })
    }

    /// The compaction step (`tier_all`'s second): the tables whose briefs, brought up to date (`tier::refresh`: a tier
    /// step's folds too), ask for merges, sealing, or their history let go, each merged outside the lake's lock, which
    /// it takes only to swap its files in (`tier::maintain`, R1b), so a commit never waits for a big compaction. One
    /// step's at a time (`merging`): a step waits for another's to finish, then finds the tables as that one left them.
    /// What they changed is published once done, under the lock; then retention (`retain`, on its own clock). Never on
    /// a backup. Returns how long the merges took (their publish included) and how long the retention took.
    async fn compact_step(&self, failed: &mut Vec<String>) -> anyhow::Result<(Duration, Duration)> {
        if crate::backup::frozen(&self.lake) {
            return Ok((Duration::ZERO, Duration::ZERO)); // (its tables never change: the tier step tends its clones' pins)
        }
        crate::tier::own_upkeeps(&self.lake, &self.lock, self.retain_ms).await; // (I9g: the own tables the last hourly sweep queued, kept up outside the lake's lock, which each move takes)
        crate::tier::refresh(&self.lake, &self.tables).await?; // (what changed since: a tier step's folds too)
        let untidy: Vec<String> = {
            // Tables with files to merge or seal (bulk INSERTs don't go through the log), or history to let go.
            let now = crate::log::now_ms();
            self.tables.lock().await.iter().filter(|(_, b)| b.untidy || b.past_until.is_some_and(|at| now > at) || b.quiet_from.is_some_and(|at| now >= at)).map(|(t, _)| t.clone()).collect()
        };
        let start = crate::clock::Instant::now();
        if untidy.is_empty() {
            let _upkeep = self.upkeep().await;
            self.retain().await?; // (on its own clock: what an idle lake's log and files hold goes too)
            return Ok((Duration::ZERO, start.elapsed()));
        }
        let nodes = &self.workers();
        let merged = {
            let _merging = self.merging.lock().await;
            let maintain: Vec<_> = untidy.iter().map(|t| async move { (t, crate::tier::maintain(&self.lake, t, nodes, self.members.me(), false, Some(&self.lock)).await) }).collect();
            each(maintain, failed).await.contains(&true)
        };
        let _upkeep = self.upkeep().await;
        if merged {
            self.publish(failed).await;
        }
        let merges = start.elapsed();
        self.retain().await?;
        Ok((merges, start.elapsed() - merges))
    }

    /// Tier the tables with at least `min_rows` rows in the log (0: all of them), publish them
    /// for other engines, then merge and expire what everything has consumed (leader): the tier step, then the
    /// compaction step (`tier_step`, `compact_step`). A tier step that fails outright ends the round, as it always has.
    /// Its tier step leaves no table out, and may let a merge in flight go: that merge goes again at the next compaction step.
    /// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    pub fn tier_all(&self, min_rows: u64) -> futures::future::BoxFuture<'_, anyhow::Result<u64>> {
        Box::pin(self.tier_all_body(min_rows))
    }

    /// `tier_all`'s body, as its box polls it.
    async fn tier_all_body(&self, min_rows: u64) -> anyhow::Result<u64> {
        let mut failed = vec![];
        let (rows, tiered, publish) = self.tier_step(min_rows, false, &mut failed).await?;
        let (merges, expire) = self.compact_step(&mut failed).await?;
        let total = tiered + publish + merges + expire;
        if total >= Duration::from_secs(5) {
            // one line when it drags
            eprintln!("slow tiering: {rows} rows in {total:?} (tables {tiered:?}, publish {publish:?}, merges {merges:?}, expire {expire:?})");
        }
        anyhow::ensure!(failed.is_empty(), "{}", failed.join("; "));
        Ok(rows)
    }

    /// The tier step alone, as the job kinds `tiering` (`leave`: the paced round's) and `tiering backlog` run it
    /// (`tier_step`): its slow line at 5 s, and its failures named once it is done.
    pub(crate) async fn tier(&self, min_rows: u64, leave: bool) -> anyhow::Result<u64> {
        let mut failed = vec![];
        let (rows, tiered, publish) = self.tier_step(min_rows, leave, &mut failed).await?;
        let total = tiered + publish;
        if total >= Duration::from_secs(5) {
            // one line when it drags
            eprintln!("slow tiering: {rows} rows in {total:?} (tables {tiered:?}, publish {publish:?})");
        }
        anyhow::ensure!(failed.is_empty(), "{}", failed.join("; "));
        Ok(rows)
    }

    /// The compaction step alone, as the job kind `compaction` runs it (`compact_step`): its slow line at 5 s, and its
    /// failures named once it is done.
    pub(crate) async fn compact(&self) -> anyhow::Result<()> {
        let mut failed = vec![];
        let (merges, expire) = self.compact_step(&mut failed).await?;
        if merges + expire >= Duration::from_secs(5) {
            // one line when it drags
            eprintln!("slow compaction: {:?} (merges {merges:?}, expire {expire:?})", merges + expire);
        }
        anyhow::ensure!(failed.is_empty(), "{}", failed.join("; "));
        Ok(())
    }

    /// `CHECKPOINT`: every table's log into Parquet, and the catalog written down (the leader's
    /// work: a follower asks it).
    pub async fn checkpoint(&self) -> anyhow::Result<Value> {
        if self.seq.is_none() {
            let r = crate::calls::lead(&self.lake.node, &self.members.leader().addr, crate::calls::Call::post("/sql", "CHECKPOINT")).await?;
            anyhow::ensure!(r.ok(), "the leader: {}", r.text().await?);
            return Ok(r.json().await?);
        }
        // (a one-off writer that leads for this, `pondra sql --dir … CHECKPOINT` on a lake no node serves, compacts the
        // catalog's level 0 first, so the round's flushes don't wait on it: nobody else runs its compactor)
        let one_off = self.lake.node.life.one_off();
        if one_off {
            self.lake.cat.tidy(8, Duration::from_secs(60), false).await?;
        }
        let rows = self.tier_all(0).await?;
        let (mut purged, mut skipped, nodes) = (vec![], vec![], self.workers());
        {
            let _upkeep = self.upkeep().await;
            for (name, m) in crate::store::TABLES.all(&self.lake.cat).await? {
                // (changed rows out of the files; keyed tables that publish, compacted)
                let done = match m.key.is_empty() {
                    true if !m.changed => Ok(false),
                    true => crate::tier::purge(&self.lake, &name, &nodes, self.members.me(), self.retain_ms, true).await,
                    false => crate::tier::maintain(&self.lake, &name, &nodes, self.members.me(), true, None).await, // (under the lock held here)
                };
                // (a table this build can't rewrite, one in a file format it wasn't built with, is named and left as it
                // is: it stops no other table's round)
                match done {
                    Ok(true) => purged.push(name.clone()),
                    Ok(false) => {}
                    Err(e) if crate::codes::of(&e) == "0A000" => skipped.push(j!({"table": &name, "error": format!("{e:#}")})),
                    Err(e) => return Err(e),
                }
            }
            // (whatever was tiered: a load's files are no rows of the log, and a step with nothing to tier publishes nothing.
            // Under the lock: `iceberg::record`)
            crate::outside::publish_all(&self.lake).await?;
        }
        match one_off {
            true => self.lake.cat.tidy(8, Duration::from_secs(60), true).await?, // (and its old WAL and manifests cleared)
            false => self.lake.cat.fold().await?, // (a node's catalog folds too, and waits for no compaction)
        }
        let mut out = j!({"checkpoint": true, "rows_tiered": rows, "rewritten": purged});
        if !skipped.is_empty() {
            out["skipped"] = Value::Array(skipped);
        }
        Ok(out)
    }

    /// A one-off writer tiers the log (`Node::finish`: a guest that led the lake for its statement), as a node's loops would,
    /// once that is due, since no node may ever run this lake: past what is tiered the log grows a segment a write, and every
    /// later reader replays it. Once it holds `LONG_SEGMENTS` segments or `LONG_ROWS` rows, this one tiers it, as a node's
    /// round does (no Parquet file a write under that). The catalog's own log and level 0 come after, as it stops (`Catalog::checkpoint_last`).
    pub async fn tidy_one_off(&self) -> anyhow::Result<u64> {
        const LONG_SEGMENTS: u64 = 64;
        const LONG_ROWS: u64 = 100_000;
        let hwm = *self.lake.hwm.borrow();
        let tables = crate::store::TABLES.all(&self.lake.cat).await?;
        let marks: std::collections::BTreeMap<&str, u64> = tables.iter().map(|(t, m)| (t.as_str(), m.tiered)).collect();
        let waiting = crate::tier::waiting(&self.lake, marks.values().copied().min().unwrap_or(hwm), None, |t| marks.get(t).copied()).await?;
        // (the log a reader replays: from the least mark of the tables with rows still to tier, as `tier::expire` holds it)
        let from = marks.iter().filter(|(t, _)| waiting.contains_key(**t)).map(|(_, m)| *m).min().unwrap_or(hwm);
        if hwm.saturating_sub(from) < LONG_SEGMENTS && waiting.values().sum::<u64>() < LONG_ROWS {
            return Ok(0);
        }
        self.tier_all(0).await
    }

    /// `REINDEX TABLE name`, or `REINDEX INDEX name` (`index`): the table's files from before the index are copied with what it
    /// builds (`tier::reindex`), a round of them at a time, on every node and outside the lake's lock. Between two rounds the
    /// table's own upkeep has its turn: a compaction step (they take turns at `merging`), a changed table's folds and purges,
    /// and its publish. A second look finds what was written meanwhile without it (a file begun before the index, a node of
    /// an older release), and copies that here.
    /// (Boxed where it is made, as `tier_all` is: every DDL's future would hold it.)
    pub(crate) fn reindex<'a>(&'a self, name: &'a str, index: bool) -> futures::future::BoxFuture<'a, anyhow::Result<Value>> { Box::pin(self.reindex_body(name, index)) }

    /// `reindex`'s body, as its box polls it.
    async fn reindex_body(&self, name: &str, index: bool) -> anyhow::Result<Value> {
        const LONG_KEPT: u64 = 600_000; // (ms: replaced files kept longer than this aren't waited for)
        let lake = &self.lake;
        let of = match crate::index::rebuilt(lake, name, index).await? {
            Ok(of) => of,
            Err(notice) => return Ok(j!({"reindexed": name, "rewritten": 0, "notice": notice})),
        };
        let (table, me) = (of.table.as_str(), self.members.me().to_string());
        let (mut work, mut rewritten) = (crate::tier::reindex::Work::default(), 0);
        let mut turn = crate::clock::Instant::now();
        let mut waits = self.retain_ms <= LONG_KEPT; // (until a wait has shown that something else holds them)
        for nodes in [self.workers(), vec![me.clone()]] {
            let want = match of.asks(lake).await? {
                Ok(want) => want,
                Err(notice) => return Ok(j!({"reindexed": table, "rewritten": rewritten, "notice": notice})),
            };
            work.look(lake, table, &want).await?;
            let mut idle = 0;
            while !work.done() {
                let landed = {
                    let _merging = self.merging.lock().await;
                    let made = work.copies(lake, table, &nodes, &me).await?;
                    let _guard = self.lock.lock().await;
                    work.land(lake, table, made).await
                };
                // (what a round landed is told before its error is: the files it let go are deleted in time)
                if !matches!(landed, Ok(0)) {
                    let (_upkeep, mut failed) = (self.upkeep().await, vec![]);
                    self.publish(&mut failed).await; // (`publish_all` names a table it couldn't tell of, and the next step tries again)
                }
                let landed = landed?;
                rewritten += landed;
                idle = if landed > 0 { 0 } else { idle + 1 };
                anyhow::ensure!(idle < 5, crate::codes::coded("40001", format!("REINDEX {name}: {table}'s files kept changing while they were copied; the {rewritten} it copied stay: run it again for the rest")));
                if !work.done() {
                    self.between_rounds(table, &mut turn, &mut waits).await?;
                }
            }
        }
        let said = match rewritten {
            0 => format!("nothing to do: {table}'s files have what its indexes build"),
            n => format!("{n} of {table}'s files written again with what its indexes build"),
        };
        Ok(j!({"reindexed": table, "rewritten": rewritten, "notice": said}))
    }

    /// What a REINDEX leaves room for between two rounds: a tier step each ten seconds for a table with changes (`due` leaves
    /// its folds and purges out while its files are copied), and the retention of the files it let go, of which an entry
    /// names each: it waits while there are thousands, as long as that frees them (`waits`). Where they are kept for hours, or
    /// a reader, a clone or a pin holds them, it goes on: the entry then names a file for each one copied, until they go.
    async fn between_rounds(&self, table: &str, turn: &mut crate::clock::Instant, waits: &mut bool) -> anyhow::Result<()> {
        const NAMED: usize = 4096;
        let key = crate::store::table_key(table);
        let entry = || self.lake.cat.get::<crate::store::TableMeta>(&key);
        let Some(meta) = entry().await? else { return Ok(()) };
        if meta.changed && turn.elapsed() >= Duration::from_secs(10) {
            if let Err(e) = self.tier(0, false).await {
                eprintln!("tiering beside REINDEX {table}: {e:#}"); // (some table's: the paced round tells of it too, and this one's files are copied all the same)
            }
            *turn = crate::clock::Instant::now();
        }
        // (by then each file let go before the wait has had its retention: `retain` looks each ten seconds)
        let (from, enough) = (crate::clock::Instant::now(), Duration::from_millis(self.retain_ms) + Duration::from_secs(30));
        while *waits && entry().await?.is_some_and(|m| m.replaced.len() > NAMED) {
            {
                let _upkeep = self.upkeep().await; // (it writes entries it read: under the lake's lock, as each round's does)
                self.retain().await?;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            *waits = from.elapsed() < enough;
        }
        Ok(())
    }

    /// The nodes a leader deals its tiering jobs out to (`tier::deal`): its members, or itself alone where it knows none.
    fn workers(&self) -> Vec<String> {
        if self.members.nodes().is_empty() { vec![self.members.me().to_string()] } else { self.members.nodes() }
    }

    /// One table's log up to `hwm`, a chunk at a time, each landed before the next (`lock`: `tier::tier_table`'s), once its
    /// tombstones' (`olds`, where the log holds some) is.
    async fn tier_one(&self, olds: Option<&str>, table: &str, hwm: u64, nodes: &[String], lock: Option<&crate::lake_lock::LakeLock>) -> anyhow::Result<u64> {
        let mut rows = 0;
        for t in olds.into_iter().chain([table]) {
            loop {
                let (n, done) = tier_table(&self.lake, t, hwm, nodes, self.members.me(), lock).await?;
                rows += n;
                if done || n == 0 {
                    break;
                }
            }
        }
        Ok(rows)
    }

    pub async fn run_tasks(&self) -> anyhow::Result<()> {
        if crate::jobs::gated(&self.lake) {
            return Ok(()); // (a backup's views and tasks follow nothing: ADR-070)
        }
        crate::tasks::run_all(self).await?;
        self.keep_views().await
    }

    /// The leader's turn at its views: each filled from the rows already there, stream joins, views kept by key.
    /// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
    fn keep_views(&self) -> futures::future::BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(self.keep_views_body())
    }

    /// `keep_views`'s body, as its box polls it.
    async fn keep_views_body(&self) -> anyhow::Result<()> {
        match &self.seq {
            Some(seq) => {
                crate::views::fill_all(self).await?; // (the leader: views filled from the rows already there)
                crate::views::join_all(self).await?; // (and stream joins)
                crate::rerun::run_all(self, seq).await // (and views kept by key: each in a task of its own)
            }
            None => Ok(()),
        }
    }

    /// `ddl::settle`: waits for what `d` made to be ready. A guest that leads its lake (`pondra sql`, or a program's node,
    /// on a lake nobody else leads) has no loop running the leader's tasks (`node.rs`: only a node that lives runs it), so
    /// it takes the views' turns while it waits (not the scheduled tasks': it leads for a moment). A materialized view is
    /// filled from the rows already there, and a view kept by key works its groups out, before its CREATE answers. (Its
    /// CREATE waited ten minutes, and the view lacked those rows until a node led the lake.)
    pub(crate) async fn settle(&self, d: &crate::ddl::Ddl) -> anyhow::Result<()> {
        self.keeping(crate::ddl::settle(&self.lake, d)).await
    }

    /// `wait`, while a guest that leads its lake for a moment takes the views' turns itself (`settle`): what a
    /// `REFRESH MATERIALIZED VIEW` waits for is such a turn. A plain fn, so a node's `wait` is held once and the guest's turns
    /// (`turns_while`, on the heap) cost it nothing: as an async fn it held `wait` twice beside the turns' loop (rust-futures
    /// rule 4: a DDL's settle 73 KB).
    pub(crate) fn keeping<'a, T, W: std::future::Future<Output = anyhow::Result<T>> + 'a>(&'a self, wait: W) -> impl std::future::Future<Output = anyhow::Result<T>> + use<'a, T, W> {
        match self.lake.node.life.one_off() && self.seq.is_some() {
            false => futures::future::Either::Left(wait),
            true => futures::future::Either::Right(Box::pin(self.turns_while(wait))),
        }
    }

    /// `wait`, with a guest's turns of the views beside it (`keeping`).
    async fn turns_while<T>(&self, wait: impl std::future::Future<Output = anyhow::Result<T>>) -> anyhow::Result<T> {
        let tasks = async {
            // (a failing turn backs off as a node's view runs do, 1 s doubling to 30 s, and its error is logged once)
            let mut failed = crate::jobs::Failures::default();
            loop {
                failed.note("keeping views", self.keep_views().await.err().map(|e| format!("{e:#}")));
                tokio::time::sleep(failed.backoff().max(std::time::Duration::from_millis(20))).await;
            }
        };
        tokio::select! {
            done = wait => done,
            _ = tasks => unreachable!("the loop runs until the wait ends"),
        }
    }
}

/// The job kind of the compaction step (`App::compact_step`), which the paced round asks for.
const COMPACTION: &str = "compaction";

/// The core's job kinds (`jobs::Kinds`, added by the engine; an extension adds its own, as kafka's feeds): streaming tasks
/// on every node that writes, and the leader's: views filled from the rows already there, stream joins, views kept by
/// key, the tasks' ticks, and windows emitted once; then tiering: the paced round's and the million-row trigger's tier steps
/// (`App::tier_step`), and compaction (`App::compact_step`: each second, and as the paced round asks). A wake starts the
/// due ones in this order.
pub(crate) static KINDS: &[crate::jobs::Kind] = &[
    crate::jobs::Kind { name: "streaming tasks", wakes: crate::jobs::Wakes::Commits, on: crate::jobs::On::Writers, counted: "tasks", extension: "engine", backups: false, vital: false, looks_at: &[crate::tasks::STREAMS.prefix],
        run: |a| Box::pin(async move { crate::tasks::run_all(&a).await }) },
    crate::jobs::Kind { name: "filling views", wakes: crate::jobs::Wakes::Commits, on: crate::jobs::On::Leader, counted: "tasks", extension: "engine", backups: false, vital: false, looks_at: &[crate::views::VIEWS.prefix],
        run: |a| Box::pin(async move { crate::views::fill_all(&a).await }) },
    crate::jobs::Kind { name: "stream joins", wakes: crate::jobs::Wakes::Commits, on: crate::jobs::On::Leader, counted: "tasks", extension: "engine", backups: false, vital: false, looks_at: &[crate::views::VIEWS.prefix],
        run: |a| Box::pin(async move { crate::views::join_all(&a).await }) },
    crate::jobs::Kind { name: crate::rerun::LOOK, wakes: crate::jobs::Wakes::Commits, on: crate::jobs::On::Leader, counted: "tasks", extension: "engine", backups: false, vital: false, looks_at: &[crate::views::VIEWS.prefix],
        run: |a| Box::pin(async move { match &a.seq { Some(seq) => crate::rerun::run_all(&a, seq).await, None => Ok(()) } }) },
    crate::jobs::Kind { name: crate::runs::TICKS, wakes: crate::jobs::Wakes::Every(std::time::Duration::from_millis(500)), on: crate::jobs::On::Leader, counted: "tasks", extension: "engine", backups: false, vital: false, looks_at: &[],
        run: |a| Box::pin(crate::runs::ticks(a)) },
    crate::jobs::Kind { name: "emission", wakes: crate::jobs::Wakes::Every(std::time::Duration::from_millis(500)), on: crate::jobs::On::Leader, counted: "emission", extension: "engine", backups: false, vital: false, looks_at: &[],
        run: |a| Box::pin(async move { crate::views::emit_all(&a).await }) },
    // (the paced round's tier step: a round a period from its start, and a panic stops the node; a backup tends its
    // clones' pins in it: `backup::tend`, hourly. Its merges follow: it asks for them)
    crate::jobs::Kind { name: "tiering", wakes: crate::jobs::Wakes::Round, on: crate::jobs::On::Rounds, counted: "tiering", extension: "engine", backups: true, vital: true, looks_at: &[],
        run: |a| Box::pin(async move { let tiered = a.tier(0, true).await; crate::jobs::ask(&a.lake, COMPACTION); tiered.map(|_| ()) }) },
    // (a backup has no backlog: the paced kind tends its pins, as both loops did)
    crate::jobs::Kind { name: "tiering backlog", wakes: crate::jobs::Wakes::Every(std::time::Duration::from_secs(1)), on: crate::jobs::On::Rounds, counted: "tiering", extension: "engine", backups: false, vital: true, looks_at: &[],
        run: |a| Box::pin(async move { a.tier(1_000_000, false).await.map(|_| ()) }) },
    // (merges outside the lake's lock, then retention: each second, as the million-row trigger's round merged, and as the
    // paced round asks; a panic stops the node, as the round's did)
    crate::jobs::Kind { name: COMPACTION, wakes: crate::jobs::Wakes::Every(std::time::Duration::from_secs(1)), on: crate::jobs::On::Rounds, counted: "tiering", extension: "engine", backups: false, vital: true, looks_at: &[],
        run: |a| Box::pin(async move { a.compact().await }) },
];

/// An answer `App::remembered` gives: the bytes another run kept (remembered, or shared by the
/// identical queries asking at the same moment), or the answer this caller's own run made.
pub(crate) enum Kept<T> {
    Bytes(crate::answer::Remembered),
    Own(T),
}

impl App {
    /// What a remembered answer to `sql` depends on, where the tables it reads aren't known (`KeptBy::At`): this lake's catalog, and those of the attached
    /// lakes it may read, itself or through the views it reads for `scope` (and which lakes are attached).
    /// None: nothing to remember it by.
    async fn version_for(&self, sql: &str, scope: &crate::rights::Scope) -> Option<u64> {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.lake.cat.version()?.hash(&mut h);
        let mut text = sql.to_string();
        if !self.lake.attached.read().unwrap().is_empty() {
            crate::query::stored_views(&self.lake, sql, false, scope).await.ok()?.iter().for_each(|(_, v)| text.push_str(&format!(" {v}")));
        }
        for (name, other) in self.lake.attached.read().unwrap().iter().filter(|(n, _)| crate::text::mentions(&text, n)) {
            (name, other.cat.version()?, scope.operator(), scope.superuser()).hash(&mut h); // (whoever runs the nodes may read what a user may not, and a superuser an agent's branch: `users::across`, which reads the same scope)
        }
        // (Postgres's catalog answers as its speaker, its session's path and every database attached say: kept under them too.
        // Here, not in `remembers` alone: `remembered` keeps an answer under this, and finds it again only under the same)
        // (None where it may not be kept at all: `pg_catalog::rememberable`)
        if catalog_reads(sql) != (false, false) {
            crate::pg_catalog::kept_under(&self.lake, sql, scope, &mut h).await?;
        }
        Some(h.finish())
    }

    /// The catalog version an answer to `query` is remembered under when what it reads can't be told (`Results`, `KeptBy::At`),
    /// as HTTP and the Postgres port remember them: same query, same versions of what it reads, same answer. None when it may
    /// answer otherwise next time. A user granted some tables has its answers kept under what it may read (`Scope::key`).
    pub(crate) async fn remembers(&self, query: &str, scope: &crate::rights::Scope) -> Option<u64> {
        let asks = |text: &str| moves(text) || (crate::past_names::mentioned(text) && moves(&crate::past_names::spelled(text)));
        let volatile = asks(query) // (a catalog's answer is kept under its speaker too, or not at all: `version_for`)
            || crate::lists::of_a_node(query) // (`pondra.metrics`: the node's counters now, and the process's only for whoever runs the nodes; `pondra.settings` too: `set::on_node`)
            || crate::temp::mentioned(query) || crate::temp::called(query).is_some() // (the session's temporary tables change without a commit, and its functions are its own)
            || crate::set::any() // (and its settings may change the answer; its time zone is in the key: `remembered`)
            || crate::routines::with_views(&self.lake, query, scope).await.map_or(true, |t| t.len() > query.len() && (asks(&t) || catalog_reads(&t).1 || crate::lists::of_a_node(&t))) // (and so may a view it reads: `now()`, files, `pondra.parts`)
            || crate::routines::volatile(&self.lake, query, scope).await // (a Python function may answer differently each time)
            || crate::path::reads_current(&self.lake, query, scope).await // (a view's current_user and current_schema() are its reader's: not one answer for everyone)
            || scope.limits().and_then(|l| l.measure_checks()) == Some(crate::users::Checks::Off); // (a role that says MEASURE_CHECKS OFF is told nothing: an answer made for it isn't one for a reader the checks tell, or refuse)
        match volatile {
            true => None,
            false => self.version_for(query, scope).await,
        }
    }

    /// Does an answer whose plans call `moving` (`engine::moving_in`) answer otherwise next time? A user's Python function is
    /// planned as Volatile whatever it says: its word is its routine's (IMMUTABLE or STABLE is kept), which `remembers` took
    /// already (`routines::volatile`). Any other moves.
    async fn moves(&self, moving: &std::collections::BTreeSet<String>) -> bool {
        let Ok(all) = crate::routines::listed(&self.lake).await else { return true };
        moving.iter().any(|f| all.get(f).is_none_or(|r| !r.python()))
    }

    /// The answer under `key` at `version` (`remembers`): remembered, or made by `run`, once for
    /// everyone asking at the same moment. Each run covers everyone who arrived before it started, so
    /// no one gets an answer older than the lake they arrived at; one that arrived during a run is given
    /// what that run kept, where it holds at the version it arrived at. A run gives its own caller's answer
    /// and the bytes to keep and share, when it has them; one that leaves none (an error, or a big
    /// answer) leaves each caller it covered to run on its own. Its own caller takes its answer as it
    /// is: a door that takes rows never decodes the bytes its own run just encoded (`Takes::KeptRows`).
    /// A session in a time zone of its own asks and keeps under that zone (`set::zone`), so its answers are those of the
    /// sessions in it alone; every other's are under `key` as it is.
    pub(crate) async fn remembered<T, F, Fut>(&self, key: String, query: &str, version: u64, stale: Option<Duration>, scope: &crate::rights::Scope, run: F) -> anyhow::Result<Kept<T>>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<(Option<bytes::Bytes>, T)>>,
    {
        let key = match crate::set::zone() {
            Some(zone) => format!("{zone}\n{key}"),
            None => key,
        };
        if let Some(body) = self.results.get(&key, version, stale, &self.lake.cat) {
            crate::chosen::note(|| "remembered".into());
            return Ok(Kept::Bytes(body));
        }
        let flight = self.results.flight(&key);
        let ticket = flight.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        let mut slot = flight.1.lock().await;
        if slot.0 >= ticket {
            let Some(body) = &slot.1 else {
                drop(slot); // (each it covered runs on its own, beside the others)
                return Ok(Kept::Own(run().await?.1));
            };
            crate::chosen::note(|| "remembered, from the run beside it".into());
            // (the flight's slot keeps bytes, not rows: its map holds up to 10,000 slots the ledger doesn't charge, so each waiter
            // of a crowd reads the Arrow itself, as it did before)
            return Ok(Kept::Bytes(crate::answer::Remembered::new(body.clone())));
        }
        // (a run that ended while this one waited for it may have kept an answer that holds at the version this one came
        // at: as good as one kept before it came, so a crowd that arrives during a run, a commit's live screens, is answered
        // by that run and doesn't run again: fapp1207/L1)
        if let Some(body) = self.results.get(&key, version, stale, &self.lake.cat) {
            crate::chosen::note(|| "remembered, from the run before it".into());
            return Ok(Kept::Bytes(body));
        }
        (slot.0, slot.1) = (flight.0.load(std::sync::atomic::Ordering::Relaxed), None);
        let at = self.lake.cat.version(); // (read before what the run makes its answer from: `Catalog::seen` checks nothing newer)
        let version = self.version_for(query, scope).await; // (read after `covers`: this run reads at least this)
        #[cfg(test)]
        if let Ok(meanwhile) = MEANWHILE.try_with(|f| f()) {
            meanwhile.await;
        }
        // (a transaction's statement reads as of now too, not as of when it began: others are given its answer. After the version, so what it
        // is kept under is never newer than what it read)
        crate::txn::caught_up(&self.lake);
        crate::query::mark("answer kept?");
        let said = crate::routines::said();
        let run = crate::query::reading(run());
        tokio::pin!(run);
        let (out, read) = tokio::select! {
            biased;
            out = &mut run => out,
            () = crate::query::when_handed() => {
                // (its answer goes in pieces to its own caller as the query runs: those it covered run on their own
                // now, not once the client has read it all)
                drop(slot);
                return Ok(Kept::Own(run.await.0?.1));
            }
        };
        let (keep, own) = out?;
        // (a run told something, a table tagged deprecated (`set::tell_checks`), is told it each time it is asked, and one whose
        // plan calls a function that moves (`now()`, `pg_sleep`: `engine::moving_in`) answers anew: its answer isn't kept, and
        // those it covered run on their own)
        let moved = !read.moving.is_empty() && self.moves(&read.moving).await;
        if let Some(body) = keep.filter(|_| crate::routines::said() == said && !moved) {
            // (kept by the versions of the tables it read, where a whole scope's run named them all; else by the catalog's version)
            // (a catalog answer reads the catalog, which no table's version says: kept by `version_for`'s, which does)
            let kept = match (scope.whole(), at, read.tables) {
                (true, Some(at), Some(t)) if catalog_reads(query) == (false, false) => self.lake.cat.seen(t, crate::store::Part::Rows, at).map(crate::store::KeptBy::Seen),
                _ => None,
            }
            .or(version.map(crate::store::KeptBy::At));
            if let Some(kept) = kept {
                self.results.put(key, kept, body.clone());
            }
            slot.1 = Some(body);
        }
        Ok(Kept::Own(own))
    }
}

#[cfg(test)]
mod tests {
    use super::{moves, Turns};
    use std::time::Duration;

    /// A query that has begun waits for its turn again for as long as it takes, and gets it before those that came after it; one
    /// that hasn't is refused past its wait (a slow client's read, begun, was refused after some of its rows).
    #[tokio::test(start_paused = true)]
    async fn a_query_that_has_begun_is_never_refused_its_turn() {
        let turns: &'static Turns = Box::leak(Box::new(Turns::new(1)));
        let short = Some(Duration::from_secs(1));
        let held = turns.turn(short).await.unwrap();
        let again = tokio::spawn(turns.turn(None));
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert!(!again.is_finished());
        assert_eq!(crate::codes::of(&turns.turn(short).await.err().expect("refused")), "53300");
        let later = tokio::spawn(turns.turn(None));
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(held);
        let begun = again.await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!later.is_finished(), "in the order they came");
        drop(begun);
        drop(later.await.unwrap().unwrap());
    }

    /// Each word is found where a word starts, and only there: `now()` in `now()` and `NOW()`, `pondra.history` in a
    /// table's name, `uuid(` after a space but not in `pondra_uuid(`.
    #[test]
    fn moves_finds_each_word_where_a_word_starts() {
        for sql in ["select now()", "SELECT NOW()", "select pg_sleep(1)", "select statement_timestamp()", "select x from pondra.history", "select * from t at (offset => -5)", r#"select * from "ext:abc""#] {
            assert!(moves(sql), "{sql}");
        }
        for sql in ["select 1", "select mynow() from t", "select x_uuid(1)", "select pondra_uuid(x)"] {
            assert!(!moves(sql), "{sql}");
        }
        assert!(moves("select pondra_uuid(x), uuid()"), "the second one starts a word");
        assert!(moves("SELECT pg_try_advisory_lock(1)"), "an advisory lock's answer moves: the results cache must not answer the second call");
    }
}
