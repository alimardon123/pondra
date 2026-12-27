//! Temporary tables, views and functions (ADR-028): `CREATE TEMP TABLE`, `CREATE TEMP VIEW` and `CREATE TEMP MACRO`
//! (or `TEMP FUNCTION`, SQL's) are a session's own, as in Postgres and DuckDB. Nobody else sees them, they shadow a
//! lake table, view or function of the same name, and they end with the session.
//!
//! A temporary function is expanded where it is called, as the lake's SQL functions are (`routines.rs`): what runs,
//! spreads or is remembered is plain SQL, so nothing of it is anywhere but in its session. A lake's view or function
//! can't be made calling one (its readers have no such function), and one named as a lake function shadows it in the
//! statement's own text alone: never in a stored view or a lake function's body (`front::Routines`, `stored`), which
//! read the same for every reader.
//!
//! A temporary table lives in the memory of the node the session talks to, within
//! `PONDRA_TEMP_MB` (1024) for all of them, with system columns of its own: INSERT, UPDATE, DELETE
//! and MERGE work on it as on a lake table (`change::rows_of` works out what changes). A query
//! reading one runs on this node (`app::App::query_as`), and isn't answered from the result
//! cache.
//!
//! A session is a Postgres connection, or a client's `x-pondra-session` header (the Python and
//! JavaScript clients send one, and end it on `close()`); a procedure has its caller's. An idle one a
//! client names ends after `PONDRA_SESSION_IDLE_SECS` (3600); a Postgres connection's lasts as long as its
//! connection, and a script's as the script does (`idles`).
use crate::ddl::Ddl;
use crate::seq::{Change, Sequence};
use crate::text::{mentions, TEMP, TEMP_FIRST};
use crate::app::App;
use crate::store::TableMeta;
use crate::write::Stmt;
use anyhow::{bail, ensure, Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, TimestampMicrosecondArray};
use datafusion::arrow::datatypes::{DataType, Int64Type, TimeUnit};
use datafusion::catalog::{CatalogProvider, MemorySchemaProvider, SchemaProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast;
use serde_json::{json as j, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};
use crate::clock::Instant;
use std::time::Duration;

tokio::task_local! {
    /// The session a request belongs to, if any, and its node's sessions.
    pub static SESSION: Option<Named>;
    /// While a stored view's query is read (`stored`).
    static STORED: bool;
    /// While the lake's own tables are read (`aside`).
    static ASIDE: bool;
}

/// `f` reading a stored view's query (`routines::expand_stored`): its functions are the lake's alone, whatever the
/// session made (`routines`).
pub async fn stored<T>(f: impl std::future::Future<Output = T>) -> T { STORED.scope(true, f).await }

/// `f` reading the lake's tables as they are: no temporary table or view of the session is put over one of its name. A check
/// of a table's rows, or a rewrite's copy of them, would else read the session's rows for the table's (`constraints::every_row`).
pub async fn aside<T>(f: impl std::future::Future<Output = T>) -> T { ASIDE.scope(true, f).await }

/// Is a stored view's query being read (`stored`)?
fn reads_stored() -> bool { STORED.try_with(|s| *s).unwrap_or(false) }

fn put_aside() -> bool { ASIDE.try_with(|s| *s).unwrap_or(false) }

/// The session a request names (`x-pondra-session`), or that of the caller whose procedure sent it. A name
/// that isn't 8 to 128 letters, digits, - or _ is refused and says so: it is never ignored, which would leave
/// the request in no session at all.
pub fn of(home: &crate::store::Lake, headers: &http::HeaderMap, user: &str) -> anyhow::Result<Option<String>> {
    let named = match headers.get("x-pondra-session") {
        None => None,
        Some(v) => Some(name(v)?),
    };
    let session = crate::auth::lent_session(home, crate::auth::Credential::of_headers(headers).token()).or(named.map(|n| id(user, &n))); // (a procedure's own client names one: its caller's wins)
    // (a client told `held` keeps to this node: one that no longer keeps its session refuses the request, never runs it without)
    // (asked and marked used under one lock, so its idle time doesn't end it between this look and the statement: `end_idle`)
    let kept = session.as_deref().is_some_and(|s| sessions(home).is_some_and(|at| at.touch(s)));
    if headers.contains_key(crate::statement::WAS_HELD) && !kept {
        return Err(crate::codes::coded("08006", crate::statement::SESSION_GONE));
    }
    Ok(session)
}

/// A session name `x-pondra-session` carries (see `of`): the name, or the reason it is refused (22023).
fn name(v: &http::HeaderValue) -> anyhow::Result<String> {
    const SAYS: &str = "x-pondra-session: 8 to 128 letters, digits, - or _";
    let Ok(s) = v.to_str() else {
        return Err(crate::codes::coded("22023", format!("{SAYS} (got a value that isn't text)")));
    };
    if !(8..=128).contains(&s.len()) {
        return Err(crate::codes::coded("22023", format!("{SAYS} (got {})", s.len())));
    }
    if !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return Err(crate::codes::coded("22023", format!("{SAYS} (got a name with other characters)")));
    }
    Ok(s.to_string())
}

/// The session a client's id names: its user's, `user` (another who names the same id has a session of its own).
pub fn id(user: &str, id: &str) -> String { format!("{user}~{id}") }

/// Does a session of this name go idle? One a client names by an id (`id`) does: nobody tells the node that its client is
/// gone. A Postgres connection's (`pg-…`) and a script's own end with what owns them (`Owned`).
/// (By the last mark: a user's name may hold either, what follows it neither.)
pub(crate) fn idles(session: &str) -> bool { session.rfind(['~', '#']).is_some_and(|at| session[at..].starts_with('~')) }

pub fn current() -> Option<String> { SESSION.try_with(|s| s.as_ref().map(|n| n.name.clone())).ok().flatten() }

/// A session for one script `user` sent without one (`#`: no client names it so).
fn of_script(user: &str) -> String { format!("{user}#script-{}", uuid::Uuid::new_v4()) }

/// A session one thing on this node owns: a script `user` sent without one, or a Postgres connection. It ends as this is
/// dropped, however its owner did: its caller gone, a panic in the connection's handlers. (No session of these goes idle,
/// `idles`, so nothing else would end it.)
pub struct Owned(Named);

impl Owned {
    /// A script's. None only in a build that keeps no sessions (`sessions`), as a connection's.
    pub fn script(home: &crate::store::Lake, user: &str) -> Option<Owned> { named(home, Some(of_script(user))).map(Owned) }
    /// A connection's, by its name.
    pub fn connection(home: &crate::store::Lake, session: String) -> Option<Owned> { named(home, Some(session)).map(Owned) }
    pub fn named(&self) -> Named { self.0.clone() }
}

impl Drop for Owned {
    fn drop(&mut self) { self.0.at.end(&self.0.name); }
}

/// The name of the session a change another node sent runs in (`Named::sent`; `#`: no client names it so).
pub const SENT: &str = "#sent";

/// The current session's temporary tables (name, definition) and views (name, SQL), as Postgres's
/// catalog lists them (`pg_catalog.rs`).
pub fn listed() -> (Vec<(String, TableMeta)>, Vec<(String, String)>) {
    let Some(n) = here().filter(|_| !put_aside()) else { return Default::default() };
    let all = n.at.all.lock().unwrap();
    let Some(x) = all.get(&n.name) else { return Default::default() };
    (x.tables.iter().map(|(n, t)| (n.clone(), (*t.meta).clone())).collect(), x.views.iter().map(|(n, v)| (n.clone(), v.clone())).collect())
}

/// The statement that makes one of the current session's temporary views or tables again, and its
/// kind (`SHOW CREATE`: the session's come first, as `pg_temp` is first on Postgres's path). A table's
/// is a lake table's, with its NOT NULL, DEFAULT and CHECK (`objects::table_sql`).
pub fn made(name: &str) -> Option<(&'static str, String)> {
    use crate::objects::{ident, table_sql};
    peek(&current()?, |x| match (x.views.get(name), x.tables.get(name)) {
        (Some(sql), _) => Some(("view", format!("CREATE TEMPORARY VIEW {} AS {}", ident(name), crate::views::shown(sql)))),
        (None, Some(t)) => Some(("table", table_sql(&ident(name), &t.meta).replacen("CREATE TABLE", "CREATE TEMPORARY TABLE", 1))),
        _ => None,
    })
}

mod alter;
pub(crate) use alter::indexes;

const NO_SESSION: &str = "a temporary table or view is a session's: a Postgres connection's, or the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>, 8 to 128 letters, digits, - or _)";
const NO_SESSION_FN: &str = "a temporary function is a session's: a Postgres connection's, or the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>, 8 to 128 letters, digits, - or _)";

#[derive(Clone)]
pub(crate) struct Table {
    meta: Arc<TableMeta>, // its definition as a lake table's is (columns, PRIMARY KEY, NOT NULL, DEFAULT, CHECK, the typed columns): every write is checked as a lake table's is
    rules: Arc<crate::rules::Table>, // (its rules, made once at CREATE: every write's rows are shaped for them)
    rows: Vec<Part>,
    on_commit: Option<ast::OnCommit>, // what its transaction's end does to it (`at_end`): its rows go (DELETE ROWS), or it does (DROP)
    next: i64,              // the next row id
    version: i64,           // the last change's number (its rows' `_version`)
    indexes: Vec<(String, crate::index::Index)>, // CREATE INDEX's, by name (`alter`)
}

/// A temporary table's rows' schema: its columns, then its system columns.
fn schema_of(meta: &TableMeta) -> Result<datafusion::arrow::datatypes::SchemaRef> { crate::answer::schema_and(&meta.typed_schema()?, &crate::sys::columns()) }

impl Table {
    fn schema(&self) -> Result<datafusion::arrow::datatypes::SchemaRef> { schema_of(&self.meta) }
    fn bytes(&self) -> usize { self.rows.iter().map(|p| p.bytes).sum() }
}

/// One of a session's own objects by its name: what it holds of it, or None. Put in the session (`Session::swap`) it gives back what it
/// took the place of, so putting back what each change gave, the last first, undoes them (`Sessions::undo`).
pub(crate) enum Own {
    Table(String, Option<Table>),
    Sequence(String, Option<Sequence>),
    View(String, Option<String>),
    Routine(String, Option<crate::expander::Routine>),
    Secret(String, Option<crate::ext::Secret>),
}

impl Own {
    fn name(&self) -> &str {
        match self {
            Own::Table(name, _) | Own::Sequence(name, _) | Own::View(name, _) | Own::Routine(name, _) | Own::Secret(name, _) => name,
        }
    }

    /// Is `other` the same object, as it is at another time?
    pub(crate) fn is(&self, other: &Own) -> bool { std::mem::discriminant(self) == std::mem::discriminant(other) && self.name() == other.name() }
}

/// A session's settings, each by the name `set.rs` keeps it under.
pub type Settings = std::collections::BTreeMap<String, String>;

#[derive(Default)]
pub struct Session {
    tables: HashMap<String, Table>,
    sequences: std::collections::BTreeMap<String, Sequence>, // CREATE TEMP SEQUENCE, and those its tables' identity columns count in (`owned` says whose)
    views: HashMap<String, String>,
    routines: HashMap<String, crate::expander::Routine>, // CREATE TEMP MACRO | FUNCTION: SQL's, expanded where called (`routines` below)
    secrets: std::collections::BTreeMap<String, crate::ext::Secret>, // (CREATE TEMPORARY SECRET: in memory only)
    pub settings: Settings,                                         // SET name = value (`set.rs`: `Sessions::set` alone changes them)
    pub start: Settings,                                            // those it began with (a Postgres client's startup parameters): what RESET goes back to
    pub tuned: bool,                                                // one of them may be an installed extension's (`set::assign`)
    pub placeholders: std::collections::BTreeSet<String>,           // the client's own (`my.tenant`) it ever set: unset, each reads as '' (`set::placeholder`)
    pub pinned: bool,                                               // they keep its queries to its node (`set::any`), worked out as they change
    pub zone: Option<String>,                                       // their time zone, where it isn't the node's own (`set::zone`), worked out so too
    pub prepared: HashMap<String, String>,                          // PREPARE name AS …: its text
    pub variables: std::collections::BTreeMap<String, crate::vars::Var>, // DECLARE $name …, $name = … (`vars.rs`)
    pub advisory: crate::advisory::Held, // its advisory locks, each let go of as it drops
    pub moved: Vec<crate::seq::Moved>,                              // the sequences its nextval moved, each with the last value it gave (`currval`), the last moved last (`lastval()`); before them those its setval alone set
    used: Option<Instant>,
    version: u64, // changes so far (`live.rs` watches them)
}

impl Session {
    /// `own` in the place of what the session holds of that name, which it gives back.
    fn swap(&mut self, own: Own) -> Own {
        macro_rules! swapped {
            ($all:expr, $kind:path, $name:ident, $new:ident) => {{
                let was = match $new {
                    Some(new) => $all.insert($name.clone(), new),
                    None => $all.remove(&$name),
                };
                $kind($name, was)
            }};
        }
        match own {
            Own::Table(name, mut new) => {
                if let (Some(new), Some(was)) = (&mut new, self.tables.get(&name)) {
                    new.version = new.version.max(was.version + 1); // (one put back too: a change worked out on what it takes the place of is made again, `apply`)
                }
                swapped!(self.tables, Own::Table, name, new)
            }
            Own::Sequence(name, new) => swapped!(self.sequences, Own::Sequence, name, new),
            Own::View(name, new) => swapped!(self.views, Own::View, name, new),
            Own::Routine(name, new) => swapped!(self.routines, Own::Routine, name, new),
            Own::Secret(name, new) => swapped!(self.secrets, Own::Secret, name, new),
        }
    }

    /// Makes, changes or drops (None) one of the current session's own objects: the one place they change, so a ROLLBACK of the
    /// transaction the statement is in puts back what was there (`txn::undoes`). Whether something was.
    fn put(&mut self, own: Own) -> bool {
        let was = self.swap(own);
        let there = !matches!(was, Own::Table(_, None) | Own::Sequence(_, None) | Own::View(_, None) | Own::Routine(_, None) | Own::Secret(_, None));
        crate::txn::undoes(was);
        there
    }

    /// The names its tables, sequences, views and indexes (a UNIQUE's too) take: none is given twice, as in Postgres's `pg_class`.
    fn names(&self) -> impl Iterator<Item = &str> {
        let of = self.tables.iter().flat_map(|(_, t)| t.indexes.iter().map(|(n, _)| n.as_str()).chain(t.meta.constraints.iter().map(|c| c.name.as_str())));
        self.tables.keys().chain(self.sequences.keys()).chain(self.views.keys()).map(String::as_str).chain(of)
    }

    /// The sequences that go with its table `name` (its identity columns', and those OWNED BY a column of it).
    fn sequences_of(&self, name: &str) -> Vec<String> {
        self.sequences.iter().filter(|(_, s)| crate::seq::table_of(s) == Some(name)).map(|(n, _)| n.clone()).collect()
    }

    /// Drops its table `name`, and the sequences that go with it. Whether it was there.
    fn put_away(&mut self, name: &str) -> bool {
        for sequence in self.sequences_of(name) {
            self.put(Own::Sequence(sequence, None));
        }
        self.put(Own::Table(name.to_string(), None))
    }
}

/// A node's sessions, a state of its home lake (they were the process's): each one's temporary tables, views and
/// settings (`Session`), as `with` makes them, and a count of their changes (`changes`). `reap` ends the idle ones.
pub struct Sessions {
    /// (by a fast hash: a statement looks its session up some ten times)
    all: Mutex<datafusion::common::HashMap<String, Session>>,
    changes: tokio::sync::watch::Sender<u64>,
    /// Its sessions' transactions (`txn::Book`; its lock is taken inside `all`'s, never the other way round).
    pub(crate) book: Mutex<crate::txn::Book>,
    /// Its sessions' cursors, by session and name (`cursors.rs`): their answers are held within one budget, the node's.
    pub(crate) cursors: Mutex<HashMap<String, HashMap<String, crate::cursors::Cursor>>>,
    /// The connections to its node's Postgres door, set as the door is made (`pg::Door::new`; `backends.rs`).
    pub(crate) backends: std::sync::OnceLock<Arc<crate::backends::Backends>>,
    /// The leases its procedures' code was lent, by token (`auth::lend`): a token is good at this node alone.
    pub(crate) leases: Mutex<HashMap<String, crate::auth::Lent>>,
    /// Who keeps something of its sessions' (`Keeps`): weak, gone with them.
    keepers: Mutex<Vec<std::sync::Weak<dyn Keeps>>>,
    /// Its reaper (`reap`), while there are sessions: it ends as they go.
    loops: crate::spawns::Loops,
}

/// What an extension keeps for a node's sessions (a session's own Python: `python::Workers`): asked whether it holds a
/// session's (which then keeps to this node), and told when one ends.
pub trait Keeps: Send + Sync {
    fn holds(&self, session: &str) -> bool;
    /// The session ended: let go of what it kept (true: it kept something).
    fn end(&self, session: &str) -> bool;
}

impl Default for Sessions {
    fn default() -> Self {
        Sessions { all: Default::default(), changes: tokio::sync::watch::channel(0).0, book: Default::default(), cursors: Default::default(), backends: Default::default(), leases: Default::default(), keepers: Default::default(), loops: Default::default() }
    }
}

impl crate::lake_state::LakeState for Sessions {
    const NAME: &'static str = "sessions";
    const ABOUT: &'static str = "its sessions' temporary tables, views and settings (a node's, at its home lake)";
    fn make() -> Self { Sessions::default() }
}

/// The session a request belongs to: its name, and the sessions of the node it talks to. With the implicit block the request's
/// statements are in, if they are in one (`txn::Opened`): the request's own, since two requests of one session may run at once.
#[derive(Clone)]
pub struct Named {
    pub name: String,
    pub at: Arc<Sessions>,
    pub block: Option<Arc<crate::txn::Block>>,
}

impl Named {
    /// Session `name` in `at`, for a request that is in no implicit block (yet).
    pub fn new(name: String, at: Arc<Sessions>) -> Named { Named { name, at, block: None } }

    /// A session for one change another node sent (`seq::telling`), with the settings `settings` of the one it was asked in
    /// there (`set::sent`), alone in a map of its own: the node's sessions aren't locked for it, woken by it (`changes`) or given
    /// a reaper, and it is gone with its last handle, a change dropped half way too.
    pub fn sent(settings: Settings) -> Named {
        let mut x = Session { settings, tuned: true, ..Default::default() }; // (a name with a dot among them is an extension's)
        (x.pinned, x.zone) = (crate::set::pins(&x), crate::set::zone_of(&x));
        let all = Mutex::new([(SENT.to_string(), x)].into_iter().collect());
        Named::new(SENT.into(), Arc::new(Sessions { all, ..Default::default() }))
    }
}

impl std::fmt::Debug for Named {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.debug_struct("Named").field("name", &self.name).finish_non_exhaustive() }
}

/// The node's sessions: a state of its home lake `home` (None only in a build that keeps none).
pub fn sessions(home: &crate::store::Lake) -> Option<Arc<Sessions>> { home.state::<Sessions>().ok() }

/// The session `name` of the node whose home lake is `home`, for a request's task-local (`SESSION`).
pub fn named(home: &crate::store::Lake, name: Option<String>) -> Option<Named> { Some(Named::new(name?, sessions(home)?)) }

/// The current request's session and its node's sessions (`SESSION`).
pub fn here() -> Option<Named> { SESSION.try_with(Clone::clone).ok().flatten() }

/// What `f` says of the current request's session, lent to it, not copied (`here`): each statement asks some twenty times. `f`
/// looks at it and enters no session's scope, which borrows `SESSION` too.
fn lent<T>(f: impl FnOnce(&Named) -> Option<T>) -> Option<T> { SESSION.try_with(|n| f(n.as_ref()?)).ok().flatten() }

/// What `f` says of the current session's state (`peek`): None where it has none.
pub(crate) fn mine<T>(f: impl FnOnce(&Session) -> Option<T>) -> Option<T> { lent(|n| n.at.peek(&n.name, f)) }

/// A session's tables, views and settings, made on first use; its changes counted (in the request's node's sessions).
pub fn with<T>(session: &str, change: bool, f: impl FnOnce(&mut Session) -> Result<T>) -> Result<T> {
    lent(|n| Some(n.at.with(session, change, f))).context("no session here")?
}

/// Looks at a session's state without making it (in the request's node's sessions): a session that doesn't exist is None,
/// and nothing is kept for it (a read of a setting must not start a session, as `with` does).
pub fn peek<T>(session: &str, f: impl FnOnce(&Session) -> Option<T>) -> Option<T> {
    lent(|n| n.at.peek(session, f))
}

impl Sessions {
    /// How many changes a session's temporary tables and views have had.
    pub fn version(&self, session: Option<&str>) -> u64 { session.and_then(|s| self.all.lock().unwrap().get(s).map(|x| x.version)).unwrap_or(0) }

    /// A session's tables, views and settings, made on first use; its changes counted.
    pub fn with<T>(self: &Arc<Self>, session: &str, change: bool, f: impl FnOnce(&mut Session) -> Result<T>) -> Result<T> {
        let mut all = self.all.lock().unwrap();
        let first = all.is_empty();
        let x = all.entry(session.to_string()).or_default();
        x.used = Some(Instant::now());
        let out = f(x)?;
        if change {
            x.version += 1;
            self.changes.send_modify(|v| *v += 1);
        }
        if first {
            self.loops.spawn(reap(Arc::downgrade(self))); // (only while there are sessions)
        }
        Ok(out)
    }

    /// Looks at a session's state without making it: a session that doesn't exist is None, and nothing is kept for it
    /// (a read of a setting must not start a session, as `with` does).
    pub fn peek<T>(&self, session: &str, f: impl FnOnce(&Session) -> Option<T>) -> Option<T> {
        self.all.lock().unwrap().get(session).and_then(f)
    }

    /// `f` with the session's advisory locks; None where it isn't kept (never makes one).
    pub fn advisory<T>(&self, session: &str, f: impl FnOnce(&mut crate::advisory::Held) -> T) -> Option<T> { self.all.lock().unwrap().get_mut(session).map(|x| f(&mut x.advisory)) }

    /// `f` with every session's advisory locks.
    pub fn advisories(&self, f: impl FnMut(&mut crate::advisory::Held)) { self.all.lock().unwrap().values_mut().map(|x| &mut x.advisory).for_each(f) }

    /// Changes a session's settings by `f`, the one place they change (`set::change`, and a transaction's end, `txn::Sets`):
    /// what follows from them is worked out here (`Session::pinned`, `Session::zone`), and the session's door told that they
    /// did (`txn::changed`). It makes no session.
    pub fn set(&self, session: &str, f: impl FnOnce(&mut Session)) {
        if let Some(x) = self.all.lock().unwrap().get_mut(session) {
            f(x);
            (x.pinned, x.zone) = (crate::set::pins(x), crate::set::zone_of(x));
        }
        crate::txn::changed(self, session);
    }

    /// The bytes of the node's temporary tables, as they are with `put` (a session's table, by its name, with these rows), and of the
    /// rows open transactions keep besides, which a ROLLBACK puts back: rows that several of them hold together count once.
    pub(crate) fn held(&self, put: Option<(&str, &str, &[Part])>) -> (usize, usize) {
        let all = self.all.lock().unwrap();
        let is_put = |session: &str, table: &str| put.is_some_and(|(s, name, _)| s == session && name == table);
        let live = || all.iter().flat_map(|(s, x)| x.tables.iter().filter(move |(n, _)| !is_put(s, n)).flat_map(|(_, t)| &t.rows)).chain(put.into_iter().flat_map(|(_, _, rows)| rows));
        let mut kept: HashMap<_, usize> = HashMap::new();
        let mut keep = |t: &Table| kept.extend(t.rows.iter().map(|p| (p.held.as_ptr(), p.bytes)));
        crate::txn::kept(self, |own| if let Own::Table(_, Some(t)) = own { keep(t) });
        if let Some((s, name, _)) = put.filter(|(_, name, _)| crate::txn::undo_wants(&Own::Table(name.to_string(), None))) {
            all.get(s).and_then(|x| x.tables.get(name)).into_iter().for_each(keep); // (the rows this change takes the place of)
        }
        if !kept.is_empty() {
            live().for_each(|p| drop(kept.remove(&p.held.as_ptr())));
        }
        (live().map(|p| p.bytes).sum(), kept.values().sum())
    }

    /// Puts back what a transaction of the session changed of its own tables, views, functions and secrets (`Own`), the last first.
    /// A sequence goes on from the last value it gave, as in Postgres, unless an ALTER SEQUENCE is what is undone.
    pub(crate) fn undo(&self, session: &str, own: Vec<Own>) {
        if let Some(x) = self.all.lock().unwrap().get_mut(session) {
            let mut counted: Vec<Sequence> = vec![]; // (those taken away so far, as they count)
            for mut was in own.into_iter().rev() {
                if let Own::Sequence(name, Some(s)) = &mut was {
                    let now = x.sequences.get(name).into_iter().chain(counted.iter().rev()).find(|now| now.object_id.0 == s.object_id.0 && now.version == s.version);
                    if let Some(now) = now {
                        (s.last, s.called) = (now.last, now.called);
                    }
                }
                if let Own::Sequence(_, Some(now)) = x.swap(was) {
                    counted.push(now);
                }
            }
            x.version += 1;
        }
        self.changes.send_modify(|v| *v += 1);
    }

    /// A transaction of the session's ended, either way: its temporary tables made ON COMMIT DELETE ROWS are emptied, and those
    /// made ON COMMIT DROP go. (Their rows are the session's memory, so a ROLLBACK empties them as a COMMIT does.)
    pub fn at_end(&self, session: &str) {
        if let Some(x) = self.all.lock().unwrap().get_mut(session) {
            let gone: Vec<String> = x.tables.iter().filter(|(_, t)| t.on_commit == Some(ast::OnCommit::Drop)).map(|(n, _)| n.clone()).collect();
            for name in gone {
                x.sequences_of(&name).iter().for_each(|s| drop(x.sequences.remove(s)));
                x.tables.remove(&name);
            }
            for t in x.tables.values_mut().filter(|t| t.on_commit == Some(ast::OnCommit::DeleteRows)) {
                (t.rows, t.version) = (vec![], t.version + 1);
            }
            x.version += 1;
        }
        self.changes.send_modify(|v| *v += 1);
    }

    /// Does this node hold the session: made, used within the idle time, and not ended? One that has
    /// gone idle ends here, as `reap` would end it (its transaction rolled back).
    pub fn live(&self, session: &str) -> bool {
        let fresh = self.all.lock().unwrap().get(session).is_some_and(|x| !self.stale(session, x));
        if !fresh {
            self.end(session);
        }
        fresh
    }

    /// Is the session past its idle time? Never one that doesn't go idle (`idles`), nor one answering its client now: a
    /// statement may run longer than that. (Asked under `all`'s lock, and takes the book's: never the other way round.)
    fn stale(&self, session: &str, x: &Session) -> bool {
        idles(session) && !x.used.is_some_and(|u| u.elapsed() < idle()) && !crate::txn::answering(self, session)
    }

    /// The session was used just now: its idle time starts again. False: it isn't kept here (never made, or ended).
    pub fn touch(&self, session: &str) -> bool {
        self.all.lock().unwrap().get_mut(session).map(|x| x.used = Some(Instant::now())).is_some()
    }

    /// Does this node hold anything of the session's (temporary tables or views, settings,
    /// variables, prepared statements, a transaction, its Python)? A client that fails over between
    /// nodes keeps to this one while it does: `POST /sql` says so (`x-pondra-session: held`).
    pub fn holds(&self, session: &str) -> bool {
        let kept = self.all.lock().unwrap().get(session).is_some_and(|x| {
            !(x.tables.is_empty() && x.sequences.is_empty() && x.views.is_empty() && x.routines.is_empty() && x.secrets.is_empty() && x.settings.is_empty() && x.prepared.is_empty() && x.variables.is_empty() && x.advisory.is_empty())
        });
        kept || crate::txn::held(self, session) || self.keepers().iter().any(|k| k.holds(session))
    }

    /// `holds`, for the answer that tells its client so (`statement::Said::held`): the session is kept from now (`kept`)
    /// until it ends or goes idle, one that holds only a transaction too.
    pub fn hold(self: &Arc<Self>, session: &str) -> bool {
        let holds = self.holds(session);
        if holds {
            let _ = self.with(session, false, |_| Ok(()));
        }
        holds
    }

    /// Is the session kept here: opened, and not ended since? (`of` asks as it marks it used: `touch`.)
    #[cfg(test)]
    pub fn kept(&self, session: &str) -> bool { self.all.lock().unwrap().contains_key(session) }

    /// End a session: its temporary tables and views are gone, and all else kept under its name (`let_go`).
    pub fn end(&self, session: &str) -> bool {
        let kept = self.let_go(session);
        let gone = self.all.lock().unwrap().remove(session).is_some() || kept;
        if gone {
            self.changes.send_modify(|v| *v += 1);
        }
        gone
    }

    /// What is kept under a session's name beside its entry goes: its transaction (rolled back), its cursors (`cursors.rs`),
    /// and what an extension kept of it (its Python's variables: `python::ask_session`). True if an extension kept something.
    fn let_go(&self, session: &str) -> bool {
        crate::txn::end(self, session); // (its transaction, if open: rolled back)
        crate::cursors::end(self, session); // (its cursors go with it: `cursors.rs`)
        self.keepers().iter().fold(false, |any, k| k.end(session) || any) // (what an extension kept of it: its Python's variables)
    }

    /// Ends the sessions past their idle time (`stale`); true once none is left. Each leaves `all` under the lock that found
    /// it idle, so a request that comes meanwhile marked it answering first, and it stays, or finds it gone (`kept`).
    fn end_idle(&self) -> bool {
        let (stale, none_left) = {
            let mut all = self.all.lock().unwrap();
            let stale: Vec<String> = all.iter().filter(|(s, x)| self.stale(s, x)).map(|(s, _)| s.clone()).collect();
            stale.iter().for_each(|s| {
                all.remove(s);
            });
            (stale, all.is_empty())
        };
        stale.iter().for_each(|s| {
            self.let_go(s);
        });
        if !stale.is_empty() {
            self.changes.send_modify(|v| *v += 1);
        }
        none_left
    }

    /// Any of its sessions' temporary tables or views changed (`live.rs` waits on it).
    pub fn changes(&self) -> tokio::sync::watch::Receiver<u64> { self.changes.subscribe() }

    /// An extension that keeps something of the node's sessions' (asked by `holds`, told by `end`), weakly.
    pub fn keep(&self, k: std::sync::Weak<dyn Keeps>) { self.keepers.lock().unwrap().push(k); }

    /// The keepers still there (the lock is let go before any is asked).
    fn keepers(&self) -> Vec<Arc<dyn Keeps>> { self.keepers.lock().unwrap().iter().filter_map(std::sync::Weak::upgrade).collect() }
}

/// How long a session a client names may sit unused (`PONDRA_SESSION_IDLE_SECS`, 3600). A Postgres connection's or a
/// script's doesn't go idle (`idles`): it ends with its connection or its script.
fn idle() -> Duration {
    crate::env::secs("PONDRA_SESSION_IDLE_SECS")
}

/// Sessions a client names that sit idle for `PONDRA_SESSION_IDLE_SECS` end, as `end` ends them (a transaction rolled back,
/// its Python and temporary tables gone); once there are none, this stops. It holds the node's sessions by a weak
/// handle: once the lake's are gone (it stopped), this stops too.
async fn reap(at: std::sync::Weak<Sessions>) {
    loop {
        // (a third of a lease at most: the advisory locks held here are renewed by it, as a transaction's are, `txn::upkeep`)
        tokio::time::sleep(idle().min(Duration::from_secs(60)).min((crate::locks::lease() / 3).max(Duration::from_millis(10)))).await;
        let Some(at) = at.upgrade() else { return };
        let mut places = vec![];
        at.advisories(|x| places.extend(x.places())); // (gathered under the lock, renewed outside it)
        crate::locks::renew_places(places);
        if at.end_idle() {
            return;
        }
    }
}

/// The current session's temporary secrets (`CREATE TEMPORARY SECRET`), by name.
pub fn secrets() -> Vec<(String, crate::ext::Secret)> {
    let Some(n) = here() else { return vec![] };
    let all = n.at.all.lock().unwrap();
    all.get(&n.name).map(|x| x.secrets.iter().map(|(k, v)| (k.clone(), v.clone())).collect()).unwrap_or_default()
}

/// Does the session hold temporary secrets? Its queries then run on its node alone: the other nodes
/// don't have them, and would read its files with secrets of their own, or none (S6, S37).
pub fn holds_secrets() -> bool { mine(|x| Some(!x.secrets.is_empty())).unwrap_or(false) }

/// Does the session hold temporary tables or views? A name in its statements, or in a stored view they read
/// (`columns_of`), may then stand for one of its own, so what is traced of them is the session's alone
/// (`pg_types::columns_kept`).
pub fn holds_relations() -> bool { mine(|x| Some(!x.tables.is_empty() || !x.sequences.is_empty() || !x.views.is_empty())).unwrap_or(false) }

/// `DISCARD TEMP`: the session's temporary tables, views, functions and secrets go, as Postgres's drops its temporary
/// schema; its settings and the rest stay (`set::discard`).
pub fn discard_temporary(session: &str) -> Result<()> {
    with(session, true, |x| {
        let tables = x.tables.keys().map(|n| Own::Table(n.clone(), None)).chain(x.sequences.keys().map(|n| Own::Sequence(n.clone(), None)));
        let rest = x.views.keys().map(|n| Own::View(n.clone(), None)).chain(x.routines.keys().map(|n| Own::Routine(n.clone(), None))).chain(x.secrets.keys().map(|n| Own::Secret(n.clone(), None)));
        tables.chain(rest).collect::<Vec<_>>().into_iter().for_each(|own| {
            x.put(own);
        });
        Ok(())
    })
}

/// The lake's functions with the current session's own over them (`CREATE TEMP MACRO`): what the front expands in a
/// statement's own text (`host.rs`; a lake function's body calls the lake's, `front::Routines`). Without any, or
/// while a stored view is read (`stored`), the lake's as they are.
pub fn routines(all: Arc<HashMap<String, crate::expander::Routine>>) -> Arc<HashMap<String, crate::expander::Routine>> {
    if reads_stored() {
        return all;
    }
    let Some(own) = current().and_then(|s| peek(&s, |x| (!x.routines.is_empty()).then(|| x.routines.clone()))) else { return all };
    let mut both = (*all).clone();
    both.extend(own);
    Arc::new(both)
}

/// The names of the current session's temporary functions (the search path leaves them as written: `path.rs`).
pub fn routine_names() -> Vec<String> {
    current().and_then(|s| peek(&s, |x| Some(x.routines.keys().cloned().collect()))).unwrap_or_default()
}

/// One of the current session's temporary functions that `sql` calls (its name, unqualified, then `(`), if any.
pub fn called(sql: &str) -> Option<String> {
    mine(|x| {
        if x.routines.is_empty() {
            return None; // (nearly every session has none: its text is lower-cased only for one that has)
        }
        let text = sql.to_lowercase();
        x.routines.keys().find(|f| calls(&text, &f.to_lowercase())).cloned()
    })
}

/// Does `text` (lower case) call `f`: its name as a word not after a `.` (`s.f` is a schema's), then `(`?
fn calls(text: &str, f: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_' || c == '.';
    text.match_indices(f).any(|(i, _)| !text[..i].ends_with(word) && text[i + f.len()..].trim_start().starts_with('('))
}

/// Does `sql` read one of this session's temporary tables or views?
pub fn mentioned(sql: &str) -> bool { !put_aside() && mine(|x| Some(x.tables.keys().chain(x.sequences.keys()).chain(x.views.keys()).any(|t| mentions(sql, t)))).unwrap_or(false) }

/// Does the query `sql` read one of them (`meant`)? `public.t`, and a column of its name, are none. (A match's tables are in its
/// text's spec, which the parse doesn't say: there any word is one.)
fn reads(sql: &str) -> bool {
    mentioned(sql) && match crate::mentioned::Mentioned::of_text(sql, true) {
        Some(m) if !m.functions.contains("pondra_match") => m.tables.iter().any(|t| meant(t).is_some()),
        _ => true,
    }
}

fn has(session: &str, name: &str, table: bool) -> bool {
    let Some(n) = here() else { return false };
    let all = n.at.all.lock().unwrap();
    all.get(session).is_some_and(|x| if table { x.tables.contains_key(name) } else { x.views.contains_key(name) })
}

/// Has the current session a temporary table `name`, which stands over the lake's table or view of the name (`register`)?
pub fn tabled(name: &str) -> bool { !put_aside() && current().is_some_and(|s| has(&s, name, true)) }

/// Is this statement about the session's own tables and views? (Any role may keep those.)
pub fn own(stmt: &Stmt) -> bool {
    let Some(n) = here() else { return false };
    let s = n.name.clone();
    let own = match stmt {
        Stmt::Create(c) => c.temporary,
        Stmt::TempView(..) | Stmt::TempSecret(..) | Stmt::TempRoutine(..) => true,
        Stmt::Ddl(d) => !d.is_empty() && d.iter().all(|d| match d {
            Ddl::DropTable { name, made_by: None, .. } => has(&s, name, true), // (a failed CREATE TABLE … AS's drop is the lake's table, never a session's)
            Ddl::DropView { name, .. } => has(&s, name, false),
            Ddl::Sequence(c) => match c {
                Change::Create { name, .. } => crate::text::split(name).0 == TEMP,
                Change::Alter { name, .. } | Change::Own { name, .. } => counts(name),
                Change::Drop { names, .. } => !names.is_empty() && names.iter().all(|n| counts(n)),
            },
            Ddl::DropSecret { name, .. } => n.at.all.lock().unwrap().get(&s).is_some_and(|x| x.secrets.contains_key(name)),
            Ddl::DropRoutine { name, takes, .. } => n.at.all.lock().unwrap().get(&s).is_some_and(|x| x.routines.get(name).is_some_and(|r| takes.as_ref().is_none_or(|t| crate::routines::takes(r, t)))), // (the session's, over the lake's of the name)
            _ => false,
        }),
        Stmt::Insert(t, _) | Stmt::InsertInto(t, ..) | Stmt::Update(t, ..) | Stmt::Delete(t, _) => has(&s, t, true),
        Stmt::Merge(m) => has(&s, &m.target, true),
        _ => false,
    };
    own || alter::own(&s, stmt)
}

/// Is `name` one of the current session's own: a temporary table or view, or a table that its request sent?
pub fn holds(name: &str) -> bool {
    !put_aside() && (mine(|x| Some(x.tables.contains_key(name) || x.sequences.contains_key(name) || x.views.contains_key(name))).unwrap_or(false) || crate::query::SENT.try_with(|t| t.iter().any(|(n, _)| n == name)).unwrap_or(false))
}

/// The lake's table or view `name` as a statement of the session's says it: `public.t` where the session has a `t` of its own.
pub fn beside(name: &str) -> String {
    match !name.contains('.') && holds(name) {
        true => format!("{}.{name}", crate::text::PUBLIC),
        false => name.to_string(),
    }
}

/// The one of the session's own that a statement of its reads by the name `r`, if there is one: `t`, for which Postgres looks in
/// `pg_temp` before the search path, or `pg_temp.t`. (`public.t` is the lake's.)
pub fn meant(r: &TableReference) -> Option<&str> { r.schema().is_none_or(|s| s == TEMP).then(|| r.table()).filter(|n| holds(n)) }

/// Where a statement that names one of the session's own looks for a name with no schema: among them, then in public.
#[derive(Debug)]
struct First {
    own: Arc<dyn SchemaProvider>,
    public: Arc<dyn SchemaProvider>,
}

#[async_trait::async_trait]
impl SchemaProvider for First {
    fn table_names(&self) -> Vec<String> { self.own.table_names().into_iter().chain(self.public.table_names()).collect::<std::collections::BTreeSet<_>>().into_iter().collect() }

    async fn table(&self, name: &str) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        match self.own.table(name).await? {
            Some(t) => Ok(Some(t)),
            None => self.public.table(name).await,
        }
    }

    fn register_table(&self, name: String, table: Arc<dyn TableProvider>) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> { self.own.register_table(name, table) }

    // (the lake's of the name stays where it is, read as `public.t`)
    fn deregister_table(&self, name: &str) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> { self.own.deregister_table(name) }

    fn table_exist(&self, name: &str) -> bool { self.own.table_exist(name) || self.public.table_exist(name) }
}

/// From here on a name with no schema in `ctx` is one of the session's own first (`First`), whatever is registered by one too: once
/// the lake's views are planned (`lake`: its catalog), whose names are the lake's. `pg_temp.t` is one of the session's own by name.
pub fn first(ctx: &SessionContext, lake: &Arc<dyn CatalogProvider>) -> Result<()> {
    let own: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());
    let public = lake.schema(crate::text::PUBLIC).context("the lake's public schema")?;
    lake.register_schema(TEMP, own.clone())?;
    lake.register_schema(TEMP_FIRST, Arc::new(First { own, public }))?;
    ctx.state_ref().write().config_mut().options_mut().catalog.default_schema = TEMP_FIRST.into();
    Ok(())
}

/// The schema that a table's name alone is in, in a statement planned in `state`: `pg_temp` for one of the session's own (`first`).
pub fn schema_naming(state: &datafusion::execution::SessionState, name: &str) -> &'static str {
    let at = &state.config_options().catalog;
    let own = at.default_schema == TEMP_FIRST && state.catalog_list().catalog(&at.default_catalog).and_then(|c| c.schema(TEMP)).is_some_and(|s| s.table_exist(name));
    if own { TEMP } else { crate::text::PUBLIC }
}

/// The name of one of the session's own without the schema it may be said with: `t` of `pg_temp.t`.
pub fn bare(name: &str) -> &str { name.strip_prefix(TEMP).and_then(|n| n.strip_prefix('.')).unwrap_or(name) }

/// The look of `tree_pass`: a text that may say Postgres's schema of temporary tables.
pub(crate) fn pass() -> crate::passes::Pass {
    crate::passes::Pass { name: "temp.schema", order: 42, words: vec![TEMP], marks: vec![], literals: false, run: crate::passes::Run::Wants(|sql| crate::text::contains_ci(sql, TEMP)) }
}

/// The look of `tree_pass` for a text that may count by one of the session's own sequences.
pub(crate) fn counted_pass() -> crate::passes::Pass {
    const CALLS: [&str; 3] = ["nextval", "currval", "setval"];
    let run = |sql: &str| mine(|x| Some(!x.sequences.is_empty())).unwrap_or(false) && crate::text::contains_any_ci(sql, &CALLS);
    crate::passes::Pass { name: "temp.counted", order: 43, words: CALLS.to_vec(), marks: vec![], literals: false, run: crate::passes::Run::Wants(run) }
}

/// Before every pass that asks what a statement's table is.
pub(crate) fn tree_pass() -> crate::front::TreePass { crate::front::TreePass { name: "temp.placed", order: 4, looks: &["temp.schema", "temp.counted"], run: tree } }

fn tree<'a>(_: &'a (dyn crate::front::Front + 'static), stmts: &'a mut [ast::Statement], _: &'a crate::front::Facts<'_>) -> futures::future::BoxFuture<'a, Result<bool>> {
    let changed = stmts.iter_mut().fold(false, |any, s| placed(s) | counted(s) | any);
    Box::pin(std::future::ready(Ok(changed)))
}

/// Writes `nextval('s')`, `currval('s')` and `setval('s', …)` of one of the session's own sequences as `pg_temp.s`: `s` alone is the
/// lake's from here on, as the DEFAULT of a lake's table says it. A name that is worked out as the statement runs (`nextval($1)`) is
/// looked for among the session's own then (`seq::asked`). Whether it wrote one.
fn counted(stmt: &mut ast::Statement) -> bool {
    use ast::Statement as S;
    let runs = match stmt {
        S::Query(_) | S::Insert(_) | S::Update(_) | S::Delete(_) | S::Merge(_) | S::Explain { .. } | S::Prepare { .. } | S::Declare { .. } => true,
        S::CreateTable(c) => c.query.is_some(),
        _ => false, // (a text the lake keeps, for every session)
    };
    let mut any = false;
    let _ = crate::walk::visit_expressions_mut(stmt, |e| {
        if let ast::Expr::Function(f) = e {
            if let (true, ast::FunctionArguments::List(l)) = (crate::path::of_a_sequence(&f.name), &mut f.args) {
                if let Some(ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))) = l.args.first_mut() {
                    let own = match crate::seq::text_in(e).as_deref().map(crate::text::parts) {
                        Some(name) => matches!(name.as_slice(), [own] if counts(own)).then(|| crate::seq::argument(&crate::text::join(TEMP, &name[0]))),
                        None => runs.then(|| crate::seq::own_first(e)).flatten(),
                    };
                    if let Some(own) = own {
                        *e = own;
                        any = true;
                    }
                }
            }
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    any
}

/// Writes a table or view that `stmt` makes, writes or drops as one of the session's own, `pg_temp.t`, by its name alone, as they are
/// kept here; one made so is temporary, as in Postgres. (A query's `pg_temp.t` stays: `first`.) Whether it wrote one.
fn placed(stmt: &mut ast::Statement) -> bool {
    use ast::{CopySource, FromTable, ObjectName, ObjectType, Statement, TableFactor, TableObject};
    let mut any = false;
    let mut name = |n: &mut ObjectName, made: bool| {
        let own = matches!(crate::star_names::parts(n).as_deref(), Some([schema, t]) if schema == TEMP && (made || holds(t)));
        if own {
            n.0.remove(0);
        }
        any |= own;
        own
    };
    let mut table = |t: &mut TableFactor| match t {
        TableFactor::Table { name: n, .. } => name(n, false),
        _ => false,
    };
    match stmt {
        Statement::CreateTable(c) => c.temporary |= name(&mut c.name, true),
        Statement::CreateView(v) if !v.materialized => v.temporary |= name(&mut v.name, true),
        Statement::Insert(i) => {
            if let TableObject::TableName(n) = &mut i.table {
                name(n, false);
            }
        }
        Statement::Update(u) => {
            table(&mut u.table.relation);
        }
        Statement::Delete(d) => {
            let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &mut d.from;
            from.iter_mut().for_each(|t| {
                table(&mut t.relation);
            });
        }
        Statement::Merge(m) => {
            table(&mut m.table);
        }
        Statement::Drop { object_type: ObjectType::Table | ObjectType::View, names, .. } => names.iter_mut().for_each(|n| {
            name(n, false);
        }),
        Statement::Truncate(t) => t.table_names.iter_mut().for_each(|t| {
            name(&mut t.name, false);
        }),
        Statement::Copy { source: CopySource::Table { table_name, .. }, .. } => {
            name(table_name, false);
        }
        _ => {}
    }
    any
}

/// The query of the current session's temporary view `name`, if there is one.
pub fn view(name: &str) -> Option<String> { if put_aside() { None } else { mine(|x| x.views.get(bare(name)).cloned()) } }

/// The columns of the current session's temporary table `name`, with the SQL type each holds as text, if there is one
/// (a node's `Host::relation`, in host.rs, reads them before a lake table of the name: a temporary table shadows it).
/// Without a keyed one's delete markers, as `*` reads it.
pub fn columns_of(name: &str) -> Option<Vec<(String, Option<String>)>> {
    entry(name, |m| m.list().columns.iter().filter(|c| !m.marker(c.stored_name())).map(|c| (c.stored_name().to_string(), c.held.clone())).collect())
}

/// What `read` reads of the current session's temporary table `name`, if there is one: its entry is as a lake table's.
pub fn entry<T>(name: &str, read: impl FnOnce(&TableMeta) -> T) -> Option<T> { peek(&current()?, |x| x.tables.get(bare(name)).map(|t| read(&t.meta))) }

/// The rules of the current session's temporary table `name`: its columns and checks.
#[cfg(feature = "doors")]
pub fn rules_of(name: &str) -> Result<Arc<crate::rules::Table>> {
    peek(&current().context(NO_SESSION)?, |x| x.tables.get(bare(name)).map(|t| t.rules.clone())).with_context(|| format!("no temporary table {name}"))
}

/// The session's temporary tables that are `named`, as tables of `ctx` (`first`; a listing's stand over the lake's of the
/// same name), with their system columns if `sys` (the statement names one: `query::session_reading`). A keyed table's
/// `_deleted` (`TableMeta::marker`) only if `deleted` (the statement names it), as a lake table's is read (`query::named`):
/// `SELECT *` shows the table's own columns.
pub fn register(ctx: &SessionContext, named: impl Fn(&str) -> bool, sys: bool, deleted: bool) -> Result<()> {
    let Some(n) = here().filter(|_| !put_aside()) else { return Ok(()) };
    let mut all = n.at.all.lock().unwrap();
    let Some(x) = all.get_mut(&n.name) else { return Ok(()) };
    x.used = Some(Instant::now());
    for (name, s) in x.sequences.iter().filter(|(n, _)| named(n)) {
        ctx.deregister_table(TableReference::bare(name.as_str()))?;
        ctx.register_table(TableReference::bare(name.as_str()), crate::seq::told_by(s)?)?;
    }
    for (name, t) in x.tables.iter().filter(|(n, _)| named(n)) {
        let own = t.meta.columns().enumerate().filter(|(_, (c, _))| deleted || !t.meta.marker(c)).map(|(i, _)| i);
        let keep: Vec<usize> = own.chain(t.meta.columns().len()..t.meta.columns().len() + if sys { crate::text::NAMES.len() } else { 0 }).collect();
        let rows = t.rows.iter().map(|p| p.rows.project(&keep)).collect::<Result<Vec<_>, _>>()?;
        ctx.deregister_table(TableReference::bare(name.as_str()))?; // (as it is spelled: a text would be folded)
        ctx.register_table(TableReference::bare(name.as_str()), Arc::new(MemTable::try_new(Arc::new(t.schema()?.project(&keep)?), vec![rows])?))?;
    }
    Ok(())
}

/// The session's temporary table `pg_temp.name`, as `as_name` in `ctx`, with its system columns: a MERGE's target
/// (`query::TARGET`). Nothing for a table of the lake.
pub fn register_as(ctx: &SessionContext, name: &str, as_name: &str) -> Result<()> {
    let (own, Some(n)) = (bare(name), here()) else { return Ok(()) };
    if own == name {
        return Ok(());
    }
    let mut all = n.at.all.lock().unwrap();
    let Some(x) = all.get_mut(&n.name) else { return Ok(()) };
    x.used = Some(Instant::now());
    let Some(t) = x.tables.get(own) else { return Ok(()) };
    let keep: Vec<usize> = (0..t.meta.columns().len() + crate::text::NAMES.len()).collect();
    let rows = t.rows.iter().map(|p| p.rows.project(&keep)).collect::<Result<Vec<_>, _>>()?;
    ctx.deregister_table(TableReference::bare(as_name))?;
    ctx.register_table(TableReference::bare(as_name), Arc::new(MemTable::try_new(Arc::new(t.schema()?.project(&keep)?), vec![rows])?))?;
    Ok(())
}

/// The session's temporary views `sql` names, and those they name. They are copied out of the sessions and looked for after
/// it is let go, so one session's query never holds every other session's statements up.
pub fn views(sql: &str) -> Vec<(String, String)> {
    let Some(views) = mine(|x| (!x.views.is_empty()).then(|| x.views.clone())).filter(|_| !put_aside()) else { return vec![] };
    let (mut text, mut out) = (sql.to_string(), Vec::<(String, String)>::new());
    loop {
        let more: Vec<(String, String)> = views.iter().filter(|(n, _)| !out.iter().any(|(m, _)| m == *n) && mentions(&text, n)).map(|(n, v)| (n.clone(), v.clone())).collect();
        if more.is_empty() {
            return out;
        }
        more.iter().for_each(|(_, v)| text = format!("{text} {v}"));
        out.extend(more);
    }
}

/// A statement about the session's temporary tables or views, carried out here (None: not one).
pub async fn statement(app: &App, stmt: &Stmt, files: bool, by: &crate::auth::Principal) -> Result<Option<Value>> {
    let session = current();
    match stmt {
        Stmt::Create(c) if c.temporary => {
            return Ok(Some(create(app, &session.context(NO_SESSION)?, c, files, &by.scope).await?));
        }
        Stmt::TempView(name, sql, replace, quiet) => {
            let s = session.context(NO_SESSION)?;
            ensure!(!name.contains('.'), "{name}: a temporary view's name has no schema (it is the session's)");
            if *quiet && has(&s, name, false) {
                return Ok(Some(j!({"view": name, "temporary": true, "exists": true}))); // (IF NOT EXISTS)
            }
            ensure!(*replace || !has(&s, name, false), crate::codes::coded("42P07", format!("temporary view {name} exists (CREATE OR REPLACE TEMP VIEW replaces it)")));
            ensure!(has(&s, name, false) || !peek(&s, |x| Some(x.names().any(|n| n == name))).unwrap_or(false), crate::codes::coded("42P07", format!("relation \"{name}\" already exists")));
            let mut sql = sql.clone();
            if let Some(zone) = crate::set::clock() {
                Box::pin(crate::write::view_told(&app.lake, &mut sql, &mut None, None, &zone, &by.scope)).await; // (a later SET TIME ZONE doesn't move its times)
            }
            let sql = &sql;
            crate::facts::measures_checked(&app.lake, sql).await.with_context(|| format!("temporary view {name}"))?; // (one with measures is a view with measures to the session, shaped and joined as one: M20)
            let expanded = crate::routines::expand_temp_view(&app.lake, sql, &by.scope).await.with_context(|| format!("temporary view {name}"))?; // (as it is read: its functions' bodies in their places, `query.rs`)
            let session = crate::query::session_for(&app.lake, &expanded, "", None, &by.scope).await?;
            let planned = crate::star_names::made(crate::engine::sql(&session, &crate::sys::planned(&expanded)?)).await.with_context(|| format!("temporary view {name}"))?; // (it plans)
            crate::friendly::planned_twice(planned.schema().fields().iter().map(|f| f.name().as_str()))?; // (one of each name, 42701, as a view's: views.rs)
            with(&s, true, |x| Ok(x.put(Own::View(name.clone(), Some(sql.clone())))))?;
            return Ok(Some(j!({"view": name, "temporary": true})));
        }
        Stmt::TempRoutine(name, r, replace, quiet) => {
            let s = session.context(NO_SESSION_FN)?;
            ensure!(!name.contains('.'), "{name}: a temporary function's name has no schema (it is the session's)");
            let what = r.what();
            let had = match here() {
                Some(n) => {
                    let all = n.at.all.lock().unwrap();
                    all.get(&s).is_some_and(|x| x.routines.contains_key(name))
                }
                None => false,
            };
            if *quiet && had {
                return Ok(Some(j!({what: name, "temporary": true, "exists": true}))); // (IF NOT EXISTS)
            }
            ensure!(*replace || !had, crate::codes::coded("42710", format!("temporary {what} {name} exists (CREATE OR REPLACE TEMP {} replaces it)", what.to_uppercase())));
            let r = crate::routines::temporary(&app.lake, name, (**r).clone(), &by.scope).await?;
            with(&s, true, |x| Ok(x.put(Own::Routine(name.clone(), Some(r)))))?;
            return Ok(Some(j!({what: name, "temporary": true})));
        }
        Stmt::TempSecret(name, params, replace, quiet) => {
            let s = session.context("a temporary secret is a session's: a Postgres connection's, or the Python or JavaScript client's (over HTTP, send x-pondra-session: <id>, 8 to 128 letters, digits, - or _)")?;
            let secret = crate::ext::temporary(&app.lake, name, params.clone(), by).await?;
            let kept = with(&s, true, |x| {
                if *quiet && x.secrets.contains_key(name) {
                    return Ok(false); // (IF NOT EXISTS)
                }
                ensure!(*replace || !x.secrets.contains_key(name), crate::codes::coded("42710", format!("temporary secret {name} exists (CREATE OR REPLACE TEMPORARY SECRET replaces it)")));
                x.put(Own::Secret(name.clone(), Some(secret)));
                Ok(true)
            })?;
            return Ok(Some(if kept { j!({"secret": name, "temporary": true}) } else { j!({"secret": name, "temporary": true, "exists": true}) }));
        }
        Stmt::Ddl(d) => {
            if d.iter().any(|d| matches!(d, Ddl::Sequence(Change::Create { name, .. }) if crate::text::split(name).0 == TEMP)) {
                session.as_ref().context(NO_SESSION)?;
            }
            for d in d {
                if let Ddl::CreateView { name, sql, .. } | Ddl::CreateMaterialized { name, sql, .. } = d {
                    ensure!(!reads(sql), crate::codes::coded("42P16", format!("view {name} reads a temporary table or view, which ends with the session: CREATE TEMP VIEW {name} …")));
                    if let Some(f) = called(sql) {
                        bail!(crate::codes::coded("42P16", format!("view {name} calls {f}, a temporary function, which ends with the session: CREATE TEMP VIEW {name} …")));
                    }
                    if let Some(s) = crate::seq::named(sql).iter().find(|n| crate::text::split(n).0 == TEMP) {
                        bail!(crate::codes::coded("42P16", format!("view {name} counts by {s}, a temporary sequence, which ends with the session: CREATE TEMP VIEW {name} …")));
                    }
                }
                if let Some((name, f)) = match d { Ddl::CreateRoutine { name, routine, .. } => called(&routine.body).map(|f| (name, f)), _ => None } {
                    bail!(crate::codes::coded("42P16", format!("{name} calls {f}, a temporary function, which ends with the session: CREATE TEMP FUNCTION {name} …")));
                }
            }
            if !own(stmt) {
                return Ok(None);
            }
            let s = session.context(NO_SESSION)?;
            if alter::own(&s, stmt) {
                return Ok(Some(Box::pin(alter::run(app, &s, stmt, by)).await?));
            }
            if let [Ddl::Sequence(change)] = d.as_slice() {
                return Ok(Some(with(&s, true, |x| sequence_changed(x, change))?));
            }
            let dropped = with(&s, true, |x| Ok(d.iter().map(|d| match d {
                Ddl::DropTable { name, made_by: None, .. } => x.put_away(name).then(|| name.clone()),
                Ddl::DropView { name, .. } => x.put(Own::View(name.clone(), None)).then(|| name.clone()),
                Ddl::DropSecret { name, .. } => x.put(Own::Secret(name.clone(), None)).then(|| name.clone()),
                Ddl::DropRoutine { name, .. } => x.put(Own::Routine(name.clone(), None)).then(|| name.clone()),
                _ => None,
            }).collect::<Vec<_>>()))?;
            return Ok(Some(j!({"dropped": dropped, "temporary": true})));
        }
        _ => {}
    }
    if !own(stmt) {
        return Ok(None);
    }
    let s = session.context(NO_SESSION)?;
    if alter::own(&s, stmt) {
        return Ok(Some(Box::pin(alter::run(app, &s, stmt, by)).await?));
    }
    if let Some((m, rules)) = peek(&s, |x| x.tables.get(&stmt.table()).map(|t| (t.meta.clone(), t.rules.clone()))) {
        crate::write::always_numbered(&m, || Ok(rules), stmt)?; // (it reads the statement's text: not with the sessions' lock)
    }
    Ok(Some(match stmt {
        Stmt::Insert(t, q) => insert(app, &s, t, None, q, files, &by.scope).await?,
        Stmt::InsertInto(t, names, q) => insert(app, &s, t, Some(names), q, files, &by.scope).await?,
        _ => change(app, &s, &stmt.table(), stmt, &by.scope).await?,
    }))
}

/// Is `name` a sequence of the current session's: `s`, or `pg_temp.s`?
fn counts(name: &str) -> bool { mine(|x| Some(x.sequences.contains_key(bare(name)))).unwrap_or(false) }

/// The current session's own sequences, each as `pg_temp.s`, as they count now.
pub(crate) fn sequences() -> Vec<(String, Sequence)> { mine(|x| Some(x.sequences.iter().map(|(n, s)| (crate::text::join(TEMP, n), s.clone())).collect())).unwrap_or_default() }

/// The current session's own sequence `name`, said as `pg_temp.s`, as it counts now.
pub(crate) fn sequence(name: &str) -> Option<Sequence> {
    let (schema, own) = crate::text::split(name);
    (schema == TEMP).then(|| mine(|x| x.sequences.get(own).cloned()))?
}

/// `f` on the count of the current session's own sequence `name` (a ROLLBACK leaves it where it moved to, as in Postgres).
pub(crate) fn counting<R>(name: &str, f: impl FnOnce(&mut Sequence) -> R) -> Option<R> {
    let n = here()?;
    let mut all = n.at.all.lock().unwrap();
    all.get_mut(&n.name)?.sequences.get_mut(bare(name)).map(f)
}

/// A new sequence of a session's: `owned`, the `table.column` that it goes with.
fn counter(declared: Vec<crate::seq::Opt>, owned: Option<String>) -> Result<Sequence> {
    Ok(Sequence { object_id: crate::store::ObjectId(uuid::Uuid::new_v4().to_string()), ..Sequence::made(declared, owned, 0)? })
}

/// `CREATE TEMP SEQUENCE s`, and an ALTER or a DROP of one of the session's own.
fn sequence_changed(x: &mut Session, change: &Change) -> Result<Value> {
    let missing = |name: &str| crate::codes::coded("42P01", format!("relation \"{name}\" does not exist"));
    // (an identity column's changes with its column alone, and one that a DEFAULT names is needed by it)
    let identity = |x: &Session, name: &str| x.tables.iter().find_map(|(t, own)| own.meta.list().columns.iter().find(|c| c.identity.as_ref().is_some_and(|i| bare(&i.sequence) == name)).map(|c| format!("{t}.{}", c.name)));
    let taken = |x: &Session, name: &str| x.tables.iter().find_map(|(t, own)| own.meta.list().columns.iter().find(|c| c.default.as_deref().is_some_and(|d| crate::seq::named(d).iter().any(|n| crate::text::split(n) == (TEMP, name)))).map(|c| format!("{t}.{}", c.name)));
    match change {
        Change::Create { name, declared, replace, if_not_exists } => {
            let name = bare(name);
            if x.sequences.contains_key(name) && *if_not_exists {
                return Ok(j!({"sequence": name, "temporary": true, "exists": true}));
            }
            ensure!((*replace && x.sequences.contains_key(name)) || !x.names().any(|n| n == name), crate::codes::coded("42P07", format!("relation \"{name}\" already exists")));
            if let Some(column) = identity(x, name) {
                return Err(crate::codes::coded("42809", format!("sequence {name} numbers {column}: it goes with its table")));
            }
            x.put(Own::Sequence(name.to_string(), Some(counter(declared.clone(), None)?)));
            Ok(j!({"sequence": name, "temporary": true}))
        }
        Change::Alter { name, declared, restart, rename, .. } => {
            let name = bare(name);
            let s = x.sequences.get(name).cloned().ok_or_else(|| missing(name))?;
            if let Some(to) = rename {
                if let Some(column) = identity(x, name) {
                    return Err(crate::codes::coded("42809", format!("sequence {name} numbers {column}: it is named with its table")));
                }
                if let Some(column) = taken(x, name) {
                    return Err(crate::codes::coded("2BP01", format!("cannot rename sequence {name}: {column} takes its DEFAULT from it by name")));
                }
                let to = bare(to);
                ensure!(!x.names().any(|n| n == to), crate::codes::coded("42P07", format!("relation \"{to}\" already exists")));
                x.put(Own::Sequence(name.to_string(), None));
                x.put(Own::Sequence(to.to_string(), Some(s)));
                return Ok(j!({"sequence": name, "renamed": to}));
            }
            let version = s.version + 1; // (`Sessions::undo` tells it from the one before)
            x.put(Own::Sequence(name.to_string(), Some(s.altered(declared, *restart, version)?)));
            Ok(j!({"sequence": name, "altered": true}))
        }
        Change::Drop { names, .. } => {
            for name in names.iter().map(|n| bare(n)) {
                if let Some(column) = identity(x, name) {
                    return Err(crate::codes::coded("2BP01", format!("sequence {name} numbers {column}: it goes with its table")));
                }
                if let Some(column) = taken(x, name) {
                    return Err(crate::codes::coded("2BP01", format!("cannot drop sequence {name}: {column} takes its DEFAULT from it")));
                }
                ensure!(x.sequences.contains_key(name), missing(name));
            }
            names.iter().for_each(|n| {
                x.put(Own::Sequence(bare(n).to_string(), None));
            });
            Ok(j!({"sequence": names.join(", "), "dropped": true}))
        }
        Change::Own { name, by, .. } => {
            let name = bare(name);
            let mut s = x.sequences.get(name).cloned().ok_or_else(|| missing(name))?;
            if let Some(column) = identity(x, name) {
                return Err(crate::codes::coded("0A000", format!("cannot change ownership of identity sequence: {name} numbers {column}")));
            }
            s.owned = match by {
                Some((table, column)) => {
                    let of = x.tables.get(bare(table)).ok_or_else(|| missing(table))?;
                    ensure!(of.meta.stored(column).is_some(), crate::codes::coded("42703", format!("column \"{column}\" of relation \"{table}\" does not exist")));
                    Some(format!("{}.{column}", bare(table)))
                }
                None => None,
            };
            x.put(Own::Sequence(name.to_string(), Some(s)));
            Ok(j!({"sequence": name}))
        }
    }
}

/// `CREATE [OR REPLACE] TEMP TABLE name (columns) | AS query`.
async fn create(app: &App, s: &str, c: &ast::CreateTable, files: bool, scope: &crate::rights::Scope) -> Result<Value> {
    let name = crate::text::object(&c.name);
    ensure!(!name.contains('.'), "{name}: a temporary table's name has no schema (it is the session's)");
    ensure!(!(c.or_replace && c.if_not_exists), crate::codes::coded("42601", "CREATE OR REPLACE TEMP TABLE … IF NOT EXISTS: one or the other"));
    if has(s, &name, true) && !c.or_replace {
        ensure!(c.if_not_exists, crate::codes::coded("42P07", format!("temporary table {name} exists")));
        return Ok(j!({"table": name, "temporary": true, "unchanged": true}));
    }
    let spec: Value = serde_json::from_str(&crate::write::create_spec(c, &app.lake, files, scope).await?)?;
    ensure!(has(s, &name, true) || !peek(s, |x| Some(x.names().any(|n| n == name))).unwrap_or(false), crate::codes::coded("42P07", format!("relation \"{name}\" already exists")));
    let (meta, rules, counters) = defined(app, s, &name, &spec, true).await?;
    let on_commit = c.on_commit.filter(|o| *o != ast::OnCommit::PreserveRows); // (PRESERVE ROWS is what a table without one does)
    // (its rows before it is there: in `CREATE TEMP TABLE t AS SELECT … FROM t` t is the lake's, and with OR REPLACE the one it replaces)
    let made = match &c.query {
        Some(q) => Some(given(app, &name, (&meta, &rules), None, &crate::text::print(&**q), files, scope).await?),
        None => None,
    };
    let n = made.as_ref().map_or(0, |m| m.rows().num_rows());
    // (a key twice, or more than PONDRA_TEMP_MB: no table is made of it, and the one a CREATE OR REPLACE would replace stays)
    let (rows, next) = changed(&meta, &rules, &name, &[], &Ids::default(), made.as_slice(), 1, 1)?;
    room(s, &name, &rows)?;
    with(s, true, |x| {
        x.sequences_of(&name).into_iter().for_each(|gone| {
            x.put(Own::Sequence(gone, None)); // (the replaced one's)
        });
        x.put(Own::Table(name.clone(), Some(Table { meta: Arc::new(meta), rules, rows, on_commit, next, version: 1, indexes: vec![] })));
        counters.into_iter().for_each(|(counter, s)| {
            x.put(Own::Sequence(counter, Some(s)));
        });
        Ok(())
    })?;
    if on_commit.is_some() {
        ends(s)?;
    }
    Ok(j!({"table": name, "temporary": true, "rows": n}))
}

/// The entry and the rules of session `s`'s table `name` from its definition (`write::create_spec`'s, or `replace::rewrite_spec`'s of one
/// altered), and the sequences its new identity columns count in, which are put beside it. `anew`: in place of any of its name, whose
/// sequences go with it.
async fn defined(app: &App, s: &str, name: &str, spec: &Value, anew: bool) -> Result<(TableMeta, Arc<crate::rules::Table>, Vec<(String, Sequence)>)> {
    let key: Vec<String> = serde_json::from_value(spec["key"].clone()).unwrap_or_default(); // (PRIMARY KEY: checked as rows come, `checked`)
    ensure!(spec["merge"].as_object().is_none_or(|m| m.is_empty()), crate::codes::coded("0A000", format!("{name}: a merge table is a lake table's (a temporary table keeps its rows as they come)")));
    ensure!(spec["enums"].as_object().is_none_or(|e| e.is_empty()), crate::codes::coded("0A000", format!("{name}: a temporary table's columns are plain types (an enum column is a lake table's)")));
    if spec["expect"].as_array().is_some_and(|e| !e.is_empty()) {
        // (its writes don't carry what such checks find: nothing would count or keep their rows)
        return Err(crate::codes::coded("0A000", format!("{name}: a temporary table's EXPECT and ON VIOLATION DROP ROW checks aren't taken yet (a lake table's are; CHECK (…) is)")));
    }
    let keys: Vec<crate::table_record::Constraint> = serde_json::from_value(spec["constraints"].clone()).unwrap_or_default();
    links_untaken(name, &keys)?;
    let columns: Vec<(String, String)> = serde_json::from_value(spec["columns"].clone())?;
    let columns = columns.iter().map(|(n, t)| Ok((n.clone(), crate::answer::type_name(&crate::answer::stored(&crate::answer::dtype(t)?))))).collect::<Result<Vec<_>>>()?;
    ensure!(columns.iter().all(|(c, _)| !crate::text::NAMES.contains(&c.as_str())), crate::codes::coded("42701", format!("{}: system columns (every table has them)", crate::text::NAMES.join(", "))));
    let sql_types: std::collections::BTreeMap<String, String> = serde_json::from_value(spec["sql_types"].clone()).unwrap_or_default(); // (a uuid, JSON or VARCHAR(n) column: its values checked as a lake table's are)
    let mut not_null: Vec<String> = serde_json::from_value(spec["not_null"].clone()).unwrap_or_default();
    let mut defaults: std::collections::BTreeMap<String, String> = serde_json::from_value(spec["defaults"].clone()).unwrap_or_default();
    let checks: Vec<(String, String)> = serde_json::from_value(spec["checks"].clone()).unwrap_or_default();
    for default in defaults.values() {
        crate::seq::named_exist(&app.lake, default, true).await?;
    }
    let mut identity: std::collections::BTreeMap<String, crate::seq::Identity> = serde_json::from_value(spec["identity"].clone()).unwrap_or_default();
    crate::rules::create::identity_types(&columns, &identity)?;
    let counters = numbered(s, (name, anew), &columns, &mut identity, &mut defaults)?;
    not_null.extend(identity.keys().filter(|c| !not_null.contains(c)).cloned().collect::<Vec<_>>());
    crate::defaults::definition(&columns, &defaults, &checks).await.map_err(crate::write::definition)?; // (checked as CREATE TABLE checks them: 42P16 when wrong)
    let meta = { let mut entry = TableMeta::made(crate::store::Made { columns, sql_types, not_null, defaults, identity, ..Default::default() }); entry.key = key; entry.constraints = keys.into_iter().filter(|k| k.is_checked_unique()).collect(); entry.key_name = spec["key_name"].as_str().unwrap_or_default().to_string(); entry.checks = checks; entry.ids = true; entry };
    let rules = Arc::new(meta.to_rules()?);
    Ok((meta, rules, counters))
}

/// Refuses a FOREIGN KEY among `keys` that says it is enforced, or what a row it refuses does: a temporary table's isn't.
fn links_untaken(name: &str, keys: &[crate::table_record::Constraint]) -> Result<()> {
    if let Some((parent, _)) = keys.iter().filter(|k| k.is_held_link()).find_map(|k| k.references.as_ref()) {
        return Err(match *parent == name || made(parent).is_some() {
            true => crate::codes::coded("0A000", format!("{name}: a temporary table's FOREIGN KEY isn't enforced yet: write NOT ENFORCED (it is taken, and kept nowhere)")),
            false => crate::codes::coded("42P16", "constraints on temporary tables may reference only temporary tables"),
        });
    }
    if keys.iter().any(|k| matches!(k.on, Some(crate::table_record::OnViolation::Drop | crate::table_record::OnViolation::Fail))) {
        return Err(crate::codes::coded("0A000", format!("{name}: a temporary table's FOREIGN KEY isn't checked: ON VIOLATION DROP ROW or FAIL is a lake table's (NOT ENFORCED alone is taken, and kept nowhere)")));
    }
    Ok(())
}

/// The sequences that the identity columns of the session's new table `name` count in, each named as Postgres names it (`t_id_seq`, or the
/// first of `t_id_seq1`… that nothing of the session's has), and its column's DEFAULT.
fn numbered(s: &str, (name, anew): (&str, bool), columns: &[(String, String)], identity: &mut std::collections::BTreeMap<String, crate::seq::Identity>, defaults: &mut std::collections::BTreeMap<String, String>) -> Result<Vec<(String, Sequence)>> {
    let mut made: Vec<(String, Sequence)> = vec![];
    for (column, i) in identity {
        if !i.sequence.is_empty() {
            defaults.insert(column.clone(), crate::rules::create::identity_default(&i.sequence)); // (an altered table's: it counts on)
            continue;
        }
        let base = crate::rules::create::identity_sequence(name, column);
        let has = |n: &str| made.iter().any(|(m, _)| m == n) || peek(s, |x| Some(x.names().any(|m| m == n) && !(anew && x.sequences_of(name).iter().any(|gone| gone == n)))).unwrap_or(false);
        let own = (0..).map(|k| if k == 0 { base.clone() } else { format!("{base}{k}") }).find(|n| !has(n)).expect("a free name");
        let counts_in = match columns.iter().find(|(c, _)| c == column).map(|(_, t)| t.as_str()) { Some("Int16") => "smallint", Some("Int32") => "integer", _ => "bigint" };
        i.sequence = crate::text::join(TEMP, &own);
        defaults.insert(column.clone(), crate::rules::create::identity_default(&i.sequence));
        made.push((own, counter([vec![crate::seq::Opt::As(counts_in.into())], i.declared.clone()].concat(), Some(format!("{name}.{column}")))?));
    }
    Ok(made)
}

/// A statement made or wrote one of the session's tables with an ON COMMIT: what that says is done as the open transaction
/// ends, or the statements sent with it do (`txn::tidies`), or now for one sent alone, which was its own transaction
/// (`Sessions::at_end`).
fn ends(s: &str) -> Result<()> {
    if !crate::txn::tidies() {
        here().context("no session here")?.at.at_end(s);
    }
    Ok(())
}

/// `INSERT INTO name [(columns)] query`.
async fn insert(app: &App, s: &str, name: &str, names: Option<&[String]>, query: &str, files: bool, scope: &crate::rights::Scope) -> Result<Value> {
    let h = here().context("no session here")?;
    let (meta, rules) = h.at.all.lock().unwrap().get(s).and_then(|x| x.tables.get(name)).map(|t| (t.meta.clone(), t.rules.clone())).with_context(|| format!("no temporary table {name}"))?;
    let rows = given(app, name, (&*meta, &rules), names, query, files, scope).await?;
    let n = rows.rows().num_rows();
    crate::returning::wrote(&[], std::slice::from_ref(rows.rows())).await?; // (before they are kept: an item that fails on a row refuses them whole)
    apply(s, name, Ids::default(), vec![rows])?;
    Ok(j!({"rows": n}))
}

/// The rows `query` gives a temporary table `name` (its definition and rules), shaped for it; `names`: the columns they are said to go to.
async fn given(app: &App, name: &str, (meta, rules): (&TableMeta, &Arc<crate::rules::Table>), names: Option<&[String]>, query: &str, files: bool, scope: &crate::rights::Scope) -> Result<crate::rules::Shaped> {
    let query = match names {
        Some(names) => crate::write::whole_rows_of(&app.lake, name, meta, names, query, None, scope).await?, // (a column left out takes its DEFAULT)
        None => query.to_string(),
    };
    let all = crate::write::rows_raw(&app.lake, rules, &query, None, files, scope).await?;
    crate::write::shaped(&app.lake, rules, name, all, crate::rules::How::Load, scope).await // (Load: its key is checked over all its rows, `checked`: R6)
}

/// Which of `rows` give the current session's table `name` a value of the columns `on`, one of what it gives once (`once`), that a row
/// of it holds already. None: that isn't one of its tables, or it doesn't give those once.
pub(crate) fn held(name: &str, rows: &RecordBatch, on: &[String]) -> Result<Option<BooleanArray>> {
    let (schema, own) = crate::text::split(name);
    let Some((meta, parts)) = (schema == TEMP).then(|| peek(&current()?, |x| x.tables.get(own).map(|t| (t.meta.clone(), t.rows.clone())))).flatten() else { return Ok(None) };
    let Some(at) = once(own, &meta).iter().position(|(_, columns)| *columns == on) else { return Ok(None) };
    let table = schema_of(&meta)?;
    let columns = on.iter().zip(crate::rules::keys::columns_of(rows, on)?).map(|(name, c)| {
        let field = table.field_with_name(name)?;
        Ok((field.clone(), datafusion::arrow::compute::cast(&c, field.data_type())?)) // (as the table's rows have it)
    }).collect::<Result<Vec<_>>>()?;
    let (fields, columns): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    let rows = RecordBatch::try_new(Arc::new(datafusion::arrow::datatypes::Schema::new(fields)), columns)?;
    let values = crate::rules::keys::spelled(&rows, on)?;
    let hashes = crate::rules::keys::hashes(&values)?;
    let held = |i: usize| -> Result<bool> {
        if values.iter().any(|v| v.is_null(i)) {
            return Ok(false);
        }
        for p in &parts {
            let held = &p.held[at];
            for (_, id) in held[held.partition_point(|h| h.0 < hashes[i])..].iter().take_while(|h| h.0 == hashes[i]) {
                if crate::rules::keys::same(&rows, i, &p.rows, p.row(*id), on)? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    };
    Ok(Some((0..rows.num_rows()).map(|i| held(i).map(Some)).collect::<Result<_>>()?))
}

/// `rows` a COPY sent for the current session's temporary table `name`, put in it as an INSERT's are: how many.
#[cfg(feature = "doors")]
pub async fn load(app: &App, name: &str, rows: crate::rules::Rows, scope: &crate::rights::Scope) -> Result<u64> {
    let host = crate::defaults::Node::new(&app.lake, scope);
    let name = bare(name);
    let shaped = crate::rules::shape(&rules_of(name)?, name, rows, crate::rules::How::Load, &host).await?;
    let n = shaped.rows().num_rows() as u64;
    apply(&current().context(NO_SESSION)?, name, Ids::default(), vec![shaped])?;
    Ok(n)
}

/// UPDATE, DELETE or MERGE: what changes, worked out as for a lake table, shaped for the table's rules, applied here.
async fn change(app: &App, s: &str, name: &str, stmt: &Stmt, scope: &crate::rights::Scope) -> Result<Value> {
    let h = here().context("no session here")?;
    let (meta, rules) = h.at.all.lock().unwrap().get(s).and_then(|x| x.tables.get(name)).map(|t| (t.meta.clone(), t.rules.clone())).with_context(|| format!("no temporary table {name}"))?; // (its key: an ON CONFLICT without a column list is on it)
    let (old, new) = crate::change::rows_of(&app.lake, &crate::text::join(TEMP, name), &meta, &rules, stmt, app.lake.visible(), scope, None).await?;
    let count = |b: &[RecordBatch]| b.iter().map(|b| b.num_rows()).sum::<usize>();
    let inserted: usize = new.iter().map(|b| b.column_by_name(crate::text::ROW_ID).map_or(b.num_rows(), |c| c.null_count())).sum();
    let (replaced, added) = (count(&old), count(&new));
    let gone: Ids = old.iter().filter_map(|b| b.column_by_name(crate::text::ROW_ID)).flat_map(|c| c.as_primitive::<Int64Type>().iter().flatten().collect::<Vec<_>>()).collect();
    let host = crate::defaults::Node::new(&app.lake, scope);
    let mut shaped = Vec::with_capacity(new.len());
    for b in new {
        shaped.push(crate::rules::shape(&rules, name, crate::rules::Rows::Whole(b), crate::rules::How::Change, &host).await?);
    }
    crate::returning::wrote(&old, &shaped.iter().map(|s| s.rows().clone()).collect::<Vec<_>>()).await?;
    apply(s, name, gone, shaped)?;
    Ok(j!({"rows": replaced + inserted, "updated": added - inserted, "deleted": replaced + inserted - added, "inserted": inserted}))
}

/// The table without the rows `gone` names, and with `new` (the table's columns, and the ids a
/// changed row keeps): one change, within the memory temporary tables may take. The rows are made and
/// checked outside the sessions' lock, so a big change never stalls another session; they are put in
/// place only if the table is still as it was read, else made again from what it is now.
fn apply(s: &str, name: &str, gone: Ids, new: Vec<crate::rules::Shaped>) -> Result<()> {
    loop {
        let (meta, rules, old, next, version) = with(s, false, |x| {
            let t = x.tables.get(name).with_context(|| format!("no temporary table {name}"))?;
            Ok((t.meta.clone(), t.rules.clone(), t.rows.clone(), t.next, t.version))
        })?;
        let (rows, next) = changed(&meta, &rules, name, &old, &gone, &new, next, version + 1)?;
        room(s, name, &rows)?;
        let put = with(s, true, |x| {
            let t = x.tables.get(name).with_context(|| format!("no temporary table {name}"))?;
            if t.version != version {
                return Ok(None);
            }
            let (on_commit, indexes) = (t.on_commit, t.indexes.clone());
            x.put(Own::Table(name.into(), Some(Table { meta, rules, rows, on_commit, next, version: version + 1, indexes })));
            Ok(Some(on_commit.is_some()))
        })?;
        match put {
            Some(true) => return ends(s),
            Some(false) => return Ok(()),
            None => {} // (changed meanwhile: made again from what it is now)
        }
    }
}

/// Do `rows`, as session `s`'s temporary table `name`, fit in what the node's sessions may hold of them together (`PONDRA_TEMP_MB`)?
/// What an open transaction keeps for its ROLLBACK counts too: a change makes new rows and lets go of none.
fn room(s: &str, name: &str, rows: &[Part]) -> Result<()> {
    static BUDGET: LazyLock<usize> = LazyLock::new(|| crate::env::value::<usize>("PONDRA_TEMP_MB") << 20);
    let (tables, kept) = here().context("no session here")?.at.held(Some((s, name, rows)));
    let kept_words = if kept >> 20 > 0 { format!(", {} MB of them kept until its transaction ends", kept >> 20) } else { String::new() };
    ensure!(tables + kept <= *BUDGET, crate::codes::coded("53400", format!("temporary tables on this node would hold {} MB{kept_words}, past PONDRA_TEMP_MB ({} MB): a lake table holds more", (tables + kept) >> 20, *BUDGET >> 20)));
    Ok(())
}

/// `old` without the rows `gone` names, and with `new` as change `version`, each new row given its id (from
/// `next` unless it keeps one) and cast to its table's types: the rows, and the next row id. `new` come shaped by `rules`
/// (`rules::shape` checked them), so they are not checked again unless the table's rules are not the ones they were shaped for.
#[allow(clippy::too_many_arguments)]
fn changed(meta: &TableMeta, rules: &Arc<crate::rules::Table>, name: &str, old: &[Part], gone: &Ids, new: &[crate::rules::Shaped], mut next: i64, version: i64) -> Result<(Vec<Part>, i64)> {
    let now = crate::log::now_ms() as i64 * 1000;
    let once = once(name, meta);
    let mut rows = match gone.is_empty() {
        true => old.to_vec(),
        false => old.iter().map(|p| p.without(gone)).filter(|p| p.as_ref().map_or(true, |p| p.rows.num_rows() > 0)).collect::<Result<_>>()?,
    };
    let (schema, n) = (schema_of(meta)?, meta.columns().len());
    for s in new.iter().filter(|s| s.rows().num_rows() > 0) {
        // (shaped for the table as it is: `shape` checked them. Rows shaped for a definition it no longer has, made again
        // meanwhile, are checked again, as the log checks them: R9)
        let b = match crate::rules::Table::same(s.table(), rules) {
            true => s.rows().clone(),
            false => crate::rules::checked(rules, name, s.rows().clone(), true, crate::defaults::base())?,
        };
        let len = b.num_rows();
        let fresh = |c: Option<&ArrayRef>, next: &mut i64| -> Vec<i64> {
            let given = c.map(|c| c.as_primitive::<Int64Type>().clone());
            (0..len).map(|i| match &given {
                Some(g) if g.is_valid(i) => g.value(i),
                _ => (*next, *next += 1).0,
            }).collect()
        };
        let ids = fresh(b.column_by_name(crate::text::ROW_ID), &mut next);
        let created = b.column_by_name(crate::text::CREATED).map(|c| datafusion::arrow::compute::cast(c, &DataType::Timestamp(TimeUnit::Microsecond, None))).transpose()?;
        let created: Vec<i64> = (0..len).map(|i| created.as_ref().filter(|c| c.is_valid(i)).map_or(now, |c| c.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>().value(i))).collect();
        let time = |v: Vec<i64>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC")) };
        let mut columns: Vec<ArrayRef> = b.columns()[..n].to_vec();
        columns.extend([Arc::new(Int64Array::from(ids)) as ArrayRef, Arc::new(Int64Array::from(vec![version; len])), time(created), time(vec![now; len])]);
        let columns = columns.iter().zip(schema.fields()).map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type())).collect::<Result<_, _>>()?; // (as the table's types)
        let part = Part::new(RecordBatch::try_new(schema.clone(), columns)?, &once)?;
        checked(name, meta, &once, &rows, &part)?;
        rows.push(part);
    }
    Ok((gathered(rows)?, next))
}

/// The row ids a change takes away.
type Ids = datafusion::common::HashSet<i64>;

/// What a table's rows give once: its PRIMARY KEY, then each of its UNIQUEs, by its name and its columns.
fn once<'a>(name: &str, meta: &'a TableMeta) -> Vec<(String, &'a [String])> {
    let key = (!meta.key.is_empty()).then(|| (meta.key_called(name), meta.key.as_slice()));
    key.into_iter().chain(meta.constraints.iter().filter(|c| c.is_checked_unique()).map(|c| (c.name.clone(), c.columns.as_slice()))).collect()
}

/// Rows put in a temporary table together, and the values they hold of what it gives once (`once`), by hash: a row more is looked for
/// there, and the rows themselves aren't read again.
#[derive(Clone)]
pub(crate) struct Part {
    rows: RecordBatch,            // the table's columns, then its system columns (`sys.rs`)
    held: Arc<[Vec<(u64, i64)>]>, // for each of `once`: a value's hash and its row's id, by hash (one that is NULL holds nothing)
    bytes: usize,
}

/// The row ids of a temporary table's rows.
fn ids(b: &RecordBatch) -> &Int64Array { b.column_by_name(crate::text::ROW_ID).expect("a temporary table's row ids").as_primitive::<Int64Type>() }

impl Part {
    fn new(rows: RecordBatch, once: &[(String, &[String])]) -> Result<Part> {
        let held = |columns: &[String]| -> Result<Vec<(u64, i64)>> {
            let values = crate::rules::keys::spelled(&rows, columns)?;
            let hashes = crate::rules::keys::hashes(&values)?;
            let mut held: Vec<_> = hashes.into_iter().zip(ids(&rows).values().iter().copied()).enumerate().filter(|(i, _)| !values.iter().any(|v| v.is_null(*i))).map(|(_, h)| h).collect();
            held.sort_unstable();
            Ok(held)
        };
        let held = once.iter().map(|(_, columns)| held(columns)).collect::<Result<_>>()?;
        Ok(Part::of(rows, held))
    }

    fn of(rows: RecordBatch, held: Vec<Vec<(u64, i64)>>) -> Part {
        let bytes = rows.get_array_memory_size() + held.iter().map(|h| std::mem::size_of_val(h.as_slice())).sum::<usize>();
        Part { rows, held: held.into(), bytes }
    }

    /// The place of its row `id`.
    fn row(&self, id: i64) -> usize { ids(&self.rows).values().iter().position(|i| *i == id).expect("a held row's id") }

    /// It once what the table gives once at `at` (`once`) isn't any more.
    fn without_rule(&self, at: usize) -> Part {
        Part::of(self.rows.clone(), self.held.iter().enumerate().filter(|(i, _)| *i != at).map(|(_, h)| h.clone()).collect())
    }

    /// Its rows but those that `gone` names.
    fn without(&self, gone: &Ids) -> Result<Part> {
        let stays: BooleanArray = ids(&self.rows).values().iter().map(|id| Some(!gone.contains(id))).collect();
        if stays.true_count() == stays.len() {
            return Ok(self.clone());
        }
        let held = self.held.iter().map(|h| h.iter().filter(|(_, id)| !gone.contains(id)).copied().collect()).collect();
        Ok(Part::of(datafusion::arrow::compute::filter_record_batch(&self.rows, &stays)?, held))
    }

    /// Its rows, then `more`'s.
    fn and(&self, more: &Part) -> Result<Part> {
        let both = |(a, b): (&Vec<(u64, i64)>, &Vec<(u64, i64)>)| {
            let mut all = [a.as_slice(), b].concat();
            all.sort(); // (two runs in order: one pass over both)
            all
        };
        let rows = datafusion::arrow::compute::concat_batches(self.rows.schema_ref(), [&self.rows, &more.rows])?;
        Ok(Part::of(rows, self.held.iter().zip(more.held.iter()).map(both).collect()))
    }
}

/// `parts` with the last ones put together while they are small, and the one before isn't much larger: rows that come one at a time
/// make a few parts, each row copied a few times, and a change of one row makes no more than its own part again.
fn gathered(mut parts: Vec<Part>) -> Result<Vec<Part>> {
    const ROWS: usize = 1 << 16;
    const BYTES: usize = 64 << 20;
    while let [.., a, b] = parts.as_slice() {
        let (m, n) = (a.rows.num_rows(), b.rows.num_rows());
        if m > 2 * n || m + n > ROWS || a.bytes + b.bytes > BYTES {
            break;
        }
        let both = a.and(b)?;
        parts.truncate(parts.len() - 2);
        parts.push(both);
    }
    Ok(parts)
}

/// `new`, given to a temporary table that holds `rows`, checked as Postgres checks it: no NULL in a key's column (23502), and no value
/// of its key or of a UNIQUE that another row has, within `new` too (23505, by its name). Of several such rows it tells the first.
fn checked(name: &str, meta: &TableMeta, once: &[(String, &[String])], rows: &[Part], new: &Part) -> Result<()> {
    let table = || crate::text::join(TEMP, name);
    let columns = |names: &[String]| crate::rules::keys::columns_of(&new.rows, names);
    for (k, _) in meta.key.iter().zip(columns(&meta.key)?).filter(|(_, c)| c.null_count() > 0) {
        let e = crate::codes::coded("23502", format!("null value in column \"{k}\" of relation \"{name}\" violates not-null constraint"));
        return Err(crate::codes::About::column(&table(), k).on(e));
    }
    for (at, (called, names)) in once.iter().enumerate() {
        let violated = |value| Err(crate::rules::keys::violated(&table(), called, names, value));
        // (a row of `new`, and another whose value has its hash)
        let mut pairs: Vec<(i64, &Part, i64)> = new.held[at].windows(2).filter(|w| w[0].0 == w[1].0).map(|w| (w[1].1, new, w[0].1)).collect();
        for p in rows {
            meets(&new.held[at], &p.held[at], |id, other| pairs.push((id, p, other)));
        }
        pairs.sort_by_key(|p| p.0);
        for (id, p, other) in &pairs {
            let (i, j) = (new.row(*id), p.row(*other));
            if crate::rules::keys::same(&new.rows, i, &p.rows, j, names)? {
                return violated(crate::rules::keys::shown(&columns(names)?, i));
            }
        }
        if !pairs.is_empty() {
            // (two values of one hash, once in many billions: every row is looked at)
            let all = datafusion::arrow::compute::concat_batches(new.rows.schema_ref(), rows.iter().chain([new]).map(|p| &p.rows))?;
            if let Some(value) = crate::rules::keys::twice(&all, names, &[])? {
                return violated(value);
            }
        }
    }
    Ok(())
}

/// Tells `both` of each row of `a` and row of `b` that share a hash. The fewer are looked for among the more, each from where the one
/// before was found, in steps that double: one row among a million takes some twenty looks.
fn meets(a: &[(u64, i64)], b: &[(u64, i64)], mut both: impl FnMut(i64, i64)) {
    let turned = a.len() > b.len();
    let (few, many) = if turned { (b, a) } else { (a, b) };
    let mut at = 0;
    for &(hash, id) in few {
        let mut step = 1;
        while many.get(at + step).is_some_and(|m| m.0 < hash) {
            step *= 2;
        }
        at += many[at..many.len().min(at + step + 1)].partition_point(|m| m.0 < hash);
        for &(_, other) in many[at..].iter().take_while(|m| m.0 == hash) {
            if turned { both(other, id) } else { both(id, other) }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The session `s` of the node `at`, for a request's task-local.
    fn named(at: &Arc<Sessions>, s: &str) -> Option<Named> { Some(Named::new(s.into(), at.clone())) }

    /// Two nodes in one process keep their sessions apart: a session of one name made at one is not the other's, its
    /// changes are counted there alone, and ending it at one leaves the other's.
    #[tokio::test]
    async fn two_nodes_keep_their_sessions_apart() {
        let (a, b) = (Arc::new(Sessions::default()), Arc::new(Sessions::default()));
        let s = "ann~two-nodes";
        a.with(s, true, |x| Ok(x.settings.insert("search_path".into(), "a".into()))).unwrap();
        assert!(a.holds(s) && !b.holds(s), "made at a alone");
        assert_eq!((a.version(Some(s)), b.version(Some(s))), (1, 0), "its change is a's");
        b.with(s, false, |x| Ok(x.settings.insert("search_path".into(), "b".into()))).unwrap();
        let seen = |at: &Arc<Sessions>| SESSION.sync_scope(named(at, s), || peek(s, |x| x.settings.get("search_path").cloned()));
        assert_eq!((seen(&a), seen(&b)), (Some("a".into()), Some("b".into())), "each scope reads its own node's");
        assert!(a.end(s) && !a.holds(s) && b.holds(s), "ending it at a leaves b's");
    }

    #[test]
    fn a_temporary_function_is_the_sessions_and_called_by_its_name() {
        let s = "unit-temp-routines";
        let at = Arc::new(Sessions::default());
        let r = crate::routines::of_macro(&None, &ast::MacroDefinition::Expr(crate::expander::parse_expr("41 + 1").unwrap()));
        at.all.lock().unwrap().entry(s.to_string()).or_default().routines.insert("answer".to_string(), r);
        SESSION.sync_scope(named(&at, s), || {
            assert_eq!(called("SELECT answer() AS a").as_deref(), Some("answer"));
            assert_eq!(called("SELECT ANSWER ( ) FROM t").as_deref(), Some("answer"), "any case, spaced");
            assert_eq!(called("SELECT answer FROM t"), None, "a column of the name isn't a call");
            assert_eq!(called("SELECT s.answer(), the_answer(), answers() FROM t"), None, "nor another schema's, nor another name");
            assert_eq!(routine_names(), ["answer"]);
            assert!(routines(Arc::new(HashMap::new())).contains_key("answer"), "over the lake's");
        });
        assert_eq!(SESSION.sync_scope(named(&at, "unit-temp-other"), || called("SELECT answer()")), None, "another session has none");
        at.all.lock().unwrap().remove(s);
    }

    #[test]
    fn a_temporary_table_keeps_its_types_for_its_writes_and_its_shape() {
        // (the session's state is set directly: `with` starts the reaper, which needs a runtime a plain test doesn't have)
        let s = "unit-temp-types";
        let at = Arc::new(Sessions::default());
        let meta = { let mut entry = TableMeta::made(crate::store::Made { columns: vec![("u".into(), "Utf8".into()), ("v".into(), "Utf8".into()), ("n".into(), "Int64".into())], sql_types: std::collections::BTreeMap::from([("u".to_string(), "uuid".to_string()), ("v".to_string(), "varchar(3)".to_string())]), ..Default::default() }); entry.ids = true; entry };
        let table = Table { rules: Arc::new(meta.to_rules().unwrap()), meta: Arc::new(meta), rows: vec![], on_commit: None, next: 1, version: 0, indexes: vec![] };
        at.all.lock().unwrap().entry(s.to_string()).or_default().tables.insert("tt".to_string(), table);
        SESSION.sync_scope(named(&at, s), || {
            assert_eq!(columns_of("tt"), Some(vec![("u".to_string(), Some("uuid".to_string())), ("v".to_string(), Some("varchar(3)".to_string())), ("n".to_string(), None)]));
            assert_eq!(columns_of("other"), None, "a name with no temporary table of the session's is left to the lake");
            assert_eq!(made("tt"), Some(("table", "CREATE TEMPORARY TABLE tt (\n  u uuid,\n  v varchar(3),\n  n bigint\n)".to_string())), "SHOW CREATE gives each column's own type");
        });
        at.all.lock().unwrap().remove(s);
    }

    /// The tests' host: CHECKs planned in the node's base session, and no DEFAULT to fill.
    struct Checks;

    impl crate::rules::Host for Checks {
        fn base(&self) -> &datafusion::prelude::SessionContext { crate::defaults::base() }
        async fn values(&self, _: &str, _: usize, _: &DataType) -> Result<ArrayRef> { anyhow::bail!("no DEFAULT in these tests") }
    }

    /// Rows of two Int32 columns, `a` and `c`, as a write gives them.
    fn ac_batch(a: Vec<Option<i32>>, c: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("a", DataType::Int32, true),
            datafusion::arrow::datatypes::Field::new("c", DataType::Int32, true),
        ]));
        let columns: Vec<ArrayRef> = vec![Arc::new(datafusion::arrow::array::Int32Array::from(a)), Arc::new(datafusion::arrow::array::Int32Array::from(c))];
        RecordBatch::try_new(schema, columns).unwrap()
    }

    #[tokio::test]
    async fn a_temporary_table_refuses_what_its_not_null_and_checks_refuse() {
        // (its writes are shaped as a lake table's are: `rules::shape` checks each batch before `apply` puts it in place)
        let s = "unit-temp-checks";
        let at = Arc::new(Sessions::default());
        let meta = { let mut entry = TableMeta::made(crate::store::Made { columns: vec![("a".into(), "Int32".into()), ("c".into(), "Int32".into())], not_null: vec!["a".into()], ..Default::default() }); entry.checks = vec![("tt_c_check".into(), "c > 0".into())]; entry.ids = true; entry };
        let rules = Arc::new(meta.to_rules().unwrap());
        at.all.lock().unwrap().entry(s.to_string()).or_default().tables.insert("tt".to_string(), Table { rules: rules.clone(), meta: Arc::new(meta), rows: vec![], on_commit: None, next: 1, version: 0, indexes: vec![] });
        let null_a = crate::rules::shape(&rules, "tt", crate::rules::Rows::Whole(ac_batch(vec![None], vec![1])), crate::rules::How::Change, &Checks).await.err().expect("a NULL in NOT NULL");
        assert!(format!("{null_a:#}").contains("tt.a is NOT NULL"), "{null_a:#}");
        let bad_c = crate::rules::shape(&rules, "tt", crate::rules::Rows::Whole(ac_batch(vec![Some(1)], vec![-5])), crate::rules::How::Change, &Checks).await.err().expect("a CHECK");
        assert!(format!("{bad_c:#}").contains("violates check constraint \"tt_c_check\""), "{bad_c:#}");
        let good = crate::rules::shape(&rules, "tt", crate::rules::Rows::Whole(ac_batch(vec![Some(1), Some(2)], vec![5, 6])), crate::rules::How::Change, &Checks).await.unwrap();
        SESSION.sync_scope(named(&at, s), || apply(s, "tt", Ids::default(), vec![good])).unwrap();
        let kept: usize = at.all.lock().unwrap()[s].tables["tt"].rows.iter().map(|p| p.rows.num_rows()).sum();
        assert_eq!(kept, 2, "the refused writes left nothing; the good rows are there");
        at.all.lock().unwrap().remove(s);
    }

    #[tokio::test]
    async fn rows_shaped_for_another_definition_are_checked_again() {
        // (rows shaped for a definition the table no longer has are checked again, as the log checks its rows: R9)
        let s = "unit-temp-redefined";
        let at = Arc::new(Sessions::default());
        let meta = { let mut entry = TableMeta::made(crate::store::Made { columns: vec![("a".into(), "Int32".into()), ("c".into(), "Int32".into())], not_null: vec!["a".into()], ..Default::default() }); entry.checks = vec![("tt_c_check".into(), "c > 0".into())]; entry.ids = true; entry };
        let mut loose = meta.clone();
        loose.checks.clear();
        let shaped = crate::rules::shape(&Arc::new(loose.to_rules().unwrap()), "tt", crate::rules::Rows::Whole(ac_batch(vec![Some(1)], vec![-5])), crate::rules::How::Change, &Checks).await.unwrap();
        at.all.lock().unwrap().entry(s.to_string()).or_default().tables.insert("tt".to_string(), Table { rules: Arc::new(meta.to_rules().unwrap()), meta: Arc::new(meta), rows: vec![], on_commit: None, next: 1, version: 0, indexes: vec![] });
        let refused = SESSION.sync_scope(named(&at, s), || apply(s, "tt", Ids::default(), vec![shaped])).unwrap_err();
        assert!(format!("{refused:#}").contains("violates check constraint \"tt_c_check\""), "{refused:#}");
        let kept: usize = at.all.lock().unwrap()[s].tables["tt"].rows.iter().map(|p| p.rows.num_rows()).sum();
        assert_eq!(kept, 0, "nothing is kept");
        at.all.lock().unwrap().remove(s);
    }

    /// The sessions `at` holds, by name, sorted.
    fn held_names(at: &Arc<Sessions>) -> Vec<String> {
        let mut names: Vec<String> = at.all.lock().unwrap().keys().cloned().collect();
        names.sort();
        names
    }

    /// Only a session a client names goes idle: a Postgres connection's and a script's last as they do, and one answering its
    /// client isn't idle, its idle time starting as its answer ends (`txn::Talking`). (The default idle time: the environment is
    /// the process's, never set here.)
    #[cfg(feature = "doors")]
    #[tokio::test(start_paused = true)]
    async fn only_a_session_a_client_names_goes_idle() {
        let at = Arc::new(Sessions::default());
        let used_now = || Session { used: Some(Instant::now()), ..Default::default() };
        for s in ["pg-1", "ann#script-1", "a~b#script-1", "a#b~quiet", "ann~busy"] {
            at.all.lock().unwrap().insert(s.to_string(), used_now());
        }
        let mark = crate::txn::talking(Some(Named::new("ann~busy".into(), at.clone())));
        tokio::time::advance(idle() + Duration::from_secs(1)).await;
        at.all.lock().unwrap().insert("ann~fresh".into(), used_now());
        assert!(!at.end_idle(), "the others stay");
        assert_eq!(held_names(&at), ["ann#script-1", "ann~busy", "ann~fresh", "a~b#script-1", "pg-1"], "only the idle one a client names went");
        drop(mark);
        assert!(!at.end_idle(), "still some");
        assert_eq!(held_names(&at), ["ann#script-1", "ann~busy", "ann~fresh", "a~b#script-1", "pg-1"], "its idle time starts as its answer ends");
    }

    /// A script's own session is the script's: a setting it made is gone as the script is dropped, its caller gone included.
    #[tokio::test]
    async fn a_scripts_session_ends_with_it() {
        let at = Arc::new(Sessions::default());
        let script = Owned(Named::new(of_script("ann"), at.clone()));
        let s = script.named().name;
        at.with(&s, true, |x| Ok(x.settings.insert("search_path".into(), "s".into()))).unwrap();
        assert!(at.kept(&s), "made, with its setting");
        drop(script);
        assert!(!at.kept(&s), "ended with the script");
    }

    /// A Postgres connection's session ends with it, a panic in what serves it included: it never goes idle (`idles`), so
    /// nothing else would end it. As its door serves one: `pg::Door::serve_one`.
    #[tokio::test]
    async fn a_connections_session_ends_with_it_through_a_panic() {
        let at = Arc::new(Sessions::default());
        for panics in [false, true] {
            at.with("pg-1", true, |x| Ok(x.settings.insert("search_path".into(), "s".into()))).unwrap();
            let owned = Owned(Named::new("pg-1".into(), at.clone()));
            let served = async move { assert!(!panics, "a message its decoder panics on") };
            let ended = tokio::spawn(futures::FutureExt::map(served, move |()| drop(owned))).await;
            assert_eq!((ended.is_err(), at.kept("pg-1")), (panics, false), "ended with its connection");
        }
    }

    /// A request marks its session used as it asks whether it is kept (`of`), so its idle time doesn't end it before its
    /// statement runs; one that isn't kept isn't made.
    #[tokio::test(start_paused = true)]
    async fn a_look_at_a_session_keeps_it() {
        let at = Arc::new(Sessions::default());
        assert!(!at.touch("ann~s") && !at.kept("ann~s"), "not made by a look");
        at.with("ann~s", false, |_| Ok(())).unwrap();
        tokio::time::advance(idle() + Duration::from_secs(1)).await;
        assert!(at.touch("ann~s"));
        assert!(!at.end_idle() && at.kept("ann~s"), "used now: kept");
    }
}

