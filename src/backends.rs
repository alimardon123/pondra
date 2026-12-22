//! The connections to a node's Postgres door (`pg.rs`), in the one registry its doors share (`node::Ports`), as Postgres keeps
//! its backends. Each has a number no other here has: the pid its client is told, that `pg_backend_pid()` says and
//! `pg_stat_activity` lists. A cancel request finds its connection by that number and its key (`cancel`); `pg_cancel_backend`
//! and `pg_terminate_backend` find it by the number, for who may (`signal`). SQL reaches the registry through its node's
//! sessions (`temp::Sessions::backends`). A client takes one of its server's places before it is asked who it is (`Places`).
#![cfg_attr(not(feature = "doors"), allow(dead_code))] // (a page has no such door: nobody is ever in it)
use crate::clock::Instant;
use crate::rights::Scope;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

/// How much of a statement `pg_stat_activity` says, in bytes: Postgres's `track_activity_query_size`, less its last one.
const TEXT: usize = 1023;

#[derive(Default)]
pub struct Backends {
    open: RwLock<Open>,
    pub places: Arc<Places>,
}

#[derive(Default)]
struct Open {
    by_pid: HashMap<i32, Arc<Connection>>,
    last: i32, // (the number given last: 0 before the first)
}

/// How many clients a server's Postgres port serves at once (`max_connections`), and how many it does: a node's, or those of a
/// folder of databases together, since their nodes open the files of one process (`node::Start::clients`).
#[derive(Default)]
pub struct Places {
    most: OnceLock<usize>, // (`PONDRA_MAX_CONNECTIONS`, read as the first client comes)
    taken: AtomicUsize,
}

/// A client's place, from its first message until it is dropped.
pub struct Place(Arc<Places>);

/// How many of the places are kept for superusers (`superuser_reserved_connections`: Postgres's default).
pub const RESERVED: usize = 3;

impl Drop for Place {
    fn drop(&mut self) { self.0.taken.fetch_sub(1, Ordering::Relaxed); }
}

impl Places {
    /// `most` places, whatever the setting says.
    #[cfg(test)]
    pub fn of(most: usize) -> Places { Places { most: most.into(), ..Places::default() } }

    fn most(&self) -> usize { *self.most.get_or_init(|| crate::env::value::<usize>("PONDRA_MAX_CONNECTIONS").max(1)) }

    /// A place for one client more. None: all are taken.
    pub fn take(self: &Arc<Self>) -> Option<Place> {
        let most = self.most();
        self.taken.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n < most).then_some(n + 1)).ok().map(|_| Place(self.clone()))
    }
}

impl Place {
    /// Is it one of those kept for superusers? As Postgres counts them: where fewer than `RESERVED` are left beside it.
    pub fn is_reserved(&self) -> bool {
        let most = self.0.most();
        most.saturating_sub(self.0.taken.load(Ordering::Relaxed)) < RESERVED.min(most - 1)
    }
}

/// One connection, signed in.
pub struct Connection {
    pub pid: i32,
    key: Vec<u8>, // (what a cancel request must bring besides)
    of: Of,
    since: u64, // (µs since the epoch)
    last: Mutex<Option<(Instant, String)>>, // (its last statement: when it began, and its first `TEXT` bytes)
    stop: Box<dyn Fn() + Send + Sync>, // (stops what it runs, as a cancel request does)
    ending: AtomicBool,
    told: tokio::sync::Notify, // (that it is ending)
}

/// Whose a connection is.
pub struct Of {
    pub scope: Scope,        // (whoever signed in: who may stop it, and see what it runs)
    pub user: String,        // (the name its statements run under, as the catalog says it)
    pub from: std::net::SocketAddr,
    pub session: String,     // (its session's name, and its node's sessions)
    pub sessions: Weak<crate::temp::Sessions>,
}

/// What `pg_stat_activity` says of a connection.
pub struct Activity {
    pub pid: i32,
    pub user: String,
    pub database: Option<String>, // (None: the node's own lake)
    pub application: String,
    pub seen: Option<Seen>, // (what only a superuser and its own user see)
}

pub struct Seen {
    pub from: std::net::SocketAddr,
    pub since: i64, // (each time in µs since the epoch)
    pub state: &'static str,
    pub changed: Option<i64>, // (None where nothing noted it: as a session out of a transaction went idle)
    pub query: Option<(i64, String)>,
}

/// Holds a connection's place in the registry, until it is dropped.
pub struct Held(Arc<Backends>, i32);

impl Drop for Held {
    fn drop(&mut self) { self.0.open.write().unwrap().by_pid.remove(&self.1); }
}

impl Backends {
    /// A registry whose clients take `places`.
    pub fn among(places: Arc<Places>) -> Backends { Backends { places, ..Backends::default() } }

    /// A connection signed in: it is given its number. They go up from a random one, so a number is seldom another node's
    /// too, where a client's next connection may come.
    pub fn open(self: &Arc<Self>, of: Of, key: Vec<u8>, stop: impl Fn() + Send + Sync + 'static) -> (Arc<Connection>, Held) {
        let mut open = self.open.write().unwrap();
        loop {
            open.last = match open.last {
                0 => (uuid::Uuid::new_v4().as_u128() as i32 & i32::MAX).max(1),
                last => last.checked_add(1).unwrap_or(1),
            };
            if !open.by_pid.contains_key(&open.last) {
                break;
            }
        }
        let pid = open.last;
        let it = Arc::new(Connection { pid, key, of, since: crate::clock::wall_us(), last: Default::default(), stop: Box::new(stop), ending: Default::default(), told: Default::default() });
        open.by_pid.insert(pid, it.clone());
        (it, Held(self.clone(), pid))
    }

    fn numbered(&self, pid: i32) -> Option<Arc<Connection>> { self.open.read().unwrap().by_pid.get(&pid).cloned() }

    /// A cancel request: stops what connection `pid` runs, where `key` is its own. Whether it is one of these.
    pub fn cancel(&self, pid: i32, key: &[u8]) -> bool { self.numbered(pid).filter(|c| c.key == key).inspect(|c| (c.stop)()).is_some() }

    /// `pg_cancel_backend(pid)`, or, `ends`, `pg_terminate_backend(pid)`, which whoever `scope` is for asks: false, with
    /// Postgres's warning, where no connection has the number. Another user's is a superuser's to stop (42501).
    pub fn signal(&self, scope: &Scope, pid: i64, ends: bool) -> anyhow::Result<bool> {
        let Some(it) = i32::try_from(pid).ok().and_then(|pid| self.numbered(pid)) else {
            crate::routines::heard(crate::answer::Notice::warning(format!("PID {pid} is not a PostgreSQL backend process")));
            return Ok(false);
        };
        if !it.is_open_to(scope) {
            let what = if ends { "terminate process" } else { "cancel query" };
            return Err(crate::codes::coded("42501", format!("permission denied to {what}: only a superuser, or the user whose connection it is, may")));
        }
        if ends {
            it.ending.store(true, Ordering::Release);
            it.told.notify_one();
        }
        (it.stop)();
        Ok(true)
    }

    /// The number of the connection whose session `session` is.
    pub fn of_session(&self, session: &str) -> Option<i32> { self.open.read().unwrap().by_pid.values().find(|c| c.of.session == session).map(|c| c.pid) }

    /// Each connection as `pg_stat_activity` lists it for `scope`, by number, its session's database worked out by
    /// `database`, which runs in that session.
    pub fn activity(&self, scope: &Scope, database: impl Fn(&Scope) -> Option<String>) -> Vec<Activity> {
        let mut all: Vec<Arc<Connection>> = self.open.read().unwrap().by_pid.values().cloned().collect();
        all.sort_by_key(|c| c.pid);
        all.iter().map(|c| c.activity(scope, &database)).collect()
    }
}

impl Connection {
    /// It runs `sql` from `at` on. (Its text is copied into the last one's place: a statement allocates nothing here.)
    pub fn runs(&self, at: Instant, sql: &str) {
        let mut last = self.last.lock().unwrap();
        let (began, text) = last.get_or_insert_with(|| (at, String::new()));
        *began = at;
        text.clear();
        text.push_str(&sql[..sql.floor_char_boundary(TEXT)]);
    }

    /// Was it told to end (`pg_terminate_backend`)? One load, asked before each of its client's messages.
    pub fn is_ending(&self) -> bool { self.ending.load(Ordering::Acquire) }

    /// Until it is told to end.
    pub async fn ended(&self) { self.told.notified().await }

    /// May whoever `scope` is for stop it, and see what it runs? A superuser, or its own user.
    fn is_open_to(&self, scope: &Scope) -> bool { scope.superuser() || scope.asker().is_some_and(|a| self.of.scope.asker() == Some(a)) }

    fn activity(&self, scope: &Scope, database: &impl Fn(&Scope) -> Option<String>) -> Activity {
        let (of, sessions) = (&self.of, self.of.sessions.upgrade());
        let application = sessions.as_ref().and_then(|at| crate::set::shown_by(at, &of.session, "application_name")).unwrap_or_default();
        let named = sessions.clone().map(|at| crate::temp::Named { name: of.session.clone(), at });
        let database = crate::temp::SESSION.sync_scope(named, || database(&of.scope));
        let seen = self.is_open_to(scope).then(|| {
            let wall = |at: Instant| crate::clock::wall_us() as i64 - at.elapsed().as_micros() as i64;
            let query = self.last.lock().unwrap().clone().map(|(at, text)| (wall(at), crate::audit::redacted(&text, crate::audit::class(&text))));
            let (state, since) = sessions.map_or(("idle", None), |at| crate::txn::state_of(&at, &of.session));
            let changed = since.map(wall).or_else(|| query.as_ref().map(|q| q.0).filter(|_| state == "active"));
            Seen { from: of.from, since: self.since as i64, state, changed, query }
        });
        Activity { pid: self.pid, user: of.user.clone(), database, application, seen }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Principal, Role};
    use std::sync::atomic::AtomicUsize;

    /// A client more than the places there are has none, until one is let go; the last three are a superuser's, but never all.
    #[test]
    fn places_are_as_many_as_there_are() {
        let places = Arc::new(Places::of(5));
        let mut held: Vec<Place> = vec![];
        for reserved in [false, false, true, true, true] {
            held.push(places.take().unwrap());
            assert_eq!(held.last().unwrap().is_reserved(), reserved, "{} of 5", held.len());
        }
        assert!(places.take().is_none());
        held.pop();
        assert!(places.take().is_some_and(|p| p.is_reserved()));
        for few in 1..4 {
            assert!(!Arc::new(Places::of(few)).take().unwrap().is_reserved(), "the first of {few}");
        }
    }

    /// Stopped by its number, a connection is its own user's and a superuser's; by its number and its key, anyone's who has
    /// both. Another user is refused, and sees whose it is but not what it runs.
    #[test]
    fn a_connection_is_its_users_and_a_superusers_to_stop() {
        let backends = Arc::new(Backends::default());
        let user = |name: &str| Principal { name: name.into(), scope: Scope::nothing(), ..Principal::of(Role::Write) }.asking().scope;
        let (ann, bob, root) = (user("ann"), user("bob"), Principal::of(Role::Admin).scope);
        let stops = Arc::new(AtomicUsize::new(0));
        let open = |scope: &Scope, name: &str| {
            let stops = stops.clone();
            let of = Of { scope: scope.clone(), user: name.into(), from: "10.1.2.3:4567".parse().unwrap(), session: name.into(), sessions: Weak::new() };
            backends.open(of, b"key".to_vec(), move || {
                stops.fetch_add(1, Ordering::Relaxed);
            })
        };
        let ((it, held), (other, _held)) = (open(&ann, "ann"), open(&bob, "bob"));
        assert!(it.pid > 0 && other.pid > 0 && it.pid != other.pid);
        assert_eq!(backends.of_session("bob"), Some(other.pid));

        assert!(!backends.cancel(it.pid, b"another"));
        assert!(backends.cancel(it.pid, b"key"));
        assert!(backends.signal(&ann, it.pid.into(), false).unwrap());
        assert!(backends.signal(&root, it.pid.into(), false).unwrap());
        for ends in [false, true] {
            let refused = backends.signal(&bob, it.pid.into(), ends).unwrap_err();
            assert_eq!(crate::codes::answer(&refused, false).1, "42501");
        }
        assert_eq!((stops.load(Ordering::Relaxed), it.is_ending()), (3, false));
        assert!(backends.signal(&root, it.pid.into(), true).unwrap() && it.is_ending());
        assert!(!backends.signal(&root, i64::from(i32::MAX) + 1, true).unwrap());

        it.runs(Instant::now(), "SELECT 'hers'");
        it.runs(Instant::now(), &format!("CREATE USER bob PASSWORD 'pw' {}", "é".repeat(TEXT)));
        let seen = |scope: &Scope| backends.activity(scope, |_| None).into_iter().find(|a| a.pid == it.pid).unwrap();
        for scope in [&ann, &root] {
            let text = seen(scope).seen.unwrap().query.unwrap().1;
            assert!(text.starts_with("CREATE USER bob PASSWORD '***' é") && text.len() <= TEXT + 1, "{text}");
        }
        let a = seen(&bob);
        assert!(a.seen.is_none() && a.user == "ann");
        drop(held);
        assert!(!backends.cancel(it.pid, b"key"), "gone as its connection ends");
    }
}
