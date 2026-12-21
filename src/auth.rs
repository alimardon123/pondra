//! Who is asking, and may they. The three tokens (`--read-token`, `--write-token`,
//! `--admin-token`; give every node the same): reading needs any of them; writing rows a write or
//! admin token; changing tables, views and tasks, and the nodes' own calls to each other, the admin
//! token. Over HTTP a token goes in `Authorization: Bearer …`; over Postgres the user name picks the
//! role (`reader`, `writer`, `admin`) and the password is its token. Users and roles
//! (`users.rs`) sign in with a password, a token or a session, and may do what they are granted.
//! With no tokens set and no user who signs in, everyone may do everything (a lake behind your own
//! network, as before).
//!
//! Every door (HTTP, Postgres, Kafka, Flight) works out a `Principal` and runs the request inside
//! `WHO.scope(…)`, so one check (`rights::may`, the query's tables in `query.rs`) sees it.
use anyhow::{bail, ensure, Result};
/// What a principal may reach, as a door passes it along (step 13-10's gate: a door names it here, not in `rights`).
pub use crate::rights::Scope;

/// Who a request is: a name, the most it may do (`role`), and what it may see (`scope`: for a user who isn't a
/// superuser, what it is granted; whole: everything its role allows).
#[derive(Clone)]
pub struct Principal {
    pub name: String,
    pub role: Role,
    pub scope: crate::rights::Scope,
    pub door: &'static str,                  // (which door it came in by, and from where: the audit log's)
    pub from: Option<std::net::SocketAddr>,
    /// The client's own name, as it says it: Postgres's `application_name`, MCP's `initialize.clientInfo`, HTTP's
    /// `User-Agent`, Flight's header. None where its door doesn't tell it (none does yet: the sign-in's room for it, so
    /// `pondra.history` can name which client sent a statement after the redesign).
    #[allow(dead_code)] // (read once history keeps it)
    pub client_name: Option<std::sync::Arc<str>>,
    pub operator: bool, // (whoever runs the nodes: one of their tokens, their key, the program that started this one; `users::across`)
    /// The lake's rights version it was made at (`Catalog::rights_version`; 0: not made from the lake's records, as a
    /// token's). A session makes it again once the version moved (`stale`).
    pub epoch: u64,
    /// When its credential ends (ms since the epoch): a user's token's expiry, a session's, an identity provider's token's.
    pub until: Option<u64>,
    /// Asked at a door that reads only (MCP's query tool, a Flight ticket: `reading`), so nothing it runs moves a
    /// sequence, wherever the call is: in its text, a view's query or a macro's (`seq::may_move`).
    pub reads: bool,
    /// The identity provider whose token signed it in, and the roles that token claimed (`users::of_token`, ADR-074): what
    /// a session handed back for it names (`users::session_for`: Flight's handshake), so the token isn't checked twice.
    /// None: signed in any other way, a session a provider's sign-in made included.
    #[cfg_attr(not(feature = "doors"), allow(dead_code))] // (read only by a door's handshake)
    pub provider: Option<(String, Vec<String>)>,
}

impl Principal {
    /// Its role over everything, as anyone on a node nothing locks (or nobody).
    pub fn of(role: Role) -> Principal {
        let name = match role {
            Role::Admin => "admin",
            Role::Write => "writer",
            Role::Read => "reader",
            Role::None => "",
        };
        // (nobody signed in sees nothing: whole is a role's that is something, `rights::Scope`)
        let scope = match role {
            Role::None => crate::rights::Scope::nothing(),
            _ => crate::rights::Scope::everything(),
        };
        Principal { name: name.into(), role, scope, door: "node", from: None, client_name: None, operator: false, epoch: 0, until: None, reads: false, provider: None }.asking()
    }

    /// The same, its scope told whom it is for (`rights::Scope::asked_by`): its name, whether its role is admin, and
    /// whether it runs the nodes. Planning asks the session's scope that (`pondra.history`'s rows, `pondra.audit`:
    /// `Scope::superuser`), never the task. `of` (and so `node`), `at` (a door's sign-in) and `users::principal_with` make
    /// it so; whatever changes a principal's name, role or operator after asks again (`token`, `apply::admin_for`'s raised
    /// admin), or its scope stays its old asker's.
    pub fn asking(mut self) -> Principal {
        self.scope = self.scope.asked_by(&self);
        self
    }

    /// Asked at a door that reads only (`auth::reading`): marked `reads`, and its scope told so, since planning reads the scope
    /// (`Scope::reads_only_door`), not the task's caller.
    pub fn reading(self) -> Principal { Principal { reads: true, ..self }.asking() }

    /// The node's own work's (`as_node`: what no request asked for, a task's tick, a view's refresh, the history's
    /// writer): an admin's, over everything, but not whoever runs the nodes (`operator`). Whoever made the task or the
    /// view may be anyone, so another database that signs in on its own opens nothing to it (`users::across`; 11-10
    /// audit H1). With a token's and a superuser's sign-in, the only whole scope.
    pub fn node() -> Principal { Principal::of(Role::Admin) }

    /// The one place a principal becomes a `By` (W1): its name, the door it came in by, and the statement running here
    /// (`history::statement_id`: its row's id in `pondra.history`; none outside one, as a row door's rows). The node's own
    /// work and the program's (door "node") are "pondra", as `current_user` says it, so a task's rows don't read as a person
    /// named admin.
    pub fn author(&self) -> crate::log::By {
        let user = user_named(&self.name, self.door);
        crate::log::By { user, door: self.door.to_string(), statement: crate::history::statement_id() }
    }

    /// An admin token's rights, or a superuser's: an admin whose scope is whole.
    pub fn superuser(&self) -> bool { self.role == Role::Admin && self.scope.whole() }

    /// The user whose rights its work has where it goes on elsewhere (a change sent to the leader, `calls::AS_USER`):
    /// its name, unless its scope is whole (the node's own, a token's), which needs none.
    pub fn as_user(&self) -> Option<String> { (!self.scope.whole()).then(|| self.name.clone()) }

    /// Must a session that holds it make it again before its next statement? Who may do what changed since it was made
    /// (a REVOKE, a DROP USER, a new password, a token revoked: `Catalog::rights_version`), or its credential ended.
    /// Never an operator's (a token of the node's own, or the program that started it): the catalog's rights don't move
    /// its, so it has nothing to sign in again to (Kafka's fetch answered it nothing, on and on, once they moved).
    pub fn stale(&self, lake: &crate::store::Lake) -> bool {
        !self.operator && (self.epoch != lake.cat.rights_version() || self.until.is_some_and(|u| u <= crate::log::now_ms()))
    }

    /// Who this is now, for a session or stream that outlives a change of who may do what: every door asks it before its
    /// next piece of work (Flight's DoPut at each batch, a stream as the rights move or its credential ends: `rights::follow_until`,
    /// Postgres at each statement, Kafka at each request; 11-09 audit M6). None while it is current (`stale`, a version compare) or never ends (the operator).
    /// Else whoever `sign_in` signs in now, the door's own way, at this one's door and address, with the rights version
    /// read before it was asked, so a change meanwhile is seen next time; or why it signs in no more, kept in the audit
    /// log (a user's: nothing signed in, nothing kept), and worded to it by `signed_out`.
    pub async fn again<F: std::future::Future<Output = std::result::Result<Principal, String>>>(&self, app: &crate::app::App, sign_in: impl FnOnce() -> F) -> Option<std::result::Result<Principal, String>> {
        if !self.stale(&app.lake) {
            return None;
        }
        let epoch = app.lake.cat.rights_version(); // (before it is asked, as at sign-in)
        Some(match sign_in().await.and_then(|p| self.still(p)) {
            Ok(p) => Ok(Principal { epoch: p.epoch.max(epoch), ..p.at(self.door, self.from) }),
            Err(why) => {
                if !self.name.is_empty() {
                    crate::audit::refused(app, &self.name, self.door, self.from, "sign in again", &why).await;
                }
                Err(why)
            }
        })
    }

    /// Signed in again, it is whom it was, at every door (`again`): a session never takes another principal's rights, as a
    /// credential that now signs in someone else would give it (a new user of a first identity provider's name, `sso`;
    /// 11-22 audit H1 at Postgres, 11-28 M2 at the rest).
    fn still(&self, now: Principal) -> std::result::Result<Principal, String> {
        match now.name == self.name {
            true => Ok(now),
            false => Err(format!("it now signs in {} where it signed in {}", now.name, self.name)),
        }
    }

    /// `again`'s refusal, as every door words it (SQLSTATE 28000).
    pub fn signed_out(&self, why: &str) -> String { format!("user \"{}\" is signed out: {why}", self.name) }

    /// A token's (one of the nodes', or their key), or the program's that started the node: its
    /// role over everything, this lake's and the lakes attached to it.
    pub fn token(role: Role) -> Principal { Principal { operator: true, ..Principal::of(role) }.asking() }

    /// The same, as come in by `door` from `from`: as signed in there, so its scope asks as it (`asking`).
    pub fn at(mut self, door: &'static str, from: Option<std::net::SocketAddr>) -> Principal {
        (self.door, self.from) = (door, from);
        self.asking()
    }
}

tokio::task_local! {
    /// The principal of the request being served.
    pub static WHO: Principal;
}

/// `f` as the node's own work (`Principal::node`): with no principal set, `rights::may` decides what it asks as an admin
/// token's, and `rights::scope` is whole. Work with neither is refused and sees nothing, so work a request starts and loses
/// its caller (spawned without `carried`) gets no rights. Each loop of the node's says so where it starts: a spawned task
/// keeps no task-local (`tools/scope_check.py` counts them).
pub fn as_node<F: std::future::Future>(f: F) -> impl std::future::Future<Output = F::Output> { crate::spawns::as_node(f) }

/// Is this the node's own work (`as_node`)?
pub fn node_work() -> bool { crate::spawns::node_work() }

/// Who `name`, come in by `door`, is as `current_user` says it and a write's author is stamped (`Principal::author`,
/// `Scope::user`): the name, or `pondra` for the node's own work and the program's (door "node") and for no one, so a
/// task's rows and its `current_user` don't read as a person named admin.
pub fn user_named(name: &str, door: &str) -> String { if door == "node" || name.is_empty() { "pondra".into() } else { name.into() } }

/// The principal of the request being served (None: no door set one: this process's own work).
pub fn current() -> Option<Principal> { WHO.try_with(|p| p.clone()).ok() }

/// Who is asking, as `current_user` says it: the principal's name, or `pondra` where no one signed in (an open node, the
/// process's own work), as the Postgres port says it.
pub fn name() -> String { current().map(|p| p.name).filter(|n| !n.is_empty()).unwrap_or_else(|| "pondra".into()) }

/// Who the request being served is, as one string: an answer kept for it is read back only by the
/// same (`pages.rs`). No principal is this process's own work, which keeps and reads its own.
pub fn holder() -> String { current().map_or_else(|| "node".to_string(), |p| format!("{}|{:?}|{}", p.name, p.role, p.operator)) }

/// `f` as the request that makes it, for work it starts and doesn't wait for (`pondra.start`): the
/// same user (its grants) and session. A spawned task keeps no task-local, and with no principal a
/// started procedure ran with its role's every right, past the user's grants.
pub fn carried<F: std::future::Future>(f: F) -> impl std::future::Future<Output = F::Output> { caller().wrap(f) }

/// The request being served, as work it starts and doesn't wait for carries it (`spawns::Tasks::spawn_as`): its
/// principal, whether it is the node's own work, and its session, as [`carried`] keeps them.
pub struct Carried {
    who: Option<Principal>,
    node: bool,
    session: Option<crate::temp::Named>,
    reads: Option<std::sync::Arc<std::sync::Mutex<crate::query::Reads>>>, // the run's recorder, where a run is made (`query::reading`)
}

/// The caller now, to carry into work it starts ([`Carried`]).
pub fn caller() -> Carried { Carried { who: current(), node: node_work(), session: crate::temp::here(), reads: crate::query::READS.try_with(std::sync::Arc::clone).ok() } }

impl Carried {
    /// `f` as this caller: its principal (or the node's own work), its session and its run's recorder. (not an `async` fn: one that awaits the future it is given holds it twice, `spawns::leaving`)
    fn wrap<F: std::future::Future>(self, f: F) -> impl std::future::Future<Output = F::Output> {
        use futures::future::Either;
        let f = crate::query::with_reads(self.reads, crate::temp::SESSION.scope(self.session, f));
        match self.who {
            Some(p) => Either::Left(WHO.scope(p, f)),
            None if self.node => Either::Right(Either::Left(as_node(f))),
            None => Either::Right(Either::Right(f)),
        }
    }
}

impl crate::spawns::Carry for Carried {
    fn carry<F: std::future::Future + Send + 'static>(self, f: F) -> impl std::future::Future<Output = F::Output> + Send + 'static
    where
        F::Output: Send,
    {
        self.wrap(f)
    }
}

/// A door's connection, as a task it starts (`spawns::Tasks::spawn_as`): no principal of its own, since each request
/// on it sets the one it signed in as (`WHO`), and work outside one sees nothing.
#[derive(Clone, Copy)]
pub struct Door;

impl crate::spawns::Carry for Door {
    fn carry<F: std::future::Future + Send + 'static>(self, f: F) -> impl std::future::Future<Output = F::Output> + Send + 'static
    where
        F::Output: Send,
    {
        f
    }
}

/// `f` as asked at a door that reads only (MCP's query tool, a Flight ticket): its caller marked `reads`, so nothing it
/// runs moves a sequence, wherever the call is (11-09 audit H1: the door's own look at the text finds no `nextval` a
/// view's query or a macro holds). Work it hands on keeps the mark, as it keeps its caller (`carried`).
pub async fn reading<F: std::future::Future>(f: F) -> F::Output {
    match current() {
        Some(p) => WHO.scope(p.reading(), f).await,
        None => f.await, // (no caller: nothing moves a sequence anyway, `seq::may_move`, but the node's own work, which no door asks)
    }
}

/// Is the request being served from whoever runs the nodes (`Principal::token`)? (None: work no
/// door started, a task's included, is not: whoever made the task may be anyone.)
pub fn operator() -> bool { current().is_some_and(|p| p.operator) }

/// Does node `node` take tokens? (Then nothing it serves is open, attached lakes included.)
pub fn tokens_on(node: &crate::node_state::NodeState) -> bool { node.tokens.load(std::sync::atomic::Ordering::Relaxed) }

pub use crate::calls::AS_USER;


/// Whether a request a node with no sign-in would answer as anyone may be answered. Programs send no
/// `Origin` or `Sec-Fetch-Site`, and the node's own console sends its own origin; a browser sends
/// what the page it runs is. So a page from anywhere else can't use a node on the user's machine
/// through the user's browser (CSRF), nor can a page that pointed its own name at this machine (DNS
/// rebinding: asked from this machine by a name that isn't this machine's). A link followed from
/// elsewhere still opens the console: a page is shown in the user's tab, never to the page that
/// linked it, and no GET changes anything. `own` is the node's address (`--advertise`). Some(why):
/// refuse.
#[cfg(feature = "doors")]
pub fn cross_site(h: &axum::http::HeaderMap, method: &axum::http::Method, from: Option<std::net::SocketAddr>, own: &str) -> Option<String> {
    let header = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::to_ascii_lowercase);
    let host = header("host").unwrap_or_default();
    let away = "a page from another site may not use this node through your browser: open the node's own console, or give the node a token (--admin-token)";
    // (a page from an origin the operator named, `origins.rs`, is from another site by that choice: the two checks
    // that refuse other sites skip it, and the DNS check below still runs. `listed` reads only the names, never `*`)
    if header("origin").is_some_and(|o| crate::origins::listed(&o)) {
        return rebinding(&host, from, own);
    }
    let navigated = (method == axum::http::Method::GET || method == axum::http::Method::HEAD) && header("sec-fetch-mode").is_some_and(|m| m == "navigate");
    if !navigated && header("sec-fetch-site").is_some_and(|s| s != "same-origin" && s != "none") {
        return Some(away.into());
    }
    // (an origin's default port is left out, a Host's may not be)
    let bare = |a: &str| a.trim_end_matches(":80").trim_end_matches(":443").to_string();
    if let Some(origin) = header("origin").filter(|_| !navigated) {
        if origin.split_once("://").is_none_or(|(_, o)| bare(o) != bare(&host)) {
            return Some(away.into());
        }
    }
    rebinding(&host, from, own)
}

/// A request from this machine by a name that isn't this machine's: a page may have pointed its name here (DNS
/// rebinding). An address, `localhost` or this machine's own name is fine.
#[cfg(feature = "doors")]
fn rebinding(host: &str, from: Option<std::net::SocketAddr>, own: &str) -> Option<String> {
    let name = host.rsplit_once(':').filter(|(_, p)| p.parse::<u16>().is_ok()).map_or(host, |(n, _)| n);
    let name = name.trim_start_matches('[').trim_end_matches(']');
    let ours = name.is_empty()
        || name.parse::<std::net::IpAddr>().is_ok()
        || name == "localhost"
        || name.ends_with(".localhost")
        || own.rsplit_once(':').is_some_and(|(o, _)| o.eq_ignore_ascii_case(name))
        || crate::machine::process().name().is_some_and(|m| m.eq_ignore_ascii_case(name) || m.split('.').next().is_some_and(|short| short.eq_ignore_ascii_case(name)));
    if from.is_some_and(|f| f.ip().is_loopback()) && !ours {
        return Some(format!("asked from this machine as {name}, which isn't this machine's name: a page may have pointed its name here (DNS rebinding). Use http://127.0.0.1 or http://localhost, or give the node a token (--admin-token)"));
    }
    None
}

/// The lake's own records: what was done and by whom, which no writer but the nodes may add to.
const RECORDS: [&str; 4] = ["pondra$audit", "pondra$history", "pondra$runs", crate::records::MONITORS];

/// What the nodes' own write routes (`/cluster/commit`, `/cluster/files`) take from a caller that
/// isn't an admin (a `pondra sql` writer on another machine, with a write token): rows into tables
/// that are there, and no more. A user writes with SQL, where its grants are checked. A write token
/// never moves a sequence or a branch's row ids, and never names an object the lake would one day
/// delete as its own: a segment outside `log/`, a file outside its table's folder; nor adds to the
/// lake's own records.
pub fn flush_from_writer(f: &crate::log::Flush) -> Result<()> {
    if !writer()? {
        return Ok(());
    }
    // (a reserve past one is a branch's REFRESH skipping the numbers its base took: the leader's own, never a writer's)
    ensure!(f.sequence.is_none() && f.blocks == 0 && f.reserve <= 1, "moving a sequence or a branch's row ids or commit numbers needs an admin");
    if let Some(p) = f.parts.iter().find(|p| RECORDS.contains(&p.table.as_str())) {
        bail!("{} is written by Pondra alone", p.table);
    }
    let seg = f.path.strip_prefix("log/").and_then(|n| n.strip_suffix(".seg"));
    ensure!(f.path.is_empty() || seg.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')), "a flush's rows are in a segment of the log (log/<id>.seg), not {}", f.path);
    Ok(())
}

/// The same for a bulk INSERT's files: into a table that is there (`folder`: its folder under `data/`), each in that folder,
/// and never the lake's own records.
pub fn files_from_writer(table: &str, folder: Option<&str>, files: &[String]) -> Result<()> {
    if !writer()? {
        return Ok(());
    }
    ensure!(!RECORDS.contains(&table), "{table} is written by Pondra alone"); // (as a flush's rows are)
    let Some(folder) = folder else { bail!("making a table needs an admin") };
    let home = format!("data/{folder}/");
    ensure!(files.iter().all(|f| f.starts_with(&home) && !f.split('/').any(|part| part == ".." || part == ".")), "a table's files are in its folder ({home})");
    Ok(())
}

/// A caller's slug: the one folder of its own a joined page stages its rows in, `stage/<slug>/` (`page_creates`). The user
/// name in hex, one-to-one and safe in any key. None for a principal with no name of its own (a token, an open node).
pub fn slug(p: &Principal) -> Option<String> { (!p.operator && !p.name.is_empty()).then(|| crate::text::hex(p.name.as_bytes())) }

/// An object a joined page may make in the lake (through its node's `/store`, once: `served::lake_files_only`): a file of its
/// own staged rows, `stage/<slug>/<job>/<n>.parquet`, where `<slug>` is the caller's own (`slug`: another's is refused, and a
/// caller with none stages nothing), `<job>` is `[A-Za-z0-9-]{1,64}` and `<n>` is at most six digits. The node's INSERT reads
/// those files and then deletes them (`writer::insert_staged`).
pub fn page_creates(key: &str) -> bool {
    let Some(me) = current().and_then(|p| slug(&p)) else { return false };
    let mut parts = key.split('/');
    let (Some("stage"), Some(who), Some(job), Some(file), None) = (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) else { return false };
    let n = file.strip_suffix(".parquet").unwrap_or_default();
    who == me && staged_job(job) && (1..=6).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit())
}

/// A job name a staged INSERT takes: letters, digits and hyphens, 64 at most (it is a folder's name in `stage/`).
pub fn staged_job(job: &str) -> bool { !job.is_empty() && job.len() <= 64 && job.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') }

/// Is the request being served a writer's that isn't an admin (refused if it is a user's)?
fn writer() -> Result<bool> {
    let Some(p) = current().filter(|p| p.role < Role::Admin) else { return Ok(false) };
    ensure!(p.scope.whole(), "a user's rows go in through SQL (POST /sql, the Postgres port), where its grants are checked: this route is the nodes' own");
    Ok(true)
}

#[derive(Clone, Copy, PartialEq, PartialOrd, Debug)]
pub enum Role {
    None,
    Read,
    Write,
    Admin,
}

#[derive(Clone, Default)]
pub struct Auth {
    read: Option<String>,
    write: Option<String>,
    admin: Option<String>,
    /// Does the node listen beyond this machine (`--addr`, `--pg`, `--kafka` or `--flight`)? Then it is
    /// never open, tokens or not (`App::open`).
    network: bool,
    /// The key of the program that started the node for itself (the shell, `local()`, the project commands:
    /// `PONDRA_OWNER_KEY`), if one did. Then it is never open either: only that program (its key), a token
    /// or a user signs in, and the key is the admin's password at the doors that take one (Postgres's
    /// `admin`, while no admin token is set).
    owner: Option<String>,
}

impl Auth {
    pub fn new(read: Option<String>, write: Option<String>, admin: Option<String>) -> Auth {
        Auth { read, write, admin, network: false, owner: None }
    }

    /// The three tokens as the environment gives them (`PONDRA_READ_TOKEN`, `PONDRA_WRITE_TOKEN`, `PONDRA_ADMIN_TOKEN`): what
    /// a library's node and a guest take.
    pub fn from_env() -> Auth {
        Auth::new(crate::env::get("PONDRA_READ_TOKEN"), crate::env::get("PONDRA_WRITE_TOKEN"), crate::env::get("PONDRA_ADMIN_TOKEN"))
    }

    pub fn on(&self) -> bool { self.read.is_some() || self.write.is_some() || self.admin.is_some() }

    /// This node listens beyond this machine (`network`).
    pub fn on_network(self, network: bool) -> Auth { Auth { network, ..self } }

    pub fn network(&self) -> bool { self.network }

    /// Is an admin token set? Then the nodes call each other with it, and the nodes' key counts for nothing.
    pub fn admin_set(&self) -> bool { self.admin.is_some() }

    /// This node was started by a program for itself, which signs its requests with this key (`owner`).
    pub fn owned_by(self, owner: Option<String>) -> Auth { Auth { owner, ..self } }

    pub fn owned(&self) -> bool { self.owner.is_some() }

    /// The key of the program that started this node (`owned_by`), if one did: what the node's own calls are signed with.
    pub fn owner_key(&self) -> Option<&str> { self.owner.as_deref() }

    /// Is `key` the key of the program that started this node (`owned_by`)? Compared in constant time.
    pub fn is_owner(&self, key: &str) -> bool {
        self.owner.as_ref().is_some_and(|k| crate::crypto::same(k.as_bytes(), key.as_bytes()))
    }

    /// The role a bearer token grants. (A procedure's lent token is its node's: the doors check it with their lake, `lent`.)
    pub fn role(&self, token: Option<&str>) -> Role {
        match self.on() {
            false => Role::Admin,
            true => token.map_or(Role::None, |t| self.token_role(t)),
        }
    }

    /// The role one of the three tokens (or the program's key: an admin's) grants, compared in constant time, or None.
    pub fn token_role(&self, token: &str) -> Role {
        let is = |t: &Option<String>| t.as_ref().is_some_and(|t| crate::crypto::same(t.as_bytes(), token.as_bytes()));
        match () {
            _ if is(&self.admin) || is(&self.owner) => Role::Admin,
            _ if is(&self.write) => Role::Write,
            _ if is(&self.read) => Role::Read,
            _ => Role::None,
        }
    }

    /// A lent token's principal (at `home`): its procedure's caller's.
    pub fn lent_principal(&self, home: &crate::store::Lake, token: &str) -> Option<Principal> { lent_entry(home, Some(token), |l| l.who.clone()) }

    /// The token a Postgres user name stands for (the password it must send).
    pub fn token_for(&self, user: &str) -> Option<String> {
        match user {
            "admin" => self.admin.clone().or_else(|| self.owner.clone()),
            "writer" => self.write.clone(),
            _ => self.read.clone(),
        }
    }

    /// The role of a Postgres user who got past the password check.
    pub fn role_of_user(&self, user: &str) -> Role { self.role(self.token_for(user).as_deref()) }

    /// What an HTTP route needs (writes in `POST /sql` are checked by `rights::may_write`).
    pub fn needed(path: &str, method: &str) -> Role {
        let first = path.trim_start_matches('/').split('/').next().unwrap_or_default();
        match first {
            "files" if method == "GET" => Role::Read, // (objects next to the tables: files.rs)
            "files" if runs_as_code(path) => Role::Admin, // (code a node runs: an admin stores it, invariant 85)
            "files" => Role::Write,
            "" | "console" => Role::None, // (the console's page and files: they hold no data, and ask for a token)
            "stats" | "healthz" | "ready" => Role::None, // (health checks: load balancers and the tests poll them)
            "login" | "whoami" | "sso" | ".well-known" => Role::None, // (signing in, and where to: ADR-074; and who one is)
            "secrets" => Role::None, // (a procedure's lent token only: `server::secret`)
            // (a table's scan planned, a page of its plan, a request to its files signed: reads, each asking the table's own
            // rights, so a reader's engine reads through them; a POST to a table itself, named `plan` or not, is its commit)
            "v1" if method == "POST" && matches!(path.trim_start_matches('/').split('/').collect::<Vec<_>>()[..], ["v1", "namespaces", _, "tables", _, "plan" | "tasks" | "sign"]) => Role::Read,
            "v1" if method == "POST" || method == "DELETE" => Role::Write, // (another engine's append: ADR-028; its tables made, dropped and renamed: ADR-029, as the SQL's rights say)
            "sql" | "lookup" | "watch" | "live" | "sessions" | "mcp" | "v1" | "metrics" | "routines" | "objects" | "kinds" | "plan" | "apply" | "test" | "status" | "capture" | "export" => Role::Read, // (MCP writes are checked by `allows`; v1: the Iceberg REST catalog; an apply, not its plan, needs an admin: `apply::ask`)
            "append" | "insert" => Role::Write,
            "cluster" if path.starts_with("/cluster/files") || path.starts_with("/cluster/commit") => Role::Write, // (writers on other machines)
            "cluster" if path.starts_with("/cluster/leader") => Role::None,
            _ => Role::Admin,
        }
    }

    /// The nodes' own routes (`/cluster/*`) a user's sign-in may reach, a superuser's too (`server::guard`): a branch's pin
    /// (`ddl` lets nothing else of a user's through), the leader's probe, where the node's Kafka door is (the console
    /// asks), and what a page that joined the cluster follows: the commit stream and the catalog, which answer a user only
    /// the keys `objects::readable` allows (`peers::feed`, `peers::kv`), and where a superuser's joined page sends its own
    /// statements' lines (`peers::records`, `page_records`). The others carry the lake's keys or write what only the nodes write.
    pub fn users_reach(path: &str) -> bool { matches!(path, "/cluster/ddl" | "/cluster/leader" | "/cluster/kafka" | "/cluster/log" | "/cluster/kv" | "/cluster/records") }
}

/// Does a request's path name code a node runs? Decided on the name the door stores it under, so the path is
/// percent-decoded as the door decodes it (`/files/a/job.p%79` is `job.py`).
fn runs_as_code(path: &str) -> bool { py_name(&percent_encoding::percent_decode_str(path).decode_utf8_lossy()) }

/// The `.py` test on a name (`files::put` asks it of the name the store keeps): any case, and no trailing `/`, dot or
/// space, which the store drops and Windows drops.
pub(crate) fn py_name(name: &str) -> bool { name.trim_end_matches(['/', '.', ' ']).to_ascii_lowercase().ends_with(".py") }

/// A token lent to a Python procedure for its calls back to the node (`routines::python`): the
/// rights of whoever called it (and whether it may read files on this machine), until it ends;
/// and the secrets it has read (`pondra.secret`), kept out of what it says. It is held by the
/// node's sessions it was lent at (a `Weak`: gone with them, and good nowhere else).
pub struct Lease(pub String, Option<std::sync::Weak<crate::temp::Sessions>>);

pub(crate) struct Lent {
    role: Role,
    who: Principal, // (its caller: whose rights it has)
    files: bool,
    secrets: Vec<String>,
    session: Option<String>, // (its caller's temporary tables are its own too: `temp.rs`)
    vars: crate::vars::Lent, // (its run's variables and given values: `db.vars` is `$name`)
    applying: bool,          // (called by an apply's statement: `protect::applying`)
}

/// A table as the catalog names it (`t` for `public.t`, `s.t`; another lake's `l.s.t` stays).
pub fn catalog_name(t: &str) -> String {
    match t.split('.').collect::<Vec<_>>()[..] {
        [s, t] if s == crate::text::PUBLIC => t.to_string(),
        _ => t.to_string(),
    }
}

/// Lends a token to a procedure's code, at `home`'s node (its sessions' leases: `temp::Sessions::leases`). Nothing is lent
/// where there are no sessions: the Lease's token is then good nowhere.
pub fn lend(home: &crate::store::Lake, by: Option<&Principal>, role: Role, files: bool) -> Lease {
    let token = format!("lease-{}", uuid::Uuid::new_v4().simple());
    // (`by`: the call's sign-in, as its caller hands it, never the task's: 12-21 audit M4)
    let who = by.filter(|p| p.role >= role).cloned().unwrap_or_else(|| Principal::of(role));
    let applying = crate::protect::applying(); // (an apply's migration calling it: its calls back may change a project's objects, until the call ends)
    let at = crate::temp::sessions(home);
    if let Some(at) = &at {
        at.leases.lock().unwrap().insert(token.clone(), Lent { role, who, files, secrets: vec![], session: crate::temp::current(), vars: crate::vars::lend(), applying });
    }
    Lease(token, at.as_ref().map(std::sync::Arc::downgrade))
}

/// The lent token's entry at `home`'s node, read by `f` (None: not lent there, or no token).
fn lent_entry<R>(home: &crate::store::Lake, token: Option<&str>, f: impl FnOnce(&Lent) -> R) -> Option<R> {
    let at = crate::temp::sessions(home)?;
    let all = at.leases.lock().unwrap();
    let l = all.get(token?)?;
    Some(f(l))
}

/// What a lent token allows, while its procedure runs (at `home`).
pub fn lent(home: &crate::store::Lake, token: Option<&str>) -> Option<(Role, bool)> { lent_entry(home, token, |l| (l.role, l.files)) }

/// Whether a lent token's procedure runs inside an apply (`protect::applying`): its requests are the apply's.
pub fn lent_applying(home: &crate::store::Lake, token: Option<&str>) -> bool { lent_entry(home, token, |l| l.applying).unwrap_or(false) }

/// The session of the caller a lent token's procedure runs for.
pub fn lent_session(home: &crate::store::Lake, token: Option<&str>) -> Option<String> { lent_entry(home, token, |l| l.session.clone()).flatten() }

/// The variables of the run a lent token's code runs in (`vars::within`).
pub fn lent_vars(home: &crate::store::Lake, token: Option<&str>) -> Option<crate::vars::Lent> { lent_entry(home, token, |l| l.vars.clone()) }

/// A secret's values, read by a lent token's procedure: kept, to be blanked out of its notices,
/// its error and the run log. False: not a lent token (only a procedure's code reads a secret).
pub fn revealed(home: &crate::store::Lake, token: Option<&str>, values: impl IntoIterator<Item = String>) -> bool {
    let Some(at) = crate::temp::sessions(home) else { return false };
    let mut all = at.leases.lock().unwrap();
    let Some(l) = token.and_then(|t| all.get_mut(t)) else { return false };
    l.secrets.extend(values.into_iter().filter(|v| v.len() >= 4)); // (a port number or `true` isn't worth hiding, and would blank out too much)
    true
}

/// A secret's values (`CREATE SECRET`: `ext::reveal`, its settings and its `type` and `scope`) for the code of the Python
/// procedure whose lent `token` asks (`pondra.secret(name)`), as `scope` sees it, and for nothing else: refused (42501)
/// unless `token` is lent to a procedure while it runs. From then on its values are kept out of what that procedure says
/// (`revealed`). HTTP's `GET /secrets/{name}`.
#[cfg(feature = "doors")]
pub async fn lent_secret(home: &crate::store::Lake, token: Option<&str>, name: &str, scope: &Scope) -> Result<std::collections::BTreeMap<String, String>> {
    if lent(home, token).is_none() {
        return Err(crate::codes::coded("42501", "only a procedure's code reads a secret: pondra.secret(name), in a Python procedure"));
    }
    let values = crate::ext::reveal(home, &name.to_lowercase(), scope).await?;
    revealed(home, token, values.iter().filter(|(k, _)| *k != "type" && *k != "scope").map(|(_, v)| v.clone()));
    Ok(values)
}

impl Lease {
    /// `text` with every secret this procedure read replaced by `***`.
    pub fn redact(&self, text: &str) -> String {
        let Some(at) = self.1.as_ref().and_then(std::sync::Weak::upgrade) else { return text.to_string() };
        let all = at.leases.lock().unwrap();
        let Some(l) = all.get(&self.0) else { return text.to_string() };
        let mut out = text.replace(&self.0, "***"); // (its token too)
        for s in &l.secrets {
            out = out.replace(s.as_str(), "***");
        }
        out
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(at) = self.1.as_ref().and_then(std::sync::Weak::upgrade) {
            at.leases.lock().unwrap().remove(&self.0);
        }
    }
}

/// Failed sign-ins per address and user name (S30, invariant 381): ten in a minute, and that pair is
/// refused at once (the right password too) until its minute has fewer. Per pair, not per address: behind
/// one proxy or load balancer, ten wrong passwords from anyone would lock everyone out. A bearer token
/// isn't counted: it is random, so guessing one isn't the risk.
const TRIES: usize = 10;
const MINUTE: std::time::Duration = std::time::Duration::from_secs(60);
const PAIRS: usize = 10_000; // (the pairs held at once: when full, the one whose newest failure is oldest goes)

// (a node's own: two nodes in one process count apart, ADR-061 §3)
#[derive(Default)]
pub struct Guesses {
    failures: std::sync::Mutex<std::collections::HashMap<(std::net::IpAddr, String), std::collections::VecDeque<crate::clock::Instant>>>,
}

impl crate::lake_state::LakeState for Guesses {
    const NAME: &'static str = "guesses";
    const ABOUT: &'static str = "the failed sign-ins of each address and user name in the last minute: a node's own, counted at its home lake (ADR-061 §3)";
    fn make() -> Self { Guesses::default() }
}

/// Seconds to wait before this address may try this user name again, when it has had ten failures in
/// the last minute (None: it may try). A door that can't tell the address counts under 0.0.0.0. Each node
/// counts its own, so a cluster of N nodes allows N times the guesses until 1.1 (redesign step 11's shared state).
pub fn guessing(lake: &crate::store::Lake, addr: Option<std::net::IpAddr>, user: &str) -> Option<u64> {
    lake.state::<Guesses>().ok()?.guessing_at(addr, user, crate::clock::Instant::now())
}

/// A failed sign-in of this address and user name, now.
pub fn guessed(lake: &crate::store::Lake, addr: Option<std::net::IpAddr>, user: &str) {
    if let Ok(g) = lake.state::<Guesses>() {
        g.guessed_at(addr, user, crate::clock::Instant::now());
    }
}

/// What a sign-in refused for its failures is told, with how long to wait (`guessing`), at every door.
pub fn guessing_says(user: &str, wait: u64) -> String { format!("too many failed sign-ins for {user} from this address: wait {wait} s") }

impl Guesses {
    fn key(addr: Option<std::net::IpAddr>, user: &str) -> (std::net::IpAddr, String) {
        (addr.unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)), user.to_string())
    }

    fn guessing_at(&self, addr: Option<std::net::IpAddr>, user: &str, now: crate::clock::Instant) -> Option<u64> {
        let key = Self::key(addr, user);
        let mut all = self.failures.lock().unwrap();
        let times = all.get_mut(&key)?;
        while times.front().is_some_and(|t| now.duration_since(*t) >= MINUTE) {
            times.pop_front();
        }
        let n = times.len();
        if n < TRIES {
            if n == 0 {
                all.remove(&key);
            }
            return None;
        }
        // (the pair has fewer than ten again once its (n - 9)th failure, the one `TRIES` back from the
        // newest, is a minute old)
        let until = times[n - TRIES];
        let left = MINUTE.saturating_sub(now.duration_since(until));
        Some(left.as_secs_f64().ceil().max(1.0) as u64)
    }

    fn guessed_at(&self, addr: Option<std::net::IpAddr>, user: &str, now: crate::clock::Instant) {
        let key = Self::key(addr, user);
        let mut all = self.failures.lock().unwrap();
        if !all.contains_key(&key) && all.len() >= PAIRS {
            // (full: the pair whose newest failure is oldest goes; a scan, and only when full)
            let oldest = all.iter().min_by_key(|(_, times)| times.back().copied()).map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                all.remove(&k);
            }
        }
        let times = all.entry(key).or_default();
        while times.front().is_some_and(|t| now.duration_since(*t) >= MINUTE) {
            times.pop_front();
        }
        times.push_back(now);
    }
}

/// A credential as a client sent it, read alike at every door (redesign step 7, piece 1): an `Authorization` header (HTTP,
/// MCP, Iceberg REST, Delta Sharing, Flight) and Kafka's SASL PLAIN. It decides no rights: a door asks `users` and `Auth`
/// whom it signs in. (Postgres's password message and SCRAM's are read by pgwire and `pg.rs` still: step 10.) Its `Debug`
/// shows no secret.
#[derive(Clone, PartialEq, Eq)]
pub enum Credential {
    /// A bearer token: a node's token, a user's (`pt_`), a session (`ps_`), a provider's JWT, a key, a lent token.
    Token(String),
    /// A name and a password (which may itself be a token, under any name).
    Password { user: String, password: String },
    /// A Bearer or Basic header that can't be read, and why: refused at every door with `Credential::MALFORMED`, never
    /// taken for no credential.
    Malformed(&'static str),
    /// None sent, or a scheme Pondra doesn't read.
    None,
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Credential::Token(_) => f.write_str("Token(…)"),
            Credential::Password { user, .. } => f.debug_struct("Password").field("user", user).finish_non_exhaustive(),
            Credential::Malformed(why) => f.debug_tuple("Malformed").field(why).finish(),
            Credential::None => f.write_str("None"),
        }
    }
}

impl Credential {
    /// What every door answers a credential it can't read, before why.
    pub const MALFORMED: &'static str = "the credential can't be read";

    /// An `Authorization` header's value: `Bearer <token>` or `Basic <base64 of name:password>`. The scheme in any case
    /// (RFC 9110 §11.1), the spaces around its value taken off, Basic's base64 with its padding or without (as ADBC
    /// sends it), the name ended at the first `:`.
    pub fn of_header(value: Option<&str>) -> Credential {
        let Some((scheme, rest)) = value.map(str::trim).and_then(|v| v.split_once(' ')) else {
            return match value.map(str::trim) {
                Some(v) if v.eq_ignore_ascii_case("bearer") => Credential::Malformed("a Bearer header with no token"),
                Some(v) if v.eq_ignore_ascii_case("basic") => Credential::Malformed("a Basic header with no name and password"),
                _ => Credential::None,
            };
        };
        let rest = rest.trim();
        if scheme.eq_ignore_ascii_case("bearer") {
            return match rest {
                "" => Credential::Malformed("a Bearer header with no token"),
                t => Credential::Token(t.to_string()),
            };
        }
        if !scheme.eq_ignore_ascii_case("basic") {
            return Credential::None;
        }
        use base64::Engine;
        let lenient = base64::engine::GeneralPurpose::new(&base64::alphabet::STANDARD, base64::engine::GeneralPurposeConfig::new().with_decode_padding_mode(base64::engine::DecodePaddingMode::Indifferent));
        let Ok(bytes) = lenient.decode(rest) else { return Credential::Malformed("a Basic header's value isn't base64") };
        let Ok(text) = String::from_utf8(bytes) else { return Credential::Malformed("a Basic header's name and password aren't UTF-8") };
        match text.split_once(':') {
            Some((user, password)) => Credential::Password { user: user.to_string(), password: password.to_string() },
            None => Credential::Malformed("a Basic header with no ':' between the name and the password"),
        }
    }

    /// A request's `Authorization` header (`of_header`); one that isn't text can't be read.
    pub fn of_headers(headers: &http::HeaderMap) -> Credential {
        match headers.get(http::header::AUTHORIZATION).map(|v| v.to_str()) {
            None => Credential::None,
            Some(Ok(v)) => Credential::of_header(Some(v)),
            Some(Err(_)) => Credential::Malformed("an Authorization header that isn't text"),
        }
    }

    /// Kafka's SASL PLAIN message (RFC 4616): `authzid NUL name NUL password`.
    pub fn of_sasl_plain(message: &[u8]) -> Credential {
        let parts: Vec<&[u8]> = message.split(|b| *b == 0).collect();
        let [_, user, password] = parts[..] else { return Credential::Malformed("a SASL PLAIN message that isn't authzid, name and password") };
        match (std::str::from_utf8(user), std::str::from_utf8(password)) {
            (Ok(user), Ok(password)) => Credential::Password { user: user.to_string(), password: password.to_string() },
            _ => Credential::Malformed("a SASL PLAIN name and password that aren't UTF-8"),
        }
    }

    /// The token, if it is one.
    pub fn token(&self) -> Option<&str> {
        match self {
            Credential::Token(t) => Some(t),
            _ => None,
        }
    }

    /// The name a password came with (who tried, for the audit and the guess count).
    pub fn user(&self) -> Option<&str> {
        match self {
            Credential::Password { user, .. } => Some(user),
            _ => None,
        }
    }

    /// What a door answers it when it can't be read (`MALFORMED`, and why).
    pub fn malformed(&self) -> Option<String> {
        match self {
            Credential::Malformed(why) => Some(format!("{}: {why}", Credential::MALFORMED)),
            _ => None,
        }
    }
}

/// OAUTHBEARER's first message (RFC 7628, from Kafka's clients and psql 18): `n,,` then
/// `\x01auth=Bearer <token>\x01\x01`, its token. None: not that message, or one with no `auth` (psql 18 asks with
/// `auth=` empty first, to be told where the provider is).
#[cfg(feature = "doors")]
pub fn bearer(message: &[u8]) -> Option<String> {
    let value = sasl_pair(message, "auth")?;
    Credential::of_header(Some(value)).token().map(String::from) // (as an Authorization header is read)
}

/// The value of `key=` in an RFC 7628 first message (`n,`/`y,` first, then `\x01`-separated `key=value` pairs, UTF-8):
/// `bearer` reads `auth` this way, and a database server reads OAUTHBEARER's `database` extension (Kafka's
/// `extension_database`, librdkafka's `sasl.oauthbearer.extensions`). The key must match exactly. An empty value is Some("").
#[cfg(feature = "doors")]
pub fn sasl_pair<'a>(message: &'a [u8], key: &str) -> Option<&'a str> {
    if !(message.starts_with(b"n,") || message.starts_with(b"y,")) {
        return None;
    }
    let text = std::str::from_utf8(message).ok()?;
    text.split('\x01').find_map(|kv| kv.strip_prefix(key)?.strip_prefix('='))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[cfg(feature = "doors")]
    fn bearers() {
        // (RFC 7628's first message: Kafka's clients and psql 18; psql's first asks with `auth=` empty)
        assert_eq!(bearer(b"n,,\x01auth=Bearer eyJ.a.b\x01\x01").as_deref(), Some("eyJ.a.b"));
        assert_eq!(bearer(b"n,a=ana,\x01host=h\x01auth=bearer t\x01\x01").as_deref(), Some("t"));
        assert_eq!(bearer(b"n,,\x01auth=\x01\x01"), None);
        assert_eq!(bearer(b"\0ana\0secret"), None); // (PLAIN's)
        assert_eq!(bearer(b"n,,\x01auth=Basic YQ==\x01\x01"), None);
    }

    #[test]
    #[cfg(feature = "doors")]
    fn sasl_pairs() {
        assert_eq!(sasl_pair(b"n,,\x01auth=x\x01database=Sales\x01\x01", "database"), Some("Sales"));
        assert_eq!(sasl_pair(b"n,,\x01databases=x\x01\x01", "database"), None); // (the key matches exactly)
        assert_eq!(sasl_pair(b"n,,\x01database=\x01\x01", "database"), Some(""));
        assert_eq!(sasl_pair(b"n,,\x01auth=x\x01\x01", "database"), None);
        assert_eq!(sasl_pair(b"\0ana\0database=x", "database"), None); // (PLAIN's: not an RFC 7628 message)
    }

    use std::net::{IpAddr, Ipv4Addr};
    use std::time::Duration;
    use crate::clock::Instant;

    /// Signed in again, a session is whom it was at every door: a credential that now signs in another principal ends it.
    #[test]
    fn signed_in_again_it_is_whom_it_was() {
        let ann = Principal { name: "ann".into(), ..Principal::of(Role::Read) };
        let again = Principal { name: "ann".into(), ..Principal::of(Role::Write) };
        assert_eq!(ann.still(again).map(|p| p.role), Ok(Role::Write), "its own rights, as they are now");
        let bob = Principal { name: "bob".into(), ..Principal::of(Role::Admin) };
        assert_eq!(ann.still(bob).map(|p| p.name), Err("it now signs in bob where it signed in ann".to_string()));
    }

    #[test]
    fn a_credential_is_read_alike_at_every_door() {
        use Credential::*;
        let pw = |u: &str, p: &str| Password { user: u.into(), password: p.into() };
        let b64 = |s: &str| {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD.encode(s)
        };
        let cases: Vec<(String, Credential)> = vec![
            ("Bearer pt_abc".into(), Token("pt_abc".into())),
            ("bearer pt_abc".into(), Token("pt_abc".into())), // (the scheme in any case)
            ("BEARER   pt_abc  ".into(), Token("pt_abc".into())),
            (format!("Basic {}", b64("ann:secret")), pw("ann", "secret")),
            (format!("basic {}", b64("ann:secret").trim_end_matches('=')), pw("ann", "secret")), // (no padding: ADBC)
            (format!("Basic {}", b64("ann:a:b")), pw("ann", "a:b")), // (the name ends at the first ':')
            (format!("Basic {}", b64(":tok")), pw("", "tok")),
            ("Bearer".into(), Malformed("a Bearer header with no token")),
            ("Bearer   ".into(), Malformed("a Bearer header with no token")),
            ("Basic".into(), Malformed("a Basic header with no name and password")),
            ("Basic %%%".into(), Malformed("a Basic header's value isn't base64")),
            (format!("Basic {}", b64("ann")), Malformed("a Basic header with no ':' between the name and the password")),
            ("Digest x=1".into(), None),
            ("Token abc".into(), None),
            ("".into(), None),
        ];
        for (header, want) in cases {
            assert_eq!(Credential::of_header(Some(&header)), want, "{header:?}");
        }
        assert_eq!(Credential::of_header(Option::None), None);
        // (one name and password, as each door's wire carries it, is one credential)
        let http = Credential::of_header(Some(&format!("Basic {}", b64("ann:pässword")))); // (HTTP and Flight Basic)
        let kafka = Credential::of_sasl_plain(b"\0ann\0p\xc3\xa4ssword");
        let pg = pw("ann", "pässword"); // (Postgres's password message is the password; the name is the startup's)
        assert_eq!((&http, &kafka), (&pg, &pg));
        assert_eq!(Credential::of_sasl_plain(b"ann\0secret"), Malformed("a SASL PLAIN message that isn't authzid, name and password"));
        assert_eq!(Credential::of_sasl_plain(b"\0ann\0\xff"), Malformed("a SASL PLAIN name and password that aren't UTF-8"));
        assert_eq!(Malformed("x").malformed().as_deref(), Some("the credential can't be read: x"));
        // (a header that isn't text, as Flight's gRPC metadata can carry it too, is refused, not taken for none)
        let mut headers = http::HeaderMap::new();
        headers.insert(http::header::AUTHORIZATION, http::HeaderValue::from_bytes(b"Bearer \xff").unwrap());
        assert_eq!(Credential::of_headers(&headers), Malformed("an Authorization header that isn't text"));
        // (its Debug, in a log or a panic, shows no secret, 11-07 audit L5)
        let shown = format!("{:?} {:?}", pw("ann", "s3cret"), Credential::Token("pt_s3cret".into()));
        assert!(!shown.contains("s3cret") && shown.contains("ann"), "{shown}");
    }

    fn ip(last: u8) -> Option<IpAddr> { Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))) }

    /// A write token's flush and files are checked (`writer`): a segment of the log only, a table's files in its folder, the
    /// lake's own records never. With no sign-in (the nodes' own), neither is checked, as before.
    #[test]
    fn a_writers_flush_and_files_are_checked_and_the_nodes_own_are_not() {
        use crate::log::{Flush, Part};
        let flush = |path: &str, table: Option<&str>| Flush {
            path: path.into(),
            parts: table.map(|t| Part { table: t.into(), off: 0, len: 0, rows: 0, src: None, placed: None, rules: None }).into_iter().collect(),
            ..Default::default()
        };
        let mine = ["data/orders/a.parquet".to_string()];
        let other = ["data/hr/a.parquet".to_string()];
        futures::executor::block_on(WHO.scope(Principal::of(Role::Write), async {
            assert!(flush_from_writer(&flush("log/a1.seg", None)).is_ok());
            assert!(flush_from_writer(&flush("data/t/x.seg", None)).is_err(), "a segment outside the log");
            assert!(flush_from_writer(&flush("", Some("pondra$audit"))).is_err(), "the lake's records");
            assert!(flush_from_writer(&Flush { reserve: 1, ..Default::default() }).is_ok(), "a bulk INSERT's stamp takes one number");
            assert!(flush_from_writer(&Flush { reserve: 2, ..Default::default() }).is_err(), "more than one is the leader's own");
            assert!(files_from_writer("orders", Some("orders"), &mine).is_ok());
            assert!(files_from_writer("orders", Some("orders"), &other).is_err(), "a file outside the table's folder");
            assert!(files_from_writer("orders", None, &mine).is_err(), "a table that isn't there");
            assert!(files_from_writer("pondra$audit", Some("pondra$audit"), &["data/pondra$audit/a.parquet".to_string()]).is_err(), "the lake's records");
        }));
        assert!(flush_from_writer(&flush("data/t/x.seg", None)).is_ok(), "the nodes' own, with no sign-in: unchanged");
        assert!(files_from_writer("orders", Some("orders"), &other).is_ok(), "the nodes' own, unchanged");
    }

    /// What a joined page stages (`page_creates`): Parquet in its own slug's folder, `stage/<slug>/<job>/<n>.parquet`, for the
    /// user the request is for. Another's slug, a job name outside `[A-Za-z0-9-]{1,64}`, a file number past six digits, any
    /// other key, a token's and a caller with no name are all refused.
    #[test]
    fn a_page_stages_only_its_own_files() {
        let user = |name: &str| Principal { name: name.into(), role: Role::Admin, scope: crate::rights::Scope::everything(), door: "http", from: None, client_name: None, operator: false, epoch: 0, until: None, reads: false, provider: None };
        assert_eq!(slug(&user("ali")).as_deref(), Some("616c69"), "a user's slug is its name in hex");
        assert!(slug(&Principal::token(Role::Admin)).is_none(), "a token has no slug");
        let long = format!("stage/616c69/{}/0.parquet", "j".repeat(65));
        futures::executor::block_on(WHO.scope(user("ali"), async {
            for key in ["stage/616c69/j1/0.parquet", "stage/616c69/auto-3f2a/123456.parquet", "stage/616c69/a-b-C9/7.parquet"] {
                assert!(page_creates(key), "{key}");
            }
            for key in ["stage/626f62/j1/0.parquet", "stage/616c69/j_1/0.parquet", "stage/616c69/j.1/0.parquet", "stage/616c69//0.parquet",
                        "stage/616c69/j1/1234567.parquet", "stage/616c69/j1/.parquet", "stage/616c69/j1/a.csv", "stage/616c69/j1/0.parquet/x",
                        "stage/616c69/j1", "stage/616c69/j1/0.parquet/", "data/orders/3f2a.parquet", "log/0a1b.seg", "stage/616c69/j1/../0.parquet", long.as_str()] {
                assert!(!page_creates(key), "{key}");
            }
        }));
        assert!(!futures::executor::block_on(WHO.scope(user(""), async { page_creates("stage/616c69/j1/0.parquet") })), "a caller with no name stages nothing");
        assert!(!page_creates("stage/616c69/j1/0.parquet"), "no sign-in: nothing is staged");
    }

    #[test]
    fn ten_failures_refuse_the_pair_for_a_minute() {
        let (g, t) = (Guesses::default(), Instant::now());
        for _ in 0..9 {
            g.guessed_at(ip(1), "al", t);
        }
        assert_eq!(g.guessing_at(ip(1), "al", t), None, "nine failures: it may still try");
        g.guessed_at(ip(1), "al", t);
        let wait = g.guessing_at(ip(1), "al", t).expect("ten failures: refused");
        assert!((1..=60).contains(&wait), "the wait is at most a minute, was {wait}");
    }

    #[test]
    fn another_user_or_address_is_free() {
        let (g, t) = (Guesses::default(), Instant::now());
        for _ in 0..10 {
            g.guessed_at(ip(1), "al", t);
        }
        assert_eq!(g.guessing_at(ip(1), "bo", t), None, "another user from the same address");
        assert_eq!(g.guessing_at(ip(2), "al", t), None, "the same user from another address");
    }

    /// Two nodes in one process count their failed sign-ins apart (ADR-061 §3): ten at one lake refuse that address and user
    /// name there, and not at the other.
    #[tokio::test]
    async fn two_lakes_count_failed_sign_ins_apart() -> Result<()> {
        let addr = Some(IpAddr::V4(Ipv4Addr::LOCALHOST));
        let mut lakes = vec![];
        for _ in 0..2 {
            let dir = std::env::temp_dir().join(format!("pondra-two-guesses-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            lakes.push((lake, dir));
        }
        let (a, b) = (&lakes[0].0, &lakes[1].0);
        for _ in 0..TRIES {
            guessed(a, addr, "ann");
        }
        assert!(guessing(a, addr, "ann").is_some(), "ten failures at a: refused there");
        assert!(guessing(b, addr, "ann").is_none(), "b counts apart: free there");
        for (lake, dir) in lakes {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
        }
        Ok(())
    }

    #[tokio::test]
    async fn two_nodes_lend_their_own_tokens() -> Result<()> {
        let mut lakes = vec![];
        for _ in 0..2 {
            let dir = std::env::temp_dir().join(format!("pondra-two-leases-{}", uuid::Uuid::new_v4()));
            let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            lakes.push((lake, dir));
        }
        let (a, b) = (&lakes[0].0, &lakes[1].0);
        let lease = lend(a, None, Role::Read, false);
        let token = lease.0.clone();
        assert!(lent(a, Some(token.as_str())).is_some(), "lent at a");
        assert!(lent(b, Some(token.as_str())).is_none(), "a token is good at its node alone");
        drop(lease);
        assert!(lent(a, Some(token.as_str())).is_none(), "its lease ended: good nowhere");
        for (lake, dir) in lakes {
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
        }
        Ok(())
    }

    #[test]
    fn old_failures_expire() {
        let (g, t) = (Guesses::default(), Instant::now());
        for _ in 0..10 {
            g.guessed_at(ip(1), "al", t);
        }
        assert!(g.guessing_at(ip(1), "al", t + Duration::from_secs(59)).is_some(), "a minute not yet over");
        assert_eq!(g.guessing_at(ip(1), "al", t + Duration::from_secs(61)), None, "a minute over: free again");
    }

    #[test]
    fn a_door_that_cannot_tell_the_address_counts_under_zero() {
        let (g, t) = (Guesses::default(), Instant::now());
        for _ in 0..10 {
            g.guessed_at(None, "al", t);
        }
        assert!(g.guessing_at(None, "al", t).is_some());
        assert!(g.guessing_at(Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED)), "al", t).is_some());
    }

    #[test]
    fn the_pairs_held_are_at_most_ten_thousand() {
        let (g, t) = (Guesses::default(), Instant::now());
        for i in 0..PAIRS + 5 {
            g.guessed_at(ip(1), &format!("u{i}"), t + Duration::from_millis(i as u64));
        }
        let all = g.failures.lock().unwrap();
        assert_eq!(all.len(), PAIRS);
        assert!(!all.contains_key(&Guesses::key(ip(1), "u0")), "the oldest pair went");
    }

    /// A `.py` file is code a node runs whatever its case, its percent-encoding, or the trailing `/` the store drops
    /// (the name it is stored under decides: `runs_as_code`).
    #[test]
    fn a_py_file_is_code_by_the_name_it_is_stored_under() {
        for path in ["/files/a/job.py", "/files/a/job.p%79", "/files/a/job.PY/", "/files/a/job.py%20"] {
            assert!(runs_as_code(path), "{path}");
        }
        assert!(!runs_as_code("/files/a/job.sql"));
    }

    /// `reading` marks its caller (`Principal::reading`, which the scope learns too), and makes no caller of none: nothing a
    /// door that reads only runs moves a sequence, for whoever asks there (11-09 audit H1).
    #[tokio::test]
    async fn reading_marks_its_caller() {
        let admin = Principal::token(Role::Admin).at("test", None);
        assert!(WHO.scope(admin.clone(), reading(async { current().is_some_and(|p| p.reads && p.scope.reads_only_door()) })).await, "reading marks its caller and its scope");
        assert!(reading(async { current().is_none() }).await, "and makes no caller of none");
    }
}
