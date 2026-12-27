//! The Postgres wire protocol (`--pg 0.0.0.0:5432`): psql, drivers (psycopg, JDBC, Go, Node,
//! SQLAlchemy and pandas) and BI tools talk to any node as they would to Postgres. Queries and
//! writes (CREATE TABLE, INSERT, UPDATE, DELETE) run exactly as `POST /sql` runs them. Results go
//! out as text or binary, whichever the client asks for, a batch at a time; `$1` parameters are
//! bound as literals. `COPY … TO STDOUT` sends a table or a query in text, CSV or binary (what the
//! ADBC Postgres driver reads results with), `COPY … FROM STDIN` loads the same three (psql's
//! `\copy`, psycopg's `cursor.copy`, Npgsql's importer).
//! With tokens set or users made (`users.rs`), a client signs in with SCRAM-SHA-256, as Postgres's
//! own: a user with its password (or one of its tokens), or `reader`, `writer`, `admin` with that
//! role's token. A user with no password sends an identity provider's token as its password, or, when
//! the provider says `POSTGRES 'oauth'`, through OAUTHBEARER, which psql 18 fetches itself (ADR-074).
//! Each statement runs as whoever signed in (`Backend::signed`).
use crate::pg_trace::Place;
use crate::pg_types::{Places, Ty};
use crate::answer::Kind;
use crate::app::App;
use crate::interval_text::Style;
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray};
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{DataType, Date32Type, Field, FieldRef, Fields, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, IntervalMonthDayNanoType, IntervalUnit, Schema, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, CastKind, ExactNumberInfo, Expr, UnaryOperator, Value};
use futures::{stream, Sink, SinkExt};
use pgwire::api::auth::{DefaultServerParameterProvider, ServerParameterProvider, StartupHandler};
use pgwire::api::portal::{Format, Portal, PortalExecutionState};
use pgwire::api::query::ExtendedQueryHandler;
use pgwire::api::results::{CopyEncoder, CopyResponse, DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{ClientInfo, ClientPortalStore, ConnectionHandle, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::copy::{CopyData, CopyDone, CopyOutResponse};
use pgwire::messages::extendedquery::{Bind, BindComplete, Close, CloseComplete, Describe, Execute, Parse, ParseComplete, PortalSuspended, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT};
use pgwire::messages::response::{EmptyQueryResponse, TransactionStatus};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use pgwire::messages::data::{NoData, ParameterDescription, RowDescription};
use std::fmt::Debug;
use std::ops::ControlFlow;
use std::sync::Arc;

mod messages;

/// The registry a door's connections are kept in, by the number and the key a cancel request names (`Door::new`).
pub(crate) type Cancels = Arc<crate::backends::Backends>;

/// A new registry for a node's doors (`node::Ports`).
pub(crate) fn cancels() -> Cancels { Cancels::default() }

/// A new registry for the door of a folder's database, whose clients take `places` with the other databases' (`node::Start`).
pub(crate) fn cancels_among(places: &Arc<crate::backends::Places>) -> Cancels { Arc::new(crate::backends::Backends::among(places.clone())) }

/// Accept Postgres clients on `listener`, with the TLS its host hands it (`Door::new`). The loop ends when the node's door
/// closes: the socket may be its host's (`node::Ports`), and the next start's loop must be the only one taking from it.
pub async fn serve(app: App, listener: tokio::net::TcpListener, tls: Option<tokio_rustls::TlsAcceptor>, listening: crate::net::Listening, cancels: Cancels) -> anyhow::Result<()> {
    let mut closing = Box::pin(app.lake.node.drain.closing()); // (taken before `Door::new` moves `app`)
    let door = Door::new(app, tls, listening, cancels);
    loop {
        tokio::select! {
            biased;
            _ = &mut closing => return Ok(()),
            r = listener.accept() => match r {
                Ok((socket, _)) => door.take(socket),
                // (a client gone before its accept: the next one. The socket outlives the node, so an error ends neither
                // the door nor, with it, the node: out of file handles, a moment, as `tls::Doors::serve` waits)
                Err(e) if matches!(e.kind(), std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::ConnectionReset) => {}
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
            },
        }
    }
}

/// Has the system ask, once `socket` has been quiet for long, whether its client's machine is still there (SO_KEEPALIVE, as Postgres
/// sets it): a connection whose client went without a word ends, and lets go of its transaction's locks. (Set by a second handle,
/// as tokio sets it on no stream: it is the socket's, not a handle's.)
pub(crate) fn keep_alive(socket: &tokio::net::TcpStream) -> std::io::Result<()> {
    #[cfg(unix)]
    let handle = std::os::fd::AsFd::as_fd(socket).try_clone_to_owned()?;
    #[cfg(windows)]
    let handle = std::os::windows::io::AsSocket::as_socket(socket).try_clone_to_owned()?;
    tokio::net::TcpSocket::from_std_stream(handle.into()).set_keepalive(true)
}

/// A node's Postgres door: what each connection to it is handed, whether it came to the node's own port (`serve`) or a
/// host that keeps the node in its process passed it on (a lakes server's database, `dbserver.rs`). Its connections share
/// one registry, where a cancel request finds its connection by its key.
pub struct Door {
    app: App,
    tls: Option<tokio_rustls::TlsAcceptor>, // (sslmode=require: its host's TLS, `tls::pg`)
    listening: crate::net::Listening, // (what a plain connection may carry: `tls::listening`)
    parser: Arc<Parser>,
    pub(crate) cancels: Cancels,
}

impl Door {
    /// How many texts its Parses looked at (`Backend::analysed`).
    #[cfg(test)]
    pub(crate) fn looked(&self) -> usize { self.parser.took.lock().unwrap().len() }

    /// The door, with its host's TLS: the acceptor for `sslmode=require` and the rule a plain connection is taken by. Its
    /// connections are kept in `cancels`, which the node's other doors may share (`Cancels`), and its SQL lists them there.
    pub fn new(app: App, tls: Option<tokio_rustls::TlsAcceptor>, listening: crate::net::Listening, cancels: Cancels) -> Door {
        if let Some(at) = crate::temp::sessions(&app.lake) {
            let _ = at.backends.set(cancels.clone()); // (its lake's first door's: a node's doors share one)
        }
        Door { app, tls, listening, parser: Default::default(), cancels }
    }

    /// A new connection's handlers, and its session: a connection is a session, whose temporary tables end with it
    /// (`temp.rs`). None while the node drains: a new connection goes to another node (`drain.rs`).
    fn handlers(&self, peer: Option<Peer>) -> Option<(Pg, String)> {
        if self.app.lake.node.drain.draining() {
            return None;
        }
        let (app, session) = (&self.app, format!("pg-{}", uuid::Uuid::new_v4().simple()));
        let backend = Arc::new_cyclic(|me| Backend { app: app.clone(), parser: self.parser.clone(), session: session.clone(), who: Default::default(), again: Default::default(), named: Default::default(), copy: Default::default(), rest: Default::default(), idle: Default::default(), me: me.clone(), parsed: Default::default(), forget: Default::default(), ended: Default::default(), late: Default::default(), running: Default::default(), taken: Default::default(), sessions: crate::temp::sessions(&app.lake), block: crate::temp::sessions(&app.lake).map(|at| crate::txn::Opened::watching(&at, &session)), sets: Default::default(), told: Default::default(), stored: Default::default(), erred: Default::default(), marks: Default::default(), under: Default::default(), landing: Default::default(), text: Default::default(), fetched: Default::default(), bound: Default::default(), connection: Default::default() });
        let startup = Startup { backend: backend.clone(), scram: Default::default(), plain: Default::default(), oauth: Default::default(), cancels: self.cancels.clone(), peer, listening: self.listening };
        Some((Pg(backend, startup, self.cancels.clone()), session))
    }

    /// A connection to the node's own port, served on a task of the node's.
    pub fn take(&self, socket: tokio::net::TcpStream) { self.take_from(socket, None) }

    /// Its node's lake: what the sim holds a running statement's reading of (`sim::Cluster::reading`).
    #[cfg(any(test, feature = "sim"))]
    pub(crate) fn lake(&self) -> &Arc<crate::store::Lake> { &self.app.lake }

    /// Its node's app, whose sequencer and lock a test holds a commit back with.
    #[cfg(test)]
    pub(crate) fn app(&self) -> &App { &self.app }

    /// A connection its host passed on over this machine's loopback (Windows has no pair of sockets), `peer` its client's.
    #[cfg(not(unix))]
    pub fn take_handed(&self, socket: tokio::net::TcpStream, peer: Peer) { self.take_from(socket, Some(peer)) }

    fn take_from(&self, socket: tokio::net::TcpStream, peer: Option<Peer>) {
        let Some((pg, session)) = self.handlers(peer) else { return };
        let _ = keep_alive(&socket); // (one it can't be set on is served as it is)
        let tls = if peer.is_some() { None } else { self.tls.clone() }; // (a passed one's TLS ended at its host)
        self.serve_one(session, async move { pg.tcp(socket, tls).await });
    }

    /// A connection its host passed on in this process, its startup message not read yet: the host ended the client's TLS
    /// and checked it was allowed, as it does a connection to the node's own port (`dbserver.rs`). `peer`: its client's
    /// address and TLS, which this end of the pair doesn't show.
    #[cfg(unix)]
    pub fn take_passed(&self, socket: tokio::net::UnixStream, peer: Peer) {
        let Some((pg, session)) = self.handlers(Some(peer)) else { return };
        self.serve_one(session, async move { pg.unix(socket).await });
    }

    fn serve_one(&self, session: String, served: impl std::future::Future<Output = ()> + Send + 'static) {
        let used = self.app.lake.node.idle.begin(); // (an open connection is a use of the node: `idle.rs`)
        // (its session ends with it: dropped when it has been served, and when a panic in its handlers ends its task)
        let owned = crate::temp::Owned::connection(&self.app.lake, session);
        // (a map, not an `async` block that awaits `served`, which would hold the connection's future twice: `spawns::leaving`)
        self.app.lake.node.tasks.spawn_as(crate::auth::Door, futures::FutureExt::map(served, move |()| drop((owned, used))));
    }
}

/// A connection's handlers: the statements' (`Backend`), the sign-in (`Startup`), and the cancel
/// requests' (one for the server: `serve`). Its messages go through them in `messages.rs`.
struct Pg(Arc<Backend>, Startup, Cancels);

struct Backend {
    app: App,
    parser: Arc<Parser>,
    session: String,
    who: std::sync::Mutex<Option<crate::auth::Principal>>, // (whoever signed in)
    again: std::sync::Mutex<Option<Again>>,                // (how that sign-in is checked again: `signed`)
    named: std::sync::Mutex<Option<String>>,               // (the principal's name, when a token signed it in: `user_of`)
    copy: std::sync::Mutex<Option<Pending>>,               // (its COPY FROM STDIN under way: the connection's own, so its bytes end with it)
    rest: std::sync::Mutex<Option<messages::Rest>>, // (a simple Query's statements after a COPY … FROM STDIN that waits for its rows)
    idle: std::sync::atomic::AtomicU64, // (the session's `idle_session_timeout`, in ms, read as its settings change (`untold`): 0 for none)
    me: std::sync::Weak<Backend>,                          // (a statement runs on the queries' runtime: `told`)
    parsed: std::sync::Mutex<std::collections::HashMap<String, Option<Arc<StoredStatement<Prepared>>>>>, // (what its Parses gave each name, as pgwire's store has it, which can't list them: `forgotten`; None: an empty text)
    forget: std::sync::Mutex<Option<Forget>>,              // (what the statement just run dropped of them: `forgets`)
    ended: std::sync::Mutex<Option<crate::answer::Ended>>, // (the End of the answer `told` just gave as it is made: what its statement said after its rows, `rows_out`)
    late: std::sync::Mutex<Vec<crate::answer::Ended>>,     // (the Ends of answers written a few rows an Execute: written once their rows are, `on_execute`)
    running: std::sync::Mutex<Option<Arc<Found>>>, // (what a Describe found of the prepared statement running, where it told its client its columns: `Told`)
    taken: std::sync::Mutex<Option<crate::node_state::Busy>>, // (a statement taken during a stop holds its count until its message's answer is written: `Answered`, ADR-079)
    sessions: Option<Arc<crate::temp::Sessions>>, // (its node's: `named`)
    block: Option<crate::txn::Opened>, // (its session's implicit block: what a Query's statements, or a pipeline's, leave to do at their end, `ready` and `refused`, and the transaction of their writes, `landed`)
    sets: std::sync::atomic::AtomicU64, // (how many times its session's settings had changed when its client was last told: `report`)
    told: std::sync::Mutex<[Option<String>; REPORTED.len()]>, // (what it was told each of `REPORTED` is)
    marks: std::sync::atomic::AtomicUsize, // (the savepoints its transaction has, as its last word left them: `after_word`)
    under: std::sync::Mutex<std::collections::HashMap<String, usize>>, // (the portals made since a savepoint, each with how many there were: a ROLLBACK TO ends them. Empty where `marks` is 0)
    landing: std::sync::Mutex<Arc<crate::landing::Landing>>, // (its running statement's commits on their way, which a cancel request waits for: `messages::unless`)
    text: std::sync::Mutex<Arc<str>>, // (the statement it runs, asked whether it only reads once its client went, `gone`; none once it is answered, `ready`)
    fetched: std::sync::atomic::AtomicBool, // (the statement about to run is one whose client asks for its rows a few at a time: `audit::fetched`)
    bound: std::sync::atomic::AtomicBool, // (a Bind came right behind the Parse about to be taken: `analysed`)
    connection: std::sync::OnceLock<Arc<crate::backends::Connection>>, // (it in the node's registry, once signed in: `Startup::finish`)
    stored: std::sync::atomic::AtomicBool, // (pgwire's store ever held a statement or a portal of its: a client that sends only Queries takes none of the store's locks)
    erred: std::sync::atomic::AtomicBool, // (its client was told an error its transaction failed by: one that failed unheard has a portal that says why, `executed`)
}

/// The settings a session can change that Postgres 16 tells its client of, as the connection opens and whenever one changes
/// (`Backend::report`): drivers read and write values by them.
const REPORTED: [&str; 7] = ["application_name", "client_encoding", "DateStyle", "default_transaction_read_only", "IntervalStyle", "standard_conforming_strings", "TimeZone"];

/// Lets go of a statement's taken count when its message's answer is written (`caught`): the stop waits until then.
struct Answered<'a>(&'a std::sync::Mutex<Option<crate::node_state::Busy>>);

impl Drop for Answered<'_> {
    fn drop(&mut self) { self.0.lock().unwrap().take(); }
}

/// Lets go of the prepared statement running (`Backend::running`) once its run is over, however it ends: the next statement on
/// the connection has its own, or none.
struct Told<'a>(&'a std::sync::Mutex<Option<Arc<Found>>>);

impl Drop for Told<'_> {
    fn drop(&mut self) { self.0.lock().unwrap().take(); }
}

/// What a statement drops of what the protocol keeps, as Postgres's does: the statements a Parse prepared, and the portals.
enum Forget {
    One(String), // DEALLOCATE name (psycopg sends it as it lets one go)
    All,         // DEALLOCATE ALL
    Everything,  // DISCARD ALL: the portals too
    Portals(usize), // a transaction's end: every portal (0); a ROLLBACK TO: those made with this many savepoints or more
}

/// Refuses, among several statements sent as one Query, what Postgres runs in no transaction block (25001): there they are one.
fn runs_alone(sql: &str) -> PgWireResult<()> {
    let words = crate::text::first_words(sql, 2);
    let what = match (words.first().map(String::as_str), words.get(1).map(String::as_str)) {
        (Some("VACUUM"), _) => "VACUUM",
        (Some("DISCARD"), Some("ALL")) => "DISCARD ALL",
        _ => return Ok(()),
    };
    Err(error("25001", format!("{what} cannot run inside a transaction block")))
}

/// The statements and portals `sql` drops from pgwire's store once it has run (`Backend::forgotten`), as Postgres's
/// DEALLOCATE drops a statement the protocol prepared as well as one PREPARE made, so a pooled connection's next client
/// can't run what the last one parsed (under its settings, its language among them).
fn forgets(sql: &str) -> Option<Forget> {
    if !crate::text::first_word(sql).bytes().next().is_some_and(|b| b.eq_ignore_ascii_case(&b'd')) {
        return None; // (only DEALLOCATE and DISCARD drop anything: no words gathered for another statement, L3)
    }
    let words = crate::text::first_word(sql).trim_end_matches(';').split_whitespace().collect::<Vec<_>>();
    let is = |w: &str, as_: &str| w.eq_ignore_ascii_case(as_);
    let named = |n: &str| match n.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        _ if is(n, "all") => Forget::All,
        Some(quoted) => Forget::One(quoted.to_string()),
        None => Forget::One(n.to_lowercase()), // (a name as SQL reads one: folded, as the protocol's are written by drivers)
    };
    match words.as_slice() {
        [d, a] if is(d, "discard") && is(a, "all") => Some(Forget::Everything),
        [d, p, n] if is(d, "deallocate") && is(p, "prepare") => Some(named(n)),
        [d, n] if is(d, "deallocate") => Some(named(n)),
        _ => None,
    }
}

/// How a connection's sign-in is checked again (`Backend::signed`). Postgres checks a role's privileges at every statement, so
/// a REVOKE, a DROP USER, NOLOGIN, a new password, or a revoked or expired token reaches a connection already open, as it
/// reaches HTTP's next request and ends a stream with its commit (`rights::follow_until`). None: the nodes' own tokens,
/// which `follow_until` never ends either.
#[derive(Clone)]
enum Again {
    /// Anyone, at a lake nothing locked (no tokens, no users): ended once the lake is locked (a `CREATE USER`), as
    /// `rights::follow_until` ends a stream; before, the connection kept its superuser rights (11-06 audit M2).
    Open,
    /// A user signed in by its password: its role and grants read again; ended once it no longer signs in or its password is
    /// another.
    User { user: String, verifier: Option<crate::users::Verifier> },
    /// A token: as the password (a user's `pt_`, an identity provider's), or OAUTHBEARER's. Signed in with again
    /// (`signin::again`), as it was the first time.
    Token(crate::auth::Credential),
}


/// Signing in: SCRAM-SHA-256 against the user's verifier (`users::Scram`), or a role's token; with
/// nothing that needs a sign-in, straight in as an admin.
struct Startup {
    backend: Arc<Backend>,
    scram: tokio::sync::Mutex<Option<(crate::users::Scram, String)>>, // (the exchange so far, and whose)
    plain: tokio::sync::Mutex<bool>, // (a token asked for as a plain password)
    oauth: tokio::sync::Mutex<Option<Bearer>>, // (a token asked for by OAUTHBEARER, psql 18's)
    cancels: Cancels, // (the node's connections: `Cancels`)
    peer: Option<Peer>, // (a client its host passed on: `peer`)
    listening: crate::net::Listening, // (its door's: `Door::new`)
}

/// A client's address, and whether it came over TLS.
pub type Peer = (std::net::SocketAddr, bool);

/// OAUTHBEARER's exchange (RFC 7628, as psql 18 speaks it; ADR-074): a client with no token yet, or a
/// token refused, is told where the provider is, answers `\x01`, and is refused; psql then gets a token
/// through the device flow and connects again with it.
struct Bearer {
    issuer: String, // (the provider's issuer and scopes: what psql is told)
    scope: String,
    told: Option<String>, // (told, and why it is refused once it answers)
}

/// What a client is told as its connection opens: pgwire's parameters, the session's own for those Postgres tells of
/// (`REPORTED`: what its startup set), and no `search_path`, which Postgres 16 tells no client of (it would be wrong after a SET).
struct Opening(Vec<(&'static str, String)>);

impl ServerParameterProvider for Opening {
    fn server_parameters<C>(&self, client: &C) -> Option<std::collections::HashMap<String, String>>
    where
        C: ClientInfo,
    {
        let mut params = DefaultServerParameterProvider::default();
        params.server_version = "16.0 (Pondra)".into();
        let mut told = params.server_parameters(client)?;
        told.remove("search_path");
        told.extend(self.0.iter().map(|(name, value)| (name.to_string(), value.clone())));
        Some(told)
    }
}

/// The settings a client sent at startup, for its session, in the order Postgres sets them: its `options`' (`PGOPTIONS`),
/// then every other parameter by its name, each a setting's (`set::at_start` refuses one that is none), but for those the
/// protocol keeps for itself: `user`, `database` (`Startup::ready`'s), `_pq_.` options (`negotiated`) and `replication`, whose
/// connections aren't built here (0A000).
fn startup_settings(sent: &std::collections::HashMap<String, String>) -> anyhow::Result<Vec<(String, String)>> {
    let mut settings = sent.get("options").map(|o| startup_options(o)).transpose().map_err(|why| crate::codes::coded("42601", why))?.unwrap_or_default();
    let others = sent.iter().filter(|(n, _)| !["user", "database", "options"].contains(&n.as_str()) && !n.starts_with(PROTOCOLS));
    for (name, value) in std::collections::BTreeMap::from_iter(others) {
        if name != "replication" {
            settings.push((name.clone(), value.clone()));
            continue;
        }
        match crate::settings::on(value) {
            Some(false) => {}
            None if value != "database" => return Err(crate::codes::coded("22023", format!("invalid value for parameter \"replication\": \"{value}\""))),
            _ => return Err(crate::codes::coded("0A000", format!("replication = '{value}': there is no replication connection here: read a table's changes with SELECT * FROM changes(t)"))),
        }
    }
    Ok(settings)
}

/// What a protocol option's name begins with.
const PROTOCOLS: &str = "_pq_.";

/// The protocol's version, as pgwire settles it with the client, and the protocol options it asked for (`_pq_.…`), which it is
/// told are none this server has, in the one message that says both; the connection then goes on without them, as Postgres's does.
async fn negotiated<C>(client: &mut C, startup: &pgwire::messages::startup::Startup) -> PgWireResult<()>
where
    C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    use pgwire::messages::{startup::NegotiateProtocolVersion, ProtocolVersion};
    let options: Vec<String> = startup.parameters.keys().filter(|n| n.starts_with(PROTOCOLS)).cloned().collect();
    if options.is_empty() || startup.protocol_number_major != 3 {
        return pgwire::api::auth::protocol_negotiation(client, startup).await;
    }
    let version = ProtocolVersion::from_version_number(3, startup.protocol_number_minor).unwrap_or_default();
    client.set_protocol_version(version);
    client.send(PgWireBackendMessage::NegotiateProtocolVersion(NegotiateProtocolVersion::new(version.into(), options))).await?;
    Ok(())
}

/// A startup's `options` as Postgres reads them: words split at white space (a backslash keeps the character after it, a
/// space among them), each setting `-c name=value`, `-cname=value` or `--name=value`, a `-` in a name read as `_`. Anything
/// else is refused in Postgres's words (42601, and the connection with it).
fn startup_options(options: &str) -> Result<Vec<(String, String)>, String> {
    let (mut words, mut word, mut escaped) = (Vec::new(), None::<String>, false);
    for c in options.chars() {
        if !escaped && c.is_ascii_whitespace() {
            words.extend(word.take());
            continue;
        }
        let w = word.get_or_insert_with(String::new);
        if !escaped && c == '\\' {
            escaped = true;
        } else {
            w.push(c);
            escaped = false;
        }
    }
    words.extend(word);
    let mut words = words.into_iter();
    let mut settings = Vec::new();
    while let Some(w) = words.next() {
        let (flag, setting) = match w.as_str() {
            "-c" => ("-c ", words.next().ok_or("-c requires a value")?),
            _ if w.starts_with("--") => ("--", w[2..].to_string()),
            _ if w.starts_with("-c") => ("-c ", w[2..].to_string()),
            _ => return Err(format!("invalid command-line argument for server process: {w}")),
        };
        match setting.split_once('=') {
            Some((name, value)) if !name.is_empty() => settings.push((name.replace('-', "_"), value.to_string())),
            Some(_) => return Err(format!("invalid command-line argument for server process: {w}")),
            None => return Err(format!("{flag}{setting} requires a value")),
        }
    }
    Ok(settings)
}

/// A refused sign-in as Postgres says it (`signin::Refusal`): a wrong password in pgwire's own words (28P01), a token
/// that signs nobody in with why (28P01), a name locked out or a message that can't be read 28000.
fn said_no(user: &str, r: crate::signin::Refusal) -> PgWireError {
    match r.kind {
        crate::signin::Kind::Password => PgWireError::InvalidPassword(user.to_string()),
        crate::signin::Kind::Token => PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "28P01".into(), format!("password authentication failed for user \"{user}\": {}", r.words)))),
        crate::signin::Kind::Locked(_) | crate::signin::Kind::Malformed | crate::signin::Kind::Plain => fatal(r.words),
    }
}

/// A sign-in refused outright: FATAL, SQLSTATE 28000, with why (the connection ends with it).
fn fatal(why: String) -> PgWireError { PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "28000".into(), why))) }

impl Startup {
    /// The client's address and whether it came over TLS: its connection's, or what its host said of a client it passed on
    /// (`Door::take_passed`), since this end shows neither (pgwire names a pair of sockets 127.0.0.1, not secure): a
    /// password's rule, a refused sign-in's count and the audit go by the client (11-14 audit L1).
    fn peer(&self, client: &impl ClientInfo) -> Peer { self.peer.unwrap_or((client.socket_addr(), client.is_secure())) }

    /// Signed in: in the database the client named at startup (`dbname`), then ready for queries. A name that is a
    /// database here (`ddl::database`: an attached lake, a clone among them) starts the session in it, as `USE DATABASE`
    /// does, with the signed-in user's rights: `psql -d br` reads and writes `br`, never the lake it was cloned from.
    /// Any other name is this lake, as before (a node that serves one lake takes any name: `postgres`, the user's own).
    async fn ready<C>(&self, client: &mut C) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let lake = &self.backend.app.lake;
        if !self.backend.scope().superuser() && client.session_extensions().get::<crate::backends::Place>().is_some_and(|p| p.is_reserved()) {
            return Err(error("53300", "remaining connection slots are reserved for roles with the SUPERUSER attribute"));
        }
        let said = |e: anyhow::Error| {
            let (_, code, words) = crate::codes::answer(&e, false);
            PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), code.into(), words)))
        };
        if let Some(db) = client.metadata().get("database").cloned().filter(|d| !d.is_empty() && *d != crate::ddl::lake_name(lake)) {
            if crate::ddl::database(lake, &db).await.map_err(said)?.is_some() {
                let sql = format!("USE DATABASE {}", crate::objects::ident(&db));
                let who = self.backend.who();
                let into = crate::set::statement(lake, &sql, &who.scope);
                crate::temp::SESSION.scope(self.backend.named(), into).await.map_err(said)?;
            }
        }
        let settings = startup_settings(client.metadata()).map_err(said)?;
        let set = crate::set::at_start(lake, &settings);
        crate::temp::SESSION.scope(self.backend.named(), set).await.map_err(said)?;
        self.finish(client, Opening(self.backend.untold())).await
    }

    /// Signed in: Postgres's parameters, a number and a key to cancel with, ready for queries.
    async fn finish<C>(&self, client: &mut C, params: Opening) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use futures::FutureExt;
        use pgwire::api::PidSecretKeyGenerator;
        let backend = &self.backend;
        let (_, key) = pgwire::api::RandomPidSecretKeyGenerator::default().generate(client); // (as long as the client's protocol has one)
        // The connection in the node's registry, with what stops the statement it runs (`messages::cancel_of`), until it ends.
        let handle = Arc::new(ConnectionHandle::new());
        let stop = { let handle = handle.clone(); move || while handle.cancel().now_or_never().is_none() { std::thread::yield_now() } }; // (its lock is held only as a statement starts)
        let sessions = backend.sessions.as_ref().map(Arc::downgrade).unwrap_or_default();
        let of = crate::backends::Of { scope: backend.scope(), user: backend.user_of(client), from: self.peer(client).0, session: backend.session.clone(), sessions };
        let (connection, held) = self.cancels.open(of, key.to_bytes().to_vec(), stop);
        client.set_pid_and_secret_key(connection.pid, key);
        client.session_extensions().insert(handle);
        client.session_extensions().insert(held);
        let _ = backend.connection.set(connection);
        pgwire::api::auth::finish_authentication(client, &params).await
    }

    /// OAUTHBEARER asked for (true), when a provider that says `POSTGRES 'oauth'` would sign this user in: one
    /// way a connection, as pg_hba has it, since libpq 18 takes the first mechanism it knows and never falls
    /// back to a password (ADR-074 §4a). SCRAM-SHA-256 is offered after it only so that a client before libpq
    /// 18 says why it can't sign in (`oauth_step`): such a user has no password, so it never signs anyone in.
    async fn ask_oauth<C>(&self, client: &mut C, listed: bool) -> PgWireResult<bool>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some((issuer, scope)) = crate::users::oauth_for(&self.backend.app.lake, listed).await else { return Ok(false) };
        *self.oauth.lock().await = Some(Bearer { issuer, scope, told: None });
        let mechanisms = vec!["OAUTHBEARER".into(), "SCRAM-SHA-256".into()];
        client.send(PgWireBackendMessage::Authentication(pgwire::messages::startup::Authentication::SASL(mechanisms))).await?;
        Ok(true)
    }

    /// A step of OAUTHBEARER's exchange: a token signs in (no SASLFinal: OAUTHBEARER has none, and libpq
    /// refuses one); none, or one refused, is told where the provider is and refused once it answers; a
    /// client that chose SCRAM is told the way out.
    async fn oauth_step<C>(&self, client: &mut C, m: pgwire::messages::startup::PasswordMessageFamily) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let app = &self.backend.app;
        let from = Some(self.peer(client).0);
        let user = client.metadata().get("user").cloned().unwrap_or_default();
        let mut oauth = self.oauth.lock().await;
        let Some(bearer) = oauth.as_mut() else { return Ok(()) };
        if let Some(why) = bearer.told.take() {
            return Err(fatal(why)); // (its `\x01` after it was told where the provider is)
        }
        let first = m.into_sasl_initial_response()?;
        if first.auth_method != "OAUTHBEARER" {
            let why = format!("user \"{user}\" signs in through an identity provider (OAuth), which this client doesn't speak: use psql 18 or another libpq 18 client, with oauth_issuer={} and oauth_client_id, or ask for the provider's POSTGRES 'password' to send a token as the password", bearer.issuer);
            crate::audit::refused(app, &user, "postgres", from, "sign in", "the client doesn't speak OAuth").await;
            return Err(fatal(why));
        }
        let discovery = format!("{}/.well-known/openid-configuration", bearer.issuer);
        let why = match crate::auth::bearer(first.data.as_deref().unwrap_or_default()).filter(|t| !t.is_empty()) {
            None => format!("{user} signs in with a token from the identity provider ({discovery})"),
            // (one sign-in at every door, `signin::Attempt::bearer`: whom the token signs in, the audit, 400 ms, never counted)
            Some(token) => match crate::signin::Attempt::at(app, "postgres", from).bearer(&user, &token).await {
                Ok(who) => {
                    let again = Again::Token(crate::auth::Credential::Token(token.to_string()));
                    self.backend.signed_in(who.at("postgres", from), Some(again));
                    return self.ready(client).await;
                }
                Err(r) => format!("OAuth bearer authentication failed for user \"{user}\": {}", r.words),
            },
        };
        let error = serde_json::json!({"status": "invalid_token", "openid-configuration": discovery, "scope": bearer.scope});
        bearer.told = Some(why);
        client.send(PgWireBackendMessage::Authentication(pgwire::messages::startup::Authentication::SASLContinue(error.to_string().into_bytes().into()))).await?;
        Ok(())
    }
}

#[async_trait]
impl StartupHandler for Startup {
    async fn on_startup<C>(&self, client: &mut C, message: PgWireFrontendMessage) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use pgwire::messages::startup::Authentication;
        let app = &self.backend.app;
        let (at, secure) = self.peer(client); // (the client's: `peer`)
        let from = Some(at);
        let attempt = crate::signin::Attempt::at(app, "postgres", from); // (counted by the client's address: `peer`)
        match message {
            PgWireFrontendMessage::Startup(ref startup) => {
                if !self.listening.allowed(secure, at.ip().is_loopback()) {
                    return Err(fatal(crate::net::PLAIN.into()));
                }
                negotiated(client, startup).await?;
                // (its place, taken before it is asked who it is, as Postgres's: `max_connections`)
                let place = self.cancels.places.take().ok_or_else(|| error("53300", "sorry, too many clients already"))?;
                client.session_extensions().insert(place);
                pgwire::api::auth::save_startup_parameters_to_metadata(client, startup);
                let epoch = app.lake.cat.rights_version(); // (before it is asked: a user made after it moves the version past it)
                if app.open().await {
                    let who = crate::auth::Principal { epoch, ..crate::auth::Principal::of(crate::auth::Role::Admin) };
                    self.backend.signed_in(who.at("postgres", from), Some(Again::Open));
                    return self.ready(client).await;
                }
                client.set_state(pgwire::api::PgWireConnectionState::AuthenticationInProgress);
                // (a user with only tokens, a service's, or one an identity provider signs in: its token
                // as a password, asked for plainly; ADR-074. A name no user has is asked so only where a
                // password may cross: it may be a mistyped name, and its password would come in the clear.
                // A provider that says POSTGRES 'oauth' asks by OAUTHBEARER instead (`ask_oauth`), but never a
                // user with tokens of its own: libpq 18's OAuth can't carry a `pt_` token, so its drivers would
                // be refused)
                let user = client.metadata().get("user").cloned().unwrap_or_default();
                let no_password = !crate::users::BUILT_IN.contains(&user.as_str()) && crate::users::verifier(&app.lake, &user).await.is_none();
                let listed = no_password && crate::users::principal(&app.lake, &user).await.is_ok();
                let tokens = listed && crate::users::has_tokens(&app.lake, &user).await;
                if no_password && !tokens && self.ask_oauth(client, listed).await? {
                    return Ok(());
                }
                let tokens_only = listed || (no_password && self.listening.may_send_password(secure, at.ip().is_loopback()) && crate::users::anyone(&app.lake).await);
                *self.plain.lock().await = tokens_only;
                client.send(PgWireBackendMessage::Authentication(if tokens_only { Authentication::CleartextPassword } else { Authentication::SASL(vec!["SCRAM-SHA-256".into()]) })).await?;
            }
            PgWireFrontendMessage::PasswordMessageFamily(m) if self.oauth.lock().await.is_some() => return self.oauth_step(client, m).await,
            PgWireFrontendMessage::PasswordMessageFamily(m) if *self.plain.lock().await => {
                let user = client.metadata().get("user").cloned().unwrap_or_default();
                let password = m.into_password()?.password;
                let token = crate::users::is_token(&app.auth, &user, &password); // (a session's `ps_` too: 11-22 audit H1)
                // (a user's password crosses only TLS from another machine; a token may: `net::Listening`)
                if !token && !self.listening.may_send_password(secure, at.ip().is_loopback()) {
                    return Err(fatal(crate::net::PASSWORD_PLAIN.into()));
                }
                // (signed in as at every door, `signin::Attempt`: the lock, whom it signs in, the count, 400 ms, the audit)
                let credential = crate::auth::Credential::Password { user: user.clone(), password: password.clone() };
                let who = match attempt.sign_in(&credential).await {
                    Ok(who) => who,
                    Err(r) => return Err(said_no(&user, r)),
                };
                // (a token signs in its own principal whatever the name, and is signed in with again: never the name's own
                // rights, which a passwordless user's empty verifier would match, 11-22 audit H1)
                let again = match token {
                    true => Again::Token(credential),
                    false => Again::User { verifier: crate::users::verifier(&app.lake, &user).await, user: user.clone() },
                };
                self.backend.signed_in(who.at("postgres", from), Some(again));
                return self.ready(client).await;
            }
            PgWireFrontendMessage::PasswordMessageFamily(m) => {
                let user = client.metadata().get("user").cloned().unwrap_or_default();
                let mut scram = self.scram.lock().await;
                match scram.take() {
                    None => {
                        // (signed in as at every door, `signin::Attempt`: the lock first, then SCRAM's answer)
                        let first = m.into_sasl_initial_response()?;
                        let text = String::from_utf8_lossy(first.data.as_deref().unwrap_or_default()).to_string();
                        let (exchange, reply) = attempt.scram_first(&user, &text).await.map_err(|r| said_no(&user, r))?;
                        *scram = Some((exchange, user));
                        client.send(PgWireBackendMessage::Authentication(Authentication::SASLContinue(reply.into_bytes().into()))).await?;
                    }
                    Some((exchange, user)) => {
                        let last = m.into_sasl_response()?;
                        let text = String::from_utf8_lossy(&last.data).to_string();
                        let (who, reply) = attempt.scram_last(exchange, &user, &text).await.map_err(|r| said_no(&user, r))?;
                        let again = Again::User { verifier: crate::users::verifier(&app.lake, &user).await, user: user.clone() };
                        self.backend.signed_in(who.at("postgres", from), Some(again));
                        client.send(PgWireBackendMessage::Authentication(Authentication::SASLFinal(reply.into_bytes().into()))).await?;
                        return self.ready(client).await;
                    }
                }
            }
            _ => return Err(error("08P01", "expected a password response")), // (a statement before its client signed in: FATAL, as any error here, `Pg::refused`)
        }
        Ok(())
    }
}

impl Debug for App {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("App") }
}

/// An error's words as the client reads them, for the audit log.
fn said(e: &PgWireError) -> String {
    match e {
        PgWireError::UserError(info) => in_one(info),
        e => e.to_string(),
    }
}

/// An error's words in one line, its detail after them (`informed`), as every other door says them.
fn in_one(info: &ErrorInfo) -> String {
    match &info.detail {
        Some(detail) => format!("{}: {detail}", info.message),
        None => info.message.clone(),
    }
}

/// An error as a client reads it: the SQLSTATE and words every door gives, a routine's code quoted in them only for a
/// caller who may see code (`shows_code`: the connection's sign-in's, `Backend::err`). A transaction the idle timeout ended
/// (25P03) is FATAL, so the connection closes with it, as Postgres closes one, and in its words: a session of HTTP's goes on
/// after a ROLLBACK, this one doesn't.
fn worded(e: anyhow::Error, shows_code: bool) -> PgWireError {
    let (_, code, words) = crate::codes::answer(&e, shows_code);
    let mut info = ErrorInfo::new("ERROR".into(), code.into(), words);
    if code == "25P03" {
        let why = std::mem::replace(&mut info.message, "terminating connection due to idle-in-transaction timeout".into());
        info.detail = Some(why.trim_end_matches("; ROLLBACK to go on").to_string());
        info.severity = "FATAL".into();
    }
    if let Some(about) = crate::codes::about(&e) {
        informed(&mut info, about);
    }
    PgWireError::UserError(Box::new(info))
}

/// What an error is about, in the fields Postgres's own have (`s t c n`), and as its detail (`D`) what our words say after a
/// constraint's name: `Key (id)=(1) already exists.` A driver gives each to an application (`e.diag.constraint_name`).
fn informed(info: &mut ErrorInfo, about: &crate::codes::About) {
    let (schema, table) = crate::text::split(&about.table);
    (info.schema, info.table) = (Some(schema.to_string()), Some(table.to_string()));
    (info.column, info.constraint) = (about.column.clone(), about.constraint.clone());
    let named = about.constraint.as_ref().map(|c| format!("\"{c}\""));
    let split = named.and_then(|n| info.message.split_once(&format!("{n}: ")).map(|(before, why)| (format!("{before}{n}"), why.to_string())));
    if let Some((message, why)) = split {
        let stop = if why.starts_with("Key (") { "." } else { "" }; // (Postgres's sentence; a CHECK's text stays as it was written)
        (info.message, info.detail) = (message, Some(format!("{why}{stop}")));
    }
}

/// A COPY's error, with the rows it wrote before it as its detail: each 32 MB of its data is committed as it comes (`load`), so
/// one refused past its first chunk, or stopped there by a cancel request, keeps the chunks before it (12-01 audit M3).
fn written_before(e: PgWireError, rows: u64) -> PgWireError {
    if rows == 0 {
        return e;
    }
    let mut info = ErrorInfo::from(e); // (pgwire's own errors have no detail to say it in: a cancel's is one)
    detailed(&mut info, format!("{rows} rows before it were written: COPY commits each 32 MB of its data as it comes"));
    PgWireError::UserError(Box::new(info))
}

/// Says `more` in an error's detail, after what it says already: what stays written though the error came.
fn detailed(info: &mut ErrorInfo, more: String) {
    info.detail = Some(match info.detail.take() {
        Some(detail) => format!("{detail} {more}"),
        None => more,
    });
}

/// A COPY's error, with the line of its data that it is about as its CONTEXT, as Postgres gives it (`pg_copy::Refused`).
fn in_line(e: PgWireError, line: String) -> PgWireError {
    match e {
        PgWireError::UserError(mut info) => {
            info.where_context = Some(line);
            PgWireError::UserError(info)
        }
        e => e,
    }
}

/// A statement's or a portal's name as its client gave it: nothing, for the one pgwire keeps as `DEFAULT_NAME`.
fn as_sent(name: &str) -> &str { if name == pgwire::api::DEFAULT_NAME { "" } else { name } }

/// An error the door gives itself, `code` its SQLSTATE.
fn error(code: &str, why: impl Into<String>) -> PgWireError { PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), code.into(), why.into()))) }

/// An error whose words quote no routine's code (a COPY's form, a parameter's value, a value's cast): the same for every
/// caller, said as to one who may not see code.
fn plain(e: anyhow::Error) -> PgWireError { worded(e, false) }

/// Refuses text that begins with a number, a string or a sign no statement begins with, as Postgres's Parse does (42601): what
/// can be told from its first character, whatever language the session reads the rest in (`Backend::analysed`).
fn begins_a_statement(sql: &str) -> PgWireResult<()> {
    let text = crate::text::first_word(sql);
    if !text.starts_with(|c: char| c.is_ascii_digit() || "'+-*/%=<>,.)".contains(c)) {
        return Ok(());
    }
    let near = text.split(|c: char| c.is_whitespace() || c == ';').next().unwrap_or(text);
    Err(error("42601", format!("syntax error at or near \"{near}\"")))
}

/// Refuses a Parse of two statements or more (42601), as Postgres does: what stands behind a `;` in it, put there by whoever gave
/// the text a value, never runs. A lone statement, its last `;` behind it or not, is looked through for another and not split.
fn one_statement(sql: &str) -> PgWireResult<()> {
    let lone = !sql.trim_end_matches(|c: char| c == ';' || c.is_whitespace()).contains(';');
    match lone || crate::routines::split(sql).len() < 2 {
        true => Ok(()),
        false => Err(error("42601", "cannot insert multiple commands into a prepared statement")),
    }
}

/// `e` with where it stood in the text the client sent, as `position` says from the spot it has (Postgres's `P`: from 1,
/// in characters; psql draws its `LINE 1:` and caret from it, E1). None leaves it at no spot.
fn positioned(e: PgWireError, position: impl FnOnce(Option<usize>) -> Option<usize>) -> PgWireError {
    match e {
        PgWireError::UserError(mut info) => {
            info.position = position(info.position.as_deref().and_then(|p| p.parse().ok())).map(|p| p.to_string());
            PgWireError::UserError(info)
        }
        e => e,
    }
}

/// Where the `i`th of `statements` (`routines::split`'s of `query`) stands in `query`: the characters before it. None where
/// its text isn't the query's there, so a spot in it is no place in the query. On an error's way out only.
fn stands(query: &str, statements: &[String], i: usize) -> Option<usize> {
    let mut from = 0;
    for (j, s) in statements.iter().map(|s| s.trim()).enumerate() {
        let at = from + query[from..].find(s)?;
        if !query[from..at].chars().all(|c| c.is_whitespace() || c == ';') {
            return None; // (something between it and the one before: a comment the split dropped)
        }
        if j == i {
            return Some(query[..at].chars().count());
        }
        from = at + s.len();
    }
    None
}

impl Backend {
    /// This connection's session, with its node's sessions (the scope its statements run in: `temp::SESSION`).
    fn named(&self) -> Option<crate::temp::Named> { Some(self.block.as_ref()?.named()) }

    /// Tells the client what the statements since it was last told made of the settings Postgres reports (`REPORTED`), before
    /// the ReadyForQuery that ends their message: a SET, a `set_config`, a transaction's end that put one back. The end of a
    /// message calls it; where its session's settings haven't changed since, that is a count read and compared.
    async fn report<C>(&self, client: &mut C) -> PgWireResult<()>
    where
        C: Sink<PgWireBackendMessage> + Unpin + Send,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if self.block.as_ref().is_some_and(|b| b.changes() != self.sets.load(std::sync::atomic::Ordering::Relaxed)) {
            for (name, value) in self.untold() {
                client.feed(PgWireBackendMessage::ParameterStatus(pgwire::messages::startup::ParameterStatus::new(name.into(), value))).await?;
            }
        }
        Ok(())
    }

    /// How long this session may stay quiet out of a transaction before its connection ends (`idle_session_timeout`): None for
    /// as long as it likes, Postgres's default, and in a transaction, which has a limit of its own.
    fn idle_limit(&self) -> Option<std::time::Duration> {
        let ms = self.idle.load(std::sync::atomic::Ordering::Relaxed);
        (ms > 0 && self.failing().is_none()).then(|| std::time::Duration::from_millis(ms))
    }

    /// Its session's transaction, as a ReadyForQuery says it (`txn::failing`): one look in the book, nothing made for it.
    fn failing(&self) -> Option<bool> { self.sessions.as_ref().and_then(|at| crate::txn::failing(at, &self.session)) }

    /// Those of `REPORTED` that aren't what the client was last told, each with what it is now, which it is told next.
    fn untold(&self) -> Vec<(&'static str, String)> {
        if let Some(b) = &self.block {
            self.sets.store(b.changes(), std::sync::atomic::Ordering::Relaxed); // (before they are read: a change after it is looked for again)
        }
        let (now, idle) = crate::temp::SESSION.sync_scope(self.named(), || (REPORTED.map(|n| crate::pg_catalog::setting(n).unwrap_or_default()), crate::set::shown("idle_session_timeout")));
        let idle = idle.as_deref().and_then(crate::settings::limit).map_or(0, |d| d.as_millis() as u64);
        self.idle.store(idle, std::sync::atomic::Ordering::Relaxed);
        let mut told = self.told.lock().unwrap();
        let changed = REPORTED.into_iter().zip(now).zip(told.iter_mut()).filter(|((_, now), told)| told.as_deref() != Some(now.as_str()));
        changed.map(|((name, now), told)| (name, told.insert(now).clone())).collect()
    }

    /// What the statements just run dropped of the protocol's (`forgets`), taken out of pgwire's store, which can't list
    /// its statements: their names are this connection's Parses'.
    fn forgotten<S: PortalStore>(&self, store: &S) {
        let Some(f) = self.forget.lock().unwrap().take() else { return };
        match &f {
            Forget::One(name) => self.forget_statement(store, name),
            Forget::All | Forget::Everything => self.parsed.lock().unwrap().drain().for_each(|(n, _)| store.rm_statement(&n)),
            Forget::Portals(0) => {}
            Forget::Portals(marks) => self.under.lock().unwrap().retain(|portal, at| {
                let stays = *at < *marks;
                if !stays {
                    store.rm_portal(portal);
                }
                stays
            }),
        }
        if matches!(f, Forget::Everything | Forget::Portals(0)) {
            self.end_portals(store);
        }
    }

    /// Lets every portal go, as its transaction's end does: one read in part lets go of its query's turn.
    fn end_portals<S: PortalStore>(&self, store: &S) {
        if self.stored.load(std::sync::atomic::Ordering::Relaxed) {
            store.clear_portals();
        }
        if self.marks.swap(0, std::sync::atomic::Ordering::Relaxed) > 0 {
            self.under.lock().unwrap().clear();
        }
    }

    /// What a transaction's word, done as `status` says, makes of the portals: its end (COMMIT, ROLLBACK, either AND CHAIN) lets
    /// all of them go, whatever begins next, and a ROLLBACK TO those made since its savepoint, once the word is answered
    /// (`forgotten`); a RELEASE leaves those made since it to the savepoint before it.
    fn after_word(&self, status: &crate::answer::Status) {
        let word = status.kind.as_ref().map_or("", Kind::words);
        if !["SAVEPOINT", "RELEASE", "COMMIT", "ROLLBACK"].contains(&word) {
            return;
        }
        let marks = self.sessions.as_ref().map_or(0, |at| crate::txn::marks(at, &self.session));
        self.marks.store(marks, std::sync::atomic::Ordering::Relaxed);
        match word {
            "SAVEPOINT" => {}
            "RELEASE" => self.under.lock().unwrap().retain(|_, at| {
                *at = marks.min(*at);
                *at > 0
            }),
            _ => *self.forget.lock().unwrap() = Some(Forget::Portals(marks)),
        }
    }

    /// Lets the statement a Parse gave `name` go: a DEALLOCATE's, or a Close's.
    fn forget_statement<S: PortalStore>(&self, store: &S, name: &str) {
        store.rm_statement(name);
        self.parsed.lock().unwrap().remove(name);
    }

    /// Run one statement the way `POST /sql` does, for a client whose role comes from its user name: in a transaction or
    /// out of one, a transaction's own words too (BEGIN, COMMIT…: `routines::one`'s, their tag and status byte said by
    /// `done`), through the statement path every door takes (`piped`: `statement::run`, which acks what it runs as its
    /// session asked, once). The door answers only what is the wire's, each as a transaction takes a statement
    /// (`Backend::guarded`, M2): a session's SHOW (`session_command`), `COPY … TO STDOUT`
    /// (`copy_out`), a DEALLOCATE of a statement only the protocol prepared (`protocols_only`); none writes anything to
    /// wait for. What it drops of pgwire's store, once it ran (`forgets`). (Its future is copied as `caught` boxes it, so
    /// each branch here is kept a few KB: a heavy, rare one is boxed where it is made.)
    async fn run(&self, user: &str, sql: &str, values: &Values, format: &Format) -> PgWireResult<Response> {
        if self.block.as_ref().is_some_and(crate::txn::Opened::is_of_several) {
            runs_alone(sql)?;
        }
        let forget = forgets(sql);
        let out = if let Some(r) = session_command(sql) {
            self.guarded(sql, async move { Ok(r) }).await
        } else if let Some(copy) = Copy::of(sql) {
            // (its query said Pondra's way first, as `piped`'s are (`read_for_run`: version(), the catalog's names), and read
            // under Postgres's catalog as this connection's user, rewritten once. Boxed: a future `guarded` takes by value is
            // held at each layer it passes, its 19 KB made the door's 580 KB)
            self.guarded(sql, Box::pin(async move {
                let mut copy = copy?;
                let mut rewritten = false;
                if let Some(q) = copy.query.take() {
                    let (text, _, said) = self.read_for_run(&q, user).await?;
                    (copy.query, rewritten) = (Some(text), said);
                }
                crate::pg_catalog::speaking_as(user, rewritten, self.copy_out(copy)).await
            })).await
        } else if self.protocols_only(forget.as_ref()) {
            self.guarded(sql, async { Ok(Response::Execution(tag(&Kind::new("DEALLOCATE"), None))) }).await
        } else {
            self.piped(user, sql, values, format).await
        };
        if let Some(f) = forget.filter(|_| out.is_ok()) {
            *self.forget.lock().unwrap() = Some(f); // (dropped from pgwire's store once the message is answered: `forgotten`)
        }
        out
    }

    /// `f`, a statement the door answers itself (`run`), as a transaction takes one (`routines::guarded`, M2): another
    /// database's statement refused first, as every door refuses it (`dialect_stmts`: SHOW VOLUMES, COPY INTO), gated
    /// (`txn::next`: a failed transaction's 25P02, `default_transaction_read_only`), busy while it runs. (`caught` audits
    /// it: one line, however deep.)
    async fn guarded(&self, sql: &str, f: impl std::future::Future<Output = PgWireResult<Response>>) -> PgWireResult<Response> {
        crate::dialect_stmts::refused(sql).map_err(self.err())?;
        let by = self.who();
        let shows = by.scope.shows_code();
        crate::routines::guarded(&self.app, Some(&by), shows, sql, async move { anyhow::Ok(f.await) }).await.map_err(self.err())?
    }

    /// A DEALLOCATE of a statement only the protocol prepared (a Parse's name: psycopg's `_pg3_0`): pgwire's, which
    /// `forgotten` drops once it is answered. The statement path's DEALLOCATE (`set.rs`) knows PREPARE's only, and refuses
    /// another name (26000); a name both gave goes there, and `forgotten` drops the Parse's too.
    fn protocols_only(&self, forget: Option<&Forget>) -> bool {
        let Some(Forget::One(name)) = forget else { return false };
        self.parsed.lock().unwrap().contains_key(name) && !crate::set::prepared(name)
    }

    /// A statement, in a transaction or out of one, through the statement path every door takes (`statement::run`): read in the
    /// session's language already (`How::read`: the door reads its own, `language`), under Postgres's catalog as this
    /// connection's user (`pg_catalog::speaking_as`), taken as the Postgres door takes rows (`Takes::KeptRows`: a key lookup's
    /// row unplanned, a query's kept as HTTP's Arrow answer, a big one handed to `told` as its plan makes it). `values`: a
    /// Bind's (`values_of`), the request's, which the run binds typed in its plan or into its text by its tree.
    async fn piped(&self, user: &str, sql: &str, values: &Values, format: &Format) -> PgWireResult<Response> {
        let err = self.err(); // (once: S3)
        let read = self.explained(sql, values)?.map_or(std::borrow::Cow::Borrowed(sql), |e| e.text.into()); // (its first word looked at, for any other)
        let (text, placed, rewritten) = self.read_for_run(&read, user).await?;
        if debug() {
            eprintln!("pg {user}: {text}");
        }
        let by = self.who();
        let role = by.role;
        let who = crate::routines::Who::signed(by, role, false); // (planned for its sign-in)
        // (a spot is said in the door's text where it is the statement as it came here, cut at most at its end (`pg_said`
        // drops a last `;`): no search path placed it and no catalog rewrite changed it. Its caller says it in the text the
        // client sent, `positioned`. E1)
        let as_sent = sql.starts_with(text.as_str());
        let how = crate::statement::How { read: Some(!as_sent), placed, ..crate::statement::How::NONE };
        if crate::statement::writes_rows(&text) {
            let _ = crate::parsed::shared(&text); // (kept in the door's context: its run reads it there, and so does its RETURNING's columns' trace, `shape_of`)
        }
        let req = crate::routines::Request { sql: text, params: values.clone(), ..Default::default() };
        let run = crate::statement::run(&self.app, req, how, who, crate::answer::Takes::KeptRows);
        // (a prepared write's RETURNING, and a writing WITH, answers the columns its client was told, or writes nothing:
        // `returning::promised`)
        let promise = self.running.lock().unwrap().clone().filter(|_| crate::statement::writes_rows(sql) || is_with(sql));
        let run = match promise {
            Some(found) => futures::future::Either::Left(crate::returning::promised(Arc::new(move |now| found.answers(now)), run)),
            None => futures::future::Either::Right(run),
        };
        let spotted = |e: anyhow::Error| {
            let at = crate::codes::at(&e).filter(|_| as_sent);
            positioned(err(e), |_| at)
        };
        match Box::pin(crate::pg_catalog::speaking_as(user, rewritten, run)).await.map_err(spotted)? {
            Some(answer) => self.response(answer.whole().await.map_err(&err)?, sql, values, user, format).await,
            None => Ok(Response::EmptyQuery), // (its rows went to `told` as its plan made them, typed there: only the statement's end is left)
        }
    }

    /// `sql`, when it is an EXPLAIN, as this door reads it (`explain::of_postgres`): with the statement its EXECUTE runs, the
    /// session's or a Parse's, and each `$i` that has no value as NULL.
    fn explained(&self, sql: &str, values: &Values) -> PgWireResult<Option<crate::explain::Asked>> {
        if !crate::explain::asked(sql) {
            return Ok(None);
        }
        let parsed = |name: &str| self.parsed.lock().unwrap().get(name)?.as_ref().map(|kept| kept.statement.sql.clone());
        let mut asked = crate::explain::of_postgres(sql, |execute| crate::set::explains(execute, parsed)).map_err(self.err())?;
        if asked.open && values.is_empty() {
            asked.text = nulled(&asked.text);
        }
        Ok(Some(asked))
    }

    /// `sql` as the door sends it to the statement path: placed by the session's search path first where a key lookup or
    /// Postgres's catalog reads its names (`placed`: ahead of a key lookup, `point_first`'s or `point_in_txn`'s, by
    /// `How::placed`, and of the catalog's rewrite), then said Pondra's way (`pg_said`). Any other text the front places
    /// as it expands it, so a view's authored text stays the client's. With whether its names are placed (or there's no
    /// path to place them by: then neither asks again), and whether the catalog's rewrite changed it (never for a CALL or
    /// a DO, whose body's texts are its own).
    async fn read_for_run(&self, sql: &str, user: &str) -> PgWireResult<(String, bool, bool)> {
        if sql.contains("/*!") {
            crate::dialect_stmts::hint_refused(sql).map_err(self.err())?; // (a byte search first, S4)
        }
        // (MySQL's `/*! … */`: the rewrite prints the text back without it, and the front would never see it: 11-07 audit M2)
        let path = crate::path::current(&self.app.lake, &self.scope()); // (once: `point_first` and the catalog's schema ask no more, S2)
        let place = path.is_some() && (looks_up(sql) || crate::pg_catalog::wanted(sql));
        let placed = match place {
            true => std::borrow::Cow::Owned(self.placed(sql.to_string()).await?),
            false => std::borrow::Cow::Borrowed(sql),
        };
        let (text, rewritten) = pg_said(&placed, user, || crate::pg_catalog::schema_of(path.as_ref()));
        let rewritten = rewritten && !crate::routines::runs_procedure(&text); // (a CALL's or a DO's body reads the catalog by texts of its own, rewritten once by `over_http`: D3)
        Ok((text.into_owned(), place || path.is_none(), rewritten))
    }

    /// A statement's whole answer as the door sends it: rows typed as the client wrote the statement (`shape_of`), under its
    /// kind's tag where it counts and isn't SELECT (`rows_tag`: pgwire adds the count, or the door's writer a write's own,
    /// `counted`); else what it did (`done`). An empty
    /// answer with no columns (a plan that made no batch, a remembered empty answer) is planned for them (`planned_columns`).
    async fn response(&self, whole: crate::answer::Whole, sql: &str, values: &Values, user: &str, format: &Format) -> PgWireResult<Response> {
        if !whole.is_rows() {
            self.after_word(&whole.status);
            return Ok(done(&whole.status, sql));
        }
        let crate::answer::Whole { schema, rows: batches, status } = whole;
        // (a plain EXPLAIN in Postgres's text shape, this door's format entry, its width from its query's columns:
        // `explain::in_postgres_shape`; or in its JSON's, from its query's plan: `explain::in_postgres_json`)
        let batches = match self.explained(sql, values)? {
            Some(crate::explain::Asked { json: true, query, text, .. }) => Box::pin(self.plan_as_json(query.as_deref(), &text, values, user)).await?,
            Some(crate::explain::Asked { query: Some(query), .. }) => {
                let columns = Box::pin(self.planned_columns(&query, values, user)).await?;
                crate::explain::in_postgres_shape(batches, &columns).map_err(self.err())?
            }
            _ => batches,
        };
        let schema = match batches.first() {
            Some(b) => b.schema(),
            None if schema.fields().is_empty() && status.kind.is_none() => Box::pin(self.planned_columns(sql, values, user)).await?, // (rare, and planning's future is big: boxed)
            None => schema,
        };
        let shape = self.shape_of(sql).await;
        let schema = self.as_told(crate::pg_types::typed(&schema, &shape));
        let mut answer = rows(&schema, self.columns(&schema, &shape.places, &|i| format_of(format, i)), batches);
        if let Some(tag) = rows_tag(status.kind.as_ref()).or_else(|| uncounted(sql).map(String::from)) {
            answer.command_tag = tag;
        }
        if status.kind.is_some() {
            // (its kind and a count of its own, a RETURNING's rows written, kept as its End: the door's writer tags it so
            // (`rows_out`), and an Execute that sends none of its rows says what it was, a CALL (`unsent`))
            let kept = crate::answer::Status { kind: status.kind, rows: status.rows, ..Default::default() };
            *self.ended.lock().unwrap() = Some(Arc::new(std::sync::Mutex::new(Some(kept))));
        }
        Ok(Response::Query(answer))
    }

    /// The columns an answer of `schema`'s goes out as: its own, or those a Describe told the client of the prepared
    /// statement running, where they differ. The client reads the rows by those (an Execute sends none), so each value is
    /// cast to its column's (`each_row`); whether the statement still answers them is `answered`'s to say, before a row goes.
    fn as_told(&self, schema: Arc<Schema>) -> Arc<Schema> {
        let running = self.running.lock().unwrap();
        let Some((found, told)) = running.as_ref().and_then(|found| Some((found, found.told()?))).filter(|(_, told)| !alike(told, &schema)) else { return schema };
        *found.sent.lock().unwrap() = Some(schema.clone());
        if told.fields().len() != schema.fields().len() {
            return schema; // (`answered` refuses it)
        }
        let fields = told.fields().iter().zip(schema.fields()).map(|(told, own)| if typed_as(told) == typed_as(own) { own.clone() } else { told.clone() });
        Arc::new(Schema::new(fields.collect::<Fields>())) // (one of the same type keeps its own Arrow type: a numeric its scale)
    }

    /// The Postgres types of `sql`'s rows as the client wrote it (its uuids, enums and names, which the plan's Arrow types
    /// lose): an EXECUTE's by the statement it runs (M3), its `$name`s bound and its names placed as the run reads them; a key
    /// lookup's by its point plan, which `point_first` worked out already (`serve::point` keeps it by text: no parse on
    /// pgbench -S; not where a temporary table may stand for the lake's, as its run asks), else by tracing the statement,
    /// kept by its text (`pg_types::columns_kept`: a statement sent again parses nothing here). Nothing known: the plan's types.
    async fn shape_of(&self, sql: &str) -> Arc<crate::pg_types::Shape> {
        let executed = crate::set::executed(sql);
        let Ok(bound) = crate::vars::bound(executed.as_deref().unwrap_or(sql)) else { return Default::default() };
        let scope = self.scope();
        let written = match crate::path::current(&self.app.lake, &scope) {
            Some(_) => match crate::path::door(&self.app.lake, &bound, &Default::default(), &scope).await {
                Ok(placed) => std::borrow::Cow::Owned(placed),
                Err(_) => return Default::default(),
            },
            None => bound,
        };
        let scope = self.scope();
        if !crate::temp::mentioned(&written) {
            if let Ok(Some(p)) = crate::serve::plan(&self.app.lake, written.trim().trim_end_matches(';'), &scope).await {
                return Arc::new(p.shape(&scope));
            }
        }
        crate::pg_types::columns_kept(&self.app.lake, &written, &scope).await
    }

    /// The columns of a query that answered no rows and no schema, planned and not run, as the run read it (the door's text,
    /// its `$name`s bound, its macros expanded); an EXECUTE's statement with each `$i` as NULL, as Describe plans one.
    async fn planned_columns(&self, sql: &str, values: &Values, user: &str) -> PgWireResult<Arc<Schema>> {
        self.schema(&self.to_plan(sql, values, user).await?, user).await
    }

    /// The JSON plan of `query` (`explain::in_postgres_json`), planned as `planned_columns` plans one, or, with none, of the
    /// write that `text`, its EXPLAIN, explains.
    async fn plan_as_json(&self, query: Option<&str>, text: &str, values: &Values, user: &str) -> PgWireResult<Vec<RecordBatch>> {
        let sql = match query {
            Some(query) => crate::sys::planned(&self.to_plan(query, values, user).await?).map_err(self.err())?.to_string(),
            None => "SELECT 1".into(), // (a write's says no step below it)
        };
        let ctx = self.session(&sql, user).await?;
        let plan = crate::engine::planned(&ctx, &sql).await.map_err(self.err())?; // (told already that it may be: `text` ran first, `query::may_be_told`)
        crate::explain::in_postgres_json(&ctx.state(), query.map(|_| &plan), text).await.map_err(self.err())
    }

    /// `sql`, a query, as its run reads it, to be planned and not run (`planned_columns`).
    async fn to_plan(&self, sql: &str, values: &Values, user: &str) -> PgWireResult<String> {
        let executed = crate::set::executed(sql).map(|s| nulled(&s));
        let given = (!values.is_empty()).then(|| bound(sql, values)).transpose().map_err(self.err())?; // (a Bind's values written in, as its Describe plans them)
        let (text, _, _) = self.read_for_run(executed.as_deref().or(given.as_deref()).unwrap_or(sql), user).await?;
        let bound = crate::vars::bound(&text).map_err(self.err())?;
        crate::routines::expand(&self.app.lake, &bound, &self.scope()).await.map_err(self.err())
    }

    /// `run`, the notices its procedures send (what they print) sent first: psql shows NOTICE. They wait in the client's
    /// buffer (`feed`) and leave with the answer, in its one write (pgwire feeds an answer and writes it at ReadyForQuery):
    /// a write each, a DO that printed 8 lines took 9 writes, and a connection idle a while sends its first ones slowly
    /// (TCP's slow start after idle). `streams`: a query's answer past `query::stream_bytes` comes here as its plan makes
    /// it (`statement::query` arms the hand for rows), for a door that writes it before the next statement runs; what the statement
    /// says after its first row goes with its End (`rows_out`).
    /// `values`: a Bind's (`values_of`), moved into the statement's future.
    async fn told<C: Sink<PgWireBackendMessage> + Unpin + Send>(&self, client: &mut C, user: &str, sql: &str, values: Values, format: &Format, streams: bool) -> PgWireResult<Response> {
        let t0 = crate::clock::Instant::now();
        *self.ended.lock().unwrap() = None; // (an earlier statement's End: none. A collected answer's own count sets one, `response`)
        self.runs(t0, sql);
        let me = self.me.upgrade().expect("its connection holds it");
        let (u, q, f) = (user.to_string(), Arc::<str>::from(sql), format.clone());
        *self.text.lock().unwrap() = q.clone();
        self.signed().await?; // (`caught` reads who it is: `who`)
        // (boxed where it is made: a statement's future is big, and the scopes around it would each move it; `query::told`
        // takes it boxed)
        let statement = Box::pin(crate::temp::SESSION.scope(me.named(), Box::pin(async move { me.caught(&u, &q, &values, &f).await })));
        let node = self.app.lake.node.clone();
        // (stoppable for memory, `oom.rs`, until its answer is handed over; then its rest is, aside: `query::told`)
        let told = crate::panics::work(&self.app.lake.node, true, async move { crate::query::told(&node, statement, streams, statement_end).await });
        let (ended, said) = match told.await {
            Ok((crate::query::Told::Done(done), said)) => (Ok(Ok(done)), said),
            Ok((crate::query::Told::Handed(answer), said)) => (Err(answer), said),
            Err(panicked) => (Ok(Err(panicked)), vec![]),
        };
        for n in said {
            // (each with its own severity and code: a WARNING is a WARNING, a cut answer's among them, `answer::cut_said`)
            let _ = client.feed(notice(n)).await; // (a client gone: the answer fails too)
        }
        if ended.is_err() && crate::change_feed::watches(sql) {
            // (psql shows a query's rows at its end, and this one has none: said now, before the first)
            let _ = client.send(notice(crate::answer::Notice::notice(crate::change_feed::ON_AND_ON))).await;
        }
        let out = match ended {
            Ok(done) => done.unwrap_or_else(|m| Err(self.err()(anyhow::anyhow!(m)))),
            Err(answer) => {
                // (its columns as the client wrote the statement, read in the statement's session and sign-in: `shape_of`)
                let shape = Box::pin(crate::temp::SESSION.scope(self.named(), self.shape_of(sql))).await;
                let (rows, ended) = self.streamed(answer, &shape, format);
                *self.ended.lock().unwrap() = Some(ended);
                Ok(Response::Query(rows))
            }
        };
        if trace() {
            eprintln!("pg told: {} µs: {}", t0.elapsed().as_micros(), sql.chars().take(60).collect::<String>());
        }
        out
    }

    /// Its connection runs `sql` from `at` on (`pg_stat_activity`).
    fn runs(&self, at: crate::clock::Instant, sql: &str) {
        if let Some(c) = self.connection.get() {
            c.runs(at, sql);
        }
    }

    /// An answer handed to `told` as its plan makes it: its rows as DataRows, encoded a batch at a time as the client takes
    /// them, typed by the statement's columns (`shape_of`). One whose statement fails after its rows ends with that
    /// error, an ErrorResponse after them, never as if whole; a suspended portal holds it between Executes.
    fn streamed(&self, answer: crate::answer::Answer, shape: &crate::pg_types::Shape, format: &Format) -> (QueryResponse, crate::answer::Ended) {
        let schema = self.as_told(crate::pg_types::typed(&answer.schema, shape));
        let (info, types) = self.columns(&schema, &shape.places, &|i| format_of(format, i));
        let (each, marked, failed) = (info.clone(), schema.fields().clone(), self.err());
        let ended = crate::answer::Ended::default();
        let rows = futures::StreamExt::flat_map(answer.batches_then(ended.clone()), move |b| {
            stream::iter(match b {
                Ok(b) => each_row(&b, &marked, &types, |cols, i| {
                    let mut row = DataRowEncoder::new(each.clone());
                    for (c, f) in cols.iter().zip(each.iter()) {
                        encode(&mut row, c, i..i + 1, f.datatype())?;
                    }
                    Ok(row.take_row())
                }),
                Err(e) => vec![Err(failed(e))],
            })
        });
        (QueryResponse::new(info, rows), ended)
    }

    /// `fields`, an interval's text in this session's `IntervalStyle` (Rails sets `iso_8601` on every connection) and an instant's
    /// on its time zone's clock, as Postgres shows them: read only for an answer that has one.
    fn columns(&self, schema: &Schema, places: &[Option<Place>], format: &dyn Fn(usize) -> FieldFormat) -> (Arc<Vec<FieldInfo>>, Vec<DataType>) {
        let (info, mut types) = fields(schema, places, format);
        let interval = |f: &FieldInfo| matches!(*f.datatype(), Type::INTERVAL | Type::INTERVAL_ARRAY);
        let instant = info.iter().any(|f| matches!(*f.datatype(), Type::TIMESTAMPTZ | Type::TIMESTAMPTZ_ARRAY));
        let Some(session) = (instant || info.iter().any(interval)).then(|| self.named()).flatten() else { return (info, types) };
        if let Some(zone) = instant.then(|| crate::set::clock_by(&session.at, &session.name)).flatten() {
            types = types.iter().map(|t| crate::zones::relabelled(t, "+00:00", &zone)).collect();
        }
        let Some(style) = info.iter().any(interval).then(|| crate::set::shown_by(&session.at, &session.name, "intervalstyle")).flatten() else { return (info, types) };
        let mut options = pgwire::types::format::FormatOptions::default();
        options.interval_style = style;
        let options = Arc::new(options);
        (Arc::new(info.iter().cloned().map(|f| if interval(&f) { f.with_format_options(options.clone()) } else { f }).collect()), types)
    }

    /// A new statement while this node stops: refused, so it goes to another node, as a new connection does (`drain.rs`).
    /// A statement of a transaction at work is taken instead (`txn::taken_in_stop`, ADR-079).
    fn stopping(&self) -> PgWireResult<Option<crate::node_state::Busy>> {
        let d = &self.app.lake.node.drain;
        if !d.draining() {
            return Ok(None); // (one atomic load outside a drain)
        }
        if let Some(n) = self.named() {
            if let Some(b) = crate::txn::taken_in_stop(d, &n.at, &n.name) {
                return Ok(Some(b));
            }
        }
        Err(PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), "57P01".into(), "this node is stopping: connect to another node".into()))))
    }

    /// `run`, a panic in it answered as an error (`panics.rs`). An error fails the open transaction as the client is told it (`Pg::refused`).
    async fn caught(&self, user: &str, sql: &str, values: &Values, format: &Format) -> PgWireResult<Response> {
        if let Some(b) = self.stopping()? {
            *self.taken.lock().unwrap() = Some(b); // (held until this message's answer is written: `ready`, ADR-079)
        }
        // (boxed where it is made, as each statement future here is: moved by value through `panics::door`,
        // `audit::statement` and `authored::door`, its 100 KB and more were copied at each, 60% of a remembered answer's
        // instructions at this door)
        let answered = Box::pin(self.run(user, sql, values, format));
        let run = async { crate::panics::door(&self.app.lake.node, answered).await.unwrap_or_else(|m| Err(self.err()(anyhow::anyhow!(m)))) };
        let by = self.who();
        match self.fetched.swap(false, std::sync::atomic::Ordering::Relaxed) {
            false => crate::audit::statement(&self.app, Some(&by), sql, run).await,
            true => crate::audit::fetched(Box::pin(crate::audit::statement(&self.app, Some(&by), sql, run))).await,
        }
    }

    /// Whoever signed in on this connection (nobody, before).
    /// An error in the words this connection's sign-in may read (`worded`).
    /// The language this session set itself (`set::own_language`). The port's sessions read Pondra's SQL otherwise,
    /// whatever the node's language: it is the Postgres SQL its clients' drivers write.
    fn language(&self) -> Option<&'static str> {
        crate::temp::SESSION.sync_scope(self.named(), crate::set::own_language)
    }

    /// A statement in `language` (`language` above, as the message came) as Pondra's SQL (`statement::in_language`), then with
    /// the installed extensions' clauses read into Pondra's SQL: the language first, a clause after it (`clauses::read`, P1).
    async fn in_language(&self, language: Option<&str>, sql: &str) -> PgWireResult<String> {
        let read = language.map_or(Ok(None), |l| crate::statement::in_language(l, sql)).map_err(self.err())?;
        let read = read.unwrap_or_else(|| sql.to_string());
        if crate::extension::no_clauses(&self.app.lake) {
            return Ok(read);
        }
        // (in the session: its `statement_timeout` bounds the parts' time. A refusal is the statement's: audited, and it fails the
        // transaction, as `statement::read_text` has it)
        let who = self.who();
        let clauses = async {
            match crate::statement::clauses_read(&self.app, &read, Some(&who)).await {
                Err(e) => crate::routines::guarded(&self.app, Some(&who), self.scope().shows_code(), &read, async move { Err(e) }).await,
                read => read,
            }
        };
        let clauses = crate::temp::SESSION.scope(self.named(), Box::pin(clauses)).await.map_err(self.err())?;
        Ok(clauses.unwrap_or(read))
    }

    fn err(&self) -> impl Fn(anyhow::Error) -> PgWireError + Send + Sync + 'static {
        let scope = self.scope();
        move |e| worded(scope.told(e), scope.shows_code())
    }

    /// The name this connection's statements run under, as `current_user` and the catalog say it: the name it gave, or, when
    /// a token signed it in, the token's principal's, which may be another (a token signs in its own principal under any
    /// name: `signin`).
    fn user_of<C: ClientInfo>(&self, client: &C) -> String {
        self.named.lock().unwrap().clone().unwrap_or_else(|| client.metadata().get("user").cloned().unwrap_or_default())
    }

    fn who(&self) -> crate::auth::Principal { self.who.lock().unwrap().clone().unwrap_or_else(|| crate::auth::Principal::of(crate::auth::Role::None)) }

    /// `who`'s scope alone (what a path asks: its branch, its door), without copying the whole principal.
    fn scope(&self) -> crate::rights::Scope { self.who.lock().unwrap().as_ref().map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None).scope, |p| p.scope.clone()) }

    /// Signed in as `who`, checked again as `again` says (the nodes' own and an open lake's anyone: never).
    fn signed_in(&self, who: crate::auth::Principal, again: Option<Again>) {
        let token = matches!(again, Some(Again::Token(_)));
        *self.named.lock().unwrap() = token.then(|| who.name.clone()).filter(|n| !n.is_empty());
        let again = again.filter(|_| !who.operator);
        *self.who.lock().unwrap() = Some(who);
        *self.again.lock().unwrap() = again;
    }

    /// Whoever signed in, as a statement runs: `who`, its sign-in checked again once who may do what changed since it was
    /// made, or its credential ended (`Principal::again`: one load and a compare), with its role and grants as they are now.
    /// One that no longer signs in ends the connection (FATAL 28000), as Postgres ends a session whose role can't go on.
    async fn signed(&self) -> PgWireResult<crate::auth::Principal> {
        let who = self.who();
        if !who.stale(&self.app.lake) {
            return Ok(who);
        }
        let Some(again) = self.again.lock().unwrap().clone() else { return Ok(who) };
        match Box::pin(who.again(&self.app, || self.sign_in_again(again))).await { // (boxed: a statement's future doesn't carry a sign-in's)
            None => Ok(who),
            Some(Ok(p)) => {
                *self.who.lock().unwrap() = Some(p.clone());
                Ok(p)
            }
            Some(Err(why)) => {
                *self.who.lock().unwrap() = None;
                Err(fatal(who.signed_out(&why)))
            }
        }
    }

    /// `signed`'s sign-in, due: whoever `again` signs in now (an open lake's anyone: as it was), or why it can't.
    async fn sign_in_again(&self, again: Again) -> std::result::Result<crate::auth::Principal, String> {
        let lake = &self.app.lake;
        match &again {
            Again::Open => match self.app.open().await {
                true => Ok(self.who()),
                false => Err("the lake now signs its users in (CREATE USER, or a token): connect again and sign in".into()),
            },
            Again::Token(credential) => crate::signin::again(&self.app, credential).await,
            // (a password signed it in, so it had a verifier: none now, or none then, signs no one in)
            Again::User { user, verifier } => match crate::users::verifier(lake, user).await {
                Some(v) if Some(&v) == verifier.as_ref() => match crate::users::principal(lake, user).await {
                    Ok(p) => Ok(crate::signin::placed(&self.app, p).await), // (its branch kept, as at every sign-in)
                    Err(e) => Err(format!("{e:#}")),
                },
                None => Err("it can't sign in any more (dropped, or NOLOGIN)".into()),
                Some(_) => Err("its password was changed".into()),
            },
        }
    }

    /// `COPY … TO STDOUT`: the rows, one COPY message each.
    async fn copy_out(&self, c: Copy) -> PgWireResult<Response> {
        let sql = match &c.query {
            Some(q) => q.clone(),
            None if c.columns.is_empty() => format!("SELECT * FROM {}", c.table),
            None => format!("SELECT {} FROM {}", c.columns.iter().map(|c| crate::text::quoted(c)).collect::<Vec<_>>().join(", "), c.table),
        };
        let scope = self.scope();
        let (batches, ran) = self.copied(&sql, &scope).await.map_err(self.err())?; // (its rows are the answer)
        let schema = match batches.first() {
            Some(b) => b.schema(),
            None => self.schema(&ran, "").await?,
        };
        // (typed as RowDescription types an answer, so binary COPY sends a jsonb's version byte and a uuid's 16 bytes)
        let schema = crate::pg_types::typed(&schema, &*self.shape_of(&sql).await); // (from its text as it came, as an answer's: the text it ran has a `::uuid` as a function's call)
        let binary = c.format == "binary";
        let (info, types) = self.columns(&schema, &[], &|_| if binary { FieldFormat::Binary } else { FieldFormat::Text });
        let pg_types: Vec<Type> = info.iter().map(|f| f.datatype().clone()).collect();
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        if let Err(left_out) = c.lines.names(&names) {
            // (its column list may leave out one that its table has: only one that the table, or the query, hasn't is 42703)
            let all: Vec<String> = match c.columns.is_empty() {
                true => names,
                false => Box::pin(self.planned_columns(&format!("SELECT * FROM {}", c.table), &Values::new(), "")).await?.fields().iter().map(|f| f.name().clone()).collect(),
            };
            let table = c.query.is_none().then(|| crate::text::object_of(&c.table));
            c.lines.known(table.as_deref(), &all, &scope).map_err(self.err())?;
            return Err(self.err()(left_out));
        }
        let mut header = bytes::BytesMut::new();
        if c.lines.header != crate::pg_copy::Header::No {
            names.iter().enumerate().for_each(|(i, name)| c.lines.write(&mut header, (i, names.len()), Some(name.as_bytes()), false));
        }
        let quoted = names.iter().map(|n| c.lines.quotes(n));
        let mut out = CopyRows {
            binary: binary.then(|| CopyEncoder::new_binary(info.clone())),
            columns: info.iter().cloned().zip(quoted).collect(),
            lines: c.lines,
            at: 0,
            value: Default::default(),
            line: Default::default(),
        };
        let marked = schema.fields().clone();
        let count = batches.iter().map(|b| b.num_rows() as u64).sum();
        *self.ended.lock().unwrap() = Some(Arc::new(std::sync::Mutex::new(Some(crate::answer::Status { rows: Some(count), ..Default::default() })))); // (its tag's: `copied_out`)
        let mut rows = batches.into_iter().flat_map(move |b| each_row(&b, &marked, &types, |cols, i| {
            for (col, t) in cols.iter().zip(&pg_types) {
                encode(&mut out, col, i..i + 1, t)?;
            }
            Ok(out.take())
        }));
        // (the header goes in with the first row; a binary COPY's is in its first row's already, as pgwire writes it: with no
        // row, it is a message of its own)
        let first = match rows.next() {
            Some(Ok(row)) if !header.is_empty() => Some(Ok(CopyData::new([header.freeze(), row.data].concat().into()))),
            None if binary => Some(Ok(CopyData::new(bytes::Bytes::from_static(b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0")))),
            None if !header.is_empty() => Some(Ok(CopyData::new(header.freeze()))),
            row => row,
        };
        let data = stream::iter(first.into_iter().chain(rows));
        Ok(Response::CopyOut(CopyResponse::new(if binary { 1 } else { 0 }, schema.fields().len(), data)))
    }

    /// A `COPY … TO STDOUT`'s query's rows, as the statement path runs a plain query (`statement::plain_of`: its `$name`s
    /// bound, its macros expanded, its names placed; then `statement::query`), with the text it ran (its columns, when it
    /// has no rows). Taken whole (`Takes::Rows`): never handed to `told` as DataRows, which a COPY's client doesn't read, and
    /// kept in no results cache, as before. What `plain_of` doesn't take runs as before (`App::query`).
    async fn copied(&self, sql: &str, scope: &crate::rights::Scope) -> anyhow::Result<(Vec<RecordBatch>, String)> {
        match crate::statement::plain_of(&self.app, sql, scope).await? {
            Some((_, one)) => {
                let answer = crate::statement::query(&self.app, &one, &crate::statement::How::NONE, false, scope, crate::answer::Takes::Rows).await?;
                Ok((crate::statement::whole(answer).await?.rows, one.text))
            }
            None => Ok((crate::app::answering(crate::headings::written(sql), self.app.query(sql, None, scope)).await?, sql.to_string())),
        }
    }

    /// `copy_in`, in the connection's session, as whoever signs in now.
    async fn copy_from<C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send>(&self, client: &mut C, sql: &str, c: Copy) -> PgWireResult<Response> {
        self.runs(crate::clock::now(), sql);
        self.signed().await?;
        crate::temp::SESSION.scope(self.named(), self.copy_in(client, sql, c)).await
    }

    /// `COPY t FROM STDIN` (`sql`, as the client sent it): what is to come, noted on the connection (`copy_data` gathers
    /// it). It is a statement, held from here to its end as `caught` holds one (`audit::Held`): refused while this node
    /// stops, in its user's quota and timeout, one line of the audit log and of `pondra.history` as it ends, or now if it
    /// is refused; and counted by the drain until it ends, as an answer sent in pieces is (`Drain::carried`).
    async fn copy_in<C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send>(&self, client: &mut C, sql: &str, c: Copy) -> PgWireResult<Response> {
        let _taken = self.stopping()?; // (the pending COPY holds its own `carried` and `talking` marks until it ends, below: this one ends here)
        let mut held = crate::audit::Held::new::<PgWireError>(&self.app, &self.who(), sql).await?;
        let (begun, unseen) = crate::rights::noting(self.copy_begun(client, c)).await; // (a table it can't see: refused in the audit log)
        held.told_unseen(unseen);
        let (copy, n, kept) = begun.inspect_err(|e| held.end(Some(said(e))))?;
        let busy = self.app.lake.node.drain.carried(); // (this call's own `busy` is held: `go_on`, `on_execute`)
        let format = i8::from(copy.format == "binary"); // (each column's, as the client reads it before it sends its rows)
        *self.copy.lock().unwrap() = Some(Pending { ends: crate::pg_copy::RowEnds::of(&copy.lines), copy, data: vec![], headed: false, rows: 0, lines: 0, seq: 0, job: uuid::Uuid::new_v4().to_string(), ended: false, held, _busy: busy, _talking: crate::txn::talking(self.named()), kept, kept_bytes: 0 });
        Ok(Response::CopyIn(CopyResponse::new(format, n, stream::empty())))
    }

    /// `copy_in`'s checks: the COPY with its table resolved, how many columns it sends, and the open transaction that keeps
    /// its rows (`txn::copy_kept`), if one does.
    async fn copy_begun<C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send>(&self, client: &mut C, c: Copy) -> PgWireResult<(Copy, usize, Option<String>)> {
        crate::write::parse(&format!("INSERT INTO {} SELECT 1", c.table)).ok_or_else(|| self.err()(anyhow::anyhow!("COPY: no table {}", c.table)))?; // (a name SQL takes)
        let placed = crate::path::table(&self.app.lake, &c.table, &self.scope()).await.map_err(self.err())?; // (as the session's path places it: an agent's `t` is its branch's, step 6 piece 6d-2)
        let placed = crate::text::object_of(&placed); // (by its name, not as SQL writes it: `"Vv"` is Vv, `"public"."vv"` is public.vv)
        if let Ok(rules) = crate::temp::rules_of(&placed) {
            // (this session's temporary table shadows a lake's of the name, and takes a COPY as it takes an INSERT: with no right
            // asked, in a READ ONLY transaction too, which a word that writes nothing goes through)
            crate::txn::gate(&self.app.lake, "SELECT").map_err(self.err())?;
            let n = c.fills(&placed, &rules, &self.scope()).map_err(self.err())?.len();
            return Ok((Copy { table: placed, temporary: true, ..c }, n, None));
        }
        crate::writer::may(&self.who(), &crate::auth::catalog_name(&placed), None, deletes(&c)).map_err(self.err())?; // (the caller's rights before anything else: the row doors' one check)
        // In a transaction its rows are the transaction's, kept as an INSERT's (step 10, T4: `txn::copy_kept`), and into a keyed
        // table each replaces its key's at COMMIT (T7: `txn::copied`). Into a merge table they go to the log as they come (as DDL that
        // can't be kept does, ADR-067 §7), and a notice says it ran at once. READ ONLY and a failed transaction refuse the COPY
        // (25006, 25P02).
        crate::txn::gate(&self.app.lake, &format!("COPY {} FROM STDIN", c.table)).map_err(self.err())?;
        let (other, table) = crate::ddl::resolve(&self.app.lake, &placed).await.map_err(self.err())?;
        // (sent with others and no BEGIN: its rows go to the log as they come, as they do sent alone, once what those wrote has landed)
        crate::txn::apart(&self.app).await.map_err(self.err())?;
        if other.is_some() {
            // (another database's table: its rows go to its own leader a chunk at a time, `Writer::open`. A transaction here
            // doesn't keep them yet: into an agent's own branch it runs at once with a notice, `txn::on_branch`, step 6 piece
            // 6d-2 D; into any other database's, it is refused)
            if crate::txn::open() {
                let Some(note) = crate::txn::on_branch("COPY", &placed, &self.scope()).map_err(self.err())? else {
                    return Err(self.err()(crate::codes::coded("0A000", format!("COPY into another database's table ({placed}) runs outside a transaction for now: run it with autocommit on"))));
                };
                let _ = client.feed(PgWireBackendMessage::NoticeResponse(graded(ErrorInfo::new("NOTICE".into(), "00000".into(), note.into())))).await; // (written with CopyInResponse: `told`)
            }
            let writer = copy_writer(&self.app, self.who(), &placed, deletes(&c)).await.map_err(|r| self.err()(r.into()))?;
            let n = c.fills(&placed, writer.rules(), &self.scope()).map_err(self.err())?.len();
            return Ok((Copy { table: placed, ..c }, n, None));
        }
        // (into a table this transaction renamed: its renames at once first, and the COPY kept as into any table: T3c)
        if let Some(note) = Box::pin(crate::txn::renamed_first(&self.app, &table)).await.map_err(self.err())? {
            let _ = client.feed(PgWireBackendMessage::NoticeResponse(graded(ErrorInfo::new("NOTICE".into(), "00000".into(), note.into())))).await;
        }
        let kept = crate::txn::copy_kept(&self.app.lake, &table).await.map_err(self.err())?;
        if kept.is_none() && crate::txn::open() {
            crate::txn::counts_for_all(&self.app.lake, &table).await.map_err(self.err())?;
            // (into a table this transaction made, which nobody else sees: made at once first, as before, `txn::made_at_once`)
            let ran = match crate::txn::made_in(&self.app.lake, &table) {
                Some(_) => Box::pin(crate::txn::made_at_once(&self.app, &[])).await.map_err(self.err())?,
                None => None,
            };
            let mut note = COPIED_AT_ONCE.to_string();
            if let Some(ran) = ran {
                note += &format!(". So did {ran} before it in this transaction");
            }
            let _ = client.feed(PgWireBackendMessage::NoticeResponse(graded(ErrorInfo::new("NOTICE".into(), "00000".into(), note.into())))).await; // (written with CopyInResponse: `told`)
        }
        // (the caller's rights first, as every row door asks them (`writer::may`), and again for each chunk (`load`): a
        // keyed table's rows replace their keys', UPDATE too; a `_deleted` column named may delete them: S11)
        let writer = copy_writer(&self.app, self.who(), &table, deletes(&c)).await.map_err(|r| self.err()(r.into()))?;
        let n = c.fills(&table, writer.rules(), &self.scope()).map_err(self.err())?.len();
        Ok((Copy { table, ..c }, n, kept))
    }

    /// Rows a COPY FROM sent, up to the last whole line (`all`: everything), into the table's log. Nothing is read
    /// past the data's end marker.
    async fn load(&self, p: &mut Pending, all: bool) -> PgWireResult<()> {
        if p.ended {
            return Ok(());
        }
        let err = self.err();
        let binary = p.copy.format == "binary";
        if binary && !p.headed {
            let header = crate::pg_copy::header(&p.data).map_err(&err)?;
            p.data.drain(..header);
            p.headed = true;
        }
        let cut = match binary {
            _ if all => p.data.len(),
            true => crate::pg_copy::tuples_end(&p.data),
            false => p.ends.end(&p.data, p.copy.format == "csv"),
        };
        let mut chunk: Vec<u8> = p.data.drain(..cut).collect();
        if !binary {
            p.ends.taken(cut);
            if let Some(end) = crate::pg_copy::data_end(&chunk, &p.copy.lines, p.ends.cr).map_err(&err)? {
                chunk.truncate(end);
                p.ended = true;
                p.data.clear(); // (what comes after the marker is not read)
            }
        }
        // (data that ends without its header line matches no HEADER MATCH: read below, and refused there)
        let unmatched = p.lines == 0 && (all || p.ended) && p.copy.lines.header == crate::pg_copy::Header::Match;
        if chunk.is_empty() && !unmatched {
            return Ok(()); // (no whole line yet, or the marker comes first)
        }
        // (text and CSV read Postgres's UTF-8 only: a chunk that isn't is refused before any line is read. A binary one has no
        // text of its own: each of its texts is read so, `pg_values::field_text`)
        let text = match binary {
            true => "",
            false => crate::pg_bytea::checked_utf8(&chunk).map_err(|b| err(crate::codes::coded(b.code, b.message)))?,
        };
        // Each chunk is written by the caller as it is now: signed in again once who may do what changed (`signed`: one
        // signed out ends here), its rights asked again (`writer::may`), and the table's entry as it is now.
        let who = self.signed().await?;
        let author = p.held.author(&who); // (who made these rows, under the COPY's statement id, W1: `txn::copied`, and its Src)
        let scope = who.scope.clone();
        let table = p.copy.table.clone();
        // (a temporary table is the session's, in its memory: no writer of the lake's puts its rows)
        let writer = match p.copy.temporary {
            true => None,
            false => Some(crate::temp::SESSION.scope(self.named(), copy_writer(&self.app, who, &table, deletes(&p.copy))).await.map_err(|r| err(r.into()))?),
        };
        let rules = match &writer {
            Some(w) => w.rules().clone(),
            None => crate::temp::SESSION.sync_scope(self.named(), || crate::temp::rules_of(&table)).map_err(&err)?,
        };
        let given = p.copy.fills(&table, &rules, &scope).map_err(&err)?;
        let schema = Arc::new(Schema::new(given.iter().map(|c| rules.schema.field_with_name(c).cloned()).collect::<Result<Vec<_>, _>>().map_err(|e| err(e.into()))?)); // (SQL's names: ADR-022)
        // each chunk as text columns, read as its format says (`pg_copy::Chunk`, a binary one's `pg_copy::tuples`);
        // `pg_copy::typed` makes them the table's types
        let data = crate::pg_copy::Chunk { text, how: &p.copy.lines, first: p.lines == 0, cr: p.ends.cr };
        let before = p.lines;
        let refused = |r: crate::pg_copy::Refused| {
            let line = r.context(&table, before);
            in_line(err(r.error), line)
        };
        let columns = match binary {
            true => {
                let types: Vec<Type> = schema.fields().iter().map(|f| column_type(&rules, f)).collect();
                let (columns, ended) = crate::pg_copy::tuples(&chunk, &given, |c, raw| crate::pg_values::field_text(&types[c], raw)).map_err(refused)?;
                p.ended = ended;
                columns
            }
            false => data.columns(&given).map_err(refused)?,
        };
        if !all {
            let rows = columns.first().map_or(0, |c| c.len());
            p.lines += if binary { rows } else { data.lines(rows) };
        }
        if columns.first().is_none_or(|c| c.is_empty()) {
            return Ok(()); // (a header alone is nothing to load)
        }
        // (`'A0EE…'` in a uuid column as Postgres reads it; in the session, whose time zone a TIMESTAMPTZ's text is read in)
        let read = |columns: &[ArrayRef], schema: &Arc<Schema>| crate::temp::SESSION.sync_scope(self.named(), || crate::rules::typed::spelled(&rules, crate::pg_copy::typed(columns, schema)?, true));
        let b = read(&columns, &schema).map_err(|e| {
            // (which value it was is asked only now: the columns are read whole)
            let one = |c: usize, values: ArrayRef| read(&[values], &Arc::new(schema.project(&[c])?)).map(|_| ());
            let misread = if binary { crate::pg_copy::misread_tuple(&columns, &given, one) } else { data.misread(&columns, &given, one) };
            misread.map_or_else(|| err(e), refused)
        })?;
        drop(columns); // (their text, up to 32 MB, isn't kept while the rows are written)
        let left_out = crate::rules::left_out(&rules, &given); // (the columns not given take their DEFAULT, or are null)
        let rows = crate::rules::Rows::Named(b, left_out);
        // (each chunk is one set, committed as it comes: a COPY of up to 32 MB is written whole or not at all, as Postgres's
        // is; a longer one refused past its first chunk keeps the chunks before it, and says so, `written_before`. Without a
        // column list, its fields fill the columns by this node's order, which the leader checks: `log::placed_for`, 11-07
        // audit M1)
        let placed = writer.as_ref().filter(|_| p.copy.columns.is_empty()).map(|w| (table.clone(), w.meta().placed()));
        p.rows += match (&writer, &p.kept) {
            (None, _) => crate::temp::SESSION.scope(self.named(), crate::temp::load(&self.app, &table, rows, &scope)).await.map_err(&err)?,
            // (in a transaction: its rows, kept until COMMIT, under the order they were put by, as an INSERT's, a keyed
            // table's each replacing its key's: `txn::copied`)
            (Some(writer), Some(id)) => {
                // (shaped in the session, whose transaction may count an identity of its own, `txn::own_counter`, and holds the
                // parents its rows name)
                let shaped = crate::temp::SESSION.scope(self.named(), writer.shape(rows)).await.map_err(|r| err(r.into()))?;
                let n = shaped.rows().num_rows() as u64;
                let kept = crate::log::placed_as(placed, crate::txn::copied(&self.app.lake, &table, shaped, writer.rules(), id, &mut p.kept_bytes, &author));
                crate::temp::SESSION.scope(self.named(), kept).await.map_err(&err)?;
                n
            }
            (Some(writer), None) => {
                let src = crate::log::Src { producer: format!("copy:{}", p.job), seq: p.seq + 1, prev: None, door: false, for_table: None, by: Some(author.clone()), keys: None };
                let queued = crate::log::placed_as(placed, writer.put(rows, src)).await.map_err(|r| err(r.into()))?;
                let n = queued.rows.rows().num_rows() as u64;
                queued.ack.await.map_err(&err)?;
                n
            }
        };
        p.seq += 1;
        Ok(())
    }

    /// A query's result columns, without running it.
    async fn schema(&self, sql: &str, user: &str) -> PgWireResult<Arc<Schema>> {
        let sql = crate::sys::planned(sql).map_err(self.err())?;
        let ctx = self.session(&sql, user).await?;
        planned_schema(&ctx, &sql).await.map_err(self.err())
    }

    /// Where a Describe's plan error `e` stood in the text the client sent, `client`: its probe moved each `$i` (to NULL,
    /// `nulled`, or to its value), so `raw`, the text it probed, is planned again as it stands, each `$i` a placeholder,
    /// and where that plan refuses it in the same words, its spot is the error's. Only where `raw` is the client's text (a
    /// last `;` dropped at most). On an error's way out only (E1).
    async fn spot_of(&self, e: &anyhow::Error, client: &str, raw: &str) -> Option<usize> {
        let sql = crate::sys::planned(raw).ok().filter(|sql| sql == raw && client.starts_with(raw))?;
        let again = planned_schema(&self.session(&sql, "").await.ok()?, &sql).await.err()?;
        let words = |e: &anyhow::Error| crate::codes::answer(e, false);
        (words(&again) == words(e)).then(|| crate::engine::spot(&again)).flatten().and_then(|place| crate::codes::position(raw, Some(place)))
    }

    /// A session for `sql`; with Postgres's catalog, its functions and its `information_schema`
    /// when it reads them (`pg_catalog.rs`).
    async fn session(&self, sql: &str, user: &str) -> PgWireResult<datafusion::prelude::SessionContext> {
        let who = self.signed().await?; // (planned for its sign-in: `query::session_for`)
        let ctx = crate::query::session_for(&self.app.lake, sql, "", None, &who.scope).await.map_err(self.err())?;
        if crate::pg_catalog::wanted(sql) {
            crate::pg_catalog::register(&ctx, &self.app.lake, if user.is_empty() { "pondra" } else { user }, sql).await.map_err(self.err())?;
        }
        Ok(ctx)
    }
}

/// The columns `sql`'s plan in `ctx` answers, refused as its run would be; its error as the planner says it (where it stood
/// in `sql`: `engine::spot`).
async fn planned_schema(ctx: &datafusion::prelude::SessionContext, sql: &str) -> anyhow::Result<Arc<Schema>> {
    let df = crate::engine::sql(ctx, sql).await?;
    Ok(Arc::new(crate::query::described(ctx, df.logical_plan())?.as_arrow().clone()))
}

/// psql, JDBC and SQLAlchemy ask for a few Postgres-only things on connect (`pg_said`), as Describe reads them.
fn pg_dialect(lake: &crate::store::Lake, sql: &str, user: &str, scope: &crate::rights::Scope) -> String { pg_said(sql, user, || crate::pg_catalog::schema_of(crate::path::current(lake, scope).as_ref())).0.into_owned() }

/// `sql` as Pondra reads what only Postgres says (what psql, JDBC and SQLAlchemy ask on connect, a driver's catalog query,
/// a write's `current_user` or `'s'::regclass`: H1): trimmed, Postgres's catalog rewritten where it is read
/// (`pg_catalog::rewrite`: `current_user` as `user`, `current_schema()` as `schema`, asked only then), `version()` as
/// Postgres's, ADBC's list of types. With whether the rewrite changed it (`pg_catalog::speaking_as`). A text with none of
/// these comes back borrowed: nothing allocated (pgbench -S, L3).
fn pg_said<'a>(sql: &'a str, user: &str, schema: impl FnOnce() -> String) -> (std::borrow::Cow<'a, str>, bool) {
    use std::borrow::Cow;
    let sql = sql.trim().trim_end_matches(';');
    let (mut said, rewritten) = match crate::pg_catalog::wanted(sql) {
        true => {
            // (a driver's own catalog query Pondra answers in its own words: asyncpg's type lookup)
            let driver = crate::pg_catalog::driver_query(sql);
            let r = crate::pg_catalog::rewrite(driver.as_deref().unwrap_or(sql), user, &schema());
            let changed = r != sql;
            (Cow::Owned(r), changed)
        }
        false => (Cow::Borrowed(sql), false),
    };
    if said.eq_ignore_ascii_case("select version()") {
        said = Cow::Borrowed("SELECT version() AS version"); // (the column's name in Postgres)
    }
    if said.contains("typreceive") {
        // (the ADBC driver's list of types: receive functions are names here, not function ids)
        said = Cow::Owned(said.replace("(typreceive != 0 OR typsend != 0)", "true").replace("typreceive::TEXT", "typreceive"));
    }
    if said.contains("version()") {
        said = Cow::Owned(said.replace("version()", "'PostgreSQL 16.0 (Pondra on Apache DataFusion)'")); // (current_schema() and current_database() are `path::door`'s, at every door)
    }
    (said, rewritten)
}

/// Does `sql` begin with SELECT (past a comment), so a key lookup may answer it (`serve::point` reads no other)?
fn looks_up(sql: &str) -> bool { crate::text::first_word(sql).get(..6).is_some_and(|w| w.eq_ignore_ascii_case("select")) }

/// What a statement that sent no rows did, as Postgres's command tag says it (L1): its kind (`Status::kind`; an installed
/// extension's statement may say none: then its first word), its count where the kind counts (MOVE's rows moved, else the
/// write's `rows`, 0 when it said none), as a transaction's start or end where it began or ended one (`Status::txn`: the
/// status byte, as `routines::one` says a transaction's word changed it).
fn done(status: &crate::answer::Status, sql: &str) -> Response {
    if status.kind.is_none() && says_nothing(sql) {
        return Response::EmptyQuery; // (only comments: Postgres's EmptyQueryResponse, D6)
    }
    let kind = status.kind.clone().unwrap_or_else(|| Kind::new(crate::text::first_words(sql, 1).concat()));
    let rows = status.written().unwrap_or(0);
    let tag = tag(&kind, Some(rows));
    match status.txn {
        Some(crate::answer::Txn::Started) => Response::TransactionStart(tag),
        Some(crate::answer::Txn::Ended) => Response::TransactionEnd(tag),
        None => Response::Execution(tag),
    }
}

/// Is `sql` only comments, blanks and `;`s (`/* c */ ;`), no statement at all? Read past each, nothing allocated.
fn says_nothing(sql: &str) -> bool {
    let mut s = crate::text::first_word(sql);
    while let Some(rest) = s.strip_prefix(';') {
        s = crate::text::first_word(rest);
    }
    s.is_empty()
}

/// The tag rows go out under, before the count pgwire adds, where their kind counts and isn't SELECT: FETCH, a
/// RETURNING's `INSERT 0`, `UPDATE`, `DELETE`, `MERGE`. None: pgwire's SELECT.
fn rows_tag(kind: Option<&Kind>) -> Option<String> { kind.filter(|k| k.counts() && k.words() != "SELECT").map(Kind::prefix) }

/// The commands whose rows Postgres sends under their word alone, with no count.
const UNCOUNTED: [&str; 2] = ["SHOW", "EXPLAIN"];

/// Which of `UNCOUNTED` the statement `sql` is, if one.
fn uncounted(sql: &str) -> Option<&'static str> {
    let word = crate::text::first_word(sql);
    UNCOUNTED.into_iter().find(|u| word.get(..u.len()).is_some_and(|w| w.eq_ignore_ascii_case(u)))
}

/// The end of rows sent under `tag`, `sent` of them.
fn rows_end(tag: &str, sent: usize) -> PgWireBackendMessage {
    let end = match UNCOUNTED.contains(&tag) {
        true => Tag::new(tag),
        false => Tag::new(tag).with_rows(sent),
    };
    PgWireBackendMessage::CommandComplete(end.into())
}

/// How many values `sql` takes: its highest `$n`, one in a string or a comment not counted. None for a PREPARE's and a routine's,
/// whose `$n` are their body's own: a Bind may bring any number, and brings none.
fn takes(sql: &str) -> Option<usize> {
    if !sql.contains('$') {
        return Some(0);
    }
    // (its first letter first: a pool's client sends each statement as a new one)
    let words = if crate::text::first_word(sql).starts_with(['p', 'P', 'c', 'C']) { crate::text::first_words(sql, 5) } else { vec![] };
    let is = |w: &str| words.first().is_some_and(|first| first == w);
    let routine = |w: &String| ["FUNCTION", "PROCEDURE", "MACRO"].contains(&w.as_str());
    match is("PREPARE") || is("CREATE") && words.iter().any(routine) {
        true => None,
        false => Some(crate::text::numbered(sql).iter().map(|(_, n)| *n).max().unwrap_or_default()),
    }
}

/// A Bind of `values` values to the statement `name`, which takes another number of them.
fn misfit(values: usize, name: &str, takes: usize) -> PgWireError {
    error("08P01", format!("bind message supplies {values} parameters, but prepared statement \"{}\" requires {takes}", as_sent(name)))
}

/// `sql` with each `$i` as NULL, as Describe plans a statement it hasn't the values of (each `$i` once: `$1` is not the
/// start of `$10`): Describe's probes and `planned_columns`.
fn nulled(sql: &str) -> String {
    let edits = crate::text::numbered(sql).into_iter().filter(|(_, i)| *i > 0).map(|(r, _)| (r.start, r.end, "NULL".to_string())).collect();
    crate::text::spliced(sql, edits).unwrap_or_else(|| sql.to_string())
}

/// Postgres's command tag for a statement of `kind` that changed or sent `rows` (`INSERT 0 3`, `UPDATE 2`, `CREATE TABLE`).
fn tag(kind: &Kind, rows: Option<u64>) -> Tag {
    let mut t = Tag::new(kind.words());
    if kind.words() == "INSERT" {
        t = t.with_oid(0);
    }
    match (kind.counts(), rows) {
        (true, Some(n)) => t.with_rows(n as usize),
        _ => t,
    }
}

/// Postgres's `SHOW` of a setting: what the session set, or what clients expect (a name no setting has is refused by the
/// front). Every other statement is the statement path's: a transaction's word answered here would begin or end nothing.
fn session_command(sql: &str) -> Option<Response> {
    let word = crate::text::first_word(sql).split_whitespace().next()?;
    if !word.eq_ignore_ascii_case("SHOW") {
        return None; // (no word upper-cased, L3)
    }
    let (name, column) = show_column(sql)?;
    // (a SHOW the registry refuses, 1.1's SHOW PIPELINES, is the front's to refuse: `refusals.rs`)
    if crate::routines::show(sql).is_some() || shows_create(sql) || crate::refusals::refusal_in(crate::registry::get(), sql).is_some() {
        return None;
    }
    // (a setting a session may set, as SHOW says it everywhere: `set::now`; but the language, which a session here
    // reads as Pondra's SQL until it sets its own, whatever the node's: `set::own_language`)
    let now = match name.as_str() {
        "language" => crate::set::shown(&name).or(Some("pondra".into())),
        _ => crate::set::now(&column).or_else(|| crate::pg_catalog::setting(&column)),
    };
    let field = Arc::new(vec![FieldInfo::new(column, None, None, Type::VARCHAR, FieldFormat::Text)]);
    let mut row = DataRowEncoder::new(field.clone());
    row.encode_field(&now.unwrap_or_default()).ok()?;
    let mut answer = QueryResponse::new(field, stream::iter([Ok(row.take_row())]));
    answer.set_command_tag("SHOW");
    Some(Response::Query(answer))
}

/// Is `sql` a `SHOW CREATE …` (`objects::show_create`'s, which the front answers)? Two words read, nothing allocated.
fn shows_create(sql: &str) -> bool { crate::text::first_word(sql).split_whitespace().nth(1).is_some_and(|w| w.eq_ignore_ascii_case("create")) }

/// A `SHOW` of a setting (`set::known`), as `session_command` answers one: its name, and the column its one row comes back in.
/// Postgres names that column after the parameter (`SHOW TRANSACTION ISOLATION LEVEL` is
/// `transaction_isolation`), and pgjdbc and psycopg read the row by that name, so Describe must say it too.
fn show_column(sql: &str) -> Option<(String, String)> {
    let sql = crate::text::first_word(sql); // (from its first word: a comment before it is no part of the setting's name)
    let first = sql.split_whitespace().next()?.to_uppercase();
    let lower = sql.to_lowercase();
    if first != "SHOW" || lower.contains("tables") || lower.contains("datafusion.") || lower.trim_end_matches(';').trim().ends_with(" all") {
        return None;
    }
    let name = sql.split_whitespace().skip(1).collect::<Vec<_>>().join(" ").trim_end_matches(';').to_lowercase();
    let column = match name.as_str() {
        "transaction isolation level" => "transaction_isolation".to_string(),
        "time zone" => "timezone".to_string(),
        _ => name.replace(' ', "_"),
    };
    crate::set::known(&column).then_some((name, column))
}

/// Result rows, each column as the Postgres type closest to its Arrow type (`Backend::columns`) — encoded a batch at a
/// time, as the client takes them.
fn rows(schema: &Schema, (info, types): (Arc<Vec<FieldInfo>>, Vec<DataType>), batches: Vec<RecordBatch>) -> QueryResponse {
    let (each, marked) = (info.clone(), schema.fields().clone());
    let rows = batches.into_iter().flat_map(move |b| each_row(&b, &marked, &types, |cols, i| {
        let mut row = DataRowEncoder::new(each.clone());
        for (c, f) in cols.iter().zip(each.iter()) {
            encode(&mut row, c, i..i + 1, f.datatype())?;
        }
        Ok(row.take_row())
    }));
    QueryResponse::new(info, stream::iter(rows))
}

/// How a statement whose rows went to `told` as its plan made them ended, for its answer's `End` (`query::Pieces::end`): its
/// error with its code, or a panic's words.
fn statement_end(out: Result<PgWireResult<Response>, String>) -> anyhow::Result<()> {
    match out {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(PgWireError::UserError(info))) => Err(match crate::codes::received(&info.code) {
            Some(code) => crate::codes::coded(code, in_one(&info)),
            None => anyhow::anyhow!(in_one(&info)),
        }),
        Ok(Err(e)) => Err(anyhow::anyhow!(e.to_string())),
        Err(panicked) => Err(anyhow::anyhow!(panicked)),
    }
}

/// Columns as Postgres sees them (`places`: which tables' they are, `pg_types::Shape`), and the Arrow types their values are
/// sent as.
fn fields(schema: &Schema, places: &[Option<Place>], format: &dyn Fn(usize) -> FieldFormat) -> (Arc<Vec<FieldInfo>>, Vec<DataType>) {
    let types: Vec<(Type, DataType)> = schema.fields().iter().enumerate().map(|(i, f)| field_type(f, format(i))).collect();
    let info = schema.fields().iter().zip(&types).enumerate().map(|(i, (f, (t, _)))| info(f, t.clone(), place(schema, places, i), format(i))).collect();
    (Arc::new(info), types.into_iter().map(|(_, a)| a).collect())
}

/// Which table's column the `i`th of `schema` is. None is said where `places` isn't one for each: its trace went wrong.
fn place(schema: &Schema, places: &[Option<Place>], i: usize) -> Option<Place> { places.get(i).copied().flatten().filter(|_| places.len() == schema.fields().len()) }

/// A column as RowDescription says it, whether a statement's Describe or its run sends it: its name as shown, which table's it
/// is, its type, that type's length, and its typmod (`typmod`).
fn info(f: &datafusion::arrow::datatypes::Field, t: Type, of: Option<Place>, format: FieldFormat) -> FieldInfo {
    let length = length(&t);
    FieldInfo::new(crate::pg_names::shown(f).to_string(), of.map(|(table, _)| table as i32), of.map(|(_, n)| n), t, format)
        .with_type_modifier(typmod(f, of.is_some())).with_type_size(length)
}

/// A type's length as `pg_type` says it (`typlen`), -1 for one whose values have lengths of their own.
fn length(t: &Type) -> i16 {
    match *t {
        Type::BOOL | Type::CHAR => 1,
        Type::INT2 => 2,
        Type::INT4 | Type::FLOAT4 | Type::DATE | Type::OID => 4,
        Type::INT8 | Type::FLOAT8 | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ => 8,
        Type::INTERVAL | Type::UUID => 16,
        _ if matches!(t.kind(), postgres_types::Kind::Enum(_)) => 4,
        _ => -1,
    }
}

/// `row(columns, i)` for each row of `b`, its columns cast to `types` first: a column of a type sent as text whose storage
/// isn't its text (FILE's struct, as its object) shown as its type shows it (`column_types::show_of`), by its field in `fields`.
fn each_row<T>(b: &RecordBatch, fields: &Fields, types: &[DataType], mut row: impl FnMut(&[ArrayRef], usize) -> PgWireResult<T>) -> Vec<PgWireResult<T>> {
    let sent = |(c, (f, t)): (&ArrayRef, (&FieldRef, &DataType))| match crate::column_types::show_of(f) {
        // (a struct, a map, and a list Postgres has no array for, as `::text` writes them: `type_names::pg_of`)
        _ if *t == DataType::Utf8 && crate::casts::nested(c.data_type()) && crate::column_types::of(f).is_none() => crate::casts::nested_text(c).map_err(Into::into),
        Some(show) if *t == DataType::Utf8 => show(c),
        _ if matches!(t, DataType::Interval(_) | DataType::List(_)) && apart(c.data_type()) => days_apart(c).map_err(Into::into),
        // (a value as kept, as every door sends it: a `varchar(n)` row written before writes cut trailing spaces to `n` is sent
        // as written, not cut here alone. 12-11 audit L6)
        // (`ts - ts`, an Arrow Duration, as the interval Postgres's is)
        _ if matches!((c.data_type(), t), (DataType::Duration(_), DataType::Interval(_))) => crate::interval_math::as_intervals(c).map_err(anyhow::Error::from),
        // (a value past the type its Describe told is refused, never sent as NULL: `as_told`)
        _ => cast_with_options(c, t, &CastOptions { safe: false, ..Default::default() }).map_err(|e| crate::casts::number_refusal(t, e).into()),
    };
    match b.columns().iter().zip(fields.iter().zip(types)).map(sent).collect::<anyhow::Result<Vec<_>>>() {
        Ok(cols) => (0..b.num_rows()).map(|i| row(&cols, i)).collect(),
        Err(e) => vec![Err(plain(e))],
    }
}

/// Is `t` the time between two instants, or a list of such times?
fn apart(t: &DataType) -> bool {
    match t {
        DataType::Duration(_) => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) | DataType::LargeListView(f) => apart(f.data_type()),
        _ => false,
    }
}

/// The time between two instants as Postgres's `-` answers it: an interval, its whole days counted as days (`1 day 02:00:00`),
/// in a list too (`array_agg(t - u)`), which a cast would count in hours alone.
fn days_apart(c: &ArrayRef) -> Result<ArrayRef, datafusion::arrow::error::ArrowError> {
    if let DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) | DataType::LargeListView(f) = c.data_type() {
        let lists = datafusion::arrow::compute::cast(c, &DataType::List(f.clone()))?; // (as `encode` reads one, whatever kind of list it is)
        let lists = lists.as_list::<i32>();
        let items = days_apart(lists.values())?;
        let item = Arc::new(Field::new("item", items.data_type().clone(), true));
        return Ok(Arc::new(ListArray::try_new(item, lists.offsets().clone(), items, lists.nulls().cloned())?));
    }
    match c.data_type() {
        DataType::Duration(_) => Ok(crate::interval_math::of_duration(c)?),
        _ => Ok(c.clone()),
    }
}

/// A column's Postgres type and the Arrow type its values are sent as: a uuid's, json's, jsonb's, a `varchar(n)`'s or a
/// named enum type's (`pg_types::typed` marks one; an enum by its type's oid, as `pg_type` lists it), an INET's (its
/// bytes, `PgInet`), a catalog's `"char"`, else its Arrow type's. A `varchar(n)`'s length goes as its typmod (`typmod`).
fn field_type(f: &datafusion::arrow::datatypes::Field, format: FieldFormat) -> (Type, DataType) {
    // (nearly every column has no mark, and an answer's columns are asked of a few times: one look says so)
    if f.metadata().get(crate::column_types::MARK).is_none() && crate::column_types::own(f.data_type()).is_none() {
        return pg_type(f.data_type(), format);
    }
    if crate::pg_types::is_char(f) {
        return (Type::CHAR, DataType::Utf8); // (a catalog's kind: `pg_catalog::CHARS`)
    }
    if crate::column_types::of(f).is_some_and(|t| t.name == crate::column_types::INET.name) {
        return (Type::INET, DataType::FixedSizeBinary(crate::column_types::inet::WIDTH as i32));
    }
    if crate::column_types::of(f).is_some_and(|t| t.name == crate::column_types::FILE.name) {
        return (Type::JSONB, DataType::Utf8); // (L6: a FILE is a jsonb here, its text its object: `each_row` shows it)
    }
    match crate::pg_types::marked_type(f) {
        Some(Ty::Uuid) => (Type::UUID, DataType::Utf8),
        Some(Ty::Json) => (Type::JSON, DataType::Utf8),
        Some(Ty::Jsonb) => (Type::JSONB, DataType::Utf8),
        Some(Ty::Varchar(_)) => (Type::VARCHAR, DataType::Utf8),
        // (its values go as text in both formats, as an enum's do: `&str`'s `to_sql` writes the label's bytes for a type of
        // any name but ltree's three, so the type sent is named `enum`: only its oid goes on the wire)
        Some(Ty::Enum(name)) => (Type::new("enum".into(), crate::pg_catalog::enum_oid(&name), postgres_types::Kind::Enum(vec![]), String::new()), DataType::Utf8),
        None => pg_type(f.data_type(), format),
    }
}

/// A column's typmod as RowDescription sends it: a `varchar(n)`'s `n + 4`, as Postgres keeps it (every value written since
/// writes cut trailing spaces is at most `n` characters: `rules::typed`); a table's own numeric's precision and scale
/// (`own`), which the plan gives an expression too and Postgres doesn't; -1 for the rest.
fn typmod(f: &datafusion::arrow::datatypes::Field, own: bool) -> i32 {
    // (a varchar(n)'s mark is its held text, `varchar(n)`: read as it is, with no `Ty` made, since each batch asks)
    match f.metadata().get(crate::column_types::MARK).and_then(|m| crate::rules::typed::length(m)) {
        Some(n) => i32::try_from(n).map_or(-1, |n| n.saturating_add(4)),
        None if own => crate::type_names::pg_of(f.data_type()).1,
        None => -1,
    }
}

/// The Postgres type for an Arrow type, as the catalog and `pg_typeof` say it (`type_names::pg_of`), and the Arrow type its
/// values are sent from. The type is as Arrow's answer sends it (`answer::sent_type`: a dictionary as its values), so a
/// column of an answer the results cache kept keeps its type.
pub(crate) fn pg_type(t: &DataType, format: FieldFormat) -> (Type, DataType) {
    let t = &crate::answer::sent_type(t); // (as Arrow's answer sends it: a dictionary as its values, a view as its string, at any depth)
    let from = match t {
        DataType::Decimal256(..) if format == FieldFormat::Text => DataType::Utf8, // (its text as it is; a Describe, which knows no format yet, says the same type)
        t => sent_from(t),
    };
    (Type::from_oid(crate::type_names::pg_of(t).0).unwrap_or(Type::VARCHAR), from)
}

/// The Arrow type a column of `t` is cast to (`each_row`) for `encode` to read its values, in a list as in a column.
fn sent_from(t: &DataType) -> DataType {
    match t {
        DataType::Int8 | DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt64 => DataType::Decimal128(20, 0), // (UBIGINT: every value, 2^63 and above too; INT8 sent those as NULL)
        DataType::Float16 => DataType::Float32,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        // (`Numeric`: text or binary. UInt32: the catalog's oids, `pg_catalog.rs`)
        DataType::Boolean | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::UInt32 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => t.clone(),
        DataType::Date32 | DataType::Date64 => DataType::Date32,
        DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond), // (`time`, as `micros_time` gives it)
        DataType::Interval(_) | DataType::Duration(_) => DataType::Interval(IntervalUnit::MonthDayNano), // (`PgInterval`: Postgres's text and binary)
        DataType::Timestamp(_, Some(_)) => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())), // (an instant: shown on its session's clock, `columns`)
        DataType::Timestamp(..) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::FixedSizeBinary(crate::type_names::INET_BYTES) => t.clone(), // (an INET: `PgInet`)
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => DataType::Binary,
        // Lists as Postgres's arrays (drivers give them as lists), of what has one; the rest, and all else, as text.
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) | DataType::LargeListView(f) if crate::type_names::pg_of(t).0 != Type::VARCHAR.oid() => {
            DataType::List(Arc::new(Field::new("item", sent_from(f.data_type()), true)))
        }
        _ => DataType::Utf8,
    }
}

/// What takes values one at a time, each written as its Postgres type sends it: a result's row, a COPY's, an array.
trait Encoder {
    fn encode_field<T: postgres_types::ToSql + pgwire::types::ToSqlText>(&mut self, value: &T) -> PgWireResult<()>;
}

impl Encoder for DataRowEncoder {
    fn encode_field<T: postgres_types::ToSql + pgwire::types::ToSqlText>(&mut self, value: &T) -> PgWireResult<()> { DataRowEncoder::encode_field(self, value) }
}

/// Values `at` of column `c` into what is being written, `row`: a row's one value, or an array's items. `t` is their type: a
/// uuid, json or jsonb goes as its own (`PgUuid`, `PgJson`), anything else as its Arrow type says (`sent_from`), which is
/// matched once for all of `at` (an embedding is 1,536 items).
fn encode<E: Encoder>(row: &mut E, c: &ArrayRef, at: std::ops::Range<usize>, t: &Type) -> PgWireResult<()> {
    macro_rules! each {
        ($column:expr, |$a:ident, $i:ident| $value:expr) => {{
            let $a = $column;
            for $i in at {
                match $a.is_null($i) {
                    true => row.encode_field(&None::<i32>)?,
                    false => row.encode_field(&$value)?,
                }
            }
        }};
    }
    match c.data_type() {
        DataType::Boolean => each!(c.as_boolean(), |a, i| a.value(i)),
        DataType::Int16 => each!(c.as_primitive::<Int16Type>(), |a, i| a.value(i)),
        DataType::Int32 => each!(c.as_primitive::<Int32Type>(), |a, i| a.value(i)),
        DataType::Int64 => each!(c.as_primitive::<Int64Type>(), |a, i| a.value(i)),
        DataType::UInt32 => each!(c.as_primitive::<datafusion::arrow::datatypes::UInt32Type>(), |a, i| a.value(i)),
        DataType::Float32 => each!(c.as_primitive::<Float32Type>(), |a, i| PgFloat(a.value(i))),
        DataType::Float64 => each!(c.as_primitive::<Float64Type>(), |a, i| PgFloat(a.value(i))),
        DataType::Date32 => each!(c.as_primitive::<Date32Type>(), |a, i| PgDay(a.value(i))),
        DataType::Time64(_) => each!(c.as_primitive::<Time64MicrosecondType>(), |a, i| PgTime(a.value(i))),
        DataType::Interval(_) => each!(c.as_primitive::<IntervalMonthDayNanoType>(), |a, i| PgInterval::of(a.value(i))),
        DataType::Timestamp(_, zone) => {
            let clock = Clock::of(zone.as_deref()).map_err(|e| plain(e.into()))?;
            each!(c.as_primitive::<TimestampMicrosecondType>(), |a, i| PgStamp { micros: a.value(i), clock })
        }
        DataType::Binary => each!(c.as_binary::<i32>(), |a, i| a.value(i)),
        DataType::FixedSizeBinary(_) => each!(c.as_fixed_size_binary(), |a, i| PgInet(a.value(i).to_vec())), // (an INET's: any other goes as Binary)
        DataType::Decimal128(..) => each!(c.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>(), |a, i| Numeric(a.value_as_string(i))),
        DataType::Decimal256(..) => each!(c.as_primitive::<datafusion::arrow::datatypes::Decimal256Type>(), |a, i| Numeric(a.value_as_string(i))),
        DataType::List(_) => each!(c.as_list::<i32>(), |a, i| PgArray::of(a.value(i))?),
        _ if *t == Type::UUID => each!(c.as_string::<i32>(), |a, i| PgUuid(a.value(i).to_string())),
        _ if *t == Type::JSON || *t == Type::JSONB => each!(c.as_string::<i32>(), |a, i| PgJson(a.value(i).to_string())),
        _ => each!(c.as_string::<i32>(), |a, i| a.value(i)),
    }
    Ok(())
}

/// A list as Postgres sends an array: `{1,NULL,3}`, or `array_send`'s bytes. Its items go as a column's values of their type
/// do (`encode`).
#[derive(Debug)]
struct PgArray {
    items: ArrayRef,  // (the innermost lists', one after another)
    dims: Vec<usize>, // (how many each dimension has; no dimension for an array of nothing, as Postgres has it)
}

impl PgArray {
    /// `items`, a list's. Lists among them, of one length by their type (`type_names::array_of`), are its second dimension.
    fn of(mut items: ArrayRef) -> PgWireResult<Self> {
        let mut dims = vec![items.len()];
        while let Some(lists) = items.as_list_opt::<i32>() {
            // (a NULL among them has no place in an array of two dimensions, and Postgres refuses to make one: said with the way
            // out, since it is the item type's length that made this an array of two, not the client's)
            if lists.null_count() > 0 {
                return Err(plain(crate::codes::coded("2202E", "an array of two dimensions can't hold a NULL list or vector: leave it out, as array_agg(v) FILTER (WHERE v IS NOT NULL) does")));
            }
            let n = lists.offsets().lengths().next().unwrap_or(0);
            if lists.offsets().lengths().any(|len| len != n) {
                return Err(plain(crate::codes::coded("2202E", "multidimensional arrays must have array expressions with matching dimensions")));
            }
            let within = lists.values().slice(lists.value_offsets()[0] as usize, n * lists.len());
            dims.push(n);
            items = within;
        }
        if items.is_empty() {
            dims.clear();
        }
        Ok(PgArray { items, dims })
    }

    /// Its items after what `out` holds: in binary, or in text as `text` says.
    fn write(&self, t: &Type, out: &mut bytes::BytesMut, text: Option<&pgwire::types::format::FormatOptions>) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let lists: Vec<usize> = (0..self.dims.len()).map(|d| self.dims[d..].iter().product::<usize>()).collect();
        encode(&mut Items { of: item_of(t), out, text, lists: &lists, at: 0 }, &self.items, 0..self.items.len(), item_of(t))?;
        Ok(postgres_types::IsNull::No)
    }
}

/// The type of an array type's items.
fn item_of(array: &Type) -> &Type {
    match array.kind() {
        postgres_types::Kind::Array(item) => item,
        _ => array,
    }
}

impl postgres_types::ToSql for PgArray {
    fn to_sql(&self, t: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut;
        out.put_i32(self.dims.len() as i32);
        out.put_i32((self.items.null_count() > 0).into());
        out.put_u32(item_of(t).oid());
        for n in &self.dims {
            out.put_i32(*n as i32);
            out.put_i32(1); // (the number of its first item)
        }
        self.write(t, out, None)
    }
    fn accepts(t: &Type) -> bool { matches!(t.kind(), postgres_types::Kind::Array(_)) }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgArray {
    fn to_sql_text(&self, t: &Type, out: &mut bytes::BytesMut, o: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        if self.dims.is_empty() {
            out.extend_from_slice(b"{}");
        }
        self.write(t, out, Some(o))
    }
}

/// An array being written, an item at a time: in binary each item's length and bytes, in text its text, in quotes where
/// Postgres puts them, and the braces around each dimension.
struct Items<'a> {
    of: &'a Type,
    out: &'a mut bytes::BytesMut,
    text: Option<&'a pgwire::types::format::FormatOptions>, // (None: binary)
    lists: &'a [usize], // (how many items a list of each dimension holds, the outermost first)
    at: usize,
}

impl Items<'_> {
    /// A brace for each list that begins, or ends, before the item it is at.
    fn braces(&mut self, brace: &[u8]) {
        for n in self.lists {
            if self.at % n == 0 {
                self.out.extend_from_slice(brace);
            }
        }
    }
}

impl Encoder for Items<'_> {
    fn encode_field<T: postgres_types::ToSql + pgwire::types::ToSqlText>(&mut self, value: &T) -> PgWireResult<()> {
        let Some(options) = self.text else {
            let start = self.out.len();
            self.out.extend_from_slice(&(-1i32).to_be_bytes()); // (a NULL's length, unless its bytes follow)
            if matches!(value.to_sql(self.of, self.out)?, postgres_types::IsNull::No) {
                let len = (self.out.len() - start - 4) as i32;
                self.out[start..start + 4].copy_from_slice(&len.to_be_bytes());
            }
            return Ok(());
        };
        if self.at > 0 {
            self.out.extend_from_slice(b",");
        }
        self.braces(b"{");
        let start = self.out.len();
        match value.to_sql_text(self.of, self.out, options)? {
            postgres_types::IsNull::Yes => self.out.extend_from_slice(b"NULL"),
            postgres_types::IsNull::No if crate::casts::array_bare(&self.out[start..]) => {}
            postgres_types::IsNull::No => {
                let (text, mut quoted) = (String::from_utf8_lossy(&self.out[start..]).into_owned(), String::new());
                crate::casts::array_quoted(&text, &mut quoted);
                self.out.truncate(start);
                self.out.extend_from_slice(quoted.as_bytes());
            }
        }
        self.at += 1;
        self.braces(b"}");
        Ok(())
    }
}

/// A REAL or a DOUBLE as Postgres's float4 or float8: its bytes, or its shortest digits in Postgres's notation (`1`, `1e+15`,
/// `Infinity`), where the codec writes `1.0`, `1e15` and `inf`, which JavaScript's drivers read as NaN.
#[derive(Debug)]
struct PgFloat<T>(T);

impl<T: postgres_types::ToSql> postgres_types::ToSql for PgFloat<T> {
    fn to_sql(&self, t: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> { self.0.to_sql(t, out) }
    fn accepts(t: &Type) -> bool { T::accepts(t) }
    postgres_types::to_sql_checked!();
}

impl<T: pgwire::types::ToSqlText + std::marker::Copy + Into<f64> + std::fmt::LowerExp> pgwire::types::ToSqlText for PgFloat<T> {
    fn to_sql_text(&self, t: &Type, out: &mut bytes::BytesMut, o: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let v: f64 = self.0.into();
        let whole = if size_of::<T>() == 4 { 6 } else { 15 }; // (how many digits before its point are written plainly)
        match v {
            0.0 => out.extend_from_slice(if v.is_sign_negative() { b"-0" } else { b"0" }),
            f64::INFINITY => out.extend_from_slice(b"Infinity"),
            f64::NEG_INFINITY => out.extend_from_slice(b"-Infinity"),
            // (nearly every value: the codec's own digits, plain here too, but for the `.0` of a whole one)
            _ if (1e-4..10f64.powi(whole)).contains(&v.abs()) || v.is_nan() => {
                self.0.to_sql_text(t, out, o)?;
                if out.ends_with(b".0") {
                    out.truncate(out.len() - 2);
                }
            }
            _ => out.extend_from_slice(crate::pg_json_make::float_text(&format!("{:e}", self.0), whole).as_bytes()),
        }
        Ok(postgres_types::IsNull::No)
    }
}

/// A DECIMAL as Postgres's NUMERIC: its text as it is, or the binary form (base-10000 digits
/// around the point) that binary results and `COPY … (FORMAT binary)` carry.
#[derive(Debug)]
struct Numeric(String);

impl postgres_types::ToSql for Numeric {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut;
        let (negative, digits) = match self.0.strip_prefix('-') {
            Some(d) => (true, d),
            None => (false, self.0.as_str()),
        };
        let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
        let int = int.trim_start_matches('0');
        let int = format!("{}{int}", "0".repeat((4 - int.len() % 4) % 4));
        let groups = |s: &str| s.as_bytes().chunks(4).map(|c| std::str::from_utf8(c).unwrap_or("0").parse::<i16>().unwrap_or(0)).collect::<Vec<_>>();
        let mut all = groups(&int);
        all.extend(groups(&format!("{frac}{}", "0".repeat((4 - frac.len() % 4) % 4))));
        let mut weight = (int.len() / 4) as i16 - 1;
        while all.first() == Some(&0) {
            all.remove(0);
            weight -= 1;
        }
        while all.last() == Some(&0) {
            all.pop();
        }
        out.put_i16(all.len() as i16);
        out.put_i16(if all.is_empty() { 0 } else { weight });
        out.put_u16(if negative && !all.is_empty() { 0x4000 } else { 0 });
        out.put_i16(frac.len() as i16);
        all.iter().for_each(|d| out.put_i16(*d));
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::NUMERIC }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for Numeric {
    fn to_sql_text(&self, _: &Type, out: &mut bytes::BytesMut, _: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(postgres_types::IsNull::No)
    }
}

/// An INTERVAL as Postgres sends it: its text (`interval_text`) or its binary (microseconds, days,
/// months, in that order).
#[derive(Debug)]
struct PgInterval {
    months: i64,
    days: i64,
    micros: i64,
}

impl PgInterval {
    fn of(v: datafusion::arrow::datatypes::IntervalMonthDayNano) -> Self {
        Self { months: v.months.into(), days: v.days.into(), micros: v.nanoseconds / 1000 }
    }
}

impl postgres_types::ToSql for PgInterval {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut;
        out.put_i64(self.micros);
        out.put_i32(self.days as i32);
        out.put_i32(self.months as i32);
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::INTERVAL }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgInterval {
    fn to_sql_text(&self, _: &Type, out: &mut bytes::BytesMut, o: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let style = Style::named(&o.interval_style).unwrap_or(Style::Postgres); // (the session's: `Backend::columns`)
        let i = datafusion::arrow::datatypes::IntervalMonthDayNano::new(self.months as i32, self.days as i32, self.micros * 1000);
        out.extend_from_slice(crate::interval_text::styled(i, style).as_bytes());
        Ok(postgres_types::IsNull::No)
    }
}

/// A TIME as Postgres sends it: its text (`time_text`, as few fraction digits as the value needs)
/// or its binary (microseconds since midnight, which is what `NaiveTime` sends too).
#[derive(Debug)]
struct PgTime(i64);

impl postgres_types::ToSql for PgTime {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut;
        out.put_i64(self.0);
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::TIME }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgTime {
    fn to_sql_text(&self, _: &Type, out: &mut bytes::BytesMut, _: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(crate::pg_text::time_text(self.0).as_bytes());
        Ok(postgres_types::IsNull::No)
    }
}

/// A DATE (days since 1970) as Postgres sends it: its text, or its days since 2000. A DateStyle other than ISO is pgwire's.
#[derive(Debug)]
struct PgDay(i32);

impl postgres_types::ToSql for PgDay {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut;
        out.put_i32(self.0.checked_sub(10_957).ok_or("a date out of range")?);
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::DATE }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgDay {
    fn to_sql_text(&self, ty: &Type, out: &mut bytes::BytesMut, o: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match datafusion::arrow::temporal_conversions::date32_to_datetime(self.0).filter(|_| !iso(o)) {
            Some(at) => at.date().to_sql_text(ty, out, o),
            None => written(out, |text| crate::moment_text::day(text, self.0.into(), |_| ())),
        }
    }
}

/// A TIMESTAMP or TIMESTAMPTZ (microseconds since 1970) as Postgres sends it: in ISO text with as few fraction digits as the value
/// needs (`2026-01-01 00:00:00`, where pgwire writes `…00.000000`), an instant on its session's clock (`…00+00`, `…00+05:30`); in
/// binary as its microseconds since 2000. Another DateStyle is pgwire's.
#[derive(Debug)]
struct PgStamp {
    micros: i64,
    clock: Clock,
}

/// The clock a moment is shown on.
#[derive(Debug, Clone, Copy)]
enum Clock {
    /// A TIMESTAMP's own.
    Plain,
    Utc,
    In(datafusion::arrow::array::timezone::Tz),
}

impl Clock {
    /// A column's, by the zone of its Arrow type.
    fn of(zone: Option<&str>) -> Result<Clock, datafusion::arrow::error::ArrowError> {
        Ok(match zone {
            None => Clock::Plain,
            Some("+00:00") => Clock::Utc,
            Some(zone) => Clock::In(zone.parse()?),
        })
    }
}

impl postgres_types::ToSql for PgStamp {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut;
        out.put_i64(self.micros.checked_sub(946_684_800_000_000).ok_or("a timestamp out of range")?);
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { matches!(*ty, Type::TIMESTAMP | Type::TIMESTAMPTZ) }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgStamp {
    fn to_sql_text(&self, ty: &Type, out: &mut bytes::BytesMut, o: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let (seconds, fraction) = (self.micros.div_euclid(1_000_000), (self.micros.rem_euclid(1_000_000), 6));
        let elsewhere = match (chrono::DateTime::from_timestamp_micros(self.micros).filter(|_| !iso(o)), &self.clock) {
            (Some(at), Clock::Plain) => return at.naive_utc().to_sql_text(ty, out, o),
            (Some(at), _) => return at.to_sql_text(ty, out, o),
            (None, Clock::In(zone)) => crate::moment_text::east(zone, seconds),
            (None, _) => None,
        };
        written(out, |text| match (elsewhere, &self.clock) {
            (Some((east, offset)), _) => crate::moment_text::stamp(text, seconds + east, fraction, ' ', &offset),
            (None, Clock::Plain) => crate::moment_text::stamp(text, seconds, fraction, ' ', ""),
            (None, _) => crate::moment_text::stamp(text, seconds, fraction, ' ', "+00"), // (one past chrono's calendar too)
        })
    }
}

/// Whether the DateStyle is ISO's.
fn iso(o: &pgwire::types::format::FormatOptions) -> bool { o.date_style.trim_start().as_bytes().get(..3).is_some_and(|s| s.eq_ignore_ascii_case(b"ISO")) }

/// What `write` writes, after what `out` holds.
fn written(out: &mut bytes::BytesMut, write: impl FnOnce(&mut Vec<u8>)) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
    out.extend_from_slice(crate::moment_text::text(write).as_bytes());
    Ok(postgres_types::IsNull::No)
}

/// A uuid as Postgres sends it: its text, or its 16 bytes (a column holds the text: `types.rs`).
#[derive(Debug)]
struct PgUuid(String);

/// A json or jsonb value as Postgres sends it: its text, and for jsonb the version byte 1 before it, as
/// Postgres's binary jsonb has it (a column holds the text: `types.rs`).
#[derive(Debug)]
struct PgJson(String);

impl postgres_types::ToSql for PgJson {
    fn to_sql(&self, ty: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        if *ty == Type::JSONB {
            out.extend_from_slice(&[1]);
        }
        out.extend_from_slice(self.0.as_bytes());
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::JSON || *ty == Type::JSONB }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgJson {
    fn to_sql_text(&self, _: &Type, out: &mut bytes::BytesMut, _: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(postgres_types::IsNull::No)
    }
}

/// An INET's bytes (`column_types::inet`) as Postgres sends an `inet`: a host's text (`10.0.0.1`), or its binary form
/// (`pg_values::inet_binary`).
#[derive(Debug)]
struct PgInet(Vec<u8>);

impl postgres_types::ToSql for PgInet {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&crate::pg_values::inet_binary(&self.0));
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::INET }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgInet {
    fn to_sql_text(&self, _: &Type, out: &mut bytes::BytesMut, _: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(crate::column_types::inet::text(&self.0).as_bytes());
        Ok(postgres_types::IsNull::No)
    }
}

impl postgres_types::ToSql for PgUuid {
    fn to_sql(&self, _: &Type, out: &mut bytes::BytesMut) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(uuid::Uuid::try_parse(&self.0)?.as_bytes());
        Ok(postgres_types::IsNull::No)
    }
    fn accepts(ty: &Type) -> bool { *ty == Type::UUID }
    postgres_types::to_sql_checked!();
}

impl pgwire::types::ToSqlText for PgUuid {
    fn to_sql_text(&self, _: &Type, out: &mut bytes::BytesMut, _: &pgwire::types::format::FormatOptions) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(postgres_types::IsNull::No)
    }
}

/// A COPY TO's rows, a field at a time (`encode`): in binary by pgwire's encoder, in text and CSV each value's text, as its
/// type writes it in a DataRow, by `pg_copy::Lines::write`.
struct CopyRows {
    binary: Option<CopyEncoder>,
    lines: crate::pg_copy::Lines,
    columns: Vec<(FieldInfo, bool)>, // (… and is it in quotes whatever its value: FORCE_QUOTE)
    at: usize,
    value: bytes::BytesMut,
    line: bytes::BytesMut,
}

impl Encoder for CopyRows {
    fn encode_field<T: postgres_types::ToSql + pgwire::types::ToSqlText>(&mut self, value: &T) -> PgWireResult<()> {
        if let Some(binary) = &mut self.binary {
            return binary.encode_field(value);
        }
        let (f, quoted) = &self.columns[self.at];
        self.value.clear();
        let null = value.to_sql_text(f.datatype(), &mut self.value, f.format_options())?;
        let value = matches!(null, postgres_types::IsNull::No).then_some(&self.value[..]);
        self.lines.write(&mut self.line, (self.at, self.columns.len()), value, *quoted);
        self.at += 1;
        Ok(())
    }
}

impl CopyRows {
    /// The row whose fields were given, as its COPY message.
    fn take(&mut self) -> CopyData {
        self.at = 0;
        match &mut self.binary {
            Some(binary) => binary.take_copy(),
            None => CopyData::new(self.line.split().freeze()),
        }
    }
}

/// A `COPY` to or from the client, as it asked for it.
struct Copy {
    table: String, // (as SQL writes it; a COPY FROM's by its name once `copy_begun` placed it)
    columns: Vec<String>,
    query: Option<String>, // COPY (query) TO STDOUT
    to: bool,
    format: String, // text, csv or binary
    lines: crate::pg_copy::Lines,
    temporary: bool, // (into this session's temporary table: `copy_begun`)
}

impl Copy {
    /// `sql` as a COPY to STDOUT or from STDIN (None: not a COPY).
    fn of(sql: &str) -> Option<PgWireResult<Copy>> {
        if !crate::text::first_word(sql).get(..4).is_some_and(|w| w.eq_ignore_ascii_case("copy")) {
            return None;
        }
        if crate::text::begins(&crate::text::first_words(&crate::text::uncommented(sql), 2), &["COPY", "INTO"]) {
            return None; // (`COPY INTO t FROM 's3://…'`: files to a table, likewise)
        }
        if matches!(crate::ext::copy(sql), Ok(crate::write::Stmt::CopyTo(..))) {
            return None; // (`COPY … TO 's3://…'`: files anywhere, the statement every door runs: ADR-026)
        }
        Some(Copy::read(sql).map_err(plain))
    }

    fn read(sql: &str) -> anyhow::Result<Copy> {
        use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, keywords::Keyword, parser::{IsOptional, Parser}};
        let said = crate::text::first_word(&crate::text::first_word(sql)[4..]); // (after COPY)
        let (mut table, mut columns, mut query) = (String::new(), vec![], None);
        let mut rest = said;
        if said.starts_with('(') {
            let close = crate::text::closing(said).ok_or_else(|| crate::codes::coded("42601", "syntax error: COPY (query): its ( isn't closed"))?;
            query = Some(Copy::queried(&said[1..close])?);
            rest = &said[close + 1..];
        }
        let mut p = Parser::new(&PostgreSqlDialect {}).try_with_sql(rest)?;
        if query.is_none() {
            table = p.parse_object_name(false)?.to_string();
            columns = p.parse_parenthesized_column_list(IsOptional::Optional, false)?.iter().map(crate::text::ident).collect(); // (`A` is a, `"A"` is A, as Postgres folds them)
        }
        let to = p.expect_one_of_keywords(&[Keyword::FROM, Keyword::TO])? == Keyword::TO;
        if query.is_some() && !to {
            return Err(crate::codes::coded("42601", "syntax error at or near \"FROM\": COPY FROM STDIN takes a table"));
        }
        if p.parse_one_of_keywords(&[Keyword::STDIN, Keyword::STDOUT]).is_none() { // (Postgres takes either word either way)
            anyhow::bail!("COPY reads and writes the client's files: psql's \\copy, or COPY … TO STDOUT / FROM STDIN");
        }
        let (format, lines) = crate::pg_copy::options(&mut p, to)?;
        Ok(Copy { table, columns, query, to, format, lines, temporary: false })
    }

    /// The query of a `COPY (query) TO STDOUT`, as it is written: one that any door reads (`FROM t`, `* EXCLUDE (a)`), the front
    /// among them, which `copied` hands it to.
    fn queried(sql: &str) -> anyhow::Result<String> {
        use datafusion::sql::sqlparser::ast::Statement;
        match &crate::parsed::read(&crate::passes::get().text(sql)?)?[..] {
            [Statement::Query(_)] => Ok(sql.trim().to_string()),
            [Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Merge(_)] => Err(crate::codes::coded("0A000", "COPY (INSERT, UPDATE, DELETE or MERGE … RETURNING …) TO STDOUT isn't taken: use the statement itself, whose RETURNING gives the same rows")),
            _ => Err(crate::codes::coded("42601", "syntax error: COPY (…) TO STDOUT takes a query, SELECT, WITH, VALUES or TABLE")),
        }
    }

    /// The columns of `table` that a COPY FROM's fields fill, in order: its column list's, checked as an INSERT's are, or
    /// without one every column but `_deleted` (as `SELECT *` shows it).
    fn fills(&self, table: &str, rules: &crate::rules::Table, scope: &crate::rights::Scope) -> anyhow::Result<Vec<String>> {
        let all = crate::rules::rows::row_columns(rules.order.iter().cloned(), &self.columns);
        crate::rules::rows::named(table, &all, &self.columns, scope)?;
        self.lines.known(Some(table), &all, scope)?;
        let columns = if self.columns.is_empty() { all } else { self.columns.clone() };
        self.lines.names(&columns)?;
        Ok(columns)
    }
}

/// Does a COPY name `_deleted`, so its rows may delete (S11)? Then it asks DELETE before its first row.
fn deletes(c: &Copy) -> bool { c.columns.iter().any(|c| c == "_deleted") }

/// A COPY FROM STDIN under way, per connection: what it loads, and what came that isn't loaded yet. `ended`: its
/// data's end marker has come, so what follows it is not read. `ends`: where the whole rows of `data` end, as it grows.
struct Pending {
    copy: Copy,
    data: Vec<u8>,
    ends: crate::pg_copy::RowEnds,
    headed: bool, // (has a binary COPY's header been read, and left `data`)
    rows: u64,
    lines: usize, // (… and of its lines read, for an error's CONTEXT)
    seq: u64,
    job: String,
    ended: bool,
    held: crate::audit::Held,       // (the statement, written as it ends: when it is dropped, with the connection too)
    _busy: crate::node_state::Busy, // (the drain waits for it)
    _talking: crate::txn::Talking,  // (a COPY in progress is no idle transaction)
    kept: Option<String>,          // (the open transaction that keeps its rows: `txn::copy_kept`)
    kept_bytes: usize,              // (… and how much of them it keeps: `txn::copied`)
}

/// A COPY FROM's writer: a table this session's transaction made (`txn::made_in`) as the transaction has it, which nobody
/// else's sees yet; another as the lake has it.
async fn copy_writer(app: &crate::app::App, who: crate::auth::Principal, table: &str, deletes: bool) -> Result<crate::writer::Writer, crate::writer::Refused> {
    let ask = crate::writer::Ask::Load { deletes };
    match crate::txn::made_in(&app.lake, table) {
        Some(meta) => {
            let rules = meta.rules().map_err(crate::writer::Refused::Table)?;
            crate::writer::Writer::with(app, who, table, meta, rules, crate::rules::How::Load, ask)
        }
        None => crate::writer::Writer::open(app, who, table, crate::rules::How::Load, ask).await,
    }
}

/// The longest row a COPY FROM may send. The bytes after a COPY's last whole row that pass this are refused (54000) as
/// the frame that adds them comes, and the COPY is dropped: one row past it is refused, so the buffer can't grow past
/// this and one frame.
const LONGEST_ROW: usize = 64 << 20;

fn too_long() -> anyhow::Error { crate::codes::coded("54000", "a row of COPY data is longer than 64 MB") }

/// The notice of a COPY FROM in a transaction that doesn't keep its rows (`Backend::copy_begun`).
const COPIED_AT_ONCE: &str = "COPY ran at once: it isn't part of a transaction here, and ROLLBACK won't undo it";

impl Backend {
    /// Rows a COPY FROM's client sent: gathered, and loaded 32 MB at a time.
    async fn copy_data(&self, data: CopyData) -> PgWireResult<()> {
        let mut p = {
            let mut copy = self.copy.lock().unwrap();
            let Some(p) = copy.as_mut() else { return Ok(()) };
            p.held.due::<PgWireError>()?; // (past its timeout, its client still sending: `copy_stops` looks while it is quiet)
            if p.ended && p.copy.format == "binary" && !data.data.is_empty() {
                let e = self.err()(crate::codes::coded("22P04", "received copy data after EOF marker")); // (as Postgres; `pg_copy::tuples` says it of one chunk)
                return Err(in_line(e, format!("COPY {}, line {}", p.copy.table, p.lines + 1)));
            }
            if !p.ended {
                p.data.extend_from_slice(&data.data); // (what follows the end marker is not gathered)
            }
            if !p.ended && p.copy.format != "binary" {
                let end = p.ends.end(&p.data, p.copy.format == "csv"); // (each byte is looked at once, as it comes)
                if p.data.len() - end > LONGEST_ROW {
                    return Err(self.err()(too_long()));
                }
            }
            if p.data.len() < 32 << 20 {
                return Ok(());
            }
            copy.take().expect("there")
        };
        let loaded = self.load(&mut p, false).await.and_then(|()| match p.copy.format == "binary" && p.data.len() > LONGEST_ROW {
            true => Err(self.err()(too_long())), // (a binary COPY's whole rows are loaded: what is left is of one)
            false => p.held.due(),
        });
        *self.copy.lock().unwrap() = Some(p); // (an error ends it there: `copy_ended`)
        loaded
    }

    /// The COPY FROM's client sent all its rows: the last of them loaded, and what it did said.
    async fn copy_done<C>(&self, client: &mut C) -> PgWireResult<()>
    where
        C: Sink<PgWireBackendMessage> + Unpin + Send,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some(mut p) = self.copy.lock().unwrap().take() else { return Ok(()) };
        let loaded = match p.held.due() {
            Ok(()) => self.load(&mut p, true).await,
            late => late, // (past its timeout: what came since its last chunk isn't loaded)
        };
        if loaded.is_err() {
            *self.copy.lock().unwrap() = Some(p); // (as a chunk's error: `copy_ended`)
            return loaded;
        }
        p.held.end(None);
        // (a session that asked for durable acks: answered once its chunks are in the bucket, `statement::durably`)
        crate::temp::SESSION.scope(self.named(), crate::statement::durably(&self.app, None)).await.map_err(self.err())?;
        // (written with the ReadyForQuery that follows: pgwire's, or the Sync's in the extended protocol)
        client.feed(PgWireBackendMessage::CommandComplete(tag(&Kind::new("COPY"), Some(p.rows)).into())).await?;
        Ok(())
    }

    /// `e`, which ends the message being answered, as it ends a COPY FROM under way, if one is: a chunk refused, its timeout, a
    /// cancel request, its client giving it up. What it sent since the last chunk is dropped, as Postgres drops it; the chunks
    /// before stay written, unless a transaction keeps them (`load`), and `e` says so.
    fn copy_ended(&self, e: PgWireError) -> PgWireError {
        let Some(mut p) = self.copy.lock().unwrap().take() else { return e };
        let e = written_before(e, if p.kept.is_some() { 0 } else { p.rows });
        p.held.end(Some(said(&e)));
        e
    }
}

/// Writes a `COPY … TO STDOUT`'s rows, to their end, and returns its tag, whose count is the rows its query answered
/// (`Backend::copy_out`): a message isn't always a row, a header's or a binary COPY's first and last. An error among them is
/// the statement's, as any other's is.
async fn copied_out<C>(client: &mut C, mut out: CopyResponse, ended: Option<crate::answer::Ended>) -> PgWireResult<Tag>
where
    C: Sink<PgWireBackendMessage> + Unpin + Send,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    client.feed(PgWireBackendMessage::CopyOutResponse(CopyOutResponse::new(out.format, out.columns as i16, out.column_formats()))).await?;
    let mut unsent = true;
    while let Some(row) = paced(client, out.data_stream(), &mut unsent).await? {
        client.feed(PgWireBackendMessage::CopyData(row?)).await?;
        unsent = true;
    }
    client.feed(PgWireBackendMessage::CopyDone(CopyDone::new())).await?;
    let status = ended.and_then(|e| e.lock().unwrap_or_else(|e| e.into_inner()).take()).unwrap_or_default();
    Ok(tag(&Kind::new("COPY"), Some(status.rows.unwrap_or_default())))
}

/// The client as Parse, Bind, Describe and Execute write to it: their messages wait in its buffer, and the socket is written
/// at Sync (`ready`) or Flush, as Postgres writes it, not after each message. pgwire sends each of ParseComplete,
/// BindComplete, a portal's RowDescription and CommandComplete on its own: a prepared key lookup took four writes to the
/// socket where a simple query takes one, and the client as many wake-ups (2,000 lookups: 8,004 `sendto` to 2,002). A
/// COPY's start is written at once, since the client answers it before it sends a Sync; a full buffer is written anyway
/// (the codec's own limit), so a long answer still streams, and so are the rows of one whose next takes its time (`paced`).
struct Corked<'a, C> {
    c: &'a mut C,
    now: bool, // (a COPY began: write as asked from here)
    row: bool, // (a row was the last written: pgwire asks for no write after one, `paced` does)
}

impl<'a, C> Corked<'a, C> {
    fn new(c: &'a mut C) -> Self { Corked { c, now: false, row: false } }
}

impl<C: Sink<PgWireBackendMessage> + Unpin> Sink<PgWireBackendMessage> for Corked<'_, C> {
    type Error = C::Error;
    fn poll_ready(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        std::pin::Pin::new(&mut *self.c).poll_ready(cx)
    }
    fn start_send(mut self: std::pin::Pin<&mut Self>, item: PgWireBackendMessage) -> Result<(), Self::Error> {
        if matches!(item, PgWireBackendMessage::CopyInResponse(_) | PgWireBackendMessage::CopyOutResponse(_) | PgWireBackendMessage::CopyBothResponse(_)) {
            self.now = true;
        }
        self.row = matches!(item, PgWireBackendMessage::DataRow(_));
        std::pin::Pin::new(&mut *self.c).start_send(item)
    }
    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        match self.now || self.row {
            true => std::pin::Pin::new(&mut *self.c).poll_flush(cx),
            false => std::task::Poll::Ready(Ok(())),
        }
    }
    fn poll_close(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        std::pin::Pin::new(&mut *self.c).poll_close(cx)
    }
}

impl<C: ClientPortalStore> ClientPortalStore for Corked<'_, C> {
    type PortalStore = C::PortalStore;
    fn portal_store(&self) -> &Self::PortalStore { self.c.portal_store() }
}

impl<C: ClientInfo> ClientInfo for Corked<'_, C> {
    fn socket_addr(&self) -> std::net::SocketAddr { self.c.socket_addr() }
    fn is_secure(&self) -> bool { self.c.is_secure() }
    fn protocol_version(&self) -> pgwire::messages::ProtocolVersion { self.c.protocol_version() }
    fn set_protocol_version(&mut self, v: pgwire::messages::ProtocolVersion) { self.c.set_protocol_version(v) }
    fn pid_and_secret_key(&self) -> (i32, pgwire::messages::startup::SecretKey) { self.c.pid_and_secret_key() }
    fn set_pid_and_secret_key(&mut self, pid: i32, key: pgwire::messages::startup::SecretKey) { self.c.set_pid_and_secret_key(pid, key) }
    fn state(&self) -> pgwire::api::PgWireConnectionState { self.c.state() }
    fn set_state(&mut self, s: pgwire::api::PgWireConnectionState) { self.c.set_state(s) }
    fn transaction_status(&self) -> pgwire::messages::response::TransactionStatus { self.c.transaction_status() }
    fn set_transaction_status(&mut self, s: pgwire::messages::response::TransactionStatus) { self.c.set_transaction_status(s) }
    fn metadata(&self) -> &std::collections::HashMap<String, String> { self.c.metadata() }
    fn metadata_mut(&mut self) -> &mut std::collections::HashMap<String, String> { self.c.metadata_mut() }
    fn session_extensions(&self) -> &pgwire::api::SessionExtensions { self.c.session_extensions() }
    fn sni_server_name(&self) -> Option<&str> { self.c.sni_server_name() }
    fn client_certificates<'b>(&self) -> Option<&[tokio_rustls::rustls::pki_types::CertificateDer<'b>]> { self.c.client_certificates() }
}

/// A statement as Parse gave it, and what was found of it once. Postgres settles a prepared statement's
/// parameter types, and its columns, when it is prepared. Finding them here plans the query, and libpq's
/// drivers (psycopg) bind, describe and execute a prepared statement every time it runs: each run
/// planned it three times. Clones share what was found.
#[derive(Clone)]
pub struct Prepared {
    sql: String,
    found: Arc<Found>,
    /// Its text is another language's statement read as Pondra's (`on_parse`, `in_language`): a spot in it is no place in
    /// the client's (E1).
    translated: bool,
    /// The context its portal's Describe and Execute run in: one inside its statement's (`Found::context`), made at its
    /// Bind, which finds what the statement keeps and keeps the texts its values were written into, going with the portal
    /// (a long prepared INSERT's: eight of them, held for the statement's life, were a statement's ~120 MB, audit 12-15
    /// L7). A statement's own is its statement's.
    context: Arc<crate::context::Context>,
}

#[derive(Default)]
struct Found {
    /// The statement's context (`context.rs`): its Describe reads its texts in it, and so does each portal's run for what is
    /// the statement's whatever its values (its text, its types). A portal's own texts are kept in a context inside this
    /// one (`Prepared::context`), so its bound text a Describe of it planned is not parsed again to run.
    context: Arc<crate::context::Context>,
    params: tokio::sync::OnceCell<Params>, // ($1, $2…: `param_types`, the first time they are asked for)
    takes: std::sync::OnceLock<Option<usize>>, // (how many: `takes`, read at its first Bind)
    /// A row write's as a Bind of texts takes them before any Describe, unplanned (`Backend::types`).
    unplanned: tokio::sync::OnceCell<Params>,
    columns: std::sync::Mutex<Columns>,
    /// What its Parse found of it (`Backend::analysed`), for the first Describe behind it.
    said: std::sync::Mutex<Option<Said>>,
    /// The columns its run answered, where they aren't those its client was told (`Backend::as_told`, `Backend::answered`).
    sent: std::sync::Mutex<Option<Arc<Schema>>>,
    /// Those of them that its values made so, not a change under it: the next run that answers them is not described again.
    varied: std::sync::OnceLock<Arc<Schema>>,
}

impl Found {
    /// The columns its client was told, if a Describe told it any that are kept.
    fn told(&self) -> Option<Arc<Schema>> {
        match &*self.columns.lock().unwrap() {
            Columns::Kept(schema, _) | Columns::Changed(schema) => Some(schema.clone()),
            Columns::Unknown | Columns::None | Columns::Each => None,
        }
    }

    /// Would a RETURNING of `now`'s columns answer those its client was told, by their Arrow types (all it has before it
    /// writes: `returning::promised`)? Changed from here on if not.
    fn answers(&self, now: &Schema) -> bool {
        let same = self.told().is_none_or(|told| self.varies(&told, now, |f| pg_type(f.data_type(), FieldFormat::Text).0));
        if !same {
            self.changed();
        }
        same
    }

    /// Are `now`'s columns those `told`, by the types `of` says, but for what a run's values alone make of them: a NULL bound
    /// for one, a whole number worked out of a parameter or out of a list, as a bigint where an int4 was told (`exact`), and a
    /// date moved by an interval of whole days, which is a date here and a timestamp in Postgres?
    fn varies(&self, told: &Schema, now: &Schema, of: impl Fn(&Field) -> Type) -> bool {
        let params = self.params.get().or(self.unplanned.get());
        let (widens, moves) = params.map_or((false, false), |p| (p.lists || p.stands.iter().any(|s| s.computed), p.moves));
        paired(told, now, |t, n| {
            let same = n.data_type().is_null() || of(t) == of(n);
            same || widens && whole(t) > 0 && whole(t) == whole(n) || moves && of(t) == Type::TIMESTAMP && of(n) == Type::DATE
        })
    }

    /// Its runs are refused until a Describe finds its columns afresh.
    fn changed(&self) {
        if let Some(told) = self.told() {
            *self.columns.lock().unwrap() = Columns::Changed(told);
        }
    }
}

/// What a statement says of its parameters (`Backend::param_types`).
#[derive(Default)]
struct Params {
    /// Each one's type: text where nothing says.
    types: Vec<Type>,
    /// Where each stands, by number less one.
    stands: Vec<crate::pg_params::Stands>,
    /// Is one an interval, by its client or by the statement?
    moves: bool,
    /// Is one a list of int4s or int2s that an answer is made of (`unnest($1)`, `$1[1]`)? A run's items are bigints.
    lists: bool,
}

/// What a Describe says of a statement (`Backend::said_of`): its parameters' types, its columns, and what of them is kept.
type Said = (Vec<Type>, Vec<FieldInfo>, Columns);

/// What a statement's Describe found, for the next one.
#[derive(Default)]
enum Columns {
    #[default]
    Unknown,
    /// No rows: a write or a session's command, as its text says.
    None,
    /// The columns a Describe told the client, which reads the rows by them until it asks again, and which tables' they are.
    Kept(Arc<Schema>, Places),
    /// The same, but the statement answers others since (a table altered, another search path), so its runs are refused
    /// (`Backend::answered`) until a Describe of a portal finds those afresh.
    Changed(Arc<Schema>),
    /// Described each time: a cursor's FETCH (its cursor may be declared again) or a SHOW.
    Each,
}

impl Prepared {
    fn new(sql: String) -> Self { Self::read_in(Default::default(), sql) }

    fn read_in(context: Arc<crate::context::Context>, sql: String) -> Self {
        Prepared { sql, found: Arc::new(Found { context: context.clone(), ..Default::default() }), translated: false, context }
    }

    /// It, where `last` was the statement its Parse takes the place of. A driver that prepares nothing sends a Parse for each run,
    /// and the same text again finds the tokens and the tree the last one was read as (`Context::beside`): they are the text's.
    /// What its names stand for (its types, its columns, whether they are there) is found afresh.
    fn after(self, last: &Prepared) -> Self {
        match self.sql == last.sql {
            true => Self::read_in(crate::context::Context::beside(&last.found.context), self.sql),
            false => self,
        }
    }

    /// It, as a portal Bind made of it runs it: in a context of its own, inside its statement's (`context`).
    fn portal(&self) -> Self { Prepared { context: crate::context::Context::inside(&self.found.context), ..self.clone() } }

    /// How many values a Bind of it brings: its own (`takes`), or as many as its client gave types for (`given`), where that is more.
    fn takes(&self, given: usize) -> Option<usize> { self.found.takes.get_or_init(|| takes(&self.sql)).map(|n| n.max(given)) }

    /// The columns a Describe of the portal answers without planning, if kept.
    fn kept(&self, format: &Format) -> Option<Vec<FieldInfo>> {
        match &*self.found.columns.lock().unwrap() {
            Columns::None => Some(vec![]),
            Columns::Kept(schema, places) => Some(described(schema, places, format)),
            Columns::Unknown | Columns::Changed(_) | Columns::Each => None,
        }
    }

    /// Did a Describe say it answers no rows? Its Execute then sends none (`unsent`).
    fn answers_none(&self) -> bool { matches!(*self.found.columns.lock().unwrap(), Columns::None) }

    /// What a Describe found, kept for the next one: the client reads its rows by the last it asked for.
    fn keep(&self, columns: Columns) { *self.found.columns.lock().unwrap() = columns; }
}

/// Are `a`'s columns and `b`'s of the same Postgres types, one by one?
fn alike(a: &Schema, b: &Schema) -> bool {
    let one_mark = |a: &Field, b: &Field| a.metadata().get(crate::column_types::MARK) == b.metadata().get(crate::column_types::MARK);
    paired(a, b, |a, b| (a.data_type() == b.data_type() && one_mark(a, b)) || typed_as(a) == typed_as(b))
}

/// Does each of the columns `told` hold what `sent`'s has, or refuse it (`each_row`: a whole number past it)? One whose values
/// go as text holds any, and a double any number; another cast would lose some of a value: a numeric's fraction, a timestamp's
/// time.
fn holds(told: &Schema, sent: &Schema) -> bool {
    paired(told, sent, |t, s| {
        let ((told, goes), sent) = (field_type(t, FieldFormat::Text), typed_as(s));
        s.data_type().is_null() || told == sent || goes == DataType::Utf8 || whole(t) > 0 && whole(t) == whole(s)
            || told == Type::FLOAT8 && sent == Type::NUMERIC || whole(s) == 1 && matches!(told, Type::FLOAT8 | Type::NUMERIC)
    })
}

/// Have `a` and `b` as many columns, and does `are` hold of each pair?
fn paired(a: &Schema, b: &Schema, are: impl Fn(&Field, &Field) -> bool) -> bool {
    a.fields().len() == b.fields().len() && a.fields().iter().zip(b.fields()).all(|(a, b)| are(a, b))
}

/// The Postgres type a Describe says of `f`, whatever the format its values go in.
fn typed_as(f: &Field) -> Type { field_type(f, FieldFormat::Text).0 }

/// The type a binary COPY FROM's values of `f`, a column of the table `rules` are of, come in: what a Describe says of the
/// column, a uuid's, a json's and a jsonb's as the table holds them.
fn column_type(rules: &crate::rules::Table, f: &Field) -> Type {
    match rules.columns.iter().find(|c| c.name == *f.name()).and_then(|c| c.held.clone()) {
        Some(held) => typed_as(&f.clone().with_metadata([(crate::column_types::MARK.to_string(), held)].into())),
        None => typed_as(f),
    }
}

/// 1 for a column of whole numbers, 2 for one of their lists, whatever their width; 0 for any other.
fn whole(f: &Field) -> u8 {
    match typed_as(f) {
        Type::INT2 | Type::INT4 | Type::INT8 => 1,
        Type::INT2_ARRAY | Type::INT4_ARRAY | Type::INT8_ARRAY => 2,
        _ => 0,
    }
}

/// Parse keeps the statement's text; what it takes and answers is found when first asked (`Prepared`).
#[derive(Default)]
struct Parser {
    /// The texts the door's Parses took, each user's by hash: one is looked at once (`Backend::analysed`).
    took: std::sync::Mutex<std::collections::HashSet<u64>>,
}

/// The most texts `Parser::took` holds: past it, it begins again.
const TOOK: usize = 10_000;

#[async_trait]
impl QueryParser for Parser {
    type Statement = Prepared;

    async fn parse_sql<C>(&self, _client: &C, sql: &str, _types: &[Option<Type>]) -> PgWireResult<Option<Prepared>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Ok(Some(Prepared::new(sql.to_string())))
    }

    // (Describe is answered by `do_describe_statement` and `do_describe_portal`, never from these.)
    fn get_parameter_types(&self, _: &Prepared) -> PgWireResult<Vec<Type>> { Ok(vec![]) }

    fn get_result_schema(&self, _: &Prepared, _: Option<&Format>) -> PgWireResult<Vec<FieldInfo>> { Ok(vec![]) }
}

/// A Bind's values by name, `"1"`, `"2"`…, as a request's params (`routines::Request::params`).
type Values = std::collections::HashMap<String, serde_json::Value>;

/// The portal's values, `$1`, `$2`…, each as the value a client sends `POST /sql` for it (`pg_values::param`), for the run
/// to bind: typed in its plan where it can, else into its text by its tree (`statement::run`). A parameter's type is the
/// client's (`given`), or else the one the query implies (`params`). `described`: for a Describe of the portal, whose columns
/// are of its values' own types (`exact`).
fn values_of(portal: &Portal<Prepared>, params: &Params, described: bool) -> PgWireResult<Values> {
    let mut values = Values::with_capacity(portal.parameter_len());
    for i in 0..portal.parameter_len() {
        let (t, binary) = read_as(given(&portal.statement, i), params.types.get(i), portal.parameter_format.is_binary(i));
        let raw = portal.parameters[i].as_deref();
        // (a list in an INSERT's rows goes as its text, which its column reads: a row of literals is written with no plan)
        let row = raw.filter(|_| params.stands.get(i).is_some_and(|s| s.row()));
        let v = match row.map(|raw| crate::pg_values::list_text(&t, raw, binary)).transpose().map_err(plain)?.flatten() {
            Some(text) => serde_json::Value::String(text),
            None => exact(params, i, &t, crate::pg_values::param(&t, raw, binary).map_err(plain)?, described),
        };
        values.insert((i + 1).to_string(), v);
    }
    Ok(values)
}

/// A value for each parameter to describe `statement` with, before any Bind: one of its type (`pg_values::sample`), read as a
/// value sent is, so its columns are worked out as its runs' are. None where each is NULL (`describe` plans that itself), in a
/// text that reads its literals, and in a write that answers no rows.
fn samples(statement: &StoredStatement<Prepared>, params: &Params) -> PgWireResult<Values> {
    let sql = &statement.statement.sql;
    if reads_literals(sql) || writes_alone(sql) {
        return Ok(Values::new());
    }
    let mut values = Values::with_capacity(params.types.len());
    for i in 0..params.types.len() {
        let (t, _) = read_as(given(statement, i), params.types.get(i), false);
        let v = crate::pg_values::param(&t, crate::pg_values::sample(&t).map(str::as_bytes), false).map_err(plain)?;
        values.insert((i + 1).to_string(), exact(params, i, &t, v, true));
    }
    Ok(if values.values().all(serde_json::Value::is_null) { Values::new() } else { values })
}

/// Parameter `i`'s value `v` of type `t`, cast to `t` where that decides an answer's type (`pg_params::Stands`): a numeric
/// each time (`$1 / 2` of a 5, `round($1, 2)` of a 100), and a NULL, which says none (`$1 * 2` of a float8's would be a bigint);
/// a whole number for a Describe (`described`), which then says an int4 of `i + $1` as Postgres does. The run works those out as
/// bigints, which overflow later, and sends them as told (`Backend::as_told`), or refuses one past that type (22003). A
/// Describe's interval is one of an hour whatever it is, for the timestamp a date moved by it is: moved by whole days it would
/// be a date (`Found::varies`).
fn exact(params: &Params, i: usize, t: &Type, v: serde_json::Value, described: bool) -> serde_json::Value {
    let stands = params.stands.get(i).copied().unwrap_or_default();
    let own = match *t {
        _ if stands.count => false,
        Type::INTERVAL if described => return serde_json::json!({"sql": "INTERVAL '1 hour'"}),
        Type::INT2 | Type::INT4 | Type::INT8 => stands.computed && (described || v.is_null()),
        _ => stands.shown, // (another type's value says it already: only a numeric's and a NULL are changed)
    };
    if own { crate::pg_values::exact(t, v) } else { v }
}

/// The type the client gave parameter `i` (`$1` is 0) at its Parse: None where it left it to the statement.
fn given(statement: &StoredStatement<Prepared>, i: usize) -> Option<Type> { statement.parameter_types.get(i).cloned().flatten().filter(|t| *t != Type::UNKNOWN) }

/// Is a plan asked for the types of `stmt`'s `n` parameters, which stand at `stands`? For one its client left to the statement:
/// any, for a Describe and for a query (`planned`); in a row write's run, a list alone, whose text says nothing untyped.
fn unsaid(stmt: &StoredStatement<Prepared>, n: usize, stands: &[crate::pg_params::Stands], planned: bool) -> bool {
    (0..n).any(|i| (planned || stands.get(i).is_some_and(|s| s.listed)) && given(stmt, i).is_none())
}

/// Did the client send a value in binary whose type it left to the statement? Only that type says what its bytes are.
fn untyped_binary(portal: &Portal<Prepared>) -> bool {
    (0..portal.parameter_len()).any(|i| portal.parameter_format.is_binary(i) && portal.parameters[i].is_some() && given(&portal.statement, i).is_none())
}

/// The type a Bind's value is read by, and whether it is read as binary: the client's type (`given`), else the statement's
/// (`types`), in the value's own format. A text the client typed TEXT or VARCHAR itself (pgjdbc's `setString`) for a
/// parameter the statement compares with a uuid or a jsonb is read as that type, as its string would be (`pg_trace`): a
/// text's bytes are its text in either format.
fn read_as(given: Option<Type>, inferred: Option<&Type>, binary: bool) -> (Type, bool) {
    match (given, inferred) {
        (Some(Type::TEXT | Type::VARCHAR), Some(ours)) if matches!(*ours, Type::UUID | Type::JSONB) => (ours.clone(), false),
        (given, ours) => (given.or_else(|| ours.cloned()).unwrap_or(Type::UNKNOWN), binary),
    }
}

/// Does `sql` read its literals in its text before any run binds a value: a COPY's query (`Copy::of`), a read of Postgres's
/// catalog, whose rewrite reads them (`pg_said`)? A Bind's values go into such a text by their places (`bound`).
fn reads_literals(sql: &str) -> bool { Copy::of(sql).is_some() || crate::pg_catalog::wanted(sql) }

/// Is `sql` a write of rows with no RETURNING, which answers no columns whatever its values are? Its Describe says so from
/// this alone: an INSERT of 30,000 rows had its 60,000 values written into its text and was parsed again for it.
fn writes_alone(sql: &str) -> bool { crate::statement::writes_rows(sql) && !crate::text::contains_ci(sql, "returning") }

/// `sql` with `$1`, `$2`… replaced by `values` (`values_of`), for what plans or reads a text with no values beside it (a
/// Describe's plan, an empty answer's columns, a COPY's query, a read of Postgres's catalog): by its tree, as its Execute's
/// run binds them (`routines::bind_given`: a `$1` in a string or a comment is no value's); by their places in the text, each
/// as its SQL text (`routines::written_in`, as the run's own binding by place writes it), for a text that reads its literals (`reads_literals`: its shape is what is
/// read, so it is kept) or that its tree can't bind.
fn bound(sql: &str, values: &Values) -> anyhow::Result<String> {
    let by_tree = match reads_literals(sql) {
        true => None,
        false => crate::routines::bind_given(sql, values).ok().filter(|b| b != sql),
    };
    if let Some(by_tree) = by_tree {
        return Ok(by_tree);
    }
    let literal = |i: usize| values.get(&i.to_string()).map_or_else(|| Ok("NULL".into()), crate::routines::written_in);
    match (1..=values.len()).map(literal).collect::<anyhow::Result<Vec<String>>>() {
        Ok(literals) => Ok(crate::pg_values::substitute(sql, &literals)),
        Err(_) => Ok(sql.to_string()), // (a value no literal reads: the text as sent, whose run says which `$n` it can't bind)
    }
}

/// How long rows already written wait for the next one before they go to the client.
const PACE: std::time::Duration = std::time::Duration::from_millis(50);

/// The next of an answer's rows. What is written and not sent yet (`unsent`) goes to the client when the next takes its time: it
/// may be an hour away (`WATCH t`), or a slow plan's. A row that is there already costs nothing more, and rows that come one
/// after another leave together, as before.
async fn paced<C, S>(client: &mut C, rows: &mut S, unsent: &mut bool) -> PgWireResult<Option<S::Item>>
where
    C: Sink<PgWireBackendMessage> + Unpin + Send,
    S: futures::Stream + Unpin + ?Sized,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    if let Some(row) = futures::FutureExt::now_or_never(futures::StreamExt::next(rows)) {
        return Ok(row);
    }
    if *unsent {
        tokio::select! {
            row = futures::StreamExt::next(rows) => return Ok(row),
            () = tokio::time::sleep(PACE) => client.flush().await?,
        }
        *unsent = false;
    }
    Ok(futures::StreamExt::next(rows).await)
}

/// Writes an answer's rows as its plan makes them, then what its statement said after them (`ended`: its End's
/// `answer::Status::notices`, in order), and returns the count its tag carries (`counted`). None once it has written `most`
/// (0: any number), what is left of them in `rows`. The rows before an error reach the client, then the error, as in Postgres.
async fn rows_out<C>(client: &mut C, rows: &mut QueryResponse, ended: Option<crate::answer::Ended>, most: usize) -> PgWireResult<Option<usize>>
where
    C: Sink<PgWireBackendMessage> + Unpin + Send,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let (mut n, mut unsent) = (0, true); // (its RowDescription goes ahead of a first row that takes its time)
    while let Some(row) = paced(client, rows.data_rows(), &mut unsent).await? {
        client.feed(PgWireBackendMessage::DataRow(row?)).await?;
        (n, unsent) = (n + 1, true);
        if n == most {
            return Ok(None);
        }
    }
    let status = ended.and_then(|e| e.lock().unwrap_or_else(|e| e.into_inner()).take()).unwrap_or_default();
    let count = counted(&status, n);
    for n in status.notices {
        client.feed(notice(n)).await?;
    }
    Ok(Some(count))
}

/// The rows of a run its Describe said answers none (a CALL's, a DO's, a script's: only its run knows them,
/// `statement::Described::Runs`): read to their end, not sent. The extended protocol has no RowDescription after a
/// Describe's NoData, so a client refuses a DataRow then (libpq: "server sent data without prior row description"), and
/// Postgres's own CALL answers only its tag. Its tag says what it did; a warning says what was held back and how to read it.
async fn unsent<C>(client: &mut C, rows: &mut QueryResponse, ended: Option<crate::answer::Ended>, sql: &str) -> PgWireResult<Response>
where
    C: Sink<PgWireBackendMessage> + Unpin + Send,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let mut n = 0;
    while let Some(row) = futures::StreamExt::next(rows.data_rows()).await {
        row?; // (an error after its rows is the statement's, as a sent answer's is)
        n += 1;
    }
    let mut status = ended.and_then(|e| e.lock().unwrap_or_else(|e| e.into_inner()).take()).unwrap_or_default();
    for said in std::mem::take(&mut status.notices) {
        client.feed(notice(said)).await?;
    }
    if n > 0 {
        let rows = if n == 1 { "row" } else { "rows" };
        let why = format!("its {n} {rows} not sent: its Describe said it answers none, as only its run knows its columns; sent as a simple query (no parameters, not prepared), it answers them");
        client.feed(notice(crate::answer::Notice::warning(why))).await?;
    }
    Ok(done(&status, sql))
}

/// The count a rows answer's tag carries: the rows sent, but a write's own where its End has one (`Status::rows`), a
/// RETURNING's rows written, of which `MAX_ROWS` may have sent fewer. psycopg's and JDBC's rowcount is the tag's, and it
/// says what the write did, as in Postgres. (A portal read a few rows an Execute counts its last Execute's, as Postgres's does.)
fn counted(status: &crate::answer::Status, sent: usize) -> usize {
    match (rows_tag(status.kind.as_ref()), status.rows) {
        (Some(_), Some(n)) => n as usize,
        _ => sent,
    }
}

/// A notice as Postgres sends it, with its own severity and code.
fn notice(n: crate::answer::Notice) -> PgWireBackendMessage { PgWireBackendMessage::NoticeResponse(graded(ErrorInfo::new(n.severity.word().into(), n.code.into(), n.text))) }

/// An error, or a notice, as it is sent: how grave it is said twice, as Postgres says it, for the drivers that read only the one
/// no server translates (`V`: postgres.js's `severity`).
fn graded<M: From<ErrorInfo>>(mut info: ErrorInfo) -> M {
    info.severity_nonlocalized = Some(info.severity.clone());
    info.into()
}

#[async_trait]
impl ExtendedQueryHandler for Backend {
    type Statement = Prepared;
    type QueryParser = Parser;

    fn query_parser(&self) -> Arc<Self::QueryParser> { self.parser.clone() }

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // (the rows this Execute sends are written inside this call, so the drain counts it until they are)
        let _busy = self.app.lake.node.drain.busy();
        let _talking = crate::txn::talking(self.named()); // (nor is the session idle in its transaction while this message is answered: rows a slow client takes slowly included)
        let most = message.max_rows.max(0) as usize; // (fewer than none is no limit, as Postgres reads it)
        let out = self.executed(&mut Corked::new(client), message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME), most).await;
        // (what a statement said after its rows, once a portal read a few at a time has sent its last, `executed`; one whose
        // portal went before its end, its rows' stream with it, is let go)
        let said: Vec<crate::answer::Notice> = {
            let mut said = vec![];
            self.late.lock().unwrap().retain(|e| match e.lock().unwrap_or_else(|e| e.into_inner()).take() {
                Some(status) => {
                    said.extend(status.notices);
                    false
                }
                None => Arc::strong_count(e) > 1,
            });
            said
        };
        for n in said {
            client.feed(notice(n)).await?;
        }
        self.forgotten(client.portal_store());
        if self.app.lake.node.drain.draining() {
            client.flush().await?; // (a node stopping writes the rows now, while the drain still counts this call)
        }
        out
    }

    // (psycopg describes the portal named after a DECLARE'd cursor right after the DECLARE: `cursor_portal`
    // makes it when asked, as Postgres has it. The unnamed portal is pgwire's `DEFAULT_NAME`, found by
    // `_on_describe`; only a named one can be a cursor.)
    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let Some(name) = message.name.clone().filter(|_| message.target_type == TARGET_TYPE_BYTE_PORTAL) {
            if client.portal_store().get_portal(&name).is_none() {
                self.stored.store(true, std::sync::atomic::Ordering::Relaxed);
                crate::temp::SESSION.sync_scope(self.named(), || cursor_portal(&*client, name));
            }
        }
        let client = &mut Corked::new(client);
        // (a statement that answers no rows says NoData whatever parameters it takes: pgwire's own answer says an empty
        // RowDescription where it takes any, which pgjdbc reads as a query's)
        if message.target_type == TARGET_TYPE_BYTE_STATEMENT {
            if let Some(Entry::Value(statement)) = client.portal_store().get_statement(message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME)) {
                let DescribeStatementResponse { parameters, fields, .. } = self.do_describe_statement(client, &statement).await?;
                client.feed(PgWireBackendMessage::ParameterDescription(ParameterDescription::new(parameters.iter().map(Type::oid).collect()))).await?;
                client.feed(match fields.is_empty() {
                    true => PgWireBackendMessage::NoData(NoData::new()),
                    false => PgWireBackendMessage::RowDescription(RowDescription::new(fields.iter().map(Into::into).collect())),
                }).await?;
                return Ok(());
            }
        }
        self._on_describe(client, message).await
    }

    // (pgwire's own Parse and Bind, their answers written at the Sync with the rest: `Corked`)
    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.clone().unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned());
        self.stored.store(true, std::sync::atomic::Ordering::Relaxed); // (a Bind's portal is of a statement a Parse stored)
        let mut message = message;
        let read = match self.in_language(self.language(), &message.query).await { // (its `$1`s are placeholders in the language's grammar too)
            Ok(read) => self.noted(&message.query, self.takes_statement(client, message.name.as_deref(), &read)).await.map(|()| read),
            refused => refused,
        };
        if read.is_err() && message.name.is_none() {
            self.forget_statement(client.portal_store(), &name); // (Postgres lets the unnamed one go before it reads the next)
        }
        let read = read?;
        let translated = read != message.query;
        message.query = read;
        let kept = match StoredStatement::parse(client, &message, self.query_parser()).await? {
            Some(mut stmt) => {
                if let Some(Entry::Value(last)) = client.portal_store().get_statement(&name) {
                    stmt.statement = stmt.statement.after(&last.statement);
                }
                stmt.statement.translated = translated;
                crate::pg_values::types(&mut stmt.parameter_types, &message.type_oids); // (pgvector's `vector` too)
                let looked = Box::pin(self.analysed(&self.user_of(client), &stmt)).await;
                if looked.is_err() && message.name.is_none() {
                    self.forget_statement(client.portal_store(), &name);
                }
                looked?;
                let kept = Arc::new(stmt);
                client.portal_store().put_statement(kept.clone());
                Some(kept)
            }
            None => {
                client.portal_store().put_empty_statement(&name);
                None
            }
        };
        self.parsed.lock().unwrap().insert(name, kept);
        client.feed(PgWireBackendMessage::ParseComplete(ParseComplete::new())).await?;
        Ok(())
    }

    // (Postgres's: one that isn't there is closed all the same. Its answer waits for the Sync, as a Parse's and a Bind's do)
    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => self.forget_statement(client.portal_store(), name),
            TARGET_TYPE_BYTE_PORTAL => {
                client.portal_store().rm_portal(name);
                self.under.lock().unwrap().remove(name);
            }
            kind => return Err(PgWireError::InvalidTargetType(kind)),
        }
        client.feed(PgWireBackendMessage::CloseComplete(CloseComplete::new())).await?;
        Ok(())
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let statement_name = message.statement_name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        let portal_name = message.portal_name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        match client.portal_store().get_statement(statement_name) {
            Some(Entry::Value(statement)) => {
                let values = message.parameters.len();
                if let Some(takes) = statement.statement.takes(statement.parameter_types.len()).filter(|n| *n != values) {
                    return Err(misfit(values, statement_name, takes));
                }
                self.takes_more(client.transaction_status(), &statement.statement.sql)?;
                if message.portal_name.is_some() && client.portal_store().get_portal(portal_name).is_some() {
                    return Err(error("42P03", format!("cursor \"{portal_name}\" already exists")));
                }
                self.formats_fit(&statement, &message).await?;
                let bound = StoredStatement::new(statement.id.clone(), statement.statement.portal(), statement.parameter_types.clone());
                client.portal_store().put_portal(Arc::new(Portal::try_new(&message, Arc::new(bound))?))
            }
            Some(Entry::Empty) if !message.parameters.is_empty() => return Err(misfit(message.parameters.len(), statement_name, 0)),
            Some(Entry::Empty) => client.portal_store().put_empty_portal(portal_name),
            None => return Err(PgWireError::StatementNotFound(statement_name.to_owned())),
        }
        let marks = self.marks.load(std::sync::atomic::Ordering::Relaxed);
        if marks > 0 {
            self.under.lock().unwrap().insert(portal_name.to_owned(), marks);
        }
        client.feed(PgWireBackendMessage::BindComplete(BindComplete::new())).await?;
        Ok(())
    }

    async fn do_query<C>(&self, client: &mut C, portal: &Portal<Self::Statement>, most: usize) -> PgWireResult<Response>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let user = self.user_of(client);
        let statement = &portal.statement.statement;
        if let Some(Ok(c)) = Copy::of(&statement.sql).filter(|c| c.as_ref().is_ok_and(|c| !c.to)) {
            return Box::pin(self.copy_from(client, &statement.sql, c)).await; // (a COPY's future is big, and every other run would hold and move its room)
        }
        self.signed().await?; // (a key lookup's and a plan's types, of what it may read: as whoever signed in, `scope`)
        // (its values go to the run as its request's (`piped`), which binds them typed in its plan or into its text by its
        // tree; a COPY's query and a read of Postgres's catalog read their literals in their text (`Copy::of`, `pg_said`'s
        // rewrite), so theirs are written into it first, `bound`)
        let written = portal.parameter_len() > 0 && reads_literals(&statement.sql);
        // (what is its statement's, whatever values it runs with, its statement's context keeps: its types, and its text
        // parsed once, where each portal's run finds it; not a key lookup's or a write's, whose run reads no tree of it:
        // `serve::point`'s plan is kept by its text, a write's values go in by place, `routines::bind_numbered`)
        // (awaited here, not in the run: a future held by another is moved with it)
        let params = crate::context::carried(statement.found.context.clone(), async {
            if !crate::statement::writes_rows(&statement.sql) && !self.pointed(&statement.sql).await {
                let _ = crate::parsed::read(&statement.sql);
            }
            crate::temp::SESSION.scope(self.named(), self.types(&portal.statement, untyped_binary(portal))).await
        })
        .await;
        let _told = self.telling(statement); // (its rows go as its Describe told them: `as_told`)
        self.fetched.store(most > 0, std::sync::atomic::Ordering::Relaxed);
        let run = Box::pin(async {
            let values = crate::temp::SESSION.sync_scope(self.named(), || values_of(portal, params, false))?; // (a timestamp's text with no zone is in the session's)
            let (sql, values) = match written {
                false => (std::borrow::Cow::Borrowed(&*statement.sql), values),
                true => (std::borrow::Cow::Owned(bound(&statement.sql, &values).map_err(self.err())?), Values::new()),
            };
            self.told(client, &user, &sql, values, &portal.result_column_format, true).await
        });
        // (a spot is one in its Parse's text, the client's, unless another language's read made that text
        // (`Prepared::translated`) or its values were written into it: E1)
        let out = crate::context::carried(statement.context.clone(), run).await.map_err(|e| match statement.translated || written {
            true => positioned(e, |_| None),
            false => e,
        })?;
        self.answered(&portal.statement).await?;
        match out {
            Response::Query(mut rows) if statement.answers_none() => {
                let ended = self.ended.lock().unwrap().take();
                Box::pin(unsent(client, &mut rows, ended, &statement.sql)).await
            }
            out => Ok(out), // (written by `executed`)
        }
    }

    async fn do_describe_statement<C>(&self, _client: &mut C, stmt: &StoredStatement<Self::Statement>) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    {
        let out = self.said_first(stmt).await;
        let (types, fields, columns) = self.noted(&stmt.statement.sql, out).await?;
        stmt.statement.keep(columns); // (its runs keep to what it told: `as_told`, `answers_none`)
        Ok(DescribeStatementResponse::new(types, fields))
    }

    async fn do_describe_portal<C>(&self, _client: &mut C, portal: &Portal<Self::Statement>) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    {
        let statement = &portal.statement.statement;
        let said = statement.found.said.lock().unwrap().take();
        if let Some((.., columns)) = said.filter(|(types, ..)| types.is_empty()) {
            statement.keep(columns); // (what its Parse found, of a statement no value changes)
        }
        if let Some(fields) = statement.kept(&portal.result_column_format) {
            return Ok(DescribePortalResponse::new(fields));
        }
        // (the history says the statement as its Parse sent it, its values apart, as an Execute's line does: `caught`)
        if let Err(e) = self.signed().await {
            return self.noted(&statement.sql, Err(e)).await;
        }
        let described = Box::pin(async {
            let values = values_of(portal, crate::context::carried(statement.found.context.clone(), self.types(&portal.statement, untyped_binary(portal))).await, true)?;
            // (a text that reads its literals has them written in first, as its Execute's has: `do_query`'s `written`)
            let written = reads_literals(&statement.sql);
            let (sent, values) = match written {
                true => (bound(&statement.sql, &values).map_err(self.err())?, Values::new()),
                false => (statement.sql.clone(), values),
            };
            // (a plan's error says where it stood in its Parse's text, the client's, unless another language's read made that
            // text or its values were written into it, as its Execute's does: E1)
            let (fields, columns) = self.describe(&pg_dialect(&self.app.lake, &sent, "", &self.scope()), &sent, &values, &portal.result_column_format, !statement.translated && !written).await?;
            statement.keep(columns);
            Ok(DescribePortalResponse::new(fields))
        });
        let out = crate::context::carried(statement.context.clone(), crate::temp::SESSION.scope(self.named(), described)).await; // (as whoever signed in, as above; in its portal's context)
        self.noted(&statement.sql, out).await
    }
}

/// The portal whose Execute panics, in the tests alone: what a message's turn leaves behind when it does (`messages::caught`).
#[cfg(test)]
pub(crate) const PANICS: &str = "panics";

impl Backend {
    /// An Execute of the portal `name`, for `most` rows at most (0: all of them). Its rows are written as its plan makes them: none
    /// is gathered first, and what a cancel or an error stops goes at once, its query's turn with it. A portal is run once, as
    /// Postgres runs it: one read in part goes on, one read to its end answers no more rows, and any other isn't run again.
    async fn executed<C>(&self, client: &mut C, name: &str, most: usize) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Prepared>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let portal = match client.portal_store().get_portal(name) {
            Some(Entry::Value(portal)) => portal,
            Some(Entry::Empty) => return Ok(client.feed(PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new())).await?),
            None => return Err(PgWireError::PortalNotFound(name.to_owned())),
        };
        let state = portal.state();
        let mut state = state.lock().await;
        // (one that ran already never reaches a statement's gate, so its transaction is asked here: a failed one, or one that
        // ended while idle, reads no further. The portal is left as it is: a ROLLBACK TO a savepoint after it lets it go on.
        // One whose own rows stopped while it waited failed it unheard: those made come first, then why they stopped)
        if !matches!(*state, PortalExecutionState::Initial) {
            let told = self.erred.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(e) = self.sessions.as_ref().and_then(|at| crate::txn::stops_a_portal(at, &self.session, told)) {
                return Err(self.err()(e));
            }
        }
        let (mut rows, ended) = match std::mem::replace(&mut *state, PortalExecutionState::Finished) {
            PortalExecutionState::Initial => match self.do_query(client, &portal, most).await? {
                Response::Query(rows) => (rows, self.ended.lock().unwrap().take()),
                done => {
                    if let Some(last) = Box::pin(self.answer(client, done, true)).await? {
                        client.feed(last).await?;
                    }
                    return Ok(());
                }
            },
            PortalExecutionState::Suspended(rows) => {
                // (a write that no transaction holds, the client's or its pipeline's, is in: a cancel request is too late for it)
                let sql = &portal.statement.statement.sql;
                let writes = || crate::statement::writes_rows(sql) || is_with(sql) && crate::with_writes::writes(sql);
                if self.failing().is_none() && !self.block.as_ref().is_some_and(|b| b.open()) && writes() {
                    crate::landing::reads_on();
                }
                (rows, None)
            }
            PortalExecutionState::Finished => return Err(error("55000", format!("portal \"{}\" cannot be run", as_sent(name)))),
        };
        #[cfg(test)]
        assert!(name != PANICS, "a panic of a test's own, as a statement's rows are sent");
        let last = match rows_out(client, &mut rows, ended.clone(), most).await? {
            Some(n) => {
                let end = rows_end(rows.command_tag(), n);
                let mut none = QueryResponse::new(rows.row_schema(), stream::empty());
                none.set_command_tag(rows.command_tag());
                *state = PortalExecutionState::Suspended(none);
                end
            }
            // (JDBC's fetchSize: what its statement says after its rows is written once they are all sent, `on_execute`: 12-01
            // audit L8)
            None => {
                self.late.lock().unwrap().extend(ended);
                *state = PortalExecutionState::Suspended(rows);
                PgWireBackendMessage::PortalSuspended(PortalSuspended::new())
            }
        };
        client.feed(last).await?;
        Ok(())
    }

    /// Refuses a Parse of `sql` as `name` (None: the unnamed one) as Postgres's does: text that is no one statement
    /// (`begins_a_statement`, `one_statement`), one its failed transaction doesn't take, and a name in use.
    fn takes_statement<C>(&self, client: &C, name: Option<&str>, sql: &str) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore,
        C::PortalStore: PortalStore<Statement = Prepared>,
    {
        begins_a_statement(sql)?;
        one_statement(sql)?;
        self.takes_more(client.transaction_status(), sql)?;
        match name.filter(|name| client.portal_store().get_statement(name).is_some()) {
            Some(name) => Err(error("42P05", format!("prepared statement \"{name}\" already exists"))),
            None => Ok(()),
        }
    }

    /// Refuses at its Parse a statement Postgres refuses there, before any value of it comes: one that can't be read, or that names
    /// a table or a column there is none of (`settled`). Its transaction then fails, as any statement's error fails it, and a
    /// driver that only prepares it is told. What this finds is kept for what comes behind (its tree, in its context; its columns,
    /// for its Describe: `Found::said`), and a text the door took once isn't looked at again: what is wrong with it since is its
    /// Describe's or its run's to say, as is all of a text past the length whose tree is always kept. So is all of one whose Bind
    /// came right behind it (`bound`: libpq's PQexecParams, pgjdbc, psycopg3): they answer it in the same turn, and plan it anyway.
    async fn analysed(&self, user: &str, stmt: &StoredStatement<Prepared>) -> PgWireResult<()> {
        let (statement, sql) = (&stmt.statement, &stmt.statement.sql);
        if sql.len() > crate::parsed::SHORT || self.bound.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(());
        }
        let text = std::hash::BuildHasher::hash_one(&datafusion::common::hash_utils::RandomState::with_seed(0), (user, sql));
        if self.parser.took.lock().unwrap().contains(&text) {
            return Ok(());
        }
        let alone = writes_alone(sql);
        let named = Box::pin(async {
            // (another language's text was read as it was said (`in_language`))
            if !statement.translated {
                if let Some(e) = self.unread(user, sql).await {
                    let at = crate::codes::at(&e);
                    return Err(positioned(self.err()(e), |_| at));
                }
            }
            match alone {
                true => crate::write::names_there(&self.app, &self.placed(sql.clone()).await?, &self.signed().await?).await.map_err(self.err()),
                false => Ok(()),
            }
        });
        let mut looked = crate::context::carried(statement.found.context.clone(), crate::temp::SESSION.scope(self.named(), named)).await;
        if looked.is_ok() && !alone && (is_query(sql) || crate::statement::writes_rows(sql)) {
            match Box::pin(self.said_of(stmt)).await {
                Ok(said) => *statement.found.said.lock().unwrap() = Some(said),
                Err(e) if settled(&e, statement.takes(0)) => looked = Err(e),
                Err(_) => {} // (a value may make it right: its Describe or its run says)
            }
        }
        if looked.is_ok() {
            let mut took = self.parser.took.lock().unwrap();
            if took.len() >= TOOK {
                took.clear();
            }
            took.insert(text);
        }
        self.noted(sql, looked).await
    }

    /// `said_of`, or what its Parse found just before.
    async fn said_first(&self, stmt: &StoredStatement<Prepared>) -> PgWireResult<Said> {
        let said = stmt.statement.found.said.lock().unwrap().take();
        match said {
            Some(said) => Ok(said),
            None => Box::pin(self.said_of(stmt)).await,
        }
    }

    /// Refuses a Parse or a Bind of `sql` in a transaction that takes nothing more but its end (25P02), as Postgres does, so an
    /// error is told where the client looks for it; its Execute would be refused in any case. `told`: the status its client was
    /// last told, which is all that is looked at out of a failed one.
    fn takes_more(&self, told: TransactionStatus, sql: &str) -> PgWireResult<()> {
        if told != TransactionStatus::Error || says_nothing(sql) || crate::text::control(sql).is_some_and(|w| w.starts_with("COMMIT") || w.starts_with("ROLLBACK")) {
            return Ok(());
        }
        match self.sessions.as_ref().and_then(|at| crate::txn::stops_a_portal(at, &self.session, true)) {
            Some(e) => Err(self.err()(e)),
            None => Ok(()),
        }
    }

    /// Refuses a Bind of `stmt` that says two or more formats of its values, or of its columns, and not each one's (08P01), as
    /// Postgres does: none, and one for them all, fit any number. Its columns are those its client was told; for a Bind that says
    /// several with no Describe before it (pgx's `cache_describe`) they are worked out, and kept as a Describe's are: the
    /// portal's Describe behind it plans nothing again. A statement that answers no rows takes any.
    async fn formats_fit(&self, stmt: &StoredStatement<Prepared>, bind: &Bind) -> PgWireResult<()> {
        let (formats, values) = (bind.parameter_format_codes.len(), bind.parameters.len());
        if formats > 1 && formats != values {
            return Err(error("08P01", format!("bind message has {formats} parameter formats but {values} parameters")));
        }
        let formats = bind.result_column_format_codes.len();
        if formats < 2 {
            return Ok(());
        }
        let statement = &stmt.statement;
        let columns = match statement.found.told() {
            Some(told) => told.fields().len(),
            None if statement.answers_none() => 0,
            None => {
                let said = self.said_first(stmt).await;
                let (_, fields, columns) = self.noted(&statement.sql, said).await?;
                if !fields.is_empty() {
                    statement.keep(columns); // (one said to answer none is held to that only by a Describe its client sent: `unsent`)
                }
                fields.len()
            }
        };
        match columns == 0 || columns == formats {
            true => Ok(()),
            false => Err(error("08P01", format!("bind message has {formats} result formats but query has {columns} columns"))),
        }
    }

    /// Is `sql` a key lookup this connection's user may read (`serve::point`)? Its plan is worked out once for its text,
    /// whatever values it is sent with, and its run reads no tree.
    async fn pointed(&self, sql: &str) -> bool { matches!(crate::serve::point(&self.app.lake, sql, &self.scope()).await, Ok(Some(p)) if !p.by_column()) }

    /// What a Describe says of a statement: the types of its parameters, those the client gave at its Parse as it gave them and
    /// the rest as the statement implies them; its columns; and what of them its runs keep to.
    async fn said_of(&self, stmt: &StoredStatement<Prepared>) -> PgWireResult<Said> {
        let statement = &stmt.statement;
        let sql = pg_dialect(&self.app.lake, &statement.sql, "", &self.scope());
        self.signed().await?; // (as whoever signed in, as the statement will run: its grants decide what it is told, 11-08 audit M6)
        let described = Box::pin(async {
            let params = self.types(stmt, true).await;
            let said = |i: usize| given(stmt, i).or_else(|| params.types.get(i).filter(|t| **t != Type::UNKNOWN).cloned()).unwrap_or(Type::TEXT);
            let types = (0..params.types.len().max(stmt.parameter_types.len())).map(said).collect();
            let samples = samples(stmt, params)?;
            let sampled = match samples.is_empty() {
                true => None,
                false => self.describe(&sql, &statement.sql, &samples, &Format::UnifiedText, false).await.ok(),
            };
            let (fields, columns) = match sampled {
                Some(said) => said,
                None => self.describe(&sql, &statement.sql, &Values::new(), &Format::UnifiedText, !statement.translated).await?, // (each a NULL, its error the statement's own)
            };
            Ok((types, fields, columns))
        });
        crate::context::carried(statement.found.context.clone(), crate::temp::SESSION.scope(self.named(), described)).await // (its temporary tables too)
    }

    /// `statement`'s run keeps to the columns a Describe told its client, until the guard drops (`as_told`).
    fn telling(&self, statement: &Prepared) -> Told<'_> {
        *statement.found.sent.lock().unwrap() = None; // (an earlier run's, which failed after it)
        *self.running.lock().unwrap() = Some(statement.found.clone()).filter(|found| found.told().is_some());
        Told(&self.running)
    }

    /// Refuses a prepared statement whose columns are no more those its client was told, as Postgres refuses it (0A000), where
    /// its run answered others (`as_told`). Which it is, a change under it (a table altered, another search path) or only this
    /// run's values, a Describe of it says; not asked where its values are known to make such columns of those told
    /// (`Found::varies`), nor of a statement that wrote, which can't be refused now (a RETURNING was asked before:
    /// `returning::promised`).
    async fn answered(&self, stmt: &StoredStatement<Prepared>) -> PgWireResult<()> {
        let found = &stmt.statement.found;
        let (Some(sent), Some(told)) = (found.sent.lock().unwrap().take(), found.told()) else { return Ok(()) };
        let wrote = || told.fields().len() == sent.fields().len() && !crate::statement::plain_statement(&stmt.statement.sql);
        if found.varies(&told, &sent, typed_as) || found.varied.get().is_some_and(|known| alike(known, &sent)) || wrote() {
            return Ok(());
        }
        if holds(&told, &sent) && !matches!(Box::pin(self.said_of(stmt)).await, Ok((.., Columns::Kept(now, _))) if alike(&now, &sent)) {
            let _ = found.varied.set(sent);
            return Ok(());
        }
        found.changed();
        Err(plain(crate::returning::changed()))
    }

    /// A Describe that failed: the client gives up on the statement at that error, so it never runs, and it
    /// is recorded here as failed, as `caught` records every statement that runs (`audit::statement`: the
    /// history and the audit log). Metabase's and DBeaver's catalog queries failed this way, unrecorded.
    async fn noted<T>(&self, sql: &str, out: PgWireResult<T>) -> PgWireResult<T> {
        let Err(e) = out else { return out };
        let by = self.who();
        let failed = crate::audit::statement(&self.app, Some(&by), sql, async { Err::<T, _>(e) });
        crate::temp::SESSION.scope(self.named(), failed).await
    }

    /// A statement's `param_types`, worked out once (`Prepared`). `described`: for a Describe of the statement, whose answer
    /// the client sends its values by (asyncpg's every statement), and for a value sent in binary untyped (`untyped_binary`);
    /// a row write's are planned only for these. A Bind of texts with no Describe before it (node-postgres, pgbench's -M
    /// extended: a Parse for each run) takes them unplanned, as the write casts them to its columns, and pays for no plan.
    async fn types<'a>(&self, stmt: &'a StoredStatement<Prepared>, described: bool) -> &'a Params {
        let (found, sql) = (&stmt.statement.found, &stmt.statement.sql);
        if let Some(params) = found.params.get().or_else(|| found.unplanned.get().filter(|_| !described)) {
            return params;
        }
        let writes = || crate::statement::writes_rows(sql) || is_with(sql) && crate::write::parse(sql).is_some();
        let planned = described || !writes();
        let params = if planned { &found.params } else { &found.unplanned };
        params.get_or_init(|| async { self.param_types(&pg_dialect(&self.app.lake, sql, "", &self.scope()), stmt, planned).await }).await
    }

    /// The types of `$1`, `$2`… as the query implies them (`WHERE id = $1`: id's type); text when it doesn't say, and for
    /// some of those `stmt`'s client gave types itself (`given`). `planned`: a row write's too (`types`).
    async fn param_types(&self, sql: &str, stmt: &StoredStatement<Prepared>, planned: bool) -> Params {
        let mut params = self.inferred(sql, stmt, planned).await;
        for (i, ty) in crate::pg_types::params(&self.app.lake, sql, &self.scope(), planned).await {
            // (a uuid's: asyncpg sends it as one, and `pg_values` takes it as Postgres's text or binary; a jsonb's is
            // read as jsonb's text there, as the string it is compared with would be)
            let ours = match ty {
                crate::pg_types::Ty::Json => Type::JSON,
                crate::pg_types::Ty::Jsonb => Type::JSONB,
                _ => Type::UUID,
            };
            match params.types.get_mut(i) {
                Some(t) if *t == Type::TEXT => *t = ours,
                Some(t) if *t == Type::TEXT_ARRAY => *t = crate::pg_values::list_of(&ours).unwrap_or(Type::TEXT_ARRAY),
                _ => {}
            }
        }
        let types: Vec<Type> = params.types.iter().enumerate().map(|(i, t)| given(stmt, i).unwrap_or_else(|| t.clone())).collect();
        params.moves = types.contains(&Type::INTERVAL);
        params.lists = types.iter().zip(&params.stands).any(|(t, s)| s.shown && matches!(*t, Type::INT2_ARRAY | Type::INT4_ARRAY));
        params
    }

    /// `param_types`, but for uuids and jsons (`pg_types`), which are text to the planner.
    async fn inferred(&self, sql: &str, stmt: &StoredStatement<Prepared>, planned: bool) -> Params {
        if let Ok(Some(p)) = crate::serve::plan(&self.app.lake, sql, &self.scope()).await {
            // (a key lookup's: its key's types, or their casts', unplanned)
            let mut types: Vec<Type> = p.parameters(sql).iter().map(|t| pg_type(t, FieldFormat::Text).0).collect();
            cast_types(sql, &mut types, |_| false);
            return Params { types, ..Default::default() };
        }
        let n = stmt.statement.takes(0).unwrap_or_default();
        if n == 0 {
            return Params::default();
        }
        let mut types = unplanned(&stmt.statement.sql, sql, n);
        let statement = crate::pg_types::one(sql);
        let stands = statement.as_ref().map(crate::pg_params::stands).unwrap_or_default();
        arithmetic_types(sql, &mut types); // (an operand of + - * / %: a number's own type, as Postgres gives it)
        // (a row write is planned and never run where its types are asked for, `unsaid`: DataFusion gives INSERT's VALUES and
        // UPDATE's SET their columns' types, and a WHERE's what it compares with, so asyncpg sends an int as one. Any other
        // write stays text)
        let rows = matches!(statement, Some(ast::Statement::Query(_) | ast::Statement::Insert(_) | ast::Statement::Update(_) | ast::Statement::Delete(_)));
        let mut found = std::collections::HashMap::new();
        if unsaid(stmt, n, &stands, planned) && (rows || crate::write::parse(sql).is_none()) && session_command(sql).is_none() && !crate::set::is(sql) && Copy::of(sql).is_none() && !crate::script::is(sql) {
            let probes = crate::pg_params::probes(sql, statement.as_ref());
            for probe in &probes.texts {
                for (i, f) in self.implied(probe, &probes.worked).await.unwrap_or_default() {
                    found.entry(i).or_insert(f);
                }
            }
            // (over what arithmetic says: the first place that types it does, as `pg_params::implied` reads them)
            for (i, f) in &found {
                // (by its field, so one compared with an INET is an inet, which asyncpg then sends as one)
                let t = match field_type(f, FieldFormat::Text).0 {
                    Type::INET => Type::INET,
                    _ => pg_type(f.data_type(), FieldFormat::Text).0,
                };
                let t = if probes.lists.contains(i) { crate::pg_values::list_of(&t).unwrap_or(Type::TEXT_ARRAY) } else { t };
                if let Some(slot) = types.get_mut(*i).filter(|slot| t != Type::TEXT || **slot != Type::UNKNOWN) {
                    *slot = t;
                }
            }
        }
        for (t, s) in types.iter_mut().zip(&stands) {
            if s.count {
                *t = Type::INT8;
            }
        }
        cast_types(sql, &mut types, |i| found.contains_key(&i)); // ($1::vector, CAST($2 AS date): the cast's type)
        Params { types, stands, ..Default::default() }
    }

    /// The fields of a probe's parameters, by number less one, from its plan (`pg_params::implied`). None where it doesn't plan.
    async fn implied(&self, probe: &str, worked: &[(usize, BinaryOperator)]) -> Option<std::collections::HashMap<usize, FieldRef>> {
        let sql = crate::routines::expand(&self.app.lake, probe, &self.scope()).await.ok()?;
        planned_parameters(&self.session(&sql, "").await.ok()?, &sql, worked).await
    }

    /// `sql` with the session's search path written in (`path.rs`). Only a session that set one:
    /// without, `routines::expand` still answers `current_schema()` (as `door` does for every door),
    /// and drivers' catalog queries go on as sent.
    async fn placed(&self, sql: String) -> PgWireResult<String> {
        let scope = self.scope();
        match crate::path::current(&self.app.lake, &scope) {
            Some(_) => crate::path::door(&self.app.lake, &sql, &Default::default(), &scope).await.map_err(self.err()),
            None => Ok(sql),
        }
    }

    /// The columns a statement returns (none for writes and session commands), and what of them a
    /// prepared statement may keep (`Columns`). `sql` is what is planned (rewritten for Postgres's catalog);
    /// `written` is the statement as the client sent it, whose uuids and column names are the answer's, as
    /// `run` has them (a rewrite turns `current_user` into a literal, and the literal has no name of its own). `values`:
    /// a portal's Bind's (`values_of`), or for a Describe of the statement one of each parameter's type (`samples`); none, and
    /// its plans read each `$i` as NULL. `spots`:
    /// `written` is the client's own text, so a plan's error says where it stood in it (`spot_of`, E1). What the door answers
    /// by its wire comes first (SHOW, COPY) and a key lookup's columns, unplanned; the rest is read as
    /// `run` reads it (`statement::described_here`), and a query is planned here, with Postgres's catalog where it reads it.
    async fn describe(&self, sql: &str, written: &str, values: &Values, format: &Format, spots: bool) -> PgWireResult<(Vec<FieldInfo>, Columns)> {
        use crate::statement::Described;
        if writes_alone(written) {
            return Ok((vec![], Columns::None));
        }
        let client = written;
        let explained = self.explained(sql, values)?;
        let sql = explained.as_ref().map_or(sql, |e| e.text.as_str());
        let sql = &self.placed(sql.to_string()).await?; // (the session's search path, as `run` has it)
        let written = self.placed(written.to_string()).await?;
        if let Some((_, column)) = show_column(sql) {
            // A SHOW sends one row of one text column (`session_command`): Describe must say so, or pgjdbc and
            // prepared psycopg statements fail on a row with no column description.
            return Ok((vec![FieldInfo::new(column, None, None, Type::VARCHAR, FieldFormat::Text)], Columns::Each));
        }
        if Copy::of(sql).is_some() {
            return Ok((vec![], Columns::None)); // (a COPY's columns come with its data)
        }
        // (a key lookup's columns, unplanned, typed by its table: its plan is kept by its text, whatever values it is sent
        // with (`serve::point`); not where a temporary table may stand for the lake's, as its run asks)
        if !crate::temp::mentioned(sql) {
            let scope = self.scope();
            let point = crate::serve::plan(&self.app.lake, sql, &scope).await.ok().flatten();
            if let Some((schema, shape)) = point.and_then(|p| Some((p.schema().ok()?, p.shape(&scope)))) {
                let schema = crate::pg_types::typed(&schema, &shape);
                return Ok((described(&schema, &shape.places, format), Columns::Kept(schema, shape.places)));
            }
        }
        // (a Bind's values written in by the tree (`bound`), or each `$i` as NULL: no plan reads a placeholder)
        let probe = match values.is_empty() {
            true => nulled(sql),
            false => bound(sql, values).map_err(self.err())?,
        };
        // (planned as the statement the client sent: a refusal names the columns that one names, `script::asked`)
        let schema = match crate::authored::door(client, crate::statement::described_here(&self.app, &probe, &self.scope())).await.map_err(self.err())? {
            // (FETCH's columns are its cursor's, which a DECLARE may change: asked each time)
            Described::Cursor(columns) => return Ok((columns.map_or(vec![], |s| described(&s, &[], format)), Columns::Each)),
            Described::Count | Described::Nothing | Described::Runs => return Ok((vec![], Columns::None)), // (a transaction's word sends none)
            Described::Said(schema) | Described::Rows(schema) => schema,
            Described::Query(text) => {
                let text = crate::sys::planned(&text).map_err(self.err())?;
                let ctx = crate::authored::door(client, self.session(&text, "")).await?;
                match planned_schema(&ctx, &text).await {
                    Ok(schema) => schema,
                    Err(e) => {
                        // (said where it stood in the client's text, as its run would say it: E1)
                        let at = match spots {
                            true => self.spot_of(&e, client, sql).await,
                            false => None,
                        };
                        return Err(positioned(self.err()(e), |_| at));
                    }
                }
            }
        };
        // (a plain EXPLAIN answers Postgres's one column here (`response`): planned above, so a wrong one is refused)
        let schema = match explained {
            Some(e) if e.json || e.query.is_some() => crate::explain::postgres_columns(e.json),
            _ => schema,
        };
        let shape = crate::pg_types::columns_kept(&self.app.lake, &written, &self.scope()).await; // (its uuids, from the statement as written, as `run` has them)
        let schema = crate::pg_types::typed(&schema, &shape);
        Ok((described(&schema, &shape.places, format), Columns::Kept(schema, shape.places.clone())))
    }
}

/// The fields of `$1`, `$2`… of `sql`, a probe, in `ctx` by where they stand in its plan, made and never run, by number less
/// one (`pg_params::implied`, with the probes' `worked`). None where it doesn't plan.
async fn planned_parameters(ctx: &datafusion::prelude::SessionContext, sql: &str, worked: &[(usize, BinaryOperator)]) -> Option<std::collections::HashMap<usize, FieldRef>> {
    let sql = crate::sys::planned(sql).ok()?;
    Some(crate::pg_params::implied(&crate::engine::planned(ctx, &sql).await.ok()?, worked))
}

/// Does `sql` begin as a query does?
fn is_query(sql: &str) -> bool {
    let word = crate::text::first_word(sql).split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default();
    ["select", "with", "values", "table"].iter().any(|w| word.eq_ignore_ascii_case(w))
}

/// Is `e`, which a look at a statement of `values` parameters ended in, the statement's own whatever values come? A name there is
/// none of is, and of one that takes no values, all but a missing right, which Postgres's run asks, not its Parse.
fn settled(e: &PgWireError, values: Option<usize>) -> bool {
    let PgWireError::UserError(info) = e else { return false };
    matches!(info.code.as_str(), "42P01" | "42703" | "42702" | "3F000") || values == Some(0) && info.code != "42501"
}

/// Does `sql` start with a WITH, which may write (`with_writes::of`)?
fn is_with(sql: &str) -> bool { crate::text::first_word(sql).get(..4).is_some_and(|w| w.eq_ignore_ascii_case("with")) }

/// Where an unknown parameter is an operand of `+ - * / %` (`$1 * 1000000000000000 + $2`), its type as Postgres gives it: the
/// other operand's. A client that sends text (pgbench, node-postgres, psycopg's str) then lands as that number, not as text.
/// Written into `types`, before what a plan says, which knows its other places too. A parameter whose other operand is a
/// column or a function is UNKNOWN, which `pg_values::read` writes as a number when it reads as one. A parse and a walk, with
/// no plan, so a write takes it too (`INSERT … VALUES ($1 * …)`).
fn arithmetic_types(sql: &str, types: &mut [Type]) {
    let Some(statement) = crate::pg_types::one(sql) else { return };
    let mut typed: Vec<Option<Type>> = vec![None; types.len()];
    // (a parameter can wait on another's type: the walk runs again until nothing changes, four passes at most)
    for _ in 0..4 {
        let mut changed = false;
        arithmetic_params(&statement, |i, other| {
            if i < typed.len() && typed[i].is_none() {
                if let Some(t) = numeric_type(other, &typed) {
                    typed[i] = Some(t);
                    changed = true;
                }
            }
        });
        if !changed {
            break;
        }
    }
    // (what is left has an other operand that is a column, a function or another unknown parameter)
    let mut unknown = Vec::new();
    arithmetic_params(&statement, |i, other| {
        if i < typed.len() && typed[i].is_none() && numeric_type(other, &typed).is_none() {
            unknown.push(i);
        }
    });
    for i in unknown {
        typed[i] = Some(Type::UNKNOWN);
    }
    for (t, found) in types.iter_mut().zip(typed) {
        if let Some(found) = found {
            *t = found;
        }
    }
}

/// Each parameter that is an operand of `+ - * / %` in `statement`, with the other operand (`$1 + col` gives `$1` and
/// `col`). `f` sees them in the statement's order, through `walk`, the one walk of the tree.
fn arithmetic_params(statement: &ast::Statement, mut f: impl FnMut(usize, &Expr)) {
    let _ = crate::walk::visit_expressions(statement, |e| {
        if let Expr::BinaryOp { left, op, right } = e {
            if is_arithmetic(op) {
                for (operand, other) in [(left, right), (right, left)] {
                    if let Some(i) = crate::pg_trace::param(operand) {
                        f(i, other);
                    }
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Is `op` one of the operators whose operands Postgres types alike: `+ - * / %`.
pub(crate) fn is_arithmetic(op: &BinaryOperator) -> bool {
    matches!(op, BinaryOperator::Plus | BinaryOperator::Minus | BinaryOperator::Multiply | BinaryOperator::Divide | BinaryOperator::Modulo)
}

/// The numeric type of `e` where it reads without its column: a number literal, a parameter `typed` has a numeric type for,
/// a CAST, a sign on one of those, or an arithmetic operator on two of them. None for a column, a function, a string, or a
/// parameter not typed yet.
fn numeric_type(e: &Expr, typed: &[Option<Type>]) -> Option<Type> {
    if let Some(i) = crate::pg_trace::param(e) {
        return typed.get(i).cloned().flatten();
    }
    match e {
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => Some(number_type(n)),
            _ => None,
        },
        Expr::Nested(inner) | Expr::UnaryOp { op: UnaryOperator::Plus | UnaryOperator::Minus, expr: inner } => numeric_type(inner, typed),
        Expr::Cast { kind: CastKind::Cast | CastKind::DoubleColon, data_type, .. } => cast_type(data_type),
        Expr::BinaryOp { left, op, right } if is_arithmetic(op) => Some(wider(numeric_type(left, typed)?, numeric_type(right, typed)?)),
        _ => None,
    }
}

/// The type of a number literal as Postgres reads it: int4 if it fits, int8 if it fits a bigint, else numeric; a point or
/// an exponent makes it numeric.
fn number_type(n: &str) -> Type {
    if n.contains(['.', 'e', 'E']) {
        Type::NUMERIC
    } else if n.parse::<i32>().is_ok() {
        Type::INT4
    } else if n.parse::<i64>().is_ok() {
        Type::INT8
    } else {
        Type::NUMERIC
    }
}

/// A statement's `n` parameters before `sql`, its text as Pondra reads it, says more of them: those its client's own, `said`,
/// names, each text, but one that `sql` leaves out (`generate_subscripts(indkey, $1::int)`, whose dimension no list here has)
/// of the type it is cast to there: a client sends a value for each it wrote.
fn unplanned(said: &str, sql: &str, n: usize) -> Vec<Type> {
    let mut types = vec![Type::TEXT; n];
    let kept: std::collections::HashSet<usize> = crate::text::numbered(sql).into_iter().map(|(_, i)| i).collect(); // (read once: an INSERT's rows bring 60,000)
    if (1..=n).any(|i| !kept.contains(&i)) {
        cast_types(said, &mut types, |_| false);
    }
    types
}

/// Where a parameter is cast (`$1::vector`, `CAST($2 AS date)`), the cast's type, as Postgres describes such a parameter:
/// a client then sends its value as that type (asyncpg sends a registered `vector`, pgvector's codec, or a `date` as one).
/// Written into `types` over what the plan gave (`said`: did it say of this one?), but where that is an earlier place's
/// (`b = $1 OR $1::int IS NULL`: b's), as the first place that types a parameter does. A type `named_type` doesn't name is left
/// as found. A parse and a walk, only for a statement that says `::` or CAST.
fn cast_types(sql: &str, types: &mut [Type], said: impl Fn(usize) -> bool) {
    if !sql.contains("::") && !crate::text::contains_ci(sql, "cast") {
        return;
    }
    let Some(statement) = crate::pg_types::one(sql) else { return };
    let mut met = vec![false; types.len()]; // (typed by a place already: a cast's own `$1` is met after it)
    let _ = crate::walk::visit_expressions(&statement, |e| {
        let cast = match e {
            Expr::Cast { kind: CastKind::Cast | CastKind::DoubleColon, expr, data_type, .. } => crate::pg_trace::param(expr).zip(named_type(data_type)),
            _ => None,
        };
        let place = cast.as_ref().map(|(i, _)| *i).or_else(|| crate::pg_trace::param(e).filter(|i| said(*i)));
        if let Some(i) = place.filter(|i| met.get(*i) == Some(&false)) {
            met[i] = true;
            if let Some((_, t)) = cast {
                types[i] = t;
            }
        }
        ControlFlow::<()>::Continue(())
    });
}

/// The Postgres type a cast names, of those a parameter is read as (`bind`, `pg_values`): a number's (`cast_type`), text,
/// varchar, bool, date, time, timestamp with or without its zone, interval, uuid, json, jsonb, bytea, inet, pgvector's
/// `vector`, oid, and a list of any of them. None for any other type.
fn named_type(t: &ast::DataType) -> Option<Type> {
    use ast::{DataType as D, TimezoneInfo as Z};
    if let Some(t) = cast_type(t) {
        return Some(t);
    }
    Some(match t {
        D::Text | D::String(_) => Type::TEXT,
        D::Varchar(_) | D::CharacterVarying(_) => Type::VARCHAR,
        D::Bool | D::Boolean => Type::BOOL,
        D::Date => Type::DATE,
        D::Time(_, Z::None | Z::WithoutTimeZone) => Type::TIME,
        D::Timestamp(_, Z::WithTimeZone | Z::Tz) => Type::TIMESTAMPTZ,
        D::Timestamp(..) | D::TimestampNtz(_) => Type::TIMESTAMP,
        D::Interval { .. } => Type::INTERVAL,
        D::Uuid => Type::UUID,
        D::JSON => Type::JSON,
        D::JSONB => Type::JSONB,
        D::Bytea => Type::BYTEA,
        D::IntUnsigned(_) | D::IntegerUnsigned(_) => Type::OID, // (`oid`, as `pg_catalog::rewrite` casts it)
        D::Array(ast::ArrayElemTypeDef::SquareBracket(e, _)) => return crate::pg_values::list_of(&named_type(e)?),
        D::Custom(name, _) => match name.to_string().to_lowercase().as_str() {
            "vector" => crate::pg_values::vector_type(),
            "inet" => Type::INET,
            "oid" => Type::OID,
            "timestamptz" => Type::TIMESTAMPTZ,
            _ => return None,
        },
        _ => return None,
    })
}

/// The numeric type a CAST names, as Postgres's casts give it: BIGINT is int8, DOUBLE PRECISION float8, and FLOAT(p) is
/// real up to 24 digits of precision. None for any other type.
fn cast_type(t: &ast::DataType) -> Option<Type> {
    Some(match t {
        ast::DataType::SmallInt(_) | ast::DataType::Int2(_) => Type::INT2,
        ast::DataType::Int(_) | ast::DataType::Integer(_) | ast::DataType::Int4(_) => Type::INT4,
        ast::DataType::BigInt(_) | ast::DataType::Int8(_) => Type::INT8,
        ast::DataType::Numeric(_) | ast::DataType::Decimal(_) => Type::NUMERIC,
        ast::DataType::Real | ast::DataType::Float4 => Type::FLOAT4,
        ast::DataType::Float(ExactNumberInfo::Precision(p)) if *p <= 24 => Type::FLOAT4,
        ast::DataType::Float(_) | ast::DataType::Double(_) | ast::DataType::DoublePrecision | ast::DataType::Float8 => Type::FLOAT8,
        _ => return None,
    })
}

/// The wider of two numeric types, in the order arithmetic widens them: int2, int4, int8, numeric, float4, float8.
fn wider(a: Type, b: Type) -> Type {
    fn rank(t: &Type) -> u8 {
        match *t {
            Type::INT2 => 0,
            Type::INT4 => 1,
            Type::INT8 => 2,
            Type::NUMERIC => 3,
            Type::FLOAT4 => 4,
            _ => 5,
        }
    }
    if rank(&b) > rank(&a) { b } else { a }
}

/// A DECLARE that ran makes a portal of the cursor's name, as Postgres does: psycopg describes it right
/// after DECLARE to learn a named cursor's columns, and pgwire answers only for a portal it holds. The
/// portal's statement is the cursor's own FETCH, which Describe answers with the cursor's columns, so it
/// is only as good as the cursor: a cursor that is gone describes as an error (34000).
fn cursor_portal<C>(client: &C, cursor: String)
where
    C: ClientPortalStore,
    C::PortalStore: PortalStore<Statement = Prepared>,
{
    if crate::cursors::columns(&crate::cursors::Cmd::Fetch { name: cursor.clone(), rows: None }).is_err() {
        return; // (a DECLARE that failed: no cursor of that name)
    }
    let fetch = format!("FETCH ALL FROM {}", crate::text::quoted(&cursor)); // (its name's quotes doubled, as `text::quoted` does)
    let statement = Arc::new(StoredStatement::new(cursor.clone(), Prepared::new(fetch), vec![])); // (pgwire's struct is non-exhaustive: its constructor)
    client.portal_store().put_portal(Arc::new(Portal::new_cursor(cursor, statement)));
}

/// The format a client asked for column `i` in: a text where it said some columns' formats and not this one's. (A Bind that says
/// too few is refused, `formats_fit`; a run may answer more columns than were counted there, and pgwire's own look panics.)
fn format_of(format: &Format, i: usize) -> FieldFormat {
    match format {
        Format::Individual(codes) => codes.get(i).map_or(FieldFormat::Text, |code| FieldFormat::from(*code)),
        all => all.format_for(i),
    }
}

/// A result's columns as Postgres describes them: each one's type, in the format the client asked for, and its table's place.
fn described(schema: &Schema, places: &[Option<Place>], format: &Format) -> Vec<FieldInfo> {
    schema.fields().iter().enumerate().map(|(i, f)| info(f, field_type(f, format_of(format, i)).0, place(schema, places, i), format_of(format, i))).collect()
}

/// `PONDRA_DEBUG_PG=1`: each statement as it runs, on stderr. Read once, as `trace`.
fn debug() -> bool {
    static ON: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| crate::env::is_set("PONDRA_DEBUG_PG"));
    *ON
}

/// `PONDRA_TRACE_PG=1`: where a Postgres statement's time goes, on stderr.
fn trace() -> bool {
    static ON: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| crate::env::is_set("PONDRA_TRACE_PG"));
    *ON
}

#[cfg(test)]
mod tests {
    use pondra_base::sorts::Sorts;
    use super::*;
    use datafusion::arrow::datatypes::Field;

    /// A portal's texts, its values written into them, go with it: twenty Bind and Execute rounds of a long prepared INSERT,
    /// each run in its portal's context, leave its statement's context holding its own text alone, which each portal's
    /// run finds there (audit 12-15 L7: eight bound texts held for the statement's life).
    #[tokio::test]
    async fn a_portals_texts_go_with_it() {
        let sql = "INSERT INTO t (a, s) VALUES ($1, $2)";
        let statement = Prepared::new(sql.into());
        crate::context::carried(statement.found.context.clone(), async { crate::parsed::read(sql).unwrap() }).await;
        let own = statement.found.context.holds();
        assert!(own >= sql.len(), "its own text, kept");
        for i in 0..20 {
            let portal = statement.portal();
            let bound = format!("INSERT INTO t (a, s) VALUES ({i}, '{}')", "x".repeat(60_000)); // (under `parsed::SHORT`: kept wherever it is read)
            let found = crate::context::carried(portal.context.clone(), async { (crate::context::already(sql).is_some(), crate::parsed::read(&bound).is_ok()) }).await;
            assert_eq!(found, (true, true), "its statement's parse, found from its portal");
            assert!(portal.context.holds() >= bound.len(), "its bound text, its portal's");
        }
        assert_eq!(statement.found.context.holds(), own, "its statement keeps its own text alone");
    }

    /// A Parse of the text its client parsed last finds that one's tree, however many come one after another, and nothing else of
    /// it; another text finds nothing.
    #[tokio::test]
    async fn a_text_parsed_again_is_read_once() {
        let sql = "SELECT a FROM t WHERE a = $1";
        let read = |s: &Prepared, sql: &'static str| crate::context::carried(s.found.context.clone(), async move { crate::context::already(sql).is_some() });
        let mut last = Prepared::new(sql.into());
        crate::context::carried(last.found.context.clone(), async { crate::parsed::read(sql).unwrap() }).await;
        last.keep(Columns::None);
        for _ in 0..3 {
            let again = Prepared::new(sql.into()).after(&last);
            assert!(read(&again, sql).await, "its tree, read by the first");
            assert!(!again.answers_none(), "its columns are found afresh");
            assert_eq!(again.found.context.holds(), 0, "one context holds the text, and none is held for another run");
            last = again;
        }
        let other = Prepared::new("SELECT b FROM t".into()).after(&last);
        assert!(!read(&other, sql).await);
    }

    /// A text that reads its literals (a COPY's query) gets each value by its place, written as the run writes one
    /// (`routines::written_in`): a negative bigint in parentheses, so `5 -$1` stays a subtraction (`5 --5` is a comment),
    /// and a `$1` in a string stays text (L1's review of #1777).
    #[test]
    fn a_copys_values_go_in_as_the_run_writes_them() {
        let values = Values::from([("1".to_string(), serde_json::json!(-5)), ("2".to_string(), serde_json::json!("it's"))]);
        assert_eq!(bound("COPY (SELECT 5 -$1, '$1', $2) TO STDOUT", &values).unwrap(), "COPY (SELECT 5 -(-5), '$1', 'it''s') TO STDOUT");
    }

    /// A `varchar(n)` column goes as character varying with its typmod `n + 4`, and a named enum's as its type's oid, as
    /// `pg_type` lists it, in a statement's Describe and in its run alike; a value kept longer only by trailing spaces (a
    /// row written before writes cut them) is sent as kept, as every other door sends it (12-11 audit L6). Any other
    /// column's typmod is -1.
    #[test]
    fn a_varchar_and_an_enum_go_as_their_types() {
        let plain = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true), Field::new("m", DataType::Utf8, true), Field::new("t", DataType::Utf8, true)]));
        let schema = crate::pg_types::typed(&plain, &crate::pg_types::Shape::unnamed(vec![Some(Ty::Varchar(3)), Some(Ty::Enum("s.mood".into())), None], Default::default()));
        let said = |f: &FieldInfo| (f.datatype().oid(), f.type_modifier());
        let want = [(1043, 7), (crate::pg_catalog::enum_oid("s.mood"), -1), (25, -1)];
        let (info, types) = fields(&schema, &[], &|_| FieldFormat::Text);
        assert_eq!(info.iter().map(said).collect::<Vec<_>>(), want, "a run's RowDescription");
        assert_eq!(described(&schema, &[], &Format::UnifiedBinary).iter().map(said).collect::<Vec<_>>(), want, "a Describe's");
        let b = RecordBatch::try_new(schema.clone(), ["ab     ", "ok", "ab     "].iter().map(|v| Arc::new(datafusion::arrow::array::StringArray::from(vec![Some(*v), None])) as ArrayRef).collect()).unwrap();
        let rows: Vec<Vec<Option<String>>> = each_row(&b, schema.fields(), &types, |cols, i| Ok(cols.iter().map(|c| c.is_valid(i).then(|| c.as_string::<i32>().value(i).to_string())).collect()))
            .into_iter().map(|r| r.unwrap()).collect();
        assert_eq!(rows, [vec![Some("ab     ".to_string()), Some("ok".to_string()), Some("ab     ".to_string())], vec![None, None, None]]);
    }

    /// A COPY option's boolean in Postgres's other words (`FREEZE on`, pgbench -i's; `HEADER 1`, `HEADER off`) reads as TRUE and FALSE do.
    #[test]
    fn copy_takes_postgres_booleans() {
        let read = |sql: &str| Copy::of(sql).and_then(|c| c.ok()).map(|c| (c.table, c.format, c.lines.header == crate::pg_copy::Header::Yes));
        assert_eq!(read("copy pgbench_accounts from stdin with (freeze on)"), Some(("pgbench_accounts".into(), "text".into(), false)));
        assert_eq!(read("COPY t FROM STDIN WITH (FORMAT csv, HEADER 1)"), Some(("t".into(), "csv".into(), true)));
        assert_eq!(read("COPY t FROM STDIN WITH (FORMAT csv, HEADER off, FREEZE 0)"), Some(("t".into(), "csv".into(), false)));
        assert!(matches!(Copy::of("COPY t FROM STDIN WITH (FREEZE maybe)"), Some(Err(_))), "not a boolean: refused as before");
    }

    /// A COPY's column list folds an unquoted name to lower case and keeps a quoted one as written, as Postgres does.
    #[test]
    fn a_copys_columns_fold_as_postgres_names() {
        let columns = |sql: &str| Copy::of(sql).and_then(|c| c.ok()).map(|c| c.columns);
        assert_eq!(columns("COPY t (Id, NAME, \"Mixed\") FROM STDIN"), Some(vec!["id".into(), "name".into(), "Mixed".into()]));
    }

    /// A COPY that is none, or that asks for what isn't taken, is refused with its SQLSTATE: never read as another COPY.
    #[test]
    fn a_copy_that_cant_be_read_says_why() {
        let read = |sql: &str| match Copy::of(sql).expect("a COPY") {
            Ok(c) => (c.format, c.table),
            Err(PgWireError::UserError(e)) => (e.code.clone(), e.message.clone()),
            Err(e) => panic!("{sql}: {e}"),
        };
        assert_eq!(read("COPY \"public\".\"Vv\" (\"Id\") FROM STDIN CSV"), ("csv".into(), "\"public\".\"Vv\"".into()));
        assert_eq!(read("COPY (SELECT 1) TO STDOUT (FORMAT \"binary\")").0, "binary");
        assert_eq!(read("COPY t FROM STDIN BINARY"), ("binary".into(), "t".into()));
        let (code, words) = read("COPY t FROM STDIN (DEFAULT 'd')");
        assert_eq!((code.as_str(), words.contains("DEFAULT option isn't taken")), ("0A000", true), "{words}");
        assert_eq!(read("COPY (SELECT 1) FROM STDIN").0, "42601");
        for (sql, code) in [("COPY (SELECT 1; SELECT 2) TO STDOUT", "42601"), ("COPY () TO STDOUT", "42601"), ("COPY (SELECT 1 TO STDOUT", "42601"), ("COPY (SHOW TABLES) TO STDOUT", "42601"), ("COPY (DELETE FROM t RETURNING a) TO STDOUT", "0A000")] {
            assert_eq!(read(sql).0, code, "{sql}");
        }
        // (a query of Pondra's own forms, as it is written)
        for q in ["TABLE t", "FROM t SELECT a", "SELECT * EXCLUDE (a) FROM t", "SELECT {a: 1} AS s FROM t LIMIT 50%", "SELECT ')' AS a /* ) */"] {
            assert_eq!(Copy::of(&format!("copy( {q} )to stdout")).and_then(|c| c.ok()).and_then(|c| c.query), Some(q.to_string()));
        }
        assert_eq!(read("COPY t FROM STDIN (FORMAT csv").0, "42601");
        assert_eq!(read("COPY t FROM STDIN (FORMAT nope)"), ("22023".into(), "COPY format \"nope\" not recognized".into()));
    }

    /// A dictionary is typed as its values, as Arrow's answer sends it (`pg_type`): a Hive partition's column is TEXT, and a
    /// list of them TEXT[].
    #[test]
    fn a_dictionary_is_typed_as_its_values() {
        let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        assert_eq!(pg_type(&dict, FieldFormat::Text), (Type::TEXT, DataType::Utf8));
        let list = DataType::List(Arc::new(Field::new("item", dict, true)));
        assert_eq!(pg_type(&list, FieldFormat::Text).0, Type::TEXT_ARRAY);
    }

    /// A column's first value as a row sends it: its Postgres type's name, its text, and its binary form in hex.
    fn sent(c: ArrayRef) -> (String, String, String) {
        let schema = Schema::new(vec![Field::new("c", c.data_type().clone(), true)]);
        let b = RecordBatch::try_new(Arc::new(schema.clone()), vec![c]).unwrap();
        let cell = |format: FieldFormat| {
            let (info, types) = fields(&schema, &[], &|_| format);
            let rows = each_row(&b, schema.fields(), &types, |cols, i| {
                let mut row = DataRowEncoder::new(info.clone());
                encode(&mut row, &cols[0], i..i + 1, info[0].datatype())?;
                Ok(row.take_row().data[4..].to_vec()) // (after its length)
            });
            (info[0].datatype().name().to_string(), rows.into_iter().next().unwrap().unwrap())
        };
        let ((name, text), (_, binary)) = (cell(FieldFormat::Text), cell(FieldFormat::Binary));
        (name, String::from_utf8(text).unwrap(), binary.iter().map(|b| format!("{b:02x}")).collect())
    }

    /// A list goes as the Postgres array of its items' type, its NULLs among them, each item as a column of its type goes:
    /// each text and each binary form here is what Postgres 16 answers for the same array (`encode(array_send(…), 'hex')`).
    #[test]
    fn a_list_goes_as_a_postgres_array() {
        use datafusion::arrow::array::{BinaryArray, Date32Array, Decimal128Array, FixedSizeListArray, Float32Array, Int32Array, IntervalMonthDayNanoArray, ListArray, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray};
        use datafusion::arrow::{buffer::OffsetBuffer, datatypes::IntervalMonthDayNano};
        // (its second row, so that its items don't start at its column's first)
        let list = |items: ArrayRef, before: usize| -> ArrayRef {
            let offsets = OffsetBuffer::from_lengths([before, items.len() - before]);
            Arc::new(ListArray::new(Arc::new(Field::new("item", items.data_type().clone(), true)), offsets, items, None).slice(1, 1))
        };
        let ten: i64 = 1_704_103_200_000_000; // (2024-01-01 10:00)
        let pairs = FixedSizeListArray::new(Arc::new(Field::new("item", DataType::Float32, true)), 2, Arc::new(Float32Array::from(vec![9.0, 9.0, 1.0, 2.0, 3.0, 4.0])), None);
        for (c, name, text, binary) in [
            (list(Arc::new(Int32Array::from(vec![Some(9), Some(1), None])), 1), "_int4", "{1,NULL}", "00000001 00000001 00000017 00000002 00000001 00000004 00000001 ffffffff"),
            (list(Arc::new(Date32Array::from(vec![Some(19_723), None])), 0), "_date", "{2024-01-01,NULL}", "00000001 00000001 0000043a 00000002 00000001 00000004 0000223e ffffffff"),
            (list(Arc::new(Date32Array::from(vec![19_723])), 1), "_date", "{}", "00000000 00000000 0000043a"),
            (list(Arc::new(Decimal128Array::from(vec![Some(150), None]).with_precision_and_scale(10, 2).unwrap()), 0), "_numeric", "{1.50,NULL}",
                "00000001 00000001 000006a4 00000002 00000001 0000000c 0002 0000 0000 0002 0001 1388 ffffffff"),
            (list(Arc::new(Time64MicrosecondArray::from(vec![36_000_500_000])), 0), "_time", "{10:00:00.5}", "00000001 00000000 0000043b 00000001 00000001 00000008 0000000861cc0920"),
            (list(Arc::new(TimestampMicrosecondArray::from(vec![ten])), 0), "_timestamp", "{\"2024-01-01 10:00:00\"}", "00000001 00000000 0000045a 00000001 00000001 00000008 0002b0de36ada800"),
            (list(Arc::new(TimestampMicrosecondArray::from(vec![ten]).with_timezone("Europe/Paris")), 0), "_timestamptz", "{\"2024-01-01 10:00:00+00\"}",
                "00000001 00000000 000004a0 00000001 00000001 00000008 0002b0de36ada800"),
            (list(Arc::new(IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(0, 1, 7_200_000_000_000)])), 0), "_interval", "{\"1 day 02:00:00\"}",
                "00000001 00000000 000004a2 00000001 00000001 00000010 00000001ad274800 00000001 00000000"),
            (list(Arc::new(BinaryArray::from_iter([Some(vec![1u8, 255]), Some(vec![]), None])), 0), "_bytea", r#"{"\\x01ff","\\x",NULL}"#,
                "00000001 00000001 00000011 00000003 00000001 00000002 01ff 00000000 ffffffff"),
            (list(Arc::new(StringArray::from(vec![Some("a b"), Some(""), None, Some("NULL"), Some("q\"x")])), 0), "_text", r#"{"a b","",NULL,"NULL","q\"x"}"#,
                "00000001 00000001 00000019 00000005 00000001 00000003 612062 00000000 ffffffff 00000004 4e554c4c 00000003 712278"),
            // (lists of one length, by their type: two dimensions)
            (list(Arc::new(pairs), 1), "_float4", "{{1,2},{3,4}}",
                "00000002 00000000 000002bc 00000002 00000001 00000002 00000001 00000004 3f800000 00000004 40000000 00000004 40400000 00000004 40800000"),
        ] {
            assert_eq!(sent(c), (name.to_string(), text.to_string(), binary.replace(' ', "")));
        }
    }

    /// What Postgres has no type for goes as its text, as `::text` writes it, its NULLs too: a struct, a list of structs, and
    /// a list of lists of any length.
    #[test]
    fn a_struct_and_an_uneven_list_go_as_their_text() {
        use datafusion::arrow::{array::{Int32Array, ListArray, StructArray}, buffer::OffsetBuffer};
        let numbers: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(2)]));
        let list = |items: ArrayRef, lengths: &[usize]| -> ArrayRef {
            Arc::new(ListArray::new(Arc::new(Field::new("item", items.data_type().clone(), true)), OffsetBuffer::from_lengths(lengths.iter().copied()), items, None))
        };
        let row: ArrayRef = Arc::new(StructArray::from(vec![(Arc::new(Field::new("a", DataType::Int32, true)), numbers.clone())]));
        for (c, text) in [(row.clone(), "{'a': 1}"), (row.slice(1, 1), "{'a': NULL}"), (list(row, &[2, 1]), "[{'a': 1}, {'a': NULL}]"), (list(list(numbers, &[2, 1]), &[2]), "[[1, NULL], [2]]")] {
            let (name, said, binary) = sent(c);
            assert_eq!((name.as_str(), said.as_str()), ("varchar", text));
            assert_eq!(binary, text.bytes().map(|b| format!("{b:02x}")).collect::<String>());
        }
    }

    /// The time between two timestamps is an interval, its whole days counted as days, as Postgres's `-` answers it, however
    /// long, and in a list; and a decimal past 38 digits a numeric, in binary too.
    #[test]
    fn a_span_goes_as_an_interval_and_a_long_decimal_as_a_numeric() {
        use datafusion::arrow::{array::{Decimal256Array, DurationMicrosecondArray, DurationSecondArray}, buffer::OffsetBuffer, datatypes::i256};
        for (c, text) in [
            (Arc::new(DurationMicrosecondArray::from(vec![180_000_000_000])) as ArrayRef, "2 days 02:00:00"),
            (Arc::new(DurationMicrosecondArray::from(vec![-90_000_000_000])), "-1 days -01:00:00"),
            (Arc::new(DurationSecondArray::from(vec![146_097 * 86_400])), "146097 days"), // (400 years: past what nanoseconds hold)
        ] {
            let (name, said, _) = sent(c);
            assert_eq!((name.as_str(), said.as_str()), ("interval", text));
        }
        let spans: ArrayRef = Arc::new(DurationMicrosecondArray::from(vec![Some(0), Some(129_600_000_000), None, Some(3_600_000_000)]));
        let list = ListArray::new(Arc::new(Field::new("item", spans.data_type().clone(), true)), OffsetBuffer::from_lengths([1, 3]), spans, None);
        for kind in [DataType::List, DataType::LargeList] {
            let list = datafusion::arrow::compute::cast(&list, &kind(Arc::new(Field::new("item", list.value_type(), true)))).unwrap();
            // (as Postgres 16 writes and sends this array: `array_send`)
            let binary = "0000000100000001000004a20000000300000001000000100000000a0eebb0000000000100000000ffffffff0000001000000000d693a4000000000000000000";
            assert_eq!(sent(list.slice(1, 1)), ("_interval".to_string(), r#"{"1 day 12:00:00",NULL,01:00:00}"#.to_string(), binary.to_string()));
        }
        let digits = format!("1{}", "0".repeat(39));
        let long = Decimal256Array::from(vec![i256::from_string(&digits)]).with_precision_and_scale(40, 0).unwrap();
        assert_eq!(sent(Arc::new(long)), ("numeric".to_string(), digits, "000100090000000003e8".to_string()));
    }

    #[test]
    fn what_a_statement_drops_of_the_protocols() {
        let said = |sql: &str| match forgets(sql) {
            Some(Forget::One(n)) => n,
            Some(Forget::All) => "(all)".into(),
            Some(Forget::Everything) => "(everything)".into(),
            Some(Forget::Portals(n)) => format!("(portals {n})"),
            None => "-".into(),
        };
        let cases = [("DISCARD ALL", "(everything)"), ("/* a pooler's */ discard all;", "(everything)"), ("DEALLOCATE ALL", "(all)"),
            ("DEALLOCATE PREPARE ALL", "(all)"), ("DEALLOCATE _pg3_0", "_pg3_0"), ("deallocate prepare P1", "p1"), (r#"DEALLOCATE "P1""#, "P1"),
            (r#"DEALLOCATE "all""#, "all"), ("DISCARD TEMP", "-"), ("DEALLOCATE", "-"), ("SELECT 1", "-"), ("DROP TABLE t", "-"), ("-- a pooler's\ndeallocate x", "x")];
        for (sql, drops) in cases {
            assert_eq!(said(sql), drops, "{sql}");
        }
    }

    /// A row write's parameters have its columns' types (INSERT's VALUES, UPDATE's SET) or what a WHERE compares them with, from
    /// its plan, made and never run: asyncpg sends each value by the type it is told.
    #[tokio::test]
    async fn a_writes_parameters_are_its_columns_types() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-params-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "users", r#"{"columns": [["id", "Int64"], ["name", "Utf8"], ["score", "Float64"]]}"#).await?;
        let types = async |sql: &str| -> anyhow::Result<Vec<String>> {
            let ctx = crate::query::session_for(&lake, sql, "", None, &crate::rights::Scope::everything()).await?;
            let mut fields: Vec<_> = planned_parameters(&ctx, sql, &[]).await.unwrap_or_default().into_iter().collect();
            fields.order_by(|a, b| a.0.cmp(&b.0));
            Ok(fields.into_iter().map(|(n, f)| format!("${}:{}", n + 1, f.data_type())).collect())
        };
        assert_eq!(types("INSERT INTO users VALUES ($1, $2, $3)").await?, ["$1:Int64", "$2:Utf8View", "$3:Float64"]);
        assert_eq!(types("INSERT INTO users (score, id) VALUES ($1, $2), ($3, $4)").await?, ["$1:Float64", "$2:Int64", "$3:Float64", "$4:Int64"]);
        assert_eq!(types("INSERT INTO users (id, name) SELECT $1, $2").await?, ["$1:Int64", "$2:Utf8View"]);
        assert_eq!(types("UPDATE users SET score = $1 WHERE id = $2").await?, ["$1:Float64", "$2:Int64"]);
        assert_eq!(types("DELETE FROM users WHERE name = $1").await?, ["$1:Utf8View"]);
        assert_eq!(types("SELECT name FROM users WHERE id = $1").await?, ["$1:Int64"], "a query's, as before");
        // (beside a list `||` takes a list, as Prisma's `push` and Postgres have it; array_append an item)
        for (sql, of) in [("array[1, 2] || $1", "List(Int64)"), ("$1 || array[1, 2]", "List(Int64)"), ("array_append(array[1, 2], $1)", "Int64")] {
            assert_eq!(types(&format!("SELECT {sql} FROM users")).await?, [format!("$1:{of}")], "{sql}");
        }
        // (what it costs a statement no client gave types for: node-postgres's every query, pgbench's -M extended)
        for sql in ["UPDATE users SET score = score + $1 WHERE id = $2", "SELECT score FROM users WHERE id = $1"] {
            let started = std::time::Instant::now();
            for _ in 0..200 {
                types(sql).await?;
            }
            eprintln!("typing {sql}: {:?} each", started.elapsed() / 200);
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A parameter that is a list, one that an array's items or an interval's parts are made of, and one of a subquery whose rows
    /// an array lists, have the types Postgres 16 describes them with, read as the front writes them: asyncpg sends a list only
    /// for a list's type, and a number only for a number's.
    #[tokio::test]
    async fn a_lists_and_an_intervals_parameters_are_typed_by_what_they_meet() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-params-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        crate::write::create_table(&lake, "notes", r#"{"columns": [["id", "Int32"], ["title", "Utf8"]]}"#).await?;
        let scope = crate::rights::Scope::everything();
        for (sql, wanted) in [
            ("SELECT id FROM notes WHERE title LIKE ANY ($1)", "_text"),
            ("SELECT id FROM notes WHERE title NOT ILIKE ALL ($1)", "_text"),
            ("SELECT array_replace(make_array(id), $1, $2) FROM notes", "int4,int4"),
            ("SELECT now() - make_interval(days => $1, secs => $2)", "int4,float8"),
            ("SELECT ARRAY(SELECT title FROM notes WHERE id = $1)", "int4"),
            ("SELECT id FROM notes WHERE title = ANY ($1::uuid[])", "_text"),
        ] {
            let probes = crate::pg_params::probes(sql, crate::pg_types::one(sql).as_ref());
            let mut types = std::collections::BTreeMap::new();
            for probe in &probes.texts {
                let text = crate::routines::expand(&lake, probe, &scope).await?;
                let ctx = crate::query::session_for(&lake, &text, "", None, &scope).await?;
                for (i, f) in planned_parameters(&ctx, &text, &probes.worked).await.unwrap_or_default() {
                    let t = pg_type(f.data_type(), FieldFormat::Text).0;
                    types.insert(i, if probes.lists.contains(&i) { crate::pg_values::list_of(&t).unwrap() } else { t });
                }
            }
            assert_eq!(types.values().map(|t| t.name()).collect::<Vec<_>>().join(","), wanted, "{sql}");
        }
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// A catalog query is described with every parameter its client wrote, those its rewrite leaves out too, by their casts:
    /// SQLAlchemy's asyncpg dialect sends a value for each (it was told 2 of the 21 of its columns' query).
    #[test]
    fn a_catalog_querys_parameters_are_all_described() {
        let over = |said: &str| unplanned(said, &crate::pg_catalog::rewrite(said, "ann", "public"), takes(said).unwrap_or_default()).iter().map(|t| t.name().to_string()).collect::<Vec<_>>();
        let keys = "SELECT unnest(pg_catalog.pg_index.indkey) AS attnum, generate_subscripts(pg_catalog.pg_index.indkey, $1::INTEGER) AS ord FROM pg_catalog.pg_index \
            WHERE pg_catalog.pg_index.indrelid IN ($2::OID)";
        assert_eq!(over(keys), ["int4", "oid"]);
        assert_eq!(over("SELECT relname FROM pg_class WHERE oid = $1::regclass AND relkind = $2"), ["text", "text"], "none left out: as the plan says");
        assert_eq!(over("SELECT $1::int + 1"), ["text"], "no catalog's: `cast_types` reads it");
    }

    /// A parameter cast to a type is described as that type, as Postgres describes it: pgvector's `vector`, a date, a bool, a
    /// zone's timestamp… A type a parameter isn't read as here, and a parameter not cast, are left as found.
    #[test]
    fn a_cast_parameter_is_its_casts_type() {
        let over = |sql: &str, n: usize, said: bool| {
            let mut types = vec![Type::TEXT; n];
            cast_types(sql, &mut types, |_| said);
            types.iter().map(|t| t.name().to_string()).collect::<Vec<_>>()
        };
        let cast = |sql: &str, n: usize| over(sql, n, false);
        assert_eq!(cast("INSERT INTO items (id, embedding) VALUES ($1, $2::vector)", 2), ["text", "vector"]);
        assert_eq!(cast("SELECT cosine_distance(v, $1::vector(3)), $2::inet FROM t", 2), ["vector", "inet"]);
        assert_eq!(cast("SELECT * FROM t WHERE d > CAST($1 AS date) AND n = $2::int AND ok = $3::boolean AND id = ($4)::bigint", 4), ["date", "int4", "bool", "int8"]);
        assert_eq!(cast("SELECT $1::timestamptz, $2::timestamp with time zone, $3::timestamp, $4::jsonb, $5::uuid, $6::interval", 6),
            ["timestamptz", "timestamptz", "timestamp", "jsonb", "uuid", "interval"]);
        assert_eq!(cast("SELECT $1::text[], $2 || 'x', $3::varchar, $4::int[], $5::point", 5), ["_text", "text", "varchar", "_int4", "text"], "no cast, or a type not read here: as found");
        // (the first place that types it does: a plan's, where that says)
        let sql = "SELECT 1 FROM t WHERE (b = $1 OR $1::int IS NULL) AND ($2::int IS NULL OR b = $2) AND $3::int < $3::bigint";
        assert_eq!((over(sql, 3, true), over(sql, 3, false)), (["text", "int4", "int4"].map(String::from).to_vec(), ["int4"; 3].map(String::from).to_vec()));
    }

    /// A plan is made for the types its client left to the statement, and for no other: none for a statement given them all,
    /// nor in a row write's run (pgbench's, node-postgres's), but for a list, whose text says nothing untyped.
    #[test]
    fn a_plan_is_made_only_for_a_type_left_to_the_statement() {
        let asked = |sql: &str, given: &[Option<Type>], planned: bool| {
            let stands = crate::pg_params::stands(&crate::pg_types::one(sql).unwrap());
            unsaid(&StoredStatement::new(String::new(), Prepared::new(sql.into()), given.to_vec()), sql.matches('$').count(), &stands, planned)
        };
        let (list, update) = ("DELETE FROM t WHERE id = ANY($1)", "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2");
        assert!(asked(list, &[], false) && asked(list, &[Some(Type::UNKNOWN)], false) && !asked(list, &[Some(Type::INT4_ARRAY)], false));
        assert!(!asked(update, &[], false) && !asked("INSERT INTO t (id, tags) VALUES ($1, $2)", &[], false), "a write's run");
        assert!(asked(update, &[], true) && asked(update, &[Some(Type::INT4)], true) && !asked(update, &[Some(Type::INT4), Some(Type::INT8)], true));
    }

    /// A list in an INSERT's rows is bound as its text, so they stay rows of literals, written with no plan; the same list
    /// anywhere else is a list.
    #[test]
    fn a_rows_list_leaves_it_a_row_of_literals() {
        let bound_as = |sql: &str| {
            let statement = StoredStatement::new(String::new(), Prepared::new(sql.into()), vec![Some(Type::INT4), Some(Type::TEXT_ARRAY)]);
            let given = ["1", r#"{a,"b,c"}"#].map(|v| Some(bytes::Bytes::from_static(v.as_bytes()))).to_vec();
            let portal = Portal::try_new(&Bind::new(None, None, vec![], given, vec![]), Arc::new(statement)).unwrap();
            let params = Params { stands: crate::pg_params::stands(&crate::pg_types::one(sql).unwrap()), ..Default::default() };
            bound(sql, &values_of(&portal, &params, false).unwrap()).unwrap()
        };
        let row = bound_as("INSERT INTO t (id, tags) VALUES ($1, $2)");
        assert!(row.ends_with(r#"VALUES (1, '{a,"b,c"}')"#), "{row}");
        let target = Schema::new(vec![Field::new("id", DataType::Int32, true), Field::new("tags", DataType::new_list(DataType::Utf8, true), true)]);
        assert!(crate::literals::literal_rows(&row[row.find("VALUES").unwrap()..], &target).is_some(), "{row}");
        for sql in ["INSERT INTO t (id, tags) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET tags = $2", "INSERT INTO t (id, tags) VALUES ($1, $2), (2, ARRAY['x'])"] {
            let list = bound_as(sql);
            assert!(!list.contains('{') && list.contains("'b,c'"), "{list}");
        }
    }

    /// The types of `n` parameters of `sql`, as `arithmetic_types` leaves them (TEXT where nothing says).
    fn typed(sql: &str, n: usize) -> Vec<Type> {
        let mut types = vec![Type::TEXT; n];
        arithmetic_types(sql, &mut types);
        types
    }

    /// An unknown parameter that is an operand of arithmetic takes the other operand's type, as Postgres gives it; beside a
    /// column it is unknown; and anywhere else it stays text, as it was.
    #[test]
    fn arithmetic_gives_the_other_operands_type() {
        assert_eq!(typed("SELECT $1 * 1000000000000000 + $2", 2), [Type::INT8, Type::INT8]);
        assert_eq!(typed("INSERT INTO kv (id, v) VALUES ($1 * 1000000000000000 + $2, 'x')", 2), [Type::INT8, Type::INT8]);
        assert_eq!(typed("SELECT $1 + 1", 1), [Type::INT4]);
        assert_eq!(typed("SELECT $1 * 2.5", 1), [Type::NUMERIC]);
        assert_eq!(typed("SELECT $1 * -3", 1), [Type::INT4]);
        assert_eq!(typed("SELECT $1 + 4000000000", 1), [Type::INT8]);
        assert_eq!(typed("UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2", 2), [Type::UNKNOWN, Type::TEXT]);
        assert_eq!(typed("SELECT $1 || 'x'", 1), [Type::TEXT]);
        assert_eq!(typed("SELECT id FROM t WHERE a = $1", 1), [Type::TEXT]);
        assert_eq!(typed("SELECT CAST($2 AS BIGINT) + $1", 2), [Type::INT8, Type::TEXT]);
        assert_eq!(typed("SELECT $2::BIGINT + $1", 2), [Type::INT8, Type::TEXT]);
        assert_eq!(typed("SELECT $1 + $2", 2), [Type::UNKNOWN, Type::UNKNOWN]);
        assert_eq!(typed("SELECT $1 + 1 + abalance * $2", 2), [Type::INT4, Type::UNKNOWN]);
    }

    /// Which answers go out under the columns their client was told: the same types, other widths of whole numbers, and what a
    /// column told holds whole; never a cast that would cut a value (`Backend::answered`).
    #[test]
    fn an_answer_goes_under_the_columns_told_only_where_they_hold_it() {
        use DataType::{Date32, Decimal128, Float64, Int32, Int64, Null, Utf8};
        let of = |types: &[DataType]| Schema::new(types.iter().map(|t| Field::new("x", t.clone(), true)).collect::<Vec<_>>());
        let ints = |t: DataType| DataType::new_list(t, true);
        assert!(alike(&of(&[Int32, Decimal128(5, 2)]), &of(&[Int32, Decimal128(38, 0)])), "a numeric, whatever its scale");
        assert!(!alike(&of(&[Int32]), &of(&[Int64])) && !alike(&of(&[Int32]), &of(&[Int32, Int32])));
        let varies = |sql: &str, moves: bool, told: &[DataType], now: &[DataType]| {
            let stands = crate::pg_params::stands(&crate::pg_types::one(sql).unwrap());
            Found { params: tokio::sync::OnceCell::new_with(Some(Params { stands, moves, ..Default::default() })), ..Default::default() }.varies(&of(told), &of(now), typed_as)
        };
        let (plain, sum, time) = ("SELECT i FROM t WHERE i = $1", "SELECT i + $1 FROM t", DataType::Timestamp(TimeUnit::Microsecond, None));
        assert!(varies(sum, false, &[Int32, ints(Int32)], &[Int64, ints(Int64)]) && !varies(sum, false, &[Int32], &[Float64]) && !varies(sum, false, &[Int32], &[ints(Int32)]));
        assert!(!varies(plain, false, &[Int32], &[Int64]), "no parameter widens it");
        let of_list = Found { params: tokio::sync::OnceCell::new_with(Some(Params { lists: true, ..Default::default() })), ..Default::default() };
        assert!(of_list.varies(&of(&[Int32]), &of(&[Int64]), typed_as) && !of_list.varies(&of(&[Int32]), &of(&[Float64]), typed_as), "an item of a list");
        assert!(varies(plain, false, &[Int32, Utf8], &[Null, Utf8]) && varies(plain, false, &[Int32, Utf8], &[Int32, Null]), "a NULL for either");
        assert!(varies(plain, true, &[time.clone()], &[Date32]) && !varies(plain, false, &[time.clone()], &[Date32]) && !varies(plain, true, &[Date32], &[time.clone()]));
        for (told, sent) in [(Int32, Int64), (Utf8, Date32), (Decimal128(5, 2), Int64), (Float64, Int32), (Float64, Decimal128(5, 2)), (Date32, Null), (Null, Int64)] {
            assert!(holds(&of(&[told.clone()]), &of(&[sent.clone()])), "{told} holds {sent}");
        }
        for (told, sent) in [(Int64, Decimal128(5, 2)), (Int32, Utf8), (Date32, DataType::Timestamp(TimeUnit::Microsecond, None)), (Int32, ints(Int32)), (ints(Int32), Int32)] {
            assert!(!holds(&of(&[told.clone()]), &of(&[sent.clone()])), "{told} cuts {sent}");
        }
        assert!(!holds(&of(&[Utf8]), &of(&[Utf8, Utf8])), "another count of columns");
    }

    /// A startup's `options` are read as Postgres reads them: `-c name=value` in its three spellings, backslashes keeping a
    /// space, a `-` in a name read as `_`; anything else refused in Postgres's words. `application_name` is set after them.
    #[test]
    fn startup_options_are_read_as_postgres_reads_them() {
        let pairs = |o: &str| startup_options(o).map(|v| v.into_iter().map(|(n, v)| format!("{n}={v}")).collect::<Vec<_>>());
        assert_eq!(pairs("-c default_file_format=parquet  -cdefault-table-format=pondra --search-path=crm,public").unwrap(),
            ["default_file_format=parquet", "default_table_format=pondra", "search_path=crm,public"]);
        assert_eq!(pairs(r"-c application_name=my\ app\\x").unwrap(), [r"application_name=my app\x"]);
        assert_eq!(pairs("  ").unwrap(), Vec::<String>::new());
        assert_eq!(pairs("-c").unwrap_err(), "-c requires a value");
        assert_eq!(pairs("-c work_mem").unwrap_err(), "-c work_mem requires a value");
        assert_eq!(pairs("--x").unwrap_err(), "--x requires a value");
        assert_eq!(pairs("-B 100").unwrap_err(), "invalid command-line argument for server process: -B");
        assert_eq!(pairs("endpoint=ep-1").unwrap_err(), "invalid command-line argument for server process: endpoint=ep-1");
    }

    /// A startup's parameters are the session's settings, its `options`' first, but for those the protocol keeps for itself; a
    /// replication connection is refused by name, and `replication = off` is an ordinary one, as in Postgres.
    #[test]
    fn a_startups_parameters_are_its_sessions_settings() {
        let settings = |sent: &[(&str, &str)]| {
            let sent = sent.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
            startup_settings(&sent).map(|v| v.into_iter().map(|(n, v)| format!("{n}={v}")).collect::<Vec<_>>()).map_err(|e| crate::codes::of(&e).to_string())
        };
        let sent = [("user", "ann"), ("database", "crm"), ("options", "-c geqo=off"), ("client_encoding", "UTF8"), ("TimeZone", "Europe/Rome"), ("application_name", "psql"), ("_pq_.new", "1"), ("replication", "false")];
        assert_eq!(settings(&sent).unwrap(), ["geqo=off", "TimeZone=Europe/Rome", "application_name=psql", "client_encoding=UTF8"]);
        assert_eq!(settings(&[("user", "ann")]).unwrap(), Vec::<String>::new());
        for (value, code) in [("database", "0A000"), ("true", "0A000"), ("some", "22023")] {
            assert_eq!(settings(&[("replication", value)]).unwrap_err(), code, "replication = {value}");
        }
        assert_eq!(settings(&[("options", "-c")]).unwrap_err(), "42601");
    }

    /// A statement that doesn't parse as one, or has no arithmetic on a parameter, leaves every type as it was.
    #[test]
    fn arithmetic_leaves_what_it_cannot_read() {
        assert_eq!(typed("SELECT $1 + 1; SELECT 2", 1), [Type::TEXT]);
        assert_eq!(typed("NOT SQL $1 +", 1), [Type::TEXT]);
    }

    /// What a statement that sent no rows did, as its tag says it (`done`, L1): a counting kind's count from its status or its
    /// write's `rows` (0 when it said none), a transaction's start and end, an installed statement's first word.
    #[test]
    fn a_statement_done_says_its_tag() {
        use crate::answer::{Status, Txn};
        let st = |kind: Option<&'static str>, said: serde_json::Value, rows: Option<u64>, txn: Option<Txn>| Status { said: Some(said), kind: kind.map(Kind::new), rows, txn, ..Default::default() };
        let none = || serde_json::json!({});
        let cases = [
            (st(Some("INSERT"), serde_json::json!({"rows": 3}), None, None), "INSERT INTO t VALUES (1), (2), (3)", "Execution", "INSERT 0 3"),
            (st(Some("UPDATE"), serde_json::json!({"rows": 2}), None, None), "UPDATE t SET a = 1", "Execution", "UPDATE 2"),
            (st(Some("SELECT"), serde_json::json!({"rows": 5}), None, None), "CREATE TABLE u AS SELECT * FROM t", "Execution", "SELECT 5"),
            (st(Some("MOVE"), none(), Some(4), None), "MOVE 4 IN c", "Execution", "MOVE 4"),
            (st(Some("DELETE"), none(), None, None), "DELETE FROM t WHERE false", "Execution", "DELETE 0"),
            (st(Some("CREATE TABLE"), none(), None, None), "CREATE TABLE u (a INT)", "Execution", "CREATE TABLE"),
            (st(Some("SET"), none(), None, None), "SET x = 1", "Execution", "SET"),
            (st(Some("BEGIN"), none(), None, Some(Txn::Started)), "BEGIN", "TransactionStart", "BEGIN"),
            (st(Some("COMMIT"), none(), None, Some(Txn::Ended)), "COMMIT", "TransactionEnd", "COMMIT"),
            (st(None, none(), None, None), "/* x */ create widget w", "Execution", "CREATE"),
        ];
        for (status, sql, variant, said) in cases {
            let (v, t) = match done(&status, sql) {
                Response::Execution(t) => ("Execution", t),
                Response::TransactionStart(t) => ("TransactionStart", t),
                Response::TransactionEnd(t) => ("TransactionEnd", t),
                _ => panic!("{sql}: no command's answer"),
            };
            assert_eq!((v, pgwire::messages::response::CommandComplete::from(t).tag.as_str()), (variant, said), "{sql}");
        }
        for nothing in ["-- only a comment", "/* a comment */ ;", " ; -- c\n;", ""] {
            assert!(matches!(done(&Default::default(), nothing), Response::EmptyQuery), "{nothing:?}: Postgres's EmptyQueryResponse");
        }
        assert!(!super::says_nothing("; SELECT 1") && !super::says_nothing("/* c */ x"), "a statement after them says something");
    }

    /// A transaction's word, answered as `routines::one_in` says it (`txn::command`'s tag its kind, `txn::word_change` its
    /// status), goes out under that tag as Postgres answers it: BEGIN starts a transaction, COMMIT and ROLLBACK end one,
    /// ROLLBACK TO reopens one, an end AND CHAIN begins the next, a savepoint's words leave it as it is, a failed
    /// transaction's COMMIT says ROLLBACK.
    /// (START TRANSACTION's tag is BEGIN here, where Postgres says START TRANSACTION: `txn::begin`'s, from before 3c-2, L6.)
    #[test]
    fn a_transactions_word_says_its_tag_and_status() {
        let cases = [
            ("BEGIN", "BEGIN", "TransactionStart"),
            ("START TRANSACTION", "BEGIN", "TransactionStart"),
            ("BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN", "TransactionStart"),
            ("COMMIT", "COMMIT", "TransactionEnd"),
            (r#"/* {"app": "dbt"} */ commit"#, "COMMIT", "TransactionEnd"),
            ("END", "COMMIT", "TransactionEnd"),
            ("COMMIT", "ROLLBACK", "TransactionEnd"),
            ("ROLLBACK", "ROLLBACK", "TransactionEnd"),
            ("ABORT", "ROLLBACK", "TransactionEnd"),
            ("ROLLBACK TO SAVEPOINT a", "ROLLBACK", "TransactionStart"),
            ("COMMIT AND CHAIN", "COMMIT", "TransactionStart"),
            ("COMMIT AND CHAIN", "ROLLBACK", "TransactionStart"),
            ("ROLLBACK AND CHAIN", "ROLLBACK", "TransactionStart"),
            ("COMMIT AND NO CHAIN", "COMMIT", "TransactionEnd"),
            ("SAVEPOINT a", "SAVEPOINT", "Execution"),
            ("RELEASE a", "RELEASE", "Execution"),
        ];
        for (sql, said, variant) in cases {
            let word = crate::text::control(sql).expect(sql);
            let mut whole = crate::answer::Whole::done(serde_json::json!({"transaction": said.to_lowercase()}));
            (whole.status.kind, whole.status.txn) = (Some(Kind::new(said)), crate::txn::word_change(word));
            assert!(!whole.is_rows(), "{sql}: `response` sends it to `done`");
            let (v, t) = match done(&whole.status, sql) {
                Response::Execution(t) => ("Execution", t),
                Response::TransactionStart(t) => ("TransactionStart", t),
                Response::TransactionEnd(t) => ("TransactionEnd", t),
                _ => panic!("{sql}: no command's answer"),
            };
            assert_eq!((v, pgwire::messages::response::CommandComplete::from(t).tag.as_str()), (variant, said), "{sql}");
        }
    }

    /// Describe plans a statement with each `$i` as NULL (`nulled`): each once, `$1` not the start of `$10`.
    #[test]
    fn each_parameter_is_null_where_describe_plans_it() {
        assert_eq!(nulled("SELECT * FROM t WHERE a = $1 AND b = $2"), "SELECT * FROM t WHERE a = NULL AND b = NULL");
        assert_eq!(nulled("SELECT 1"), "SELECT 1");
        assert_eq!(nulled("SELECT $1 || $10, '$2', $0"), "SELECT NULL || NULL, '$2', $0");
    }

    /// What a statement's Describe and Bind read of its parameters is read once for them all: with 60,000 (an INSERT's of two
    /// columns, an `IN`'s) each was looked for from the text's start, seconds in all. A write with no RETURNING is described
    /// from its text alone.
    #[test]
    fn many_parameters_are_read_once() {
        let list = (1..=60_000).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ");
        let query = format!("SELECT a IN ({list}) FROM t WHERE a IN ({list})");
        let read = crate::pg_types::one(&query).expect("a query");
        let once = || {
            let t = std::time::Instant::now();
            assert!(!nulled(&query).contains('$'));
            assert_eq!(unplanned(&query, &query, 60_000).len(), 60_000);
            assert_eq!(takes(&query), Some(60_000));
            assert!(crate::pg_params::stands(&read).iter().all(|s| !s.shown), "each beside what it is compared with");
            t.elapsed()
        };
        // (the quickest of a few: the tests beside this one take the processor too)
        let quickest = (0..5).map(|_| once()).min().expect("a time");
        assert!(quickest < std::time::Duration::from_secs(1), "{quickest:?}");
        for (sql, alone) in [("INSERT INTO t VALUES ($1)", true), ("/* a */ delete from t", true), ("UPDATE t SET a = 1 RETURNING a", false), ("SELECT 1", false), ("EXPLAIN INSERT INTO t VALUES (1)", false)] {
            assert_eq!(writes_alone(sql), alone, "{sql}");
        }
    }

    #[test]
    fn a_text_sent_for_a_uuid_or_a_jsonb_is_read_as_that_type() {
        // (pgjdbc's setString types a value VARCHAR: compared with a jsonb or a uuid, it is read as that, from its text)
        assert_eq!(read_as(Some(Type::VARCHAR), Some(&Type::JSONB), true), (Type::JSONB, false));
        assert_eq!(read_as(Some(Type::TEXT), Some(&Type::UUID), false), (Type::UUID, false));
        // (any other type the client gives is read as given, and one it doesn't give as the statement's, in its format)
        assert_eq!(read_as(Some(Type::INT4), Some(&Type::JSONB), true), (Type::INT4, true));
        assert_eq!(read_as(Some(Type::VARCHAR), Some(&Type::TEXT), true), (Type::VARCHAR, true));
        assert_eq!(read_as(None, Some(&Type::JSONB), true), (Type::JSONB, true));
        assert_eq!(read_as(None, None, false), (Type::UNKNOWN, false));
        let as_jsonb = crate::pg_values::param(&read_as(Some(Type::VARCHAR), Some(&Type::JSONB), true).0, Some(br#"{ "b" : 1, "a":2 }"#), false).unwrap();
        assert_eq!(as_jsonb, r#"{"a": 2, "b": 1}"#);
    }

    /// Rows go out under their kind's tag where it counts and isn't SELECT (`rows_tag`); pgwire adds the count.
    #[test]
    fn rows_go_out_under_their_statements_tag() {
        let t = |k: Option<&'static str>| rows_tag(k.map(Kind::new).as_ref());
        assert_eq!(t(Some("FETCH")).as_deref(), Some("FETCH"));
        assert_eq!(t(Some("INSERT")).as_deref(), Some("INSERT 0"));
        for k in ["UPDATE", "DELETE", "MERGE"] {
            assert_eq!(t(Some(k)).as_deref(), Some(k));
        }
        for k in [Some("SELECT"), Some("CALL"), Some("DO"), None] {
            assert_eq!(t(k), None, "{k:?}");
        }
    }

    /// The count is the rows sent, but a write's own where its End has one: a RETURNING `MAX_ROWS` cut to 3 rows of the 10 it
    /// wrote is tagged `INSERT 0 10`, as psycopg's and JDBC's rowcount read it (`counted`).
    #[test]
    fn a_writes_tag_counts_the_rows_it_wrote() {
        let at = |k: &'static str, rows| crate::answer::Status { kind: Some(Kind::new(k)), rows, ..Default::default() };
        assert_eq!(counted(&at("INSERT", Some(10)), 3), 10);
        assert_eq!(counted(&at("DELETE", Some(10)), 3), 10);
        assert_eq!(counted(&at("INSERT", None), 3), 3);
        assert_eq!(counted(&at("SELECT", Some(10)), 3), 3);
        assert_eq!(counted(&Default::default(), 3), 3);
    }

    /// The door answers a SHOW of a Postgres setting no session keeps, and nothing else: a transaction's words are the
    /// statement path's (`routines::one`, 3c-2), those it hasn't built too, which are refused there and never answered as
    /// done (COMMIT PREPARED); and so are SET, RESET, CLOSE and DEALLOCATE (`set.rs`, `cursors.rs`), a block, a run started
    /// and a SHOW the registry refuses (1.1's SHOW PIPELINES: `refusals.rs`).
    #[test]
    fn the_door_answers_only_a_show() {
        for sql in ["SET x = 1", "RESET x", "CLOSE c", "DEALLOCATE p", "SELECT 1", "/* dbt */ COMMIT", "BEGIN IF 1 = 1 THEN SELECT 1; END IF; END", "START CALL p()",
                    "SHOW USERS", "SHOW CREATE TABLE t", "SHOW search_path", "SHOW ack", "SHOW TABLES", "SHOW PIPELINES",
                    "BEGIN", "begin;", "/* dbt */ commit;", "START TRANSACTION", "BEGIN ISOLATION LEVEL SERIALIZABLE", "COMMIT", "END", "ABORT",
                    "ROLLBACK", "rollback", "ROLLBACK TO SAVEPOINT a", "SAVEPOINT a", "RELEASE a",
                    "COMMIT PREPARED 'x'", "ROLLBACK PREPARED 'x'", "COMMIT AND CHAIN", "COMMIT now", "BEGIN -- start"] {
            assert!(session_command(sql).is_none(), "{sql}"); // (the front's SHOWs: `routines::show`, `set::show`, `objects::show_create`)
        }
        assert!(matches!(session_command("SHOW TRANSACTION ISOLATION LEVEL"), Some(Response::Query(_))));
    }

    /// What only Postgres says, said Pondra's way before the statement path reads it (`pg_said`): a plain statement borrowed and
    /// its schema never asked; `version()`; the catalog's words rewritten, a write's too (H1), and said so.
    #[test]
    fn postgres_is_said_pondras_way_and_a_plain_statement_untouched() {
        let (text, rewritten) = pg_said(" SELECT abalance FROM pgbench_accounts WHERE aid = 7; ", "ann", || unreachable!("no catalog: no schema asked"));
        assert!(matches!(text, std::borrow::Cow::Borrowed("SELECT abalance FROM pgbench_accounts WHERE aid = 7")) && !rewritten);
        let said = |sql: &str| {
            let (text, rewritten) = pg_said(sql, "ann", || "public".to_string());
            (text.into_owned(), rewritten)
        };
        assert_eq!(said("select version()"), ("SELECT 'PostgreSQL 16.0 (Pondra on Apache DataFusion)' AS version".to_string(), false));
        assert_eq!(said("SELECT version() AS v, 1"), ("SELECT 'PostgreSQL 16.0 (Pondra on Apache DataFusion)' AS v, 1".to_string(), false)); // (no catalog word: owned, not `rewritten`)
        assert_eq!(said("SELECT current_user"), ("SELECT 'ann' AS current_user".to_string(), true));
        let (insert, rewritten) = said("INSERT INTO t SELECT current_user");
        assert!(insert.contains("'ann'") && rewritten, "{insert}");
        assert_eq!(said("SELECT a COLLATE nosuch FROM t"), ("SELECT a COLLATE nosuch FROM t".to_string(), false)); // (a COLLATE is read, or refused, where every door reads it: `collations.rs`)
        assert!(said("SELECT current_user COLLATE nosuch").0.contains("COLLATE nosuch"));
        let (cast, rewritten) = said("SELECT 't'::regclass");
        assert!(cast.contains("pondra_regclass('t')") && rewritten, "{cast}");
        // (asyncpg's type lookup, known by its words, is answered by the lake's own walk, its parameter a list of oids)
        let (types, rewritten) = said("WITH RECURSIVE typeinfo_tree(oid, attrtypoids, depth) AS (SELECT 1, 2, 0) SELECT * FROM typeinfo_tree, pg_type WHERE pg_type.oid = any($1::oid[])");
        assert!(types.contains("tree AS") && types.contains("CAST($1 AS INT UNSIGNED[])") && !types.contains("typeinfo_tree") && rewritten, "{types}");
        let mut sent = vec![Type::TEXT]; // (its parameter goes as oid[], whose codec asyncpg has without a lookup of its own)
        cast_types(&types, &mut sent, |_| false);
        assert_eq!(sent, [Type::OID_ARRAY]);
        let lookup = "WITH RECURSIVE typeinfo_tree(oid, attrtypoids, depth) AS (SELECT 1, 2, 0) SELECT * FROM typeinfo_tree, pg_type WHERE pg_type.oid = any([23, 25]::oid[])";
        let (bound, _) = said(lookup); // (as it runs: the list bound in its parameter's place is the answer's)
        assert!(bound.contains("CAST([23, 25] AS INT UNSIGNED[])") && !bound.contains("$1"), "{bound}");
    }

    /// Where each of a query's statements stands in it (`stands`), so a spot in one is said in the query as Postgres's
    /// `P` counts (E1): the characters before it, a comment that leads it its own, a multi-byte one counted once; none
    /// past one whose text isn't the query's there.
    #[test]
    fn a_statements_spot_is_said_in_the_query_it_came_in() {
        let query = "-- \u{e9}\nSELECT 1;  SELECT nope FROM t;\n\tSELECT 2";
        let statements = crate::routines::split(query);
        assert_eq!((0..3).map(|i| stands(query, &statements, i)).collect::<Vec<_>>(), [Some(0), Some(16), Some(37)]);
        assert_eq!(stands("SELECT 1; SELECT 2", &["SELECT 1".into(), "SELECT 3".into()], 1), None);
        let at = |e: PgWireError| match e {
            PgWireError::UserError(info) => info.position,
            e => panic!("{e}"),
        };
        let error = || positioned(plain(anyhow::anyhow!("no column nope")), |_| Some(8));
        assert_eq!(at(error()), Some("8".to_string()));
        assert_eq!(at(positioned(error(), |p| Some(p? + 16))), Some("24".to_string()));
        assert_eq!(at(positioned(error(), |_| None)), None);
        assert_eq!(at(positioned(plain(anyhow::anyhow!("no spot")), |p| Some(p? + 16))), None);
    }

    /// An error says what it is about in Postgres's own fields (M7): its table's schema and name, the constraint or the column,
    /// and what the words say after the constraint's name as its detail. In one line again for the audit log; an error about
    /// nothing has none.
    #[test]
    fn an_error_says_its_table_and_constraint_in_fields() {
        use crate::codes::{coded, About};
        let info = |e: anyhow::Error| match plain(e) {
            PgWireError::UserError(info) => info,
            e => panic!("{e}"),
        };
        let at = |i: &ErrorInfo| [&i.schema, &i.table, &i.column, &i.constraint].map(|f| f.clone().unwrap_or_default()).join("|");
        let twice = || crate::rules::keys::violated("sales.t", "t_pkey", &["id".to_string()], "1".into());
        let i = info(twice());
        assert_eq!((i.code.as_str(), i.message.as_str(), i.detail.as_deref()), ("23505", "duplicate key value violates unique constraint \"t_pkey\"", Some("Key (id)=(1) already exists.")));
        assert_eq!(at(&i), "sales|t||t_pkey");
        assert_eq!(said(&plain(twice())), "duplicate key value violates unique constraint \"t_pkey\": Key (id)=(1) already exists.");
        let i = info(About::constraint("t", "small").on(coded("23514", "new row for relation \"t\" violates check constraint \"small\": CHECK (n < 10)")));
        assert_eq!((i.message.as_str(), i.detail.as_deref(), at(&i).as_str()), ("new row for relation \"t\" violates check constraint \"small\"", Some("CHECK (n < 10)"), "public|t||small"));
        let i = info(About::column("t", "n").on(coded("23502", "t.n is NOT NULL, and a row gives it no value")));
        assert_eq!((i.message.as_str(), i.detail.as_deref(), at(&i).as_str()), ("t.n is NOT NULL, and a row gives it no value", None, "public|t|n|"));
        let PgWireError::UserError(after) = written_before(plain(twice()), 7) else { panic!("a user's error") };
        assert_eq!(after.detail.as_deref(), Some("Key (id)=(1) already exists. 7 rows before it were written: COPY commits each 32 MB of its data as it comes"));
        assert_eq!(at(&info(coded("42P01", "relation \"t\" does not exist"))), "|||");
    }

    /// A COPY that a cancel request stops says what it wrote before, as one refused does; one that wrote nothing, nothing.
    #[test]
    fn a_cancelled_copy_says_what_it_wrote() {
        let PgWireError::UserError(stopped) = written_before(PgWireError::QueryCanceled, 7) else { panic!("an error with fields") };
        assert_eq!((stopped.severity.as_str(), stopped.code.as_str(), stopped.message.as_str()), ("ERROR", "57014", "canceling statement due to user request"));
        assert_eq!(stopped.detail.as_deref(), Some("7 rows before it were written: COPY commits each 32 MB of its data as it comes"));
        assert!(matches!(written_before(PgWireError::QueryCanceled, 0), PgWireError::QueryCanceled));
    }
}
