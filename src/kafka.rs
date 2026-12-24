//! The Kafka protocol (`--kafka 0.0.0.0:9092`): Kafka producers and consumers — the Java client,
//! librdkafka (Python, Go, .NET, C/C++), kafka-python, Kafka Connect, Debezium — talk to any node
//! as they would to a broker. A topic is a table, with one partition.
//!
//! - **Producing:** each record's value is a JSON row. Tables with `_key` / `_timestamp` columns
//!   also get the record's key and timestamp; a table with a `_value` column takes values raw
//!   (any format). Debezium change events are unwrapped (`after`; a delete removes `before`), and
//!   a null value (a tombstone) deletes its key from a keyed table. Idempotent producers are
//!   exactly-once: their producer id and sequence become a Pondra producer and seq.
//! - **Consuming:** a topic reads the table's log, as far back as it is kept (`--changelog-secs`).
//!   A record's offset is its `_ord` (`log::ord`: its segment, then its row): increasing, not
//!   dense, and it can't wrap in a table's lifetime (ADR-029 §11). Keyed
//!   tables' deletes arrive as tombstones.
//! - **Tokens:** with tokens set, clients log in with SASL/PLAIN: the user name picks the role
//!   (`reader`, `writer`, `admin`), the password is its token.
//!
//! - **Consumer groups:** the leader coordinates them (members, generations, assignments);
//!   committed offsets live in the catalog.
//!
//! Every node answers for every topic (it lists itself as the leader), so clients spread over
//! nodes by the address they start from. Not supported: transactions.
use crate::auth::Role;
use crate::log::{Ack, Src};
use crate::answer::schema;
use crate::app::App;
use crate::tls::{Conn, Peer};
use crate::store::{seg_key, table_key, Segment, TableMeta};
use crate::kafka_wire::{MOST, decompress, Rd, put_str, put_nstr, put_len, put_varint, crc32c};
use anyhow::{anyhow, bail, ensure, Result};
use bytes::{BufMut, Bytes};
use datafusion::arrow::array::{new_null_array, Array, ArrayRef, AsArray, BinaryArray, BooleanArray, StringArray, TimestampMillisecondArray};
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use futures::future::BoxFuture;
use futures::FutureExt;
use serde_json::value::RawValue;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use crate::clock::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

/// The requests we answer and their version ranges (none needs the "flexible" encoding, except
/// ApiVersions v3's request header).
const APIS: &[(i16, i16, i16)] = &[
    (PRODUCE, 3, 8),
    (FETCH, 4, 11),
    (LIST_OFFSETS, 1, 5),
    (METADATA, 1, 8),
    (SASL_HANDSHAKE, 1, 1),
    (API_VERSIONS, 0, 3),
    (INIT_PRODUCER_ID, 0, 1),
    (SASL_AUTHENTICATE, 0, 1),
    (OFFSET_COMMIT, 2, 7),
    (OFFSET_FETCH, 1, 5),
    (FIND_COORDINATOR, 0, 2),
    (JOIN_GROUP, 0, 5),
    (HEARTBEAT, 0, 3),
    (LEAVE_GROUP, 0, 3),
    (SYNC_GROUP, 0, 3),
];
const PRODUCE: i16 = 0;
const FETCH: i16 = 1;
const LIST_OFFSETS: i16 = 2;
const METADATA: i16 = 3;
const OFFSET_COMMIT: i16 = 8;
const OFFSET_FETCH: i16 = 9;
const FIND_COORDINATOR: i16 = 10;
const JOIN_GROUP: i16 = 11;
const HEARTBEAT: i16 = 12;
const LEAVE_GROUP: i16 = 13;
const SYNC_GROUP: i16 = 14;
const SASL_HANDSHAKE: i16 = 17;
const API_VERSIONS: i16 = 18;
const INIT_PRODUCER_ID: i16 = 22;
const SASL_AUTHENTICATE: i16 = 36;

// Kafka error codes
const OFFSET_OUT_OF_RANGE: i16 = 1;
const UNKNOWN_TOPIC: i16 = 3;
/// A table another format keeps its versions of (`TableMeta::kept_by`): its rows go through no log, so it is no topic
/// and has no offsets. Nor is a GROUP BY view, whose groups change as rows arrive (`no_topic`). Not retried, where a client
/// waits for an unknown topic as if it were being made (12-13 audit L12).
const INVALID_TOPIC: i16 = 17;
const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
const UNSUPPORTED_VERSION: i16 = 35;
const OUT_OF_ORDER_SEQUENCE: i16 = 45;
const TRANSACTIONS_UNSUPPORTED: i16 = 53; // (TRANSACTIONAL_ID_AUTHORIZATION_FAILED: not retried)
const SASL_FAILED: i16 = 58;
/// The largest request taken before a client signs in: ApiVersions, SaslHandshake and Metadata are all small. A
/// bigger one is a sign-in's or a produce's only once signed in, and a database server hands it over by its size.
const BEFORE_SIGN_IN: i32 = 1 << 20;
/// What a password sent in the clear from another machine is told (`net::Listening::may_send_password`).
const PASSWORD_PLAIN: &str = "a password crosses only TLS from another machine: connect with SASL_SSL, or sign in with a token";
const INVALID_RECORD: i16 = 87;
const POLICY_VIOLATION: i16 = 44;
const REQUEST_TIMED_OUT: i16 = 7; // (retried; "possibly written": an idempotent producer's retry applies once)
const MESSAGE_TOO_LARGE: i16 = 10; // (not retried)

/// How this node appears to clients.
struct Broker {
    id: i32,
    host: String,
    port: i32,
}

/// Answer Kafka clients on `listener`; tell them to come back to `advertise` (host:port). The accept loop ends when the
/// node's door closes: the socket may be its host's (`node::Ports`), and the next start's loop must be the only one taking from it.
pub async fn serve(app: App, listener: tokio::net::TcpListener, advertise: String) -> Result<()> {
    let closing = app.lake.node.drain.closing(); // (taken before `Door::new` moves `app`)
    let mut doors = crate::tls::Doors::serve(listener, crate::tls::Door::Kafka, &app.lake.node.tasks, crate::auth::Door, closing).await?; // (TLS too: `tls.rs`)
    let door = Door::new(app, &advertise)?;
    while let Some((socket, _)) = doors.next().await {
        door.take(socket, None); // (the handle is not waited on here: the connection ends on its own)
    }
    Ok(())
}

/// The Kafka door of one node: who the node says it is (`Broker`) and the app it answers for. `serve` makes one for
/// the node it starts; a database server (`dbserver.rs`) makes one per database's node and hands it each connection
/// that signs in to that database.
pub(crate) struct Door {
    app: App,
    me: Arc<Broker>,
}

impl Door {
    /// The door of the node that advertises itself as `advertise` (host:port: the address clients are told to use).
    pub(crate) fn new(app: App, advertise: &str) -> Result<Door> {
        let (host, port) = split_advertised(advertise)?;
        let id = (advertise.bytes().fold(0u32, |h, b| h.wrapping_mul(31).wrapping_add(b as u32)) & 0x7fff_ffff) as i32; // stable per address
        let me = Arc::new(Broker { id, host: host.into(), port });
        let _ = app.lake.state::<Brokers>()?.me.set(serde_json::json!({"id": me.id, "host": me.host, "port": me.port})); // (the first `--kafka` door says who this node is)
        Ok(Door { app, me })
    }

    /// Takes one connection, whose first request a database server may have read already (`first`). A node stopping
    /// takes none (the socket closes, and the client tries another broker). An open connection is a use of the node
    /// (`idle.rs`). The handle lets a host wait for the connection to end.
    pub(crate) fn take(&self, socket: Conn, first: Option<First>) -> Option<tokio::task::JoinHandle<()>> {
        if self.app.lake.node.drain.draining() {
            return None; // (a node stopping takes no new client: the socket closes, and the client tries another broker)
        }
        let (app, me, used) = (self.app.clone(), self.me.clone(), self.app.lake.node.idle.begin());
        let node = self.app.lake.node.clone();
        Some(node.tasks.spawn_as(crate::auth::Door, async move {
            let _used = used;
            if let Err(e) = conn(app, me, socket, first).await {
                eprintln!("kafka client: {e:#}");
            }
        }))
    }
}

/// The host and port a node advertises: `host:port`, the port numeric. Used by `advertised` and `Door::new`.
fn split_advertised(advertise: &str) -> Result<(&str, i32)> {
    let bad = || anyhow!("--kafka-advertise is host:port");
    let (host, port) = advertise.rsplit_once(':').ok_or_else(bad)?;
    Ok((host, port.parse::<i32>().map_err(|_| bad())?))
}

/// The address a Kafka door tells clients to use: `given` (`--kafka-advertise`), else the host `addr` listens on with
/// the port `kafka` listens on (9092 if it names none), as a node started without one has always told them.
pub(crate) fn advertised(kafka: &str, addr: &str, given: Option<String>) -> Result<String> {
    let advertise = given.unwrap_or_else(|| {
        let port = kafka.rsplit_once(':').map_or("9092", |(_, p)| p);
        format!("{}:{port}", addr.rsplit_once(':').map_or("127.0.0.1", |(h, _)| h))
    });
    split_advertised(&advertise)?;
    Ok(advertise)
}

/// The request a host read from a connection before handing it over: whole, or only its size when it is too big to be
/// a sign-in (`hello`). Its body is then read by `conn`, under its own limit.
pub(crate) enum First {
    Frame(Bytes),
    Size(i32),
}

type Reply = BoxFuture<'static, Option<Vec<u8>>>; // a response frame, or None (acks=0 produce)

/// One client connection. Requests are read and started in order (produced rows are queued at
/// once), and their responses are written in that order as each completes: many in flight.
///
/// A node stopping (`drain.rs`) takes no request after the drain began: the connection closes once the answers to
/// those it took are written, and the client sends the next one to another broker (it was never applied, so a
/// producer that isn't idempotent writes it once). Each request it took that changes something (a produce, an offset
/// commit) holds the drain (`Drain::busy`) until its answer is written, so an acknowledged write is never cut off
/// before its client hears of it and sends it again. A fetch's long poll and a group's join wait on others, not on
/// the node, and aren't held: cut off, they lose nothing, and held they would hold the drain for their whole wait.
async fn conn(app: App, me: Arc<Broker>, socket: Conn, first: Option<First>) -> Result<()> {
    let peer = socket.peer();
    let from = Some(peer.addr);
    let (mut rd, mut wr) = tokio::io::split(socket);
    let (tx, mut rx) = mpsc::channel::<(Reply, Option<crate::node_state::Busy>)>(64);
    let writer = app.lake.node.tasks.spawn_as(crate::auth::Door, async move {
        while let Some((reply, busy)) = rx.recv().await {
            if let Some(frame) = reply.await {
                wr.write_all(&frame).await?;
            }
            drop(busy); // (written: the drain may go on)
        }
        anyhow::Ok(())
    });
    let epoch = app.lake.cat.rights_version(); // (before it is asked: a user made after it moves the version past it)
    let mut who = crate::auth::Principal { epoch, ..crate::auth::Principal::of(if app.open().await { Role::Admin } else { Role::None }) }.at("kafka", from);
    let mut said = (who.role > Role::None).then_some(Said::Open); // (how it signed in, to check again: `again`)
    let took = Arc::new(std::sync::Mutex::new(Vec::new())); // (the fetch steps the last fetch took, held until the next)
    let mut first = first;
    loop {
        // (a request a host read already comes first: its whole frame, or its size; else the next one from the socket,
        // whose size failing to read is the client closing, and ends the loop)
        let (whole, size) = match first.take() {
            Some(First::Frame(b)) => (Some(b), 0),
            Some(First::Size(n)) => (None, n),
            None => match rd.read_i32().await {
                Ok(n) => (None, n),
                Err(_) => break,
            },
        };
        if let Some(s) = said.as_ref() {
            if let Some(now) = who.again(&app, || again(&app, s)).await {
                who = now.unwrap_or_else(|_| crate::auth::Principal::of(Role::None)).at("kafka", from); // (signed out: its next request is refused)
            }
        }
        let most = if who.role == Role::None { BEFORE_SIGN_IN } else { 128 << 20 }; // (before signing in: ApiVersions, SASL and Metadata, all small)
        let buf = match whole {
            Some(b) => b,
            None => read_frame(&mut rd, size, most).await?,
        };
        let key = buf.get(..2).map_or(-1, |k| i16::from_be_bytes([k[0], k[1]]));
        let busy = matches!(key, PRODUCE | OFFSET_COMMIT).then(|| app.lake.node.drain.busy());
        if app.lake.node.drain.draining() || busy.as_ref().is_some_and(|b| !b.counted()) {
            break; // (stopping: not taken, see above)
        }
        let reply = request(&app, &me, &mut who, &mut said, &peer, buf, &took).await?;
        if tx.send((reply, busy)).await.is_err() {
            break;
        }
    }
    drop(tx);
    writer.await?
}

/// How a connection signed in: at an open node, with a user's name and password (or a role's name and its token), or with a
/// bearer token. Kept to sign it in again (`again`).
enum Said {
    Open,
    Plain(String, String),
    Bearer(String),
}

/// Whoever a connection that signed in as `said` says signs in now, asked at its next request once who may do what changed
/// or its credential ended (`Principal::again`; 11-02 audit H3): its user dropped, made no superuser or its grants taken
/// back, its password changed, its token or session expired, and it is nobody, so its next fetch or produce ends the
/// connection; signed in at an open node, once the node is open no more. (A password is hashed at most once a minute:
/// `users::password_ok` remembers it.)
async fn again(app: &App, said: &Said) -> std::result::Result<crate::auth::Principal, String> {
    match said {
        Said::Open => app.open().await.then(|| crate::auth::Principal::of(Role::Admin)).ok_or_else(|| "the lake now signs its users in (CREATE USER, or a token): connect again and sign in".to_string()),
        Said::Plain(user, password) => crate::signin::again(app, &crate::auth::Credential::Password { user: user.clone(), password: password.clone() }).await,
        Said::Bearer(token) => crate::signin::again(app, &crate::auth::Credential::Token(token.clone())).await,
    }
}

/// A request's key, version and correlation id, past its client id (and, for ApiVersions v3, its tags: the request
/// header v2 that ApiVersions' flexible encoding uses).
fn header(r: &mut Rd) -> Result<(i16, i16, i32)> {
    let (key, ver, corr) = (r.i16()?, r.i16()?, r.i32()?);
    r.nstr()?; // client id
    if key == API_VERSIONS && ver >= 3 {
        r.tags()?; // (request header v2)
    }
    Ok((key, ver, corr))
}

/// Is `key` at version `ver` one we answer (`APIS`)?
fn supported(key: i16, ver: i16) -> bool {
    APIS.iter().any(|&(k, lo, hi)| k == key && (lo..=hi).contains(&ver))
}

async fn request(app: &App, me: &Broker, who: &mut crate::auth::Principal, said: &mut Option<Said>, peer: &Peer, buf: Bytes, took: &Arc<std::sync::Mutex<Vec<crate::follow::Held>>>) -> Result<Reply> {
    let mut r = Rd { b: buf, at: 0 };
    let (key, ver, corr) = header(&mut r)?;
    let login = matches!(key, API_VERSIONS | SASL_HANDSHAKE | SASL_AUTHENTICATE);
    ensure!(login || who.role >= Role::Read, "not logged in (api {key})"); // (a read token can't produce: see `produce`)
    let known = supported(key, ver);
    ensure!(known || key == API_VERSIONS, "unsupported request: api {key} v{ver}");
    let done = |body: Vec<u8>| -> Reply { async move { Some(frame(corr, body)) }.boxed() };
    Ok(match key {
        API_VERSIONS => done(api_versions(if known { ver } else { 0 }, known)),
        METADATA => done(metadata(app, me, ver, &mut r, who).await?),
        SASL_HANDSHAKE => done(sasl_handshake(&mut r)?),
        SASL_AUTHENTICATE => done(sasl_authenticate(app, who, said, peer, ver, &mut r).await?),
        INIT_PRODUCER_ID => done(init_producer_id(&mut r)?),
        PRODUCE => produce(app, who, ver, &mut r).await?.map(move |body| body.map(|b| frame(corr, b))).boxed(),
        LIST_OFFSETS => done(list_offsets(app, ver, &mut r, who).await?),
        FIND_COORDINATOR => done(find_coordinator(app, me, ver, &mut r).await?),
        JOIN_GROUP => join_group(app, ver, &mut r).await?.map(move |b| Some(frame(corr, b))).boxed(),
        SYNC_GROUP => sync_group(app, ver, &mut r).await?.map(move |b| Some(frame(corr, b))).boxed(),
        HEARTBEAT => done(heartbeat(app, ver, &mut r)?),
        LEAVE_GROUP => done(leave_group(app, ver, &mut r)?),
        OFFSET_COMMIT => done(offset_commit(app, ver, &mut r).await?),
        OFFSET_FETCH => done(offset_fetch(app, ver, &mut r).await?),
        FETCH => {
            let app = app.clone();
            let (req, who, took) = (FetchReq::read(ver, &mut r)?, who.clone(), took.clone());
            async move { Some(frame(corr, fetch(&app, ver, req, &who, took).await.unwrap_or_else(|e| fetch_error(ver, &e)))) }.boxed()
        }
        _ => bail!("api {key}"),
    })
}

fn frame(corr: i32, body: Vec<u8>) -> Vec<u8> {
    let mut f = Vec::with_capacity(body.len() + 8);
    f.put_i32(body.len() as i32 + 4);
    f.put_i32(corr);
    f.extend(body);
    f
}

// ---------------------------------------------------------------- handshake, metadata, logins

/// The versions we speak. An ApiVersions request newer than ours gets a v0 answer with
/// UNSUPPORTED_VERSION and our list; the client then asks again in a version we know.
fn api_versions(ver: i16, supported: bool) -> Vec<u8> {
    let mut w = vec![];
    w.put_i16(if supported { 0 } else { UNSUPPORTED_VERSION });
    put_len(&mut w, APIS.len(), ver >= 3);
    for &(k, lo, hi) in APIS {
        w.put_i16(k);
        w.put_i16(lo);
        w.put_i16(hi);
        if ver >= 3 {
            w.put_u8(0); // tagged fields
        }
    }
    if ver >= 1 {
        w.put_i32(0); // throttle
    }
    if ver >= 3 {
        w.put_u8(0);
    }
    w
}

/// Topics one METADATA may name: a client asks for those it uses. (Unbounded, 63 million empty names in one
/// signed-in request of 126 MB made a node of 3.7 GB, and each name was looked for through every table: security pass 2.)
const ASKED: i32 = 10_000;

/// Whether a table is no topic (`INVALID_TOPIC`): another format keeps its rows, which go through no log, or it is a GROUP BY
/// view (`follow::grouped`), whose partial groups a consumer would take for its answer.
async fn no_topic(app: &App, name: &str, meta: &TableMeta) -> Result<bool> { Ok(meta.kept_by().is_some() || crate::follow::grouped(&app.lake, name, meta).await?) }

/// The topics `who` knows of are the tables it holds a privilege on (`rights::Scope::knows`): another is no topic, for it.
async fn metadata(app: &App, me: &Broker, ver: i16, r: &mut Rd, who: &crate::auth::Principal) -> Result<Vec<u8>> {
    let asked: Option<Vec<String>> = match r.i32()? {
        -1 => None, // all topics
        n => {
            ensure!((0..=ASKED).contains(&n), "a METADATA request naming {n} topics (at most {ASKED})");
            Some((0..n).map(|_| r.str()).collect::<Result<_>>()?)
        }
    };
    // (every topic the client `knows`, by any privilege on its table: not `ddl::listed_for`'s, which lists what it may
    // read, as a producer granted INSERT alone must find its topic. A view is no topic, nor another lake's table. Topics
    // named are looked up, all are listed by their keys: every entry was parsed for each request, 25 ms for one topic at
    // 10,000 tables. So the listing names a table another format keeps too, which only its entry tells; asked by name, it
    // is INVALID_TOPIC, as a fetch of it is.)
    let shown = |t: &str| !crate::sys::hidden(t) && who.scope.knows(t);
    let topics: Vec<(String, i16)> = match asked {
        None => app.lake.cat.scan_raw("t/", "t0").await?.into_keys().map(|k| k[2..].to_string()).filter(|t| shown(t)).map(|t| (t, 0)).collect(),
        Some(names) => {
            let mut topics = Vec::with_capacity(names.len());
            for n in names {
                let code = match app.lake.cat.meta(&table_key(&n)).await? {
                    Some(m) if shown(&n) && no_topic(app, &n, &m).await? => INVALID_TOPIC, // (as a fetch finds it)
                    Some(_) if shown(&n) => 0,
                    _ => UNKNOWN_TOPIC,
                };
                topics.push((n, code));
            }
            topics
        }
    };
    let mut w = vec![];
    if ver >= 3 {
        w.put_i32(0);
    }
    let brokers = brokers(app, me).await?;
    w.put_i32(brokers.len() as i32);
    for (id, host, port) in &brokers {
        w.put_i32(*id);
        put_str(&mut w, host);
        w.put_i32(*port);
        w.put_i16(-1); // rack
    }
    if ver >= 2 {
        put_str(&mut w, "pondra"); // cluster id
    }
    w.put_i32(me.id); // controller
    w.put_i32(topics.len() as i32);
    for (name, code) in topics {
        w.put_i16(code);
        put_str(&mut w, &name);
        w.put_i8(0); // internal
        w.put_i32((code == 0) as i32); // one partition, led by this node
        if code == 0 {
            w.put_i16(0);
            w.put_i32(0);
            w.put_i32(me.id);
            if ver >= 7 {
                w.put_i32(0); // leader epoch
            }
            for _ in 0..2 {
                w.put_i32(1); // replicas, in-sync replicas: this node
                w.put_i32(me.id);
            }
            if ver >= 5 {
                w.put_i32(0); // offline replicas
            }
        }
        if ver >= 8 {
            w.put_i32(i32::MIN); // authorized operations: not computed
        }
    }
    if ver >= 8 {
        w.put_i32(i32::MIN);
    }
    Ok(w)
}

/// PLAIN, and OAUTHBEARER for a bearer token: an identity provider's (ADR-074; `sasl.oauthbearer.method=oidc`).
fn sasl_handshake(r: &mut Rd) -> Result<Vec<u8>> {
    let mechanism = r.str()?;
    let mut w = vec![];
    w.put_i16(if mechanism == "PLAIN" || mechanism == "OAUTHBEARER" { 0 } else { 33 }); // UNSUPPORTED_SASL_MECHANISM
    w.put_i32(2);
    put_str(&mut w, "PLAIN");
    put_str(&mut w, "OAUTHBEARER");
    Ok(w)
}

/// SASL/PLAIN: "\0user\0password": a user and its password, or any name and a token, which signs in the
/// token's principal (`signin::Attempt`, as every door signs in). As on HTTP, a password crosses
/// only TLS from another machine, a token may under `PONDRA_TLS=optional` (`net::Listening::may_send_password`), and
/// past ten failures a minute for a user from one address, that pair is refused (`auth::guessing`).
async fn sasl_authenticate(app: &App, who: &mut crate::auth::Principal, said: &mut Option<Said>, peer: &Peer, ver: i16, r: &mut Rd) -> Result<Vec<u8>> {
    let auth = r.nbytes()?.unwrap_or_default();
    let epoch = app.lake.cat.rights_version(); // (before it is asked: a change after it moves the version past it)
    let made = |p: crate::auth::Principal| crate::auth::Principal { epoch: p.epoch.max(epoch), ..p };
    // (read alike at every door: `auth::Credential`. OAUTHBEARER's token, else PLAIN's name and password)
    let credential = match crate::auth::bearer(&auth) {
        Some(token) => crate::auth::Credential::Token(token),
        None => crate::auth::Credential::of_sasl_plain(&auth),
    };
    let (user, password) = match &credential {
        crate::auth::Credential::Password { user, password } => (user.clone(), password.clone()),
        _ => (String::new(), String::new()),
    };
    // (one sign-in at every door, `signin::Attempt`: the lock, whom it signs in, the count, 400 ms and the audit line. An open
    // node takes anyone, but never a credential that can't be read; a password crosses only TLS from another machine)
    let attempt = crate::signin::Attempt { plain: !peer.may_send_password(), ..crate::signin::Attempt::at(app, "kafka", who.from) };
    let open = credential.malformed().is_none() && app.open().await;
    let refused = if open {
        *who = made(crate::auth::Principal::of(Role::Admin)).at("kafka", who.from);
        *said = Some(Said::Open);
        None
    } else if credential.user().is_some() && !peer.may_send_password() && !crate::users::is_token(&app.auth, &user, &password) {
        crate::audit::refused(app, &user, "kafka", who.from, "sign in", PASSWORD_PLAIN).await; // (not a guess: no pause)
        Some(PASSWORD_PLAIN.to_string())
    } else {
        match attempt.sign_in(&credential).await {
            Ok(p) => {
                *said = Some(match credential.token() {
                    Some(token) => Said::Bearer(token.to_string()),
                    None => Said::Plain(user.clone(), password.clone()),
                });
                *who = made(p).at("kafka", who.from);
                None
            }
            Err(r) if r.kind == crate::signin::Kind::Plain => Some(PASSWORD_PLAIN.to_string()), // (a password in a token's form)
            Err(r) => Some(r.words),
        }
    };
    Ok(sasl_answer(ver, refused.as_deref()))
}

/// SaslAuthenticate's answer: signed in (`refused` None), or refused with its words (SASL_AUTHENTICATION_FAILED).
fn sasl_answer(ver: i16, refused: Option<&str>) -> Vec<u8> {
    let mut w = vec![];
    w.put_i16(if refused.is_none() { 0 } else { SASL_FAILED });
    put_nstr(&mut w, refused);
    w.put_i32(0); // auth bytes
    if ver >= 1 {
        w.put_i64(0); // session lifetime: unlimited
    }
    w
}

/// Reads a request's body of `size` bytes, if the size is one `most` allows (checked before any of it is read).
async fn read_frame<R: AsyncRead + Unpin>(rd: &mut R, size: i32, most: i32) -> Result<Bytes> {
    ensure!((0..=most).contains(&size), "request of {size} bytes");
    let mut buf = vec![0; size as usize];
    rd.read_exact(&mut buf).await?;
    Ok(buf.into())
}

/// A database server's half of a connection, before the database is known (`dbserver.rs`). The requests that need no
/// database are answered here (ApiVersions and SaslHandshake, `early`), and the first other request is returned with
/// the database its sign-in names (`database_of`). A size too big to be a sign-in is returned as it is, unread: `conn`
/// reads its body under its own limit. The socket is read directly, never through a buffer: what a client sent ahead
/// of the hand-over must stay in it for `conn`.
pub(crate) async fn hello(client: &mut Conn) -> Result<(Option<String>, First)> {
    loop {
        let size = client.read_i32().await?;
        if size > BEFORE_SIGN_IN {
            return Ok((None, First::Size(size)));
        }
        let buf = read_frame(client, size, BEFORE_SIGN_IN).await?;
        match early(&buf) {
            Some(answer) => client.write_all(&answer).await?,
            None => return Ok(database_of(buf)),
        }
    }
}

/// The whole response to an ApiVersions or SaslHandshake request, for `hello` to write before any database is chosen.
/// None for any other request, one we don't answer, or one that can't be read (`request` answers those once `conn` runs).
fn early(buf: &Bytes) -> Option<Vec<u8>> {
    let mut r = Rd { b: buf.clone(), at: 0 };
    let (key, ver, corr) = header(&mut r).ok()?;
    let known = supported(key, ver);
    match key {
        API_VERSIONS => Some(frame(corr, api_versions(if known { ver } else { 0 }, known))),
        SASL_HANDSHAKE if known => Some(frame(corr, sasl_handshake(&mut r).ok()?)),
        _ => None,
    }
}

/// The database a request names and the request to hand on. For a SaslAuthenticate: with OAUTHBEARER (an RFC 7628
/// message), the `database` extension (`auth::sasl_pair`), the frame unchanged; with PLAIN, the user name's part before
/// its first `/` (`sales/ann` signs in as `ann` in `sales`), and the frame rebuilt with the rest of the name. Anything
/// else, or a sign-in naming no database, is `None` and the frame as it was.
fn database_of(buf: Bytes) -> (Option<String>, First) {
    let mut r = Rd { b: buf.clone(), at: 0 };
    let Ok((key, ver, _)) = header(&mut r) else { return (None, First::Frame(buf)) };
    if key != SASL_AUTHENTICATE || !supported(key, ver) {
        return (None, First::Frame(buf));
    }
    let body = r.at;
    let Ok(Some(auth)) = r.nbytes() else { return (None, First::Frame(buf)) };
    if r.at != buf.len() {
        return (None, First::Frame(buf)); // (SaslAuthenticate's body is one bytes field, and nothing after it)
    }
    if auth.starts_with(b"n,") || auth.starts_with(b"y,") {
        let db = crate::auth::sasl_pair(&auth, "database").map(crate::text::database).filter(|d| !d.is_empty());
        return (db, First::Frame(buf));
    }
    let crate::auth::Credential::Password { user, password } = crate::auth::Credential::of_sasl_plain(&auth) else {
        return (None, First::Frame(buf));
    };
    let Some((db, rest)) = user.split_once('/') else { return (None, First::Frame(buf)) };
    if db.is_empty() {
        return (None, First::Frame(buf));
    }
    let mut out = buf[..body].to_vec();
    let auth = format!("\0{rest}\0{password}");
    out.put_i32(auth.len() as i32);
    out.extend_from_slice(auth.as_bytes());
    (Some(crate::text::database(db)), First::Frame(Bytes::from(out)))
}

/// The response refusing a SaslAuthenticate request with `words` (SASL_AUTHENTICATION_FAILED), for a database that
/// doesn't exist. None unless `first` is a whole SaslAuthenticate request.
pub(crate) fn sasl_refused(first: &First, words: &str) -> Option<Vec<u8>> {
    let First::Frame(buf) = first else { return None };
    let mut r = Rd { b: buf.clone(), at: 0 };
    let (key, ver, corr) = header(&mut r).ok()?;
    (key == SASL_AUTHENTICATE && supported(key, ver)).then(|| frame(corr, sasl_answer(ver, Some(words))))
}

/// Idempotent producers get a fresh id; transactions aren't supported.
fn init_producer_id(r: &mut Rd) -> Result<Vec<u8>> {
    let transactional = r.nstr()?.is_some();
    let mut w = vec![];
    w.put_i32(0);
    w.put_i16(if transactional { TRANSACTIONS_UNSUPPORTED } else { 0 });
    w.put_i64(if transactional { -1 } else { (uuid::Uuid::new_v4().as_u64_pair().0 >> 1) as i64 });
    w.put_i16(0);
    Ok(w)
}

// ---------------------------------------------------------------- producing

/// A partition's outcome: error code, base offset, message.
type Outcome = (i16, i64, Option<String>);

/// Decode every batch now and queue its rows in the log; the response waits for their acks.
async fn produce(app: &App, who: &crate::auth::Principal, ver: i16, r: &mut Rd) -> Result<BoxFuture<'static, Option<Vec<u8>>>> {
    r.nstr()?; // transactional id
    let acks = r.i16()?;
    // (how long the producer waits for this answer: a batch whose answer was lost is sent again within it, `queue`)
    let timeout = Duration::from_millis(r.i32()?.clamp(1_000, 120_000) as u64);
    let mut topics: Vec<(String, Vec<(i32, BoxFuture<'static, Outcome>)>)> = vec![];
    for _ in 0..r.len()? {
        let name = r.str()?;
        let meta = app.lake.cat.meta(&table_key(&name)).await?; // (the stored entry: its JSON fields are SQL's names too, ADR-022)
        let rules = meta.as_ref().map(|m| crate::writer::door_rules(&name, m));
        let not_yours = format!("this {} may not write {name}", if who.scope.whole() { "token" } else { "user" });
        let may = crate::writer::may(who, &crate::auth::catalog_name(&name), None, false).map_err(|e| e.to_string()); // (the row doors' one check)
        let mut parts = vec![];
        for _ in 0..r.len()? {
            let (index, records) = (r.i32()?, r.nbytes()?.unwrap_or_default());
            // (each partition's records are a load, with its line in the audit log as its outcome comes: `writer::Load`)
            let mut load = crate::writer::Load::new(app, who.clone(), "Kafka produce", &name);
            let outcome = match (&meta, &rules, index) {
                _ if may.is_err() => {
                    load.end(may.clone().err());
                    match who.scope.knows(&crate::auth::catalog_name(&name)) {
                        true => ready((TOPIC_AUTHORIZATION_FAILED, -1, Some(not_yours.clone()))),
                        false => ready((UNKNOWN_TOPIC, -1, None)), // (one it doesn't know of: as one that isn't there, `metadata`)
                    }
                }
                (Some(meta), Some(Ok(rules)), 0) => queue(app, who, &name, meta, rules, &records, timeout).await,
                (Some(_), Some(Err(e)), 0) => {
                    eprintln!("kafka: a record for {name} refused: {e:#}"); // (the table's rules don't make: its records are refused)
                    ready((INVALID_RECORD, -1, Some(crate::ext::said(e))))
                }
                _ => ready((UNKNOWN_TOPIC, -1, None)),
            };
            let outcome = async move {
                let o = outcome.await;
                load.end((o.0 != 0).then(|| o.2.clone().unwrap_or_else(|| format!("Kafka's error {}", o.0))));
                o
            };
            parts.push((index, outcome.boxed()));
        }
        topics.push((name, parts));
    }
    Ok(async move {
        let mut w = vec![];
        w.put_i32(topics.len() as i32);
        for (name, parts) in topics {
            put_str(&mut w, &name);
            w.put_i32(parts.len() as i32);
            for (index, outcome) in parts {
                let (error, offset, message) = outcome.await;
                w.put_i32(index);
                w.put_i16(error);
                w.put_i64(offset);
                w.put_i64(-1); // log append time: not used
                if ver >= 5 {
                    w.put_i64(0); // log start offset
                }
                if ver >= 8 {
                    w.put_i32(0); // record errors
                    put_nstr(&mut w, message.as_deref());
                }
            }
        }
        w.put_i32(0); // throttle
        (acks != 0).then_some(w)
    }
    .boxed())
}

fn ready(o: Outcome) -> BoxFuture<'static, Outcome> { async move { o }.boxed() }

/// Queue one partition's record batches in the log, in order. An idempotent producer's batch is
/// exactly-once: its (producer id, sequence) become a Pondra producer and seq, and `prev` makes
/// a batch that overtook its predecessor go again once that one is in (OUT_OF_ORDER_SEQUENCE
/// only if it never comes).
///
/// Its answer is one the producer can act on: a batch is acknowledged, or refused, only once it is known to be in the
/// table or known not to be. A batch whose answer was lost on its way back from the leader (`log::unanswered`: the
/// leader may have committed it) goes again from here, as the same producer and seq, so it is in once at most, until
/// it is answered or half the request's `timeout` passes (its answer then still reaches the producer in time). A leader it
/// can't reach meanwhile, or one still catching up, answers nothing (`in_doubt`). Answered REQUEST_TIMED_OUT at once, the producer sent it again
/// too, as the same seq and so once at most, unless it gave up on older records meanwhile: then it begins a new epoch
/// and numbers what it still holds from 0 again (librdkafka's drain and bump), and a batch already in went in twice
/// (#783's resilience run: records 13720 to 13724).
async fn queue(app: &App, who: &crate::auth::Principal, table: &str, meta: &Arc<TableMeta>, rules: &Arc<crate::rules::Table>, records: &[u8], timeout: Duration) -> BoxFuture<'static, Outcome> {
    let invalid = |e: anyhow::Error| {
        eprintln!("kafka: a record for {table} refused: {e:#}"); // (librdkafka shows only the code; this says why)
        ready((INVALID_RECORD, -1, Some(crate::ext::said(&who.scope.told(e)))))
    };
    let Some(log) = app.log.clone() else {
        return ready((POLICY_VIOLATION, -1, Some("read-only node".into())));
    };
    // (a keyed topic's records replace their keys', a tombstone deletes: S11; asked again for each batch, `Writer::put`)
    let denied = |e: anyhow::Error| ready((TOPIC_AUTHORIZATION_FAILED, -1, Some(crate::ext::said(&e))));
    let writer = match crate::writer::Writer::with(app, who.clone(), table, meta.clone(), rules.clone(), crate::rules::How::Load, crate::writer::Ask::Load { deletes: false }) {
        Ok(w) => w,
        Err(crate::writer::Refused::Rights(e)) => return denied(e),
        Err(e) => return invalid(e.into()),
    };
    let batches = match decode_batches(records) {
        Ok(b) => b,
        Err(e) => return invalid(e),
    };
    let mut acks = vec![];
    for b in batches {
        let (batch, lines) = match to_rows(rules, &b.recs) {
            Ok(r) => r,
            Err(e) => return invalid(e),
        };
        // (a JSON row without a key takes its column's DEFAULT)
        let left_out = match rules.fills() {
            true => match crate::rules::absent_keys(meta, &lines) {
                Ok(masks) => crate::rules::LeftOut::PerRow(masks),
                Err(e) => return invalid(e),
            },
            false => crate::rules::LeftOut::None,
        };
        let src = match b.producer_id >= 0 && b.base_seq >= 0 {
            true => {
                // A producer that gave up on a batch bumps its epoch and numbers from 0 again
                // (librdkafka does, after a failed batch): each epoch is a producer of its own, or
                // its first batches would be taken for the old epoch's and acknowledged unwritten.
                let (base, count) = (b.base_seq as u64, b.recs.len() as u64);
                let id = if b.epoch == 0 { b.producer_id.to_string() } else { format!("{}/{}", b.producer_id, b.epoch) };
                Src { producer: format!("kafka:{id}:{table}"), seq: base + count, prev: Some(base), door: false, for_table: None, by: None, keys: None }
            }
            false => Src { producer: String::new(), seq: 0, prev: None, door: false, for_table: None, by: None, keys: None }, // at-least-once, as in Kafka
        };
        // (NOT NULL, a CHECK, a held form: said as a bad record, which a producer doesn't retry; a UNIQUE's duplicate is the leader's to find, and `failed` says it the same way)
        match writer.put(crate::rules::Rows::Named(batch, left_out), src).await {
            Ok(q) => acks.push((q.ack, q.src, q.rows)),
            Err(crate::writer::Refused::Rows(e)) => return invalid(e),
            Err(crate::writer::Refused::Rights(e)) => return denied(e),
            Err(e) => return ready(failed(&who.scope.told(e.into()))),
        }
    }
    let (table, scope) = (table.to_string(), who.scope.clone());
    // (half the producer's wait, counted from here: an answer sent at the end of it can still reach the producer before it
    // gives up and bumps its epoch, after which a batch sent again could go in twice; 11-10 audit L15)
    let until = Instant::now() + timeout / 2;
    let app = app.clone();
    async move {
        let mut first = None;
        for (ack, src, rows) in acks {
            // (overtaken on its way to the leader by the batch after it, it goes again: `writer::in_order`.
            // Answered out of order, an idempotent producer stops for good: librdkafka's "sequence desynchronization")
            let mut ack = crate::writer::in_order(&app, ack.await, &table, &src, &rows).await;
            // (an idempotent producer's batch whose answer was lost: again, until it is answered or its time is up)
            let (mut lost, mut pause) = (false, Duration::from_millis(10));
            while src.prev.is_some() && in_doubt(&mut lost, &ack) && Instant::now() + pause < until {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_secs(1));
                ack = crate::writer::in_order(&app, log.append_shaped(table.clone(), src.clone(), rows.clone()).await, &table, &src, &rows).await;
            }
            match ack {
                Ok(Ack { conflict: true, .. }) => return (OUT_OF_ORDER_SEQUENCE, -1, None),
                Ok(Ack { duplicate: true, .. }) => {} // a retry of a committed batch: success
                Ok(a) => first = first.or(Some(crate::log::ord(a.seg, a.row) as i64)),
                Err(e) => return failed(&scope.told(e)),
            }
        }
        (0, first.unwrap_or(-1), None)
    }
    .boxed()
}

/// Is it still unknown whether a batch is in the table: its answer was `lost` at some try, and what came since only says
/// that a leader can't take it now? (One lost answer followed by a leader that was gone ended the tries, and its producer
/// was told to send again what might be in.)
fn in_doubt(lost: &mut bool, ack: &Result<Ack>) -> bool {
    let Err(e) = ack else { return false };
    *lost |= crate::log::unanswered(e);
    *lost && failed(e).0 == REQUEST_TIMED_OUT
}

/// A write's failure, as Kafka says it, by its kind (`codes::kind`, the one table every door reads): a record that can
/// never go in (a value its column can't hold, a CHECK, NOT NULL, a duplicate key, something not supported) is a bad
/// record, which a producer doesn't send again; a table or schema dropped or renamed as it was sent is an unknown topic;
/// not allowed is not allowed; past a limit is too large. Anything that may pass on its own (busy, catching up,
/// stopping, the bucket or the leader silent, a fault) is a timeout, which a producer retries (an idempotent one's retry
/// is applied once), so only a record that can't succeed is given up on.
fn failed(e: &anyhow::Error) -> Outcome {
    use crate::codes::Kind::*;
    // (the machine's or the bucket's own error is io_error, Unavailable, whatever its words would read as: `codes::of`)
    let code = crate::codes::of(e);
    let error = match crate::codes::kind(code) {
        Missing if matches!(code, "42P01" | "3F000" | "3D000") => UNKNOWN_TOPIC,
        Invalid | Refused | Exists | Missing | Unsupported => INVALID_RECORD,
        SignIn | Denied => TOPIC_AUTHORIZATION_FAILED,
        TooBig => MESSAGE_TOO_LARGE,
        Retry | State | Busy | Exhausted | Timeout | Unavailable | Internal => REQUEST_TIMED_OUT,
    };
    (error, -1, Some(crate::ext::said(e)))
}

struct Rec {
    key: Option<Bytes>,
    value: Option<Bytes>,
    ts: i64,
}

struct Batch {
    producer_id: i64,
    epoch: i16,
    base_seq: i32,
    recs: Vec<Rec>,
}

/// Record batches (format v2, "magic 2"), checked against their CRC, decompressed.
fn decode_batches(mut b: &[u8]) -> Result<Vec<Batch>> {
    let (mut out, mut left) = (vec![], MOST); // (what the request's batches may hold decompressed, all together)
    while b.len() >= 61 {
        let len = i32::from_be_bytes(b[8..12].try_into()?) as usize + 12;
        ensure!(len >= 61 && len <= b.len(), "truncated record batch");
        let (batch, rest) = b.split_at(len);
        b = rest;
        ensure!(batch[16] == 2, "record batch format v{} (only v2)", batch[16]);
        ensure!(u32::from_be_bytes(batch[17..21].try_into()?) == crc32c(&batch[21..]), "record batch CRC mismatch");
        let mut r = Rd { b: Bytes::copy_from_slice(&batch[21..]), at: 0 };
        let attributes = r.i16()?;
        r.i32()?; // last offset delta
        let base_ts = r.i64()?;
        r.i64()?; // max timestamp
        let (producer_id, epoch, base_seq, count) = (r.i64()?, r.i16()?, r.i32()?, r.i32()?);
        let body = decompress(attributes & 7, &r.b[r.at..], left)?;
        left -= body.len() as u64;
        let log_append = attributes & 8 != 0;
        let most = body.len() / 7; // (a record takes 7 bytes at least: a count from the client can't ask for more room than that)
        let mut r = Rd { b: body.into(), at: 0 };
        let mut recs = Vec::with_capacity((count.max(0) as usize).min(most));
        for _ in 0..count {
            r.varint()?; // length
            r.i8()?; // attributes
            let ts = base_ts + r.varint()?;
            r.varint()?; // offset delta
            let (key, value) = (r.vbytes()?, r.vbytes()?);
            for _ in 0..r.varint()? {
                r.vbytes()?; // header key and value: not kept
                r.vbytes()?;
            }
            recs.push(Rec { key, value, ts: if log_append { now_ms() } else { ts } });
        }
        out.push(Batch { producer_id, epoch, base_seq, recs });
    }
    Ok(out)
}

/// Records as rows of the table: each value a JSON row (see the module comment).
fn to_rows(t: &crate::rules::Table, recs: &[Rec]) -> Result<(RecordBatch, Vec<u8>)> {
    let schema = t.schema.clone();
    let raw = schema.index_of("_value").is_ok();
    // Tombstones and change events are rewritten one by one; plain JSON rows go straight through.
    let has = |v: &[u8], word: &[u8]| v.windows(word.len()).any(|w| w == word);
    let special = |r: &Rec| r.value.as_deref().is_none_or(|v| v.is_empty() || ((has(v, b"\"op\"") || has(v, b"\"payload\"")) && envelope(Some(v))));
    let slow = !raw && recs.iter().any(special);
    // The JSON part: all values, one per line (the envelope path rewrites them first).
    let (mut lines, mut kept) = (Vec::new(), vec![]);
    for r in recs {
        match (raw, slow) {
            (true, _) => {}
            (false, false) => lines.extend_from_slice(r.value.as_deref().unwrap_or_default()),
            (false, true) => match row(t, r.key.as_deref(), r.value.as_deref())? {
                Some((v, sent)) => write_row(&mut lines, &v, sent.as_deref())?,
                None => continue,
            },
        }
        lines.push(b'\n');
        kept.push(r);
    }
    let meta_cols = ["_key", "_timestamp", "_value"];
    let json_schema = Arc::new(Schema::new(schema.fields().iter().filter(|f| !meta_cols.contains(&f.name().as_str())).cloned().collect::<Vec<_>>()));
    let decoded = match raw {
        true => RecordBatch::try_new_with_options(json_schema.clone(), json_schema.fields().iter().map(|f| new_null_array(f.data_type(), kept.len())).collect(), &datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(kept.len())))?,
        false => crate::json_rows::from_json(&lines, &json_schema)?, // (integers round as SQL writes them: invariant 293)
    };
    ensure!(decoded.num_rows() == kept.len(), "a value isn't a JSON object");
    let text = |f: fn(&Rec) -> Option<&Bytes>| -> ArrayRef { Arc::new(BinaryArray::from_iter(kept.iter().map(|r| f(*r).map(|b| b.as_ref())))) };
    let columns = schema.fields().iter().map(|f| -> Result<ArrayRef> {
        let c: ArrayRef = match f.name().as_str() {
            "_key" => text(|r| r.key.as_ref()),
            "_value" => text(|r| r.value.as_ref()),
            "_timestamp" => Arc::new(TimestampMillisecondArray::from_iter_values(kept.iter().map(|r| r.ts))),
            n => return Ok(decoded.column_by_name(n).expect("decoded").clone()),
        };
        Ok(match (c.data_type(), f.data_type()) {
            (DataType::Binary, DataType::Utf8) => Arc::new(StringArray::from_iter(c.as_binary::<i32>().iter().map(|b| b.map(|b| String::from_utf8_lossy(b).into_owned())))),
            _ => cast(&c, f.data_type())?,
        })
    });
    Ok((RecordBatch::try_new(schema.clone(), columns.collect::<Result<Vec<ArrayRef>>>()?)?, lines))
}

/// A Debezium change event, or Kafka Connect's JSON with its schema alongside?
fn envelope(value: Option<&[u8]>) -> bool {
    let Some(Value::Object(v)) = value.and_then(|v| serde_json::from_slice(v).ok()) else { return false };
    wrapped(&v) || (v.contains_key("op") && (v.contains_key("after") || v.contains_key("before")))
}

/// Kafka Connect's JSON: `{"schema": …, "payload": …}`, or the payload alone under its name.
fn wrapped(v: &serde_json::Map<String, Value>) -> bool {
    v.contains_key("payload") && v.keys().all(|k| k == "payload" || k == "schema")
}

/// A record as the JSON row to write, None to skip it, with the JSON text the row was sent as (when it holds a
/// number: see `write_row`). Debezium's `after` is the new row, a delete marks `before` deleted; a null value (a
/// tombstone) deletes the key from a keyed table.
fn row<'a>(t: &crate::rules::Table, key: Option<&'a [u8]>, value: Option<&'a [u8]>) -> Result<Option<(Value, Option<Cow<'a, str>>)>> {
    // (the row's place in the record, a key at each step: `payload`, then `after` or `before`)
    let unwrap = |mut v: Value, path: &mut Vec<&'static str>| -> Result<Value> {
        if !v.as_object().is_some_and(wrapped) {
            return Ok(v);
        }
        let mut payload = v["payload"].take();
        typed(&v["schema"], &mut payload, &t.schema)?;
        path.push("payload");
        Ok(payload)
    };
    let deleted = |mut v: Value| {
        if let Some(o) = v.as_object_mut() {
            o.insert("_deleted".into(), true.into());
        }
        v
    };
    let numbers = |v: &Value| v.is_object() && has_number(v);
    let mut path = vec![];
    let mut v = unwrap(match value.filter(|v| !v.is_empty()) {
        Some(v) => serde_json::from_slice(v)?,
        None => Value::Null,
    }, &mut path)?;
    let keyed = !t.key.is_empty() && t.column("_deleted").is_some();
    if let Some(op) = v.get("op").and_then(Value::as_str).map(String::from).filter(|_| v.get("after").is_some() || v.get("before").is_some()) {
        v = match op.as_str() {
            "c" | "u" | "r" => {
                path.push("after");
                v["after"].take()
            }
            // (a table without a key can't tell which row went: appending `before` would bring it back)
            "d" if !keyed => bail!("a change event deletes a row, and only a table with a key knows which: create this table with a PRIMARY KEY (the source's)"),
            "d" => {
                path.push("before");
                deleted(v["before"].take())
            }
            // (a truncate: not applied yet, and said, so a table that kept its rows isn't a surprise; Debezium sends one
            // only with `skipped.operations=none`)
            "t" => {
                eprintln!("kafka: a change event truncates a table: Pondra doesn't apply a truncate from Kafka yet (TRUNCATE the table in Pondra too)");
                return Ok(None);
            }
            _ => return Ok(None),
        };
    }
    if !v.is_null() {
        let sent = value.filter(|_| numbers(&v)).and_then(|b| sent_at(b, &path)).map(Cow::Borrowed);
        return Ok(Some((v, sent)));
    }
    let Some(key) = key.filter(|_| keyed) else { return Ok(None) }; // (nothing to delete)
    let mut path = vec![];
    let k = unwrap(serde_json::from_slice(key).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(key).into())), &mut path)?;
    let sent = sent_at(key, &path);
    Ok(Some(match k {
        Value::Object(_) => {
            let sent = sent.filter(|_| numbers(&k)).map(Cow::Borrowed);
            (deleted(k), sent)
        }
        k if t.key.len() == 1 => {
            let sent = sent.filter(|_| k.is_number()).map(|s| Cow::Owned(format!("{{{}:{s}}}", Value::from(t.key[0].as_str()))));
            (deleted(Value::Object([(t.key[0].clone(), k)].into_iter().collect())), sent)
        }
        _ => bail!("a tombstone's key must name every key column"),
    }))
}

/// The JSON text at `path` in a record's JSON, each step a key of an object.
fn sent_at<'a>(json: &'a [u8], path: &[&str]) -> Option<&'a str> {
    let mut at: &'a RawValue = serde_json::from_slice(json).ok()?;
    for k in path {
        at = serde_json::from_str::<HashMap<String, &'a RawValue>>(at.get()).ok()?.get(*k).copied()?;
    }
    Some(at.get())
}

/// Is there a number anywhere in `v`, a struct's field or an array's item too?
fn has_number(v: &Value) -> bool {
    match v {
        Value::Number(_) => true,
        Value::Array(a) => a.iter().any(has_number),
        Value::Object(o) => o.values().any(has_number),
        _ => false,
    }
}

/// A row as a line of JSON for `from_json`, each number in it as the record sent it (`sent`: the row's own text).
/// A `Value` holds a number as an f64, sure of only 15 significant digits, and a DECIMAL(38, 18) takes 38: so
/// 0.123456789012345678 is written as it came, not as 0.12345678901234568, as a record of plain rows is read.
/// A struct's fields and an array's items are walked beside their text the same way, so a `STRUCT<amount
/// DECIMAL(38, 18)>` or an `ARRAY<DECIMAL(38, 18)>` keeps its digits too. A number changed on the way (a time in
/// another unit) is written as it is now.
fn write_row(out: &mut Vec<u8>, v: &Value, sent: Option<&str>) -> Result<()> {
    let sent = sent.and_then(|s| serde_json::from_str::<&RawValue>(s).ok());
    write_sent(out, v, sent)
}

/// `v`, each number in it as `sent` (its text in the record, where it was found) has it.
fn write_sent(out: &mut Vec<u8>, v: &Value, sent: Option<&RawValue>) -> Result<()> {
    let Some(sent) = sent.filter(|_| has_number(v)) else { return Ok(serde_json::to_writer(out, v)?) };
    match v {
        Value::Number(_) => match serde_json::from_str::<Value>(sent.get()) {
            Ok(y) if y == *v => out.extend_from_slice(sent.get().as_bytes()),
            _ => serde_json::to_writer(out, v)?,
        },
        Value::Object(o) => {
            let fields = serde_json::from_str::<HashMap<String, &RawValue>>(sent.get()).ok();
            out.push(b'{');
            for (i, (k, x)) in o.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, k)?;
                out.push(b':');
                write_sent(out, x, fields.as_ref().and_then(|f| f.get(k).copied()))?;
            }
            out.push(b'}');
        }
        Value::Array(a) => {
            let items = serde_json::from_str::<Vec<&RawValue>>(sent.get()).ok().filter(|items| items.len() == a.len());
            out.push(b'[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_sent(out, x, items.as_ref().map(|items| items[i]))?;
            }
            out.push(b']');
        }
        _ => serde_json::to_writer(out, v)?,
    }
    Ok(())
}

/// Kafka Connect's JSON carries its schema beside the row, and the schema names how a value is written
/// when JSON has no type for it. Debezium's defaults use these: a NUMERIC is `Decimal` (the unscaled
/// number's bytes in base64, its scale beside it), a `TIMESTAMP(3)` or `TIME(3)` is milliseconds, a `TIME`
/// microseconds, a BYTEA base64. Each such value becomes what the column takes: a decimal's digits, a
/// time in the column's own unit, a binary in hex (as the JSON reader reads it). The rest is kept as sent
/// (a `ZonedTimestamp` is already text, a `Date` days). The rows are the struct's own fields, or, in
/// Debezium's envelope, `before`'s and `after`'s; a value inside a column is typed as its own field or item is
/// (`fit`).
fn typed(schema: &Value, v: &mut Value, target: &Schema) -> Result<()> {
    let (Some(fields), Some(row)) = (schema.get("fields").and_then(Value::as_array), v.as_object_mut()) else { return Ok(()) };
    for f in fields {
        let Some(name) = f.get("field").and_then(Value::as_str) else { continue };
        let Some(x) = row.get_mut(name).filter(|x| !x.is_null()) else { continue };
        if record(f) && matches!(name, "before" | "after") {
            typed(f, x, target)?; // (Debezium's envelope: its rows are the table's)
            continue;
        }
        if let Ok(c) = target.field_with_name(name) {
            fit(f, x, c.data_type()).map_err(|e| anyhow!("column {name}: {e}"))?;
        }
    }
    Ok(())
}

/// Is `f` a Connect struct of fields: not a value Debezium sends as one (`VariableScaleDecimal`)?
fn record(f: &Value) -> bool {
    f.get("type").and_then(Value::as_str) == Some("struct") && f.get("name").and_then(Value::as_str) != Some("io.debezium.data.VariableScaleDecimal")
}

/// `x`, sent as Connect's schema `f` says, as a value of `ty` takes it: a struct's fields, an array's items and a map's
/// values each as its own (an `ARRAY<TIMESTAMP>` of milliseconds, a Decimal inside a struct: 11-09 audit M5), any other
/// value by its logical type (`connect_value`). A struct into a column that isn't one is kept as sent.
fn fit(f: &Value, x: &mut Value, ty: &DataType) -> Result<()> {
    if x.is_null() {
        return Ok(());
    }
    match (f.get("type").and_then(Value::as_str), ty) {
        (Some("struct"), DataType::Struct(columns)) if record(f) => {
            let (Some(fields), Some(o)) = (f.get("fields").and_then(Value::as_array), x.as_object_mut()) else { return Ok(()) };
            for g in fields {
                let Some(name) = g.get("field").and_then(Value::as_str) else { continue };
                if let (Some(y), Some((_, c))) = (o.get_mut(name), columns.find(name)) {
                    fit(g, y, c.data_type()).map_err(|e| anyhow!("field {name}: {e}"))?;
                }
            }
        }
        (Some("array"), DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) | DataType::ListView(item) | DataType::LargeListView(item)) => {
            let (Some(items), Some(a)) = (f.get("items"), x.as_array_mut()) else { return Ok(()) };
            for y in a {
                fit(items, y, item.data_type())?;
            }
        }
        (Some("map"), DataType::Map(entries, _)) => {
            // (a map of text keys is a JSON object; one of other keys, a list of pairs, is kept as sent)
            let (Some(values), Some(o), DataType::Struct(kv)) = (f.get("values"), x.as_object_mut(), entries.data_type()) else { return Ok(()) };
            let Some(value) = kv.get(1) else { return Ok(()) };
            for y in o.values_mut() {
                fit(values, y, value.data_type())?;
            }
        }
        (Some("array" | "map"), _) => {} // (into a column that isn't one: as sent)
        (Some("struct"), _) if record(f) => {}
        _ => *x = connect_value(f, f.get("name").and_then(Value::as_str).unwrap_or_default(), x, ty)?,
    }
    Ok(())
}

/// One value as its column takes it, by Kafka Connect's logical type (see `typed`).
fn connect_value(f: &Value, logical: &str, x: &Value, ty: &DataType) -> Result<Value> {
    let int = || x.as_i64().ok_or_else(|| anyhow!("a {logical} is a whole number, not {x}"));
    let nanos = match logical {
        // (JsonConverter's `decimal.format=NUMERIC` sends a Decimal as a JSON number: kept as sent, as before
        // Debezium's encodings were read. Its BASE64 format, the default, is the only one that sends text.)
        "org.apache.kafka.connect.data.Decimal" if x.is_number() => return Ok(x.clone()),
        "org.apache.kafka.connect.data.Decimal" => {
            let scale = f["parameters"]["scale"].as_str().and_then(|s| s.parse().ok()).ok_or_else(|| anyhow!("a Decimal names its scale"))?;
            return Ok(Value::String(decimal(x, scale)?));
        }
        "io.debezium.data.VariableScaleDecimal" => {
            let scale = x["scale"].as_i64().ok_or_else(|| anyhow!("a VariableScaleDecimal names its scale"))?;
            return Ok(Value::String(decimal(&x["value"], scale)?));
        }
        "io.debezium.time.Timestamp" | "org.apache.kafka.connect.data.Timestamp" | "io.debezium.time.Time" | "org.apache.kafka.connect.data.Time" => int()? as i128 * 1_000_000,
        "io.debezium.time.MicroTimestamp" | "io.debezium.time.MicroTime" => int()? as i128 * 1_000,
        "io.debezium.time.NanoTimestamp" | "io.debezium.time.NanoTime" => int()? as i128,
        "io.debezium.time.Date" | "org.apache.kafka.connect.data.Date" => int()? as i128 * 86_400_000_000_000,
        "" if f.get("type").and_then(Value::as_str) == Some("bytes") && matches!(ty, DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_)) => {
            return Ok(Value::String(bytes_of(x)?.iter().map(|b| format!("{b:02x}")).collect()));
        }
        _ => return Ok(x.clone()),
    };
    use datafusion::arrow::datatypes::TimeUnit;
    let per = |u: &TimeUnit| match u {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    };
    let n = match ty {
        DataType::Timestamp(u, _) | DataType::Time32(u) | DataType::Time64(u) | DataType::Duration(u) => nanos.div_euclid(per(u)),
        DataType::Date32 => nanos.div_euclid(86_400_000_000_000),
        DataType::Date64 => nanos.div_euclid(1_000_000),
        _ => return Ok(x.clone()), // (a time into a column that isn't one: as sent)
    };
    Ok(Value::from(i64::try_from(n).map_err(|_| anyhow!("{x} is out of range"))?))
}

/// Kafka Connect's bytes: base64 text.
fn bytes_of(x: &Value) -> Result<Vec<u8>> {
    use base64::Engine;
    let s = x.as_str().ok_or_else(|| anyhow!("bytes are base64 text, not {x}"))?;
    base64::engine::general_purpose::STANDARD.decode(s).map_err(|e| anyhow!("{s:?} isn't base64: {e}"))
}

/// Kafka Connect's Decimal: the unscaled number, big-endian two's complement, then its scale.
/// A scale past 76 (a DECIMAL's widest) fits no column, and would ask for that many zeros: it is refused
/// before anything is written out, so a record can't make the node allocate without bound.
fn decimal(x: &Value, scale: i64) -> Result<String> {
    ensure!(scale.unsigned_abs() <= 76, "a decimal's scale of {scale} is past 76, the most any DECIMAL has");
    let b = bytes_of(x)?;
    ensure!(!b.is_empty() && b.len() <= 16, "a decimal of {} bytes is past 38 digits", b.len());
    let mut wide = [if b[0] & 0x80 != 0 { 0xff } else { 0 }; 16];
    wide[16 - b.len()..].copy_from_slice(&b);
    let n = i128::from_be_bytes(wide);
    let digits = n.unsigned_abs().to_string();
    let sign = if n < 0 { "-" } else { "" };
    Ok(match usize::try_from(scale) {
        Ok(0) => format!("{sign}{digits}"),
        Ok(s) => {
            let d = format!("{digits:0>width$}", width = s + 1);
            format!("{sign}{}.{}", &d[..d.len() - s], &d[d.len() - s..])
        }
        Err(_) => format!("{sign}{digits}{}", "0".repeat(scale.unsigned_abs() as usize)), // (a negative scale: tens)
    })
}

// ---------------------------------------------------------------- consuming

/// Offsets: the earliest one still in the log, the next one to be written (-1), or the first at
/// or after a time.
async fn list_offsets(app: &App, ver: i16, r: &mut Rd, who: &crate::auth::Principal) -> Result<Vec<u8>> {
    r.i32()?; // replica
    if ver >= 2 {
        r.i8()?; // isolation level
    }
    let mut w = vec![];
    if ver >= 2 {
        w.put_i32(0);
    }
    let n = r.len()?;
    w.put_i32(n as i32);
    for _ in 0..n {
        let name = r.str()?;
        let meta = app.lake.cat.meta(&table_key(&name)).await?;
        let exists = meta.is_some() && who.scope.knows(&crate::auth::catalog_name(&name)); // (one it doesn't know of isn't, for it: `metadata`)
        let begins = meta.as_ref().map_or(0, |m| m.begins() + 1); // (the log before it was made is another table's: `read`)
        let none = match &meta {
            Some(m) => no_topic(app, &name, m).await?,
            None => false,
        };
        put_str(&mut w, &name);
        let parts = r.len()?;
        w.put_i32(parts as i32);
        for _ in 0..parts {
            let index = r.i32()?;
            if ver >= 4 {
                r.i32()?; // leader epoch
            }
            let at = r.i64()?;
            let offset = match at {
                -1 => crate::log::ord(app.lake.visible() + 1, 0),
                -2 => crate::log::ord(first_segment(app).await?.max(begins), 0),
                t => crate::log::ord(after_time(app, t).await?.max(begins), 0),
            };
            w.put_i32(index);
            w.put_i16(match &meta {
                _ if !exists || index != 0 => UNKNOWN_TOPIC,
                _ if none => INVALID_TOPIC, // (no offsets: `metadata`)
                _ => 0,
            });
            w.put_i64(-1); // timestamp
            w.put_i64(offset as i64);
            if ver >= 4 {
                w.put_i32(0);
            }
        }
    }
    Ok(w)
}

/// The oldest segment still in the log (segments expire oldest first). Some numbers never hold
/// one (a commit number reserved, a big segment's rows running on: `log::span`), so the search
/// looks at a window of them at a time: the first window holding a segment is where it starts.
async fn first_segment(app: &App) -> Result<u64> {
    const WINDOW: u64 = 4096;
    let first = |from: u64| async move { anyhow::Ok(app.lake.cat.scan_raw(&seg_key(from), &seg_key(from + WINDOW)).await?.keys().next().map(|k| k[2..].parse::<u64>()).transpose()?) }; // (keys only: nothing parsed)
    let (mut lo, mut hi) = (0, app.lake.visible() + 1); // the answer is in [lo, hi]
    while lo < hi {
        let mid = (lo + hi) / 2;
        match first(mid).await?.is_some() {
            true => hi = mid,
            false => lo = mid + 1,
        }
    }
    Ok(first(lo).await?.unwrap_or(lo))
}

/// The oldest segment kept, as found at most a second ago: segments only expire, so one found earlier is no newer than
/// the oldest, and an offset raised to it still reads every row kept. Each waiting fetch searched again at every commit of
/// any table: 65% of a caught-up consumer's fetch (callgrind, 12-06), each step of the search a scan of the catalog.
async fn oldest(app: &App) -> Result<u64> {
    let kept = app.lake.state::<Brokers>()?;
    if let Some((at, n)) = *kept.oldest.lock().unwrap_or_else(|e| e.into_inner()) {
        if at.elapsed() < Duration::from_secs(1) {
            return Ok(n);
        }
    }
    let n = first_segment(app).await?;
    *kept.oldest.lock().unwrap_or_else(|e| e.into_inner()) = Some((Instant::now(), n));
    Ok(n)
}

/// The first segment committed at or after `t_ms`.
async fn after_time(app: &App, t_ms: i64) -> Result<u64> {
    let (mut lo, mut hi) = (first_segment(app).await?, app.lake.visible() + 1);
    while lo < hi {
        let mid = (lo + hi) / 2;
        match app.lake.cat.get::<Segment>(&seg_key(mid)).await? {
            Some(s) if (s.ts_ms as i64) < t_ms => lo = mid + 1,
            _ => hi = mid,
        }
    }
    Ok(lo)
}

struct FetchReq {
    max_wait: Duration,
    max_bytes: usize,
    topics: Vec<(String, Vec<(i32, u64, usize)>)>, // topic -> (partition, offset, max bytes)
}

impl FetchReq {
    fn read(ver: i16, r: &mut Rd) -> Result<FetchReq> {
        r.i32()?; // replica
        let max_wait = Duration::from_millis(r.i32()?.clamp(0, 30_000) as u64);
        r.i32()?; // min bytes: any data answers at once
        let max_bytes = r.i32()?.max(1) as usize;
        r.i8()?; // isolation level
        if ver >= 7 {
            r.i32()?; // fetch session: none (every fetch is a full one)
            r.i32()?;
        }
        let mut topics = vec![];
        for _ in 0..r.len()? {
            let name = r.str()?;
            let mut parts = vec![];
            for _ in 0..r.len()? {
                let index = r.i32()?;
                if ver >= 9 {
                    r.i32()?; // leader epoch
                }
                let offset = r.i64()?.max(0) as u64;
                if ver >= 5 {
                    r.i64()?; // log start offset
                }
                parts.push((index, offset, r.i32()?.max(1) as usize));
            }
            topics.push((name, parts));
        }
        Ok(FetchReq { max_wait, max_bytes, topics })
    }
}

/// One topic's fetch from `offset` on, waiting up to `wait`, as a client's Fetch v4 asks it (a test's, beside the node:
/// `node::tests`).
#[cfg(test)]
pub(crate) async fn fetch_one(app: &App, who: &crate::auth::Principal, topic: &str, offset: u64, wait: Duration) -> Result<Vec<u8>> {
    fetch_held(app, who, topic, offset, wait, Default::default()).await
}

/// `fetch_one`, keeping the steps it took in `took` as a connection keeps its last fetch's (a test's: to hold them).
#[cfg(test)]
pub(crate) async fn fetch_held(app: &App, who: &crate::auth::Principal, topic: &str, offset: u64, wait: Duration, took: Arc<std::sync::Mutex<Vec<crate::follow::Held>>>) -> Result<Vec<u8>> {
    fetch(app, 4, FetchReq { max_wait: wait, max_bytes: 1 << 20, topics: vec![(topic.to_string(), vec![(0, offset, 1 << 20)])] }, who, took).await
}

/// Records from each asked offset on, one batch per log segment. With nothing new yet, it waits
/// up to the client's max wait for the next commit, or until a commit moves the lake's rights or its credential ends
/// (`rights::moved_or_ended`): answered then with what it has, nothing, its next request signs in again (`conn`), so
/// rows written after a REVOKE never reach its long poll.
async fn fetch(app: &App, ver: i16, req: FetchReq, who: &crate::auth::Principal, took: Arc<std::sync::Mutex<Vec<crate::follow::Held>>>) -> Result<Vec<u8>> {
    let (mut hwm, mut moved) = (app.lake.hwm.subscribe(), app.lake.cat.rights_changed());
    if who.stale(&app.lake) {
        moved.mark_changed(); // (moved since its request was let in, `conn`'s `again`: answered with nothing)
    }
    let deadline = tokio::time::Instant::now() + req.max_wait;
    let mut held = vec![]; // (the steps this pass read through `visible`, kept by `took`)
    let answers = loop {
        hwm.borrow_and_update();
        held.clear(); // (an earlier pass's are keyed by an older `visible`)
        let moved_now = moved.has_changed().unwrap_or(true); // (moved since it was let in: no rows read, answered now)
        let (visible, first) = (app.lake.visible(), oldest(app).await?);
        let (mut answers, mut budget, mut any) = (vec![], req.max_bytes, false);
        for (name, parts) in &req.topics {
            let meta = app.lake.cat.meta(&table_key(name)).await?;
            let mut out = vec![];
            for &(index, offset, limit) in parts {
                // An offset before the oldest segment still kept reads from that one: its rows went
                // with retention, as Kafka's would. ("Out of range" made librdkafka retry an
                // earliest offset it had cached from before those segments expired, in a loop.)
                let (offset, end) = (offset.max(crate::log::ord(first, 0)), crate::log::ord(visible + 1, 0));
                let (error, records) = match &meta {
                    Some(_) if !who.scope.knows(&crate::auth::catalog_name(name)) => (UNKNOWN_TOPIC, vec![]), // (as one that isn't there: `metadata`)
                    Some(m) if no_topic(app, name, m).await? => (INVALID_TOPIC, vec![]),
                    Some(_) if crate::rights::may(who, crate::rights::Action::SelectAll, crate::rights::Object::Table(name)).is_err() => (TOPIC_AUTHORIZATION_FAILED, vec![]),
                    Some(_) if index == 0 && offset <= end && moved_now => (0, vec![]),
                    Some(meta) if index == 0 && offset <= end => (0, step(app, name, meta, offset, visible, limit.min(budget), &mut held).await?),
                    Some(_) if index == 0 => (OFFSET_OUT_OF_RANGE, vec![]),
                    _ => (UNKNOWN_TOPIC, vec![]),
                };
                budget = budget.saturating_sub(records.len());
                any |= !records.is_empty();
                out.push((index, error, end, records));
            }
            answers.push((name.clone(), out));
        }
        if any || moved_now {
            break answers;
        }
        tokio::select! {
            biased; // (the rights first: a revoke and a new row at once answer nothing)
            _ = crate::rights::moved_or_ended(&mut moved, who) => break answers,
            more = tokio::time::timeout_at(deadline, hwm.changed()) => if more.is_err() { break answers },
        }
    };
    *took.lock().unwrap_or_else(|e| e.into_inner()) = held;
    let mut w = vec![];
    w.put_i32(0); // throttle
    if ver >= 7 {
        w.put_i16(0);
        w.put_i32(0); // session: none
    }
    w.put_i32(answers.len() as i32);
    for (name, parts) in answers {
        put_str(&mut w, &name);
        w.put_i32(parts.len() as i32);
        for (index, error, end, records) in parts {
            w.put_i32(index);
            w.put_i16(error);
            w.put_i64(end as i64); // high watermark
            w.put_i64(end as i64); // last stable offset
            if ver >= 5 {
                w.put_i64(0); // log start offset
            }
            w.put_i32(-1); // aborted transactions: none
            if ver >= 11 {
                w.put_i32(-1); // preferred read replica
            }
            w.put_i32(records.len() as i32);
            w.extend(records);
        }
    }
    Ok(w)
}

fn fetch_error(ver: i16, e: &anyhow::Error) -> Vec<u8> {
    eprintln!("kafka fetch: {e:#}");
    let mut w = vec![];
    w.put_i32(0);
    if ver >= 7 {
        w.put_i16(-1); // UNKNOWN_SERVER_ERROR
        w.put_i32(0);
    }
    w.put_i32(0);
    w
}

/// What `read` made: the record batches, and whether they hold every row of the table from the offset up to and with
/// `visible` (none skipped for the limit, none left for a piece).
struct Read {
    batches: Vec<u8>,
    through: bool,
}

/// Record batches of `table` from `offset` on, up to about `limit` bytes (at least one batch).
async fn read(app: &App, table: &str, meta: &TableMeta, offset: u64, visible: u64, limit: usize) -> Result<Read> {
    // (from a few segments back: a big one's rows run on past its number, `log::span`)
    let offset = offset.max(crate::log::ord(meta.begins() + 1, 0)); // (the log before it was made is another table's)
    let (mut out, mut at, mut limited) = (vec![], (offset >> crate::log::ORD_BITS).saturating_sub(64), false);
    let s = meta.schema()?;
    'fetch: while out.is_empty() && at <= visible {
        let upto = visible.min(at + 4095); // (segments without this table are skipped, 4,096 at a time)
        for (key, seg) in app.lake.cat.segments(&seg_key(at), &seg_key(upto + 1)).await? {
            let n: u64 = key[2..].parse()?;
            let held = seg.rows_of(table);
            if crate::log::ord(n, held) <= offset {
                continue; // (none of its rows at the offset or after)
            }
            if out.len() >= limit {
                limited = true; // (its rows are left for the next fetch)
                continue;
            }
            let start = offset.saturating_sub(crate::log::ord(n, 0)).min(held);
            let logged: u64 = seg.parts.get(table).map_or(0, |p| p.iter().map(|x| x.2).sum());
            let mut rows = vec![];
            if start < logged {
                let all = app.lake.segment_rows(n, &seg, table).await?;
                let all = concat_batches(&s, &all.iter().map(|b| crate::query::conform(b, &s)).collect::<Result<Vec<_>>>()?)?;
                rows.push(all.slice(start as usize, all.num_rows() - start as usize));
            }
            // A file commit's rows, a piece at a time: the next fetch reads on from where this stops.
            let (from, piece) = (start.saturating_sub(logged), (limit as u64 / 64).clamp(1_000, 1_000_000));
            let partial = held - logged > from + piece;
            if held > logged {
                rows.extend(crate::query::filed_rows(&app.lake, &seg, table, false, from, piece).await?.iter().map(|b| crate::query::conform(b, &s)).collect::<Result<Vec<_>>>()?);
            }
            let rows = concat_batches(&s, &rows)?;
            if rows.num_rows() > 0 {
                out.extend(encode_batch(crate::log::ord(n, start) as i64, seg.ts_ms as i64, &records(meta, &meta.to_logical(&rows)?)?)); // (SQL's names: ADR-022)
            }
            if partial {
                break 'fetch; // (never past rows not sent: a consumer goes on from the last it got)
            }
        }
        at = upto + 1;
    }
    Ok(Read { batches: out, through: at > visible && !limited })
}

/// Each fetch step consumers at one offset ask for, read and encoded once for all of them (`follow::Shared`, as
/// /watch's `Watched`), while one holds it.
#[derive(Default)]
pub struct Fetched(crate::follow::Shared<Arc<Read>>, #[cfg(test)] pub(crate) std::sync::atomic::AtomicUsize);

impl crate::lake_state::LakeState for Fetched {
    const NAME: &'static str = "kafka_fetched";
    const ABOUT: &'static str = "each fetch step its consumers are taking, its record batches read and encoded once for all of them, while one holds it";
    fn make() -> Self {
        Fetched::default()
    }
    fn cache(self: Arc<Self>) -> Option<Arc<dyn crate::ledger::Charged>> {
        Some(self)
    }
}

impl crate::ledger::Charged for Fetched {
    fn held(&self) -> usize {
        self.0.held()
    }
}

/// The fetch step's size every client asks for by default (librdkafka's, Java's and kafka-python's
/// `max.partition.fetch.bytes`): only a fetch asking for this shares its read.
const STEP: usize = 1 << 20;

/// `read`, made once for every consumer at this offset asking with the default limit (`Fetched`); any other limit
/// reads alone, as before. A step read through `visible` is kept in `held` (the connection holds it until its next
/// fetch, so a consumer polled late after the same commit finds it); one that stopped short is let go at once (it
/// may be a megabyte, and the consumer behind moves on from it).
async fn step(app: &App, table: &str, meta: &TableMeta, offset: u64, visible: u64, limit: usize, held: &mut Vec<crate::follow::Held>) -> Result<Vec<u8>> {
    if limit != STEP {
        return Ok(read(app, table, meta, offset, visible, limit).await?.batches);
    }
    let at = offset.max(crate::log::ord(meta.begins() + 1, 0)); // (a table made again under its name never shares with the old one)
    let fetched = app.lake.state::<Fetched>()?;
    // (a step is the table's whole rows, so it is the same for every consumer let read the topic: each is checked, `SelectAll`,
    // before it asks; an ALTER at the same `visible` may serve a step made before it, as /watch's steps are: server.rs's `watch`)
    let (r, h) = fetched.0.once(&app.lake, table, (at, visible, crate::follow::Kind::Rows), |r| r.batches.len(), || async {
        #[cfg(test)]
        fetched.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        read(app, table, meta, at, visible, STEP).await.map(Arc::new)
    }).await?;
    if r.through {
        held.push(h);
    }
    Ok(r.batches.clone())
}

/// Rows (under SQL's names) as (key, value): the value a JSON row of the table's columns in SQL's order, as `SELECT *`
/// lists them (null for a delete), the key the key columns. `meta` is the entry as stored: no copy of it per segment.
fn records(meta: &TableMeta, rows: &RecordBatch) -> Result<Vec<(Option<Vec<u8>>, Option<Vec<u8>>)>> {
    let lines = crate::answer::json_each;
    let pick = |cols: &[&str]| -> Result<RecordBatch> { Ok(rows.project(&cols.iter().map(|c| rows.schema().index_of(c)).collect::<Result<Vec<_>, _>>()?)?) };
    let shown = meta.sql_names(); // (SQL's order, as `SELECT *` lists them)
    let values = lines(&pick(&shown.iter().map(String::as_str).collect::<Vec<_>>())?)?;
    let keys = match meta.key.is_empty() {
        true => vec![None; rows.num_rows()],
        false => lines(&pick(&meta.sql_key().iter().map(String::as_str).collect::<Vec<_>>())?)?.into_iter().map(Some).collect(),
    };
    let deleted = rows.column_by_name("_deleted").map(|c| c.as_boolean().clone()).unwrap_or_else(|| BooleanArray::from(vec![false; rows.num_rows()]));
    Ok(keys.into_iter().zip(values).enumerate().map(|(i, (k, v))| (k, (!deleted.value(i) || deleted.is_null(i)).then_some(v))).collect())
}

/// A record batch (v2, uncompressed) of consecutive offsets from `base`.
fn encode_batch(base: i64, ts: i64, recs: &[(Option<Vec<u8>>, Option<Vec<u8>>)]) -> Vec<u8> {
    let mut body = vec![];
    for (i, (key, value)) in recs.iter().enumerate() {
        let mut rec = vec![0u8]; // attributes
        put_varint(&mut rec, 0); // timestamp delta
        put_varint(&mut rec, i as i64); // offset delta
        for field in [key, value] {
            put_varint(&mut rec, field.as_ref().map_or(-1, |f| f.len() as i64));
            rec.extend(field.iter().flatten());
        }
        put_varint(&mut rec, 0); // headers
        put_varint(&mut body, rec.len() as i64);
        body.extend(rec);
    }
    let mut tail = vec![]; // from attributes on: what the CRC covers
    tail.put_i16(0);
    tail.put_i32(recs.len() as i32 - 1);
    tail.put_i64(ts);
    tail.put_i64(ts);
    tail.put_i64(-1); // producer id
    tail.put_i16(-1);
    tail.put_i32(-1);
    tail.put_i32(recs.len() as i32);
    tail.extend(body);
    let mut b = vec![];
    b.put_i64(base);
    b.put_i32(tail.len() as i32 + 9); // partition leader epoch, magic, crc
    b.put_i32(0);
    b.put_i8(2);
    b.put_u32(crc32c(&tail));
    b.extend(tail);
    b
}

fn now_ms() -> i64 { crate::clock::wall_ms() as i64 }

// ---------------------------------------------------------------- consumer groups
//
// The leader coordinates every group, in memory: members join, the group's leader member assigns
// the partitions, members heartbeat; a member that joins, leaves or goes silent starts a new
// generation. Committed offsets are kept as a producer's progress in the catalog
// (`kafka-group:{group}:{topic}` = offset + 1), written through the log like any append, so they
// survive a change of leader (members then just join again).

/// What a lake keeps for its Kafka door (invariant 301): the consumer groups its leader coordinates, this node's broker
/// (for `/cluster/kafka`), the other live nodes' (`brokers`), and the leader's (`find_coordinator`).
#[derive(Default)]
pub struct Brokers {
    groups: std::sync::Mutex<HashMap<String, Group>>,
    me: std::sync::OnceLock<Value>,
    peers: std::sync::Mutex<HashMap<String, Value>>, // (by node address)
    coordinator: std::sync::OnceLock<(i32, String, i32)>,
    oldest: std::sync::Mutex<Option<(Instant, u64)>>, // (`oldest`: the oldest segment kept, as found, and when)
}

impl crate::lake_state::LakeState for Brokers {
    const NAME: &'static str = "kafka";
    const ABOUT: &'static str = "its Kafka door's consumer groups, and this node's broker, the other live nodes' and the leader's";
    fn make() -> Self {
        Brokers::default()
    }
}

const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;
const ILLEGAL_GENERATION: i16 = 22;
const UNKNOWN_MEMBER_ID: i16 = 25;
const REBALANCE_IN_PROGRESS: i16 = 27;

/// This node as a Kafka broker (the leader's is where followers send group requests): `null` without `--kafka`.
pub fn me(lake: &crate::store::Lake) -> Value { lake.state::<Brokers>().ok().and_then(|b| b.me.get().cloned()).unwrap_or(Value::Null) }

#[derive(Default)]
struct Group {
    generation: i32,
    protocol: String,
    leader: String,
    members: std::collections::BTreeMap<String, Member>,
    round: u64,       // counts rebalances (a rebalance's timer ends with it)
    joining: bool,    // a rebalance is waiting for members to join
    synced: bool,     // this generation's assignments are in
    joins: Vec<(String, tokio::sync::oneshot::Sender<Joined>)>,
    syncs: Vec<(String, tokio::sync::oneshot::Sender<Bytes>)>,
}

struct Member {
    protocols: Vec<(String, Bytes)>,
    session: Duration,
    seen: crate::clock::Instant,
    joined: bool,
    assignment: Bytes,
}

#[derive(Clone, Default)]
struct Joined {
    error: i16,
    generation: i32,
    protocol: String,
    leader: String,
    member: String,
    members: Vec<(String, Bytes)>, // for the group's leader member only
}

impl Group {
    /// Start a rebalance: everyone must join again (they learn it from their heartbeats). Its watch, until every member
    /// has joined or `timeout` passes, is the node's own (`tasks`): it reads no table.
    fn rebalance(&mut self, kept: &Arc<Brokers>, group: &str, timeout: Duration, tasks: &crate::spawns::Tasks) {
        if self.joining {
            return;
        }
        (self.joining, self.synced, self.round) = (true, false, self.round + 1);
        self.members.values_mut().for_each(|m| m.joined = false);
        let (kept, group, round, start) = (kept.clone(), group.to_string(), self.round, crate::clock::Instant::now());
        tasks.spawn_node(crate::spawns::Vital::Own, async move {
            loop {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let mut groups = kept.groups.lock().unwrap();
                let Some(g) = groups.get_mut(&group).filter(|g| g.round == round && g.joining) else { return };
                g.members.retain(|_, m| m.joined || m.seen.elapsed() < m.session); // (silent ones drop out)
                g.complete(start.elapsed() > timeout);
            }
        });
    }

    /// End the rebalance once every member has joined (or `force`: without those who haven't).
    fn complete(&mut self, force: bool) {
        if !self.joining || !(force || self.members.values().all(|m| m.joined)) {
            return;
        }
        self.members.retain(|_, m| m.joined);
        self.joining = false;
        let Some(first) = self.members.keys().next().cloned() else { return };
        if !self.members.contains_key(&self.leader) {
            self.leader = first;
        }
        self.generation += 1;
        let common = |p: &String| self.members.values().all(|m| m.protocols.iter().any(|(q, _)| q == p));
        self.protocol = self.members[&self.leader].protocols.iter().map(|(p, _)| p.clone()).find(common).unwrap_or_default();
        let all: Vec<(String, Bytes)> = self.members.iter().map(|(id, m)| (id.clone(), m.protocols.iter().find(|(p, _)| *p == self.protocol).map(|(_, b)| b.clone()).unwrap_or_default())).collect();
        for (member, tx) in self.joins.drain(..) {
            let members = if member == self.leader { all.clone() } else { vec![] };
            let _ = tx.send(Joined { error: 0, generation: self.generation, protocol: self.protocol.clone(), leader: self.leader.clone(), member, members });
        }
    }

    /// Drop members silent past their session timeout; someone leaving means a new generation.
    fn expire(&mut self, kept: &Arc<Brokers>, group: &str, tasks: &crate::spawns::Tasks) {
        let before = self.members.len();
        self.members.retain(|_, m| m.seen.elapsed() < m.session);
        if self.members.len() < before && !self.members.is_empty() {
            self.rebalance(kept, group, Duration::from_secs(30), tasks);
        }
    }

    /// Is `member` in this generation? (A Kafka error code if not.)
    fn check(&self, member: &str, generation: i32) -> i16 {
        match self.members.get(member) {
            None => UNKNOWN_MEMBER_ID,
            Some(_) if generation != self.generation => ILLEGAL_GENERATION,
            Some(_) if self.joining => REBALANCE_IN_PROGRESS,
            Some(_) => 0,
        }
    }
}

/// The coordinator: this node if it leads, else the leader's Kafka address (asked once).
async fn find_coordinator(app: &App, me: &Broker, ver: i16, r: &mut Rd) -> Result<Vec<u8>> {
    r.str()?; // group
    let transactions = ver >= 1 && r.i8()? == 1;
    let coordinator = match app.seq.is_some() {
        true => Some((me.id, me.host.clone(), me.port)),
        false => match app.lake.state::<Brokers>()?.coordinator.get().cloned() {
            Some(c) => Some(c),
            None => {
                let found = leader_broker(app).await.ok();
                if let Some(c) = &found {
                    let _ = app.lake.state::<Brokers>()?.coordinator.set(c.clone());
                }
                found
            }
        },
    };
    let mut w = vec![];
    if ver >= 1 {
        w.put_i32(0);
    }
    let (id, host, port) = coordinator.clone().filter(|_| !transactions).unwrap_or((-1, String::new(), -1));
    w.put_i16(if id < 0 { COORDINATOR_NOT_AVAILABLE } else { 0 });
    if ver >= 1 {
        put_nstr(&mut w, None);
    }
    w.put_i32(id);
    put_str(&mut w, &host);
    w.put_i32(port);
    Ok(w)
}

/// Every live node's broker, this node's too, by id: the same list from every node. A client
/// drops each broker a Metadata reply leaves out, and what it had in flight there with it
/// (librdkafka destroys the handle): listed alone, a follower that carried a group's metadata
/// request left the group waiting for an answer that never came, and it never joined. Each
/// node's broker is asked of it once (`/cluster/kafka`, `null` for a node without `--kafka`)
/// and forgotten when it leaves the live members.
async fn brokers(app: &App, me: &Broker) -> Result<Vec<(i32, String, i32)>> {
    let kept = app.lake.state::<Brokers>()?;
    let nodes = app.members.nodes();
    let known = {
        let mut peers = kept.peers.lock().unwrap();
        peers.retain(|node, _| nodes.contains(node));
        peers.clone()
    };
    let asked = nodes.iter().filter(|n| **n != app.members.me() && !known.contains_key(*n)).map(|n| async move {
        let answer = crate::calls::call(&app.lake.node, n, crate::calls::Call::get("/cluster/kafka").timeout(Duration::from_millis(500))).await;
        (n.clone(), match answer.and_then(crate::calls::Reply::checked) {
            Ok(r) => r.json::<Value>().await.ok(),
            Err(_) => None, // (not cached: asked again next time)
        })
    });
    let found = futures::future::join_all(asked).await;
    let mut peers = kept.peers.lock().unwrap();
    peers.extend(found.into_iter().filter_map(|(node, b)| Some((node, b?))));
    let mut all = vec![(me.id, me.host.clone(), me.port)];
    for b in peers.values() {
        if let (Some(id), Some(host), Some(port)) = (b["id"].as_i64(), b["host"].as_str(), b["port"].as_i64()) {
            if id as i32 != me.id {
                all.push((id as i32, host.into(), port as i32));
            }
        }
    }
    all.sort();
    Ok(all)
}

async fn leader_broker(app: &App) -> Result<(i32, String, i32)> {
    let b: Value = crate::calls::lead(&app.lake.node, &app.members.leader().addr, crate::calls::Call::get("/cluster/kafka")).await?.checked()?.json().await?;
    Ok((b["id"].as_i64().ok_or_else(|| anyhow!("the leader doesn't speak Kafka"))? as i32, b["host"].as_str().unwrap_or_default().into(), b["port"].as_i64().unwrap_or(-1) as i32))
}

async fn join_group(app: &App, ver: i16, r: &mut Rd) -> Result<BoxFuture<'static, Vec<u8>>> {
    let (group, session) = (r.str()?, Duration::from_millis(r.i32()?.max(1000) as u64));
    let rebalance = if ver >= 1 { Duration::from_millis(r.i32()?.max(1000) as u64) } else { session };
    let member = r.str()?;
    if ver >= 5 {
        r.nstr()?; // group instance id (static membership: treated as dynamic)
    }
    r.str()?; // protocol type
    let protocols = (0..r.len()?).map(|_| Ok((r.str()?, r.nbytes()?.unwrap_or_default()))).collect::<Result<Vec<_>>>()?;
    let answer = move |j: Joined| {
        let mut w = vec![];
        if ver >= 2 {
            w.put_i32(0);
        }
        w.put_i16(j.error);
        w.put_i32(j.generation);
        put_str(&mut w, &j.protocol);
        put_str(&mut w, &j.leader);
        put_str(&mut w, &j.member);
        w.put_i32(j.members.len() as i32);
        for (id, meta) in &j.members {
            put_str(&mut w, id);
            if ver >= 5 {
                put_nstr(&mut w, None);
            }
            w.put_i32(meta.len() as i32);
            w.extend(meta.iter());
        }
        w
    };
    if app.seq.is_none() {
        return Ok(async move { answer(Joined { error: NOT_COORDINATOR, ..Default::default() }) }.boxed());
    }
    let kept = app.lake.state::<Brokers>()?;
    let rx = {
        let mut groups = kept.groups.lock().unwrap();
        let g = groups.entry(group.clone()).or_default();
        g.expire(&kept, &group, &app.lake.node.tasks);
        if !member.is_empty() && !g.members.contains_key(&member) {
            return Ok(async move { answer(Joined { error: UNKNOWN_MEMBER_ID, member, ..Default::default() }) }.boxed());
        }
        let id = if member.is_empty() { format!("pondra-{}", uuid::Uuid::new_v4()) } else { member };
        let m = g.members.entry(id.clone()).or_insert(Member { protocols: vec![], session, seen: crate::clock::Instant::now(), joined: false, assignment: Bytes::new() });
        (m.protocols, m.session, m.seen) = (protocols, session, crate::clock::Instant::now());
        g.rebalance(&kept, &group, rebalance, &app.lake.node.tasks);
        g.members.get_mut(&id).expect("just added").joined = true;
        let (tx, rx) = tokio::sync::oneshot::channel();
        g.joins.push((id, tx));
        g.complete(false);
        rx
    };
    Ok(async move { answer(rx.await.unwrap_or(Joined { error: REBALANCE_IN_PROGRESS, ..Default::default() })) }.boxed())
}

async fn sync_group(app: &App, ver: i16, r: &mut Rd) -> Result<BoxFuture<'static, Vec<u8>>> {
    let (group, generation, member) = (r.str()?, r.i32()?, r.str()?);
    if ver >= 3 {
        r.nstr()?;
    }
    let assignments = (0..r.len()?).map(|_| Ok((r.str()?, r.nbytes()?.unwrap_or_default()))).collect::<Result<Vec<_>>>()?;
    let answer = move |error: i16, assignment: Bytes| {
        let mut w = vec![];
        if ver >= 1 {
            w.put_i32(0);
        }
        w.put_i16(error);
        w.put_i32(assignment.len() as i32);
        w.extend(assignment.iter());
        w
    };
    if app.seq.is_none() {
        return Ok(async move { answer(NOT_COORDINATOR, Bytes::new()) }.boxed());
    }
    let kept = app.lake.state::<Brokers>()?;
    let mut groups = kept.groups.lock().unwrap();
    let g = groups.entry(group).or_default();
    let error = g.check(&member, generation);
    if error != 0 {
        return Ok(async move { answer(error, Bytes::new()) }.boxed());
    }
    g.members.get_mut(&member).expect("checked").seen = crate::clock::Instant::now();
    if member == g.leader {
        for (id, a) in assignments {
            if let Some(m) = g.members.get_mut(&id) {
                m.assignment = a;
            }
        }
        g.synced = true;
        for (id, tx) in g.syncs.drain(..) {
            let _ = tx.send(g.members.get(&id).map(|m| m.assignment.clone()).unwrap_or_default());
        }
    }
    if g.synced {
        let a = g.members[&member].assignment.clone();
        return Ok(async move { answer(0, a) }.boxed());
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    g.syncs.push((member, tx));
    Ok(async move {
        match rx.await {
            Ok(a) => answer(0, a),
            Err(_) => answer(REBALANCE_IN_PROGRESS, Bytes::new()),
        }
    }
    .boxed())
}

fn heartbeat(app: &App, ver: i16, r: &mut Rd) -> Result<Vec<u8>> {
    let (group, generation, member) = (r.str()?, r.i32()?, r.str()?);
    let error = match app.seq.is_some() {
        false => NOT_COORDINATOR,
        true => {
            let kept = app.lake.state::<Brokers>()?;
            let mut groups = kept.groups.lock().unwrap();
            let g = groups.entry(group.clone()).or_default();
            g.expire(&kept, &group, &app.lake.node.tasks);
            if let Some(m) = g.members.get_mut(&member) {
                m.seen = crate::clock::Instant::now();
            }
            g.check(&member, generation)
        }
    };
    let mut w = vec![];
    if ver >= 1 {
        w.put_i32(0);
    }
    w.put_i16(error);
    Ok(w)
}

fn leave_group(app: &App, ver: i16, r: &mut Rd) -> Result<Vec<u8>> {
    let group = r.str()?;
    let leaving: Vec<String> = match ver >= 3 {
        true => (0..r.len()?).map(|_| {
            let id = r.str()?;
            r.nstr()?;
            Ok(id)
        }).collect::<Result<_>>()?,
        false => vec![r.str()?],
    };
    if app.seq.is_some() {
        let kept = app.lake.state::<Brokers>()?;
        let mut groups = kept.groups.lock().unwrap();
        let g = groups.entry(group.clone()).or_default();
        let before = g.members.len();
        g.members.retain(|id, _| !leaving.contains(id));
        if g.members.len() < before && !g.members.is_empty() {
            g.rebalance(&kept, &group, Duration::from_secs(30), &app.lake.node.tasks);
        }
    }
    let mut w = vec![];
    if ver >= 1 {
        w.put_i32(0);
    }
    w.put_i16(if app.seq.is_some() { 0 } else { NOT_COORDINATOR });
    if ver >= 3 {
        w.put_i32(leaving.len() as i32);
        for id in &leaving {
            put_str(&mut w, id);
            put_nstr(&mut w, None);
            w.put_i16(0);
        }
    }
    Ok(w)
}

fn offsets_key(group: &str, topic: &str) -> String { format!("kafka-group:{group}:{topic}") }

/// The consumer groups as readers of the log (`pins`): a group behind keeps the segments with its topic's records it
/// hasn't read, up to `PONDRA_KAFKA_GROUP_DAYS` old, so a consumer that stops and comes back reads every record it
/// missed. Older ones go with retention, as Kafka's would (`fetch` then starts at the oldest segment kept).
pub fn readers() -> crate::pins::Pin {
    crate::pins::Pin { name: "consumer groups", held: |_| Box::pin(async { Ok(None) }), lapse: None, sweep: None, floor: Some(|l, f| Box::pin(groups_floor(l, f))) }
}

async fn groups_floor(lake: &crate::store::Lake, mut floor: u64) -> Result<u64> {
    let days: u64 = crate::env::value("PONDRA_KAFKA_GROUP_DAYS");
    let since = crate::log::now_ms().saturating_sub(days.saturating_mul(86_400_000));
    let from = crate::store::producer_key("kafka-group:"); // (every group's marks: `offsets_key`)
    for (key, next) in lake.cat.scan::<u64>(&from, &crate::store::producer_key("kafka-group;")).await? {
        let Some((_, topic)) = key[from.len()..].rsplit_once(':') else { continue };
        // (the mark is the committed offset, the next record's, plus one: its segment and what follows are unread)
        let done = (next.saturating_sub(1) >> crate::log::ORD_BITS).saturating_sub(1);
        if done >= floor {
            continue;
        }
        let segments = lake.cat.segments(&seg_key(done + 1), &seg_key(floor + 1)).await?;
        if let Some((k, _)) = segments.iter().find(|(_, s)| s.ts_ms >= since && s.rows_of(topic) > 0) {
            floor = floor.min(k[2..].parse::<u64>()?.saturating_sub(1));
        }
    }
    Ok(floor)
}

/// Committed offsets become a producer's progress: an empty append that only moves its seq
/// (so a commit never moves an offset back).
async fn offset_commit(app: &App, ver: i16, r: &mut Rd) -> Result<Vec<u8>> {
    let (group, generation, member) = (r.str()?, r.i32()?, r.str()?);
    if ver >= 7 {
        r.nstr()?;
    }
    if (2..=4).contains(&ver) {
        r.i64()?; // retention
    }
    let error = match (app.seq.is_some(), generation) {
        (false, _) => NOT_COORDINATOR,
        (true, g) if g < 0 => 0, // a consumer outside any generation (it assigns partitions itself)
        (true, g) => app.lake.state::<Brokers>()?.groups.lock().unwrap().get(&group).map_or(UNKNOWN_MEMBER_ID, |grp| grp.check(&member, g)),
    };
    let mut w = vec![];
    if ver >= 3 {
        w.put_i32(0);
    }
    let topics = r.len()?;
    w.put_i32(topics as i32);
    for _ in 0..topics {
        let name = r.str()?;
        let meta = app.lake.cat.meta(&table_key(&name)).await?;
        put_str(&mut w, &name);
        let parts = r.len()?;
        w.put_i32(parts as i32);
        for _ in 0..parts {
            let (index, offset) = (r.i32()?, r.i64()?);
            if ver >= 6 {
                r.i32()?;
            }
            r.nstr()?; // metadata
            let code = match (&meta, error) {
                (_, e) if e != 0 => e,
                (Some(meta), _) if no_topic(app, &name, meta).await? => INVALID_TOPIC, // (no topic: `metadata`)
                (Some(meta), _) if index == 0 && offset >= 0 => {
                    let src = Src { producer: offsets_key(&group, &name), seq: offset as u64 + 1, prev: None, door: false, for_table: None, by: None, keys: None };
                    match app.log()?.append(name.clone(), src, RecordBatch::new_empty(schema(&meta.logical_columns())?)).await {
                        Ok(_) => 0,
                        Err(e) => {
                            eprintln!("kafka offset commit: {e:#}");
                            -1
                        }
                    }
                }
                _ => UNKNOWN_TOPIC,
            };
            w.put_i32(index);
            w.put_i16(code);
        }
    }
    Ok(w)
}

async fn offset_fetch(app: &App, ver: i16, r: &mut Rd) -> Result<Vec<u8>> {
    let group = r.str()?;
    let asked: Option<Vec<(String, Vec<i32>)>> = match r.i32()? {
        -1 => None,
        n => Some((0..n).map(|_| Ok((r.str()?, (0..r.len()?).map(|_| r.i32()).collect::<Result<Vec<_>>>()?))).collect::<Result<_>>()?),
    };
    let prefix = format!("p/{}", offsets_key(&group, ""));
    let topics = match asked {
        Some(t) => t,
        None => app.lake.cat.scan::<u64>(&prefix, &format!("{prefix}\u{10ffff}")).await?.into_iter().map(|(k, _)| (k[prefix.len()..].to_string(), vec![0])).collect(),
    };
    let coordinator = app.seq.is_some();
    let mut w = vec![];
    if ver >= 3 {
        w.put_i32(0);
    }
    w.put_i32(topics.len() as i32);
    for (name, parts) in topics {
        let committed: Option<u64> = app.lake.cat.get(&crate::store::producer_key(&offsets_key(&group, &name))).await?;
        put_str(&mut w, &name);
        w.put_i32(parts.len() as i32);
        for index in parts {
            w.put_i32(index);
            w.put_i64(committed.filter(|_| index == 0).map_or(-1, |s| s as i64 - 1));
            if ver >= 5 {
                w.put_i32(-1);
            }
            put_nstr(&mut w, Some(""));
            w.put_i16(if coordinator { 0 } else { NOT_COORDINATOR });
        }
    }
    if ver >= 2 {
        w.put_i16(if coordinator { 0 } else { NOT_COORDINATOR });
    }
    Ok(w)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A batch whose answer was lost is in doubt until a leader takes it or refuses it: one that can't be reached says nothing.
    #[test]
    fn a_batch_is_in_doubt_until_a_leader_answers() {
        let err = |lost| Err(anyhow::Error::from(crate::log::Refusal { why: "no answer".into(), lost }));
        let (unreached, answer_lost, refused) = (err(false), err(true), Err(crate::codes::coded("23514", "violates check constraint \"c\"")));
        let mut lost = false;
        assert!(!in_doubt(&mut lost, &unreached), "never sent, it isn't in");
        assert!(in_doubt(&mut lost, &answer_lost));
        assert!(in_doubt(&mut lost, &unreached), "it may be in from the try before");
        assert!(!in_doubt(&mut lost, &refused), "a leader that refuses it says it isn't in");
        assert!(!in_doubt(&mut lost, &Ok(Ack::default())));
    }

    /// A record's value lists a table's columns in SQL's order, under SQL's names, as `SELECT *` does: a renamed key
    /// column named as SQL names it, a dropped column and the delete markers left out, a moved column where it was put.
    #[test]
    fn a_records_value_is_the_row_in_sqls_order() -> Result<()> {
        use datafusion::arrow::array::Int64Array;
        let cols = |n: &[&str]| n.iter().map(|c| (c.to_string(), if *c == "_deleted" { "Boolean" } else { "Int64" }.to_string())).collect::<Vec<_>>();
        let meta = { let mut entry = TableMeta::made(crate::store::Made { columns: cols(&["k", "a", "b", "gone", "_deleted"]), names: [("k".to_string(), "id".to_string())].into(), dropped: vec!["gone".into()], shown: vec!["b".into(), "k".into(), "a".into()], ..Default::default() }); entry.key = vec!["k".into()]; entry };
        let rows = meta.to_logical(&RecordBatch::try_new(
            schema(&cols(&["k", "a", "b", "gone", "_deleted"]))?,
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int64Array::from(vec![2])), Arc::new(Int64Array::from(vec![3])), Arc::new(Int64Array::from(vec![4])), Arc::new(BooleanArray::from(vec![false]))],
        )?)?;
        let got = records(&meta, &rows)?;
        let (key, value) = &got[0];
        assert_eq!(String::from_utf8(value.clone().expect("a live row"))?, r#"{"b":3,"id":1,"a":2}"#);
        assert_eq!(String::from_utf8(key.clone().expect("a keyed table's"))?, r#"{"id":1}"#);
        Ok(())
    }

    #[test]
    fn a_write_s_error_is_retried_only_when_it_may_pass() {
        // (a value its column can't hold was a timeout: the producer sent it again until its delivery timeout, 5 min)
        let cases = [
            ("22P02", INVALID_RECORD), ("22003", INVALID_RECORD), ("23502", INVALID_RECORD), ("23514", INVALID_RECORD),
            ("23505", INVALID_RECORD), ("0A000", INVALID_RECORD), ("42703", INVALID_RECORD), ("42P01", UNKNOWN_TOPIC),
            ("3F000", UNKNOWN_TOPIC), ("42501", TOPIC_AUTHORIZATION_FAILED), ("54000", MESSAGE_TOO_LARGE),
            ("40001", REQUEST_TIMED_OUT), ("53300", REQUEST_TIMED_OUT), ("53100", REQUEST_TIMED_OUT), ("57014", REQUEST_TIMED_OUT),
            ("58030", REQUEST_TIMED_OUT), ("08006", REQUEST_TIMED_OUT), ("55P03", REQUEST_TIMED_OUT), ("XX000", REQUEST_TIMED_OUT),
        ];
        for (code, want) in cases {
            let (got, offset, said) = failed(&crate::codes::coded(code, "why"));
            assert_eq!((code, got, offset), (code, want, -1));
            assert!(said.unwrap().contains("why"), "{code}");
        }
        // (the OS's or the bucket's error is retried, whatever its words would read as; a coded one keeps its code, 11-06 audit L5)
        let os = |kind, words: &str| anyhow::Error::from(std::io::Error::new(kind, words.to_string())).context("writing the log");
        assert_eq!(failed(&os(std::io::ErrorKind::ReadOnlyFilesystem, "Read-only file system (os error 30)")).0, REQUEST_TIMED_OUT);
        assert_eq!(failed(&os(std::io::ErrorKind::PermissionDenied, "Permission denied (os error 13)")).0, REQUEST_TIMED_OUT);
        let bucket = anyhow::Error::from(object_store::Error::NotFound { path: "t/1".into(), source: "gone".into() });
        assert_eq!(failed(&bucket).0, REQUEST_TIMED_OUT);
        let full = anyhow::Error::from(object_store::Error::Generic { store: "S3", source: "Permission denied".into() });
        assert_eq!(failed(&full).0, REQUEST_TIMED_OUT);
        // (and the bucket as DataFusion reads it, through object_store 0.13 and DataFusion's own error, 11-07 audit L7)
        let denied = || object_store_df::Error::PermissionDenied { path: "t/1".into(), source: "Permission denied".into() };
        assert_eq!(failed(&anyhow::Error::from(denied())).0, REQUEST_TIMED_OUT);
        assert_eq!(failed(&anyhow::Error::from(datafusion::error::DataFusionError::ObjectStore(Box::new(denied()))).context("a UNIQUE check")).0, REQUEST_TIMED_OUT);
        assert_eq!(failed(&anyhow::anyhow!("permission denied for table t")).0, TOPIC_AUTHORIZATION_FAILED);
        assert_eq!(failed(&crate::codes::coded("25006", "a backup database is read only")).0, INVALID_RECORD);
    }

    #[test]
    fn a_batch_decompresses_within_bounds() {
        // (2 MB of zeros packs to a few KB in every codec: past a 1 MB bound it is refused, within 4 MB it comes back)
        let zeros = vec![0u8; 2 << 20];
        let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        std::io::Write::write_all(&mut gz, &zeros).unwrap();
        let mut lz = lz4_flex::frame::FrameEncoder::new(vec![]);
        std::io::Write::write_all(&mut lz, &zeros).unwrap();
        let packed = [
            (1, gz.finish().unwrap()),
            (2, snap::raw::Encoder::new().compress_vec(&zeros).unwrap()),
            (3, lz.finish().unwrap()),
            (4, zstd::encode_all(&zeros[..], 3).unwrap()),
        ];
        for (codec, data) in packed {
            assert!(data.len() < 200 << 10, "codec {codec} packs zeros small");
            assert!(decompress(codec, &data, 1 << 20).is_err(), "codec {codec} refused past its bound");
            assert_eq!(decompress(codec, &data, 4 << 20).unwrap(), zeros, "codec {codec} within it");
        }
    }

    /// Every number a record sent reaches the table as it was sent, on the path that reads a record one by one too
    /// (an envelope, a tombstone in the batch): not through an f64, which keeps 15 significant digits for sure.
    #[test]
    fn numbers_keep_every_digit_they_were_sent_with() {
        use datafusion::arrow::array::Decimal128Array;
        use datafusion::arrow::datatypes::Field;
        let column = |name: &str| crate::rules::Column { name: name.into(), stored: name.into(), not_null: false, default: None, always: false, held: None, labels: None };
        let fields = vec![Field::new("id", DataType::Int64, true), Field::new("amount", DataType::Decimal128(38, 18), true), Field::new("big", DataType::Decimal128(38, 2), true),
                          Field::new("ms", DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None), true), Field::new("_deleted", DataType::Boolean, true),
                          // (a struct's field and an array's items: walked beside their text too)
                          Field::new("line", DataType::Struct(vec![Field::new("amount", DataType::Decimal128(38, 18), true)].into()), true),
                          Field::new("amounts", DataType::List(Arc::new(Field::new("item", DataType::Decimal128(38, 18), true))), true)];
        let schema = Arc::new(Schema::new(fields));
        let t = crate::rules::Table {
            schema: schema.clone(), typed: schema, columns: ["id", "amount", "big", "ms", "_deleted", "line", "amounts"].map(column).to_vec(), key: vec!["id".into()], key_name: String::new(), key_checked: true,
            unique: vec![], checks: vec![], expect: vec![], mapped: false, order: ["id", "amount", "big", "ms", "_deleted", "line", "amounts"].map(String::from).to_vec(), planned: Default::default(), planned_expect: Default::default(), links: vec![], filled: None, kept_for: None,
        };
        let rec = |key: Option<&str>, value: Option<&str>| Rec { key: key.map(|k| Bytes::from(k.to_string())), value: value.map(|v| Bytes::from(v.to_string())), ts: 0 };
        let decimal = r#"{"type": "bytes", "name": "org.apache.kafka.connect.data.Decimal", "parameters": {"scale": "18"}, "field": "amount"}"#;
        let ms = r#"{"type": "int64", "name": "io.debezium.time.Timestamp", "field": "ms"}"#;
        let recs = [
            // Kafka Connect's JSON, `decimal.format=NUMERIC`: the Decimal as a JSON number, beside a time in milliseconds.
            rec(None, Some(&format!(r#"{{"schema": {{"type": "struct", "fields": [{decimal}, {ms}]}}, "payload": {{"id": 1, "amount": 0.123456789012345678, "big": 12345678901234567.89, "ms": 1000}}}}"#))),
            // Debezium's envelope without its schema, and a plain row in the same batch.
            rec(None, Some(r#"{"before": null, "after": {"id": 2, "amount": 1.000000000000000001, "big": 99999999999999999999.99, "line": {"amount": 0.987654321098765432}, "amounts": [0.111111111111111111, 2]}, "op": "c"}"#)),
            rec(None, Some(r#"{"id": 3, "amount": 0.333333333333333333}"#)),
            // A tombstone: the key's number as sent too.
            rec(Some("12345678901234567"), None),
        ];
        let (batch, _) = to_rows(&t, &recs).unwrap();
        let text = |c: &str| { let a = batch.column_by_name(c).unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap().clone(); (0..a.len()).map(|i| a.is_valid(i).then(|| a.value_as_string(i))).collect::<Vec<_>>() };
        assert_eq!(text("amount"), [Some("0.123456789012345678".into()), Some("1.000000000000000001".into()), Some("0.333333333333333333".into()), None]);
        assert_eq!(text("big"), [Some("12345678901234567.89".into()), Some("99999999999999999999.99".into()), None, None]);
        assert_eq!(batch.column_by_name("id").unwrap().as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap().values().to_vec(), [1, 2, 3, 12345678901234567]);
        // (inside a struct and an array, as sent too)
        let line = batch.column_by_name("line").unwrap().as_struct().column(0).as_any().downcast_ref::<Decimal128Array>().unwrap().value_as_string(1);
        assert_eq!(line, "0.987654321098765432");
        let amounts = batch.column_by_name("amounts").unwrap().as_list::<i32>().value(1);
        let amounts = amounts.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!((0..amounts.len()).map(|i| amounts.value_as_string(i)).collect::<Vec<_>>(), ["0.111111111111111111", "2.000000000000000000"]);
        // (a number changed on the way is written as it is now: milliseconds as the column's microseconds)
        assert_eq!(batch.column_by_name("ms").unwrap().as_any().downcast_ref::<datafusion::arrow::array::TimestampMicrosecondArray>().unwrap().value(0), 1_000_000);
        // A row's text is found by its place in the record, and a number in a pretty-printed record keeps its digits.
        let pretty = b"{\n  \"payload\": {\n    \"after\": {\"x\": 1.5e3}\n  }\n}";
        assert_eq!(sent_at(pretty, &["payload", "after"]), Some(r#"{"x": 1.5e3}"#));
        assert_eq!(sent_at(pretty, &["payload", "before"]), None);
        let mut line = vec![];
        write_row(&mut line, &serde_json::json!({"x": 1500.0, "y": "a"}), Some(r#"{"x": 1.5e3}"#)).unwrap();
        assert_eq!(String::from_utf8(line).unwrap(), r#"{"x":1.5e3,"y":"a"}"#);
        let mut line = vec![];
        write_row(&mut line, &serde_json::json!({"a": [1500.0], "s": {"t": [0.1, "a"], "x": 1500.0}}), Some(r#"{"s": {"x": 1.5e3, "t": [1e-1, "a"]}, "a": [1.5e3]}"#)).unwrap();
        assert_eq!(String::from_utf8(line).unwrap(), r#"{"a":[1.5e3],"s":{"t":[1e-1,"a"],"x":1.5e3}}"#, "at every depth");
    }

    /// A value inside a column is typed as its own field or item says (11-09 audit M5): an `ARRAY<TIMESTAMP>` of Connect's
    /// milliseconds or Debezium's nanoseconds, a Decimal, a time and a struct inside a struct, a map's values. As sent,
    /// the JSON reader took milliseconds for the column's microseconds, with nothing said.
    #[test]
    fn nested_values_are_typed_as_their_own_fields_and_items() {
        use datafusion::arrow::array::{Array, AsArray};
        use datafusion::arrow::datatypes::{Field, Fields, TimeUnit, TimestampMicrosecondType};
        let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
        let inner = Fields::from(vec![Field::new("t", DataType::Time64(TimeUnit::Nanosecond), true)]);
        let s = Fields::from(vec![Field::new("amount", DataType::Decimal128(10, 2), true), Field::new("at", micros.clone(), true), Field::new("inner", DataType::Struct(inner), true)]);
        let entries = Field::new("entries", DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false), Field::new("value", micros.clone(), true)])), false);
        let target = Schema::new(vec![
            Field::new("ts", DataType::List(Arc::new(Field::new("item", micros.clone(), true))), true),
            Field::new("ns", DataType::List(Arc::new(Field::new("item", micros.clone(), true))), true),
            Field::new("s", DataType::Struct(s), true),
            Field::new("m", DataType::Map(Arc::new(entries), false), true),
            Field::new("j", DataType::Utf8, true),
        ]);
        let stamp = serde_json::json!({"type": "int64", "name": "org.apache.kafka.connect.data.Timestamp"});
        let schema = serde_json::json!({"type": "struct", "fields": [
            {"type": "array", "items": stamp, "field": "ts"},
            {"type": "array", "items": {"type": "int64", "name": "io.debezium.time.NanoTimestamp"}, "field": "ns"},
            {"type": "struct", "fields": [
                {"type": "bytes", "name": "org.apache.kafka.connect.data.Decimal", "parameters": {"scale": "2"}, "field": "amount"},
                {"type": "int64", "name": "org.apache.kafka.connect.data.Timestamp", "field": "at"},
                {"type": "struct", "fields": [{"type": "int32", "name": "io.debezium.time.Time", "field": "t"}], "field": "inner"}], "field": "s"},
            {"type": "map", "keys": {"type": "string"}, "values": stamp, "field": "m"},
            {"type": "array", "items": stamp, "field": "j"}]});
        let sent = serde_json::json!({"ts": [1788256800123i64, null], "ns": [1788256800123456789i64], "s": {"amount": "BBo=", "at": 1788256800123i64, "inner": {"t": 45296789}},
            "m": {"a": 1788256800123i64}, "j": [1788256800123i64]});
        let mut row = sent.clone();
        typed(&schema, &mut row, &target).unwrap();
        assert_eq!(row, serde_json::json!({"ts": [1788256800123000i64, null], "ns": [1788256800123456i64],
            "s": {"amount": "10.50", "at": 1788256800123000i64, "inner": {"t": 45296789000000i64}}, "m": {"a": 1788256800123000i64}, "j": [1788256800123i64]}),
            "each as its own; an array into a column that isn't one, as sent");
        // (read as the topic's rows are: the instant sent, 2026-09-01 10:00:00.123; as sent, 1970-01-21)
        let read = |v: &Value| crate::json_rows::from_json(format!("{}\n", serde_json::json!({"ts": v["ts"]})).as_bytes(), &Arc::new(Schema::new(vec![target.field(0).clone()]))).unwrap();
        let first = |b: RecordBatch| b.column(0).as_list::<i32>().value(0).as_primitive::<TimestampMicrosecondType>().value(0);
        assert_eq!(first(read(&row)), 1788256800123000);
        assert_eq!(first(read(&sent)), 1788256800123, "as sent: milliseconds read as microseconds");
        assert!(read(&row).column(0).as_list::<i32>().value(0).is_null(1));
        // A Decimal inside a struct that isn't base64 is refused, as at the top.
        let mut bad = serde_json::json!({"s": {"amount": "not base64!"}});
        assert!(typed(&schema, &mut bad, &target).unwrap_err().to_string().contains("column s: field amount"));
    }

    #[test]
    fn debeziums_own_encodings_become_what_the_column_takes() {
        use datafusion::arrow::datatypes::{Field, TimeUnit};
        // (as Debezium 2.7 sends a Postgres row with its defaults: NUMERIC(10,2) as Decimal, NUMERIC as
        // VariableScaleDecimal, TIMESTAMP(3) and TIME(3) in milliseconds, TIME and TIMESTAMP in microseconds, BYTEA base64)
        let target = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("balance", DataType::Decimal128(10, 2), true),
            Field::new("num", DataType::Decimal128(20, 4), true),
            Field::new("ts3", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("seen", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("t", DataType::Time64(TimeUnit::Nanosecond), true),
            Field::new("t3", DataType::Time64(TimeUnit::Nanosecond), true),
            Field::new("born", DataType::Date32, true),
            Field::new("b", DataType::Binary, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        let row_schema = serde_json::json!({"type": "struct", "fields": [
            {"type": "int64", "field": "id"},
            {"type": "bytes", "name": "org.apache.kafka.connect.data.Decimal", "parameters": {"scale": "2", "connect.decimal.precision": "10"}, "field": "balance"},
            {"type": "struct", "name": "io.debezium.data.VariableScaleDecimal", "fields": [{"type": "int32", "field": "scale"}, {"type": "bytes", "field": "value"}], "field": "num"},
            {"type": "int64", "name": "io.debezium.time.Timestamp", "field": "ts3"},
            {"type": "int64", "name": "io.debezium.time.MicroTimestamp", "field": "seen"},
            {"type": "int64", "name": "io.debezium.time.MicroTime", "field": "t"},
            {"type": "int32", "name": "io.debezium.time.Time", "field": "t3"},
            {"type": "int32", "name": "io.debezium.time.Date", "field": "born"},
            {"type": "bytes", "field": "b"},
            {"type": "string", "field": "name"}]});
        let row = serde_json::json!({"id": 1, "balance": "BBo=", "num": {"scale": 4, "value": "EtaH"}, "ts3": 1788256800123i64, "seen": 1788256800123456i64,
            "t": 45296789012i64, "t3": 45296789, "born": 7306, "b": "AP8Q", "name": "BBo="});
        let mut event = serde_json::json!({"before": null, "after": row, "op": "c"});
        let mut before = row_schema.clone();
        before["field"] = "before".into();
        let mut after = row_schema.clone();
        after["field"] = "after".into();
        let envelope = serde_json::json!({"type": "struct", "fields": [before, after, {"type": "string", "field": "op"}]});
        typed(&envelope, &mut event, &target).unwrap();
        assert_eq!(event["after"], serde_json::json!({"id": 1, "balance": "10.50", "num": "123.4567", "ts3": 1788256800123000i64, "seen": 1788256800123456i64,
            "t": 45296789012000i64, "t3": 45296789000000i64, "born": 7306, "b": "00ff10", "name": "BBo="}));
        // A negative decimal (two's complement), one of more bytes than it needs, a zero, a negative scale.
        assert_eq!(decimal(&"/rs=".into(), 2).unwrap(), "-3.25");
        assert_eq!(decimal(&"//8=".into(), 2).unwrap(), "-0.01");
        assert_eq!(decimal(&"AAAAAQ==".into(), 0).unwrap(), "1");
        assert_eq!(decimal(&"AA==".into(), 3).unwrap(), "0.000");
        assert_eq!(decimal(&"Bw==".into(), -2).unwrap(), "700");
        assert!(decimal(&"not base64!".into(), 2).is_err());
        // A scale past 76 either way is refused before a digit is written (it asked for a terabyte once).
        assert_eq!(decimal(&"Bw==".into(), 76).unwrap().len(), 78);
        assert_eq!(decimal(&"Bw==".into(), -76).unwrap(), format!("7{}", "0".repeat(76)));
        for scale in [77, -77, -1_099_511_627_776, i64::MIN, i64::MAX] {
            assert!(decimal(&"Bw==".into(), scale).unwrap_err().to_string().contains("past 76"), "{scale}");
        }
        let mut huge = serde_json::json!({"num": {"scale": -1_099_511_627_776i64, "value": "Bw=="}});
        assert!(typed(&row_schema, &mut huge, &target).is_err());
        let mut wide = serde_json::json!({"balance": "Bw=="});
        let decimal_schema = |scale: &str| serde_json::json!({"fields": [{"type": "bytes", "name": "org.apache.kafka.connect.data.Decimal", "parameters": {"scale": scale}, "field": "balance"}]});
        assert!(typed(&decimal_schema("-9000000000"), &mut wide, &target).is_err());
        // A Decimal as a JSON number (JsonConverter's `decimal.format=NUMERIC`) is kept as sent.
        let mut numeric = serde_json::json!({"balance": 10.5, "num": {"scale": 1, "value": "AQ=="}});
        typed(&row_schema, &mut numeric, &target).unwrap();
        assert_eq!(numeric, serde_json::json!({"balance": 10.5, "num": "0.1"}));
        // A row without the envelope (Debezium's ExtractNewRecordState), and a time into a column that isn't one.
        let mut flat = serde_json::json!({"id": 2, "ts3": 0, "name": 5});
        typed(&row_schema, &mut flat, &target).unwrap();
        assert_eq!(flat, serde_json::json!({"id": 2, "ts3": 0, "name": 5}));
        let mut odd = serde_json::json!({"name": 1000});
        typed(&serde_json::json!({"fields": [{"type": "int64", "name": "io.debezium.time.Timestamp", "field": "name"}]}), &mut odd, &target).unwrap();
        assert_eq!(odd, serde_json::json!({"name": 1000}));
    }

    /// A request as a client sends it, without its size: key, version, correlation id, the client id, then `body`.
    fn req(key: i16, ver: i16, corr: i32, body: &[u8]) -> Vec<u8> {
        let mut h = vec![];
        h.put_i16(key);
        h.put_i16(ver);
        h.put_i32(corr);
        put_nstr(&mut h, Some("test"));
        h.extend_from_slice(body);
        h
    }

    /// A SaslAuthenticate body: its bytes field.
    fn sasl_body(auth: &[u8]) -> Vec<u8> {
        let mut b = vec![];
        b.put_i32(auth.len() as i32);
        b.extend_from_slice(auth);
        b
    }

    fn be32(b: &[u8]) -> i32 {
        i32::from_be_bytes(b.try_into().unwrap())
    }

    fn frame_of(first: First) -> Bytes {
        match first {
            First::Frame(b) => b,
            First::Size(n) => panic!("a whole frame, not its size {n}"),
        }
    }

    #[test]
    fn a_plain_sign_in_names_its_database_and_is_handed_on_without_it() {
        let sent = req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0sales/ann\0pw"));
        let (db, first) = database_of(Bytes::from(sent));
        assert_eq!(db.as_deref(), Some("sales"));
        assert_eq!(&frame_of(first)[..], &req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0ann\0pw"))[..]); // (header and correlation id kept)
        let (db, first) = database_of(Bytes::from(req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0a/b/c\0pw"))));
        assert_eq!(db.as_deref(), Some("a"));
        assert_eq!(&frame_of(first)[..], &req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0b/c\0pw"))[..]); // (the rest of the name, every later '/')
        let (db, first) = database_of(Bytes::from(req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0SALES/ann\0pw"))));
        assert_eq!(db.as_deref(), Some("sales"));
        assert_eq!(&frame_of(first)[..], &req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0ann\0pw"))[..]);
    }

    #[test]
    fn a_sign_in_with_no_database_names_none_and_is_unchanged() {
        let cases: [&[u8]; 3] = [b"\0ann\0pw", b"\0/ann\0pw", b"\0ann\0\xff"]; // (no name before a '/'; a name that isn't UTF-8)
        for auth in cases {
            let sent = req(SASL_AUTHENTICATE, 1, 7, &sasl_body(auth));
            let (db, first) = database_of(Bytes::from(sent.clone()));
            assert_eq!(db, None, "{auth:?}");
            assert_eq!(&frame_of(first)[..], &sent[..], "{auth:?}");
        }
    }

    #[test]
    fn oauthbearer_names_its_database_by_the_extension() {
        let auth = b"n,,\x01auth=Bearer eyJ.a.b\x01database=Sales\x01\x01";
        let sent = req(SASL_AUTHENTICATE, 1, 7, &sasl_body(auth));
        let (db, first) = database_of(Bytes::from(sent.clone()));
        assert_eq!(db.as_deref(), Some("sales"));
        assert_eq!(&frame_of(first)[..], &sent[..]);
        let (db, _) = database_of(Bytes::from(req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"n,,\x01auth=Bearer eyJ.a.b\x01\x01"))));
        assert_eq!(db, None);
    }

    #[test]
    fn other_requests_name_no_database() {
        let metadata = req(METADATA, 1, 3, &(-1i32).to_be_bytes());
        let (db, first) = database_of(Bytes::from(metadata.clone()));
        assert_eq!(db, None);
        assert_eq!(&frame_of(first)[..], &metadata[..]);
    }

    #[test]
    fn early_answers_what_needs_no_database() {
        let answer = early(&Bytes::from(req(API_VERSIONS, 3, 42, &[0]))).expect("ApiVersions is answered before a sign-in");
        assert_eq!(be32(&answer[..4]) as usize, answer.len() - 4);
        assert_eq!(be32(&answer[4..8]), 42);
        assert_eq!(&answer[8..10], &[0u8, 0]); // (error code 0)
        assert!(early(&Bytes::from(req(SASL_HANDSHAKE, 1, 5, &[0, 5, b'P', b'L', b'A', b'I', b'N'][..]))).is_some());
        assert_eq!(early(&Bytes::from(req(METADATA, 1, 3, &(-1i32).to_be_bytes()))), None);
        assert_eq!(early(&Bytes::from(req(SASL_AUTHENTICATE, 1, 7, &sasl_body(b"\0a\0b")))), None);
    }

    #[test]
    fn a_refused_sign_in_is_answered_with_its_words() {
        let first = First::Frame(Bytes::from(req(SASL_AUTHENTICATE, 1, 9, &sasl_body(b"\0ann\0pw"))));
        let out = sasl_refused(&first, "no database named nosuch").expect("a sign-in is refused");
        assert_eq!(be32(&out[4..8]), 9);
        assert_eq!(i16::from_be_bytes([out[8], out[9]]), SASL_FAILED);
        assert!(String::from_utf8_lossy(&out).contains("no database named nosuch"));
        let metadata = First::Frame(Bytes::from(req(METADATA, 1, 3, &(-1i32).to_be_bytes())));
        assert_eq!(sasl_refused(&metadata, "x"), None);
        assert_eq!(sasl_refused(&First::Size(5), "x"), None);
    }

    #[test]
    fn advertised_is_given_or_derived_and_must_be_host_and_port() {
        assert_eq!(advertised("0.0.0.0:9092", "0.0.0.0:9092", Some("pondra.example:9093".into())).unwrap(), "pondra.example:9093");
        assert_eq!(advertised("0.0.0.0:9092", "db1.internal:7000", None).unwrap(), "db1.internal:9092");
        assert_eq!(advertised("127.0.0.1:19092", "10.0.0.5:7000", None).unwrap(), "10.0.0.5:19092");
        assert!(advertised("0.0.0.0:9092", "0.0.0.0:9092", Some("nohost".into())).is_err());
        assert!(advertised("0.0.0.0:9092", "0.0.0.0:9092", Some("host:port".into())).is_err());
    }
}
