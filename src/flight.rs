//! Arrow Flight and Flight SQL (`--flight 0.0.0.0:8815`): Arrow in and out over gRPC, nothing
//! parsed or converted on the way.
//!
//! - **Flight SQL** for ADBC, JDBC and other Flight SQL drivers: queries (`CommandStatementQuery`),
//!   writes (`CommandStatementUpdate`, or a write sent as a query), bulk ingest
//!   (`CommandStatementIngest`: ADBC's `adbc_ingest`), catalogs, schemas and tables.
//! - **Plain Flight** for pyarrow and any Flight client:
//!   - `DoPut` to a path descriptor `[table]`, or `[table, producer, first seq]` for exactly-once:
//!     batch i gets seq `first + i`, and a retried stream is applied once. Batches are appended
//!     through the log, pipelined, each answered with its ack as JSON in `app_metadata`.
//!   - `DoGet` with a JSON ticket: `{"sql": "SELECT …"}`, or a table's log as a columnar stream
//!     (as Fluss serves its log): `{"table": "events", "after": 0, "columns": ["user", "amount"],
//!     "follow": true}` — the rows committed after segment `after`, only those columns, and with
//!     `follow` every new commit as it lands. After each commit's rows comes a message with only
//!     `app_metadata` `{"after": N}`: where to resume.
//!   - `GetFlightInfo` for the same JSON, and `ListFlights` (the tables).
//! - **Transactions** (Flight SQL's own): `BeginTransaction` gives a `transaction_id`; statements
//!   that carry it (queries, updates) run in that transaction's session, and `EndTransaction` commits
//!   or rolls it back. Bulk ingest inside one is refused by name for now.
//! - **Tokens:** `authorization: Bearer <token>`, or a handshake with basic auth whose password is
//!   the token (what ADBC and pyarrow's `authenticate_basic_token` send).
use crate::auth::Role;
use crate::app::App;
use crate::statement::{self, Answer, How, Wire};
use crate::store::table_key;
use crate::tls::Peer;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{Any, ActionBeginTransactionRequest, ActionBeginTransactionResult, ActionEndTransactionRequest, CommandGetCatalogs, CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandStatementIngest, CommandStatementQuery, CommandStatementUpdate, EndTransaction, ProstMessageExt, SqlInfo, SqlSupportedTransaction, TicketStatementQuery};
use arrow_flight::{Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryReservation;
use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt};
use prost::Message;
use serde::Deserialize;
use std::borrow::Cow;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};
use tonic::{Request, Response, Status, Streaming};

type Out<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

pub async fn serve(app: App, addr: String) -> anyhow::Result<()> {
    // (a message up to 1 GiB, as HTTP takes a batch, but only from a caller `Gate` has signed in)
    let service = FlightServiceServer::new(Door(Sql(app.clone()))).max_decoding_message_size(1 << 30).max_encoding_message_size(1 << 30);
    let doors = crate::tls::Doors::bind(&addr, crate::tls::Door::Flight, &app.lake.node.tasks, crate::auth::Door).await?; // (TLS too: `tls.rs`)
    // (it closes with the HTTP door, gracefully: the answers being written go out whole, and the node's stop waits for its
    // connections to close, `Drain::serving`, as an answer's last messages may still be in one when its stream has ended)
    let (_serving, closing) = (app.lake.node.drain.serving(), app.lake.node.drain.closing());
    tonic::transport::Server::builder().add_service(Gate { app, inner: service }).serve_with_incoming_shutdown(doors.stream(), closing).await?;
    Ok(())
}

/// The calls a caller not signed in may make: the handshake that signs it in, and the list of actions.
const UNSIGNED: [&str; 2] = ["/Handshake", "/ListActions"];

/// Signs every call in from its headers before its body is read, as HTTP's guard does. Without it,
/// anyone who reached the port could make the node take in a message of 1 GiB before saying who they
/// were. A caller not signed in is refused at once, but for `UNSIGNED`, whose body may be 64 KB at
/// most (as HTTP's `/login`); the principal rides with the call to `caller`.
#[derive(Clone)]
struct Gate {
    app: App,
    inner: FlightServiceServer<Door>,
}

impl tonic::server::NamedService for Gate {
    const NAME: &'static str = <FlightServiceServer<Door> as tonic::server::NamedService>::NAME;
}

impl tower::Service<http::Request<tonic::body::Body>> for Gate {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> { std::task::Poll::Ready(Ok(())) }

    fn call(&mut self, mut req: http::Request<tonic::body::Body>) -> Self::Future {
        let (app, mut inner, used) = (self.app.clone(), self.inner.clone(), self.app.lake.node.idle.begin()); // (a call is a use of the node until its answer is sent: `idle.rs`)
        Box::pin(async move {
            // (a header that isn't text can't be read, and is refused as HTTP refuses it: not taken for no credential)
            let (credential, sent) = (crate::auth::Credential::of_headers(req.headers()), req.headers().contains_key("authorization"));
            let peer = req.extensions().get::<Peer>().copied();
            let again = Again { credential: credential.clone() }; // (for a call that outlives a change of who may do what: `Again`)
            let who = match sign_in(&app, credential, sent, peer).await {
                Ok(who) => who,
                Err(refused) => return Ok(refused.into_http()),
            };
            if who.role == Role::None {
                if !UNSIGNED.iter().any(|call| req.uri().path().ends_with(call)) {
                    return Ok(refused("28000", SIGN_IN).into_http());
                }
                req = req.map(|body| tonic::body::Body::new(http_body_util::Limited::new(body, 64 << 10)));
            }
            req.extensions_mut().insert(who);
            req.extensions_mut().insert(again);
            let answer = tower::Service::call(&mut inner, req).await;
            Ok(answer?.map(|body| tonic::body::Body::new(crate::node_state::kept(body, used))))
        })
    }
}

const SIGN_IN: &str = "sign in: a token, or a user's name and password (handshake)";

/// What a call signed in with, so a stream that outlives a change of who may do what signs in again (`Principal::stale`:
/// a REVOKE, a DROP USER, a token revoked, a sign-in that ended), as Postgres's connections and Kafka's do: a DoPut goes on
/// as whoever that signs in now, or stops (`append`).
#[derive(Clone)]
struct Again {
    credential: crate::auth::Credential,
}

/// `again`'s caller now, if `who` is stale (`Principal::again`): signed in again as the call first was, or refused, 28000,
/// once it no longer signs in. None while `who` is current, or a token's.
async fn signed_again(app: &App, who: &crate::auth::Principal, again: &Again) -> Option<Result<crate::auth::Principal, Status>> {
    // (signed in again as at every door, `signin::again`: not a guess, so not counted, paused or audited twice; an open
    // node's anyone, as at its first sign-in. Whatever stops it now ends its session, as Postgres says it: `pg::signed`)
    let now = who.again(app, || async {
        match crate::signin::again(app, &again.credential).await {
            Ok(p) if p.role > Role::None => Ok(p),
            _ if app.open().await => Ok(crate::auth::Principal::of(Role::Admin)),
            Ok(_) => Err(crate::signin::SIGNED_OUT.to_string()),
            Err(why) => Err(why),
        }
    });
    Some(now.await?.map_err(|why| refused("28000", who.signed_out(&why))))
}

/// The gRPC status of a SQLSTATE (Flight SQL's errors), by its kind (`codes::kind`).
fn grpc(code: &str) -> tonic::Code {
    use crate::codes::Kind;
    match crate::codes::kind(code) {
        Kind::Invalid => tonic::Code::InvalidArgument,
        Kind::Refused | Kind::State => tonic::Code::FailedPrecondition, // (a constraint, a transaction that isn't open, failed or idle-ended, a lock)
        Kind::SignIn => tonic::Code::Unauthenticated,
        Kind::Denied => tonic::Code::PermissionDenied,
        Kind::Missing => tonic::Code::NotFound,
        Kind::Exists => tonic::Code::AlreadyExists,
        Kind::Retry => tonic::Code::Aborted,
        Kind::TooBig | Kind::Busy | Kind::Exhausted => tonic::Code::ResourceExhausted,
        Kind::Timeout => tonic::Code::DeadlineExceeded,
        Kind::Unavailable => tonic::Code::Unavailable,
        Kind::Unsupported => tonic::Code::Unimplemented,
        Kind::Internal => tonic::Code::Internal,
    }
}

/// The SQLSTATE a gRPC code is answered with when its status has none (`grpc`, the other way round).
fn sqlstate(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Aborted => "40001",
        tonic::Code::PermissionDenied => "42501",
        tonic::Code::Unauthenticated => "28000",
        tonic::Code::NotFound => "42P01",
        tonic::Code::AlreadyExists => "42P07",
        tonic::Code::DeadlineExceeded => "57014",
        tonic::Code::ResourceExhausted => "53000",
        tonic::Code::Unimplemented => "0A000",
        tonic::Code::FailedPrecondition => "55000",
        tonic::Code::InvalidArgument => "22023",
        tonic::Code::Unavailable => "57P03",
        _ => "XX000",
    }
}

/// How a call's errors are worded: with a routine's code to a caller shown it, without to any other (`codes::answer`). Its
/// handler makes it from the call's caller (`worded`), and a stream built there moves it in, so no answer is worded from
/// the task's caller. `PLAIN` is for words made away from any request.
#[derive(Clone, Copy)]
struct Worded(bool);

/// As a caller who isn't shown code is told.
const PLAIN: Worded = Worded(false);

/// The call's caller's words (`Worded`).
fn worded<T>(req: &Request<T>) -> Worded { Worded::of(&caller(req).scope) }

impl Worded {
    fn of(scope: &crate::rights::Scope) -> Self { Worded(scope.shows_code()) }

    /// An error as a gRPC status: the nearest code to its SQLSTATE, which rides along in `x-pondra-sqlstate`, where it stood in
    /// its statement (`x-pondra-position`, if it says), and its words as every door tells them (`codes::answer`).
    fn status(self, e: impl Into<anyhow::Error>) -> Status {
        let e = e.into();
        let (_, code, words) = crate::codes::answer(&e, self.0); // (the code and words every door gives)
        let mut s = Status::new(grpc(code), words);
        s.metadata_mut().insert("x-pondra-sqlstate", tonic::metadata::MetadataValue::from_static(code));
        if let Some(position) = crate::codes::at(&e) {
            if let Ok(value) = tonic::metadata::MetadataValue::try_from(position.to_string()) {
                s.metadata_mut().insert("x-pondra-position", value); // (where in the statement it stood, E1)
            }
        }
        s
    }

    /// `status`, to map an error with.
    fn err<E: Into<anyhow::Error>>(self) -> impl Fn(E) -> Status + Copy { move |e| self.status(e) }

    /// A stream's error as a gRPC status with its SQLSTATE: a status is `coded`, an Arrow error is `status` (its code from
    /// its words), and any other is `status` of its message.
    fn stream(self, e: FlightError) -> Status {
        match e {
            FlightError::Tonic(s) => coded(*s),
            FlightError::Arrow(e) => self.status(e),
            e => self.status(anyhow::anyhow!("{e}")),
        }
    }

    /// A permission check's refusal (`status`): 42501, unless it carries a code of its own.
    fn denied(self, e: impl Into<anyhow::Error>) -> Status {
        let e = e.into();
        self.status(match crate::codes::of(&e) { "XX000" => crate::codes::coded("42501", crate::codes::told(&e, self.0)), _ => e })
    }
}

/// A status with no SQLSTATE of its own gets the one its gRPC code is answered with (`sqlstate`); one that has it is returned as it is.
fn coded(mut s: Status) -> Status {
    if !s.metadata().contains_key("x-pondra-sqlstate") {
        let code = sqlstate(s.code());
        s.metadata_mut().insert("x-pondra-sqlstate", tonic::metadata::MetadataValue::from_static(code));
    }
    s
}

/// A protocol default's stream with each of its errors coded (`coded`), and its refusal too.
fn coded_stream<T: Send + 'static>(answer: Result<Response<Out<T>>, Status>) -> Result<Response<Out<T>>, Status> {
    answer.map(|r| r.map(|s| Box::pin(s.map_err(coded)) as Out<T>)).map_err(coded)
}

/// A refusal with its SQLSTATE, as a gRPC status (`Worded::status`). Its words are Pondra's own, never an error's, so they
/// are told alike to every caller (`PLAIN`).
fn refused(code: &'static str, message: impl Into<String>) -> Status { PLAIN.status(crate::codes::coded(code, message)) }

/// The caller's role (who it is: `Gate` signs it in); refused below `need`.
fn allowed<T>(_: &App, req: &Request<T>, need: Role) -> Result<Role, Status> {
    let role = caller(req).role;
    match role {
        _ if role >= need => Ok(role),
        Role::None => Err(refused("28000", SIGN_IN)),
        _ => Err(refused("42501", "this needs more rights than this token's or user's")),
    }
}

/// Who a call is, from its `authorization`: a token, or a user's token or session (`Bearer`: `users::who`); or a name and
/// password (`Basic`: what ADBC's and pyarrow's handshakes send), a token as the password whatever the name. Signed in as
/// every door signs in (`signin::Attempt`: the lock, the count, 400 ms, the audit). With nothing sent, or on a node
/// nothing locks, nothing is refused: anyone is the open node's admin, else no one (`Gate` refuses what needs a sign-in).
/// A credential sent that signs nobody in is refused, a Bearer's too. A password crosses only TLS from another machine
/// (`tls.rs`; no peer at all refuses one): one that isn't a token's form at once, and one in a token's form that signs in as
/// its user's password by the sign-in (`Attempt::plain`).
async fn sign_in(app: &App, credential: crate::auth::Credential, sent: bool, peer: Option<Peer>) -> Result<crate::auth::Principal, Status> {
    let from = peer.map(|p| p.addr);
    let plain = !peer.is_some_and(|p| p.may_send_password()) && !app.open().await;
    if let crate::auth::Credential::Password { user, password } = &credential {
        if plain && !crate::users::is_token(&app.auth, user, password) {
            return Err(said_no(crate::signin::Refusal { kind: crate::signin::Kind::Plain, words: crate::signin::PLAIN.into() }));
        }
    }
    let attempt = crate::signin::Attempt { plain, ..crate::signin::Attempt::at(app, "flight", from) };
    let who = match attempt.check(&credential).await {
        crate::signin::Tried::Signed(p) => p,
        crate::signin::Tried::Refused(r) => return Err(said_no(r)),
        crate::signin::Tried::Nobody(_) if app.open().await => crate::auth::Principal::of(Role::Admin),
        crate::signin::Tried::Nobody(_) if !sent => crate::auth::Principal::of(Role::None),
        crate::signin::Tried::Nobody(why) => return Err(said_no(attempt.refuse(&credential, why).await)),
    };
    Ok(who.at("flight", from))
}

/// A refused sign-in as Flight says it: 28P01 for a wrong name and password, as Postgres says it, else 28000.
fn said_no(r: crate::signin::Refusal) -> Status {
    match r.kind {
        crate::signin::Kind::Plain => refused("28000", crate::tls::PASSWORD_PLAIN),
        crate::signin::Kind::Password => refused("28P01", r.words),
        _ => refused("28000", r.words),
    }
}

/// Who a call is: signed in by `Gate` before its body was read.
fn caller<T>(req: &Request<T>) -> crate::auth::Principal {
    req.extensions().get::<crate::auth::Principal>().cloned().unwrap_or_else(|| crate::auth::Principal::of(Role::None))
}

/// Batches as a Flight stream (the schema first, so an empty result still has columns).
fn send(w: Worded, schema: SchemaRef, batches: Vec<RecordBatch>) -> Out<FlightData> {
    let stream = futures::stream::iter(batches.into_iter().map(|b| Ok(crate::answer::compact(b))));
    Box::pin(FlightDataEncoderBuilder::new().with_schema(schema).build(stream).map_err(move |e| w.stream(e)))
}

/// The messages of Arrow IPC stream bytes, as FlightData, without decoding a batch: each message is `0xFFFFFFFF`, an i32 LE
/// metadata length, the flatbuffer `Message` (that long), then a body of the `bodyLength` the message names. The metadata is
/// a message's `data_header` and the body its `data_body`, both slices of `ipc` (no copy). A metadata length of 0 is the
/// stream's end. Bytes that end inside a message are a piece cut short: an error, never a short answer.
fn messages(ipc: Bytes) -> anyhow::Result<Vec<FlightData>> {
    let cut = || crate::codes::coded("XX000", "an answer's Arrow stream ends inside a message");
    let mut out = vec![];
    let mut at = 0;
    while at < ipc.len() {
        let head = ipc.get(at..at + 8).ok_or_else(cut)?;
        if head[..4] != [0xFF; 4] {
            return Err(crate::codes::coded("XX000", "an answer's Arrow stream has no message where one starts"));
        }
        let meta_len = usize::try_from(i32::from_le_bytes(head[4..].try_into()?))?;
        at += 8;
        if meta_len == 0 {
            break;
        }
        let meta_end = at.checked_add(meta_len).ok_or_else(cut)?;
        let header = ipc.get(at..meta_end).ok_or_else(cut)?;
        let body_len = usize::try_from(arrow_ipc::root_as_message(header)?.bodyLength())?;
        let body_end = meta_end.checked_add(body_len).ok_or_else(cut)?;
        if body_end > ipc.len() {
            return Err(cut());
        }
        out.push(FlightData { data_header: ipc.slice(at..meta_end), data_body: ipc.slice(meta_end..body_end), ..Default::default() });
        at = body_end;
    }
    Ok(out)
}

/// The schema a statement's batches are announced with: `answer::arrow_schema` of the first batch's, or no columns.
fn first_announced(batches: &[RecordBatch]) -> Schema { crate::answer::arrow_schema(&batches.first().map_or_else(|| Arc::new(Schema::empty()), |b| b.schema())) }

/// Run a query as every door runs a statement (`statement::run`, with `FlightWire`): its `$name`s, its macros, a script,
/// and its answer kept for the next asker of the same query. It is armed as HTTP arms one (`FlightWire::pieces`), so an
/// answer big enough goes to the stream in pieces as its plan makes them: then no rows come back here, and `answered`
/// takes the pieces. A kept answer is not decoded: it comes back as its bytes (`kept_bytes`), which carry their own
/// schema. Rows are announced with the first batch's schema: a query's answer always has one, typed by its plan, even
/// with no rows (`engine::kept`, and a spread one's `spmd::finish`); a script with no rows answers no columns.
async fn query(app: &App, sql: &str, who: crate::routines::Who) -> anyhow::Result<crate::answer::Answer> {
    reads_only(sql)?;
    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
    let how = How { job: None, spread: None, after: None, stale: None };
    let got = crate::auth::reading(statement::run(app, req, how, who, &FlightWire)).await?; // (nothing it runs moves a sequence: a view's nextval neither)
    if matches!(got, Answer::Sent) {
        return Ok(crate::answer::Answer::rows(vec![])); // (its answer went to the stream in pieces: `answered` takes those)
    }
    if let Answer::Kept(bytes) | Answer::Own(Encoded::Kept(bytes)) = got {
        return Ok(kept_bytes(bytes));
    }
    let batches = rows_of(got)?;
    Ok(rows_answer(Arc::new(first_announced(&batches)), batches))
}

/// A ticket's statement, and a JSON ticket's info: it reads only. One that changes data, the lake or a transaction is
/// refused, by name where its words are (its own refusal, not 25006).
fn reads_only(sql: &str) -> anyhow::Result<()> {
    if !statement::is_write(sql) {
        return Ok(());
    }
    Err(statement::refused(sql).unwrap_or_else(|| crate::codes::coded("25006", "this changes data or a transaction: a query's ticket reads only (CommandStatementUpdate writes)")))
}

/// Rows as Flight sends them (`flown`): announced with `schema` (and the cut mark their batches carry: `MAX_ROWS`), in
/// pieces of about 1 MB (`answer::pieces`) each written as its client reads it, then the end. With no batches, the schema
/// and the end. Each piece is checked against the announced columns as it is sent (`flown`).
fn rows_answer(schema: SchemaRef, batches: Vec<RecordBatch>) -> crate::answer::Answer {
    let schema = crate::answer::with_cut(schema, &batches); // (a cut answer's stream says so: a cut answer is always collected, so its first batch carries the mark)
    let sent = batches.into_iter().map(|b| crate::answer::as_sent(b, Some("arrow")));
    let parts = crate::answer::pieces(sent).into_iter().map(|p| Ok(crate::answer::Part::Rows(p))).chain([Ok(crate::answer::Part::End(Default::default()))]);
    crate::answer::Answer { schema, parts: Box::pin(futures::stream::iter(parts)) }
}

/// A kept answer's Arrow stream, as an answer of one part: its bytes, sent as their messages are (`messages`), never
/// decoded and encoded again.
fn kept_bytes(bytes: Bytes) -> crate::answer::Answer {
    let parts = [Ok(crate::answer::Part::Encoded(crate::answer::format_id(Some("arrow")), bytes)), Ok(crate::answer::Part::End(Default::default()))];
    crate::answer::Answer { schema: Arc::new(Schema::empty()), parts: Box::pin(futures::stream::iter(parts)) }
}

/// What `FlightWire::encode` gives its door: the bytes it kept (an answer up to `Results::BIGGEST`), or the rows.
enum Encoded {
    Kept(Bytes),
    Rows(Vec<RecordBatch>),
}

/// Flight's wire. A query's answer is kept under `arrow`, HTTP's `?format=arrow` key, as the bytes HTTP's render makes for
/// it (`answer::render`), so either door reads back what its own render writes. Kept only when it has rows and is up to
/// `Results::BIGGEST`, and the kept bytes are also what Flight streams for it, as they are (`kept_bytes`). It is armed as
/// HTTP's arrow is: an answer big enough goes in pieces, except an EXPLAIN's.
struct FlightWire;

impl Wire for FlightWire {
    type Own = Encoded;
    fn kept_as(&self) -> Option<Cow<'_, str>> { Some(Cow::Borrowed("arrow")) }
    fn encode(&self, rows: Vec<RecordBatch>) -> anyhow::Result<(Option<bytes::Bytes>, Encoded)> {
        let small = !rows.is_empty() && rows.iter().map(|b| b.get_array_memory_size()).sum::<usize>() <= crate::app::Results::BIGGEST;
        let keep = small.then(|| crate::answer::render(&rows, Some("arrow"), &|_| None)).transpose()?; // (Arrow keeps nothing for pages: only a typed answer does)
        Ok(match keep {
            Some(bytes) => (Some(bytes.clone()), Encoded::Kept(bytes)),
            None => (None, Encoded::Rows(rows)),
        })
    }
    fn pieces(&self, query: &str) -> Option<Option<&str>> { (!crate::explain::asked(query)).then_some(Some("arrow")) }
}

/// A statement's answer as the batches Flight streams: a query's rows, a kept answer read back, or, for a statement
/// with no rows (`Done`), one row of `rows` 0, as a CALL's answer is.
fn rows_of(got: Answer<Encoded>) -> anyhow::Result<Vec<RecordBatch>> {
    match got {
        Answer::Own(Encoded::Rows(batches)) | Answer::Rows(batches) => Ok(batches),
        Answer::Kept(bytes) | Answer::Own(Encoded::Kept(bytes)) => crate::query::read_ipc(&bytes),
        Answer::Done(_) => Ok(vec![RecordBatch::try_from_iter([("rows", Arc::new(datafusion::arrow::array::Int64Array::from(vec![0])) as _)])?]),
        Answer::Sent => Err(crate::codes::coded("XX000", "an answer handed over in pieces where Flight keeps it whole (a script's)")),
    }
}

/// A script, a CALL or a write with RETURNING, as a statement's info: run now, as every door runs a statement, and its
/// answer kept for the ticket to read back (`kept:`, `Kept`, until `KEPT_FOR`). The answer counts in the query memory while
/// it is kept. The info's schema is the answer's.
async fn kept(app: &App, sql: &str, who: crate::routines::Who, txn: Option<String>, descriptor: FlightDescriptor) -> Result<Response<FlightInfo>, Status> {
    let pool = app.lake.rt.memory_pool.clone();
    let (app, sql, w) = (app.clone(), sql.to_string(), Worded::of(&who.scope));
    let lake = app.lake.clone(); // (the answer is kept in this lake: its ticket is read at this lake's doors)
    let batches = worked(w, lake.clone(), crate::temp::named(&app.lake, txn), async move {
        let req = crate::routines::Request { sql, ..Default::default() };
        let how = How { job: None, spread: None, after: None, stale: None };
        rows_of(statement::run(&app, req, how, who, &FlightWire).await.map_err(w.err())?).map_err(w.err())
    })
    .await?;
    let schema = first_announced(&batches);
    // (a read token's script could keep answers that no ticket reads: counted here, they are bounded by the query memory)
    let reserved = crate::query::kept_memory(&pool, &batches).ok_or_else(|| w.status(crate::query::too_big(&pool)))?;
    let id = uuid::Uuid::new_v4().simple().to_string();
    let answers = lake.state::<Kept>().map_err(w.err())?;
    answers.0.lock().unwrap().insert(id.clone(), (batches, crate::clock::Instant::now(), reserved));
    let ticket = TicketStatementQuery { statement_handle: format!("kept:{id}").into_bytes().into() };
    info(w, &schema, ticket.as_any().encode_to_vec(), descriptor)
}

/// The columns a table's `SELECT *` will answer with, for its flight's info: as `statement::describe` finds a query's,
/// planned, not run.
async fn plan_schema(app: &App, sql: &str, scope: &crate::rights::Scope) -> anyhow::Result<Schema> {
    match statement::describe(app, sql, scope).await? {
        statement::Described::Rows(schema) => Ok(schema.as_ref().clone()),
        _ => Err(crate::codes::coded("42809", "not a query")), // (a table's or view's `SELECT *` always is)
    }
}

/// A write's answer, as its ticket and its flight's info give it: one row, `rows`, the count written.
fn rows_schema() -> Schema { Schema::new(vec![Field::new("rows", DataType::Int64, false)]) }

/// A statement's answer, as its ticket names it: a script's or CALL's kept answer, a write's row count, or a
/// query run now, as `who`.
async fn answer(app: &App, sql: &str, who: crate::routines::Who) -> anyhow::Result<crate::answer::Answer> {
    if let Some(id) = sql.strip_prefix("kept:") {
        // (the entry's memory goes with it: the batches stream out from here, as a query's answer does once it is returned)
        // (another lake's answers are not this lake's: a ticket read at its door finds none)
        let taken = app.lake.state::<Kept>().ok().and_then(|answers| answers.0.lock().unwrap().remove(id));
        let Some((batches, _, _)) = taken else { return Err(crate::codes::coded("34000", "that answer was read already, or is gone")) };
        return Ok(rows_answer(Arc::new(first_announced(&batches)), batches));
    }
    if let Some(n) = sql.strip_prefix("rows:").and_then(|n| n.parse::<i64>().ok()) {
        let schema = Arc::new(crate::answer::arrow_schema(&rows_schema()));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![n]))])?;
        return Ok(rows_answer(schema, vec![batch]));
    }
    query(app, sql, who).await
}

/// A statement's work, as a request's: in the transaction the call names (`session`, its session: `in_txn`), as its
/// caller (`auth::carried`, which a spawned task would lose), and through `panics::work`, where the memory
/// watch (`oom.rs`) may stop a query that grew the node, and a long one moves to the queries' runtime
/// (invariant 231). A statement the node stopped for memory fails its transaction, as on HTTP and Postgres.
async fn worked<T: Send + 'static>(w: Worded, lake: Arc<crate::store::Lake>, session: Option<crate::temp::Named>, f: impl std::future::Future<Output = Result<T, Status>> + Send + 'static) -> Result<T, Status> {
    if let Ok(answers) = lake.state::<Kept>() {
        prune_kept(&answers); // (every Flight call that runs work lets go of the kept answers that expired, not only a script's)
    }
    let failing = session.clone();
    let f = crate::auth::carried(in_session(session, f));
    match crate::panics::work(&lake.node, true, f).await {
        Ok(out) => out,
        Err(m) => {
            if m == crate::oom::OOM {
                if let Some(s) = failing {
                    crate::temp::SESSION.sync_scope(Some(s), || crate::txn::failed(&m));
                }
            }
            Err(w.status(anyhow::anyhow!(m)))
        }
    }
}

/// A statement's answer as Flight data. Its work (`f`, which runs in `query::PIECES`, so a query may hand its answer to the
/// stream in pieces as its plan makes them) is `worked` as every statement is, and the answer is then its whole form
/// (`rows_answer`, or `kept_bytes` for the bytes the results cache keeps) or its pieces, each sent the one way (`flown`). What it said before
/// its first row is in the response's `x-pondra-notices` header, as HTTP's (`statement::notices`).
async fn answered<F>(w: Worded, lake: Arc<crate::store::Lake>, session: Option<crate::temp::Named>, f: F) -> Result<Response<Out<FlightData>>, Status>
where
    F: std::future::Future<Output = anyhow::Result<crate::answer::Answer>> + Send + 'static,
{
    let held = lake.node.clone(); // (the body's count, and the rest of the statement's, are this node's)
    let (sent, said) = worked(w, lake, session, async move {
        // (`worked` gives this future its transaction's session and who asked, once for the statement. When its answer is handed
        // over, the rest runs aside: then those two go on it, as an HTTP request's do: its session here, who asked by `told`)
        let session = crate::temp::SESSION.try_with(Clone::clone).ok().flatten();
        let statement = Box::pin(in_session(session, f));
        // (its error stays an error, its code with it, until the door says it, here or in the End: a 40001 at its commit
        // reaches the client as 40001, which it retries: 11-30 audit L3)
        Ok(match crate::query::told(&held, statement, true, statement::ended).await {
            // (its messages are written as the client reads them, as the pieces' are)
            (crate::query::Told::Done(done), said) => ((done.map_err(w.err())?, held.drain.carried()), said),
            // (what it says after its first row goes with its End, which Flight's stream doesn't read until its final metadata carries it)
            (crate::query::Told::Handed(h), said) => ((h, held.drain.carried()), said),
        })
    })
    .await?;
    let (answer, busy) = sent;
    let mut out = Response::new(flown(w, answer, busy));
    if let Some(n) = crate::statement::notices(&said).and_then(|t| t.parse().ok()) {
        out.metadata_mut().insert("x-pondra-notices", n); // (later ones go to the run log of the procedure that said them)
    }
    Ok(out)
}

/// A statement's answer as Flight data, the one way Flight sends every answer: each part's messages as the client takes
/// them. A part already written in Arrow (a piece its plan made, a kept answer's bytes) is sent as its messages are
/// (`messages`); rows go through one Arrow encoder on the answer's schema (`answer::Encoding::with_schema`), and its end
/// (the schema too, when there were no rows) once the `End` comes. `busy` is held until the stream ends or is dropped. A
/// part that fails, or an answer that stops before its `End`, ends the stream with its status: a cut answer is never taken
/// for a whole one. A client that goes mid-answer drops it, which stops the plan's search still running.
fn flown(w: Worded, answer: crate::answer::Answer, busy: crate::node_state::Busy) -> Out<FlightData> {
    use crate::answer::Part;
    let schema = answer.schema;
    // (`sent`: some part was sent already, so the end of the stream is its writer's, or in the bytes it sent)
    let steps = futures::stream::try_unfold((Some((answer.parts, None::<crate::answer::Encoding>, false)), busy), move |(state, busy)| {
        let schema = schema.clone();
        async move {
            let Some((mut parts, mut enc, sent)) = state else { return Ok::<_, Status>(None) };
            let (bytes, next) = match parts.next().await {
                Some(Ok(Part::Encoded(_, bytes))) => (bytes, Some((parts, enc, true))),
                Some(Ok(Part::Rows(piece))) => {
                    if let Some(why) = unlike(&piece, &schema) {
                        return Err(w.status(crate::codes::coded("XX000", format!("an answer's rows differ from the columns it announced: {why}"))));
                    }
                    let step = enc.get_or_insert_with(|| crate::answer::Encoding::with_schema(schema)).step(Some(&piece));
                    (Bytes::from(step.map_err(w.err())?), Some((parts, enc, true)))
                }
                // (the end of rows is their encoder's to write; an answer with no parts at all, its schema and the end)
                Some(Ok(Part::End(_))) => match (enc, sent) {
                    (Some(mut e), _) => (Bytes::from(e.step(None).map_err(w.err())?), None),
                    (None, false) => (Bytes::from(crate::answer::Encoding::with_schema(schema).step(None).map_err(w.err())?), None),
                    (None, true) => (Bytes::new(), None), // (bytes already written in Arrow end their own stream)
                },
                Some(Err(e)) => return Err(w.status(e)),
                None => return Err(w.status(anyhow::anyhow!("the answer stopped before its end"))),
            };
            Ok(Some((messages(bytes).map_err(w.err())?, (next, busy))))
        }
    });
    Box::pin(steps.map_ok(|data| futures::stream::iter(data.into_iter().map(Ok))).try_flatten())
}

/// How a piece of rows differs from the columns its answer announced, where it would be written wrong under them: another
/// count of columns, another name or type, or nulls in a column announced as having none. A column stricter than announced
/// (no nulls where they may be), and the schema's metadata (the cut mark is the announced schema's), are not differences.
fn unlike(piece: &RecordBatch, schema: &Schema) -> Option<String> {
    let fields = piece.schema_ref().fields();
    if fields.len() != schema.fields().len() {
        return Some(format!("{} columns where {} were announced", fields.len(), schema.fields().len()));
    }
    for ((got, said), column) in fields.iter().zip(schema.fields()).zip(piece.columns()) {
        if got.name() != said.name() || got.data_type() != said.data_type() {
            return Some(format!("{} {} where {} {} was announced", got.name(), got.data_type(), said.name(), said.data_type()));
        }
        if !said.is_nullable() && column.null_count() > 0 {
            return Some(format!("{} has nulls where it was announced as having none", said.name()));
        }
    }
    None
}

/// A script's or CALL's answer, run when its flight was asked for, until its ticket reads it (`KEPT_FOR`), with the query
/// memory its batches hold while it is kept. One lake's: a ticket read at another lake's door finds none (`answer`).
#[derive(Default)]
pub struct Kept(std::sync::Mutex<std::collections::HashMap<String, (Vec<RecordBatch>, crate::clock::Instant, MemoryReservation)>>);

impl crate::lake_state::LakeState for Kept {
    const NAME: &'static str = "flight_answers";
    const ABOUT: &'static str = "the answers of scripts and CALLs, kept for their Flight tickets to read until they expire";
    fn make() -> Self { Kept::default() }
}

/// Flight, as a door: what its lakes keep (`Kept`).
pub static FLIGHT: crate::registry::BuiltIn = crate::registry::BuiltIn { name: "flight", requires: &[], register: |r| r.section_mut::<crate::lake_state::Registered>().add::<Kept>() };

/// How long a kept answer waits for its ticket to read it.
const KEPT_FOR: std::time::Duration = std::time::Duration::from_secs(600);

/// Lets go of the kept answers older than `KEPT_FOR`, and with them their memory. `worked` calls it, so every Flight call that
/// runs work does.
fn prune_kept(answers: &Kept) { answers.0.lock().unwrap().retain(|_, (_, at, _)| at.elapsed() < KEPT_FOR); }

/// A write sent as SQL: a CREATE, INSERT, UPDATE, DELETE or ALTER (or a CALL). Returns the rows written. It runs as every
/// door runs a statement (`statement::run`): its `$name`s bound from the session (a Flight transaction's `DECLARE $x` is
/// one: audit 10-31 L9), its macros expanded, audited, checked against the caller's role.
async fn write(app: &App, who: crate::routines::Who, sql: &str) -> Result<i64, Status> {
    no_sql_transaction(sql)?;
    if !statement::is_write(sql) {
        return Err(refused("22023", "not a write statement"));
    }
    let req = crate::routines::Request { sql: sql.to_string(), ..Default::default() };
    let how = How { job: None, spread: None, after: None, stale: None };
    let (returning, w) = (crate::returning::of(sql).is_some(), Worded::of(&who.scope));
    Ok(match statement::run(app, req, how, who, &FlightWire).await.map_err(w.err())? {
        Answer::Done(v) => v["rows"].as_i64().unwrap_or(0),
        // (sent as an update, a write with RETURNING answers how many rows it wrote; a CALL's rows are its own)
        got if returning => rows_of(got).map_err(w.err())?.iter().map(|b| b.num_rows() as i64).sum(),
        _ => 0,
    })
}

/// BEGIN, COMMIT, ROLLBACK and SAVEPOINT in SQL are refused, with or without a transaction id: a
/// Flight SQL transaction is begun and ended by its own actions, as the protocol has it. Every statement of
/// the text is checked (`SELECT 1; COMMIT` is a script, and running it would commit).
fn no_sql_transaction(sql: &str) -> Result<(), Status> {
    match crate::routines::split(sql).iter().any(|one| crate::text::control(one).is_some()) {
        true => Err(refused("0A000", crate::txn::PROTOCOL_OWN)),
        false => Ok(()),
    }
}

/// The session of a transaction a Flight SQL call names (`transaction_id`, from BeginTransaction), its caller's
/// (`user`, as BeginTransaction named it). One with no transaction open (ended, timed out, or never begun) is refused by
/// name, never run outside a transaction. `at` is the node's sessions, whose book holds the transactions (none: none is open).
fn in_txn(at: Option<&crate::temp::Sessions>, user: &str, id: Option<&[u8]>) -> Result<Option<String>, Status> {
    let Some(id) = id else { return Ok(None) };
    let session = crate::temp::id(user, &String::from_utf8_lossy(id));
    match at.is_some_and(|at| crate::txn::held(at, &session)) {
        true => Ok(Some(session)),
        false => Err(refused("25P01", "no transaction is open under that transaction_id: it was ended, or never begun")),
    }
}

/// `f` in the session of the transaction the call names, when it names one (`in_txn`): its reads see the transaction's
/// snapshot and its own writes, as a POST /sql statement sent with its session does. Without one, `f` runs as it always has.
async fn in_session<F: std::future::Future>(session: Option<crate::temp::Named>, f: F) -> F::Output {
    match session {
        Some(s) => crate::temp::SESSION.scope(Some(s), f).await,
        None => f.await,
    }
}

/// A statement's ticket: its SQL, and the transaction it runs in first (`txn:<id>:`), if it has
/// one. A transaction id never has a colon (`fl-` and hex), so the first colon ends it.
fn handle(sql: &str, txn: Option<&[u8]>) -> Vec<u8> {
    match txn {
        Some(id) => format!("txn:{}:{sql}", String::from_utf8_lossy(id)).into_bytes(),
        None => sql.as_bytes().to_vec(),
    }
}

/// A ticket's transaction and SQL (`handle`'s form; the rest is as it was).
fn unhandle(handle: &[u8]) -> (Option<&[u8]>, &[u8]) {
    let split = handle.strip_prefix(b"txn:").and_then(|rest| rest.iter().position(|b| *b == b':').map(|i| (&rest[..i], &rest[i + 1..])));
    match split {
        Some((id, sql)) => (Some(id), sql),
        None => (None, handle),
    }
}

/// Appends batches to `table` through the log, pipelined: each is queued as it arrives and
/// answered with its ack when committed. `producer` + `first`: batch i is seq `first + i`.
/// Before each batch, a caller whose rights changed signs in again (`again`, `signed_again`) and the
/// writer is opened again as it is now, so a REVOKE, a DROP USER or a token's end stops a load at its
/// next batch (`writer.rs`), as it stops a COPY's next chunk and a Kafka client's next request. `who` is the call's caller.
fn append(app: &App, who: crate::auth::Principal, table: String, producer: String, first: u64, batches: impl Stream<Item = Result<RecordBatch, Status>> + Send + 'static, again: Option<Again>) -> Result<Out<PutResult>, Status> {
    let log = app.log.clone().ok_or_else(|| refused("25006", "read-only node"))?;
    if !producer.is_empty() && first == 0 {
        return Err(refused("22023", crate::log::SEQ_FROM_1)); // (0 is "nothing yet": its batch would be taken for a retry)
    }
    let (app, log2, table2) = (app.clone(), log.clone(), table.clone());
    let mut load = crate::writer::Load::new(&app, who.clone(), "Flight DoPut", &table); // (its line in the audit log, as its acks end)
    let mut who = Some(who); // (the caller, for its grants in the task below)
    let (acks_tx, mut acks_rx) = tokio::sync::mpsc::channel::<Result<crate::writer::Queued, Status>>(256);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel(); // (acks are small; a client may read them only at the end)
    let node = app.lake.node.clone();
    node.tasks.spawn_as(crate::auth::caller(), async move {
        let mut batches = std::pin::pin!(batches);
        // (a refusal is said as the writer's caller is told: `Worded`)
        let worded = |who: &Option<crate::auth::Principal>| who.as_ref().map_or(PLAIN, |w| Worded::of(&w.scope));
        let denied_as = |who: &Option<crate::auth::Principal>, e: anyhow::Error| worded(who).denied(e);
        // (a keyed table's rows replace their keys', and rows marked _deleted delete them: S11)
        let opened = |who: Option<crate::auth::Principal>| crate::writer::Writer::open(&app, who, &table, crate::rules::How::Load, false);
        let opened_or = |who: &Option<crate::auth::Principal>, w: Result<crate::writer::Writer, crate::writer::Refused>| match w {
            Ok(w) => Ok(w),
            Err(crate::writer::Refused::Rights(e)) => Err(denied_as(who, e)),
            Err(_) => Err(refused("42P01", format!("no table {table}"))), // (SQL's names: ADR-022)
        };
        let mut writer = match opened_or(&who, opened(who.clone()).await) {
            Ok(w) => w,
            Err(e) => {
                let _ = acks_tx.send(Err(e)).await;
                return;
            }
        };
        let mut i = 0;
        while let Some(b) = batches.next().await {
            // (who may do what changed since the last batch: signed in again, and the writer opened again as it is now)
            if let (Some(w), Some(a)) = (&who, &again) {
                let now = match signed_again(&app, w, a).await {
                    None => Ok(None),
                    Some(Ok(p)) => opened_or(&Some(p.clone()), opened(Some(p.clone())).await).map(|w| Some((p, w))),
                    Some(Err(e)) => Err(e),
                };
                match now {
                    Ok(None) => {}
                    Ok(Some((p, w))) => (who, writer) = (Some(p), w),
                    Err(e) => {
                        let _ = acks_tx.send(Err(e)).await;
                        break;
                    }
                }
            }
            let queued = match b {
                Ok(b) => {
                    // (the batch's rows, shaped for the table: a column it leaves out takes its DEFAULT)
                    let given: Vec<String> = b.schema().fields().iter().map(|f| f.name().clone()).collect();
                    let left_out = writer.rules().left_out(&given);
                    let (seq, prev) = if producer.is_empty() { (0, None) } else { (first + i, (i > 0).then(|| first + i - 1)) };
                    let src = crate::log::Src { producer: producer.clone(), seq, prev };
                    writer.put(crate::rules::Rows::Named(b, left_out), src).await.map_err(|r| match r {
                        crate::writer::Refused::Rights(e) => denied_as(&who, e),
                        r => worded(&who).status(anyhow::Error::from(r)),
                    })
                }
                Err(e) => Err(e),
            };
            let stop = queued.is_err();
            if acks_tx.send(queued).await.is_err() || stop {
                break;
            }
            i += 1;
        }
    });
    let (log, table) = (log2, table2);
    node.tasks.spawn_as(crate::auth::caller(), async move {
        while let Some(queued) = acks_rx.recv().await {
            let acked = match queued {
                Ok(crate::writer::Queued { ack, src, rows: batch }) => {
                    // (overtaken by the batch after it on the way to the leader, it goes again: `Log::sent_again`)
                    // (an ack's error is the log's, never a routine's: told as to anyone, as this task outlives the call)
                    let ack = log.sent_again(ack.await, &table, &src, &batch).await.map_err(PLAIN.err());
                    ack.map(|a| {
                        let mut a = serde_json::to_value(a).unwrap_or_default();
                        a["rows"] = batch.rows().num_rows().into();
                        PutResult { app_metadata: a.to_string().into_bytes().into() }
                    })
                }
                Err(e) => Err(e),
            };
            if let Err(e) = &acked {
                load.end(Some(e.message().to_string()));
            }
            let stop = acked.is_err();
            if tx.send(acked).is_err() || stop {
                break;
            }
        }
        if acks_rx.is_closed() && acks_rx.is_empty() {
            load.end(None); // (every batch taken; a client gone before the last ack leaves the load unended: failed)
        }
    });
    Ok(Box::pin(futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|r| (r, rx)) })))
}

/// A plain Flight ticket or command.
#[derive(Deserialize)]
struct Json {
    sql: Option<String>,
    table: Option<String>,
    after: Option<u64>,
    columns: Option<Vec<String>>,
    #[serde(default = "yes")]
    follow: bool,
}

fn yes() -> bool { true }

impl Json {
    fn parse(b: &[u8]) -> Option<Json> { b.first().filter(|c| **c == b'{').and_then(|_| serde_json::from_slice(b).ok()) }
}

/// A table's log as Flight data, from segment `after`: each commit's rows (just `columns`), then
/// a message with `{"after": N}`. Once `revoked` resolves (`rights::follow_until`), the stream ends with 28000.
async fn log_stream(w: Worded, app: App, table: String, after: Option<u64>, columns: Option<Vec<String>>, follow: bool, revoked: impl std::future::Future<Output = ()> + Send + 'static) -> Result<Out<FlightData>, Status> {
    let meta = app.lake.cat.meta(&table_key(&table)).await.map_err(w.err())?.ok_or_else(|| refused("42P01", format!("no table {table}")))?;
    let full = crate::answer::schema(&meta.logical_columns()).map_err(w.err())?;
    let pick: Vec<usize> = match &columns {
        Some(cols) => cols.iter().map(|c| full.index_of(c).map_err(|_| refused("42703", format!("no column {c}")))).collect::<Result<_, _>>()?,
        None => meta.sql_order().iter().filter_map(|c| full.index_of(c).ok()).collect(), // (SQL's order, as `SELECT *` reads them)
    };
    let schema = Arc::new(full.project(&pick).map_err(w.err())?);
    let after = after.unwrap_or_else(|| app.lake.visible());
    let hwm = app.lake.hwm.subscribe();
    let first = FlightDataEncoderBuilder::new().with_schema(schema.clone()).build(futures::stream::empty()).map_err(move |e| w.stream(e));
    let chunks = futures::stream::unfold((app, hwm, after, false), move |(app, mut hwm, mut after, done)| {
        let (table, schema, pick) = (table.clone(), schema.clone(), pick.clone());
        async move {
            loop {
                if done {
                    return None;
                }
                hwm.borrow_and_update();
                let now = app.lake.visible();
                if now > after || !follow {
                    let rows = crate::query::tail(&app.lake, &table, after, Some(now), false).await.map_err(w.err());
                    if follow && rows.as_ref().is_ok_and(|r| r.iter().all(|b| b.num_rows() == 0)) {
                        after = now; // (commits to other tables: nothing to send while following)
                        continue;
                    }
                    let chunk = rows.and_then(|rows| {
                        let rows = rows.iter().map(|b| b.project(&pick).map(crate::answer::compact)).collect::<Result<Vec<_>, _>>().map_err(w.err())?;
                        let mut data: Vec<Result<FlightData, Status>> = arrow_flight::utils::batches_to_flight_data(&schema, rows).map_err(w.err())?.into_iter().skip(1).map(Ok).collect(); // (the schema went first)
                        data.push(Ok(FlightData { app_metadata: format!("{{\"after\":{now}}}").into_bytes().into(), ..Default::default() }));
                        Ok(data)
                    });
                    let chunk = chunk.unwrap_or_else(|e| vec![Err(e)]);
                    return Some((futures::stream::iter(chunk), (app, hwm, now, !follow)));
                }
                hwm.changed().await.ok()?;
            }
        }
    });
    // (ended for its sign-in, the client is told why: a stream that just stops reads as the node's going away)
    let (ended, why) = tokio::sync::oneshot::channel();
    let revoked = async move {
        revoked.await;
        let _ = ended.send(());
    };
    let told = futures::stream::once(why).filter_map(|r| async move { r.ok().map(|()| Err(refused("28000", REVOKED))) }); // (the stream done first: nothing)
    Ok(Box::pin(first.chain(chunks.flatten()).take_until(revoked).chain(told)))
}

const REVOKED: &str = "this stream's sign-in no longer holds, or may no longer read the table's rows (a grant taken back, its user dropped, its session expired): sign in again";

/// The server's answers to `GetSqlInfo`.
static INFO: LazyLock<SqlInfoData> = LazyLock::new(|| {
    let mut b = SqlInfoDataBuilder::new();
    b.append(SqlInfo::FlightSqlServerName, "Pondra");
    b.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    b.append(SqlInfo::FlightSqlServerArrowVersion, "1.3");
    b.append(SqlInfo::FlightSqlServerReadOnly, false);
    b.append(SqlInfo::FlightSqlServerSql, true);
    b.append(SqlInfo::FlightSqlServerTransaction, SqlSupportedTransaction::Transaction as i32); // (transactions: BeginTransaction, EndTransaction; ADBC's autocommit off)
    b.build().expect("static SQL info")
});

/// A statement's FlightInfo: its schema, and a ticket to fetch it.
/// The kinds of table `CommandGetTables` lists.
fn table_types() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new("table_type", datafusion::arrow::datatypes::DataType::Utf8, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(datafusion::arrow::array::StringArray::from(vec!["TABLE", "VIEW"]))]).expect("a batch")
}

fn info(w: Worded, schema: &Schema, ticket: Vec<u8>, descriptor: FlightDescriptor) -> Result<Response<FlightInfo>, Status> {
    let info = FlightInfo::new().try_with_schema(schema).map_err(w.err())?.with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(ticket))).with_descriptor(descriptor);
    Ok(Response::new(info))
}

/// The Flight SQL service.
struct Sql(App);

#[tonic::async_trait]
impl FlightSqlService for Sql {
    type FlightService = Sql;

    async fn do_handshake(&self, req: Request<Streaming<HandshakeRequest>>) -> Result<Response<Out<HandshakeResponse>>, Status> {
        // (signed in by `Gate` already; here a token is handed back: the password when it is one, a user's
        // `pt_` token included, or anything on a node nothing locks; a session when a user signed in)
        let credential = crate::auth::Credential::of_header(req.metadata().get("authorization").and_then(|v| v.to_str().ok()));
        let crate::auth::Credential::Password { password, .. } = credential else { return Err(refused("28P01", "wrong user name or password")) };
        let open = self.0.open().await;
        // (a password set before #864 in a token's form is its user's, not a token: it gets a session, as any password does,
        // never itself back, which no later call would sign in with; 11-28 audit M1)
        let a_token = password.starts_with("pt_") && crate::users::who_at(&self.0.lake, &self.0.auth, &crate::auth::Credential::Token(password.clone()), false).await.is_some();
        let token = match self.0.auth.token_role(&password) {
            // (a user's token is handed back as itself, which every call checks again: a session made from it
            // would outlive a DROP TOKEN and the token's own end by the session's hours, 11-06 audit H2)
            Role::None if !open && a_token => match caller(&req) {
                who if who.role > Role::None => password,
                _ => return Err(refused("28P01", "wrong user name or password")),
            },
            Role::None if !open => match caller(&req) {
                who if who.role > Role::None => match crate::sso::check(&self.0.lake, &password).await {
                    Some(Ok(c)) => crate::users::session_of(&self.0.lake, &c).await, // (a provider's: its session names it, ADR-074 §5)
                    _ => crate::users::session(&self.0.lake, &who.name).await,
                }
                .map_err(Worded::of(&who.scope).err())?
                .0,
                _ => return Err(refused("28P01", "wrong user name or password")),
            },
            _ => password,
        };
        let mut res: Response<Out<HandshakeResponse>> = Response::new(Box::pin(futures::stream::iter([Ok(HandshakeResponse { protocol_version: 0, payload: token.clone().into_bytes().into() })])));
        if let Ok(v) = format!("Bearer {token}").parse() {
            res.metadata_mut().insert("authorization", v);
        }
        Ok(res)
    }

    async fn get_flight_info_statement(&self, q: CommandStatementQuery, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        let role = allowed(&self.0, &req, Role::Read)?;
        no_sql_transaction(&q.query)?;
        let txn = q.transaction_id.as_deref(); // (the transaction the statement runs in, if it names one)
        let who = crate::routines::Who::signed(caller(&req), role, false); // (planned for its sign-in)
        let session = in_txn(crate::temp::sessions(&self.0.lake).as_deref(), who.name(), txn)?;
        let w = Worded::of(&who.scope);
        // (what its answer will be, read in the language of the session it runs in, as its stream is: 11-13 audit L3; the
        // ticket keeps the text as sent, which `statement::run` reads)
        let described = in_session(crate::temp::named(&self.0.lake, session.clone()), async { statement::describe(&self.0, &q.query, &who.scope).await.map_err(w.err()) }).await?;
        match described {
            // A CALL (or DO), a write with RETURNING, or a script (several statements can't be planned): run now, as every
            // door runs one; the ticket reads back what it answered.
            statement::Described::Runs => kept(&self.0, &q.query, who, session, req.into_inner()).await,
            statement::Described::Count => {
                // A write sent as a query (DB-API's `execute`): done now; the ticket reads back the count.
                let (app, sql) = (self.0.clone(), q.query.clone());
                let rows = worked(w, app.lake.clone(), crate::temp::named(&app.lake, session), async move { write(&app, who, &sql).await }).await?;
                let ticket = TicketStatementQuery { statement_handle: format!("rows:{rows}").into_bytes().into() };
                info(w, &crate::answer::arrow_schema(&rows_schema()), ticket.as_any().encode_to_vec(), req.into_inner())
            }
            // A query: planned here, and run by its ticket.
            statement::Described::Rows(schema) => {
                let ticket = TicketStatementQuery { statement_handle: handle(&q.query, txn).into() };
                info(w, &schema, ticket.as_any().encode_to_vec(), req.into_inner())
            }
        }
    }

    async fn do_get_statement(&self, t: TicketStatementQuery, req: Request<Ticket>) -> Result<Response<Out<FlightData>>, Status> {
        let role = allowed(&self.0, &req, Role::Read)?;
        let ((txn, sql), w) = (unhandle(&t.statement_handle), worded(&req));
        let sql = String::from_utf8(sql.to_vec()).map_err(w.err())?;
        let app = self.0.clone();
        let who = crate::routines::Who::signed(caller(&req), role, false);
        let session = in_txn(crate::temp::sessions(&self.0.lake).as_deref(), who.name(), txn)?;
        // (boxed: a statement's future is large, and each layer of `answered`'s and `worked`'s would copy it by value)
        answered(w, app.lake.clone(), crate::temp::named(&app.lake, session), Box::pin(async move { answer(&app, &sql, who).await })).await
    }

    async fn do_action_begin_transaction(&self, _: ActionBeginTransactionRequest, req: Request<Action>) -> Result<ActionBeginTransactionResult, Status> {
        allowed(&self.0, &req, Role::Read)?;
        let w = worded(&req);
        let id = format!("fl-{}", uuid::Uuid::new_v4().simple()); // (the client's handle; its session is the caller's own, named by it)
        let session = crate::temp::id(&caller(&req).name, &id);
        if let Some(at) = crate::temp::sessions(&self.0.lake) {
            at.with(&session, false, |_| Ok(())).map_err(w.err())?; // (held as a session: an idle one ends, its transaction rolled back, as `temp::reap` does)
        }
        crate::temp::SESSION.scope(crate::temp::named(&self.0.lake, Some(session)), crate::txn::protocol(&self.0, "BEGIN")).await.map_err(w.err())?;
        Ok(ActionBeginTransactionResult { transaction_id: id.into_bytes().into() })
    }

    async fn do_action_end_transaction(&self, q: ActionEndTransactionRequest, req: Request<Action>) -> Result<(), Status> {
        allowed(&self.0, &req, Role::Read)?;
        let word = match EndTransaction::try_from(q.action) {
            Ok(EndTransaction::Commit) => "COMMIT",
            Ok(EndTransaction::Rollback) => "ROLLBACK",
            _ => return Err(refused("22023", "EndTransaction: commit or rollback")),
        };
        let session = in_txn(crate::temp::sessions(&self.0.lake).as_deref(), &caller(&req).name, Some(&q.transaction_id))?.unwrap_or_default();
        // (no statement text: COMMIT and ROLLBACK take none, only BEGIN's modes do)
        let (app, w) = (self.0.clone(), worded(&req));
        let home = crate::temp::named(&app.lake, Some(session));
        let out = worked(w, app.lake.clone(), home.clone(), async move { crate::txn::protocol(&app, word).await.map_err(w.err()) }).await;
        // (the session ends with its transaction, committed or not)
        if let Some(n) = &home {
            n.at.end(&n.name);
        }
        let (tag, _) = out?;
        if word == "COMMIT" && tag == "ROLLBACK" {
            // (a failed transaction's COMMIT rolls back, as in Postgres: a client must learn it did not commit)
            return Err(refused("25P02", "the transaction had failed, so it was rolled back, not committed"));
        }
        Ok(())
    }

    async fn do_put_statement_update(&self, cmd: CommandStatementUpdate, req: Request<PeekableFlightDataStream>) -> Result<i64, Status> {
        let role = allowed(&self.0, &req, Role::Write)?;
        let (app, sql) = (self.0.clone(), cmd.query.clone());
        let who = crate::routines::Who::signed(caller(&req), role, false);
        let session = in_txn(crate::temp::sessions(&app.lake).as_deref(), who.name(), cmd.transaction_id.as_deref())?;
        worked(Worded::of(&who.scope), app.lake.clone(), crate::temp::named(&app.lake, session), async move { write(&app, who, &sql).await }).await
    }

    async fn do_put_statement_ingest(&self, cmd: CommandStatementIngest, req: Request<PeekableFlightDataStream>) -> Result<i64, Status> {
        allowed(&self.0, &req, Role::Write)?;
        if cmd.transaction_id.is_some() {
            // (an ingest appends through the log: its rows would commit at once, not with the transaction)
            return Err(refused("0A000", "an ingest inside a transaction isn't taken yet: ingest outside it, or INSERT the rows in it"));
        }
        let table = match cmd.schema.as_deref() {
            Some(schema) if !schema.is_empty() => crate::text::join(schema, &cmd.table), // (ADBC's db_schema_name)
            _ => cmd.table.clone(),
        };
        let again = req.extensions().get::<Again>().cloned(); // (signed in again as its rights change: `append`)
        let who = caller(&req); // (its sign-in)
        let w = Worded::of(&who.scope);
        let mut batches = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(req.into_inner().map_err(Into::into)).map_err(move |e| w.stream(e)).peekable();
        let mut exists = self.0.lake.cat.meta(&table_key(&table)).await.map_err(w.err())?.is_some();
        crate::writer::may(Some(&who), &crate::auth::catalog_name(&table), None, false).map_err(|e| {
            crate::writer::Load::refused(&self.0, who.clone(), "Flight DoPut", &table, &e); // (in the audit log, as every refusal at a door is)
            w.denied(e)
        })?; // (the row doors' one check)
        // ADBC's modes: create (fail if there), append (fail if not), replace, create_append.
        use arrow_flight::sql::{TableExistsOption as IfThere, TableNotExistOption as IfNot};
        let options = cmd.table_definition_options.unwrap_or_default();
        match (exists, IfThere::try_from(options.if_exists), IfNot::try_from(options.if_not_exist)) {
            (true, Ok(IfThere::Fail), _) => return Err(refused("42P07", format!("{table} exists (mode create): append to it, or replace it"))),
            (true, Ok(IfThere::Replace), _) => {
                crate::rights::may(&who, crate::rights::Action::Define, crate::rights::Object::Table(&table)).map_err(|e| w.denied(e))?; // (replacing it)
                let drop = crate::write::parse(&format!("DROP TABLE {}", crate::write::sql_name(&table))).ok_or_else(|| refused("XX000", "DROP TABLE"))?;
                crate::write::on_node(&self.0, drop, None, &who).await.map_err(w.err())?;
                exists = false;
            }
            (false, _, Ok(IfNot::Fail)) => return Err(refused("42P01", format!("no table {table} (mode append): create it first, or use create_append"))),
            _ => {}
        }
        if !exists {
            // ADBC's create modes: a table from the stream's schema (strings as Utf8, times in µs).
            crate::rights::may(&who, crate::rights::Action::Define, crate::rights::Object::Table(&table)).map_err(|e| w.denied(e))?; // (creating it)
            let schema = match std::pin::Pin::new(&mut batches).peek().await {
                Some(Ok(b)) => b.schema(),
                _ => return Err(refused("22023", "no rows to take the table's columns from")),
            };
            let columns: Vec<(String, String)> = schema.fields().iter().map(|f| (f.name().clone(), crate::answer::type_name(f.data_type()))).collect();
            crate::write::define(&self.0, &table, &serde_json::json!(columns).to_string()).await.map_err(w.err())?;
        }
        let mut acks = append(&self.0, who, table, String::new(), 0, batches, again)?;
        let mut rows = 0i64;
        while let Some(ack) = acks.next().await {
            let ack: serde_json::Value = serde_json::from_slice(&ack?.app_metadata).unwrap_or_default();
            rows += ack["rows"].as_i64().unwrap_or(0);
        }
        Ok(rows)
    }

    async fn do_put_fallback(&self, req: Request<PeekableFlightDataStream>, _: Any) -> Result<Response<Out<PutResult>>, Status> {
        allowed(&self.0, &req, Role::Write)?;
        let again = req.extensions().get::<Again>().cloned(); // (signed in again as its rights change: `append`)
        let who = caller(&req); // (its sign-in)
        let w = Worded::of(&who.scope);
        // A path descriptor: [table] or [table, producer, first seq].
        let mut input = req.into_inner();
        let first = std::pin::Pin::new(&mut input).peek().await.cloned().transpose()?.and_then(|d| d.flight_descriptor);
        let path = first.map(|d| d.path).unwrap_or_default();
        let (table, producer, seq) = match &path[..] {
            [t] => (t.clone(), String::new(), 0),
            [t, p, s] => (t.clone(), p.clone(), s.parse().map_err(|_| refused("22023", "the first seq is a number"))?),
            _ => return Err(refused("22023", "DoPut to a path: [table] or [table, producer, first seq]")),
        };
        crate::writer::may(Some(&who), &crate::auth::catalog_name(&table), None, false).map_err(|e| {
            crate::writer::Load::refused(&self.0, who.clone(), "Flight DoPut", &table, &e); // (in the audit log, as every refusal at a door is)
            w.denied(e)
        })?; // (the row doors' one check, before a batch is read)
        let batches = arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(input.map_err(Into::into)).map_err(move |e| w.stream(e));
        Ok(Response::new(append(&self.0, who, table, producer, seq, batches, again)?))
    }

    async fn get_flight_info_sql_info(&self, q: CommandGetSqlInfo, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        info(worded(&req), q.clone().into_builder(&INFO).schema().as_ref(), q.as_any().encode_to_vec(), req.into_inner())
    }

    async fn do_get_sql_info(&self, q: CommandGetSqlInfo, req: Request<Ticket>) -> Result<Response<Out<FlightData>>, Status> {
        let (b, w) = (q.into_builder(&INFO), worded(&req));
        let (schema, batch) = (b.schema(), b.build().map_err(w.err())?);
        Ok(Response::new(send(w, schema, vec![batch])))
    }

    async fn get_flight_info_catalogs(&self, q: CommandGetCatalogs, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        info(worded(&req), &q.clone().into_builder().schema(), q.as_any().encode_to_vec(), req.into_inner())
    }

    async fn do_get_catalogs(&self, q: CommandGetCatalogs, req: Request<Ticket>) -> Result<Response<Out<FlightData>>, Status> {
        allowed(&self.0, &req, Role::Read)?;
        let (mut b, w) = (q.into_builder(), worded(&req));
        b.append(crate::ddl::lake_name(&self.0.lake));
        Ok(Response::new(send(w, b.schema(), vec![b.build().map_err(w.err())?])))
    }

    async fn get_flight_info_schemas(&self, q: CommandGetDbSchemas, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        info(worded(&req), &q.clone().into_builder().schema(), q.as_any().encode_to_vec(), req.into_inner())
    }

    async fn do_get_schemas(&self, q: CommandGetDbSchemas, req: Request<Ticket>) -> Result<Response<Out<FlightData>>, Status> {
        allowed(&self.0, &req, Role::Read)?;
        let (mut b, w) = (q.into_builder(), worded(&req));
        for schema in crate::ddl::schemas(&self.0.lake).await.map_err(w.err())? {
            b.append(crate::ddl::lake_name(&self.0.lake), schema);
        }
        Ok(Response::new(send(w, b.schema(), vec![b.build().map_err(w.err())?])))
    }

    async fn get_flight_info_table_types(&self, q: CommandGetTableTypes, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        info(worded(&req), &table_types().schema(), q.as_any().encode_to_vec(), req.into_inner())
    }

    async fn do_get_table_types(&self, _: CommandGetTableTypes, req: Request<Ticket>) -> Result<Response<Out<FlightData>>, Status> {
        allowed(&self.0, &req, Role::Read)?;
        let types = table_types();
        Ok(Response::new(send(worded(&req), types.schema(), vec![types])))
    }

    async fn get_flight_info_tables(&self, q: CommandGetTables, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        info(worded(&req), &q.clone().into_builder().schema(), q.as_any().encode_to_vec(), req.into_inner())
    }

    async fn do_get_tables(&self, q: CommandGetTables, req: Request<Ticket>) -> Result<Response<Out<FlightData>>, Status> {
        allowed(&self.0, &req, Role::Read)?;
        let (mut b, lake, scope) = (q.into_builder(), &self.0.lake, caller(&req).scope);
        let w = Worded::of(&scope);
        // (the catalog's one listing: the tables and views it may read, and of one granted in part those columns, S27)
        let here = crate::ddl::lake_name(lake);
        for o in crate::ddl::listed_for(lake, &scope).await.map_err(w.err())?.into_iter().filter(|o| o.lake == here) {
            match o.meta.is_some() {
                true => {
                    let columns = crate::answer::schema(&o.columns()).map_err(w.err())?; // (SQL's order)
                    b.append(&here, &o.schema, &o.name, "TABLE", &columns).map_err(w.err())?;
                }
                false => {
                    let named = o.named(&here);
                    if let Ok(columns) = plan_schema(&self.0, &format!("SELECT * FROM {}", crate::write::sql_name(&named)), &scope).await {
                        let columns = Schema::new(columns.fields().iter().filter(|f| o.reads(f.name())).cloned().collect::<Vec<_>>());
                        b.append(&here, &o.schema, &o.name, "VIEW", &columns).map_err(w.err())?;
                    }
                }
            }
        }
        Ok(Response::new(send(w, b.schema(), vec![b.build().map_err(w.err())?])))
    }

    async fn register_sql_info(&self, _: i32, _: &SqlInfo) {}
}

/// The actions Pondra takes (`ListActions` lists exactly these). Any other is refused by name.
const ACTIONS: [(&str, &str); 2] = [
    ("BeginTransaction", "Begins a transaction: Request Message: ActionBeginTransactionRequest; Response Message: ActionBeginTransactionResult"),
    ("EndTransaction", "Commits or rolls back a transaction: Request Message: ActionEndTransactionRequest; Response Message: N/A"),
];

/// Plain Flight in front of Flight SQL: JSON tickets and commands are ours, the rest is Flight
/// SQL's (its messages are protobuf, never `{`).
struct Door(Sql);

#[tonic::async_trait]
impl FlightService for Door {
    type HandshakeStream = Out<HandshakeResponse>;
    type ListFlightsStream = Out<FlightInfo>;
    type DoGetStream = Out<FlightData>;
    type DoPutStream = Out<PutResult>;
    type DoActionStream = Out<arrow_flight::Result>;
    type ListActionsStream = Out<ActionType>;
    type DoExchangeStream = Out<FlightData>;

    async fn handshake(&self, req: Request<Streaming<HandshakeRequest>>) -> Result<Response<Self::HandshakeStream>, Status> { self.0.handshake(req).await }

    async fn list_flights(&self, req: Request<Criteria>) -> Result<Response<Self::ListFlightsStream>, Status> {
        let who = caller(&req);
        crate::auth::WHO.scope(who, async move {
            let (app, who) = (&self.0 .0, caller(&req));
            allowed(app, &req, Role::Read)?;
            let (w, mut infos) = (Worded::of(&who.scope), vec![]);
            // (each a flight of `SELECT *`: listed for a table it may read every column and row of (`Listed::whole`), as its
            // ticket would be refused naming none for one granted in part, and its info would be: 11-08 audit M6)
            let here = crate::ddl::lake_name(&app.lake);
            for o in crate::ddl::listed_for(&app.lake, &who.scope).await.map_err(w.err())?.into_iter().filter(|o| o.lake == here && o.meta.is_some() && o.whole) {
                let table = o.named(&here);
                // (the schema its ticket streams, planned as DoGet runs it: a table's strings are Utf8View, not the table's Utf8)
                let sql = format!("SELECT * FROM {}", crate::write::sql_name(&table));
                let ticket = serde_json::json!({"sql": sql}).to_string();
                let schema = plan_schema(app, &sql, &who.scope).await.map_err(w.err())?;
                infos.push(Ok(FlightInfo::new().try_with_schema(&schema).map_err(w.err())?.with_endpoint(FlightEndpoint::new().with_ticket(Ticket::new(ticket))).with_descriptor(FlightDescriptor::new_path(vec![table]))));
            }
            Ok(Response::new(Box::pin(futures::stream::iter(infos)) as Self::ListFlightsStream))
        }).await
    }

    async fn get_flight_info(&self, req: Request<FlightDescriptor>) -> Result<Response<FlightInfo>, Status> {
        let who = caller(&req);
        crate::auth::WHO.scope(who, async move {
            let Some(json) = Json::parse(&req.get_ref().cmd) else { return self.0.get_flight_info(req).await.map_err(coded) };
            let (app, who) = (&self.0 .0, caller(&req));
            let role = allowed(app, &req, Role::Read)?;
            let w = Worded::of(&who.scope);
            let schema = match (&json.sql, &json.table) {
                // What its ticket answers (`do_get`, `query`): it reads only, and is described as Flight SQL's statement is,
                // in the session's language (`statement::describe`: 11-30 audit M5)
                // (boxed, as each future below: one held inline would grow this call's, which is moved whole as it goes)
                (Some(sql), _) => match Box::pin(statement::describe(app, sql, &who.scope)).await.map_err(w.err())? {
                    // (a query reads only unless it moves a sequence; the rest is checked as its ticket is, before it runs)
                    statement::Described::Rows(schema) if !crate::seq::calls(sql) => schema.as_ref().clone(),
                    described => {
                        reads_only(sql).map_err(w.err())?;
                        match described {
                            statement::Described::Rows(schema) => schema.as_ref().clone(),
                            // several statements, a SET, a SHOW: known only by running it, so run now, read only, as Flight
                            // SQL's info runs one (`kept`); its info's ticket reads back that answer, and the JSON ticket isn't run again
                            _ => return Box::pin(crate::auth::reading(kept(app, sql, crate::routines::Who::signed(who, role, false), None, req.into_inner()))).await,
                        }
                    }
                },
                (None, Some(table)) => {
                    // Its schema names every column: a user needs SELECT on all of them, as its log stream does (checked before the table is looked up, so an unreadable one isn't told apart).
                    crate::rights::may(&who, crate::rights::Action::SelectAll, crate::rights::Object::Table(table)).map_err(|e| w.denied(e))?;
                    let meta = app.lake.cat.meta(&table_key(table)).await.map_err(w.err())?.ok_or_else(|| refused("42P01", format!("no table {table}")))?;
                    let full = crate::answer::schema(&meta.logical_columns()).map_err(w.err())?;
                    let order = meta.sql_order(); // (no columns asked: SQL's order, as the log stream sends them)
                    let pick = json.columns.as_ref().unwrap_or(&order).iter().filter_map(|c| full.index_of(c).ok()).collect::<Vec<_>>();
                    full.project(&pick).map_err(w.err())?
                }
                _ => return Err(refused("22023", "{\"sql\": …} or {\"table\": …}")),
            };
            let cmd = req.get_ref().cmd.to_vec();
            info(w, &schema, cmd, req.into_inner())
        }).await
    }

    // (Not taken, refused by name: the protocol's default says only "Not yet implemented")
    async fn poll_flight_info(&self, _req: Request<FlightDescriptor>) -> Result<Response<PollInfo>, Status> {
        Err(refused("0A000", "PollFlightInfo: Pondra doesn't take it; GetFlightInfo answers at once"))
    }

    async fn get_schema(&self, _req: Request<FlightDescriptor>) -> Result<Response<SchemaResult>, Status> {
        Err(refused("0A000", "GetSchema: Pondra doesn't take it; GetFlightInfo gives a statement's or a table's schema"))
    }

    async fn do_get(&self, req: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        let who = caller(&req);
        crate::auth::WHO.scope(who, async move {
            let Some(json) = Json::parse(&req.get_ref().ticket) else { return coded_stream(self.0.do_get(req).await) };
            let (app, signed) = (&self.0 .0, caller(&req));
            let role = allowed(app, &req, Role::Read)?;
            let w = Worded::of(&signed.scope);
            match (json.sql, json.table) {
                (Some(sql), _) => {
                    let app = app.clone();
                    let who = crate::routines::Who::signed(signed, role, false);
                    answered(w, app.lake.clone(), None, Box::pin(async move { query(&app, &sql, who).await })).await
                }
                (None, Some(table)) => {
                    let name = crate::auth::catalog_name(&table);
                    crate::rights::may(&signed, crate::rights::Action::SelectAll, crate::rights::Object::Table(&name)).map_err(|e| w.denied(e))?; // (a stream of rows: every column, as `/watch` needs)
                    // (the rows come after this call's scope has ended: its sign-in is checked again, and the table's whole rows
                    // with it, so a REVOKE, a DROP USER or a session's end stops them with its commit, as at `/watch`: 11-03 audit H1)
                    let header = req.metadata().get("authorization").and_then(|v| v.to_str().ok()).map(String::from);
                    let revoked = crate::rights::follow_until(app.clone(), Some(signed), crate::auth::operator(), header, move |p| {
                        crate::rights::may(p, crate::rights::Action::SelectAll, crate::rights::Object::Table(&name)).is_ok()
                    });
                    Ok(Response::new(log_stream(w, app.clone(), table, json.after, json.columns, json.follow, revoked).await?))
                }
                _ => Err(refused("22023", "{\"sql\": …} or {\"table\": …}")),
            }
        }).await
    }

    async fn do_put(&self, req: Request<Streaming<FlightData>>) -> Result<Response<Self::DoPutStream>, Status> {
        let who = caller(&req);
        crate::auth::WHO.scope(who, async move { coded_stream(self.0.do_put(req).await) }).await
    }

    async fn do_action(&self, req: Request<Action>) -> Result<Response<Self::DoActionStream>, Status> {
        // (refused here, before the protocol decodes the body: its own decoding answers a body it can't unpack INVALID_ARGUMENT)
        let action = req.get_ref().r#type.clone();
        if !ACTIONS.iter().any(|(name, _)| *name == action) {
            return Err(refused("0A000", format!("DoAction {action}: Pondra doesn't take it (its actions: BeginTransaction, EndTransaction)")));
        }
        let who = caller(&req);
        crate::auth::WHO.scope(who, async move { self.0.do_action(req).await }).await
    }

    async fn list_actions(&self, _req: Request<Empty>) -> Result<Response<Self::ListActionsStream>, Status> {
        let actions = ACTIONS.map(|(name, about)| Ok::<_, Status>(ActionType { r#type: name.into(), description: about.into() }));
        Ok(Response::new(Box::pin(futures::stream::iter(actions)) as Self::ListActionsStream))
    }

    async fn do_exchange(&self, _req: Request<Streaming<FlightData>>) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(refused("0A000", "DoExchange: Pondra doesn't take it; DoGet and DoPut are its streams"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, StringArray, StringViewArray};
    use datafusion::arrow::compute::{cast, concat_batches};
    use futures::TryStreamExt;

    fn dictionary() -> DataType { DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)) }

    /// `rows` rows: an integer, and a text of about 40 bytes, so a batch of several pieces of Arrow.
    fn wide(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false), Field::new("s", DataType::Utf8, true)]));
        let ints: ArrayRef = Arc::new(datafusion::arrow::array::Int64Array::from_iter_values(0..rows as i64));
        let texts: ArrayRef = Arc::new(StringArray::from_iter_values((0..rows).map(|i| format!("row {i} with a little padding text"))));
        RecordBatch::try_new(schema, vec![ints, texts]).expect("a batch")
    }

    #[test]
    fn messages_of_the_pieces_are_the_answer() -> anyhow::Result<()> {
        let batch = wide(300_000);
        let pieces = crate::answer::piece_rows(&batch);
        assert!(pieces.len() > 1, "a few MB of Arrow: {} pieces", pieces.len());
        let mut enc = crate::answer::Encoding::new(Some("arrow"));
        let mut ipc = vec![];
        for piece in &pieces {
            ipc.extend(enc.step(Some(piece))?);
        }
        ipc.extend(enc.step(None)?);
        let back = arrow_flight::utils::flight_data_to_batches(&messages(Bytes::from(ipc))?)?;
        let rows = concat_batches(&back[0].schema(), &back)?;
        assert_eq!(rows.num_rows(), batch.num_rows());
        for (a, b) in rows.columns().iter().zip(batch.columns()) {
            assert_eq!(a.to_data(), b.to_data());
        }
        Ok(())
    }

    #[test]
    fn a_piece_cut_mid_message_is_an_error() -> anyhow::Result<()> {
        let mut enc = crate::answer::Encoding::new(Some("arrow"));
        let piece = enc.step(Some(&wide(1000)))?;
        assert_eq!(messages(Bytes::from(piece.clone()))?.len(), 2, "the schema and the batch");
        for cut in [5, piece.len() / 2, piece.len() - 1] {
            assert!(messages(Bytes::from(piece[..cut].to_vec())).is_err(), "cut at {cut} of {}", piece.len());
        }
        Ok(())
    }

    #[tokio::test]
    async fn rows_go_with_the_announced_types_and_an_empty_answer_with_its_columns() -> anyhow::Result<()> {
        let dict = dictionary();
        let plan = Schema::new(vec![Field::new("d", dict.clone(), false), Field::new("s", DataType::Utf8View, false)]);
        let schema = Arc::new(crate::answer::arrow_schema(&plan));
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let view: ArrayRef = Arc::new(StringViewArray::from(vec!["x", "y"]));
        let batch = RecordBatch::try_new(Arc::new(plan), vec![cast(&strings, &dict)?, view])?;
        let names_and_types = |s: &Schema| s.fields().iter().map(|f| (f.name().clone(), f.data_type().clone())).collect::<Vec<_>>();

        let sent: Vec<FlightData> = flown(PLAIN, rows_answer(schema.clone(), vec![batch]), crate::node_state::NodeState::unhosted().drain.busy()).try_collect().await?;
        let streamed = arrow_flight::utils::flight_data_to_batches(&sent)?;
        assert_eq!(names_and_types(streamed[0].schema().as_ref()), names_and_types(&schema));
        assert_eq!(streamed[0].column(0).data_type(), &DataType::Utf8, "a dictionary arrives as its values");

        let empty: Vec<FlightData> = flown(PLAIN, rows_answer(schema.clone(), vec![]), crate::node_state::NodeState::unhosted().drain.busy()).try_collect().await?;
        assert_eq!(empty.len(), 1, "the schema alone");
        assert_eq!(names_and_types(&Schema::try_from(&empty[0])?), names_and_types(&schema));
        Ok(())
    }

    #[test]
    fn rows_are_refused_only_where_their_announced_columns_would_write_them_wrong() -> anyhow::Result<()> {
        use datafusion::arrow::array::Int64Array;
        let field = |name: &str, nullable| Field::new(name, DataType::Int64, nullable);
        let batch = |f: Field, v: Vec<Option<i64>>| RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![Arc::new(Int64Array::from(v)) as ArrayRef]);
        let announced = |f: Field| Schema::new_with_metadata(vec![f], [("pondra.cut".to_string(), "10".to_string())].into());
        assert!(unlike(&batch(field("a", false), vec![Some(1)])?, &announced(field("a", true))).is_none(), "stricter than announced, and the cut mark only on the announced schema");
        assert!(unlike(&batch(field("a", true), vec![Some(1)])?, &announced(field("a", false))).is_none(), "may have nulls, has none");
        assert!(unlike(&batch(field("a", true), vec![None])?, &announced(field("a", false))).is_some(), "nulls where none were announced");
        assert!(unlike(&batch(field("b", true), vec![Some(1)])?, &announced(field("a", true))).is_some(), "another name");
        let int32 = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)])), vec![Arc::new(datafusion::arrow::array::Int32Array::from(vec![1])) as ArrayRef])?;
        assert!(unlike(&int32, &announced(field("a", true))).is_some(), "another type");
        assert!(unlike(&batch(field("a", true), vec![Some(1)])?, &Schema::new(vec![field("a", true), field("b", true)])).is_some(), "another count");
        Ok(())
    }

    #[tokio::test]
    async fn a_kept_answer_streams_the_messages_its_rows_would_make() -> anyhow::Result<()> {
        let dict = dictionary();
        let plan = Schema::new(vec![Field::new("d", dict.clone(), false), Field::new("s", DataType::Utf8View, false)]);
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let view: ArrayRef = Arc::new(StringViewArray::from(vec!["x", "y"]));
        let batch = RecordBatch::try_new(Arc::new(plan), vec![cast(&strings, &dict)?, view])?;
        let kept = crate::answer::render(&[batch.clone()], Some("arrow"), &|_| None)?;
        let a: Vec<FlightData> = flown(PLAIN, kept_bytes(kept), crate::node_state::NodeState::unhosted().drain.busy()).try_collect().await?;
        let b: Vec<FlightData> = flown(PLAIN, rows_answer(Arc::new(first_announced(&[batch.clone()])), vec![batch]), crate::node_state::NodeState::unhosted().drain.busy()).try_collect().await?;
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(&b) {
            assert_eq!(x.data_header, y.data_header);
            assert_eq!(x.data_body, y.data_body);
        }
        let back = arrow_flight::utils::flight_data_to_batches(&a)?;
        assert_eq!(back.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        Ok(())
    }

    /// A statement whose answer went to Flight in pieces and that then fails (its commit, say) ends the stream with its
    /// own SQLSTATE, as one that fails before its rows does: a 40001 reaches the client as 40001, which it retries, not
    /// as XX000 (11-30 audit L3: Flight's `End` turned the error into text and back).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_whose_statement_fails_after_its_rows_ends_with_its_code() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!("pondra-flight-ended-{}", uuid::Uuid::new_v4()));
        let lake = crate::store::Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
        let ctx = datafusion::prelude::SessionContext::new();
        let plan = ctx.sql("SELECT v FROM generate_series(1, 3000000) AS g(v)").await?.create_physical_plan().await?; // (past `stream_bytes`)
        let task = ctx.task_ctx();
        let statement = async move {
            let armed = crate::query::arm(Some("arrow"));
            let kept = crate::query::collect_or_send(plan, task).await?;
            drop(armed);
            anyhow::ensure!(kept.is_empty() && crate::query::handed().is_some(), "its rows went to the door in pieces");
            Err::<crate::answer::Answer, _>(crate::codes::coded("40001", "the commit met another transaction's"))
        };
        let sent = answered(PLAIN, lake.clone(), None, statement).await?.into_inner();
        let got: Vec<Result<FlightData, Status>> = sent.collect().await;
        let rows = got.iter().filter(|d| d.is_ok()).count();
        let end = got.last().and_then(|d| d.as_ref().err()).expect("the stream ends with the statement's error");
        assert!(rows > 1, "rows came first: {rows}");
        assert_eq!(end.metadata().get("x-pondra-sqlstate").and_then(|v| v.to_str().ok()), Some("40001"), "{end:?}");
        assert!(end.message().contains("the commit met another transaction's"), "{end:?}");
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn coded_gives_a_status_its_sqlstate_by_its_code_and_keeps_its_own() {
        let header = |s: Status| s.metadata().get("x-pondra-sqlstate").unwrap().to_str().unwrap().to_string();
        assert_eq!(header(coded(Status::unimplemented("no"))), "0A000");
        assert_eq!(header(coded(Status::permission_denied("no"))), "42501");
        let mut own = Status::unimplemented("no");
        own.metadata_mut().insert("x-pondra-sqlstate", tonic::metadata::MetadataValue::from_static("42P01"));
        assert_eq!(header(coded(own)), "42P01");
    }

    #[test]
    fn a_syntax_error_carries_its_position_in_its_header() {
        let position = |e: anyhow::Error| Worded(true).status(e).metadata().get("x-pondra-position").map(|v| v.to_str().unwrap().to_string());
        assert_eq!(position(crate::codes::At::on(crate::codes::coded("42601", "syntax error: x"), 15)).as_deref(), Some("15"));
        assert_eq!(position(crate::codes::coded("42601", "syntax error: x")), None, "an error with no place carries none");
    }

    #[test]
    fn no_sql_transaction_refuses_a_transaction_word_in_any_statement() {
        for sql in ["SELECT 1; COMMIT", "select 1;\nrollback", "BEGIN; SELECT 1"] {
            assert!(no_sql_transaction(sql).is_err(), "{sql:?} runs a transaction word");
        }
        for sql in ["SELECT 1", "SELECT 'COMMIT'", "SELECT 1; SELECT 2"] {
            assert!(no_sql_transaction(sql).is_ok(), "{sql:?} runs none");
        }
    }

    /// A call's errors are worded for its caller (`Worded`): a routine's lines in full to a caller shown code, without their
    /// text to any other, and as to the latter where no request is there to ask (`PLAIN`).
    #[test]
    fn a_calls_errors_are_worded_for_its_caller() {
        let e = || anyhow::anyhow!("ValueError: bad row\n  line 3: rate = 42");
        assert_eq!(Worded::of(&crate::rights::Scope::everything()).status(e()).message(), "ValueError: bad row\n  line 3: rate = 42");
        assert_eq!(Worded::of(&crate::rights::Scope::nothing()).status(e()).message(), "ValueError: bad row\n  line 3");
        assert_eq!(PLAIN.status(e()).message(), "ValueError: bad row\n  line 3");
        assert_eq!(PLAIN.status(e()).metadata().get("x-pondra-sqlstate").unwrap(), crate::codes::of(&e()));
    }

    #[test]
    fn stream_status_of_an_arrow_error_carries_a_sqlstate() {
        let e = FlightError::Arrow(datafusion::arrow::error::ArrowError::ComputeError("no".into()));
        assert!(PLAIN.stream(e).metadata().contains_key("x-pondra-sqlstate"));
    }
}
