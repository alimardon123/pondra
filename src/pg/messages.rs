//! A connection's messages, from its first to its last (`Pg::serve`). pgwire reads their fields and writes the answers (its
//! codec, its TLS negotiation); the extended protocol's are answered by its `ExtendedQueryHandler`, `pg.rs`'s. Each is cut out
//! of what came by its own length (`cut`), and its turn ends in an answer or an error, a panic too (`caught`). What the
//! connection is between two messages is said here, once: not signed in yet (`Socket`), in a transaction or out of one
//! (`Backend::ready`: a ReadyForQuery's status is the session's own transaction's, `txn::failing`), after an error
//! (`Pg::refused`: it fails that transaction, whatever message it answers), or in a COPY … FROM STDIN, which its client's rows,
//! its timeout or a cancel request ends (`Pg::quiet`). A Query's statements, and a pipeline's to its Sync, are one transaction,
//! which their first write begins and their end lands (`Backend::landed`, `txn::together`: ADR-087). What a cancel request
//! says is heard in one place too, across the messages a COPY takes (`cancel`, in `Pg::messages`).
use super::*;
use crate::landing::Landing;
use bytes::BytesMut;
use datafusion::error::DataFusionError;
use futures::channel::oneshot::Receiver;
use pgwire::api::{DefaultClient, PgWireConnectionState as State};
use pgwire::messages::response::ReadyForQuery;
use pgwire::tokio::server::{negotiate_tls, MaybeTls, PgWireMessageServerCodec};
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Instant;
use tokio_util::codec::{Decoder, Framed, FramedParts};

/// A client: pgwire's codec over its socket. What it sends is read here (`read`), what it is told is written by the frame.
type Client = Framed<Socket, PgWireMessageServerCodec<Prepared>>;

/// What came from a client: the kind of its message (0: a first one, or none), and the message, or why it is none.
type Read = (u8, PgWireResult<PgWireFrontendMessage>);

/// How long a client may take to sign in, its TLS included (Postgres's `authentication_timeout`).
const SIGN_IN_WITHIN: Duration = Duration::from_secs(60);

/// How much a client may send before it has signed in. A message is gathered whole, and its length, up to 1 GB, is only what
/// its client says; no sign-in's is near this.
const UNSIGNED: usize = 256 << 10;

/// A client's socket, which reads no more than `left` until it has signed in (None: it has).
pub(super) struct Socket {
    io: Shared,
    left: Option<usize>,
}

/// The socket itself, which whoever looks whether its client went (`closed`) holds too, while a statement that writes to it
/// has it. One task does both, so nothing waits for this lock.
type Shared = Arc<std::sync::Mutex<MaybeTls>>;

fn held(io: &Shared) -> std::sync::MutexGuard<'_, MaybeTls> { io.lock().unwrap_or_else(|e| e.into_inner()) }

/// Did the client close it? As the runtime was told when it did, so a look asks the system nothing, and knows it whatever
/// the client sent before that and nobody read yet: a driver says goodbye first.
fn closed(io: &Shared) -> bool {
    use futures::FutureExt;
    use tokio::io::Interest;
    let now = match &*held(io) {
        MaybeTls::Plain(socket) => socket.ready(Interest::READABLE).now_or_never(),
        MaybeTls::Tls(socket) => socket.get_ref().0.ready(Interest::READABLE).now_or_never(),
        #[cfg(unix)]
        MaybeTls::Unix(socket) => socket.ready(Interest::READABLE).now_or_never(),
        _ => None,
    };
    matches!(now, Some(Ok(now)) if now.is_read_closed())
}

impl Socket {
    fn new(io: MaybeTls) -> Self { Socket { io: Arc::new(std::sync::Mutex::new(io)), left: Some(UNSIGNED) } }
}

impl AsyncRead for Socket {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut *held(&self.io)).poll_read(cx, buf);
        if let Some(left) = &mut self.left {
            let too_long = || io::Error::new(io::ErrorKind::InvalidData, "a client that hasn't signed in may send 256 KB");
            *left = left.checked_sub(buf.filled().len() - before).ok_or_else(too_long)?;
        }
        read
    }
}

impl AsyncWrite for Socket {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> { Pin::new(&mut *held(&self.io)).poll_write(cx, buf) }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { Pin::new(&mut *held(&self.io)).poll_flush(cx) }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { Pin::new(&mut *held(&self.io)).poll_shutdown(cx) }
}

/// The statements of a simple Query, and which of them runs next: kept here while one of them, a COPY … FROM STDIN, waits for
/// its client's rows (`Backend::go_on`).
pub(super) struct Rest {
    query: String,
    statements: Vec<String>,
    next: usize,
    read: VecDeque<Arc<crate::context::Context>>, // (the contexts of the next ones, which keep what they parsed to: `Backend::read_ahead`)
    last: Option<PgWireBackendMessage>, // (its last statement's CommandComplete, held till what they wrote has landed: `Backend::landed`)
}

/// Is a Sync right behind an Execute in what came with it (`unread`), so that it was sent alone? What runs nothing (a Describe,
/// a Close, a Flush) may stand between them. A driver writes both at once, and so a statement sent alone pays for no
/// transaction; where the Sync isn't there yet, nothing says that no more comes before it.
fn alone(mut unread: &[u8]) -> bool {
    while let Some((kind, length)) = unread.split_first().and_then(|(kind, rest)| Some((*kind, i32::from_be_bytes(*rest.first_chunk()?)))) {
        match kind {
            b'S' => return true,
            b'D' | b'C' | b'H' => unread = unread.get(1 + length.max(4) as usize..).unwrap_or_default(),
            _ => return false,
        }
    }
    false
}

/// An error that ends the connection, for a client that can't be followed (08P01, protocol_violation).
fn broken(why: String) -> PgWireError { PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "08P01".into(), why))) }

/// The error of a message pgwire can't read, which ends the connection, in Postgres's words for a kind there is none of.
fn unreadable(e: PgWireError) -> PgWireError {
    match e {
        PgWireError::InvalidMessageType(kind) => no_such_message(kind),
        e => broken(e.to_string()),
    }
}

fn no_such_message(kind: u8) -> PgWireError { broken(format!("invalid frontend message type {kind}")) }

/// What a client is told as its connection is ended for it (`pg_terminate_backend`), in Postgres's words.
fn terminated() -> PgWireError { PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "57P01".into(), "terminating connection due to administrator command".into()))) }

/// The client's next message, once all of it is in `unread`, where what came after it stays. None: the client went.
async fn read(client: &mut Client, unread: &mut BytesMut) -> Option<Read> {
    use tokio::io::AsyncReadExt;
    loop {
        if let Some(message) = cut(client, unread) {
            return Some(message);
        }
        unread.reserve(1); // (it doubles as a long message comes, and is used again once the messages in it are gone)
        match client.get_mut().read_buf(unread).await {
            Ok(0) => return None,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::InvalidData => return Some((0, Err(broken(e.to_string())))),
            Err(_) => return None,
        }
    }
}

/// The message at the front of `unread`, cut out by its own length (split off, nothing copied) before pgwire reads its fields,
/// so one shorter than they are is never read on into the next: it is an error its client is told, and the next is read as
/// itself, as Postgres does it. What can't be followed ends the connection: a kind there is none of, and a length no message
/// has, both before the rest of it comes. None: it isn't all there yet.
fn cut(client: &mut Client, unread: &mut BytesMut) -> Option<Read> {
    let first = matches!(client.state(), State::AwaitingStartup); // (the one message with no kind before its length)
    let at = usize::from(!first);
    let kind = unread.first().copied().filter(|_| !first).unwrap_or_default();
    let whole = match unread.get(at..).and_then(|b| b.first_chunk()).map(|n| i32::from_be_bytes(*n)) {
        Some(length) if length < 4 => return Some((kind, Err(broken("invalid message length".into())))),
        Some(length) => at + length as usize,
        None => usize::MAX,
    };
    if unread.len() < whole {
        let unfit = client.codec_mut().decode(unread).err()?; // (it reads no further than the length of one that isn't whole)
        return Some((kind, Err(unreadable(unfit))));
    }
    let mut message = unread.split_to(whole);
    let least = match kind { // (pgwire reads a string that isn't there as an empty one)
        b'Q' | b'f' => 1,
        b'D' | b'C' => 2,
        _ => 0,
    };
    let short = message.len() < at + 4 + least;
    let mut unfit = misread(kind, &message[at + 4..]);
    let version = if first { message.get(4..8).map(|v| (u16::from_be_bytes([v[0], v[1]]), u16::from_be_bytes([v[2], v[3]]))) } else { None };
    let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| client.codec_mut().decode(&mut message))); // (it panics past its end)
    let message = match read {
        Ok(Ok(Some(_))) if short => Err(error("08P01", "insufficient data left in message")),
        Ok(Ok(Some(_))) if unfit.is_some() => Err(unfit.take().expect("there")),
        Ok(Ok(Some(m))) if message.is_empty() || first || b"cX".contains(&kind) => Ok(m),
        Ok(Ok(Some(_))) => Err(error("08P01", "invalid message format")),
        Ok(Ok(None)) => Err(broken("invalid length of startup packet".into())),
        Err(_) | Ok(Err(PgWireError::InvalidElementCount(..))) => Err(error("08P01", "insufficient data left in message")),
        Ok(Err(e)) => Err(match version {
            Some((major, minor)) if major != 3 => PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "0A000".into(), format!("unsupported frontend protocol {major}.{minor}: server supports 3.0 to 3.2")))),
            _ => unreadable(e),
        }),
    };
    Some((kind, message))
}

/// Refuses text that isn't UTF-8 (22021), in Postgres's words, in the messages whose text runs or is kept: a Query's, a Parse's, a
/// CopyFail's and the names and settings of a startup. pgwire reads on with U+FFFD in place of each byte it can't read, so an
/// INSERT would store what its client never sent. (An `application_name` is only a label, which Postgres takes too.)
fn misread(kind: u8, body: &[u8]) -> Option<PgWireError> {
    let strings = match kind {
        b'Q' | b'f' => 1,
        b'P' => 2, // (its name and its text: the numbers of its types come after)
        0 if body.starts_with(&[0, 3]) => usize::MAX, // (a startup's, not a request for TLS's or a cancel's)
        _ => return None,
    };
    std::str::from_utf8(body).err()?; // (all that is looked at where the text is as it should be)
    let mut before: &[u8] = b"";
    for string in body.split(|b| *b == 0).take(strings) {
        let label = std::mem::replace(&mut before, string) == b"application_name";
        match crate::pg_bytea::checked_utf8(string) {
            Err(bad) if !label => return Some(error(bad.code, bad.message)),
            _ => {}
        }
    }
    None
}

/// An error pgwire gives by its kind alone, with the code and the words Postgres gives it.
fn named(e: PgWireError) -> PgWireError {
    match e {
        PgWireError::PortalNotFound(portal) => error("34000", format!("portal \"{}\" does not exist", as_sent(&portal))),
        PgWireError::StatementNotFound(name) => error("26000", match as_sent(&name) {
            "" => "unnamed prepared statement does not exist".to_string(),
            name => format!("prepared statement \"{name}\" does not exist"),
        }),
        PgWireError::InvalidTargetType(kind) => error("08P01", format!("invalid message subtype {kind}")), // (a Describe's or a Close's)
        e => e,
    }
}

/// `turn`, what one message does, to its end: a panic in it is the error XX000 its statement gets, in `panics::door`'s words,
/// so none ends the connection's task and leaves its session's transaction and row locks behind.
async fn caught<T>(turn: impl Future<Output = PgWireResult<T>>) -> PgWireResult<T> {
    use futures::FutureExt;
    std::panic::AssertUnwindSafe(turn).catch_unwind().await.unwrap_or_else(|p| Err(plain(anyhow::anyhow!(crate::spawns::said(&*p)))))
}

/// What a cancel request that names this connection's key says from now on, to the statement or the COPY it stops.
async fn cancel_of(client: &Client) -> Option<Receiver<()>> {
    let handle = client.session_extensions().get::<Arc<ConnectionHandle>>()?;
    Some(handle.start_query().await)
}

/// The cancel request `cancel` hears, once there is one.
async fn asked(cancel: &mut Option<Receiver<()>>) {
    if let Some(asked) = cancel {
        if asked.await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

/// How often the client of a statement that still runs is looked for (`Backend::gone`): first once it has run this long.
const LOOKS: Duration = Duration::from_secs(1);

/// `run`, unless a cancel request came (`cancel`): one that is there already, before anything of it runs, or one that comes
/// while it does, which drops it, but not while a commit of it is on its way: then it answers what the commit does
/// (`crate::landing`; `mark`: its connection's, `Backend::landing`). `gone`, its client's going, stops it as a request does.
async fn unless<T>(mark: &std::sync::Mutex<Arc<Landing>>, cancel: &mut Option<Receiver<()>>, gone: impl Future<Output = ()>, run: impl Future<Output = PgWireResult<T>>) -> PgWireResult<T> {
    use futures::FutureExt;
    if asked(cancel).now_or_never().is_some() {
        return Err(PgWireError::QueryCanceled);
    }
    let mark = Landing::next(&mut mark.lock().unwrap());
    let stop = async {
        tokio::select! {
            () = asked(cancel) => {}
            () = gone => {}
        }
    };
    crate::landing::unless(mark, run, stop).await.unwrap_or(Err(PgWireError::QueryCanceled))
}

impl Pg {
    /// Serves a client on a TCP socket, its TLS asked for first, where it asks.
    pub(super) async fn tcp(&self, socket: tokio::net::TcpStream, tls: Option<tokio_rustls::TlsAcceptor>) {
        let by = Instant::now() + SIGN_IN_WITHIN;
        let Ok(Ok(Some(client))) = tokio::time::timeout_at(by, negotiate_tls(socket, tls)).await else { return }; // (gone, too slow, or asking for a TLS this door hasn't)
        let was = client.into_parts();
        if matches!(was.io, MaybeTls::Tls(_)) && !was.read_buf.is_empty() {
            return; // (what came in the clear behind the request for TLS is anyone's on the way, never the client's own words: as Postgres, CVE-2021-23214)
        }
        let mut parts = FramedParts::new(Socket::new(was.io), was.codec);
        (parts.read_buf, parts.write_buf) = (was.read_buf, was.write_buf);
        self.serve(Framed::from_parts(parts), by).await;
    }

    /// Serves a client its host passed on over a pair of sockets, whose TLS ended there (its address is `Startup::peer`'s).
    #[cfg(unix)]
    pub(super) async fn unix(&self, socket: tokio::net::UnixStream) {
        let nowhere = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
        let mut client = Framed::new(Socket::new(MaybeTls::Unix(socket)), PgWireMessageServerCodec::new(DefaultClient::new(nowhere, false)));
        client.set_state(State::AwaitingStartup);
        self.serve(client, Instant::now() + SIGN_IN_WITHIN).await;
    }

    async fn serve(&self, mut client: Client, by: Instant) {
        let _ = self.messages(&mut client, by).await; // (an error here is its socket's: nobody is there to be told)
        let _ = tokio::time::timeout(Duration::from_secs(1), client.close()).await; // (TLS's own goodbye, to a client that still reads)
    }

    /// Each message in turn, until the client goes or an error ends the connection.
    async fn messages(&self, client: &mut Client, by: Instant) -> PgWireResult<()> {
        let mut unread = BytesMut::with_capacity(8 << 10);
        unread.extend_from_slice(&std::mem::take(client.read_buffer_mut())); // (what the negotiation read past its own messages)
        let mut cancel = None; // (what a cancel request says to the Query or the COPY being answered, across its messages: the one place that holds it)
        while let Some((kind, message)) = self.next(client, &mut unread, by, &mut cancel).await {
            let extended = match client.state() {
                State::CopyInProgress(extended) => extended,
                _ => b"PBDECH".contains(&kind), // (not a Sync: its error is answered with its ReadyForQuery)
            };
            let answered = match message {
                Ok(PgWireFrontendMessage::Terminate(_)) => break,
                Ok(PgWireFrontendMessage::CancelRequest(asked)) => {
                    self.2.cancel(asked.pid, &asked.secret_key.to_bytes()); // (all its connection is for)
                    break;
                }
                Ok(m) => {
                    let turn = std::pin::pin!(self.message(client, m, &unread, &mut cancel)); // (run where it is made: its few KB aren't copied into `caught`)
                    caught(turn).await
                }
                // (one that can't be read is dropped with what else comes before the Sync that is waited for)
                Err(PgWireError::UserError(info)) if matches!(client.state(), State::AwaitingSync) && kind != b'S' && !info.is_fatal() => continue,
                Err(e) => Err(e),
            };
            if let Err(e) = answered {
                match caught(Box::pin(self.refused(client, e, extended))).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    // (what an error does failed itself: what the connection is can't be trusted, so it ends here)
                    Err(e) => {
                        let mut info = ErrorInfo::from(e);
                        info.severity = "FATAL".into();
                        client.send(PgWireBackendMessage::ErrorResponse(graded(info))).await?;
                        break;
                    }
                }
            }
            if !matches!(client.state(), State::CopyInProgress(_)) {
                cancel = None; // (nothing runs: a request that comes now stops nothing)
            }
        }
        Ok(())
    }

    /// The client's next message (`read`), or what its wait ends with instead (`quiet`). None: the client went, or never
    /// signed in.
    async fn next(&self, client: &mut Client, unread: &mut BytesMut, by: Instant, cancel: &mut Option<Receiver<()>>) -> Option<Read> {
        let connection = self.0.connection.get();
        if connection.is_some_and(|c| c.is_ending()) {
            return Some((0, Err(terminated())));
        }
        let quiet = self.quiet(client.state(), by, cancel);
        tokio::select! {
            biased; // (a client that never stops sending is stopped too)
            why = quiet => why.map(|e| (0, Err(e))),
            message = read(client, unread) => message,
            () = async { connection.expect("signed in").ended().await }, if connection.is_some() => Some((0, Err(terminated()))), // (heard only while it waits for its client)
        }
    }

    /// What ends the wait for a client's next message, if anything does: the time it has to sign in (None: said to nobody), a
    /// COPY's timeout or a cancel request (`Backend::copy_stops`), or its own `idle_session_timeout`, which counts from a
    /// ReadyForQuery, out of a transaction.
    async fn quiet(&self, state: State, by: Instant, cancel: &mut Option<Receiver<()>>) -> Option<PgWireError> {
        match state {
            State::AwaitingStartup | State::AuthenticationInProgress => {
                tokio::time::sleep_until(by).await;
                None
            }
            State::CopyInProgress(_) => Some(self.0.copy_stops(cancel).await),
            State::ReadyForQuery => match self.0.idle_limit() {
                Some(limit) => {
                    tokio::time::sleep(limit).await;
                    Some(PgWireError::UserError(Box::new(ErrorInfo::new("FATAL".into(), "57P05".into(), "terminating connection due to idle-session timeout".into()))))
                }
                None => std::future::pending().await,
            },
            _ => std::future::pending().await,
        }
    }

    /// One message, answered as what the connection is has it. (Each answer's future is boxed where it is made: a connection
    /// that waits for its client holds none of them.) `unread`: what came behind it.
    async fn message(&self, client: &mut Client, message: PgWireFrontendMessage, unread: &[u8], cancel: &mut Option<Receiver<()>>) -> PgWireResult<()> {
        use PgWireFrontendMessage as M;
        let backend = &self.0;
        match (client.state(), message) {
            (State::AwaitingStartup | State::AuthenticationInProgress, m) => {
                self.1.on_startup(client, m).await?;
                if matches!(client.state(), State::ReadyForQuery) {
                    client.get_mut().left = None;
                }
            }
            (State::CopyInProgress(extended), m) => match m {
                M::CopyData(d) => Box::pin(backend.copy_data(d)).await?,
                M::CopyDone(_) => {
                    Box::pin(backend.copy_done(client)).await?;
                    backend.ran();
                    client.set_state(State::QueryInProgress);
                    if !extended {
                        Box::pin(backend.go_on(client, cancel)).await?; // (which a cancel that came as its last rows were written stops)
                    }
                }
                M::CopyFail(f) => return Err(PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), "57014".into(), format!("COPY from stdin failed: {}", f.message))))),
                M::Sync(_) | M::Flush(_) => {} // (libpq sends one after its Execute, before the rows)
                _ => return Err(PgWireError::UserError(Box::new(ErrorInfo::new("ERROR".into(), "08P01".into(), "unexpected message during COPY from stdin".into())))),
            },
            (_, M::PasswordMessageFamily(_)) => return Err(no_such_message(b'p')), // (it has signed in)
            (_, M::Sync(_)) => {
                backend.landed(client, cancel).await?;
                backend.ready(client).await?
            }
            (State::AwaitingSync, _) => {} // (what came after an error in the extended protocol, dropped until its Sync)
            (_, m) => {
                client.set_state(State::QueryInProgress); // (until its ReadyForQuery, however long its client takes to ask for one: `quiet`)
                match m {
                    M::Query(q) => {
                        *cancel = cancel_of(client).await;
                        Box::pin(backend.query(client, q.query, cancel)).await?
                    }
                    M::Parse(p) => {
                        backend.bound.store(unread.first() == Some(&b'B'), std::sync::atomic::Ordering::Relaxed);
                        backend.on_parse(client, p).await?
                    }
                    M::Bind(b) => backend.on_bind(client, b).await?,
                    M::Describe(d) => backend.on_describe(client, d).await?,
                    M::Execute(e) => {
                        *cancel = cancel_of(client).await;
                        if let Some(b) = &backend.block {
                            b.begins(!alone(unread)); // (a pipeline's writes land together, at its Sync)
                        }
                        let gone = backend.gone(client.get_ref().io.clone());
                        unless(&backend.landing, cancel, gone, backend.on_execute(client, e)).await?; // (to its last row: one read in parts too, whose rows go with it)
                        if !matches!(client.state(), State::CopyInProgress(_)) {
                            backend.ran();
                        }
                    }
                    M::Close(c) => backend.on_close(client, c).await?,
                    M::Flush(f) => backend.on_flush(client, f).await?,
                    _ => {} // (a COPY's rows and its end, sent before its client read that it had failed)
                }
            }
        }
        Ok(())
    }

    /// Tells the client the error `e` its message ended with, which fails the session's open transaction, whichever message it
    /// was: a Parse, a Bind and a COPY's rows too. Then the ReadyForQuery, or, in the extended protocol, its Sync is waited for.
    /// Whether the connection goes on: a FATAL error ends it, and so does any error of a sign-in.
    async fn refused(&self, client: &mut Client, e: PgWireError, extended: bool) -> PgWireResult<bool> {
        let backend = &self.0;
        let e = backend.copy_ended(named(e));
        backend.rest.lock().unwrap().take();
        backend.forgotten(client.portal_store()); // (what was done before it was stopped holds: a COMMIT's portals are gone)
        crate::temp::SESSION.sync_scope(backend.named(), || crate::txn::failed(&said(&e)));
        // (what the statements sent with it wrote and SET goes back, but for what committed by itself, which the error says)
        let written = backend.block.as_ref().and_then(|b| {
            let written = b.written();
            b.end(false);
            written
        });
        if backend.connection.get().is_some_and(|c| c.is_ending()) {
            // (what it ran was stopped for that. A client that reads nothing any more isn't waited for: it is what this is for)
            let told = client.send(PgWireBackendMessage::ErrorResponse(graded(ErrorInfo::from(terminated()))));
            let _ = tokio::time::timeout(Duration::from_secs(1), told).await;
            return Ok(false);
        }
        let mut info = ErrorInfo::from(e);
        if let Some(written) = written {
            detailed(&mut info, written);
        }
        if client.get_ref().left.is_some() {
            info.severity = "FATAL".into();
        }
        let ends = info.is_fatal();
        backend.erred.store(true, std::sync::atomic::Ordering::Relaxed);
        client.feed(PgWireBackendMessage::ErrorResponse(graded(info))).await?;
        if ends {
            client.flush().await?;
        } else if extended {
            client.set_state(State::AwaitingSync);
            client.flush().await?;
        } else {
            backend.ready(client).await?;
        }
        Ok(!ends)
    }
}

impl Backend {
    /// The end of a message's answer: the end of its statements' implicit block (`txn::Opened`), the settings they changed
    /// (`report`), then the ReadyForQuery, whose status is the session's own transaction's (`txn::failing`), never what the
    /// messages before it would have made of it. Out of a transaction every portal ends here, as Postgres's do with theirs:
    /// one read in part lets go of its query's turn. What those statements wrote has landed (`landed`).
    async fn ready(&self, client: &mut Client) -> PgWireResult<()> {
        let _answered = Answered(&self.taken);
        let status = match self.failing() {
            None => TransactionStatus::Idle,
            Some(false) => TransactionStatus::Transaction,
            Some(true) => TransactionStatus::Error,
        };
        if status != TransactionStatus::Error {
            self.erred.store(false, std::sync::atomic::Ordering::Relaxed);
        }
        if status == TransactionStatus::Idle {
            self.end_portals(client.portal_store());
        }
        if let Some(b) = &self.block {
            b.end(true); // (before the client is told: a SET LOCAL that goes back here is no change to it)
        }
        self.report(client).await?;
        *self.text.lock().unwrap() = Arc::default(); // (a long one isn't kept while its client thinks of the next)
        client.set_transaction_status(status); // (what a Parse and a Bind ask before they look in the book: `takes_more`)
        client.set_state(State::ReadyForQuery);
        client.send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(status))).await?;
        Ok(())
    }

    /// Lands in one commit what the statements sent as one wrote and hold (`txn::land`), before their client is told that they
    /// are done: a Query's before its last CommandComplete, as Postgres does it, a pipeline's at its Sync, whose error it then
    /// is. As in Postgres a cancel request stops it while it waits for what holds it up, another change of the lake's among
    /// them, and none once its commit is on its way (`unless`); no timeout counts here. A look at a flag where they hold nothing.
    async fn landed(&self, client: &Client, cancel: &mut Option<Receiver<()>>) -> PgWireResult<()> {
        if !self.block.as_ref().is_some_and(|b| b.open()) {
            return Ok(());
        }
        // (boxed: every message's end asks, and few have any)
        Box::pin(async {
            // (the drain counts it, as an answer being written, and its transaction isn't idle meanwhile)
            let (_busy, _talking) = (self.app.lake.node.drain.busy(), crate::txn::talking(self.named()));
            if cancel.is_none() {
                *cancel = cancel_of(client).await; // (a pipeline's: each of its Executes heard its own)
            }
            let land = async {
                let app = self.app.clone();
                let land = crate::temp::SESSION.scope(self.named(), Box::pin(async move { crate::txn::land(&app).await }));
                let landed = crate::panics::work(&self.app.lake.node, true, land).await;
                landed.unwrap_or_else(|panicked| Err(anyhow::anyhow!(panicked))).map(|_| ()).map_err(self.err())
            };
            // (its client's going stops nothing: what it sent went through, and is written as a write sent alone is)
            let landed = unless(&self.landing, cancel, std::future::pending(), land).await;
            self.noted("COMMIT", landed).await // (refused, it is on the record: each statement there went through)
        })
        .await
    }

    /// The statement that ran went through (`txn::Opened::ran`).
    fn ran(&self) {
        if let Some(b) = &self.block {
            b.ran();
        }
    }

    /// A simple Query: its statements one after another (`go_on`). It ends the unnamed statement and portal, as Postgres's does.
    async fn query(&self, client: &mut Client, query: String, cancel: &mut Option<Receiver<()>>) -> PgWireResult<()> {
        if self.stored.load(std::sync::atomic::Ordering::Relaxed) {
            client.portal_store().rm_statement(pgwire::api::DEFAULT_NAME);
            client.portal_store().rm_portal(pgwire::api::DEFAULT_NAME);
        }
        let statements = crate::routines::split(&query);
        if statements.is_empty() {
            client.feed(PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new())).await?; // (nothing but comments or blanks)
            self.landed(client, cancel).await?; // (a pipeline's before it, with no Sync between them)
            return self.ready(client).await;
        }
        let read = match statements.len() {
            1 => VecDeque::new(), // (a lone one is read as it runs)
            _ => Box::pin(self.read_ahead(&self.user_of(client), &query, &statements)).await?,
        };
        if let Some(b) = &self.block {
            b.several(statements.len() > 1);
        }
        *self.rest.lock().unwrap() = Some(Rest { query, statements, next: 0, read, last: None });
        self.go_on(client, cancel).await
    }

    /// Parses `statements` before the first of them runs, as Postgres parses the whole of a Query first: one that can't be read
    /// refuses them all, and nothing of them is written (`INSERT …; SELEC 2`). What each parsed to is kept for its run, in the
    /// context it then runs in, so none is parsed twice: for the first `parsed::SHORT` bytes of them, and up to one that may
    /// change how what follows it is read. The rest are read as they run, as is all in another language than Pondra's.
    async fn read_ahead(&self, user: &str, query: &str, statements: &[String]) -> PgWireResult<VecDeque<Arc<crate::context::Context>>> {
        let (mut read, mut left) = (VecDeque::new(), crate::parsed::SHORT);
        if self.language().is_some() {
            return Ok(read);
        }
        for (i, q) in statements.iter().map(|q| q.trim()).enumerate() {
            let Some(rest) = left.checked_sub(q.len()) else { break };
            left = rest;
            let context = crate::context::Context::new();
            let unread = crate::temp::SESSION.scope(self.named(), Box::pin(self.unread(user, q)));
            if let Some(e) = crate::context::carried(context.clone(), unread).await {
                let at = crate::codes::at(&e);
                let e = positioned(self.err()(e), |_| Some(at? + stands(query, statements, i)?));
                return self.noted(q, Err(e)).await;
            }
            read.push_back(context);
            if crate::text::contains_any_ci(q, &["language", "dialect", "install", "load", "extension"]) {
                break;
            }
        }
        Ok(read)
    }

    /// The syntax error the run of statement `q` would end in. None: it is read, or may be: a text is refused here only where
    /// it says that it is a query or a write, or begins no statement at all, and its run would refuse it so (`unreadable`).
    pub(super) async fn unread(&self, user: &str, q: &str) -> Option<anyhow::Error> {
        if crate::text::control(q).is_some() || crate::set::is(q) || !crate::parsed::refuses(q) {
            return None;
        }
        // (an installed extension's clause makes SQL of it, or refuses it in its own words: as it runs, once what is before it ran)
        if !matches!(crate::statement::clauses_read(&self.app, q, Some(&self.who())).await, Ok(None)) {
            return None;
        }
        let refused = crate::parsed::pondra(q).err()?;
        let reads = is_query(q) || crate::statement::writes_rows(q);
        if !reads && !refused.to_string().contains("Expected: an SQL statement") || session_command(q).is_some() || Copy::of(q).is_some() {
            return None;
        }
        // (in a context of its own: what the front keeps for a run is this look's, not its run's)
        let look = async {
            let scope = self.signed().await.ok()?.scope;
            let (text, ..) = self.read_for_run(q, user).await.ok()?;
            crate::statement::unreadable(&self.app, &text, &scope).await.then_some(())
        };
        crate::context::scope(look).await?;
        Some(crate::parsed::located(q, DataFusionError::SQL(Box::new(refused), None).into()))
    }

    /// The simple Query's statements still to run (`Rest`), to its ReadyForQuery, or to a COPY … FROM STDIN among them, whose
    /// end goes on with the rest. A cancel request (psql's Ctrl-C) stops the one that runs, and what is after it.
    async fn go_on(&self, client: &mut Client, cancel: &mut Option<Receiver<()>>) -> PgWireResult<()> {
        // (the rows are written inside this call, so the drain counts it until they are; nor is the session idle in its
        // transaction meanwhile: rows a slow client takes slowly included)
        let _busy = self.app.lake.node.drain.busy();
        let _talking = crate::txn::talking(self.named());
        let rest = self.rest.lock().unwrap().take();
        let mut last = None;
        if let Some(mut rest) = rest.filter(|r| r.next < r.statements.len()) { // (nothing is left to stop once a last COPY's rows are in)
            let gone = self.gone(client.get_ref().io.clone());
            let run = Box::pin(self.each(client, &mut rest));
            if unless(&self.landing, cancel, gone, run).await? {
                *self.rest.lock().unwrap() = Some(rest);
                return Ok(());
            }
            last = rest.last;
        }
        self.landed(client, cancel).await?;
        if let Some(last) = last {
            client.feed(last).await?;
        }
        self.ready(client).await
    }

    /// Runs `rest`'s statements, each answer written as its plan makes it and before the next statement runs, so what came
    /// before an error reaches the client, as Postgres's does; the last one's CommandComplete waits in `rest` (`landed`). True at
    /// a COPY … FROM STDIN, which waits for its client's rows.
    async fn each(&self, client: &mut Client, rest: &mut Rest) -> PgWireResult<bool> {
        let user = self.user_of(client);
        let Rest { query, statements, next, read: ahead, last } = rest;
        while let Some(q) = statements.get(*next).map(|q| q.trim()) {
            let i = *next;
            *next += 1;
            if let Some(b) = &self.block {
                b.begins(*next < statements.len()); // (what they write lands together, at their end; a lone one's as it always has)
            }
            let one = Box::pin(async {
                let read = &self.in_language(self.language(), q).await?; // (each read in the language the session has when it comes to it: a SET language before it counts)
                let out = match (Copy::of(read), self.names_portal(client, read)) {
                    (Some(Ok(c)), _) if !c.to => Box::pin(self.copy_from(client, read, c)).await,
                    (_, Some((cmd, portal))) => Box::pin(self.by_name(client, cmd, &portal)).await,
                    _ => self.told(client, &user, read, Values::new(), &Format::UnifiedText, true).await,
                };
                // (a spot in the statement, said in the query as sent; none in a text another language's read made: E1)
                out.map_err(|e| positioned(e, |at| Some(at? + stands(query, statements, i).filter(|_| read == q)?)))
            });
            // (each statement in a context of its own, which has its parse where it was read ahead)
            let answer = match ahead.pop_front() {
                Some(context) => crate::context::carried(context, one).await,
                None => crate::context::scope(one).await,
            };
            self.forgotten(client.portal_store()); // (before the next one runs, which drops others)
            let Some(done) = self.answer(client, answer?, false).await? else { return Ok(true) };
            self.ran();
            match *next < statements.len() {
                true => client.feed(done).await?,
                false => *last = Some(done),
            }
        }
        Ok(false)
    }

    /// The query's portal, bound by the protocol, that `sql`, a MOVE or a CLOSE, names. In Postgres a cursor is a portal by its
    /// name, whichever made it: asyncpg's `Cursor.forward` moves the portal it bound so. (A DECLARE's own is a FETCH's
    /// (`cursor_portal`), and its cursor's to move. A FETCH isn't taken: the rows left were asked for in its Bind's formats.)
    fn names_portal(&self, client: &Client, sql: &str) -> Option<(crate::cursors::Cmd, Arc<Portal<Prepared>>)> {
        use crate::cursors::Cmd;
        if !self.stored.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let cmd = crate::cursors::of(sql)?.ok()?;
        let (Cmd::Move { name, .. } | Cmd::Close(Some(name))) = &cmd else { return None };
        let Some(Entry::Value(portal)) = client.portal_store().get_portal(name) else { return None };
        is_query(&portal.statement.statement.sql).then_some((cmd, portal))
    }

    /// Closes `portal`, or passes the next of its rows, unsent, and counts them, as `cmd` asks (`names_portal`).
    async fn by_name(&self, client: &mut Client, cmd: crate::cursors::Cmd, portal: &Portal<Prepared>) -> PgWireResult<Response> {
        use crate::cursors::Cmd;
        if let Some(e) = self.sessions.as_ref().and_then(|at| crate::txn::stops_a_portal(at, &self.session, true)) {
            return Err(self.err()(e)); // (it reaches no statement's gate, as one read in part doesn't: `executed`)
        }
        let Cmd::Move { rows, .. } = cmd else {
            client.portal_store().rm_portal(&portal.name);
            self.under.lock().unwrap().remove(&portal.name);
            return Ok(Response::Execution(tag(&Kind::new("CLOSE CURSOR"), None)));
        };
        let state = portal.state();
        let mut state = state.lock().await;
        let run = || error("55000", format!("portal \"{}\" cannot be run", portal.name));
        let mut left = match std::mem::replace(&mut *state, PortalExecutionState::Finished) {
            PortalExecutionState::Initial => match self.do_query(client, portal, 1).await? {
                Response::Query(left) => {
                    self.late.lock().unwrap().extend(self.ended.lock().unwrap().take());
                    left
                }
                _ => return Err(run()),
            },
            PortalExecutionState::Suspended(left) => left,
            PortalExecutionState::Finished => return Err(run()),
        };
        let mut passed = 0;
        while rows.is_none_or(|most| passed < most) {
            let Some(row) = futures::StreamExt::next(left.data_rows()).await else {
                *left.data_rows() = Box::pin(stream::empty()); // (read to its end: not asked again)
                break;
            };
            row?;
            passed += 1;
        }
        *state = PortalExecutionState::Suspended(left);
        Ok(Response::Execution(tag(&Kind::new("MOVE"), Some(passed as u64))))
    }

    /// Writes one statement's `answer` to a simple Query, or, `extended`, to an Execute (one's rows are `executed`'s to write),
    /// but for the message that ends it, which its caller writes. None for a COPY … FROM STDIN, whose client sends its rows now.
    pub(super) async fn answer<C>(&self, client: &mut C, answer: Response, extended: bool) -> PgWireResult<Option<PgWireBackendMessage>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let ended = self.ended.lock().unwrap().take();
        let last = match answer {
            Response::EmptyQuery => PgWireBackendMessage::EmptyQueryResponse(EmptyQueryResponse::new()),
            Response::Query(mut rows) => {
                let fields = rows.row_schema();
                client.feed(PgWireBackendMessage::RowDescription(RowDescription::new(fields.iter().map(Into::into).collect()))).await?;
                let n = rows_out(client, &mut rows, ended, 0).await?.unwrap_or_default();
                rows_end(rows.command_tag(), n)
            }
            Response::Execution(tag) | Response::TransactionStart(tag) | Response::TransactionEnd(tag) => PgWireBackendMessage::CommandComplete(tag.into()),
            Response::CopyOut(rows) => PgWireBackendMessage::CommandComplete(copied_out(client, rows, ended).await?.into()),
            Response::CopyIn(asks) => {
                client.set_state(State::CopyInProgress(extended));
                pgwire::api::copy::send_copy_in_response(client, asks).await?;
                return Ok(None);
            }
            Response::Error(e) => return Err(PgWireError::UserError(e)),
            Response::CopyBoth(_) => return Err(broken("no statement here copies both ways".into())),
        };
        Ok(Some(last))
    }

    /// Ends once the client whose statement runs went (`io`: its socket), where that statement only reads (a COPY … TO STDOUT
    /// too): nobody is there for its answer, and it held its turn and its memory until it had some of it to write. What writes
    /// runs to its end, as in Postgres. Of a statement that ends within a second (`LOOKS`) nothing is asked.
    async fn gone(&self, io: Shared) {
        loop {
            tokio::time::sleep(LOOKS).await;
            if closed(&io) {
                let text = self.text.lock().unwrap().clone();
                if matches!(Copy::of(&text), Some(Ok(c)) if c.to) || !crate::statement::is_write(&text) {
                    return;
                }
            }
        }
    }

    /// What ends a COPY … FROM STDIN that waits for its client's rows: a cancel request (`cancel`), or its timeout.
    async fn copy_stops(&self, cancel: &mut Option<Receiver<()>>) -> PgWireError {
        let late = async {
            loop {
                let Some(left) = self.copy.lock().unwrap().as_ref().and_then(|p| p.held.left()) else { return std::future::pending().await };
                tokio::time::sleep(left).await;
                if let Some(Err(e)) = self.copy.lock().unwrap().as_ref().map(|p| p.held.due()) {
                    return e;
                }
            }
        };
        tokio::select! {
            () = asked(cancel) => PgWireError::QueryCanceled,
            e = late => e,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::channel::oneshot::channel;
    use std::future::pending;

    /// What a cancel request came before doesn't start: a Query's next statement, where it came as the COPY ahead of it wrote
    /// its last rows. What ran to its end isn't told it was stopped, nor what no request was made of, nor what commits as it comes.
    #[tokio::test]
    async fn a_cancel_that_is_there_already_stops_what_would_start() {
        let (asks, heard) = channel();
        let mark = Default::default();
        asks.send(()).unwrap();
        assert!(matches!(unless(&mark, &mut Some(heard), pending(), async { Ok(1) }).await, Err(PgWireError::QueryCanceled)));
        let (asks, heard) = channel();
        let run = async move {
            asks.send(()).unwrap();
            Ok(2)
        };
        assert!(matches!(unless(&mark, &mut Some(heard), pending(), run).await, Ok(2)));
        let (another, heard) = channel();
        drop(another);
        assert!(matches!(unless(&mark, &mut Some(heard), pending(), async { Ok(3) }).await, Ok(3)));
        assert!(matches!(unless(&mark, &mut None, pending(), async { Ok(4) }).await, Ok(4)));
        let (asks, heard) = channel();
        let run = async move {
            let way = crate::landing::under_way().unwrap();
            asks.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            way.landed();
            Ok(5)
        };
        assert!(matches!(unless(&mark, &mut Some(heard), pending(), run).await, Ok(5)), "its commit was on its way");
    }

    /// A statement is sent alone where its Sync came right behind its Execute, with nothing that runs between them.
    #[test]
    fn a_statement_is_sent_alone_where_its_sync_is_there() {
        let m = |kind: u8, body: &[u8]| [&[kind][..], &(body.len() as u32 + 4).to_be_bytes(), body].concat();
        let (sync, close, flush, parse) = (m(b'S', b""), m(b'C', b"P\0"), m(b'H', b""), m(b'P', b"\0SELECT 1\0\0\0"));
        for (unread, said) in [
            (vec![], false),
            (sync.clone(), true),
            ([&close[..], &flush, &sync].concat(), true),
            ([&parse[..], &sync].concat(), false),
            (sync[..4].to_vec(), false), // (its length isn't all there)
            (close.clone(), false),
            (close[..6].to_vec(), false),
        ] {
            assert_eq!(alone(&unread), said, "{unread:?}");
        }
    }
}
