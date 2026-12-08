//! A lake's store over HTTP (ADR-072 §8). A node serves any store it holds, at `/cluster/store`
//! (`door`), and another node reads and writes that store through `Served`, an `ObjectStore` that
//! talks to the door. So a lake held in one node's memory or folder can have more nodes with no
//! bucket: they reach the store through the node that holds it, and everything else (the log, the
//! catalog, terms, tiering, spreading) goes through `ObjectStore` as it does for a bucket. The node
//! that serves a store leads its lake, and the others never claim a term (`checked`, invariant 299).

use crate::byte_range;
use crate::store_wire::{chunks, content_span, error, folder_of_lake, generic, listing_query, lines, nanos, object_meta, text_of, Delimited, Failed, Meta};
use crate::store::Store;
use axum::body::Body;
use axum::extract::{self, Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::client::{HttpClient, HttpError, HttpErrorKind, HttpRequest, HttpRequestBody, HttpResponse};
use object_store::path::Path;
use object_store::{
    Attributes, CopyMode, CopyOptions, Error as E, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, TagSet, UpdateVersion,
    UploadPart,
};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use url::Url;

const MIB: u64 = 1 << 20;
/// A PUT's body past this is refused: a merge's file is 256 MB at most.
const MAX_BODY: u64 = 1 << 30;
/// A page's staged file (`auth::page_creates`) past this is refused (413): `body_of` holds it whole, so four at once (`STAGING`)
/// are 256 MB.
const STAGE_MAX: u64 = 64 * MIB;
/// How many of a node's creates of staged files run at once; one that waits `STAGE_WAIT` for a turn is answered 503.
const STAGING: usize = 4;
const STAGE_WAIT: Duration = Duration::from_secs(20);
/// An answer at least this long is streamed, not read into one buffer.
const STREAM_FROM: u64 = 8 * MIB;
/// A listing's query: `prefix`, `offset` (the objects after it) or `delimiter` (any value).
#[derive(Deserialize)]
struct Listing { prefix: Option<String>, offset: Option<String>, delimiter: Option<String> }

/// A copy's query: the path it copies from.
#[derive(Deserialize)]
struct CopyFrom { from: Option<String> }

// ---- the door (the server side) ----

/// The store, served: its listings at `/`, its objects at `/{path}`. The node mounts it at
/// `/cluster/store`, through `door_for`, which decides who may call it. It serves whatever store it is given.
pub fn door(store: Store) -> Router {
    Router::new()
        .route("/", get(list))
        .route("/{*path}", get(object).put(put_object).delete(delete_object).post(copy_object))
        .layer(middleware::map_response(stamped))
        .with_state(store)
}

/// The store door as a node mounts it: its lake's store, to whoever runs the nodes (their admin token;
/// a user's, even a superuser's, is not), when the node serves its store (`serving`, read once at its
/// start: `Cluster::serves_store`); otherwise a door that says how to open it.
pub fn door_for(store: Store, serving: bool) -> Router {
    if serving {
        return door(store).layer(middleware::from_fn(operator_only));
    }
    Router::new().fallback(|| async { refused("this node doesn't serve its lake's store: start it with --serve-store") })
}

/// Passes a request only from whoever runs the nodes (`auth::operator`: their admin token, or the
/// program that started the node). The guard has let the request in as a sign-in, and says who it was.
async fn operator_only(req: extract::Request, next: middleware::Next) -> Response {
    if crate::auth::operator() {
        return next.run(req).await;
    }
    refused("the store of a lake is opened by the nodes that run it, with the admin token they share; a user's token (a superuser's too) can't open it")
}

/// The door a page reads and writes its lake through: the same reads, of a lake's files and log only, and a create of one of its
/// own staged files (`auth::page_creates`, once each). At most `STAGING` creates run at once on this node.
pub fn files_door(store: Store) -> Router {
    let turns = Arc::new(Semaphore::new(STAGING));
    door(store).layer(middleware::from_fn_with_state(turns, lake_files_only))
}

/// Passes a page's request only when it reads one of the lake's files (GET or HEAD of an object), lists one of its
/// folders, or creates a file of its own staged rows (`auth::page_creates`: a PUT with `If-None-Match: *`, which the store
/// refuses when it is there). A create takes one of the `turns`, and waits `STAGE_WAIT` for it at most (503 past that: a
/// page's client sends a create once and waits for its answer). The object's path is parsed as `get_at` parses it, so the
/// door reads and writes what this lets through.
async fn lake_files_only(State(turns): State<Arc<Semaphore>>, object: Option<extract::Path<String>>, Query(listing): Query<Listing>, req: extract::Request, next: middleware::Next) -> Response {
    let at = object.map(|extract::Path(raw)| path_of(&raw).map(|at| at.to_string()).unwrap_or_default());
    let lake = match &at {
        Some(at) => crate::store::lake_file(at),
        None => listing.prefix.as_deref().is_some_and(folder_of_lake),
    };
    let reads = matches!(*req.method(), Method::GET | Method::HEAD);
    let creates = at.as_deref().is_some_and(crate::auth::page_creates) && *req.method() == Method::PUT && text_of(req.headers(), "if-none-match").as_deref() == Some("*");
    if creates {
        let Ok(Ok(_turn)) = tokio::time::timeout(STAGE_WAIT, turns.acquire_owned()).await else { return busy() };
        return next.run(req).await;
    }
    if lake && reads {
        return next.run(req).await;
    }
    if !reads {
        return refused("a page writes only its own staged files of the lake, each once (If-None-Match: *): stage/<its slug>/<job>/<n>.parquet");
    }
    refused("a page reads the lake's files and log through its node, never its catalog")
}

/// A 503 for a create that waited too long for one of the `STAGING` turns: the page sends it again.
fn busy() -> Response {
    let mut res = (StatusCode::SERVICE_UNAVAILABLE, "this node is taking as many staged files as it can at once: try again").into_response();
    res.headers_mut().insert("x-pondra-store", HeaderValue::from_static("1"));
    res.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
    res
}

/// A refusal of the door: 403, with the header that makes the client say it as `PermissionDenied`.
fn refused(text: &'static str) -> Response {
    let mut res = (StatusCode::FORBIDDEN, text).into_response();
    res.headers_mut().insert("x-pondra-store", HeaderValue::from_static("1"));
    res
}

/// Whether a node may start on `dir` as it is asked: one that serves its store (`serving`) leads it, so it is
/// never a reader, holds its lake on this machine, and has the admin token its nodes open the store with; a
/// node of a `pondra://` lake opens it with that token too.
pub fn checked(dir: &str, reader: bool, admin: bool, serving: bool) -> anyhow::Result<()> {
    anyhow::ensure!(!(serving && reader), "--serve-store: the node that serves a lake's store leads it, and a --reader never leads");
    anyhow::ensure!(!(serving && dir.contains("://") && !crate::memory_lake::in_memory(dir)), "--serve-store serves a lake on this machine (a folder, or :memory:): {dir} is reached by its own URL");
    anyhow::ensure!(!(serving && !admin), "--serve-store needs --admin-token (or PONDRA_ADMIN_TOKEN), the same on every node: the nodes open the store with it");
    anyhow::ensure!(!(crate::store::served(dir) && !admin), "a node of {dir} opens its store with the admin token its holder has: set --admin-token (or PONDRA_ADMIN_TOKEN)");
    Ok(())
}

/// Every answer the door makes says it is a door's, errors and axum's own rejections too.
async fn stamped(mut res: Response) -> Response {
    res.headers_mut().insert("x-pondra-store", HeaderValue::from_static("1"));
    res
}

/// A path off the wire, parsed as it is: `Path::from` would percent-encode the text again.
fn path_of(raw: &str) -> Result<Path, Response> { Path::parse(raw).map_err(|e| bad(e.to_string())) }

fn bad(msg: impl Into<String>) -> Response { (StatusCode::BAD_REQUEST, msg.into()).into_response() }

/// The status an error answers with; the client maps it back to the same variant (`error`).
fn status(e: &E) -> StatusCode {
    match e {
        E::NotFound { .. } => StatusCode::NOT_FOUND,
        E::AlreadyExists { .. } | E::Precondition { .. } => StatusCode::PRECONDITION_FAILED,
        E::NotModified { .. } => StatusCode::NOT_MODIFIED,
        E::NotImplemented { .. } | E::NotSupported { .. } => StatusCode::NOT_IMPLEMENTED,
        E::InvalidPath { .. } => StatusCode::BAD_REQUEST,
        E::PermissionDenied { .. } => StatusCode::FORBIDDEN,
        E::Unauthenticated { .. } => StatusCode::UNAUTHORIZED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// A store's error as an answer. The body is the error's text, except an unimplemented operation's
/// body is its name (the client's `operation`); `x-pondra-error` says which 501 it was.
fn answer_error(e: E) -> Response {
    let (body, kind) = match &e {
        E::NotImplemented { operation, .. } => (operation.clone(), Some("not-implemented")),
        E::NotSupported { .. } => (e.to_string(), Some("not-supported")),
        _ => (e.to_string(), None),
    };
    let mut res = (status(&e), body).into_response();
    if let Some(kind) = kind {
        res.headers_mut().insert("x-pondra-error", HeaderValue::from_static(kind));
    }
    res
}

/// A header value for text the store gave (an e-tag, a version): one no header can carry is the
/// store's fault, a 500.
fn header_of(text: &str) -> Result<HeaderValue, Response> {
    HeaderValue::from_str(text).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("the store gave {text:?}, which a header can't carry: {e}")).into_response())
}

/// The listings: `?prefix=` (optional), `&offset=` (the objects after it) or `&delimiter=1` (the
/// objects and the prefixes under the prefix). Objects stream out one JSON line each.
async fn list(State(store): State<Store>, Query(q): Query<Listing>) -> Response {
    list_at(&store, q).await.unwrap_or_else(|r| r)
}

async fn list_at(store: &Store, q: Listing) -> Result<Response, Response> {
    let prefix = q.prefix.as_deref().map(|p| Path::parse(p).map_err(|e| bad(e.to_string()))).transpose()?;
    if q.delimiter.is_some() {
        let got = store.list_with_delimiter(prefix.as_ref()).await.map_err(answer_error)?;
        let body = Delimited { objects: got.objects.iter().map(Meta::from).collect(), prefixes: got.common_prefixes.iter().map(Path::to_string).collect() };
        return Ok(Json(body).into_response());
    }
    let objects = match &q.offset {
        Some(offset) => store.list_with_offset(prefix.as_ref(), &path_of(offset)?),
        None => store.list(prefix.as_ref()),
    };
    // (after a store's failure its line ends the listing: nothing after it is sent)
    let lines = objects.scan(false, |failed, item| {
        let line = match item {
            _ if *failed => None,
            Ok(meta) => Some(ndjson(&Meta::from(&meta))),
            Err(e) => {
                *failed = true;
                Some(ndjson(&Failed { error: e.to_string(), status: status(&e).as_u16() }))
            }
        };
        futures::future::ready(line)
    });
    let body = Body::from_stream(lines.map(Ok::<Bytes, Infallible>));
    Ok(([("content-type", "application/x-ndjson")], body).into_response())
}

/// One JSON value and its newline, as a listing's line.
fn ndjson<T: Serialize>(value: &T) -> Bytes {
    let mut line = serde_json::to_vec(value).unwrap_or_default(); // (our own values: always serializable)
    line.push(b'\n');
    Bytes::from(line)
}

/// A GET or HEAD of an object: its bytes (or none, for HEAD) with the store's headers for it.
async fn object(State(store): State<Store>, method: Method, extract::Path(raw): extract::Path<String>, headers: HeaderMap) -> Response {
    get_at(&store, method == Method::HEAD, &raw, &headers).await.unwrap_or_else(|r| r)
}

async fn get_at(store: &Store, head: bool, raw: &str, headers: &HeaderMap) -> Result<Response, Response> {
    let at = path_of(raw)?;
    let range = requested_range(raw, headers)?;
    let asked = range.is_some();
    let opts = GetOptions {
        range,
        if_match: text_of(headers, "if-match"),
        if_none_match: text_of(headers, "if-none-match"),
        head,
        ..Default::default()
    };
    let got = store.get_opts(&at, opts).await.map_err(answer_error)?;
    let (meta, span) = (got.meta.clone(), got.range.clone());
    let body = if head {
        Body::empty()
    } else if span.end.saturating_sub(span.start) < STREAM_FROM {
        Body::from(got.bytes().await.map_err(answer_error)?)
    } else {
        Body::from_stream(got.into_stream())
    };
    let partial = asked.then(|| byte_range::content_range(&span, meta.size));
    let mut res = Response::new(body);
    *res.status_mut() = if asked { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK };
    object_headers(&mut res, &meta, partial)?;
    Ok(res)
}

/// The Range header as a range the store can serve; any other is a 400.
fn requested_range(raw: &str, headers: &HeaderMap) -> Result<Option<GetRange>, Response> {
    let Some(value) = headers.get("range") else { return Ok(None) };
    value.to_str().ok().and_then(byte_range::parse).filter(|r| r.is_valid().is_ok())
        .ok_or_else(|| bad(format!("{raw}: a Range this store can't serve")))
        .map(Some)
}

/// The headers every answer about an object carries, as the store gave the object.
fn object_headers(res: &mut Response, meta: &ObjectMeta, partial: Option<String>) -> Result<(), Response> {
    let h = res.headers_mut();
    if let Some(e_tag) = &meta.e_tag {
        h.insert("etag", header_of(e_tag)?);
    }
    if let Some(version) = &meta.version {
        h.insert("x-pondra-version", header_of(version)?);
    }
    h.insert("x-pondra-size", header_of(&meta.size.to_string())?);
    h.insert("x-pondra-modified-ns", header_of(&nanos(meta.last_modified).to_string())?);
    if let Some(range) = partial {
        h.insert("content-range", header_of(&range)?);
    }
    Ok(())
}

/// A PUT: the body's bytes, written as the headers ask (`If-None-Match: *` creates, `If-Match` updates
/// the version it names, neither overwrites).
async fn put_object(State(store): State<Store>, extract::Path(raw): extract::Path<String>, headers: HeaderMap, body: Body) -> Response {
    put_at(&store, &raw, &headers, body).await.unwrap_or_else(|r| r)
}

async fn put_at(store: &Store, raw: &str, headers: &HeaderMap, body: Body) -> Result<Response, Response> {
    let at = path_of(raw)?;
    let cap = if crate::auth::page_creates(at.as_ref()) { STAGE_MAX } else { MAX_BODY };
    let payload = body_of(headers, body, cap).await?;
    let put = store.put_opts(&at, payload, PutOptions { mode: write_mode(headers), ..Default::default() }).await.map_err(answer_error)?;
    let mut res = StatusCode::OK.into_response();
    if let Some(e_tag) = &put.e_tag {
        res.headers_mut().insert("etag", header_of(e_tag)?);
    }
    if let Some(version) = &put.version {
        res.headers_mut().insert("x-pondra-version", header_of(version)?);
    }
    Ok(res)
}

fn write_mode(headers: &HeaderMap) -> PutMode {
    if text_of(headers, "if-none-match").as_deref() == Some("*") {
        return PutMode::Create;
    }
    match text_of(headers, "if-match") {
        Some(e_tag) => PutMode::Update(UpdateVersion { e_tag: Some(e_tag), version: text_of(headers, "x-pondra-version") }),
        None => PutMode::Overwrite,
    }
}

/// A PUT's body in the frames it arrived in (held once, never copied into one buffer); past `max`, 413 as soon as it is known.
async fn body_of(headers: &HeaderMap, body: Body, max: u64) -> Result<PutPayload, Response> {
    let too_big = || (StatusCode::PAYLOAD_TOO_LARGE, format!("a body past {max} bytes is refused")).into_response();
    if text_of(headers, "content-length").and_then(|n| n.parse::<u64>().ok()).is_some_and(|n| n > max) {
        return Err(too_big());
    }
    let mut frames = Vec::new();
    let mut total = 0u64;
    let mut data = body.into_data_stream();
    while let Some(frame) = data.next().await {
        let frame = frame.map_err(|e| bad(format!("the body couldn't be read: {e}")))?;
        total += frame.len() as u64;
        if total > max {
            return Err(too_big());
        }
        frames.push(frame);
    }
    Ok(PutPayload::from_iter(frames))
}

/// A DELETE: 204 whether or not the object was there (a local disk says NotFound, a memory store
/// doesn't; the client sees the same either way).
async fn delete_object(State(store): State<Store>, extract::Path(raw): extract::Path<String>) -> Response {
    let at = match path_of(&raw) {
        Ok(at) => at,
        Err(r) => return r,
    };
    match store.delete(&at).await {
        Ok(()) | Err(E::NotFound { .. }) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => answer_error(e),
    }
}

/// A POST to `/{to}?from=<path>`: a copy inside the store (`If-None-Match: *` makes it create).
async fn copy_object(State(store): State<Store>, extract::Path(raw): extract::Path<String>, Query(q): Query<CopyFrom>, headers: HeaderMap) -> Response {
    copy_at(&store, &raw, q, &headers).await.unwrap_or_else(|r| r)
}

async fn copy_at(store: &Store, raw: &str, q: CopyFrom, headers: &HeaderMap) -> Result<Response, Response> {
    let to = path_of(raw)?;
    let from = path_of(&q.from.ok_or_else(|| bad("a copy names its source: ?from=<path>"))?)?;
    let mode = if text_of(headers, "if-none-match").as_deref() == Some("*") { CopyMode::Create } else { CopyMode::Overwrite };
    store.copy_opts(&from, &to, CopyOptions { mode, ..Default::default() }).await.map_err(answer_error)?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

// ---- the client side ----

/// What a `Served` store reaches: the door's base URL, and the client that takes the bucket's turns
/// and carries the node's token and TLS.
#[derive(Clone, Debug)]
struct Link { at: String, base: Url, client: HttpClient }

/// A lake's store on the node at `host:port`, read and written through that node's door. Nothing is
/// connected until the first request: a node's TLS and token are set after `open_store` runs.
#[derive(Debug)]
pub struct Served { at: String, made: std::sync::Mutex<Option<(u64, Result<Link, String>)>> }

impl Served {
    pub fn new(host_port: &str) -> Served { Served { at: host_port.to_string(), made: Default::default() } }

    /// The door's link, made at the first request, and again when the node's certificate changes (`tls::changes`).
    fn link(&self) -> Result<Link, String> {
        let shown = crate::tls::changes();
        let mut made = self.made.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, link)) = made.as_ref().filter(|(s, _)| *s == shown) {
            return link.clone();
        }
        let base = Url::parse(&crate::tls::url(&format!("{}/cluster/store", self.at))).map_err(|e| e.to_string());
        let link = base.map(|base| Link { at: self.at.clone(), base, client: crate::budget::client(&format!("pondra://{}", self.at), crate::cluster::process_http()) });
        *made = Some((shown, link.clone()));
        link
    }

    fn link_of(&self) -> object_store::Result<Link> { self.link().map_err(|e| generic(&self.at, e)) }

    fn list_from(&self, prefix: Option<&Path>, offset: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let made = self.link();
        let served = self.at.clone();
        let query = listing_query(prefix, offset);
        let prefix_text = prefix.map(Path::to_string).unwrap_or_default();
        futures::stream::once(async move {
            let link = made.map_err(|e| generic(&served, e))?;
            let answer = link.listing(&query, &prefix_text).await?;
            Ok::<_, E>(lines(chunks(answer.into_body().bytes_stream(), served.clone()), &served))
        })
        .try_flatten()
        .boxed()
    }
}

impl std::fmt::Display for Served {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "pondra://{}", self.at) }
}

/// Until the holder at `at` answers (any HTTP answer, whatever its status), once a second. A node of its
/// lake that starts while the holder is away waits here, and says so once.
pub async fn wait_up(at: &str) {
    let url = crate::tls::url(&format!("{at}/healthz"));
    let mut said = false;
    loop {
        if crate::net::process().client(crate::net::Policy::Cluster).get(url.as_str()).timeout(Duration::from_secs(2)).send().await.is_ok() {
            return;
        }
        if !std::mem::replace(&mut said, true) {
            eprintln!("waiting for pondra://{at} to answer");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// What one request sends: its method, URL and headers, and its body (none, or a payload a try sends
/// again: a `PutPayload` is cheap to copy). `conditional`: a write a second try could find its own
/// first write of.
struct Ask { method: Method, url: Url, headers: HeaderMap, body: Option<PutPayload>, conditional: bool }

impl Link {
    /// The URL of the object at `at`: the base, then each part of the path, percent-encoded on its own.
    fn object(&self, at: &Path) -> object_store::Result<Url> {
        if at.parts_count() == 0 {
            return Err(generic(&self.at, "the root of a store is not an object"));
        }
        let mut url = self.base.clone();
        url.path_segments_mut().map_err(|()| generic(&self.at, "has no path to add an object to"))?.extend(at.parts());
        Ok(url)
    }

    /// Send `ask` and return the answer (its body is the caller's to read). A try waits for the
    /// headers 30 s at most, and a second more for each MiB sent. A try that fails is sent again after
    /// 100 ms and then 400 ms: 3 tries in all. A conditional write is sent again only when it never
    /// left this node, since a second try could find its own first write: a timeout or a 503 is its error.
    async fn send(&self, ask: Ask) -> object_store::Result<HttpResponse> {
        let mib = ask.body.as_ref().map_or(0, |b| b.content_length() as u64 / MIB);
        let wait = Duration::from_secs(30 + mib);
        let mut gaps = [100, 400].map(Duration::from_millis).into_iter();
        loop {
            let sent = tokio::time::timeout(wait, self.client.execute(self.request(&ask)?)).await;
            let answer = match sent {
                Ok(answer) => answer,
                Err(_) => Err(HttpError::new(HttpErrorKind::Timeout, std::io::Error::new(std::io::ErrorKind::TimedOut, "no answer in time"))),
            };
            let again = match &answer {
                Ok(r) => !ask.conditional && matches!(r.status().as_u16(), 502..=504),
                Err(e) => !ask.conditional || e.kind() == HttpErrorKind::Connect,
            };
            match gaps.next() {
                Some(gap) if again => tokio::time::sleep(gap).await,
                _ => return answer.map_err(|e| generic(&self.at, format!("{} {} failed: {e}", ask.method, ask.url.path()))),
            }
        }
    }

    /// The request one try sends, built afresh.
    fn request(&self, ask: &Ask) -> object_store::Result<HttpRequest> {
        let body = ask.body.clone().map_or_else(HttpRequestBody::empty, HttpRequestBody::from);
        let mut req = axum::http::Request::builder()
            .method(ask.method.clone())
            .uri(ask.url.as_str())
            .body(body)
            .map_err(|e| generic(&self.at, e))?;
        *req.headers_mut() = ask.headers.clone();
        Ok(req)
    }

    /// The error for an answer that isn't a success, its body read for the text.
    async fn failed(&self, answer: HttpResponse, path: &str, create: bool) -> E {
        let status = answer.status();
        let headers = answer.headers().clone();
        let body = answer.into_body().bytes().await.map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default();
        error(&self.at, status, &headers, &body, path, create)
    }

    /// The answer to a listing: the door's root with the query, read as a stream by the caller.
    async fn listing(&self, query: &[(&str, String)], prefix: &str) -> object_store::Result<HttpResponse> {
        let mut url = self.base.clone();
        for (key, value) in query {
            url.query_pairs_mut().append_pair(key, value);
        }
        let answer = self.send(Ask { method: Method::GET, url, headers: HeaderMap::new(), body: None, conditional: false }).await?;
        if answer.status() == StatusCode::OK { Ok(answer) } else { Err(self.failed(answer, prefix, false).await) }
    }

    async fn put(&self, at: &Path, payload: PutPayload, mode: PutMode) -> object_store::Result<PutResult> {
        let mut headers = HeaderMap::new();
        let create = matches!(mode, PutMode::Create);
        let conditional = !matches!(mode, PutMode::Overwrite);
        match mode {
            PutMode::Overwrite => {}
            PutMode::Create => {
                headers.insert("if-none-match", HeaderValue::from_static("*"));
            }
            PutMode::Update(version) => {
                let Some(e_tag) = version.e_tag else { return Err(refuse(&self.at, "an update that names no e-tag")) };
                headers.insert("if-match", header_text(&self.at, &e_tag)?);
                if let Some(v) = version.version {
                    headers.insert("x-pondra-version", header_text(&self.at, &v)?);
                }
            }
        }
        let url = self.object(at)?;
        let answer = self.send(Ask { method: Method::PUT, url, headers, body: Some(payload), conditional }).await?;
        if answer.status() != StatusCode::OK {
            return Err(self.failed(answer, at.as_ref(), create).await);
        }
        Ok(PutResult {
            e_tag: text_of(answer.headers(), "etag"),
            version: text_of(answer.headers(), "x-pondra-version"),
            extensions: Default::default(),
        })
    }

    async fn delete(&self, at: &Path) -> object_store::Result<()> {
        let url = self.object(at)?;
        let answer = self.send(Ask { method: Method::DELETE, url, headers: HeaderMap::new(), body: None, conditional: false }).await?;
        if answer.status() == StatusCode::NO_CONTENT { Ok(()) } else { Err(self.failed(answer, at.as_ref(), false).await) }
    }

    async fn copy(&self, from: &Path, to: &Path, create: bool) -> object_store::Result<()> {
        let mut url = self.object(to)?;
        url.query_pairs_mut().append_pair("from", from.as_ref());
        let mut headers = HeaderMap::new();
        if create {
            headers.insert("if-none-match", HeaderValue::from_static("*"));
        }
        let answer = self.send(Ask { method: Method::POST, url, headers, body: None, conditional: create }).await?;
        if answer.status() == StatusCode::NO_CONTENT { Ok(()) } else { Err(self.failed(answer, to.as_ref(), create).await) }
    }
}

/// An operation the door doesn't carry: refused by name, never done some other way.
fn refuse(at: &str, operation: impl Into<String>) -> E {
    E::NotImplemented { operation: operation.into(), implementer: format!("pondra://{at}") }
}

/// Tags and attributes are refused before anything is sent: the door keeps neither (SlateDB tries
/// again without them when a store refuses them, so a refusal is the answer it expects).
fn refuse_tags(at: &str, tags: &TagSet, attributes: &Attributes) -> object_store::Result<()> {
    if tags.is_empty() && attributes.is_empty() { Ok(()) } else { Err(refuse(at, "a write with tags or attributes")) }
}

/// A header value for text this side was given: one no header can carry is refused.
fn header_text(at: &str, text: &str) -> object_store::Result<HeaderValue> {
    HeaderValue::from_str(text).map_err(|e| generic(at, format!("can't send {text:?} in a header: {e}")))
}

/// A multipart upload: its parts are kept until `complete`, which sends them as one PUT (the door's
/// only write of an object).
#[derive(Debug)]
struct Upload { link: Link, at: Path, parts: Vec<PutPayload> }

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.parts.push(data);
        async { Ok(()) }.boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let whole: PutPayload = self.parts.iter().flat_map(|p| p.iter().cloned()).collect();
        self.link.put(&self.at, whole, PutMode::Overwrite).await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.clear();
        Ok(())
    }
}

/// One path of `delete_stream`: deleted, and given back as it was asked for.
async fn delete_one(made: Result<Link, String>, served: String, at: object_store::Result<Path>) -> object_store::Result<Path> {
    let at = at?;
    made.map_err(|e| generic(&served, e))?.delete(&at).await?;
    Ok(at)
}

#[async_trait::async_trait]
impl ObjectStore for Served {
    async fn put_opts(&self, at: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        refuse_tags(&self.at, &opts.tags, &opts.attributes)?;
        self.link_of()?.put(at, payload, opts.mode).await
    }

    async fn put_multipart_opts(&self, at: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        refuse_tags(&self.at, &opts.tags, &opts.attributes)?;
        Ok(Box::new(Upload { link: self.link_of()?, at: at.clone(), parts: Vec::new() }))
    }

    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if options.if_modified_since.is_some() || options.if_unmodified_since.is_some() || options.version.is_some() {
            return Err(refuse(&self.at, "a get with if_modified_since, if_unmodified_since or a version"));
        }
        let link = self.link_of()?;
        let mut headers = HeaderMap::new();
        if let Some(range) = &options.range {
            range.is_valid().map_err(|e| generic(&self.at, e))?;
            headers.insert("range", header_text(&self.at, &byte_range::header(range))?);
        }
        if let Some(e_tag) = &options.if_match {
            headers.insert("if-match", header_text(&self.at, e_tag)?);
        }
        if let Some(e_tag) = &options.if_none_match {
            headers.insert("if-none-match", header_text(&self.at, e_tag)?);
        }
        let method = if options.head { Method::HEAD } else { Method::GET };
        let url = link.object(at)?;
        let answer = link.send(Ask { method, url, headers, body: None, conditional: false }).await?;
        if !answer.status().is_success() {
            return Err(link.failed(answer, &at.to_string(), false).await);
        }
        let meta = object_meta(answer.headers(), at, &self.at)?;
        let range = match answer.status() {
            StatusCode::PARTIAL_CONTENT => content_span(answer.headers(), &self.at)?,
            _ => 0..meta.size,
        };
        let body = chunks(answer.into_body().bytes_stream(), self.at.clone());
        Ok(GetResult {
            payload: GetResultPayload::Stream(body.boxed()),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> {
        let (made, served) = (self.link(), self.at.clone());
        at.map(move |p| delete_one(made.clone(), served.clone(), p)).buffered(8).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> { self.list_from(prefix, None) }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_from(prefix, Some(offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let link = self.link_of()?;
        let mut query = listing_query(prefix, None);
        query.push(("delimiter", "1".to_string()));
        let answer = link.listing(&query, &prefix.map(Path::to_string).unwrap_or_default()).await?;
        let mut body = Box::pin(chunks(answer.into_body().bytes_stream(), self.at.clone()));
        let mut text = Vec::new();
        while let Some(chunk) = body.next().await {
            text.extend_from_slice(&chunk?);
        }
        let listed: Delimited = serde_json::from_slice(&text).map_err(|e| generic(&self.at, format!("sent a listing that isn't JSON: {e}")))?;
        Ok(ListResult {
            common_prefixes: listed.prefixes.iter().map(|p| Path::parse(p)).collect::<Result<_, _>>()?,
            objects: listed.objects.into_iter().map(Meta::meta).collect::<object_store::Result<_>>()?,
            extensions: Default::default(),
        })
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.link_of()?.copy(from, to, matches!(options.mode, CopyMode::Create)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use std::ops::Range;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use object_store::Attribute;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;

    /// Each refusal of `checked` says its reason, and the cases it lets through pass.
    #[test]
    fn a_node_starts_on_a_store_only_as_its_flags_allow() {
        let why = |dir: &str, reader: bool, admin: bool, serving: bool| checked(dir, reader, admin, serving).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(why("/lake", false, true, true).is_empty(), "serving a folder with the admin token");
        assert!(why("/lake", false, false, false).is_empty(), "a folder, served by no one");
        assert!(why("memory://m", false, true, true).is_empty(), "serving a lake in memory");
        assert!(why("pondra://127.0.0.1:1", false, true, false).is_empty(), "a node of a served lake, with the admin token");
        assert!(why("/lake", true, true, true).contains("a --reader never leads"));
        assert!(why("s3://b/x", false, true, true).contains("reached by its own URL"));
        assert!(why("/lake", false, false, true).contains("needs --admin-token"));
        assert!(why("pondra://127.0.0.1:1", false, false, false).contains("admin token its holder has"));
    }

    /// Serve `app` on a port of this machine.
    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("127.0.0.1:{port}")
    }

    /// The store's door, mounted as the node mounts it.
    async fn serve_store(store: Store) -> String { serve(Router::new().nest_service("/cluster/store", door(store))).await }

    /// The variant of an error: what the two sides must agree on.
    fn variant(e: &E) -> &'static str {
        match e {
            E::NotFound { .. } => "NotFound",
            E::AlreadyExists { .. } => "AlreadyExists",
            E::Precondition { .. } => "Precondition",
            E::NotModified { .. } => "NotModified",
            E::NotImplemented { .. } => "NotImplemented",
            E::NotSupported { .. } => "NotSupported",
            E::PermissionDenied { .. } => "PermissionDenied",
            E::Unauthenticated { .. } => "Unauthenticated",
            E::InvalidPath { .. } => "InvalidPath",
            E::Generic { .. } => "Generic",
            _ => "other",
        }
    }

    fn outcome<T>(r: object_store::Result<T>) -> Result<(), &'static str> { r.map(|_| ()).map_err(|e| variant(&e)) }

    /// A read as the test compares it: the metadata, the range and the bytes (none for a HEAD), or
    /// the failure's variant.
    type Read = Result<(ObjectMeta, Range<u64>, Vec<u8>), &'static str>;

    async fn read(r: object_store::Result<GetResult>, head: bool) -> Read {
        let got = r.map_err(|e| variant(&e))?;
        let (meta, span) = (got.meta.clone(), got.range.clone());
        let bytes = if head { Vec::new() } else { got.bytes().await.map_err(|e| variant(&e))?.to_vec() };
        Ok((meta, span, bytes))
    }

    /// Read `at` through the `Served` and on the store, and say they agree.
    async fn both_reads(served: &Served, store: &Store, at: &Path, opts: GetOptions, case: &str) {
        let head = opts.head;
        let a = read(served.get_opts(at, opts.clone()).await, head).await;
        let b = read(store.get_opts(at, opts).await, head).await;
        assert_eq!(a, b, "get {case}");
    }

    fn ranged(r: GetRange) -> GetOptions { GetOptions { range: Some(r), ..Default::default() } }

    /// A listing, sorted by path (a store's own order is its business).
    async fn listed(s: BoxStream<'static, object_store::Result<ObjectMeta>>) -> Result<Vec<ObjectMeta>, &'static str> {
        let mut all: Vec<ObjectMeta> = s.try_collect().await.map_err(|e| variant(&e))?;
        all.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        Ok(all)
    }

    /// A delimited listing, both sorted.
    async fn delimited(r: object_store::Result<ListResult>) -> Result<(Vec<ObjectMeta>, Vec<String>), &'static str> {
        let r = r.map_err(|e| variant(&e))?;
        let mut objects = r.objects;
        objects.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        let mut prefixes: Vec<String> = r.common_prefixes.iter().map(Path::to_string).collect();
        prefixes.sort();
        Ok((objects, prefixes))
    }

    /// The whole checklist against one store, once through the door and once on the store itself.
    /// `updates`: the store changes an object in place (a memory store does; a local disk refuses).
    async fn check(store: Store, updates: bool) {
        let at = serve_store(store.clone()).await;
        let served = Served::new(&at);
        let path = Path::from("k/one");

        // put, and what the put answers is what the store has
        let put = served.put(&path, PutPayload::from_static(b"hello")).await.expect("put through the Served");
        let head = store.head(&path).await.expect("the store has the object");
        assert_eq!((&put.e_tag, &put.version), (&head.e_tag, &head.version), "put: the PutResult is the store's");
        let e_tag = head.e_tag.clone().expect("an e-tag");

        // gets: the whole object, every kind of range, a range past the end, Suffix(0), HEAD
        for (case, opts) in [
            ("whole", GetOptions::default()),
            ("2..5", ranged(GetRange::Bounded(2..5))),
            ("0..5, ending on the last byte", ranged(GetRange::Bounded(0..5))),
            ("an offset", ranged(GetRange::Offset(2))),
            ("a suffix", ranged(GetRange::Suffix(3))),
            ("a range past the end", ranged(GetRange::Bounded(3..100))),
            ("suffix 0", ranged(GetRange::Suffix(0))),
            ("head", GetOptions { head: true, ..Default::default() }),
        ] {
            both_reads(&served, &store, &path, opts, case).await;
        }

        // an empty object, whole and with a suffix
        let empty = Path::from("k/empty");
        served.put(&empty, PutPayload::default()).await.expect("put an empty object");
        both_reads(&served, &store, &empty, GetOptions::default(), "an empty object, whole").await;
        both_reads(&served, &store, &empty, ranged(GetRange::Suffix(5)), "an empty object, suffix 5").await;

        // a 9 MiB object: streamed, whole and by a range
        let big = Path::from("k/big");
        let bytes: Vec<u8> = (0..9 * MIB).map(|i| (i % 251) as u8).collect();
        served.put(&big, PutPayload::from(bytes)).await.expect("put 9 MiB");
        both_reads(&served, &store, &big, GetOptions::default(), "9 MiB, whole").await;
        both_reads(&served, &store, &big, ranged(GetRange::Bounded(1..9_000_000)), "9 MiB, 1..9000000").await;

        // conditional gets, and a missing path
        both_reads(&served, &store, &path, GetOptions { if_none_match: Some(e_tag.clone()), ..Default::default() }, "if_none_match its e-tag").await;
        both_reads(&served, &store, &path, GetOptions { if_match: Some("wrong-etag".into()), ..Default::default() }, "if_match a wrong e-tag").await;
        both_reads(&served, &store, &path, GetOptions { if_match: Some(e_tag.clone()), ..Default::default() }, "if_match the e-tag").await;
        both_reads(&served, &store, &Path::from("k/missing"), GetOptions::default(), "a missing path").await;

        // creates: the second is AlreadyExists on both sides
        let fresh = Path::from("k/fresh");
        let create = || PutOptions { mode: PutMode::Create, ..Default::default() };
        served.put_opts(&fresh, PutPayload::from_static(b"a"), create()).await.expect("the first create");
        assert_eq!(
            outcome(served.put_opts(&fresh, PutPayload::from_static(b"b"), create()).await),
            outcome(store.put_opts(&fresh, PutPayload::from_static(b"b"), create()).await),
            "create twice"
        );

        // updates: a wrong e-tag is refused; the right one changes the bytes where the store allows it
        let update = |e_tag: &str| PutOptions { mode: PutMode::Update(UpdateVersion { e_tag: Some(e_tag.into()), version: None }), ..Default::default() };
        assert_eq!(
            outcome(served.put_opts(&path, PutPayload::from_static(b"nope"), update("wrong-etag")).await),
            outcome(store.put_opts(&path, PutPayload::from_static(b"nope"), update("wrong-etag")).await),
            "update with a wrong e-tag"
        );
        if updates {
            served.put_opts(&path, PutPayload::from_static(b"changed"), update(&e_tag)).await.expect("update with the right e-tag");
            both_reads(&served, &store, &path, GetOptions::default(), "after an update").await;
        } else {
            assert_eq!(
                outcome(served.put_opts(&path, PutPayload::from_static(b"changed"), update(&e_tag)).await),
                Err("NotImplemented"),
                "an update the store refuses by name"
            );
        }

        // a path with every awkward character: put, get, list, copy and delete under one Path
        let awkward = Path::from("files/a b#%é?.txt");
        served.put(&awkward, PutPayload::from_static(b"awkward")).await.expect("put an awkward path");
        both_reads(&served, &store, &awkward, GetOptions::default(), "an awkward path").await;
        let files = Path::from("files");
        assert_eq!(listed(served.list(Some(&files))).await, listed(store.list(Some(&files))).await, "list an awkward path");
        let copied = Path::from("files/copy b#%é?.txt");
        served.copy_opts(&awkward, &copied, CopyOptions::default()).await.expect("copy an awkward path");
        both_reads(&served, &store, &copied, GetOptions::default(), "a copy of an awkward path").await;
        served.delete(&awkward).await.expect("delete an awkward path");
        both_reads(&served, &store, &awkward, GetOptions::default(), "a deleted awkward path").await;

        // copies: Create onto an existing path is AlreadyExists; a copy reads back its bytes
        let k_copy = Path::from("k/copy");
        assert_eq!(
            outcome(served.copy_opts(&path, &path, CopyOptions { mode: CopyMode::Create, ..Default::default() }).await),
            outcome(store.copy_opts(&path, &path, CopyOptions { mode: CopyMode::Create, ..Default::default() }).await),
            "copy Create onto an existing path"
        );
        served.copy_opts(&path, &k_copy, CopyOptions::default()).await.expect("copy");
        both_reads(&served, &store, &k_copy, GetOptions::default(), "a copy").await;

        // deletes: the path is gone, and a delete of a missing path is Ok
        served.delete(&k_copy).await.expect("delete");
        both_reads(&served, &store, &k_copy, GetOptions::default(), "after a delete").await;
        served.delete(&Path::from("k/never")).await.expect("a delete of a missing path is Ok");

        // a multipart upload of three parts reads back as their concatenation
        let multi = Path::from("k/multi");
        let mut upload = served.put_multipart_opts(&multi, PutMultipartOptions::default()).await.expect("start an upload");
        for part in ["one-", "two-", "three"] {
            upload.put_part(PutPayload::from_static(part.as_bytes())).await.expect("a part");
        }
        upload.complete().await.expect("complete");
        both_reads(&served, &store, &multi, GetOptions::default(), "multipart").await;

        // what the door doesn't carry is refused by name, before anything is sent
        let with_attribute = PutOptions { attributes: [(Attribute::ContentType, "text/plain")].into_iter().collect(), ..Default::default() };
        assert_eq!(outcome(served.put_opts(&fresh, PutPayload::from_static(b"x"), with_attribute).await), Err("NotImplemented"), "an attribute");
        let since = GetOptions { if_modified_since: Some(DateTime::from_timestamp_nanos(0)), ..Default::default() };
        assert_eq!(outcome(served.get_opts(&path, since).await), Err("NotImplemented"), "if_modified_since");

        // listings: 2,500 objects under p/ and one under p/q/
        for i in 0..2_500 {
            served.put(&Path::from(format!("p/obj-{i:05}")), PutPayload::from_static(b"x")).await.expect("put");
        }
        served.put(&Path::from("p/q/x"), PutPayload::from_static(b"x")).await.expect("put");
        let p = Path::from("p");
        let all = listed(store.list(Some(&p))).await;
        assert_eq!(all.as_ref().map(Vec::len), Ok(2501), "the store lists 2,501");
        assert_eq!(listed(served.list(Some(&p))).await, all, "list p");
        let offset = all.as_ref().expect("a listing")[999].location.clone();
        assert_eq!(
            listed(served.list_with_offset(Some(&p), &offset)).await,
            listed(store.list_with_offset(Some(&p), &offset)).await,
            "list_with_offset from the 1,000th"
        );
        let split = delimited(served.list_with_delimiter(Some(&p)).await).await;
        assert_eq!(split, delimited(store.list_with_delimiter(Some(&p)).await).await, "list_with_delimiter p");
        let (objects, prefixes) = split.expect("a delimited listing");
        assert_eq!((objects.len(), prefixes), (2500, vec!["p/q".to_string()]), "p/'s objects and prefixes");

        // the awkward answers: a copy's and a listing's errors and variants agree (above); a Range the
        // door can't read is a 400 with the door's header, from a client that never sends it
        let raw = reqwest::Client::new().get(format!("http://{at}/cluster/store/k/one")).header("range", "bytes=x").send().await.expect("a request");
        assert_eq!(
            (raw.status().as_u16(), raw.headers().get("x-pondra-store").and_then(|v| v.to_str().ok()).map(str::to_string)),
            (400, Some("1".to_string())),
            "a Range the door can't read"
        );

        // a node without a door answers Generic, naming the door
        let plain = serve(Router::new()).await;
        let err = Served::new(&plain).get(&path).await.expect_err("no door, no object");
        assert!(matches!(err, E::Generic { .. }) && err.to_string().contains("without a store door"), "no door: {err}");
    }

    /// Retries, in front of the door: 503 to the first requests it sees, then the door's answers.
    async fn check_retries(store: Store) {
        let fails = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(AtomicUsize::new(0));
        let (f, s) = (fails.clone(), seen.clone());
        let flaky = Router::new()
            .nest_service("/cluster/store", door(store.clone()))
            .layer(middleware::from_fn(move |req: axum::extract::Request, next: middleware::Next| {
                let (f, s) = (f.clone(), s.clone());
                async move {
                    s.fetch_add(1, SeqCst);
                    if f.fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1)).is_ok() {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    next.run(req).await
                }
            }));
        let via = Served::new(&serve(flaky).await);
        store.put(&Path::from("k/one"), PutPayload::from_static(b"hello")).await.expect("put on the store");

        fails.store(2, SeqCst);
        seen.store(0, SeqCst);
        via.get(&Path::from("k/one")).await.expect("a get answered 503 twice is sent again");
        assert_eq!(seen.load(SeqCst), 3, "a get is tried 3 times");

        fails.store(1, SeqCst);
        seen.store(0, SeqCst);
        let refused = Path::from("k/refused");
        let err = via
            .put_opts(&refused, PutPayload::from_static(b"z"), PutOptions { mode: PutMode::Create, ..Default::default() })
            .await
            .expect_err("a create answered 503 is an error at once");
        assert_eq!((variant(&err), seen.load(SeqCst)), ("Generic", 1), "a conditional write is sent once");
        assert!(matches!(store.head(&refused).await, Err(E::NotFound { .. })), "the store holds nothing");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_served_store_answers_as_the_store_does() {
        let memory: Store = Arc::new(InMemory::new());
        check(memory.clone(), true).await;
        check_retries(memory).await;

        let dir = std::env::temp_dir().join(format!("pondra-served-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let disk: Store = Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
        check(disk, false).await;
        std::fs::remove_dir_all(&dir).ok();

        // (a lake's folder as `open_store` opens it: it takes the conditional overwrites)
        let dir = std::env::temp_dir().join(format!("pondra-served-folder-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let folder: Store = Arc::new(crate::store::Local(LocalFileSystem::new_with_prefix(&dir).unwrap()));
        check(folder, true).await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn a_listing_comes_apart_and_together_across_chunks() {
        let one = serde_json::to_string(&Meta { path: "a/one".into(), size: 3, modified_ns: 1_700_000_000_000_000_001, e_tag: Some("e1".into()), version: None }).unwrap();
        let two = serde_json::to_string(&Meta { path: "a/two".into(), size: 4, modified_ns: 0, e_tag: None, version: Some("v2".into()) }).unwrap();
        let text = format!("{one}\n{two}\n");
        let chunks: Vec<object_store::Result<Bytes>> = text.as_bytes().chunks(7).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
        let got: Vec<ObjectMeta> = lines(futures::stream::iter(chunks), "h:1").try_collect().await.unwrap();
        assert_eq!(got.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(), ["a/one", "a/two"]);
        assert_eq!((got[0].size, got[0].e_tag.as_deref(), got[1].version.as_deref()), (3, Some("e1"), Some("v2")));
        assert_eq!(got[0].last_modified, DateTime::from_timestamp_nanos(1_700_000_000_000_000_001), "times come back exactly");

        let failed: Vec<object_store::Result<Bytes>> = vec![Ok(Bytes::from_static(b"{\"error\":\"gone\",\"status\":404}\n"))];
        let err = lines(futures::stream::iter(failed), "h:1").try_collect::<Vec<_>>().await.unwrap_err();
        assert!(matches!(err, E::NotFound { .. }), "a failure line is the error it carries: {err}");

        let midway: Vec<object_store::Result<Bytes>> = vec![Ok(Bytes::from_static(b"{\"path\":\"a\""))];
        let err = lines(futures::stream::iter(midway), "h:1").try_collect::<Vec<_>>().await.unwrap_err();
        assert!(matches!(err, E::Generic { .. }) && err.to_string().contains("ended midway"), "a body ending midway: {err}");
    }

    /// A page's door: the lake's files and log are read, ranged, listed and found missing as the door answers them; the
    /// catalog, a listing with no prefix, and every write are refused, and the store is left as it was.
    #[tokio::test]
    async fn a_page_reads_a_lakes_files_and_log_and_nothing_else() {
        let store: Store = Arc::new(InMemory::new());
        store.put(&Path::from("data/t/a.parquet"), PutPayload::from_static(b"0123456789")).await.expect("a data file");
        store.put(&Path::from("log/x.seg"), PutPayload::from_static(b"segment")).await.expect("a log file");
        store.put(&Path::from("catalog/manifest/1"), PutPayload::from_static(b"catalog")).await.expect("a catalog object");
        let at = serve(Router::new().nest_service("/store", files_door(store.clone()))).await;
        let url = |rest: &str| format!("http://{at}/store{rest}");
        let http = reqwest::Client::new();

        let whole = http.get(url("/data/t/a.parquet")).send().await.expect("a get");
        assert_eq!(whole.status().as_u16(), 200);
        assert_eq!(whole.bytes().await.expect("the bytes").to_vec(), b"0123456789".to_vec());
        let tail = http.get(url("/data/t/a.parquet")).header("range", "bytes=-4").send().await.expect("a ranged get");
        assert_eq!(tail.status().as_u16(), 206);
        let span = tail.headers().get("content-range").and_then(|v| v.to_str().ok()).map(str::to_string);
        assert_eq!((span.as_deref(), tail.bytes().await.expect("the bytes").to_vec()), (Some("bytes 6-9/10"), b"6789".to_vec()));
        assert_eq!(http.head(url("/data/t/a.parquet")).send().await.expect("a head").status().as_u16(), 200);
        let log = http.get(url("/log/x.seg")).send().await.expect("a get of the log");
        assert_eq!(log.bytes().await.expect("the bytes").to_vec(), b"segment".to_vec());
        assert_eq!(http.get(url("/data/x")).send().await.expect("a get").status().as_u16(), 404, "a missing file");

        // a listing of a folder of the lake, with its slash or without it
        for rest in ["?prefix=data/", "?prefix=data"] {
            let listed = http.get(url(rest)).send().await.expect("a listing");
            assert_eq!(listed.status().as_u16(), 200, "{rest}");
            let text = listed.text().await.expect("the listing");
            assert!(text.contains("data/t/a.parquet") && !text.contains("catalog"), "{rest}: {text}");
        }

        // refused: the catalog, a listing of it or of the whole store, and every write
        for (what, res) in [
            ("a catalog object", http.get(url("/catalog/manifest/1")).send().await),
            ("a listing of the catalog", http.get(url("?prefix=catalog/")).send().await),
            ("a listing with no prefix", http.get(url("?delimiter=1")).send().await),
            ("a put", http.put(url("/data/t/b.parquet")).body("new").send().await),
            ("a delete", http.delete(url("/data/t/a.parquet")).send().await),
            ("a copy", http.post(url("/data/t/c.parquet?from=data/t/a.parquet")).send().await),
        ] {
            let res = res.expect("a request");
            assert_eq!((res.status().as_u16(), res.headers().contains_key("x-pondra-store")), (403, true), "{what}");
        }
        assert!(matches!(store.head(&Path::from("data/t/b.parquet")).await, Err(E::NotFound { .. })), "a refused put wrote nothing");
        store.head(&Path::from("data/t/a.parquet")).await.expect("a refused delete deleted nothing");
        store.head(&Path::from("data/t/c.parquet")).await.expect_err("a refused copy copied nothing");
    }

    /// The user a page's requests are for in these tests (its slug is `616c69`).
    fn ali() -> crate::auth::Principal {
        crate::auth::Principal { name: "ali".into(), door: "http", operator: false, ..crate::auth::Principal::node() }
    }

    /// A request as a user's: the guard sets the principal, which `files_door` reads.
    async fn as_ali(req: extract::Request, next: middleware::Next) -> Response { crate::auth::WHO.scope(ali(), next.run(req)).await }

    /// A page's door takes a create of its own staged file once (a PUT with `If-None-Match: *`: the second is 412 and the bytes
    /// stay), refuses another user's slug, a PUT without the header, a PUT of the catalog, of the lake's files and of its log,
    /// and a DELETE, each with the door's words; a create past 64 MB is 413. Nothing refused is written.
    #[tokio::test]
    async fn a_page_stages_only_its_own_files_once() {
        let store: Store = Arc::new(InMemory::new());
        store.put(&Path::from("data/t/a.parquet"), PutPayload::from_static(b"0123456789")).await.expect("a data file");
        let at = serve(Router::new().nest_service("/store", files_door(store.clone())).layer(middleware::from_fn(as_ali))).await;
        let url = |rest: &str| format!("http://{at}/store{rest}");
        let http = reqwest::Client::new();

        let made = http.put(url("/stage/616c69/j1/0.parquet")).header("if-none-match", "*").body("new").send().await.expect("a put");
        assert_eq!(made.status().as_u16(), 200, "its own staged file is stored");
        let again = http.put(url("/stage/616c69/j1/0.parquet")).header("if-none-match", "*").body("newer").send().await.expect("a second put");
        assert_eq!(again.status().as_u16(), 412, "a file that is there is not overwritten");
        let kept = store.get(&Path::from("stage/616c69/j1/0.parquet")).await.expect("the file").bytes().await.expect("the bytes");
        assert_eq!(kept.to_vec(), b"new".to_vec(), "the second put wrote nothing");

        let words = "a page writes only its own staged files of the lake";
        for (what, res) in [
            ("another user's slug", http.put(url("/stage/626f62/j1/0.parquet")).header("if-none-match", "*").body("new").send().await),
            ("a put without the header", http.put(url("/stage/616c69/j1/1.parquet")).body("new").send().await),
            ("a put of the catalog", http.put(url("/catalog/x")).header("if-none-match", "*").body("new").send().await),
            ("a put of the lake's files", http.put(url("/data/t/c.parquet")).header("if-none-match", "*").body("new").send().await),
            ("a put of the log", http.put(url("/log/x.seg")).header("if-none-match", "*").body("segment").send().await),
            // (a published Delta view's next version, put first, would be taken for the lake's own: delta.rs `applied`)
            ("a put of a published view's file", http.put(url("/data/t/_delta_log/00000000000000000001.json")).header("if-none-match", "*").body("{}").send().await),
            ("a delete", http.delete(url("/data/t/a.parquet")).send().await),
        ] {
            let res = res.expect("a request");
            assert_eq!((res.status().as_u16(), res.headers().contains_key("x-pondra-store")), (403, true), "{what}");
            assert!(res.text().await.expect("the words").contains(words), "{what}: the door says what a page may write");
        }
        // a create past 64 MB (a body of chunks, so its length is not known up front): 413, and nothing is written
        let chunks = (0..64).map(|_| Ok::<_, std::io::Error>(Bytes::from(vec![0u8; 1 << 20]))).chain(std::iter::once(Ok(Bytes::from_static(b"!"))));
        let big = http.put(url("/stage/616c69/j2/0.parquet")).header("if-none-match", "*").body(reqwest::Body::wrap_stream(futures::stream::iter(chunks))).send().await.expect("a big put");
        assert_eq!(big.status().as_u16(), 413, "a staged file past 64 MB is refused");
        store.head(&Path::from("stage/616c69/j2/0.parquet")).await.expect_err("a refused create wrote nothing");
        store.head(&Path::from("stage/626f62/j1/0.parquet")).await.expect_err("another user's slug wrote nothing");
        store.head(&Path::from("catalog/x")).await.expect_err("a refused put of the catalog wrote nothing");
        store.head(&Path::from("data/t/c.parquet")).await.expect_err("a refused put of the lake's files wrote nothing");
        store.head(&Path::from("data/t/_delta_log/00000000000000000001.json")).await.expect_err("a refused put of a published view wrote nothing");
        store.head(&Path::from("data/t/a.parquet")).await.expect("a refused delete deleted nothing");
    }

    /// A joined page's store reads the lake's files through its node, as the node's own store answers them: a whole read,
    /// a suffix, a head, a listing and a missing file. The catalog and every write are refused by name, and nothing is written.
    #[tokio::test]
    async fn a_joined_page_reads_a_lakes_files_through_its_node() {
        let store: Store = Arc::new(InMemory::new());
        store.put(&Path::from("data/t/a.parquet"), PutPayload::from_static(b"0123456789")).await.expect("a data file");
        store.put(&Path::from("catalog/x"), PutPayload::from_static(b"catalog")).await.expect("a catalog object");
        let at = serve(Router::new().nest_service("/store", files_door(store.clone()))).await;
        let joined = crate::joined::Joined::new(&format!("http://{at}"), "Bearer page-session");
        let file = Path::from("data/t/a.parquet");

        let whole = joined.get(&file).await.expect("a get");
        assert_eq!(whole.meta.size, 10, "the size the door sends");
        assert_eq!(whole.bytes().await.expect("the bytes").to_vec(), b"0123456789".to_vec());
        let tail = joined.get_opts(&file, ranged(GetRange::Suffix(4))).await.expect("a suffix get");
        assert_eq!(tail.range, 6..10, "the span the door answers");
        assert_eq!(tail.bytes().await.expect("the bytes").to_vec(), b"6789".to_vec());
        assert_eq!(joined.head(&file).await.expect("a head").size, 10);

        let found = listed(joined.list(Some(&Path::from("data")))).await.expect("a listing");
        assert_eq!(found.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(), ["data/t/a.parquet"]);
        let split = joined.list_with_delimiter(Some(&Path::from("data/t"))).await.expect("a delimited listing");
        assert_eq!(split.objects.len(), 1, "the file, under its folder");

        let missing = joined.get(&Path::from("data/x")).await.expect_err("a missing file");
        assert!(matches!(missing, E::NotFound { .. }), "a missing file: {missing}");
        let catalog = joined.get(&Path::from("catalog/x")).await.expect_err("a catalog object");
        assert!(matches!(catalog, E::NotFound { .. }), "the catalog is not there for a page: {catalog}");
        assert!(listed(joined.list(Some(&Path::from("catalog")))).await.expect("a listing of the catalog").is_empty(), "nor is a listing of it");
        let write = joined.put(&Path::from("data/t/b.parquet"), PutPayload::from_static(b"new")).await.expect_err("a put");
        assert!(matches!(write, E::NotSupported { .. }), "a put is refused by name: {write}");
        store.head(&Path::from("data/t/b.parquet")).await.expect_err("a refused put wrote nothing");
    }
}
