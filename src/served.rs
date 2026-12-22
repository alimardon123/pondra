//! A lake's store over HTTP (ADR-072 §8). A node serves any store it holds, at `/cluster/store`
//! (`door`), and another node reads and writes that store through `Served` (`served_store.rs`), an `ObjectStore` that
//! talks to the door. So a lake held in one node's memory or folder can have more nodes with no
//! bucket: they reach the store through the node that holds it, and everything else (the log, the
//! catalog, terms, tiering, spreading) goes through `ObjectStore` as it does for a bucket. The node
//! that serves a store leads its lake, and the others never claim a term (`checked`, invariant 299).


use crate::byte_range;
use crate::store_wire::{folder_of_lake, nanos, text_of, Delimited, Failed, Meta};
use crate::store::Store;
use axum::body::Body;
use axum::extract::{self, Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{CopyMode, CopyOptions, Error as E, GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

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

/// Passes a request only from whoever runs the nodes (`Principal::operator`: their admin token, or the
/// program that started the node). The guard has let the request in as a sign-in, and says who it was.
async fn operator_only(req: extract::Request, next: middleware::Next) -> Response {
    if req.extensions().get::<crate::auth::Principal>().is_some_and(|p| p.operator) {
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

/// The page's store door on every node's port: `/store`, a page's reads of the lake's files and log and its staged
/// creates (`files_door`; an admin's sign-in, `Auth::needed`), added to the node's routes by the store itself
/// (`statement::Routes`), so the HTTP door names nothing of it (step 13-10).
pub static PAGE_STORE: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "page store",
    requires: &[],
    register: |r| r.section_mut::<crate::statement::Routes>().add("page store", |app| Router::new().nest_service("/store", files_door(app.lake.store.clone()))),
};

/// Passes a page's request only when it reads one of the lake's files (GET or HEAD of an object), lists one of its
/// folders, or creates a file of its own staged rows (`auth::page_creates`: a PUT with `If-None-Match: *`, which the store
/// refuses when it is there). A create takes one of the `turns`, and waits `STAGE_WAIT` for it at most (503 past that: a
/// page's client sends a create once and waits for its answer). The object's path is parsed as `get_at` parses it, so the
/// door reads and writes what this lets through.
async fn lake_files_only(State(turns): State<Arc<Semaphore>>, who: Option<extract::Extension<crate::auth::Principal>>, object: Option<extract::Path<String>>, Query(listing): Query<Listing>, req: extract::Request, next: middleware::Next) -> Response {
    let at = object.map(|extract::Path(raw)| path_of(&raw).map(|at| at.to_string()).unwrap_or_default());
    let lake = match &at {
        Some(at) => crate::store::lake_file(at),
        None => listing.prefix.as_deref().is_some_and(folder_of_lake),
    };
    let reads = matches!(*req.method(), Method::GET | Method::HEAD);
    let creates = at.as_deref().is_some_and(|at| crate::auth::page_creates(who.as_deref(), at)) && *req.method() == Method::PUT && text_of(req.headers(), "if-none-match").as_deref() == Some("*");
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
async fn put_object(State(store): State<Store>, who: Option<extract::Extension<crate::auth::Principal>>, extract::Path(raw): extract::Path<String>, headers: HeaderMap, body: Body) -> Response {
    put_at(&store, who.as_deref(), &raw, &headers, body).await.unwrap_or_else(|r| r)
}

async fn put_at(store: &Store, who: Option<&crate::auth::Principal>, raw: &str, headers: &HeaderMap, body: Body) -> Result<Response, Response> {
    let at = path_of(raw)?;
    let cap = if crate::auth::page_creates(who, at.as_ref()) { STAGE_MAX } else { MAX_BODY };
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


#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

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
    async fn as_ali(mut req: extract::Request, next: middleware::Next) -> Response {
        req.extensions_mut().insert(ali());
        next.run(req).await
    }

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
}
