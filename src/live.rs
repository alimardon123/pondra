//! Live queries (ADR-028): `GET /live?sql=…` (or `POST /live`, its body as `POST /sql` takes it,
//! with `$name` parameters) answers a query now, and again each time a commit changes a table it
//! reads — its own, through views, or an attached lake's — as JSON lines `{"at": commit, "rows":
//! […]}`. An answer that comes out the same isn't sent again, and a busy table is queried at most
//! once every `every_ms` (100). A live query is its open connection: once the client goes, nothing
//! runs for it. `POST /live` with `{"queries": [{"id", "sql", "params"?, "session"?}]}` watches
//! several on one connection, each line naming its query's `id` (a page's: a browser opens six
//! connections to a host at most, and live answers each holding one left nothing for the rest).
use crate::statement::{App, Session};
#[cfg(feature = "doors")]
use axum::body::Body;
#[cfg(feature = "doors")]
use axum::extract::{Query, State};
#[cfg(feature = "doors")]
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use serde::Deserialize;
use std::time::Duration;
use crate::clock::Instant;

/// `/live`, which every node's port serves (`statement::Routes`).
#[cfg(feature = "doors")]
pub static LIVE: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "live",
    requires: &[],
    register: |r| r.section_mut::<crate::statement::Routes>().add("live", |_| axum::Router::new().route("/live", axum::routing::get(live).post(live))),
};

#[derive(Deserialize)]
pub struct Params {
    pub sql: Option<String>,
    pub every_ms: Option<u64>,
}

/// Several live queries on one connection, each with its own session (a console tab's).
#[derive(Deserialize)]
struct Many {
    queries: Vec<One>,
}

#[derive(Deserialize)]
struct One {
    id: String,
    sql: String,
    #[serde(default)]
    params: Option<Box<serde_json::value::RawValue>>,
    session: Option<String>,
}

/// What the query reads, and where the log was when it last looked.
struct Watch {
    app: App,
    sql: String,
    /// Its context (`context.rs`): one statement, read again at each look, so its text is parsed once.
    context: std::sync::Arc<crate::context::Context>,
    sources: crate::follow::Sources, // the tables and attached lakes it reads (`follow::sources`)
    seen: u64,             // the last commit looked at
    print: Option<u64>,    // what the tables were then (their definitions and files)
    answer: Option<u64>,   // the last answer sent
    next: Instant,         // not queried again before this
    every: Duration,
    session: Option<Session>, // the session whose temporary tables it may read
    who: crate::auth::Principal, // whose it is, as its door signed it in
    current: tokio::sync::watch::Receiver<crate::auth::Principal>, // and as `follow_until` last signed it in (`rights::followed`)
    follows: bool,               // (false for the nodes' own, which `follow_until` never signs in again)
    temps: u64,              // their changes when it last looked
    tag: String,             // what its lines start with: `"id":…,` when it shares a connection
    _open: Open,             // (counted in /stats while its client listens)
}

/// Live queries open on this node now (`/stats`: `live_queries`).
pub static OPEN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

struct Open;

impl Open {
    fn new() -> Open {
        OPEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Open
    }
}

impl Drop for Open {
    fn drop(&mut self) { OPEN.fetch_sub(1, std::sync::atomic::Ordering::Relaxed); }
}

/// The answers end once the caller may no longer have them: its sign-in revoked, expired, or no longer a reader, asked again
/// as the commit that moves the lake's rights is applied (`rights::follow_until`), whether or not they change; each answer is as its sign-in and grants
/// are then (`lines`). The node's `/live`, as its door answers it: `open`, and a query that doesn't open is 400 with its words.
#[cfg(feature = "doors")]
pub async fn live(State(app): State<App>, Query(p): Query<Params>, who: Option<axum::Extension<crate::auth::Principal>>, headers: axum::http::HeaderMap, body: bytes::Bytes) -> Response {
    let who = who.map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None), |w| w.0); // (its door's sign-in: the guard puts one on every request)
    match open(&app, &who, &headers, p, &body).await {
        Ok(lines) => ([("content-type", "application/x-ndjson")], Body::from_stream(lines)).into_response(),
        Err(e) => (axum::http::StatusCode::BAD_REQUEST, crate::codes::told(&e, who.scope.shows_code())).into_response(),
    }
}

/// `/live`'s answers for `who`, as lines of NDJSON (`lines`): one query (`p.sql`, or the body as `POST /sql` takes it), or several
/// (the body's `{"queries": …}`, one connection). `headers` are the request's: its session and content type, and its `authorization`
/// as the sign-in that ends the answers (`header`). Refused before any line is made, as an Err: a query that doesn't open. The lines
/// go on until the caller may no longer have them (`followed`), or the node's door closes (`Drain::endless`). A page calls it too.
pub async fn open(app: &App, who: &crate::auth::Principal, headers: &http::HeaderMap, p: Params, body: &bytes::Bytes) -> anyhow::Result<futures::stream::BoxStream<'static, std::io::Result<bytes::Bytes>>> {
    let every = Duration::from_millis(p.every_ms.unwrap_or(100).max(10));
    let follows = !who.operator;
    let (revoked, current) = crate::follow::followed(app.clone(), Some(who.clone()), !follows, header(headers), |p| p.role >= crate::auth::Role::Read);
    let signed = (&current, follows);
    let kind = headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    if let Ok(Many { queries }) = serde_json::from_slice::<Many>(body) {
        let mut all = Vec::with_capacity(queries.len());
        for q in queries {
            let mut h = headers.clone(); // (its own session: the header the query names, checked as a request's)
            match q.session.as_deref().and_then(|s| http::HeaderValue::from_str(s).ok()) {
                Some(v) => h.insert("x-pondra-session", v),
                None => h.remove("x-pondra-session"),
            };
            h.remove(crate::statement::WAS_HELD); // (the held mark is the request's, not this query's session's)
            let one = format!("{{\"sql\":{},\"params\":{}}}", serde_json::Value::from(q.sql), q.params.as_deref().map_or("{}", |p| p.get())); // (not json!: it would read the numbers as doubles again)
            let (tag, shows) = (format!("\"id\":{},", serde_json::Value::from(q.id)), who.scope.shows_code());
            all.push(match watch(app, who, signed, &h, None, "application/json", one.as_bytes(), every, tag.clone()).await {
                Ok(w) => lines(w).boxed(),
                Err(e) => futures::stream::once(async move { vec![error(e, &tag, shows)] }).boxed(),
            });
        }
        // (merged by whole lines: a line's parts never interleave with another query's)
        return Ok(sent(app.lake.node.drain.endless(futures::stream::select_all(all).take_until(revoked))).boxed());
    }
    let w = watch(app, who, signed, headers, p.sql.as_deref(), &kind, body, every, String::new()).await?;
    Ok(sent(app.lake.node.drain.endless(lines(w).take_until(revoked))).boxed())
}

/// A live query made ready: its SQL prepared, the tables it reads found, as its session and caller.
async fn watch(app: &App, who: &crate::auth::Principal, (current, follows): (&tokio::sync::watch::Receiver<crate::auth::Principal>, bool), headers: &http::HeaderMap, sql: Option<&str>, kind: &str, body: &[u8], every: Duration, tag: String) -> anyhow::Result<Watch> {
    let session = Session::of_headers(app, headers, &who.name)?;
    let context = crate::context::Context::new();
    crate::statement::in_session(session.clone(), crate::context::carried(context.clone(), async {
        let req = match sql {
            Some(sql) => crate::statement::Request::read("", sql.as_bytes())?,
            None => crate::statement::Request::read(kind, body)?,
        };
        let who = who.clone();
        let sql = crate::statement::one_read(app, req, &who.scope).await?;
        let sources = crate::follow::sources(app, &sql, &who.scope).await?;
        anyhow::Ok(Watch { seen: app.lake.visible(), app: app.clone(), sql, context, sources, print: None, answer: None, next: Instant::now(), every, session, who, current: current.clone(), follows, temps: 0, tag, _open: Open::new() })
    }))
    .await
}

/// Its answers as lines: the first at once, then one each time it changes; a line now and then
/// while nothing does, so a client gone is noticed. Each item is one whole line, in parts (`sent` writes them).
fn lines(w: Watch) -> impl futures::Stream<Item = Vec<bytes::Bytes>> + Send {
    futures::stream::unfold(Some(w), |state| async move {
        let mut w = state?;
        let (mut hwm, mut temp) = (w.app.lake.hwm.subscribe(), crate::statement::session_changes(&w.app));
        loop {
            if w.print.is_some() {
                tokio::time::sleep_until(w.next.into()).await; // (at most every `every_ms`)
                if w.app.lake.visible() == w.seen && w.session.as_ref().map_or(0, Session::version) == w.temps {
                    let changed = async { tokio::select! { _ = hwm.changed() => {}, _ = temp.changed() => {} } };
                    if tokio::time::timeout(Duration::from_secs(15), changed).await.is_err() {
                        return Some((vec![bytes::Bytes::from_static(b"\n")], Some(w))); // (a line now and then: a client gone is noticed)
                    }
                    continue;
                }
            }
            let temps = w.session.as_ref().map_or(0, Session::version);
            let print = match crate::follow::print(&w.app.lake, &w.sources, w.seen, temps).await {
                Ok(p) => {
                    (w.seen, w.temps) = (p.seen, temps);
                    p.print
                }
                Err(e) => return Some((vec![error(e, &w.tag, w.who.scope.shows_code())], None)),
            };
            if w.print == Some(print) {
                continue; // (commits to other tables)
            }
            (w.print, w.next) = (Some(print), Instant::now() + w.every);
            // (its sign-in and grants as they are now, a superuser's too: dropped, made no superuser, a grant taken back, a
            // password changed, and its stream ends: 11-02 audit H3. As `follow_until` signs it in again, the door's way, as
            // whom it was, and audited (`signin::again`, `Principal::again`): once the rights move, an answer waits for that,
            // and one signed out gets none (11-30 audit M4). The nodes' own stay as they came)
            let who = match w.follows {
                true => match w.current.wait_for(|p| !p.stale(&w.app.lake)).await {
                    Ok(p) => p.clone(),
                    Err(_) => return None, // (signed out: `follow_until` ended, and with it the stream)
                },
                false => w.who.clone(),
            };
            let scope = who.scope;
            let asked = crate::statement::shared_json(&w.app, &w.sql, &scope);
            let answered = crate::statement::in_session(w.session.clone(), crate::context::carried(w.context.clone(), asked)).await;
            let (rows, cut) = match answered {
                Ok(r) => r,
                Err(e) => return Some((vec![error(e, &w.tag, scope.shows_code())], None)),
            };
            let hash = std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(), &rows);
            if w.answer == Some(hash) {
                continue; // (the same answer: nothing to send)
            }
            w.answer = Some(hash);
            // (the rows' bytes are the ones every screen sharing the run sends: written around, never copied)
            let head = bytes::Bytes::from(format!("{{{}\"at\":{}{cut},\"rows\":", w.tag, w.seen));
            return Some((vec![head, rows, bytes::Bytes::from_static(b"}\n")], Some(w)));
        }
    })
}

/// Whole lines (`lines`), merged and cut only between lines, as the answer's bytes: each line's parts one after another.
fn sent(lines: impl futures::Stream<Item = Vec<bytes::Bytes>> + Send) -> impl futures::Stream<Item = Result<bytes::Bytes, std::io::Error>> + Send {
    lines.flat_map(|parts| futures::stream::iter(parts.into_iter().map(Ok::<_, std::io::Error>)))
}

fn header(headers: &http::HeaderMap) -> Option<String> { headers.get("authorization").and_then(|v| v.to_str().ok()).map(String::from) }

/// A live query's error line, worded for its caller (`codes::told`): `shows`, whether it is shown code.
fn error(e: anyhow::Error, tag: &str, shows: bool) -> bytes::Bytes { format!("{{{tag}\"error\":{}}}\n", serde_json::Value::from(crate::codes::told(&e, shows))).into() }
