//! Live queries (ADR-028): `GET /live?sql=…` (or `POST /live`, its body as `POST /sql` takes it,
//! with `$name` parameters) answers a query now, and again each time a commit changes a table it
//! reads — its own, through views, or an attached lake's — as JSON lines `{"at": commit, "rows":
//! […]}`. An answer that comes out the same isn't sent again, and a busy table is queried at most
//! once every `every_ms` (100). A live query is its open connection: once the client goes, nothing
//! runs for it. `POST /live` with `{"queries": [{"id", "sql", "params"?, "session"?}]}` watches
//! several on one connection, each line naming its query's `id` (a page's: a browser opens six
//! connections to a host at most, and live answers each holding one left nothing for the rest).
use crate::statement::App;
use crate::store::{seg_key, TableMeta};
use axum::body::Body;
use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use serde::Deserialize;
use std::time::Duration;
use crate::clock::Instant;

#[derive(Deserialize)]
pub struct Params {
    sql: Option<String>,
    every_ms: Option<u64>,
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
    params: serde_json::Map<String, serde_json::Value>,
    session: Option<String>,
}

/// What the query reads, and where the log was when it last looked.
struct Watch {
    app: App,
    sql: String,
    /// Its context (`context.rs`): one statement, read again at each look, so its text is parsed once.
    context: std::sync::Arc<crate::context::Context>,
    tables: Vec<String>,   // this lake's tables it reads (its own, and its views')
    others: Vec<String>,   // attached lakes it reads
    seen: u64,             // the last commit looked at
    print: Option<u64>,    // what the tables were then (their definitions and files)
    answer: Option<u64>,   // the last answer sent
    next: Instant,         // not queried again before this
    every: Duration,
    session: Option<String>, // its temporary tables' session (`temp.rs`)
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
/// are then (`lines`).
pub async fn live(State(app): State<App>, Query(p): Query<Params>, who: Option<axum::Extension<crate::auth::Principal>>, headers: axum::http::HeaderMap, body: bytes::Bytes) -> Response {
    let every = Duration::from_millis(p.every_ms.unwrap_or(100).max(10));
    let who = who.map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None), |w| w.0); // (its door's sign-in: the guard puts one on every request)
    let follows = !(crate::auth::operator() || who.operator);
    let (revoked, current) = crate::follow::followed(app.clone(), Some(who.clone()), !follows, header(&headers), |p| p.role >= crate::auth::Role::Read);
    let signed = (&current, follows);
    let kind = headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    if let Ok(Many { queries }) = serde_json::from_slice::<Many>(&body) {
        let mut all = Vec::with_capacity(queries.len());
        for q in queries {
            let mut h = headers.clone(); // (its own session: the header the query names, checked as a request's)
            match q.session.as_deref().and_then(|s| axum::http::HeaderValue::from_str(s).ok()) {
                Some(v) => h.insert("x-pondra-session", v),
                None => h.remove("x-pondra-session"),
            };
            let one = serde_json::to_vec(&serde_json::json!({"sql": q.sql, "params": q.params})).unwrap_or_default();
            let (tag, shows) = (format!("\"id\":{},", serde_json::Value::from(q.id)), who.scope.shows_code());
            all.push(match watch(&app, &who, signed, &h, None, "application/json", &one, every, tag.clone()).await {
                Ok(w) => lines(w).boxed(),
                Err(e) => futures::stream::once(async move { vec![error(e, &tag, shows)] }).boxed(),
            });
        }
        // (merged by whole lines: a line's parts never interleave with another query's)
        return ([("content-type", "application/x-ndjson")], Body::from_stream(sent(app.lake.node.drain.endless(futures::stream::select_all(all).take_until(revoked))))).into_response();
    }
    match watch(&app, &who, signed, &headers, p.sql.as_deref(), &kind, &body, every, String::new()).await {
        Ok(w) => ([("content-type", "application/x-ndjson")], Body::from_stream(sent(app.lake.node.drain.endless(lines(w).take_until(revoked))))).into_response(),
        Err(e) => (axum::http::StatusCode::BAD_REQUEST, crate::codes::told(&e, who.scope.shows_code())).into_response(),
    }
}

/// A live query made ready: its SQL prepared, the tables it reads found, as its session and caller.
async fn watch(app: &App, who: &crate::auth::Principal, (current, follows): (&tokio::sync::watch::Receiver<crate::auth::Principal>, bool), headers: &axum::http::HeaderMap, sql: Option<&str>, kind: &str, body: &[u8], every: Duration, tag: String) -> anyhow::Result<Watch> {
    let session = crate::temp::of(&app.lake, headers, &who.name)?;
    let context = crate::context::Context::new();
    crate::temp::SESSION.scope(crate::temp::named(&app.lake, session.clone()), crate::context::carried(context.clone(), async {
        let mut req = match sql {
            Some(sql) => crate::statement::Request::read("", sql.as_bytes())?,
            None => crate::statement::Request::read(kind, body)?,
        };
        crate::statement::in_its_language(crate::set::language(), &mut req)?; // (the session's, as `statement::run`)
        anyhow::ensure!(req.tables.is_empty(), "a live query reads the lake: rows sent with it would never change");
        let who = who.clone();
        let sql = crate::routines::prepare(&app.lake, &req.sql, &req.params, &req.views, &who.scope).await?;
        anyhow::ensure!(crate::routines::split(&sql).len() == 1 && crate::write::parse(&sql).is_none(), "a live query is one query");
        let (tables, others) = reads(app, &sql, &who.scope).await?;
        anyhow::Ok(Watch { seen: app.lake.visible(), app: app.clone(), sql, context, tables, others, print: None, answer: None, next: Instant::now(), every, session, who, current: current.clone(), follows, temps: 0, tag, _open: Open::new() })
    }))
    .await
}

/// Its answers as lines: the first at once, then one each time it changes; a line now and then
/// while nothing does, so a client gone is noticed. Each item is one whole line, in parts (`sent` writes them).
fn lines(w: Watch) -> impl futures::Stream<Item = Vec<bytes::Bytes>> + Send {
    futures::stream::unfold(Some(w), |state| async move {
        let mut w = state?;
        let (mut hwm, mut temp) = (w.app.lake.hwm.subscribe(), crate::temp::sessions(&w.app.lake).map_or_else(|| tokio::sync::watch::channel(0u64).1, |at| at.changes()));
        loop {
            if w.print.is_some() {
                tokio::time::sleep_until(w.next.into()).await; // (at most every `every_ms`)
                if w.app.lake.visible() == w.seen && crate::temp::sessions(&w.app.lake).map_or(0, |at| at.version(w.session.as_deref())) == w.temps {
                    let changed = async { tokio::select! { _ = hwm.changed() => {}, _ = temp.changed() => {} } };
                    if tokio::time::timeout(Duration::from_secs(15), changed).await.is_err() {
                        return Some((vec![bytes::Bytes::from_static(b"\n")], Some(w))); // (a line now and then: a client gone is noticed)
                    }
                    continue;
                }
            }
            let print = match print(&mut w).await {
                Ok(p) => p,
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
            let scope = who.scope.clone();
            let asked = answer(&w.app, &w.sql, &scope);
            let answered = crate::temp::SESSION.scope(crate::temp::named(&w.app.lake, w.session.clone()), crate::auth::WHO.scope(who, crate::context::carried(w.context.clone(), asked))).await;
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

/// The query's answer now, as `lines` sends it: its rows as JSON, and where MAX_ROWS cut them (`,"cut":n`, or none), as every
/// door's answer is cut (11-22 audit M1). Screens asking the same text under the same grants (`Scope::key`) share one run and
/// its bytes (review pick fapp1207/L1): 1,000 screens of one measure ran it 1,000 times a commit. They share it through the
/// results cache, as /sql's answers are shared (`App::remembered`: made once for every screen asking at the same moment, and
/// kept by what it read). An answer the cache keeps nothing of is run for its screen alone: one that `App::remembers` says
/// moves without a commit (the clock, the session's temporary tables or settings, whoever asks), or one cut or too big to keep.
pub(crate) async fn answer(app: &App, sql: &str, scope: &crate::auth::Scope) -> anyhow::Result<(bytes::Bytes, String)> {
    let run = || async {
        let batches = crate::app::answering(app.query(sql, None, scope)).await?;
        let cut = batches.first().and_then(|b| crate::answer::cut_at(b.schema_ref())).map_or(String::new(), |n| format!(",\"cut\":{n}"));
        let rows = crate::answer::render(&batches, None, &|rows| crate::pages::keep(&app.lake, rows))?;
        let keep = (cut.is_empty() && !crate::statement::big(&batches)).then(|| rows.clone());
        anyhow::Ok((keep, (rows, cut)))
    };
    let version = match scope.max_rows() {
        Some(_) => None, // (a role's own cut: said each time it is asked, as /sql's)
        None => app.remembers(sql, scope).await,
    };
    let Some(version) = version else { return Ok(run().await?.1) };
    Ok(match app.remembered(format!("live|{}|{sql}", scope.key()), sql, version, None, scope, run).await? {
        crate::app::Kept::Bytes(rows) => (rows, String::new()),
        crate::app::Kept::Own(own) => own,
    })
}

fn header(headers: &axum::http::HeaderMap) -> Option<String> { headers.get("authorization").and_then(|v| v.to_str().ok()).map(String::from) }

/// A live query's error line, worded for its caller (`codes::told`): `shows`, whether it is shown code.
fn error(e: anyhow::Error, tag: &str, shows: bool) -> bytes::Bytes { format!("{{{tag}\"error\":{}}}\n", serde_json::Value::from(crate::codes::told(&e, shows))).into() }

/// The tables `sql` reads here (itself and through its views, the session's too) and the attached
/// lakes it names.
async fn reads(app: &App, sql: &str, scope: &crate::auth::Scope) -> anyhow::Result<(Vec<String>, Vec<String>)> {
    let temps = crate::temp::views(sql).into_iter().fold(sql.to_string(), |t, (_, s)| format!("{t} {s}"));
    let views = crate::query::stored_views(&app.lake, &temps, false, scope).await?;
    let text = views.iter().fold(temps, |t, (_, s)| format!("{t} {s}"));
    let tables = app.lake.cat.scan::<TableMeta>("t/", "t0").await?.into_iter().map(|(k, _)| k[2..].to_string()).filter(|t| crate::text::mentions(&text, t)).collect();
    let others = app.lake.attached.read().unwrap().iter().map(|(n, _)| n.clone()).filter(|n| crate::text::mentions(&text, n)).collect();
    Ok((tables, others))
}

/// What the query's tables are now: a print of their definitions and files, of the commits since
/// the last look that touched them, of the attached lakes' catalogs, and of the session's
/// temporary tables. The same print, the same answer.
async fn print(w: &mut Watch) -> anyhow::Result<u64> {
    use std::hash::{Hash, Hasher};
    let lake = &w.app.lake;
    let now = lake.visible();
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for t in &w.tables {
        lake.cat.get_raw(&crate::store::table_key(t)).await?.hash(&mut h);
    }
    let mut touched = false;
    if now > w.seen {
        for (_, seg) in lake.cat.segments(&seg_key(w.seen + 1), &seg_key(now + 1)).await? {
            touched |= w.tables.iter().any(|t| seg.parts.contains_key(t) || seg.parts.contains_key(&crate::sys::deleted(t)));
        }
    }
    (touched.then_some(now)).hash(&mut h); // (a commit to its tables: a new print)
    for (name, other) in lake.attached.read().unwrap().iter().filter(|(n, _)| w.others.contains(n)) {
        (name, other.cat.version()).hash(&mut h);
    }
    w.temps = crate::temp::sessions(&w.app.lake).map_or(0, |at| at.version(w.session.as_deref()));
    w.temps.hash(&mut h);
    w.seen = now;
    Ok(h.finish())
}
