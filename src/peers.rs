//! The nodes' own routes (`/cluster/…`): what one node of a lake asks another, and no client does: a follower's flush
//! and its leader's commit stream, a distributed query's shares and shuffles, replica acks, beats, locks, a transaction's
//! commit. They are no door's (step 13-10a): the node's port serves them beside the doors' (`statement::Routes`), under
//! the one sign-in, which lets a user's reach none of them but a branch's pin (`server::guard`, `Auth::users_reach`).
//! The node's own probes are here too (`/healthz`, `/ready`, `/stats`, `/metrics`): what a load balancer, a monitor or the
//! shell asks of this node about itself, which is no door's protocol either (step 13-10). Each needs the sign-in its route
//! does (`Auth::needed`), and a node that is stopping or cut off still answers them (`node_state::still_taken`).
use crate::log::decode_flush;
use crate::server::{cluster_call, error_response, its_term, scope_of, signed_of, to_leader, E};
use crate::statement::App;
use crate::store::*;
use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::sync::Arc;

/// A call's body, as the node that sent it wrote it in JSON. Not axum's `Json`, which reads a type through a reader of its own,
/// to name the field that didn't fit: each type's reading was in the program a second time for it (0.6 MB, 12-23), and every
/// field read went through it. Here serde_json's own words say where, under the statuses axum's has.
struct Wire<T>(T);

impl<T: serde::de::DeserializeOwned, S: Send + Sync> FromRequest<S> for Wire<T> {
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Wire<T>, Response> {
        // (said to be JSON, as axum's asks: what a page of another site sends unasked can't say so)
        if !req.headers().get(axum::http::header::CONTENT_TYPE).is_some_and(|t| t.as_bytes().starts_with(b"application/json")) {
            return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, "Expected request with `Content-Type: application/json`").into_response());
        }
        let body = Bytes::from_request(req, state).await.map_err(IntoResponse::into_response)?;
        serde_json::from_slice(&body).map(Wire).map_err(|e| match e.is_data() {
            true => (StatusCode::UNPROCESSABLE_ENTITY, format!("Failed to deserialize the JSON body into the target type: {e}")).into_response(),
            false => (StatusCode::BAD_REQUEST, format!("Failed to parse the request body as JSON: {e}")).into_response(),
        })
    }
}

/// The nodes' own routes, which every node's port serves (`statement::Routes`).
pub static PEERS: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "peers",
    requires: &[],
    register: |r| r.section_mut::<crate::statement::Routes>().add("peers", routes),
};

/// The commits other nodes posted here (`landing::post`) that this node still works out, by the name each came with, and what is
/// told when its statement is to be stopped.
#[derive(Clone, Default)]
struct Posted(Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Notify>>>>);

impl Posted {
    fn all(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<tokio::sync::Notify>>> { self.0.lock().unwrap_or_else(|e| e.into_inner()) }
}

/// One of them, forgotten once it is answered or its sender went.
struct Here(Posted, String);

impl Drop for Here {
    fn drop(&mut self) { self.0.all().remove(&self.1); }
}

fn routes(app: &App) -> Router<App> {
    let posted = Posted::default();
    let stoppable = middleware::from_fn_with_state(posted.clone(), named);
    let leader_only = Router::new()
        .route("/cluster/ddl", post(ddl))
        .route("/cluster/ddl/once", post(ddl_once)) // (a statement's DDL with its job: carried out once for it, `write::apply_once`)
        .route("/cluster/change", post(change))
        .route("/cluster/txn", post(txn))
        .route("/cluster/txn/kept", post(txn)) // (one that makes, drops, alters or renames tables, or holds a keyed COPY's rows: `txn::Commit::kept`)
        .route("/cluster/checked", post(|State(app): State<App>, body: Bytes| async move {
            let seq = app.seq.clone().ok_or_else(|| anyhow::anyhow!("not the leader"))?;
            let (table, src, batch, also, by) = crate::constraints::decode(body)?;
            Ok::<_, E>(Json(crate::constraints::leader(app.lake.clone(), seq, table, src, batch, also, by).await?))
        }))
        .route("/cluster/durable", post(|State(app): State<App>| async move { Ok::<_, E>(Json(app.durable().await?)) })) // (a follower's session that asked for durable acks: `App::durable`)
        .route("/cluster/lock", post(|State(app): State<App>, Wire(r): Wire<crate::locks::Req>| async move {
            Ok::<_, E>(Json(crate::locks::serve(&app.lake, r).await?))
        }))
        .route("/cluster/iceberg", post(|State(app): State<App>, Wire(c): Wire<Vec<crate::adopt::Commit>>| async move { Ok::<_, E>(Json(app.record_iceberg(c).await?)) }))
        .route("/cluster/pointer", post(|State(app): State<App>, Wire(ps): Wire<Vec<crate::adopt::Pointer>>| async move { Ok::<_, E>(Json(app.record_pointers(ps).await?)) })) // (an own table's pointer move, I9d: the nodes' alone; auth::needed gives it Admin)
        .route("/cluster/whole", post(|State(app): State<App>, Wire(t): Wire<String>| async move { Ok::<_, E>(Json(app.made_whole(t).await?)) })) // (a door's ask for a table whole, `App::whole`: the leader's alone)
        .route_layer(stoppable.clone())
        .route("/cluster/stop/{name}", post(move |Path(name): Path<String>| async move { Json(stop(&posted, &name)) }))
        .route_layer(middleware::from_fn_with_state(app.clone(), to_leader))
        .merge(Router::new().route("/cluster/files", post(files)).route("/cluster/files/together", post(files)).route("/cluster/commit", post(commit)).route_layer(stoppable))
        .route_layer(middleware::from_fn_with_state(app.clone(), its_term));
    Router::new()
        .merge(leader_only)
        .route("/cluster/log", get(feed))
        .route("/cluster/kv", get(kv))
        .route("/cluster/records", post(records).layer(axum::extract::DefaultBodyLimit::max(1 << 20))) // (a joined page's own statements: 256 lines, a 1 MB body)
        .route("/cluster/stage", post(stage))
        .route("/cluster/copy", post(copy))
        .route("/cluster/insert", post(insert_share))
        .route("/cluster/shuffle", get(bucket))
        .route("/cluster/shuffle/filter", post(shuffle_filter))
        .route("/cluster/shuffle/open", post(shuffle_open))
        .route("/cluster/job", post(job))
        .route("/cluster/probe", get(|Query(p): Query<HashMap<String, usize>>| async move { crate::guard::probe(p.get("bytes").copied().unwrap_or(0)) }))
        .route("/cluster/beat", post(beat))
        .route("/cluster/said", post(said)) // (a read-only node's running statements: `cluster::Cluster::say`)
        .nest_service("/cluster/store", crate::served::door_for(app.lake.store.clone(), crate::cluster::of(&app).is_some_and(|c| c.serves_store))) // (a lake's store, for nodes on other machines: ADR-072 §8)
        .route("/cluster/ack", post(ack))
        .route("/cluster/replica", get(replica))
        .route("/cluster/leader", get(|State(app): State<App>| async move { crate::cluster::of(&app).map(|c| Json(c.leader_status())).ok_or(StatusCode::NOT_FOUND) }))
        .route("/cluster/visible", get(|State(app): State<App>| async move { Json(app.lake.visible()) })) // (a follower's read-your-writes: `write::seen_here`)
        .route("/cluster/committed", get(committed))
        .route("/cluster/kafka", get(|State(app): State<App>| async move { Json(crate::kafka::me(&app.lake)) }))
        .route("/cluster/list", get(list_here)) // (a list read now, as this member answers it: `each_node`)
        .route("/healthz", get(|| async { "ok" })) // (the process answers: a liveness probe)
        .route("/ready", get(ready))
        .route("/stats", get(stats))
        .route("/metrics", get(|State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>| async move {
            let process = crate::node_metrics::sees_process(&app.lake, &scope_of(who)).await; // (the process's samples: whoever runs the nodes')
            crate::prometheus::render(&app, process).await.map_err(E)
        }))
        .route("/metrics/tables", get(|State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>| async move {
            crate::prometheus::tables(&app, &scope_of(who)).await.map_err(E)
        }))
}

/// `GET /cluster/list?name=metrics&process=true`: a list read now as this member answers it, its rows as JSON, for the
/// member a query asked (`each_node`): the whole process's rows when that member's reader is given them (`process`).
async fn list_here(State(app): State<App>, Query(p): Query<HashMap<String, String>>) -> Result<Json<Vec<Value>>, StatusCode> {
    let name = p.get("name").map(String::as_str).unwrap_or_default();
    let list = crate::lists::all().iter().find(|l| l.name == name && matches!(l.rows, crate::lists::Rows::Now(_))).ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(crate::lists::rows_on(list, app.lake.as_ref(), p.get("process").is_some_and(|v| v == "true"))))
}

/// `GET /ready`: 200 once this node answers as it should (it holds what its leader had: invariant
/// 197), 503 while it catches up or drains (`drain.rs`): a load balancer's readiness probe.
async fn ready(State(app): State<App>) -> Response {
    match (app.lake.node.drain.draining(), *app.lake.caught.borrow()) {
        (true, _) => (StatusCode::SERVICE_UNAVAILABLE, "stopping").into_response(),
        (_, false) => (StatusCode::SERVICE_UNAVAILABLE, "catching up with the leader").into_response(),
        _ if app.members.cut_off() => (StatusCode::SERVICE_UNAVAILABLE, "can't reach the bucket: another node leads").into_response(),
        _ => "ready".into_response(),
    }
}

/// `GET /stats`: what this node is and does now: its role, its leader and term, the lake's format and keys, its backlog,
/// commit times and row locks, and what an ack promises. The cluster's names and addresses are a signed-in caller's only.
async fn stats(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, headers: axum::http::HeaderMap) -> Json<Value> {
    let members = &app.members;
    let role = if members.reader() { "reader" } else if app.seq.is_some() { "leader" } else { "follower" };
    let mut s = j!({"lake": crate::ddl::lake_name(&app.lake), "role": role, "leader": members.leader().addr, "term": members.leader().n, "nodes": members.nodes(),
                    "hwm": *app.lake.hwm.borrow(), "shard_runs": app.lake.state::<crate::tasks::Kept>().map_or(0, |k| k.shard_runs.load(std::sync::atomic::Ordering::Relaxed)), "python_workers": crate::python::workers(&app.lake),
                    "live_queries": crate::live::OPEN.load(std::sync::atomic::Ordering::Relaxed)});
    s["version"] = j!(crate::format::VERSION);
    s["owner"] = j!(crate::statement::owner(&app.lake, &app.auth, &headers)); // (asked with its key: is this the node the asker started? `local()` on a port another node holds)
    s["format"] = j!(crate::format::of(&app.lake.cat).await.map(|f| f.format).unwrap_or_default()); // (the lake's: ADR-039)
    s["keys"] = j!(crate::users::kept(&app.lake).await); // (the lake's own keys: sealed by its master key, or in the clear)
    // Background jobs that failed, by kind: a rising count is a stall (tiering, publishing, …) that
    // otherwise shows only on this node's stderr.
    s["background_failures"] = j!(app.lake.node.metrics.failures().into_iter().filter(|(_, n)| *n > 0).collect::<std::collections::BTreeMap<_, _>>());
    s["signed"] = j!(crate::users::signed(&app.lake).await); // (served with tokens once: a node without them answers no one unsigned)
    s["move_failed"] = j!(app.lake.node.move_failed.get()); // (a move that failed: the lake stays in memory, and why)
    let (ack, copies) = (app.lake.log.ack(), app.lake.log.copies());
    s["ack"] = j!({"mode": ack.word(), "copies": copies, "promise": ack.promise(copies)}); // (what an ack promises now: `SHOW ack`)
    if let (true, Some(node)) = (members.is_leader(), crate::cluster::of(&app)) {
        s["releases"] = j!(node.releases()); // (each live node's: a rolling upgrade's progress)
    }
    s["offers"] = crate::format::offers_json(&members.offers()); // (each live node's facts that its members may lack: `needs`)
    s["row_locks"] = j!(crate::locks::count(&app.lake)); // (ADR-067 §3: the row locks this lake's leader holds now)
    if let Some(seq) = &app.seq {
        s["untiered_rows"] = j!(app.lake.backlog.rows());
        let mut ms = seq.commit_ms.lock().unwrap().clone();
        ms.sort_by(f64::total_cmp);
        let pct = |p: f64| ms.get(((ms.len() as f64 * p) as usize).min(ms.len().saturating_sub(1))).copied();
        s["commits"] = j!(ms.len());
        s["commit_ms_p50"] = j!(pct(0.5));
        s["commit_ms_p95"] = j!(pct(0.95));
    }
    if who.is_none_or(|w| w.0.role == crate::auth::Role::None) {
        // (the cluster's names and addresses are a signed-in caller's; the rest is a probe's)
        if let Some(o) = s.as_object_mut() {
            for k in ["lake", "leader", "nodes", "releases", "offers"] {
                o.remove(k);
            }
        }
    }
    Json(s)
}

/// The leader's last commit (`write::seen_here`, `cluster::catch_up`). Asked for a term's (`?term=`), by a node catching up
/// with that term's leader, a node that doesn't lead it yet answers 503, and the asker waits: the node that claimed the
/// term may still be answering as the follower it was, while its requests finish, from a catalog without the commits its
/// followers held that the bucket didn't have yet, which it takes up only as it leads. A follower restarted into the term
/// caught up with that and answered from it: its reads went back 96 batches (L2's CI run 46757248474, `cutoff`).
async fn committed(State(app): State<App>, Query(q): Query<HashMap<String, u64>>) -> axum::response::Response {
    let leads = |n: u64| app.seq.is_some() && app.members.leader().n == n;
    match q.get("term") {
        Some(&n) if !leads(n) => (StatusCode::SERVICE_UNAVAILABLE, [("retry-after", "1")], format!("this node doesn't lead term {n} (yet)")).into_response(),
        _ => Json(app.lake.cat.committed()).into_response(),
    }
}

#[derive(Deserialize)]
struct BeatParams {
    from: String,
}

async fn beat(State(app): State<App>, Query(p): Query<BeatParams>, headers: axum::http::HeaderMap) -> Result<([(&'static str, String); 3], Json<(u64, Vec<String>)>), Response> {
    // Test hook: followers listed in the file $PONDRA_DROP_BEATS get no answer (a broken link to the leader).
    let dropped = crate::env::get("PONDRA_DROP_BEATS").map(|f| std::fs::read_to_string(f).unwrap_or_default()).unwrap_or_default();
    if dropped.lines().any(|a| a == p.from) {
        return Err(StatusCode::SERVICE_UNAVAILABLE.into_response());
    }
    let cut_off = || (StatusCode::SERVICE_UNAVAILABLE, [(crate::cluster::CUT_OFF_HEADER, "1")]).into_response(); // (its followers take over at once)
    let Some(node) = crate::cluster::of(&app) else { return Err(StatusCode::NOT_FOUND.into_response()) };
    let _ = crate::readings::heard(&app.lake, &p.from, &headers); // (the oldest of its running statements: their files stay)
    let answer = node.beat(p.from, crate::format::said(&headers), crate::format::offers_said(&headers)).ok_or_else(cut_off)?;
    // (each live member's release beside them, in a header: a follower spreads its queries over the ones that say its own; and
    // each one's offers, which a follower's placement reads; and the newest format all of them know, `format::require_ahead`)
    let least = (crate::format::LEAST_HEADER, crate::format::least_header(&app.lake));
    Ok(([least, (crate::format::RELEASES_HEADER, serde_json::to_string(&node.releases()).unwrap_or_default()), (crate::format::OFFERS_OF_HEADER, serde_json::to_string(&crate::format::offers_json(&node.offers())).unwrap_or_default())], Json(answer)))
}

/// What a read-only node, which doesn't beat, says of its running statements (`readings::heard`).
async fn said(State(app): State<App>, Query(p): Query<BeatParams>, headers: axum::http::HeaderMap) -> Result<(), E> {
    Ok(crate::readings::heard(&app.lake, &p.from, &headers)?)
}

/// A commit another node posted with a name, which it may be stopped by until it is handed over (`stop`): then it answers 57014,
/// and nothing of it was written. A post with none (a node from before, or a statement nobody stops) runs as it is.
async fn named(State(posted): State<Posted>, req: Request, next: Next) -> Response {
    let Some(name) = req.headers().get(crate::landing::NAMED).and_then(|v| v.to_str().ok()).map(str::to_string) else { return next.run(req).await };
    let told = Arc::new(tokio::sync::Notify::new());
    posted.all().insert(name.clone(), told.clone());
    let _here = Here(posted, name);
    let answer = crate::landing::unless(Arc::default(), next.run(req), async move { told.notified().await }).await;
    answer.unwrap_or_else(|| error_response(None, &crate::codes::coded("57014", "canceling statement: the node it was asked of stopped it")))
}

/// `POST /cluster/stop/{name}`: the statement of the commit posted under `name` is to be stopped. False: no such post is being
/// worked out here; it hasn't come yet, or its answer went.
fn stop(posted: &Posted, name: &str) -> bool { posted.all().get(name).map(|told| told.notify_one()).is_some() }

/// A follower's flush, to be sequenced (leader only). A node that doesn't lead refuses it as misdirected (421) before any
/// sequencer sees it, so its follower knows it was never taken and asks again once it follows the leader there is
/// (`log::led`): a leader killed and started again may come back a follower of the term another took, while followers of
/// its old term still send it their flushes until their next beat.
async fn commit(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, body: Bytes) -> Result<Json<crate::log::Outcome>, Response> {
    let Some(seq) = app.seq.as_ref() else {
        return Err(error_response(Some(StatusCode::MISDIRECTED_REQUEST), &anyhow::anyhow!("not the leader")));
    };
    async {
        let mut flush = decode_flush(body)?;
        crate::auth::flush_from_writer(who.as_deref(), &flush)?; // (a write token's: rows, and no more)
        if let Some(by) = writers_own(&who) {
            for s in flush.parts.iter_mut().filter_map(|p| p.src.as_mut()) {
                s.by = Some(by.clone()); // (a writer's rows are its own, whoever its flush says made them)
            }
        }
        anyhow::Ok(Json(crate::log::answer_flush(seq, flush).await?)) // (a flush its sender let go is answered once queued: `later`)
    }
    .await
    .map_err(|e| E(e).into_response())
}

/// This node's share of a distributed query, sent a piece at a time (a big share is on disk).
async fn stage(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Wire(slice): Wire<crate::spmd::Slice>) -> Result<Response, E> {
    let who = signed_of(who);
    let part = app.lake.node.drain.part(); // (a spread part: counted until its answer is sent, `Drain::part`)
    // (from before it runs: a share that fails, or whose coordinator goes, leaves nothing on this disk either)
    let done = slice.shuffle.is_none().then(|| crate::spill::Gone(slice.id.clone(), app.lake.node.clone()));
    let (shape, parts) = crate::spmd::stage(&app.lake, &slice, &who.scope).await?;
    let job = crate::spmd::answering(&app.lake, &slice);
    Ok(Body::from_stream(crate::spmd::reply(&shape, parts, (done, part, job))).into_response())
}

/// A shuffle's job opened here, its part planned, none of its steps run: its coordinator's word as it plans its own part
/// (`spmd::open_early`).
async fn shuffle_open(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Wire(slice): Wire<crate::spmd::Slice>) -> Result<Json<()>, E> {
    let who = signed_of(who);
    let _part = app.lake.node.drain.part(); // (a spread part, `Drain::part`)
    Ok(Json(crate::spmd::open_early(&app.lake, &slice, &who.scope).await?))
}

/// This node's share of an `INSERT … SELECT`, written into the table's folder (see `spmd::insert`):
/// its columns, files, and what the table's checks did with its rows.
async fn insert_share(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Wire((slice, table, stamp)): Wire<(crate::spmd::Slice, String, Option<crate::log::Reserved>)>) -> Result<Json<crate::write::Written>, E> {
    let who = signed_of(who);
    let _part = app.lake.node.drain.part(); // (a spread part, `Drain::part`)
    Ok(Json(crate::spmd::insert_share(&app.lake, &slice, &table, stamp, &who.scope).await?))
}

/// This node's share of a `COPY … TO` a folder, written (see `spmd::copy`): how many rows.
async fn copy(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Wire((slice, target)): Wire<(crate::spmd::Slice, crate::copy::Target)>) -> Result<Json<u64>, E> {
    let who = signed_of(who);
    let _part = app.lake.node.drain.part(); // (a spread part, `Drain::part`)
    Ok(Json(crate::spmd::copy_share(&app.lake, &slice, &target, &who.scope).await?))
}

#[derive(Deserialize)]
struct BucketParams {
    id: String,
    exchange: usize,
    to: usize,
    #[serde(default)]
    drop: bool, // the coordinator gave up on this shuffle: forget it and delete what it spilled
    part: Option<usize>, // just this partition of it (a hot one shared out: `skew.rs`)
    #[serde(default)]
    wait: bool, // a streamed job's take: wait for the step that makes them to put them here (`spmd::bucket`)
}

/// A shuffle bucket this node keeps for another node (see `spmd.rs`).
async fn bucket(State(app): State<App>, Query(p): Query<BucketParams>) -> Result<Response, E> {
    if p.drop {
        crate::spmd::forget(&app.lake, &p.id);
        return Ok(Body::empty().into_response());
    }
    let (buckets, job) = crate::spmd::bucket(&app.lake, &p.id, p.exchange, p.to, p.part, p.wait).await?;
    let part = app.lake.node.drain.part(); // (taken once the take has its buckets, not across its wait: `Drain::part`)
    Ok(Body::from_stream(crate::spmd::reply("", buckets, (part, job))).into_response()) // (a piece at a time: a big bucket is on disk)
}

/// A join's build keys, merged over every member, for a probe step of a shuffle whose steps run at once (`spmd::told`).
async fn shuffle_filter(State(app): State<App>, Query(p): Query<FilterParams>, Wire(keys): Wire<Option<crate::join_filters::Sent>>) -> Result<Json<()>, E> {
    crate::spmd::told(&app.lake, &p.id, p.step, keys.as_ref())?;
    Ok(Json(()))
}

#[derive(Deserialize)]
struct FilterParams {
    id: String,
    step: usize,
}

/// A share of the leader's data work: a tiering job's (tiering, merging, compaction) files written, or a view's run
/// (`views::taken`) and what it appended.
/// A view's run is answered framed when its caller takes it (`tier::hand`, `tier::framed`), else in JSON.
async fn job(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, headers: HeaderMap, Wire(job): Wire<crate::tier::Job>) -> Result<Response, E> {
    let who = signed_of(who);
    Ok(match job.into_view() {
        Ok(run) => {
            let ran = crate::views::taken(&app, run).await?; // (a view's run the leader hands here)
            let framed = crate::request_body::CONTENT_TYPE;
            match headers.get(axum::http::header::ACCEPT).is_some_and(|a| a.as_bytes() == framed.as_bytes()) {
                true => ([(axum::http::header::CONTENT_TYPE, framed)], crate::tier::framed(ran)?).into_response(),
                false => Json(crate::tier::Done::Ran(ran)).into_response(),
            }
        }
        Err(job) => Json(crate::tier::Done::Files(crate::tier::run_job(&app.lake, job, &who.scope).await?)).into_response(),
    })
}

/// The commit stream (see `Frame`): who leads, then the recent frames, then every new one. A follower's are the leader's
/// frames as it relayed them (`members::follow`, `Catalog::relay`), so a page that joins a follower reads the leader's
/// stream from its own node, and the leader serves one stream per follower, not per page. A caller that isn't one of
/// the nodes (`nodes_own`) gets each change's readable keys only (`for_caller`). Its sign-in revoked or expired, the
/// stream ends with the commit that does it (`rights::follow_until`).
async fn feed(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, headers: axum::http::HeaderMap, axum::extract::RawQuery(query): axum::extract::RawQuery) -> Response {
    let operator = nodes_own(&app, who.as_deref()).await;
    let header = headers.get("authorization").and_then(|v| v.to_str().ok()).map(String::from);
    let need = crate::auth::Auth::needed("/cluster/log", "GET"); // (a superuser's own sign-in, as `guard` lets it follow the stream)
    let revoked = crate::rights::follow_until(app.clone(), who.map(|w| w.0), operator, header, move |p| p.role >= need && p.scope.whole());
    let cat = &app.lake.cat;
    let streamed = operator.then(|| crate::format::Streamed::to(&app.lake, crate::format::said(&headers).1)); // (held while the stream is open: `format::raise`; a page's tab doesn't count)
    // (a joined page's tab, which says no format as the nodes' own client does (`dial::http`), is a use of the node while it
    // follows, as its other requests are; the nodes' streams never end while a cluster runs, so they aren't: `idle.rs`, 11-03 audit M7)
    let page = (!headers.contains_key("x-pondra-format")).then(|| app.lake.node.idle.begin());
    let start = Frame::Start { term: app.members.leader().n, replicated: cat.replicas > 1 };
    // (a node of the lake that follows the commit stream: a leader that started on the log opens its store whole for it, first)
    if operator && page.is_none() {
        cat.followed();
    }
    let (recent, rx) = cat.subscribe();
    let live = futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.ok().map(|f| (f, rx)) }); // a lagging follower reconnects
    // (a follower that asks hears the newest manifest too, now and as it changes, after `start`: `Frame::Published`)
    let asked = query.as_deref().is_some_and(|q| q.split('&').any(|p| p == "published"));
    let published = asked.then(|| cat.published()).flatten().map(|rx| {
        futures::stream::unfold((rx, true), |(mut rx, first)| async move {
            if !first {
                rx.changed().await.ok()?;
            }
            let at = *rx.borrow_and_update();
            Some((Frame::Published(at), (rx, false)))
        })
    });
    let rest = futures::stream::select(futures::stream::iter(recent).chain(live), futures::stream::iter(published).flatten());
    let frames = futures::stream::once(async move { start }).chain(rest).map(move |f| {
        let _ = (&streamed, &page);
        Ok::<_, std::io::Error>(for_caller(f, operator).encode())
    });
    Body::from_stream(app.lake.node.drain.endless(frames.take_until(revoked))).into_response() // (the node's door closing ends it too: `Drain::endless`)
}

/// `POST /cluster/records`: a joined page's own statements, which this node writes as its own (`page_records::record`), under the
/// sign-in's name, as the door `page-reported` (`page_records::REPORTED`). Only a superuser's own sign-in sends them (`page_records::refusal`: never the nodes' key, a
/// user with grants, or a procedure's lent token); a batch past `BATCH_LINES` lines is 413.
async fn records(State(app): State<App>, headers: axum::http::HeaderMap, who: Option<axum::Extension<crate::auth::Principal>>, Wire(batch): Wire<crate::page_records::Batch>) -> Response {
    let credential = crate::auth::Credential::of_headers(&headers);
    let token = credential.token();
    let Some(axum::Extension(who)) = who else { return (StatusCode::FORBIDDEN, "a joined page's lines need a sign-in").into_response() };
    if let Some(why) = crate::page_records::refusal(&app.lake, &who, token) {
        return (StatusCode::FORBIDDEN, why).into_response();
    }
    if batch.lines.len() > crate::page_records::BATCH_LINES {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    crate::page_records::record(&app, &who, batch).await;
    StatusCode::OK.into_response()
}

/// Is the request `who` signed (the guard's sign-in) one of the nodes' own: their tokens, their key, the program that started
/// this node (`Principal::operator`), or anyone at an open node, as `guard` lets the cluster's routes through. A node that
/// follows its leader on an open lake sends no token, and must get every key.
async fn nodes_own(app: &App, who: Option<&crate::auth::Principal>) -> bool { who.is_some_and(|p| p.operator) || app.open().await }

/// What a caller sees of one frame: a change with only the keys it may hold (`objects::readable`). The frame stays, so
/// the ids run on without a gap.
fn for_caller(f: Frame, operator: bool) -> Frame {
    match f {
        Frame::Change(d) if !operator => Frame::Change(Arc::new(d.only(crate::objects::readable))),
        f => f,
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct KvParams {
    key: Option<String>,
    from: Option<String>,
    to: Option<String>,
    limit: Option<usize>,
    since: Option<u64>,
    start: Option<String>,
}

/// A page of a range on `GET /cluster/kv`: at most this many keys, and past about this many bytes of values it ends (after
/// at least one key). A range past these bounds without a `limit` is refused (413): an old page asks whole, and is told to ask in pages.
const KV_KEYS: usize = 5_000;

const KV_BYTES: usize = 8 << 20;

/// `GET /cluster/kv`: what a page reads of this node's catalog, as base64url of the bytes (no padding). `?key=K` answers
/// `{"value": …}` (null when there is none), `?from=F[&to=T][&limit=N]` answers `{"entries": [[key, value], …], "more": …,
/// "at": …}` for the range [F, T): no `to` is to the end. `limit` (1 to 5,000) is the page's keys at most; `more` says keys
/// follow it, which the next request asks for (from the last key + `"\0"`, the same `to`), and `at` is the commit the
/// page was read as of. A range's later pages ask `since=` the first page's `at` and `start=` the range's own start, and
/// `moved` says a key the caller may see from that start to `to` changed after that commit (then the range starts over). A caller that isn't one of the nodes
/// (`nodes_own`) is answered only for the keys `objects::readable` allows.
async fn kv(State(app): State<App>, Query(p): Query<KvParams>, who: Option<axum::Extension<crate::auth::Principal>>) -> Result<Json<Value>, Response> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine};
    let operator = nodes_own(&app, who.as_deref()).await;
    let may = |k: &str| operator || crate::objects::readable(k);
    let cat = &app.lake.cat;
    let failed = |e: anyhow::Error| E(e).into_response();
    if let Some(key) = p.key {
        let value = match may(key.as_str()) {
            true => cat.get_raw(&key).await.map_err(failed)?,
            false => None,
        };
        return Ok(Json(j!({"value": value.map(|v| B64.encode(v))})));
    }
    // (keys are UTF-8 strings: no key sorts after U+10FFFF, which is therefore "to the end")
    let text = |b64: &str| B64.decode(b64).ok().and_then(|b| String::from_utf8(b).ok()).ok_or_else(|| (StatusCode::BAD_REQUEST, "a bound is base64url of a key").into_response());
    let from = text(&p.from.ok_or_else(|| (StatusCode::BAD_REQUEST, "?key= or ?from= says what to read").into_response())?)?;
    let to = match p.to {
        Some(to) => text(&to)?,
        None => "\u{10ffff}".to_string(),
    };
    // (one more key than a page holds, so that `more` is known; no `limit` is the whole range, if it fits a page's bounds)
    let asked = p.limit.map_or(KV_KEYS, |n| n.clamp(1, KV_KEYS));
    let (got, at) = cat.scan_page(&from, &to, asked + 1, &may).await.map_err(failed)?;
    let (kept, more) = match p.limit {
        Some(_) => {
            let (mut kept, mut bytes, mut more) = (Vec::new(), 0, got.len() > asked);
            for (k, v) in got.into_iter().take(asked) {
                if !kept.is_empty() && bytes + v.len() > KV_BYTES {
                    more = true; // (the rest of the range is the next page's)
                    break;
                }
                bytes += v.len();
                kept.push((k, v));
            }
            (kept, more)
        }
        None => {
            if got.len() > asked || got.iter().map(|(_, v)| v.len()).sum::<usize>() > KV_BYTES {
                return Err((StatusCode::PAYLOAD_TOO_LARGE, "this range is more than 5,000 keys or 8 MB: read it in pages, with ?limit=N, and from the last key + \"\\0\" for as long as `more` is true").into_response());
            }
            (got, false)
        }
    };
    // (`since`: a page after the first of a range asks whether the keys it may see moved since that first page's `at`)
    let start = match p.start {
        Some(start) => text(&start)?, // (the range's own start: its earlier pages' keys count too)
        None => from.clone(),
    };
    let moved = p.since.is_some_and(|since| cat.moved_since(&start, &to, since, at, &may));
    let entries: Vec<(String, String)> = kept.into_iter().map(|(k, v)| (k, B64.encode(v))).collect();
    Ok(Json(j!({"entries": entries, "more": more, "at": at, "moved": moved})))
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct AckParams {
    from: String,
    term: u64,
    first: u64,
    upto: u64,
    after: u64,
}

/// Leader: a follower holds a run of changes (replicated commits). Acks meant for another
/// leader's term don't count.
async fn ack(State(app): State<App>, Query(p): Query<AckParams>) -> StatusCode {
    if !app.members.is_leader() || p.term != app.members.leader().n {
        return StatusCode::CONFLICT;
    }
    app.lake.cat.ack(&p.from, p.first, p.upto);
    StatusCode::OK
}

/// A new leader taking over collects what this node holds beyond the bucket (`replica::recover`).
async fn replica(State(app): State<App>, Query(p): Query<AckParams>) -> Result<Vec<u8>, StatusCode> {
    Ok(app.replica.as_ref().ok_or(StatusCode::NOT_FOUND)?.serve(p.term, p.after))
}

/// Who a writer's rows are by, whatever its request says (W1): its own sign-in's, below an admin's (a write token's, which
/// reaches `/cluster/files` and `/cluster/commit`); None for the nodes, whose requests say whose rows they carry.
fn writers_own(who: &Option<axum::Extension<crate::auth::Principal>>) -> Option<crate::log::By> {
    who.as_ref().filter(|w| w.role < crate::auth::Role::Admin).map(|w| w.author())
}

/// Record an INSERT's files (from another node, or a `pondra sql` somewhere else), or several COPY INTO files' (`/cluster/files/together`,
/// `write::Request::http`).
async fn files(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Wire(mut f): Wire<crate::write::Files>) -> Result<Json<Value>, E> {
    let meta = app.lake.cat.meta(&table_key(f.table())).await?;
    crate::auth::files_from_writer(who.as_deref(), f.table(), meta.as_ref().map(|m| m.folder(f.table())), &f.paths())?; // (a write token's: into its table's folder)
    if let Some(by) = writers_own(&who) {
        f.by = Some(by);
    }
    Ok(Json(app.record_files(f).await?))
}

/// Leader: a transaction's writes from a follower, one commit (ADR-036 §5).
async fn txn(State(app): State<App>, body: Bytes) -> Result<Json<Value>, E> {
    let seq = app.seq.as_ref().ok_or_else(|| anyhow::anyhow!("not the leader"))?;
    Ok(Json(crate::txn::commit_here(&app.lake, seq, &app.lock, crate::txn::Commit::sent(&body)?).await?))
}

/// An UPDATE, DELETE or MERGE a follower's SQL asked for (`change::run_sent`).
async fn change(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Wire(b): Wire<crate::write::ChangeBody>) -> Result<Json<Value>, E> {
    let seq = app.seq.as_ref().ok_or_else(|| anyhow::anyhow!("not the leader"))?;
    let _guard = app.lock.lock().await;
    Ok(Json(crate::change::run_sent(&app.lake, seq, b, &scope_of(who)).await?))
}

/// A `CREATE`/`DROP` of a schema, view or table that a follower's SQL asked for (`ddl.rs`), and a
/// branch's pin (ADR-058). A follower sends it to the leader, asked with the caller's own token.
async fn ddl(State(app): State<App>, headers: HeaderMap, role: Option<axum::Extension<crate::auth::Role>>, who: Option<axum::Extension<crate::auth::Principal>>, Wire(d): Wire<crate::ddl::Ddl>) -> Result<Json<Value>, E> {
    ddl_as(app, headers, role, who, d, None, None).await
}

/// `ddl`, for a statement's DDL that was sent with its job (`/cluster/ddl/once`), or with who asked for it: carried out once for
/// that job, as that user's (`write::DdlBody`).
async fn ddl_once(State(app): State<App>, headers: HeaderMap, role: Option<axum::Extension<crate::auth::Role>>, who: Option<axum::Extension<crate::auth::Principal>>, Wire(b): Wire<crate::write::DdlBody>) -> Result<Json<Value>, E> {
    ddl_as(app, headers, role, who, b.ddl, b.job, b.by).await
}

/// `ddl`'s body, with the job the DDL was sent with and who asked for it (`job`, `asked`: None, for `/cluster/ddl`).
async fn ddl_as(app: App, headers: HeaderMap, role: Option<axum::Extension<crate::auth::Role>>, who: Option<axum::Extension<crate::auth::Principal>>, mut d: crate::ddl::Ddl, job: Option<String>, asked: Option<String>) -> Result<Json<Value>, E> {
    crate::backup::sent(&d)?;
    // (whose statement it is, taken from the nodes alone, whose own rights carry it out: the user's were checked at the node
    // they asked, where the statement came in: `rights::may_write`, then `protect::door` and `branch::door`)
    let who = signed_of(who);
    let asked = asked.filter(|_| who.a_node());
    let by = &match &asked {
        Some(name) => who.for_user(name.clone()),
        None => who,
    };
    let credential = crate::auth::Credential::of_headers(&headers);
    let key = credential.token().filter(|k| k.starts_with("pb_"));
    if let Some(key) = key {
        crate::branch::keyed(&app.lake, &d, key).await?; // (a branch's key: its own pin, nothing else)
    } else if role.is_none_or(|r| r.0 < crate::auth::Role::Admin) || !cluster_call(&app, &headers) {
        crate::branch::cloning(&d)?; // (a user with CLONE, or a user's own sign-in, a superuser's too: a pin, and nothing else)
    }
    if !cluster_call(&app, &headers) && key.is_none() {
        crate::protect::check_ddl(&app.lake, &d).await?;
    }
    crate::protect::stamp(&mut d, &by.name); // (who lifts a protection, when the statement doesn't say)
    crate::branch::said_release(&mut d, crate::format::said(&headers).0); // (who pins: the release its server runs, N1)
    let out = match &app.seq {
        Some(_) => {
            let done = crate::write::ddl_led(&app, d.clone(), by, job.as_deref()).await;
            Box::pin(crate::write::made_ready(&app, &d, done, job.as_deref(), |s| crate::write::ddl_led(&app, s, by, None))).await?
        }
        None if !app.members.is_leader() => Box::pin(crate::write::send_as(&app.lake.url, crate::write::Request::Ddl(d.clone(), job.clone(), asked), credential.token(), &app.lake.node)).await?, // (the leader makes it)
        None => crate::write::apply_once(&app.lake, &app.lock, d.clone(), by, job.as_deref()).await?,
    };
    if app.seq.is_none() {
        app.settle(&d).await?; // (ATTACH, CREATE DATABASE: at once, not in a second)
    }
    let mut out = out;
    if key.is_some() {
        // (a renewal by a branch's key gets no key back: one given before the lake's keys were sealed would get the
        // new one, which lets the pin go (11-01 audit L12), and the branch keeps the key it has: `branch::renew`)
        out.as_object_mut().map(|o| o.remove("key"));
    }
    Ok(Json(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A call's body reads as axum's `Json` read it: JSON said to be JSON, and else refused under the same statuses.
    #[tokio::test]
    async fn a_calls_body_is_read_or_refused_as_axums_reader_did() {
        let sent = |kind: Option<&str>, body: &'static str| {
            let req = axum::http::Request::post("/cluster/ddl/once");
            let req = kind.iter().fold(req, |r, k| r.header("content-type", *k)).body(Body::from(body)).unwrap();
            async move { Wire::<(String, Option<u64>)>::from_request(req, &()).await }
        };
        assert_eq!(sent(Some("application/json"), r#"["job", 3]"#).await.map(|s| s.0).unwrap(), ("job".into(), Some(3)));
        assert_eq!(sent(Some("application/json; charset=utf-8"), r#"["job", null]"#).await.map(|s| s.0).unwrap(), ("job".into(), None));
        for (kind, body, status, words) in [
            (None, r#"["job", 3]"#, 415, "Expected request with"),
            (Some("text/plain"), r#"["job", 3]"#, 415, "Expected request with"),
            (Some("application/json"), r#"["job", "x"]"#, 422, "expected u64 at line 1 column 11"),
            (Some("application/json"), r#"["job", 3"#, 400, "EOF while parsing"),
            (Some("application/json"), r#"["job", 3] 4"#, 400, "trailing characters"),
        ] {
            let refused = sent(kind, body).await.map(|s| s.0).unwrap_err();
            assert_eq!(refused.status(), status, "{kind:?} {body}");
            let said = axum::body::to_bytes(refused.into_body(), 1000).await.unwrap();
            assert!(String::from_utf8_lossy(&said).contains(words), "{kind:?} {body}: {said:?}");
        }
    }

    /// A writer's rows are its own, whatever its request says (W1): its sign-in's author, below an admin's; none for an admin
    /// (the nodes, whose requests say whose rows they carry), nor for a request that isn't signed.
    #[test]
    fn a_writers_rows_are_its_own_and_a_nodes_are_what_they_say() {
        let writer = crate::auth::Principal { name: "ann".into(), ..crate::auth::Principal::of(crate::auth::Role::Write) }.at("http", None);
        let ann = crate::log::By { user: "ann".into(), door: "http".into(), statement: None };
        assert_eq!(writers_own(&Some(axum::Extension(writer))), Some(ann));
        assert_eq!(writers_own(&Some(axum::Extension(crate::auth::Principal::node()))), None);
        assert_eq!(writers_own(&None), None);
    }
}
