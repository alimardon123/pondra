//! HTTP API. Every node ingests (`/append`), answers SQL and streams changes (`/watch`); metadata
//! writes (tables, views, tasks, bulk inserts, tiering) go to the leader (followers forward them).
use crate::statement::App;
use crate::writer::{Ack, Sent};
use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json as j, Value};
use std::collections::HashMap;
use std::sync::Arc;

pub fn router(app: App) -> Router {
    let leader_only = Router::new()
        .route("/tables/{name}", post(create_table))
        .route("/views/{name}", post(create_view))
        .route("/tasks/{name}", post(create_task))
        .route("/functions/{name}", post(create_function).delete(drop_function))
        .route("/tier", post(tier_now))
        .route_layer(middleware::from_fn_with_state(app.clone(), to_leader))
        .route_layer(middleware::from_fn_with_state(app.clone(), its_term));
    let routes = Router::new()
        .merge(leader_only)
        .route("/append/{name}", post(append))
        .route("/insert/{name}", post(insert))
        .route("/sql", post(sql))
        .route("/sql/pages/{id}", get(page))
        .route("/files/{*path}", put(put_file).get(get_file).delete(delete_file).post(restore_file))
        .route("/lookup/{name}/{key}", get(lookup))
        .route("/watch/{name}", get(watch))
        .route("/sessions/{id}", axum::routing::delete(|State(app): State<App>, Path(id): Path<String>, who: Option<axum::Extension<crate::auth::Principal>>| async move { Json(j!({"ended": crate::statement::Session::of(&app, &who.map(|w| w.0.name).unwrap_or_default(), &id).end()})) }))
        .route("/sessions/{id}/python", get(session_python).delete(session_python).post(session_python))
        .route("/python", get(list_pythons).put(choose_python))
        .route("/python/format", post(format_python))
        .route("/functions", get(list_functions))
        .route("/kinds", get(|| async { Json(crate::objects::kinds()) }))
        .route("/routines", get(routines_shown))
        .route("/secrets/{name}", get(secret))
        .route("/login", post(login).layer(axum::extract::DefaultBodyLimit::max(64 << 10))) // (asked before any sign-in: a small body)
        .route("/whoami", get(whoami))
        .route("/plan", post(apply))
        .route("/apply", post(apply))
        .route("/approve", post(apply)) // (the same door: `apply::ask`'s `Verb::Approve`)
        .route("/test", post(apply))
        .route("/status", post(apply))
        .route("/capture", post(apply))
        .route("/export", get(|State(app): State<App>, Query(q): Query<HashMap<String, String>>, who: Option<axum::Extension<crate::auth::Principal>>| async move {
            let scope = scope_of(who);
            Ok::<_, E>(Json(match q.get("database") {
                Some(name) => crate::apply::export_attached(&app.lake, name, &scope).await?,
                None => crate::apply::export_here(&app.lake, &scope).await?,
            }))
        }))
        .route("/objects", get(|State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>| async move { Ok::<_, E>(Json(crate::objects::listed(&app.lake, &scope_of(who)).await?)) }))
        .merge(crate::statement::door_routes(&app)) // (every door's own: the console, MCP, /live, sign-in, Iceberg REST, Delta Sharing, the page's store; and the nodes' own and the node's probes, `peers.rs`)
        .layer(axum::extract::DefaultBodyLimit::max(crate::writer::BODY)) // batches up to 1 GiB
        .layer(middleware::from_fn_with_state(app.clone(), guard))
        .layer(middleware::from_fn_with_state(app.clone(), used));
    // (outermost, what the registry puts around every route: the CORS door for the origins the operator names, so a
    // preflight is answered before guard, and guard's refusals carry the headers: `statement::Wraps`)
    crate::statement::wrapped(routes).with_state(app)
}

/// `POST /functions/<name>`: a function this lake has, run by an Arrow Flight server of your own
/// (see `udf.rs`): `{"flight": "http://host:port", "args": ["Binary"], "returns": "Utf8"}`.
/// `DELETE /functions/<name>` takes it away; `GET /functions` lists them. The name is a plain word, as an extension's
/// function's (`text::plain`).
async fn create_function(State(app): State<App>, Path(name): Path<String>, body: Bytes) -> Result<Json<Value>, E> {
    Ok(Json(crate::udf::define(&app.lake, &name, &body).await?))
}

async fn drop_function(State(app): State<App>, Path(name): Path<String>) -> Result<Json<Value>, E> {
    app.lake.cat.commit(vec![], &[crate::udf::key(&name)]).await?;
    crate::udf::forget(&app.lake);
    Ok(Json(j!({"dropped": name})))
}

/// `PUT /files/<path>`: an object in the lake next to the tables — an image, a PDF, a model, a SQL
/// file — for `files('…')` to list and `file_read(path)` to read (see `files.rs`). A path that
/// exists is refused (409), unless `If-Match` names the version `GET` gave: then it is replaced,
/// if nobody replaced it meanwhile (412 if so; ADR-034). Each save is kept as a version too
/// (`files::keep`, ADR-035 §8).
async fn put_file(State(app): State<App>, Path(path): Path<String>, who: Option<axum::Extension<crate::auth::Principal>>, headers: HeaderMap, body: Bytes) -> Result<Response, E> {
    let if_match = headers.get("if-match").and_then(|v| v.to_str().ok());
    Ok(filed(crate::writer::put_file(&app.lake, &path, if_match, body, &signed_of(who)).await?))
}

/// A `Filed` as the node's HTTP answer: its status, its content type and, when it is the file's bytes, its version as
/// `etag` (quoted) with `cache-control: no-store`.
fn filed(f: crate::objects::Filed) -> Response {
    let status = StatusCode::from_u16(f.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    match f.etag {
        Some(version) => {
            let etag = format!("\"{version}\"");
            (status, [("content-type", f.content_type), ("etag", etag.as_str()), ("cache-control", "no-store")], f.body).into_response()
        }
        None => (status, [("content-type", f.content_type)], f.body).into_response(),
    }
}

/// `GET /files/<path>`: that object's bytes, its version (`etag`, for `If-Match`) and a content
/// type by its name. `?versions`: the versions it keeps, newest first; `?version=<id>`: one's bytes.
async fn get_file(State(app): State<App>, Path(path): Path<String>, who: Option<axum::Extension<crate::auth::Principal>>, Query(q): Query<HashMap<String, String>>) -> Result<Response, E> {
    Ok(filed(crate::objects::file(&app.lake, &path, &q, &signed_of(who).scope).await?))
}

/// `POST /files/<path>?restore=<id>`: that version made the file again (itself kept as the newest).
async fn restore_file(State(app): State<App>, Path(path): Path<String>, who: Option<axum::Extension<crate::auth::Principal>>, Query(q): Query<HashMap<String, String>>) -> Result<Response, E> {
    Ok(filed(crate::writer::restore_file(&app.lake, &path, &q, &signed_of(who)).await?))
}

/// `DELETE /files/<path>`: that object gone (a writer's, as `PUT`); its versions stay. A path no file is at: 404.
async fn delete_file(State(app): State<App>, Path(path): Path<String>, who: Option<axum::Extension<crate::auth::Principal>>) -> Result<Response, E> {
    Ok(filed(crate::writer::remove_file(&app.lake, &path, &signed_of(who)).await?))
}

/// `GET /sessions/{id}/python`: the variables a session's Python holds, as the console's panel
/// lists them (none, if it has none yet); `DELETE`: stop it (its variables go; the session's
/// temporary tables stay), as a notebook's kernel is restarted. An admin's, as Python is.
async fn session_python(State(app): State<App>, method: axum::http::Method, Path(id): Path<String>, role: axum::Extension<crate::auth::Role>, who: Option<axum::Extension<crate::auth::Principal>>) -> Result<Json<Value>, E> {
    let id = crate::statement::Session::of(&app, &who.map(|w| w.0.name).unwrap_or_default(), &id).name().to_string(); // (as the client's requests name it: its user's)
    if *role < crate::auth::Role::Admin {
        return Err(E(crate::codes::coded("42501", "a session's Python is an admin's, as DO is")));
    }
    Ok(Json(match method {
        axum::http::Method::DELETE => j!({"restarted": crate::python::end_session(&app.lake, &id)}),
        axum::http::Method::POST => j!({"done": crate::python::interrupt(&app.lake, &id)}), // (interrupt its running cell)
        _ => crate::python::variables(&app.lake, &id).await?,
    }))
}

/// `GET /python`: the Python in use, and (`?all=1`) each Python this machine has, tried: the
/// console's Choose Python. An admin's, as Python is.
async fn list_pythons(Query(q): Query<HashMap<String, String>>, role: axum::Extension<crate::auth::Role>) -> Result<Json<Value>, E> {
    if *role < crate::auth::Role::Admin {
        return Err(E(anyhow::anyhow!("which Python runs is an admin's, as DO is")));
    }
    let mut v = crate::python::current();
    if q.contains_key("all") {
        v["pythons"] = j!(crate::python::pythons().await);
    }
    Ok(Json(v))
}

/// `PUT /python` `{"path": …}`: run workers with that Python from now on (and next time: kept on
/// this machine). From a page on this machine only, an admin's.
async fn choose_python(axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<crate::tls::Peer>, headers: axum::http::HeaderMap, role: axum::Extension<crate::auth::Role>, Json(b): Json<Value>) -> Result<Json<Value>, E> {
    if *role < crate::auth::Role::Admin || !peer.from_here(&headers) {
        return Err(E(crate::codes::coded("42501", "which Python runs is chosen by an admin, on this machine")));
    }
    Ok(Json(crate::python::choose(b["path"].as_str().unwrap_or_default()).await?))
}

/// `POST /python/format` `{"code": …}`: the code formatted by the node's Python, as ruff (or black)
/// formats it: the console's Format for Python files and cells. The code is only read, never run.
async fn format_python(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Json(b): Json<Value>) -> Result<Json<Value>, E> {
    crate::python::ready("formatting Python (with the node's ruff or black)")?;
    let head = j!({"op": "format", "code": b["code"].as_str().unwrap_or_default()});
    let (said, _) = crate::python::ask(&app.lake, "", crate::python::Use::Function, scope_of(who).shows_code(), head, vec![], Some(std::time::Duration::from_secs(30)), &mut |_| {}).await?;
    Ok(Json(j!({"code": said["code"]})))
}

/// `GET /functions`: the lake's own functions, by name.
async fn list_functions(State(app): State<App>) -> Result<Json<Value>, E> {
    let fns = app.lake.cat.scan::<crate::udf::Udf>("f/", "f0").await?;
    Ok(Json(j!(fns.into_iter().map(|(k, u)| (k[2..].to_string(), serde_json::to_value(u).unwrap_or_default())).collect::<serde_json::Map<_, _>>())))
}

/// `GET /routines`: every routine's name, parameters and result; its code only to whoever is shown code
/// (a user granted some tables needs the first three to call one, never the body: S27).
async fn routines_shown(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>) -> Result<Json<Value>, E> {
    Ok(Json(crate::statement::routines_shown(&app, &scope_of(who)).await?))
}

/// A request is a use of the node until its answer has been sent (`idle.rs`: `--idle-exit`), but for the ones a cluster
/// sends all the time and the health checks.
async fn used(State(app): State<App>, req: Request, next: Next) -> Response {
    if crate::node_state::background(req.uri().path()) {
        return next.run(req).await;
    }
    let used = app.lake.node.idle.begin();
    next.run(req).await.map(|body| axum::body::Body::new(crate::node_state::kept(body, used)))
}

/// A refused sign-in as HTTP says it (`signin::Refusal`): 429 with when to try again for a name locked out, else 401
/// with the challenge that names how to sign in. (The request's path and headers, not the request: its body isn't `Sync`,
/// so a borrow of it held across an await would make the guard's future not `Send`.)
async fn said_no(app: &App, path: &str, headers: &axum::http::HeaderMap, r: crate::signin::Refusal) -> Response {
    match r.kind {
        crate::signin::Kind::Locked(wait) => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", wait.to_string())], r.words).into_response(),
        crate::signin::Kind::Password | crate::signin::Kind::Token | crate::signin::Kind::Malformed | crate::signin::Kind::Plain => challenge(app, path, headers, (StatusCode::UNAUTHORIZED, r.words).into_response()).await,
    }
}

/// Who asks (see `auth.rs`, `users.rs`): a token, a user's token, session or password; the
/// program that started the node (`owner`); or, when nothing needs a sign-in, anyone, as an admin.
/// Its role must cover the route; handlers are given it and its role (the request's extensions).
async fn guard(State(app): State<App>, mut req: Request, next: Next) -> Response {
    let path = req.uri().path();
    // (while a stop drains, a `/sql` request naming a session whose transaction is at work is decided after the sign-in, as
    // `statement::stop_takes` says: ADR-079. Every other request is turned away now.)
    let mut deferred = false;
    let mut taken = None;
    if app.lake.node.drain.draining() && !crate::node_state::still_taken(path) {
        if !crate::statement::stop_may_take(&app.lake, path, req.headers()) {
            return stopping_says(); // (`drain.rs`)
        }
        deferred = true;
    }
    if app.members.cut_off() && !crate::node_state::still_taken(path) {
        // (a leader that can't reach the bucket can't commit, and its reads may already be stale:
        // another node leads soon. The cluster's own calls and the health checks still go through.)
        return not_now("57P03", crate::statement::CUT_OFF_SAYS);
    }
    let header = req.headers().get("authorization").and_then(|v| v.to_str().ok()).map(String::from);
    let credential = crate::auth::Credential::of_headers(req.headers()); // (read alike at every door: `auth::Credential`)
    let pn = credential.token().is_some_and(|t| t.starts_with("pn_"));
    let from = req.extensions().get::<axum::extract::ConnectInfo<crate::tls::Peer>>().map(|c| c.0.addr);
    let vouched = req.extensions().get::<axum::extract::ConnectInfo<crate::tls::Peer>>().is_some_and(|c| c.0.signed || c.0.own(req.headers())); // (`users::nodes_key`)
    if let Some(axum::extract::ConnectInfo(peer)) = req.extensions().get::<axum::extract::ConnectInfo<crate::tls::Peer>>() {
        if !peer.allowed() {
            return (StatusCode::FORBIDDEN, crate::net::PLAIN).into_response(); // (`tls.rs`)
        }
        if matches!(credential, crate::auth::Credential::Password { .. }) && !peer.may_send_password() {
            return (StatusCode::FORBIDDEN, crate::net::PASSWORD_PLAIN).into_response(); // (under PONDRA_TLS=optional: a token may cross, a password never)
        }
        if pn && !peer.may_be_node() {
            return (StatusCode::UNAUTHORIZED, "the nodes' key is taken only with a certificate the nodes' authority signed (PONDRA_TLS_CA)").into_response();
        }
        if pn && !app.auth.admin_set() && !crate::signin::nodes_key_taken(vouched) {
            return (StatusCode::UNAUTHORIZED, "the lake's keys are in the clear in its bucket, so the nodes' key is taken only from this machine, not through a proxy, or with a certificate the nodes' authority signed (PONDRA_TLS_CA): to run nodes on other machines, give every node --admin-token (or PONDRA_SECRET_KEY)").into_response();
        }
    }
    if credential.token().is_some_and(|t| t.starts_with("pb_")) {
        // (a branch's key: it renews or lets go of its own pin, which `ddl` checks, and opens nothing else: ADR-058)
        if req.uri().path() != "/cluster/ddl" {
            return (StatusCode::UNAUTHORIZED, "a branch's key renews its pin, and opens nothing else").into_response();
        }
        // (no role, and a whole scope: `ddl` lets nothing but its own pin through, and asks it no grant)
        let who = crate::auth::Principal { scope: crate::auth::Scope::everything(), ..crate::auth::Principal::of(crate::auth::Role::None) }.at("http", from);
        req.extensions_mut().insert(who.role);
        req.extensions_mut().insert(who.clone()); // (`ddl`'s asker, as for any sign-in: whole, so `branch::pin` takes its renewal as no CLONE grant's)
        return match crate::statement::guarded_request(&app.lake, false, false, None, next.run(req)).await {
            Ok(r) => told_to(true, r), // (a whole scope is shown code)
            Err(m) => E(anyhow::anyhow!(m)).into_response(),
        };
    }
    if req.uri().path().starts_with("/delta-sharing/") {
        // (a recipient's token or a file's signed link, which the door checks: never a user's sign-in)
        return match crate::statement::guarded_request(&app.lake, false, false, None, next.run(req)).await {
            Ok(r) => r,
            Err(m) => E(anyhow::anyhow!(m)).into_response(),
        };
    }
    let client = req.extensions().get::<axum::extract::ConnectInfo<crate::tls::Peer>>().map(|c| c.0.client(req.headers()));
    let needed = crate::auth::Auth::needed(req.uri().path(), req.method().as_str());
    let starting = !*app.lake.caught.borrow();
    let token = credential.token();
    let node = token.is_some_and(|t| t.starts_with("pn_") || app.auth.token_role(t) > crate::auth::Role::None); // (the cluster's own calls: never held)
    if starting && needed > crate::auth::Role::None && !node {
        let _ = app.lake.caught_up().await; // (a node that just started signs users in from what its leader had: `open`)
    }
    // (one sign-in at every door, `signin::Attempt`: a header that can't be read is refused, never taken for no sign-in (an
    // open node's); a name locked out from this address is refused at once, the right password too; then whom it signs in)
    let attempt = crate::signin::Attempt { app: &app, door: "http", from, client, what: format!("{} {}", req.method(), req.uri().path()), vouched, plain: false }; // (a password on a plain connection is refused before: by its kind, `Credential::Password`)
    let (signed, why) = match attempt.check(&credential).await {
        crate::signin::Tried::Signed(p) => (Some(p), None),
        crate::signin::Tried::Nobody(why) => (None, why),
        crate::signin::Tried::Refused(r) => return said_no(&app, req.uri().path(), req.headers(), r).await,
    };
    let mut open = false; // (a node with no tokens and no users: anyone who reaches it is its admin and one of its nodes)
    let who = match signed {
        Some(p) => p,
        None if crate::statement::owner(&app.lake, &app.auth, req.headers()) => crate::auth::Principal::token(crate::auth::Role::Admin), // (the shell's, local()'s: this machine's own folder)
        None if starting && needed == crate::auth::Role::None => crate::auth::Principal::of(crate::auth::Role::None), // (a probe while it catches up: answered, never held)
        // (still catching up after 10 s: its catalog may lack its leader's users, so nobody it can't sign in is let in as an
        // open node's caller: asked again in a moment, as a table it doesn't hold yet is, `Lake::table_meta_if`)
        None if !*app.lake.caught.borrow() => return not_now("57P03", crate::statement::CATCHING_UP),
        None if app.open().await => match crate::auth::cross_site(req.headers(), req.method(), from, app.members.me()) {
            Some(why) => return (StatusCode::FORBIDDEN, why).into_response(), // (a browser's page from elsewhere: `auth::cross_site`)
            None => {
                open = true;
                crate::auth::Principal::of(crate::auth::Role::Admin)
            }
        },
        None if header.is_some() => return said_no(&app, req.uri().path(), req.headers(), attempt.refuse(&credential, why).await).await, // (counted, audited, after 400 ms)
        None => crate::auth::Principal::of(crate::auth::Role::None),
    };
    let who = who.at("http", from);
    // (a branch's pin: a user granted CLONE may ask for it, and `ddl` lets nothing else of theirs through: ADR-058)
    let pin = req.uri().path() == "/cluster/ddl";
    let cloning = pin && who.scope.clones().is_some();
    if who.role < needed && !cloning {
        return match who.role {
            crate::auth::Role::None if header.is_none() && app.auth.owned() => (StatusCode::UNAUTHORIZED, "this node answers only the program that started it (the shell, connect()): open the console from the link it printed, or start the node with --admin-token to connect other tools").into_response(),
            crate::auth::Role::None if header.is_none() && !app.auth.on() && crate::signin::signed(&app.lake).await => (StatusCode::UNAUTHORIZED, "this lake has been served with tokens: start the node with them (--admin-token, --write-token, --read-token), or sign in as a user").into_response(),
            crate::auth::Role::None => challenge(&app, req.uri().path(), req.headers(), (StatusCode::UNAUTHORIZED, "sign in: a token, or a user's name and password").into_response()).await,
            _ => {
                // (insufficient_privilege at every door: 42501 rides along, and a READ ONLY user is told why, as a statement is)
                let why = match pin {
                    true => "a pin needs CLONE on this database or a schema of it (GRANT CLONE ON DATABASE … TO …)".to_string(),
                    false => (needed == crate::auth::Role::Write)
                        .then(|| who.scope.read_only_refusal(&who.name, "write"))
                        .flatten()
                        .unwrap_or_else(|| "this needs more rights than this token's or user's".to_string()),
                };
                attempt.denied(&who.name, &why).await;
                error_response(Some(StatusCode::FORBIDDEN), &crate::codes::coded("42501", why))
            }
        };
    }
    // (a project's fence holds SQL and the row doors. What else changes the lake over HTTP, an admin's routes, the Iceberg
    // catalog's and the nodes' own, names what it changes its own way: refused whole, ADR-163)
    if who.scope.fence().is_some() && !matches!(*req.method(), axum::http::Method::GET | axum::http::Method::HEAD) && (needed == crate::auth::Role::Admin || ["/v1/", "/cluster/"].iter().any(|p| req.uri().path().starts_with(p))) {
        let why = format!("permission denied: {} {} for a project with [project] schemas: use SQL, which is checked against them", req.method(), req.uri().path());
        attempt.denied(&who.name, &why).await;
        return error_response(Some(StatusCode::FORBIDDEN), &crate::codes::coded("42501", why));
    }
    // (the cluster's routes are the nodes' own: their tokens, their key, the program that started this one, anyone at an
    // open node. A user's sign-in, a superuser's too, reaches only what `Auth::users_reach` names: the rest carry the
    // lake's keys (the commit stream, the replica log) or write what only the nodes write (a raw flush, the audit's own
    // tables, acks and beats). Checked before `AS_USER`, which makes a node's call its user's)
    if req.uri().path().starts_with("/cluster/") && !(who.operator || open) && !crate::auth::Auth::users_reach(req.uri().path()) {
        let why = "this route is the nodes' own: a user's sign-in, a superuser's too, reaches the cluster's routes only for a branch's pin";
        attempt.denied(&who.name, why).await; // (audited, as every refusal is)
        return error_response(Some(StatusCode::FORBIDDEN), &crate::codes::coded("42501", why));
    }
    // (a change a node sends its leader for a user runs as that user: `auth::AS_USER`. Only from the nodes (their key, the
    // admin token, the program that started this one) and only to `/cluster/*`; any other caller is itself, so a token
    // never acts or is recorded as a user. It only narrows: the user's rights within the caller's role. The audit names
    // the node it came through: door `node`, from the node's address)
    let by_node = who.a_node() && req.uri().path().starts_with("/cluster/");
    let who = match req.headers().get(crate::auth::AS_USER).and_then(|v| v.to_str().ok()) {
        Some(user) if by_node => match crate::signin::principal(&app.lake, user).await {
            Ok(p) if p.role > who.role => crate::auth::Principal { role: who.role, ..p.at("node", from) },
            Ok(p) => p.at("node", from),
            Err(e) => return (StatusCode::FORBIDDEN, crate::codes::said(&e)).into_response(),
        },
        _ => who,
    };
    if deferred {
        taken = crate::statement::stop_takes(&app.lake, req.headers(), &who.name);
        if taken.is_none() {
            return stopping_says();
        }
    }
    req.extensions_mut().insert(who.role);
    req.extensions_mut().insert(who.clone()); // (the principal itself, for a door that plans for it: `routines::Who`)
    let heavy = queries(req.uri().path());
    let stoppable = stoppable(req.uri().path(), req.uri().query()); // (a query the node may stop for memory: `oom.rs`)
    // (a stopped statement fails its session's transaction: who asked, and the headers `temp::of` reads the session from)
    let asked = stoppable.then(|| (who.clone(), req.headers().clone()));
    // (a Python procedure of an apply calls back with its lent token: those calls are the apply's, as its statements are)
    let applying = crate::auth::lent_applying(&app.lake, token);
    let shows_code = who.scope.shows_code(); // (an error's full words, or the words without its quoted lines: `told_to`)
    let run = next.run(req);
    // (a statement the node stopped for memory fails its session's transaction, as an error's does: `guarded_request`)
    match crate::statement::guarded_request(&app.lake, heavy, applying, asked, run).await {
        Ok(r) => {
            let r = told_to(shows_code, r);
            match taken {
                Some(held) => r.map(|body| Body::new(Holding { body, _held: held })), // (the count and the mark hold until the answer is written)
                None => r,
            }
        }
        Err(m) => E(anyhow::anyhow!(m)).into_response(), // (and the node stays up)
    }
}

/// What a request gets from a stopping node that doesn't take it (`guard`): a retry, at another node.
fn stopping_says() -> Response { not_now("57P01", "this node is stopping: ask another") }

/// A request turned away before any of it ran: when to ask again, and the SQLSTATE every other door says it with.
fn not_now(code: &'static str, why: &'static str) -> Response { (StatusCode::SERVICE_UNAVAILABLE, [("retry-after", "1"), ("x-pondra-sqlstate", code)], why).into_response() }

/// The queries the node may stop for memory (`oom.rs`): a client's query, which its client asks again
/// or gives up on, and a joined page's staged INSERT (`writer::insert_staged`), which its page sends again. Not
/// the cluster's own calls, the other bulk writes or a live query, which lives as long as its client.
fn stoppable(path: &str, query: Option<&str>) -> bool {
    let staged = || path.starts_with("/insert/") && query.is_some_and(|q| q.split('&').any(|p| p == "staged=1"));
    matches!(path, "/sql" | "/mcp") || path.starts_with("/sql/pages/") || staged()
}

/// The routes whose work is queries' (`panics::work`): planned and run on a runtime of their own,
/// so appends, commits, heartbeats and the commit stream keep theirs.
fn queries(path: &str) -> bool {
    matches!(path, "/sql" | "/mcp" | "/live" | "/tier" | "/cluster/stage" | "/cluster/shuffle/open" | "/cluster/copy" | "/cluster/insert" | "/cluster/job") || path.starts_with("/sql/pages/") || path.starts_with("/insert/")
}

/// A 401 for MCP says where its identity providers are (RFC 9728, as MCP's clients look for them):
/// `WWW-Authenticate: Bearer resource_metadata="…/.well-known/oauth-protected-resource"` (the SSO extension's route).
async fn challenge(app: &App, path: &str, headers: &axum::http::HeaderMap, mut r: Response) -> Response {
    if path.starts_with("/mcp") && crate::signin::provided(&app.lake).await.unwrap_or(false) {
        let host = headers.get("host").and_then(|h| h.to_str().ok()).unwrap_or(app.members.me());
        if let Ok(v) = format!("Bearer resource_metadata=\"{}\"", crate::tls::url(&format!("{host}/.well-known/oauth-protected-resource"))).parse() {
            r.headers_mut().insert("www-authenticate", v);
        }
    }
    r
}

/// `POST /login` `{"user", "password"}`: a session (`{"token": "ps_…", "until": ms}`) to send as
/// `Authorization: Bearer …` until it ends (`PONDRA_SESSION_HOURS`); the console's sign-in.
async fn login(State(app): State<App>, axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<crate::tls::Peer>, headers: axum::http::HeaderMap, body: Bytes) -> Response {
    let b: Value = serde_json::from_slice(&body).unwrap_or_default(); // (JSON, whatever its content type says)
    let (user, password) = (b["user"].as_str().unwrap_or_default(), b["password"].as_str().unwrap_or_default());
    if !peer.may_send_password() {
        return (StatusCode::FORBIDDEN, crate::net::PASSWORD_PLAIN).into_response(); // (`tls.rs`)
    }
    // (a user's own password, which a session is made from: no token. Locked out, counted and audited as at every door)
    let attempt = crate::signin::Attempt { app: &app, door: "http", from: Some(peer.addr), client: Some(peer.client(&headers)), what: "sign in".into(), vouched: false, plain: false };
    if let Err(r) = attempt.password(user, password).await {
        return match r.kind {
            crate::signin::Kind::Locked(wait) => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", wait.to_string())], r.words).into_response(),
            _ => (StatusCode::UNAUTHORIZED, r.words).into_response(),
        };
    }
    match crate::signin::session(&app.lake, user).await {
        Ok((token, until)) => Json(j!({"token": token, "until": until, "user": user})).into_response(),
        Err(e) => E(e).into_response(),
    }
}

/// `GET /whoami`: who this request signs in as, and what it may do.
async fn whoami(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>) -> Json<Value> {
    let p = who.map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None), |w| w.0);
    let role = match p.role {
        crate::auth::Role::Admin => "admin",
        crate::auth::Role::Write => "write",
        crate::auth::Role::Read => "read",
        crate::auth::Role::None => "none",
    };
    Json(j!({"user": p.name, "role": role, "superuser": p.superuser(), "slug": crate::auth::slug(&p), "open": app.open().await}))
}

/// What only a leader does, asked by a node that says which term it follows (`calls::TERM`), is done by that term's leader
/// alone, and refused by any other before it runs (421, which `log::led` tells as never run): the asker's reads stand where
/// its own term ended, so what it writes may be built on rows it can't see (invariant 524). A node that says none (an older
/// release, a program's own, another lake's) is taken as it comes.
pub(crate) async fn its_term(State(app): State<App>, req: Request, next: Next) -> Response {
    let said = req.headers().get(crate::calls::TERM).and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    match said {
        Some(n) if app.seq.is_none() || app.members.leader().n != n => error_response(Some(StatusCode::MISDIRECTED_REQUEST), &anyhow::anyhow!("this node no longer leads term {n}, which the asker follows: nothing was done")),
        _ => next.run(req).await,
    }
}

/// Followers forward metadata writes to the leader, unchanged. The leader checks the caller's own sign-in (security pass 3,
/// K1): only the cluster's own calls go with the node's credential; anyone else's goes on with theirs.
pub(crate) async fn to_leader(State(app): State<App>, req: Request, next: Next) -> Response {
    if app.seq.is_some() {
        return next.run(req).await;
    }
    if app.members.reader() {
        return E(anyhow::anyhow!("read-only node")).into_response();
    }
    let operator = req.extensions().get::<crate::auth::Principal>().is_some_and(|p| p.operator); // (the guard's sign-in, on every request it lets in)
    // (a caller's own sign-in goes on as it came, at an open node too, whose open leader takes it as it takes none: a node
    // never puts its own credential behind a caller's. One that took itself for open, its catalog not yet holding its
    // leader's users, did, and a branch's key made a user's token at the leader: CI run 41359432087, attempt 2)
    let as_caller = match req.headers().get(axum::http::header::AUTHORIZATION) {
        _ if operator => None, // (the cluster itself: the node's own credential)
        Some(v) => Some(v.clone()),
        None if app.open().await => None, // (an open node: as `peers::nodes_own` says)
        None => return (StatusCode::UNAUTHORIZED, "the leader checks the caller's own sign-in: send an Authorization header").into_response(),
    };
    // (the node's own credential is its token, its lake's key when this process has none, which the process's client lacks)
    let auth = as_caller.or_else(|| app.lake.node.token().and_then(|t| format!("Bearer {t}").parse().ok()));
    proxy(&app.lake.node.net.client(crate::net::Policy::Cluster), &app.members.leader().addr, req, auth).await.unwrap_or_else(|e| E(e).into_response())
}

/// Sends `req` to the leader at `addr` with `http`, the process's client for its lake's nodes (`net::Policy::Cluster`).
/// `as_caller`: the `Authorization` it goes with (the caller's own, or the node's), which replaces the client's default one
/// (reqwest fills a default header only when the request lacks it). None: the client's own.
async fn proxy(http: &reqwest::Client, addr: &str, req: Request, as_caller: Option<HeaderValue>) -> anyhow::Result<Response> {
    let (parts, body) = req.into_parts();
    let url = crate::tls::url(&format!("{addr}{}", parts.uri.path_and_query().map_or("", |p| p.as_str())));
    let mut out = http.request(parts.method, url).body(axum::body::to_bytes(body, usize::MAX).await?);
    if let Some(ct) = parts.headers.get("content-type") {
        out = out.header("content-type", ct);
    }
    if let Some(v) = as_caller {
        out = out.header(axum::http::header::AUTHORIZATION, v);
    }
    let res = out.send().await?;
    // (the leader's answer as it is: its status, content type and the x-pondra- headers, the SQLSTATE and notices among
    // them, which a client of this node reads)
    let status = res.status();
    let kept: Vec<_> = res.headers().iter().filter(|(k, _)| k.as_str() == "content-type" || k.as_str().starts_with("x-pondra-")).map(|(k, v)| (k.clone(), v.clone())).collect();
    let mut resp = Response::new(Body::from(res.bytes().await?));
    *resp.status_mut() = status;
    for (k, v) in kept {
        resp.headers_mut().append(k, v);
    }
    Ok(resp)
}

// ---------------------------------------------------------------- the API

/// Body: a table's definition (see `write::TableSpec`): `[["user","Utf8"],…]`, or
/// `{"columns": [...], "key": ["user"], "merge": {...}, "publish": [...], "cluster_by": [...]}`.
async fn create_table(State(app): State<App>, Path(name): Path<String>, headers: HeaderMap, body: String) -> Result<Json<Value>, E> {
    Ok(Json(crate::writer::define_table(&app, &name, &body, cluster_call(&app, &headers)).await?))
}

#[derive(Deserialize)]
struct AppendParams {
    #[serde(default)]
    producer: String, // (none: at least once, as a Kafka producer that isn't idempotent)
    #[serde(default)]
    seq: u64,
    prev: Option<u64>, // compare-and-swap on the producer's last seq
}

/// Body: NDJSON rows, or an Arrow IPC stream (content-type application/vnd.apache.arrow.stream).
async fn append(State(app): State<App>, Path(name): Path<String>, Query(p): Query<AppendParams>, who: Option<axum::Extension<crate::auth::Principal>>, headers: HeaderMap, body: Body) -> Result<Json<Ack>, E> {
    let arrow = headers.get("content-type").is_some_and(|v| v.as_bytes().starts_with(b"application/vnd.apache.arrow"));
    let size = http_body::Body::size_hint(&body).lower();
    let sent = Sent::read(body.into_data_stream(), size, arrow).await?;
    let who = who.map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None), |w| w.0);
    // (the audit log's line for the rows, with the words its caller was told: S23)
    let rows = async { append_rows(&app, &name, p, sent, &who).await.map_err(|E(e)| E(who.scope.told(e))) };
    crate::writer::audited(&app, &who, "/append", &name, |e: &E| e.told(&who.scope), rows).await
}

async fn append_rows(app: &App, name: &str, p: AppendParams, sent: Sent, who: &crate::auth::Principal) -> Result<Json<Ack>, E> {
    app.log()?; // (a read-only node refuses before anything is read)
    crate::writer::first_seq(&p.producer, p.seq).map_err(E)?;
    let name = &crate::writer::place(&app.lake, name, &who.scope).await?; // (an agent's `t` is its branch's: step 6 piece 6d-2)
    let writer = crate::writer::Writer::open_load(app, who.clone(), name).await?; // (the caller's rights first: `writer::may`)
    let (batch, left_out) = writer.read_sent(sent)?; // (as the table's rows, or the sender's 22P02: `Writer::read_sent`)
    // (shaped, then the rights its rows ask: a keyed table's replace their keys', UPDATE too; marked _deleted, DELETE: S11)
    let queued = writer.put_sent(batch, left_out, p.producer, p.seq, p.prev).await?;
    Ok(Json(queued.ack.await?))
}

#[derive(Deserialize)]
struct InsertParams {
    job: String,
    staged: Option<u8>, // (1: the body is the columns of rows a joined page staged, `writer::insert_staged`; else it is SQL)
}

/// Bulk `INSERT INTO name <body SQL>`: this node runs the query and writes the Parquet (no log);
/// the leader records the files, together with `job` so a retried job is applied once. Creates
/// the table if missing (`writer::insert_rows`). With `staged=1` the body is the columns of a joined page's staged rows
/// (`writer::insert_staged`).
async fn insert(State(app): State<App>, Path(name): Path<String>, Query(p): Query<InsertParams>, who: Option<axum::Extension<crate::auth::Principal>>, body: String) -> Result<Json<Value>, E> {
    let who = who.map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None), |w| w.0);
    let rows = async {
        let placed = &crate::writer::place(&app.lake, &name, &who.scope).await?; // (as SQL and `/append` place it: an agent's `t` is its branch's, 12-06 audit L8)
        match p.staged {
            Some(1) => crate::writer::insert_staged(&app, placed, &p.job, &body, &who).await.map(Json).map_err(|e| E(who.scope.told(e))),
            _ => crate::writer::insert_rows(&app, placed, p.job, body, &who).await.map(Json).map_err(|e| E(who.scope.told(e))),
        }
    };
    // (the audit log's line for the rows, with the words its caller was told: S23)
    crate::writer::audited(&app, &who, "/insert", &name, |e: &E| e.told(&who.scope), rows).await
}

/// Whom a request plans for: the principal its guard signed in (`guard`), or nobody when none did (it sees nothing).
pub(crate) fn scope_of(who: Option<axum::Extension<crate::auth::Principal>>) -> crate::auth::Scope { who.map_or_else(crate::auth::Scope::nothing, |w| w.0.scope) }

/// Who a request asks as: the principal it signed in, or nobody's (`Principal::of(Role::None)`, whose scope is nothing).
pub(crate) fn signed_of(who: Option<axum::Extension<crate::auth::Principal>>) -> crate::auth::Principal { who.map_or_else(|| crate::auth::Principal::of(crate::auth::Role::None), |w| w.0) }

/// Body: `{"source": "events", "target": "per_user", "sql": "SELECT … FROM events …"}`.
async fn create_task(State(app): State<App>, Path(name): Path<String>, who: Option<axum::Extension<crate::auth::Principal>>, body: String) -> Result<Json<Value>, E> {
    crate::writer::define_task(&app, &name, &body, &scope_of(who)).await?;
    Ok(Json(j!({"task": name})))
}

/// `POST /views/{name}` with the view's SQL, e.g. `SELECT user, sum(amount) AS total, count(*) AS n
/// FROM events GROUP BY user`: `CREATE MATERIALIZED VIEW … WITH (…)` in SQL, its options in the query
/// string (`?schedule=1%20minute`). A query that ends EMIT FINAL writes each group once, when
/// it's over (`?lateness=10%20seconds`); the older window and session options are refused as SQL's are.
async fn create_view(State(app): State<App>, Path(name): Path<String>, Query(options): Query<std::collections::BTreeMap<String, String>>, who: Option<axum::Extension<crate::auth::Principal>>, sql: String) -> Result<Json<Value>, E> {
    Ok(Json(crate::writer::define_view(&app, name, options, sql, &signed_of(who)).await?))
}

/// Whether a request is the cluster's own (the nodes' key, an operator's token, or none on an open
/// lake), which the door it first came in by checked. A user's sign-in, Basic included, is not, so
/// the routes the cluster forwards to check a protected database's objects for it (`protect.rs`).
pub(crate) fn cluster_call(app: &App, headers: &HeaderMap) -> bool {
    match crate::auth::Credential::of_headers(headers) {
        crate::auth::Credential::None => !headers.contains_key("authorization"),
        // (a `pn_` key counts only without an admin token, as in `users::who_or_why`)
        c => c.token().is_some_and(|b| (b.starts_with("pn_") && !app.auth.admin_set()) || app.auth.token_role(b) > crate::auth::Role::None),
    }
}

/// `GET /lookup/{table}/{key}`: the current row of one key, for serving reads — same answer as
/// `SELECT … WHERE key = …`. Upsert tables skip SQL entirely (`serve.rs`); merge tables combine
/// the key's partial rows with a filter + GROUP BY on one thread. Composite keys are
/// comma-separated, in the key's column order.
async fn lookup(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Path((name, key)): Path<(String, String)>) -> Result<Response, E> {
    let who = signed_of(who);
    let rows = crate::statement::key_row(&app.lake, &name, &key, &who).await?;
    Ok(([("content-type", "application/json")], crate::answer::json(&rows)?).into_response())
}

/// `POST /sql`: statements (SQL, or JSON with `$name` parameters, or that and tables of the
/// caller's own: `routines::Request`), run in order; the last one's answer. A single query as it
/// was sent may be answered from `Results`.
async fn sql(State(app): State<App>, Query(p): Query<crate::statement::SqlParams>, role: axum::Extension<crate::auth::Role>, who: axum::Extension<crate::auth::Principal>, headers: axum::http::HeaderMap, body: Bytes) -> Response {
    let format = p.format.clone(); // (an answer handed to the door in pieces is sent in this format)
    let trailers = takes_trailers(&headers); // (and ends with trailers that say how it ended, when the client takes them)
    let node = app.lake.node.clone(); // (an answer in pieces is in flight until its last piece is read: `pieces`)
    let lake = app.lake.clone(); // (the node's: whether the session holds anything here, `held_session`)
    // (the session answers its client until its reply's last byte is written, an answer in pieces read slowly included: its
    // transaction isn't idle meanwhile, `txn::Talking`)
    let talking = crate::statement::talking(&lake, &headers, &who.0.name);
    let said = crate::statement::sql(app, p, role.0, who.0, headers, body).await;
    let held = said.held(&lake); // (asked before its reply is taken apart below)
    let mut r = match said.reply {
        Ok(crate::answer::Settled::Said(v)) => Json(v).into_response(),
        Ok(r) => respond(r, format.as_deref(), &node, trailers),
        Err(e) => E::from(e).into_response(),
    };
    r = held_session(r, held);
    if let Some(h) = crate::statement::notices(&said.heard).and_then(|t| axum::http::HeaderValue::from_str(&t).ok()) {
        r.headers_mut().insert("x-pondra-notices", h);
    }
    if let Some(n) = crate::answer::cut_heard(&said.heard) {
        r.headers_mut().insert("x-pondra-cut", n.into()); // (`MAX_ROWS`: the rows the answer was cut at)
    }
    r.map(|body| Body::new(Holding { body, _held: talking }))
}

/// A body that holds `_held` until it is written to its end, or dropped with its client (a session's `txn::Talking` mark).
struct Holding<T> {
    body: Body,
    _held: T,
}

impl<T: Unpin + Send + 'static> http_body::Body for Holding<T> {
    type Data = Bytes;
    type Error = axum::Error;
    fn poll_frame(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, axum::Error>>> {
        http_body::Body::poll_frame(std::pin::Pin::new(&mut self.get_mut().body), cx)
    }
    fn is_end_stream(&self) -> bool { http_body::Body::is_end_stream(&self.body) }
    fn size_hint(&self) -> http_body::SizeHint { http_body::Body::size_hint(&self.body) } // (a whole body keeps its Content-Length)
}

/// The header that keeps a client to this node while its session holds temporary tables (`statement::Said::held`).
fn held_session(mut r: Response, held: bool) -> Response {
    if held {
        let (name, value) = crate::statement::HELD_SESSION;
        r.headers_mut().insert(name, axum::http::HeaderValue::from_static(value)); // (a client keeps to this node meanwhile)
    }
    r
}

/// `GET /secrets/{name}`: a secret's values (`CREATE SECRET`), for a Python procedure's own code
/// (`pondra.secret`) and nothing else: the token must be one lent to a procedure while it runs.
/// The values are kept out of what that procedure says (its notices, its error, the run log).
async fn secret(State(app): State<App>, who: Option<axum::Extension<crate::auth::Principal>>, Path(name): Path<String>, headers: axum::http::HeaderMap) -> Result<Json<Value>, E> {
    let who = signed_of(who);
    let credential = crate::auth::Credential::of_headers(&headers);
    Ok(Json(j!(crate::auth::lent_secret(&app.lake, credential.token(), &name, &who.scope).await?)))
}

/// `POST /plan`, `/apply`, `/test`, `/status`, `/capture`, `/approve`: a project's files planned here, applied, its tests run,
/// what differs from the database, or what writing it into the files takes (ADR-047 §4, ADR-060 §7), each with the
/// same body.
async fn apply(State(app): State<App>, uri: axum::http::Uri, role: axum::Extension<crate::auth::Role>, who: axum::Extension<crate::auth::Principal>, headers: axum::http::HeaderMap, Json(ask): Json<crate::apply::Ask>) -> Result<Json<Value>, E> {
    use crate::apply::Verb;
    let verb = match uri.path().rsplit('/').next() {
        Some("plan") => Verb::Plan,
        Some("test") => Verb::Test,
        Some("status") => Verb::Status,
        Some("capture") => Verb::Capture,
        Some("approve") => Verb::Approve, // (`{"plan": id, "note": …}`: an approver accepts a plan that waits, E3)
        _ => Verb::Apply,
    };
    let who = crate::statement::Who::signed(who.0, role.0, crate::statement::owner(&app.lake, &app.auth, &headers));
    Ok(Json(crate::apply::ask(&app, verb, ask, who).await?))
}

/// An answer as the HTTP door sends it, in `format`'s content type: its bytes, or its pieces (`pieces`), or no body for
/// `Sent` (its answer went to the door in pieces as its plan made them, `query::collect_or_send`, and the door has it).
fn respond(r: crate::answer::Settled, format: Option<&str>, node: &crate::node_state::NodeState, trailers: bool) -> Response {
    use crate::answer::Settled;
    let body = match r {
        Settled::Whole(bytes) => Body::from(bytes),
        Settled::Pieces(h) if trailers => {
            return ([("content-type", crate::answer::content_type(format)), ("trailer", TRAILERS)], pieces_with_trailers(h, node)).into_response();
        }
        Settled::Pieces(h) => pieces(h, node),
        Settled::Said(v) => return Json(v).into_response(),
        Settled::Sent => return StatusCode::NO_CONTENT.into_response(),
    };
    ([("content-type", crate::answer::content_type(format))], body).into_response()
}

/// The trailers an answer in pieces ends with, for a client that takes them (`pieces_with_trailers`).
const TRAILERS: &str = "x-pondra-sqlstate, x-pondra-error, x-pondra-notices";

/// Does the request take trailers (`TE: trailers`)? HTTP/1.1 sends them only then.
fn takes_trailers(headers: &HeaderMap) -> bool {
    headers.get_all("te").iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')).any(|t| t.trim().eq_ignore_ascii_case("trailers"))
}

/// `pieces`, for a client that takes trailers (`TE: trailers`): the body ends whole either way, and its trailers say how
/// the answer did, as Postgres's door and Flight's tell it. `x-pondra-sqlstate` is `00000` for a whole answer, with what its
/// statement said after its first piece in `x-pondra-notices`; or an error's code, with its words in `x-pondra-error` (JSON),
/// for one that stopped after its first piece, whose rows before it were sent (12-01 audit L8). A client that doesn't take
/// trailers has its body fail instead (`pieces`), so it never takes a cut answer for a whole one.
fn pieces_with_trailers(answer: crate::answer::Answer, node: &crate::node_state::NodeState) -> Body {
    use http_body::Frame;
    let busy = node.drain.carried(); // (as `pieces`)
    let ended = crate::answer::Ended::default();
    let header = |v: String| axum::http::HeaderValue::from_str(&v).ok();
    let frames = futures::stream::unfold(Some((answer.encoded_then(ended.clone()), busy, ended)), move |state| async move {
        let (mut bytes, busy, ended) = state?;
        let mut trailers = HeaderMap::new();
        match bytes.next().await {
            Some(Ok(piece)) => return Some((Ok::<_, std::io::Error>(Frame::data(piece)), Some((bytes, busy, ended)))),
            Some(Err(e)) => {
                let (_, code, words) = crate::codes::answer(&e, false);
                trailers.insert("x-pondra-sqlstate", axum::http::HeaderValue::from_static(code));
                if let Some(v) = header(crate::statement::ascii_json(&serde_json::to_string(&words).unwrap_or_default())) {
                    trailers.insert("x-pondra-error", v);
                }
            }
            None => {
                trailers.insert("x-pondra-sqlstate", axum::http::HeaderValue::from_static("00000"));
                let said = ended.lock().unwrap_or_else(|e| e.into_inner()).take().map(|s| s.notices).unwrap_or_default();
                if let Some(v) = crate::statement::notices(&said).and_then(header) {
                    trailers.insert("x-pondra-notices", v);
                }
            }
        }
        drop(busy); // (the count goes with the last frame)
        Some((Ok(Frame::trailers(trailers)), None))
    });
    Body::new(http_body_util::StreamBody::new(frames))
}

/// The body of an answer in pieces (`query::Pieces`): its bytes as they are written (`Answer::encoded`). One that stops
/// before its `End`, or with an error, fails the body, so a client never takes a cut answer for a whole one; a client
/// that goes mid-answer drops it, which stops the plan's search still running.
fn pieces(answer: crate::answer::Answer, node: &crate::node_state::NodeState) -> Body {
    // (counted until the body's last piece is read, not until its writer ends: the pieces still in the channel are what
    // a node stopping after the writer would cut short, so a node told to stop waits for them: `Drain::carried`)
    let busy = node.drain.carried();
    let bytes = futures::stream::unfold(Some((answer.encoded(), busy)), |state| async move {
        let (mut bytes, busy) = state?;
        match bytes.next().await {
            Some(Ok(piece)) => Some((Ok(piece), Some((bytes, busy)))),
            Some(Err(e)) => Some((Err(std::io::Error::other(format!("{e:#}"))), None)),
            None => None, // (its End: the count goes with the state here)
        }
    });
    Body::from_stream(bytes)
}

/// `GET /sql/pages/{id}?from=10000&rows=10000`: more rows of an answer the console was sent
/// (`pages.rs`), as `typed` has them; with `&format=csv|tsv|ndjson|parquet|xlsx`, every row of it as
/// a file to download (`render`), not run again; with `&format=agent&from=k`, an agent's cut answer from its `next`, k.
/// 410 once it is no longer kept (run it again).
async fn page(State(app): State<App>, Path(id): Path<String>, Query(q): Query<HashMap<String, String>>, who: Option<axum::Extension<crate::auth::Principal>>, headers: HeaderMap) -> Response {
    let who = signed_of(who); // (its asker's answer only, and its session: `pages::page`, `temp::of`)
    let (lake, scope) = (&app.lake, &who.scope);
    let num = |k: &str, or: usize| q.get(k).and_then(|v| v.parse().ok()).unwrap_or(or);
    let (from, rows, format) = (num("from", 0), num("rows", crate::answer::SHOWN).clamp(1, crate::answer::MOST), q.get("format").map(String::as_str).filter(|f| *f != "typed"));
    let got = match format {
        // (an agent's next page, from its `next`: within the budget, `next` again while rows are left; `answer::agent_page`)
        // (in the budget of the session it names, `agent_answer_bytes`, as its first page was)
        Some("agent") => {
            let session = match crate::statement::Session::of_headers(&app, &headers, &who.name) {
                Ok(s) => s,
                Err(e) => return E(e).into_response(),
            };
            let budget = crate::statement::in_session_now(session, crate::answer::agent_budget);
            crate::pages::page(lake, scope, &id, 0, usize::MAX).map(|b| crate::answer::agent_page(&b, from, &id, budget).map(bytes::Bytes::from))
        }
        Some(f) => crate::pages::page(lake, scope, &id, 0, usize::MAX).map(|b| crate::answer::render(&b, Some(f), &|rows| crate::pages::keep(lake, scope, rows))),
        None => crate::pages::page(lake, scope, &id, from, rows).map(|b| crate::answer::typed(&b, rows, &|rows| crate::pages::keep(lake, scope, rows)).map(bytes::Bytes::from)),
    };
    match got {
        Some(Ok(body)) => ([("content-type", crate::answer::content_type(format))], body).into_response(),
        Some(Err(e)) => E(e).into_response(),
        None => (StatusCode::GONE, "this answer's rows are no longer kept here: run it again").into_response(),
    }
}

#[derive(Deserialize)]
struct WatchParams {
    after: Option<u64>, // default: from now on (earlier: a replay, as far back as the log is kept)
    #[serde(default)]
    marks: bool, // after each batch of rows, a `{"_after": N}` line: resume with `?after=N`
    #[serde(default)]
    changes: bool, // the change feed (`change::feed`): old versions too, and what each row is
}

/// New rows of a table as NDJSON, pushed the moment they commit (a view's rows included); with
/// `?changes=true`, its changes: UPDATE's and DELETE's too, with the rows' system columns.
async fn watch(State(app): State<App>, Path(name): Path<String>, Query(p): Query<WatchParams>, who: Option<axum::Extension<crate::auth::Principal>>, headers: HeaderMap) -> Response {
    let who = who.map(|w| w.0); // (the sign-in's, which every route behind it has: none, nobody asks, and nothing is followed)
    let may = who.as_ref().map_or_else(|| Err(crate::codes::coded("42501", format!("permission denied: no one signed in to follow {name}"))), |w| crate::follow::may(w, &name));
    if let Err(e) = may {
        return (StatusCode::FORBIDDEN, crate::codes::said(&e)).into_response(); // (a user's: the whole rows)
    }
    // (before the stream starts, so a name that isn't there, a view, or a GROUP BY view's partial rows answers its code, not 200)
    if let Err(e) = crate::follow::watchable(&app.lake, &name).await {
        return E(e).into_response();
    }
    // (as `rights::follow_until` checks the caller again: one of the nodes' own, and its `Authorization`)
    let (operator, header) = (who.as_ref().is_some_and(|w| w.operator), headers.get("authorization").and_then(|v| v.to_str().ok()).map(String::from));
    let revoked = crate::follow::until(app.clone(), who, operator, header, &name);
    let after = p.after.unwrap_or_else(|| app.lake.visible());
    let kind = if p.changes { crate::follow::Kind::Changes } else { crate::follow::Kind::Rows };
    let marks = p.marks;
    let node = app.lake.node.clone(); // (its door closing ends the watch: `Drain::endless`)
    let lake = app.lake.clone();
    let took = Arc::new(std::sync::Mutex::new(crate::follow::Held::default())); // (the last step's lines, held for the watches still to take them)
    let rows = crate::follow::steps(app.lake.clone(), name.clone(), after, kind).then(move |step| {
        let (lake, name, took) = (lake.clone(), name.clone(), took.clone());
        async move {
            let crate::follow::Step { rows, from, to } = step?;
            // (written once for every watch at this step: `follow::Shared`; a table that moved a column in SQL's order)
            let write = {
                let (lake, name) = (lake.clone(), name.clone());
                move || async move { Ok::<_, anyhow::Error>(bytes::Bytes::from(ndjson(&sql_ordered(&lake, &name, rows).await?)?)) }
            };
            let (lines, held) = lake.state::<crate::follow::Watched>()?.0.once(&lake, &name, (from, to, kind), bytes::Bytes::len, write).await?;
            *took.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = held;
            Ok::<_, anyhow::Error>(match marks && !lines.is_empty() {
                true => bytes::Bytes::from([lines.as_ref(), format!("{{\"_after\":{to}}}\n").as_bytes()].concat()),
                false => lines,
            })
        }
    });
    let rows = futures::TryStreamExt::map_err(rows, |e| std::io::Error::other(e.to_string())).filter(|c| std::future::ready(!matches!(c, Ok(b) if b.is_empty())));
    Body::from_stream(node.drain.endless(rows.take_until(revoked))).into_response() // (never ends by itself: `Drain::endless`)
}

/// A table's rows (`tail`'s, the change feed's) with its columns in SQL's order (`TableMeta::sql_order`), the system
/// columns where they are; as they are for a table that never moved a column.
async fn sql_ordered(lake: &crate::statement::Lake, table: &str, batches: Vec<RecordBatch>) -> anyhow::Result<Vec<RecordBatch>> {
    let Some(meta) = lake.table_meta_if(table).await?.filter(|m| m.moved()) else { return Ok(batches) };
    batches.iter().map(|b| meta.in_sql_order(b)).collect()
}

fn ndjson(batches: &[RecordBatch]) -> anyhow::Result<Vec<u8>> { crate::answer::json_lines(batches) }

async fn tier_now(State(app): State<App>) -> Result<Json<Value>, E> {
    Ok(Json(j!({"rows_tiered": app.tier_all(0).await?})))
}

/// Any error becomes a response whose HTTP status follows its SQLSTATE: a client's bad request is a
/// 4xx, a transient condition 503, a real fault 500 (`codes::http`). The message is the body and
/// `x-pondra-sqlstate` the exact code (ADR-036 §4).
pub struct E(pub(crate) anyhow::Error);
impl<T: Into<anyhow::Error>> From<T> for E {
    fn from(e: T) -> Self { E(e.into()) }
}
impl E {
    /// The words its caller is told (`codes::told`), so the audit log says what the client was told.
    fn told(&self, scope: &crate::auth::Scope) -> String { crate::codes::told(&self.0, scope.shows_code()) }
}
impl std::fmt::Display for E {
    // (as told a client not shown code: `codes::said`)
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", crate::codes::said(&self.0)) }
}
impl IntoResponse for E {
    fn into_response(self) -> Response {
        error_response(None, &self.0)
    }
}

/// An error as a response: its words are the body, its SQLSTATE the `x-pondra-sqlstate` header, where it stood in the
/// statement `x-pondra-position` (`codes::at`), and its status the one its code stands for, unless the caller gives its
/// own (a database server answers its own errors this way too).
/// The words are told as to a caller not shown code (`codes::unquoted`), and the full ones ride along as `Told` for
/// `guard`, which knows who asked: an answer made away from a request is never told more than that.
pub fn error_response(status: Option<StatusCode>, e: &anyhow::Error) -> Response {
    let (mapped, code, full) = crate::codes::answer(e, true); // (Postgres's SQLSTATE, for any client: ADR-036 §4)
    let told = crate::codes::unquoted(&full);
    let status = status.unwrap_or_else(|| StatusCode::from_u16(mapped).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR));
    let mut r = (status, [("x-pondra-sqlstate", code)], told.clone()).into_response();
    if let Some(position) = crate::codes::at(e) {
        r.headers_mut().insert("x-pondra-position", position.into()); // (where in the statement it stood, E1)
    }
    if let Some(about) = crate::codes::about(e).and_then(|a| axum::http::HeaderValue::from_bytes(&serde_json::to_vec(a).ok()?).ok()) {
        r.headers_mut().insert(crate::codes::ABOUT, about); // (for the node that asked: its Postgres port says it in fields)
    }
    if full != told {
        r.extensions_mut().insert(Told(full));
    }
    r
}

/// An error's full words, kept on its response until `guard` knows whether its caller is shown them (`told_to`).
#[derive(Clone)]
struct Told(String);

/// `r` as its caller is told it: an error's full words to a caller shown code, the words without its quoted lines to
/// any other (`error_response`).
fn told_to(shows_code: bool, mut r: Response) -> Response {
    match (shows_code, r.extensions_mut().remove::<Told>()) {
        (true, Some(Told(full))) => {
            let (mut parts, _) = r.into_parts();
            parts.headers.remove(axum::http::header::CONTENT_LENGTH);
            Response::from_parts(parts, axum::body::Body::from(full))
        }
        _ => r,
    }
}

#[cfg(test)]
mod tests {
    async fn said(r: axum::response::Response) -> String { String::from_utf8(axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap() }

    /// An error that stood at a spot in its statement says where, beside its SQLSTATE (E1); one that didn't, nothing.
    #[test]
    fn an_error_response_says_where_it_stood() {
        let r = super::error_response(None, &crate::codes::At::on(crate::codes::coded("42601", "syntax error: x"), 15));
        assert_eq!(r.headers()["x-pondra-sqlstate"], "42601");
        assert_eq!(r.headers()["x-pondra-position"], "15");
        assert!(super::error_response(None, &anyhow::anyhow!("no table t")).headers().get("x-pondra-position").is_none());
    }

    /// A refusal tells the node that asked what it is about, beside its SQLSTATE (`codes::ABOUT`): read back as the same error
    /// (`write::post_as`), any letter in its names. One about nothing says nothing.
    #[test]
    fn a_refusal_crosses_nodes_with_what_it_is_about() {
        use crate::codes::{about, about_said, coded, About, ABOUT};
        let of = About::constraint("s.Bestellungen \u{fc}", "one\"u");
        let r = super::error_response(None, &of.clone().on(coded("23505", "duplicate key value")));
        assert_eq!(r.headers()["x-pondra-sqlstate"], "23505");
        let back = about_said(coded("23505", "the leader: duplicate key value"), r.headers().get(ABOUT).map(|v| v.as_bytes()));
        assert_eq!((crate::codes::of(&back), about(&back)), ("23505", Some(&of)));
        let r = super::error_response(None, &coded("42P01", "no table t"));
        assert!(r.headers().get(ABOUT).is_none() && about(&about_said(coded("42P01", "no table t"), None)).is_none());
    }

    /// An error's quoted lines (a procedure's traceback) are told only to a caller shown code, and cut for any other: the
    /// guard decides by the principal it signed in (`told_to`), and an answer made away from it is told as to no one.
    #[tokio::test]
    async fn an_errors_full_words_are_told_only_to_a_caller_shown_code() {
        let e = anyhow::anyhow!("ValueError: bad row\n  line 3: rate = 42");
        assert_eq!(said(super::error_response(None, &e)).await, "ValueError: bad row\n  line 3");
        assert_eq!(said(super::told_to(false, super::error_response(None, &e))).await, "ValueError: bad row\n  line 3");
        let full = super::told_to(true, super::error_response(None, &e));
        assert_eq!(full.headers()["x-pondra-sqlstate"], crate::codes::of(&e));
        assert_eq!(said(full).await, "ValueError: bad row\n  line 3: rate = 42");
        // (no quoted line: the same words either way, and nothing kept beside them)
        let plain = super::error_response(None, &anyhow::anyhow!("no table t"));
        assert!(plain.extensions().get::<super::Told>().is_none());
        assert_eq!(said(super::told_to(true, plain)).await, "no table t");
    }
}
