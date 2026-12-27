//! The Iceberg REST catalog's HTTP door over what `iceberg.rs` publishes and records: the routes,
//! their handlers and the answers they give. What a commit means and how the leader records it is
//! `iceberg.rs`'s, a lake module; this one is axum's, so it is a doors module.

use crate::iceberg::{instead, prepare, prepare_as, requirements, rollback, Commit, Published, CONFLICT, REFUSED};
use crate::statement::Lake;
use anyhow::{Context, Result};
use serde_json::{json, Value};

/// A refusal as this door answers it: `iceberg.rs`'s status and body, the body as an axum `Json`.
type Refusal = (axum::http::StatusCode, axum::Json<Value>);

fn door((code, body): crate::iceberg::Refusal) -> Refusal { (code, axum::Json(body)) }

fn refused(code: u16, kind: &str, message: String) -> Refusal { door(crate::iceberg::refused(code, kind, message)) }

fn bad(message: String) -> Refusal { door(crate::iceberg::bad(message)) }

/// `App::whole`'s error as a door's answer: a refusal by name (0A000: a backup's tables never change) a 400 with its words,
/// any other a 503 (the table can't be read now).
fn whole_refusal(e: anyhow::Error) -> Refusal {
    match crate::codes::of(&e) {
        "0A000" => bad(crate::codes::said(&e)),
        _ => refused(503, "ServiceUnavailableException", crate::codes::said(&e)),
    }
}

/// A table's current version as the door answers it: its entry as `App::whole` gives it, the version built from that
/// (`iceberg::loaded_of`), so a load and the commit that reads it see the same version.
async fn loaded(app: &crate::statement::App, lake: &std::sync::Arc<Lake>, name: &str) -> anyhow::Result<Value> {
    let meta = app.whole(lake, name).await?;
    crate::iceberg::loaded_of(lake, name, meta).await
}

fn conflict(message: String) -> Refusal { door(crate::iceberg::conflict(message)) }

// ---------------------------------------------------------------- the REST catalog

/// The Iceberg REST catalog's routes, which every node's port serves (`statement::Routes`, `rest`).
pub static ICEBERG_REST: crate::registry::BuiltIn = crate::registry::BuiltIn {
    name: "iceberg rest",
    requires: &[],
    register: |r| {
        r.section_mut::<crate::statement::Routes>().add("iceberg rest", rest);
        r.section_mut::<crate::lake_state::Registered>().add::<crate::iceberg_sign::Sealed>(); // (the sealed files' paths its signer read lately)
    },
};

/// The Iceberg REST catalog API over what Pondra publishes: engines attach a node by URL —
/// PyIceberg, DuckDB, Spark, Trino, Snowflake — instead of pointing at metadata files, and append
/// to its tables (`update`, ADR-028). Namespace `default` is this lake's `public` schema, and each
/// other schema is a namespace of its own; an attached lake `l` is namespace `l` (its `public`),
/// and `l.s` (`["l", "s"]`) for its others. Every table appears: one that publishes no Iceberg is served from its record
/// (`iceberg::derived`, step 14d-4), and takes no commit. Tokens work
/// as elsewhere (`Authorization: Bearer …`; a commit needs a writer's).
fn rest(_: &crate::statement::App) -> axum::Router<crate::statement::App> {
    use axum::routing::{get, post};
    let endpoints = ["GET /v1/{prefix}/namespaces", "POST /v1/{prefix}/namespaces", "GET /v1/{prefix}/namespaces/{namespace}", "HEAD /v1/{prefix}/namespaces/{namespace}", "DELETE /v1/{prefix}/namespaces/{namespace}", "POST /v1/{prefix}/namespaces/{namespace}/properties",
        "GET /v1/{prefix}/namespaces/{namespace}/tables", "POST /v1/{prefix}/namespaces/{namespace}/tables", "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}", "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}", "POST /v1/{prefix}/tables/rename", "POST /v1/{prefix}/transactions/commit", "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan", "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks", "POST /v1/{prefix}/namespaces/{namespace}/register"];
    axum::Router::new()
        .route("/v1/config", get(move || async move { axum::Json(json!({"defaults": {"scan-planning-mode": "server"}, "overrides": {}, "endpoints": endpoints})) }))
        .route("/v1/namespaces", get(namespaces).post(create_namespace))
        .route("/v1/namespaces/{ns}", get(namespace).head(namespace).delete(drop_namespace))
        .route("/v1/namespaces/{ns}/properties", post(namespace_properties))
        .route("/v1/namespaces/{ns}/tables", get(tables).post(create))
        .route("/v1/namespaces/{ns}/register", post(register))
        .route("/v1/namespaces/{ns}/tables/{table}", get(load).head(exists).post(update).delete(drop_table))
        .route("/v1/namespaces/{ns}/tables/{table}/plan", post(plan))
        .route("/v1/namespaces/{ns}/tables/{table}/tasks", post(tasks))
        .route("/v1/namespaces/{ns}/tables/{table}/sign", post(sign))
        .route("/v1/tables/rename", post(rename))
        .route("/v1/transactions/commit", post(transaction))
}

type Reply = Result<axum::Json<Value>, (axum::http::StatusCode, axum::Json<Value>)>;

/// A commit to a table with no Iceberg version published: refused naming how to publish it, when the table is there (the
/// catalog serves it from its record, `iceberg::derived`, and takes no commit to it); else no such table.
async fn unpublished(lake: &Lake, name: &str, shown: &str) -> Refusal {
    match lake.table_meta_if(name).await {
        Ok(Some(_)) => bad(format!("{shown} is served from its record and takes no commit through the Iceberg catalog until it publishes Iceberg: ALTER TABLE {shown} SET (publish = 'iceberg'), or write to it with Pondra's SQL")),
        _ => missing(&format!("table {shown}"), "NoSuchTableException"),
    }
}

/// Is there a table `name` (published or not)? Else no such table.
async fn there(lake: &Lake, name: &str, shown: &str) -> Result<(), Refusal> {
    match lake.table_meta_if(name).await {
        Ok(Some(_)) => Ok(()),
        _ => Err(missing(&format!("table {shown}"), "NoSuchTableException")),
    }
}

fn missing(what: &str, kind: &str) -> (axum::http::StatusCode, axum::Json<Value>) {
    (axum::http::StatusCode::NOT_FOUND, axum::Json(json!({"error": {"message": format!("no {what}"), "type": kind, "code": 404}})))
}

/// Every namespace: its parts, its lake, and the schema in it.
async fn spaces(app: &crate::statement::App) -> Vec<(Vec<String>, std::sync::Arc<Lake>, String)> {
    use crate::objects::schema_names as schemas;
    use crate::text::PUBLIC;
    let attached = app.lake.attached.read().unwrap().clone();
    let mut out = vec![];
    for (name, lake) in [(None, app.lake.clone())].into_iter().chain(attached.into_iter().map(|(n, l)| (Some(n), l))) {
        for s in schemas(&lake).await.unwrap_or_default() {
            let parts = match (&name, s == PUBLIC) {
                (None, true) => vec!["default".to_string()],
                (None, false) => vec![s.clone()],
                (Some(n), true) => vec![n.clone()],
                (Some(n), false) => vec![n.clone(), s.clone()],
            };
            out.push((parts, lake.clone(), s));
        }
    }
    out
}

/// A namespace from the URL (its parts joined by 0x1F, as the REST spec has it). An attached lake's
/// only under its own sign-in (`users::across`), and not for a user granted some tables: an engine
/// reads whole files, and only grants naming another database's tables count.
async fn space(app: &crate::statement::App, ns: &str, scope: &crate::auth::Scope) -> Result<(Vec<String>, std::sync::Arc<Lake>, String), (axum::http::StatusCode, axum::Json<Value>)> {
    let parts: Vec<&str> = ns.split('\u{1f}').collect();
    let found = spaces(app).await.into_iter().find(|(p, _, _)| *p == parts).ok_or_else(|| missing(&format!("namespace {}", parts.join(".")), "NoSuchNamespaceException"))?;
    if !std::sync::Arc::ptr_eq(&found.1, &app.lake) {
        crate::signin::across(&app.lake, &found.1, &found.0[0], scope).await.map_err(|e| refused(403, "ForbiddenException", crate::codes::said(&e)))?;
        if !scope.whole() {
            return Err(refused(403, "ForbiddenException", format!("permission denied: {} is another database: its tables are read through it (the database {})", found.0[0], found.0[0])));
        }
    }
    Ok(found)
}

/// The namespaces the caller may see: an attached lake's only as `space` would open them (under its own sign-in, and
/// not for a user granted some tables), as SQL's listings (`ddl::listed_for`, S27).
async fn namespaces(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>) -> axum::Json<Value> {
    let mut seen = vec![];
    for (parts, lake, _) in spaces(&app).await {
        if std::sync::Arc::ptr_eq(&lake, &app.lake) || (who.scope.whole() && crate::signin::across(&app.lake, &lake, &parts[0], &who.scope).await.is_ok()) {
            seen.push(parts);
        }
    }
    axum::Json(json!({"namespaces": seen}))
}

async fn namespace(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path(ns): axum::extract::Path<String>) -> Reply {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    let comment = comment_of(&lake, &schema).await.map_err(|e| refused(500, "ServiceFailureException", crate::codes::said(&e)))?;
    Ok(axum::Json(json!({"namespace": parts, "properties": props(comment)})))
}

/// A schema's comment, as COMMENT ON SCHEMA keeps it (`objects::comment_key`); none for public, which has none.
async fn comment_of(lake: &Lake, schema: &str) -> Result<Option<String>> {
    lake.cat.get::<String>(&crate::objects::comment_key("schema", schema)).await
}

/// A namespace's properties as the catalog answers them: its comment, when it has one.
fn props(comment: Option<String>) -> Value {
    match comment {
        Some(c) => json!({"comment": c}),
        None => json!({}),
    }
}

/// `COMMENT ON SCHEMA s IS 'text'` (`None`: `IS NULL`, which takes the comment off), the names quoted and the text's quotes doubled.
fn schema_comment(schema: &str, text: Option<&str>) -> String {
    let is = text.map_or("NULL".into(), crate::text::plain_lit);
    format!("COMMENT ON SCHEMA {} IS {is}", quoted(schema))
}

/// A namespace property the schemas keep: `comment` (its text), as `create_namespace` and `namespace_properties` take it.
fn comment_text(v: &Value) -> Result<String, Refusal> {
    v.as_str().map(String::from).ok_or_else(|| bad("the namespace property comment: its text".into()))
}

/// `POST /v1/namespaces`: `CREATE SCHEMA`, run as the caller (DDL: an admin's), in this lake: an
/// attached lake's schemas are made by its own nodes, as in SQL. Its properties are none but
/// `owner` (Spark's, the caller as in SQL) and `comment`, which is COMMENT ON SCHEMA; another is refused by name, since
/// a schema keeps none but a comment.
async fn create_namespace(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, body: bytes::Bytes) -> Reply {
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the namespace: {e}")))?;
    let parts: Vec<String> = asked["namespace"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect();
    if let Some(p) = asked["properties"].as_object().and_then(|p| p.keys().find(|k| !["owner", "comment"].contains(&k.as_str()))) {
        return Err(bad(format!("the namespace property {p}: Pondra's schemas keep none but a comment (COMMENT ON SCHEMA); GRANT … ON SCHEMA says who may use one")));
    }
    let comment = asked["properties"].get("comment").map(comment_text).transpose()?;
    if spaces(&app).await.iter().any(|(p, _, _)| *p == parts) {
        return Err(refused(409, "AlreadyExistsException", format!("namespace {} already exists", parts.join("."))));
    }
    let [s] = &parts[..] else {
        return Err(bad(format!("namespace {}: a schema of this database is one part; an attached database's schemas are made by its own nodes", parts.join("."))));
    };
    as_caller(&app, &who, &format!("CREATE SCHEMA {}", quoted(s)), Doing::Other).await?;
    if let Some(text) = &comment {
        as_caller(&app, &who, &schema_comment(s, Some(text.as_str())), Doing::Other).await?;
    }
    Ok(axum::Json(json!({"namespace": parts, "properties": props(comment)})))
}

/// `POST /v1/namespaces/{ns}/properties`: the namespace's properties updated and removed (the REST spec's body:
/// `removals` and `updates`). A schema keeps none but its comment (COMMENT ON SCHEMA, as `create_namespace` sets it), so
/// any other key is refused by name, as is one both removed and updated. Answers the keys `updated` and `removed`, and
/// `missing`: those removed that the namespace didn't have.
async fn namespace_properties(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path(ns): axum::extract::Path<String>, body: bytes::Bytes) -> Reply {
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the properties: {e}")))?;
    let removals: Vec<String> = asked["removals"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect();
    let updates = asked["updates"].as_object().cloned().unwrap_or_default();
    if let Some(k) = removals.iter().find(|k| updates.contains_key(*k)) {
        return Err(refused(422, "UnprocessableEntityException", format!("the namespace property {k} is both removed and updated")));
    }
    if let Some(k) = removals.iter().chain(updates.keys()).find(|k| k.as_str() != "comment") {
        return Err(bad(format!("the namespace property {k}: Pondra's schemas keep none but a comment (COMMENT ON SCHEMA); GRANT … ON SCHEMA says who may use one")));
    }
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    if !std::sync::Arc::ptr_eq(&lake, &app.lake) {
        return Err(bad(format!("namespace {} is {}'s, an attached database: its schemas are changed by its own nodes", parts.join("."), parts[0])));
    }
    let (mut updated, mut removed, mut missing) = (vec![], vec![], vec![]);
    if let Some(v) = updates.get("comment") {
        let text = comment_text(v)?;
        as_caller(&app, &who, &schema_comment(&schema, Some(&text)), Doing::Other).await?;
        updated.push("comment");
    }
    if removals.iter().any(|k| k == "comment") {
        match comment_of(&lake, &schema).await.map_err(|e| refused(500, "ServiceFailureException", crate::codes::said(&e)))? {
            Some(_) => {
                as_caller(&app, &who, &schema_comment(&schema, None), Doing::Other).await?;
                removed.push("comment");
            }
            None => missing.push("comment"),
        }
    }
    Ok(axum::Json(json!({"updated": updated, "removed": removed, "missing": missing})))
}

/// `DELETE /v1/namespaces/{ns}`: `DROP SCHEMA`, as the caller. One that holds anything is `409
/// NamespaceNotEmptyException`, as the REST specification has it (`as_caller`).
async fn drop_namespace(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path(ns): axum::extract::Path<String>) -> Result<axum::http::StatusCode, Refusal> {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    if !std::sync::Arc::ptr_eq(&lake, &app.lake) {
        return Err(bad(format!("namespace {} is {}'s, an attached database: its schemas are dropped by its own nodes", parts.join("."), parts[0])));
    }
    as_caller(&app, &who, &format!("DROP SCHEMA {}", quoted(&schema)), Doing::DropNamespace).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

fn quoted(n: &str) -> String {
    format!("\"{}\"", n.replace('"', "\"\""))
}

/// The tables with Iceberg metadata published, and those the catalog serves from their records (`iceberg::unserved` names
/// none of their columns or files: step 14d-4), of those the catalog's one listing gives the caller (`ddl::listed_for`, as
/// SQL's, MCP's and `/objects` list them; S27: a name it isn't granted isn't shown).
async fn tables(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path(ns): axum::extract::Path<String>) -> Reply {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    let published = lake.cat.scan::<Published>("i/", "i0").await.unwrap_or_default();
    let catalog = if std::sync::Arc::ptr_eq(&lake, &app.lake) { crate::objects::lake_name(&app.lake) } else { parts[0].clone() };
    let listed = crate::objects::listed_for(&app.lake, &who.scope).await.map_err(|e| refused(500, "ServiceFailureException", crate::codes::said(&e)))?;
    let shown: std::collections::HashSet<&str> = listed.iter().filter(|o| o.lake == catalog && o.schema == schema).map(|o| o.name.as_str()).collect();
    let served = crate::iceberg::served_in(&lake, &schema, &shown).await;
    let names: std::collections::BTreeSet<String> = published.iter().filter(|(_, p)| p.version > 0).map(|(k, _)| crate::text::split(&k[2..]))
        .filter(|(s, t)| *s == schema && shown.contains(t)).map(|(_, t)| t.to_string()).chain(served).collect();
    let ids: Vec<Value> = names.iter().map(|t| json!({"namespace": parts, "name": t})).collect();
    Ok(axum::Json(json!({"identifiers": ids})))
}

/// A table's name as SQL says it, from its namespace (`spaces`).
fn sql_name(app: &crate::statement::App, parts: &[String], lake: &std::sync::Arc<Lake>, schema: &str, table: &str) -> String {
    let q = quoted;
    match (std::sync::Arc::ptr_eq(lake, &app.lake), schema == crate::text::PUBLIC) {
        (true, true) => q(table),
        (true, false) => format!("{}.{}", q(schema), q(table)),
        (false, _) => format!("{}.{}.{}", q(&parts[0]), q(schema), q(table)),
    }
}

/// A statement for the catalog's table changes, run as the caller (DDL: an admin's). `drops_namespace`: the namespace DELETE route, whose
/// 2BP01 is a namespace that isn't empty.
async fn as_caller(app: &crate::statement::App, who: &crate::auth::Principal, sql: &str, doing: Doing) -> Result<(), Refusal> { as_job(app, who, sql, doing, None).await }

/// …as a job: a table it makes is the job's (`made_by`).
async fn as_job(app: &crate::statement::App, who: &crate::auth::Principal, sql: &str, doing: Doing, job: Option<String>) -> Result<(), Refusal> {
    let (shows, who) = (who.scope.shows_code(), crate::statement::Who::signed(who.clone(), who.role, false));
    let (req, how) = (crate::statement::Request { sql: sql.to_string(), ..Default::default() }, crate::statement::How { job: job.as_deref(), ..crate::statement::How::NONE });
    Box::pin(crate::statement::run_rows(app, req, how, who)).await.map(|_| ()).map_err(|e| exception(crate::codes::of(&e), crate::codes::told(&e, shows), doing))
}

/// What a door's statement is to the engine that asked: a table's commit (an `updateTable`, a transaction's), a
/// namespace's drop, or anything else (a namespace or table made, dropped or renamed), whose 409 an engine reads as
/// AlreadyExists or NamespaceNotEmpty.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Doing {
    Commit,
    DropNamespace,
    Other,
}

/// An error as the Iceberg REST catalog answers it: its exception by the error's SQLSTATE (`codes::kind`), the message as
/// said. Something still depending on it is a namespace that isn't empty when the namespace is what's dropped. On a
/// commit, a statement to try again (a serialization failure) is a 409, which an engine retries; one whose outcome isn't
/// known (an internal error, the leader cut off or silent, a timeout) a 500, CommitStateUnknownException: an engine
/// deletes the files it wrote on any other error, and a commit that was taken with its answer lost would name deleted
/// files. Elsewhere a 409 would say the name exists, so one to try again is a 503 and an internal error a 500 (11-14
/// audit L2).
fn exception(code: &str, words: String, doing: Doing) -> Refusal {
    use crate::codes::Kind;
    match (crate::codes::kind(code), code) {
        (Kind::Denied, _) => refused(403, "ForbiddenException", words),
        (Kind::Exists, _) => refused(409, "AlreadyExistsException", words),
        (_, "2BP01") if doing == Doing::DropNamespace => refused(409, "NamespaceNotEmptyException", words),
        (_, "3F000") => refused(404, "NoSuchNamespaceException", words),
        (_, "42P01") => refused(404, "NoSuchTableException", words),
        (Kind::Retry | Kind::Unavailable | Kind::Timeout, _) if doing != Doing::Commit => refused(503, "ServiceUnavailableException", words),
        (Kind::Internal, _) if doing != Doing::Commit => refused(500, "ServiceFailureException", words),
        (Kind::Retry, _) => refused(409, "CommitFailedException", words),
        (Kind::Internal | Kind::Unavailable | Kind::Timeout, _) => refused(500, "CommitStateUnknownException", words),
        _ => bad(words),
    }
}

/// A commit whose outcome wasn't known (500, CommitStateUnknownException) once the server has undone what it made of it: the
/// table its staged create made dropped and purged, or a replace's staged table gone. Nothing of it stays, so the engine
/// is answered the failure as known, a 409 it sends again, and keeps no file nothing names (11-14 audit L3).
fn undone(r: Refusal, what: &str) -> Refusal {
    let unknown = r.0.as_u16() == 500 && r.1 .0["error"]["type"] == "CommitStateUnknownException";
    match unknown {
        true => refused(409, "CommitFailedException", format!("{}; {what}, so nothing of the commit stays: send it again", r.1 .0["error"]["message"].as_str().unwrap_or_default())),
        false => r,
    }
}

/// `POST /v1/namespaces/{ns}/tables`: a table made through the catalog (ADR-029 §8), as `CREATE
/// TABLE` makes it: its schema's types as Pondra's (a required field NOT NULL, the identifier
/// fields its key), its partition spec as `partition_by` (one field: identity, or year, month,
/// day or hour), its write order as `cluster_by` (columns sorted ascending), published as Iceberg
/// (and anything else its `publish` property names). The metadata answered is its first
/// version's. What Pondra's tables can't be is refused by name.
async fn create(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path(ns): axum::extract::Path<String>, body: bytes::Bytes) -> Reply {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the table: {e}")))?;
    let table = asked["name"].as_str().filter(|n| !n.is_empty()).ok_or_else(|| bad("a table without its name".into()))?;
    let sql = create_sql(&sql_name(&app, &parts, &lake, &schema, table), &asked).map_err(|e| bad(crate::codes::said(&e)))?;
    let name = crate::text::join(&schema, table);
    if asked["stage-create"].as_bool().unwrap_or(false) {
        // (a table made with its first commit, Spark's CREATE TABLE … AS SELECT: nothing made yet, the table as it will be
        // answered, so the engine writes its files where the table's go; its commit makes it, `made`)
        if lake.table_meta_if(&name).await.ok().flatten().is_some() || loaded(&app, &lake, &name).await.is_ok() {
            return Err(refused(409, "AlreadyExistsException", format!("table {}.{table} exists", ns.replace('\u{1f}', "."))));
        }
        let folder = crate::statement::table_folder(&lake, &name).await.map_err(|e| bad(crate::codes::said(&e)))?; // (as CREATE TABLE picks it)
        crate::iceberg::staged_folder(&lake, &folder).map_err(|e| bad(crate::codes::said(&e)))?;
        let mut out = json!({"metadata": staged(&lake.full(&format!("data/{folder}")), &asked), "config": {}});
        signing(&mut out, &lake, &ns, table);
        return Ok(axum::Json(out));
    }
    as_caller(&app, &who, &sql, Doing::Other).await?;
    for _ in 0..600 {
        if let Ok(mut v) = loaded(&app, &lake, &name).await {
            signing(&mut v, &lake, &ns, table);
            return Ok(axum::Json(v)); // (its first version: published by the leader's next round)
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    Err(refused(500, "ServiceUnavailableException", format!("{name} was made, and isn't published yet: load it again")))
}

/// `POST /v1/namespaces/{ns}/register`: a table another engine wrote in the lake made Pondra's own, on its metadata file
/// (`metadata-location`, C2), as `CREATE TABLE t USING iceberg FROM '…'` makes it, run as the caller (one function:
/// `TableFormat::registered`): its columns that file's, every snapshot checked. The answer is its load. A name that is there is
/// AlreadyExists; `overwrite` (a table there registered anew) is refused by name, and a file outside the lake names ATTACH.
async fn register(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path(ns): axum::extract::Path<String>, body: bytes::Bytes) -> Reply {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the table: {e}")))?;
    let table = asked["name"].as_str().filter(|n| !n.is_empty()).ok_or_else(|| bad("a table without its name".into()))?;
    let at = asked["metadata-location"].as_str().filter(|m| !m.is_empty()).ok_or_else(|| bad(format!("{table}: register names its metadata-location")))?;
    if asked["overwrite"].as_bool().unwrap_or(false) {
        return Err(bad(format!("{table}: register with overwrite isn't taken: DROP TABLE it first, then register it")));
    }
    let name = crate::text::join(&schema, table);
    let sql = format!("CREATE TABLE {} USING iceberg FROM {}", sql_name(&app, &parts, &lake, &schema, table), crate::text::plain_lit(at));
    as_caller(&app, &who, &sql, Doing::Other).await?;
    let mut v = loaded(&app, &lake, &name).await.map_err(|e| refused(500, "ServiceUnavailableException", format!("{name} was registered, and isn't loaded: load it again ({})", crate::codes::said(&e))))?;
    signing(&mut v, &lake, &ns, table);
    Ok(axum::Json(v))
}

/// A staged create's table as the catalog answers it before it is made (`create`): the request's schema with the field ids
/// Pondra's table will give it (its columns 1…n in order, a list's elements `column::ELEMENTS` past their column's, a struct's fields
/// `column::field_id`: `iceberg::fields`), its partition
/// spec and write order on those ids, no snapshot. The engine writes its files with these ids, so they read as the table's.
fn staged(location: &str, asked: &Value) -> Value {
    let fields = asked["schema"]["fields"].as_array().cloned().unwrap_or_default();
    let ids: std::collections::HashMap<i64, i64> = fields.iter().enumerate().filter_map(|(i, f)| Some((f["id"].as_i64()?, i as i64 + 1))).collect();
    let id = |v: &Value| v.as_i64().and_then(|i| ids.get(&i)).copied().map_or(Value::Null, Value::from);
    let fields: Vec<Value> = fields.into_iter().enumerate().map(|(i, mut f)| {
        let own = i as i64 + 1;
        f["id"] = own.into();
        if f["type"]["type"] == "list" {
            f["type"]["element-id"] = (crate::column::ELEMENTS as i64 + own).into();
        }
        for (k, field) in f.get_mut("type").and_then(|t| t.get_mut("fields")).and_then(Value::as_array_mut).into_iter().flatten().enumerate() {
            field["id"] = crate::column::field_id(own as u32, k).into(); // (a struct's fields, by their places)
        }
        f
    }).collect();
    let deepest = |f: &Value| f["type"]["fields"].as_array().into_iter().flatten().filter_map(|f| f["id"].as_i64()).max().unwrap_or(0);
    let last = fields.iter().map(|f| f["type"]["element-id"].as_i64().unwrap_or(0).max(f["id"].as_i64().unwrap_or(0)).max(deepest(f))).max().unwrap_or(0);
    let keys: Vec<Value> = asked["schema"]["identifier-field-ids"].as_array().into_iter().flatten().map(id).collect();
    let spec: Vec<Value> = asked["partition-spec"]["fields"].as_array().into_iter().flatten().enumerate()
        .map(|(i, f)| json!({"source-id": id(&f["source-id"]), "field-id": 1000 + i as i64, "name": f["name"], "transform": f["transform"]})).collect();
    let order: Vec<Value> = asked["write-order"]["fields"].as_array().into_iter().flatten().map(|f| { let mut f = f.clone(); f["source-id"] = id(&f["source-id"]); f }).collect();
    let mut orders = vec![json!({"order-id": 0, "fields": []})];
    if !order.is_empty() {
        orders.push(json!({"order-id": 1, "fields": order}));
    }
    json!({
        "format-version": 2, "table-uuid": uuid::Uuid::new_v4().to_string(), "location": location,
        "last-sequence-number": 0, "last-updated-ms": crate::clock::wall_ms(), "last-column-id": last,
        "current-schema-id": 0, "schemas": [{"type": "struct", "schema-id": 0, "fields": fields, "identifier-field-ids": keys}],
        "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": spec}], "last-partition-id": 999 + spec.len() as i64,
        "default-sort-order-id": orders.len() - 1, "sort-orders": orders,
        "properties": if asked["properties"].is_object() { asked["properties"].clone() } else { json!({}) },
        "current-snapshot-id": -1, "refs": {}, "snapshots": [], "snapshot-log": [], "metadata-log": [],
    })
}

/// A staged create's commit (its requirement `assert-create`), as the table request it makes: the schema, partition spec
/// and write order it made current, and its properties.
fn staged_request(table: &str, asked: &Value) -> Value {
    let updates = asked["updates"].as_array().cloned().unwrap_or_default();
    let last = |action: &str, key: &str| updates.iter().rev().find(|u| u["action"] == action).map(|u| u[key].clone()).unwrap_or(Value::Null);
    let mut properties = serde_json::Map::new();
    for u in updates.iter().filter(|u| u["action"] == "set-properties") {
        properties.extend(u["updates"].as_object().cloned().unwrap_or_default());
    }
    json!({"name": table, "schema": last("add-schema", "schema"), "partition-spec": last("add-spec", "spec"), "write-order": last("add-sort-order", "sort-order"), "properties": properties})
}

/// The uuid a staged create's commit gives its table (`assign-uuid`: the one its staged answer had).
fn assigned(asked: &Value) -> Option<&str> { asked["updates"].as_array()?.iter().find(|u| u["action"] == "assign-uuid")?["uuid"].as_str() }

/// A staged create's commit (Spark's CREATE TABLE … AS SELECT, PyIceberg's `create_table_transaction`): the table made by
/// Pondra's CREATE TABLE from what the commit makes current, then the engine's files taken as an append's are (as they
/// were written, when they fit the table: no copy). If they can't be, the table is dropped again, so the statement
/// leaves nothing.
async fn made(app: &crate::statement::App, who: &crate::auth::Principal, target: &str, lake: &std::sync::Arc<Lake>, name: &str, table: &str, asked: &Value, retried: bool) -> Reply {
    // (made as the job its uuid names, so the table keeps the uuid the engine was given, or a new one: `iceberg::publish`)
    let job = format!("{}{}", crate::iceberg::MADE, assigned(asked).map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string));
    if !retried {
        let sql = create_sql(target, &staged_request(table, asked)).map_err(|e| bad(crate::codes::said(&e)))?;
        as_job(app, who, &sql, Doing::Commit, Some(job.clone())).await?;
    }
    let mut current = None;
    for _ in 0..600 {
        if let Ok(v) = loaded(app, lake, name).await {
            current = Some(v); // (its first version: published by the leader's next round)
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let current = current.ok_or_else(|| refused(500, "ServiceUnavailableException", format!("{name} was made, and isn't published yet: commit again")))?;
    let data: Vec<Value> = asked["updates"].as_array().into_iter().flatten().filter(|u| ["add-snapshot", "set-snapshot-ref"].contains(&u["action"].as_str().unwrap_or_default())).cloned().collect();
    if data.is_empty() {
        return Ok(axum::Json(current));
    }
    let taken = match prepare(lake, name, &current, &json!({"requirements": [], "updates": data}), who).await.map_err(door) {
        Ok(Some(c)) => commit(app, lake, vec![c]).await,
        Ok(None) => Ok(current),
        Err(e) => Err(e),
    };
    let mut taken = taken;
    if taken.is_err() && !retried {
        // (all or nothing, as a CREATE TABLE … AS SELECT: dropped as a statement drops the table it made, `write::made_drop`:
        // purged, and only while it is the one this job made. Named as the SQL names it, so a table of an attached lake too:
        // `statement::drop_made`)
        match crate::statement::drop_made(app, who, target, &job).await {
            Some(Ok(v)) if v["kept"] != true => taken = taken.map_err(|r| undone(r, &format!("{name} is dropped again"))),
            Some(Ok(_)) => {} // (another's by now, or it holds rows: the commit's own refusal stands)
            Some(Err(e)) => eprintln!("left {name} as it is: the drop after its staged create's commit was refused didn't answer: {e:#}"),
            None => {} // (not one DROP TABLE: nothing run)
        }
    }
    taken.map(axum::Json)
}

/// A replace through the catalog (Spark's REPLACE TABLE and CREATE OR REPLACE TABLE … AS SELECT): Iceberg's replace takes
/// main's ref away first.
fn replaces(asked: &Value) -> bool { asked["updates"].as_array().into_iter().flatten().any(|u| u["action"] == "remove-snapshot-ref" && u["ref-name"] == "main") }

/// What a replace makes current, as a table request (`create_sql`'s): the schema, partition spec and write order it names
/// (one it adds, or one the table has), the table's properties with its changes, and the formats the table publishes.
fn replacement(table: &str, asked: &Value, meta: &Value, publish: &str) -> Value {
    let updates = asked["updates"].as_array().cloned().unwrap_or_default();
    // (the one `set` names by `key`, -1 the last `add` added; none set, the table's `current`)
    let pick = |set: &str, key: &str, add: &str, item: &str, item_key: &str, list: &str, current: &str| -> Value {
        let id = updates.iter().rev().find(|u| u["action"] == set).map_or_else(|| meta[current].clone(), |u| u[key].clone());
        let added: Vec<&Value> = updates.iter().filter(|u| u["action"] == add).map(|u| &u[item]).collect();
        if id == -1 {
            return added.last().map_or(Value::Null, |v| (*v).clone());
        }
        added.into_iter().chain(meta[list].as_array().into_iter().flatten()).find(|x| x[item_key] == id).cloned().unwrap_or(Value::Null)
    };
    let mut properties = meta["properties"].as_object().cloned().unwrap_or_default();
    for u in &updates {
        match u["action"].as_str().unwrap_or_default() {
            "set-properties" => properties.extend(u["updates"].as_object().cloned().unwrap_or_default()),
            "remove-properties" => u["removals"].as_array().into_iter().flatten().filter_map(Value::as_str).for_each(|k| drop(properties.remove(k))),
            _ => {}
        }
    }
    properties.insert("publish".into(), publish.into());
    json!({
        "name": table,
        "schema": pick("set-current-schema", "schema-id", "add-schema", "schema", "schema-id", "schemas", "current-schema-id"),
        "partition-spec": pick("set-default-spec", "spec-id", "add-spec", "spec", "spec-id", "partition-specs", "default-spec-id"),
        "write-order": pick("set-default-sort-order", "sort-order-id", "add-sort-order", "sort-order", "order-id", "sort-orders", "default-sort-order-id"),
        "properties": properties,
    })
}

/// Are a schema's field ids those Pondra gives a new table's columns (1…n in order, a list's elements `column::ELEMENTS` past their column's, a
/// struct's fields `column::field_id`)? Then the
/// engine's files can be the table's as written; otherwise they're copied by name (`prepare_as`), since a file's columns are
/// matched by field id first.
fn aligned(schema: &Value) -> bool {
    let fields = schema["fields"].as_array().cloned().unwrap_or_default();
    let own = |f: &Value, k: usize, i: usize| f["id"] == crate::column::field_id(i as u32 + 1, k) as i64;
    fields.iter().enumerate().all(|(i, f)| f["id"] == i as i64 + 1 && (f["type"]["type"] != "list" || f["type"]["element-id"] == crate::column::ELEMENTS as i64 + i as i64 + 1)
        && f["type"]["fields"].as_array().into_iter().flatten().enumerate().all(|(k, f)| own(f, k, i)))
}

/// A replace through the catalog, as Pondra's CREATE OR REPLACE TABLE of what it makes current: the new table filled with the
/// engine's files (its snapshot's own) before it takes the table's place in one commit (`replace::replacing_with`), the old
/// one set aside as a drop does, so UNDROP brings it back. The table keeps its uuid. Of the commit's requirements only the
/// uuid is checked: a replace sets everything else anew.
#[allow(clippy::too_many_arguments)] // (the table as the door knows it, and the commit)
async fn replaced(app: &crate::statement::App, who: &crate::auth::Principal, target: &str, lake: &std::sync::Arc<Lake>, name: &str, table: &str, current: &Value, asked: &Value) -> Reply {
    let meta = &current["metadata"];
    let uuid: Vec<Value> = asked["requirements"].as_array().into_iter().flatten().filter(|r| r["type"] == "assert-table-uuid").cloned().collect();
    requirements(name, meta, &json!({"requirements": uuid})).map_err(door)?;
    let publish = crate::iceberg::publishes(lake, name).await;
    let request = replacement(table, asked, meta, &publish);
    let sql = create_sql(target, &request).map_err(|e| bad(crate::codes::said(&e)))?.replacen("CREATE TABLE", "CREATE OR REPLACE TABLE", 1);
    let data: Vec<Value> = asked["updates"].as_array().into_iter().flatten().filter(|u| ["add-snapshot", "set-snapshot-ref"].contains(&u["action"].as_str().unwrap_or_default())).cloned().collect();
    let snapshot = data.iter().find(|u| u["action"] == "add-snapshot").map(|u| u["snapshot"].clone());
    let job = format!("iceberg-replace:{name}:{}", snapshot.as_ref().map_or_else(|| uuid::Uuid::new_v4().to_string(), |s| s["snapshot-id"].to_string()));
    let (as_written, schema_id) = (aligned(&request["schema"]), snapshot.map_or(Value::Null, |s| s["schema-id"].clone()));
    let said = std::sync::Arc::new(std::sync::Mutex::new(None::<(Refusal, String)>)); // (the fill's commit's refusal, if it was refused, and its staged table)
    let (app_, lake_, said_, who_, name_) = (app.clone(), lake.clone(), said.clone(), who.clone(), name.to_string());
    let fill = move |staged: String| -> futures::future::BoxFuture<'static, Option<anyhow::Result<Value>>> {
        Box::pin(async move {
            if data.is_empty() {
                return None; // (REPLACE TABLE without rows)
            }
            let current = json!({"metadata": {"current-schema-id": schema_id}}); // (the staged table's: the schema the replace made current)
            let taken = match prepare_as(&lake_, &staged, &current, &json!({"requirements": [], "updates": data}), as_written, &who_).await.map_err(door) {
                Ok(Some(c)) => commit(&app_, &lake_, vec![c]).await,
                // (the snapshot's files are in already, and not in this staged table, just made: an earlier try's, let go since.
                // It would take the old table's place empty)
                Ok(None) if lake_.table_meta_if(&staged).await.ok().flatten().is_none_or(|m| m.files.is_empty() && m.sealed.is_none()) => {
                    Err(refused(409, "CommitFailedException", format!("{name_}: this snapshot's files went into a table that was let go: replace it with a new snapshot")))
                }
                Ok(None) => Ok(Value::Null),
                Err(e) => Err(e),
            };
            Some(taken.map_err(|r| {
                let words = r.1 .0["error"]["message"].as_str().unwrap_or("the engine's files").to_string();
                *said_.lock().unwrap() = Some((r, staged)); // (answered as the commit refused it: its status, not the replace's)
                anyhow::anyhow!("{words}")
            }))
        })
    };
    // (Pondra's CREATE OR REPLACE TABLE, its rights asked first as SQL asks a statement's, its steps run as the caller's:
    // `statement::replace_filled`. A request that comes to no CREATE TABLE is refused before anything is asked)
    let Some(replaced) = crate::statement::replace_filled(app, who, &sql, lake, name, &job, fill).await else {
        return Err(bad(format!("{sql}: not a CREATE OR REPLACE TABLE")));
    };
    if let Err(e) = replaced {
        let filled = said.lock().unwrap().take();
        return Err(match filled {
            // (the replace undone once its staged table is gone: the outcome is known)
            Some((r, staged)) => match lake.table_meta_if(&staged).await {
                Ok(None) => undone(r, &format!("{name} is as it was")),
                _ => r,
            },
            None => exception(crate::codes::of(&e), crate::codes::said(&e), Doing::Commit),
        });
    }
    published(app, lake, name, current, true).await
}

/// An Iceberg field's type as Pondra's SQL says it.
fn sql_type(t: &Value) -> Result<String> {
    use anyhow::bail;
    let prim = |t: &str| -> Result<String> {
        Ok(match t {
            "boolean" => "BOOLEAN".into(),
            "int" => "INT".into(),
            "long" => "BIGINT".into(),
            "float" => "REAL".into(),
            "double" => "DOUBLE".into(),
            "date" => "DATE".into(),
            "timestamp" => "TIMESTAMP".into(),
            "timestamptz" => "TIMESTAMPTZ".into(),
            "string" => "VARCHAR".into(),
            "binary" => "BYTEA".into(),
            t if t.starts_with("decimal(") => t.to_uppercase(),
            t => bail!("an Iceberg {t} column: not one Pondra has (boolean, int, long, float, double, date, timestamp, timestamptz, string, binary, decimal, and lists of them)"),
        })
    };
    match t {
        Value::String(t) => prim(t),
        t if t["type"] == "list" && t["element"].is_string() => Ok(format!("{}[]", prim(t["element"].as_str().unwrap_or_default())?)),
        t => bail!("an Iceberg {} column: not one Pondra has (lists of plain values are)", t["type"]),
    }
}

/// A catalog's table request as `CREATE TABLE` (`create`).
fn create_sql(name: &str, asked: &Value) -> Result<String> {
    use anyhow::bail;
    let fields = asked["schema"]["fields"].as_array().context("a table without its schema's fields")?;
    let by_id = |id: &Value| fields.iter().find(|f| f["id"] == *id).and_then(|f| f["name"].as_str()).with_context(|| format!("no field {id} in the schema"));
    let mut columns = vec![];
    for f in fields {
        let n = f["name"].as_str().context("a field without its name")?;
        columns.push(format!("{} {}{}", quoted(n), sql_type(&f["type"])?, if f["required"].as_bool().unwrap_or(false) { " NOT NULL" } else { "" }));
    }
    let keys: Vec<String> = asked["schema"]["identifier-field-ids"].as_array().into_iter().flatten().map(|id| by_id(id).map(quoted)).collect::<Result<_>>()?;
    if !keys.is_empty() {
        columns.push(format!("PRIMARY KEY ({})", keys.join(", ")));
    }
    let mut options = vec![];
    let publish = asked["properties"]["publish"].as_str().unwrap_or("iceberg");
    anyhow::ensure!(publish.split(',').any(|f| f.trim() == "iceberg"), "publish = '{publish}': a table made through the Iceberg catalog publishes Iceberg");
    options.push(format!("publish = {}", crate::text::plain_lit(publish)));
    let spec = asked["partition-spec"]["fields"].as_array().cloned().unwrap_or_default();
    match spec.as_slice() {
        [] => {}
        [f] => {
            let col = crate::text::listed(by_id(&f["source-id"])?); // (as an option's list writes a name: `text::names`)
            let by = match f["transform"].as_str().unwrap_or("identity") {
                "identity" => col,
                t @ ("year" | "month" | "day" | "hour") => format!("{t}({col})"),
                t => bail!("a partition by {t}: Pondra's tables partition by a column, or the year, month, day or hour of one"),
            };
            options.push(format!("partition_by = {}", crate::text::plain_lit(&by)));
        }
        _ => bail!("a partition spec of {} fields: Pondra's tables partition by one", spec.len()),
    }
    let order = asked["write-order"]["fields"].as_array().cloned().unwrap_or_default();
    if !order.is_empty() {
        let mut cols = vec![];
        for f in &order {
            anyhow::ensure!(f["transform"].as_str().unwrap_or("identity") == "identity" && f["direction"].as_str().unwrap_or("asc") == "asc", "a write order by {} {}: Pondra's tables sort by columns, ascending (cluster_by)", f["transform"], f["direction"]);
            cols.push(by_id(&f["source-id"])?.to_string());
        }
        options.push(format!("cluster_by = {}", crate::text::plain_lit(&crate::text::list_of(&cols))));
    }
    // (Pondra's own format, published as Iceberg, whatever the schema's default: the engine asks the catalog for an Iceberg
    // table, which a Pondra table published so is, its key too; an own table takes neither key nor publish, audit 12-13 M3)
    Ok(format!("CREATE TABLE {name} ({}) USING pondra WITH ({})", columns.join(", "), options.join(", ")))
}

/// The door's commit as a test asks it (`update`).
#[cfg(test)]
pub(crate) async fn update_as(app: &crate::statement::App, who: &crate::auth::Principal, ns: &str, table: &str, asked: &Value) -> Reply {
    update(axum::extract::State(app.clone()), axum::Extension(who.clone()), axum::extract::Path((ns.to_string(), table.to_string())), bytes::Bytes::from(asked.to_string())).await
}

/// The door's transaction as a test asks it (`transaction`).
#[cfg(test)]
pub(crate) async fn transaction_as(app: &crate::statement::App, who: &crate::auth::Principal, asked: &Value) -> Result<axum::http::StatusCode, Refusal> {
    transaction(axum::extract::State(app.clone()), axum::Extension(who.clone()), bytes::Bytes::from(asked.to_string())).await
}

/// The door's create as a test asks it (`create`).
#[cfg(test)]
pub(crate) async fn create_as(app: &crate::statement::App, who: &crate::auth::Principal, ns: &str, asked: &Value) -> Reply {
    create(axum::extract::State(app.clone()), axum::Extension(who.clone()), axum::extract::Path(ns.to_string()), bytes::Bytes::from(asked.to_string())).await
}

/// A commit's table properties (`set-properties`, `remove-properties`: Spark's `ALTER TABLE … SET
/// TBLPROPERTIES`, say) as the statements that keep them: a `comment` is the table's comment (COMMENT ON TABLE, taken
/// off by a removal), and the other keys go into one `ALTER TABLE … SET TBLPROPERTIES` that keeps them for other engines,
/// '' taking one out. The ones Pondra writes itself (its name mapping) are its own.
fn properties_sql(name: &str, updates: &[Value]) -> Vec<String> {
    let own = |k: &str| crate::iceberg::pondras_property(k) || k == "schema.name-mapping.default"; // (its name mapping is Pondra's too here: it writes one)
    let q = crate::text::plain_lit;
    let (mut set, mut out) = (vec![], vec![]);
    for u in updates {
        match u["action"].as_str().unwrap_or_default() {
            "set-properties" => {
                for (k, v) in u["updates"].as_object().into_iter().flatten() {
                    match k.as_str() {
                        "comment" => out.push(format!("COMMENT ON TABLE {name} IS {}", q(v.as_str().unwrap_or_default()))),
                        k if !own(k) => set.push(format!("{} = {}", q(k), q(v.as_str().unwrap_or_default()))),
                        _ => {}
                    }
                }
            }
            "remove-properties" => {
                for k in u["removals"].as_array().into_iter().flatten().filter_map(Value::as_str) {
                    match k {
                        "comment" => out.push(format!("COMMENT ON TABLE {name} IS NULL")),
                        k if !own(k) => set.push(format!("{} = ''", q(k))),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    if !set.is_empty() {
        out.push(format!("ALTER TABLE {name} SET TBLPROPERTIES ({})", set.join(", ")));
    }
    out
}

/// A commit's sort order made the default (`set-default-sort-order`: -1 the one it adds, else an id the table has) as the
/// `ALTER TABLE … SET (cluster_by = …)` that keeps it, the write order `create_sql` maps: its fields' columns by name, in
/// the table's current schema, each identity and ascending (else refused in `create_sql`'s words). An order with no fields
/// is `cluster_by = ''`. None: no order made default.
fn order_sql(name: &str, meta: &Value, updates: &[Value]) -> Result<Option<String>> {
    use anyhow::bail;
    let Some(id) = updates.iter().rev().find(|u| u["action"] == "set-default-sort-order").map(|u| u["sort-order-id"].clone()) else {
        return Ok(None);
    };
    let added: Vec<&Value> = updates.iter().filter(|u| u["action"] == "add-sort-order").map(|u| &u["sort-order"]).collect();
    let order = match id.as_i64() {
        Some(-1) => added.last().cloned().cloned(),
        _ => added.into_iter().chain(meta["sort-orders"].as_array().into_iter().flatten()).find(|o| o["order-id"] == id).cloned(),
    };
    let Some(order) = order else {
        bail!("a sort order {id} the table doesn't have");
    };
    let current = meta["schemas"].as_array().into_iter().flatten().find(|s| s["schema-id"] == meta["current-schema-id"]).context("the table's current schema")?;
    let mut cols = vec![];
    for f in order["fields"].as_array().into_iter().flatten() {
        anyhow::ensure!(f["transform"].as_str().unwrap_or("identity") == "identity" && f["direction"].as_str().unwrap_or("asc") == "asc", "a write order by {} {}: Pondra's tables sort by columns, ascending (cluster_by)", f["transform"], f["direction"]);
        let col = current["fields"].as_array().into_iter().flatten().find(|c| c["id"] == f["source-id"]).and_then(|c| c["name"].as_str()).with_context(|| format!("no field {} in the schema", f["source-id"]))?;
        cols.push(col.to_string());
    }
    Ok(Some(format!("ALTER TABLE {name} SET (cluster_by = {})", crate::text::plain_lit(&crate::text::list_of(&cols)))))
}

/// A commit that changes the schema (`add-schema` and `set-current-schema`, no snapshot: PyIceberg's
/// `update_schema`, Spark's `ALTER TABLE`) as the `ALTER TABLE` statements it comes to (ADR-029
/// §8), by field id against the current schema: a field gone is dropped, one renamed renamed, one
/// of a wider type widened, a new one (optional, at the end) added. What Pondra's tables can't
/// take (a new required column, a key changed, columns reordered, a type narrowed) is refused by
/// name before anything is changed.
fn schema_sql(name: &str, meta: &Value, asked: &Value) -> Result<Vec<String>> {
    use anyhow::ensure;
    let updates = asked["updates"].as_array().context("a commit without its updates")?;
    let mut new = None;
    for u in updates {
        match u["action"].as_str().unwrap_or_default() {
            "add-schema" if new.is_none() => new = Some(&u["schema"]),
            "set-current-schema" => {}
            "set-properties" | "remove-properties" => {} // (`properties_sql`)
            "add-sort-order" | "set-default-sort-order" => {} // (`order_sql`)
            a => anyhow::bail!("{a} with a schema change: a commit changes the schema alone"),
        }
    }
    let new = new.context("a schema change without its schema")?;
    let id = meta["current-schema-id"].clone();
    let old = meta["schemas"].as_array().into_iter().flatten().find(|s| s["schema-id"] == id).context("the table's current schema")?;
    let by_id = |s: &Value| s["fields"].as_array().into_iter().flatten().map(|f| (f["id"].as_i64().unwrap_or(-1), f.clone())).collect::<Vec<_>>();
    let (was, now) = (by_id(old), by_id(new));
    let keys = |s: &Value| s["identifier-field-ids"].as_array().cloned().unwrap_or_default();
    ensure!(keys(old) == keys(new), "a key changed: a Pondra table keeps its key");
    let kept: Vec<i64> = now.iter().map(|(i, _)| *i).filter(|i| was.iter().any(|(w, _)| w == i)).collect();
    let before: Vec<i64> = was.iter().map(|(i, _)| *i).filter(|i| kept.contains(i)).collect();
    let last_old = now.iter().rposition(|(i, _)| kept.contains(i)).map_or(0, |p| p + 1);
    ensure!(kept == before && now[last_old..].iter().all(|(i, _)| !kept.contains(i)), "columns reordered: a Pondra table's columns keep their order, and a new one goes last");
    let q = |n: &Value| quoted(n.as_str().unwrap_or_default());
    let mut out = vec![];
    for (i, f) in &was {
        if !now.iter().any(|(n, _)| n == i) {
            out.push(format!("ALTER TABLE {name} DROP COLUMN {}", q(&f["name"])));
        }
    }
    for (i, f) in &now {
        match was.iter().find(|(w, _)| w == i).map(|(_, w)| w) {
            Some(w) => {
                ensure!(w["required"] == f["required"], "{}: required or optional, a column stays as it was", f["name"]);
                if w["name"] != f["name"] {
                    out.push(format!("ALTER TABLE {name} RENAME COLUMN {} TO {}", q(&w["name"]), q(&f["name"])));
                }
                if w["type"] != f["type"] {
                    out.push(format!("ALTER TABLE {name} ALTER COLUMN {} TYPE {}", q(&f["name"]), sql_type(&f["type"])?));
                }
            }
            None => {
                ensure!(!f["required"].as_bool().unwrap_or(false), "{}: a column added can't be required (NOT NULL): the rows already there have no value for it", f["name"]);
                out.push(format!("ALTER TABLE {name} ADD COLUMN {} {}", q(&f["name"]), sql_type(&f["type"])?));
            }
        }
    }
    Ok(out)
}

/// `DELETE /v1/namespaces/{ns}/tables/{table}`: `DROP TABLE`. An own table's files go with its drop; a registered table's stay, its
/// folder handed back, unless `purgeRequested` (`DROP TABLE … PURGE`).
pub(crate) async fn drop_table(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>, axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>) -> Result<axum::http::StatusCode, Refusal> {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    there(&lake, &crate::text::join(&schema, &table), &format!("{}.{table}", parts.join("."))).await?;
    let purge = if q.get("purgeRequested").is_some_and(|v| v == "true") { " PURGE" } else { "" };
    as_caller(&app, &who, &format!("DROP TABLE {}{purge}", sql_name(&app, &parts, &lake, &schema, &table)), Doing::Other).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

/// `POST /v1/tables/rename`: `ALTER TABLE … RENAME TO`, within its lake and schema.
async fn rename(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, body: bytes::Bytes) -> Result<axum::http::StatusCode, Refusal> {
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the rename: {e}")))?;
    let ns = |v: &Value| v["namespace"].as_array().into_iter().flatten().filter_map(Value::as_str).collect::<Vec<_>>().join("\u{1f}");
    let (from, to) = (&asked["source"], &asked["destination"]);
    let (parts, lake, schema) = space(&app, &ns(from), &who.scope).await?;
    let (name, new) = (from["name"].as_str().unwrap_or_default(), to["name"].as_str().unwrap_or_default());
    if ns(from) != ns(to) {
        return Err(bad(format!("{name} to another namespace: a Pondra table is renamed within its schema")));
    }
    there(&lake, &crate::text::join(&schema, name), &format!("{}.{name}", parts.join("."))).await?;
    let sql = format!("ALTER TABLE {} RENAME TO {}", sql_name(&app, &parts, &lake, &schema, name), quoted(new));
    as_caller(&app, &who, &sql, Doing::Other).await?;
    Ok(axum::http::StatusCode::NO_CONTENT)
}

/// A table: its current metadata file, and what it says, its snapshots reaching back to those a writer that lost a race
/// may have started from (`iceberg::served`); a table served from its record, its versions before the current one too
/// unless the client asks for its current one alone (`snapshots=refs`: a client's `snapshot-loading-mode`).
async fn load(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>, axum::extract::Query(q): axum::extract::Query<std::collections::HashMap<String, String>>) -> Reply {
    // (no such table, when its namespace isn't one either: an engine then reads `t.files` as the
    // metadata table `files` of `t`, as Spark does)
    let no_table = || missing(&format!("table {}.{table}", ns.replace('\u{1f}', ".")), "NoSuchTableException");
    let (_, lake, schema) = space(&app, &ns, &who.scope).await.map_err(|_| no_table())?;
    may_read(&who, &crate::text::join(&schema, &table))?;
    let history = q.get("snapshots").is_none_or(|s| s != "refs");
    let name = crate::text::join(&schema, &table);
    // (the table's entry, its changed rows out of its files first: `App::whole`; none is no such table)
    let meta = app.whole(&lake, &name).await.map_err(whole_refusal)?.ok_or_else(|| no_table())?;
    let served = crate::iceberg::served(&lake, &name, &meta, app.retain_ms, history).await;
    // (a table it doesn't serve from its record, refused saying why: `iceberg::unserved`)
    let mut out = served.map_err(|e| e.downcast_ref::<crate::iceberg::Unserved>().map_or_else(no_table, |u| bad(u.0.clone())))?;
    // (an own table's files aren't signed for yet: its engines read them with their own keys until the signer reads its
    // snapshots' files, I9 piece 10's fold-in 4)
    if crate::iceberg_own::own(&lake, &crate::text::join(&schema, &table)).await.is_none() {
        signing(&mut out, &lake, &ns, &table);
    }
    Ok(axum::Json(out))
}

/// A table's load answer with what its engine signs its requests to the lake's bucket through (`iceberg_sign::config`):
/// for a lake in a bucket, the table's `…/sign` route, so the engine holds none of the bucket's keys.
fn signing(out: &mut Value, lake: &Lake, ns: &str, table: &str) {
    let signs = crate::iceberg_sign::config(lake, ns, table);
    if let (false, Some(answer)) = (signs.is_empty(), out.as_object_mut()) {
        if let Some(config) = answer.entry("config").or_insert_with(|| json!({})).as_object_mut() {
            config.extend(signs);
        }
    }
}

/// `POST …/tables/{table}/sign`: a request an engine would make of the table's objects in the lake's bucket, signed with
/// the lake's credentials once the caller may make it (`iceberg_sign::sign`): the remote signing a load answer turns on
/// (`signing`). A table a staged create hasn't made yet is signed for too: its engine writes its files first.
async fn sign(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>, body: bytes::Bytes) -> Reply {
    let (_, lake, schema) = space(&app, &ns, &who.scope).await?;
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the request to sign: {e}")))?;
    let signed = crate::iceberg_sign::sign(&lake, &crate::text::join(&schema, &table), &asked, &who).await;
    Ok(axum::Json(signed.map_err(|e| exception(crate::codes::of(&e), crate::codes::said(&e), Doing::Other))?))
}

/// `HEAD …/tables/{table}`: is there such a table, one the catalog serves? It writes nothing, as a load of a table served
/// from its record does (its version's objects: `iceberg::derived`).
async fn exists(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>) -> Result<axum::http::StatusCode, Refusal> {
    let no_table = || missing(&format!("table {}.{table}", ns.replace('\u{1f}', ".")), "NoSuchTableException");
    let (_, lake, schema) = space(&app, &ns, &who.scope).await.map_err(|_| no_table())?;
    let name = crate::text::join(&schema, &table);
    may_read(&who, &name)?;
    let served = crate::iceberg::is_published(&lake, &name).await.unwrap_or(false) || lake.table_meta_if(&name).await.ok().flatten().is_some_and(|m| crate::iceberg::unserved(&m).is_none() || crate::iceberg_own::is_own(&m));
    served.then_some(axum::http::StatusCode::NO_CONTENT).ok_or_else(no_table)
}

/// May `who` read table `name` through this door? A user's right to all of it, as a follow's (`follow::may`): an
/// engine reads the whole files (one it doesn't know of is no such table, `Scope::knows`).
fn may_read(who: &crate::auth::Principal, name: &str) -> Result<(), Refusal> {
    crate::follow::may(who, name).map_err(|e| exception(crate::codes::of(&e), crate::codes::said(&e), Doing::Other))
}

/// `POST …/tables/{table}/plan`: a scan's files, from the catalog (`iceberg::plan`). /v1/config asks clients to plan on the
/// server (`scan-planning-mode`), so one that can reads no manifest; a client's own setting turns it off.
async fn plan(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>, headers: axum::http::HeaderMap, body: bytes::Bytes) -> Reply {
    let (lake, name) = scanned(&app, &who, &ns, &table).await?;
    let asked: Value = match body.is_empty() {
        true => json!({}),
        false => serde_json::from_slice(&body).map_err(|e| bad(format!("the scan: {e}")))?,
    };
    // (a scan of the current version names no snapshot: its entry, whole, is the one it plans from: `App::whole`; a table
    // that isn't there is planned as before, from its name)
    let whole = match asked["snapshot-id"].is_null() {
        true => app.whole(&lake, &name).await.map_err(whole_refusal)?,
        false => None,
    };
    Ok(axum::Json(taken_by(&headers, crate::iceberg::plan(&lake, &name, &asked, whole).await.map_err(door)?)))
}

/// `POST …/tables/{table}/tasks`: a page of a big plan, by the token its answer gave (`iceberg::fetched`).
async fn tasks(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>, headers: axum::http::HeaderMap, body: bytes::Bytes) -> Reply {
    let (lake, name) = scanned(&app, &who, &ns, &table).await?;
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the fetch: {e}")))?;
    let token = asked["plan-task"].as_str().ok_or_else(|| bad("a fetch of scan tasks names its plan-task".into()))?;
    Ok(axum::Json(taken_by(&headers, crate::iceberg::fetched(&lake, &name, token).await.map_err(door)?)))
}

/// A plan as the client that asks reads it. PyIceberg (0.12) refuses the whole plan for a partition value that is null, and
/// takes a file with no partition named at all; it reads the value of no column that the file holds, as each of ours does. So
/// such a file is named to it without one.
fn taken_by(headers: &axum::http::HeaderMap, mut plan: Value) -> Value {
    if !headers.get("user-agent").is_some_and(|a| a.as_bytes().starts_with(b"PyIceberg/")) {
        return plan;
    }
    let unread = |file: &mut Value| {
        if file["partition"].as_array().is_some_and(|p| p.contains(&Value::Null)) {
            file.as_object_mut().map(|f| f.remove("partition"));
        }
    };
    plan["file-scan-tasks"].as_array_mut().into_iter().flatten().for_each(|t| unread(&mut t["data-file"]));
    plan["delete-files"].as_array_mut().into_iter().flatten().for_each(unread);
    plan
}

/// A table a scan is planned of: its lake and its name there, once the caller may read it whole (`may_read`).
async fn scanned(app: &crate::statement::App, who: &crate::auth::Principal, ns: &str, table: &str) -> Result<(std::sync::Arc<Lake>, String), Refusal> {
    let no_table = || missing(&format!("table {}.{table}", ns.replace('\u{1f}', ".")), "NoSuchTableException");
    let (_, lake, schema) = space(app, ns, &who.scope).await.map_err(|_| no_table())?;
    let name = crate::text::join(&schema, table);
    may_read(who, &name)?;
    Ok((lake, name))
}

/// `POST /v1/namespaces/{ns}/tables/{table}`: another engine's commit. Its files become the
/// table's where the writer put them (ADR-029), their footers read here and checked; a table whose
/// files the writer can't lay out as its own (renamed columns, a partition spec it doesn't
/// publish: `adopt::fits_as_written`) has them rewritten here, as a bulk INSERT's (round 25's
/// copy). A copy-on-write change (`DELETE`, `UPDATE`, `MERGE`, an overwrite) takes files out as
/// it adds others, on a table not renamed, and only when the writer read the table as Pondra has
/// it (`adopt::stale`: else 409, once its rows are in its files). The leader checks what the
/// commit asserts and commits it through the log, the views and tasks that follow the table taking
/// it as they take the log's rows, and the table's next version is published under the writer's
/// snapshot id. Anything else is refused by name.
async fn update(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, axum::extract::Path((ns, table)): axum::extract::Path<(String, String)>, body: bytes::Bytes) -> Reply {
    let (parts, lake, schema) = space(&app, &ns, &who.scope).await?;
    let name = crate::text::join(&schema, &table);
    crate::writer::may_commit(&who, &name).map_err(|e| exception(crate::codes::of(&e), crate::codes::said(&e), Doing::Commit))?;
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the commit: {e}")))?;
    if let Some(meta) = crate::iceberg_own::own(&lake, &name).await {
        // (a table this lake keeps in Iceberg: its own metadata, committed as it asks, I9 piece 10)
        return crate::iceberg_own::commit(&app, &name, &meta, &asked, &who).await.map(axum::Json).map_err(door);
    }
    let creates = asked["requirements"].as_array().into_iter().flatten().any(|r| r["type"] == "assert-create");
    let current = match loaded(&app, &lake, &name).await {
        // (a staged create's commit sent again, its table made: its files still to take, or taken once)
        Ok(current) if creates && assigned(&asked).is_some_and(|u| current["metadata"]["table-uuid"] == u) => {
            return made(&app, &who, &sql_name(&app, &parts, &lake, &schema, &table), &lake, &name, &table, &asked, true).await;
        }
        Ok(current) => current,
        Err(_) if creates => return made(&app, &who, &sql_name(&app, &parts, &lake, &schema, &table), &lake, &name, &table, &asked, false).await,
        Err(_) => return Err(unpublished(&lake, &name, &format!("{}.{table}", ns.replace('\u{1f}', "."))).await),
    };
    if replaces(&asked) {
        return replaced(&app, &who, &sql_name(&app, &parts, &lake, &schema, &table), &lake, &name, &table, &current, &asked).await;
    }
    instead(&name, &asked).map_err(door)?;
    if asked["updates"].as_array().is_none_or(|u| u.iter().all(crate::iceberg::changes_nothing)) {
        // (a commit that changes nothing, as an expiry sends when no snapshot is old enough: Spark's has no update, PyIceberg's
        // removes none. Checked, and answered as the table is)
        requirements(&name, &current["metadata"], &asked).map_err(door)?;
        return Ok(axum::Json(current));
    }
    if let Some(to) = rollback(&current["metadata"], &asked) {
        to.map_err(door)?;
        // (one engine's change at a time, as a definition's below: its requirements checked against the table as it is once
        // the lock is held, so two rollbacks from one snapshot can't both pass, audit 12-13 L8)
        let _held = defining(&app, &lake, &name).await?;
        let current = loaded(&app, &lake, &name).await.map_err(|e| bad(crate::codes::said(&e)))?;
        let Some(to) = rollback(&current["metadata"], &asked) else { return Err(conflict(format!("{name} changed while its rollback waited: send it again"))) };
        let (id, back) = to.map_err(door)?;
        requirements(&name, &current["metadata"], &asked).map_err(door)?;
        if current["metadata"]["current-snapshot-id"].as_i64() == Some(id) {
            return Ok(axum::Json(current)); // (main is there already)
        }
        let target = sql_name(&app, &parts, &lake, &schema, &table);
        let restore = format!("RESTORE TABLE {target} TO {back}");
        // (as the host reads it: RESTORE is a MERGE from the table AT (…), `past.rs`)
        let merge = crate::statement::expanded(&lake, &who.scope, &restore).await.map_err(|e| bad(crate::codes::said(&e)))?;
        as_caller(&app, &who, &merge, Doing::Commit).await?;
        return published(&app, &lake, &name, &current, true).await;
    }
    let updates = asked["updates"].as_array().cloned().unwrap_or_default();
    let alters = |a: &str| ["add-schema", "set-properties", "remove-properties", "add-sort-order", "set-default-sort-order"].contains(&a);
    if updates.iter().any(|u| alters(u["action"].as_str().unwrap_or_default())) && !updates.iter().any(|u| u["action"] == "add-snapshot") {
        // (one engine's change of a table's definition at a time, the cluster over: its requirements are checked against
        // the table as it is once the lock is held, so two changes made from one version can't both pass, audit 12-13 L8)
        let held = defining(&app, &lake, &name).await?;
        let current = loaded(&app, &lake, &name).await.map_err(|e| bad(crate::codes::said(&e)))?;
        requirements(&name, &current["metadata"], &asked).map_err(door)?;
        let target = sql_name(&app, &parts, &lake, &schema, &table);
        // (every statement worked out before any runs, each refusal its own; then the properties first, whose values
        // Pondra's SET reads, and the order by the columns as they are named now, ahead of the schema's change: a refusal
        // comes before anything is changed. Each needs DEFINE alone, so the first one's rights are every one's)
        let columns = match updates.iter().any(|u| u["action"] == "add-schema") {
            true => schema_sql(&target, &current["metadata"], &asked).map_err(|e| bad(crate::codes::said(&e)))?,
            false => vec![],
        };
        let order = order_sql(&target, &current["metadata"], &updates).map_err(|e| bad(crate::codes::said(&e)))?;
        let (comments, mut sql): (Vec<String>, Vec<String>) = properties_sql(&target, &updates).into_iter().partition(|s| s.starts_with("COMMENT ON "));
        sql.extend(order);
        sql.extend(columns);
        // (a comment changes no table's version: only another statement does, which `published` waits for)
        let changed = !sql.is_empty();
        sql.extend(comments);
        // (its statements under the lock it holds: they take it not again, `Definition::covering`)
        held.covering(async {
            for s in &sql {
                held.renewed();
                as_caller(&app, &who, s, Doing::Commit).await?;
            }
            Ok::<_, Refusal>(())
        }).await?;
        return published(&app, &lake, &name, &current, changed).await;
    }
    match prepare(&lake, &name, &current, &asked, &who).await.map_err(door)? {
        Some(c) => commit(&app, &lake, vec![c]).await.map(axum::Json),
        None => Ok(axum::Json(current)), // (this commit is in already: a retry, answered as it was)
    }
}

/// The lock an engine's change of table `name` holds while its requirements are checked and its statements run
/// (`iceberg::defining`): a wait past 10 s is a 409, which its engine sends again.
async fn defining(app: &crate::statement::App, lake: &Lake, name: &str) -> Result<crate::iceberg::Defining, Refusal> {
    let wait = std::time::Duration::from_secs(10);
    crate::iceberg::defining(app, lake, name, wait).await.map_err(|e| match crate::codes::of(&e) {
        "55P03" => conflict(format!("{name}: another change of its definition held it for {}s (another engine's commit through this door, or an ALTER of it): send this one again", wait.as_secs())),
        code => exception(code, crate::codes::said(&e), Doing::Commit),
    })
}

/// The table as the catalog answers it once a change made with Pondra's SQL is published (on the leader: this node sees
/// it a moment later), or as it is after ten seconds; `changed`: false, at once.
async fn published(app: &crate::statement::App, lake: &std::sync::Arc<Lake>, name: &str, current: &Value, changed: bool) -> Reply {
    let version = current["metadata"]["last-sequence-number"].as_u64().unwrap_or(0);
    for _ in 0..200 {
        match loaded(app, lake, name).await {
            Ok(v) if !changed || v["metadata"]["last-sequence-number"].as_u64().unwrap_or(0) > version => return Ok(axum::Json(v)),
            _ => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
        }
    }
    loaded(app, lake, name).await.map(axum::Json).map_err(|e| bad(crate::codes::said(&e)))
}

/// `POST /v1/transactions/commit`: another engine's changes to several tables of a database, as
/// one commit (ADR-029 §7): all of them, or none. Each is taken as a table's own commit is
/// (`update`); a schema change goes on its own. Own tables' changes (I9 piece 10) are one move of their pointers
/// (`iceberg_own::moved`); a transaction over own tables and Pondra's is refused in 1.0.
async fn transaction(axum::extract::State(app): axum::extract::State<crate::statement::App>, axum::Extension(who): axum::Extension<crate::auth::Principal>, body: bytes::Bytes) -> Result<axum::http::StatusCode, Refusal> {
    let asked: Value = serde_json::from_slice(&body).map_err(|e| bad(format!("the transaction: {e}")))?;
    let (mut commits, mut at) = (vec![], None::<std::sync::Arc<Lake>>);
    let (mut ready, mut done, mut adds) = (vec![], 0, false);
    // (each table's kind decided once, its entry kept from here on: one dropped and made again `USING iceberg` between two
    // looks would slip a mixed transaction through as two commits, L1 N6)
    let mut tables = vec![];
    for change in asked["table-changes"].as_array().into_iter().flatten() {
        let ns: Vec<&str> = change["identifier"]["namespace"].as_array().into_iter().flatten().filter_map(|p| p.as_str()).collect();
        let (_, lake, schema) = space(&app, &ns.join("\u{1f}"), &who.scope).await?;
        let table = change["identifier"]["name"].as_str().unwrap_or_default();
        let name = crate::text::join(&schema, table);
        let own = crate::iceberg_own::own(&lake, &name).await;
        tables.push((change, ns, lake, table, name, own));
    }
    if tables.iter().any(|t| t.5.is_some()) && tables.iter().any(|t| t.5.is_none()) {
        return Err(bad("a transaction over tables this lake keeps in Iceberg and Pondra's own: commit each kind alone, in 1.0".into()));
    }
    for (change, ns, lake, table, name, own) in tables {
        if at.as_ref().is_some_and(|l| !std::sync::Arc::ptr_eq(l, &lake)) {
            return Err(bad("a transaction over tables of two databases: each database commits its own".into()));
        }
        crate::writer::may_commit(&who, &name).map_err(|e| exception(crate::codes::of(&e), crate::codes::said(&e), Doing::Commit))?;
        if let Some(meta) = own {
            match crate::iceberg_own::prepare(&lake, &name, &meta, change, None, &who).await.map_err(door)? {
                crate::iceberg_own::Prepared::Ready(r) => {
                    adds |= change["updates"].as_array().is_some_and(|us| us.iter().any(|u| u["action"] == "add-snapshot"));
                    ready.push(r)
                }
                crate::iceberg_own::Prepared::Done(_) => done += 1,
                crate::iceberg_own::Prepared::Unchanged(_) => {}
            }
            at = Some(lake);
            continue;
        }
        let current = match loaded(&app, &lake, &name).await {
            Ok(current) => current,
            Err(_) => return Err(unpublished(&lake, &name, &format!("{}.{table}", ns.join("."))).await),
        };
        instead(&name, change).map_err(door)?;
        if let Some(c) = prepare(&lake, &name, &current, change, &who).await.map_err(door)? {
            commits.push(c);
        }
        at = Some(lake);
    }
    // (a transaction's tables move together: some of its snapshots in already and others not is another commit's, as the
    // leader says of such a batch, `write::record_pointer`. A change with no snapshot beside snapshots in already is the
    // same transaction sent again, its answer lost: its job hashes the pointer its own move changed, so it reads as new,
    // and goes in again as it did, 12-13 L1 M1)
    if done > 0 && adds {
        return Err(conflict(format!("some of the transaction's tables have its changes in already and others don't, so it isn't the one that went in: {CONFLICT}")));
    }
    if !ready.is_empty() {
        crate::iceberg_own::moved(&app, ready).await.map_err(door)?;
    }
    if let (Some(lake), false) = (at, commits.is_empty()) {
        commit(&app, &lake, commits).await?;
    }
    Ok(axum::http::StatusCode::NO_CONTENT)
}

/// Commits the leader records as one (`record`), sent to it; the rows written for them deleted if
/// they are refused. The last table, as the catalog answers it.
async fn commit(app: &crate::statement::App, lake: &std::sync::Arc<Lake>, commits: Vec<Commit>) -> Result<Value, Refusal> {
    let files: Vec<String> = commits.iter().flat_map(|c| c.written.iter().flat_map(|f| f.paths())).collect();
    let out = crate::iceberg::record_at(app, lake, commits).await; // (this lake's leader, or an attached lake's)
    out.map_err(|e| {
        let (raw, e) = (format!("{e:#}"), crate::codes::said(&e)); // (the words are matched raw, sent as said)
        match (raw.contains(CONFLICT), raw.contains(REFUSED)) {
            (true, _) => {
                let lake = lake.clone();
                let node = lake.node.clone();
                node.tasks.spawn_node(crate::spawns::Vital::Own, async move { futures::future::join_all(files.iter().map(|f| lake.delete(f))).await }); // (never recorded)
                conflict(e)
            }
            (_, true) => bad(e),
            _ => refused(500, "CommitStateUnknownException", e),
        }
    })
}

#[cfg(test)]
mod tests {
    /// A file whose partition has a value that is null is named to PyIceberg without its partition, a delete file too.
    #[test]
    fn pyiceberg_is_given_no_partition_value_that_is_null() {
        use serde_json::json;
        let plan = || json!({"status": "completed", "delete-files": [{"partition": [null, 1], "file-path": "d"}], "file-scan-tasks": [
            {"data-file": {"partition": [null], "file-path": "a"}, "delete-file-references": [0]}, {"data-file": {"partition": ["eu"], "file-path": "b"}}, {"data-file": {"partition": [], "file-path": "c"}}]});
        let of = |agent: Option<&str>| {
            let headers = agent.map(|a| (axum::http::header::USER_AGENT, a.parse().unwrap())).into_iter().collect();
            super::taken_by(&headers, plan())
        };
        assert_eq!((of(None), of(Some("Apache-HttpClient/5.4"))), (plan(), plan()));
        let mut want = plan();
        want["delete-files"][0].as_object_mut().unwrap().remove("partition");
        want["file-scan-tasks"][0]["data-file"].as_object_mut().unwrap().remove("partition");
        assert_eq!(of(Some("PyIceberg/0.12.0")), want);
    }

    /// On a commit, a statement to try again is Iceberg's 409, which an engine retries; one whose outcome isn't known its
    /// 500, CommitStateUnknownException, on which an engine keeps the files it wrote. Never a 400, on which it deletes them.
    /// Elsewhere a 409 says the name exists: a retry is a 503, an internal error a 500 (11-14 audit L2).
    #[test]
    fn a_retry_is_a_409_and_an_unknown_outcome_a_500() {
        use super::Doing;
        let said = |code: &str, doing: Doing| {
            let (status, body) = super::exception(code, "w".into(), doing);
            (status.as_u16(), body.0["error"]["type"].as_str().unwrap_or_default().to_string())
        };
        assert_eq!(said("40001", Doing::Commit), (409, "CommitFailedException".into()));
        for code in ["XX000", "57P03", "08006", "57014"] {
            assert_eq!(said(code, Doing::Commit), (500, "CommitStateUnknownException".into()), "{code}");
        }
        assert_eq!(said("42601", Doing::Commit).0, 400);
        for code in ["40001", "57P03", "08006", "57014"] {
            assert_eq!(said(code, Doing::Other), (503, "ServiceUnavailableException".into()), "{code}");
        }
        assert_eq!(said("XX000", Doing::Other), (500, "ServiceFailureException".into()));
        assert_eq!(said("42P07", Doing::Other), (409, "AlreadyExistsException".into()));
        assert_eq!(said("2BP01", Doing::DropNamespace), (409, "NamespaceNotEmptyException".into()));
    }

    /// A commit's `comment` is the table's comment (COMMENT ON TABLE, a removal taking it off, the quotes in it doubled); the
    /// other keys go into one TBLPROPERTIES statement, kept for other engines, an undotted one too, and Pondra's own are skipped.
    #[test]
    fn a_comment_is_the_tables_and_other_properties_are_kept() {
        let updates = serde_json::json!([
            {"action": "set-properties", "updates": {"comment": "it's events", "owner_team": "fin", "written-by": "x"}},
            {"action": "remove-properties", "removals": ["comment", "old.key", "schema.name-mapping.default"]}
        ]);
        let sql = super::properties_sql("t", updates.as_array().unwrap());
        assert_eq!(sql, ["COMMENT ON TABLE t IS 'it''s events'", "COMMENT ON TABLE t IS NULL", "ALTER TABLE t SET TBLPROPERTIES ('owner_team' = 'fin', 'old.key' = '')"]);
        let only_own = serde_json::json!([{"action": "set-properties", "updates": {"written-by": "x"}}]);
        assert!(super::properties_sql("t", only_own.as_array().unwrap()).is_empty(), "nothing to keep");
    }

    /// A sort order made default is the table's `cluster_by`: its columns by name, one field or two, none (''), -1 the one
    /// the commit adds, an id the table has; a descending field is refused as `create_sql` refuses it, and an id it doesn't have.
    #[test]
    fn a_sort_order_made_default_is_the_cluster_by() {
        let meta = serde_json::json!({
            "current-schema-id": 0,
            "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "id"}, {"id": 2, "name": "ts"}, {"id": 3, "name": "b"}]}],
            "sort-orders": [{"order-id": 0, "fields": []}, {"order-id": 1, "fields": [{"transform": "identity", "source-id": 2, "direction": "asc", "null-order": "nulls-first"}]}],
        });
        let field = |id: i64, direction: &str| serde_json::json!({"transform": "identity", "source-id": id, "direction": direction, "null-order": "nulls-first"});
        let add = |order_id: i64, fields: Vec<serde_json::Value>| serde_json::json!({"action": "add-sort-order", "sort-order": {"order-id": order_id, "fields": fields}});
        let set = |id: i64| serde_json::json!({"action": "set-default-sort-order", "sort-order-id": id});
        let order = |updates: Vec<serde_json::Value>| super::order_sql("t", &meta, &updates);
        assert_eq!(order(vec![add(2, vec![field(1, "asc")]), set(-1)]).unwrap().as_deref(), Some("ALTER TABLE t SET (cluster_by = 'id')"));
        assert_eq!(order(vec![add(2, vec![field(1, "asc"), field(3, "asc")]), set(-1)]).unwrap().as_deref(), Some("ALTER TABLE t SET (cluster_by = 'id, b')"));
        assert_eq!(order(vec![add(2, vec![]), set(-1)]).unwrap().as_deref(), Some("ALTER TABLE t SET (cluster_by = '')"));
        assert_eq!(order(vec![set(1)]).unwrap().as_deref(), Some("ALTER TABLE t SET (cluster_by = 'ts')"));
        assert_eq!(order(vec![add(2, vec![field(1, "asc")])]).unwrap(), None, "none made default: no statement");
        assert!(order(vec![add(2, vec![field(1, "desc")]), set(-1)]).is_err(), "a descending order");
        assert!(order(vec![set(7)]).is_err(), "an order the table doesn't have");
    }

    /// A column's name is kept as it is in a table request's options (`cluster_by`, `partition_by`) and in a sort order made
    /// default: each a plain literal with its `'` doubled, so `it's` is that column, not `its` (audit 12-19, the doors' quotes).
    #[test]
    fn a_columns_quote_is_kept_in_the_tables_options() {
        let asked = serde_json::json!({"schema": {"fields": [{"id": 1, "name": "it's", "type": "date"}, {"id": 2, "name": "a\"b", "type": "long"}]},
            "partition-spec": {"fields": [{"source-id": 1, "transform": "day"}]}, "write-order": {"fields": [{"source-id": 1}, {"source-id": 2}]}});
        assert_eq!(super::create_sql("t", &asked).unwrap(), r#"CREATE TABLE t ("it's" DATE, "a""b" BIGINT) USING pondra WITH (publish = 'iceberg', partition_by = 'day(it''s)', cluster_by = 'it''s, "a""b"')"#);
        let meta = serde_json::json!({"current-schema-id": 0, "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "it's"}]}]});
        let updates = [serde_json::json!({"action": "add-sort-order", "sort-order": {"order-id": 1, "fields": [{"transform": "identity", "source-id": 1, "direction": "asc"}]}}),
            serde_json::json!({"action": "set-default-sort-order", "sort-order-id": -1})];
        assert_eq!(super::order_sql("t", &meta, &updates).unwrap().as_deref(), Some("ALTER TABLE t SET (cluster_by = 'it''s')"));
    }

    /// `assert-default-sort-order-id` holds while the table's default order is the one the commit was written against.
    #[test]
    fn a_default_sort_order_requirement_is_checked() {
        let meta = serde_json::json!({"default-sort-order-id": 1});
        let asked = |id: i64| serde_json::json!({"requirements": [{"type": "assert-default-sort-order-id", "default-sort-order-id": id}]});
        assert!(crate::iceberg::requirements("t", &meta, &asked(1)).is_ok());
        assert!(crate::iceberg::requirements("t", &meta, &asked(0)).is_err());
    }

    /// A commit's requirements, one check for a published table's and an own table's (`iceberg::requirements`): each kind
    /// Iceberg has, against the metadata, a 409 where one no longer holds; main's snapshot as its ref names it, none where
    /// it has none; a ref other than main refused by name (400); `assert-create` a 409, the table being there.
    #[test]
    fn a_commits_requirements_are_checked_against_its_tables_metadata() {
        use serde_json::json;
        let meta = json!({"table-uuid": "u", "current-schema-id": 0, "default-spec-id": 0, "last-partition-id": 999, "last-column-id": 2,
                          "default-sort-order-id": 0, "current-snapshot-id": 5, "refs": {"main": {"snapshot-id": 5, "type": "branch"}}});
        let empty = json!({"table-uuid": "u", "current-snapshot-id": -1, "refs": {}});
        let check = |meta: &serde_json::Value, r: serde_json::Value| crate::iceberg::requirements("t", meta, &json!({"requirements": [r]})).map_err(|(s, body)| (s.as_u16(), body["error"]["message"].as_str().unwrap_or_default().to_string()));
        for (r, holds) in [
            (json!({"type": "assert-table-uuid", "uuid": "u"}), true),
            (json!({"type": "assert-table-uuid", "uuid": "v"}), false),
            (json!({"type": "assert-current-schema-id", "current-schema-id": 0}), true),
            (json!({"type": "assert-default-spec-id", "default-spec-id": 1}), false),
            (json!({"type": "assert-last-assigned-partition-id", "last-assigned-partition-id": 999}), true),
            (json!({"type": "assert-last-assigned-field-id", "last-assigned-field-id": 3}), false),
            (json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 5}), true),
            (json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 4}), false),
        ] {
            assert_eq!(check(&meta, r.clone()).map_err(|e| e.0), if holds { Ok(()) } else { Err(409) }, "{r}");
        }
        assert_eq!(check(&empty, json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null})), Ok(()), "no snapshot: none");
        assert_eq!(check(&empty, json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 5})).map_err(|e| e.0), Err(409));
        let (status, said) = check(&meta, json!({"type": "assert-ref-snapshot-id", "ref": "b1", "snapshot-id": 5})).unwrap_err();
        assert_eq!((status, said.contains("main alone")), (400, true), "{said}");
        assert_eq!(check(&meta, json!({"type": "assert-create"})).map_err(|e| e.0), Err(409));
        assert_eq!(check(&meta, json!({"type": "assert-something"})).map_err(|e| e.0), Err(400));
    }
}
