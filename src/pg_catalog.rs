//! Postgres's catalog as clients read it (ADR-030): psql's `\d` commands, dbt, SQLAlchemy, JDBC's
//! and ODBC's metadata calls, BI tools. Built from the lake's own catalog for each query that
//! reads it — tables, views, materialized views, their columns with Postgres's types, keys,
//! defaults, functions — with the functions those queries call, and their SQL rewritten where
//! it says things only Postgres says (`OPERATOR(pg_catalog.~)`, `::regclass`).
//!
//! Every object keeps its oid from one query to the next (a hash of its name), so a client that
//! looks a table up and then asks about its columns by oid gets the same table.
use crate::path::{Fam, Visible};
use pondra_base::sorts::Sorts;
use crate::pg_functions::{int_arg, text_arg, texts_out};
use crate::rights::{names_any, Privilege};
use crate::type_names::{arrays, format_type, pg_of, schema, PgType, TYPES, VECTOR};
use crate::store::{Lake, TableMeta};
use crate::users::On;
use anyhow::Result;
use datafusion::arrow::array::{new_null_array, Array, ArrayBuilder, ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::catalog::{MemTable, MemorySchemaProvider, SchemaProvider};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{ScalarUDF, Signature, TypeSignature, Volatility};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, VisitorMut};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::Arc;

tokio::task_local! {
    /// A request that speaks Postgres (`POST /sql?catalog=postgres`: the DB-API and SQLAlchemy's dialect, in process too; and
    /// the Postgres port's statements, `pg::Backend::piped`): its queries that read Postgres's catalog
    /// are answered as the port answers them, as its `Spoken` says.
    static POSTGRES: Spoken;
}

/// How a request speaks Postgres (`POSTGRES`): the user its `current_user` is (None: its principal's, `Scope::user`), and
/// whether its door rewrote its text for the catalog already. `rewrite` is no identity on its own output (a `vector`
/// column's `[0]` becomes `[(0 + 1)]`, then `[((0 + 1) + 1)]`), so `over_http` answers such a text as it comes.
#[derive(Clone, Default)]
struct Spoken {
    user: Option<Arc<str>>,
    rewritten: bool,
}

/// `f`, speaking Postgres's catalog when `yes` (HTTP's `?catalog=postgres`), as its principal.
pub async fn speaking<F: std::future::Future>(yes: bool, f: F) -> F::Output {
    match yes {
        true => POSTGRES.scope(Spoken::default(), f).await,
        false => f.await,
    }
}

/// `f`, speaking Postgres's catalog as the Postgres port's `user` (none: "pondra", as `rewrite` says it), its text
/// rewritten for the catalog already when `rewritten` (`pg::Backend::piped`, Q2).
pub async fn speaking_as<F: std::future::Future>(user: &str, rewritten: bool, f: F) -> F::Output {
    let user = Some(Arc::from(if user.is_empty() { "pondra" } else { user }));
    POSTGRES.scope(Spoken { user, rewritten }, f).await
}

/// `f`, running a statement its session prepared (`set::Done::Run`): at the Postgres port a PREPARE's text was rewritten as it
/// came in, which the EXECUTE that runs it doesn't say (`Spoken::rewritten`).
pub async fn speaking_prepared<F: std::future::Future>(f: F) -> F::Output {
    match POSTGRES.try_with(Spoken::clone) {
        Ok(s) if s.user.is_some() => POSTGRES.scope(Spoken { rewritten: true, ..s }, f).await,
        _ => f.await,
    }
}

/// Does this request speak Postgres, and this query read its catalog? Or does the query name the catalog itself
/// (`pg_catalog.pg_tables`, or `FROM pg_tables`: a name that means only Postgres's catalog), whoever sends it? (Any
/// other query, and every other query of a request that doesn't, reads as before: DataFusion's own
/// `information_schema` over HTTP.) One that names the catalog has a word of it (`wanted`), so most queries are looked at once.
pub fn asked(sql: &str) -> bool { wanted(sql) && (speaks() || names_catalog(sql)) }

/// Who `current_user` is to `scope` where a stored text's or a macro's is read (`path::currents`): at the Postgres port the name
/// its client signed in with (`speaking_as`: as `rewrite` says it in a statement, on a node nobody signs in to too), else its
/// asker's.
pub(crate) fn speaker(scope: &crate::rights::Scope) -> String {
    let said = POSTGRES.try_with(|s| s.user.clone()).ok().flatten().filter(|_| scope.on_postgres());
    said.map_or_else(|| scope.user(), |u| u.to_string())
}

/// Does this request speak Postgres (`POSTGRES`)?
pub(crate) fn speaks() -> bool { POSTGRES.try_with(|_| ()).is_ok() }

/// `pg_catalog.` before a name, one of `CATALOG`'s tables right after FROM or JOIN, or `information_schema.` before one of
/// Postgres's tables of it (`swapped`): the SQL door's `information_schema` is the Postgres door's (step 8, D2b; its routines R).
fn names_catalog(sql: &str) -> bool {
    static NAMES: crate::text::Look = crate::text::Look::new(&["pg_", "information_schema"], || {
        let names = CATALOG.iter().map(|(n, _)| *n).collect::<Vec<_>>().join("|");
        let info = swapped().collect::<Vec<_>>().join("|");
        regex::Regex::new(&format!(r#"(?i)\bpg_catalog\s*\.\s*\w|\b(?:from|join)\s+(?:{names})\b|\binformation_schema"?\s*\.\s*"?(?:{info})\b"#)).expect("a regex")
    });
    if !NAMES.is_match(sql) {
        return false; // (most queries: no tokens made)
    }
    // (the words themselves, not inside a string or a comment)
    use datafusion::sql::sqlparser::tokenizer::Token;
    let Some(tokens) = crate::text::tokens(sql) else { return true };
    let t = tokens.solid_refs();
    let word = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    let named = |t: &Token, w: &str| word(t, w) || matches!(t, Token::Word(x) if x.value == w); // (`"information_schema"."tables"` too)
    t.windows(3).any(|w| word(w[0], "pg_catalog") && *w[1] == Token::Period && matches!(w[2], Token::Word(_)))
        || t.windows(2).any(|w| (word(w[0], "from") || word(w[0], "join")) && CATALOG.iter().any(|(n, _)| word(w[1], n)))
        || t.windows(3).any(|w| named(w[0], "information_schema") && *w[1] == Token::Period && swapped().any(|n| named(w[2], n)))
}

/// The tables of `information_schema` the SQL door reads as the Postgres door does: Postgres's, `routines` and `parameters`
/// too (every function, the lake's own and the session's others, from one listing: step 8 R).
fn swapped() -> impl Iterator<Item = &'static str> { INFO_TABLES.iter().copied() }

/// A query over Postgres's catalog, as the Postgres port answers it: the catalog's tables and functions in
/// its session, `user` as `current_user`, and over tables that are always empty, no rows with the columns
/// asked for (whatever DataFusion made of it). `sql` is as `rewrite` left it.
pub async fn answer(lake: &Lake, sql: &str, user: &str, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    let ctx = crate::query::session_for(lake, sql, "", None, scope).await?;
    crate::query::mark("catalog's session");
    register(&ctx, lake, user, sql).await?;
    crate::query::mark("catalog made");
    match async { crate::engine::collect(crate::engine::sql(&ctx, sql).await?).await }.await { // (no rows: its columns as they run)
        Ok(batches) => Ok(batches),
        Err(e) => match empty_answer(sql) {
            Some(names) => Ok(vec![RecordBatch::new_empty(Arc::new(Schema::new(names.into_iter().map(|n| Field::new(n, DataType::Utf8, true)).collect::<Vec<_>>())))]),
            None => Err(e),
        },
    }
}

/// `answer` for a request that speaks Postgres (`asked`): over HTTP, its SQL rewritten as the port rewrites it, its principal
/// as `current_user`, the session's schema as `current_schema()`; at the port, as `speaking_as` says (`spoken`).
pub async fn over_http(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<Vec<RecordBatch>> {
    let (sql, user) = spoken(sql, scope, || schema_of(crate::path::current(lake, scope).as_ref()));
    answer(lake, &sql, &user, scope).await
}

/// A session for a query a write runs itself (an INSERT's or a CREATE TABLE AS's source, the rows an UPDATE, a DELETE or a
/// MERGE reads), `query::session_for`'s, with Postgres's catalog and its functions where the query reads them
/// (`of_write`), as a SELECT's has them: `INSERT INTO t SELECT 's'::regclass::oid`, `UPDATE t SET o = 's'::regclass`. The
/// statement's record names the version it reads (`pondra.history`, and `pondra.lineage` beside the tables it read).
pub(crate) async fn session_for_write(lake: &Lake, sql: &str, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<SessionContext> {
    crate::history::read_at(upto.unwrap_or_else(|| lake.visible()));
    session_with(lake, sql, upto, scope).await
}

/// `session_for_write`'s, for what the front asks of a query before it is planned (`host::ask_of`: its FROM's columns, where a
/// WHERE names one of its list's aliases).
pub(crate) async fn session_for_ask(lake: &Lake, sql: &str, scope: &crate::rights::Scope) -> Result<SessionContext> { session_with(lake, sql, None, scope).await }

/// A query that names Postgres's catalog and no port has said (`Spoken::rewritten`), said as the port says it (`rewrite`): a write's
/// own (`written`), a COPY's, one the front asks the columns of. Its session then holds what it names (`of_write`). Any other
/// text as it is.
pub(crate) fn said(lake: &Lake, sql: String, scope: &crate::rights::Scope) -> String {
    match names_catalog(&sql) && !POSTGRES.try_with(|s| s.rewritten).unwrap_or(false) {
        true => rewrite(&sql, &speaker(scope), &schema_of(crate::path::current(lake, scope).as_ref())),
        false => sql,
    }
}

/// `said`, of a statement that writes the rows of a query: an INSERT, UPDATE, DELETE, MERGE or CREATE TABLE … AS. Through a door that
/// doesn't speak Postgres, `CREATE TABLE t AS SELECT conname FROM pg_constraint` found no such table, and one over
/// `information_schema.columns` took DataFusion's, which knows no lengths. And a view's whose text the Postgres door keeps so too
/// (`pg_catalog.lower(name)`). (A query is said where it is answered, `over_http`; a view over the catalog's tables, a function, a
/// task keeps its text as it is written.)
pub(crate) fn written(lake: &Lake, sql: String, scope: &crate::rights::Scope) -> String {
    match names_catalog(&sql) && writes_rows(&sql) {
        true => said(lake, sql, scope),
        false => sql,
    }
}

/// Is `sql` one statement that writes the rows of a query, or makes a view that no reader's catalog answers (`written`)?
fn writes_rows(sql: &str) -> bool {
    let Ok(stmts) = crate::parsed::read(sql) else { return false };
    matches!(stmts.as_slice(), [s] if match s {
        ast::Statement::Insert(_) | ast::Statement::Update(_) | ast::Statement::Delete(_) | ast::Statement::Merge(_) => true,
        ast::Statement::CreateTable(c) => c.query.is_some(),
        ast::Statement::CreateView(_) => !stored_as_written(s),
        ast::Statement::Query(q) => matches!(*q.body, ast::SetExpr::Insert(_) | ast::SetExpr::Update(_) | ast::SetExpr::Delete(_) | ast::SetExpr::Merge(_)), // (`WITH … INSERT INTO …`)
        _ => false,
    })
}

/// `query::session_for`'s session for `sql`, with Postgres's catalog if it reads it (`of_write`).
async fn session_with(lake: &Lake, sql: &str, upto: Option<u64>, scope: &crate::rights::Scope) -> Result<SessionContext> {
    let ctx = crate::query::session_for(lake, sql, "", upto, scope).await?;
    if of_write(sql) {
        let user = POSTGRES.try_with(|s| s.user.clone()).ok().flatten().map_or_else(|| scope.user(), |u| u.to_string());
        register(&ctx, lake, &user, sql).await?;
    }
    Ok(ctx)
}

/// Does a query a write runs itself read Postgres's catalog: the request speaks Postgres and its text does (`wanted`), or the
/// text names the catalog itself (`names_catalog`; `information_schema` as `rewrite` leaves it), or it holds a call only
/// `rewrite` writes (`REGS`), as a change a leader works out for another node's door does? Such
/// a query runs where it is, never spread (`write::everywhere`): another node's part has no catalog. So a word that only
/// holds one of the catalog's (a column `jpg_url`), or a string that does, is none of it: a load of such a table stays
/// spread, and lists no catalog.
pub(crate) fn of_write(sql: &str) -> bool {
    let holds = |words: &[&str]| words.iter().any(|w| crate::text::contains_ci(sql, w));
    (wanted(sql) && (speaks() || names_catalog(sql) || holds(&["pg_information_schema"])) && within(sql)) || holds(&["pondra_reg", "pondra_oid("])
}

/// Does `sql` read the catalog in its code (`wanted`'s words, in no string)? Of the names that hold `pg_`, only a table of
/// the catalog's, what `pg_catalog.` stands before, and a call do: a column `pg_rating`, `jpg_url` or `_pg_change_type`
/// doesn't, nor `pg_typeof`, which every session has.
fn within(sql: &str) -> bool {
    static NAMES: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r#"(pg_catalog"?\s*\.\s*"?)?\b(\w*pg_\w*)("?\s*\()?"#).expect("a regex"));
    let kept = |c: &regex::Captures| {
        let (name, called) = (&c[2], c.get(3).is_some());
        let reads = name.starts_with("pg_") && (c.get(1).is_some() || called || name.ends_with("information_schema") || CATALOG.iter().any(|(n, _)| *n == name));
        if reads && name != "pg_typeof" { c[0].to_string() } else { "_".into() }
    };
    wanted(sql) && wanted(&NAMES.replace_all(&code(sql), kept))
}

/// Does a stored text read Postgres's catalog? What it answers is then its reader's: the tables they may see (`path::reads_current`).
pub(crate) fn in_view(sql: &str) -> bool { within(sql) }

/// Postgres's catalog for those of `views` (each with its query) that read it, a stored one or a session's own, through every door:
/// their queries said as a statement over it is (`rewrite`), and the tables and functions they name put in `ctx`, where the views
/// are planned next. (A statement's own come after, `register`: the views hold theirs by then.)
pub(crate) async fn for_views(ctx: &SessionContext, lake: &Lake, views: &mut [(String, String)], scope: &crate::rights::Scope) -> Result<()> {
    let mut read = String::new();
    for (_, sql) in views.iter_mut().filter(|(_, sql)| within(sql)) {
        *sql = rewrite(sql, &speaker(scope), &schema_of(crate::path::current(lake, scope).as_ref()));
        read.push(' ');
        read.push_str(sql);
    }
    if read.is_empty() {
        return Ok(());
    }
    registered(ctx, lake, &speaker(scope), &read, None).await
}

/// The session the query of a view being made is planned in, `query::session_for`'s, and the query as it is planned there: with
/// Postgres's catalog where it reads it (`for_views`).
pub(crate) async fn session_for_view<'a>(lake: &Lake, sql: &'a str, scope: &crate::rights::Scope) -> Result<(SessionContext, std::borrow::Cow<'a, str>)> {
    if !within(sql) {
        return Ok((crate::query::session_for(lake, sql, "", None, scope).await?, sql.into()));
    }
    let mut view = [(String::new(), sql.to_string())];
    let ctx = crate::query::session_for(lake, sql, "", None, scope).await?;
    for_views(&ctx, lake, &mut view, scope).await?;
    let [(_, said)] = view;
    Ok((ctx, said.into()))
}

tokio::task_local! {
    /// A listing of the lake's views' columns is planning them: one over the catalog is planned over a catalog that lists no
    /// view's columns, which this one is making (`registered`).
    static LISTING: ();
}

/// The session's current schema as Postgres's catalog says it, by its search path (`path::current`): `public` with none.
/// One definition for `over_http` and the Postgres door (`pg::pg_said`), which reads the path once.
pub(crate) fn schema_of(path: Option<&crate::path::Path>) -> String { path.map_or_else(|| "public".to_string(), |p| p.schema().to_string()) }

/// The text `over_http` answers and the user it says: as `POSTGRES` says (`Spoken`), else `scope`'s, and the text
/// rewritten here (`schema`: the session's current one, asked only then).
fn spoken<'a>(sql: &'a str, scope: &crate::rights::Scope, schema: impl FnOnce() -> String) -> (std::borrow::Cow<'a, str>, String) {
    let s = POSTGRES.try_with(Spoken::clone).unwrap_or_default();
    let user = s.user.map_or_else(|| scope.user(), |u| u.to_string());
    match s.rewritten {
        true => (std::borrow::Cow::Borrowed(sql), user),
        false => (std::borrow::Cow::Owned(rewrite(sql, &user, &schema())), user),
    }
}

/// May an answer of Postgres's catalog (or `pondra.parts`, `listed`) to `sql` be remembered (`App::remembers`)? It is the
/// same answer while the lake's catalog, the databases attached, the speaker and the session's path are (`kept_under`).
/// Not while the session has temporary tables or views (`pg_temp`'s, made without a commit), nor for a statement that
/// sizes tables by the log's rows (`n_live_tup`, `reltuples`, `pg_stat_…`: written with no new catalog version) or asks
/// for the connection's own or stops another's (`pg_cancel_backend`); nor for one that lists columns while a view reads
/// files (`columns_from_files`).
async fn rememberable(lake: &Lake, sql: &str) -> bool {
    let (tables, views) = crate::temp::listed();
    let q = sql.to_lowercase();
    let columns = ["pg_attribute", "pg_constraint", "pg_description", "columns", "column_privileges", "pondra.parts"].iter().any(|w| q.contains(w));
    tables.is_empty() && views.is_empty() && !["n_live_tup", "reltuples", "pg_stat", "_backend", "inet_client", "inet_server"].iter().any(|w| q.contains(w))
        && !(columns && columns_from_files(lake).await)
}

/// Does `sql` read `pondra.parts`, every column of every lake attached too, as the catalog lists them (`rememberable`)?
fn listed(sql: &str) -> bool { crate::text::contains_ci(sql, "pondra.parts") }

/// Does `sql` read a catalog, as the results cache asks (`App::remembers`): Postgres's, answered from its own (`asked`), and
/// `pondra.parts` (`listed`)?
pub fn reads(sql: &str) -> (bool, bool) { (asked(sql), listed(sql)) }

/// Does a view of this lake or of one attached read files (an external table, a view over a file: `ext_names`)? Its
/// columns are the files', which change with no commit.
async fn columns_from_files(lake: &Lake) -> bool {
    let lakes: Vec<Arc<Lake>> = std::iter::once(lake.arc()).chain(lake.attached.read().unwrap().iter().map(|(_, l)| l.clone())).collect();
    for l in lakes {
        match crate::ddl::QUERIES.all(&l.cat).await {
            Ok(views) if !views.iter().any(|(_, v)| v.external || !crate::ext_names::names(&v.sql).is_empty()) => {}
            _ => return true,
        }
    }
    false
}

/// What a remembered catalog answer is kept under beside the lake's catalog version (`rememberable`): how the request
/// speaks (`POSTGRES`), who speaks (`current_user`: the rows it owns and may see), the session's path (`current_schema()`,
/// and under `USE` an attached lake's catalog) and each database attached here, which every listing names. None when it
/// may not be kept at all (`rememberable`), or an attached database's version can't be read.
pub async fn kept_under(lake: &Lake, sql: &str, scope: &crate::rights::Scope, h: &mut (impl std::hash::Hasher + Send)) -> Option<()> {
    use std::hash::Hash;
    if !rememberable(lake, sql).await {
        return None;
    }
    let s = POSTGRES.try_with(Spoken::clone).ok();
    s.as_ref().map(|s| s.rewritten).hash(h);
    s.and_then(|s| s.user).map_or_else(|| scope.user(), |u| u.to_string()).hash(h);
    scope.holder().hash(h); // (and as what: two tokens signed in under one name hold different rights, which `has_table_privilege` says)
    crate::path::current(lake, scope).map(|p| (p.here, p.entries)).hash(h);
    crate::set::shown("search_path").hash(h); // (as the client gave it: one set to nothing reads as public's, and shows every name with its schema)
    for (name, other) in lake.attached.read().unwrap().iter() {
        (name, other.cat.version()?).hash(h);
    }
    Some(())
}

/// Does this query read Postgres's catalog, or say something only Postgres says? (One case-blind pass, nothing allocated:
/// the Postgres door asks it of every statement.)
pub fn wanted(sql: &str) -> bool {
    // (a call's or an operator's words only before a bracket, after any white space as in Postgres: a column may have the name)
    const BEFORE_A_BRACKET: [&str; 3] = ["operator", "format_type", "_privilege"];
    static WORDS: std::sync::LazyLock<aho_corasick::AhoCorasick> = std::sync::LazyLock::new(|| {
        aho_corasick::AhoCorasick::builder()
            .ascii_case_insensitive(true)
            .build(BEFORE_A_BRACKET.into_iter().chain(["pg_", "information_schema", "::reg", "current_user", "session_user", "current_role", "current_schemas", "obj_description", "col_description", "current_setting", "set_config",
                // (`REGS`: as a cast writes one, by name, and as `rewrite` leaves it, which the run asks again)
                "as regclass", "as regtype", "as regnamespace", "as regrole", "as regproc", "to_regclass", "to_regtype", "to_regnamespace", "to_regrole", "to_regproc", "pondra_reg", "pondra_oid"]))
            .expect("the catalog's words")
    });
    WORDS.find_iter(sql).any(|m| m.pattern().as_usize() >= BEFORE_A_BRACKET.len() || sql[m.end()..].trim_start().starts_with('('))
}

// ---------------------------------------------------------------- types

/// `pg_size_pretty(bytes)` as Postgres writes it: the first unit the size is under 10,240 of (PB for any above), rounded to the
/// nearest. Past bytes the size is held in half units, so that the rounding needs no more digits.
fn size_pretty(bytes: i64) -> String {
    if bytes.unsigned_abs() < 10 * 1024 {
        return format!("{bytes} bytes");
    }
    let (mut halves, mut unit) = (bytes / 512, 0);
    while halves.unsigned_abs() >= 20 * 1024 - 1 && unit < 4 {
        (halves, unit) = (halves / 1024, unit + 1);
    }
    format!("{} {}", (halves + halves.signum()) / 2, ["kB", "MB", "GB", "TB", "PB"][unit])
}

/// A type's input, output, receive or send function, by Postgres's own name (drivers such as ADBC's
/// pick a type's binary format by its `typreceive`; newer types' names have an underscore).
fn type_function(t: &PgType, f: &str) -> String {
    match t.1 {
        "json" | "jsonb" | "date" | "time" | "timestamp" | "timestamptz" | "interval" | "numeric" | "uuid" | "void" | "record" | "bit" | "vector" | "inet" => format!("{}_{f}", t.1),
        _ => format!("{}{f}", t.1),
    }
}

/// Every function `pg_type` and `pg_am` name, as rows of `pg_proc` in `pg_catalog`: Npgsql joins
/// `pg_proc` on a type's `typreceive` to learn which types are arrays (`array_recv`).
fn type_functions() -> Vec<String> {
    let mut all: Vec<String> = TYPES.iter().flat_map(|t| ["in", "out", "recv", "send"].map(|f| type_function(t, f))).collect();
    all.extend(["array_in", "array_out", "array_recv", "array_send"].map(String::from));
    all.extend(["enum_in", "enum_out", "enum_recv", "enum_send"].map(String::from)); // (an enum type's, `types.rs`)
    all.extend(["heap_tableam_handler", "bthandler"].map(String::from)); // (`pg_am`'s, which pg_dump casts to regproc)
    all.sort();
    all.dedup();
    all
}

/// uuid's oid: a uuid column's type (`types.rs` holds it as text).
pub const UUID: u32 = 2950;

/// json's and jsonb's oids: a column of either type (`types.rs` holds it as text).
pub const JSON: u32 = 114;
pub const JSONB: u32 = 3802;

fn type_name(oid: u32) -> Option<String> { TYPES.iter().find(|t| t.0 == oid).map(|t| t.1.to_string()).or_else(|| arrays().find(|a| a.0 == oid).map(|a| a.1)) }

// ---------------------------------------------------------------- what the lake holds

/// A table, view or materialized view, as Postgres's catalog lists it.
struct Rel {
    oid: u32,
    schema: String,
    name: String,
    kind: char, // 'r' table, 'v' view, 'm' materialized view
    read_as_view: bool, // (a history view: read as a view of its versions, `views::history_view`, so `information_schema` says VIEW)
    columns: Vec<(String, DataType, bool, Option<String>)>, // name, type, not null, default
    key: Vec<String>,
    key_name: String, // (the key's, where its statement gave it one: `key_called`)
    sql: Option<String>, // a view's definition
    identity: BTreeMap<String, crate::seq::Identity>, // identity columns, by name (`attidentity`)
    constraints: Vec<crate::constraints::Constraint>, // UNIQUE, and keys said NOT ENFORCED (SQL's names)
    checks: Vec<(String, String)>, // CHECK constraints: (name, condition)
    unproven: Vec<String>, // the CHECKs said NOT VALID that no VALIDATE has looked at, by name (`convalidated` false, ` NOT VALID` after them)
    typed: BTreeMap<String, (u32, i32)>, // columns of a type their Arrow type doesn't say (SQL's names), with its typmod: an enum's type (an inline ENUM('a') is text), uuid, VARCHAR(n)
    comment: Option<String>, // COMMENT ON the relation (`cm/relation/…`, `objects.rs`)
    comments: BTreeMap<String, String>, // COMMENT ON its columns, by SQL name (`cm/column/…` by the stored name)
    rows: Option<u64>, // (None: not its reader's to know, as for a table a grant's filter on its rows reads in part)
    bytes: u64,
}

impl Rel {
    /// A column's type as Postgres names it: (oid, typmod, length, -1 when it varies). An enum
    /// column's own type, a uuid column's, a VARCHAR(n)'s with its length; the type `pg_of` gives every other.
    fn column_type(&self, name: &str, t: &DataType) -> (u32, i32, i16) {
        match self.typed.get(name) {
            Some(&(oid, typmod)) => (oid, typmod, TYPES.iter().find(|x| x.0 == oid).map_or(ENUM_LENGTH, |x| x.3)),
            None => {
                let (typ, typmod) = pg_of(t);
                (typ, typmod, TYPES.iter().find(|x| x.0 == typ).map_or(-1, |x| x.3))
            }
        }
    }

    /// `column`'s identity, where Postgres's catalog has one: a `serial` has a DEFAULT there, and no identity.
    fn identity_of(&self, column: &str) -> Option<&crate::seq::Identity> { self.identity.get(column).filter(|i| !i.serial) }

    /// Its constraints, as Postgres lists them: a UNIQUE said `CREATE UNIQUE INDEX` is an index alone.
    fn listed_constraints(&self) -> impl Iterator<Item = &crate::constraints::Constraint> { self.constraints.iter().filter(|c| !c.index) }

    /// What its key is called (`table_record::pkey`): asked of one with a key.
    fn key_called(&self) -> String { crate::table_record::pkey(&self.key_name, &self.name) }

    /// A view's query as Postgres says one, its `;` with it (pg_dump takes the last character off to write `CREATE VIEW`).
    fn definition(&self) -> Option<String> { self.sql.as_ref().map(|q| format!("{};", q.trim_end().trim_end_matches(';'))) }
}

/// An index made with `CREATE INDEX` (`index.rs`): a key's own index is its table's `Rel`'s.
struct PgIndex {
    oid: u32,
    schema: String,
    name: String,
    table: u32,
    table_name: String,
    at: Vec<i16>, // its keys' columns, numbered from 1 (0: an expression)
    types: Vec<u32>, // each key's type (0: an expression's, which isn't kept)
    keys: Vec<String>, // each key as its definition says it, without its order: `pg_get_indexdef(index, n, …)`
    options: Vec<i16>, // each key's order, as `indoption` says it (`key_option`)
    def: String,
    unique: bool, // an enforced UNIQUE constraint's
}

/// A key's order as Postgres's `indoption` keeps it: 1 for DESC, 2 for NULLS FIRST (`rest`: what its definition says after it).
fn key_option(rest: &str) -> i16 {
    let descending = rest.contains(" DESC");
    let nulls_first = rest.contains(" NULLS FIRST") || (descending && !rest.contains(" NULLS LAST"));
    i16::from(descending) | (i16::from(nulls_first) << 1)
}

/// The index Postgres makes for a key or a UNIQUE of `r`'s `columns`, as `pg_get_indexdef` says it.
fn unique_def(index: &str, r: &Rel, columns: &[String]) -> String {
    let name = |n: &str| crate::objects::ident(n);
    format!("CREATE UNIQUE INDEX {} ON {}.{} USING btree ({})", name(index), name(&r.schema), name(&r.name), idents(columns).join(", "))
}

/// A table's constraint as `pg_get_constraintdef` says it. A foreign key as Postgres 16 does, so that a dump restores: its table named
/// as the session's path reads it, and NOT VALID, Postgres's word for a key that rows already there may break, as they may here
/// (a parent's DELETE asks nobody, a link may KEEP them, and one that is only a fact is never checked: `Constraint::on`).
/// `convalidated` says the same.
/// A UNIQUE or a key that is only a fact keeps NOT ENFORCED: it has no index, so pg_dump never asks for it.
fn constraint_def(l: &Lakes, c: &crate::constraints::Constraint) -> String {
    let ident = |n: &str| crate::objects::ident(n);
    if c.kind != crate::constraints::Kind::ForeignKey {
        return c.def(&ident);
    }
    let mut c = c.clone();
    if let Some((table, _)) = &mut c.references {
        let (schema, name) = crate::text::split(table);
        *table = if l.visible.hidden(Fam::Relation, schema, name) { format!("{schema}.{name}") } else { name.to_string() }; // (`clause` quotes its parts)
    }
    format!("{}{}", c.clause(&ident), if !c.enforced || c.held.unproven { " NOT VALID" } else { "" })
}

/// The tables a foreign key starts or ends at, by oid. Postgres checks one by triggers on both, and psql and pg_dump ask for a
/// table's foreign keys only where it says that it has some (`relhastriggers`).
fn linked(l: &Lakes) -> BTreeSet<u32> {
    let mut on = BTreeSet::new();
    for r in l.rels.iter().filter(|r| r.kind == 'r') {
        for (table, _) in r.constraints.iter().filter_map(|c| c.references.as_ref()) {
            on.extend([Some(r.oid), referred(&l.rels, table).filter(|t| t.kind == 'r').map(|t| t.oid)].into_iter().flatten());
        }
    }
    on
}

/// The oid of a column's default (`pg_attrdef`), and of the rule that is a view's query (`pg_rewrite`).
fn default_oid(schema: &str, table: &str, column: &str) -> u32 { oid("d", &format!("{schema}.{table}.{column}")) }
fn rule_oid(r: &Rel) -> u32 { oid("rw", &format!("{}.{}", r.schema, r.name)) }

/// What goes with what (`pg_depend`): an identity column's sequence with its column (Django's `get_sequences`, DBeaver's columns), a
/// relation with its schema, a default with the sequence it takes, a view's rule with the view and with each relation and function its
/// query names, and a function with those its body and its parameters' defaults name. pg_dump makes by them what each reads before
/// it, and else goes by the kinds, functions before tables, and the names. (Postgres has no row for a body it keeps as a string, so its
/// dump makes such a function before the tables it reads, and is restored with its bodies unchecked.) A column's DEFAULT or CHECK
/// has none to a function: it holds the function's body, in its place (`expander.rs`).
fn depends(l: &Lakes) -> Vec<Vec<ScalarValue>> {
    const CLASS: u32 = 1259;
    const PROC: u32 = 1255;
    let row = |class: u32, id: u32, on_class: u32, on: u32, column: i32, how: &str| vec![o(class), o(id), i4(0), o(on_class), o(on), i4(column), s(how)];
    let sequences = l.sequences.iter().map(|q| (Fam::Relation, q.schema.as_str(), q.name.as_str(), q.oid));
    let functions = l.routines.iter().map(|(oid, schema, name, _)| (Fam::Routine, schema.as_str(), name.as_str(), *oid));
    let known: HashMap<(Fam, &str, &str), u32> = l.rels.iter().map(|r| (Fam::Relation, r.schema.as_str(), r.name.as_str(), r.oid)).chain(sequences).chain(functions)
        .map(|(fam, schema, name, oid)| ((fam, schema, name), oid)).collect();
    // (what a stored text names, by class and oid: `own`, a temporary view's, whose table may be the session's own, whose name comes first)
    let named = |sql: &str, own: bool| -> BTreeSet<(u32, u32)> {
        crate::path::names(sql).into_iter().filter_map(|(fam, name)| {
            let local = crate::text::local_in(&l.database, &name)?; // (None: another lake's)
            let (schema, short) = crate::text::split(&local);
            let temporary = known.get(&(fam, TEMP, short)).filter(|_| own && !name.contains('.'));
            let on = temporary.or_else(|| known.get(&(fam, schema, short)))?;
            Some((if fam == Fam::Routine { PROC } else { CLASS }, *on))
        }).collect()
    };
    let mut rows = vec![row(1247, VECTOR, 3079, VECTOR_EXTENSION, 0, "e")];
    for r in &l.rels {
        rows.push(row(CLASS, r.oid, 2615, schema_oid(&r.schema), 0, "n"));
        for (column, id) in &r.identity {
            if let (Some(q), Some(at)) = (l.sequences.iter().find(|q| q.lake_name == id.sequence), r.columns.iter().position(|(c, ..)| c == column)) {
                rows.push(row(CLASS, q.oid, CLASS, r.oid, at as i32 + 1, if id.serial { "a" } else { "i" })); // (as `OWNED BY` and an identity are)
            }
        }
        if r.kind == 'r' {
            continue;
        }
        rows.push(row(2618, rule_oid(r), CLASS, r.oid, 0, "i"));
        rows.extend(r.sql.iter().flat_map(|sql| named(sql, r.schema == TEMP)).map(|(class, on)| row(2618, rule_oid(r), class, on, 0, "n")));
    }
    rows.extend(l.takes.iter().map(|(default, sequence)| row(2604, *default, CLASS, *sequence, 0, "n")));
    for (id, _, _, r) in l.routines.iter().filter(|(.., r)| l.code && !r.python()) {
        let expressions = r.params.iter().filter_map(|p| p.default.as_ref()).chain(r.is_expression().then_some(&r.body)).map(|e| format!("SELECT {e}"));
        let texts = expressions.chain((!r.is_expression()).then(|| r.body.clone()));
        let on: BTreeSet<(u32, u32)> = texts.flat_map(|sql| named(&sql, false)).filter(|(_, on)| on != id).collect();
        rows.extend(on.into_iter().map(|(class, on)| row(PROC, *id, class, on, 0, "n")));
    }
    rows
}

/// Columns' names as SQL writes them.
fn idents(columns: &[String]) -> Vec<String> { columns.iter().map(|c| crate::objects::ident(c)).collect() }

/// A sequence of the lake (`sq/`): its oid, its lake name (what an identity column names), its
/// schema and name, the table it belongs to, and its options as Postgres counts them.
struct SeqRel {
    oid: u32,
    lake_name: String,
    schema: String,
    name: String,
    table: Option<String>,
    shape: crate::seq::Shape,
    last: Option<i64>, // (its last value, once it gave one)
}

struct Lakes {
    indexes: Vec<PgIndex>,
    database: String,
    databases: Vec<String>,
    user: String,
    schemas: Vec<(u32, String)>,
    rels: Vec<Rel>,
    sequences: Vec<SeqRel>,
    types: Vec<EnumType>,
    routines: Vec<(u32, String, String, crate::expander::Routine)>, // oid, schema, name
    visible: Visible, // (what the session's search path reads by a bare name: this lake's schemas on it, public when none is set)
    members: Vec<Member>, // the users and roles the caller may see (`pg_roles`, `pg_auth_members`, the grants)
    code: bool, // (the caller may see code: a routine's body, `Scope::shows_code`)
    others: Vec<Other>, // (the other databases the session reads by name, for information_schema: `others`)
    functions: Arc<Functions>, // (the session's other functions, for `routines`, `parameters` and `pg_proc`: `functions`)
    activity: Vec<Vec<ScalarValue>>, // (`pg_stat_activity`'s rows: `activity`)
    rights: Rights, // (what `has_table_privilege` and its kin say)
    takes: Vec<(u32, u32)>, // (a default's oid, and that of a sequence it takes its numbers from: `pg_depend`)
    row_types: std::sync::OnceLock<HashMap<u32, usize>>, // (each relation's place, by its row type's oid: made where one is named, `format_type`)
}

/// What the functions that ask of a privilege answer by (`register_rights`): the rights of whom the listing is for, and those
/// of the others a statement names, worked out where it calls one (`register`).
struct Rights {
    own: crate::rights::Scope,
    others: BTreeMap<String, crate::rights::Scope>,
    attached: Option<String>,           // (under `USE` of a lake attached here: the name grants on its tables are by)
    unread: Vec<(u32, String, String)>, // (relations its user holds a write on but may not read, by oid, schema and name: no listing shows them)
    taken: HashMap<u32, Vec<String>>,   // (for what asks who may read or move a sequence: the tables its values go into, by its oid)
}

impl Rights {
    fn of(own: crate::rights::Scope) -> Rights { Rights { own, others: BTreeMap::new(), attached: None, unread: vec![], taken: HashMap::new() } }

    /// The tables the values of the sequence `oid` go into.
    fn takers(&self, oid: u32) -> impl Iterator<Item = &str> { self.taken.get(&oid).into_iter().flatten().map(String::as_str) }
}

/// The session's functions that aren't the lake's own (DataFusion's, Pondra's, Spark's, a Flight one), as DataFusion's own
/// `information_schema.routines` and `parameters` list them: one row a return type, and a signature's arguments by `rid`.
/// `information_schema` lists them under `pg_catalog`, as Postgres lists its built-ins, beside the lake's own (`Lakes::routines`):
/// one listing for both doors and `SHOW FUNCTIONS` (step 8 R). Read only for a statement that names one of the two, and
/// kept for the lake (`Listed`) as `information_schema` lists them, in its columns (`ROUTINES`, `PARAMETERS`), and as
/// `pg_proc` lists them (`proc_columns`: one row a signature, step 8 R3), with what `\dfS` says of each row's result and
/// arguments (`pg_get_function_result`, `pg_get_function_arguments`).
pub struct Functions {
    routines: RecordBatch,
    parameters: RecordBatch,
    proc: RecordBatch,
    said: HashMap<u32, (String, String)>,
}

impl Default for Functions {
    fn default() -> Self {
        let (routines, parameters) = (RecordBatch::new_empty(catalog_schema(ROUTINES)), RecordBatch::new_empty(catalog_schema(PARAMETERS)));
        Functions { routines, parameters, proc: RecordBatch::new_empty(catalog_schema(&proc_columns())), said: HashMap::new() }
    }
}

/// `pg_proc`'s columns, in Postgres's order.
fn proc_columns() -> Vec<(&'static str, DataType)> {
    vec![("oid", OID), ("proname", TEXT), ("pronamespace", OID), ("proowner", OID), ("prolang", OID), ("procost", DataType::Float32), ("prorows", DataType::Float32),
        ("provariadic", OID), ("prosupport", TEXT), ("prokind", TEXT), ("prosecdef", BOOL), ("proleakproof", BOOL), ("proisstrict", BOOL), ("proretset", BOOL), ("provolatile", TEXT),
        ("proparallel", TEXT), ("pronargs", INT2), ("pronargdefaults", INT2), ("prorettype", OID), ("proargtypes", list(OID)), ("proallargtypes", list(OID)), ("proargmodes", list(TEXT)),
        ("proargnames", list(TEXT)), ("proargdefaults", TEXT), ("protrftypes", list(OID)), ("prosrc", TEXT), ("probin", TEXT), ("prosqlbody", TEXT), ("proconfig", list(TEXT)), ("proacl", list(TEXT))]
}

/// `kept`, a batch of built-ins (`Functions`), less the rows whose `column` names one of the lake's own (`own`): a Python
/// function a session registered is listed by the lake's own row.
fn without(kept: &RecordBatch, column: usize, own: &std::collections::HashSet<String>) -> Result<RecordBatch> {
    use datafusion::arrow::array::AsArray;
    if own.is_empty() {
        return Ok(kept.clone());
    }
    let keep: datafusion::arrow::array::BooleanArray = kept.column(column).as_string::<i32>().iter().map(|name| Some(!name.is_some_and(|name| own.contains(name)))).collect();
    Ok(match keep.true_count() == kept.num_rows() {
        true => kept.clone(),
        false => datafusion::arrow::compute::filter_record_batch(kept, &keep)?,
    })
}

/// `information_schema.routines`' columns: Postgres's, then DataFusion's `function_type`, `description` and `syntax_example`.
const ROUTINES: &[(&str, DataType)] = &[("specific_catalog", TEXT), ("specific_schema", TEXT), ("specific_name", TEXT), ("routine_catalog", TEXT), ("routine_schema", TEXT),
    ("routine_name", TEXT), ("routine_type", TEXT), ("data_type", TEXT), ("routine_body", TEXT), ("routine_definition", TEXT), ("external_language", TEXT), ("is_deterministic", TEXT),
    ("function_type", TEXT), ("description", TEXT), ("syntax_example", TEXT)];

/// `information_schema.parameters`' columns: Postgres's, then DataFusion's `is_variadic` and `rid`.
const PARAMETERS: &[(&str, DataType)] = &[("specific_catalog", TEXT), ("specific_schema", TEXT), ("specific_name", TEXT), ("ordinal_position", INT4), ("parameter_mode", TEXT),
    ("is_result", TEXT), ("as_locator", TEXT), ("parameter_name", TEXT), ("data_type", TEXT), ("parameter_default", TEXT), ("is_variadic", BOOL), ("rid", DataType::UInt8)];

/// A built-in's `specific_name` (Postgres's `name_oid`).
fn builtin(name: &str) -> String { format!("{name}_{}", oid("fn", name)) }

/// The session's functions as `functions` read them, kept for the lake with the names they were read from (`names`): read
/// again only when a session's functions differ (a Python function made or dropped, a session that registered fewer
/// sets), so a statement naming `routines` or `parameters` doesn't run DataFusion's two listings each time (they cost
/// 7-11 ms a statement). The lake's, not a static: what a build registers is the same for every lake, but a lake's Python
/// functions are its own.
#[derive(Default)]
pub struct Listed(std::sync::Mutex<Option<(u64, Arc<Functions>)>>);

impl crate::lake_state::LakeState for Listed {
    const NAME: &'static str = "functions listed";
    const ABOUT: &'static str = "the sessions' functions as DataFusion's information_schema lists them, with the names they were listed from";
    fn make() -> Self {
        Listed::default()
    }
}

/// A session's functions' names, as one number (`Listed`): the same names, the same number, in any order.
fn names(ctx: &SessionContext) -> u64 {
    use std::hash::{Hash, Hasher};
    let state = ctx.state_ref();
    let state = state.read();
    let one = |kind: u8, name: &String| {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (kind, name).hash(&mut h);
        h.finish()
    };
    let all = state.scalar_functions().keys().map(|n| one(0, n)).chain(state.aggregate_functions().keys().map(|n| one(1, n)));
    all.chain(state.window_functions().keys().map(|n| one(2, n))).chain(state.table_functions().keys().map(|n| one(3, n))).fold(0, u64::wrapping_add)
}

/// Another database a session reads by name: a lake attached, one attached as it was at a moment (`ATTACH … AT`), a
/// catalog attached. `information_schema` lists its schemas, tables, views and columns under its name at the SQL door, as
/// that door's listing always did (`EVERY_DATABASE`); Postgres's own catalog (`pg_class`, `pg_attribute`), and all of it
/// for a request that speaks Postgres, keeps to the connection's database.
struct Other {
    name: String,
    schemas: Vec<String>,
    rels: Vec<Rel>,
}

/// A user or role of the lake, as far as the catalog reads it.
struct Member {
    name: String,
    login: bool,
    superuser: bool,
    roles: Vec<String>, // what it is a member of
    grants: Vec<crate::users::Grant>,
}

/// The users and roles of the lake the caller may see. A limited caller sees what `users::principal`
/// lets it name: itself, the roles it is a member of (and theirs), and public.
fn members_of(all: &[(String, crate::users::User)], user: &str, whole: bool) -> Vec<Member> {
    let visible = (!whole).then(|| {
        let mut seen = BTreeSet::new();
        let mut todo = vec![user.to_string(), "public".to_string()];
        while let Some(n) = todo.pop() {
            if seen.insert(n.clone()) {
                todo.extend(all.iter().find(|(k, _)| k == &n).into_iter().flat_map(|(_, u)| u.roles.clone()));
            }
        }
        seen
    });
    all.iter().filter(|(k, _)| visible.as_ref().is_none_or(|v| v.contains(k))).map(|(k, u)| Member {
        name: k.clone(), login: u.login, superuser: u.superuser, roles: u.roles.clone(), grants: u.grants.clone(),
    }).collect()
}

impl Lakes {
    /// A role's oid: a hash of its name; the session's user is 10, Postgres's first role, whose every object is here. So the
    /// owner pg_dump reads by it (`ALTER TABLE t OWNER TO ann`) is the user `tableowner` and `pg_get_userbyid` name.
    fn role_oid(&self, name: &str) -> u32 { if name == self.user { 10 } else { oid("u", name) } }

    /// A database's oid, as `pg_database` lists it: the session's own is 16384.
    fn database_oid(&self, name: &str) -> u32 { if name == self.database { 16384 } else { oid("db", name) } }

    fn enum_type(&self, oid: u32) -> Option<&EnumType> { self.types.iter().find(|t| t.oid == oid) }

    /// `format_type(oid, typmod)`: `type_shown`, or a relation's name for its row type.
    fn format_type(&self, oid: u32, typmod: i32) -> Option<String> {
        type_shown(&self.types, &self.visible, oid, typmod).or_else(|| {
            let places = self.row_types.get_or_init(|| self.rels.iter().enumerate().map(|(i, r)| (row_type(r), i)).collect());
            let r = &self.rels[*places.get(&oid)?];
            Some(self.visible.said(Fam::Relation, &r.schema, &r.name))
        })
    }
}

/// `format_type(oid, typmod)`: the name of one of `types`, the lake's enums, or its array's (`mood[]`), else what `format_type` says
/// of the built-in types.
fn type_shown(types: &[EnumType], visible: &Visible, oid: u32, typmod: i32) -> Option<String> {
    let said = |t: &EnumType| visible.said(Fam::Type, &t.schema, &t.name);
    let array = || types.iter().find(|t| t.array == oid).map(|t| format!("{}[]", said(t)));
    types.iter().find(|t| t.oid == oid).map(said).or_else(array).or_else(|| format_type(oid, typmod))
}

/// A stable oid for an object: a hash of its kind and name, above Postgres's own (16384).
fn oid(kind: &str, name: &str) -> u32 {
    let h = format!("{kind}:{name}").bytes().fold(0x811c_9dc5u32, |h, b| (h ^ b as u32).wrapping_mul(0x0100_0193));
    16384 + h % 2_000_000_000
}

/// An enum type's oid, by its name as the lake keeps it (`schema.name`, or `name` in public): `pg_type`'s, `pg_attribute`'s
/// and the port's for a column of it (`pg::field_type`). Its name's alone, so every node and every restart says the same.
pub(crate) fn enum_oid(name: &str) -> u32 { oid("ty", name) }

/// The oid `pg_class` lists a table or a view of the lake by, by its name as the lake keeps it.
pub(crate) fn table_oid(name: &str) -> u32 { oid("r", name) }

/// The oid of the relation a statement names `name`, for RowDescription to say its columns by (`pg_types::placed`): the
/// session's temporary one, else this lake's. None for one `pg_class` doesn't list so: another lake's, a catalog's own, or
/// one of which `scope` reads some columns, which `pg_attribute` numbers for it alone.
pub(crate) async fn relation_oid(lake: &Lake, name: &str, scope: &crate::rights::Scope) -> Option<u32> {
    if crate::temp::columns_of(name).is_some() || crate::temp::view(name).is_some() {
        return Some(oid("tmp", crate::temp::bare(name)));
    }
    if columns_of(name).is_some() {
        return None;
    }
    let (None, local) = crate::ddl::resolve(lake, name).await.ok()? else { return None };
    (scope.columns(&local) == Some(None)).then(|| table_oid(&local))
}

const TEMP: &str = "pg_temp_1"; // (a session's temporary tables' schema)

/// An enum column's type, as Postgres's catalog has it (`types.rs`): 4 bytes, passed by value.
const ENUM_LENGTH: i16 = 4;

/// An enum type of the lake: its oid, its array's, its schema and name, and its labels in order.
struct EnumType {
    oid: u32,
    array: u32,
    schema: String,
    name: String,
    labels: Vec<String>,
}

fn schema_oid(s: &str) -> u32 {
    match s {
        "pg_catalog" => 11,
        "public" => 2200,
        "information_schema" => 13_000,
        s => oid("n", s),
    }
}

/// Postgres's catalog tables Pondra has (the oids clients look them up by: `'pg_class'::regclass`).
const CATALOG: &[(&str, u32)] = &[("pg_class", 1259), ("pg_namespace", 2615), ("pg_type", 1247), ("pg_attribute", 1249), ("pg_proc", 1255), ("pg_constraint", 2606),
    ("pg_index", 2610), ("pg_attrdef", 2604), ("pg_description", 2609), ("pg_database", 1262), ("pg_am", 2601), ("pg_depend", 2608), ("pg_rewrite", 2618),
    ("pg_inherits", 2611), ("pg_enum", 3501), ("pg_collation", 3456), ("pg_extension", 3079), ("pg_roles", 1260), ("pg_settings", 12000), ("pg_tables", 12001),
    ("pg_views", 12002), ("pg_matviews", 12003), ("pg_user", 12004), ("pg_range", 3541), ("pg_trigger", 2620), ("pg_tablespace", 1213), ("pg_sequence", 2224),
    ("pg_foreign_table", 3118), ("pg_partitioned_table", 3350), ("pg_stat_activity", 12005), ("pg_policy", 3256), ("pg_statistic_ext", 3381), ("pg_publication", 6104),
    ("pg_authid", 1260), ("pg_shdescription", 2396), ("pg_publication_namespace", 6237), ("pg_publication_rel", 6106), ("pg_language", 2612), ("pg_opclass", 2616), ("pg_event_trigger", 3466), ("pg_cast", 2605), ("pg_indexes", 12006),
    ("pg_stat_user_tables", 12007), ("pg_stat_all_tables", 12008), ("pg_sequences", 12009), ("pg_policies", 12010), ("pg_available_extensions", 12011), ("pg_default_acl", 826),
    ("pg_db_role_setting", 2964), ("pg_aggregate", 2600), ("pg_conversion", 2607), ("pg_foreign_data_wrapper", 2328), ("pg_foreign_server", 1417), ("pg_auth_members", 1261),
    ("pg_operator", 2617), ("pg_opfamily", 2753), ("pg_amop", 2602), ("pg_amproc", 2603), ("pg_transform", 3576), ("pg_ts_config", 3602), ("pg_ts_dict", 3600), ("pg_ts_parser", 3601), ("pg_ts_template", 3764),
    ("pg_subscription", 6100), ("pg_init_privs", 3394), ("pg_seclabel", 3596), ("pg_shseclabel", 3592), ("pg_seclabels", 12012), ("pg_largeobject_metadata", 2995), ("pg_user_mappings", 12013), ("pg_stat_user_indexes", 12014), ("pg_stat_all_indexes", 12015)];

/// The rows each table holds in the log and not yet in its files. Tiering takes them within seconds,
/// but until then a table filled a moment ago would read as empty to a tool that sizes tables by
/// `n_live_tup` or `reltuples` (Metabase's sync leaves such a table's estimate out). An estimate:
/// of the log, the last `FAR` segments (tiering stalled: the rows before them aren't counted).
async fn log_rows(lake: &Lake, metas: &[(String, TableMeta)]) -> Result<BTreeMap<String, u64>> {
    const FAR: u64 = 100_000;
    let mut out = BTreeMap::new();
    let shown = metas.iter().filter(|(t, _)| !crate::sys::hidden(t));
    let (Some(from), to) = (shown.clone().map(|(_, m)| m.tiered).min(), lake.visible()) else { return Ok(out) };
    let from = from.max(to.saturating_sub(FAR)); // (an idle table's mark stays where it was, `tier::expire`: the log after it holds none of its rows)
    if from >= to {
        return Ok(out);
    }
    let segs = lake.cat.segments(&crate::store::seg_key(from + 1), &crate::store::seg_key(to + 1)).await?;
    let numbered: Vec<(u64, &crate::store::Segment)> = segs.iter().filter_map(|(k, s)| Some((k[2..].parse().ok()?, s.as_ref()))).collect();
    for (t, m) in shown {
        let n: u64 = numbered.iter().filter(|(at, _)| *at > m.tiered).map(|(_, s)| s.rows_of(t)).sum();
        if n > 0 {
            out.insert(t.clone(), n);
        }
    }
    Ok(out)
}

/// A table's columns as Postgres's catalog shows them: name, type, NOT NULL and its default (`lakes_body` says it). A keyed table's
/// `_deleted` is left out, as `SELECT *` leaves it out. A lake table's and a temporary table's alike. `read`: the types this
/// listing has read, by their text, so each is parsed once a listing (a lake of 1,000 tables of 20 columns names a few types
/// 20,000 times, and Arrow parsed each from its text).
fn table_columns(l: &TableMeta, read: &mut HashMap<String, DataType>) -> Vec<(String, DataType, bool, Option<String>)> {
    let shown = |c: &String| c != "_deleted" || l.key.is_empty(); // (as `SELECT *` shows it)
    l.list().columns.iter().filter(|c| shown(&c.name)).map(|c| {
        let t = match read.get(&c.dtype) {
            Some(t) => t.clone(),
            None => read.entry(c.dtype.clone()).or_insert_with(|| crate::answer::dtype(&c.dtype).unwrap_or(DataType::Utf8)).clone(),
        };
        (c.name.clone(), t, c.not_null, c.shown_default().cloned())
    }).collect()
}

/// The columns whose type their Arrow type doesn't say: a uuid, JSON, JSONB, INET, FILE, VARCHAR(n) or moment (`TIMESTAMP(p)`,
/// `TIMESTAMPTZ(p)`, `TIME(p)`: its digits as its typmod) column (`types.rs`), as Postgres types them. Enum columns are the lake's own (`lakes`).
fn held_types(l: &TableMeta) -> impl Iterator<Item = (String, (u32, i32))> + '_ {
    l.list().columns.iter().filter_map(|c| Some((c.name.clone(), c.held.as_deref()?))).filter_map(|(c, t)| match t {
        "uuid" => Some((c, (UUID, -1))),
        "json" => Some((c, (JSON, -1))),
        "jsonb" => Some((c, (JSONB, -1))),
        "inet" => Some((c, (crate::type_names::INET, -1))),
        "file" => Some((c, (JSONB, -1))), // (a FILE is a jsonb at the Postgres door: `pg::field_type`)
        t => match (crate::type_names::places(t), crate::rules::typed::length(t)) {
            (Some(("timestamp", p)), _) => Some((c, (1114, p as i32))),
            (Some(("timestamptz", p)), _) => Some((c, (1184, p as i32))),
            (Some((_, p)), _) => Some((c, (1083, p as i32))),
            (None, n) => n.map(|n| (c, (1043, n as i32 + 4))),
        },
    })
}

/// `lake`'s catalog as `scope` may see it. `texts`: its stored texts are said as the session's path reads them, for a statement that
/// shows one (`TEXTS`). `attached`: the name it is attached by here (under `USE`), whose tables only grants naming them as `name.t` give.
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn lakes<'a>(lake: &'a Lake, user: &'a str, columns: bool, counts: bool, texts: bool, scope: &'a crate::rights::Scope, attached: Option<&'a str>) -> futures::future::BoxFuture<'a, Result<Lakes>> {
    Box::pin(lakes_body(lake, user, columns, counts, texts, scope, attached))
}

/// `lakes`'s body, as its box polls it.
async fn lakes_body(lake: &Lake, user: &str, columns: bool, counts: bool, texts: bool, scope: &crate::rights::Scope, attached: Option<&str>) -> Result<Lakes> {
    let schemas = crate::ddl::schemas(lake).await?;
    // (a materialized view's query as it was written: `pg_matviews.definition` and `pg_get_viewdef`, as `View::definition` gives it)
    let mvs: BTreeMap<String, String> = lake.cat.scan::<serde_json::Value>("v/", "v0").await?.into_iter().map(|(k, v)| {
        let sql = ["defined", "written", "sql"].iter().find_map(|f| v.get(f)?.as_str()).unwrap_or_default();
        (k[2..].to_string(), crate::views::shown(sql))
    }).collect();
    let types = enum_types(lake).await?;
    let members = members_of(&crate::users::USERS.all(&lake.cat).await?, user, scope.whole());
    // COMMENT ON, as `objects.rs` keeps it (`cm/relation/{name}`, `cm/column/{name}/{stored column}`).
    let notes: BTreeMap<String, String> = lake.cat.scan::<String>("cm/", "cm0").await?.into_iter().map(|(k, v)| (k[3..].to_string(), v)).collect();
    let mut rels = vec![];
    let mut metas = crate::store::TABLES.all(&lake.cat).await?;
    // (the tables this session's transaction made: its own listings name them, nobody else's: `txn::made_in`)
    let (made, dropped) = crate::txn::own_tables_in(lake); // (and none it dropped)
    let made: Vec<_> = made.into_iter().filter_map(|t| Some((t.clone(), (*crate::txn::made_in(lake, &t)?).clone()))).collect();
    metas.retain(|(name, _)| !dropped.iter().any(|d| name == d) && !made.iter().any(|(m, _)| m == name));
    if !made.is_empty() {
        metas.extend(made);
        metas.order_by(|a, b| a.0.cmp(&b.0)); // (in the catalog's order, as the scan gives it)
    }
    let logged = if counts { log_rows(lake, &metas).await? } else { BTreeMap::new() };
    crate::query::mark("catalog's records read");
    let mut read = HashMap::new(); // (the types read: `table_columns`)
    for (name, m) in metas {
        let name = name.as_str();
        if crate::sys::hidden(name) {
            continue;
        }
        let (schema, table) = crate::text::split(name);
        let l = m.as_read(); // (a view that finishes its answers, or a history view: its columns as it is read)
        let cols = table_columns(&l, &mut read);
        let (rows, bytes) = m.files.iter().fold((0, 0), |(r, b), f| (r + f.rows, b + f.bytes));
        let sealed = m.sealed.clone().unwrap_or_default();
        let kind = if mvs.contains_key(name) { 'm' } else { 'r' };
        // (an enum column is the type it was declared with, when the lake still has that type; a uuid column is
        // uuid; a VARCHAR(n) column character varying(n), its typmod n + 4 as Postgres keeps it)
        let enums = l.list().columns.iter().filter_map(|c| {
            let t = enum_oid(c.labels.as_ref()?.of.as_deref()?);
            types.iter().any(|x| x.oid == t).then(|| (c.name.clone(), (t, -1)))
        });
        let typed = enums.chain(held_types(&l)).collect();
        let comment = notes.get(&format!("relation/{name}")).cloned();
        // (its columns' comments, looked up only when it has one: a key made and a column found by name for each of 20,000
        // columns of a lake of 1,000 tables was 6% of this listing)
        let column_notes = format!("column/{name}/");
        let comments = match notes.range(column_notes.clone()..).next().is_some_and(|(k, _)| k.starts_with(&column_notes)) {
            true => l.columns().filter_map(|(c, _)| Some((c.to_string(), notes.get(&format!("{column_notes}{}", m.stored(c)?))?.clone()))).collect(),
            false => BTreeMap::new(),
        };
        rels.push(Rel { oid: table_oid(name), schema: schema.into(), name: table.into(), kind, read_as_view: m.history.is_some(), columns: cols, key: l.key.clone(), key_name: l.key_name.clone(), sql: scope.shows_code().then(|| mvs.get(name).cloned()).flatten(), identity: l.list().columns.iter().filter_map(|c| Some((c.name.clone(), c.identity.clone()?))).collect(), constraints: if kind == 'm' { scope.shows_code().then(|| l.constraints.clone()).unwrap_or_default() } else { l.constraints.clone() }, checks: l.checks.clone(), unproven: unproven_of(&l), typed, comment, comments, rows: m.kept_by().is_none().then(|| rows + sealed.rows + logged.get(name).copied().unwrap_or(0)), bytes: bytes + sealed.bytes }); // (another format keeps its rows: unknown)
    }
    crate::query::mark("catalog's tables listed");
    let views = crate::ddl::QUERIES.all(&lake.cat).await?;
    // (a view's columns are its query's: planned only when a client asks for columns, in a
    // session that has every table)
    // (planned in one copy of its state, typed as `query::run_schema` types them, with no frame made: a frame and
    // `run_schema` each copy the whole state, twice for each view)
    // (a session of the views and what they read, as `find::parts` plans them: one with every table took 25 ms of a lake of
    // 1,000 tables' 45. One with a view that can't be read is refused whole: then every table's, each view on its own)
    let every = match columns && !views.is_empty() {
        true => {
            let named: Vec<String> = views.iter().map(|(k, _)| { let (schema, view) = crate::text::split(k); format!("{}.{}", crate::text::quoted(schema), crate::text::quoted(view)) }).collect();
            let ctx = LISTING.scope((), async {
                match crate::query::session_for(lake, &format!("SELECT * FROM {}", named.join(", ")), "", None, scope).await {
                    Ok(ctx) => Ok(ctx),
                    Err(_) => crate::query::session_for(lake, "information_schema", "", None, scope).await,
                }
            }).await?;
            Some(ctx.state())
        }
        false => None,
    };
    for (k, v) in views {
        let name = k.as_str();
        let (schema, view) = crate::text::split(name);
        let cols: Vec<(String, DataType, bool, Option<String>)> = match &every {
            Some(state) => match state.create_logical_plan(&format!("SELECT * FROM {}.{} LIMIT 0", crate::text::quoted(schema), crate::text::quoted(view))).await
                .and_then(|plan| state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {})) {
                Ok(plan) => plan.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), false, None)).collect(),
                Err(_) => vec![],
            },
            None => vec![],
        };
        let comment = notes.get(&format!("relation/{name}")).cloned();
        let comments = cols.iter().filter_map(|(c, ..)| Some((c.clone(), notes.get(&format!("column/{name}/{c}"))?.clone()))).collect();
        rels.push(Rel { oid: table_oid(name), schema: schema.into(), name: view.into(), kind: 'v', read_as_view: false, columns: cols, key: vec![], key_name: String::new(), sql: scope.shows_code().then(|| crate::views::shown(&v.sql)), identity: Default::default(), constraints: scope.shows_code().then(|| v.facts.clone()).unwrap_or_default(), checks: vec![], unproven: vec![], typed: BTreeMap::new(), comment, comments, rows: Some(0), bytes: 0 });
    }
    crate::query::mark("catalog's views planned");
    // A user granted some tables sees those, and of one granted by columns those columns, by every listing's rule
    // (`ddl::seen`, invariant 382). Postgres's pg_class names every table; Pondra names none its reader may not read,
    // so a BI tool's table list is the user's.
    let mut hidden: BTreeMap<u32, Vec<String>> = BTreeMap::new(); // (each relation's columns its reader may not read)
    let mut unseen = std::collections::HashSet::new(); // (the sequences that identity columns its reader may not see count by: one's name says its table's and its column's)
    let mut rights = Rights { attached: attached.map(String::from), ..Rights::of(scope.clone()) };
    if !scope.whole() {
        // (a lake attached here, under `USE`, is read by the grants naming its tables, `l.t`, as its reads are: 11-09 audit L1)
        rels.retain_mut(|r| match crate::ddl::seen(scope, attached, &r.schema, &r.name) {
            None => {
                let name = crate::text::join(&r.schema, &r.name);
                if attached.map_or_else(|| scope.knows(&name), |db| scope.knows_named(&format!("{db}.{name}"))) {
                    rights.unread.push((r.oid, r.schema.clone(), r.name.clone()));
                } else {
                    unseen.extend(r.identity.values().map(|i| i.sequence.clone()));
                }
                false
            }
            Some(seen) => {
                // (a table a grant's filter on its rows reads in part: its count and size are its hidden rows' too, so unknown)
                if seen.filtered && r.kind != 'v' {
                    (r.rows, r.bytes) = (None, 0);
                }
                let Some(these) = seen.shown else { return true };
                let gone: Vec<String> = r.columns.iter().map(|(c, ..)| c.clone()).filter(|c| !these.contains(c)).collect();
                r.columns.retain(|(c, ..)| these.contains(c));
                // (and what names one: its key, a constraint or CHECK over it, its comment, so no definition names a
                // column the reader may not read, 11-09 audit M2; its indexes go below)
                if r.key.iter().any(|k| gone.contains(k)) {
                    r.key.clear();
                }
                r.constraints.retain(|c| !c.columns.iter().any(|k| gone.contains(k)));
                r.checks.retain(|(_, cond)| !names_any(cond, &gone));
                r.unproven.retain(|n| r.checks.iter().any(|(c, _)| c == n));
                r.comments.retain(|c, _| these.contains(c));
                // (but one its reader may move, as a table it only writes keeps its own: `nextval` answers it)
                if !crate::seq::moved_by(scope, attached, false, [crate::text::join(&r.schema, &r.name).as_str()]) {
                    unseen.extend(r.identity.iter().filter(|(c, _)| !these.contains(*c)).map(|(_, i)| i.sequence.clone()));
                }
                r.identity.retain(|c, _| these.contains(c));
                r.typed.retain(|c, _| these.contains(c));
                hidden.insert(r.oid, gone);
                true
            }
        });
        // (a foreign key to a table it may not read, or to columns it may not read of one it reads in part)
        let norm = |t: &str| crate::text::join(crate::text::split(t).0, crate::text::split(t).1);
        let seen: BTreeMap<String, Vec<String>> = rels.iter().map(|r| (crate::text::join(&r.schema, &r.name), hidden.get(&r.oid).cloned().unwrap_or_default())).collect();
        for r in rels.iter_mut() {
            r.constraints.retain(|c| c.references.as_ref().is_none_or(|(t, cols)| seen.get(&norm(t)).is_some_and(|gone| !cols.iter().any(|k| gone.contains(k)))));
        }
    }
    // The session's own temporary tables and views, in its temporary schema (as Postgres has them).
    let (temp_tables, temp_views) = crate::temp::listed();
    for (name, meta) in temp_tables {
        // (a temporary table is shown as a lake table is: its key, NOT NULL, defaults and checks)
        rels.push(Rel { oid: oid("tmp", &name), schema: TEMP.into(), name, kind: 'r', read_as_view: false, columns: table_columns(&meta, &mut read), key: meta.key.clone(), key_name: meta.key_name.clone(), sql: None, identity: Default::default(), constraints: vec![], checks: meta.checks.clone(), unproven: unproven_of(&meta), typed: held_types(&meta).collect(), comment: None, comments: BTreeMap::new(), rows: Some(0), bytes: 0 });
    }
    for (name, sql) in temp_views {
        rels.push(Rel { oid: oid("tmp", &name), schema: TEMP.into(), name, kind: 'v', read_as_view: false, columns: vec![], key: vec![], key_name: String::new(), sql: Some(sql), identity: Default::default(), constraints: vec![], checks: vec![], unproven: vec![], typed: BTreeMap::new(), comment: None, comments: BTreeMap::new(), rows: Some(0), bytes: 0 });
    }
    // Sequences (`sq/`): relations of their own, which an identity column counts by. One whose options
    // don't make sense (none can be made) is left out, and one of a column its reader may not see (`unseen`).
    let mut sequences = vec![];
    for (k, seq) in lake.cat.scan::<crate::seq::Sequence>("sq/", "sq0").await? {
        let Ok(shape) = crate::seq::shape(&seq.declared) else { continue };
        let name = &k[3..];
        if unseen.contains(name) {
            continue;
        }
        let (schema, short) = crate::text::split(name);
        sequences.push(SeqRel { oid: oid("sq", name), lake_name: name.into(), schema: schema.into(), name: short.into(), table: crate::seq::table_of(&seq).map(String::from), shape, last: seq.called.then_some(seq.last) });
    }
    let mut routines: Vec<(u32, String, String, crate::expander::Routine)> = lake.cat.scan::<crate::expander::Routine>("r/", "r0").await?.into_iter().map(|(k, r)| {
        let (s, n) = crate::text::split(&k[2..]);
        (oid("p", &k[2..]), s.to_string(), n.to_string(), r)
    }).collect();
    // What the session's path reads by a bare name, and by it each stored text said as that session reads it.
    let visible = {
        let relations = rels.iter().map(|r| (&r.schema, &r.name)).chain(sequences.iter().map(|q| (&q.schema, &q.name))).map(|of| (Fam::Relation, of));
        let all = relations.chain(types.iter().map(|t| (Fam::Type, (&t.schema, &t.name)))).chain(routines.iter().map(|(_, schema, name, _)| (Fam::Routine, (schema, name))));
        let path = [TEMP, "pg_catalog"].map(String::from).into_iter().chain(crate::path::schemas_here(lake, attached, scope)).collect();
        Visible::new(path, all.map(|(fam, (schema, name))| (fam, schema.as_str(), name.as_str())))
    };
    let public = |schema: &str| schema == crate::text::PUBLIC;
    let functions = routines.iter().filter(|(_, schema, ..)| public(schema)).map(|(_, _, name, _)| name.clone());
    let whole = texts.then(|| crate::path::Whole::new(lake, &visible, functions, types.iter().filter(|t| public(&t.schema)).map(|t| t.name.clone()), scope)).flatten();
    let mut indexes = vec![];
    for (k, mut i) in crate::index::every(lake).await? {
        let Some(r) = rels.iter().find(|r| r.oid == oid("r", &i.table)) else { continue };
        let meta = crate::write::entry_as_read(lake, None, &i.table).await?;
        if hidden.get(&r.oid).is_some_and(|gone| i.names_hidden(meta.as_deref(), |c| gone.iter().any(|g| g == c))) {
            continue; // (its definition would name a column its reader may not read, 11-09 audit M2)
        }
        let name = crate::text::split(&k).1.to_string();
        let at: Vec<i16> = i.keys.iter().map(|key| {
            let column = key.expr.strip_prefix('"').and_then(|e| e.strip_suffix('"')).filter(|c| !c.contains('"'));
            let named = column.map(|c| meta.as_ref().map_or(c, |m| m.name_of(c)));
            named.and_then(|c| r.columns.iter().position(|(n, ..)| n == c)).map_or(0, |p| p as i16 + 1)
        }).collect();
        let table = format!("{}.{}", crate::objects::ident(&r.schema), crate::objects::ident(&r.name));
        i.using.get_or_insert_with(|| "btree".into()); // (Postgres says the method of every index)
        if let Some(whole) = &whole {
            i.keys.iter_mut().map(|key| &mut key.expr).chain(i.predicate.as_mut()).for_each(|e| *e = whole.expr(e));
        }
        let def = crate::index::create_sql(&crate::objects::ident(&name), &table, &i, meta.as_deref());
        let (keys, options) = (crate::index::keys_sql(&i, meta.as_deref()), i.keys.iter().map(|key| key_option(&key.rest)).collect());
        indexes.push(PgIndex { oid: oid("ix", &k), schema: r.schema.clone(), name, table: r.oid, table_name: r.name.clone(), types: types_at(r, &at), at, keys, options, def, unique: false });
    }
    // An enforced UNIQUE is an index too, as Postgres makes one for it (`\d` lists it).
    for r in &rels {
        for c in r.constraints.iter().filter(|c| c.is_checked_unique()) {
            let at = at_of(r, &c.columns);
            indexes.push(PgIndex { oid: unique_index(r, c), schema: r.schema.clone(), name: c.name.clone(), table: r.oid, table_name: r.name.clone(), types: types_at(r, &at), at,
                keys: idents(&c.columns), options: vec![0; c.columns.len()], def: unique_def(&c.name, r, &c.columns), unique: true });
        }
    }
    let mut takes = vec![];
    for r in rels.iter_mut() {
        for (column, t, _, default) in r.columns.iter_mut() {
            let Some(d) = default else { continue };
            if let Some(whole) = &whole {
                *d = whole.expr(d);
            }
            let held = r.typed.get(column.as_str()).and_then(|(oid, _)| type_shown(&types, &visible, *oid, -1));
            let sequence = crate::seq::shown(d, |schema, name| !visible.hidden(Fam::Relation, schema, name));
            if sequence.is_some() {
                // (what it takes its numbers from, for `pg_depend`: by the text before, whose `s` is public's and not the path's)
                let from = crate::seq::named(d).into_iter().filter_map(|name| sequences.iter().find(|q| q.lake_name == name));
                takes.extend(from.map(|q| (default_oid(&r.schema, &r.name, column), q.oid)));
            }
            *d = sequence.unwrap_or_else(|| shown_default(d, t, held));
        }
        if let Some(whole) = &whole {
            r.checks.iter_mut().for_each(|(_, condition)| *condition = whole.expr(condition));
            r.sql = r.sql.take().map(|sql| whole.said(&sql, r.schema == TEMP));
        }
    }
    if let Some(whole) = &whole {
        for (.., r) in routines.iter_mut() {
            r.params.iter_mut().filter_map(|p| p.default.as_mut()).for_each(|d| *d = whole.expr(d));
            if r.is_expression() {
                r.body = whole.expr(&r.body); // (a string's is kept as it was written, as Postgres keeps one)
            }
        }
    }
    let database = crate::ddl::lake_name(lake);
    let mut databases = vec![database.clone()];
    databases.extend(lake.attached.read().unwrap().iter().map(|(n, _)| n.clone()));
    let mut all_schemas: Vec<(u32, String)> = vec![(11, "pg_catalog".into()), (13_000, "information_schema".into())];
    all_schemas.extend(schemas.iter().map(|s| (schema_oid(s), s.clone())));
    all_schemas.push((schema_oid(TEMP), TEMP.into()));
    Ok(Lakes { indexes, database, databases, user: user.into(), schemas: all_schemas, rels, sequences, types, routines, visible, takes, row_types: Default::default(), members, code: scope.shows_code(), others: vec![], functions: Arc::default(), activity: vec![], rights })
}

/// The other databases (`Other`) a statement over `information_schema` lists beside `here`, the one whose rows `lakes` gives:
/// this lake (under `USE` of another), each database attached and each database as it was at a moment (`ATTACH … AT`), as
/// the SQL door's listing session has them. Each is read as `lakes` reads this one, from its own catalog, so a table reads
/// the same here or attached: its uuid a uuid, its NOT NULL kept (L1, D2a's review). Rights as a read of it: a lake attached
/// by the grants naming its tables there (`name.t`), and none of its tables when its own sign-in refuses (`users::across`);
/// a moment's as its database's, its tables those made by then.
async fn others(lake: &Lake, here: &str, user: &str, columns: bool, texts: bool, scope: &crate::rights::Scope) -> Result<Vec<Other>> {
    let attached: Vec<(String, Arc<Lake>)> = lake.attached.read().unwrap().clone();
    let moments = crate::attach_at::all(lake).await?;
    if attached.is_empty() && moments.is_empty() {
        return Ok(vec![]);
    }
    // (its own schemas and relations, not this session's temporary ones, which are this lake's)
    let listed = |l: Lakes, name: &str, kept: &dyn Fn(&Rel) -> bool| Other {
        name: name.to_string(),
        schemas: l.schemas.into_iter().map(|(_, s)| s).filter(|s| !["pg_catalog", "information_schema", TEMP].contains(&s.as_str())).collect(),
        rels: l.rels.into_iter().filter(|r| r.schema != TEMP && kept(r)).collect(),
    };
    let home = crate::ddl::lake_name(lake);
    let mut out = vec![];
    if home != here {
        out.push(listed(lakes(lake, user, columns, false, texts, scope, None).await?, &home, &|_| true));
    }
    for (name, other) in attached.iter().filter(|(n, _)| n != here) {
        let open = crate::users::across(lake, other, name, scope).await.is_ok();
        out.push(listed(lakes(other, user, columns, false, texts, scope, Some(name)).await?, name, &|_| open));
    }
    // (a moment's tables and views as a read of them at it has them: the listing session registers each that was there then
    // and that its reader may read, read at the moment (`query::session_reading`, `past::table`, a view's `view_at` plan),
    // so each lists the columns that read gives; a column's own words (uuid, NOT NULL, an enum) kept where it was the same
    // then. L1's review of #1550: a column added since is in neither)
    let read = match moments.iter().any(|(n, _)| n != here) {
        true => Some(crate::query::session_for(lake, "SELECT * FROM information_schema.tables", "", None, scope).await?),
        false => None,
    };
    let same = |a: &DataType, b: &DataType| {
        let plain = |t: &DataType| match t {
            DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
            DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
            t => t.clone(),
        };
        plain(a) == plain(b)
    };
    for (name, m) in moments.iter().filter(|(n, _)| n != here) {
        let Ok(Some(of)) = crate::ddl::database(lake, &m.of).await else { continue };
        if !m.url.is_empty() && m.url != of.url {
            continue; // (another database attached under its name since: not the one it stood at, `query::session_reading`)
        }
        let Some(then) = read.as_ref().and_then(|c| c.catalog(name)) else { continue };
        let attached = (m.of != home).then_some(m.of.as_str());
        let mut l = lakes(&of, user, columns, false, texts, scope, attached).await?;
        let mut rels = vec![];
        for mut r in std::mem::take(&mut l.rels) {
            let Some(provider) = (match then.schema(&r.schema) {
                Some(s) => s.table(&r.name).await?,
                None => None,
            }) else {
                continue; // (not there then, or not its reader's)
            };
            let fields = provider.schema();
            let columns = fields.fields().iter().map(|f| match r.columns.iter().find(|c| c.0 == *f.name() && same(&c.1, f.data_type())) {
                Some(c) => c.clone(),
                None => {
                    r.typed.remove(f.name()); // (its type then, not the one it has now)
                    (f.name().clone(), f.data_type().clone(), !f.is_nullable(), None)
                }
            }).collect::<Vec<_>>();
            r.columns = columns;
            r.key.retain(|k| r.columns.iter().any(|c| c.0 == *k));
            rels.push(r);
        }
        l.rels = rels;
        out.push(listed(l, name, &|_| true));
    }
    out.order_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// A column's default as Postgres shows it, a string literal read as its column's type (`'a'` is `'a'::text`, an integer's `'18'`
/// is 18, a bigint's `'18'::bigint`): a tool that compares a schema with its own sees no change. `held`: the type its Arrow type
/// doesn't say (an enum, uuid, jsonb, VARCHAR(n)), whose literal is kept as the engine reads it (`'ok'::VARCHAR`, `pondra_jsonb('{}')`:
/// `pg_casts::rewrite`). Anything else is shown as written, a concatenation among them, and a literal of another type: a VARCHAR(5)'s
/// `'01'::INT` is 1, which `'01'::character varying` is not.
fn shown_default(d: &str, t: &DataType, held: Option<String>) -> String {
    static KEPT: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r"(?s)^(?:pondra_(\w+)\()?('(?:[^']|'')*')(?:\)|::(\w+))?$").expect("a regex"));
    if let Some(held) = held {
        let same = |t: regex::Match| ["text", "varchar", held.as_str()].iter().any(|own| t.as_str().eq_ignore_ascii_case(own));
        return KEPT.captures(d).filter(|c| c.get(1).or(c.get(3)).is_none_or(same)).map_or_else(|| d.to_string(), |c| format!("{}::{held}", &c[2]));
    }
    let inside = d.strip_prefix('\'').and_then(|x| x.strip_suffix('\''));
    let Some(value) = inside.filter(|x| !x.replace("''", "").contains('\'')).map(str::trim) else { return d.to_string() };
    let typed = || format_type(pg_of(t).0, -1).map_or_else(|| d.to_string(), |t| format!("{d}::{t}"));
    match t {
        DataType::Boolean => match value.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => "true".into(),
            "f" | "false" | "n" | "no" | "off" | "0" => "false".into(),
            _ => typed(),
        },
        DataType::Int32 | DataType::Decimal128(..) if value.starts_with(|c: char| c.is_ascii_digit()) => value.to_string(),
        DataType::Utf8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(..) | DataType::Date32 | DataType::Timestamp(..) => typed(),
        _ => d.to_string(),
    }
}

/// A CHECK constraint's oid: its table's, then its name (`ck` apart from the other constraints).
fn check_oid(r: &Rel, name: &str) -> u32 { oid("ck", &format!("{}.{}.{name}", r.schema, r.name)) }

/// The names of a table's CHECKs that are NOT VALID and not yet looked at (`TableMeta::check_unproven`).
fn unproven_of(m: &TableMeta) -> Vec<String> { m.checks.iter().filter(|(n, _)| m.check_unproven(n).is_some()).map(|(n, _)| n.clone()).collect() }

/// The lake's enum types (`types.rs`), read with the rest of the catalog: only for SQL that names it.
async fn enum_types(lake: &Lake) -> Result<Vec<EnumType>> {
    let all = lake.cat.scan::<crate::types::Type>("ty/", "ty0").await?;
    Ok(all.into_iter().map(|(k, t)| {
        let name = &k[3..]; // (the type's name as the lake has it: `schema.name`, or `name` in public)
        let (schema, short) = crate::text::split(name);
        EnumType { oid: enum_oid(name), array: oid("ta", name), schema: schema.into(), name: short.into(), labels: t.labels }
    }).collect())
}

// ---------------------------------------------------------------- tables

/// A catalog table's schema: its columns, each nullable, Postgres's `"char"` ones as one (`CHARS`), and its vectors (`VECTORS`).
fn catalog_schema(columns: &[(&str, DataType)]) -> Arc<Schema> {
    let field = |n: &str, t: &DataType| match VECTORS.iter().find(|v| v.0 == n) {
        _ if CHARS.contains(&n) && *t == TEXT => crate::pg_types::char_field(Field::new(n, t.clone(), true)),
        Some((_, mark)) if matches!(t, DataType::List(_)) => Field::new(n, t.clone(), true).with_metadata([(crate::column_types::MARK.to_string(), mark.to_string())].into()),
        _ => Field::new(n, t.clone(), true),
    };
    Arc::new(Schema::new(columns.iter().map(|(n, t)| field(n, t)).collect::<Vec<_>>()))
}

/// A catalog table made column by column, for the two with a row for each column of every relation (`columns` and
/// `pg_attribute`: 20,200 rows on a lake of 1,000 tables of 20 columns). Each value goes straight to its column's
/// builder, in the columns' order, a row after another; `table`'s rows box each one in a `ScalarValue` first, which cost
/// more than the rest of either table's making (12-10).
struct Cols {
    schema: Arc<Schema>,
    builders: Vec<Box<dyn datafusion::arrow::array::ArrayBuilder>>,
    at: usize,
}

impl Cols {
    fn new(columns: &[(&str, DataType)], rows: usize) -> Self {
        let builders = columns.iter().map(|(_, t)| datafusion::arrow::array::make_builder(t, rows)).collect();
        Cols { schema: catalog_schema(columns), builders, at: 0 }
    }

    /// The next column's value, by `put` on its builder (the column's type's: a value out of order is a bug of this file's,
    /// which every row shows).
    fn put<B: 'static>(&mut self, put: impl FnOnce(&mut B)) -> &mut Self {
        let b = self.builders[self.at].as_any_mut().downcast_mut::<B>().expect("a catalog column's value, in its columns' order");
        put(b);
        self.at = (self.at + 1) % self.builders.len();
        self
    }

    fn str(&mut self, v: &str) -> &mut Self { self.put(|b: &mut datafusion::arrow::array::StringBuilder| b.append_value(v)) }
    fn text(&mut self, v: Option<&str>) -> &mut Self { self.put(|b: &mut datafusion::arrow::array::StringBuilder| b.append_option(v)) }
    fn int2(&mut self, v: i16) -> &mut Self { self.put(|b: &mut datafusion::arrow::array::Int16Builder| b.append_value(v)) }
    fn int4(&mut self, v: Option<i32>) -> &mut Self { self.put(|b: &mut datafusion::arrow::array::Int32Builder| b.append_option(v)) }
    fn oid(&mut self, v: u32) -> &mut Self { self.put(|b: &mut datafusion::arrow::array::UInt32Builder| b.append_value(v)) }
    fn flag(&mut self, v: bool) -> &mut Self { self.put(|b: &mut datafusion::arrow::array::BooleanBuilder| b.append_value(v)) }
    /// A NULL list (an `…acl` or `…options` column).
    fn no_list(&mut self) -> &mut Self {
        self.put(|b: &mut datafusion::arrow::array::ListBuilder<Box<dyn datafusion::arrow::array::ArrayBuilder>>| b.append_null())
    }

    fn batch(mut self) -> Result<RecordBatch> {
        anyhow::ensure!(self.at == 0, "a catalog table's last row is {} values short", self.builders.len() - self.at);
        let arrays = self.builders.iter_mut().map(|b| b.finish()).collect();
        Ok(RecordBatch::try_new(self.schema, arrays)?)
    }

    fn table(self) -> Result<Arc<MemTable>> {
        let batch = self.batch()?;
        Ok(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))
    }
}

/// A table of `columns` (name, type) and `rows` (a NULL where a value is `ScalarValue::Null`).
fn table(columns: &[(&str, DataType)], rows: Vec<Vec<ScalarValue>>) -> Result<Arc<MemTable>> {
    let b = batch(columns, rows)?;
    Ok(Arc::new(MemTable::try_new(b.schema(), vec![vec![b]])?))
}

/// `rows` as one batch of a catalog table's `columns` (`table`).
fn batch(columns: &[(&str, DataType)], rows: Vec<Vec<ScalarValue>>) -> Result<RecordBatch> {
    // (a row of the wrong width would drop or shift values without a word: refused instead, naming the
    // table by its columns)
    if let Some(bad) = rows.iter().find(|r| r.len() != columns.len()) {
        let names: Vec<&str> = columns.iter().map(|(n, _)| *n).collect();
        anyhow::bail!("a catalog table's rows don't match its columns: {} columns ({}), a row of {}", columns.len(), names.join(", "), bad.len());
    }
    let schema = catalog_schema(columns);
    // (each row's values moved into its columns, and a value cast only where its type isn't its column's)
    let mut by_column: Vec<Vec<ScalarValue>> = columns.iter().map(|_| Vec::with_capacity(rows.len())).collect();
    for row in rows {
        for (column, v) in by_column.iter_mut().zip(row) {
            column.push(v);
        }
    }
    let arrays = columns.iter().zip(by_column).map(|((_, t), values)| {
        let values = values.into_iter().map(|v| match v {
            ScalarValue::Null => ScalarValue::try_from(t),
            v if v.data_type() == *t => Ok(v),
            v => v.cast_to(t),
        }).collect::<Result<Vec<_>, _>>()?;
        Ok(if values.is_empty() { new_null_array(t, 0) } else { ScalarValue::iter_to_array(values)? })
    }).collect::<Result<Vec<ArrayRef>>>()?;
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn o(v: u32) -> ScalarValue { ScalarValue::UInt32(Some(v)) }
fn s(v: impl Into<String>) -> ScalarValue { ScalarValue::Utf8(Some(v.into())) }
fn b(v: bool) -> ScalarValue { ScalarValue::Boolean(Some(v)) }
fn i2(v: i16) -> ScalarValue { ScalarValue::Int16(Some(v)) }
fn i4(v: i32) -> ScalarValue { ScalarValue::Int32(Some(v)) }
fn f4(v: f32) -> ScalarValue { ScalarValue::Float32(Some(v)) }
fn i8(v: i64) -> ScalarValue { ScalarValue::Int64(Some(v)) }
fn n() -> ScalarValue { ScalarValue::Null }
/// A timestamp with time zone, as `timestamptz` columns are typed.
fn timestamptz() -> DataType { DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())) }

/// Columns' places in a relation, numbered from 1 (0: not one of its columns).
fn at_of(r: &Rel, columns: &[String]) -> Vec<i16> { columns.iter().map(|c| r.columns.iter().position(|(n, ..)| n == c).map_or(0, |p| p as i16 + 1)).collect() }

/// The types of `r`'s columns numbered `at`, from 1 (0 for an expression: no column's).
fn types_at(r: &Rel, at: &[i16]) -> Vec<u32> {
    at.iter().map(|k| usize::try_from(k - 1).ok().and_then(|k| r.columns.get(k)).map_or(0, |(c, t, ..)| r.column_type(c, t).0)).collect()
}

/// Postgres 16's default btree operator classes of the types here, each its oid, its name, its family and the type it takes: what an
/// index's `indclass` says of its keys. Tools join `pg_opclass` to describe an index (Drizzle, Prisma, SQLAlchemy).
const OPCLASSES: &[(u32, &str, u32, u32)] = &[(1978, "int4_ops", 1976, 23), (1979, "int2_ops", 1976, 21), (1981, "oid_ops", 1989, 26), (3122, "date_ops", 434, 1082), (3123, "float8_ops", 1970, 701),
    (3124, "int8_ops", 1976, 20), (3125, "numeric_ops", 1988, 1700), (TEXT_OPS, "text_ops", 1994, 25), (3127, "timestamptz_ops", 434, 1184), (3128, "timestamp_ops", 434, 1114),
    (ARRAY_OPS, "array_ops", 397, 2277), (10002, "bit_ops", 423, 1560), (10003, "bool_ops", 424, 16), (10004, "bpchar_ops", 426, 1042), (10006, "bytea_ops", 428, 17), (10007, "char_ops", 429, 18),
    (10012, "float4_ops", 1970, 700), (10015, "inet_ops", 1974, 869), (10022, "interval_ops", 1982, 1186), (10038, "time_ops", 1996, 1083), (10065, "uuid_ops", 2968, 2950),
    (ENUM_OPS, "enum_ops", 3522, 3500), (10088, "jsonb_ops", 4033, 3802)];
const TEXT_OPS: u32 = 3126;
const ARRAY_OPS: u32 = 10_000;
const ENUM_OPS: u32 = 10_069;

/// The operator class of an index's key of type `typ` (`OPCLASSES`): any array's is one, any enum's another, and a varchar's is
/// text's, as in Postgres. So is an expression's, whose type isn't kept: most are of text (`lower(email)`).
fn operator_class(l: &Lakes, typ: u32) -> u32 {
    match OPCLASSES.iter().find(|c| c.3 == typ) {
        Some(class) => class.0,
        None if TYPES.iter().any(|t| t.5 != 0 && t.5 == typ) => ARRAY_OPS,
        None if l.enum_type(typ).is_some() => ENUM_OPS,
        None => TEXT_OPS,
    }
}

/// What `pg_indexam_has_property` says yes to of btree, and `pg_index_has_property` of a btree index.
const METHOD_HAS: &[&str] = &["can_order", "can_unique", "can_multi_col", "can_exclude", "can_include"];
const INDEX_HAS: &[&str] = &["clusterable", "index_scan", "bitmap_scan", "backward_scan"];

/// Yes to a property of `these`, in either case, and NULL to a word that is none, as Postgres answers.
fn has(these: &[&str], property: &str) -> Option<bool> { these.iter().any(|p| p.eq_ignore_ascii_case(property)).then_some(true) }

/// What `pg_index_column_has_property` says of a btree index's key whose order `option` is (`key_option`).
fn key_has(option: i16, property: &str) -> Option<bool> {
    let (descending, nulls_first) = (option & 1 != 0, option & 2 != 0);
    Some(match property.to_lowercase().as_str() {
        "asc" => !descending,
        "desc" => descending,
        "nulls_first" => nulls_first,
        "nulls_last" => !nulls_first,
        "orderable" | "returnable" | "search_array" | "search_nulls" => true,
        "distance_orderable" => false,
        _ => return None,
    })
}

fn yes_or_no(rows: impl Iterator<Item = Option<bool>>) -> ArrayRef { Arc::new(rows.collect::<datafusion::arrow::array::BooleanArray>()) }

/// The oid of a relation's row type: Postgres makes one with each table and view (`pg_class.reltype`, a `pg_type` of kind 'c'),
/// and none with an index or a sequence. Prisma takes no relation without one for a table.
fn row_type(r: &Rel) -> u32 { oid("rt", &format!("{}.{}", r.schema, r.name)) }

/// The oid of a key's own index.
fn key_index(r: &Rel) -> u32 { oid("i", &format!("{}.{}", r.schema, r.name)) }

/// The oid of a key's constraint.
fn key_oid(r: &Rel) -> u32 { oid("c", &format!("{}.{}", r.schema, r.name)) }

/// The oid of the index an enforced UNIQUE is held by.
fn unique_index(r: &Rel, c: &crate::constraints::Constraint) -> u32 { oid("uq", &format!("{}.{}.{}", r.schema, r.name, c.name)) }

/// The key or UNIQUE of `t` a foreign key of its `columns` refers to: the constraint's name, and its index's oid (0: one not
/// enforced has none).
fn unique_of(t: &Rel, columns: &[String]) -> Option<(String, u32)> {
    use crate::constraints::Kind;
    if !t.key.is_empty() && t.key == columns {
        return Some((t.key_called(), key_index(t)));
    }
    let c = t.constraints.iter().find(|c| c.kind != Kind::ForeignKey && c.columns == columns)?;
    Some((c.name.clone(), if c.is_checked_unique() { unique_index(t, c) } else { 0 }))
}

/// The columns of `t` a foreign key refers to: those it says, or `t`'s key.
fn referred_columns<'a>(t: &'a Rel, said: &'a [String]) -> &'a [String] { if said.is_empty() { &t.key } else { said } }

/// The relation a foreign key names, as the lake names tables (`schema.table`, or `table`).
fn referred<'a>(rels: &'a [Rel], name: &str) -> Option<&'a Rel> {
    let (schema, table) = crate::text::split(name);
    rels.iter().find(|r| r.kind != 'v' && r.schema == schema && r.name == table)
}

/// A constraint's oid: its table's, then its name.
fn constraint_oid(r: &Rel, c: &crate::constraints::Constraint) -> u32 { oid("cn", &format!("{}.{}.{}", r.schema, r.name, c.name)) }

fn i2s(v: &[i16]) -> ScalarValue { ScalarValue::List(ScalarValue::new_list_nullable(&v.iter().map(|x| i2(*x)).collect::<Vec<_>>(), &DataType::Int16)) }
fn texts<T: Clone + Into<String>>(v: &[T]) -> ScalarValue { ScalarValue::List(ScalarValue::new_list_nullable(&v.iter().map(|x| s(x.clone())).collect::<Vec<_>>(), &DataType::Utf8)) }

const OID: DataType = DataType::UInt32;
const TEXT: DataType = DataType::Utf8;
/// The catalog's columns of Postgres's `"char"`, sent as one (`pg_types::char_field`): pg_type's, which asyncpg reads as
/// bytes. (Other catalogs' kinds, `relkind` among them, go as text: no driver has needed them otherwise.)
const CHARS: &[&str] = &["typtype", "typcategory", "typdelim", "typalign", "typstorage"];
/// The catalog's columns of Postgres's int2vector and oidvector: lists here, marked as the type, whose subscripts count from 0
/// (`Rewriter`) and which an answer shows as Postgres prints them (`1 2`: `Shown`).
const VECTORS: &[(&str, &str)] = &[("indkey", "int2vector"), ("indoption", "int2vector"), ("stxkeys", "int2vector"), ("partattrs", "int2vector"), ("tgattr", "int2vector"),
    ("indclass", "oidvector"), ("indcollation", "oidvector"), ("proargtypes", "oidvector")];
const BOOL: DataType = DataType::Boolean;
const INT2: DataType = DataType::Int16;
const INT4: DataType = DataType::Int32;
const INT8: DataType = DataType::Int64;
fn list(t: DataType) -> DataType { DataType::List(Arc::new(Field::new("item", t, true))) }

/// The columns of `pg_stat_all_tables` (and `pg_stat_user_tables`), in Postgres's order.
fn stat_columns() -> Vec<(&'static str, DataType)> {
    vec![("relid", OID), ("schemaname", TEXT), ("relname", TEXT), ("seq_scan", INT8), ("last_seq_scan", timestamptz()), ("seq_tup_read", INT8), ("idx_scan", INT8),
        ("last_idx_scan", timestamptz()), ("idx_tup_fetch", INT8), ("n_tup_ins", INT8), ("n_tup_upd", INT8), ("n_tup_del", INT8), ("n_tup_hot_upd", INT8),
        ("n_tup_newpage_upd", INT8), ("n_live_tup", INT8), ("n_dead_tup", INT8), ("n_mod_since_analyze", INT8), ("n_ins_since_vacuum", INT8), ("last_vacuum", timestamptz()),
        ("last_autovacuum", timestamptz()), ("last_analyze", timestamptz()), ("last_autoanalyze", timestamptz()), ("vacuum_count", INT8), ("autovacuum_count", INT8),
        ("analyze_count", INT8), ("autoanalyze_count", INT8)]
}

/// How Postgres keeps a type's values by default (`typstorage`, and its columns' `attstorage`: pg_dump writes a SET STORAGE for a
/// column kept otherwise): numeric and inet apart from their rows once long, others of no fixed length compressed too, the rest plain.
fn storage(typ: u32, len: i16) -> &'static str {
    match typ {
        1700 | 869 => "m",
        22 | 30 => "p", // (int2vector, oidvector)
        _ if len == -1 => "x",
        _ => "p",
    }
}

/// `acldefault`'s kinds of object: the letters of what anyone holds on one, and of what its owner does (`acl.h`).
const ACL_DEFAULTS: &[(&str, &str, &str)] = &[("c", "", ""), ("r", "", "arwdDxt"), ("s", "", "rwU"), ("d", "Tc", "CTc"), ("f", "X", "X"), ("l", "U", "U"), ("L", "", "rw"), ("p", "", "sA"),
    ("n", "", "UC"), ("t", "", "C"), ("F", "", "U"), ("S", "", "U"), ("T", "U", "U")];

/// The role public is owned by in Postgres since 15, `pg_database_owner`, by its fixed oid: pg_dump writes nothing of a
/// public it finds as Postgres makes one (its owner, its privileges `PUBLIC_ACL`, its comment), and a restore of what it
/// wrote for any other asked for a superuser.
const DATABASE_OWNER: (u32, &str) = (6171, "pg_database_owner");
const PUBLIC_ACL: &[&str] = &["pg_database_owner=UC/pg_database_owner", "=U/pg_database_owner"];

/// The extension the `vector` type is a member of, as pgvector's is, so a dump holds no `CREATE TYPE` of it, which Postgres
/// refuses. Its oid is among Postgres's own (under 16384), which pg_dump leaves out: a VECTOR column is a `real[]` to every
/// client, so nothing in a dump needs pgvector where it is restored.
const VECTOR_EXTENSION: u32 = 14_000;

/// `plpgsql`'s oid, beside `VECTOR_EXTENSION`'s: a Rails schema dump writes `enable_extension "plpgsql"` for its row.
const PLPGSQL_EXTENSION: u32 = 13_999;

/// The roles `pg_roles` lists, as (oid, name, superuser, login): the session's user first, which may be no user of the
/// lake's (a token's, such as `admin`), then the lake's other users and roles the caller may see, and `DATABASE_OWNER`.
fn role_rows(l: &Lakes) -> Vec<(u32, String, bool, bool)> {
    let row = |m: &Member| (l.role_oid(&m.name), m.name.clone(), m.superuser, m.login);
    let (own, others): (Vec<&Member>, Vec<&Member>) = l.members.iter().partition(|m| m.name == l.user);
    let own = own.first().map_or_else(|| (l.role_oid(&l.user), l.user.clone(), l.user == "admin", true), |m| row(m));
    std::iter::once(own).chain(others.into_iter().map(row)).chain([(DATABASE_OWNER.0, DATABASE_OWNER.1.to_string(), false, false)]).collect()
}

fn tables(l: &Lakes, want: &dyn Fn(&str) -> bool) -> Result<Vec<(&'static str, Arc<MemTable>)>> {
    let owner = 10u32;
    let ns = |s: &str| schema_oid(s);
    let mut out = vec![];
    // (only the tables the statement names are built: a catalog query pays for what it reads)
    macro_rules! add {
        ($name:expr, $columns:expr, $rows:expr) => {
            if want($name) {
                out.push(($name, table($columns, $rows)?));
            }
        };
    }
    add!("pg_namespace", &[("oid", OID), ("nspname", TEXT), ("nspowner", OID), ("nspacl", list(TEXT))],
        l.schemas.iter().map(|(oid, name)| match *oid {
            2200 => vec![o(2200), s(name.clone()), o(DATABASE_OWNER.0), texts(PUBLIC_ACL)],
            oid => vec![o(oid), s(name.clone()), o(owner), n()],
        }).collect());
    // Relations: tables, views, materialized views, and each key's index.
    // (each table's rows are made only when the statement reads that table: any catalog query made every column's
    // rows before, 20,000 of them on a lake of 1,000 tables of 20 columns)
    let mut classes = vec![];
    if want("pg_class") {
        let linked = linked(l);
        for r in &l.rels {
            classes.push(vec![o(r.oid), s(r.name.clone()), o(ns(&r.schema)), o(row_type(r)), o(0), o(owner), o(if r.kind == 'v' { 0 } else { 2 }), o(r.oid), o(0), i4((r.bytes / 8192) as i32),
                f4(match r.rows { Some(rows) if r.kind != 'v' => rows as f32, _ => -1.0 }), i4(0), o(0), b(!r.key.is_empty() || l.indexes.iter().any(|i| i.table == r.oid)), b(false), s(if r.schema == TEMP { "t" } else { "p" }), s(r.kind.to_string()), i2(r.columns.len() as i16), i2(r.checks.len() as i16),
                b(r.kind == 'v'), b(linked.contains(&r.oid)), b(false), b(false), b(false), b(true), s("d"), b(false), o(0), o(0), o(0), n(), n(), n()]);
            if !r.key.is_empty() {
                classes.push(vec![o(oid("i", &format!("{}.{}", r.schema, r.name))), s(r.key_called()), o(ns(&r.schema)), o(0), o(0), o(owner), o(403), o(0), o(0), i4(1), f4(r.rows.map_or(-1.0, |rows| rows as f32)),
                    i4(0), o(0), b(false), b(false), s("p"), s("i"), i2(r.key.len() as i16), i2(0), b(false), b(false), b(false), b(false), b(false), b(true), s("n"), b(false), o(0), o(0), o(0), n(), n(), n()]);
            }
        }
        for i in &l.indexes {
            classes.push(vec![o(i.oid), s(i.name.clone()), o(ns(&i.schema)), o(0), o(0), o(owner), o(403), o(0), o(0), i4(1), f4(0.0),
                i4(0), o(0), b(false), b(false), s("p"), s("i"), i2(i.at.len() as i16), i2(0), b(false), b(false), b(false), b(false), b(false), b(true), s("n"), b(false), o(0), o(0), o(0), n(), n(), n()]);
        }
        // A sequence is a relation of kind 'S', with its three columns (last_value, log_cnt, is_called).
        for q in &l.sequences {
            classes.push(vec![o(q.oid), s(q.name.clone()), o(ns(&q.schema)), o(0), o(0), o(owner), o(0), o(q.oid), o(0), i4(0), f4(-1.0), i4(0), o(0), b(false), b(false), s("p"), s("S"), i2(3), i2(0),
                b(false), b(false), b(false), b(false), b(false), b(true), s("n"), b(false), o(0), o(0), o(0), n(), n(), n()]);
        }
        for (name, oid) in CATALOG {
            classes.push(vec![o(*oid), s(*name), o(11), o(0), o(0), o(owner), o(0), o(*oid), o(0), i4(0), f4(-1.0), i4(0), o(0), b(false), b(false), s("p"), s("v"), i2(0), i2(0),
                b(true), b(false), b(false), b(false), b(false), b(true), s("n"), b(false), o(0), o(0), o(0), n(), n(), n()]);
        }
    }
    add!("pg_class", &[("oid", OID), ("relname", TEXT), ("relnamespace", OID), ("reltype", OID), ("reloftype", OID), ("relowner", OID), ("relam", OID), ("relfilenode", OID),
        ("reltablespace", OID), ("relpages", INT4), ("reltuples", DataType::Float32), ("relallvisible", INT4), ("reltoastrelid", OID), ("relhasindex", BOOL), ("relisshared", BOOL),
        ("relpersistence", TEXT), ("relkind", TEXT), ("relnatts", INT2), ("relchecks", INT2), ("relhasrules", BOOL), ("relhastriggers", BOOL), ("relhassubclass", BOOL),
        ("relrowsecurity", BOOL), ("relforcerowsecurity", BOOL), ("relispopulated", BOOL), ("relreplident", TEXT), ("relispartition", BOOL), ("relrewrite", OID),
        ("relfrozenxid", OID), ("relminmxid", OID), ("relacl", list(TEXT)), ("reloptions", list(TEXT)), ("relpartbound", TEXT)], classes);
    // Columns (and their defaults), numbered from 1: a row for each column of every relation, made column by column (`Cols`).
    let attribute = [("attrelid", OID), ("attname", TEXT), ("atttypid", OID), ("attstattarget", INT4), ("attlen", INT2), ("attnum", INT2), ("attndims", INT4),
        ("attcacheoff", INT4), ("atttypmod", INT4), ("attbyval", BOOL), ("attalign", TEXT), ("attstorage", TEXT), ("attcompression", TEXT), ("attnotnull", BOOL), ("atthasdef", BOOL),
        ("atthasmissing", BOOL), ("attidentity", TEXT), ("attgenerated", TEXT), ("attisdropped", BOOL), ("attislocal", BOOL), ("attinhcount", INT4), ("attcollation", OID),
        ("attacl", list(TEXT)), ("attoptions", list(TEXT)), ("attfdwoptions", list(TEXT)), ("attmissingval", TEXT)];
    let (mut attrs, mut defs) = (Cols::new(&attribute, if want("pg_attribute") { l.rels.iter().map(|r| r.columns.len() + r.key.len()).chain(l.indexes.iter().map(|i| i.at.len())).sum() } else { 0 }), vec![]);
    if want("pg_attribute") || want("pg_attrdef") {
        for r in &l.rels {
            for (i, (name, t, not_null, default)) in r.columns.iter().enumerate() {
                let (typ, typmod, len) = r.column_type(name, t);
                let not_null = *not_null || r.key.contains(name);
                let identity = r.identity_of(name).map_or("", |i| if i.always { "a" } else { "d" });
                attrs.oid(r.oid).str(name).oid(typ).int4(Some(-1)).int2(len).int2(i as i16 + 1).int4(Some(0)).int4(Some(-1)).int4(Some(typmod)).flag(len > 0 && len <= 8)
                    .str("i").str(storage(typ, len)).str("").flag(not_null).flag(default.is_some()).flag(false).str(identity).str("").flag(false).flag(true)
                    .int4(Some(0)).oid(if matches!(typ, 25 | 1043) { 100 } else { 0 }).no_list().no_list().no_list().text(None);
                if let Some(d) = default {
                    defs.push(vec![o(default_oid(&r.schema, &r.name, name)), o(r.oid), i2(i as i16 + 1), s(d.clone())]);
                }
            }
        }
        // An index has its keys as its columns (numbered from 1 within it): ODBC's primary keys and psql's `\d` of an index read them.
        let keys = l.rels.iter().filter(|r| !r.key.is_empty()).map(|r| (key_index(r), r, at_of(r, &r.key)));
        let made = l.indexes.iter().filter_map(|i| Some((i.oid, l.rels.iter().find(|r| r.oid == i.table)?, i.at.clone())));
        for (index, r, at) in keys.chain(made) {
            for (i, k) in at.iter().enumerate() {
                // (an expression, no column of the table's: its type is not kept, so none is said)
                let (name, (typ, typmod, len)) = match usize::try_from(k - 1).ok().and_then(|k| r.columns.get(k)) {
                    Some((c, t, ..)) => (c.as_str(), r.column_type(c, t)),
                    None => ("expr", (0, -1, -1)),
                };
                attrs.oid(index).str(name).oid(typ).int4(Some(-1)).int2(len).int2(i as i16 + 1).int4(Some(0)).int4(Some(-1)).int4(Some(typmod)).flag(len > 0 && len <= 8)
                    .str("i").str(storage(typ, len)).str("").flag(false).flag(false).flag(false).str("").str("").flag(false).flag(true)
                    .int4(Some(0)).oid(0).no_list().no_list().no_list().text(None);
            }
        }
    }
    if want("pg_attribute") {
        out.push(("pg_attribute", attrs.table()?));
    }
    add!("pg_attrdef", &[("oid", OID), ("adrelid", OID), ("adnum", INT2), ("adbin", TEXT)], defs);
    // COMMENT ON: a relation's (objsubid 0) and a column's (its number), all of pg_class (oid 1259).
    let mut described = vec![];
    if want("pg_description") {
        described.push(vec![o(2200), o(2615), i4(0), s("standard public schema")]);
        for r in &l.rels {
            described.extend(r.comment.iter().map(|c| vec![o(r.oid), o(1259), i4(0), s(c.clone())]));
            described.extend(r.columns.iter().enumerate().filter_map(|(i, (c, ..))| Some(vec![o(r.oid), o(1259), i4(i as i32 + 1), s(r.comments.get(c)?.clone())])));
        }
    }
    add!("pg_description", &[("objoid", OID), ("classoid", OID), ("objsubid", INT4), ("description", TEXT)], described);
    // Types, and an array type for each.
    // (The functions by Postgres's own names: drivers such as ADBC's pick a type's binary format by
    // its `typreceive`. Newer types' names have an underscore.)
    let fun = |t: &PgType, f: &str| s(type_function(t, f));
    // (the subscript, modifier and analyze functions are `-`: none, as Postgres says of a type without one)
    let mut types: Vec<Vec<ScalarValue>> = TYPES.iter().map(|t| vec![o(t.0), s(t.1), o(schema(t.0)), o(owner), i2(t.3), b(t.3 > 0 && t.3 <= 8), s(if t.4 == 'P' { "p" } else { "b" }), s(t.4.to_string()),
        b(false), b(true), s(","), o(0), s("-"), o(0), o(t.5), fun(t, "in"), fun(t, "out"), fun(t, "recv"), fun(t, "send"), s("-"), s("-"), s("-"), o(0), i4(-1), b(false), i4(0),
        o(if matches!(t.0, 25 | 1043 | 1042 | 19) { 100 } else { 0 }), n(), n(), s("i"), s(storage(t.0, t.3)), n()]).collect();
    types.extend(arrays().map(|(oid, name, _, elem)| vec![o(oid), s(name), o(schema(oid)), o(owner), i2(-1), b(false), s("b"), s("A"), b(false), b(true), s(","), o(0), s("-"), o(elem), o(0), s("array_in"),
        s("array_out"), s("array_recv"), s("array_send"), s("-"), s("-"), s("-"), o(0), i4(-1), b(false), i4(0), o(0), n(), n(), s("i"), s("x"), n()]));
    // Enum types: a row of type 'e' and its array's, and a row in pg_enum for each label, in order.
    let mut labels = vec![];
    for t in &l.types {
        types.push(vec![o(t.oid), s(t.name.clone()), o(schema_oid(&t.schema)), o(owner), i2(ENUM_LENGTH), b(true), s("e"), s("E"), b(false), b(true), s(","), o(0), s("-"), o(0), o(t.array),
            s("enum_in"), s("enum_out"), s("enum_recv"), s("enum_send"), s("-"), s("-"), s("-"), o(0), i4(-1), b(false), i4(0), o(0), n(), n(), s("i"), s("p"), n()]);
        types.push(vec![o(t.array), s(format!("_{}", t.name)), o(schema_oid(&t.schema)), o(owner), i2(-1), b(false), s("b"), s("A"), b(false), b(true), s(","), o(0), s("-"), o(t.oid), o(0),
            s("array_in"), s("array_out"), s("array_recv"), s("array_send"), s("-"), s("-"), s("-"), o(0), i4(-1), b(false), i4(0), o(0), n(), n(), s("i"), s("x"), n()]);
        labels.extend(t.labels.iter().enumerate().map(|(i, label)| vec![o(oid("ev", &format!("{}/{label}", t.oid))), o(t.oid), f4(i as f32 + 1.0), s(label.clone())]));
    }
    add!("pg_enum", &[("oid", OID), ("enumtypid", OID), ("enumsortorder", DataType::Float32), ("enumlabel", TEXT)], labels);
    if want("pg_type") {
        let columns = [("oid", OID), ("typname", TEXT), ("typnamespace", OID), ("typowner", OID), ("typlen", INT2), ("typbyval", BOOL), ("typtype", TEXT), ("typcategory", TEXT),
            ("typispreferred", BOOL), ("typisdefined", BOOL), ("typdelim", TEXT), ("typrelid", OID), ("typsubscript", TEXT), ("typelem", OID), ("typarray", OID), ("typinput", TEXT), ("typoutput", TEXT),
            ("typreceive", TEXT), ("typsend", TEXT), ("typmodin", TEXT), ("typmodout", TEXT), ("typanalyze", TEXT), ("typbasetype", OID), ("typtypmod", INT4), ("typnotnull", BOOL), ("typndims", INT4),
            ("typcollation", OID), ("typdefaultbin", TEXT), ("typdefault", TEXT), ("typalign", TEXT), ("typstorage", TEXT), ("typacl", list(TEXT))];
        // (each relation's row type, made column by column: a driver reads this table as it connects, whatever the lake holds.
        // No type is an array of one here, so `typarray` is 0)
        let mut rows = Cols::new(&columns, l.rels.len());
        for r in &l.rels {
            rows.oid(row_type(r)).str(&r.name).oid(ns(&r.schema)).oid(owner).int2(-1).flag(false).str("c").str("C").flag(false).flag(true).str(",").oid(r.oid).str("-").oid(0).oid(0)
                .str("record_in").str("record_out").str("record_recv").str("record_send").str("-").str("-").str("-").oid(0).int4(Some(-1)).flag(false).int4(Some(0)).oid(0)
                .text(None).text(None).str("d").str("x").no_list();
        }
        let (types, rows) = (batch(&columns, types)?, rows.batch()?);
        out.push(("pg_type", Arc::new(MemTable::try_new(types.schema(), vec![vec![types, rows]])?)));
    }
    // Keys: an index and a constraint for each keyed table.
    let (mut indexes, mut constraints) = (vec![], vec![]);
    if want("pg_index") || want("pg_constraint") {
        let classes = |types: &[u32]| ScalarValue::List(ScalarValue::new_list_nullable(&types.iter().map(|t| o(operator_class(l, *t))).collect::<Vec<_>>(), &OID));
        for r in l.rels.iter().filter(|r| !r.key.is_empty()) {
            let at: Vec<i16> = r.key.iter().filter_map(|k| r.columns.iter().position(|(c, ..)| c == k).map(|i| i as i16 + 1)).collect();
            let full = format!("{}.{}", r.schema, r.name);
            indexes.push(vec![o(oid("i", &full)), o(r.oid), i2(at.len() as i16), i2(at.len() as i16), b(true), b(false), b(true), b(false), b(true), b(false), b(true), b(false), b(true), b(true), b(false), i2s(&at), ScalarValue::List(ScalarValue::new_list_nullable(&at.iter().map(|_| o(0)).collect::<Vec<_>>(), &OID)),
                classes(&types_at(r, &at)), i2s(&at.iter().map(|_| 0).collect::<Vec<_>>()), n(), n()]);
            // (a materialized view's key says no index: Postgres's have an index and no key, so pg_dump writes that alone)
            let by = if r.kind == 'm' { 0 } else { oid("i", &full) };
            constraints.push(vec![o(oid("c", &full)), s(r.key_called()), o(ns(&r.schema)), s("p"), b(false), b(false), b(true), o(r.oid), o(0), o(by), o(0), o(0), s(" "), s(" "), s(" "),
                b(true), i4(0), b(true), i2s(&at), n(), n(), n(), n(), n(), n(), n(), b(true)]);
        }
        for i in &l.indexes {
            let each = |v: ScalarValue| ScalarValue::List(ScalarValue::new_list_nullable(&i.at.iter().map(|_| v.clone()).collect::<Vec<_>>(), &OID));
            indexes.push(vec![o(i.oid), o(i.table), i2(i.at.len() as i16), i2(i.at.len() as i16), b(i.unique), b(false), b(false), b(false), b(true), b(false), b(true), b(false), b(true), b(true), b(false), i2s(&i.at), each(o(0)),
                classes(&i.types), i2s(&i.options), n(), n()]);
        }
        for r in &l.rels {
            for (name, cond) in &r.checks {
                // (the columns its condition names, by their words: Postgres keeps them as `conkey`)
                let reads: Vec<String> = r.columns.iter().map(|(c, ..)| c.clone()).filter(|c| cond.split(|ch: char| !(ch.is_alphanumeric() || ch == '_')).any(|w| w == c)).collect();
                constraints.push(vec![o(check_oid(r, name)), s(name.clone()), o(ns(&r.schema)), s("c"), b(false), b(false), b(!r.unproven.contains(name)), o(r.oid), o(0), o(0), o(0), o(0), s(" "), s(" "), s(" "),
                    b(true), i4(0), b(true), i2s(&at_of(r, &reads)), n(), n(), n(), n(), n(), n(), s(cond.clone()), b(true)]);
            }
        }
        for r in &l.rels {
            for c in r.listed_constraints() {
                let to = c.references.as_ref().and_then(|(t, cols)| referred(&l.rels, t).map(|t| (t, referred_columns(t, cols))));
                // (a foreign key's index is the one it is checked by, on the table it names: pgjdbc's `getImportedKeys` joins on it)
                let (kind, index) = match c.kind {
                    crate::constraints::Kind::Unique => ("u", if c.enforced { unique_index(r, c) } else { 0 }),
                    crate::constraints::Kind::PrimaryKey => ("p", 0),
                    crate::constraints::Kind::ForeignKey => ("f", to.and_then(|(t, cols)| unique_of(t, cols)).map_or(0, |u| u.1)),
                };
                let to_cols = to.map_or_else(n, |(t, cols)| i2s(&at_of(t, cols)));
                let foreign = c.kind == crate::constraints::Kind::ForeignKey;
                constraints.push(vec![o(constraint_oid(r, c)), s(c.name.clone()), o(ns(&r.schema)), s(kind), b(c.held.deferrable()), b(c.held.deferred()), b(c.enforced && !c.held.unproven), o(r.oid), o(0), o(index), o(0), o(to.map_or(0, |(t, _)| t.oid)),
                    s(if foreign { c.held.on_update.letter() } else { " " }), s(if foreign { c.held.on_delete.letter() } else { " " }), s(match (foreign, c.full) { (false, _) => " ", (true, true) => "f", (true, false) => "s" }), b(true), i4(0), b(true), i2s(&at_of(r, &c.columns)), if foreign { to_cols } else { n() }, n(), n(), n(), n(), n(), n(), b(c.enforced)]);
            }
        }
    }
    add!("pg_index", &[("indexrelid", OID), ("indrelid", OID), ("indnatts", INT2), ("indnkeyatts", INT2), ("indisunique", BOOL), ("indnullsnotdistinct", BOOL), ("indisprimary", BOOL), ("indisexclusion", BOOL),
        ("indimmediate", BOOL), ("indisclustered", BOOL), ("indisvalid", BOOL), ("indcheckxmin", BOOL), ("indisready", BOOL), ("indislive", BOOL), ("indisreplident", BOOL),
        ("indkey", list(INT2)), ("indcollation", list(OID)), ("indclass", list(OID)), ("indoption", list(INT2)), ("indexprs", TEXT), ("indpred", TEXT)], indexes);
    add!("pg_constraint", &[("oid", OID), ("conname", TEXT), ("connamespace", OID), ("contype", TEXT), ("condeferrable", BOOL), ("condeferred", BOOL), ("convalidated", BOOL),
        ("conrelid", OID), ("contypid", OID), ("conindid", OID), ("conparentid", OID), ("confrelid", OID), ("confupdtype", TEXT), ("confdeltype", TEXT), ("confmatchtype", TEXT),
        ("conislocal", BOOL), ("coninhcount", INT4), ("connoinherit", BOOL), ("conkey", list(INT2)), ("confkey", list(INT2)), ("conpfeqop", list(OID)), ("conppeqop", list(OID)),
        ("conffeqop", list(OID)), ("confdelsetcols", list(INT2)), ("conexclop", list(OID)), ("conbin", TEXT), ("conenforced", BOOL)], constraints);
    add!("pg_opclass", &[("oid", OID), ("opcmethod", OID), ("opcname", TEXT), ("opcnamespace", OID), ("opcowner", OID), ("opcfamily", OID), ("opcintype", OID), ("opcdefault", BOOL), ("opckeytype", OID)],
        OPCLASSES.iter().map(|(oid, name, family, of)| vec![o(*oid), o(403), s(*name), o(11), o(owner), o(*family), o(*of), b(true), o(0)]).collect());
    // Sequences: their type and options, as `seq::shape` works them out (Postgres's oids for the types).
    let sequence_rows = l.sequences.iter().map(|q| {
        let typ = match q.shape.as_type { "SMALLINT" => 21, "INTEGER" => 23, _ => 20 };
        vec![o(q.oid), o(typ), ScalarValue::Int64(Some(q.shape.start)), ScalarValue::Int64(Some(q.shape.increment)), ScalarValue::Int64(Some(q.shape.max)),
            ScalarValue::Int64(Some(q.shape.min)), ScalarValue::Int64(Some(q.shape.cache)), b(q.shape.cycle)]
    }).collect();
    add!("pg_sequence", &[("seqrelid", OID), ("seqtypid", OID), ("seqstart", INT8), ("seqincrement", INT8), ("seqmax", INT8), ("seqmin", INT8), ("seqcache", INT8), ("seqcycle", BOOL)], sequence_rows);
    add!("pg_depend", &[("classid", OID), ("objid", OID), ("objsubid", INT4), ("refclassid", OID), ("refobjid", OID), ("refobjsubid", INT4), ("deptype", TEXT)], depends(l));
    // (a view is its rule in Postgres, one named `_RETURN`: its query is `pg_get_viewdef`'s to say)
    add!("pg_rewrite", &[("oid", OID), ("rulename", TEXT), ("ev_class", OID), ("ev_type", TEXT), ("ev_enabled", TEXT), ("is_instead", BOOL), ("ev_qual", TEXT), ("ev_action", TEXT)],
        l.rels.iter().filter(|r| r.kind != 'r').map(|r| vec![o(rule_oid(r)), s("_RETURN"), o(r.oid), s("1"), s("O"), b(true), s("<>"), n()]).collect());
    // Statistics of each table and materialized view. Pondra keeps no counts but its rows, and BI tools
    // size a table by `n_live_tup`; both views list the same rows. (A temporary table is no one's.)
    let mut stats: Vec<Vec<ScalarValue>> = vec![];
    if want("pg_stat_user_tables") || want("pg_stat_all_tables") {
        stats = l.rels.iter().filter(|r| matches!(r.kind, 'r' | 'm') && r.schema != TEMP).map(|r| vec![o(r.oid), s(r.schema.clone()), s(r.name.clone()),
            i8(0), n(), i8(0), i8(0), n(), i8(0), i8(0), i8(0), i8(0), i8(0), i8(0), r.rows.map_or_else(n, |rows| i8(rows as i64)), i8(0), i8(0), i8(0), n(), n(), n(), n(), i8(0), i8(0), i8(0), i8(0)]).collect();
    }
    add!("pg_stat_user_tables", &stat_columns(), stats.clone());
    add!("pg_stat_all_tables", &stat_columns(), stats);
    // Statistics of each index, whose scans aren't counted.
    let mut stats: Vec<Vec<ScalarValue>> = vec![];
    if want("pg_stat_user_indexes") || want("pg_stat_all_indexes") {
        let row = |table: u32, index: u32, schema: &str, of: &str, name: String| vec![o(table), o(index), s(schema), s(of), s(name), i8(0), n(), i8(0), i8(0)];
        stats = l.rels.iter().filter(|r| !r.key.is_empty() && r.schema != TEMP).map(|r| row(r.oid, key_index(r), &r.schema, &r.name, r.key_called()))
            .chain(l.indexes.iter().map(|i| row(i.table, i.oid, &i.schema, &i.table_name, i.name.clone()))).collect();
    }
    let index_stats = [("relid", OID), ("indexrelid", OID), ("schemaname", TEXT), ("relname", TEXT), ("indexrelname", TEXT), ("idx_scan", INT8), ("last_idx_scan", timestamptz()), ("idx_tup_read", INT8), ("idx_tup_fetch", INT8)];
    add!("pg_stat_user_indexes", &index_stats, stats.clone());
    add!("pg_stat_all_indexes", &index_stats, stats);
    add!("pg_sequences", &[("schemaname", TEXT), ("sequencename", TEXT), ("sequenceowner", TEXT), ("data_type", TEXT), ("start_value", INT8), ("min_value", INT8),
        ("max_value", INT8), ("increment_by", INT8), ("cycle", BOOL), ("cache_size", INT8), ("last_value", INT8)],
        l.sequences.iter().map(|q| vec![s(q.schema.clone()), s(q.name.clone()), s(l.user.clone()), s(match q.shape.as_type { "SMALLINT" => "smallint", "INTEGER" => "integer", _ => "bigint" }),
            i8(q.shape.start), i8(q.shape.min), i8(q.shape.max), i8(q.shape.increment), b(q.shape.cycle), i8(q.shape.cache),
            q.last.filter(|_| crate::seq::read_by(&l.rights.own, l.rights.attached.as_deref(), l.rights.takers(q.oid))).map_or_else(n, i8)]).collect());
    // The views Postgres builds over those.
    let rel_rows = |kind: char| l.rels.iter().filter(move |r| r.kind == kind);
    add!("pg_tables", &[("schemaname", TEXT), ("tablename", TEXT), ("tableowner", TEXT), ("tablespace", TEXT), ("hasindexes", BOOL), ("hasrules", BOOL), ("hastriggers", BOOL), ("rowsecurity", BOOL)],
        {
            let linked = linked(l);
            rel_rows('r').map(|r| vec![s(r.schema.clone()), s(r.name.clone()), s(l.user.clone()), n(), b(!r.key.is_empty()), b(false), b(linked.contains(&r.oid)), b(false)]).collect()
        });
    let mut listed: Vec<Vec<ScalarValue>> = l.rels.iter().filter(|r| !r.key.is_empty()).map(|r| {
        let index = r.key_called();
        vec![s(r.schema.clone()), s(r.name.clone()), s(index.clone()), n(), s(unique_def(&index, r, &r.key))]
    }).collect();
    listed.extend(l.indexes.iter().map(|i| vec![s(i.schema.clone()), s(i.table_name.clone()), s(i.name.clone()), n(), s(i.def.clone())]));
    add!("pg_indexes", &[("schemaname", TEXT), ("tablename", TEXT), ("indexname", TEXT), ("tablespace", TEXT), ("indexdef", TEXT)], listed);
    // (a view's or materialized view's definition is NULL where a caller may not see its code, as `pg_get_viewdef` is)
    add!("pg_views", &[("schemaname", TEXT), ("viewname", TEXT), ("viewowner", TEXT), ("definition", TEXT)],
        rel_rows('v').map(|r| vec![s(r.schema.clone()), s(r.name.clone()), s(l.user.clone()), r.definition().map_or_else(n, s)]).collect());
    add!("pg_matviews", &[("schemaname", TEXT), ("matviewname", TEXT), ("matviewowner", TEXT), ("tablespace", TEXT), ("hasindexes", BOOL), ("ispopulated", BOOL), ("definition", TEXT)],
        rel_rows('m').map(|r| vec![s(r.schema.clone()), s(r.name.clone()), s(l.user.clone()), n(), b(!r.key.is_empty() || l.indexes.iter().any(|i| i.table == r.oid)), b(true), r.definition().map_or_else(n, s)]).collect());
    // (the lake's functions and procedures, the type functions a driver joins on by name, then the built-ins (`Functions`),
    // less any the lake's own row says)
    if want("pg_proc") {
        let own = batch(&proc_columns(), l.routines.iter().map(|(oid, schema, name, r)| {
            use crate::expander::Kind;
            let kind = match r.kind { Kind::Procedure => "p", _ => "f" };
            let lang = if r.language == "python" { 13_000 } else { 14 };
            let rettype = match r.kind { Kind::Procedure => 2278, Kind::Table => 2249, Kind::Macro => r.returns.as_deref().map_or(25, |t| sql_oid(l, t)) };
            let args: Vec<ScalarValue> = r.params.iter().map(|p| o(p.ty.as_deref().map_or(25, |t| sql_oid(l, t)))).collect();
            let names: Vec<String> = r.params.iter().map(|p| p.named().unwrap_or_default().to_string()).collect();
            let names = if names.iter().any(|name| !name.is_empty()) { texts(&names) } else { n() }; // (NULL where none has one, as in Postgres: pgjdbc says `$1` then)
            let volatility = match r.with.volatility.as_deref() { Some("immutable") => "i", Some("stable") => "s", _ => "v" };
            vec![o(*oid), s(name.clone()), o(schema_oid(schema)), o(owner), o(lang), f4(100.0), f4(if r.kind == Kind::Table { 1000.0 } else { 0.0 }), o(0), s("-"), s(kind), b(false), b(false), b(r.with.strict),
                b(r.kind == Kind::Table), s(volatility), s("u"), i2(r.params.len() as i16), i2(r.params.iter().filter(|p| p.default.is_some()).count() as i16), o(rettype),
                ScalarValue::List(ScalarValue::new_list_nullable(&args, &OID)), n(), n(), names, n(), n(), if l.code { s(r.body.clone()) } else { n() }, n(), n(), n(), n()]
        }).chain(type_functions().into_iter().map(|f| vec![o(oid("tf", &f)), s(f.clone()), o(11), o(10), o(12), f4(1.0), f4(0.0), o(0), s("-"), s("f"), b(false), b(false), b(true),
            b(false), s("i"), s("s"), i2(1), i2(0), o(0), ScalarValue::List(ScalarValue::new_list_nullable(&[o(0)], &OID)), n(), n(), n(), n(), n(), s(f), n(), n(), n(), n()])).collect())?;
        let names = l.routines.iter().map(|(_, _, name, _)| name.clone()).collect();
        out.push(("pg_proc", Arc::new(MemTable::try_new(own.schema(), vec![vec![own, without(&l.functions.proc, 1, &names)?]])?)));
    }
    add!("pg_database", &[("oid", OID), ("datname", TEXT), ("datdba", OID), ("encoding", INT4), ("datlocprovider", TEXT), ("datistemplate", BOOL), ("datallowconn", BOOL),
        ("datconnlimit", INT4), ("datfrozenxid", OID), ("datminmxid", OID), ("dattablespace", OID), ("datcollate", TEXT), ("datctype", TEXT), ("daticulocale", TEXT), ("daticurules", TEXT),
        ("datcollversion", TEXT), ("datacl", list(TEXT))],
        l.databases.iter().map(|d| vec![o(l.database_oid(d)), s(d.clone()), o(owner), i4(6), s("c"), b(false), b(true), i4(-1), o(0), o(0), o(1663), s("C.UTF-8"), s("C.UTF-8"), n(), n(), n(), n()]).collect());
    let roles = role_rows(l);
    add!("pg_roles", &[("oid", OID), ("rolname", TEXT), ("rolsuper", BOOL), ("rolinherit", BOOL), ("rolcreaterole", BOOL), ("rolcreatedb", BOOL), ("rolcanlogin", BOOL),
        ("rolreplication", BOOL), ("rolconnlimit", INT4), ("rolpassword", TEXT), ("rolvaliduntil", TEXT), ("rolbypassrls", BOOL), ("rolconfig", list(TEXT))],
        roles.iter().map(|(oid, name, sup, login)| vec![o(*oid), s(name.clone()), b(*sup), b(true), b(*sup), b(*sup), b(*login), b(false), i4(-1), s("********"), n(), b(false), n()]).collect());
    add!("pg_user", &[("usename", TEXT), ("usesysid", OID), ("usecreatedb", BOOL), ("usesuper", BOOL), ("userepl", BOOL), ("usebypassrls", BOOL), ("passwd", TEXT), ("valuntil", TEXT), ("useconfig", list(TEXT))],
        roles.iter().filter(|r| r.3).map(|(oid, name, sup, _)| vec![s(name.clone()), o(*oid), b(*sup), b(*sup), b(false), b(false), s("********"), n(), n()]).collect());
    // Memberships: one row per role of each member, the role's oid even when the role isn't listed.
    let memberships: Vec<Vec<ScalarValue>> = l.members.iter().flat_map(|m| m.roles.iter().map(move |r| {
        vec![o(oid("am", &format!("{}/{r}", m.name))), o(l.role_oid(r)), o(l.role_oid(&m.name)), o(owner), b(false), b(true), b(true)]
    })).collect();
    add!("pg_auth_members", &[("oid", OID), ("roleid", OID), ("member", OID), ("grantor", OID), ("admin_option", BOOL), ("inherit_option", BOOL), ("set_option", BOOL)], memberships);
    // (boot_val and reset_val are the setting: nothing here changes it from its default)
    let clients = crate::env::text("PONDRA_MAX_CONNECTIONS"); // (the one of them that is worked out)
    add!("pg_settings", &[("name", TEXT), ("setting", TEXT), ("unit", TEXT), ("category", TEXT), ("short_desc", TEXT), ("extra_desc", TEXT), ("context", TEXT), ("vartype", TEXT),
        ("source", TEXT), ("min_val", TEXT), ("max_val", TEXT), ("enumvals", list(TEXT)), ("boot_val", TEXT), ("reset_val", TEXT), ("sourcefile", TEXT), ("sourceline", INT4), ("pending_restart", BOOL)],
        SETTINGS.iter().copied().chain([("max_connections", clients.as_str())]).map(|(k, v)| vec![s(k), s(v), n(), s("Pondra"), s(""), n(), s("user"), s("string"), s("default"), n(), n(), n(), s(v), s(v), n(), n(), b(false)]).collect());
    add!("pg_am", &[("oid", OID), ("amname", TEXT), ("amhandler", TEXT), ("amtype", TEXT)], vec![vec![o(2), s("heap"), s("heap_tableam_handler"), s("t")], vec![o(403), s("btree"), s("bthandler"), s("i")]]);
    add!("pg_tablespace", &[("oid", OID), ("spcname", TEXT), ("spcowner", OID), ("spcacl", list(TEXT)), ("spcoptions", list(TEXT))], vec![vec![o(1663), s("pg_default"), o(owner), n(), n()]]);
    // (no validator or inline handler here, and no privileges set: their OIDs are 0 and the list NULL)
    add!("pg_language", &[("oid", OID), ("lanname", TEXT), ("lanowner", OID), ("lanispl", BOOL), ("lanpltrusted", BOOL), ("lanplcallfoid", OID), ("laninline", OID),
        ("lanvalidator", OID), ("lanacl", list(TEXT))],
        vec![vec![o(12), s("internal"), o(owner), b(false), b(false), o(0), o(0), o(0), n()], vec![o(14), s("sql"), o(owner), b(false), b(true), o(0), o(0), o(0), n()],
            vec![o(13_000), s("python"), o(owner), b(true), b(false), o(0), o(0), o(0), n()]]);
    add!("pg_stat_activity", &[("datid", OID), ("datname", TEXT), ("pid", INT4), ("leader_pid", INT4), ("usesysid", OID), ("usename", TEXT), ("application_name", TEXT),
        ("client_addr", TEXT), ("client_hostname", TEXT), ("client_port", INT4), ("backend_start", timestamptz()), ("xact_start", timestamptz()), ("query_start", timestamptz()),
        ("state_change", timestamptz()), ("wait_event_type", TEXT), ("wait_event", TEXT), ("state", TEXT), ("backend_xid", OID), ("backend_xmin", OID), ("query_id", INT8),
        ("query", TEXT), ("backend_type", TEXT)], l.activity.clone());
    // (`pg_get_keywords()`, which `Rewriter` reads as this table: each keyword's class, and whether it labels a column with no AS)
    if want(KEYWORDS) {
        let bare = |label: bool| s(if label { "can be bare label" } else { "requires AS" });
        let mut words: Vec<(&str, &str, bool)> = UNRESERVED.split_whitespace().map(|w| (w, "U", !UNRESERVED_BY_AS.contains(&w))).collect();
        words.extend(crate::pg_text::QUOTED_KEYWORDS.iter().flat_map(|(class, label, all)| all.iter().map(move |w| (*w, *class, *label))));
        words.sort_unstable();
        let class = |c: &str| s(match c { "U" => "unreserved", "C" => "unreserved (cannot be function or type name)", "T" => "reserved (can be function or type name)", _ => "reserved" });
        out.push((KEYWORDS, table(&[("word", TEXT), ("catcode", TEXT), ("barelabel", BOOL), ("catdesc", TEXT), ("baredesc", TEXT)],
            words.into_iter().map(|(w, c, label)| vec![s(w), s(c), b(label), class(c), bare(label)]).collect())?));
    }
    // (pgcrypto and uuid-ossp are not listed: a dump would write an `enable_extension` for each, and their functions are there all the same)
    let listed = [("plpgsql", PLPGSQL_EXTENSION, 11, false), ("vector", VECTOR_EXTENSION, 2200, true)];
    let extensions = listed.into_iter().filter_map(|(name, id, schema, moves)| Some(vec![o(id), s(name), o(owner), o(schema), b(moves), s(crate::built_in_already::get(name)?.version), n(), n()]));
    add!("pg_extension", &[("oid", OID), ("extname", TEXT), ("extowner", OID), ("extnamespace", OID), ("extrelocatable", BOOL), ("extversion", TEXT), ("extconfig", list(OID)), ("extcondition", list(TEXT))], extensions.collect());
    // (the built-in extensions, from their one list: the installed version is the default, as nothing is installed from a file here)
    add!("pg_available_extensions", &[("name", TEXT), ("default_version", TEXT), ("installed_version", TEXT), ("comment", TEXT)],
        crate::built_in_already::EXTENSIONS.iter().map(|e| vec![s(e.name), s(e.version), s(e.version), s(e.comment)]).collect());
    // Present, and empty: nothing in Pondra is one of these.
    for (name, cols) in [
        ("pg_shdescription", vec![("objoid", OID), ("classoid", OID), ("description", TEXT)]),
        ("pg_inherits", vec![("inhrelid", OID), ("inhparent", OID), ("inhseqno", INT4), ("inhdetachpending", BOOL)]),
        ("pg_collation", vec![("oid", OID), ("collname", TEXT), ("collnamespace", OID), ("collowner", OID), ("collprovider", TEXT), ("collisdeterministic", BOOL), ("collencoding", INT4), ("collcollate", TEXT), ("collctype", TEXT),
            ("colliculocale", TEXT), ("collicurules", TEXT), ("collversion", TEXT)]),
        ("pg_range", vec![("rngtypid", OID), ("rngsubtype", OID), ("rngmultitypid", OID), ("rngcollation", OID), ("rngsubopc", OID), ("rngcanonical", TEXT), ("rngsubdiff", TEXT)]),
        ("pg_trigger", vec![("oid", OID), ("tgrelid", OID), ("tgparentid", OID), ("tgname", TEXT), ("tgfoid", OID), ("tgtype", INT2), ("tgenabled", TEXT), ("tgisinternal", BOOL),
            ("tgconstrrelid", OID), ("tgconstrindid", OID), ("tgconstraint", OID), ("tgdeferrable", BOOL), ("tginitdeferred", BOOL), ("tgnargs", INT2), ("tgattr", list(INT2)),
            ("tgargs", TEXT), ("tgqual", TEXT), ("tgoldtable", TEXT), ("tgnewtable", TEXT)]),
        ("pg_foreign_table", vec![("ftrelid", OID), ("ftserver", OID), ("ftoptions", list(TEXT))]),
        ("pg_partitioned_table", vec![("partrelid", OID), ("partstrat", TEXT), ("partnatts", INT2), ("partdefid", OID), ("partattrs", list(INT2))]),
        ("pg_policy", vec![("oid", OID), ("polname", TEXT), ("polrelid", OID), ("polcmd", TEXT), ("polpermissive", BOOL), ("polroles", list(OID)), ("polqual", TEXT), ("polwithcheck", TEXT)]),
        ("pg_statistic_ext", vec![("oid", OID), ("stxrelid", OID), ("stxname", TEXT), ("stxnamespace", OID), ("stxowner", OID), ("stxkeys", list(INT2)), ("stxkind", list(TEXT))]),
        ("pg_publication", vec![("oid", OID), ("pubname", TEXT), ("pubowner", OID), ("puballtables", BOOL)]),
        ("pg_event_trigger", vec![("oid", OID), ("evtname", TEXT), ("evtevent", TEXT), ("evtowner", OID), ("evtfoid", OID), ("evtenabled", TEXT), ("evttags", list(TEXT))]),
        ("pg_cast", vec![("oid", OID), ("castsource", OID), ("casttarget", OID), ("castfunc", OID), ("castcontext", TEXT), ("castmethod", TEXT)]),
        ("pg_policies", vec![("schemaname", TEXT), ("tablename", TEXT), ("policyname", TEXT), ("permissive", TEXT), ("roles", list(TEXT)), ("cmd", TEXT), ("qual", TEXT), ("with_check", TEXT)]),
        ("pg_default_acl", vec![("oid", OID), ("defaclrole", OID), ("defaclnamespace", OID), ("defaclobjtype", TEXT), ("defaclacl", list(TEXT))]),
        ("pg_db_role_setting", vec![("setdatabase", OID), ("setrole", OID), ("setconfig", list(TEXT))]),
        ("pg_aggregate", vec![("aggfnoid", TEXT), ("aggkind", TEXT), ("aggnumdirectargs", INT2), ("aggtransfn", TEXT), ("aggfinalfn", TEXT), ("aggcombinefn", TEXT), ("aggserialfn", TEXT),
            ("aggdeserialfn", TEXT), ("aggmtransfn", TEXT), ("aggminvtransfn", TEXT), ("aggmfinalfn", TEXT), ("aggfinalextra", BOOL), ("aggmfinalextra", BOOL), ("aggfinalmodify", TEXT),
            ("aggmfinalmodify", TEXT), ("aggsortop", OID), ("aggtranstype", OID), ("aggtransspace", INT4), ("aggmtranstype", OID), ("aggmtransspace", INT4), ("agginitval", TEXT), ("aggminitval", TEXT)]),
        ("pg_conversion", vec![("oid", OID), ("conname", TEXT), ("connamespace", OID), ("conowner", OID), ("conforencoding", INT4), ("contoencoding", INT4), ("conproc", TEXT), ("condefault", BOOL)]),
        ("pg_foreign_data_wrapper", vec![("oid", OID), ("fdwname", TEXT), ("fdwowner", OID), ("fdwhandler", OID), ("fdwvalidator", OID), ("fdwacl", list(TEXT)), ("fdwoptions", list(TEXT))]),
        ("pg_foreign_server", vec![("oid", OID), ("srvname", TEXT), ("srvowner", OID), ("srvfdw", OID), ("srvtype", TEXT), ("srvversion", TEXT), ("srvacl", list(TEXT)), ("srvoptions", list(TEXT))]),
        // (the built-in operators and text search configurations of Postgres are not listed: psql's `\do` and `\dF` show none)
        ("pg_operator", vec![("oid", OID), ("oprname", TEXT), ("oprnamespace", OID), ("oprowner", OID), ("oprkind", TEXT), ("oprcanmerge", BOOL), ("oprcanhash", BOOL), ("oprleft", OID), ("oprright", OID),
            ("oprresult", OID), ("oprcom", OID), ("oprnegate", OID), ("oprcode", TEXT), ("oprrest", TEXT), ("oprjoin", TEXT)]),
        ("pg_opfamily", vec![("oid", OID), ("opfmethod", OID), ("opfname", TEXT), ("opfnamespace", OID), ("opfowner", OID)]),
        ("pg_amop", vec![("oid", OID), ("amopfamily", OID), ("amoplefttype", OID), ("amoprighttype", OID), ("amopstrategy", INT2), ("amoppurpose", TEXT), ("amopopr", OID), ("amopmethod", OID), ("amopsortfamily", OID)]),
        ("pg_amproc", vec![("oid", OID), ("amprocfamily", OID), ("amproclefttype", OID), ("amprocrighttype", OID), ("amprocnum", INT2), ("amproc", TEXT)]),
        ("pg_transform", vec![("oid", OID), ("trftype", OID), ("trflang", OID), ("trffromsql", TEXT), ("trftosql", TEXT)]),
        ("pg_ts_config", vec![("oid", OID), ("cfgname", TEXT), ("cfgnamespace", OID), ("cfgowner", OID), ("cfgparser", OID)]),
        ("pg_ts_dict", vec![("oid", OID), ("dictname", TEXT), ("dictnamespace", OID), ("dictowner", OID), ("dicttemplate", OID), ("dictinitoption", TEXT)]),
        ("pg_ts_parser", vec![("oid", OID), ("prsname", TEXT), ("prsnamespace", OID), ("prsstart", TEXT), ("prstoken", TEXT), ("prsend", TEXT), ("prsheadline", TEXT), ("prslextype", TEXT)]),
        ("pg_ts_template", vec![("oid", OID), ("tmplname", TEXT), ("tmplnamespace", OID), ("tmplinit", TEXT), ("tmpllexize", TEXT)]),
        ("pg_subscription", vec![("oid", OID), ("subdbid", OID), ("subskiplsn", TEXT), ("subname", TEXT), ("subowner", OID), ("subenabled", BOOL), ("subbinary", BOOL), ("substream", TEXT), ("subtwophasestate", TEXT),
            ("subdisableonerr", BOOL), ("subpasswordrequired", BOOL), ("subrunasowner", BOOL), ("subconninfo", TEXT), ("subslotname", TEXT), ("subsynccommit", TEXT), ("subpublications", list(TEXT)), ("suborigin", TEXT)]),
        ("pg_init_privs", vec![("objoid", OID), ("classoid", OID), ("objsubid", INT4), ("privtype", TEXT), ("initprivs", list(TEXT))]),
        ("pg_seclabel", vec![("objoid", OID), ("classoid", OID), ("objsubid", INT4), ("provider", TEXT), ("label", TEXT)]),
        ("pg_shseclabel", vec![("objoid", OID), ("classoid", OID), ("provider", TEXT), ("label", TEXT)]),
        ("pg_seclabels", vec![("objoid", OID), ("classoid", OID), ("objsubid", INT4), ("objtype", TEXT), ("objnamespace", OID), ("objname", TEXT), ("provider", TEXT), ("label", TEXT)]),
        ("pg_largeobject_metadata", vec![("oid", OID), ("lomowner", OID), ("lomacl", list(TEXT))]),
        ("pg_user_mappings", vec![("umid", OID), ("srvid", OID), ("srvname", TEXT), ("umuser", OID), ("usename", TEXT), ("umoptions", list(TEXT))]),
    ] {
        let cols: Vec<(&str, DataType)> = cols;
        add!(name, &cols, vec![]);
    }
    Ok(out)
}

/// Postgres's function of its keywords, a table here (`Rewriter`).
const KEYWORDS: &str = "pg_get_keywords";

/// Postgres 16's unreserved keywords (the others: `pg_text::QUOTED_KEYWORDS`), and those of them that label a column only after
/// AS: what pgjdbc's `getSQLKeywords` lists.
const UNRESERVED: &str = "abort absent absolute access action add admin after aggregate also alter always asensitive assertion assignment at \
    atomic attach attribute backward before begin breadth by cache call called cascade cascaded catalog chain \
    characteristics checkpoint class close cluster columns comment comments commit committed compression configuration \
    conflict connection constraints content continue conversion copy cost csv cube current cursor cycle data database \
    day deallocate declare defaults deferred definer delete delimiter delimiters depends depth detach dictionary disable \
    discard document domain double drop each enable encoding encrypted enum escape event exclude excluding exclusive \
    execute explain expression extension external family filter finalize first following force format forward function \
    functions generated global granted groups handler header hold hour identity if immediate immutable implicit import \
    include including increment indent index indexes inherit inherits inline input insensitive insert instead invoker \
    isolation json key keys label language large last leakproof level listen load local location lock locked logged \
    mapping match matched materialized maxvalue merge method minute minvalue mode month move name names new next nfc nfd \
    nfkc nfkd no normalized nothing notify nowait nulls object of off oids old operator option options ordinality others \
    over overriding owned owner parallel parameter parser partial partition passing password plans policy preceding \
    prepare prepared preserve prior privileges procedural procedure procedures program publication quote range read \
    reassign recheck recursive ref referencing refresh reindex relative release rename repeatable replace replica reset \
    restart restrict return returns revoke role rollback rollup routine routines rows rule savepoint scalar schema \
    schemas scroll search second security sequence sequences serializable server session set sets share show simple skip \
    snapshot sql stable standalone start statement statistics stdin stdout storage stored strict strip subscription \
    support sysid system tables tablespace temp template temporary text ties transaction transform trigger truncate \
    trusted type types uescape unbounded uncommitted unencrypted unknown unlisten unlogged until update vacuum valid \
    validate validator value varying version view views volatile whitespace within without work wrapper write xml year \
    yes zone";
const UNRESERVED_BY_AS: [&str; 11] = ["day", "filter", "hour", "minute", "month", "over", "second", "varying", "within", "without", "year"];

/// Settings clients read (`SHOW`, `current_setting`, `pg_settings`).
pub const SETTINGS: &[(&str, &str)] = &[("server_version", "16.0"), ("server_version_num", "160000"), ("server_encoding", "UTF8"), ("client_encoding", "UTF8"),
    ("standard_conforming_strings", "on"), ("integer_datetimes", "on"), ("TimeZone", "UTC"), ("DateStyle", "ISO, MDY"), ("IntervalStyle", "postgres"),
    ("max_identifier_length", "63"), ("default_transaction_isolation", "read committed"), ("transaction_isolation", "read committed"), ("search_path", "\"$user\", public"),
    ("is_superuser", "off"), ("application_name", ""), ("default_transaction_read_only", "off"), ("lc_collate", "C.UTF-8"), ("lc_ctype", "C.UTF-8"),
    ("superuser_reserved_connections", "3"), // (`backends::RESERVED`)
    ("max_index_keys", "32"), ("jit", "off")]; // (32: pgjdbc's `getImportedKeys` looks at so many. No JIT here: asyncpg reads it, and turns it off while it reads the catalog)

/// A setting's value in the current session: the open transaction's or the session's own (`SET`, `set_config`), else
/// Postgres's as served here, else its default; '' for a setting of Postgres's that has none here, and for one
/// of the client's own once it is unset. None: no setting's name.
pub(crate) fn setting(n: &str) -> Option<String> {
    let served = || SETTINGS.iter().find(|(k, _)| n.eq_ignore_ascii_case(k)).map(|(_, v)| v.to_string());
    crate::txn::shown(&n.to_lowercase()).or_else(|| crate::set::shown(n)).or_else(served).or_else(|| crate::set::now(n)).or_else(|| (crate::set::known(n) || crate::set::placeholder(n)).then(String::new))
}

/// The SQL standard's `information_schema`, Postgres's way: its types by Postgres's names.
fn information_schema(l: &Lakes, want: &dyn Fn(&str) -> bool) -> Result<Vec<(&'static str, Arc<MemTable>)>> {
    let db = || s(l.database.clone());
    let yes = |v: bool| s(if v { "YES" } else { "NO" });
    let mut out = vec![];
    // (only the tables the statement names are built: a catalog query pays for what it reads)
    macro_rules! add {
        ($name:expr, $columns:expr, $rows:expr) => {
            if want($name) {
                out.push(($name, table($columns, $rows)?));
            }
        };
    }
    add!("schemata", &[("catalog_name", TEXT), ("schema_name", TEXT), ("schema_owner", TEXT), ("default_character_set_catalog", TEXT), ("default_character_set_schema", TEXT),
        ("default_character_set_name", TEXT), ("sql_path", TEXT)], l.schemas.iter().map(|(_, sc)| (&l.database, sc)).chain(l.others.iter().flat_map(|o| o.schemas.iter().map(move |sc| (&o.name, sc))))
        .map(|(db, sc)| vec![s(db.clone()), s(sc.clone()), s(l.user.clone()), n(), n(), n(), n()]).collect());
    // (each database's relations: this one's, then each other one's a session reads by name, `Other`)
    let every = || std::iter::once((&l.database, &l.rels)).chain(l.others.iter().map(|o| (&o.name, &o.rels)));
    add!("tables", &[("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT), ("table_type", TEXT), ("self_referencing_column_name", TEXT), ("reference_generation", TEXT),
        ("user_defined_type_catalog", TEXT), ("user_defined_type_schema", TEXT), ("user_defined_type_name", TEXT), ("is_insertable_into", TEXT), ("is_typed", TEXT), ("commit_action", TEXT)],
        every().flat_map(|(db, rels)| {
            // (its relations, then `information_schema`'s own views, as Postgres lists them too)
            let own = rels.iter().map(move |r| (db, r.schema.as_str(), r.name.as_str(), if r.kind == 'v' || r.read_as_view { "VIEW" } else { "BASE TABLE" }, r.kind == 'r'));
            own.chain(info_listed().map(move |t| (db, "information_schema", t, "VIEW", false)))
        }).map(|(db, sc, t, kind, insertable)| vec![s(db.clone()), s(sc), s(t), s(kind), n(), n(), n(), n(), n(), yes(insertable), s("NO"), n()]).collect());
    // (a row for each column of every relation, made column by column: `Cols`)
    let columns = [("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT), ("column_name", TEXT), ("ordinal_position", INT4), ("column_default", TEXT),
        ("is_nullable", TEXT), ("data_type", TEXT), ("character_maximum_length", INT4), ("character_octet_length", INT4), ("numeric_precision", INT4), ("numeric_precision_radix", INT4),
        ("numeric_scale", INT4), ("datetime_precision", INT4), ("interval_type", TEXT), ("interval_precision", INT4), ("character_set_catalog", TEXT), ("character_set_schema", TEXT),
        ("character_set_name", TEXT), ("collation_catalog", TEXT), ("collation_schema", TEXT), ("collation_name", TEXT), ("domain_catalog", TEXT), ("domain_schema", TEXT), ("domain_name", TEXT),
        ("udt_catalog", TEXT), ("udt_schema", TEXT), ("udt_name", TEXT), ("scope_catalog", TEXT), ("scope_schema", TEXT), ("scope_name", TEXT), ("maximum_cardinality", INT4),
        ("dtd_identifier", TEXT), ("is_self_referencing", TEXT), ("is_identity", TEXT), ("identity_generation", TEXT), ("identity_start", TEXT), ("identity_increment", TEXT),
        ("identity_maximum", TEXT), ("identity_minimum", TEXT), ("identity_cycle", TEXT), ("is_generated", TEXT), ("generation_expression", TEXT), ("is_updatable", TEXT)];
    if want("columns") {
        let yes = |v: bool| Some(if v { "YES" } else { "NO" });
        let mut cols = Cols::new(&columns, every().map(|(_, rels)| rels.iter().map(|r| r.columns.len()).sum::<usize>()).sum());
        // (a type's `data_type` and `udt_name`, said once for every column of it: a lake of 1,000 tables of 20 columns has a
        // few types)
        let mut said: std::collections::HashMap<u32, (String, String)> = std::collections::HashMap::new();
        for (db, r) in every().flat_map(|(db, rels)| rels.iter().map(move |r| (db, r))) {
            for (i, (name, t, not_null, default)) in r.columns.iter().enumerate() {
                let (typ, typmod, _) = r.column_type(name, t);
                let (data_type, udt) = said.entry(typ).or_insert_with(|| {
                    // (an array's oid, by its type's row: `arrays()` makes two names of every array type for each oid it
                    // looks at)
                    let array = TYPES.iter().any(|t| t.5 != 0 && t.5 == typ);
                    let data_type = if array { "ARRAY".to_string() } else { l.format_type(typ, -1).unwrap_or_else(|| "text".into()) };
                    (data_type, type_name(typ).unwrap_or_else(|| "text".into()))
                });
                let enumed = r.typed.get(name).and_then(|t| l.enum_type(t.0));
                let data_type = if enumed.is_some() { "USER-DEFINED" } else { data_type.as_str() }; // (an enum: its type's schema and name, below)
                let (precision, scale, radix) = match t {
                    DataType::Int16 | DataType::Int8 | DataType::UInt8 => (Some(16), Some(0), Some(2)),
                    DataType::Int32 | DataType::UInt16 => (Some(32), Some(0), Some(2)),
                    DataType::Int64 | DataType::UInt32 => (Some(64), Some(0), Some(2)),
                    DataType::UInt64 => (None, None, Some(10)), // (a numeric of no precision of its own: `pg_of`)
                    DataType::Float32 => (Some(24), None, Some(2)),
                    DataType::Float64 => (Some(53), None, Some(2)),
                    DataType::Decimal128(p, s_) | DataType::Decimal256(p, s_) => (Some(*p as i32), Some(*s_ as i32), Some(10)),
                    _ => (None, None, None),
                };
                // (a moment's digits: its typmod, or 6 for the plain type, which holds a moment's six digits)
                let datetime = if matches!(typ, 1082) { Some(0) } else if matches!(typ, 1083 | 1114 | 1184) { Some(if typmod >= 0 { typmod } else { 6 }) } else { None };
                let (udt_schema, udt) = match enumed {
                    Some(e) => (e.schema.as_str(), e.name.as_str()),
                    None => ("pg_catalog", udt.as_str()),
                };
                // An identity column's options, from its sequence (the standard's identity_* columns).
                let identity = r.identity_of(name);
                let shape = identity.and_then(|id| l.sequences.iter().find(|q| q.lake_name == id.sequence)).map(|q| &q.shape);
                let (generation, start, increment, maximum, minimum, cycle) = match (identity, shape) {
                    (Some(id), Some(sh)) => (Some(if id.always { "ALWAYS" } else { "BY DEFAULT" }), Some(sh.start.to_string()), Some(sh.increment.to_string()), Some(sh.max.to_string()), Some(sh.min.to_string()), yes(sh.cycle)),
                    _ => (None, None, None, None, None, yes(false)),
                };
                // (a VARCHAR(n)'s length, and its bytes at UTF-8's four a character, as Postgres says; text's 1 GB)
                let (chars, octets) = match (typ, typmod) {
                    (1042 | 1043, m) if m >= 4 => (Some(m - 4), Some((m - 4) * 4)),
                    (25 | 1043, _) => (None, Some(1_073_741_824)),
                    _ => (None, None),
                };
                cols.str(db).str(&r.schema).str(&r.name).str(name).int4(Some(i as i32 + 1)).text(default.as_deref()).text(yes(!(*not_null || r.key.contains(name)))).str(data_type)
                    .int4(chars).int4(octets).int4(precision).int4(radix).int4(scale).int4(datetime)
                    .text(None).int4(None).text(None).text(None).text(None).text(None).text(None).text(None).text(None).text(None).text(None) // (interval_type … domain_name)
                    .str(db).str(udt_schema).str(udt).text(None).text(None).text(None).int4(None).str(&(i + 1).to_string()).str("NO").text(yes(identity.is_some()))
                    .text(generation).text(start.as_deref()).text(increment.as_deref()).text(maximum.as_deref()).text(minimum.as_deref()).text(cycle)
                    .str("NEVER").text(None).text(yes(r.kind == 'r'));
            }
        }
        out.push(("columns", cols.table()?));
    }
    add!("views", &[("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT), ("view_definition", TEXT), ("check_option", TEXT), ("is_updatable", TEXT),
        ("is_insertable_into", TEXT), ("is_trigger_updatable", TEXT), ("is_trigger_deletable", TEXT), ("is_trigger_insertable_into", TEXT)],
        every().flat_map(|(db, rels)| rels.iter().filter(|r| r.kind == 'v').map(move |r| (db, r)))
            .map(|(db, r)| vec![s(db.clone()), s(r.schema.clone()), s(r.name.clone()), r.definition().map_or_else(n, s), s("NONE"), s("NO"), s("NO"), s("NO"), s("NO"), s("NO")]).collect());
    // Each table's key, then its declared constraints, as the standard lists them.
    let yes = |b: bool| s(if b { "YES" } else { "NO" });
    let keyed: Vec<&Rel> = l.rels.iter().filter(|r| !r.key.is_empty()).collect();
    let mut table_constraints: Vec<Vec<ScalarValue>> = keyed.iter().map(|r| vec![db(), s(r.schema.clone()), s(r.key_called()), db(), s(r.schema.clone()), s(r.name.clone()), s("PRIMARY KEY"), s("NO"), s("NO"), s("YES"), n()]).collect();
    let mut key_columns: Vec<Vec<ScalarValue>> = keyed.iter().flat_map(|r| r.key.iter().enumerate().map(move |(i, k)| (r, i, k))).map(|(r, i, k)| vec![db(), s(r.schema.clone()), s(r.key_called()), db(), s(r.schema.clone()), s(r.name.clone()), s(k.clone()), i4(i as i32 + 1), n()]).collect();
    let mut used: Vec<Vec<ScalarValue>> = keyed.iter().flat_map(|r| r.key.iter().map(move |k| (r, k))).map(|(r, k)| vec![db(), s(r.schema.clone()), s(r.name.clone()), s(k.clone()), db(), s(r.schema.clone()), s(r.key_called())]).collect();
    let mut referential = vec![];
    for r in &l.rels {
        for c in r.listed_constraints() {
            use crate::constraints::Kind;
            let kind = match c.kind {
                Kind::Unique => "UNIQUE",
                Kind::PrimaryKey => "PRIMARY KEY",
                Kind::ForeignKey => "FOREIGN KEY",
            };
            table_constraints.push(vec![db(), s(r.schema.clone()), s(c.name.clone()), db(), s(r.schema.clone()), s(r.name.clone()), s(kind), yes(c.held.deferrable()), yes(c.held.deferred()), yes(c.enforced), if c.kind == Kind::Unique { s("YES") } else { n() }]);
            // (a foreign key's columns, and the key of the table it names: by place)
            let to = c.references.as_ref().and_then(|(t, _)| referred(&l.rels, t));
            let to_cols = match (&c.references, to) {
                (Some((_, cols)), Some(t)) => referred_columns(t, cols).to_vec(),
                (Some((_, cols)), None) => cols.clone(),
                _ => vec![],
            };
            for (i, col) in c.columns.iter().enumerate() {
                let place = if c.kind == Kind::ForeignKey && i < to_cols.len() { i4(i as i32 + 1) } else { n() };
                key_columns.push(vec![db(), s(r.schema.clone()), s(c.name.clone()), db(), s(r.schema.clone()), s(r.name.clone()), s(col.clone()), i4(i as i32 + 1), place]);
            }
            match (c.kind, to) {
                (Kind::ForeignKey, to) => {
                    if let Some(t) = to {
                        used.extend(to_cols.iter().map(|col| vec![db(), s(t.schema.clone()), s(t.name.clone()), s(col.clone()), db(), s(r.schema.clone()), s(c.name.clone())]));
                    }
                    // (the referred table's key or UNIQUE of those columns, when it has one: a unique index has no constraint's name)
                    let unique = to.and_then(|t| Some((t.schema.clone(), unique_of(t, &to_cols)?.0))).filter(|(_, name)| to.is_some_and(|t| !t.constraints.iter().any(|c| c.index && c.name == *name)));
                    referential.push(vec![db(), s(r.schema.clone()), s(c.name.clone()), unique.as_ref().map_or(n(), |_| db()), unique.as_ref().map_or(n(), |u| s(u.0.clone())), unique.map_or(n(), |u| s(u.1)), s(if c.full { "FULL" } else { "NONE" }), s(c.held.on_update.word()), s(c.held.on_delete.word())]);
                }
                _ => used.extend(c.columns.iter().map(|col| vec![db(), s(r.schema.clone()), s(r.name.clone()), s(col.clone()), db(), s(r.schema.clone()), s(c.name.clone())])),
            }
        }
    }
    for r in &l.rels {
        for (name, _) in &r.checks {
            table_constraints.push(vec![db(), s(r.schema.clone()), s(name.clone()), db(), s(r.schema.clone()), s(r.name.clone()), s("CHECK"), s("NO"), s("NO"), s("YES"), n()]);
        }
    }
    add!("table_constraints", &[("constraint_catalog", TEXT), ("constraint_schema", TEXT), ("constraint_name", TEXT), ("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT),
        ("constraint_type", TEXT), ("is_deferrable", TEXT), ("initially_deferred", TEXT), ("enforced", TEXT), ("nulls_distinct", TEXT)], table_constraints);
    add!("key_column_usage", &[("constraint_catalog", TEXT), ("constraint_schema", TEXT), ("constraint_name", TEXT), ("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT),
        ("column_name", TEXT), ("ordinal_position", INT4), ("position_in_unique_constraint", INT4)], key_columns);
    // (every function a statement may call, the lake's own and the session's others (`Functions`, under `pg_catalog`), by
    // Postgres's words; DataFusion's `function_type`, `description` and `syntax_example`, and `parameters`' `is_variadic` and
    // `rid`, past Postgres's columns: `SHOW FUNCTIONS` reads them, `routines::show`)
    if want("routines") || want("parameters") {
        use crate::expander::Kind;
        let own: std::collections::HashSet<String> = l.routines.iter().flat_map(|(_, schema, name, _)| [name.clone(), format!("{schema}.{name}")]).collect();
        let declared = |t: &str| l.format_type(sql_oid(l, t), -1).map_or_else(n, s);
        let mut routines = vec![];
        let mut parameters = vec![];
        for (oid, schema, name, r) in &l.routines {
            let specific = format!("{name}_{oid}");
            let (procedure, function_type) = match r.kind { Kind::Procedure => (true, n()), Kind::Table => (false, s("TABLE")), Kind::Macro => (false, s("SCALAR")) };
            let returns = match r.kind { Kind::Procedure => n(), Kind::Table => declared("table"), Kind::Macro => r.returns.as_deref().map_or_else(n, declared) };
            routines.push(vec![db(), s(schema.clone()), s(specific.clone()), db(), s(schema.clone()), s(name.clone()), s(if procedure { "PROCEDURE" } else { "FUNCTION" }), returns.clone(),
                s(if r.language == "python" { "EXTERNAL" } else { "SQL" }), if l.code { s(r.body.clone()) } else { n() }, s(if r.language.is_empty() { "SQL".to_string() } else { r.language.to_uppercase() }), s("NO"),
                function_type, n(), n()]);
            for (i, p) in r.params.iter().enumerate() {
                parameters.push(vec![db(), s(schema.clone()), s(specific.clone()), i4(i as i32 + 1), s("IN"), s("NO"), s("NO"), p.named().map_or_else(n, s),
                    p.ty.as_deref().map_or_else(n, declared), p.default.clone().map_or_else(n, s), b(false), ScalarValue::UInt8(Some(0))]);
            }
            if r.kind == Kind::Macro {
                parameters.push(vec![db(), s(schema.clone()), s(specific), i4(1), s("OUT"), s("YES"), s("NO"), n(), returns, n(), b(false), ScalarValue::UInt8(Some(0))]);
            }
        }
        // (the built-ins, kept in these columns (`functions`), less any the lake's own row says: a Python function a session registered)
        let theirs: std::collections::HashSet<String> = own.iter().map(|name| builtin(name)).collect();
        let built = |kept: &RecordBatch, catalogs: &[usize]| -> Result<RecordBatch> {
            let kept = without(kept, 2, &theirs)?; // (by `specific_name`, in both tables)
            // (the database each is listed in, by this reader's name for it)
            let database: ArrayRef = Arc::new(datafusion::arrow::array::StringArray::from_iter_values(std::iter::repeat_n(&l.database, kept.num_rows())));
            let mut columns = kept.columns().to_vec();
            catalogs.iter().for_each(|&c| columns[c] = database.clone());
            Ok(RecordBatch::try_new(kept.schema(), columns)?)
        };
        for (name, columns, own, kept, catalogs) in [("routines", ROUTINES, routines, &l.functions.routines, &[0, 3][..]), ("parameters", PARAMETERS, parameters, &l.functions.parameters, &[0][..])] {
            if want(name) {
                let own = batch(columns, own)?;
                out.push((name, Arc::new(MemTable::try_new(own.schema(), vec![vec![own, built(kept, catalogs)?]])?)));
            }
        }
    }
    add!("sequences", &[("sequence_catalog", TEXT), ("sequence_schema", TEXT), ("sequence_name", TEXT), ("data_type", TEXT), ("numeric_precision", INT4),
        ("numeric_precision_radix", INT4), ("numeric_scale", INT4), ("start_value", TEXT), ("minimum_value", TEXT), ("maximum_value", TEXT), ("increment", TEXT), ("cycle_option", TEXT)],
        {
            // (an identity column's sequence is its column's own, and Postgres leaves it out; a serial's is listed)
            let numbers: BTreeSet<&str> = l.rels.iter().flat_map(|r| r.identity.values()).filter(|i| !i.serial).map(|i| i.sequence.as_str()).collect();
            l.sequences.iter().filter(|q| !numbers.contains(q.lake_name.as_str())).map(|q| {
                let (data_type, bits) = match q.shape.as_type { "SMALLINT" => ("smallint", 16), "INTEGER" => ("integer", 32), _ => ("bigint", 64) };
                vec![db(), s(q.schema.clone()), s(q.name.clone()), s(data_type), i4(bits), i4(2), i4(0), s(q.shape.start.to_string()), s(q.shape.min.to_string()),
                    s(q.shape.max.to_string()), s(q.shape.increment.to_string()), yes(q.shape.cycle)]
            }).collect()
        });
    add!("referential_constraints", &[("constraint_catalog", TEXT), ("constraint_schema", TEXT), ("constraint_name", TEXT), ("unique_constraint_catalog", TEXT),
        ("unique_constraint_schema", TEXT), ("unique_constraint_name", TEXT), ("match_option", TEXT), ("update_rule", TEXT), ("delete_rule", TEXT)], referential);
    add!("constraint_column_usage", &[("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT), ("column_name", TEXT), ("constraint_catalog", TEXT),
        ("constraint_schema", TEXT), ("constraint_name", TEXT)], used);
    // Privileges, as each grantee holds them (`users.rs`): SELECT, INSERT, UPDATE and DELETE on a table
    // name it, on a schema (every table of it) or on the lake; columns only with SELECT on a table. A
    // table granted twice is one row. Routines have no privileges here.
    let (mut tables_granted, mut columns_granted) = (BTreeSet::new(), BTreeSet::new()); // (grantee, schema, table, privilege or column)
    for m in &l.members {
        for g in m.grants.iter().filter(|g| g.privilege.of_tables()) {
            let relations: Vec<&Rel> = match &g.on {
                On::Table(t) => {
                    let (schema, table) = crate::text::split(t);
                    l.rels.iter().filter(|r| r.schema == schema && r.name == table).collect()
                }
                On::Schema(schema) => l.rels.iter().filter(|r| r.schema == *schema).collect(),
                On::Lake => l.rels.iter().collect(),
                _ => vec![],
            };
            for r in relations.into_iter().filter(|r| r.schema != TEMP) {
                if g.columns.is_empty() {
                    tables_granted.insert((m.name.clone(), r.schema.clone(), r.name.clone(), g.privilege.to_string()));
                } else {
                    columns_granted.extend(g.columns.iter().map(|c| (m.name.clone(), r.schema.clone(), r.name.clone(), c.clone())));
                }
            }
        }
    }
    add!("table_privileges", &[("grantor", TEXT), ("grantee", TEXT), ("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT), ("privilege_type", TEXT),
        ("is_grantable", TEXT), ("with_hierarchy", TEXT)],
        tables_granted.iter().map(|(grantee, schema, name, privilege)| vec![s(l.user.clone()), s(grantee.clone()), db(), s(schema.clone()), s(name.clone()), s(privilege.clone()), s("NO"), s("NO")]).collect());
    add!("column_privileges", &[("grantor", TEXT), ("grantee", TEXT), ("table_catalog", TEXT), ("table_schema", TEXT), ("table_name", TEXT), ("column_name", TEXT),
        ("privilege_type", TEXT), ("is_grantable", TEXT)],
        columns_granted.iter().map(|(grantee, schema, name, column)| vec![s(l.user.clone()), s(grantee.clone()), db(), s(schema.clone()), s(name.clone()), s(column.clone()), s("SELECT"), s("NO")]).collect());
    add!("routine_privileges", &[("grantor", TEXT), ("grantee", TEXT), ("specific_catalog", TEXT), ("specific_schema", TEXT), ("specific_name", TEXT), ("routine_catalog", TEXT),
        ("routine_schema", TEXT), ("routine_name", TEXT), ("privilege_type", TEXT), ("is_grantable", TEXT)], vec![]);
    Ok(out)
}

/// A type as DataFusion's listing of functions names it, by Postgres's (`ARRAY` for an array, as `information_schema.columns`
/// says; `record` for a table function's rows). Said once a name (`said`).
fn pg_word(l: &Lakes, said: &mut HashMap<String, String>, t: &str) -> String {
    if let Some(w) = said.get(t) {
        return w.clone();
    }
    let w = match listed_type(t) {
        Some(d) => {
            let (typ, _) = pg_of(&d);
            if TYPES.iter().any(|x| x.5 != 0 && x.5 == typ) { "ARRAY".to_string() } else { l.format_type(typ, -1).unwrap_or_else(|| "text".into()) }
        }
        None if t == "TABLE" => l.format_type(2249, -1).unwrap_or_else(|| "record".into()),
        None => t.to_string(),
    };
    said.insert(t.to_string(), w.clone());
    w
}

/// The Arrow type a name in DataFusion's listing of functions stands for: Arrow's own name (`Int64`), or the logical type's
/// its signatures give (`String`, `Date`, `Timestamp(ns, "+TZ")`, `Decimal(38, 10)`, `List(String)`), each as the Arrow type
/// it is held as here. None for a name neither says (`TABLE`).
fn listed_type(t: &str) -> Option<DataType> {
    use datafusion::arrow::datatypes::{Fields, IntervalUnit};
    if let Ok(d) = t.parse::<DataType>() {
        return Some(d);
    }
    let (head, inner) = match t.split_once('(') {
        Some((h, rest)) => (h.trim(), rest.strip_suffix(')').unwrap_or(rest)),
        None => (t.trim(), ""),
    };
    Some(match head {
        "String" => DataType::Utf8,
        "Date" => DataType::Date32,
        "Time" => DataType::Time64(TimeUnit::Nanosecond),
        "Timestamp" => DataType::Timestamp(TimeUnit::Nanosecond, inner.contains(',').then(|| "+00:00".into())),
        "Duration" => DataType::Duration(TimeUnit::Nanosecond),
        "Interval" => DataType::Interval(IntervalUnit::MonthDayNano),
        "Decimal" => {
            let mut ps = inner.split(',').map(|n| n.trim().parse::<u8>());
            match (ps.next(), ps.next()) {
                (Some(Ok(p)), Some(Ok(s))) => DataType::Decimal128(p, s as i8),
                _ => DataType::Decimal128(38, 10),
            }
        }
        "List" | "LargeList" | "FixedSizeList" => DataType::List(Arc::new(Field::new("item", listed_type(inner).unwrap_or(DataType::Utf8), true))),
        "Map" | "Struct" | "Union" => DataType::Struct(Fields::empty()),
        _ => return None,
    })
}

/// Postgres's `any`: an argument a built-in's listing names no type of.
const ANY: u32 = 2276;

/// A type as DataFusion's listing of functions names it (`listed_type`), as a Postgres type's oid (`pg_proc`): `record`
/// for a table function's rows, `any` for a name that says no type.
fn listed_oid(t: &str) -> u32 {
    match listed_type(t) {
        Some(d) => pg_of(&d).0,
        None if t == "TABLE" => 2249,
        None => ANY,
    }
}

/// A type as SQL names it (a routine's parameters and result), as a Postgres type's oid; text's varchar for one Postgres hasn't.
fn sql_oid(l: &Lakes, t: &str) -> u32 { known_oid(l, t).unwrap_or(1043) }

/// `sql_oid`, None for a type Postgres hasn't (`STRUCT(a INT)`): `type_named`'s, but `CHAR(3)` is SQL's `character` and not
/// Postgres's own `"char"`, and the words of other dialects are its types too.
fn known_oid(l: &Lakes, t: &str) -> Option<u32> {
    let word = t.trim().to_lowercase();
    match word.split('(').next().unwrap_or_default().trim_end() {
        "char" => Some(1042),
        "table" => Some(2249),
        "long" => Some(20),
        "tinyint" => Some(21),
        "binary" | "varbinary" | "blob" | "bytes" => Some(17),
        _ => type_named(l, t, &[crate::text::PUBLIC.into()]), // (a stored name with no schema is public's, whatever the path)
    }
}

/// A type as SQL names it, as Postgres says it (`format_type`), or as it is written where Postgres hasn't one.
fn type_said(l: &Lakes, t: &str) -> String { known_oid(l, t).and_then(|oid| l.format_type(oid, -1)).unwrap_or_else(|| t.to_string()) }

/// What a routine of the lake's takes and gives, in Postgres's words, as `pg_get_function_result`, `pg_get_function_arguments`, its
/// `_identity_` one (no DEFAULTs) and `pg_get_function_sqlbody` say it: pg_dump writes the routine's CREATE of them. A procedure gives
/// nothing, and only an expression is a `sqlbody`: any other body is a string (`prosrc`).
fn signature(l: &Lakes, r: &crate::expander::Routine) -> [Option<String>; 4] {
    use crate::expander::Kind;
    let result = r.returns.as_deref().map_or_else(|| "any".to_string(), |t| match crate::expander::columns_of(t) {
        Ok(columns) => format!("TABLE({})", columns.iter().map(|(c, t)| format!("{} {}", crate::objects::ident(c), type_said(l, t))).collect::<Vec<_>>().join(", ")),
        Err(_) => type_said(l, t),
    });
    let mode = if r.kind == Kind::Procedure { "IN " } else { "" };
    let takes = |default: Option<&str>| {
        let ty = |p: &crate::expander::Param| p.ty.as_deref().map_or_else(|| "any".to_string(), |t| type_said(l, t));
        r.params.iter().map(|p| format!("{mode}{}", crate::objects::param_sql(p, Some(ty(p)), default))).collect::<Vec<_>>().join(", ")
    };
    [(r.kind != Kind::Procedure).then_some(result), Some(takes(Some("DEFAULT"))), Some(takes(None)), (l.code && r.is_expression()).then(|| format!("RETURN {}", r.body))]
}

// ---------------------------------------------------------------- functions

fn udf(name: &'static str, returns: fn(&[DataType]) -> DataType, body: impl Fn(&[ArrayRef], usize) -> datafusion::error::Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    crate::pg_functions::function(name, Signature::one_of(vec![TypeSignature::Nullary, TypeSignature::VariadicAny], Volatility::Stable), returns, body)
}

/// An argument as yes or no (NULL is no).
fn yes_arg(a: &ArrayRef) -> datafusion::error::Result<Vec<bool>> {
    let c = datafusion::arrow::compute::cast(a, &DataType::Boolean)?;
    Ok(datafusion::arrow::array::AsArray::as_boolean(&c).iter().map(|v| v == Some(true)).collect())
}

/// `udf`, whose answers are JSON text: the column they make is marked json, so the port sends it as json.
fn json_udf(name: &'static str, body: impl Fn(&[ArrayRef], usize) -> datafusion::error::Result<ArrayRef> + Send + Sync + 'static) -> ScalarUDF {
    let signature = Signature::one_of(vec![TypeSignature::Nullary, TypeSignature::VariadicAny], Volatility::Stable);
    crate::pg_functions::marked(name, signature, |_| DataType::Utf8, Some("json"), body)
}

/// A name in text as Postgres splits one: its parts as SQL reads them (`'Orders'` is orders, `'"Orders"'` is Orders:
/// `text::parts`), a dot between two. None for what is no name (`'a b'`, which was read as `a.b`; `''`; `'a.'`).
fn name_parts(text: &str) -> Option<Vec<String>> {
    static NAME: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| regex::Regex::new(r#"^\s*(?:"(?:[^"]|"")*"|[^."\s]+)(?:\s*\.\s*(?:"(?:[^"]|"")*"|[^."\s]+))*\s*$"#).expect("a regex"));
    NAME.is_match(text).then(|| crate::text::parts(text))
}

/// An object's name as `regclass` reads it from text: its schema, if it says one, and its name. It may say the database it is
/// in too, `l`'s. None: another's, or no name.
fn schema_and_name(l: &Lakes, text: &str) -> Option<(Option<String>, String)> {
    match name_parts(text)?.as_slice() {
        [name] => Some((None, name.clone())),
        [schema, name] => Some((Some(schema.clone()), name.clone())),
        [database, schema, name] if *database == l.database => Some((Some(schema.clone()), name.clone())),
        _ => None,
    }
}

// ---------------------------------------------------------------- the types that name an object (`regclass` and its kin)

/// Postgres's types of an oid that is shown as its object's name, each with the function a cast to it is here
/// (`'t'::regclass` is `pondra_regclass('t')`: `Rewriter`) and Postgres's own, NULL for what names nothing. Either answers
/// the oid, marked with its type (`MARK`): compared, joined or cast it is the oid, and `Shown` shows it by its name.
const REGS: [(&str, &str, &str); 6] = [("regclass", "pondra_regclass", "to_regclass"), ("regtype", "pondra_regtype", "to_regtype"),
    ("regnamespace", "pondra_regnamespace", "to_regnamespace"), ("regrole", "pondra_regrole", "to_regrole"), ("regproc", "pondra_regproc", "to_regproc"),
    ("regprocedure", "pondra_regprocedure", "to_regprocedure")];

/// The objects one of `REGS` names: each one's oid, its schema ("" for a schema and a role, which are in none), its name, and
/// a procedure's arguments, which are shown after it. Of two of one oid or name, the last is it.
fn reg_objects(l: &Lakes, kind: &str) -> Vec<(u32, String, String, String)> {
    let plain = |oid: u32, schema: &str, name: &str| (oid, schema.to_string(), name.to_string(), String::new());
    match kind {
        "regclass" => {
            let tables = l.rels.iter().map(|r| plain(r.oid, &r.schema, &r.name));
            let keys = l.rels.iter().filter(|r| !r.key.is_empty()).map(|r| plain(key_index(r), &r.schema, &r.key_called()));
            let indexes = l.indexes.iter().map(|i| plain(i.oid, &i.schema, &i.name));
            let sequences = l.sequences.iter().map(|q| plain(q.oid, &q.schema, &q.name));
            let unread = l.rights.unread.iter().map(|(oid, schema, name)| plain(*oid, schema, name));
            CATALOG.iter().map(|(name, oid)| plain(*oid, "pg_catalog", name)).chain(tables).chain(keys).chain(indexes).chain(sequences).chain(unread).collect()
        }
        "regnamespace" => l.schemas.iter().map(|(oid, name)| plain(*oid, "", name)).collect(),
        // (10 is the session's user, every object's owner here: `pg_get_userbyid`)
        "regrole" => role_rows(l).iter().map(|(oid, name, ..)| plain(*oid, "", name)).collect(),
        "regproc" | "regprocedure" => {
            use datafusion::arrow::array::AsArray;
            use datafusion::arrow::datatypes::UInt32Type;
            let taking = |types: Vec<u32>| match kind {
                "regprocedure" => format!("({})", types.into_iter().map(|t| l.format_type(t, -1).unwrap_or_else(|| "any".into())).collect::<Vec<_>>().join(",")),
                _ => String::new(),
            };
            // (the built-ins, listed for a statement that casts to one: `register`. The first signature of a name is it)
            let proc = &l.functions.proc;
            let (oids, names) = (proc.column(0).as_primitive::<UInt32Type>(), proc.column(1).as_string::<i32>());
            let types = proc.column_by_name("proargtypes").expect("pg_proc's columns").as_list::<i32>();
            let mut all: Vec<_> = (0..proc.num_rows()).rev().map(|i| {
                (oids.value(i), "pg_catalog".to_string(), names.value(i).to_string(), taking(types.value(i).as_primitive::<UInt32Type>().values().to_vec()))
            }).collect();
            all.extend(type_functions().iter().map(|f| plain(oid("tf", f), "pg_catalog", f)));
            all.extend(l.routines.iter().map(|(oid, schema, name, r)| {
                (*oid, schema.clone(), name.clone(), taking(r.params.iter().map(|p| p.ty.as_deref().map_or(25, |t| sql_oid(l, t))).collect()))
            }));
            all
        }
        _ => vec![], // (a type: `type_named` and `format_type`)
    }
}

/// What one of `REGS` names, both ways. Made at its first call: a catalog query that names none pays nothing for it.
struct Named {
    kind: &'static str,
    l: Arc<Lakes>,
    shown: HashMap<u32, String>,          // (an oid's object, named as Postgres shows it)
    oids: HashMap<(String, String), u32>, // (by schema and name)
}

type NamedLater = Arc<std::sync::LazyLock<Named, Box<dyn FnOnce() -> Named + Send>>>;

impl Named {
    fn of(l: Arc<Lakes>, kind: &'static str) -> Named {
        let (mut shown, mut oids) = (HashMap::new(), HashMap::new());
        let fam = if kind.starts_with("regproc") { Fam::Routine } else { Fam::Relation };
        for (oid, schema, name, args) in reg_objects(&l, kind) {
            shown.insert(oid, match schema.is_empty() {
                true => crate::objects::ident(&name), // (a schema or a role, which is in none)
                false => format!("{}{args}", l.visible.said(fam, &schema, &name)),
            });
            oids.insert((schema, name), oid);
        }
        Named { kind, l, shown, oids }
    }

    /// The oid `text` names, as Postgres reads the type: a name (one with no schema, on the search path), an oid's digits, or
    /// `-` for none.
    fn oid(&self, text: &str) -> Option<u32> {
        let text = text.trim();
        if text == "-" {
            return Some(0);
        }
        if let Ok(oid) = text.parse() {
            return Some(oid);
        }
        if self.kind == "regtype" {
            return type_named(&self.l, text, &self.l.visible.schemas);
        }
        // (`array_in(cstring,oid,integer)`: by its name, its arguments aside)
        let name = if self.kind.starts_with("regproc") { text.split('(').next().unwrap_or(text) } else { text };
        let (schema, name) = schema_and_name(&self.l, name)?;
        let at = |schema: &str| self.oids.get(&(schema.to_string(), name.clone())).copied();
        match schema {
            Some(s) => at(&s),
            None => std::iter::once("").chain(self.l.visible.schemas.iter().map(String::as_str)).find_map(at),
        }
    }

    /// The object `oid` is, named as Postgres shows the type: `-` for 0, its digits for one that is nothing here.
    fn name(&self, oid: u32) -> String {
        let name = match self.kind {
            _ if oid == 0 => Some("-".to_string()),
            "regtype" => self.l.format_type(oid, -1),
            _ => self.shown.get(&oid).cloned(),
        };
        name.unwrap_or_else(|| oid.to_string())
    }

    /// What a cast of `text`, which names nothing, is refused as, in Postgres's words and code: by its name as it was read (a
    /// function's as it was written).
    fn refusal(&self, text: &str) -> datafusion::error::DataFusionError {
        let parts = name_parts(text);
        let read = parts.as_ref().map_or_else(|| text.to_string(), |p| p.join("."));
        let (code, what, name) = match (self.kind, parts.as_deref()) {
            ("regtype", Some([schema, _])) if !self.l.schemas.iter().any(|(_, s)| s == schema) => ("3F000", "schema", schema.as_str()),
            ("regtype", _) => ("42704", "type", read.as_str()),
            ("regprocedure", _) | ("regproc", Some(_)) => ("42883", "function", text),
            ("regclass", Some([_] | [_, _])) => ("42P01", "relation", read.as_str()),
            ("regclass", Some([database, _, _])) if *database == self.l.database => ("42P01", "relation", read.as_str()),
            ("regnamespace", Some([_])) => ("3F000", "schema", read.as_str()),
            ("regrole", Some([_])) => ("42704", "role", read.as_str()),
            ("regclass", Some([_, _, _])) => return refused("0A000", format!("cross-database references are not implemented: \"{read}\"")),
            ("regclass", Some(_)) => return refused("42601", format!("improper relation name (too many dotted names): {read}")),
            _ => return refused("42602", "invalid name syntax".into()),
        };
        refused(code, format!("{what} \"{name}\" does not exist"))
    }
}

/// An error a function of the catalog gives, with its SQLSTATE.
fn refused(code: &'static str, message: String) -> datafusion::error::DataFusionError { crate::codes::for_datafusion(crate::codes::coded(code, message)) }

/// The type `text` names: by either of its names (`int4`, `integer`), another of SQL's (`int`, `varchar(10)`), its array's
/// (`int[]`, `_int4`), an enum type of the lake's (psycopg's EnumInfo looks one up so) or a relation's row type, one with no schema in
/// the first of `path` that has it.
fn type_named(l: &Lakes, text: &str, path: &[String]) -> Option<u32> {
    if let Some(item) = text.trim().strip_suffix("[]") {
        let item = type_named(l, item, path)?;
        return TYPES.iter().find(|t| t.0 == item && t.5 != 0).map(|t| t.5).or_else(|| l.types.iter().find(|t| t.oid == item).map(|t| t.array));
    }
    let x = text.trim().trim_start_matches("pg_catalog.").trim_matches('"').to_lowercase();
    // (a length is no part of it: `timestamp(3) with time zone`)
    let x = match (x.split_once('('), x.split_once(')')) {
        (Some((name, _)), Some((_, rest))) => format!("{}{rest}", name.trim_end()),
        _ => x,
    };
    let built_in = TYPES.iter().find(|t| t.1 == x || t.2 == x).map(|t| t.0).or_else(|| arrays().find(|a| a.1 == x).map(|a| a.0)).or(match x.as_str() {
        "int" => Some(23),
        "float" | "double" => Some(701),
        "string" => Some(1043),
        "decimal" => Some(1700),
        _ => None,
    });
    built_in.or_else(|| {
        let (schema, name) = schema_and_name(l, text)?;
        let named = |name: &str| {
            let of = |schema: &String| l.types.iter().find(|t| t.name == name && t.schema == *schema);
            schema.as_ref().map_or_else(|| path.iter().find_map(of), of)
        };
        let relation = |schema: &String| l.rels.iter().find(|r| r.name == name && r.schema == *schema);
        let row = || schema.as_ref().map_or_else(|| path.iter().find_map(relation), relation).map(row_type);
        named(&name).map(|t| t.oid).or_else(|| named(name.strip_prefix('_')?).map(|t| t.array)).or_else(row)
    })
}

/// `t`, or a list of it where a function's first argument is a list (`'{int,text}'::regtype[]`).
fn as_items(args: &[DataType], t: DataType) -> DataType {
    match args.first() {
        Some(DataType::List(_)) => list(t),
        _ => t,
    }
}

/// `f` of `a`'s values, or of its lists' items, in the lists they were in.
fn each_item(a: &ArrayRef, f: impl Fn(&ArrayRef) -> datafusion::error::Result<ArrayRef>) -> datafusion::error::Result<ArrayRef> {
    use datafusion::arrow::array::{AsArray, ListArray};
    let Some(lists) = a.as_list_opt::<i32>() else { return f(a) };
    let items = f(lists.values())?;
    let item = Arc::new(Field::new("item", items.data_type().clone(), true));
    Ok(Arc::new(ListArray::try_new(item, lists.offsets().clone(), items, lists.nulls().cloned())?))
}

/// The functions of `REGS`, `pondra_regname(x, 'regclass')`, which names an oid as one of them, and `pondra_oid(x)`, the bare
/// oid one is cast to. Gives back what names a relation, and a schema.
fn register_regs(ctx: &SessionContext, l: &Arc<Lakes>) -> (NamedLater, NamedLater) {
    let mut all: Vec<(&'static str, NamedLater)> = vec![];
    for (kind, cast, own) in REGS {
        let l = l.clone();
        let named: NamedLater = Arc::new(std::sync::LazyLock::new(Box::new(move || Named::of(l, kind))));
        for (name, strict) in [(cast, true), (own, false)] {
            let named = named.clone();
            ctx.register_udf(crate::pg_functions::marked(name, Signature::any(1, Volatility::Stable), |t| as_items(t, OID), Some(kind), move |a, _| {
                each_item(&a[0], |a| {
                    if a.data_type().is_integer() {
                        return Ok(datafusion::arrow::compute::cast(a, &OID)?);
                    }
                    let oids = text_arg(a)?.into_iter().map(|text| {
                        let Some(text) = text else { return Ok(None) };
                        match named.oid(&text) {
                            None if strict => Err(named.refusal(&text)),
                            oid => Ok(oid),
                        }
                    }).collect::<datafusion::error::Result<UInt32Array>>()?;
                    Ok(Arc::new(oids) as ArrayRef)
                })
            }));
        }
        all.push((kind, named));
    }
    let of = |kind: &str| all.iter().find(|(k, _)| *k == kind).expect("one of `REGS`").1.clone();
    let given = (of("regclass"), of("regnamespace"));
    let shown = udf("pondra_regname", |t| as_items(t, TEXT), move |a, n| {
        let kind = text_arg(&a[1])?.into_iter().next().flatten().unwrap_or_default();
        let Some((_, named)) = all.iter().find(|(k, _)| *k == kind) else { return Ok(new_null_array(&as_items(&[a[0].data_type().clone()], TEXT), n)) };
        each_item(&a[0], |a| Ok(texts_out(int_arg(a)?.into_iter().map(|oid| oid.map(|oid| named.name(oid as u32))))))
    });
    ctx.register_udf(shown.clone());
    ctx.add_analyzer_rule(Arc::new(Shown(shown)));
    ctx.register_udf(udf("pondra_oid", |t| as_items(t, OID), |a, _| Ok(datafusion::arrow::compute::cast(&a[0], &as_items(&[a[0].data_type().clone()], OID))?)));
    given
}

// ---------------------------------------------------------------- the rights a user holds (`has_table_privilege` and its kin)

/// `has_table_privilege` and its kin: each one's name, the kind of object it asks of, and how many arguments it takes but for the
/// role, which may come first.
const PRIVILEGE_CALLS: [(&str, &str, usize); 10] = [("has_table_privilege", "table", 2), ("has_any_column_privilege", "column", 2), ("has_column_privilege", "column", 3),
    ("has_sequence_privilege", "sequence", 2), ("has_schema_privilege", "schema", 2), ("has_database_privilege", "database", 2), ("has_function_privilege", "function", 2),
    ("has_type_privilege", "type", 2), ("has_language_privilege", "language", 2), ("has_tablespace_privilege", "tablespace", 2)];

/// The roles `sql` asks of by them, where it writes each as a string; None where one is anything else (a column, an oid, a
/// parameter), which may be any role.
fn roles_asked(sql: &str) -> Option<BTreeSet<String>> {
    let stmts = parsed(sql)?;
    let mut roles = BTreeSet::new();
    let all_written = crate::walk::visit_expressions(&stmts, |e| {
        let ast::Expr::Function(ast::Function { name, args: ast::FunctionArguments::List(given), .. }) = e else { return ControlFlow::Continue(()) };
        let called = last_name(name);
        if !PRIVILEGE_CALLS.iter().any(|(call, _, own)| called == *call && given.args.len() > *own) {
            return ControlFlow::Continue(()); // (another function, or of the session's own user)
        }
        let role = match &given.args[0] {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr::Value(v))) => v.value.clone().into_string(),
            _ => None,
        };
        role.map_or(ControlFlow::Break(()), |role| {
            roles.insert(role);
            ControlFlow::Continue(())
        })
    });
    all_written.is_continue().then_some(roles)
}

/// What a privilege of Postgres's takes here.
enum Takes {
    Anyone,           // (Pondra asks no right for it)
    Grant(Privilege), // (a grant's on the table)
    Nextval,          // (whoever may move the sequence so: `seq::moved_by`)
    Setval,
    Stands,           // (whoever may read where the sequence stands: `seq::read_by`)
    Definer,          // (whoever may define the lake)
}

/// What the privilege `word` names on a `kind` of object takes, `… WITH GRANT OPTION` too: who may define the lake grants. None:
/// Postgres has none of that name for the kind.
fn takes(kind: &str, word: &str) -> Option<Takes> {
    let said = word.trim().to_ascii_lowercase();
    let (word, grants) = said.strip_suffix("with grant option").map_or((said.as_str(), false), |w| (w.trim_end(), true));
    let takes = match (kind, word) {
        ("table" | "column", "select" | "insert" | "update") | ("table", "delete") => Takes::Grant(Privilege::of(word)),
        ("table", "truncate") => Takes::Grant(Privilege::Delete), // (as `rights::asks` has it)
        ("table" | "column", "references") | ("table", "trigger") | ("schema" | "database" | "tablespace", "create") => Takes::Definer,
        ("sequence", "usage") => Takes::Nextval,
        ("sequence", "update") => Takes::Setval,
        ("sequence", "select") => Takes::Stands,
        ("schema" | "type" | "language", "usage") | ("database", "connect" | "temporary" | "temp") | ("function", "execute") => Takes::Anyone,
        _ => return None,
    };
    Some(if grants { Takes::Definer } else { takes })
}

/// Does `scope` hold what `takes` says? `granted`: on what, for a grant's; `taken`: the tables a sequence's values go into, of the
/// database `db` where another's catalog is shown (`Rights::attached`).
fn held(scope: &crate::rights::Scope, takes: &Takes, granted: impl Fn(&crate::rights::Scope, &Privilege) -> bool, db: Option<&str>, taken: &[String]) -> bool {
    use crate::rights::{may_scoped, Action, Object};
    match takes {
        Takes::Anyone => true,
        Takes::Grant(p) => granted(scope, p),
        Takes::Nextval | Takes::Setval => crate::seq::moved_by(scope, db, matches!(takes, Takes::Setval), taken.iter().map(String::as_str)),
        Takes::Stands => crate::seq::read_by(scope, db, taken.iter().map(String::as_str)),
        Takes::Definer => may_scoped(scope, Action::Define, Object::Lake).is_ok(),
    }
}

/// `has_table_privilege([user,] object, privilege)` and its kin: what the user really holds (`rights::Scope::holds`), of a
/// list of privileges any. An object that isn't there, or that the user knows nothing of, is refused by its name as Postgres
/// refuses one, and is NULL by an oid; so is a relation that is no sequence, asked of as one (42809).
fn register_rights(ctx: &SessionContext, l: &Arc<Lakes>, relations: &NamedLater, schemas: &NamedLater) {
    use crate::codes::{coded, for_datafusion};
    // (each table's name as grants name it, by oid, made at the first call: None for a temporary one, its session's own)
    let made = l.clone();
    let tables = Arc::new(std::sync::LazyLock::new(move || {
        let named = |schema: &str, name: &str| {
            let table = crate::text::join(schema, name);
            (schema != TEMP).then(|| made.rights.attached.as_ref().map_or_else(|| table.clone(), |db| format!("{db}.{table}")))
        };
        let read = made.rels.iter().map(|r| (r.oid, (named(&r.schema, &r.name), Some(r.columns.iter().map(|c| c.0.clone()).collect::<Vec<_>>()))));
        let unread = made.rights.unread.iter().map(|(oid, schema, name)| (*oid, (named(schema, name), None)));
        read.chain(unread).collect::<HashMap<u32, (Option<String>, Option<Vec<String>>)>>()
    }));
    for (name, kind, own) in PRIVILEGE_CALLS {
        let (l, relations, schemas, tables) = (l.clone(), relations.clone(), schemas.clone(), tables.clone());
        let one_column = name == "has_column_privilege";
        ctx.register_udf(udf(name, |_| DataType::Boolean, move |a, n| {
            if a.len() != own && a.len() != own + 1 {
                return Err(for_datafusion(coded("42883", format!("function {name} of {} arguments does not exist", a.len()))));
            }
            let (who, a) = a.split_at(a.len() - own);
            let who = who.first().map(|who| role_names(&l, who)).transpose()?;
            let (columns, numbered) = if one_column { (text_arg(&a[1])?, a[1].data_type().is_integer()) } else { (vec![], false) };
            let by_oid = a[0].data_type().is_integer();
            let (oids, names) = if by_oid { (int_arg(&a[0])?, vec![None; n]) } else { (vec![None; n], text_arg(&a[0])?) };
            let words = text_arg(&a[a.len() - 1])?;
            let sequences: std::collections::HashSet<u32> = l.sequences.iter().filter(|_| kind == "sequence").map(|q| q.oid).collect();
            let answer = |i: usize| -> datafusion::error::Result<Option<bool>> {
                let scope = match who.as_ref().map(|who| who[i].as_deref()) {
                    None => &l.rights.own,
                    Some(None) => return Ok(None),
                    Some(Some(user)) if user == l.user => &l.rights.own,
                    Some(Some(user)) => l.rights.others.get(user).ok_or_else(|| for_datafusion(coded("42704", format!("role \"{user}\" does not exist"))))?,
                };
                let Some(words) = words[i].as_deref() else { return Ok(None) };
                let asked = words.split(',').map(|w| takes(kind, w).ok_or_else(|| for_datafusion(coded("22023", format!("unrecognized privilege type: \"{}\"", w.trim())))))
                    .collect::<datafusion::error::Result<Vec<_>>>()?;
                let object = match (kind, names[i].as_deref()) {
                    (_, None) => oids[i].map(|oid| oid as u32),
                    ("table" | "column" | "sequence", Some(text)) => Some(relations.oid(text).ok_or_else(|| relations.refusal(text))?),
                    // (a schema's name as it is, never read as SQL: `has_schema_privilege(nspname, …)` of one named `Sales`)
                    ("schema", Some(text)) => Some(*schemas.oids.get(&(String::new(), text.to_string())).ok_or_else(|| refused("3F000", format!("schema \"{text}\" does not exist")))?),
                    ("database", Some(text)) if !l.databases.iter().any(|d| d == text) => return Err(for_datafusion(coded("3D000", format!("database \"{text}\" does not exist")))),
                    (_, Some(_)) => Some(0), // (of a kind every one of which anyone may use)
                };
                let Some(object) = object else { return Ok(None) };
                let known = match kind {
                    "table" | "column" | "sequence" => relations.shown.contains_key(&object),
                    "schema" => schemas.shown.contains_key(&object),
                    _ => true,
                };
                if !known {
                    return Ok(None);
                }
                if kind == "sequence" && !sequences.contains(&object) {
                    // (by an oid NULL, not Postgres's refusal: `relkind = 'S' AND has_sequence_privilege(oid, …)` may ask it of every
                    // relation here, where Postgres asks it of the sequences alone)
                    return names[i].as_ref().map_or(Ok(None), |said| Err(for_datafusion(coded("42809", format!("\"{said}\" is not a sequence")))));
                }
                let table = tables.get(&object);
                let column = if one_column { columns[i].as_deref() } else { Some("") };
                let Some(column) = column else { return Ok(None) };
                let listed = table.and_then(|(_, columns)| columns.as_ref()); // (None: a table it may not read, whose columns it isn't told)
                let column = match (one_column, listed) {
                    (true, Some(listed)) if numbered => match column.parse::<usize>().ok().and_then(|k| listed.get(k.checked_sub(1)?)) {
                        Some(column) => column.as_str(),
                        None => return Ok(None),
                    },
                    (true, Some(listed)) if !listed.iter().any(|c| c == column) => return Err(for_datafusion(coded("42703", format!("column \"{column}\" of relation \"{}\" does not exist", relations.name(object))))),
                    _ => column,
                };
                let granted = |scope: &crate::rights::Scope, p: &Privilege| match table {
                    Some((Some(table), _)) => match scope.holds(p, table, l.rights.attached.is_some()) {
                        Some(Some(some)) => kind == "column" && (!one_column || some.contains(column)),
                        every => every.is_some(),
                    },
                    Some((None, _)) => true, // (its session's own)
                    None => *p == Privilege::Select, // (Postgres's catalog, an index or a sequence: read by anyone, written by no one)
                };
                let taken = l.rights.taken.get(&object).map_or(&[][..], Vec::as_slice);
                Ok(Some(asked.iter().any(|t| held(scope, t, &granted, l.rights.attached.as_deref(), taken))))
            };
            Ok(Arc::new((0..n).map(answer).collect::<datafusion::error::Result<datafusion::arrow::array::BooleanArray>>()?))
        }));
    }
}

/// The roles an argument names: by name, or by oid (one no role has holds what anyone does, `public`'s, as in Postgres).
fn role_names(l: &Lakes, a: &ArrayRef) -> datafusion::error::Result<Vec<Option<String>>> {
    if !a.data_type().is_integer() {
        return text_arg(a);
    }
    let roles = role_rows(l);
    Ok(int_arg(a)?.into_iter().map(|oid| oid.map(|oid| roles.iter().find(|r| i64::from(r.0) == oid).map_or_else(|| "public".to_string(), |r| r.1.clone()))).collect())
}

/// Shows an answer's columns of a type of `REGS` by their objects' names (`SELECT conrelid::regclass`) and its vectors as
/// Postgres prints them (`VECTORS`: SQLAlchemy splits `indkey`'s text), at the plan's root alone: under it they are the oids
/// Postgres compares, joins and sorts them by, and lists whose elements a query reads, through any derived table or CTE. The
/// last of the analyzer's rules, in a catalog query's session, so a Describe of it says text as its run does.
#[derive(Debug)]
struct Shown(ScalarUDF);

impl datafusion::optimizer::analyzer::AnalyzerRule for Shown {
    fn name(&self) -> &str { "pondra_reg_names" }

    fn analyze(&self, plan: datafusion::logical_expr::LogicalPlan, _: &datafusion::config::ConfigOptions) -> datafusion::error::Result<datafusion::logical_expr::LogicalPlan> {
        use datafusion::logical_expr::{lit, Expr, LogicalPlanBuilder};
        // (one cast on, to an int8, keeps the mark but is a number: DataFusion's Cast keeps its source's metadata)
        let kind = |f: &Field| {
            let (list, oids) = match f.data_type() {
                DataType::List(i) => (true, *i.data_type() == OID),
                t => (false, *t == OID),
            };
            let vectors = VECTORS.iter().map(|v| v.1).filter(|_| list);
            let mark = f.metadata().get(crate::column_types::MARK)?;
            REGS.iter().map(|r| r.0).filter(|_| oids).chain(vectors).find(|k| k == mark)
        };
        let kinds: Vec<Option<&str>> = (0..plan.schema().fields().len()).map(|i| kind(typed_by(&plan, i))).collect();
        if kinds.iter().all(Option::is_none) {
            return Ok(plan);
        }
        let columns: Vec<Expr> = plan.schema().iter().zip(kinds).map(|((relation, f), kind)| {
            let column = Expr::Column(datafusion::common::Column::new(relation.cloned(), f.name().clone()));
            let shown = match kind {
                Some("int2vector" | "oidvector") => datafusion::functions_nested::expr_fn::array_to_string(column, lit(" ")),
                Some(k) => self.0.call(vec![column, lit(k)]),
                None => return column,
            };
            shown.alias_qualified(relation.cloned(), f.name().clone())
        }).collect();
        LogicalPlanBuilder::from(plan).project(columns)?.build()
    }
}

/// The field that types column `i` of `plan` as Postgres types a union's: the first side's (DataFusion's union keeps a mark any
/// side has: pg_dump's `SELECT classid … UNION ALL SELECT 'pg_opfamily'::regclass` is of oids), through the projection that
/// gives a side of several the others' types.
fn typed_by(plan: &datafusion::logical_expr::LogicalPlan, i: usize) -> &Field {
    use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
    let from = match plan {
        LogicalPlan::Union(u) => Some((u.inputs[0].as_ref(), i)),
        LogicalPlan::Sort(_) | LogicalPlan::Limit(_) | LogicalPlan::Filter(_) | LogicalPlan::Distinct(Distinct::All(_)) => Some((plan.inputs()[0], i)),
        LogicalPlan::Projection(p) => {
            let column = match &p.expr[i] {
                Expr::Alias(a) if a.metadata.is_none() => a.expr.as_ref(),
                e => e,
            };
            column.try_as_col().and_then(|c| p.input.schema().maybe_index_of_column(c)).map(|at| (p.input.as_ref(), at))
        }
        _ => None,
    };
    match from {
        Some((input, i)) => typed_by(input, i),
        None => plan.schema().field(i),
    }
}

/// The sequence a table's identity or serial column counts by, named as Postgres names it (`schema.name`, a part quoted where SQL
/// needs it); None for a column that has none. The table is the one `'t'::regclass` is, on the session's path: the first of
/// its name in any schema was another table's sequence, which a `setval` then moved.
fn serial_sequence(l: &Lakes, relations: &Named, table: &str, column: &str) -> datafusion::error::Result<Option<String>> {
    let oid = relations.oid(table).ok_or_else(|| relations.refusal(table))?;
    let Some(rel) = l.rels.iter().find(|r| r.oid == oid && r.kind != 'v') else { return Ok(None) };
    if !rel.columns.iter().any(|c| c.0 == column) {
        return Err(refused("42703", format!("column \"{column}\" of relation \"{}\" does not exist", rel.name)));
    }
    let sequence = rel.identity.get(column).and_then(|id| l.sequences.iter().find(|q| q.lake_name == id.sequence));
    Ok(sequence.map(|q| crate::objects::name_sql(&format!("{}.{}", q.schema, q.name))))
}

/// A column's identity options as the JSON Postgres's query gives (`identity_of`): its sequence's
/// options, or None for a column that isn't an identity column (`attidentity` blank).
fn identity_options(l: &Lakes, relid: u32, column: &str, kind: &str) -> Option<String> {
    if kind.is_empty() {
        return None;
    }
    let rel = l.rels.iter().find(|r| r.oid == relid && r.kind != 'v')?;
    let id = rel.identity.get(column)?;
    let shape = &l.sequences.iter().find(|q| q.lake_name == id.sequence)?.shape;
    Some(serde_json::json!({"always": id.always, "start": shape.start, "increment": shape.increment, "minvalue": shape.min,
        "maxvalue": shape.max, "cache": shape.cache, "cycle": shape.cycle}).to_string())
}

/// `node`: the lake's, whose own settings `current_setting` says (`process`: to one who may examine them all, `set::on_node`).
fn register_functions(ctx: &SessionContext, l: Arc<Lakes>, node: Arc<crate::node_state::NodeState>, process: bool) {
    let to_text = |_: &[DataType]| DataType::Utf8;
    let to_bool = |_: &[DataType]| DataType::Boolean;
    let yes = |n: usize| -> ArrayRef { Arc::new(datafusion::arrow::array::BooleanArray::from(vec![true; n])) };
    let nulls = |n: usize| -> ArrayRef { new_null_array(&DataType::Utf8, n) };
    let lk = l.clone();
    ctx.register_udf(udf("format_type", to_text, move |a, n| {
        let (oids, mods) = (int_arg(&a[0])?, a.get(1).map(int_arg).transpose()?);
        Ok(texts_out((0..n).map(|i| lk.format_type(oids[i]? as u32, mods.as_ref().and_then(|m| m[i]).unwrap_or(-1) as i32))))
    }));
    ctx.register_udf(udf("pg_get_expr", to_text, |a, _| Ok(Arc::new(datafusion::arrow::compute::cast(&a[0], &DataType::Utf8)?))));
    // Visible: on the search path, which is `public` unless the session set one (and a session's
    // temporary schema, and the catalog's own), and behind no other of the name there, as in Postgres: `\dt` and SQLAlchemy's
    // default schema list only those.
    let relation = |schema: &str, name: &str| l.visible.hidden(Fam::Relation, schema, name);
    let hidden: Arc<std::collections::HashSet<u32>> = Arc::new(l.rels.iter().filter(|r| relation(&r.schema, &r.name)).flat_map(|r| [r.oid, oid("i", &format!("{}.{}", r.schema, r.name))])
        .chain(l.indexes.iter().filter(|i| relation(&i.schema, &i.name)).map(|i| i.oid)).chain(l.sequences.iter().filter(|q| relation(&q.schema, &q.name)).map(|q| q.oid))
        .chain(l.routines.iter().filter(|(_, schema, name, _)| l.visible.hidden(Fam::Routine, schema, name)).map(|(o, ..)| *o)).collect());
    for name in ["pg_table_is_visible", "pg_function_is_visible"] {
        let hidden = hidden.clone();
        ctx.register_udf(udf(name, to_bool, move |a, n| {
            let oids = int_arg(&a[0])?;
            Ok(Arc::new((0..n).map(|i| oids[i].map(|o| !hidden.contains(&(o as u32)))).collect::<datafusion::arrow::array::BooleanArray>()))
        }));
    }
    // An enum type is hidden the same way (`\dT` lists the visible ones), and a row type as its relation is. Made at the first
    // call, as `said` is below.
    let made = l.clone();
    let hidden_types = std::sync::LazyLock::new(move || made.types.iter().filter(|t| made.visible.hidden(Fam::Type, &t.schema, &t.name)).flat_map(|t| [t.oid, t.array])
        .chain(made.rels.iter().filter(|r| hidden.contains(&r.oid)).map(row_type)).collect::<std::collections::HashSet<u32>>());
    ctx.register_udf(udf("pg_type_is_visible", to_bool, move |a, n| {
        let oids = int_arg(&a[0])?;
        Ok(Arc::new((0..n).map(|i| oids[i].map(|o| !hidden_types.contains(&(o as u32)))).collect::<datafusion::arrow::array::BooleanArray>()))
    }));
    // (kinds of which nothing here is off the path: `EMPTY`)
    for name in ["pg_operator_is_visible", "pg_opclass_is_visible", "pg_opfamily_is_visible", "pg_collation_is_visible", "pg_conversion_is_visible", "pg_statistics_obj_is_visible",
        "pg_ts_config_is_visible", "pg_ts_dict_is_visible", "pg_ts_parser_is_visible", "pg_ts_template_is_visible"] {
        ctx.register_udf(udf(name, to_bool, move |_, n| Ok(yes(n))));
    }
    for name in ["pg_is_in_recovery", "pg_is_other_temp_schema"] {
        ctx.register_udf(udf(name, to_bool, move |_, n| Ok(Arc::new(datafusion::arrow::array::BooleanArray::from(vec![false; n.max(1)])))));
    }
    // COMMENT ON, read by `obj_description(oid, 'pg_class')` and `col_description(oid, attnum)` (psql's `\d+`
    // asks them for each row): a relation's by its oid, a column's by its number.
    let by_oid: Arc<BTreeMap<u32, (Option<String>, Vec<Option<String>>)>> = Arc::new(l.rels.iter().map(|r| {
        (r.oid, (r.comment.clone(), r.columns.iter().map(|(c, ..)| r.comments.get(c).cloned()).collect()))
    }).collect());
    let relations = by_oid.clone();
    ctx.register_udf(udf("obj_description", to_text, move |a, n| {
        let oids = int_arg(&a[0])?;
        let classes = match a.get(1) {
            Some(c) => text_arg(c)?,
            None => vec![Some("pg_class".to_string()); n],
        };
        Ok(texts_out((0..n).map(|i| {
            if classes[i].as_deref() != Some("pg_class") {
                return None;
            }
            relations.get(&(oids[i]? as u32))?.0.clone()
        })))
    }));
    let columns = by_oid.clone();
    ctx.register_udf(udf("col_description", to_text, move |a, n| {
        let (oids, nums) = (int_arg(&a[0])?, int_arg(&a[1])?);
        Ok(texts_out((0..n).map(|i| {
            let (_, notes) = columns.get(&(oids[i]? as u32))?;
            notes.get((nums[i]? as usize).checked_sub(1)?)?.clone()
        })))
    }));
    for name in ["shobj_description", "pg_get_triggerdef", "pg_get_ruledef", "pg_get_partkeydef", "pg_get_statisticsobjdef"] {
        ctx.register_udf(udf(name, to_text, move |_, n| Ok(nulls(n))));
    }
    // (no table is a partition: psql asks it for the tables whose foreign keys a table's would be)
    ctx.register_udf(udf("pg_partition_ancestors", |_| OID, |_, n| Ok(new_null_array(&OID, n))));
    // A role's oid names it (10 the session's user, every object's owner: `Lakes::role_oid`), and one of none is Postgres's
    // "unknown".
    let names: BTreeMap<u32, String> = role_rows(&l).into_iter().map(|(id, name, ..)| (id, name)).collect();
    let named = Arc::new(move |id: i64| names.get(&(id as u32)).cloned());
    let role = named.clone();
    ctx.register_udf(udf("pg_get_userbyid", to_text, move |a, n| {
        let ids = int_arg(&a[0])?;
        Ok(texts_out((0..n).map(|i| ids[i].map(|id| role(id).unwrap_or_else(|| format!("unknown (OID={id})"))))))
    }));
    // (what anyone holds on an object of a kind before any GRANT, `role=letters/owner`: pg_dump reads it beside each object's own)
    ctx.register_udf(udf("acldefault", |_| list(TEXT), move |a, n| {
        let (kinds, owners) = (text_arg(&a[0])?, int_arg(&a[1])?);
        let mut out = datafusion::arrow::array::ListBuilder::new(datafusion::arrow::array::StringBuilder::new());
        for i in 0..n {
            let (Some(kind), Some(owner)) = (kinds[i].as_deref(), owners[i]) else {
                out.append(false);
                continue;
            };
            let refused = || crate::codes::for_datafusion(crate::codes::coded("XX000", format!("unrecognized object type abbreviation: {kind}")));
            let (_, anyone, its) = ACL_DEFAULTS.iter().find(|d| d.0 == kind).ok_or_else(refused)?;
            let owner = named(owner).unwrap_or_else(|| owner.to_string());
            let owner = match owner.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                true => owner,
                false => format!("\"{}\"", owner.replace('"', "\"\"")),
            };
            for (whose, letters) in [("", anyone), (owner.as_str(), its)] {
                if !letters.is_empty() {
                    out.values().append_value(format!("{whose}={letters}/{owner}"));
                }
            }
            out.append(true);
        }
        Ok(Arc::new(out.finish()))
    }));
    ctx.register_udf(udf("pg_encoding_to_char", to_text, |_, n| Ok(texts_out((0..n).map(|_| Some("UTF8".to_string()))))));
    // (every database here is UTF8, as `pg_encoding_to_char` says of each: DBDelve reads it for a column's collation)
    ctx.register_udf(udf("getdatabaseencoding", to_text, |_, n| Ok(texts_out((0..n.max(1)).map(|_| Some("UTF8".to_string()))))));
    // (a function runs wherever the query's stream is polled: each keeps the session the query was planned in)
    let here = crate::temp::here();
    let session = here.clone();
    ctx.register_udf(udf("current_setting", to_text, move |a, n| {
        let (names, missing_ok) = (text_arg(&a[0])?, a.get(1).map(yes_arg).transpose()?);
        let read = |i: usize| -> anyhow::Result<Option<String>> {
            let Some(name) = names[i].as_deref() else { return Ok(None) };
            let value = match crate::settings::named(name).filter(|s| !s.session) {
                Some(s) => Some(crate::set::on_node(&node.settings, s, process)?.unwrap_or_default()), // (the node's own)
                None => setting(name),
            };
            if value.is_none() && !missing_ok.as_ref().is_some_and(|m| m[i]) {
                return Err(crate::codes::coded("42704", format!("unrecognized configuration parameter \"{name}\"")));
            }
            Ok(value)
        };
        let out = crate::temp::SESSION.sync_scope(session.clone(), || (0..n).map(read).collect::<anyhow::Result<Vec<_>>>());
        Ok(texts_out(out.map_err(crate::codes::for_datafusion)?))
    }));
    ctx.register_udf(crate::pg_functions::function("set_config", Signature::any(3, Volatility::Volatile), to_text, move |a, n| {
        let (names, values, local) = (text_arg(&a[0])?, text_arg(&a[1])?, yes_arg(&a[2])?);
        let set = |i: usize| -> anyhow::Result<Option<String>> {
            let name = names[i].as_deref().ok_or_else(|| crate::codes::coded("22004", "SET requires parameter name"))?;
            Ok(match crate::set::config(name, values[i].clone(), local[i])? {
                true => setting(name),
                false => values[i].clone(), // (a local one outside a transaction: over with its statement, as in Postgres)
            })
        };
        let out = crate::temp::SESSION.sync_scope(here.clone(), || (0..n).map(set).collect::<anyhow::Result<Vec<_>>>());
        Ok(texts_out(out.map_err(crate::codes::for_datafusion)?))
    }));
    // (`current_schemas(false)` is without the ones Postgres searches unasked: what pg_dump writes its dump's own path from)
    let on_path: Vec<ScalarValue> = l.visible.schemas.iter().filter(|v| *v != TEMP).map(|v| s(v.as_str())).collect();
    ctx.register_udf(udf("current_schemas", |_| list(DataType::Utf8), move |a, n| {
        let implicit = a.first().map(yes_arg).transpose()?.unwrap_or_default();
        let one = |i: usize| ScalarValue::List(ScalarValue::new_list_nullable(&on_path[usize::from(implicit.get(i) == Some(&false))..], &DataType::Utf8));
        Ok(ScalarValue::iter_to_array((0..n.max(1)).map(one))?)
    }));
    ctx.register_udf(udf("pg_size_pretty", to_text, |a, n| {
        let v = int_arg(&a[0])?;
        Ok(texts_out((0..n).map(|i| v[i].map(size_pretty))))
    }));
    // Objects by name and by oid.
    let sizes: Arc<BTreeMap<u32, u64>> = Arc::new(l.rels.iter().map(|r| (r.oid, r.bytes)).collect());
    let (rels, schemas) = register_regs(ctx, &l);
    register_rights(ctx, &l, &rels, &schemas);
    let views: Arc<BTreeMap<u32, String>> = Arc::new(l.rels.iter().filter_map(|r| Some((r.oid, r.definition()?))).collect());
    let by_name = rels.clone();
    ctx.register_udf(udf("pg_get_viewdef", to_text, move |a, n| {
        let oids: Vec<Option<u32>> = match a[0].data_type().is_integer() {
            true => int_arg(&a[0])?.into_iter().map(|o| o.map(|o| o as u32)).collect(),
            false => text_arg(&a[0])?.iter().map(|x| x.as_deref().and_then(|x| by_name.oid(x))).collect(),
        };
        Ok(texts_out((0..n).map(|i| oids[i].and_then(|o| views.get(&o).cloned()))))
    }));
    let lakes: &Lakes = &l;
    let declared: BTreeMap<u32, String> = l.rels.iter().flat_map(|r| {
        let key = (!r.key.is_empty()).then(|| (key_oid(r), format!("PRIMARY KEY ({})", idents(&r.key).join(", "))));
        let constraints = r.constraints.iter().map(move |c| (constraint_oid(r, c), constraint_def(lakes, c)));
        let checks = r.checks.iter().map(move |(name, cond)| (check_oid(r, name), format!("CHECK (({cond})){}", if r.unproven.contains(name) { " NOT VALID" } else { "" })));
        key.into_iter().chain(constraints).chain(checks)
    }).collect();
    ctx.register_udf(udf("pg_get_constraintdef", to_text, move |a, n| {
        // (a check in one pair of brackets where it is asked for pretty, as psql's `\d` does, else in two, as a dump reads it)
        let (v, pretty) = (int_arg(&a[0])?, a.get(1).map(yes_arg).transpose()?.unwrap_or_default());
        Ok(texts_out((0..n).map(|i| {
            let def = declared.get(&(v[i]? as u32))?;
            // (NOT VALID comes after the brackets, pretty or not, as Postgres 16 writes it)
            let (def, tail) = def.strip_suffix(" NOT VALID").map_or((def.as_str(), ""), |d| (d, " NOT VALID"));
            let check = def.strip_prefix("CHECK (").and_then(|d| d.strip_suffix(')')).filter(|_| pretty.get(i) == Some(&true));
            Some(format!("{}{tail}", check.map_or_else(|| def.to_string(), |cond| format!("CHECK {cond}"))))
        })))
    }));
    // (an index's definition, or its `n`th key alone: `pg_get_indexdef(index, n, pretty)`, '' for a key it hasn't)
    let keyed = l.rels.iter().filter(|r| !r.key.is_empty()).map(|r| (key_index(r), (unique_def(&r.key_called(), r, &r.key), idents(&r.key))));
    let indexes: BTreeMap<u32, (String, Vec<String>)> = keyed.chain(l.indexes.iter().map(|i| (i.oid, (i.def.clone(), i.keys.clone())))).collect();
    ctx.register_udf(udf("pg_get_indexdef", to_text, move |a, n| {
        let (v, key) = (int_arg(&a[0])?, a.get(1).map(int_arg).transpose()?);
        Ok(texts_out((0..n).map(|i| {
            let (def, keys) = indexes.get(&(v[i]? as u32))?;
            Some(match key.as_ref().map_or(Some(0), |k| k[i])? {
                0 => def.clone(),
                nth => keys.get(usize::try_from(nth - 1).ok()?).cloned().unwrap_or_default(),
            })
        })))
    }));
    // What an index can do, each a btree as Postgres describes one: EF Core asks whether its keys have an order. Made at the
    // first call, as `said` is below.
    let (made, by_name) = (l.clone(), rels.clone());
    let options = Arc::new(std::sync::LazyLock::new(move || {
        let keys = made.rels.iter().filter(|r| !r.key.is_empty()).map(|r| (key_index(r), vec![0; r.key.len()]));
        keys.chain(made.indexes.iter().map(|i| (i.oid, i.options.clone()))).collect::<BTreeMap<u32, Vec<i16>>>()
    }));
    let object = move |a: &ArrayRef| -> datafusion::error::Result<Vec<Option<u32>>> { // (said by its oid, or by its name)
        Ok(match a.data_type().is_integer() {
            true => int_arg(a)?.into_iter().map(|o| o.map(|o| o as u32)).collect(),
            false => text_arg(a)?.iter().map(|x| x.as_deref().and_then(|x| by_name.oid(x))).collect(),
        })
    };
    ctx.register_udf(udf("pg_indexam_has_property", to_bool, |a, n| {
        let (methods, asked) = (int_arg(&a[0])?, text_arg(&a[1])?);
        Ok(yes_or_no((0..n).map(|i| methods[i].filter(|m| *m == 403).and(has(METHOD_HAS, asked[i].as_deref()?)))))
    }));
    let (of, indexes) = (object.clone(), options.clone());
    ctx.register_udf(udf("pg_index_has_property", to_bool, move |a, n| {
        let (oids, asked) = (of(&a[0])?, text_arg(&a[1])?);
        Ok(yes_or_no((0..n).map(|i| indexes.get(&oids[i]?).and(has(INDEX_HAS, asked[i].as_deref()?)))))
    }));
    let of = object.clone();
    ctx.register_udf(udf("pg_index_column_has_property", to_bool, move |a, n| {
        let (oids, places, asked) = (of(&a[0])?, int_arg(&a[1])?, text_arg(&a[2])?);
        Ok(yes_or_no((0..n).map(|i| key_has(*options.get(&oids[i]?)?.get(usize::try_from(places[i]? - 1).ok()?)?, asked[i].as_deref()?))))
    }));
    // (a table's columns can be written, a view's can't: Npgsql asks it of each column of an answer)
    let made = l.clone();
    let written = Arc::new(std::sync::LazyLock::new(move || made.rels.iter().filter(|r| r.kind == 'r').map(|r| r.oid).collect::<std::collections::HashSet<u32>>()));
    let (of, tables) = (object.clone(), written.clone());
    ctx.register_udf(udf("pg_column_is_updatable", to_bool, move |a, n| {
        let (oids, places) = (of(&a[0])?, int_arg(&a[1])?);
        Ok(yes_or_no((0..n).map(|i| Some(tables.contains(&oids[i]?) && places[i]? > 0))))
    }));
    ctx.register_udf(udf("pg_relation_is_updatable", |_| DataType::Int32, move |a, n| {
        let oids = object(&a[0])?;
        // (which of them can be: 4 an UPDATE, 8 an INSERT, 16 a DELETE)
        Ok(Arc::new((0..n).map(|i| oids[i].map(|o| if written.contains(&o) { 28 } else { 0 })).collect::<datafusion::arrow::array::Int32Array>()))
    }));
    // Functions and procedures: what they take and give, as `\df` shows them (and a built-in's, as `functions` said them: `\dfS`).
    // Made at the first call, as each body is parsed for it: a catalog query that asks for none pays nothing.
    let made = l.clone();
    let said = Arc::new(std::sync::LazyLock::new(move || made.routines.iter().map(|(oid, _, _, r)| (*oid, signature(&made, r))).collect::<BTreeMap<u32, [Option<String>; 4]>>()));
    for (at, name) in ["pg_get_function_result", "pg_get_function_arguments", "pg_get_function_identity_arguments", "pg_get_function_sqlbody"].into_iter().enumerate() {
        let (said, l) = (said.clone(), l.clone());
        ctx.register_udf(udf(name, to_text, move |a, n| {
            let of = |oid: u32| match (said.get(&oid), l.functions.said.get(&oid)) {
                (Some(own), _) => own[at].clone(),
                (_, Some((result, _))) if at == 0 => Some(result.clone()),
                (_, Some((_, arguments))) if at < 3 => Some(arguments.clone()),
                _ => None,
            };
            let v = int_arg(&a[0])?;
            Ok(texts_out((0..n).map(|i| of(v[i]? as u32))))
        }));
    }
    for name in ["pg_relation_size", "pg_total_relation_size", "pg_table_size"] {
        let (sizes, rels) = (sizes.clone(), rels.clone());
        ctx.register_udf(udf(name, |_| DataType::Int64, move |a, n| {
            let oids: Vec<Option<u32>> = match a[0].data_type().is_integer() {
                true => int_arg(&a[0])?.into_iter().map(|o| o.map(|o| o as u32)).collect(),
                false => text_arg(&a[0])?.iter().map(|x| x.as_deref().and_then(|x| rels.oid(x))).collect(),
            };
            Ok(Arc::new((0..n).map(|i| oids[i].map(|o| *sizes.get(&o).unwrap_or(&0) as i64)).collect::<datafusion::arrow::array::Int64Array>()))
        }));
    }
    ctx.register_udf(udf("pg_indexes_size", |_| DataType::Int64, |_, n| Ok(Arc::new(datafusion::arrow::array::Int64Array::from(vec![0; n])))));
    ctx.register_udf(udf("txid_current", |_| DataType::Int64, |_, n| Ok(Arc::new(datafusion::arrow::array::Int64Array::from(vec![1; n.max(1)])))));
    // A database's size is its relations' bytes, for this database by oid or name and NULL for another.
    // Pondra counts no scans, and every table is in the default tablespace.
    let (here, bytes) = (l.database.clone(), l.rels.iter().map(|r| r.bytes as i64).sum::<i64>());
    ctx.register_udf(udf("pg_database_size", |_| DataType::Int64, move |a, n| {
        let this: Vec<bool> = match a[0].data_type().is_integer() {
            true => int_arg(&a[0])?.iter().map(|id| *id == Some(16384)).collect(),
            false => text_arg(&a[0])?.iter().map(|name| name.as_deref() == Some(here.as_str())).collect(),
        };
        Ok(Arc::new((0..n).map(|i| this[i].then_some(bytes)).collect::<datafusion::arrow::array::Int64Array>()))
    }));
    ctx.register_udf(udf("pg_stat_get_numscans", |_| DataType::Int64, |_, n| Ok(Arc::new(datafusion::arrow::array::Int64Array::from(vec![0; n])))));
    ctx.register_udf(udf("pg_tablespace_location", to_text, |_, n| Ok(texts_out((0..n).map(|_| Some(String::new()))))));
    // A routine's CREATE statement, as `SHOW CREATE` writes it. A caller who may not see code gets NULL.
    let code = l.code;
    let lk = l.clone();
    ctx.register_udf(udf("pg_get_functiondef", to_text, move |a, n| {
        let ids = int_arg(&a[0])?;
        Ok(texts_out((0..n).map(|i| {
            let (_, schema, name, r) = lk.routines.iter().find(|(id, ..)| Some(*id as i64) == ids[i])?;
            let lake_name = if schema == crate::text::PUBLIC { name.clone() } else { format!("{schema}.{name}") };
            code.then(|| crate::objects::routine_sql(&crate::objects::name_sql(&lake_name), r))
        })))
    }));
    // SQLAlchemy's identity query: the sequence a column counts by (its options are `identity_options`, below).
    let (lk, by_name) = (l.clone(), rels.clone());
    ctx.register_udf(udf("pg_get_serial_sequence", to_text, move |a, n| {
        let (tables, columns) = (text_arg(&a[0])?, text_arg(&a[1])?);
        let named = (0..n).map(|i| match (tables[i].as_deref(), columns[i].as_deref()) {
            (Some(table), Some(column)) => serial_sequence(&lk, &by_name, table, column),
            _ => Ok(None),
        });
        Ok(texts_out(named.collect::<datafusion::error::Result<Vec<_>>>()?))
    }));
    // The identity options `identity_of` puts in place of SQLAlchemy's subquery: (attrelid, attname, attidentity).
    ctx.register_udf(json_udf("identity_options", move |a, n| {
        let (relids, columns, kinds) = (int_arg(&a[0])?, text_arg(&a[1])?, text_arg(&a[2])?);
        Ok(texts_out((0..n).map(|i| identity_options(&l, relids[i]? as u32, columns[i].as_deref()?, kinds[i].as_deref()?))))
    }));
}

/// Postgres's catalog, its functions and its `information_schema` in `ctx`, for a client logged in as `user`: what `sql` names of
/// them, of the database the session is in.
pub async fn register(ctx: &SessionContext, lake: &Lake, user: &str, sql: &str) -> Result<()> {
    let path = crate::path::current(lake, &crate::rights::Scope::of_session(ctx.state_ref().read().config()));
    registered(ctx, lake, user, sql, path.filter(|p| p.database() != p.here).map(|p| p.database().to_string())).await
}

/// `register`, of the database attached here as `other`, else of `lake` itself (which a view of `lake` lists wherever the session is).
async fn registered(ctx: &SessionContext, lake: &Lake, user: &str, sql: &str, other: Option<String>) -> Result<()> {
    let code = code(sql);
    let words: std::collections::HashSet<&str> = code.split(|c: char| !(c.is_alphanumeric() || c == '_')).collect();
    let scope = crate::rights::Scope::of_session(ctx.state_ref().read().config()); // (whose the session is: what its catalog shows)
    // (a view's columns: its `attnum`s and a key's `conkey`, which name them, need them too)
    // (information_schema's tables, schemata and views lists don't: a view is planned only for what lists its columns)
    let listing = LISTING.try_with(|_| ()).is_ok();
    let columns = !listing && ["pg_attribute", "pg_constraint", "pg_description", "columns", "column_privileges"].iter().any(|w| words.contains(w));
    // (and the log's rows only for SQL that sizes tables: they cost a read of the log tail's entries)
    let counts = ["n_live_tup", "reltuples", "pg_stat"].iter().any(|w| code.contains(w));
    // (and stored texts said as the session's path reads them only for SQL that shows one: where that hides public's names, each is parsed)
    let texts = TEXTS.iter().any(|w| words.contains(w));
    // (under `USE` of an attached lake, its catalog is shown, as Postgres shows the connection's database's: its tables,
    // and its name as `table_catalog` and `current_database`'s row; the list of databases stays this node's)
    let (mut l, other) = match other.as_deref() {
        Some(db) => {
            let shown = crate::ddl::database(lake, db).await?.ok_or_else(|| anyhow::anyhow!("no database {db}"))?;
            let mut l = lakes(&shown, user, columns, counts, texts, &scope, Some(db)).await?;
            l.database = db.to_string(); // (the name it is attached by here, not its own lake's folder's)
            l.databases = std::iter::once(crate::ddl::lake_name(lake)).chain(lake.attached.read().unwrap().iter().map(|(n, _)| n.clone())).collect();
            (l, Some(shown))
        }
        None => (lakes(lake, user, columns, counts, texts, &scope, None).await?, None),
    };
    crate::query::mark("catalog's relations listed");
    let every = !speaks() || words.contains(EVERY_DATABASE);
    if every && !listing && words.contains(PG_INFO) && OTHERS_LISTED.iter().any(|t| words.contains(t)) {
        l.others = others(lake, &l.database, user, columns, texts, &scope).await?; // (the other databases a session reads by name: `Other`)
    }
    if ["pg_proc", "pondra_regproc", "pondra_regprocedure", "to_regproc", "to_regprocedure"].iter().any(|w| words.contains(w)) || (words.contains(PG_INFO) && ["routines", "parameters"].iter().any(|t| words.contains(t))) {
        l.functions = functions(ctx, lake, &l).await?;
        crate::query::mark("catalog's functions listed");
    }
    if words.contains("pg_stat_activity") {
        l.activity = activity(lake, &l, &scope);
    }
    if PRIVILEGE_CALLS.iter().any(|(call, ..)| words.contains(call)) {
        // (the rights of another role than the session's, of those it may see: each one the statement writes, or all where it asks
        // of one by a column, an oid or a parameter)
        let written = roles_asked(sql);
        for m in l.members.iter().filter(|m| written.as_ref().is_none_or(|roles| roles.contains(&m.name))) {
            if let Ok(p) = crate::users::principal(lake, &m.name).await {
                l.rights.others.insert(m.name.clone(), p.scope);
            }
        }
        for none in ["public", DATABASE_OWNER.1] {
            l.rights.others.entry(none.into()).or_insert_with(crate::rights::Scope::nothing);
        }
    }
    if ["has_sequence_privilege", "pg_sequences"].iter().any(|w| words.contains(w)) {
        // (an attached lake's sequence moves from here too, for whoever's grants name a table of it that takes from it: `seq::may_move`)
        let mut takers = crate::seq::all_takers(other.as_deref().unwrap_or(lake)).await?;
        l.rights.taken = l.sequences.iter().map(|q| (q.oid, q.table.iter().cloned().chain(takers.remove(&q.lake_name).unwrap_or_default()).collect())).collect();
    }
    let l = Arc::new(l);
    let catalog = ctx.catalog(&crate::ddl::lake_name(lake)).expect("the lake's catalog");
    let pg = Arc::new(MemorySchemaProvider::new());
    let want = |t: &str| words.contains(t); // (a table's name, as the rewritten statement has it)
    for (name, t) in tables(&l, &want)? {
        pg.register_table(name.to_string(), t)?;
    }
    catalog.register_schema("pg_catalog", pg)?;
    let info = Arc::new(MemorySchemaProvider::new());
    for (name, t) in information_schema(&l, &want)? {
        info.register_table(name.to_string(), t)?;
    }
    catalog.register_schema(PG_INFO, info)?;
    let process = words.contains("current_setting") && crate::node_metrics::sees_process(lake, &scope).await; // (a node's own settings that only whoever runs it may examine)
    register_functions(ctx, l, lake.node.clone(), process);
    register_signals(ctx, lake, scope);
    Ok(())
}

/// `pg_stat_activity`'s rows: the connections to the node's Postgres door (`backends.rs`), as Postgres 16 shows each: to a
/// superuser and its own user whole, to anyone else only whose it is, where and in which application.
fn activity(lake: &Lake, l: &Lakes, scope: &crate::rights::Scope) -> Vec<Vec<ScalarValue>> {
    let sessions = crate::temp::sessions(lake);
    let Some(backends) = sessions.as_ref().and_then(|at| at.backends.get()) else { return vec![] };
    let time = |us: i64| ScalarValue::TimestampMicrosecond(Some(us), Some("UTC".into()));
    let database = |of: &crate::rights::Scope| crate::path::current(lake, of).map(|p| p.database().to_string());
    backends.activity(scope, database).into_iter().map(|a| {
        let db = a.database.unwrap_or_else(|| crate::ddl::lake_name(lake));
        let mut row = vec![o(l.database_oid(&db)), s(db), i4(a.pid), n(), o(l.role_oid(&a.user)), s(a.user), s(a.application)];
        match a.seen {
            None => row.extend((0..13).map(|_| n()).chain([s("<insufficient privilege>"), n()])),
            Some(a) => {
                let (began, text) = a.query.map_or_else(|| (n(), s("")), |(at, text)| (time(at), s(text)));
                let active = a.state == "active";
                let waits = |for_: &str| if active { n() } else { s(for_) };
                row.extend([s(a.from.ip().to_string()), n(), i4(a.from.port().into()), time(a.since), if active { began.clone() } else { n() }, began, a.changed.map_or_else(n, time),
                    waits("Client"), waits("ClientRead"), s(a.state), n(), n(), n(), text, s("client backend")]);
            }
        }
        row
    }).collect()
}

/// `pg_backend_pid()`, `pg_cancel_backend(pid)` and `pg_terminate_backend(pid)`, over the connections to the node's Postgres
/// door (`backends.rs`), for whoever `scope` is for. A session that has none, HTTP's, has the process's pid.
fn register_signals(ctx: &SessionContext, lake: &Lake, scope: crate::rights::Scope) {
    let (here, sessions) = (crate::temp::here(), crate::temp::sessions(lake));
    ctx.register_udf(udf("pg_backend_pid", |_| DataType::Int32, move |_, n| {
        let own = here.as_ref().and_then(|h| h.at.backends.get()?.of_session(&h.name));
        Ok(Arc::new(datafusion::arrow::array::Int32Array::from(vec![own.unwrap_or(std::process::id() as i32); n.max(1)])))
    }));
    for (name, ends) in [("pg_cancel_backend", false), ("pg_terminate_backend", true)] {
        let (sessions, scope) = (sessions.clone(), scope.clone());
        let takes = (1..=1 + usize::from(ends)).map(TypeSignature::Any).collect(); // (and how long to wait for its end, which isn't waited for)
        ctx.register_udf(crate::pg_functions::function(name, Signature::one_of(takes, Volatility::Volatile), |_| DataType::Boolean, move |a, _| {
            let nobody = Arc::default(); // (no Postgres door: every number is nobody's)
            let backends = sessions.as_ref().and_then(|at| at.backends.get()).unwrap_or(&nobody);
            let sent = int_arg(&a[0])?.into_iter().map(|pid| pid.map(|pid| backends.signal(&scope, pid, ends)).transpose()).collect::<anyhow::Result<Vec<Option<bool>>>>();
            Ok(Arc::new(datafusion::arrow::array::BooleanArray::from(sent.map_err(crate::codes::for_datafusion)?)))
        }));
    }
}

const PG_INFO: &str = "pg_information_schema"; // (DataFusion keeps `information_schema` to itself)

/// The catalog's tables, `information_schema`'s and the functions that show a stored text: a view's query, a DEFAULT, a CHECK, an index's
/// key, a function's body or its parameters' defaults.
const TEXTS: [&str; 16] = ["pg_attrdef", "pg_constraint", "pg_indexes", "pg_matviews", "pg_proc", "pg_views", "columns", "parameters", "routines", "views",
    "pg_get_constraintdef", "pg_get_function_arguments", "pg_get_function_sqlbody", "pg_get_functiondef", "pg_get_indexdef", "pg_get_viewdef"];

/// The session's functions as DataFusion's own `information_schema` lists them (`Functions`): the statement's session
/// registered every one (`engine::Calls::every`: it names `information_schema` or `pg_proc`).
/// (Boxed where it is made: one copy of its body and its drop glue in the program, not one in each codegen unit that awaits it, step 16.)
fn functions<'a>(ctx: &'a SessionContext, lake: &'a Lake, l: &'a Lakes) -> futures::future::BoxFuture<'a, Result<Arc<Functions>>> {
    Box::pin(functions_body(ctx, lake, l))
}

/// `functions`'s body, as its box polls it.
async fn functions_body(ctx: &SessionContext, lake: &Lake, l: &Lakes) -> Result<Arc<Functions>> {
    let (names, kept) = (names(ctx), lake.state::<Listed>()?);
    if let Some((at, listed)) = &*kept.0.lock().unwrap() {
        if *at == names {
            return Ok(listed.clone());
        }
    }
    use datafusion::arrow::array::AsArray;
    let read = |sql: &'static str| async move { crate::engine::collect(crate::engine::sql(ctx, sql).await?).await };
    let routines = read("SELECT routine_name, is_deterministic, data_type, function_type, description, syntax_example FROM information_schema.routines").await?;
    let parameters = read("SELECT specific_name, ordinal_position, parameter_mode, parameter_name, data_type, parameter_default, is_variadic, rid FROM information_schema.parameters").await?;
    let db = n; // (the database: the reader's name for it, set as they're listed, `information_schema`)
    let mut said = HashMap::new();
    let text = |b: &RecordBatch, c: &str, i: usize| b.column_by_name(c).and_then(|a| a.as_string_opt::<i32>()).filter(|a| a.is_valid(i)).map(|a| a.value(i).to_string());
    let mut rows = vec![];
    // (each name's kinds, with whether it is deterministic and its result type, for `pg_proc`: a kind's first row's. A name
    // may be a scalar function and a table function, as `generate_series` is)
    let mut kinds: BTreeMap<String, Vec<(String, bool, Option<String>)>> = BTreeMap::new();
    for batch in &routines {
        let deterministic = batch.column_by_name("is_deterministic").and_then(|a| a.as_boolean_opt().cloned());
        for i in 0..batch.num_rows() {
            let Some(name) = text(batch, "routine_name", i) else { continue };
            let sure = deterministic.as_ref().filter(|a| a.is_valid(i)).map(|a| a.value(i));
            let (kind, all) = (text(batch, "function_type", i).unwrap_or_default(), kinds.entry(name.clone()).or_default());
            if !all.iter().any(|k| k.0 == kind) {
                all.push((kind, sure == Some(true), text(batch, "data_type", i)));
            }
            let yes = sure.map_or_else(n, |v| s(if v { "YES" } else { "NO" }));
            let own = (text(batch, "description", i), text(batch, "syntax_example", i));
            let (about, example) = crate::function_texts::said(&name, (own.0.as_deref(), own.1.as_deref()));
            let (about, example) = (about.map_or_else(n, s), example.map_or_else(n, s));
            rows.push(vec![db(), s("pg_catalog"), s(builtin(&name)), db(), s("pg_catalog"), s(name), s("FUNCTION"),
                text(batch, "data_type", i).map_or_else(n, |t| s(pg_word(l, &mut said, &t))), s("EXTERNAL"), n(), s("INTERNAL"), yes,
                text(batch, "function_type", i).map_or_else(n, s), about, example]);
        }
    }
    let routines = batch(ROUTINES, rows)?;
    let mut rows = vec![];
    // (each signature's arguments, by place, as (place, type, name, variadic), and its result: `pg_proc`'s rows)
    let mut sigs: BTreeMap<(String, u8), (Vec<(i32, u32, Option<String>, bool)>, Option<u32>)> = BTreeMap::new();
    for batch in &parameters {
        let (at, variadic, rid) = (batch.column_by_name("ordinal_position"), batch.column_by_name("is_variadic"), batch.column_by_name("rid"));
        let at = at.and_then(|a| a.as_primitive_opt::<datafusion::arrow::datatypes::UInt64Type>().cloned());
        let variadic = variadic.and_then(|a| a.as_boolean_opt().cloned());
        let rid = rid.and_then(|a| a.as_primitive_opt::<datafusion::arrow::datatypes::UInt8Type>().cloned());
        for i in 0..batch.num_rows() {
            let Some(name) = text(batch, "specific_name", i) else { continue };
            let out = text(batch, "parameter_mode", i).unwrap_or_default();
            let (place, many, sig) = (at.as_ref().map(|a| a.value(i) as i32), variadic.as_ref().is_some_and(|a| a.is_valid(i) && a.value(i)), rid.as_ref().map_or(0, |a| a.value(i)));
            let typ = text(batch, "data_type", i);
            let (args, result) = sigs.entry((name.clone(), sig)).or_default();
            match out == "OUT" {
                true => *result = Some(typ.as_deref().map_or(ANY, listed_oid)),
                false => args.push((place.unwrap_or(0), typ.as_deref().map_or(ANY, listed_oid), text(batch, "parameter_name", i), many)),
            }
            rows.push(vec![db(), s("pg_catalog"), s(builtin(&name)), place.map_or_else(n, i4), s(out.clone()), s(if out == "OUT" { "YES" } else { "NO" }), s("NO"),
                text(batch, "parameter_name", i).map_or_else(n, s), typ.map_or_else(n, |t| s(pg_word(l, &mut said, &t))), text(batch, "parameter_default", i).map_or_else(n, s),
                variadic.as_ref().map_or_else(n, |a| b(a.value(i))), rid.as_ref().map_or_else(n, |a| ScalarValue::UInt8(Some(a.value(i))))]);
        }
    }
    let parameters = batch(PARAMETERS, rows)?;
    // (`pg_proc`'s: one row a signature of each kind, under `pg_catalog`, by Postgres's type oids; a table function, or a
    // name with no parameters listed, one row of none (the signatures listed are its other kinds'). Not a type function's
    // name: `tables` lists those, and a driver joins a type's `typreceive` on it, Npgsql)
    let typed: std::collections::HashSet<String> = type_functions().into_iter().collect();
    let word = |typ: u32| l.format_type(typ, -1).unwrap_or_else(|| if typ == 2249 { "record".into() } else { "any".into() });
    let (mut rows, mut words) = (vec![], HashMap::new());
    // (one row a name, kind and Postgres's argument types, as Postgres keeps one: DataFusion's signatures of Int8 and Int16
    // are both `smallint`s here, and a table function is a function as a scalar one is: its row first, as a name of both
    // (`generate_series`) is Postgres's set-returning one)
    let mut seen: std::collections::HashSet<(&str, &str, Vec<u32>)> = std::collections::HashSet::new();
    for (name, kinds) in kinds.iter_mut().filter(|(name, _)| !typed.contains(*name)) {
        kinds.order_by_key(|k| k.0 != "TABLE");
        for (kind, deterministic, returns) in kinds.iter() {
            let table = kind == "TABLE";
            let mut theirs: Vec<(u8, (Vec<(i32, u32, Option<String>, bool)>, Option<u32>))> = vec![];
            if !table {
                theirs = sigs.range((name.clone(), 0)..=(name.clone(), u8::MAX)).map(|((_, r), s)| (*r, s.clone())).collect();
            }
            if theirs.is_empty() {
                theirs.push((0, (vec![], None)));
            }
            let letter = match kind.as_str() {
                "AGGREGATE" => "a",
                "WINDOW" => "w",
                _ => "f",
            };
            for (rid, (mut args, result)) in theirs {
                args.order_by_key(|a| a.0);
                if !seen.insert((name.as_str(), letter, args.iter().map(|a| a.1).collect())) {
                    continue;
                }
                let fid = oid("fp", &format!("{name}/{kind}/{rid}"));
                let result = if table { 2249 } else { result.or_else(|| returns.as_deref().map(listed_oid)).unwrap_or(ANY) };
                let called: Vec<String> = args.iter().map(|a| a.2.clone().unwrap_or_default()).collect();
                let shown: Vec<String> = args.iter().map(|(_, typ, name, many)| [many.then_some("VARIADIC".to_string()), name.clone(), Some(word(*typ))].into_iter().flatten().collect::<Vec<_>>().join(" ")).collect();
                words.insert(fid, (if table { "SETOF record".to_string() } else { word(result) }, shown.join(", ")));
                rows.push(vec![o(fid), s(name.clone()), o(11), o(10), o(12), f4(1.0), f4(if table { 1000.0 } else { 0.0 }), o(args.iter().find(|a| a.3).map_or(0, |a| a.1)), s("-"),
                    s(letter), b(false), b(false), b(false), b(table), s(if *deterministic { "i" } else { "v" }), s("s"),
                    i2(args.len() as i16), i2(0), o(result), ScalarValue::List(ScalarValue::new_list_nullable(&args.iter().map(|a| o(a.1)).collect::<Vec<_>>(), &OID)), n(), n(),
                    if called.iter().any(|n| !n.is_empty()) { texts(&called) } else { n() }, n(), n(), s(name.clone()), n(), n(), n(), n()]);
            }
        }
    }
    let listed = Arc::new(Functions { routines, parameters, proc: batch(&proc_columns(), rows)?, said: words });
    *kept.0.lock().unwrap() = Some((names, listed.clone()));
    Ok(listed)
}

/// The tables of `information_schema` that list the other databases a session reads by name too (`Other`): what names them.
const OTHERS_LISTED: [&str; 4] = ["schemata", "tables", "columns", "views"];

/// The alias a statement gives one of them to be told of every database whichever door it came by, as `SHOW DATABASES` and
/// `SHOW SCHEMAS` are. Without it a request that speaks Postgres (`POSTGRES`) is told of the database it is in alone, as
/// Postgres tells it: a migration that asks whether a table is there found another database's, and a tool that lists a
/// table's columns had each once a database.
pub(crate) const EVERY_DATABASE: &str = "every_database";

/// The tables `information_schema.tables` lists in each database's `information_schema`: Postgres's (`INFO_TABLES`) and the one
/// only DataFusion has (a statement naming it reads DataFusion's own).
fn info_listed() -> impl Iterator<Item = &'static str> {
    let mut all: Vec<&str> = INFO_TABLES.iter().copied().chain(["df_settings"]).collect();
    all.sort_unstable();
    all.into_iter()
}

/// `sql`'s code, lowercased, for the words of the tables it reads: its strings and comments left out (a quoted name is
/// code). dbt's list of what reads what says `'information_schema'` in a string: every view was planned for its columns,
/// 64 ms on a lake of 150 tables and 150 views; and `pg_tables` isn't information_schema's `tables` (12-01 dbt bench).
fn code(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    crate::text::stretches(sql, |s, r| match s {
        crate::text::Stretch::Code => out.push_str(&sql[r]),
        crate::text::Stretch::Quoted if sql[r.clone()].starts_with('"') => out.push_str(&sql[r]),
        _ => out.push(' '),
    });
    out.to_lowercase()
}
const INFO_TABLES: &[&str] = &["schemata", "tables", "columns", "views", "table_constraints", "key_column_usage", "routines", "parameters", "referential_constraints",
    "constraint_column_usage", "sequences", "table_privileges", "column_privileges", "routine_privileges"];

// ---------------------------------------------------------------- Postgres's SQL, said DataFusion's way

/// asyncpg's lookup of the types a statement's columns or parameters are that it has no codec for (an enum's oid, a vector's):
/// `introspection.INTRO_LOOKUP_TYPES`, a recursive walk to each type's base, element, range and attribute types. It answers
/// its own query only here (`driver_query`): the lake's catalog has no domain, range or composite type, so the walk is a
/// type and, for an array, its element, one deeper, with the same columns, and the same parameter, a list of oids. Without
/// it asyncpg can't read such a column at all (it has no fallback).
const ASYNCPG_TYPES: &str = "WITH ti AS (
    SELECT t.oid AS oid, ns.nspname AS ns, t.typname AS name, t.typtype AS kind, CAST(NULL AS oid) AS basetype, t.typelem AS elemtype,
        elem_t.typdelim AS elemdelim, CAST(NULL AS oid) AS range_subtype, CAST(NULL AS oid[]) AS attrtypoids, CAST(NULL AS text[]) AS attrnames
    FROM pg_catalog.pg_type AS t
    INNER JOIN pg_catalog.pg_namespace AS ns ON ns.oid = t.typnamespace
    LEFT JOIN pg_catalog.pg_type AS elem_t ON t.typlen = -1 AND t.typelem != 0 AND t.typelem = elem_t.oid
), tree AS (
    SELECT ti.*, 0 AS depth FROM ti WHERE ti.oid = any($1::oid[])
    UNION ALL
    SELECT e.*, 1 AS depth FROM ti AS e INNER JOIN ti AS r ON e.oid = r.elemtype WHERE r.oid = any($1::oid[])
)
SELECT DISTINCT *, basetype::regtype::text AS basetype_name, elemtype::regtype::text AS elemtype_name, range_subtype::regtype::text AS range_subtype_name
FROM tree ORDER BY depth DESC";

/// The query Pondra answers in place of a driver's own catalog query that DataFusion can't plan as written (`ASYNCPG_TYPES`),
/// known by its words: the same columns, read the lake's way, over the same list of oids: `$1` where the statement is
/// described, the value bound in its place where it runs (`pg::bind` writes it into the driver's text first).
pub(crate) fn driver_query(sql: &str) -> Option<String> {
    if !(sql.contains("typeinfo_tree") && sql.contains("attrtypoids")) {
        return None;
    }
    let at = sql.find("any(")? + "any(".len();
    let list = &sql[at..at + sql[at..].find("::oid[])")?];
    Some(ASYNCPG_TYPES.replace("$1", list.trim()))
}

/// A catalog query's text parsed as Postgres's, and one that dialect refuses as Pondra's own: a `t.* EXCLUDE (k)`, which a user
/// may write, and which the front writes for the `*` of a join by names (`using.rs`) before a door but the port reads the text.
fn parsed(sql: &str) -> Option<Vec<ast::Statement>> {
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
    Parser::parse_sql(&PostgreSqlDialect {}, sql).and_then(crate::parsed::settled).or_else(|_| crate::parsed::generic(&crate::grouping::text(sql))).ok()
}

/// `sql` with what only Postgres says said so DataFusion takes it: catalog tables by their
/// schema, `OPERATOR(pg_catalog.~)` as `~`, `::regclass` and its kin as functions,
/// `current_user` as the user, but in what the statement stores for others to read (`path::keeps`). Unchanged if it doesn't
/// parse (`parsed`).
pub fn rewrite(sql: &str, user: &str, schema: &str) -> String {
    if let Some(query) = crate::friendly::summarized(sql) {
        return format!("SUMMARIZE {}", rewrite(query, user, schema)); // (DuckDB's: no statement of the parser's)
    }
    let Some(mut stmts) = parsed(&plain_any(sql)) else { return sql.to_string() };
    let mut r = Rewriter { user: if user.is_empty() { "pondra" } else { user }, schema, aliases: Aliases::default(), tableoids: crate::text::contains_ci(sql, "tableoid"), keeps: Default::default() };
    for s in stmts.iter_mut().filter(|s| !stored_as_written(s)) {
        let _ = crate::walk::visit(&*s, &mut r.aliases);
        // (a table a statement makes or writes keeps its name: Postgres makes `CREATE TABLE
        // pg_stat_user_tables (…)` in the current schema; only reads look in pg_catalog first)
        let written = target(s).cloned();
        let _ = crate::walk::visit_mut(s, &mut r);
        if let ast::Statement::Prepare { data_types, .. } = s {
            data_types.iter_mut().for_each(|t| r.plain_type(t)); // (`PREPARE p(pg_catalog.oid) AS …`: pg_dump's)
        }
        if let (Some(name), Some(t)) = (written, target(s)) {
            *t = name;
        }
    }
    crate::grouping::printable(&mut stmts); // (read in Postgres's dialect, and the print is read in Pondra's own)
    stmts.iter().map(crate::text::sql).collect::<Vec<_>>().join("; ")
}

/// Is `s` a CREATE VIEW, a CREATE MACRO or a CREATE FUNCTION whose query reads the catalog and is kept as it was written, as one made at
/// another door is, for whoever reads it (`for_views`, `said`)? One that says what only Postgres's own parse reads
/// (`OPERATOR(pg_catalog.~)`), or a bare `user`, is kept as it is rewritten here.
fn stored_as_written(s: &ast::Statement) -> bool {
    let reads = match s {
        ast::Statement::CreateView(v) => !v.materialized && !v.temporary && within(&v.query.to_string()),
        ast::Statement::CreateMacro { definition, .. } => within(&definition.to_string()),
        ast::Statement::CreateFunction(f) => f.function_body.is_some() && within(&s.to_string()),
        _ => false,
    };
    let user = |e: &ast::Expr| match e {
        ast::Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) && f.name.to_string().eq_ignore_ascii_case("user") => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    };
    reads && crate::walk::visit_expressions(s, user).is_continue() && crate::parsed::read(&crate::text::sql(s)).is_ok()
}

/// The table a statement makes, alters or inserts into.
fn target(s: &mut ast::Statement) -> Option<&mut ast::ObjectName> {
    match s {
        ast::Statement::CreateTable(c) => Some(&mut c.name),
        ast::Statement::AlterTable(a) => Some(&mut a.name),
        ast::Statement::Insert(i) => match &mut i.table {
            ast::TableObject::TableName(n) => Some(n),
            _ => None,
        },
        _ => None,
    }
}

struct Rewriter<'a> {
    user: &'a str,
    schema: &'a str, // (the session's current schema: `current_schema()`)
    aliases: Aliases,
    tableoids: bool, // (does the statement name `tableoid`?)
    keeps: crate::path::Keeping, // (which `current_*` stay words where it is now: a view's are its reader's, not its maker's)
}

impl Rewriter<'_> {
    /// Says `t` as a cast to it is said.
    fn plain_type(&mut self, t: &mut ast::DataType) {
        let none = Box::new(ast::Expr::value(ast::Value::Null));
        let mut cast = ast::Expr::Cast { kind: ast::CastKind::Cast, expr: none, data_type: t.clone(), array: false, format: None };
        let _ = crate::walk::visit_mut(&mut cast, self);
        if let ast::Expr::Cast { data_type, .. } = cast {
            *t = data_type;
        }
    }
}

/// The catalog's tables a FROM reads, by the name each goes by there, with what `tableoid` says of a row of it: its own oid
/// (`CATALOG`), or NULL where an outer join found it no row.
fn tableoids(from: &[ast::TableWithJoins]) -> Vec<(String, String)> {
    use ast::JoinOperator as J;
    let mut found = vec![];
    for t in from {
        let outer = t.joins.iter().any(|j| matches!(j.join_operator, J::Left(_) | J::LeftOuter(_) | J::Right(_) | J::RightOuter(_) | J::FullOuter(_)));
        for f in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
            let ast::TableFactor::Table { name, alias, args: None, .. } = f else { continue };
            let table = last_name(name);
            let Some((_, oid)) = CATALOG.iter().find(|(n, _)| *n == table) else { continue };
            let by = alias.as_ref().map_or_else(|| ast::Ident::new(table.as_str()), |a| a.name.clone());
            let keyed = shapes().0.get(table.as_str()).is_some_and(|columns| columns.iter().any(|c| c == "oid"));
            let own = format!("CAST({oid} AS INT UNSIGNED)");
            found.push((by.value.clone(), if outer && keyed { format!("CASE WHEN {by}.oid IS NOT NULL THEN {own} END") } else { own }));
        }
    }
    found
}

/// The names a statement's own queries give the catalog's vectors (`i.indoption AS i_indoption`, whose subscripts count from 0
/// too) and `_pg_expandarray`'s elements (pgjdbc's `(keys).x`): gathered before the rewrite, as a query's list is visited before
/// the derived table it reads.
#[derive(Default)]
struct Aliases {
    vectors: Vec<String>,
    expanded: Vec<String>,
    /// The names its FROMs give their relations, which a `t.*` may be of (`pg_class.*` of `mine AS pg_class`).
    relations: Vec<String>,
}

impl Aliases {
    /// A column that is an int2vector or oidvector in Postgres.
    fn vector(&self, e: &ast::Expr) -> bool { column_name(e).is_some_and(|n| VECTORS.iter().any(|v| v.0 == n) || self.vectors.contains(&n)) }
}

impl ast::Visitor for Aliases {
    type Break = ();

    fn pre_visit_table_factor(&mut self, f: &ast::TableFactor) -> ControlFlow<()> {
        if let ast::TableFactor::Table { alias: Some(a), .. } | ast::TableFactor::Derived { alias: Some(a), .. } = f {
            self.relations.push(a.name.value.to_lowercase());
        }
        ControlFlow::Continue(())
    }

    // (a query's after those it reads from: a name given to a name is one too)
    fn post_visit_select(&mut self, select: &ast::Select) -> ControlFlow<()> {
        for item in &select.projection {
            let ast::SelectItem::ExprWithAlias { expr, alias } = item else { continue };
            if self.vector(expr) {
                self.vectors.push(alias.value.to_lowercase());
            }
            if matches!(expr, ast::Expr::Function(f) if last_name(&f.name) == "_pg_expandarray") {
                self.expanded.push(alias.value.to_lowercase());
            }
        }
        ControlFlow::Continue(())
    }
}

fn is_pg_table(name: &str) -> bool { CATALOG.iter().any(|(n, _)| *n == name) }

/// The name a session has a catalog's table by, where `name` is another of its names: `pg_class`, `information_schema.tables`.
fn catalogs_name<'a>(name: impl Iterator<Item = &'a ast::Ident>) -> Option<Vec<ast::Ident>> {
    let parts: Vec<String> = name.map(|i| i.value.to_lowercase()).collect();
    let (schema, t) = match parts.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [t] | [_, "pg_catalog", t] if is_pg_table(t) => ("pg_catalog", t),
        ["information_schema", t] | [_, "information_schema", t] if INFO_TABLES.contains(&t) => (PG_INFO, t),
        _ => return None,
    };
    Some(vec![ast::Ident::new(schema), ast::Ident::new(t)])
}

/// A column that names a function (Postgres's `regproc`), kept here as its name.
fn regproc(e: &ast::Expr) -> bool {
    let name = match e {
        ast::Expr::Identifier(i) => i.value.to_lowercase(),
        ast::Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.to_lowercase()).unwrap_or_default(),
        _ => return false,
    };
    matches!(name.as_str(), "typinput" | "typoutput" | "typreceive" | "typsend" | "typmodin" | "typmodout" | "typanalyze" | "typsubscript" | "aggfnoid" | "oprcode")
}

/// The type of `REGS` an expression is of, where it is a cast to one as `Rewriter` writes it (`pondra_regclass(x)`) or
/// Postgres's own function (`to_regclass(x)`).
fn reg(e: &ast::Expr) -> Option<&'static str> {
    match e {
        ast::Expr::Nested(inner) => reg(inner),
        ast::Expr::Function(f) => {
            let name = last_name(&f.name);
            REGS.iter().find(|(_, cast, own)| name == *cast || name == *own).map(|r| r.0)
        }
        _ => None,
    }
}

/// A call's arguments that are expressions.
fn args_mut(f: &mut ast::Function) -> impl Iterator<Item = &mut ast::Expr> {
    let args = match &mut f.args {
        ast::FunctionArguments::List(l) => l.args.as_mut_slice(),
        _ => &mut [],
    };
    args.iter_mut().filter_map(|a| match a {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    })
}

/// The first argument of the call `e` is.
fn first_of(e: &mut ast::Expr) -> Option<&mut ast::Expr> {
    match e {
        ast::Expr::Nested(inner) => first_of(inner),
        ast::Expr::Function(f) => args_mut(f).next(),
        _ => None,
    }
}

/// `e` as its object's name, where it is of a type of `REGS` and is read as a text (`c.oid::regclass || ' '`).
fn as_reg_name(e: &mut ast::Expr) {
    if let Some(named) = reg(e).and_then(|kind| expr(&format!("pondra_regname({}, '{kind}')", crate::text::print(&*e)))) {
        *e = named;
    }
}

/// `e`, a string beside a value of the type `kind`, as that type: Postgres reads it as the other side's (`conrelid::regclass = 't'`).
fn as_reg(e: &mut ast::Expr, kind: &str) {
    if matches!(e, ast::Expr::Value(v) if matches!(v.value, ast::Value::SingleQuotedString(_))) {
        if let Some(read) = expr(&format!("pondra_{kind}({})", crate::text::print(&*e))) {
            *e = read;
        }
    }
}

/// The operator Postgres's `OPERATOR(pg_catalog.=)` names, where DataFusion has it.
fn plain_operator(op: &ast::BinaryOperator) -> Option<ast::BinaryOperator> {
    use ast::BinaryOperator as B;
    let B::PGCustomBinaryOperator(parts) = op else { return None };
    Some(match parts.last()?.as_str() {
        "=" => B::Eq,
        "<>" | "!=" => B::NotEq,
        "<" => B::Lt,
        "<=" => B::LtEq,
        ">" => B::Gt,
        ">=" => B::GtEq,
        "+" => B::Plus,
        "-" => B::Minus,
        "*" => B::Multiply,
        "/" => B::Divide,
        "%" => B::Modulo,
        "||" => B::StringConcat,
        "&" => B::BitwiseAnd,
        "|" => B::BitwiseOr,
        "~" => B::PGRegexMatch,
        "~*" => B::PGRegexIMatch,
        "!~" => B::PGRegexNotMatch,
        "!~*" => B::PGRegexNotIMatch,
        "~~" => B::PGLikeMatch,
        "~~*" => B::PGILikeMatch,
        "!~~" => B::PGNotLikeMatch,
        "!~~*" => B::PGNotILikeMatch,
        "@>" => B::AtArrow,
        "<@" => B::ArrowAt,
        "&&" => B::PGOverlap,
        _ => return None,
    })
}

/// `sql` with `OPERATOR(pg_catalog.=) ANY (…)` (pg_dump's, for `-t`) as `= ANY (…)`: sqlparser takes only an operator said
/// plainly before ANY, ALL and SOME. In its code alone, not in a string or a comment.
fn plain_any(sql: &str) -> std::borrow::Cow<'_, str> {
    static SAID: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)\boperator\s*\(\s*(?:pg_catalog\s*\.\s*)?([-+*/<>=~!@#%^&|`?]+)\s*\)(\s*(?:any|all|some)\b)").expect("a regex")
    });
    if !SAID.is_match(sql) {
        return std::borrow::Cow::Borrowed(sql);
    }
    let mut out = String::with_capacity(sql.len());
    crate::text::stretches(sql, |s, r| match s {
        crate::text::Stretch::Code => out.push_str(&SAID.replace_all(&sql[r], " $1$2")),
        _ => out.push_str(&sql[r]),
    });
    std::borrow::Cow::Owned(out)
}

/// The type an answer's column of `e` is marked with, where a function that makes one is called at its top (`Rewriter::marked`):
/// one of `REGS`, or json or jsonb.
fn mark_of(e: &ast::Expr) -> Option<&'static str> {
    if let Some(kind) = reg(e) {
        return Some(kind);
    }
    match e {
        ast::Expr::Nested(inner) => mark_of(inner),
        ast::Expr::Function(f) => match last_name(&f.name).as_str() {
            "json_build_object" | "json_build_array" | "json_object" | "json_agg" | "json_object_agg" | "to_json" | "row_to_json" | "array_to_json" | "identity_options" | "pondra_json" => Some("json"),
            "jsonb_build_object" | "jsonb_build_array" | "jsonb_object" | "jsonb_agg" | "jsonb_object_agg" | "to_jsonb" | "pondra_jsonb" => Some("jsonb"),
            _ => None,
        },
        _ => None,
    }
}

/// `e`, whose value one of `kind`'s is (a CASE's branch, a scalar subquery's column under its `max`), marked as `kind` by the
/// function a cast to it is (`pondra_regclass`, `pondra_json`): the expression around a function drops the mark the function
/// gives its column.
fn marked(e: &ast::Expr, kind: &str) -> Option<ast::Expr> { expr(&format!("pondra_{kind}({})", crate::text::print(e))) }

/// The catalog's own tables' columns, by table, as `tables` (`pg_catalog`'s) and `information_schema` make them, and the
/// names of `pg_catalog`'s boolean columns: built once, from no lake.
#[allow(clippy::type_complexity)]
fn shapes() -> &'static (HashMap<&'static str, Vec<String>>, HashMap<&'static str, Vec<String>>, std::collections::HashSet<String>) {
    static SHAPES: std::sync::LazyLock<(HashMap<&'static str, Vec<String>>, HashMap<&'static str, Vec<String>>, std::collections::HashSet<String>)> = std::sync::LazyLock::new(|| {
        let empty = Lakes { database: String::new(), databases: vec![], user: String::new(), schemas: vec![], rels: vec![], sequences: vec![], types: vec![], routines: vec![], indexes: vec![], visible: Visible::new(vec![], std::iter::empty()), takes: vec![], row_types: Default::default(), members: vec![], code: false, others: vec![], functions: Arc::default(), activity: vec![], rights: Rights::of(crate::rights::Scope::nothing()) };
        let schemas = |made: Result<Vec<(&'static str, Arc<MemTable>)>>| made.unwrap_or_default().into_iter().map(|(n, t)| (n, datafusion::datasource::TableProvider::schema(t.as_ref()))).collect::<Vec<_>>();
        let names = |s: &[(&'static str, datafusion::arrow::datatypes::SchemaRef)]| s.iter().map(|(n, t)| (*n, t.fields().iter().map(|f| f.name().clone()).collect())).collect();
        let (pg, info) = (schemas(tables(&empty, &|_| true)), schemas(information_schema(&empty, &|_| true)));
        let booleans = pg.iter().flat_map(|(_, t)| t.fields().iter().filter(|f| *f.data_type() == DataType::Boolean).map(|f| f.name().clone()).collect::<Vec<_>>()).collect();
        (names(&pg), names(&info), booleans)
    });
    &SHAPES
}

/// The columns of the catalog's table a statement names, in order: `pg_catalog.pg_attribute` or a bare `pg_attribute`
/// (Postgres reads `pg_catalog` before the search path), `information_schema.columns`. What the front's traces read a
/// catalog table's whole row by (`to_jsonb(a)` of `pg_attribute a`: `host::relation`). None for any other name.
pub(crate) fn columns_of(name: &str) -> Option<Vec<String>> {
    let lower = name.to_ascii_lowercase();
    let (schema, table) = match lower.rsplit_once('.') {
        Some((s, t)) => (Some(s), t),
        None => (None, lower.as_str()),
    };
    match schema {
        None | Some("pg_catalog") => shapes().0.get(table).cloned(),
        Some(s) if s == "information_schema" || s == PG_INFO => shapes().1.get(table).cloned(),
        Some(_) => None,
    }
}

/// One of the catalog's true/false columns (`indisprimary`, `attnotnull`…), which clients compare to `'t'` and `'f'` as
/// Postgres lets them.
fn boolean(e: &ast::Expr) -> bool {
    let name = match e {
        ast::Expr::Identifier(i) => i.value.to_lowercase(),
        ast::Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.to_lowercase()).unwrap_or_default(),
        _ => return false,
    };
    shapes().2.contains(&name)
}

/// A column's name, lower-cased: the last part of `t.col`, or `col`.
fn column_name(e: &ast::Expr) -> Option<String> {
    match e {
        ast::Expr::Identifier(i) => Some(i.value.to_lowercase()),
        ast::Expr::CompoundIdentifier(p) => p.last().map(|i| i.value.to_lowercase()),
        _ => None,
    }
}

/// A vector as Postgres prints it, its elements with spaces between (`1 2`): one cast to text.
fn vector_text(e: &ast::Expr) -> Option<ast::Expr> { expr(&format!("array_to_string({}, ' ')", crate::text::print(e))) }

/// Catalog tables that are always empty here: a subquery that joins one gives no row.
const EMPTY: &[&str] = &["pg_publication_namespace", "pg_publication_rel", "pg_shdescription", "pg_inherits", "pg_collation", "pg_range", "pg_trigger",
    "pg_foreign_table", "pg_partitioned_table", "pg_policy", "pg_statistic_ext", "pg_publication", "pg_event_trigger", "pg_cast", "pg_policies",
    "pg_default_acl", "pg_db_role_setting", "pg_aggregate", "pg_conversion", "pg_foreign_data_wrapper", "pg_foreign_server", "pg_available_extensions", "pg_operator", "pg_opfamily", "pg_amop", "pg_amproc",
    "pg_transform", "pg_ts_config", "pg_ts_dict", "pg_ts_parser", "pg_ts_template", "pg_subscription", "pg_init_privs", "pg_seclabel", "pg_seclabels", "pg_shseclabel", "pg_largeobject_metadata", "pg_user_mappings"];

/// The catalog's columns of options, privileges and settings, lists no object here has, each with the table it is of. Whole
/// names: a user's own column may end as one of these does (`products.options`).
const UNSET: &[(&str, &str)] = &[("reloptions", "pg_class"), ("relacl", "pg_class"), ("attoptions", "pg_attribute"), ("attfdwoptions", "pg_attribute"), ("attacl", "pg_attribute"),
    ("typacl", "pg_type"), ("proacl", "pg_proc"), ("proconfig", "pg_proc"), ("lanacl", "pg_language"), ("datacl", "pg_database"), ("rolconfig", "pg_roles"),
    ("useconfig", "pg_user"), ("spcoptions", "pg_tablespace"), ("spcacl", "pg_tablespace"), ("setconfig", "pg_db_role_setting"), ("defaclacl", "pg_default_acl"), ("extconfig", "pg_extension"),
    ("fdwoptions", "pg_foreign_data_wrapper"), ("fdwacl", "pg_foreign_data_wrapper"), ("srvoptions", "pg_foreign_server"), ("srvacl", "pg_foreign_server"), ("ftoptions", "pg_foreign_table"),
    ("umoptions", "pg_user_mappings"), ("lomacl", "pg_largeobject_metadata")];

/// The table of the catalog that `name` is, lower-cased: `pg_catalog`'s, by its schema or bare (Postgres reads it before the
/// search path), or `information_schema`'s, as written or as `Rewriter` names it. None: one of the lake's, whatever it is called.
fn catalog_table(name: &ast::ObjectName) -> Option<String> {
    let parts: Vec<String> = name.0.iter().filter_map(|p| p.as_ident().map(|i| i.value.to_lowercase())).collect();
    let catalogs = match parts.as_slice() {
        [] => false,
        [table] => is_pg_table(table),
        [.., schema, _] => ["pg_catalog", "information_schema", PG_INFO].contains(&schema.as_str()),
    };
    parts.last().filter(|_| catalogs).cloned()
}

/// Does a FROM item give no row, whatever the query: an always-empty catalog table (`EMPTY`), or the elements of a list no
/// object here has (`UNSET`: psql's `FROM unnest(c.reloptions) x`)?
fn gives_nothing(f: &ast::TableFactor) -> bool {
    let unset = |e: &ast::Expr| column_name(e).is_some_and(|c| UNSET.iter().any(|(column, _)| *column == c));
    match f {
        ast::TableFactor::Table { name, args: None, .. } => catalog_table(name).is_some_and(|t| EMPTY.contains(&t.as_str())),
        ast::TableFactor::Table { name, args: Some(args), .. } => {
            ["unnest", "pg_options_to_table"].contains(&last_name(name).as_str()) && args.args.iter().all(|a| matches!(a, ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) if unset(e)))
        }
        ast::TableFactor::UNNEST { array_exprs, .. } => array_exprs.iter().all(unset),
        _ => false,
    }
}

/// Does a query's FROM give no row, whatever the query: it reads, or joins on every row, what gives none (`gives_nothing`)?
fn reads_nothing(select: &ast::Select) -> bool {
    use ast::JoinOperator as J;
    select.from.iter().any(|t| t.joins.iter().fold(gives_nothing(&t.relation), |none, j| match j.join_operator {
        J::Join(_) | J::Inner(_) | J::CrossJoin(_) => none || gives_nothing(&j.relation),
        J::Right(_) | J::RightOuter(_) => gives_nothing(&j.relation),
        J::FullOuter(_) => none && gives_nothing(&j.relation),
        _ => none, // (a LEFT join keeps the rows before it)
    }))
}

/// Does a subquery read the catalog's tables, and none of the lake's: what its FROM and its derived tables' name?
fn over_catalog(q: &ast::Query) -> bool {
    fn within(t: &ast::TableWithJoins, found: &mut Vec<bool>) {
        for f in std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)) {
            match f {
                ast::TableFactor::Table { name, args: None, .. } => found.push(catalog_table(name).is_some()),
                ast::TableFactor::Derived { subquery, .. } => read(&subquery.body, found),
                ast::TableFactor::NestedJoin { table_with_joins, .. } => within(table_with_joins, found),
                _ => {} // (a function's rows, beside what it is joined to)
            }
        }
    }
    fn read(body: &ast::SetExpr, found: &mut Vec<bool>) {
        match body {
            ast::SetExpr::Select(select) => select.from.iter().for_each(|t| within(t, found)),
            ast::SetExpr::SetOperation { left, right, .. } => [left, right].into_iter().for_each(|side| read(side, found)),
            ast::SetExpr::Query(q) => read(&q.body, found),
            _ => {}
        }
    }
    let mut found = vec![];
    read(&q.body, &mut found);
    !found.is_empty() && found.iter().all(|theirs| *theirs)
}

/// Puts each outer column of a subquery's list that `same` pairs with one of the subquery's own as that one (`settle`), but in no
/// query within the list: one there may name a table of its own as the outer row's is named.
struct Same<'a> {
    same: Vec<(&'a ast::Expr, &'a ast::Expr)>,
    within: usize,
}

impl VisitorMut for Same<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.within += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut ast::Query) -> ControlFlow<()> {
        self.within -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        if let Some((_, own)) = self.same.iter().filter(|_| self.within == 0).find(|(outer, _)| **outer == *e) {
            *e = (*own).clone();
        }
        ControlFlow::Continue(())
    }
}

/// A scalar subquery over the catalog that DataFusion can't decorrelate as Postgres writes it, said another way: its conditions on
/// the outer row alone taken out of it (`(SELECT … WHERE d.x = a.x AND a.flag)` → `CASE WHEN a.flag THEN (SELECT … WHERE d.x = a.x)
/// ELSE NULL END`), and an outer column in what it lists, which DataFusion takes in the conditions alone, as the column of its own an
/// `=` there holds to be the same (`(SELECT f(d.y, a.x) … WHERE d.x = a.x)` → `f(d.y, d.x)`: `Same`). And one that reads what gives
/// no row (`reads_nothing`), over any table: NULL, or 0 where it counts them.
fn settle(q: &mut ast::Query) -> Option<ast::Expr> {
    let theirs = over_catalog(q);
    let ast::SetExpr::Select(sel) = q.body.as_mut() else { return None };
    let counts = matches!(sel.projection.as_slice(), [ast::SelectItem::UnnamedExpr(ast::Expr::Function(f)) | ast::SelectItem::ExprWithAlias { expr: ast::Expr::Function(f), .. }] if last_name(&f.name) == "count");
    let none = if counts { "0" } else { "NULL" };
    if reads_nothing(sel) {
        return expr(none);
    }
    if !theirs {
        return None; // (the user's own, planned as every other is: `one_row`)
    }
    let mut inner: Vec<String> = vec![]; // (the names its own FROM gives)
    let mut columns: Vec<&String> = vec![]; // (and the columns of the catalog's tables there)
    for f in sel.from.iter().flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))) {
        use ast::TableFactor as F;
        if let F::Table { name, .. } = f {
            columns.extend(shapes().0.get(last_name(name).as_str()).into_iter().flatten());
        }
        match f {
            F::Table { name, alias: None, .. } => inner.push(last_name(name)),
            F::Table { alias: Some(a), .. } | F::Derived { alias: Some(a), .. } | F::UNNEST { alias: Some(a), .. } | F::Function { alias: Some(a), .. } => inner.push(a.name.value.to_lowercase()),
            _ => {}
        }
    }
    let selection = sel.selection.take()?;
    let mut conds = vec![];
    split_and(selection, &mut conds);
    let own = |e: &ast::Expr| match e {
        ast::Expr::CompoundIdentifier(p) => inner.contains(&p[p.len().saturating_sub(2)].value.to_lowercase()),
        ast::Expr::Identifier(i) => columns.iter().any(|c| i.value.eq_ignore_ascii_case(c)),
        _ => false,
    };
    // (a column alone, never a value: `coalesce(max(d.x), 0) … WHERE d.n = 0` keeps its 0, which stands outside the `max`)
    let theirs = |e: &ast::Expr| matches!(e, ast::Expr::CompoundIdentifier(_) | ast::Expr::Identifier(_)) && !own(e);
    let same: Vec<(&ast::Expr, &ast::Expr)> = conds.iter().filter_map(|c| match c {
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } if own(left) && theirs(right) => Some((&**right, &**left)),
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Eq, right } if own(right) && theirs(left) => Some((&**left, &**right)),
        _ => None,
    }).collect();
    let _ = crate::walk::visit_mut(&mut sel.projection, &mut Same { same, within: 0 });
    let outer_only = |c: &ast::Expr| {
        let (mut qualifiers, mut bare) = (vec![], false);
        let _ = crate::walk::visit_expressions(c, |x| {
            match x {
                ast::Expr::CompoundIdentifier(parts) => qualifiers.push(parts[parts.len().saturating_sub(2)].value.to_lowercase()), // (its table: `a.x`, `pg_catalog.pg_attrdef.x`)
                ast::Expr::Identifier(_) => bare = true, // (a name of its own FROM first: pg_dump's `(SELECT … FROM pg_type te WHERE oid = pg_type.typelem)`)
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
        !bare && !qualifiers.is_empty() && qualifiers.iter().all(|q| !inner.contains(q))
    };
    let (outer, rest): (Vec<_>, Vec<_>) = conds.into_iter().partition(outer_only);
    sel.selection = rest.into_iter().reduce(|a, b| ast::Expr::BinaryOp { left: Box::new(a), op: ast::BinaryOperator::And, right: Box::new(b) });
    if outer.is_empty() {
        return None;
    }
    let when = outer.iter().map(|c| format!("({})", crate::text::print(c))).collect::<Vec<_>>().join(" AND ");
    if let ast::SetExpr::Select(sel) = q.body.as_mut() {
        if let (1, Some(ast::SelectItem::UnnamedExpr(item) | ast::SelectItem::ExprWithAlias { expr: item, .. })) = (sel.projection.len(), sel.projection.first_mut()) {
            if !aggregated(item) {
                // (quoted: the engine's own total over the outer rows, not the user's `max`, which `outer_totals` refuses)
                *item = expr(&format!("\"max\"({})", crate::text::print(&*item)))?;
            }
        }
    }
    expr(&format!("CASE WHEN {when} THEN ({}) ELSE {none} END", crate::text::print(&*q)))
}

/// SQLAlchemy's identity query for a column: a scalar subquery of `pg_sequence` correlated through
/// `pg_get_serial_sequence`, which DataFusion can't decorrelate. It becomes `identity_options` over the
/// same outer row (the same JSON, or NULL), so no subquery is left to plan.
fn identity_of(q: &ast::Query) -> Option<ast::Expr> {
    let ast::SetExpr::Select(sel) = q.body.as_ref() else { return None };
    let [t] = &sel.from[..] else { return None };
    let ast::TableFactor::Table { name, .. } = &t.relation else { return None };
    if !name.0.last().and_then(|p| p.as_ident()).is_some_and(|i| i.value.eq_ignore_ascii_case("pg_sequence")) {
        return None;
    }
    let mut serial = false;
    let mut outer = None; // the table the column is read from: `pg_catalog.pg_attribute` for `…pg_attribute.attidentity`
    let _ = crate::walk::visit_expressions(sel.selection.as_ref()?, |x| {
        match x {
            ast::Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("pg_get_serial_sequence") => serial = true,
            ast::Expr::CompoundIdentifier(p) if p.len() > 1 && p.last().is_some_and(|i| i.value.eq_ignore_ascii_case("attidentity")) => {
                outer = Some(p[..p.len() - 1].iter().map(|i| i.value.clone()).collect::<Vec<_>>().join("."));
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    if !serial {
        return None;
    }
    let from = outer?;
    expr(&format!("identity_options({from}.attrelid, {from}.attname, {from}.attidentity)"))
}

fn split_and(e: ast::Expr, out: &mut Vec<ast::Expr>) {
    match e {
        ast::Expr::BinaryOp { left, op: ast::BinaryOperator::And, right } => {
            split_and(*left, out);
            split_and(*right, out);
        }
        ast::Expr::Nested(inner) if matches!(*inner, ast::Expr::BinaryOp { op: ast::BinaryOperator::And, .. }) => split_and(*inner, out),
        e => out.push(e),
    }
}

/// A query whose FROM gives no row (`reads_nothing`: psql's policies, publications…), whose SQL
/// DataFusion may not plan: its columns' names, for an empty answer.
pub fn empty_answer(sql: &str) -> Option<Vec<String>> {
    let stmts = parsed(sql)?;
    let [ast::Statement::Query(q)] = &stmts[..] else { return None };
    fn over_empty(body: &ast::SetExpr) -> Option<&ast::Select> {
        match body {
            ast::SetExpr::Select(sel) => reads_nothing(sel).then_some(sel.as_ref()),
            ast::SetExpr::SetOperation { left, right, .. } => over_empty(right).and(over_empty(left)),
            ast::SetExpr::Query(q) => over_empty(&q.body),
            _ => None,
        }
    }
    let sel = over_empty(&q.body)?;
    Some(sel.projection.iter().map(|p| match p {
        ast::SelectItem::ExprWithAlias { alias, .. } => alias.value.clone(),
        ast::SelectItem::UnnamedExpr(ast::Expr::Identifier(i)) => i.value.clone(),
        ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(p)) => p.last().map_or(crate::pg_names::NAMELESS.into(), |i| i.value.clone()),
        _ => crate::pg_names::NAMELESS.into(),
    }).collect())
}

/// Does the expression aggregate (`count(*)`, `max(x)`, …)?
fn aggregated(e: &ast::Expr) -> bool {
    const AGGREGATES: &[&str] = &["count", "max", "min", "sum", "avg", "array_agg", "string_agg", "bool_or", "bool_and", "every", "first_value", "last_value"];
    let mut found = false;
    let _ = crate::walk::visit_expressions(e, |x| {
        if let ast::Expr::Function(f) = x {
            // (the name's quotes left out: the engine's own aggregates are written quoted)
            found |= AGGREGATES.contains(&f.name.to_string().to_lowercase().replace('"', "").trim_start_matches("pg_catalog.")) && f.over.is_none();
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn expr(sql: &str) -> Option<ast::Expr> {
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
    crate::parsed::next_expression(&mut Parser::new(&PostgreSqlDialect {}).try_with_sql(sql).ok()?).ok()
}

/// One relation of a FROM, from its text (`(SELECT …) AS a`).
fn factor(sql: &str) -> Option<ast::TableFactor> {
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};
    let q = crate::parsed::next_query(&mut Parser::new(&PostgreSqlDialect {}).try_with_sql(&format!("SELECT * FROM {sql}")).ok()?).ok()?;
    match *q.body {
        ast::SetExpr::Select(s) => s.from.into_iter().next().map(|t| t.relation),
        _ => None,
    }
}

/// Scalar functions clients call in a FROM, as Postgres lets them: one row, its value a column named
/// for the alias (Grafana lists tables with `FROM …, string_to_array(current_setting('search_path'), ',') s`).
const SCALAR_IN_FROM: &[&str] = &["string_to_array", "regexp_split_to_array", "current_schemas", "current_setting"];

/// Table functions of one column, which Postgres names for its alias: `generate_series(1, 3) AS i`
/// gives a column `i` (DataFusion's is `value`).
const ONE_COLUMN: &[&str] = &["generate_series"];

/// A function's last name, lower-cased (`pg_catalog.aclexplode` is `aclexplode`).
fn last_name(name: &ast::ObjectName) -> String { name.0.last().and_then(|p| p.as_ident()).map(|i| i.value.to_lowercase()).unwrap_or_default() }

/// `aclexplode(acl)`'s rows, of which there are none: every ACL in Pondra's catalog is NULL (its
/// grants are in `pondra.grants` and `information_schema.table_privileges`).
const NO_ACL: &str = "SELECT CAST(NULL AS INT UNSIGNED) AS grantor, CAST(NULL AS INT UNSIGNED) AS grantee, CAST(NULL AS TEXT) AS privilege_type, CAST(NULL AS BOOLEAN) AS is_grantable WHERE false";

impl VisitorMut for Rewriter<'_> {
    type Break = ();

    fn pre_visit_statement(&mut self, s: &mut ast::Statement) -> ControlFlow<()> {
        self.keeps.enter(s); // (a PREPARE's and an EXPLAIN's own statement too, inside it)
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _: &mut ast::Statement) -> ControlFlow<()> {
        self.keeps.leave();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, name: &mut ast::ObjectName) -> ControlFlow<()> {
        if let Some(theirs) = catalogs_name(name.0.iter().filter_map(|p| p.as_ident())) {
            *name = ast::ObjectName::from(theirs);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, f: &mut ast::TableFactor) -> ControlFlow<()> {
        // (every door's, said here for a vector, whose elements are numbered from 0: Rails' `generate_subscripts(d.indkey, 1) AS k`)
        if let Some(places) = crate::pg_functions::subscripts(f, |list| self.aliases.vector(list)) {
            *f = places;
        }
        // (`pg_get_keywords()`, a function of no arguments: a table of `tables`)
        if let ast::TableFactor::Table { name, args: args @ Some(_), .. } = f {
            if last_name(name) == KEYWORDS {
                (*name, *args) = (ast::ObjectName::from(vec![ast::Ident::new("pg_catalog"), ast::Ident::new(KEYWORDS)]), None);
            }
        }
        let replaced = match f {
            ast::TableFactor::Table { name, args: Some(args), alias, .. } => match last_name(name).as_str() {
                n if ONE_COLUMN.contains(&n) => {
                    if let Some(a) = alias.as_mut().filter(|a| a.columns.is_empty()) {
                        a.columns = vec![ast::TableAliasColumnDef::from_name(a.name.value.clone())];
                    }
                    None
                }
                n if SCALAR_IN_FROM.contains(&n) => {
                    let named = alias.as_ref().map_or_else(|| ast::Ident::new(n), |a| a.name.clone());
                    let column = alias.as_ref().and_then(|a| a.columns.first()).map_or_else(|| named.clone(), |c| c.name.clone());
                    let given = args.args.iter().map(crate::text::print).collect::<Vec<_>>().join(", ");
                    factor(&format!("(SELECT {name}({given}) AS {column}) AS {named}"))
                }
                "aclexplode" => factor(&format!("({NO_ACL}) AS {}", alias.as_ref().map_or("aclexplode".into(), |a| a.name.to_string()))),
                _ => None,
            },
            // (pgjdbc's and DBeaver's `CROSS JOIN LATERAL aclexplode(c.relacl) AS acl`)
            ast::TableFactor::Function { name, alias, .. } if last_name(name) == "aclexplode" => {
                factor(&format!("({NO_ACL}) AS {}", alias.as_ref().map_or("aclexplode".into(), |a| a.name.to_string())))
            }
            _ => None,
        };
        if let Some(r) = replaced {
            *f = r;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut ast::Select) -> ControlFlow<()> {
        for item in select.projection.iter_mut() {
            // (`pg_class.*`: by the whole name its FROM has the table by, which is how the planner finds a `*`'s)
            if let ast::SelectItem::QualifiedWildcard(ast::SelectItemQualifiedWildcardKind::ObjectName(name), _) = item {
                let named = name.0.len() == 1 && self.aliases.relations.contains(&last_name(name));
                if let Some(theirs) = catalogs_name(name.0.iter().filter_map(|p| p.as_ident())).filter(|_| !named) {
                    *name = ast::ObjectName::from(theirs);
                }
            }
            // (`SELECT session_user, current_role`: each named by its word, as Postgres names them, once they are the
            // same literal)
            if let ast::SelectItem::UnnamedExpr(e) = item {
                let word = match e {
                    ast::Expr::Function(f) if matches!(f.args, ast::FunctionArguments::None) => f.name.to_string().to_lowercase(),
                    ast::Expr::Identifier(i) if i.quote_style.is_none() => i.value.to_lowercase(),
                    _ => String::new(),
                };
                if matches!(word.as_str(), "current_user" | "session_user" | "current_role" | "user") {
                    *item = ast::SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::new(word) };
                }
            }
        }
        ControlFlow::Continue(())
    }

    /// `tableoid`, a system column no table here holds, as what it says (`tableoids`): psql's `\dL` and `\dd` join comments by it,
    /// and every query of pg_dump's lists it.
    fn post_visit_select(&mut self, select: &mut ast::Select) -> ControlFlow<()> {
        if !self.tableoids {
            return ControlFlow::Continue(());
        }
        let read = tableoids(&select.from);
        let says = |e: &ast::Expr| {
            column_name(e).filter(|c| c == "tableoid")?;
            let (_, oid) = match e {
                ast::Expr::CompoundIdentifier(p) => read.iter().find(|(name, _)| p.len() > 1 && p[p.len() - 2].value.eq_ignore_ascii_case(name))?,
                _ => read.first()?,
            };
            expr(oid)
        };
        for item in select.projection.iter_mut() {
            if let ast::SelectItem::UnnamedExpr(e) = item {
                if let Some(oid) = says(e) {
                    *item = ast::SelectItem::ExprWithAlias { expr: oid, alias: ast::Ident::new("tableoid") };
                }
            }
        }
        crate::walk::visit_expressions_mut(select, |e| {
            if let Some(oid) = says(e) {
                *e = oid;
            }
            ControlFlow::Continue(())
        })
    }

    fn pre_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        // (`information_schema.tables.table_name`: its table by the name its FROM has it by here; a name of one part may be an alias)
        if let ast::Expr::CompoundIdentifier(parts) = e {
            let of = parts.len().saturating_sub(1);
            if let Some(theirs) = catalogs_name(parts[..of].iter()).filter(|_| of > 1) {
                parts.splice(..of, theirs);
            }
        }
        let ast::Expr::CompoundFieldAccess { root, access_chain } = e else { return ControlFlow::Continue(()) };
        // (a name's characters count from 0: pg_dump tells an array's type by `typname[0] = '_'`)
        let one = match access_chain.as_slice() {
            [ast::AccessExpr::Subscript(ast::Subscript::Index { index })] if column_name(root).is_some_and(|c| c == "typname") => {
                expr(&format!("substr({}, ({}) + 1, 1)", crate::text::print(root.as_ref()), crate::text::print(index)))
            }
            _ => None,
        };
        if let Some(one) = one {
            *e = one;
            return ControlFlow::Continue(());
        }
        // pgjdbc's primary keys: `(information_schema._pg_expandarray(i.indkey)).n` and `.x` — each
        // element's place and value — as zipped `unnest`s; `(result.keys).x` as the element itself.
        // An int2vector (`i.indkey[0]`) counts from 0: DataFusion's lists from 1.
        for k in 0..access_chain.len() {
            let named = match k {
                0 => self.aliases.vector(root),
                _ => matches!(&access_chain[k - 1], ast::AccessExpr::Dot(x) if self.aliases.vector(x)),
            };
            if let (true, ast::AccessExpr::Subscript(ast::Subscript::Index { index })) = (named, &mut access_chain[k]) {
                *index = ast::Expr::Nested(Box::new(ast::Expr::BinaryOp { left: Box::new(index.clone()), op: ast::BinaryOperator::Plus, right: Box::new(expr("1").expect("a number")) }));
                return ControlFlow::Continue(());
            }
        }
        // `.f` as written, or the quoted name `friendly.rs` made of it where SQL runs (a subscript).
        let field = match access_chain.as_slice() {
            [ast::AccessExpr::Dot(ast::Expr::Identifier(f))] => f.value.to_lowercase(),
            [ast::AccessExpr::Subscript(ast::Subscript::Index { index: ast::Expr::Value(v) })] => match &v.value {
                ast::Value::SingleQuotedString(f) => f.to_lowercase(),
                _ => return ControlFlow::Continue(()),
            },
            _ => return ControlFlow::Continue(()),
        };
        let inner = match root.as_ref() {
            ast::Expr::Nested(x) => x.as_ref(),
            x => x,
        };
        let replaced = match inner {
            ast::Expr::Function(f) if f.name.to_string().to_lowercase().ends_with("_pg_expandarray") => {
                let arg = match &f.args {
                    ast::FunctionArguments::List(l) => l.args.first().map(crate::text::print),
                    _ => None,
                };
                match (field.as_str(), arg) {
                    ("n", Some(a)) => expr(&format!("unnest(generate_series(1, cardinality({a})))")),
                    ("x", Some(a)) => expr(&format!("unnest({a})")),
                    _ => None,
                }
            }
            // (DBeaver's `(aclexplode(relacl)).grantee`: no ACL, so no grantee, as `NO_ACL` says)
            ast::Expr::Function(f) if last_name(&f.name) == "aclexplode" => match field.as_str() {
                "grantor" | "grantee" => expr("CAST(NULL AS INT UNSIGNED)"),
                "is_grantable" => expr("CAST(NULL AS BOOLEAN)"),
                _ => expr("CAST(NULL AS TEXT)"),
            },
            // (pgjdbc's `(result.keys).x`: the element itself, for a column `_pg_expandarray` made; any
            // other `(x).f` is a struct's field, as friendly.rs has it)
            x @ (ast::Expr::CompoundIdentifier(_) | ast::Expr::Identifier(_)) if field == "x" && column_name(x).is_some_and(|n| self.aliases.expanded.contains(&n)) => Some(x.clone()),
            _ => None,
        };
        if let Some(r) = replaced {
            *e = r;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut ast::Expr) -> ControlFlow<()> {
        if let ast::Expr::BinaryOp { left, op, right } = e {
            // (`a OPERATOR(pg_catalog.||) b`: each side in parentheses, as every other operator binds tighter than one said so)
            if let Some(plain) = plain_operator(op) {
                *op = plain;
                for side in [&mut *left, &mut *right] {
                    if matches!(**side, ast::Expr::BinaryOp { .. }) {
                        **side = ast::Expr::Nested(Box::new((**side).clone()));
                    }
                }
            }
            // `'t'::regclass || 'x'` its name, `conrelid::regclass = 't'` the relation 't' names.
            match (&*op, reg(left).or_else(|| reg(right))) {
                (ast::BinaryOperator::StringConcat, Some(_)) => [left, right].into_iter().for_each(|side| as_reg_name(side)),
                (_, Some(kind)) if !regproc(left) && !regproc(right) => [left, right].into_iter().for_each(|side| as_reg(side, kind)),
                _ => {}
            }
        }
        let replaced = match e {
            // `conrelid::regclass IN ('a', 'b')`: each string the relation it names.
            ast::Expr::InList { expr: x, list, .. } if reg(x).is_some() => {
                if let Some(kind) = reg(x) {
                    list.iter_mut().for_each(|item| as_reg(item, kind));
                }
                None
            }
            // `CASE WHEN x IN (SELECT …)` (Grafana's tables on the search path): DataFusion takes an IN over
            // a subquery only in a filter, so here it asks whether the subquery's values, gathered, hold x.
            // Only in a WHEN, where NULL and false alike go on to the next branch.
            // (and one whose branch is a relation's `::regclass` or a json is one itself: `marked`)
            ast::Expr::Case { conditions, else_result, .. } => {
                for w in conditions.iter_mut() {
                    if let ast::Expr::InSubquery { expr: x, subquery, negated: false } = &w.condition {
                        if let Some(held) = expr(&format!("array_has((SELECT array_agg(pondra_in) FROM ({}) AS pondra_in_q (pondra_in)), {})", crate::text::print(subquery.as_ref()), crate::text::print(x.as_ref()))) {
                            w.condition = held;
                        }
                    }
                }
                let kind = conditions.iter().map(|w| &w.result).chain(else_result.as_deref()).find_map(mark_of);
                kind.and_then(|kind| marked(e, kind))
            }
            // `typreceive != 0` (ADBC's): a function (`regproc`) column against 0, Postgres's "none",
            // which as text is `-`.
            // `pg_proc.oid = typ.typreceive` (Npgsql's): joined by the function's name, which is
            // what the column holds.
            ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Eq | ast::BinaryOperator::NotEq, right } if regproc(left) || regproc(right) => {
                for side in [left, right] {
                    as_reg_name(side); // (`typinput = 'array_in'::regproc`: its name, which is what the column holds)
                    match side.as_mut() {
                        ast::Expr::Value(v) if matches!(&v.value, ast::Value::Number(n, _) if n == "0") => v.value = ast::Value::SingleQuotedString("-".into()),
                        ast::Expr::CompoundIdentifier(p) if p.last().is_some_and(|i| i.value.eq_ignore_ascii_case("oid")) => *p.last_mut().expect("a last part") = ast::Ident::new("proname"),
                        _ => {}
                    }
                }
                None
            }
            // `i.indisprimary = 't'`: the text as the true or false it means.
            ast::Expr::BinaryOp { left, op: ast::BinaryOperator::Eq | ast::BinaryOperator::NotEq, right } if boolean(left) || boolean(right) => {
                for side in [left, right] {
                    if let ast::Expr::Value(v) = side.as_mut() {
                        if let ast::Value::SingleQuotedString(t) = &v.value {
                            let b = matches!(t.to_lowercase().as_str(), "t" | "true" | "y" | "yes" | "on" | "1");
                            v.value = ast::Value::Boolean(b);
                        }
                    }
                }
                None
            }
            // `LIKE … ESCAPE '/'` (SQLAlchemy's): the pattern's escapes as backslashes, DataFusion's.
            ast::Expr::Like { pattern, escape_char, .. } | ast::Expr::ILike { pattern, escape_char, .. } => {
                if let Some(c) = escape_char.as_ref().and_then(|v| match &v.value {
                    ast::Value::SingleQuotedString(c) if c.chars().count() == 1 && c != "\\" => c.chars().next(),
                    _ => None,
                }) {
                    let _ = crate::walk::visit_expressions_mut(pattern.as_mut(), |x| {
                        if let ast::Expr::Value(v) = x {
                            if let ast::Value::SingleQuotedString(t) = &mut v.value {
                                let mut out = String::new();
                                let mut chars = t.chars();
                                while let Some(ch) = chars.next() {
                                    match ch {
                                        _ if ch == c => out.extend(['\\'].into_iter().chain(chars.next())),
                                        '\\' => out.push_str("\\\\"),
                                        ch => out.push(ch),
                                    }
                                }
                                *t = out;
                            }
                        }
                        ControlFlow::<()>::Continue(())
                    });
                    *escape_char = None;
                }
                None
            }
            ast::Expr::Cast { expr: inner, data_type, .. } => {
                let t = data_type.to_string().to_lowercase();
                let t = t.trim_start_matches("pg_catalog.").trim_matches('"');
                // (the operand as the front reads it back, a literal holding `''` kept: `text::print`)
                let cast = |to: &str| expr(&format!("CAST({} AS {to})", crate::text::print(inner.as_ref())));
                let (of, held) = (reg(inner), regproc(inner));
                match t {
                    // (`regtype[]`: a list of names, or of oids: each item read as one is)
                    _ if REGS.iter().any(|(kind, ..)| t.strip_suffix("[]").unwrap_or(t) == *kind) => match t.strip_suffix("[]") {
                        Some(item) => cast("VARCHAR[]").and_then(|items| marked(&items, item)),
                        None => marked(inner, t),
                    },
                    // (one read as a text is its name; as an oid, the bare oid, unmarked: `Shown`)
                    "name" | "char" | "bpchar" | "text" | "varchar" | "character varying" | "text[]" | "name[]" | "_text" | "varchar[]" if of.is_some() => {
                        as_reg_name(inner);
                        Some((**inner).clone())
                    }
                    "oid" | "oid[]" | "_oid" if of.is_some() => expr(&format!("pondra_oid({})", crate::text::print(inner.as_ref()))),
                    "text" | "varchar" | "character varying" if self.aliases.vector(inner) => vector_text(inner),
                    // (`typinput::oid`: the function a catalog column names)
                    "oid" if held => expr(&format!("pondra_oid(pondra_regproc({}))", crate::text::print(inner.as_ref()))),
                    "oid" | "xid" | "cid" => cast("INT UNSIGNED"),
                    "name" | "char" | "bpchar" | "int2vector" | "oidvector" | "aclitem[]" | "pg_node_tree" | "text" | "varchar" => cast("TEXT"),
                    "int2" => cast("SMALLINT"),
                    "int4" | "int" => cast("INT"),
                    "int8" => cast("BIGINT"),
                    "bool" => cast("BOOLEAN"),
                    "float4" => cast("REAL"),
                    "float8" => cast("DOUBLE"),
                    "text[]" | "name[]" | "_text" => cast("VARCHAR[]"),
                    "oid[]" | "_oid" => cast("INT UNSIGNED[]"), // (asyncpg's `any($1::oid[])`: sent as oid[], which asyncpg reads without a lookup)
                    _ => None,
                }
            }
            // `ARRAY(SELECT …)`: its rows as a list, as anywhere (`array_query`); an empty one over what gives none (`gives_nothing`).
            ast::Expr::Function(f) if f.name.to_string().eq_ignore_ascii_case("array") && matches!(f.args, ast::FunctionArguments::Subquery(_)) => {
                let ast::FunctionArguments::Subquery(q) = &f.args else { unreachable!() };
                match q.body.as_ref() {
                    ast::SetExpr::Select(select) if reads_nothing(select) => expr("CAST(make_array() AS VARCHAR[])"),
                    _ => crate::array_query::of_query(q, &crate::pg_functions::apart).ok(),
                }
            }
            // (`current_role`, which sqlparser reads as a name, not a call: who signed in, as `current_user` is)
            ast::Expr::Identifier(i) if self.keeps.now() == crate::path::Keeps::None && i.quote_style.is_none() && i.value.eq_ignore_ascii_case("current_role") => Some(ast::Expr::Value(ast::Value::SingleQuotedString(self.user.to_string()).into())),
            ast::Expr::Function(f) if f.name.to_string().to_lowercase().ends_with("_pg_expandarray") => match &f.args {
                ast::FunctionArguments::List(l) => l.args.first().and_then(|a| expr(&format!("unnest({})", crate::text::print(a)))),
                _ => None,
            },
            ast::Expr::Function(f) => {
                let parts: Vec<String> = f.name.0.iter().filter_map(|p| p.as_ident().map(|i| i.value.to_lowercase())).collect();
                if parts.len() == 2 && parts[0] == "pg_catalog" {
                    f.name = ast::ObjectName::from(vec![ast::Ident::new(parts[1].clone())]);
                }
                let called = parts.last().map(String::as_str).unwrap_or_default();
                match called {
                    // (`max(oid::regclass)`, and what gathers or picks among them, is one: `marked`)
                    "min" | "max" | "coalesce" | "nullif" | "array_agg" => {
                        let kind = args_mut(f).find_map(|a| reg(a));
                        if let Some(held) = kind.and_then(|kind| marked(e, kind)) {
                            *e = held;
                        }
                        return ControlFlow::Continue(());
                    }
                    // (functions of any type, which read one by its text)
                    "concat" | "concat_ws" | "format" | "quote_literal" | "quote_nullable" | "to_json" | "to_jsonb" | "json_agg" | "jsonb_agg" | "json_build_object" | "jsonb_build_object"
                    | "json_build_array" | "jsonb_build_array" | "json_object_agg" | "jsonb_object_agg" => args_mut(f).for_each(as_reg_name),
                    // (`nextval('s'::regclass)`, a dump's DEFAULT: a sequence by its name, as `seq.rs` reads it)
                    "nextval" | "currval" | "setval" => {
                        if let Some(sequence) = args_mut(f).next().filter(|a| reg(a) == Some("regclass")) {
                            if let Some(named) = first_of(sequence).cloned() {
                                *sequence = named;
                            }
                        }
                    }
                    _ => {}
                }
                let bare = matches!(f.args, ast::FunctionArguments::None);
                let first = match &f.args {
                    ast::FunctionArguments::List(l) => l.args.first(),
                    _ => None,
                };
                match Some(called) {
                    // (whoever's it is later: the word itself, a bare `user` too, which is a column's name in Pondra's own SQL)
                    Some("current_user" | "session_user" | "current_role" | "user") if bare && self.keeps.now() != crate::path::Keeps::None => {
                        if called == "user" {
                            f.name = ast::ObjectName::from(vec![ast::Ident::new("current_user")]);
                        }
                        None
                    }
                    Some("current_schema") if self.keeps.now() == crate::path::Keeps::All => None,
                    Some("current_user" | "session_user" | "current_role" | "user") if bare => Some(ast::Expr::Value(ast::Value::SingleQuotedString(self.user.to_string()).into())),
                    // (beside `unnest(a)` in a select list, each element's place: zipped, as Postgres does. A vector's from 0)
                    Some("generate_subscripts") => first.and_then(|a| {
                        let list = crate::text::print(a);
                        let vector = matches!(a, ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(a)) if self.aliases.vector(a));
                        expr(&match vector {
                            true => format!("unnest(generate_series(0, CAST(cardinality({list}) AS BIGINT) - 1))"),
                            false => format!("unnest(generate_series(1, array_length({list}, 1)))"),
                        })
                    }),
                    Some("current_schema") => Some(ast::Expr::Value(ast::Value::SingleQuotedString(self.schema.to_string()).into())),
                    Some("current_database" | "current_catalog") => None,
                    _ => None,
                }
            }
            // A scalar subquery Postgres takes as one row (psql's, over the catalog): DataFusion takes
            // it once it's aggregated, and here it holds one row or none. One over the user's own tables
            // may hold several, which Postgres refuses (21000): it is left as written (`over_catalog`).
            ast::Expr::Subquery(q) => {
                // (its column's type, which `max` and `settle`'s CASE drop: `marked`)
                let kind = match q.body.as_ref() {
                    ast::SetExpr::Select(sel) => match sel.projection.as_slice() {
                        [ast::SelectItem::UnnamedExpr(item) | ast::SelectItem::ExprWithAlias { expr: item, .. }] => mark_of(item),
                        _ => None,
                    },
                    _ => None,
                };
                if let Some(replacement) = identity_of(&**q).or_else(|| settle(q)) {
                    *e = kind.and_then(|kind| marked(&replacement, kind)).unwrap_or(replacement);
                    return ControlFlow::Continue(());
                }
                let theirs = over_catalog(q);
                if let (true, ast::SetExpr::Select(sel)) = (theirs, q.body.as_mut()) {
                    let grouped = !matches!(&sel.group_by, ast::GroupByExpr::Expressions(g, _) if g.is_empty());
                    if sel.projection.len() == 1 && !grouped && q.limit_clause.is_none() {
                        if let ast::SelectItem::UnnamedExpr(item) | ast::SelectItem::ExprWithAlias { expr: item, .. } = &mut sel.projection[0] {
                            if !aggregated(item) {
                                if let Some(m) = expr(&format!("\"max\"({})", crate::text::print(&*item))) {
                                    *item = m;
                                }
                            }
                        }
                    }
                }
                kind.and_then(|kind| marked(e, kind))
            }
            ast::Expr::Value(v) => match &v.value {
                ast::Value::EscapedStringLiteral(s) => Some(ast::Expr::Value(ast::Value::SingleQuotedString(s.clone()).into())),
                _ => None,
            },
            _ => None,
        };
        if let Some(r) = replaced {
            *e = r;
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::users::{Grant, User};
    use datafusion::arrow::util::display::array_value_to_string;

    /// Each answer is Postgres 16's.
    #[test]
    fn a_size_is_written_as_postgres_writes_it() {
        for (bytes, says) in [
            (0, "0 bytes"), (-1, "-1 bytes"), (10239, "10239 bytes"), (10240, "10 kB"), (10751, "10 kB"), (10752, "11 kB"), (-10752, "-11 kB"),
            (10485247, "10239 kB"), (10485248, "10 MB"), (12345678, "12 MB"), (-12345678, "-12 MB"), (10736893952, "10 GB"), (123456789012, "115 GB"),
            (1125899906842624, "1024 TB"), (i64::MAX, "8192 PB"), (i64::MIN, "-8192 PB"),
        ] {
            assert_eq!(size_pretty(bytes), says, "{bytes}");
        }
    }

    #[test]
    fn a_query_naming_the_catalog_reads_it_over_any_request() {
        // (and information_schema's tables, routines and parameters too: the SQL door's is the Postgres door's, step 8 D2b and R)
        for sql in ["SELECT tablename FROM pg_catalog.pg_tables", "select relname from PG_CLASS c join pg_namespace n on n.oid = c.relnamespace", "SELECT * FROM pg_catalog . pg_type",
            "SELECT * FROM information_schema.tables", "select count(*) from INFORMATION_SCHEMA.Columns", "SELECT * FROM \"information_schema\".\"views\"",
            "SELECT * FROM lake.information_schema.schemata", "SELECT * FROM t, (SELECT count(*) AS n FROM information_schema.table_constraints) c",
            "SELECT * FROM information_schema.routines", "SELECT * FROM information_schema.parameters"] {
            assert!(names_catalog(sql), "{sql}");
        }
        for sql in ["SELECT * FROM orders", "SELECT * FROM pg_tables_backup", "SELECT pg_class FROM t", "SELECT 'pg_catalog'",
            "SELECT * FROM information_schema.df_settings", "SELECT 'information_schema.tables'", "SELECT * FROM \"INFORMATION_SCHEMA\".tables", "SELECT tables FROM information_schema_x.tables"] {
            assert!(!names_catalog(sql), "{sql}");
        }
    }

    /// A write's own query reads Postgres's catalog where it names something of it, not where a name or a string holds its words.
    #[tokio::test]
    async fn a_writes_query_reads_the_catalog_by_its_names() {
        speaking_as("ann", true, async {
            for sql in ["SELECT id, jpg_url FROM photos", "SELECT mpg_city + epg_id AS jpg_ FROM cars", "SELECT * FROM t WHERE s = 'pg_class'", "SELECT 'current_setting'",
                "SELECT pg_rating, _pg_change_type FROM films", "SELECT pg_typeof(id), pg_catalog.pg_typeof(id), pg_catalog.lower(t) FROM films"] {
                assert!(!of_write(sql), "{sql}");
            }
            for sql in ["SELECT jpg_url, relname FROM photos, pg_class", "SELECT oid FROM pg_catalog.pg_class", "SELECT oid FROM \"pg_catalog\".\"pg_class\"", "SELECT pg_get_userbyid (10)", "SELECT 1 FROM pg_catalog.pg_none", "SELECT current_setting('timezone')", "SELECT pondra_regclass('t')", "SELECT 't'::regclass",
                "SELECT CAST('t' AS regclass)", "SELECT table_name FROM information_schema.tables"] {
                assert!(of_write(sql), "{sql}");
            }
        })
        .await;
        for (sql, reads) in [("SELECT oid FROM pg_class", true), ("SELECT table_name FROM information_schema.tables", true), ("SELECT pondra_regclass('t')", true), ("SELECT current_setting('timezone')", false),
            ("SELECT 'pg_class'", false)] {
            assert_eq!(of_write(sql), reads, "a request that doesn't speak Postgres: {sql}");
        }
        assert!(of_write(&rewrite("SELECT table_name FROM information_schema.tables", "ann", "public")), "as `written` leaves it");
    }

    /// What `written` says over again: one statement that writes a query's rows, or makes a view that doesn't read the catalog, and no
    /// query or other definition.
    #[test]
    fn a_statement_that_writes_a_querys_rows_is_said_as_the_port_says_it() {
        for sql in ["INSERT INTO t SELECT conname FROM pg_constraint", "CREATE TABLE t AS SELECT 1", "CREATE TEMP TABLE t AS SELECT 1", "UPDATE t SET a = 1", "DELETE FROM t", "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
            "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", "CREATE VIEW v AS SELECT pg_catalog.lower(a) FROM t"] {
            assert!(writes_rows(sql), "{sql}");
        }
        for sql in ["SELECT 1", "WITH x AS (SELECT 1) SELECT * FROM x", "CREATE TABLE t (a INT)", "CREATE VIEW v AS SELECT conname FROM pg_constraint", "CREATE MACRO f() AS 1", "DROP TABLE t"] {
            assert!(!writes_rows(sql), "{sql}");
        }
    }

    /// The words a catalog query's tables are found by are its code's: not a string's or a comment's, and a quoted name's too.
    #[test]
    fn a_catalog_query_reads_the_tables_its_code_names() {
        let c = code("SELECT relname FROM pg_catalog.pg_class /* columns */ WHERE nspname != 'information_schema' -- pg_attribute\n");
        assert!(c.contains("pg_class") && !c.contains("information_schema") && !c.contains("columns") && !c.contains("pg_attribute"), "{c}");
        assert!(code(r#"SELECT * FROM "pg_information_schema"."COLUMNS""#).contains("\"columns\""));
        let e = code("SELECT E'pg_stat' AS x, $$pg_class$$ AS y");
        assert!(!e.contains("pg_stat") && !e.contains("pg_class") && e.contains(" as x"), "{e}");
    }

    #[test]
    fn postgres_from_said_datafusion_way() {
        let r = |s: &str| rewrite(s, "ann", "public");
        assert_eq!(r("SELECT user, current_user"), "SELECT 'ann' AS user, 'ann' AS current_user");
        assert_eq!(r("SELECT session_user, current_role AS r"), "SELECT 'ann' AS session_user, 'ann' AS r");
        // what a view, a macro, a function or a table's DEFAULT says of who asks is for whoever reads, calls or writes later: a bare `user` is written as the word every door reads
        assert_eq!(r("CREATE VIEW mine AS SELECT id, user, current_schema() AS s FROM t WHERE owner = session_user"), "CREATE VIEW mine AS SELECT id, current_user AS user, current_schema() AS s FROM t WHERE owner = session_user");
        // (a macro over the catalog is kept as it is written, for every door reads it)
        let kept = "CREATE MACRO m(t) AS (SELECT count(*) FROM pg_attribute WHERE attrelid = t::REGCLASS)";
        assert_eq!(r(kept), kept);
        assert_eq!(r("PREPARE p AS CREATE VIEW mine AS SELECT current_role AS me"), "PREPARE p AS CREATE VIEW mine AS SELECT current_role AS me");
        assert_eq!(r("CREATE MACRO me() AS current_user"), "CREATE MACRO me() AS current_user");
        assert_eq!(r("CREATE FUNCTION me() RETURNS TEXT LANGUAGE sql RETURN user"), "CREATE FUNCTION me() RETURNS TEXT LANGUAGE sql RETURN current_user");
        assert_eq!(r("CREATE TABLE t (who TEXT DEFAULT user, CHECK (who <> current_user))"), "CREATE TABLE t (who TEXT DEFAULT current_user, CHECK (who <> current_user))");
        assert_eq!(r("CREATE TABLE t AS SELECT current_user AS who; SELECT current_user"), "CREATE TABLE t AS SELECT 'ann' AS who; SELECT 'ann' AS current_user");
        assert_eq!(r("CREATE MATERIALIZED VIEW m AS SELECT * FROM t WHERE owner = current_user"), "CREATE MATERIALIZED VIEW m AS SELECT * FROM t WHERE owner = 'ann'");
        // (what others read by or run later is not the writer's either, whether it parses here or not)
        for sql in ["GRANT SELECT ON t TO bob WHERE owner = current_user", "CREATE PROCEDURE p() AS INSERT INTO log VALUES (current_user)", "CREATE PROCEDURE p AS BEGIN INSERT INTO log VALUES (current_user); END",
            "CREATE OR REPLACE PROCEDURE p() AS BEGIN UPDATE t SET by = session_user WHERE id = 1; SELECT current_user; END", "ALTER VIEW v AS SELECT current_user AS me", "CREATE OR REPLACE VIEW v AS SELECT current_user AS me"] {
            let kept = r(sql);
            assert!(!kept.contains("'ann'"), "{kept}");
        }
        // a sequence's name cast to regclass is its name
        assert_eq!(r("SELECT nextval('s'::regclass), pg_catalog.setval('public.s'::regclass, 3, true)"), "SELECT nextval('s'), setval('public.s', 3, true)");
        assert_eq!(r("ALTER TABLE t ALTER COLUMN id SET DEFAULT nextval('t_id_seq'::regclass)"), "ALTER TABLE t ALTER COLUMN id SET DEFAULT nextval('t_id_seq')");
        // a table made or written under a catalog table's name is the current schema's, as in Postgres
        assert_eq!(r("CREATE TABLE pg_stat_user_tables (relid BIGINT)"), "CREATE TABLE pg_stat_user_tables (relid BIGINT)");
        let i = r("INSERT INTO pg_stat_user_tables SELECT oid FROM pg_class");
        assert!(i.starts_with("INSERT INTO pg_stat_user_tables SELECT") && i.contains("FROM pg_catalog.pg_class"), "{i}");
        // Grafana's search path: a one-column function named for its alias, a scalar function in FROM
        let g = r("SELECT trim(s[i]) FROM generate_series(1, 2) AS i, string_to_array(current_setting('search_path'), ',') s");
        assert!(g.contains("generate_series(1, 2) AS i (i)"), "{g}");
        assert!(g.contains("(SELECT string_to_array(current_setting('search_path'), ',') AS s) AS s"), "{g}");
        assert!(r("SELECT * FROM generate_series(1, 2) AS s(r)").contains("AS s (r)"));
        assert!(r("SELECT x FROM current_schemas(false) AS t(x)").contains("(SELECT current_schemas(false) AS x) AS t"));
        // DBeaver's ACLs: none, so no rows and no grantee
        let a = r("SELECT acl.grantee FROM pg_class c CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) AS acl");
        assert!(a.contains("WHERE false) AS acl") && !a.contains("aclexplode"), "{a}");
        let c = r("SELECT CASE WHEN table_schema IN (SELECT 'public') THEN 0 ELSE 1 END FROM information_schema.tables");
        assert!(c.contains("WHEN array_has((SELECT array_agg(pondra_in) FROM (SELECT 'public') AS pondra_in_q (pondra_in)), table_schema)"), "{c}");
        let e = r("SELECT (aclexplode(relacl)).grantee AS g FROM pg_class");
        assert!(e.contains("CAST(NULL AS INT UNSIGNED) AS g") && !e.contains("aclexplode"), "{e}");
    }

    /// What Postgres's dialect doesn't read, a `* EXCLUDE (…)`, is rewritten too: a user's own, and what the front writes for a
    /// `*` over a join by names (`using.rs`), which every door but the port rewrites after it. Each table is then named by the name
    /// the session has it by, wherever the text names it; an alias stays the alias it is.
    #[test]
    fn a_star_without_a_column_reads_the_catalog() {
        let r = |s: &str| rewrite(s, "ann", "public");
        assert_eq!(r("SELECT c.oid, c.* EXCLUDE (oid) FROM pg_class c JOIN (SELECT oid FROM pg_type) x USING (oid)"),
            "SELECT c.oid, c.* EXCLUDE (oid) FROM pg_catalog.pg_class c JOIN (SELECT oid FROM pg_catalog.pg_type) x USING(oid)");
        assert_eq!(r("SELECT pg_class.oid, pg_class.* EXCLUDE (oid) FROM pg_class JOIN pg_type USING (oid)"),
            "SELECT pg_class.oid, pg_catalog.pg_class.* EXCLUDE (oid) FROM pg_catalog.pg_class JOIN pg_catalog.pg_type USING(oid)");
        assert_eq!(r("SELECT information_schema.tables.table_name, information_schema.tables.* EXCLUDE (table_name) FROM information_schema.tables"),
            "SELECT pg_information_schema.tables.table_name, pg_information_schema.tables.* EXCLUDE (table_name) FROM pg_information_schema.tables");
        assert_eq!(r("SELECT pg_class.* EXCLUDE (a), current_user FROM mine AS pg_class"), "SELECT pg_class.* EXCLUDE (a), 'ann' AS current_user FROM mine AS pg_class");
        assert_eq!(empty_answer("SELECT polname, p.* EXCLUDE (polname) FROM pg_policy p"), Some(vec!["polname".to_string(), "?column?".to_string()]));
    }

    /// A form the rewrite builds again from text keeps a literal holding `''` as it was written: what goes into that text is
    /// printed as the front reads it back (`text::print`), not as sqlparser prints it (`'a''''b'`, the value `a''b`, would
    /// come back `'a''b'`, the value `a'b`).
    #[test]
    fn a_rewritten_forms_literal_keeps_its_value() {
        for (sql, form) in [
            ("SELECT 'a''''b'::text", "CAST("),
            ("SELECT 'a''''b'::regclass", "pondra_regclass("),
            ("SELECT CASE WHEN x IN (SELECT 'a''''b') THEN 0 END FROM t", "array_has("),
            ("SELECT ARRAY(SELECT 'a''''b' FROM pg_class)", "array_agg\"("),
            ("SELECT (SELECT 'a''''b' || relname FROM pg_class)", "max\"("),
            ("SELECT generate_subscripts(ARRAY['a''''b'], 1)", "generate_series("),
            ("SELECT (pg_catalog._pg_expandarray(ARRAY['a''''b'])).x", "unnest("),
            ("SELECT * FROM string_to_array('a''''b', ',') s", "AS s) AS s"),
        ] {
            let r = rewrite(sql, "ann", "public");
            assert!(r.contains(form) && r.contains("'a''''b'"), "{sql}: {r}");
        }
    }

    /// A CHECK's text names a column by a word of it, or as it is quoted where its name is no word: one a reader may not read is
    /// hidden either way.
    #[test]
    fn a_checks_columns_are_found_by_word_or_as_quoted() {
        let gone = ["secret".to_string(), "card number".to_string()];
        for text in ["Secret > 5", "\"secret\" > 5", "a > 0 AND \"card number\" <> 'none'"] {
            assert!(names_any(text, &gone), "{text}");
        }
        assert!(!names_any("secrets > 5 AND card <> 'x'", &gone) && !names_any("secret > 5", &[]));
    }

    /// A user's own column or table named as the catalog's are is read, never answered as if it held nothing: only a list the
    /// catalog has, and holds nothing in (`UNSET`), is, by its whole name.
    #[test]
    fn a_users_own_column_or_table_is_never_taken_for_an_empty_one() {
        let r = |s: &str| rewrite(s, "ann", "public");
        for column in ["options", "p.options", "p.acl", "p.config", "p.my_reloptions"] {
            for sql in [format!("SELECT (SELECT count(*) FROM unnest({column}) o) FROM products p WHERE p.owner = current_user"),
                format!("SELECT ARRAY(SELECT upper(o) FROM unnest({column}) o) FROM products p WHERE p.owner = current_user")] {
                assert!(r(&sql).to_lowercase().contains(&format!("unnest({column})")), "{sql}: {}", r(&sql));
            }
            assert_eq!(empty_answer(&format!("SELECT CAST(o AS INT) FROM products p, unnest({column}) o")), None, "{column}: its run's error is the answer");
        }
        assert!(r("SELECT (SELECT count(*) FROM crm.pg_policy), current_user").contains("crm.pg_policy"));
        assert_eq!(empty_answer("SELECT id FROM crm.pg_policy"), None);
        assert_eq!(r("SELECT (SELECT count(*) FROM unnest(c.reloptions) x), ARRAY(SELECT 'toast.' || x FROM unnest(c.reloptions) x) FROM pg_class c"),
            "SELECT 0, CAST(make_array() AS VARCHAR[]) FROM pg_catalog.pg_class c");
        for sql in ["SELECT x FROM pg_class c, unnest(c.reloptions) x", "SELECT polname AS x FROM pg_policy", "SELECT polname AS x FROM pg_catalog.pg_policy"] {
            assert_eq!(empty_answer(sql), Some(vec!["x".to_string()]), "{sql}");
        }
    }

    /// A scalar subquery over the user's own tables is planned as it is written, so one that finds several rows is refused
    /// (21000) and never gives the largest; the catalog's, one row or none, is aggregated for DataFusion.
    #[test]
    fn a_users_own_subquery_is_left_as_written() {
        let r = |s: &str| rewrite(s, "ann", "public");
        for subquery in ["(SELECT c.name FROM customers c WHERE c.region = o.region)", "(SELECT c.name FROM customers c WHERE c.region = o.region AND o.open)", "(SELECT name FROM crm.pg_class)",
            "(SELECT c.name FROM customers c JOIN pg_catalog.pg_roles r ON r.rolname = c.owner)", "(SELECT x.name FROM (SELECT name FROM customers) AS x)", "(SELECT o.id + 1)"] {
            assert_eq!(r(&format!("SELECT {subquery} FROM orders o WHERE o.owner = current_user")), format!("SELECT {subquery} FROM orders o WHERE o.owner = 'ann'"));
        }
        for (subquery, said) in [("(SELECT relname FROM pg_class)", r#"(SELECT "max"(relname) FROM pg_catalog.pg_class)"#),
            ("(SELECT t.table_name FROM information_schema.tables t)", r#"(SELECT "max"(t.table_name) FROM pg_information_schema.tables t)"#),
            ("(SELECT x.relname FROM (SELECT relname FROM pg_class) AS x)", r#"(SELECT "max"(x.relname) FROM (SELECT relname FROM pg_catalog.pg_class) AS x)"#),
            ("(SELECT a.attname FROM unnest(o.keys) k JOIN pg_attribute a ON a.attnum = k)", r#"(SELECT "max"(a.attname) FROM UNNEST(o.keys) k JOIN pg_catalog.pg_attribute a ON a.attnum = k)"#)] {
            assert_eq!(r(&format!("SELECT {subquery} FROM orders o")), format!("SELECT {said} FROM orders o"));
        }
    }

    /// `UNSET` names each of the catalog's own columns of options, privileges and settings, and none of them holds a list.
    #[tokio::test]
    async fn the_catalogs_unset_lists_hold_nothing() {
        let mut listed: Vec<(String, &str)> = UNSET.iter().map(|(column, table)| (column.to_string(), *table)).collect();
        let named = |c: &String| ["options", "acl", "config"].iter().any(|end| c.ends_with(end)) && c != "nspacl"; // (public's holds some: `PUBLIC_ACL`)
        let mut theirs: Vec<(String, &str)> = shapes().0.iter().flat_map(|(table, columns)| columns.iter().filter(|c| named(c)).map(move |c| (c.clone(), *table))).collect();
        listed.sort();
        theirs.sort();
        assert_eq!(listed, theirs);
        let ctx = catalog().await;
        for (list, table) in UNSET {
            assert_eq!(column(&ctx, &format!("SELECT count({list}) FROM pg_catalog.{table}")).await, ["0"], "{table}.{list}");
        }
    }

    /// A relation of the sample lake, as `lakes()` makes one from the catalog.
    fn rel(name: &str, kind: char, rows: u64) -> Rel {
        let (schema, table) = crate::text::split(name);
        Rel {
            oid: oid("r", name), schema: schema.into(), name: table.into(), kind, read_as_view: false,
            columns: vec![("id".into(), DataType::Int64, true, None), ("region".into(), DataType::Utf8, false, None)],
            key: vec![], key_name: String::new(), sql: None, identity: BTreeMap::new(), constraints: vec![], checks: vec![], unproven: vec![], typed: BTreeMap::new(),
            comment: None, comments: BTreeMap::new(), rows: Some(rows), bytes: if kind == 'v' { 0 } else { 4096 },
        }
    }

    /// A lake of three relations and a sequence. `analyst` is a role with SELECT on `sales` and on schema
    /// `crm`; `u` is a user in `analyst` with INSERT on `sales` and SELECT on its `region`; `pondra` is
    /// the lake's first user, listed once.
    fn sample() -> Lakes {
        let grant = |privilege: &str, on: On, columns: &[&str]| Grant { privilege: privilege.into(), on, columns: columns.iter().map(|c| c.to_string()).collect(), rows: None };
        let users = vec![
            ("pondra".to_string(), User { login: true, superuser: true, ..Default::default() }),
            ("analyst".to_string(), User { grants: vec![grant("select", On::Table("sales".into()), &[]), grant("select", On::Schema("crm".into()), &[])], ..Default::default() }),
            ("u".to_string(), User { login: true, roles: vec!["analyst".into()], grants: vec![grant("insert", On::Table("sales".into()), &[]), grant("select", On::Table("sales".into()), &["region"])], ..Default::default() }),
        ];
        let sequence = SeqRel {
            oid: oid("sq", "sales_seq"), lake_name: "sales_seq".into(), schema: "public".into(), name: "sales_seq".into(), table: None,
            shape: crate::seq::Shape { start: 1, increment: 1, min: 1, max: i64::MAX, cache: 1, cycle: false, as_type: "BIGINT" },
            last: Some(7),
        };
        Lakes {
            indexes: vec![], database: "lake".into(), databases: vec!["lake".into()], user: "u".into(),
            schemas: vec![(2200, "public".into()), (oid("n", "crm"), "crm".into())],
            rels: vec![rel("sales", 'r', 20000), rel("crm.customers", 'r', 2), rel("sales_by_region", 'v', 0), rel("mv", 'm', 4)],
            sequences: vec![sequence], types: vec![], routines: vec![], visible: Visible::new(vec!["pg_catalog".into(), "public".into()], std::iter::empty()), takes: vec![], row_types: Default::default(), members: members_of(&users, "u", false), code: true, others: vec![], functions: Arc::default(), activity: vec![], rights: Rights::of(crate::rights::Scope::nothing()),
        }
    }

    /// A session with every catalog table and function of the sample lake registered.
    async fn catalog() -> SessionContext {
        let l = Arc::new(sample());
        let ctx = SessionContext::new();
        let pg = Arc::new(MemorySchemaProvider::new()); // (`pg_catalog.pg_class`, as `rewrite` names a table; by its bare name too)
        for (name, t) in tables(&l, &|_| true).unwrap() {
            pg.register_table(name.to_string(), t.clone()).unwrap();
            ctx.register_table(name, t).unwrap();
        }
        ctx.catalog("datafusion").unwrap().register_schema("pg_catalog", pg).unwrap();
        for (name, t) in information_schema(&l, &|_| true).unwrap() {
            ctx.register_table(name, t).unwrap();
        }
        register_functions(&ctx, l, crate::node_state::NodeState::unhosted(), true);
        ctx
    }

    /// What a client of user `u` is answered over the sample lake: `sql` rewritten as the port rewrites it.
    async fn says(ctx: &SessionContext, sql: &str) -> Vec<String> { column(ctx, &rewrite(sql, "u", "public")).await }

    /// The first column of `sql`'s rows as text (NULL as `NULL`).
    async fn column(ctx: &SessionContext, sql: &str) -> Vec<String> {
        let mut out = vec![];
        for batch in ctx.sql(sql).await.expect(sql).collect().await.expect(sql) {
            let col = batch.column(0);
            for i in 0..batch.num_rows() {
                out.push(if col.is_null(i) { "NULL".to_string() } else { array_value_to_string(col, i).unwrap() });
            }
        }
        out
    }

    /// A quoted default reads back as Postgres 16 says it, by its column's type.
    #[test]
    fn a_quoted_default_is_its_types_value() {
        let of = |d: &str, t: DataType| shown_default(d, &t, None);
        for (written, t, shown) in [("'18'", DataType::Int32, "18"), ("' 18 '", DataType::Int32, "18"), ("'-5'", DataType::Int64, "'-5'::bigint"), ("'1.50'", DataType::Decimal128(5, 2), "1.50"),
            ("'-1.5'", DataType::Decimal128(5, 2), "'-1.5'::numeric"), ("'2.5'", DataType::Float64, "'2.5'::double precision"), ("'t'", DataType::Boolean, "true"), ("'no'", DataType::Boolean, "false"),
            ("'2024-01-02'", DataType::Date32, "'2024-01-02'::date"), ("'it''s'", DataType::Utf8, "'it''s'::text"), ("18", DataType::Int64, "18"), ("'a' || 'b'", DataType::Utf8, "'a' || 'b'")] {
            assert_eq!(of(written, t.clone()), shown, "{written} of {t}");
        }
        // (of a type its Arrow type doesn't say, however the lake keeps the literal: `pg_casts::rewrite`)
        for (written, held, shown) in [("'ok'::VARCHAR", "public.mood", "'ok'::public.mood"), ("'ok'", "\"Feel\"", "'ok'::\"Feel\""), (r#"pondra_jsonb('{"a": 1}')"#, "jsonb", r#"'{"a": 1}'::jsonb"#),
            ("'[]'", "json", "'[]'::json"), ("'it''s'", "character varying", "'it''s'::character varying"), ("gen_random_uuid()", "uuid", "gen_random_uuid()"), ("'a' || 'b'", "character varying", "'a' || 'b'"),
            ("'{}'::JSONB", "jsonb", "'{}'::jsonb"), ("'a'::TEXT", "character varying", "'a'::character varying"),
            // (a literal of another type is that type's value: 1, true, and a jsonb's text with its one space, as Postgres 16 stores each)
            ("'01'::INT", "character varying", "'01'::INT"), ("'yes'::BOOLEAN", "character varying", "'yes'::BOOLEAN"), (r#"'{"a":  1}'::JSONB"#, "json", r#"'{"a":  1}'::JSONB"#),
            (r#"pondra_jsonb('{"a":  1}')"#, "character varying", r#"pondra_jsonb('{"a":  1}')"#)] {
            assert_eq!(shown_default(written, &DataType::Utf8, Some(held.into())), shown, "{written} of {held}");
        }
    }

    /// The type a function takes, as Postgres 16 says it of the same function: by its own word, with no length, and as it is written
    /// where Postgres has no such type.
    #[test]
    fn a_functions_type_is_said_in_postgress_word() {
        let mut l = sample();
        let mood = |schema: &str| EnumType { oid: enum_oid(&crate::text::join(schema, "mood")), array: oid("ta", schema), schema: schema.into(), name: "mood".into(), labels: vec![] };
        l.types = vec![mood("crm"), mood("public")];
        for (written, said) in [("BIGINT", "bigint"), ("INT", "integer"), ("DOUBLE", "double precision"), ("REAL", "real"), ("TEXT", "text"), ("VARCHAR(5)", "character varying"), ("CHAR(3)", "character"),
            ("DECIMAL(10, 2)", "numeric"), ("BOOLEAN", "boolean"), ("TIMESTAMP", "timestamp without time zone"), ("TIMESTAMP(3) WITH TIME ZONE", "timestamp with time zone"), ("BLOB", "bytea"), ("UUID", "uuid"),
            ("JSONB", "jsonb"), ("INT[]", "integer[]"), ("TEXT[]", "text[]"), ("mood", "mood"), ("crm.mood", "crm.mood"), ("STRUCT(a INT)", "STRUCT(a INT)")] {
            assert_eq!(type_said(&l, written), said, "{written}");
        }
    }

    /// A value of `regclass` and its kin is its object's name where a client reads it, whatever else its query names, through a
    /// CASE, an aggregate, a subquery, a derived table and a CTE; compared, or cast to an oid, it is the oid.
    #[tokio::test]
    async fn an_oid_of_a_reg_type_is_shown_by_name_and_compared_as_an_oid() {
        let ctx = catalog().await;
        let (sales, crm) = (oid("r", "sales").to_string(), oid("n", "crm").to_string());
        for (sql, answer) in [
            ("SELECT 'sales'::regclass", "sales"),
            ("SELECT 'sales'::regclass FROM pg_class LIMIT 1", "sales"),
            ("SELECT 'Public.SALES'::regclass", "sales"), // (each part as SQL reads it, and shown bare on the search path)
            ("SELECT 'lake.public.\"sales\"'::regclass", "sales"), // (its database said too, the connection's)
            ("SELECT CAST('crm.customers' AS regclass)", "crm.customers"),
            ("SELECT 'pg_catalog.pg_class'::pg_catalog.regclass", "pg_class"),
            ("SELECT 'sales'::regclass::oid", sales.as_str()),
            ("SELECT 'sales'::regclass::text", "sales"),
            ("SELECT 'sales'::regclass || '!'", "sales!"),
            ("SELECT relname FROM pg_class WHERE oid = 'sales'::regclass", "sales"),
            ("SELECT relname FROM pg_class WHERE oid::regclass = 'crm.customers'", "customers"),
            ("SELECT count(*) FROM pg_class WHERE oid::regclass IN ('sales', 'mv')", "2"),
            ("SELECT CASE WHEN relkind = 'r' THEN oid::regclass END FROM pg_class WHERE relname = 'sales'", "sales"),
            ("SELECT max(oid::regclass) FROM pg_class WHERE relname = 'sales'", "sales"),
            ("SELECT (SELECT oid::regclass FROM pg_class WHERE relname = 'sales')", "sales"),
            ("SELECT x FROM (SELECT oid::regclass AS x FROM pg_class WHERE relname = 'mv') AS t", "mv"),
            ("WITH w AS (SELECT oid::regclass AS x FROM pg_class WHERE relname = 'mv') SELECT * FROM w ORDER BY x", "mv"),
            ("SELECT 0::regclass", "-"),
            ("SELECT 7::regclass", "7"),
            ("SELECT 'integer'::regtype", "integer"),
            ("SELECT 'integer'::regtype::oid", "23"),
            ("SELECT 'int8[]'::regtype", "bigint[]"),
            ("SELECT atttypid::regtype FROM pg_attribute WHERE attrelid = 'sales'::regclass AND attnum = 2", "text"),
            ("SELECT 'crm'::regnamespace::oid", crm.as_str()),
            ("SELECT relnamespace::regnamespace FROM pg_class WHERE relname = 'customers'", "crm"),
            ("SELECT 'analyst'::regrole", "analyst"),
            ("SELECT 'pg_catalog.array_in'::regproc", "array_in"),
            ("SELECT count(*) > 0 FROM pg_type WHERE typinput = 'array_in'::regproc", "true"),
            ("SELECT to_regclass('sales')", "sales"),
            ("SELECT to_regclass('nosuch')", "NULL"),
            ("SELECT to_regtype('int4')", "integer"),
        ] {
            assert_eq!(says(&ctx, sql).await, [answer], "{sql}");
        }
        // (what names nothing is refused by its name as it was read, a function's as it was written: Postgres 16's words and codes)
        for (cast, code, refusal) in [
            ("'nosuch'::regclass", "42P01", "relation \"nosuch\" does not exist"),
            ("'NoSuch'::regclass", "42P01", "relation \"nosuch\" does not exist"),
            ("'\"No such\"'::regclass", "42P01", "relation \"No such\" does not exist"),
            ("'\"Crm\".x'::regclass", "42P01", "relation \"Crm.x\" does not exist"),
            ("'public sales'::regclass", "42602", "invalid name syntax"), // (it was public.sales)
            ("''::regclass", "42602", "invalid name syntax"),
            ("'sales.'::regclass", "42602", "invalid name syntax"),
            ("'other.public.sales'::regclass", "0A000", "cross-database references are not implemented: \"other.public.sales\""),
            ("'a.b.c.d'::regclass", "42601", "improper relation name (too many dotted names): a.b.c.d"),
            ("'nosuch'::regtype", "42704", "type \"nosuch\" does not exist"),
            ("'\"NoSuch\"'::regtype", "42704", "type \"NoSuch\" does not exist"),
            ("'crm.nosuch'::regtype", "42704", "type \"crm.nosuch\" does not exist"),
            ("'nosuch.x'::regtype", "3F000", "schema \"nosuch\" does not exist"),
            ("'nosuch'::regnamespace", "3F000", "schema \"nosuch\" does not exist"),
            ("'\"NoSuch\"'::regnamespace", "3F000", "schema \"NoSuch\" does not exist"),
            ("'a.b'::regnamespace", "42602", "invalid name syntax"),
            ("'NoSuch'::regrole", "42704", "role \"nosuch\" does not exist"),
            ("'\"NoSuch\"'::regproc", "42883", "function \"\"NoSuch\"\" does not exist"),
            ("'NoSuch(int)'::regprocedure", "42883", "function \"NoSuch(int)\" does not exist"),
        ] {
            let e = async { ctx.sql(&rewrite(&format!("SELECT {cast}"), "u", "public")).await?.collect().await }.await.unwrap_err();
            let e = anyhow::Error::from(e);
            assert!(format!("{e:#}").contains(refusal) && crate::codes::of(&e) == code, "{cast}: {} {e:#}", crate::codes::of(&e));
        }
        assert_eq!(rewrite("SELECT nextval('sales_seq'::regclass)", "u", "public"), "SELECT nextval('sales_seq')", "a sequence by its name, as `seq.rs` reads it");
        // (asked of the text as the client sent it and, where it runs, as it was rewritten)
        for sql in ["SELECT 'sales'::regclass", "SELECT CAST('int4' AS regtype)", "SELECT to_regclass('sales')", "SELECT 'integer'::regtype::oid", "SELECT '{int4}'::regtype[]"] {
            assert!(wanted(sql) && wanted(&rewrite(sql, "u", "public")), "{sql}");
        }
    }

    /// Every database's encoding is UTF8, as `pg_encoding_to_char` names each encoding: one answer a row, none over no rows.
    #[tokio::test]
    async fn the_databases_encoding_is_utf8() {
        let ctx = catalog().await;
        assert_eq!(column(&ctx, "SELECT getdatabaseencoding()").await, vec!["UTF8"]);
        assert_eq!(column(&ctx, "SELECT getdatabaseencoding() FROM (VALUES (1), (2)) AS v(x)").await, vec!["UTF8", "UTF8"]);
        assert!(column(&ctx, "SELECT getdatabaseencoding() FROM (VALUES (1)) AS v(x) WHERE x = 2").await.is_empty());
    }

    /// The catalog a session shows is its scope's (`Scope::of_session`): one made without a scope names no table, never every
    /// one (M8 piece 3), and the same lake's in a session given the node's scope names it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_catalog_in_a_session_without_a_scope_names_no_table() -> anyhow::Result<()> {
        async move {
            let dir = std::env::temp_dir().join(format!("pondra-pgscope-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            crate::write::create_table(&lake, "a", r#"{"columns": [["x", "Int64"]]}"#).await?;
            let pg_class = "SELECT relname FROM pg_catalog.pg_class WHERE relname = 'a'";
            let bare = lake.session();
            register(&bare, &lake, "pondra", pg_class).await?;
            assert!(column(&bare, pg_class).await.is_empty(), "no scope: no table, though the task is the node's own");
            let given = lake.session();
            crate::auth::Principal::node().scope.onto(&given);
            register(&given, &lake, "pondra", pg_class).await?;
            assert_eq!(column(&given, pg_class).await, vec!["a"], "the node's scope: every table");
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }

    /// A table its reader's grant filters the rows of (step 6 piece 5b) is counted unknown for that reader: its rows and its
    /// size are the hidden rows' too. One the grant gives whole is counted as before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_a_grant_filters_the_rows_of_is_counted_unknown() -> anyhow::Result<()> {
        async move {
            use crate::users::{Access, Grant, On};
            let dir = std::env::temp_dir().join(format!("pondra-pgrows-{}", uuid::Uuid::new_v4()));
            let lake = Lake::open(dir.to_str().unwrap(), true, false, crate::node_state::NodeState::unhosted()).await?;
            for t in ["a", "b"] {
                crate::write::create_table(&lake, t, r#"{"columns": [["x", "Int64"]]}"#).await?;
            }
            let grant = |t: &str, rows: Option<&str>| Grant { privilege: "select".into(), on: On::Table(t.into()), columns: vec![], rows: rows.map(String::from) };
            let ctx = lake.session();
            crate::rights::Scope::granted(Arc::new(Access::granted(vec![grant("a", Some("x > 1")), grant("b", None)]))).onto(&ctx);
            register(&ctx, &lake, "ann", "SELECT reltuples, n_live_tup FROM pg_class, pg_stat_user_tables").await?;
            let counted = |t: &str| format!("SELECT c.reltuples, s.n_live_tup, c.relpages FROM pg_catalog.pg_class c JOIN pg_catalog.pg_stat_user_tables s ON s.relid = c.oid WHERE c.relname = '{t}'");
            let row = |sql: String| {
                let ctx = ctx.clone();
                async move {
                    let batches = ctx.sql(&sql).await.expect("plans").collect().await.expect("runs");
                    datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string().lines().nth(3).unwrap().trim_matches('|').split('|').map(|v| v.trim().to_string()).collect::<Vec<_>>()
                }
            };
            assert_eq!(row(counted("a")).await, ["-1.0", "", "0"], "unknown: reltuples -1, n_live_tup NULL (printed empty), no pages");
            assert_eq!(row(counted("b")).await, ["0.0", "0", "0"], "counted as before");
            lake.cat.close().await?;
            let _ = std::fs::remove_dir_all(&dir);
            Ok(())
        }
        .await
    }

    #[tokio::test]
    async fn statistics_list_tables_and_materialized_views() {
        let ctx = catalog().await;
        assert_eq!(column(&ctx, "SELECT relname FROM pg_stat_user_tables WHERE n_live_tup > 0 ORDER BY relname").await, vec!["customers", "mv", "sales"]);
        assert_eq!(column(&ctx, "SELECT n_live_tup FROM pg_stat_all_tables WHERE relname = 'sales'").await, vec!["20000"]);
        assert_eq!(column(&ctx, "SELECT count(*) FROM pg_stat_all_tables").await, vec!["3"]);
        assert_eq!(column(&ctx, "SELECT data_type FROM pg_sequences").await, vec!["bigint"]);
    }

    #[tokio::test]
    async fn roles_and_memberships() {
        let ctx = catalog().await;
        // The session's user is role 10, whatever says so, and is listed once; every other it may see is by its name (`members_of`:
        // not the lake's superuser, whose role it isn't in).
        assert_eq!(column(&ctx, "SELECT concat_ws(' ', CAST(oid AS VARCHAR), rolname, CAST(rolsuper AS VARCHAR)) FROM pg_roles ORDER BY rolname").await,
            vec![format!("{} analyst false", oid("u", "analyst")), "6171 pg_database_owner false".to_string(), "10 u false".to_string()]);
        assert_eq!(column(&ctx, "SELECT DISTINCT rolname FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner UNION SELECT tableowner FROM pg_tables UNION SELECT pg_get_userbyid(10)").await, vec!["u"]);
        assert_eq!(column(&ctx, "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'analyst'").await, vec!["false"]);
        assert_eq!(column(&ctx, "SELECT usename FROM pg_user ORDER BY usename").await, vec!["u"]);
        let (analyst, u) = (oid("u", "analyst"), 10);
        assert_eq!(column(&ctx, &format!("SELECT count(*) FROM pg_auth_members WHERE roleid = {analyst} AND member = {u}")).await, vec!["1"]);
        assert_eq!(column(&ctx, &format!("SELECT pg_get_userbyid({analyst})")).await, vec!["analyst"]);
        assert_eq!(column(&ctx, "SELECT pg_get_userbyid(999)").await, vec!["unknown (OID=999)"]);
        assert_eq!(column(&ctx, "SELECT pg_get_userbyid(10)").await, vec!["u"]);
    }

    #[tokio::test]
    async fn privileges_of_tables_and_columns() {
        let ctx = catalog().await;
        let mut tables = column(&ctx, "SELECT concat_ws(':', grantee, table_schema, table_name, privilege_type) FROM table_privileges").await;
        tables.sort();
        assert_eq!(tables, vec!["analyst:crm:customers:SELECT", "analyst:public:sales:SELECT", "u:public:sales:INSERT"]);
        assert_eq!(column(&ctx, "SELECT concat_ws(':', grantee, table_name, column_name, privilege_type) FROM column_privileges").await, vec!["u:sales:region:SELECT"]);
        assert_eq!(column(&ctx, "SELECT count(*) FROM routine_privileges").await, vec!["0"]);
    }

    #[tokio::test]
    async fn sizes_and_settings() {
        let ctx = catalog().await;
        let bytes: u64 = sample().rels.iter().map(|r| r.bytes).sum();
        assert_eq!(column(&ctx, "SELECT pg_database_size('lake')").await, vec![bytes.to_string()]);
        assert_eq!(column(&ctx, "SELECT pg_database_size('other')").await, vec!["NULL"]);
        assert_eq!(column(&ctx, "SELECT reset_val FROM pg_settings WHERE name = 'search_path'").await, vec!["\"$user\", public"]);
    }

    /// `set_config` is `SET` (or `RESET`, for a NULL value) in the session its query was planned in, and answers with the value
    /// the setting then has, as `current_setting` reads it: asyncpg turns `jit` off so while it reads the catalog.
    #[tokio::test]
    async fn set_config_sets_the_sessions_setting() {
        let (s, at) = ("pg-set-config".to_string(), Arc::new(crate::temp::Sessions::default())); // (a Postgres connection's: it ends with the connection)
        let here = Some(crate::temp::Named::new(s.clone(), at.clone()));
        let ctx = crate::temp::SESSION.scope(here.clone(), catalog()).await;
        assert_eq!(column(&ctx, "SELECT current_setting('jit'), set_config('jit', 'off', false)").await, vec!["off"]);
        assert_eq!(column(&ctx, "SELECT set_config('jit', 'on', false)").await, vec!["on"]);
        assert_eq!(column(&ctx, "SELECT current_setting('jit')").await, vec!["on"]);
        assert_eq!(column(&ctx, "SELECT set_config('jit', NULL, false)").await, vec!["off"], "NULL resets it");
        assert_eq!(column(&ctx, "SELECT set_config('my.unset', NULL, false)").await, vec![""], "one of the client's own is then ''");
        assert_eq!(column(&ctx, "SELECT set_config('application_name', 'app', true)").await, vec!["app"], "is_local is SET LOCAL's");
        let shown = |n: &str| crate::temp::SESSION.sync_scope(here.clone(), || crate::set::shown(n));
        assert_eq!(shown("application_name"), None, "outside a transaction it is over with its statement");
        assert_eq!(column(&ctx, "SELECT set_config('my.tenant', '7', false)").await, vec!["7"]);
        assert_eq!((shown("my.tenant").as_deref(), column(&ctx, "SELECT current_setting('my.tenant')").await), (Some("7"), vec!["7".to_string()]), "one of the client's own");
        assert_eq!(column(&ctx, "SELECT coalesce(current_setting('my.other', true), 'none')").await, vec!["none"], "missing_ok");
        assert_eq!(column(&ctx, "SELECT current_setting('work_mem')").await, vec![""], "one of Postgres's with no value here");
        let refused = |ctx: SessionContext, sql: &'static str| async move { async { ctx.sql(sql).await?.collect().await }.await.unwrap_err().to_string() };
        assert!(refused(ctx.clone(), "SELECT set_config('datafusion.runtime.memory_limit', '1G', false)").await.contains("is the node's"), "refused as SET refuses it");
        for sql in ["SELECT current_setting('nosuch')", "SELECT current_setting('nosuch', false)", "SELECT set_config('nosuch', '1', false)"] {
            assert!(refused(ctx.clone(), sql).await.contains("unrecognized configuration parameter \"nosuch\""), "{sql}");
        }
        assert!(refused(ctx, "SELECT set_config(NULL, 'x', false)").await.contains("SET requires parameter name"));
        at.end(&s);
        assert!(refused(catalog().await, "SELECT set_config('jit', 'off', false)").await.contains("a session's"), "no session: none to set");
    }

    #[tokio::test]
    async fn every_catalog_table_builds() {
        // (`table` refuses a row of the wrong width: this builds every table with rows in it)
        let l = sample();
        assert!(tables(&l, &|_| true).is_ok() && information_schema(&l, &|_| true).is_ok());
    }

    #[test]
    fn the_catalogs_words_are_found_whatever_their_case() {
        for sql in ["SELECT * FROM PG_CLASS", "select Current_User", "SELECT x::RegClass", "SELECT 1 FROM Information_Schema.tables"] {
            assert!(wanted(sql), "{sql}");
        }
        assert!(!wanted("SELECT abalance FROM pgbench_accounts WHERE aid = 7"));
        // (white space may stand before a call's bracket, and a column of such a name is no call)
        for sql in ["SELECT has_table_privilege ('t', 'select')", "SELECT HAS_SCHEMA_PRIVILEGE\n  ('public', 'usage')", "SELECT format_type (23, NULL)", "SELECT 1 OPERATOR (public.+) 2", "SELECT format_type, format_type(23, NULL) FROM t"] {
            assert!(wanted(sql), "{sql}");
        }
        assert!(!wanted("SELECT format_type, read_privilege, operator FROM devices WHERE operator IN ('a')"));
    }

    /// Another role's rights are read where a call writes its name, every role's where it asks of one any other way, and none
    /// where each call asks of the session's own.
    #[test]
    fn the_roles_a_statement_asks_the_rights_of() {
        let asked = |sql: &str| roles_asked(sql).map(|roles| roles.into_iter().collect::<Vec<_>>().join(" "));
        assert_eq!(asked("SELECT has_table_privilege('orders', 'select'), has_column_privilege('orders', 'id', 'select'), upper('ann')").as_deref(), Some(""));
        assert_eq!(asked("SELECT pg_catalog.has_table_privilege('bob', 'orders', 'select') WHERE HAS_COLUMN_PRIVILEGE ('ann', 'orders', 'id', 'select')").as_deref(), Some("ann bob"));
        for sql in ["SELECT has_table_privilege(u.name, 'orders', 'select') FROM app_users u", "SELECT has_schema_privilege(16384, 'public', 'usage')", "SELECT has_table_privilege($1, 'orders', 'select')",
            "SELECT has_table_privilege('bob', 'orders', 'select'), has_table_privilege(lower('ANN'), 'orders', 'select')"] {
            assert_eq!(asked(sql), None, "{sql}");
        }
    }

    /// Who `current_user` is, and whether the text is rewritten again (`over_http`'s `spoken`): HTTP's `?catalog=postgres` its
    /// principal's, rewritten here; the port's its sign-in's (Q2), its text as its door rewrote it, once (`rewrite` is no identity on its own output), or rewritten
    /// here when the door's rewrite changed nothing (a CALL's body, a macro's).
    #[tokio::test]
    async fn the_port_says_its_user_and_rewrites_once() {
        let bob = crate::auth::Principal { name: "bob".into(), ..crate::auth::Principal::node() }.at("http", None).scope;
        let me = bob.user();
        let (text, user) = speaking(true, async { spoken("SELECT current_user", &bob, || "public".into()) }).await;
        assert_eq!((&*text, user.as_str()), (rewrite("SELECT current_user", &me, "public").as_str(), me.as_str()));
        let (text, user) = speaking_as("ann", true, async { spoken("SELECT current_user", &bob, || unreachable!("rewritten already: no schema asked")) }).await;
        assert_eq!((&*text, user.as_str()), ("SELECT current_user", "ann"));
        let (text, user) = speaking_as("ann", false, async { spoken("SELECT current_user", &bob, || "public".into()) }).await;
        assert_eq!((&*text, user.as_str()), ("SELECT 'ann' AS current_user", "ann"));
        assert_eq!(speaking_as("", false, async { spoken("SELECT 1", &bob, || "public".into()).1 }).await, "pondra");
        assert!(speaking_as("ann", true, async { asked("SELECT current_user") }).await && !asked("SELECT current_user"));
    }
}
